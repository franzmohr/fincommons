"""GLEIF's mappings of other identifiers to LEIs, and a history of each.

GLEIF certifies how other organisations link their identifiers to the LEI and
publishes the links as relationship files, each a zipped csv file of two
columns, ``LEI`` and the other code, named after its day. Its mapping API
lists every file of a mapping it still holds. Three of them are kept here:

``mic``
    the market identifier codes (MIC, ISO 10383) of the markets an entity
    operates, about weekly since August 2022, ``LEI-MIC-20261116.zip``;
``bic``
    the business identifier codes (BIC, ISO 9362) SWIFT assigned to an
    entity, monthly since August 2018, ``LEI-BIC-20261127.zip``;
``permid``
    the PermIDs of LSEG, weekly since November 2026,
    ``LEI-PERMID-20261214.zip``.

A mapping is described by a :class:`Mapping`, and every function of this
module takes one of :data:`MAPPINGS` or its name:

``list_mapping_files``
    which files GLEIF holds,
``download_mapping_file`` and ``import_mapping_file``
    a file into the landing zone, and from there into the Bronze layer, one
    parquet file per day,
``mapping_versions``
    the rules a history is built by, independently of its storage, and
``update_gleif_mapping``
    the pipeline, which brings in every file the Bronze layer lacks and
    rebuilds the history from the files it holds.

A version holds from the day of the first file that states a link to the day
before the first file that no longer does. The files carry no dates of their
own, so a change is dated by the file it was first read in. Before the first
file the Bronze layer holds nothing is known.

What a version is depends on the mapping. A MIC names one market, which one
entity operates, so the history of the MICs is keyed by the MIC: a MIC that
passes to another operator ends one version and begins another. A BIC or a
PermID is a link between two codes that can each have more than one partner --
a bank holds a BIC per branch, and a few BICs are linked to more than one LEI
-- so those histories are keyed by the pair: a version is a period in which
the file links the code to the LEI.

The history is rebuilt from the Bronze layer on every run rather than merged
into. A rebuild gives the same history as the files did whatever order they
were brought in, and reads one file at a time, so that the PermIDs, three
million a file, take a few seconds a file.
"""

from __future__ import annotations

import logging
import os
import re
import shutil
import time
import zipfile
from dataclasses import dataclass
from datetime import date, datetime, timedelta

import pandas

from ..compute import cache, uncache
from . import common, history
from ..log import context, pipeline_run

logger = logging.getLogger(__name__)

#: GLEIF's mapping API, below which each mapping lists its files, newest first.
MAPPING_API = "https://mapping.gleif.org/api/v2"

#: How many files the API is asked for per page; it serves at most 100.
MAPPING_PAGE_SIZE = 100

#: How often a request GLEIF turns away as too many is made, and the longest
#: wait between two attempts, in seconds. The mapping API allows 60 requests a
#: minute, and the first run of the BICs downloads more than a hundred files;
#: an answer of 429 says in ``Retry-After`` how long to wait, which is what is
#: waited.
MAPPING_ATTEMPTS = 4
MAPPING_MAX_WAIT = 90


@dataclass(frozen=True)
class Mapping:
    """One of GLEIF's mappings of another identifier to LEIs.

    Attributes
    ----------
    name: str
        The name this module gives it, ``"mic"``.
    table: str
        The folder and the Silver table of its history, ``"mic_lei"``.
    code: str
        The column of the history holding the other code, ``"mic"``.
    source_code: str
        The column of GLEIF's file holding it, ``"MIC"``.
    endpoint: str
        The mapping API's name for it, ``"mic-lei"``.
    file_prefix: str
        What the names of its files begin with, ``"LEI-MIC"``.
    title: str
        How a message names it, ``"MIC-to-LEI"``.
    one_lei_per_code: bool
        Whether a code is linked to one LEI at a time, which keys the history
        by the code; otherwise it is keyed by the code and the LEI.
    """

    name: str
    table: str
    code: str
    source_code: str
    endpoint: str
    file_prefix: str
    title: str
    one_lei_per_code: bool

    @property
    def url(self):
        """Where the mapping API lists the files of the mapping."""
        return f"{MAPPING_API}/{self.endpoint}"

    @property
    def file_name(self):
        """How GLEIF names a file of the mapping."""
        return re.compile(rf"^{re.escape(self.file_prefix)}-(?P<day>\d{{8}})\.zip$",
                          re.IGNORECASE)

    @property
    def source_columns(self):
        """The columns of a file, by GLEIF's names."""
        return ["LEI", self.source_code]

    @property
    def key(self):
        """The key of the history, ``valid_from`` aside."""
        return (self.code,) if self.one_lei_per_code else (self.code, "lei")

    @property
    def columns(self):
        """The columns of the history, in the order they are stored in."""
        return [self.code, "lei", history.VALID_FROM, history.PUBLICATION,
                history.VALID_TO, history.LATEST_RECORD]

    @property
    def schema(self):
        """The history in Spark's types, as its contract states it."""
        return common.mapping_schema(self.code)


#: The mappings this module keeps, by name.
MAPPINGS = {
    "mic": Mapping("mic", common.MIC_LEI, "mic", "MIC", "mic-lei", "LEI-MIC",
                   "MIC-to-LEI", one_lei_per_code=True),
    "bic": Mapping("bic", common.BIC_LEI, "bic", "BIC", "bic-lei", "LEI-BIC",
                   "BIC-to-LEI", one_lei_per_code=False),
    "permid": Mapping("permid", common.PERMID_LEI, "permid", "PermID", "permid-lei",
                      "LEI-PERMID", "PermID-to-LEI", one_lei_per_code=False),
}


def as_mapping(mapping):
    """The :class:`Mapping` of ``mapping``, given as one or by its name."""
    if isinstance(mapping, Mapping):
        return mapping
    try:
        return MAPPINGS[mapping]
    except KeyError:
        raise ValueError(
            f"{mapping!r} is no mapping this module keeps; it keeps "
            f"{', '.join(sorted(MAPPINGS))}"
        ) from None


@dataclass(frozen=True)
class MappingFile:
    """One file of a mapping GLEIF holds."""

    day: date
    name: str
    url: str

    @property
    def label(self):
        """``YYYYMMDD``, the day in the file's name."""
        return self.day.strftime("%Y%m%d")


def mapping_file_day(mapping, name):
    """The day a file of ``mapping`` is of, read off its name, or ``None``."""
    found = as_mapping(mapping).file_name.match(name)
    if not found:
        return None
    return datetime.strptime(found.group("day"), "%Y%m%d").date()


def _get(session, url, table, **options):
    """``session.get``, made again where GLEIF answers that it is too many.

    The answer is returned as it is otherwise, for the caller to raise on.
    """
    for attempt in range(1, MAPPING_ATTEMPTS + 1):
        response = session.get(url, **options)
        if response.status_code != 429 or attempt == MAPPING_ATTEMPTS:
            return response
        try:
            wait = int((response.headers or {}).get("Retry-After", ""))
        except ValueError:
            wait = 15 * attempt
        response.close()
        wait = max(1, min(wait, MAPPING_MAX_WAIT))
        logger.info("Waiting for GLEIF's rate limit",
                    extra=context(module="gleif", table=table, wait=wait))
        time.sleep(wait)


def list_mapping_files(mapping, session=None, timeout=60):
    """The files of ``mapping`` GLEIF holds, oldest first.

    A file GLEIF marks as not valid or not yet processed is left out, and so
    is one not named as its files are, since its day could not be read. Where
    two files are of one day, the one uploaded last is taken.

    Parameters
    ----------
    mapping: Mapping or str
        The mapping, or its name in :data:`MAPPINGS`.
    session: requests.Session, optional
        The session to read the API with.

    Raises
    ------
    ValueError
        If the API names no file at all, which is what an API that has changed
        its shape answers.
    """
    import requests

    from ..marketpricedata.common import USER_AGENT

    mapping = as_mapping(mapping)
    session = session or requests.Session()
    url = f"{mapping.url}?page%5Bsize%5D={MAPPING_PAGE_SIZE}"
    entries = []
    while url:
        with _get(session, url, mapping.table, headers={"User-Agent": USER_AGENT},
                  timeout=timeout) as answer:
            answer.raise_for_status()
            page = answer.json()
        entries += page.get("data") or []
        url = (page.get("links") or {}).get("next")

    latest = {}
    for entry in entries:
        attributes = entry.get("attributes") or {}
        day = mapping_file_day(mapping, attributes.get("fileName") or "")
        if (day is None or not attributes.get("downloadLink")
                or attributes.get("valid") is False
                or attributes.get("processed") is False):
            continue
        uploaded = attributes.get("uploadedAt") or ""
        if day not in latest or uploaded > latest[day][0]:
            latest[day] = (uploaded, MappingFile(day, attributes["fileName"],
                                                 attributes["downloadLink"]))
    if not latest:
        raise ValueError(
            f"GLEIF's mapping API at {mapping.url} names no {mapping.title} "
            "file. GLEIF may have changed the API; a file can still be placed "
            "into the landing zone by hand under the name GLEIF gives it."
        )
    return [latest[day][1] for day in sorted(latest)]


def download_mapping_file(config_path, mapping, file, session=None, timeout=300):
    """Download one file of ``mapping`` into the landing zone.

    The file keeps the name GLEIF gave it, which the Bronze import reads its
    day off. It is written under a temporary name and put in place once it is
    complete and opens as a zip archive, so an interrupted download leaves
    nothing the import would read. A file already in the landing zone is not
    downloaded again.

    Returns
    -------
    str
        The path of the file.
    """
    import requests

    mapping = as_mapping(mapping)
    session = session or requests.Session()
    folder = common.path_landing_mapping(config_path, mapping.table)
    os.makedirs(folder, exist_ok=True)
    target = os.path.join(folder, file.name)
    if os.path.exists(target):
        return target
    partial = target + ".partial"
    try:
        with _get(session, file.url, mapping.table, stream=True,
                  timeout=timeout) as response:
            response.raise_for_status()
            # As with the golden copy, the raw stream keeps a gzip transfer
            # encoding unless told to undo it.
            response.raw.decode_content = True
            with open(partial, "wb") as out:
                shutil.copyfileobj(response.raw, out, length=1 << 20)
        if not zipfile.is_zipfile(partial):
            raise ValueError(
                f"the {mapping.title} file {file.name} that GLEIF sent is not "
                f"a zip archive: {file.url}"
            )
        os.replace(partial, target)
    finally:
        if os.path.exists(partial):
            os.remove(partial)
    logger.info("Downloaded", extra=context(module="gleif", layer="landing",
                                            table=mapping.table, file=file.name))
    return target


def bronze_mapping_path(config_path, mapping, day):
    """The Bronze file of the file of ``mapping`` of one day."""
    mapping = as_mapping(mapping)
    return os.path.join(common.path_bronze_mapping(config_path, mapping.table),
                        day.strftime("%Y%m%d") + ".parquet")


def bronze_mapping_files(config_path, mapping):
    """The files of ``mapping`` the Bronze layer holds, oldest first.

    Returns
    -------
    list of tuple
        ``(day, path)``.
    """
    mapping = as_mapping(mapping)
    folder = common.path_bronze_mapping(config_path, mapping.table)
    if not os.path.isdir(folder):
        return []
    found = []
    for name in os.listdir(folder):
        if re.fullmatch(r"\d{8}\.parquet", name):
            day = datetime.strptime(name[:8], "%Y%m%d").date()
            found.append((day, os.path.join(folder, name)))
    return sorted(found)


def import_mapping_file(config_path, mapping, path):
    """Import one file of ``mapping`` of the landing zone into the Bronze layer.

    The two columns are kept as GLEIF writes them, as text. A file already
    imported is not imported again, and the table is written under another
    name and renamed once complete. The file stays in the landing zone, as the
    golden copies do, which is what keeps it from being downloaded again.

    Returns
    -------
    str
        The path of the Bronze file.
    """
    mapping = as_mapping(mapping)
    name = os.path.basename(path)
    day = mapping_file_day(mapping, name)
    if day is None:
        raise ValueError(
            f"{path!r} is not named as a {mapping.title} file of GLEIF is, "
            f"{mapping.file_prefix}-YYYYMMDD.zip"
        )
    target = bronze_mapping_path(config_path, mapping, day)
    if os.path.exists(target):
        return target
    os.makedirs(os.path.dirname(target), exist_ok=True)
    # Every field as text, and only an empty one as missing: 'NA' is a code.
    frame = pandas.read_csv(path, compression="zip", dtype=str,
                            keep_default_na=False, na_values=[""])
    missing = [c for c in mapping.source_columns if c not in frame.columns]
    if missing:
        raise ValueError(f"{path!r} carries no column {missing}")
    partial = target + ".partial"
    try:
        frame[mapping.source_columns].to_parquet(partial, index=False)
        os.replace(partial, target)
    finally:
        if os.path.exists(partial):
            os.remove(partial)
    logger.info("Imported", extra=context(module="gleif", layer="bronze",
                                          table=mapping.table, file=name,
                                          rows=len(frame)))
    return target


def _normalised(values):
    """Codes written without blanks and in upper case, as ISO writes them."""
    return values.fillna("").astype(str) \
        .str.replace(r"[\s  -​    　]",
                     "", regex=True) \
        .str.upper()


def mapping_links(mapping, frame, label=""):
    """The file of ``mapping`` of one day as its links, one row per key.

    The codes are written without blanks and in upper case, and a row missing
    either is left out, as is a link the file states twice. Where the history
    is keyed by the code and a file links a code to two LEIs -- which no
    MIC-to-LEI file GLEIF published up to December 2026 did -- the first of
    them in order is taken, so that the history is the same on every run, and
    the code is named in a warning.

    Returns
    -------
    pandas.DataFrame
        Columns ``mapping.code`` and ``lei``, sorted.
    """
    mapping = as_mapping(mapping)
    links = pandas.DataFrame({mapping.code: _normalised(frame[mapping.source_code]),
                              "lei": _normalised(frame["LEI"])})
    links = links[(links[mapping.code] != "") & (links["lei"] != "")] \
        .drop_duplicates().sort_values([mapping.code, "lei"])
    if mapping.one_lei_per_code:
        codes = links[mapping.code]
        doubled = sorted(codes[codes.duplicated()].unique())
        if doubled:
            logger.warning(
                f"{mapping.code.upper()}s the file links to more than one LEI, "
                "the first is taken",
                extra=context(module="gleif", table=mapping.table, file=label,
                              count=len(doubled), codes="|".join(doubled[:5])),
            )
        links = links.drop_duplicates(mapping.code, keep="first")
    return links.reset_index(drop=True)


def mapping_versions(mapping, snapshots):
    """The history of ``mapping`` from the files of every day.

    Parameters
    ----------
    mapping: Mapping or str
        The mapping, or its name in :data:`MAPPINGS`.
    snapshots: list of tuple
        ``(day, frame)``: the day of a file and its rows under GLEIF's names,
        in any order. ``frame`` may be a function of no arguments returning
        them, so that only one file at a time is read.

    Returns
    -------
    pandas.DataFrame
        One row per version, in ``mapping.columns``: the code and the LEI it
        was linked to, the first and the last day the link held -- the day of
        the first file that stated it, and the day before the first file that
        no longer did, or empty while the latest file still does -- the file
        it was first read from, ``YYYYMMDD``, and whether it is the latest
        version of its key, which a link GLEIF no longer states keeps.
    """
    mapping = as_mapping(mapping)
    code = mapping.code
    open_columns = [code, "lei", history.VALID_FROM, history.PUBLICATION]
    open_ = pandas.DataFrame(columns=open_columns, dtype=object)
    ended = []
    for day, frame in sorted(snapshots, key=lambda snapshot: snapshot[0]):
        label = day.strftime("%Y%m%d")
        if callable(frame):
            frame = frame()
        links = mapping_links(mapping, frame, label)
        # A link is the pair of codes whichever way the history is keyed: a MIC
        # that passes to another LEI ends the version of the old pair and
        # begins one of the new.
        merged = open_.merge(links, on=[code, "lei"], how="outer", indicator=True)
        gone = merged[merged["_merge"] == "left_only"][open_columns].copy()
        gone[history.VALID_TO] = day - timedelta(days=1)
        ended.append(gone)
        kept = merged[merged["_merge"] == "both"][open_columns]
        began = merged[merged["_merge"] == "right_only"][[code, "lei"]].copy()
        began[history.VALID_FROM] = day
        began[history.PUBLICATION] = label
        open_ = pandas.concat([kept, began], ignore_index=True)
        del merged, links, frame

    still = open_.copy()
    still[history.VALID_TO] = None
    versions = pandas.concat([*ended, still], ignore_index=True) \
        if ended else still
    versions = versions.astype({history.VALID_TO: object})
    versions = versions.sort_values([*mapping.key, history.VALID_FROM],
                                    ignore_index=True)
    versions[history.LATEST_RECORD] = \
        ~versions.duplicated(subset=list(mapping.key), keep="last")
    return versions[mapping.columns]


def mapping_history(spark, config_path, mapping):
    """The history built from every file of ``mapping`` the Bronze layer holds."""
    mapping = as_mapping(mapping)
    snapshots = [(day, (lambda path=path: pandas.read_parquet(path)))
                 for day, path in bronze_mapping_files(config_path, mapping)]
    versions = mapping_versions(mapping, snapshots)
    # Through Arrow, which takes a few million rows in seconds where a list of
    # records takes minutes; a missing date is ``None``, which Arrow reads as
    # missing.
    versions[history.VALID_FROM] = versions[history.VALID_FROM].map(_as_date)
    versions[history.VALID_TO] = versions[history.VALID_TO].map(_as_date)
    versions[history.LATEST_RECORD] = versions[history.LATEST_RECORD].astype(bool)
    key = "spark.sql.execution.arrow.pyspark.enabled"
    before = spark.conf.get(key, "false")
    spark.conf.set(key, "true")
    try:
        frame = spark.createDataFrame(versions, mapping.schema)
    finally:
        spark.conf.set(key, before)
    return frame


def _as_date(value):
    """A day as a :class:`datetime.date`, or ``None``."""
    if value is None or (not isinstance(value, date) and pandas.isna(value)):
        return None
    if isinstance(value, datetime):
        return value.date()
    return value


def write_mapping_history(spark, config_path, mapping):
    """Rebuild the history of ``mapping`` from the Bronze layer and write it.

    The Delta table is written over in one commit. A file placed into the
    landing zone by hand is brought in by :func:`import_mapping_file` first.

    Returns
    -------
    int
        The number of versions written.
    """
    from ..addressing import write_delta

    mapping = as_mapping(mapping)
    if not bronze_mapping_files(config_path, mapping):
        raise FileNotFoundError(
            f"The Bronze layer holds no {mapping.title} file in "
            f"{common.path_bronze_mapping(config_path, mapping.table)!r}."
        )
    versions = cache(mapping_history(spark, config_path, mapping))
    try:
        write_delta(versions, common.ref_silver_mapping(config_path, mapping.table),
                    mode="overwrite")
        return versions.count()
    finally:
        uncache(versions)


def update_gleif_mapping(spark, config_path, mapping, session=None):
    """Bring the history of ``mapping`` up to GLEIF's latest file.

    Every file GLEIF holds that the Bronze layer lacks is downloaded and
    imported, and the history is rebuilt from all the files the Bronze layer
    holds and written over the Delta table. The first run therefore begins
    the history with the oldest file GLEIF still holds, and every later run
    keeps what earlier ones brought in, whether or not GLEIF still holds it.

    Parameters
    ----------
    spark: pyspark.sql.session.SparkSession
        An open Spark session with Delta Lake.
    config_path: str
        Path to the configuration file, where paths are specified. This must be a yaml-file.
    mapping: Mapping or str
        The mapping, or its name in :data:`MAPPINGS`: ``"mic"``, ``"bic"`` or
        ``"permid"``.
    session: requests.Session, optional
        The session to read GLEIF's API and files with.

    Returns
    -------
    list of str
        The days of the files brought in, ``YYYYMMDD``.
    """
    mapping = as_mapping(mapping)
    common.create_directory_tree(config_path)
    with pipeline_run(logger, f"update_gleif_{mapping.table}", module="gleif",
                      layer="silver", table=mapping.table,
                      config_path=config_path) as outcome:
        held = {day for day, _ in bronze_mapping_files(config_path, mapping)}
        added = []
        for file in list_mapping_files(mapping, session=session):
            if file.day in held:
                continue
            path = download_mapping_file(config_path, mapping, file, session=session)
            import_mapping_file(config_path, mapping, path)
            added.append(file.label)
        outcome["versions"] = write_mapping_history(spark, config_path, mapping)
        outcome["imported"] = len(added)
        outcome["files"] = len(held) + len(added)
    return added


def update_gleif_mappings(spark, config_path, mappings=None, session=None):
    """Bring the history of every mapping up to GLEIF's latest file.

    A mapping that fails is logged and the others go on, since each is a
    history of its own.

    Parameters
    ----------
    mappings: list of str, optional
        The names of the mappings; every one in :data:`MAPPINGS` where left
        out.

    Returns
    -------
    dict
        For each mapping, the days of the files brought in, or the exception
        it failed with.
    """
    result = {}
    for name in mappings or list(MAPPINGS):
        try:
            result[name] = update_gleif_mapping(spark, config_path, name,
                                                session=session)
        except Exception as error:  # noqa: BLE001 - one mapping must not stop the rest
            logger.error(f"The {as_mapping(name).title} history could not be updated",
                         exc_info=True,
                         extra=context(module="gleif", table=as_mapping(name).table))
            result[name] = error
    return result


def connect_to_mapping(spark, config_path, mapping):
    """Open the history of ``mapping``, every version of every link."""
    from ..addressing import read_delta

    mapping = as_mapping(mapping)
    return read_delta(spark, common.ref_silver_mapping(config_path, mapping.table))


def mapping_held(spark, config_path, mapping):
    """Whether the history of ``mapping`` is there to read."""
    from ..addressing import delta_table_exists

    mapping = as_mapping(mapping)
    try:
        ref = common.ref_silver_mapping(config_path, mapping.table)
    except KeyError:
        return False
    return delta_table_exists(spark, ref)


def mapping_as_of(spark, config_path, mapping, day):
    """The links of ``mapping`` that held on ``day``, one row per key."""
    return history.records_as_of(connect_to_mapping(spark, config_path, mapping), day)


def current_mapping(spark, config_path, mapping):
    """The links the latest file of ``mapping`` states, one row per key."""
    from pyspark.sql import functions as F

    return connect_to_mapping(spark, config_path, mapping).where(
        F.col(history.VALID_TO).isNull())


__all__ = [
    "MAPPINGS",
    "MAPPING_API",
    "MAPPING_ATTEMPTS",
    "MAPPING_MAX_WAIT",
    "MAPPING_PAGE_SIZE",
    "Mapping",
    "MappingFile",
    "as_mapping",
    "bronze_mapping_files",
    "bronze_mapping_path",
    "connect_to_mapping",
    "current_mapping",
    "download_mapping_file",
    "import_mapping_file",
    "list_mapping_files",
    "mapping_as_of",
    "mapping_file_day",
    "mapping_held",
    "mapping_history",
    "mapping_links",
    "mapping_versions",
    "update_gleif_mapping",
    "update_gleif_mappings",
    "write_mapping_history",
]
