"""Macroeconomic monitoring for Europe: the forecasts of the World Economic Outlook.

The IMF publishes the World Economic Outlook (WEO) twice a year, in April and
in October: annual series from 1980 on, with the forecasts of the IMF's staff
for the current year and the five after it. This file collects the main ones
for the areas of the module and keeps them in a table of their own, ``weo``,
because they differ from the series of the other table in the two things that
shape it:

* a year has one value **per release**, and the earlier ones are the point --
  how a forecast moved, and how far off it was -- so nothing is replaced by a
  later release, while the other table holds each series as last published,
* they are annual, and most of what is read in them has not happened yet.

A release is named by the year and month it belongs to, ``2026-10``. The IMF
serves the current one as the dataflow ``WEO`` and a few earlier ones as
dataflows of their own (``WEO_2026_APR_VINTAGE``); older ones are not served
any more. A run therefore collects the current release and every earlier one
that is served and not held yet, and what has been collected is kept.

What the answers of the IMF's service need knowing about:

* A value is in full units whatever ``SCALE`` says: a GDP of 531 billion is
  ``531051059000`` with a scale of 9. It is not to be multiplied.
* No observation says that it is a forecast. ``LATEST_ACTUAL_ANNUAL_DATA``
  gives the last year of a series that is not one, and the years after it are
  given the status ``F``.
* A series the IMF does not have for an area, or does not know at all, is
  answered with a row without a period, not with an error.
"""

import functools
import gzip
import io
import logging
import os
import re
import traceback
from concurrent.futures import ThreadPoolExecutor

import pandas
from pyspark.sql.types import DateType, DoubleType, StringType, StructType

from ..addressing import resolve
from ..log import context, pipeline_run
from ..storage import (read_silver, replace_silver_partitions, silver_format,
                       silver_table_exists)
from .bronze import PARALLEL_REQUESTS, fetch
from .common import (COUNTRIES, EA_MD_QD_AREAS, EURO_AREA, SOURCE, _read_data_csv,
                     check_area, check_areas, create_directory_tree, path_bronze_base,
                     period_end)
from .monitor import _rows
from .parse import NORMAL, AnswerError

logger = logging.getLogger(__name__)

#: The IMF's SDMX service.
WEO_SERVICE = "https://api.imf.org/external/sdmx/2.1"

#: The dataflow of the current release. Earlier ones have one each.
WEO_DATAFLOW = "WEO"

#: The code the IMF gives the euro area. Countries have their alpha-3 code.
WEO_EURO_AREA = "G163"

#: The format asked for; the service answers in SDMX-ML where nothing is.
WEO_HEADERS = {"Accept": "application/vnd.sdmx.data+csv;version=1.0.0"}

#: The status of a forecast in the SDMX code list ``CL_OBS_STATUS``.
FORECAST = "F"

_VINTAGE = re.compile(r"IMF\.RES:(WEO_(\d{4})_([A-Z]{3})_VINTAGE)\(")
_MONTHS = ("JAN", "FEB", "MAR", "APR", "MAY", "JUN", "JUL", "AUG", "SEP", "OCT",
           "NOV", "DEC")
_RELEASE = re.compile(r"^\d{4}-(04|10)$")
_YEAR = re.compile(r"^\d{4}$")

weo_schema = StructType() \
    .add("release", StringType(), False) \
    .add("ref_area", StringType(), False) \
    .add("indicator", StringType(), False) \
    .add("time_period", StringType(), False) \
    .add("ref_date", DateType(), False) \
    .add("obs_value", DoubleType(), False) \
    .add("obs_status", StringType(), False) \
    .add("latest_actual", StringType(), True) \
    .add("unit_measure", StringType(), False) \
    .add("publication_date", DateType(), False) \
    .add("dataflow", StringType(), False) \
    .add("series_key", StringType(), False)
"""The shape of the table ``weo``: one row per release, area, indicator and year.

The columns it shares with the table of the published series mean the same
there. ``release`` is the partition column.
"""


# The catalogue
# --------------------------------------------------------------------------


@functools.lru_cache(maxsize=None)
def _weo_catalogue():
    return _read_data_csv("macromonitoringeurope_weo.csv")


def weo_indicators():
    """The series of the World Economic Outlook the module collects.

    One row per series: ``indicator``, the IMF's code; ``group``, ``name``
    and ``unit_measure``; and, for the series that can be held against a
    published one, ``counterpart``, the indicator of
    :func:`fincommons.macromonitoringeurope.indicators`, with
    ``annualisation``, how that one is made annual; see
    :func:`compare_with_weo`.
    """
    return _weo_catalogue().copy()


def weo_area_code(area):
    """The code the IMF gives an area of the table."""
    area = check_area(area)
    return WEO_EURO_AREA if area == EURO_AREA else COUNTRIES[area]


def weo_release(year, month):
    """The name of the release a month belongs to: ``2026-10``.

    The April release is named by April and the autumn one by October also
    where it came out in another month of the half-year, so that a release
    has one name and the names sort in the order of the releases.
    """
    return f"{int(year):04d}-{'04' if int(month) <= 6 else '10'}"


def check_release(release):
    """The name of a release, or a ValueError saying how one is written."""
    if not _RELEASE.match(str(release)):
        raise ValueError(f"{release!r} is not a release of the World Economic Outlook; "
                         "write 2026-04 or 2026-10")
    return str(release)


# The Bronze layer
# --------------------------------------------------------------------------


def path_bronze_weo(config_path):
    return os.path.join(path_bronze_base(config_path), "weo")


def path_bronze_weo_area(config_path, release, area):
    """The answer of the IMF for one area of one release, compressed."""
    return os.path.join(path_bronze_weo(config_path), f"release={release}",
                        f"ref_area={area}.csv.gz")


def weo_releases(config_path):
    """The releases the Bronze layer holds and the areas it holds of each.

    Returns
    -------
    dict
        Maps the name of a release to the sorted list of its areas, in the
        order of the releases.
    """
    base = path_bronze_weo(config_path)
    held = {}
    for folder in sorted(os.listdir(base)) if os.path.isdir(base) else []:
        name = folder.partition("release=")[2]
        if not _RELEASE.match(name):
            continue
        areas = sorted(m.group(1) for m in (
            re.match(r"^ref_area=([A-Z]{2})\.csv\.gz$", file)
            for file in os.listdir(os.path.join(base, folder))) if m)
        if areas:
            held[name] = areas
    return held


def _read_text(path):
    with gzip.open(path, "rt", encoding="utf-8", newline="") as handle:
        return handle.read()


def _write_text(path, text):
    # Under a temporary name first, so that a run that dies while writing
    # leaves no truncated file behind.
    os.makedirs(os.path.dirname(path), exist_ok=True)
    partial = path + ".partial"
    with gzip.open(partial, "wt", encoding="utf-8", newline="") as handle:
        handle.write(text)
    os.replace(partial, path)


def weo_url(area, dataflow=WEO_DATAFLOW):
    """The address all series of the catalogue are requested from, for an area."""
    codes = "+".join(_weo_catalogue()["indicator"])
    return f"{WEO_SERVICE}/data/IMF.RES,{dataflow}/{weo_area_code(area)}.{codes}.A"


def weo_vintages(session=None):
    """The earlier releases the IMF serves: a dict of release to dataflow."""
    status, text = fetch(f"{WEO_SERVICE}/dataflow/IMF.RES/all/all?detail=allstubs", session)
    if status != 200:
        raise AnswerError(f"the list of the dataflows was answered with {status}")
    return {weo_release(year, _MONTHS.index(month) + 1): dataflow
            for dataflow, year, month in sorted(set(_VINTAGE.findall(text)))
            if month in _MONTHS}


def parse_weo(text, area):
    """The observations of one answer of the IMF for an area.

    Rows without a period or a value are left out: they stand for a series
    the IMF does not have. An answer that is not SDMX-CSV, is of another
    area, or holds a year of a series twice is an
    :class:`~fincommons.macromonitoringeurope.AnswerError`.

    Returns
    -------
    pandas.DataFrame
        ``indicator``, ``time_period``, ``obs_value``, ``obs_status``,
        ``latest_actual``, ``publication_date`` and ``dataflow``.
    """
    columns = {"INDICATOR": "indicator", "TIME_PERIOD": "time_period",
               "OBS_VALUE": "obs_value", "LATEST_ACTUAL_ANNUAL_DATA": "latest_actual",
               "PUBLICATION_DATE": "publication_date", "DATAFLOW": "dataflow"}
    try:
        frame = pandas.read_csv(io.StringIO(text.lstrip("\ufeff")), dtype=str,
                                keep_default_na=False,
                                usecols=lambda c: c in columns or c == "COUNTRY")
    except (pandas.errors.ParserError, pandas.errors.EmptyDataError) as error:
        raise AnswerError(f"the answer cannot be read as CSV: {error}") from None
    missing = sorted((set(columns) | {"COUNTRY"}) - set(frame.columns))
    if missing:
        raise AnswerError(f"the answer has no {' and no '.join(missing)} column")
    frame = frame.apply(lambda s: s.str.strip())
    frame = frame[(frame["TIME_PERIOD"] != "") & (frame["OBS_VALUE"] != "")]
    other = sorted(set(frame["COUNTRY"]) - {weo_area_code(area)})
    if other:
        raise AnswerError(f"the answer is of {', '.join(other[:3])}, not of {area}")
    frame = frame[list(columns)].rename(columns=columns).reset_index(drop=True)
    bad = frame.loc[~frame["time_period"].str.match(_YEAR), "time_period"]
    if len(bad):
        raise AnswerError(f"the answer has a period that is not a year: {bad.iloc[0]!r}")
    if frame.duplicated(["indicator", "time_period"]).any():
        raise AnswerError("the answer holds a year of a series more than once")
    values = pandas.to_numeric(frame["obs_value"], errors="coerce")
    if values.isna().any():
        raise AnswerError(f"the answer has values that are not numbers: "
                          f"{frame.loc[values.isna(), 'obs_value'].iloc[0]!r}")
    frame["obs_value"] = values.astype(float)
    published = pandas.to_datetime(frame["publication_date"].str[:10], format="%Y-%m-%d",
                                   errors="coerce")
    if published.isna().any():
        raise AnswerError("the answer does not say when the release was published")
    frame["publication_date"] = published.dt.date
    # Where a series does not say which year its last actual one is, the
    # year of the release is the first that cannot be known in full.
    actual = pandas.to_numeric(
        frame["latest_actual"].where(frame["latest_actual"].str.match(_YEAR)), errors="coerce")
    actual = actual.fillna(published.dt.year - 1)
    forecast = frame["time_period"].astype(int) > actual
    frame["obs_status"] = [FORECAST if f else NORMAL for f in forecast]
    return frame


def _collect_area(config_path, area, session, release=None, dataflow=WEO_DATAFLOW):
    """Collect one area of the current release, or of a named earlier one."""
    url = weo_url(area, dataflow)
    entry = {"area": area, "url": url, "release": release, "message": None, "series": set()}
    try:
        status, text = fetch(url, session, headers=WEO_HEADERS)
        if status != 200:
            raise AnswerError(f"the IMF answered with {status}: {text[:200].strip()}")
        rows = parse_weo(text, area)
        if rows.empty:
            return dict(entry, status="unavailable")
        if release is None:
            published = max(rows["publication_date"])
            release = weo_release(published.year, published.month)
        entry.update(release=release, series=set(rows["indicator"]))
        path = path_bronze_weo_area(config_path, release, area)
        if os.path.exists(path):
            try:
                if _read_text(path) == text:
                    return dict(entry, status="unchanged")
            except (OSError, EOFError, UnicodeDecodeError):
                pass    # a damaged file is replaced
        _write_text(path, text)
        return dict(entry, status="collected")
    except Exception as error:  # noqa: BLE001 -- one area must not stop the others
        logger.error("An area of the World Economic Outlook could not be collected\n%s",
                     traceback.format_exc(),
                     extra=context(module=SOURCE, area=area, url=url))
        return dict(entry, status="failed", message=f"{type(error).__name__}: {error}")


def _dropped(config_path, entry):
    """The series of an area the release before had and this one does not."""
    earlier = [r for r, areas in weo_releases(config_path).items()
               if r < entry["release"] and entry["area"] in areas]
    if not earlier:
        return []
    path = path_bronze_weo_area(config_path, earlier[-1], entry["area"])
    try:
        before = set(parse_weo(_read_text(path), entry["area"])["indicator"])
    except (AnswerError, OSError, EOFError, UnicodeDecodeError):
        return []   # the Silver stage reports a file that cannot be read
    known = set(_weo_catalogue()["indicator"])
    return sorted((before & known) - entry["series"])


def update_bronze_weo(config_path, areas=EA_MD_QD_AREAS, vintages=True, session=None):
    """Collect the World Economic Outlook for some areas into the Bronze layer.

    The current release is requested on every run, one request per area, and
    its file replaced where the answer changed, since the IMF corrects a
    release after it is out. An earlier release is requested once: a file the
    layer holds of it is never touched again.

    Parameters
    ----------
    config_path: str
        Path to the configuration file, where paths are specified. This must be a yaml-file.
    areas: str or list of str
        The areas, see :func:`fincommons.macromonitoringeurope.check_area`.
    vintages: bool
        Collect the earlier releases the IMF serves as well, where the layer
        does not hold them.
    session: requests.Session, optional
        The session the requests go through; a new connection each where
        left out.

    Returns
    -------
    dict
        The outcome: ``collected``, ``unchanged``, ``unavailable`` and
        ``failed`` count areas of a release, ``failed_sources`` names the
        failed ones as ``bronze/weo/<release>/<area>``, ``releases`` names
        those with a new file, and ``dropped`` names, as
        ``<area>/<indicator>``, the series the release before had and the
        current one does not -- which is how a code the IMF renamed shows.
    """
    areas = check_areas(areas)
    with pipeline_run(logger, "update_bronze_weo", module=SOURCE,
                      areas=",".join(areas)) as outcome:
        outcome.update(collected=0, unchanged=0, unavailable=0, failed=0,
                       failed_sources=[], releases=[], dropped=[])

        def run(jobs):
            with ThreadPoolExecutor(PARALLEL_REQUESTS) as pool:
                entries = list(pool.map(
                    lambda job: _collect_area(config_path, job[0], session, *job[1:]), jobs))
            for entry in entries:
                outcome[entry["status"]] += 1
                if entry["status"] == "failed":
                    outcome["failed_sources"].append(
                        f"bronze/weo/{entry['release'] or 'current'}/{entry['area']}")
                elif entry["status"] == "collected" \
                        and entry["release"] not in outcome["releases"]:
                    outcome["releases"].append(entry["release"])
            return entries

        # The current release first: its answer says which one it is, and an
        # earlier dataflow of the same release is then not asked for.
        current = run([(area,) for area in areas])
        if vintages:
            try:
                served = weo_vintages(session)
            except Exception as error:  # noqa: BLE001 -- the current release is in already
                outcome["failed"] += 1
                outcome["failed_sources"].append("bronze/weo/vintages")
                logger.error("The earlier releases could not be listed\n%s",
                             traceback.format_exc(),
                             extra=context(module=SOURCE, message=str(error)))
                served = {}
            run([(area, release, dataflow) for release, dataflow in sorted(served.items())
                 for area in areas
                 if not os.path.exists(path_bronze_weo_area(config_path, release, area))])
        for entry in current:
            if entry["status"] == "collected":
                outcome["dropped"] += [f"{entry['area']}/{name}"
                                       for name in _dropped(config_path, entry)]
        if outcome["dropped"]:
            logger.warning("The current release has no values for series the one before had",
                           extra=context(module=SOURCE, series=",".join(outcome["dropped"])))
        outcome["releases"].sort()
    return outcome


# The Silver layer
# --------------------------------------------------------------------------


def ref_silver_weo(config_path):
    """Where the table of the World Economic Outlook lives."""
    return resolve(config_path, "macromonitoringeurope", "silver", "weo")


def path_silver_weo(config_path):
    """Path of the table, ``None`` where it is addressed by catalogue name."""
    return ref_silver_weo(config_path).path


def connect_to_weo(spark, config_path):
    """Opens the table of the World Economic Outlook in the Silver layer.

    One row per release, area, indicator and year; see :data:`weo_schema`.
    **Filter on** ``release``, since every release holds the whole history:
    without it a year is there once for each. :func:`weo_panel`,
    :func:`compare_with_weo` and :func:`weo_revisions` do so themselves.

    Examples
    --------
    >>> weo = connect_to_weo(spark, "paths.yaml")
    >>> weo.filter("release = '2026-10' AND ref_area = 'AT' AND indicator = 'NGDP_RPCH'").show()
    """
    return read_silver(spark, ref_silver_weo(config_path)).select(*weo_schema.names)


def weo_rows(config_path, release, area):
    """The rows of the table for one area of a release, from its file."""
    rows = parse_weo(_read_text(path_bronze_weo_area(config_path, release, area)), area)
    units = _weo_catalogue().set_index("indicator")["unit_measure"]
    rows = rows[rows["indicator"].isin(units.index)].copy()
    rows["release"] = release
    rows["ref_area"] = area
    rows["ref_date"] = rows["time_period"].map(period_end)
    rows["unit_measure"] = rows["indicator"].map(units)
    rows["latest_actual"] = rows["latest_actual"].astype(object).where(
        rows["latest_actual"] != "", None)
    rows["series_key"] = weo_area_code(area) + "." + rows["indicator"] + ".A"
    return rows[weo_schema.names].reset_index(drop=True)


def update_silver_weo(spark, config_path, releases=None, file_format=None):
    """Rebuild the partitions of some releases from the Bronze layer.

    A partition is rebuilt from the files of every area the layer holds of
    the release. Where one of them cannot be read the partition is left as it
    was, so that a damaged file does not take an area out of the table.

    Parameters
    ----------
    spark: pyspark.sql.session.SparkSession
        An active Spark session.
    config_path: str
        Path to the configuration file, where paths are specified. This must be a yaml-file.
    releases: list of str, optional
        The releases, ``"2026-10"``; every one the Bronze layer holds where
        left out.
    file_format: str, optional
        Format of the table, ``'parquet'`` or ``'delta'``. Where it is left
        out the configuration file and the table on disk decide.

    Returns
    -------
    dict
        The outcome: ``rows`` written, ``releases`` rebuilt, and ``failed``
        and ``failed_sources`` for the files that could not be read, named
        ``silver/weo/<release>/<area>``.
    """
    held = weo_releases(config_path)
    if releases is None:
        releases = list(held)
    else:
        releases = [releases] if isinstance(releases, str) else list(releases)
        releases = sorted({check_release(r) for r in releases})
    ref = ref_silver_weo(config_path)
    file_format = silver_format(ref, file_format)
    with pipeline_run(logger, "update_silver_weo", module=SOURCE,
                      releases=",".join(releases), file_format=file_format) as outcome:
        outcome.update(rows=0, releases=[], failed=0, failed_sources=[])
        frames = []
        for release in releases:
            parts, failed = [], []
            for area in held.get(release, []):
                try:
                    parts.append(weo_rows(config_path, release, area))
                except (AnswerError, OSError, EOFError, UnicodeDecodeError):
                    failed.append(f"silver/weo/{release}/{area}")
                    logger.error("A file of the Bronze layer cannot be read, its release is "
                                 "left as it was in the table\n%s", traceback.format_exc(),
                                 extra=context(module=SOURCE, area=area, release=release))
            outcome["failed"] += len(failed)
            outcome["failed_sources"] += failed
            if parts and not failed:
                frames += parts
                outcome["releases"].append(release)
        if frames:
            rows = pandas.concat(frames, ignore_index=True)
            # As in the table of the published series: Spark takes plain
            # Python text, not the Arrow-backed columns of pandas 3.
            rows = rows.astype({c: object for c in rows.columns
                                if pandas.api.types.is_string_dtype(rows[c])})
            rows["latest_actual"] = rows["latest_actual"].where(
                rows["latest_actual"].notna(), None)
            df = spark.createDataFrame(rows, schema=weo_schema)
            replace_silver_partitions(df, ref, "release", outcome["releases"], file_format)
            outcome["rows"] = len(rows)
    return outcome


def update_weo(spark, config_path, areas=EA_MD_QD_AREAS, vintages=True, file_format=None):
    """Brings the table of the World Economic Outlook up to date.

    Collects the current release for the areas, and the earlier ones the IMF
    still serves where the Bronze layer does not hold them, and rebuilds the
    releases of the table that changed or are not in it yet. The IMF
    publishes in April and October; a run in between asks for the current
    release again and, where nothing was corrected, writes nothing.

    It is a call of its own and not part of
    :func:`fincommons.macromonitoringeurope.update_macromonitoringeurope`. An
    area that fails is set aside and counted, as there.

    Parameters
    ----------
    spark: pyspark.sql.session.SparkSession
        An active Spark session.
    config_path: str
        Path to the configuration file, where paths are specified. This must be a yaml-file.
    areas: str or list of str
        The areas; the euro area and the ten countries of EA-MD-QD where
        left out.
    vintages: bool
        Collect the earlier releases as well.
    file_format: str, optional
        Format of the Silver table, ``'parquet'`` or ``'delta'``.

    Returns
    -------
    dict
        The outcome of :func:`update_bronze_weo` with the ``rows`` written,
        the ``releases`` rebuilt, and the failures of the two layers together.

    Examples
    --------
    >>> outcome = update_weo(spark, "paths.yaml", areas=["EA", "AT"])
    >>> outcome["failed"]
    0
    """
    areas = check_areas(areas)
    ref = ref_silver_weo(config_path)
    file_format = silver_format(ref, file_format)
    with pipeline_run(logger, "update_weo", module=SOURCE, config_path=config_path,
                      areas=",".join(areas), file_format=file_format) as outcome:
        create_directory_tree(config_path)
        bronze = update_bronze_weo(config_path, areas, vintages)
        # An area of a release that is held but not in the table was collected
        # by a run that did not get as far as the table.
        inside = set()
        if silver_table_exists(spark, ref):
            inside = {(r.release, r.ref_area) for r in connect_to_weo(spark, config_path)
                      .select("release", "ref_area").distinct().collect()}
        waiting = {release for release, held in weo_releases(config_path).items()
                   if any((release, area) not in inside for area in held)}
        silver = update_silver_weo(spark, config_path,
                                   sorted(waiting | set(bronze["releases"])), file_format)
        outcome.update(bronze)
        outcome["rows"] = silver["rows"]
        outcome["releases"] = silver["releases"]
        outcome["failed"] = bronze["failed"] + silver["failed"]
        outcome["failed_sources"] = bronze["failed_sources"] + silver["failed_sources"]
        if outcome["failed"]:
            logger.warning("Parts of the World Economic Outlook were set aside, the run did "
                           "not update them",
                           extra=context(module=SOURCE, stage="update_weo",
                                         failed=outcome["failed"],
                                         sources=",".join(outcome["failed_sources"])))
    return outcome


# Reading the forecasts
# --------------------------------------------------------------------------


def _release_rows(weo, area, release):
    rows = _rows(weo, area)
    if release is not None:
        release = check_release(release)
    elif len(rows):
        release = rows["release"].max()
    return rows[rows["release"] == release]


def weo_panel(weo, area, release=None):
    """The series of one area in one release: one column per indicator, one row per year.

    Parameters
    ----------
    weo: pyspark.sql.DataFrame or pandas.DataFrame
        The table, as :func:`connect_to_weo` opens it.
    area: str
        The area, see :func:`fincommons.macromonitoringeurope.check_area`.
    release: str, optional
        The release, ``"2026-10"``; the latest one held of the area where
        left out.

    Returns
    -------
    pandas.DataFrame
        Indexed by ``pandas.Period`` of a year, the columns in the order of
        the catalogue.
    """
    rows = _release_rows(weo, area, release)
    if rows.empty:
        return pandas.DataFrame()
    frame = rows.pivot(index="time_period", columns="indicator", values="obs_value")
    frame.index = pandas.PeriodIndex(frame.index, freq="Y", name="time_period")
    frame.columns.name = None
    return frame[[c for c in _weo_catalogue()["indicator"] if c in frame.columns]]


def _annual(series, periods, how):
    """A monthly or quarterly series made annual, over its complete years.

    ``series`` is indexed by date and ``periods`` is how many observations a
    year has. ``growth_of_mean`` is the percent change of the average year on
    year -- for a flow the same as that of the sum --, ``growth_of_last``
    that of the last observation of the year, ``mean`` the average itself.
    """
    years = series.groupby(series.index.year)
    level = years.last() if how == "growth_of_last" else years.mean()
    level = level.where(years.count() == periods)
    if how == "mean":
        return level.dropna()
    if level.empty:
        return level
    level = level.reindex(range(level.index.min(), level.index.max() + 1))
    return (100 * (level / level.shift(1) - 1)).dropna()


def compare_with_weo(data, weo, area, release=None):
    """The forecasts of one area beside what the published series show.

    For each series of the World Economic Outlook with a counterpart among
    the published ones -- real GDP, exports, imports, consumer prices and
    unemployment, see :func:`weo_indicators` -- the published one is made
    annual and put next to it. A year counts only where all its months or
    quarters are published.

    **The two are not the same statistic.** The IMF takes its actual years
    from the national source, which may be a consumer price index of the
    country rather than the harmonised one, or accounts that are not adjusted
    for calendar effects. ``difference`` in a year that is not a forecast
    shows how far apart the definitions are, and is what a difference in a
    forecast year is to be read against.

    Parameters
    ----------
    data: pyspark.sql.DataFrame or pandas.DataFrame
        The table of the published series, as
        :func:`fincommons.macromonitoringeurope.connect_to_macromonitoringeurope`
        opens it.
    weo: pyspark.sql.DataFrame or pandas.DataFrame
        The table of the World Economic Outlook, as :func:`connect_to_weo`
        opens it.
    area: str
        The area.
    release: str, optional
        The release; the latest one held of the area where left out.

    Returns
    -------
    pandas.DataFrame
        One row per series and year of the release: ``release``,
        ``indicator``, ``name``, ``time_period``, ``forecast`` (whether the
        IMF's value is one), ``weo``, ``counterpart``, ``observed`` (empty
        where the year is not complete) and ``difference``, ``observed``
        less ``weo``, in percentage points.
    """
    forecasts = _release_rows(weo, area, release)
    published = _rows(data, area)
    out = []
    for meta in _weo_catalogue().query("counterpart != ''").itertuples():
        rows = forecasts[forecasts["indicator"] == meta.indicator].sort_values("time_period")
        if rows.empty:
            continue
        obs = published[published["indicator"] == meta.counterpart].sort_values("ref_date")
        observed = {}
        if len(obs):
            series = pandas.Series(obs["obs_value"].values,
                                   index=pandas.DatetimeIndex(obs["ref_date"]))
            observed = _annual(series, 12 if obs["freq"].iloc[0] == "M" else 4,
                               meta.annualisation).to_dict()
        frame = pandas.DataFrame({
            "release": rows["release"].values, "indicator": meta.indicator,
            "name": meta.name, "time_period": rows["time_period"].values,
            "forecast": (rows["obs_status"] == FORECAST).values,
            "weo": rows["obs_value"].values, "counterpart": meta.counterpart,
            "observed": [observed.get(int(y), float("nan")) for y in rows["time_period"]]})
        frame["difference"] = frame["observed"] - frame["weo"]
        out.append(frame)
    columns = ["release", "indicator", "name", "time_period", "forecast", "weo",
               "counterpart", "observed", "difference"]
    return pandas.concat(out, ignore_index=True)[columns] if out \
        else pandas.DataFrame(columns=columns)


def weo_revisions(weo, area, indicators=None, forecasts_only=True):
    """How the values of an area moved from release to release.

    Parameters
    ----------
    weo: pyspark.sql.DataFrame or pandas.DataFrame
        The table, as :func:`connect_to_weo` opens it.
    area: str
        The area.
    indicators: str or list of str, optional
        Keep these series only.
    forecasts_only: bool
        Keep the years that are a forecast in at least one release held.

    Returns
    -------
    pandas.DataFrame
        One row per ``indicator`` and ``time_period`` (the index), one column
        per release in their order, and ``revision``, the latest release less
        the one before it, empty where only one is held.
    """
    rows = _rows(weo, area)
    names = list(_weo_catalogue()["indicator"])
    if indicators is not None:
        wanted = [indicators] if isinstance(indicators, str) else list(indicators)
        unknown = sorted(set(wanted) - set(names))
        if unknown:
            raise ValueError(f"not a series of the catalogue: {', '.join(unknown)}")
        names = [n for n in names if n in wanted]
    rows = rows[rows["indicator"].isin(names)]
    if rows.empty:
        return pandas.DataFrame()
    key = ["indicator", "time_period"]
    frame = rows.pivot(index=key, columns="release", values="obs_value")
    frame = frame[sorted(frame.columns)]
    frame.columns.name = None
    if forecasts_only:
        ahead = rows[rows["obs_status"] == FORECAST].set_index(key).index
        frame = frame[frame.index.isin(ahead)]
    releases = list(frame.columns)
    frame["revision"] = frame[releases[-1]] - frame[releases[-2]] if len(releases) > 1 \
        else float("nan")
    order = {name: i for i, name in enumerate(names)}
    return frame.sort_index(key=lambda level: level.map(order)
                            if level.name == "indicator" else level)


__all__ = ["FORECAST", "WEO_DATAFLOW", "WEO_EURO_AREA", "WEO_HEADERS", "WEO_SERVICE",
           "check_release", "compare_with_weo", "connect_to_weo", "parse_weo",
           "path_bronze_weo", "path_bronze_weo_area", "path_silver_weo", "ref_silver_weo",
           "update_bronze_weo", "update_silver_weo", "update_weo", "weo_area_code",
           "weo_indicators", "weo_panel", "weo_release", "weo_releases", "weo_revisions",
           "weo_rows", "weo_schema", "weo_url", "weo_vintages"]
