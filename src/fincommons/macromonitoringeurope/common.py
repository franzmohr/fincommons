"""Macroeconomic monitoring for Europe: the layout of the data lake and the catalogue.

The Bronze and the Silver layer are addressed through
:mod:`fincommons.addressing`, which reads the ``macromonitoringeurope``
section of the configuration file, so that the same code runs against a
local directory tree, against a Unity Catalog volume and against a schema in
a catalogue::

    macromonitoringeurope:
        bronze: /data/macromonitoringeurope/bronze
        silver: /data/macromonitoringeurope/silver

The Bronze layer holds one folder per area -- a country or the euro area --
with one file per series: the SDMX-CSV answer of the publisher, byte for
byte, and beside them ``_collection.json``, which records for every series of
the area what was asked, where, and what came back. The Silver layer holds
one table, ``macromonitoringeurope``, with every observation of every series
in the shape of an SDMX-CSV file, partitioned by ``ref_area``.

**Nothing is kept as history.** A run replaces the files of the areas it
collects and the partitions of those areas in the Silver table, so both hold
the series as the publishers last published them. A revision of a past
quarter overwrites the value the table held for it. A run that fails to reach
a publisher keeps the file it collected before, so that a failed download
does not empty a series.

The catalogue
-------------

Which series exist, where each comes from and how it is treated is stated in
one file shipped with the package, ``macromonitoringeurope_indicators.csv``,
read by :func:`indicators`. Its rows cover the series of the EA-MD-QD
database of Barigozzi, Lissona and Tonni (2024), each mapped to the dataflow
and key of the SDMX service that publishes it, together with the inputs of the
series the module computes. One row is one series, the same for every area:

``indicator``
    the identifier, the EA-MD-QD mnemonic where there is one (``GDP``,
    ``HICPOV``), with an underscore where EA-MD-QD has a dot (``TASS_SDB``),
``group``
    the EA-MD-QD group (``NA`` national accounts, ``LMI`` labour market,
    ``CRED`` credit aggregates, ``LC`` labour costs, ``FM`` financial
    markets, ``IR`` interest rates, ``IPT`` industrial production and
    turnover, ``PR`` prices, ``CONF`` confidence, ``MA`` monetary
    aggregates), or ``INPUT`` for a series that only feeds a computed one,
``freq``
    ``M`` or ``Q``, as the SDMX code list ``CL_FREQ`` has them,
``class``
    the EA-MD-QD class: ``R`` real, ``N`` nominal, ``F`` financial, ``C``
    confidence,
``tcode_light``, ``tcode_heavy``, ``tcode_blt``
    the EA-MD-QD transformation codes of its three sets for the euro area:
    light, the baseline, which keeps unemployment and interest rates in
    levels; heavy, which differences both; and BLT, which differences
    unemployment only; see
    :data:`fincommons.macromonitoringeurope.TRANSFORMATIONS`. A country of
    EA-MD-QD has codes of its own for a few series, which
    :func:`transformation_codes` gives,
``tcode_source``
    ``release`` where the codes and the aggregation are those of the
    EA-MD-QD release files, ``assumed`` for the series EA-MD-QD does not have,
``aggregation``
    how a monthly series becomes a quarterly one: ``mean`` or ``sum``, as
    the EA-MD-QD files state,
``unit_measure``, ``adjustment``
    the unit as the publisher codes it and the seasonal adjustment as the
    SDMX code list ``CL_ADJUSTMENT`` codes it (``N`` neither, ``S``
    seasonally, ``Y`` seasonally and calendar adjusted),
``agency``, ``dataflow``, ``version``, ``key``
    the SDMX maintenance agency, dataflow and version and the series key,
    with ``{area}`` where the area goes,
``euro_area``
    the code the publisher gives the euro area in that dataflow, which is
    not the same everywhere,
``areas``
    the areas a series exists for where it is not every one, joined by
    ``+`` (the money market rates and the money stock, for instance, exist
    for the euro area only),
``formula``
    for a computed series, the expression of other indicators it is
    computed from,
``ea_md_qd``
    whether the series is one of EA-MD-QD.
"""

import calendar
import datetime
import functools
import json
import os
import re
from importlib import resources

import pandas
from pyspark.sql.types import DateType, DoubleType, StringType, StructType

from ..addressing import resolve
from ..storage import make_directory, read_silver

#: The name the module is given in log records and messages.
SOURCE = "macromonitoringeurope"

#: How long a request waits for a publisher, in seconds, before giving up.
HTTP_TIMEOUT = 120

#: The user agent a request sends.
USER_AGENT = "fincommons"

#: The address of each publisher's SDMX REST service for one series, in
#: SDMX-CSV. ``{flow}``, ``{version}`` and ``{key}`` are filled from the
#: catalogue. Eurostat and the BIS are addressed by dataflow alone, the OECD
#: by agency, dataflow and version.
SERVICES = {
    "ESTAT": ("https://ec.europa.eu/eurostat/api/dissemination/sdmx/2.1/data/"
              "{flow}/{key}?format=SDMX-CSV"),
    "ECB": "https://data-api.ecb.europa.eu/service/data/{flow}/{key}?format=csvdata",
    "OECD": ("https://sdmx.oecd.org/public/rest/data/{agency},{flow},{version}/"
             "{key}?format=csvfile"),
    "BIS": "https://stats.bis.org/api/v1/data/{flow}/{key}?format=csv",
}

#: The agency of the series the module computes itself. They have no
#: publisher, and their ``dataflow`` names the computation.
COMPUTED = "FINCOMMONS"

#: The areas of EA-MD-QD: the euro area and its ten largest members.
EA_MD_QD_AREAS = ("EA", "AT", "BE", "DE", "GR", "ES", "FR", "IE", "IT", "NL", "PT")

#: The countries a series can be asked for, by their ISO 3166-1 alpha-2 code,
#: with the alpha-3 code the OECD uses. Every member of the European Union,
#: the members of the EEA and Switzerland and the United Kingdom: Eurostat
#: publishes most of the series for all of them. Which series a publisher
#: has for a country is learnt from its answer, not stated here.
COUNTRIES = {
    "AT": "AUT", "BE": "BEL", "BG": "BGR", "CY": "CYP", "CZ": "CZE",
    "DE": "DEU", "DK": "DNK", "EE": "EST", "ES": "ESP", "FI": "FIN",
    "FR": "FRA", "GR": "GRC", "HR": "HRV", "HU": "HUN", "IE": "IRL",
    "IT": "ITA", "LT": "LTU", "LU": "LUX", "LV": "LVA", "MT": "MLT",
    "NL": "NLD", "PL": "POL", "PT": "PRT", "RO": "ROU", "SE": "SWE",
    "SI": "SVN", "SK": "SVK", "IS": "ISL", "LI": "LIE", "NO": "NOR",
    "CH": "CHE", "GB": "GBR",
}

#: The euro area. The table codes it ``EA``, as Eurostat's code list of
#: areas does; which composition a series covers is in its ``series_key``.
EURO_AREA = "EA"

#: Other names an area is accepted under: Eurostat's codes for Greece and
#: the United Kingdom, and the SDMX code of the euro area.
AREA_ALIASES = {"EL": "GR", "UK": "GB", "U2": EURO_AREA, "EA20": EURO_AREA,
                "EA21": EURO_AREA, "EZ": EURO_AREA}


silver_schema = StructType() \
    .add("ref_area", StringType(), False) \
    .add("indicator", StringType(), False) \
    .add("freq", StringType(), False) \
    .add("time_period", StringType(), False) \
    .add("ref_date", DateType(), False) \
    .add("obs_value", DoubleType(), False) \
    .add("obs_status", StringType(), False) \
    .add("unit_measure", StringType(), False) \
    .add("adjustment", StringType(), False) \
    .add("dataflow", StringType(), False) \
    .add("series_key", StringType(), False)
"""The shape of the Silver table: one row per area, indicator and period.

The columns are the concepts of an SDMX-CSV file, named in snake case as the
package names columns: ``ref_area``, ``freq``, ``time_period``,
``obs_value``, ``obs_status``, ``unit_measure`` and ``adjustment`` are the
SDMX concepts ``REF_AREA``, ``FREQ``, ``TIME_PERIOD``, ``OBS_VALUE``,
``OBS_STATUS``, ``UNIT_MEASURE`` and ``ADJUSTMENT``; ``dataflow`` and
``series_key`` say, in SDMX notation, which series of which publisher the row
comes from. ``indicator`` is the series of the catalogue, and ``ref_date``,
the last day of the period, is added so that the table can be joined by date.
No column is ever null: a period without an observation has no row.
"""


# The catalogue
# --------------------------------------------------------------------------


#: The columns of the catalogue, in order.
COLUMNS_CATALOGUE = ["indicator", "group", "name", "freq", "class", "tcode_light",
                     "tcode_heavy", "tcode_blt", "tcode_source", "aggregation",
                     "unit_measure", "adjustment", "agency", "dataflow", "version", "key",
                     "euro_area", "areas", "formula", "ea_md_qd"]

#: The columns of the catalogue that hold a transformation code, by set.
TRANSFORMATION_SETS = {"light": "tcode_light", "heavy": "tcode_heavy", "blt": "tcode_blt"}


def _read_data_csv(name):
    from io import StringIO
    text = resources.files("fincommons").joinpath("data", name).read_text(encoding="utf-8")
    return pandas.read_csv(StringIO(text), dtype=str, keep_default_na=False)


@functools.lru_cache(maxsize=None)
def _catalogue():
    frame = _read_data_csv("macromonitoringeurope_indicators.csv")
    for column in TRANSFORMATION_SETS.values():
        frame[column] = frame[column].astype(int)
    frame["ea_md_qd"] = frame["ea_md_qd"] == "true"
    return frame


@functools.lru_cache(maxsize=None)
def _area_codes():
    frame = _read_data_csv("macromonitoringeurope_tcodes.csv")
    for column in TRANSFORMATION_SETS.values():
        frame[column] = frame[column].astype(int)
    return frame


def indicators(group=None, ea_md_qd=None, config_path=None):
    """The catalogue of the series, one row per indicator, as a pandas frame.

    See the documentation of :mod:`fincommons.macromonitoringeurope.common`
    for its columns.

    Parameters
    ----------
    group: str or list of str, optional
        Keep the indicators of these groups only (``"NA"``,
        ``["PR", "CONF"]``).
    ea_md_qd: bool, optional
        Keep the indicators of EA-MD-QD (``True``) or the others
        (``False``) only.
    config_path: str, optional
        Add the indicators the internal data set defines, read from the
        Bronze layer this configuration file names; see
        :mod:`fincommons.macromonitoringeurope.internal`. They have the
        agency ``INTERNAL``, and a description there of an indicator of the
        catalogue replaces the catalogue's.

    Examples
    --------
    >>> indicators("PR")[["indicator", "name", "dataflow"]].head(2)
    """
    frame = _catalogue().copy()
    if config_path is not None:
        from .internal import read_internal_indicators
        own = read_internal_indicators(config_path)
        if len(own):
            # A description of an indicator of the catalogue replaces it.
            frame = pandas.concat([frame, own[frame.columns]], ignore_index=True) \
                .drop_duplicates("indicator", keep="last")
    if group is not None:
        groups = [group] if isinstance(group, str) else list(group)
        frame = frame[frame["group"].isin(groups)]
    if ea_md_qd is not None:
        frame = frame[frame["ea_md_qd"] == ea_md_qd]
    return frame.reset_index(drop=True)


def transformation_codes(area, transformation="light", catalogue=None):
    """The EA-MD-QD transformation code of every indicator for an area.

    A country of EA-MD-QD has codes of its own for a few series -- the
    release chose them by unit-root tests country by country -- and those
    are the codes returned for it. Every other area, and every series
    EA-MD-QD does not have, takes the code of the catalogue, which is the
    euro area's.

    Parameters
    ----------
    area: str
        The area, see :func:`check_area`.
    transformation: str
        The set: ``"light"``, the baseline of EA-MD-QD, ``"heavy"`` or
        ``"blt"``.
    catalogue: pandas.DataFrame, optional
        The catalogue to take the codes from; :func:`indicators` where left
        out.

    Returns
    -------
    pandas.Series
        The code, indexed by indicator.
    """
    if transformation not in TRANSFORMATION_SETS:
        raise ValueError(f"transformation is one of {', '.join(TRANSFORMATION_SETS)}, "
                         f"not {transformation!r}")
    column = TRANSFORMATION_SETS[transformation]
    catalogue = indicators() if catalogue is None else catalogue
    codes = catalogue.set_index("indicator")[column].astype(int)
    own = _area_codes()
    own = own[own["ref_area"] == check_area(area)].set_index("indicator")[column]
    own = own[own.index.isin(codes.index)]
    codes.loc[own.index] = own.astype(int)
    return codes


def check_area(area):
    """The code the table gives an area, or a ValueError naming the ones known.

    An area is a country, by its ISO 3166-1 alpha-2 code, or the euro area,
    ``EA``. Eurostat's ``EL`` for Greece and ``UK`` for the United Kingdom
    and the SDMX ``U2`` for the euro area are accepted as well, and so is
    lower case.
    """
    code = str(area).strip().upper()
    code = AREA_ALIASES.get(code, code)
    if code != EURO_AREA and code not in COUNTRIES:
        raise ValueError(
            f"area {area!r} is not known; use the ISO 3166-1 alpha-2 code of a "
            f"country ({', '.join(sorted(COUNTRIES))}) or {EURO_AREA} for the euro area")
    return code


def check_areas(areas):
    """The codes of a list of areas, or of one area, without repetitions."""
    if isinstance(areas, str):
        areas = [areas]
    checked = []
    for area in areas:
        code = check_area(area)
        if code not in checked:
            checked.append(code)
    if not checked:
        raise ValueError("no area was given")
    return checked


def area_code(agency, area, euro_area):
    """The code a publisher gives an area in its keys.

    Eurostat writes Greece as ``EL`` and the United Kingdom as ``UK``, the
    OECD writes every country with its alpha-3 code, and each gives the euro
    area a code of its own, stated per series by the catalogue's
    ``euro_area``.
    """
    if area == EURO_AREA:
        return euro_area
    if agency == "ESTAT":
        return {"GR": "EL", "GB": "UK"}.get(area, area)
    if agency.startswith("OECD"):
        return COUNTRIES[area]
    return area


def applies_to(row, area):
    """Whether a series of the catalogue exists for an area at all."""
    areas = row["areas"]
    return not areas or area in areas.split("+")


def series_key(row, area):
    """The key of a series for an area, as the publisher writes it."""
    return row["key"].replace("{area}", area_code(row["agency"], area, row["euro_area"]))


def dataflow_id(row):
    """The dataflow of a series in SDMX-CSV notation, ``AGENCY:ID(VERSION)``."""
    return f"{row['agency']}:{row['dataflow']}({row['version']})"


def request_url(row, area):
    """The address a series of the catalogue is requested from, for an area."""
    service = "OECD" if row["agency"].startswith("OECD") else row["agency"]
    return SERVICES[service].format(flow=row["dataflow"], version=row["version"],
                                    agency=row["agency"], key=series_key(row, area))


# Periods
# --------------------------------------------------------------------------

_PERIOD = re.compile(r"^(\d{4})(?:-(?:(Q)([1-4])|(S)([12])|(\d{2}))(?:-(\d{2}))?)?$")


def period_end(time_period):
    """The last day of an SDMX time period, as a date.

    ``2024`` is 31 December 2024, ``2024-S1`` 30 June, ``2024-Q1`` 31 March,
    ``2024-02`` 29 February and ``2024-02-15`` that day. Anything else is a
    ValueError, since a period the table cannot date is one it cannot hold.
    """
    match = _PERIOD.match(str(time_period).strip())
    if not match:
        raise ValueError(f"{time_period!r} is not an SDMX time period")
    year = int(match.group(1))
    if match.group(2):
        month = 3 * int(match.group(3))
    elif match.group(4):
        month = 6 * int(match.group(5))
    elif match.group(6):
        month = int(match.group(6))
        if match.group(7):
            return datetime.date(year, month, int(match.group(7)))
    else:
        month = 12
    return datetime.date(year, month, calendar.monthrange(year, month)[1])


# The Bronze layer
# --------------------------------------------------------------------------


def path_bronze_base(config_path):
    return resolve(config_path, "macromonitoringeurope", "bronze").path


def path_bronze_area(config_path, area):
    """The folder of one area: one SDMX-CSV file per series."""
    return os.path.join(path_bronze_base(config_path), f"ref_area={area}")


def path_bronze_series(config_path, area, indicator):
    """The answer of the publisher for one series of one area."""
    return os.path.join(path_bronze_area(config_path, area), f"{indicator}.csv")


def path_bronze_collection(config_path, area):
    """The record of what the last collection of an area asked and received."""
    return os.path.join(path_bronze_area(config_path, area), "_collection.json")


def read_collection(config_path, area):
    """The record of the last collection of an area, by indicator; empty where none.

    Each entry holds the ``url`` asked, the ``status`` of the answer
    (``collected``, ``unavailable`` where the publisher has no such series
    for the area, ``failed`` where it could not be reached or no longer has
    a series the area holds a file for), the HTTP ``http_status``, the number
    of ``observations``, the ``message`` of a refusal and when it was
    ``collected``. A record that cannot be read is
    treated as one that was never written.
    """
    try:
        with open(path_bronze_collection(config_path, area), encoding="utf-8") as handle:
            return json.load(handle)
    except (OSError, ValueError):
        return {}


def write_text(path, text):
    """Write a file under a temporary name and put it in place.

    A file a run dies while writing would otherwise be left truncated and be
    read as the series.
    """
    os.makedirs(os.path.dirname(path), exist_ok=True)
    partial = path + ".partial"
    with open(partial, "w", encoding="utf-8", newline="") as handle:
        handle.write(text)
    os.replace(partial, path)


def write_collection(config_path, area, record):
    write_text(path_bronze_collection(config_path, area),
               json.dumps(record, indent=1, sort_keys=True))


# The Silver layer
# --------------------------------------------------------------------------


def path_silver_base(config_path):
    """Directory of the Silver layer, ``None`` where it is a catalogue schema."""
    return resolve(config_path, "macromonitoringeurope", "silver").path


def ref_silver_macromonitoringeurope(config_path):
    """Where the table of the observations lives.

    A directory in the Silver layer of a local data lake, or a table in the
    schema the configuration file names where it gives the layer a
    catalogue prefix.
    """
    return resolve(config_path, "macromonitoringeurope", "silver", "macromonitoringeurope")


def path_silver_macromonitoringeurope(config_path):
    """Path of the table, ``None`` where it is addressed by catalogue name."""
    return ref_silver_macromonitoringeurope(config_path).path


def connect_to_macromonitoringeurope(spark, config_path):
    """Opens the table of the observations in the Silver layer.

    One row per area, indicator and period, in the columns of an SDMX-CSV
    file; see :data:`silver_schema`. Filter on ``ref_area`` first: the table
    is partitioned by it. :func:`fincommons.macromonitoringeurope.panel` and
    :func:`fincommons.macromonitoringeurope.monitor` turn the rows of an
    area into a panel and an overview.

    Parameters
    ----------
    spark: pyspark.sql.session.SparkSession
        An active Spark session.
    config_path: str
        Path to the configuration file, where paths are specified. This must be a yaml-file.

    Examples
    --------
    >>> df = connect_to_macromonitoringeurope(spark, "paths.yaml")
    >>> df.filter("ref_area = 'AT' AND indicator = 'GDP'").orderBy("ref_date").show()
    """
    return read_silver(spark, ref_silver_macromonitoringeurope(config_path)) \
        .select(*silver_schema.names)


def create_directory_tree(config_path):
    """Create the directories of the module where they are missing.

    Directories that exist already are left alone, and missing parents are
    created along the way; see :func:`fincommons.storage.make_directory`.
    """
    folders = [path_bronze_base(config_path),
               os.path.join(path_bronze_base(config_path), "internal")]
    silver = resolve(config_path, "macromonitoringeurope", "silver")
    if not silver.is_named and silver.path is not None:
        folders.append(silver.path)
    for folder in folders:
        make_directory(folder)


__all__ = [
    "AREA_ALIASES",
    "COMPUTED",
    "COUNTRIES",
    "EA_MD_QD_AREAS",
    "EURO_AREA",
    "HTTP_TIMEOUT",
    "SERVICES",
    "COLUMNS_CATALOGUE",
    "SOURCE",
    "TRANSFORMATION_SETS",
    "USER_AGENT",
    "applies_to",
    "area_code",
    "check_area",
    "check_areas",
    "connect_to_macromonitoringeurope",
    "create_directory_tree",
    "dataflow_id",
    "indicators",
    "path_bronze_area",
    "path_bronze_base",
    "path_bronze_collection",
    "path_bronze_series",
    "path_silver_base",
    "path_silver_macromonitoringeurope",
    "period_end",
    "read_collection",
    "ref_silver_macromonitoringeurope",
    "request_url",
    "series_key",
    "transformation_codes",
    "silver_schema",
    "write_collection",
    "write_text",
]
