"""Macroeconomic monitoring for Europe: an internal data set of your own.

**The module does not download internal data,** since what an organisation
keeps of its own -- a forecast, a nowcast, a series of a supervisory
statistic, a series of a national source that no SDMX service publishes --
differs from one organisation to the next. Like the proprietary list of
:mod:`fincommons.entitymasterdata`, it picks such data up from a folder of the
Bronze layer that nothing writes into::

    {bronze}/internal/macromonitoringeurope_internal.csv
    {bronze}/internal/macromonitoringeurope_internal_indicators.csv

The first file holds the observations, one row per area, indicator and
period, in the concepts of SDMX-CSV, snake case like the table:

``ref_area`` (required)
    the area, a code :func:`fincommons.macromonitoringeurope.check_area`
    takes,
``indicator`` (required)
    the identifier: upper-case letters, digits and underscores,
``time_period`` (required)
    the period as SDMX writes it, ``2026-11`` or ``2026-Q3``; its form gives
    the frequency,
``obs_value`` (required)
    the value, empty for an observation that is missing,
``obs_status``, ``unit_measure``, ``adjustment`` (optional)
    as in the table; ``A``, the description of the indicator and ``N``
    where left out or empty.

The second file is optional. It describes the indicators, one row each, in
the columns of the catalogue, :func:`fincommons.macromonitoringeurope.indicators`:
``indicator`` is required, and of the others ``name``, ``group``,
``class``, ``tcode_light``, ``tcode_heavy``, ``tcode_blt``, ``aggregation``,
``unit_measure`` and ``adjustment`` may be given. An indicator it does not
describe, or a column it leaves out, takes the defaults of
:data:`INTERNAL_DEFAULTS`; a single column ``tcode`` stands for all three
transformation codes.

**Where the internal data set holds a series the catalogue has,** the same
indicator for the same area, **the internal series wins in full**: the
published one is dropped rather than filled in from, because a series an
organisation maintains itself states what that organisation holds the series
to be. A description of such an indicator in the second file replaces the
catalogue's in the same way. The series of every other area keep the
published one.

The internal rows of an area go into the table when the area is updated, and
only then: a run for ``AT`` takes in the internal rows of ``AT`` and leaves
those of other areas for the run that rebuilds them. In the table the
internal series have the agency ``INTERNAL``: the dataflow
``INTERNAL:MME_INTERNAL(1.0)`` and the series key
``{freq}.{indicator}.{ref_area}``.
"""

import os
import re

import pandas

from .common import (COLUMNS_CATALOGUE, check_area, indicators, path_bronze_base,
                     period_end)

#: The agency of the internal series, in their dataflow and in the catalogue.
INTERNAL = "INTERNAL"

#: The dataflow the internal series are given in the table.
INTERNAL_DATAFLOW = "MME_INTERNAL"

#: The columns of the observations of the internal data set: required first.
INTERNAL_REQUIRED = ["ref_area", "indicator", "time_period", "obs_value"]
INTERNAL_OPTIONAL = ["obs_status", "unit_measure", "adjustment"]

#: The columns the description of the internal indicators may hold.
INTERNAL_DESCRIPTION = ["indicator", "name", "group", "class", "tcode", "tcode_light",
                        "tcode_heavy", "tcode_blt", "aggregation", "unit_measure",
                        "adjustment"]

#: What an internal indicator is taken to be where nothing describes it: the
#: series as it is (code 4), averaged over a quarter.
INTERNAL_DEFAULTS = {"group": "INTERNAL", "class": "", "tcode_light": 4, "tcode_heavy": 4,
                     "tcode_blt": 4, "aggregation": "mean", "unit_measure": "",
                     "adjustment": "N"}

_INDICATOR = re.compile(r"^[A-Z][A-Z0-9_]*$")
_MONTH = re.compile(r"^\d{4}-(0[1-9]|1[0-2])$")
_QUARTER = re.compile(r"^\d{4}-Q[1-4]$")


class InternalDataError(ValueError):
    """An internal data set the module cannot take."""


def path_bronze_internal(config_path):
    """Folder the internal data set is picked up from. Nothing writes into it."""
    return os.path.join(path_bronze_base(config_path), "internal")


def path_internal_observations(config_path):
    return os.path.join(path_bronze_internal(config_path), "macromonitoringeurope_internal.csv")


def path_internal_indicators(config_path):
    return os.path.join(path_bronze_internal(config_path),
                        "macromonitoringeurope_internal_indicators.csv")


def _read_csv(path):
    frame = pandas.read_csv(path, dtype=str, keep_default_na=False, index_col=False)
    frame.columns = [str(c).strip() for c in frame.columns]
    return frame.apply(lambda s: s.str.strip())


def _frequency(time_period):
    if _MONTH.match(time_period):
        return "M"
    if _QUARTER.match(time_period):
        return "Q"
    return None


def check_internal_observations(frame, path="the internal data set"):
    """Refuse observations the table could not hold; see the module's documentation."""
    missing = [c for c in INTERNAL_REQUIRED if c not in frame.columns]
    if missing:
        raise InternalDataError(f"{path} has no column {', '.join(missing)}; it needs "
                                f"{', '.join(INTERNAL_REQUIRED)} (in lower case)")
    unknown = [c for c in frame.columns if c not in INTERNAL_REQUIRED + INTERNAL_OPTIONAL]
    if unknown:
        raise InternalDataError(f"{path} has columns the table does not: {', '.join(unknown)}")
    bad = sorted(set(frame.loc[~frame["indicator"].str.match(_INDICATOR), "indicator"]))
    if bad:
        raise InternalDataError(f"{path}: an indicator is written in upper-case letters, "
                                f"digits and underscores, not {', '.join(map(repr, bad[:3]))}")
    for area in sorted(set(frame["ref_area"])):
        try:
            check_area(area)
        except ValueError as error:
            raise InternalDataError(f"{path}: {error}") from None
    freq = frame["time_period"].map(_frequency)
    if freq.isna().any():
        bad = sorted(set(frame.loc[freq.isna(), "time_period"]))[:3]
        raise InternalDataError(f"{path}: a period is written 2026-11 or 2026-Q3, not "
                                f"{', '.join(map(repr, bad))}")
    mixed = frame.assign(freq=freq).groupby(["ref_area", "indicator"])["freq"].nunique()
    if (mixed > 1).any():
        raise InternalDataError(f"{path}: a series has monthly and quarterly periods: "
                                f"{', '.join('/'.join(k) for k in mixed[mixed > 1].index[:3])}")
    values = pandas.to_numeric(frame["obs_value"].replace("", None), errors="coerce")
    bad = frame.loc[values.isna() & (frame["obs_value"] != ""), "obs_value"]
    if len(bad):
        raise InternalDataError(f"{path}: a value is not a number: "
                                f"{', '.join(map(repr, sorted(set(bad))[:3]))}")
    keys = frame.assign(ref_area=frame["ref_area"].map(check_area))
    twice = keys.duplicated(["ref_area", "indicator", "time_period"], keep=False)
    if twice.any():
        first = keys[twice].iloc[0]
        raise InternalDataError(f"{path} holds {first['indicator']} of {first['ref_area']} "
                                f"for {first['time_period']} more than once")


def check_internal_indicators(frame, path="the description of the internal indicators"):
    if "indicator" not in frame.columns:
        raise InternalDataError(f"{path} has no column indicator")
    unknown = [c for c in frame.columns if c not in INTERNAL_DESCRIPTION]
    if unknown:
        raise InternalDataError(f"{path} has columns the catalogue does not: "
                                f"{', '.join(unknown)}")
    if frame["indicator"].duplicated().any():
        raise InternalDataError(f"{path} describes "
                                f"{frame.loc[frame['indicator'].duplicated(), 'indicator'].iloc[0]}"
                                " more than once")
    from .monitor import TRANSFORMATIONS
    for column in ("tcode", "tcode_light", "tcode_heavy", "tcode_blt"):
        if column in frame.columns:
            codes = frame.loc[frame[column] != "", column]
            if not codes.isin([str(c) for c in TRANSFORMATIONS]).all():
                raise InternalDataError(f"{path}: {column} is one of "
                                        f"{', '.join(map(str, TRANSFORMATIONS))}")
    if "aggregation" in frame.columns and \
            not frame.loc[frame["aggregation"] != "", "aggregation"].isin(["mean", "sum"]).all():
        raise InternalDataError(f"{path}: aggregation is mean or sum")


def read_internal_observations(config_path):
    """The observations of the internal data set, checked, or an empty frame where there is none."""
    path = path_internal_observations(config_path)
    if not os.path.exists(path):
        return pandas.DataFrame(columns=INTERNAL_REQUIRED + INTERNAL_OPTIONAL)
    frame = _read_csv(path)
    check_internal_observations(frame, path)
    frame = frame.copy()
    frame["ref_area"] = frame["ref_area"].map(check_area)
    for column in INTERNAL_OPTIONAL:
        if column not in frame.columns:
            frame[column] = ""
    return frame


def read_internal_indicators(config_path):
    """The internal indicators as rows of the catalogue.

    Every indicator the description names, and every one the observations
    hold that the catalogue does not have, described by the description where
    it says something and by :data:`INTERNAL_DEFAULTS` otherwise. An
    indicator of the catalogue the observations hold but the description does
    not name keeps the catalogue's description. Empty where there is no
    internal data set.
    """
    observations = read_internal_observations(config_path)
    path = path_internal_indicators(config_path)
    described = _read_csv(path) if os.path.exists(path) else pandas.DataFrame(columns=["indicator"])
    check_internal_indicators(described, path)
    public = indicators().set_index("indicator")
    own = [name for name in observations["indicator"] if name not in public.index]
    names = list(dict.fromkeys(list(described["indicator"]) + own))
    if not names:
        return pandas.DataFrame(columns=COLUMNS_CATALOGUE)
    freq = (observations.assign(freq=observations["time_period"].map(_frequency))
            .drop_duplicates("indicator").set_index("indicator")["freq"])
    described = described.set_index("indicator")
    rows = []
    for name in names:
        given = described.loc[name] if name in described.index else pandas.Series(dtype=str)
        given = given[given != ""]

        def pick(column, default):
            if column in given.index:
                return given[column]
            if column.startswith("tcode_") and "tcode" in given.index:
                return given["tcode"]
            return default

        row = {column: pick(column, default) for column, default in INTERNAL_DEFAULTS.items()}
        frequency = freq.get(name, public["freq"].get(name, ""))
        row.update(indicator=name, name=pick("name", name), freq=frequency,
                   tcode_source="internal", agency=INTERNAL, dataflow=INTERNAL_DATAFLOW,
                   version="1.0", key="{freq}.{indicator}.{area}", euro_area="", areas="",
                   formula="", ea_md_qd=False)
        rows.append(row)
    frame = pandas.DataFrame(rows)
    for column in ("tcode_light", "tcode_heavy", "tcode_blt"):
        frame[column] = frame[column].astype(int)
    return frame[COLUMNS_CATALOGUE]


def internal_rows(config_path, area):
    """The rows of the Silver table the internal data set gives an area."""
    from .parse import COLUMNS
    area = check_area(area)
    observations = read_internal_observations(config_path)
    observations = observations[(observations["ref_area"] == area)
                                & (observations["obs_value"] != "")]
    if observations.empty:
        return pandas.DataFrame(columns=COLUMNS)
    # The catalogue with the internal descriptions in it: an indicator of the
    # catalogue the description does not name keeps the catalogue's unit and
    # adjustment, as it keeps the rest of the catalogue's description.
    described = indicators(config_path=config_path).set_index("indicator")
    frame = observations.copy()
    frame["freq"] = frame["time_period"].map(_frequency)
    frame["ref_date"] = frame["time_period"].map(period_end)
    frame["obs_value"] = frame["obs_value"].astype(float)
    frame["obs_status"] = frame["obs_status"].replace("", "A")
    unit = frame["indicator"].map(described["unit_measure"])
    frame["unit_measure"] = frame["unit_measure"].where(frame["unit_measure"] != "", unit)
    adjustment = frame["indicator"].map(described["adjustment"])
    frame["adjustment"] = frame["adjustment"].where(frame["adjustment"] != "", adjustment)
    frame["dataflow"] = f"{INTERNAL}:{INTERNAL_DATAFLOW}(1.0)"
    frame["series_key"] = frame["freq"] + "." + frame["indicator"] + "." + area
    return frame.sort_values(["indicator", "ref_date"])[COLUMNS].reset_index(drop=True)


__all__ = ["INTERNAL", "INTERNAL_DATAFLOW", "INTERNAL_DEFAULTS", "InternalDataError",
           "check_internal_indicators", "check_internal_observations", "internal_rows",
           "path_bronze_internal", "path_internal_indicators", "path_internal_observations",
           "read_internal_indicators", "read_internal_observations"]
