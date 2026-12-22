"""Macroeconomic monitoring for Europe: panels and an overview of one area.

The table holds observations in long form, one row per area, indicator and
period, as an SDMX-CSV file does. What an analysis usually wants is the
other shape: one column per series and one row per period, the shape
EA-MD-QD itself is published in. :func:`panel` builds it for one area, at a
monthly or a quarterly frequency and, where asked, with the EA-MD-QD
transformation of each series applied. :func:`monitor` gives one row per
series with its latest observation, the change it shows and how long ago its
period ended, which is what watching an economy from month to month needs.

Both take the table as Spark opens it or as a pandas frame, and run in plain
pandas on the rows of the one area.
"""

import datetime

import numpy
import pandas

from .common import TRANSFORMATION_SETS, check_area, indicators, transformation_codes

#: The EA-MD-QD transformations, by code: 1 is 100 log x, 2 the first
#: difference of it, 3 the second, 4 the series itself, 5 its first difference
#: and 6 its second.
TRANSFORMATIONS = {
    1: "100 log x",
    2: "100 Δ log x",
    3: "100 Δ² log x",
    4: "x",
    5: "Δ x",
    6: "Δ² x",
}

#: The code a log code becomes for a series with a value that is not
#: positive, as the routine of the EA-MD-QD release does it.
WITHOUT_LOGS = {1: 4, 2: 5, 3: 6}

#: How many months after the end of its latest period a series counts as
#: stale in :func:`monitor`, by frequency. A monthly series is usually
#: published within one to two months, a quarterly one within three to four.
STALE_AFTER = {"M": 6, "Q": 9}


def _rows(data, area):
    area = check_area(area)
    if not isinstance(data, pandas.DataFrame):  # a Spark data frame
        data = data.filter(data.ref_area == area).toPandas()
    else:
        data = data[data["ref_area"] == area]
    data = data.copy()
    data["ref_date"] = pandas.to_datetime(data["ref_date"])
    return data


def effective_code(series, tcode):
    """The code a series is transformed by: a log code without the logarithm
    where the series has a value that is not positive; see :data:`WITHOUT_LOGS`."""
    tcode = int(tcode)
    if tcode in WITHOUT_LOGS and (series.dropna() <= 0).any():
        return WITHOUT_LOGS[tcode]
    return tcode


def transform(series, tcode):
    """A series transformed by an EA-MD-QD code; see :data:`TRANSFORMATIONS`.

    As in the routine of the EA-MD-QD release, a series with a value that is
    not positive takes the code without the logarithm (:data:`WITHOUT_LOGS`)
    rather than losing those values: the codes are set for the euro area, and
    a country's balance can turn negative where the euro area's does not.
    """
    tcode = int(tcode)
    if tcode not in TRANSFORMATIONS:
        raise ValueError(f"{tcode} is not an EA-MD-QD transformation code; use one of "
                         + ", ".join(map(str, TRANSFORMATIONS)))
    tcode = effective_code(series, tcode)
    if tcode in (4, 5, 6):
        level = series
    else:
        level = 100 * numpy.log(series)
    differences = {1: 0, 4: 0, 2: 1, 5: 1, 3: 2, 6: 2}[tcode]
    for _ in range(differences):
        level = level.diff()
    return level


def panel(data, area, frequency="M", transformed=False, inputs=False,
          quarter_month="last", transformation="light", config_path=None):
    """The series of one area as a panel: one column per indicator, one row per period.

    Parameters
    ----------
    data: pyspark.sql.DataFrame or pandas.DataFrame
        The table, as :func:`connect_to_macromonitoringeurope` opens it.
    area: str
        The area, see :func:`fincommons.macromonitoringeurope.check_area`.
    frequency: str
        ``"M"`` keeps the monthly series as they are and puts each quarterly
        observation into one month of its quarter, leaving the other two
        empty, as EA-MD-QD does. ``"Q"`` turns each monthly series into a
        quarterly one as the catalogue's ``aggregation`` says -- a flow
        summed, anything else averaged, as the EA-MD-QD release does -- for
        the quarters whose three months are all there.
    transformed: bool
        Apply each series' EA-MD-QD transformation code, at the frequency of
        the panel; see :func:`transform`.
    transformation: str
        The set of codes ``transformed`` applies: ``"light"``, the baseline
        of EA-MD-QD, ``"heavy"`` or ``"blt"``; see
        :func:`fincommons.macromonitoringeurope.transformation_codes`.
    config_path: str, optional
        Describe the indicators of the internal data set as its description
        says; see :mod:`fincommons.macromonitoringeurope.internal`. Where
        left out they are left out of the panel, unless the catalogue has
        them.
    inputs: bool
        Keep the series that only feed a computed one (group ``INPUT``).
    quarter_month: str
        Which month of its quarter a quarterly observation goes into in a
        monthly panel: ``"last"``, the month its period ends in, which is
        the layout of the EA-MD-QD files, or ``"first"``.

    Returns
    -------
    pandas.DataFrame
        Indexed by ``pandas.Period``, the columns in the order of the
        catalogue.
    """
    if frequency not in ("M", "Q"):
        raise ValueError(f"frequency is 'M' or 'Q', not {frequency!r}")
    if quarter_month not in ("last", "first"):
        raise ValueError(f"quarter_month is 'last' or 'first', not {quarter_month!r}")
    if transformation not in TRANSFORMATION_SETS:
        raise ValueError(f"transformation is one of {', '.join(TRANSFORMATION_SETS)}, "
                         f"not {transformation!r}")
    rows = _rows(data, area)
    catalogue = indicators(config_path=config_path)
    codes = transformation_codes(area, transformation, catalogue)
    if not inputs:
        catalogue = catalogue[catalogue["group"] != "INPUT"]
    catalogue = catalogue[catalogue["indicator"].isin(rows["indicator"])].set_index("indicator")
    columns = {}
    for name, meta in catalogue.iterrows():
        obs = rows[rows["indicator"] == name]
        if meta["freq"] == "M":
            series = pandas.Series(obs["obs_value"].values,
                                   index=obs["ref_date"].dt.to_period("M")).sort_index()
            if frequency == "Q":
                series = _to_quarters(series, meta["aggregation"])
        else:
            series = pandas.Series(obs["obs_value"].values,
                                   index=obs["ref_date"].dt.to_period("Q")).sort_index()
            if frequency == "M":
                series.index = series.index.asfreq("M", how="end" if quarter_month == "last"
                                                   else "start")
        columns[name] = series
    if not columns:
        return pandas.DataFrame()
    frame = pandas.DataFrame(columns)
    frame = frame.reindex(pandas.period_range(frame.index.min(), frame.index.max(),
                                              freq=frequency))
    if transformed:
        if frequency == "M":
            # A quarterly series is transformed over its quarters, not over
            # the months it leaves empty. A monthly series is transformed
            # over its months, so that a month it lacks leaves the change
            # after it empty rather than one over two months.
            frame = frame.apply(lambda s: _transform_sparse(s, codes[s.name])
                                if catalogue.loc[s.name, "freq"] == "Q"
                                else transform(s, codes[s.name]))
        else:
            frame = frame.apply(lambda s: transform(s, codes[s.name]))
    return frame


def _transform_sparse(series, tcode):
    present = series.dropna()
    return transform(present, tcode).reindex(series.index)


def _to_quarters(series, aggregation):
    quarters = series.index.asfreq("Q")
    grouped = series.groupby(quarters)
    complete = grouped.count() == 3
    how = {"sum": "sum", "mean": "mean"}[aggregation]
    return getattr(grouped, how)()[complete]


def monitor(data, area, today=None, transformation="light", config_path=None):
    """One row per series of an area: its latest observation and how fresh it is.

    Parameters
    ----------
    data: pyspark.sql.DataFrame or pandas.DataFrame
        The table, as :func:`connect_to_macromonitoringeurope` opens it.
    area: str
        The area, see :func:`fincommons.macromonitoringeurope.check_area`.
    today: datetime.date, optional
        The day the age of a series is counted to; today where left out.
    transformation: str
        The set of codes ``change`` is computed by; see :func:`panel`.
    config_path: str, optional
        Take in the indicators of the internal data set; see :func:`panel`.

    Returns
    -------
    pandas.DataFrame
        ``indicator``, ``group``, ``name``, ``freq``, ``last_period``,
        ``last_value``, ``change`` -- the latest value of the series under
        its EA-MD-QD transformation, so a growth rate in percent where the
        code is 2 and the level where it is 4 --, ``transformation``,
        ``obs_status``, ``months_since`` (months from the end of the latest
        period to ``today``), ``stale`` (more than :data:`STALE_AFTER`) and
        ``dataflow``, in the order of the catalogue.
    """
    today = pandas.Timestamp(today or datetime.date.today())
    rows = _rows(data, area)
    catalogue = indicators(config_path=config_path)
    codes = transformation_codes(area, transformation, catalogue)
    out = []
    for _, meta in catalogue[catalogue["indicator"].isin(rows["indicator"])].iterrows():
        obs = rows[rows["indicator"] == meta["indicator"]].sort_values("ref_date")
        last = obs.iloc[-1]
        series = pandas.Series(obs["obs_value"].values, index=obs["ref_date"])
        months = (today.year - last["ref_date"].year) * 12 + today.month - last["ref_date"].month
        out.append({
            "indicator": meta["indicator"], "group": meta["group"], "name": meta["name"],
            "freq": meta["freq"], "last_period": last["time_period"],
            "last_value": last["obs_value"],
            "change": transform(series, codes[meta["indicator"]]).iloc[-1],
            "transformation": TRANSFORMATIONS[effective_code(series, codes[meta["indicator"]])],
            "obs_status": last["obs_status"], "months_since": months,
            "stale": months > STALE_AFTER.get(meta["freq"], 12),
            "dataflow": last["dataflow"],
        })
    return pandas.DataFrame(out)


__all__ = ["STALE_AFTER", "TRANSFORMATIONS", "WITHOUT_LOGS", "effective_code", "monitor",
           "panel", "transform"]
