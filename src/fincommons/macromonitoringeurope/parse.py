"""Macroeconomic monitoring for Europe: reading an SDMX-CSV answer, in plain Python.

Every publisher answers in SDMX-CSV, but each in its own variant: Eurostat
names the dimensions in lower case and flags an observation in
``OBS_FLAG``, the ECB, the OECD and the BIS write the concepts in upper case
and the status in ``OBS_STATUS``, and each adds attributes of its own. What
the table needs of an answer is the same three columns everywhere --
``TIME_PERIOD``, ``OBS_VALUE`` and the status -- since the request already
says which series it is. :func:`parse_answer` reads those, and
:func:`observations` turns them into rows of the Silver table.

The series the module computes, the unit labour costs by industry, are
computed here as well, from the rows of their inputs; see :func:`compute`.
"""

import io
import re

import pandas

from .common import dataflow_id, period_end, series_key

#: The columns of a row of the Silver table, in order.
COLUMNS = ["ref_area", "indicator", "freq", "time_period", "ref_date", "obs_value",
           "obs_status", "unit_measure", "adjustment", "dataflow", "series_key"]

#: The status of an observation Eurostat flags, in the codes of the SDMX code
#: list ``CL_OBS_STATUS``. A flag can carry several letters; the first of
#: :data:`STATUS_PRIORITY` among them is the one kept.
EUROSTAT_FLAGS = {"b": "B", "p": "P", "e": "E", "s": "E", "f": "F", "u": "U",
                  "d": "D", "n": "N", "c": "Q"}

#: Which status wins where several apply: a break in the series matters most
#: to a reader, then whether the value is final.
STATUS_PRIORITY = ("B", "P", "E", "F", "U", "D", "N", "Q")

#: The status of an observation nothing is said about: normal.
NORMAL = "A"


class AnswerError(ValueError):
    """An answer that is not one series in SDMX-CSV."""


def _status(flag, eurostat):
    if flag is None or (isinstance(flag, float) and pandas.isna(flag)):
        return NORMAL
    flag = str(flag).strip()
    if not flag:
        return NORMAL
    codes = {EUROSTAT_FLAGS[c] for c in flag if c in EUROSTAT_FLAGS} if eurostat \
        else {flag.upper()}
    for code in STATUS_PRIORITY:
        if code in codes:
            return code
    return next(iter(codes)) if codes and not eurostat else NORMAL


def parse_answer(text, eurostat=False):
    """The observations of one SDMX-CSV answer: period, value and status.

    Rows without a value are left out, so that a period without an
    observation has no row. An answer without ``TIME_PERIOD`` and
    ``OBS_VALUE`` columns, or with a period twice, is an :class:`AnswerError`:
    the first is not SDMX-CSV, the second is more than one series, which a
    request for one key should never bring.

    Parameters
    ----------
    text: str
        The answer as the publisher sent it.
    eurostat: bool
        Whether the answer is Eurostat's, whose status is ``OBS_FLAG`` in
        its own letters rather than ``OBS_STATUS``.

    Returns
    -------
    pandas.DataFrame
        ``time_period``, ``obs_value`` (float) and ``obs_status``, in the
        order of the periods.
    """
    try:
        frame = pandas.read_csv(io.StringIO(text), dtype=str, keep_default_na=False)
    except (pandas.errors.ParserError, pandas.errors.EmptyDataError) as error:
        raise AnswerError(f"the answer cannot be read as CSV: {error}") from None
    missing = {"TIME_PERIOD", "OBS_VALUE"} - set(frame.columns)
    if missing:
        raise AnswerError("the answer is not SDMX-CSV, it has no "
                          + " and no ".join(sorted(missing)) + " column")
    status = "OBS_FLAG" if eurostat else "OBS_STATUS"
    frame = frame[frame["OBS_VALUE"].str.strip() != ""]
    values = pandas.to_numeric(frame["OBS_VALUE"], errors="coerce")
    if values.isna().any():
        raise AnswerError("the answer has values that are not numbers: "
                          + ", ".join(frame.loc[values.isna(), "OBS_VALUE"].head(3)))
    out = pandas.DataFrame({
        "time_period": frame["TIME_PERIOD"].str.strip(),
        "obs_value": values.astype(float),
        "obs_status": [_status(f, eurostat) for f in frame[status]] if status in frame
        else NORMAL,
    })
    twice = out["time_period"][out["time_period"].duplicated()]
    if len(twice):
        raise AnswerError(f"the answer holds more than one series: period "
                          f"{twice.iloc[0]} appears more than once")
    return out.sort_values("time_period", key=_period_order).reset_index(drop=True)


def _period_order(periods):
    return periods.map(period_end)


def observations(row, area, text):
    """The rows of the Silver table one answer holds.

    Parameters
    ----------
    row: mapping
        The series of the catalogue, see
        :func:`fincommons.macromonitoringeurope.indicators`.
    area: str
        The area, as the table codes it.
    text: str
        The answer of the publisher.
    """
    obs = parse_answer(text, eurostat=row["agency"] == "ESTAT")
    return _rows(obs, row, area, dataflow_id(row), series_key(row, area))


def _rows(obs, row, area, dataflow, key):
    out = obs.copy()
    out.insert(0, "ref_area", area)
    out.insert(1, "indicator", row["indicator"])
    out.insert(2, "freq", row["freq"])
    out["ref_date"] = out["time_period"].map(period_end)
    out["unit_measure"] = row["unit_measure"]
    out["adjustment"] = row["adjustment"]
    out["dataflow"] = dataflow
    out["series_key"] = key
    return out[COLUMNS]


_OPERAND = re.compile(r"[A-Za-z_][A-Za-z0-9_]*")
_ALLOWED = re.compile(r"^[A-Za-z0-9_\s+\-*/().]+$")


def operands(formula):
    """The indicators a formula of the catalogue is computed from."""
    return list(dict.fromkeys(_OPERAND.findall(formula)))


def compute(row, area, rows):
    """The rows of a computed series, from the rows of its inputs.

    The formula of the catalogue is evaluated period by period over the
    periods every input has a value for. It may name indicators and use the
    four arithmetic operators and brackets, nothing else. An observation is
    as final as its least final input: its status is the first status of
    :data:`STATUS_PRIORITY` among those of its inputs.

    Parameters
    ----------
    row: mapping
        The computed series of the catalogue.
    area: str
        The area, as the table codes it.
    rows: pandas.DataFrame
        Rows of the Silver table of that area, holding the inputs.

    Returns
    -------
    pandas.DataFrame
        Its rows, empty where an input is missing altogether.
    """
    formula = row["formula"]
    if not _ALLOWED.match(formula):
        raise ValueError(f"the formula of {row['indicator']} has characters a formula "
                         f"may not have: {formula!r}")
    names = operands(formula)
    inputs = rows[rows["indicator"].isin(names)]
    if inputs.empty or set(names) - set(inputs["indicator"]):
        return pandas.DataFrame(columns=COLUMNS)
    values = inputs.pivot(index="time_period", columns="indicator", values="obs_value").dropna()
    status = inputs.pivot(index="time_period", columns="indicator", values="obs_status")
    if values.empty:
        return pandas.DataFrame(columns=COLUMNS)
    result = values.eval(formula, engine="python")
    obs = pandas.DataFrame({
        "time_period": values.index,
        "obs_value": result.astype(float).values,
        "obs_status": [_status_of(status.loc[p]) for p in values.index],
    })
    obs = obs[pandas.notna(obs["obs_value"]) & ~obs["obs_value"].isin([float("inf"), float("-inf")])]
    obs = obs.sort_values("time_period", key=_period_order).reset_index(drop=True)
    key = f"{row['freq']}.{row['indicator']}.{area}"
    return _rows(obs, row, area, dataflow_id(row), key)


def _status_of(statuses):
    present = set(statuses.dropna())
    for code in STATUS_PRIORITY:
        if code in present:
            return code
    return NORMAL


__all__ = ["AnswerError", "COLUMNS", "EUROSTAT_FLAGS", "NORMAL",
           "STATUS_PRIORITY", "compute", "observations", "operands", "parse_answer"]
