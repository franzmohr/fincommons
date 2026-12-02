"""Market price data: the vendor workbooks that fill the proprietary file.

The proprietary file of :mod:`~fincommons.marketpricedata.silver_internal` is
filled from a market data terminal the lake's owner is licensed for. The
package ships one Excel workbook per vendor that asks the terminal for every
series the internal file is meant to carry -- term and interbank rates, OIS
quotes for the curves, swap rates for the interbank curves of PLN, CZK and
HUF and for the EURIBOR projection curve, the LBMA precious metal
benchmarks -- and reads the
refreshed workbook back into the file's three columns.

Both workbooks are built from one code list, ``marketpricedata_internal_codes.csv``
in the data directory of the package, which pairs each identifier of the Silver
table with its Bloomberg ticker and its Refinitiv RIC. Reading a workbook goes
through the same list, so a code the list does not know is refused rather than
guessed at, and a series can be added by adding a row.

========================  ================================================
Workbook                  Refreshed with
========================  ================================================
``..._bloomberg.xlsx``    the Bloomberg Excel add-in, ``BDH`` formulas
``..._refinitiv.xlsx``    LSEG Workspace, ``RDP.HistoricalPricing`` formulas
========================  ================================================

Each workbook has one sheet per group of series (``rates``, ``ois``, ``equity``,
``irs``, ``metals``) and a sheet ``Codes`` listing what is asked for and how sure the
code is. Not every code could be checked against the vendors' own reference:
the column ``bloomberg_status`` or ``refinitiv_status`` says which. A wrong
code returns an error in the terminal and is skipped when the workbook is read.

Three things are done when a workbook is read, all of them because a terminal
reports a series differently from the publisher:

* A series that is discontinued is cut at its last fixing (``last_date``),
  after which a terminal may carry the last value forward.
* A row Bloomberg returns for the last day with every value equal to the day
  before is dropped, as a snapshot taken before the day's fixings were in.
* A code whose ``use`` is not ``yes`` is recognised and left out: €STR and
  SOFR are delivered by their publishers, and the internal file is merged
  last, so a vendor's copy would replace the publisher's figure.

Examples
--------
>>> from fincommons import marketpricedata as mp
>>> mp.copy_internal_workbooks("~/Downloads")          # the empty workbooks
>>> mp.write_internal_file(["~/Downloads/marketpricedata_internal_bloomberg.xlsx"],
...                        config_path="paths.yaml")  # after refreshing one
"""

import datetime as dt
import logging
import os
import shutil
import warnings
from importlib import resources

import pandas as pd

from .common import path_bronze_internal_marketpricedata, path_landing_marketpricedata
from ..log import context

logger = logging.getLogger(__name__)

__all__ = [
    "INTERNAL_CODES_FILE", "INTERNAL_SHEETS", "INTERNAL_WORKBOOKS",
    "build_internal_workbook", "copy_internal_workbooks", "load_internal_codes",
    "landing_workbooks", "read_internal_workbook", "update_internal_file_from_landing",
    "workbook_vendor", "write_internal_file",
]

#: The code list, in the data directory of the package.
INTERNAL_CODES_FILE = "marketpricedata_internal_codes.csv"

#: The shipped workbook of each vendor, in the data directory of the package.
INTERNAL_WORKBOOKS = {
    "bloomberg": "marketpricedata_internal_bloomberg.xlsx",
    "refinitiv": "marketpricedata_internal_refinitiv.xlsx",
}

#: The sheets of a workbook, in order, with the first date asked for. Every
#: sheet starts in 2025: a terminal's download is counted against a quota,
#: and two years of history are what the analyses read -- a year of daily
#: changes for the volatilities and the reverse stress test, and the year
#: before for comparison. ``equity`` holds the
#: levels of indices no public source quotes and the dividend yields of
#: indices, ``futures`` the settlement prices of the front bond futures,
#: ``volatility`` implied volatilities. A longer history is asked for by
#: changing the date in cell B1 of a sheet before it is refreshed.
FIRST_DATE = dt.date(2025, 1, 1)
INTERNAL_SHEETS = {
    "rates": FIRST_DATE,
    "ois": FIRST_DATE,
    "irs": FIRST_DATE,
    "metals": FIRST_DATE,
    "equity": FIRST_DATE,
    "futures": FIRST_DATE,
    "volatility": FIRST_DATE,
}

#: The field a Bloomberg series is asked for under where the code list names none.
DEFAULT_BLOOMBERG_FIELD = "PX_LAST"

#: What cell A1 of a sheet reads, which is how a sheet is recognised.
_BLOOMBERG_MARK = "Startdatum"
_REFINITIV_MARK = "Parameter"

_CODES_SHEET = "Codes"


def _data_file(name):
    return resources.files(__package__.rpartition(".")[0]).joinpath("data", name)


def load_internal_codes():
    """The code list the internal workbooks are built and read with.

    Returns
    -------
    pandas.DataFrame
        One row per series, with the columns ``sheet``, ``instr_id``,
        ``description``, ``unit``, ``bloomberg``, ``refinitiv``,
        ``refinitiv_field``, ``last_date``, ``bloomberg_status``,
        ``refinitiv_status``, ``use`` and ``bloomberg_field``. Empty fields are
        empty strings; an empty ``bloomberg_field`` asks for ``PX_LAST``, and
        a series that is no price -- the dividend yield of an index -- names
        the field it is asked for under.
    """
    with resources.as_file(_data_file(INTERNAL_CODES_FILE)) as path:
        return pd.read_csv(path, dtype=str, keep_default_na=False)


def copy_internal_workbooks(directory, vendors=("bloomberg", "refinitiv")):
    """Copy the shipped workbooks into ``directory`` to be refreshed there.

    Parameters
    ----------
    directory: str
        Where the workbooks are written. It is created if it does not exist;
        a workbook already there is overwritten.
    vendors: iterable of str
        ``bloomberg``, ``refinitiv`` or both.

    Returns
    -------
    list of str
        The paths written.
    """
    directory = os.path.expanduser(directory)
    os.makedirs(directory, exist_ok=True)
    written = []
    for vendor in vendors:
        name = INTERNAL_WORKBOOKS[vendor]
        with resources.as_file(_data_file(name)) as source:
            target = os.path.join(directory, name)
            shutil.copyfile(source, target)
        written.append(target)
    return written


def build_internal_workbook(vendor, path, codes=None):
    """Write the empty workbook of ``vendor`` from the code list.

    This is how the shipped workbooks are made; call it to build one from a
    code list of your own.

    Parameters
    ----------
    vendor: str
        ``bloomberg`` or ``refinitiv``.
    path: str
        Where the workbook is written.
    codes: pandas.DataFrame, optional
        A code list in the shape :func:`load_internal_codes` returns; the
        shipped one where it is not given.
    """
    from openpyxl import Workbook
    from openpyxl.comments import Comment
    from openpyxl.styles import Alignment, Font, PatternFill

    if vendor not in INTERNAL_WORKBOOKS:
        raise ValueError(f"vendor must be one of {sorted(INTERNAL_WORKBOOKS)}, not {vendor!r}")
    codes = load_internal_codes() if codes is None else codes
    code_column = "bloomberg" if vendor == "bloomberg" else "refinitiv"
    wanted = codes[(codes["use"] == "yes") & (codes[code_column] != "")]

    plain = Font(name="Arial", size=10)
    bold = Font(name="Arial", size=10, bold=True)
    entry = Font(name="Arial", size=10, color="0000FF")
    to_fill = PatternFill("solid", fgColor="FFFF00")

    workbook = Workbook()
    workbook.remove(workbook.active)
    for sheet_name, first_date in INTERNAL_SHEETS.items():
        rows = wanted[wanted["sheet"] == sheet_name]
        if rows.empty:
            continue
        sheet = workbook.create_sheet(sheet_name)
        if vendor == "bloomberg":
            sheet["A1"], sheet["B1"] = _BLOOMBERG_MARK, dt.datetime.combine(first_date, dt.time())
            sheet["A2"] = "Enddatum"
            sheet["A6"] = "Dates"
            for cell in ("B1", "B2"):
                sheet[cell].number_format = "dd.mm.yyyy"
                sheet[cell].fill = to_fill
            sheet["B2"].comment = Comment("Leave empty for today.", "fincommons")
            fields = rows["bloomberg_field"] if "bloomberg_field" in rows else [""] * len(rows)
            for i, (ticker, field) in enumerate(zip(rows["bloomberg"], fields), start=2):
                letter = sheet.cell(row=4, column=i).column_letter
                sheet.cell(row=4, column=i, value=ticker)
                sheet.cell(row=5, column=i, value=f"=_xll.BFieldInfo({letter}$6)")
                sheet.cell(row=6, column=i, value=field or DEFAULT_BLOOMBERG_FIELD)
                # The first series also writes the date column.
                target, dates = ("A7", "S") if i == 2 else (f"{letter}7", "H")
                sheet[target] = (f'=_xll.BDH({letter}$4,{letter}$6,$B1,$B2,'
                                 f'"Dir=V","CDR=5D","Days=A","Dts={dates}")')
            sheet.freeze_panes = "B7"
        else:
            sheet["A1"] = _REFINITIV_MARK
            sheet["B1"] = f"START:{first_date:%d-%b-%Y} INTERVAL:P1D SOURCE:RFV"
            sheet["B1"].fill = to_fill
            sheet["A2"] = ("RIC and field in rows 4-5; each series fills its own date "
                           "and value columns from row 6.")
            for i, (ric, field) in enumerate(zip(rows["refinitiv"], rows["refinitiv_field"])):
                column = 1 + 3 * i
                letter = sheet.cell(row=4, column=column).column_letter
                sheet.cell(row=4, column=column, value=ric)
                sheet.cell(row=5, column=column, value=field)
                sheet.cell(row=5, column=column).fill = to_fill
                # The form Workspace's Formula Builder writes: SOURCE:RFV in
                # the request, the display options "CH:Fd RH:Timestamp" alone,
                # and the formula's own cell as the destination the result is
                # written from. The earlier "TSREPEAT:NO CH:Fd RH:Timestamp",
                # without a destination, was answered with "RH is not a valid
                # display parameter".
                sheet.cell(row=6, column=column,
                           value=(f'=RDP.HistoricalPricing({letter}$4,{letter}$5,$B$1,,'
                                  f'"CH:Fd RH:Timestamp",{letter}6)'))
            sheet.freeze_panes = "A7"
        for row in sheet.iter_rows(min_row=1, max_row=7):
            for cell in row:
                cell.font = (entry if cell.fill == to_fill else
                             bold if cell.row in (4, 6) or cell.column == 1 else plain)

    listing = workbook.create_sheet(_CODES_SHEET)
    listing.append([
        "Refresh every sheet with the "
        + ("Bloomberg Excel add-in" if vendor == "bloomberg" else "LSEG Workspace add-in")
        + ", save, and read the workbook with fincommons.marketpricedata.write_internal_file. "
        "Yellow cells are inputs. Codes whose status is not confirmed should be checked "
        "in the terminal before the series are relied on."])
    status_column = f"{code_column}_status"
    columns = ["sheet", "instr_id", "description", "unit", code_column]
    columns += ["refinitiv_field"] if vendor == "refinitiv" else []
    columns += ["last_date", status_column]
    listing.append([])
    listing.append(columns)
    for record in codes[codes[code_column] != ""][columns + ["use"]].itertuples(index=False):
        values = list(record)
        use = values.pop()
        if use != "yes":
            values[-1] = f"not asked for ({use.removeprefix('no: ')})"
        listing.append(values)
    for row in listing.iter_rows():
        for cell in row:
            cell.font = bold if cell.row == 3 else plain
    listing["A1"].alignment = Alignment(wrap_text=True)
    listing.merge_cells(start_row=1, start_column=1, end_row=1, end_column=len(columns))
    listing.row_dimensions[1].height = 54
    listing.freeze_panes = "A4"
    for letter, width in zip("ABCDEFGH", (8, 16, 40, 24, 18, 12, 12, 40)):
        listing.column_dimensions[letter].width = width

    workbook.save(os.path.expanduser(path))


def _bloomberg_key(ticker, field):
    return (ticker, field or DEFAULT_BLOOMBERG_FIELD)


def _codes_by_vendor_code(codes):
    """The rows of the code list by what a sheet names them with.

    A Bloomberg series is a ticker and a field, since one ticker carries
    several series -- the level of an index, its dividend yield, its implied
    volatility -- so its key is the pair. A RIC names one series.
    """
    lookup = {}
    fields = codes["bloomberg_field"] if "bloomberg_field" in codes else [""] * len(codes)
    for row, field in zip(codes.itertuples(index=False), fields):
        if row.bloomberg:
            lookup[_bloomberg_key(row.bloomberg, field)] = row
        if row.refinitiv:
            lookup[row.refinitiv] = row
    return lookup


def _read_bloomberg_sheet(raw, lookup):
    """A BDH sheet: one date column in A, tickers in row 4, fields in row 6, values from row 7."""
    tickers = [t for t in raw.iloc[3, 1:].tolist()]
    fields = raw.iloc[5, 1:len(tickers) + 1].tolist() if raw.shape[0] > 5 else [None] * len(tickers)
    keys = [_bloomberg_key(t, f if isinstance(f, str) and f.strip() else None)
            for t, f in zip(tickers, fields)]
    unknown = sorted({f"{t} {f}" for t, f in keys if (t, f) not in lookup})
    if unknown:
        raise ValueError(f"tickers and fields the code list does not know: {unknown}")
    wide = raw.iloc[6:, :len(tickers) + 1].copy()
    wide.columns = ["ref_date"] + list(range(len(keys)))
    wide["ref_date"] = pd.to_datetime(wide["ref_date"], errors="coerce")
    wide = wide.set_index("ref_date").apply(pd.to_numeric, errors="coerce").sort_index()
    wide = wide.loc[wide.index.notna()]
    if len(wide) > 1 and wide.iloc[-1].equals(wide.iloc[-2]):
        wide = wide.iloc[:-1]
    return {key: wide[i] for i, key in enumerate(keys)}


def _read_refinitiv_sheet(raw, lookup):
    """A sheet of RIC blocks: the RIC in row 4, date and value columns below."""
    series = {}
    for column in range(raw.shape[1]):
        ric = raw.iloc[3, column] if raw.shape[0] > 3 else None
        if not isinstance(ric, str) or not ric.strip():
            continue
        ric = ric.strip()
        if ric not in lookup:
            raise ValueError(f"a RIC the code list does not know: {ric}")
        block = raw.iloc[5:, column:column + 2]
        if block.shape[1] < 2:
            continue
        with warnings.catch_warnings():   # the header cells are not dates
            warnings.simplefilter("ignore", UserWarning)
            dates = pd.to_datetime(block.iloc[:, 0], errors="coerce")
        values = pd.to_numeric(block.iloc[:, 1], errors="coerce")
        s = pd.Series(values.values, index=dates.values).dropna()
        s = s[s.index.notna()]
        series[ric] = s[~s.index.duplicated(keep="last")].sort_index()
    return series


def read_internal_workbook(path, codes=None):
    """Read a refreshed vendor workbook into the columns of the internal file.

    Every sheet whose cell A1 marks it as a Bloomberg or a Refinitiv sheet is
    read; the sheet ``Codes`` and any other sheet are left alone, so a
    workbook may carry notes of its own.

    Parameters
    ----------
    path: str
        The workbook, as saved after the refresh.
    codes: pandas.DataFrame, optional
        The code list; the shipped one where it is not given.

    Returns
    -------
    pandas.DataFrame
        The columns ``ref_date`` (text, ``YYYY-MM-DD``), ``instr_id`` and
        ``value``, sorted, without missing values.
    """
    codes = load_internal_codes() if codes is None else codes
    lookup = _codes_by_vendor_code(codes)
    frames = []
    sheets = pd.read_excel(os.path.expanduser(path), sheet_name=None, header=None)
    for name, raw in sheets.items():
        if name == _CODES_SHEET or raw.empty:
            continue
        mark = raw.iloc[0, 0]
        if mark == _BLOOMBERG_MARK:
            series = _read_bloomberg_sheet(raw, lookup)
        elif mark == _REFINITIV_MARK:
            series = _read_refinitiv_sheet(raw, lookup)
        else:
            continue
        for code, values in series.items():
            row = lookup[code]
            if row.use != "yes":
                continue
            values = values.dropna()
            if row.last_date:
                values = values[values.index <= pd.Timestamp(row.last_date)]
            if values.empty:
                continue
            frames.append(pd.DataFrame({
                "ref_date": pd.DatetimeIndex(values.index).strftime("%Y-%m-%d"),
                "instr_id": row.instr_id,
                "value": values.values.astype(float),
            }))
    if not frames:
        return pd.DataFrame(columns=["ref_date", "instr_id", "value"])
    long = pd.concat(frames, ignore_index=True)
    return long.sort_values(["instr_id", "ref_date"]).reset_index(drop=True)


def write_internal_file(workbooks, config_path=None, path=None):
    """Read refreshed workbooks into the proprietary file of the Bronze layer.

    Parameters
    ----------
    workbooks: list of str
        The workbooks, Bloomberg and Refinitiv alike, in the order of
        preference: where two deliver the same identifier on the same date,
        the value of the one named first is kept and the others are dropped,
        so a later workbook only fills the identifiers and dates the earlier
        ones lack. How many pairs were dropped is logged.
    config_path: str, optional
        The configuration file; the file is written where
        :func:`~fincommons.marketpricedata.update_silver_internal` picks it up.
    path: str, optional
        Where to write instead, for a file to be looked at before it is placed.

    Returns
    -------
    pandas.DataFrame
        What was written.
    """
    if (config_path is None) == (path is None):
        raise ValueError("give either config_path or path")
    from .silver_internal import INTERNAL_FILE

    if path is None:
        path = os.path.join(path_bronze_internal_marketpricedata(config_path), INTERNAL_FILE)
    out = pd.concat([read_internal_workbook(w) for w in workbooks], ignore_index=True)
    twice = out.duplicated(["ref_date", "instr_id"], keep="first")
    if twice.any():
        logger.info(
            "Identifier and date pairs delivered by more than one workbook, the first kept",
            extra=context(module="marketpricedata", source="INTERNAL", rows=int(twice.sum()),
                          kept=str(workbooks[0])))
        out = out[~twice]
    out = out.sort_values(["instr_id", "ref_date"]).reset_index(drop=True)
    os.makedirs(os.path.dirname(os.path.abspath(os.path.expanduser(path))), exist_ok=True)
    out.to_csv(os.path.expanduser(path), index=False, float_format="%.10g")
    return out


#: The order the vendors' workbooks are read in, the first preferred where two
#: deliver the same identifier on the same date: Bloomberg before Refinitiv,
#: the order the README recommends for write_internal_file.
VENDOR_PREFERENCE = ("bloomberg", "refinitiv")


def workbook_vendor(path):
    """The vendor of a refreshed workbook, read off its sheets, or None.

    A sheet the package builds is recognised by cell A1, as
    :func:`read_internal_workbook` recognises it, so a workbook need not be
    named after its vendor. The first sheet that carries a mark decides; a
    workbook none of whose sheets does is no vendor workbook.
    """
    from openpyxl import load_workbook

    book = load_workbook(os.path.expanduser(path), read_only=True, data_only=True)
    try:
        for sheet in book.worksheets:
            if sheet.title == _CODES_SHEET:
                continue
            first = next(sheet.iter_rows(min_row=1, max_row=1, max_col=1, values_only=True), (None,))
            if first and first[0] == _BLOOMBERG_MARK:
                return "bloomberg"
            if first and first[0] == _REFINITIV_MARK:
                return "refinitiv"
    finally:
        book.close()
    return None


def landing_workbooks(config_path):
    """The vendor workbooks in the landing zone, in the order they are preferred.

    Every ``.xlsx`` file in the landing zone (:func:`path_landing_marketpricedata`)
    whatever its name, so that several workbooks -- one per sheet or per
    group of series, say -- can be placed side by side. Bloomberg workbooks
    come before Refinitiv ones (:data:`VENDOR_PREFERENCE`), and within a
    vendor the most recently saved first, so that a fresher refresh wins where
    two workbooks deliver the same identifier on the same date. A file that
    Excel keeps open (``~$...``) is passed over, and a workbook no sheet of
    which the package built is named in a warning and left out.

    Returns
    -------
    list of str
        The paths, possibly empty; empty too where no landing zone is
        configured.
    """
    landing = path_landing_marketpricedata(config_path)
    if landing is None or not os.path.isdir(landing):
        return []
    found = []
    for name in sorted(os.listdir(landing)):
        path = os.path.join(landing, name)
        if not name.lower().endswith(".xlsx") or name.startswith("~$") or not os.path.isfile(path):
            continue
        vendor = workbook_vendor(path)
        if vendor is None:
            logger.warning(
                "A workbook in the landing zone has no Bloomberg or Refinitiv sheet and is left out",
                extra=context(module="marketpricedata", layer="landing", source="INTERNAL", file=name))
            continue
        found.append((VENDOR_PREFERENCE.index(vendor), -os.path.getmtime(path), name, path))
    return [path for *_, path in sorted(found)]


def update_internal_file_from_landing(config_path):
    """Write the proprietary file from the workbooks in the landing zone.

    The refreshed workbooks are placed in the landing zone of the module,
    under any name, and stay there; this reads all of them, in the order of
    :func:`landing_workbooks`, into the internal file of the Bronze layer
    with :func:`write_internal_file`, replacing it, so a workbook taken out of
    the landing zone is out of the file too. Where no landing zone is
    configured, or it holds no workbook, nothing is done and the file is left
    as it is, which keeps a file placed by hand.

    :func:`~fincommons.marketpricedata.update_marketpricedata` calls it first.

    Returns
    -------
    pandas.DataFrame or None
        What was written, or None where nothing was.
    """
    workbooks = landing_workbooks(config_path)
    if not workbooks:
        return None
    written = write_internal_file(workbooks, config_path=config_path)
    logger.info(
        "Wrote the internal file from the workbooks in the landing zone",
        extra=context(module="marketpricedata", layer="landing", source="INTERNAL",
                      workbooks=len(workbooks), rows=len(written),
                      first=os.path.basename(workbooks[0])))
    return written
