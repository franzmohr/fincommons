"""The vendor workbooks that fill the proprietary file of marketpricedata.

They need neither Spark nor a data lake: the workbooks are built and read with
openpyxl and pandas, and a refresh by a terminal is imitated by writing values
where the formulas would have put them.
"""

from __future__ import annotations

import datetime as dt
import pathlib
from importlib import resources

import openpyxl
import pandas as pd
import pytest

import fincommons.marketpricedata as mp
from fincommons.marketpricedata import curves


@pytest.fixture
def data_lake(tmp_path):
    """A configuration file pointing at an empty data lake."""
    config_path = tmp_path / "paths.yaml"
    config_path.write_text(
        "marketpricedata:\n"
        f"  bronze: {tmp_path / 'bronze'}\n"
        f"  silver: {tmp_path / 'silver'}\n",
        encoding="utf-8",
    )
    return str(config_path)


@pytest.fixture(scope="module")
def codes():
    return mp.load_internal_codes()


def shipped(vendor):
    with resources.as_file(resources.files("fincommons").joinpath(
            "data", mp.INTERNAL_WORKBOOKS[vendor])) as path:
        return openpyxl.load_workbook(path)


def requested(workbook, vendor):
    """The codes a workbook asks for, sheet by sheet."""
    asked = {}
    for sheet in workbook.worksheets:
        if sheet.title == "Codes":
            continue
        if vendor == "bloomberg":
            asked[sheet.title] = [c.value for c in sheet[4][1:] if c.value]
        else:
            asked[sheet.title] = [c.value for c in sheet[4] if c.value]
    return asked


# The code list

def test_every_identifier_is_listed_once(codes):
    assert not codes["instr_id"].duplicated().any()


def test_a_ric_names_one_series(codes):
    filled = codes.loc[codes["refinitiv"] != "", "refinitiv"]
    assert not filled.duplicated().any()


def test_a_bloomberg_ticker_and_field_name_one_series(codes):
    """One ticker carries several series -- the level of an index, its dividend
    yield, its implied volatility -- told apart by the field."""
    filled = codes[codes["bloomberg"] != ""]
    keys = list(zip(filled["bloomberg"], filled["bloomberg_field"].replace("", "PX_LAST")))
    assert len(keys) == len(set(keys))


def test_every_row_belongs_to_a_sheet_and_says_whether_it_is_used(codes):
    assert set(codes["sheet"]) <= set(mp.INTERNAL_SHEETS)
    assert all(use == "yes" or use.startswith("no: ") for use in codes["use"])
    for last in codes["last_date"]:
        if last:
            dt.date.fromisoformat(last)


def test_a_rate_a_publisher_delivers_is_not_asked_for(codes):
    """The internal file is merged last, so a vendor's copy of €STR or SOFR
    would replace the publisher's figure."""
    used = set(codes.loc[codes["use"] == "yes", "instr_id"])
    published = set(curves.OVERNIGHT_INSTRUMENT.values()) - set(curves.INTERNAL_OVERNIGHT_INSTRUMENT.values())
    assert not used & published


def test_every_overnight_rate_without_a_publisher_is_asked_for(codes):
    """A currency whose rate only the vendors deliver has a curve only once
    they are asked for it."""
    used = set(codes.loc[codes["use"] == "yes", "instr_id"])
    assert set(curves.INTERNAL_OVERNIGHT_INSTRUMENT.values()) <= used


def test_the_ois_quotes_are_pillars_the_curves_read(codes):
    pillars = codes.loc[codes["sheet"] == "ois", "instr_id"]
    for pillar in pillars:
        _, index, tenor = pillar.split("-")
        assert index in curves.SWAP_INDEX.values()
        assert curves.tenor_in_years(tenor) > 0


def test_the_interbank_swap_quotes_are_pillars_the_curves_read(codes):
    """The swaps of PLN, CZK and HUF reference WIBOR, PRIBOR and BUBOR, and
    their curves are read from these quotes beyond a year; the EUR swaps
    reference EURIBOR, whose projection curve is read from them."""
    pillars = codes.loc[codes["sheet"] == "irs", "instr_id"]
    assert len(pillars) > 0
    indices = set(curves.INTERBANK_INDEX.values()) | {
        index for index, _ in curves.PROJECTION_INDEX.values()}
    for pillar in pillars:
        _, index, tenor = pillar.split("-")
        assert index in indices
        assert curves.tenor_in_years(tenor) > 0


@pytest.mark.parametrize("index, ticker, ric", [("STIBOR", "SKSW", "SEKAB3S"), ("NIBOR", "NKSW", "NOKAB6O")])
def test_the_krona_and_krone_swaps_are_asked_of_every_terminal(index, ticker, ric):
    for tenor in ("2Y", "3Y", "4Y", "5Y", "7Y", "10Y"):
        row = mp.load_internal_codes().set_index("instr_id").loc[f"IRS-{index}-{tenor}"]
        assert (row["bloomberg"], row["refinitiv"]) == (f"{ticker}{tenor[:-1]} Curncy", f"{ric}{tenor}=")
        for vendor, code in (("bloomberg", row["bloomberg"]), ("refinitiv", row["refinitiv"]),
                             ("datastream", f"<{row['refinitiv']}>")):
            assert code in requested(shipped(vendor), vendor)["irs"]


def test_the_bond_futures_are_asked_for_their_settlement_price(codes):
    futures = codes[codes["sheet"] == "futures"]
    assert {"FUT-FGBL", "FUT-FGBM", "FUT-FGBS"} <= set(futures["instr_id"])
    assert set(futures["bloomberg_field"]) == {"PX_SETTLE"}
    # Workspace's historical pricing serves the settlement price as CLOSE.
    assert set(futures["refinitiv_field"]) == {"CLOSE"}


def test_an_implied_volatility_is_named_by_the_isin_of_its_index(codes):
    vols = codes[codes["instr_id"].str.startswith("IV1M-")]
    assert len(vols) > 0
    assert vols["instr_id"].str.fullmatch(r"IV1M-[A-Z]{2}[A-Z0-9]{9}[0-9]").all()


def test_an_index_level_from_the_vendors_is_named_by_its_isin_and_has_no_yahoo_ticker(codes):
    """The vendors deliver an index level only where Yahoo does not, since the
    internal file is merged last and would replace the public series."""
    levels = codes[(codes["sheet"] == "equity") & ~codes["instr_id"].str.contains("-")]
    assert len(levels) > 0
    assert levels["instr_id"].str.fullmatch(r"[A-Z]{2}[A-Z0-9]{9}[0-9]").all()
    yahoo = set(mp.load_list_of_yahoo_tickers()["isin"])
    assert not set(levels["instr_id"]) & yahoo


def test_the_metals_keep_the_identifiers_of_the_lbma_source(codes):
    assert {"CO-GOLD", "CO-SILVER"} <= set(codes["instr_id"])


# The shipped workbooks

@pytest.mark.parametrize("vendor", ["bloomberg", "refinitiv", "datastream"])
def test_the_shipped_workbook_is_the_one_the_code_list_builds(tmp_path, codes, vendor):
    """A row added to the code list without rebuilding the workbook would be
    a series the workbook never asks for."""
    built = tmp_path / "built.xlsx"
    mp.build_internal_workbook(vendor, built)
    assert requested(shipped(vendor), vendor) == requested(openpyxl.load_workbook(built), vendor)

    if vendor == "datastream":
        # Datastream is asked by RIC where the list names no code of its own.
        codes = codes.assign(datastream=[
            own or (f"<{ric}>" if ric else "")
            for own, ric in zip(codes["datastream"], codes["refinitiv"])])
    code_column = vendor
    expected = codes[(codes["use"] == "yes") & (codes[code_column] != "")]
    for sheet, asked in requested(shipped(vendor), vendor).items():
        assert asked == expected.loc[expected["sheet"] == sheet, code_column].tolist()


def test_a_bloomberg_sheet_asks_for_each_ticker_with_a_bdh_formula():
    sheet = shipped("bloomberg")["rates"]
    assert sheet["A1"].value == "Startdatum"
    assert sheet["A7"].value.startswith("=_xll.BDH(B$4,B$6,$B1,$B2,")
    assert '"Dts=S"' in sheet["A7"].value
    assert sheet["C7"].value.startswith("=_xll.BDH(C$4,C$6,$B1,$B2,")


def test_a_refinitiv_sheet_asks_for_each_ric_with_its_field():
    sheet = shipped("refinitiv")["metals"]
    assert sheet["A1"].value == "Parameter"
    assert sheet["A4"].value == "XAU=" and sheet["A5"].value == "CLOSE"
    # The form Workspace's Formula Builder writes, with the cell as destination.
    assert sheet["A6"].value == '=RDP.HistoricalPricing(A$4,A$5,$B$1,,"CH:Fd RH:Timestamp",A6)'
    assert "SOURCE:RFV" in sheet["B1"].value


def test_the_workbooks_are_copied_where_they_can_be_refreshed(tmp_path):
    written = mp.copy_internal_workbooks(tmp_path / "out")
    assert sorted(p.rsplit("/", 1)[-1] for p in written) == sorted(mp.INTERNAL_WORKBOOKS.values())


# Reading a refreshed workbook

def refreshed_bloomberg(tmp_path, values_by_ticker, days):
    """A one-sheet Bloomberg workbook as the add-in leaves it; a key is a ticker or a (ticker, field) pair."""
    workbook = openpyxl.Workbook()
    sheet = workbook.active
    sheet.title = "rates"
    sheet["A1"], sheet["B1"] = "Startdatum", dt.datetime(2023, 6, 1)
    sheet["A6"] = "Dates"
    for i, key in enumerate(values_by_ticker, start=2):
        ticker, field = key if isinstance(key, tuple) else (key, "PX_LAST")
        sheet.cell(row=4, column=i, value=ticker)
        sheet.cell(row=6, column=i, value=field)
    for r, day in enumerate(days, start=7):
        sheet.cell(row=r, column=1, value=day)
        for i, values in enumerate(values_by_ticker.values(), start=2):
            sheet.cell(row=r, column=i, value=values[r - 7])
    path = tmp_path / "bloomberg.xlsx"
    workbook.save(path)
    return path


def test_a_bloomberg_sheet_is_read_into_the_three_columns(tmp_path):
    days = [dt.datetime(2023, 6, 29), dt.datetime(2023, 6, 30), dt.datetime(2023, 7, 3)]
    path = refreshed_bloomberg(tmp_path, {
        "EUR003M Index": [3.5, 3.6, 3.7],
        "US00O/N Index": [5.0, 5.1, 5.1],      # USD LIBOR overnight ceased 2023-06-30
        "ESTRON Index": [3.4, 3.4, 3.4],       # delivered by the ECB
        "WIBR3M Index": ["#N/A N/A", 6.9, 6.9],
    }, days)

    out = mp.read_internal_workbook(path)

    assert out.to_dict("records") == [
        {"ref_date": "2023-06-29", "instr_id": "IBOR-EUR3M", "value": 3.5},
        {"ref_date": "2023-06-30", "instr_id": "IBOR-EUR3M", "value": 3.6},
        {"ref_date": "2023-07-03", "instr_id": "IBOR-EUR3M", "value": 3.7},
        {"ref_date": "2023-06-30", "instr_id": "IBOR-PLN3M", "value": 6.9},
        {"ref_date": "2023-07-03", "instr_id": "IBOR-PLN3M", "value": 6.9},
        {"ref_date": "2023-06-29", "instr_id": "IBOR-USDON", "value": 5.0},
        {"ref_date": "2023-06-30", "instr_id": "IBOR-USDON", "value": 5.1},
    ]


def test_a_last_bloomberg_row_that_repeats_the_one_before_is_dropped(tmp_path):
    days = [dt.datetime(2025, 7, 25), dt.datetime(2025, 7, 28), dt.datetime(2025, 7, 29)]
    path = refreshed_bloomberg(tmp_path, {
        "EUR003M Index": [1.97, 2.02, 2.02],
        "WIBR3M Index": [4.96, 4.95, 4.95],
    }, days)

    out = mp.read_internal_workbook(path)

    assert out["ref_date"].max() == "2025-07-28"


def test_a_refinitiv_sheet_is_read_with_its_own_dates_per_ric(tmp_path):
    workbook = openpyxl.Workbook()
    sheet = workbook.active
    sheet.title = "metals"
    sheet["A1"] = "Parameter"
    sheet["A4"], sheet["D4"] = "XAU=", "XAG="
    sheet["A6"], sheet["B6"], sheet["D6"], sheet["E6"] = "Timestamp", "CLOSE", "Timestamp", "CLOSE"
    for r, (day, gold) in enumerate([(26, 2676.0), (25, 2675.0), (24, 2674.0)], start=7):
        sheet.cell(row=r, column=1, value=dt.datetime(2026, 11, day))
        sheet.cell(row=r, column=2, value=gold)
    for r, (day, silver) in enumerate([(26, 31.26), (24, 31.24)], start=7):
        sheet.cell(row=r, column=4, value=dt.datetime(2026, 11, day))
        sheet.cell(row=r, column=5, value=silver)
    path = tmp_path / "refinitiv.xlsx"
    workbook.save(path)

    out = mp.read_internal_workbook(path)

    assert out.to_dict("records") == [
        {"ref_date": "2026-11-24", "instr_id": "CO-GOLD", "value": 2674.0},
        {"ref_date": "2026-11-25", "instr_id": "CO-GOLD", "value": 2675.0},
        {"ref_date": "2026-11-26", "instr_id": "CO-GOLD", "value": 2676.0},
        {"ref_date": "2026-11-24", "instr_id": "CO-SILVER", "value": 31.24},
        {"ref_date": "2026-11-26", "instr_id": "CO-SILVER", "value": 31.26},
    ]


def test_one_ticker_under_two_fields_is_read_into_two_series(tmp_path):
    days = [dt.datetime(2026, 11, 27), dt.datetime(2026, 11, 30), dt.datetime(2026, 12, 1)]
    path = refreshed_bloomberg(tmp_path, {"SXAP Index": [420.0, 421.0, 422.0],
                                          ("SXAP Index", "EQY_DVD_YLD_12M"): [4.1, 4.1, 4.2]}, days)

    out = mp.read_internal_workbook(path)

    by_id = out.groupby("instr_id")["value"].last().to_dict()
    assert by_id == {"EU0009658681": 422.0, "DY-EU0009658681": 4.2}


def test_a_field_the_list_does_not_name_for_a_ticker_is_refused(tmp_path):
    path = refreshed_bloomberg(tmp_path, {("SXAP Index", "PX_VOLUME"): [1.0]}, [dt.datetime(2026, 1, 2)])

    with pytest.raises(ValueError, match="SXAP Index PX_VOLUME"):
        mp.read_internal_workbook(path)


def test_a_code_the_list_does_not_know_is_refused(tmp_path):
    path = refreshed_bloomberg(tmp_path, {"XYZ123 Index": [1.0]}, [dt.datetime(2026, 1, 2)])

    with pytest.raises(ValueError, match="XYZ123 Index"):
        mp.read_internal_workbook(path)


def test_the_first_workbook_wins_where_two_deliver_the_same_series(tmp_path):
    first_dir, second_dir = tmp_path / "first", tmp_path / "second"
    first_dir.mkdir(); second_dir.mkdir()
    first = refreshed_bloomberg(first_dir, {"EUR003M Index": [2.0]}, [dt.datetime(2026, 1, 2)])
    # The second delivers the same day with another value, and a day the first lacks.
    second = refreshed_bloomberg(second_dir, {"EUR003M Index": [9.0, 1.9]},
                                 [dt.datetime(2026, 1, 2), dt.datetime(2026, 1, 5)])

    out = mp.write_internal_file([first, second], path=tmp_path / "internal.csv")

    values = dict(zip(out["ref_date"].astype(str), out["value"]))
    assert values == {"2026-01-02": 2.0, "2026-01-05": 1.9}


def test_the_file_is_written_where_the_silver_stage_picks_it_up(tmp_path, data_lake):
    path = refreshed_bloomberg(tmp_path, {"EUR003M Index": [2.0]}, [dt.datetime(2026, 1, 2)])

    mp.write_internal_file([path], config_path=data_lake)

    written = pd.read_csv(
        f"{mp.path_bronze_internal_marketpricedata(data_lake)}/{mp.INTERNAL_FILE}")
    assert list(written.columns) == ["ref_date", "instr_id", "value"]
    assert written.iloc[0].tolist() == ["2026-01-02", "IBOR-EUR3M", 2.0]


def test_a_series_that_is_no_price_is_asked_for_under_its_own_field():
    """The dividend yield of an index is a field of the index, not its price."""
    sheet = shipped("bloomberg")["equity"]
    assert sheet["B4"].value == "SX5E Index"
    assert sheet["B6"].value == "EQY_DVD_YLD_12M"
    assert shipped("bloomberg")["rates"]["B6"].value == "PX_LAST"


# The landing zone
# --------------------------------------------------------------------------


def refreshed_refinitiv_like(path):
    """A workbook whose one sheet carries the Refinitiv mark in A1."""
    workbook = openpyxl.Workbook()
    workbook.active["A1"] = "Parameter"
    workbook.save(path)
    return path


@pytest.fixture
def lake_with_landing(tmp_path):
    config = tmp_path / "paths.yaml"
    config.write_text(
        "marketpricedata:\n"
        f"  landing: {tmp_path / 'landing'}\n"
        f"  bronze: {tmp_path / 'bronze'}\n"
        f"  silver: {tmp_path / 'silver'}\n", encoding="utf-8")
    mp.create_directory_tree(str(config))
    return str(config), tmp_path / "landing"


def test_the_landing_zone_is_created_with_the_tree(lake_with_landing):
    config, landing = lake_with_landing
    assert landing.is_dir()
    assert mp.path_landing_marketpricedata(config) == str(landing)


def test_without_a_landing_zone_nothing_is_read(data_lake):
    assert mp.path_landing_marketpricedata(data_lake) is None
    assert mp.landing_workbooks(data_lake) == []
    assert mp.update_internal_file_from_landing(data_lake) is None


def test_a_workbook_is_recognised_by_its_sheets_not_its_name(tmp_path):
    named_wrongly = refreshed_bloomberg(tmp_path, {"EUR003M Index": [2.0]}, [dt.datetime(2026, 1, 2)])
    renamed = named_wrongly.rename(tmp_path / "refinitiv rates.xlsx")
    other = openpyxl.Workbook()
    other.active["A1"] = "notes"
    other.save(tmp_path / "notes.xlsx")

    assert mp.workbook_vendor(renamed) == "bloomberg"
    assert mp.workbook_vendor(refreshed_refinitiv_like(tmp_path / "x.xlsx")) == "refinitiv"
    assert mp.workbook_vendor(tmp_path / "notes.xlsx") is None


def test_every_workbook_in_the_landing_zone_is_read_bloomberg_first(lake_with_landing, caplog):
    """Several workbooks under any name; Bloomberg's value is kept where a
    Refinitiv workbook delivers the same series on the same day, a workbook
    the package did not build is named and left out, and Excel's lock file
    is passed over."""
    config, landing = lake_with_landing
    one, two = landing / "a", landing / "b"
    one.mkdir(); two.mkdir()
    rates = refreshed_bloomberg(one, {"EUR003M Index": [2.0]}, [dt.datetime(2026, 1, 2)])
    swaps = refreshed_bloomberg(two, {"EUR006M Index": [2.5]}, [dt.datetime(2026, 1, 2)])
    rates.rename(landing / "z rates.xlsx")
    swaps.rename(landing / "swaps of january.xlsx")
    refreshed_refinitiv_like(landing / "a refinitiv.xlsx")
    other = openpyxl.Workbook()
    other.active["A1"] = "notes"
    other.save(landing / "notes.xlsx")
    (landing / "~$z rates.xlsx").write_bytes(b"lock")

    with caplog.at_level("WARNING"):
        workbooks = mp.landing_workbooks(config)
        written = mp.update_internal_file_from_landing(config)

    names = [pathlib.Path(w).name for w in workbooks]
    assert names[-1] == "a refinitiv.xlsx"
    assert set(names[:2]) == {"z rates.xlsx", "swaps of january.xlsx"}
    assert sorted(written["instr_id"]) == ["IBOR-EUR3M", "IBOR-EUR6M"]
    assert any(r.ctx.get("file") == "notes.xlsx" for r in caplog.records)
    internal = pathlib.Path(mp.path_bronze_internal_marketpricedata(config)) / mp.INTERNAL_FILE
    assert internal.is_file()


def test_an_empty_landing_zone_keeps_a_file_placed_by_hand(lake_with_landing):
    config, _ = lake_with_landing
    internal = pathlib.Path(mp.path_bronze_internal_marketpricedata(config)) / mp.INTERNAL_FILE
    internal.write_text("ref_date,instr_id,value\n2026-01-02,IBOR-EUR3M,2.0\n", encoding="utf-8")

    assert mp.update_internal_file_from_landing(config) is None
    assert "IBOR-EUR3M" in internal.read_text(encoding="utf-8")


# The Datastream workbook
# --------------------------------------------------------------------------


def test_a_datastream_sheet_asks_for_each_series_with_a_dsgrid_formula():
    sheet = shipped("datastream")["metals"]
    assert sheet["A1"].value == "Datastream"
    assert sheet["B1"].value == f"{mp.internal_workbooks.FIRST_DATE:%Y-%m-%d}"
    # Asked by its RIC, which Datastream looks up, under the default datatype.
    assert sheet["A4"].value == "<XAU=>" and sheet["A5"].value is None
    assert sheet["A6"].value.startswith('=DSGRID(A$4,""&A$5,""&$B$1,""&$B$2,"D",')
    assert "RowHeader=true;ColHeader=true" in sheet["A6"].value
    assert sheet["D6"].value.startswith('=DSGRID(D$4,""&D$5,')


def refreshed_datastream(path, blocks, codes=None):
    """A Datastream sheet as DSGRID fills it: per series a header row and then
    dates and values, an error text where Datastream has no value."""
    workbook = openpyxl.Workbook()
    sheet = workbook.active
    sheet.title = "metals"
    sheet["A1"], sheet["B1"] = "Datastream", "2026-11-01"
    for i, (code, field, rows) in enumerate(blocks):
        column = 1 + 3 * i
        sheet.cell(row=4, column=column, value=code)
        sheet.cell(row=5, column=column, value=field)
        sheet.cell(row=6, column=column, value="Code")
        sheet.cell(row=6, column=column + 1, value=code)
        for r, (day, value) in enumerate(rows, start=7):
            sheet.cell(row=r, column=column, value=dt.datetime(2026, 11, day))
            sheet.cell(row=r, column=column + 1, value=value)
    workbook.save(path)
    return path


def test_a_datastream_sheet_is_read_with_its_own_dates_per_code(tmp_path):
    path = refreshed_datastream(tmp_path / "datastream.xlsx", [
        ("<XAU=>", None, [(24, 2674.0), (25, "$$ER: 0904,NO DATA AVAILABLE"), (26, 2676.0)]),
        ("<XAG=>", None, [(24, 31.24)]),
    ])

    out = mp.read_internal_workbook(path)

    assert out.to_dict("records") == [
        {"ref_date": "2026-11-24", "instr_id": "CO-GOLD", "value": 2674.0},
        {"ref_date": "2026-11-26", "instr_id": "CO-GOLD", "value": 2676.0},
        {"ref_date": "2026-11-24", "instr_id": "CO-SILVER", "value": 31.24},
    ]
    assert mp.workbook_vendor(path) == "datastream"


def test_a_datastream_code_of_the_lists_own_replaces_the_ric(tmp_path, codes):
    own = codes.copy()
    gold = own["instr_id"] == "CO-GOLD"
    own.loc[gold, ["datastream", "datastream_field", "datastream_status"]] = \
        ["GOLDBLN", "P", "confirmed"]

    built = tmp_path / "built.xlsx"
    mp.build_internal_workbook("datastream", built, codes=own)
    metals = openpyxl.load_workbook(built)["metals"]
    asked = [(c.value, metals.cell(row=5, column=c.column).value) for c in metals[4] if c.value]
    assert ("GOLDBLN", "P") in asked and ("<XAU=>", None) not in asked

    path = refreshed_datastream(tmp_path / "refreshed.xlsx", [("GOLDBLN", "P", [(24, 2674.0)])])
    assert mp.read_internal_workbook(path, codes=own)["instr_id"].tolist() == ["CO-GOLD"]


def test_a_datastream_datatype_the_list_does_not_name_is_refused(tmp_path):
    path = refreshed_datastream(tmp_path / "datastream.xlsx", [("<XAU=>", "MV", [(24, 1.0)])])

    with pytest.raises(ValueError, match="<XAU=> MV"):
        mp.read_internal_workbook(path)


def test_a_datastream_workbook_in_the_landing_zone_is_read_after_the_others(lake_with_landing):
    """Bloomberg's value is kept where Datastream delivers the same series on
    the same day, and Datastream fills the days the others lack."""
    config, landing = lake_with_landing
    (landing / "b").mkdir()
    bloomberg = refreshed_bloomberg(landing / "b", {"EUR003M Index": [2.0]}, [dt.datetime(2026, 11, 24)])
    bloomberg.rename(landing / "b rates.xlsx")
    refreshed_datastream(landing / "a datastream.xlsx", [
        ("<EURIBOR3MD=>", None, [(24, 9.9), (25, 2.1)]),
    ])

    names = [pathlib.Path(w).name for w in mp.landing_workbooks(config)]
    written = mp.update_internal_file_from_landing(config)

    assert names == ["b rates.xlsx", "a datastream.xlsx"]
    assert written.to_dict("records") == [
        {"ref_date": "2026-11-24", "instr_id": "IBOR-EUR3M", "value": 2.0},
        {"ref_date": "2026-11-25", "instr_id": "IBOR-EUR3M", "value": 2.1},
    ]
