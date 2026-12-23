"""Tests of the macroeconomic series for Europe.

The module asks the SDMX services of Eurostat, the ECB, the OECD and the BIS
for every series of its catalogue, keeps each answer in the Bronze layer and
rebuilds an area's partition of the Silver table from them. The tests answer
the requests with small SDMX-CSV texts of their own, in each publisher's
variant, through a session that stands in for the network, so that nothing
here goes online.

They check the catalogue against EA-MD-QD, the codes each publisher gives an
area, the reading of an answer and of its flags, the unit labour costs the
module computes, what a run does with a series that is unavailable or fails,
the table it writes, in parquet and in Delta, and the panel and the overview
built from it.
"""

from __future__ import annotations

import datetime
import os
import re

import pandas
import pytest

import fincommons.macromonitoringeurope as mme
from fincommons import contracts
from fincommons.macromonitoringeurope import bronze as mme_bronze

#: The series of EA-MD-QD, by mnemonic, with a dot where the release has one.
#: ULCMQ, the unit labour costs of mining, has no quarterly source and is
#: the one series the catalogue leaves out.
EA_MD_QD = """
GDP EXPGS IMPGS GFCE HFCE CONSD CONSSD CONSSV CONSND GCF GFCF GFACON GFAMG AHRDI AHFCE
GNFCPS GNFCIR GHIR GHSR TEMP EMP SEMP THOURS EMPAG EMPIN EMPMN EMPCON EMPRT EMPIT EMPFC
EMPRE EMPPR EMPPA EMPENT UNETOT UNEO25 UNEU25 RPRP WS ESC TASS.SDB TASS.LDB TASS.SLN
TASS.LLN TLB.SDB TLB.LDB TLB.SLN TLB.LLN NFCASS NFCASS.SLN NFCASS.LLN NFCLB NFCLB.SLN
NFCLB.LLN GGASS GGASS.SLN GGASS.LLN GGLB GGLB.SLN GGLB.LLN HHASS HHASS.SLN HHASS.LLN HHLB
HHLB.SLN HHLB.LLN ULCIN ULCMQ ULCMN ULCCON ULCRT ULCFC ULCRE ULCPR REER42 ERUS SHIX IRT3M
IRT6M LTIRT IPMN IPCAG IPCOG IPDCOG IPNDCOG IPING IPNRG TRNMN TRNCAG TRNCOG TRNDCOG
TRNNDCOG TRNING TRNNRG CAREG PPICAG PPICOG PPIDCOG PPINDCOG PPIING PPINRG HICPOV HICPNEF
HICPG HICPIN HICPSV HICPNG DFGDP HPRC ICONFIX CCONFIX ESENTIX KCONFIX RTCONFIX SCONFIX
BCI CCI CURR M1 M2
""".split()


# Answers of the publishers
# --------------------------------------------------------------------------


def eurostat_answer(key, periods, values, flags=None):
    dims = key.split(".")
    header = "DATAFLOW,LAST UPDATE," + ",".join(f"d{i}" for i in range(len(dims))) \
        + ",TIME_PERIOD,OBS_VALUE,OBS_FLAG,CONF_STATUS"
    flags = flags or [""] * len(periods)
    lines = [header] + [
        f"ESTAT:X(1.0),01/12/26 23:00:00,{','.join(dims)},{p},{v},{f},"
        for p, v, f in zip(periods, values, flags)]
    return "\n".join(lines) + "\n"


def ecb_answer(key, periods, values, statuses=None):
    statuses = statuses or ["A"] * len(periods)
    lines = ["KEY,FREQ,TIME_PERIOD,OBS_VALUE,OBS_STATUS,OBS_CONF"] + [
        f"BSI.{key},M,{p},{v},{s},F" for p, v, s in zip(periods, values, statuses)]
    return "\n".join(lines) + "\n"


def quarters(start_year, n):
    return [f"{start_year + i // 4}-Q{i % 4 + 1}" for i in range(n)]


def months(start_year, n):
    return [f"{start_year + i // 12}-{i % 12 + 1:02d}" for i in range(n)]


class Response:
    def __init__(self, status_code, text=""):
        self.status_code = status_code
        self.text = text


class Session:
    """Stands in for the network: answers each request from a function of its URL."""

    def __init__(self, answer):
        self.answer = answer
        self.urls = []

    def get(self, url, timeout=None, headers=None):
        self.urls.append(url)
        return self.answer(url)


def synthetic_answer(url):
    """A plausible answer for any series of the catalogue: a rising series."""
    key = re.search(r"/data/(?:[^/]+/)*?([^/?]+)\?", url).group(1)
    if "MONTHLY" in url or ".M." in f".{key}." or key.startswith("M."):
        periods = months(2020, 36)
    else:
        periods = quarters(2020, 12)
    values = [100 + i for i in range(len(periods))]
    if "ecb.europa.eu" in url:
        return Response(200, ecb_answer(key, periods, values))
    if "sdmx.oecd.org" in url or "bis.org" in url:
        lines = ["TIME_PERIOD,OBS_VALUE,OBS_STATUS"] + [f"{p},{v},A" for p, v in zip(periods, values)]
        return Response(200, "\n".join(lines) + "\n")
    return Response(200, eurostat_answer(key, periods, values))


@pytest.fixture
def data_lake(tmp_path):
    """A configuration file pointing at an empty data lake."""
    config_path = tmp_path / "paths.yaml"
    config_path.write_text(
        "macromonitoringeurope:\n"
        f"  bronze: {tmp_path / 'bronze'}\n"
        f"  silver: {tmp_path / 'silver'}\n",
        encoding="utf-8",
    )
    config_path = str(config_path)
    mme.create_directory_tree(config_path)
    return config_path


@pytest.fixture(autouse=True)
def no_pause(monkeypatch):
    monkeypatch.setattr(mme_bronze.time, "sleep", lambda seconds: None)


# The catalogue
# --------------------------------------------------------------------------


def test_the_catalogue_covers_every_series_of_ea_md_qd_but_one():
    catalogue = mme.indicators()
    named = {name.replace(".", "_") for name in EA_MD_QD}

    assert named - set(catalogue["indicator"]) == {"ULCMQ"}
    assert set(catalogue.loc[catalogue["ea_md_qd"], "indicator"]) == named - {"ULCMQ"}


def test_an_indicator_is_a_name_a_formula_can_use_and_appears_once():
    catalogue = mme.indicators()

    assert catalogue["indicator"].is_unique
    assert catalogue["indicator"].str.fullmatch(r"[A-Z][A-Z0-9_]*").all()


def test_every_row_states_what_the_module_needs_of_it():
    catalogue = mme.indicators()

    assert set(catalogue["freq"]) <= {"M", "Q"}
    for column in mme.TRANSFORMATION_SETS.values():
        assert set(catalogue[column]) <= set(mme.TRANSFORMATIONS)
    assert set(catalogue.loc[catalogue["ea_md_qd"], "tcode_source"]) == {"release"}
    assert set(catalogue.loc[~catalogue["ea_md_qd"], "tcode_source"]) == {"assumed"}
    assert set(catalogue["aggregation"]) <= {"sum", "mean"}
    assert set(catalogue["agency"]) <= {"ESTAT", "ECB", "OECD.SDD.STES", "BIS", mme.COMPUTED}
    assert (catalogue["name"].str.len() > 5).all()
    assert (catalogue["unit_measure"] != "").all() and (catalogue["euro_area"] != "").all()


def test_a_series_for_every_area_has_a_place_for_the_area_in_its_key():
    catalogue = mme.indicators()
    published = catalogue[(catalogue["agency"] != mme.COMPUTED) & (catalogue["areas"] == "")]

    assert published["key"].str.contains("{area}", regex=False).all()


def test_the_codes_are_those_of_the_release_for_the_euro_area():
    codes = mme.indicators().set_index("indicator")

    # Interest rates and unemployment rates stay in levels in the baseline,
    # the light set; the heavy set differences both, BLT unemployment only.
    assert codes.loc["LTIRT", ["tcode_light", "tcode_heavy", "tcode_blt"]].tolist() == [4, 5, 4]
    assert codes.loc["UNETOT", ["tcode_light", "tcode_heavy", "tcode_blt"]].tolist() == [4, 5, 5]
    assert codes.loc["GDP", "tcode_light"] == 2 and codes.loc["ICONFIX", "tcode_light"] == 4
    assert codes.loc["CAREG", "aggregation"] == "sum" and codes.loc["HICPOV", "aggregation"] == "mean"


def test_a_country_of_ea_md_qd_has_its_own_codes_where_the_release_says_so():
    assert mme.transformation_codes("NL")["EMP"] == 3
    assert mme.transformation_codes("AT")["KCONFIX"] == 5
    # Every other area takes the euro area's.
    assert mme.transformation_codes("CZ")["KCONFIX"] == 4
    assert mme.transformation_codes("EA")["EMP"] == 2
    assert mme.transformation_codes("AT", "heavy")["LTIRT"] == 5
    with pytest.raises(ValueError, match="light"):
        mme.transformation_codes("AT", "medium")


def test_a_computed_series_is_computed_from_series_of_the_catalogue():
    catalogue = mme.indicators()
    computed = catalogue[catalogue["agency"] == mme.COMPUTED]

    assert len(computed) == 7
    for formula in computed["formula"]:
        assert set(mme.operands(formula)) <= set(catalogue["indicator"])
    assert (catalogue.loc[catalogue["agency"] != mme.COMPUTED, "formula"] == "").all()


def test_the_catalogue_is_filtered_by_group_and_by_membership_of_ea_md_qd():
    assert set(mme.indicators("PR")["group"]) == {"PR"}
    assert set(mme.indicators(["PR", "CONF"])["group"]) == {"PR", "CONF"}
    assert set(mme.indicators(ea_md_qd=False)["group"]) == {"INPUT"}


# Areas
# --------------------------------------------------------------------------


@pytest.mark.parametrize("given, code", [("AT", "AT"), ("at", "AT"), ("EL", "GR"),
                                         ("GR", "GR"), ("U2", "EA"), ("EA20", "EA"),
                                         ("UK", "GB"), ("ea", "EA")])
def test_an_area_is_accepted_under_the_names_it_goes_by(given, code):
    assert mme.check_area(given) == code


def test_an_unknown_area_names_those_that_are_known():
    with pytest.raises(ValueError, match="AT, BE"):
        mme.check_area("XX")


def test_a_list_of_areas_keeps_each_once_in_its_order():
    assert mme.check_areas(["at", "EA", "AT", "EL"]) == ["AT", "EA", "GR"]
    assert mme.check_areas("DE") == ["DE"]
    with pytest.raises(ValueError):
        mme.check_areas([])


def test_each_publisher_is_asked_with_its_own_code_of_an_area():
    assert mme.area_code("ESTAT", "GR", "EA21") == "EL"
    assert mme.area_code("ESTAT", "GB", "EA21") == "UK"
    assert mme.area_code("ECB", "GR", "U2") == "GR"
    assert mme.area_code("OECD.SDD.STES", "AT", "EA20") == "AUT"
    assert mme.area_code("BIS", "EA", "XM") == "XM"


def test_a_request_names_the_dataflow_and_the_key_of_the_area():
    catalogue = mme.indicators().set_index("indicator", drop=False)

    assert mme.request_url(catalogue.loc["GDP"], "GR") == (
        "https://ec.europa.eu/eurostat/api/dissemination/sdmx/2.1/data/"
        "NAMQ_10_GDP/Q.CLV20_MEUR.SCA.B1GQ.EL?format=SDMX-CSV")
    assert mme.request_url(catalogue.loc["BCI"], "AT") == (
        "https://sdmx.oecd.org/public/rest/data/OECD.SDD.STES,DSD_STES@DF_CLI,4.1/"
        "AUT.M.BCICP.IX._Z.AA.IX._Z.H?format=csvfile")
    assert mme.request_url(catalogue.loc["M1"], "EA") == (
        "https://data-api.ecb.europa.eu/service/data/BSI/"
        "M.U2.Y.V.M10.X.1.U2.2300.Z01.E?format=csvdata")
    assert mme.request_url(catalogue.loc["HPRC"], "EA").startswith(
        "https://stats.bis.org/api/v1/data/WS_SPP/Q.XM.R.628?")
    assert mme.dataflow_id(catalogue.loc["GDP"]) == "ESTAT:NAMQ_10_GDP(1.0)"


def test_a_series_of_the_euro_area_alone_is_not_asked_for_a_country():
    catalogue = mme.indicators().set_index("indicator", drop=False)

    assert not mme.applies_to(catalogue.loc["M1"], "AT")
    assert mme.applies_to(catalogue.loc["M1"], "EA")
    assert mme.applies_to(catalogue.loc["GDP"], "AT")


# Periods and answers
# --------------------------------------------------------------------------


@pytest.mark.parametrize("period, end", [
    ("2024", datetime.date(2024, 12, 31)), ("2024-S1", datetime.date(2024, 6, 30)),
    ("2024-Q1", datetime.date(2024, 3, 31)), ("2024-Q4", datetime.date(2024, 12, 31)),
    ("2024-02", datetime.date(2024, 2, 29)), ("2023-02", datetime.date(2023, 2, 28)),
    ("2024-02-15", datetime.date(2024, 2, 15))])
def test_a_period_is_dated_by_its_last_day(period, end):
    assert mme.period_end(period) == end


@pytest.mark.parametrize("period", ["2024-Q5", "24-01", "2024M01", ""])
def test_a_period_that_is_not_sdmx_is_refused(period):
    with pytest.raises(ValueError):
        mme.period_end(period)


def test_an_answer_of_eurostat_is_read_with_its_flags_in_sdmx_codes():
    text = eurostat_answer("Q.CLV20_MEUR.SCA.B1GQ.AT", ["2024-Q2", "2024-Q1", "2024-Q3", "2024-Q4"],
                           ["2", "1", "", "4"], ["p", "", "", "bp"])

    obs = mme.parse_answer(text, eurostat=True)

    assert obs["time_period"].tolist() == ["2024-Q1", "2024-Q2", "2024-Q4"]
    assert obs["obs_value"].tolist() == [1.0, 2.0, 4.0]
    assert obs["obs_status"].tolist() == ["A", "P", "B"]


def test_an_answer_of_the_other_publishers_keeps_its_status():
    obs = mme.parse_answer(ecb_answer("M.U2", ["2024-01", "2024-02"], [1, 2], ["A", "E"]))

    assert obs["obs_status"].tolist() == ["A", "E"]


def test_an_answer_with_a_period_twice_is_more_than_one_series():
    text = eurostat_answer("Q", ["2024-Q1", "2024-Q1"], ["1", "2"])

    with pytest.raises(mme.AnswerError, match="more than one series"):
        mme.parse_answer(text, eurostat=True)


@pytest.mark.parametrize("text, problem", [
    ("<html><body>Service unavailable</body></html>", "not SDMX-CSV"),
    ("TIME_PERIOD,OBS_VALUE\n2024-01,n/a\n", "not numbers")])
def test_an_answer_that_is_not_a_series_is_refused(text, problem):
    with pytest.raises(mme.AnswerError, match=problem):
        mme.parse_answer(text)


def test_the_rows_of_an_answer_say_where_they_come_from():
    row = mme.indicators().set_index("indicator", drop=False).loc["GDP"]
    text = eurostat_answer("Q.CLV20_MEUR.SCA.B1GQ.EL", ["2024-Q1"], ["7"])

    rows = mme.observations(row, "GR", text)

    assert rows.columns.tolist() == mme.silver_schema.names
    assert rows.iloc[0].to_dict() == {
        "ref_area": "GR", "indicator": "GDP", "freq": "Q", "time_period": "2024-Q1",
        "ref_date": datetime.date(2024, 3, 31), "obs_value": 7.0, "obs_status": "A",
        "unit_measure": "CLV20_MEUR", "adjustment": "Y",
        "dataflow": "ESTAT:NAMQ_10_GDP(1.0)", "series_key": "Q.CLV20_MEUR.SCA.B1GQ.EL"}


# The series the module computes
# --------------------------------------------------------------------------


def input_rows(values, statuses=None):
    """Rows of the inputs of the unit labour costs of manufacturing."""
    statuses = statuses or {}
    frames = []
    for name, series in values.items():
        frames.append(pandas.DataFrame({
            "ref_area": "AT", "indicator": name, "freq": "Q",
            "time_period": list(series), "obs_value": list(series.values()),
            "obs_status": [statuses.get((name, p), "A") for p in series]}))
    return pandas.concat(frames, ignore_index=True)


def test_unit_labour_costs_are_compensation_per_employee_over_output_per_person():
    row = mme.indicators().set_index("indicator", drop=False).loc["ULCMN"]
    rows = input_rows({"D1_C": {"2024-Q1": 100.0, "2024-Q2": 110.0},
                       "SAL_C": {"2024-Q1": 10.0, "2024-Q2": 10.0},
                       "GVA_C": {"2024-Q1": 200.0, "2024-Q2": 200.0},
                       "EMPMN": {"2024-Q1": 20.0}},
                      {("D1_C", "2024-Q1"): "P", ("GVA_C", "2024-Q1"): "B"})

    out = mme.compute(row, "AT", rows)

    assert out["time_period"].tolist() == ["2024-Q1"]   # EMPMN lacks 2024-Q2
    assert out["obs_value"].tolist() == [pytest.approx((100 / 10) / (200 / 20))]
    assert out["obs_status"].tolist() == ["B"]
    assert out["dataflow"].tolist() == ["FINCOMMONS:MME_DERIVED(1.0)"]
    assert out["series_key"].tolist() == ["Q.ULCMN.AT"]


def test_a_computed_series_without_one_of_its_inputs_has_no_rows():
    row = mme.indicators().set_index("indicator", drop=False).loc["ULCMN"]
    rows = input_rows({"D1_C": {"2024-Q1": 1.0}})

    assert mme.compute(row, "AT", rows).empty


def test_a_formula_may_name_indicators_and_do_arithmetic_and_nothing_else():
    row = {"indicator": "X", "formula": "__import__('os').system('true')",
           "freq": "Q", "agency": "FINCOMMONS", "dataflow": "D", "version": "1"}

    with pytest.raises(ValueError, match="characters a formula may not have"):
        mme.compute(row, "AT", input_rows({"D1_C": {"2024-Q1": 1.0}}))


def test_a_run_for_a_computed_series_collects_its_inputs():
    selected = set(mme_bronze.select(["ULCMN"])["indicator"])

    assert selected == {"ULCMN", "D1_C", "SAL_C", "GVA_C", "EMPMN"}
    with pytest.raises(ValueError, match="NOPE"):
        mme_bronze.select(["GDP", "NOPE"])


# The Bronze layer
# --------------------------------------------------------------------------


def gdp():
    return mme.indicators().set_index("indicator", drop=False).loc["GDP"]


def test_a_series_is_kept_as_the_publisher_sent_it(data_lake):
    text = eurostat_answer("Q.CLV20_MEUR.SCA.B1GQ.AT", ["2024-Q1", "2024-Q2"], ["1", "2"])

    entry = mme.collect_series(data_lake, gdp(), "AT", Session(lambda url: Response(200, text)))

    assert entry["status"] == "collected" and entry["observations"] == 2
    with open(mme.path_bronze_series(data_lake, "AT", "GDP"), encoding="utf-8") as handle:
        assert handle.read() == text


@pytest.mark.parametrize("response", [Response(404, "No Results Found"),
                                      Response(400, "Invalid geo"),
                                      Response(200, "TIME_PERIOD,OBS_VALUE\n"),
                                      Response(200, "")])
def test_a_series_the_publisher_does_not_have_is_unavailable(data_lake, response):
    entry = mme.collect_series(data_lake, gdp(), "AT", Session(lambda url: response))

    assert entry["status"] == "unavailable"
    assert not os.path.exists(mme.path_bronze_series(data_lake, "AT", "GDP"))


@pytest.mark.parametrize("response", [Response(404, "No Results Found"),
                                      Response(400, "Invalid geo"),
                                      Response(200, "TIME_PERIOD,OBS_VALUE\n"),
                                      Response(200, "")])
def test_a_series_the_publisher_no_longer_has_is_kept_and_counted(data_lake, response):
    mme.update_bronze_macromonitoringeurope(data_lake, "AT", ["GDP"], Session(synthetic_answer))
    path = mme.path_bronze_series(data_lake, "AT", "GDP")
    with open(path, encoding="utf-8") as handle:
        earlier = handle.read()

    outcome = mme.update_bronze_macromonitoringeurope(
        data_lake, "AT", ["GDP"], Session(lambda url: response))

    assert outcome["failed_sources"] == ["bronze/AT/GDP"] and outcome["unavailable"] == 0
    assert "no longer has" in mme.read_collection(data_lake, "AT")["GDP"]["message"]
    with open(path, encoding="utf-8") as handle:
        assert handle.read() == earlier
    assert "GDP" in set(mme.area_rows(data_lake, "AT")[0]["indicator"])

    # a series withdrawn for good: its file is deleted by hand
    os.remove(path)
    outcome = mme.update_bronze_macromonitoringeurope(
        data_lake, "AT", ["GDP"], Session(lambda url: response))
    assert outcome["failed"] == 0 and outcome["unavailable"] == 1


@pytest.mark.parametrize("response", [Response(500, "Internal error"),
                                      Response(200, "<html>maintenance</html>")])
def test_a_series_that_fails_keeps_what_was_collected_before(data_lake, response):
    path = mme.path_bronze_series(data_lake, "AT", "GDP")
    mme.write_text(path, "earlier")

    entry = mme.collect_series(data_lake, gdp(), "AT", Session(lambda url: response))

    assert entry["status"] == "failed" and entry["message"]
    with open(path, encoding="utf-8") as handle:
        assert handle.read() == "earlier"


def test_a_busy_publisher_is_asked_again():
    answers = iter([Response(503), Response(429), Response(200, "TIME_PERIOD,OBS_VALUE\n")])
    session = Session(lambda url: next(answers))

    assert mme.fetch("https://x", session)[0] == 200
    assert len(session.urls) == 3


def test_a_run_collects_every_series_of_an_area_and_records_it(data_lake):
    session = Session(synthetic_answer)

    outcome = mme.update_bronze_macromonitoringeurope(data_lake, ["AT"], session=session)

    published = mme.indicators()
    published = published[(published["agency"] != mme.COMPUTED) & (published["areas"] == "")]
    assert outcome["collected"] == len(published) and outcome["failed"] == 0
    assert len(session.urls) == len(published)   # the euro area's own series are not asked
    record = mme.read_collection(data_lake, "AT")
    assert set(record) == set(published["indicator"])
    assert record["GDP"]["series_key"] == "Q.CLV20_MEUR.SCA.B1GQ.AT"


def test_a_run_of_some_indicators_keeps_the_record_of_the_others(data_lake):
    mme.update_bronze_macromonitoringeurope(data_lake, "AT", ["GDP"], Session(synthetic_answer))
    outcome = mme.update_bronze_macromonitoringeurope(
        data_lake, "AT", ["HICPOV"], Session(lambda url: Response(500, "down")))

    assert outcome["failed"] == 1 and outcome["failed_sources"] == ["bronze/AT/HICPOV"]
    record = mme.read_collection(data_lake, "AT")
    assert record["GDP"]["status"] == "collected"
    assert record["HICPOV"]["status"] == "failed"


# Panels and the overview
# --------------------------------------------------------------------------


def table_rows(data_lake, areas=("AT",)):
    mme.update_bronze_macromonitoringeurope(data_lake, list(areas), session=Session(synthetic_answer))
    return pandas.concat([mme.area_rows(data_lake, area)[0] for area in areas],
                         ignore_index=True)


NAN = float("nan")
LOG2, LOG4 = 69.31471805599453, 138.62943611198907


@pytest.mark.parametrize("tcode, expected", [
    (1, [0.0, LOG2, LOG4]), (2, [NAN, LOG2, LOG4 - LOG2]),
    (3, [NAN, NAN, LOG4 - 2 * LOG2]), (4, [1.0, 2.0, 4.0]), (5, [NAN, 1.0, 2.0]),
    (6, [NAN, NAN, 1.0])])
def test_the_transformations_are_those_of_ea_md_qd(tcode, expected):
    out = mme.transform(pandas.Series([1.0, 2.0, 4.0]), tcode)

    assert out.tolist() == pytest.approx(expected, nan_ok=True)


def test_a_series_with_a_value_that_is_not_positive_is_transformed_without_logs():
    # As the routine of the EA-MD-QD release does: code 2 becomes 5.
    series = pandas.Series([-0.5, 1.0, 2.0])

    assert mme.transform(series, 2).tolist() == pytest.approx([NAN, 1.5, 1.0], nan_ok=True)
    assert mme.effective_code(series, 1) == 4 and mme.effective_code(series, 4) == 4
    with pytest.raises(ValueError):
        mme.transform(pandas.Series([1.0]), 7)


def test_the_area_rows_hold_the_published_and_the_computed_series(data_lake):
    rows = table_rows(data_lake)

    assert {"GDP", "HICPOV", "ULCMN", "D1_C"} <= set(rows["indicator"])
    assert not rows.duplicated(["ref_area", "indicator", "time_period"]).any()
    assert rows.loc[rows["indicator"] == "ULCMN", "dataflow"].unique().tolist() == [
        "FINCOMMONS:MME_DERIVED(1.0)"]


def test_a_quarterly_panel_aggregates_the_months_as_the_catalogue_says(data_lake):
    rows = table_rows(data_lake)

    q = mme.panel(rows, "AT", "Q")

    # The months run from 100 in January 2020: a flow is summed, a level averaged
    # and a stock taken at the end of the quarter.
    assert q.loc[pandas.Period("2020Q1"), "CAREG"] == 100 + 101 + 102          # sum
    assert q.loc[pandas.Period("2020Q1"), "HICPOV"] == 101                     # mean
    assert q.loc[pandas.Period("2020Q1"), "GDP"] == 100
    assert "D1_C" not in q and "D1_C" in mme.panel(rows, "AT", "Q", inputs=True)


def test_a_monthly_panel_puts_a_quarter_into_one_of_its_months(data_lake):
    rows = table_rows(data_lake)

    last = mme.panel(rows, "AT", "M")
    first = mme.panel(rows, "AT", "M", quarter_month="first")

    assert last.loc[pandas.Period("2020-03"), "GDP"] == 100
    assert pandas.isna(last.loc[pandas.Period("2020-01"), "GDP"])
    assert first.loc[pandas.Period("2020-01"), "GDP"] == 100


def test_a_transformed_monthly_panel_differences_a_quarterly_series_over_quarters(data_lake):
    rows = table_rows(data_lake)

    m = mme.panel(rows, "AT", "M", transformed=True)

    assert m.loc[pandas.Period("2020-06"), "GDP"] == pytest.approx(100 * (numpy_log(101) - numpy_log(100)))
    assert m.loc[pandas.Period("2020-06"), "UNETOT"] == 105     # code 4: the level
    heavy = mme.panel(rows, "AT", "M", transformed=True, transformation="heavy")
    assert heavy.loc[pandas.Period("2020-06"), "UNETOT"] == 1   # code 5: the change


def test_a_transformed_monthly_panel_does_not_difference_a_monthly_series_over_a_gap():
    # HICPOV has no value for March 2020. Its change in April is over two
    # months, which a monthly panel has no row for: it stays empty, as it
    # does in a quarterly panel where a quarter is missing.
    periods = ["2020-01", "2020-02", "2020-04", "2020-05"]
    rows = pandas.DataFrame({
        "ref_area": "AT", "indicator": "HICPOV", "freq": "M",
        "time_period": periods,
        "ref_date": [mme.period_end(p) for p in periods],
        "obs_value": [100.0, 101.0, 103.0, 104.0],
        "obs_status": "A", "unit_measure": "I25", "adjustment": "N",
        "dataflow": "ESTAT:PRC_HICP_MINR(1.0)", "series_key": "M.I25.TOTAL.AT",
    })

    m = mme.panel(rows, "AT", "M", transformed=True)

    assert m.loc[pandas.Period("2020-02"), "HICPOV"] == pytest.approx(
        100 * (numpy_log(101) - numpy_log(100)))
    assert pandas.isna(m.loc[pandas.Period("2020-03"), "HICPOV"])
    assert pandas.isna(m.loc[pandas.Period("2020-04"), "HICPOV"])
    assert m.loc[pandas.Period("2020-05"), "HICPOV"] == pytest.approx(
        100 * (numpy_log(104) - numpy_log(103)))


def numpy_log(x):
    import math
    return math.log(x)


def test_the_overview_says_how_fresh_each_series_is(data_lake):
    rows = table_rows(data_lake)

    overview = mme.monitor(rows, "AT", today=datetime.date(2023, 3, 15)).set_index("indicator")

    assert overview.loc["HICPOV", "last_period"] == "2022-12"
    assert overview.loc["HICPOV", "months_since"] == 3 and not overview.loc["HICPOV", "stale"]
    assert overview.loc["GDP", "change"] == pytest.approx(100 * (numpy_log(111) - numpy_log(110)))
    later = mme.monitor(rows, "AT", today=datetime.date(2024, 1, 1)).set_index("indicator")
    assert later.loc["HICPOV", "stale"]


# The internal data set
# --------------------------------------------------------------------------


def write_internal(data_lake, observations, indicators=None):
    folder = mme.path_bronze_internal(data_lake)
    os.makedirs(folder, exist_ok=True)
    with open(mme.path_internal_observations(data_lake), "w", encoding="utf-8") as handle:
        handle.write(observations)
    if indicators is not None:
        with open(mme.path_internal_indicators(data_lake), "w", encoding="utf-8") as handle:
            handle.write(indicators)


INTERNAL_OBSERVATIONS = """ref_area,indicator,time_period,obs_value,obs_status
AT,GDP,2024-Q1,7,P
AT,GDP,2024-Q2,8,
AT,NOWCAST_GDP,2026-Q3,0.3,E
AT,NOWCAST_GDP,2026-Q4,0.4,E
DE,BANKCREDIT,2026-10,1,
EL,BANKCREDIT,2026-10,2,
"""


def test_the_setup_makes_the_folder_of_the_internal_data_set(data_lake):
    assert os.path.isdir(mme.path_bronze_internal(data_lake))
    assert mme.read_internal_observations(data_lake).empty
    assert mme.internal_rows(data_lake, "AT").empty
    assert len(mme.indicators(config_path=data_lake)) == len(mme.indicators())


def test_an_internal_series_replaces_the_published_one_of_its_area_in_full(data_lake):
    rows = table_rows(data_lake, ("AT", "DE"))
    write_internal(data_lake, INTERNAL_OBSERVATIONS)

    at = mme.area_rows(data_lake, "AT")[0]
    de = mme.area_rows(data_lake, "DE")[0]

    gdp = at[at["indicator"] == "GDP"]
    assert gdp["obs_value"].tolist() == [7.0, 8.0]
    assert gdp["obs_status"].tolist() == ["P", "A"]
    assert gdp["dataflow"].unique().tolist() == ["INTERNAL:MME_INTERNAL(1.0)"]
    assert gdp["series_key"].unique().tolist() == ["Q.GDP.AT"]
    assert gdp["ref_date"].tolist() == [datetime.date(2024, 3, 31), datetime.date(2024, 6, 30)]
    # The published series of the other areas stay, and so do the computed
    # ones, from the published inputs.
    assert len(de[de["indicator"] == "GDP"]) == len(rows[(rows.ref_area == "DE") & (rows.indicator == "GDP")])
    assert "ULCMN" in set(at["indicator"])
    assert de.loc[de["indicator"] == "BANKCREDIT", "freq"].tolist() == ["M"]
    assert "BANKCREDIT" not in set(at["indicator"])
    assert not at.duplicated(["ref_area", "indicator", "time_period"]).any()


def test_an_internal_series_of_the_catalogue_takes_the_catalogues_unit_and_adjustment(data_lake):
    # GDP is in the catalogue and the internal data set does not describe it,
    # so it keeps the catalogue's description, its unit and adjustment with
    # it -- rather than none, which a column that is never null cannot hold.
    write_internal(data_lake, INTERNAL_OBSERVATIONS)
    catalogue = mme.indicators().set_index("indicator")

    gdp = mme.internal_rows(data_lake, "AT").query("indicator == 'GDP'")

    assert gdp["unit_measure"].tolist() == [catalogue.loc["GDP", "unit_measure"]] * 2
    assert gdp["adjustment"].tolist() == [catalogue.loc["GDP", "adjustment"]] * 2
    # An indicator the catalogue does not have takes the defaults.
    own = mme.internal_rows(data_lake, "AT").query("indicator == 'NOWCAST_GDP'")
    assert own["unit_measure"].tolist() == ["", ""]
    assert own["adjustment"].tolist() == ["N", "N"]


def test_an_area_is_read_under_its_aliases_in_the_internal_data_set(data_lake):
    write_internal(data_lake, INTERNAL_OBSERVATIONS)

    gr = mme.internal_rows(data_lake, "GR")

    assert gr["ref_area"].tolist() == ["GR"] and gr["obs_value"].tolist() == [2.0]


def test_an_internal_indicator_is_described_by_the_defaults_or_its_description(data_lake):
    write_internal(data_lake, INTERNAL_OBSERVATIONS,
                   "indicator,name,group,tcode,aggregation,unit_measure\n"
                   "BANKCREDIT,Credit of the banks,CRED,2,sum,MIO_EUR\n"
                   "GDP,GDP as the organisation states it,NA,,,\n")

    catalogue = mme.indicators(config_path=data_lake).set_index("indicator")

    assert catalogue.loc["BANKCREDIT", ["group", "freq", "tcode_light", "tcode_blt",
                                       "aggregation", "agency", "tcode_source"]].tolist() == [
        "CRED", "M", 2, 2, "sum", "INTERNAL", "internal"]
    assert catalogue.loc["NOWCAST_GDP", ["name", "group", "freq", "tcode_light", "aggregation",
                                        "adjustment"]].tolist() == [
        "NOWCAST_GDP", "INTERNAL", "Q", 4, "mean", "N"]
    # A description of an indicator of the catalogue replaces the catalogue's.
    assert catalogue.loc["GDP", "name"] == "GDP as the organisation states it"
    assert catalogue.loc["GDP", "freq"] == "Q"
    assert catalogue.index.is_unique
    # Without a description an indicator of the catalogue keeps the catalogue's.
    os.remove(mme.path_internal_indicators(data_lake))
    assert "INTERNAL" not in set(mme.indicators(config_path=data_lake).query("indicator == 'GDP'")["agency"])
    # The collection asks the publishers for the catalogue alone.
    assert "NOWCAST_GDP" not in set(mme.indicators()["indicator"])


def test_the_panel_and_the_overview_take_in_the_internal_series(data_lake):
    table_rows(data_lake, ("AT",))
    write_internal(data_lake, INTERNAL_OBSERVATIONS,
                   "indicator,tcode\nNOWCAST_GDP,5\n")
    rows = mme.area_rows(data_lake, "AT")[0]

    quarterly = mme.panel(rows, "AT", "Q", transformed=True, config_path=data_lake)
    overview = mme.monitor(rows, "AT", today=datetime.date(2026, 12, 14),
                           config_path=data_lake).set_index("indicator")

    assert quarterly.loc[pandas.Period("2026Q4"), "NOWCAST_GDP"] == pytest.approx(0.1)
    assert overview.loc["NOWCAST_GDP", ["last_period", "change", "obs_status", "group"]].tolist() \
        == ["2026-Q4", pytest.approx(0.1), "E", "INTERNAL"]
    assert "NOWCAST_GDP" not in mme.panel(rows, "AT", "Q")


@pytest.mark.parametrize("text, problem", [
    ("REF_AREA,INDICATOR,TIME_PERIOD,OBS_VALUE\nAT,X,2026-01,1\n", "no column"),
    ("ref_area,indicator,time_period,obs_value,comment\nAT,X,2026-01,1,a\n", "comment"),
    ("ref_area,indicator,time_period,obs_value\nAT,gdp_own,2026-01,1\n", "upper-case"),
    ("ref_area,indicator,time_period,obs_value\nXX,X,2026-01,1\n", "XX"),
    ("ref_area,indicator,time_period,obs_value\nAT,X,2026M01,1\n", "2026-Q3"),
    ("ref_area,indicator,time_period,obs_value\nAT,X,2026-01,1\nAT,X,2026-Q1,1\n", "monthly and quarterly"),
    ("ref_area,indicator,time_period,obs_value\nAT,X,2026-01,n/a\n", "not a number"),
    ("ref_area,indicator,time_period,obs_value\nAT,X,2026-01,1\nAT,X,2026-01,2\n", "more than once"),
    ("ref_area,indicator,time_period,obs_value\nEL,X,2026-01,1\nGR,X,2026-01,2\n", "more than once"),
])
def test_an_internal_data_set_the_table_cannot_hold_is_refused(data_lake, text, problem):
    write_internal(data_lake, text)

    with pytest.raises((mme.InternalDataError, ValueError), match=problem):
        mme.internal_rows(data_lake, "AT")


@pytest.mark.parametrize("text, problem", [
    ("name\nX\n", "no column indicator"),
    ("indicator,source\nX,me\n", "source"),
    ("indicator\nX\nX\n", "more than once"),
    ("indicator,tcode\nX,7\n", "tcode is one of"),
    ("indicator,aggregation\nX,last\n", "mean or sum"),
])
def test_a_description_the_catalogue_cannot_hold_is_refused(data_lake, text, problem):
    write_internal(data_lake, "ref_area,indicator,time_period,obs_value\nAT,X,2026-01,1\n", text)

    with pytest.raises(mme.InternalDataError, match=problem):
        mme.indicators(config_path=data_lake)


# The Silver layer
# --------------------------------------------------------------------------


@pytest.mark.parametrize("file_format", ["parquet", "delta"])
def test_the_table_holds_the_rows_of_the_areas_in_the_shape_of_its_contract(
        spark, data_lake, file_format):
    expected = table_rows(data_lake, ("AT", "EA"))

    outcome = mme.update_silver_macromonitoringeurope(spark, data_lake, ["AT", "EA"],
                                                      file_format)

    df = mme.connect_to_macromonitoringeurope(spark, data_lake)
    contract = contracts.load_contract("fincommons.macromonitoringeurope.silver.macromonitoringeurope")
    assert [(f.name, f.dataType) for f in df.schema.fields] == [
        (f.name, f.dataType) for f in contracts.spark_schema(contract).fields]
    got = df.toPandas()
    assert outcome["rows"] == len(expected) == len(got)
    key = ["ref_area", "indicator", "time_period"]
    pandas.testing.assert_frame_equal(
        got.sort_values(key).reset_index(drop=True),
        expected.astype({"obs_value": float}).sort_values(key).reset_index(drop=True),
        check_dtype=False)
    assert contracts.quality_failures(contracts.check_quality(df, contract)) == []


def test_a_run_replaces_its_areas_and_leaves_the_others(spark, data_lake):
    table_rows(data_lake, ("AT", "DE"))
    mme.update_silver_macromonitoringeurope(spark, data_lake, ["AT", "DE"])
    gdp_path = mme.path_bronze_series(data_lake, "AT", "GDP")
    mme.write_text(gdp_path, eurostat_answer("Q.CLV20_MEUR.SCA.B1GQ.AT", ["2024-Q1"], ["5"]))

    mme.update_silver_macromonitoringeurope(spark, data_lake, ["AT"])

    got = mme.connect_to_macromonitoringeurope(spark, data_lake).toPandas()
    assert got.loc[(got.ref_area == "AT") & (got.indicator == "GDP"), "obs_value"].tolist() == [5.0]
    assert (got.loc[(got.ref_area == "DE") & (got.indicator == "GDP"), "obs_value"] >= 100).all()


def test_an_area_the_bronze_layer_holds_nothing_of_is_left_as_it_was(spark, data_lake):
    table_rows(data_lake, ("AT",))
    mme.update_silver_macromonitoringeurope(spark, data_lake, ["AT"])

    outcome = mme.update_silver_macromonitoringeurope(spark, data_lake, ["AT", "FR"])

    assert outcome["areas"] == ["AT"]
    got = mme.connect_to_macromonitoringeurope(spark, data_lake).toPandas()
    assert set(got["ref_area"]) == {"AT"}


def test_the_pipeline_runs_from_the_publishers_to_the_table(spark, data_lake, monkeypatch):
    session = Session(synthetic_answer)
    real = mme_bronze.update_bronze_macromonitoringeurope
    monkeypatch.setattr(
        "fincommons.macromonitoringeurope.pipeline.update_bronze_macromonitoringeurope",
        lambda config_path, areas, only=None: real(config_path, areas, only, session))

    outcome = mme.update_macromonitoringeurope(spark, data_lake, areas="el")

    assert outcome["failed"] == 0 and outcome["rows"] > 0
    got = mme.connect_to_macromonitoringeurope(spark, data_lake)
    assert [r.ref_area for r in got.select("ref_area").distinct().collect()] == ["GR"]
    assert any("Q.CLV20_MEUR.SCA.B1GQ.EL" in url for url in session.urls)


def test_the_table_holds_the_internal_series_of_the_areas_it_rebuilds(spark, data_lake):
    table_rows(data_lake, ("AT",))
    write_internal(data_lake, INTERNAL_OBSERVATIONS)

    mme.update_silver_macromonitoringeurope(spark, data_lake, ["AT"])

    got = mme.connect_to_macromonitoringeurope(spark, data_lake).toPandas()
    assert set(got["ref_area"]) == {"AT"}
    assert got.loc[got.indicator == "GDP", "obs_value"].tolist() == [7.0, 8.0]
    assert got.loc[got.indicator == "NOWCAST_GDP", "dataflow"].unique().tolist() == [
        "INTERNAL:MME_INTERNAL(1.0)"]
    contract = contracts.load_contract("fincommons.macromonitoringeurope.silver.macromonitoringeurope")
    df = mme.connect_to_macromonitoringeurope(spark, data_lake)
    assert contracts.quality_failures(contracts.check_quality(df, contract)) == []


def test_an_internal_data_set_that_is_refused_stops_the_update(spark, data_lake):
    table_rows(data_lake, ("AT",))
    write_internal(data_lake, "ref_area,indicator,time_period,obs_value\nAT,X,2026M01,1\n")

    with pytest.raises(mme.InternalDataError):
        mme.update_silver_macromonitoringeurope(spark, data_lake, ["AT"])
