"""The World Economic Outlook of :mod:`fincommons.macromonitoringeurope`.

The network is a session that answers as the IMF's service does, including
what it answers for a series it does not have. The answers are made up.
"""

from __future__ import annotations

import gzip
import re

import pandas
import pytest

import fincommons.macromonitoringeurope as mme
from fincommons import contracts
from fincommons.macromonitoringeurope import bronze as mme_bronze

HEADER = ("DATAFLOW,COUNTRY,INDICATOR,FREQUENCY,TIME_PERIOD,OBS_VALUE,SCALE,"
          "FULL_DESCRIPTION,PUBLICATION_DATE,LATEST_ACTUAL_ANNUAL_DATA")
FLOWS = "".join(f'<str:Dataflow urn="urn:sdmx:org.sdmx.infomodel.datastructure.Dataflow='
                f'IMF.RES:{name}"/>' for name in
                ("WEO(6.0.0)", "WEO(9.0.0)", "WEO_2025_OCT_VINTAGE(1.0.0)",
                 "WEO_2026_APR_VINTAGE(1.0.0)", "GFSR(1.0.0)"))


def answer(code, series, published="2026-10-13", flow="WEO(9.0.0)", actual="2025"):
    """An answer of the IMF: ``series`` maps an indicator to its values by year,
    or to None for a series the IMF does not have."""
    lines = [HEADER]
    for name, values in series.items():
        if values is None:
            lines.append(f'IMF.RES:{flow},,{name},,,,,"Selected, ""main"" series",'
                         f"{published}T02:00:00Z,")
        for year, value in (values or {}).items():
            lines.append(f'IMF.RES:{flow},{code},{name},A,{year},{value},9,'
                         f'"Selected, ""main"" series",{published}T02:00:00Z,{actual}')
    return "\n".join(lines) + "\n"


class Response:
    def __init__(self, status_code, text=""):
        self.status_code = status_code
        self.text = text


class IMF:
    """Answers the requests for the dataflows, the current release and the vintages."""

    PUBLISHED = {"WEO": ("2026-10-13", "2025", 0.6), "WEO_2026_APR_VINTAGE": ("2026-04-14", "2025", 0.7),
                 "WEO_2025_OCT_VINTAGE": ("2025-10-14", "2024", 0.8)}

    def __init__(self, **override):
        self.override = override    # by "flow/area code"
        self.urls, self.headers = [], []

    def get(self, url, timeout=None, headers=None):
        self.urls.append(url)
        self.headers.append(headers)
        if "/dataflow/" in url:
            return self.override.get("dataflows", Response(200, FLOWS))
        flow, code = re.search(r"IMF\.RES,(\w+)/(\w+)\.", url).groups()
        if f"{flow}/{code}" in self.override:
            return self.override[f"{flow}/{code}"]
        published, actual, growth = self.PUBLISHED[flow]
        return Response(200, answer(
            code, {"NGDP_RPCH": {2024: -0.7, 2025: 0.8, 2026: growth, 2027: 1.0},
                   "NGDP": {2025: 513662100000}, "LP": None}, published, f"{flow}(1.0.0)", actual))

    def data(self):
        return [u for u in self.urls if "/data/" in u]


@pytest.fixture
def data_lake(tmp_path):
    config_path = tmp_path / "paths.yaml"
    config_path.write_text(
        "macromonitoringeurope:\n"
        f"  bronze: {tmp_path / 'bronze'}\n"
        f"  silver: {tmp_path / 'silver'}\n", encoding="utf-8")
    mme.create_directory_tree(str(config_path))
    return str(config_path)


@pytest.fixture(autouse=True)
def no_pause(monkeypatch):
    monkeypatch.setattr(mme_bronze.time, "sleep", lambda seconds: None)


def table(config_path):
    return pandas.concat([mme.weo_rows(config_path, release, area)
                          for release, areas in mme.weo_releases(config_path).items()
                          for area in areas], ignore_index=True)


# The catalogue and the names of things
# --------------------------------------------------------------------------


def test_the_catalogue_names_each_series_once_and_counterparts_that_exist():
    catalogue = mme.weo_indicators()
    assert catalogue["indicator"].is_unique
    assert (catalogue[["indicator", "group", "name", "unit_measure"]] != "").all().all()
    held = catalogue[catalogue["counterpart"] != ""]
    assert set(held["counterpart"]) <= set(mme.indicators()["indicator"])
    assert set(held["annualisation"]) == {"growth_of_mean", "growth_of_last", "mean"}
    assert ((catalogue["counterpart"] == "") == (catalogue["annualisation"] == "")).all()


@pytest.mark.parametrize("year, month, name", [
    (2026, 4, "2026-04"), (2025, 10, "2025-10"), (2027, 9, "2027-10"), (2027, 3, "2027-04")])
def test_a_release_has_one_name_per_half_year(year, month, name):
    assert mme.weo_release(year, month) == name


def test_a_release_is_written_as_the_table_names_it():
    assert mme.check_release("2026-10") == "2026-10"
    for wrong in ("2026-09", "October 2026", "WEO"):
        with pytest.raises(ValueError, match="write 2026-04 or 2026-10"):
            mme.check_release(wrong)


def test_the_imf_is_asked_with_its_own_codes_of_an_area():
    assert "/IMF.RES,WEO/G163.NGDP_RPCH+" in mme.weo_url("EA")
    assert "/IMF.RES,WEO/GRC." in mme.weo_url("el")


# Reading an answer
# --------------------------------------------------------------------------


def test_a_year_after_the_last_actual_one_is_a_forecast():
    rows = mme.parse_weo(answer("AUT", {"NGDP_RPCH": {2025: 1, 2026: 2}}), "AT")
    assert rows["obs_status"].tolist() == ["A", "F"]


def test_without_a_last_actual_year_the_year_of_the_release_is_a_forecast():
    rows = mme.parse_weo(answer("AUT", {"NGDP_RPCH": {2025: 1, 2026: 2}}, actual=""), "AT")
    assert rows["obs_status"].tolist() == ["A", "F"]


def test_an_amount_is_not_multiplied_by_its_scale():
    rows = mme.parse_weo(answer("AUT", {"NGDP": {2026: 531051059000}}), "AT")
    assert rows["obs_value"].tolist() == [531051059000.0]


def test_a_series_the_imf_does_not_have_gives_no_row():
    rows = mme.parse_weo("\ufeff" + answer("G163", {"LP": None, "LUR": {2025: 6.3}}), "EA")
    assert rows["indicator"].tolist() == ["LUR"]
    assert mme.parse_weo(answer("G163", {"LP": None}), "EA").empty


@pytest.mark.parametrize("text, problem", [
    ("<html>maintenance</html>", "has no"),
    ("", "cannot be read"),
    (answer("DEU", {"LUR": {2025: 1}}), "is of DEU, not of AT"),
    (answer("AUT", {"LUR": {"2025-Q1": 1}}), "not a year"),
    (answer("AUT", {"LUR": {2025: "n/a"}}), "not numbers"),
    (answer("AUT", {"LUR": {2025: 1}}, published=""), "when the release was published"),
    (answer("AUT", {"LUR": {2025: 1}}) + answer("AUT", {"LUR": {2025: 1}}).split("\n")[1],
     "more than once")])
def test_an_answer_the_table_cannot_hold_is_refused(text, problem):
    with pytest.raises(mme.AnswerError, match=problem):
        mme.parse_weo(text, "AT")


# The Bronze layer
# --------------------------------------------------------------------------


def test_a_run_collects_the_current_release_and_those_still_served(data_lake):
    imf = IMF()
    outcome = mme.update_bronze_weo(data_lake, ["AT", "EA"], session=imf)

    assert outcome["collected"] == 6 and outcome["failed"] == 0
    assert outcome["releases"] == ["2025-10", "2026-04", "2026-10"]
    assert mme.weo_releases(data_lake) == {r: ["AT", "EA"] for r in outcome["releases"]}
    assert all("csv" in h["Accept"] for u, h in zip(imf.urls, imf.headers) if "/data/" in u)


def test_a_release_that_is_held_is_not_asked_for_again(data_lake):
    mme.update_bronze_weo(data_lake, "AT", session=IMF())
    imf = IMF()
    outcome = mme.update_bronze_weo(data_lake, "AT", session=imf)

    assert [u.split("IMF.RES,")[1].split("/")[0] for u in imf.data()] == ["WEO"]
    assert outcome["unchanged"] == 1 and outcome["collected"] == 0 and outcome["releases"] == []


def test_a_new_release_leaves_the_earlier_ones_as_they_were(data_lake):
    mme.update_bronze_weo(data_lake, "AT", vintages=False, session=IMF())
    before = mme.path_bronze_weo_area(data_lake, "2026-10", "AT")
    content = open(before, "rb").read()

    spring = answer("AUT", {"NGDP_RPCH": {2026: 0.5}}, published="2027-04-13", actual="2026")
    outcome = mme.update_bronze_weo(data_lake, "AT", vintages=False,
                                    session=IMF(**{"WEO/AUT": Response(200, spring)}))

    assert outcome["releases"] == ["2027-04"]
    assert open(before, "rb").read() == content
    assert list(mme.weo_releases(data_lake)) == ["2026-10", "2027-04"]


def test_a_corrected_release_replaces_its_own_file(data_lake):
    mme.update_bronze_weo(data_lake, "AT", vintages=False, session=IMF())
    corrected = answer("AUT", {"NGDP_RPCH": {2026: 9.9}}, published="2026-11-19")
    outcome = mme.update_bronze_weo(data_lake, "AT", vintages=False,
                                    session=IMF(**{"WEO/AUT": Response(200, corrected)}))

    assert outcome["releases"] == ["2026-10"]
    assert mme.weo_rows(data_lake, "2026-10", "AT")["obs_value"].tolist() == [9.9]


@pytest.mark.parametrize("response", [Response(403), Response(404), Response(500, "down"),
                                      Response(200, "<html>maintenance</html>")])
def test_an_area_that_fails_is_counted_and_keeps_its_file(data_lake, response):
    mme.update_bronze_weo(data_lake, ["AT", "DE"], vintages=False, session=IMF())
    outcome = mme.update_bronze_weo(data_lake, ["AT", "DE"], vintages=False,
                                    session=IMF(**{"WEO/AUT": response}))

    assert outcome["failed_sources"] == ["bronze/weo/current/AT"] and outcome["unchanged"] == 1
    assert mme.weo_releases(data_lake) == {"2026-10": ["AT", "DE"]}


def test_an_area_the_imf_has_nothing_of_is_unavailable(data_lake):
    nothing = Response(200, answer("LIE", {"NGDP_RPCH": None}))
    outcome = mme.update_bronze_weo(data_lake, "LI", vintages=False,
                                    session=IMF(**{"WEO/LIE": nothing}))
    assert outcome["unavailable"] == 1 and outcome["failed"] == 0


def test_a_list_of_releases_that_fails_does_not_cost_the_current_one(data_lake):
    outcome = mme.update_bronze_weo(data_lake, "AT", session=IMF(dataflows=Response(500, "down")))
    assert outcome["collected"] == 1
    assert outcome["failed_sources"] == ["bronze/weo/vintages"]


def test_a_series_the_release_before_had_is_named(data_lake):
    mme.update_bronze_weo(data_lake, "AT", vintages=False, session=IMF())
    renamed = answer("AUT", {"NGDP_RPCH": {2026: 0.5}, "NGDP": None}, published="2027-04-13")
    outcome = mme.update_bronze_weo(data_lake, "AT", vintages=False,
                                    session=IMF(**{"WEO/AUT": Response(200, renamed)}))
    assert outcome["dropped"] == ["AT/NGDP"]


# Reading the forecasts
# --------------------------------------------------------------------------


def test_a_panel_is_of_the_latest_release_or_the_one_asked_for(data_lake):
    mme.update_bronze_weo(data_lake, "AT", session=IMF())
    weo = table(data_lake)

    assert mme.weo_panel(weo, "AT").loc["2026", "NGDP_RPCH"] == 0.6
    assert mme.weo_panel(weo, "AT", "2025-10").loc["2026", "NGDP_RPCH"] == 0.8
    assert list(mme.weo_panel(weo, "AT").columns) == ["NGDP_RPCH", "NGDP"]
    assert mme.weo_panel(weo, "DE").empty


def test_the_revisions_put_one_release_beside_the_next(data_lake):
    mme.update_bronze_weo(data_lake, "AT", session=IMF())
    moved = mme.weo_revisions(table(data_lake), "AT", "NGDP_RPCH")

    # 2025 was a forecast in the first release, 2024 in none
    assert moved.index.get_level_values("time_period").tolist() == ["2025", "2026", "2027"]
    assert list(moved.columns) == ["2025-10", "2026-04", "2026-10", "revision"]
    row = moved.loc[("NGDP_RPCH", "2026")]
    assert row["2025-10"] == 0.8 and row["revision"] == pytest.approx(-0.1)
    with pytest.raises(ValueError, match="not a series of the catalogue: GDP"):
        mme.weo_revisions(table(data_lake), "AT", "GDP")


def published(indicator, freq, values):
    """Rows of the table of the published series, from January or Q1 2023 on."""
    # by way of periods, whose codes every pandas since 2.0 knows
    ends = pandas.period_range("2023-01-01", periods=len(values),
                               freq=freq).to_timestamp(how="end").normalize()
    return pandas.DataFrame({"ref_area": "AT", "indicator": indicator, "freq": freq,
                             "ref_date": ends, "obs_value": [float(v) for v in values]})


def test_a_published_series_is_made_annual_and_put_beside_the_forecast():
    series = {"NGDP_RPCH": {2024: 9, 2025: 4, 2026: 1}, "LUR": {2024: 5, 2025: 5, 2026: 5},
              "PCPIPCH": {2024: 0, 2025: 0}, "PCPIEPCH": {2024: 0, 2025: 0}}
    weo = mme.parse_weo(answer("AUT", series), "AT").assign(
        ref_area="AT", release="2026-10", ref_date=pandas.Timestamp("2026-12-31"))
    data = pandas.concat([
        # 100 a quarter, then 110, then 121 of which the last quarter is not out
        published("GDP", "Q", [100] * 4 + [110] * 4 + [121] * 3),
        published("UNETOT", "M", [4] * 12 + [6] * 12 + [7] * 12),
        published("HICPOV", "M", [100] * 12 + [100] * 11 + [112] + [101] * 12)])

    got = mme.compare_with_weo(data, weo, "AT").set_index(["indicator", "time_period"])

    assert got.loc[("NGDP_RPCH", "2024"), "observed"] == pytest.approx(10)
    assert got.loc[("NGDP_RPCH", "2024"), "difference"] == pytest.approx(1)
    assert pandas.isna(got.loc[("NGDP_RPCH", "2025"), "observed"])   # three quarters only
    assert got.loc[("LUR", "2025"), "observed"] == 7
    assert got.loc[("PCPIPCH", "2024"), "observed"] == pytest.approx(1)
    assert got.loc[("PCPIEPCH", "2024"), "observed"] == pytest.approx(12)
    assert got["forecast"].groupby("time_period").any().to_dict() == {
        "2024": False, "2025": False, "2026": True}


def test_growth_is_not_taken_over_a_year_that_is_missing():
    weo = mme.parse_weo(answer("AUT", {"NGDP_RPCH": {2025: 4}}), "AT").assign(
        ref_area="AT", release="2026-10", ref_date=pandas.Timestamp("2025-12-31"))
    data = published("GDP", "Q", [100] * 4 + [110] * 4 + [121] * 4)
    data = data[data["ref_date"].dt.year != 2024]
    assert mme.compare_with_weo(data, weo, "AT")["observed"].isna().all()


# The Silver layer
# --------------------------------------------------------------------------


@pytest.mark.parametrize("file_format", ["parquet", "delta"])
def test_the_table_holds_every_release_in_the_shape_of_its_contract(
        spark, data_lake, monkeypatch, file_format):
    imf = IMF()
    real = mme.update_bronze_weo
    monkeypatch.setattr("fincommons.macromonitoringeurope.weo.update_bronze_weo",
                        lambda config_path, areas, vintages: real(config_path, areas, vintages, imf))

    outcome = mme.update_weo(spark, data_lake, "AT", file_format=file_format)

    df = mme.connect_to_weo(spark, data_lake)
    contract = contracts.load_contract("fincommons.macromonitoringeurope.silver.weo")
    assert [(f.name, f.dataType) for f in df.schema.fields] == [
        (f.name, f.dataType) for f in contracts.spark_schema(contract).fields]
    assert outcome["failed"] == 0 and outcome["rows"] == df.count() == 15
    assert contracts.quality_failures(contracts.check_quality(df, contract)) == []
    assert mme.weo_panel(df, "AT").loc["2026", "NGDP_RPCH"] == 0.6

    # nothing new: nothing is written
    assert mme.update_weo(spark, data_lake, "AT")["releases"] == []

    # another area joins the releases without costing the first its rows
    mme.update_weo(spark, data_lake, "DE")
    held = {(r.release, r.ref_area) for r in
            mme.connect_to_weo(spark, data_lake).select("release", "ref_area").distinct().collect()}
    assert held == {(r, a) for r in ("2025-10", "2026-04", "2026-10") for a in ("AT", "DE")}


def test_a_release_a_failed_run_collected_reaches_the_table_with_the_next(
        spark, data_lake, monkeypatch):
    mme.update_bronze_weo(data_lake, "AT", session=IMF())     # and the run ends here
    monkeypatch.setattr("fincommons.macromonitoringeurope.weo.update_bronze_weo",
                        lambda config_path, areas, vintages: {
                            "collected": 0, "unchanged": 1, "unavailable": 0, "failed": 0,
                            "failed_sources": [], "releases": [], "dropped": []})
    assert mme.update_weo(spark, data_lake, "AT")["releases"] == ["2025-10", "2026-04", "2026-10"]


def test_a_damaged_file_leaves_its_release_as_it_was(spark, data_lake):
    mme.update_bronze_weo(data_lake, ["AT", "DE"], vintages=False, session=IMF())
    mme.update_silver_weo(spark, data_lake)
    with gzip.open(mme.path_bronze_weo_area(data_lake, "2026-10", "DE"), "wt") as handle:
        handle.write("damaged")

    outcome = mme.update_silver_weo(spark, data_lake, "2026-10")

    assert outcome["failed_sources"] == ["silver/weo/2026-10/DE"] and outcome["releases"] == []
    areas = mme.connect_to_weo(spark, data_lake).select("ref_area").distinct().collect()
    assert {r.ref_area for r in areas} == {"AT", "DE"}
