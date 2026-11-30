"""Yahoo Finance tickers added to a Bronze layer that already holds a history.

A run carries on from the partitions of its layer, which every ticker in it
shares, so a ticker added to the mapping table after the first run has to be
asked for its own history or it is only ever asked for the last fortnight.
"""

from __future__ import annotations

from datetime import date

import pandas as pd
import pytest

import fincommons.marketpricedata as mp
from fincommons.marketpricedata import bronze_yahoo


class FakeYahoo:
    """``yfinance.download``, answering with one close a day for every ticker."""

    def __init__(self):
        self.calls = []

    def download(self, tickers, start, end, auto_adjust, actions, progress):
        self.calls.append({"tickers": list(tickers), "start": start})
        days = pd.bdate_range(start, end, inclusive="left")
        columns = pd.MultiIndex.from_product([["Close"], tickers])
        return pd.DataFrame(10.0, index=days, columns=columns)


@pytest.fixture
def data_lake(tmp_path):
    config_path = tmp_path / "paths.yaml"
    config_path.write_text(
        "marketpricedata:\n"
        f"  bronze: {tmp_path / 'bronze'}\n"
        f"  silver: {tmp_path / 'silver'}\n",
        encoding="utf-8",
    )
    mp.create_directory_tree(str(config_path))
    return str(config_path)


@pytest.fixture
def yahoo(monkeypatch):
    fake = FakeYahoo()
    monkeypatch.setattr(bronze_yahoo, "_yfinance", lambda: fake)
    monkeypatch.setattr(bronze_yahoo, "YAHOO_BATCH_PAUSE", 0)
    return fake


def mapping(*pairs):
    return pd.DataFrame(pairs, columns=["ISIN", "yahoo"])


def run_on(monkeypatch, day, spark, table, data_lake):
    class Today(date):
        @classmethod
        def today(cls):
            return day
    monkeypatch.setattr(bronze_yahoo, "date", Today)
    bronze_yahoo.download_yahoo_prices(
        spark, table, "ISIN", mp.path_bronze_yahoo_marketpricedata(data_lake),
        "2019-01-01")


def test_the_tickers_are_asked_for_in_batches(spark, data_lake, yahoo, monkeypatch):
    monkeypatch.setattr(bronze_yahoo, "YAHOO_BATCH_SIZE", 2)
    table = mapping(("AT0000743059", "OMV.VI"), ("AT0000746409", "VER.VI"),
                    ("NL0010273215", "ASML.AS"))

    run_on(monkeypatch, date(2026, 9, 1), spark, table, data_lake)

    assert [len(c["tickers"]) for c in yahoo.calls] == [2, 1]
    assert {c["start"] for c in yahoo.calls} == {"2019-01-01"}


def test_a_ticker_added_later_is_asked_for_its_own_history(spark, data_lake, yahoo,
                                                           monkeypatch):
    first = mapping(("AT0000743059", "OMV.VI"))
    run_on(monkeypatch, date(2026, 9, 1), spark, first, data_lake)
    yahoo.calls.clear()

    extended = mapping(("AT0000743059", "OMV.VI"), ("NL0010273215", "ASML.AS"))
    run_on(monkeypatch, date(2026, 9, 8), spark, extended, data_lake)

    starts = {t: c["start"] for c in yahoo.calls for t in c["tickers"]}
    # The ticker already held carries on a fortnight before the last run ...
    assert starts["OMV.VI"] == "2026-08-18"
    # ... and the new one is asked for from the date new tickers start at.
    assert starts["ASML.AS"] == bronze_yahoo.YAHOO_NEW_TICKER_FIRST_DATE

    held = spark.read.parquet(mp.path_bronze_yahoo_marketpricedata(data_lake)) \
        .filter("ISIN = 'NL0010273215'").agg({"REFDT": "min"}).collect()[0][0]
    assert str(held) == "2020-01-01"


def test_a_ticker_added_on_the_day_of_the_run_is_not_left_for_tomorrow(
        spark, data_lake, yahoo, monkeypatch):
    run_on(monkeypatch, date(2026, 9, 8), spark,
           mapping(("AT0000743059", "OMV.VI")), data_lake)
    yahoo.calls.clear()

    # The layer is current for OMV, so only the new ticker is asked for.
    run_on(monkeypatch, date(2026, 9, 8), spark,
           mapping(("AT0000743059", "OMV.VI"), ("NL0010273215", "ASML.AS")), data_lake)
    assert [c["tickers"] for c in yahoo.calls] == [["ASML.AS"]]

    # And with nothing new, nothing is asked at all.
    yahoo.calls.clear()
    run_on(monkeypatch, date(2026, 9, 8), spark,
           mapping(("AT0000743059", "OMV.VI"), ("NL0010273215", "ASML.AS")), data_lake)
    assert yahoo.calls == []


def test_a_row_can_ask_for_more_history_than_the_default():
    table = pd.DataFrame({
        "ISIN": ["NL0010273215", "VN000000VNM8"],
        "yahoo": ["ASML.AS", "VNM.VN"],
        "first_date": [float("nan"), "2010-01-01"],
    })

    starts = bronze_yahoo.new_ticker_starts(table, "2000-01-01", "2026-09-01")

    assert starts == {"ASML.AS": bronze_yahoo.YAHOO_NEW_TICKER_FIRST_DATE,
                      "VNM.VN": "2010-01-01"}
    # Never before the lake's own first date.
    assert bronze_yahoo.new_ticker_starts(table, "2015-01-01", "2026-09-01")["VNM.VN"] \
        == "2015-01-01"



def test_a_dividend_is_kept_in_the_shares_the_close_is_in(spark, data_lake, monkeypatch):
    """Yahoo divides a dividend paid before a split by its ratio, as it does
    the closes; the split is undone, and a day without a dividend has no row."""
    days = pd.bdate_range("2024-06-03", "2024-06-07")
    tickers = ["AAA.VI"]
    frame = pd.DataFrame(index=days, columns=pd.MultiIndex.from_product(
        [["Close", "Dividends", "Stock Splits"], tickers]), dtype=float)
    frame[("Close", "AAA.VI")] = 10.0
    frame[("Dividends", "AAA.VI")] = [0.0, 0.5, 0.0, 0.0, 0.0]
    frame[("Stock Splits", "AAA.VI")] = [0.0, 0.0, 0.0, 2.0, 0.0]

    paid = bronze_yahoo.paid_dividends(frame)

    assert paid["AAA.VI"].dropna().to_dict() == {pd.Timestamp("2024-06-04"): 1.0}


def test_the_dividends_reach_the_price_table_under_their_own_prefix(spark, data_lake, monkeypatch):
    class Paying(FakeYahoo):
        def download(self, tickers, start, end, auto_adjust, actions, progress):
            days = pd.bdate_range(start, end, inclusive="left")
            closes = pd.DataFrame(10.0, index=days, columns=pd.MultiIndex.from_product([["Close"], tickers]))
            dividends = pd.DataFrame(0.0, index=days, columns=pd.MultiIndex.from_product([["Dividends"], tickers]))
            dividends.iloc[-2] = 0.75
            return pd.concat([closes, dividends], axis=1)

    monkeypatch.setattr(bronze_yahoo, "_yfinance", lambda: Paying())
    monkeypatch.setattr(bronze_yahoo, "YAHOO_BATCH_PAUSE", 0)

    class Today(date):
        @classmethod
        def today(cls):
            return date(2024, 6, 10)
    monkeypatch.setattr(bronze_yahoo, "date", Today)
    bronze_yahoo.download_yahoo_prices(
        spark, mapping(("AT0000743059", "OMV.VI")), "ISIN",
        mp.path_bronze_yahoo_marketpricedata(data_lake), "2024-06-01",
        dividends_path=mp.path_bronze_yahoo_dividends(data_lake))

    mp.update_silver_yahoo_dividends(spark, data_lake)

    table = mp.connect_to_marketpricedata(spark, data_lake).toPandas()
    assert table.instr_id.tolist() == ["DIV-AT0000743059"]
    assert table.value.tolist() == [0.75]


def test_a_dividend_identifier_is_described_as_one():
    described = mp.describe_instrument("DIV-AT0000743059")
    assert described.kind == "cash dividend"
    assert described.currency == "EUR"


class PayingYahoo(FakeYahoo):
    """Answers like :class:`FakeYahoo` and pays 0.75 on the second-last day."""

    def download(self, tickers, start, end, auto_adjust, actions, progress):
        self.calls.append({"tickers": list(tickers), "start": start, "end": end})
        days = pd.bdate_range(start, end, inclusive="left")
        closes = pd.DataFrame(10.0, index=days, columns=pd.MultiIndex.from_product([["Close"], tickers]))
        dividends = pd.DataFrame(0.0, index=days, columns=pd.MultiIndex.from_product([["Dividends"], tickers]))
        dividends.iloc[-2] = 0.75
        return pd.concat([closes, dividends], axis=1)


def test_an_empty_dividend_layer_beside_a_history_of_closes_is_filled_once(
        spark, data_lake, monkeypatch):
    """The closes were collected before the dividends were; the first run
    that collects them asks for the history, the next one does not."""
    fake = PayingYahoo()
    monkeypatch.setattr(bronze_yahoo, "_yfinance", lambda: fake)
    monkeypatch.setattr(bronze_yahoo, "YAHOO_BATCH_PAUSE", 0)
    table = mapping(("AT0000743059", "OMV.VI"))
    closes = mp.path_bronze_yahoo_marketpricedata(data_lake)
    dividends = mp.path_bronze_yahoo_dividends(data_lake)

    def run(day):
        class Today(date):
            @classmethod
            def today(cls):
                return day
        monkeypatch.setattr(bronze_yahoo, "date", Today)
        bronze_yahoo.download_yahoo_prices(spark, table, "ISIN", closes, "2019-01-01",
                                           dividends_path=dividends)

    run_on(monkeypatch, date(2026, 9, 8), spark, table, data_lake)  # without dividends
    fake.calls.clear()

    run(date(2026, 9, 8))
    # The closes are current, so the one request is the history of the dividends.
    assert fake.calls == [{"tickers": ["OMV.VI"], "start": bronze_yahoo.YAHOO_NEW_TICKER_FIRST_DATE,
                           "end": "2026-09-08"}]
    held = spark.read.parquet(dividends).collect()
    assert [(str(r.REFDT), r.VALUE) for r in held] == [("2026-09-04", 0.75)]

    fake.calls.clear()
    run(date(2026, 9, 9))
    assert [c["start"] for c in fake.calls] == ["2026-08-25"]


class SilentFor(FakeYahoo):
    """Answers like :class:`FakeYahoo`, but with nothing for the delisted tickers."""

    def __init__(self, delisted):
        super().__init__()
        self.delisted = set(delisted)

    def download(self, tickers, start, end, auto_adjust, actions, progress):
        answer = super().download(tickers, start, end, auto_adjust, actions, progress)
        return answer.drop(columns=[c for c in answer.columns if c[1] in self.delisted])


def test_a_delisted_ticker_kept_in_the_mapping_does_not_fail_a_current_layer(
        spark, data_lake, monkeypatch, caplog):
    """The mapping keeps delisted tickers for historic reasons. On a day the
    others are current they are all a run asks for, and their silence is a
    warning, not a failed download."""
    fake = SilentFor({"DEAD.VI"})
    monkeypatch.setattr(bronze_yahoo, "_yfinance", lambda: fake)
    monkeypatch.setattr(bronze_yahoo, "YAHOO_BATCH_PAUSE", 0)
    table = mapping(("AT0000743059", "OMV.VI"), ("AT0000000001", "DEAD.VI"))

    run_on(monkeypatch, date(2026, 9, 8), spark, table, data_lake)
    with caplog.at_level("WARNING", logger="fincommons.marketpricedata.bronze_yahoo"):
        run_on(monkeypatch, date(2026, 9, 8), spark, table, data_lake)

    assert fake.calls[-1]["tickers"] == ["DEAD.VI"]
    assert "no price for any of the 1 tickers new to the layer: DEAD.VI" in caplog.text


def test_an_answer_with_nothing_for_any_held_ticker_still_fails(spark, data_lake, monkeypatch):
    fake = SilentFor(set())
    monkeypatch.setattr(bronze_yahoo, "_yfinance", lambda: fake)
    monkeypatch.setattr(bronze_yahoo, "YAHOO_BATCH_PAUSE", 0)
    table = mapping(("AT0000743059", "OMV.VI"))
    run_on(monkeypatch, date(2026, 9, 8), spark, table, data_lake)

    fake.delisted = {"OMV.VI"}
    with pytest.raises(RuntimeError, match="no price for any"):
        run_on(monkeypatch, date(2026, 9, 15), spark, table, data_lake)
