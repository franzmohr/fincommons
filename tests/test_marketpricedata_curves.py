"""The zero curves the market price table implies.

The first nine tests came with the module from the analysis the curves were
first built for, and are unchanged apart from their imports. The last two pin
what the move made public without a test of its own: the parallel shift and
the forward rate.
"""

from __future__ import annotations

import datetime
import math

import pytest
from pyspark.sql.types import DateType, DoubleType, StringType, StructField, StructType

from fincommons.marketpricedata import curves


PRICES = StructType([
    StructField("ref_date", DateType()),
    StructField("instr_id", StringType()),
    StructField("value", DoubleType()),
])

REFDT = "2025-06-30"


def test_a_tenor_is_measured_on_the_same_day_count_as_a_maturity(spark):
    assert curves.tenor_in_years("ON") == pytest.approx(1 / 360)
    assert curves.tenor_in_years("3M") == pytest.approx(90 / 360)
    assert curves.tenor_in_years("1Y") == pytest.approx(365 / 360)


def test_a_tenor_that_cannot_be_read_says_so(spark):
    with pytest.raises(ValueError, match="1Q"):
        curves.tenor_in_years("1Q")


def test_a_money_market_quote_is_read_as_simple_and_a_swap_quote_as_compounded(spark):
    short = curves.discount_of(0.04, 0.5)
    assert short == pytest.approx(1 / (1 + 0.04 * 0.5))
    long = curves.discount_of(0.04, 5.0)
    assert long == pytest.approx(1.04 ** -5)


def test_one_pillar_gives_a_flat_curve(spark):
    """The usual case at present: only the overnight rate is delivered.

    The single quote is the only information there is about the term structure,
    and carrying its forward rate across the whole curve is the right reading
    of it. It also means the curve is defined beyond the last pillar, which a
    payment due in a year against an overnight quote depends on.
    """
    segments = curves.build_segments({"EUR": {1 / 360: 0.03}})
    assert [segment["years_to"] for segment in segments] == [1 / 360, float("inf")]
    forwards = {round(segment["forward_rate"], 12) for segment in segments}
    assert len(forwards) == 1


def test_the_curve_reproduces_the_discount_factor_of_its_own_pillars(spark):
    """The pillars are where the curve is pinned; interpolation is between."""
    pillars = {"EUR": {0.5: 0.04, 5.0: 0.03}}
    segments = curves.segment_frame(spark, curves.build_segments(pillars))

    at_pillars = spark.createDataFrame(
        [("EUR", 0.5), ("EUR", 5.0)], "PMTCCY string, YEARS double")
    got = {row.YEARS: row.DF for row in
           curves.add_discount_factor(at_pillars, segments, "PMTCCY", "YEARS", "DF").collect()}

    assert got[0.5] == pytest.approx(curves.discount_of(0.04, 0.5))
    assert got[5.0] == pytest.approx(curves.discount_of(0.03, 5.0))


def test_the_forward_rate_is_constant_between_two_pillars(spark):
    """Which is what log-linear interpolation in the discount factors means."""
    segments = curves.build_segments({"EUR": {1.0: 0.04, 3.0: 0.04}})
    middle = next(s for s in segments if s["years_from"] == 1.0 and s["years_to"] == 3.0)
    df_at = lambda t: math.exp(middle["log_discount_from"] - middle["forward_rate"]
                              * (t - middle["years_from"]))
    first_half = math.log(df_at(1.5) / df_at(1.0))
    second_half = math.log(df_at(2.5) / df_at(2.0))
    assert first_half == pytest.approx(second_half)


def test_a_payment_in_a_currency_without_a_curve_keeps_its_row(spark):
    """So that it can be reported as uncovered rather than silently omitted."""
    segments = curves.segment_frame(spark, curves.build_segments({"EUR": {1.0: 0.04}}))
    payments = spark.createDataFrame(
        [("EUR", 1.0), ("HUF", 1.0)], "PMTCCY string, YEARS double")
    got = {row.PMTCCY: row.DF for row in
           curves.add_discount_factor(payments, segments, "PMTCCY", "YEARS", "DF").collect()}
    assert got["EUR"] is not None
    assert got["HUF"] is None


def test_the_overnight_rate_of_a_currency_is_picked_out_of_the_price_table(spark):
    prices = spark.createDataFrame([
        (datetime.date(2025, 6, 30), "ON-ESTR", 2.0),
        (datetime.date(2025, 6, 30), "OIS-ESTR-1Y", 2.5),
        (datetime.date(2025, 6, 30), "EUR/USD", 1.17),
        (datetime.date(2025, 6, 30), "IE00B4L5Y983", 120.0),
    ], schema = PRICES)

    pillars = curves.read_pillars(spark, prices, REFDT, ["EUR"])

    # In decimal fractions, not percent: the sources publish percentages and
    # this is the one place the two conventions meet.
    assert pillars["EUR"][curves.tenor_in_years("ON")] == pytest.approx(0.02)
    assert pillars["EUR"][curves.tenor_in_years("1Y")] == pytest.approx(0.025)
    assert set(pillars) == {"EUR"}


def test_the_most_recent_quote_before_the_date_is_used(spark):
    """The table holds nothing for a day a source does not publish on."""
    prices = spark.createDataFrame([
        (datetime.date(2025, 6, 27), "ON-ESTR", 2.0),
        (datetime.date(2025, 7, 15), "ON-ESTR", 9.0),
    ], schema = PRICES)
    pillars = curves.read_pillars(spark, prices, REFDT, ["EUR"])
    assert pillars["EUR"][curves.tenor_in_years("ON")] == pytest.approx(0.02)


def test_a_parallel_shift_multiplies_every_discount_factor_by_exp_minus_d_t(spark):
    """Which is what shifting the continuously compounded zero curve means,
    on both sides of a pillar and beyond the last one."""
    segments = curves.segment_frame(
        spark, curves.build_segments({"EUR": {0.5: 0.04, 5.0: 0.03}}))
    shifts = spark.createDataFrame(
        [("EUR", 0.0, 0.0), ("EUR", 1.0, 0.01)], "currency string, shock double, shift double")
    shifted = curves.parallel_shift(segments, shifts)

    maturities = [0.25, 2.0, 10.0]
    payments = spark.createDataFrame(
        [("EUR", shock, t) for shock in (0.0, 1.0) for t in maturities],
        "PMTCCY string, shock double, YEARS double")
    got = {(row.shock, row.YEARS): row.DF for row in curves.add_discount_factor(
        payments, shifted, "PMTCCY", "YEARS", "DF", keys = ["shock"]).collect()}

    for t in maturities:
        assert got[(1.0, t)] == pytest.approx(got[(0.0, t)] * math.exp(-0.01 * t))


def test_the_forward_rate_of_a_period_follows_from_its_two_discount_factors(spark):
    frame = spark.createDataFrame(
        [(0.99, 0.97, 0.5), (0.99, 0.97, 0.0)], "DF0 double, DF1 double, TAU double")
    got = [row.FWD for row in
           curves.forward_rate(frame, "DF0", "DF1", "TAU", "FWD").collect()]
    assert got[0] == pytest.approx((0.99 / 0.97 - 1) / 0.5)
    # A period of no length has no forward rate rather than a division by zero.
    assert got[1] is None


def test_the_segments_are_named_in_snake_case(spark):
    """The segments are a table the caller joins against, so their columns
    follow the convention of the tables of the package."""
    segments = curves.segment_frame(
        spark, curves.build_segments({"EUR": {0.5: 0.04}}))
    assert segments.columns == ["currency", "years_from", "years_to",
                                "log_discount_from", "forward_rate"]


@pytest.mark.parametrize("currency, identifier", [
    ("CHF", "ON-SARON"), ("JPY", "ON-TONA"), ("SEK", "ON-SWESTR"),
    ("NOK", "ON-NOWA"), ("CAD", "ON-CORRA"),
])
def test_the_five_central_bank_rates_give_curves(spark, currency, identifier):
    """A payment in one of these currencies used to get no discount factor,
    because the table held no overnight rate of its own for it."""
    prices = spark.createDataFrame([
        (datetime.date(2025, 6, 30), identifier, 1.5),
    ], schema = PRICES)

    pillars = curves.read_pillars(spark, prices, REFDT, [currency])

    assert pillars == {currency: {curves.tenor_in_years("ON"): pytest.approx(0.015)}}


def test_a_currency_without_a_risk_free_rate_gets_an_interbank_curve(spark):
    """The swaps of PLN reference WIBOR and its overnight indexed swap market
    is thin, so its curve is read from the WIBOR fixings and the swap rates
    against WIBOR. Fixings of a currency with a risk-free curve are not."""
    prices = spark.createDataFrame([
        (datetime.date(2025, 6, 30), "IBOR-PLNON", 5.0),
        (datetime.date(2025, 6, 30), "IBOR-PLN6M", 5.5),
        (datetime.date(2025, 6, 30), "IRS-WIBOR-5Y", 4.8),
        (datetime.date(2025, 6, 30), "IBOR-EUR6M", 2.0),
        (datetime.date(2025, 6, 30), "ON-ESTR", 1.9),
    ], schema = PRICES)

    pillars = curves.read_pillars(spark, prices, REFDT, ["PLN", "EUR"])

    assert pillars["PLN"] == {curves.tenor_in_years("ON"): pytest.approx(0.05),
                              curves.tenor_in_years("6M"): pytest.approx(0.055),
                              curves.tenor_in_years("5Y"): pytest.approx(0.048)}
    assert pillars["EUR"] == {curves.tenor_in_years("ON"): pytest.approx(0.019)}


def test_the_short_rate_of_an_interbank_curve_is_its_overnight_fixing():
    assert curves.short_rate_instrument("PLN") == "IBOR-PLNON"
    assert curves.short_rate_instrument("EUR") == "ON-ESTR"
    assert curves.short_rate_instrument("ZAR") is None


def test_the_projection_curve_of_euribor_is_its_fixing_and_the_swaps_against_it(spark):
    """EURIBOR is projected off the 6M fixing and the swap rates against 6M
    EURIBOR. The other fixings, the monthly averages and €STR are not part of
    it, and the latest quote at or before the date is taken."""
    prices = spark.createDataFrame([
        (datetime.date(2025, 6, 27), "IBOR-EUR6M", 2.0),
        (datetime.date(2025, 6, 30), "IBOR-EUR6M", 2.1),
        (datetime.date(2025, 7, 15), "IBOR-EUR6M", 9.0),
        (datetime.date(2025, 6, 30), "IBOR-EUR3M", 1.9),
        (datetime.date(2025, 6, 30), "IBOR-EUR6M-M", 2.2),
        (datetime.date(2025, 6, 30), "IRS-EURIBOR-2Y", 2.3),
        (datetime.date(2025, 6, 30), "IRS-EURIBOR-10Y", 2.8),
        (datetime.date(2025, 6, 30), "IRS-WIBOR-5Y", 4.8),
        (datetime.date(2025, 6, 30), "ON-ESTR", 1.9),
    ], schema = PRICES)

    pillars = curves.read_projection_pillars(spark, prices, REFDT, ["EUR", "PLN", "USD"])

    assert pillars == {"EUR": {curves.tenor_in_years("6M"): pytest.approx(0.021),
                               curves.tenor_in_years("2Y"): pytest.approx(0.023),
                               curves.tenor_in_years("10Y"): pytest.approx(0.028)}}


def test_a_fixing_without_swap_rates_gives_no_projection_curve(spark):
    """One fixing says nothing about how the basis runs along the maturities."""
    prices = spark.createDataFrame([
        (datetime.date(2025, 6, 30), "IBOR-EUR6M", 2.1),
    ], schema = PRICES)
    assert curves.read_projection_pillars(spark, prices, REFDT) == {}


def test_reading_the_projection_curve_leaves_the_risk_free_curve_alone(spark):
    prices = spark.createDataFrame([
        (datetime.date(2025, 6, 30), "IBOR-EUR6M", 2.3),
        (datetime.date(2025, 6, 30), "IRS-EURIBOR-5Y", 2.6),
        (datetime.date(2025, 6, 30), "ON-ESTR", 1.9),
    ], schema = PRICES)
    assert curves.read_pillars(spark, prices, REFDT, ["EUR"]) == {
        "EUR": {curves.tenor_in_years("ON"): pytest.approx(0.019)}}
