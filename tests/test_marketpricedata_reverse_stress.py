"""Tests of the joint reverse stress test of market price movements.

The rows of the matrices are written as functions of the movement, so that the
scenario the search should find can be stated in closed form.
"""

from __future__ import annotations

import math

import numpy as np
import pandas as pd
import pytest

pytest.importorskip("scipy")

from fincommons.marketpricedata import reverse_stress as rs

GRID = [-3.0, -2.5, -2.0, -1.5, -1.0, -0.5, -0.01, 0.01, 0.5, 1.0, 1.5, 2.0, 2.5, 3.0]


def row(function, grid = GRID):
    return pd.Series({k: function(k) for k in grid})


def correlation(names, rho = 0.0):
    values = np.full((len(names), len(names)), rho)
    np.fill_diagonal(values, 1.0)
    return pd.DataFrame(values, index=names, columns=names)


# The scenario of one portfolio
# --------------------------------------------------------------------------


@pytest.mark.parametrize("rho", [0.0, 0.5, -0.3])
def test_a_linear_portfolio_has_the_closed_form_design_point(rho):
    slopes = np.array([100.0, 40.0])
    rows = {"a": row(lambda k: slopes[0] * k), "b": row(lambda k: slopes[1] * k)}
    corr = correlation(["a", "b"], rho)
    found = rs.most_plausible_scenario(rows, corr, loss = 150.0)

    r = corr.to_numpy()
    expected = -150.0 * (r @ slopes) / (slopes @ r @ slopes)
    moves = found["moves"].set_index("row")["movement"]
    assert found["reachable"]
    assert moves[["a", "b"]].to_numpy() == pytest.approx(expected, abs = 1e-3)
    assert found["distance"] == pytest.approx(150.0 / math.sqrt(slopes @ r @ slopes), rel = 1e-4)
    assert found["probability"] == pytest.approx(0.5 * math.erfc(found["distance"] / math.sqrt(2)))


def test_the_changes_of_the_rows_add_up_to_the_loss():
    rows = {"a": row(lambda k: 100.0 * k), "b": row(lambda k: -60.0 * k), "c": row(lambda k: 20.0 * k)}
    found = rs.most_plausible_scenario(rows, correlation(["a", "b", "c"], 0.4), loss = 120.0)
    assert found["moves"]["change"].sum() == pytest.approx(-120.0, rel = 1e-5)
    assert found["moves"]["share"].sum() == pytest.approx(1.0, rel = 1e-5)


def test_the_determinant_is_the_row_carrying_most_of_the_loss_and_comes_first():
    rows = {"small": row(lambda k: 10.0 * k), "large": row(lambda k: 200.0 * k)}
    found = rs.most_plausible_scenario(rows, correlation(["small", "large"]), loss = 300.0)
    assert found["moves"]["row"].iloc[0] == "large"


def test_a_written_straddle_loses_on_either_side_and_the_scenario_is_its_smallest_movement():
    # A written straddle loses c * k ** 2 in either direction; alone, the
    # movement that costs the loss is sqrt(loss / c), up to the linear
    # interpolation between the cells.
    rows = {"short_vol": row(lambda k: -50.0 * k * k)}
    found = rs.most_plausible_scenario(rows, correlation(["short_vol"]), loss = 200.0)
    move = found["moves"]["movement"].iloc[0]
    assert abs(move) == pytest.approx(2.0, abs = 0.05)
    assert found["distance"] == pytest.approx(abs(move), rel = 1e-6)


def test_a_loss_beyond_the_worst_cells_is_not_reachable_and_has_no_scenario():
    rows = {"a": row(lambda k: 10.0 * k), "b": row(lambda k: -5.0 * k)}
    found = rs.most_plausible_scenario(rows, correlation(["a", "b"]), loss = 100.0)
    assert not found["reachable"]
    assert found["worst_within_grid"] == pytest.approx(45.0)
    assert found["distance"] is None and found["moves"] is None


def test_a_loss_equal_to_the_worst_cells_is_reached_at_the_edge_of_the_grid():
    rows = {"a": row(lambda k: 10.0 * k)}
    found = rs.most_plausible_scenario(rows, correlation(["a"]), loss = 30.0)
    assert found["reachable"]
    assert found["moves"]["movement"].iloc[0] == pytest.approx(-3.0)


def test_a_row_is_not_extrapolated_beyond_its_cells():
    rows = {"a": row(lambda k: 10.0 * k)}
    found = rs.most_plausible_scenario(rows, correlation(["a"]), loss = 20.0)
    assert -3.0 <= found["moves"]["movement"].iloc[0] <= 3.0


def test_a_row_without_a_history_is_uncorrelated_and_named():
    rows = {"a": row(lambda k: 100.0 * k), "new": row(lambda k: 100.0 * k)}
    found = rs.most_plausible_scenario(rows, correlation(["a"]), loss = 100.0)
    flags = found["moves"].set_index("row")["correlated"]
    assert flags["a"] and not flags["new"]
    assert found["distance"] == pytest.approx(100.0 / math.sqrt(2 * 100.0 ** 2), rel = 1e-4)


def test_a_correlated_hedge_makes_the_loss_less_plausible():
    long_a = {"a": row(lambda k: 100.0 * k)}
    hedged = {"a": row(lambda k: 100.0 * k), "b": row(lambda k: -80.0 * k)}
    corr = correlation(["a", "b"], 0.9)
    alone = rs.most_plausible_scenario(long_a, corr, loss = 100.0)
    together = rs.most_plausible_scenario(hedged, corr, loss = 100.0)
    assert together["distance"] > alone["distance"]


def test_a_positive_loss_is_required():
    with pytest.raises(ValueError, match="positive"):
        rs.most_plausible_scenario({"a": row(lambda k: k)}, correlation(["a"]), loss = 0.0)


# Every portfolio
# --------------------------------------------------------------------------


def matrix_of(portfolios):
    lines = []
    for portfolio, rows in portfolios.items():
        for underlying, cells in rows.items():
            for k, v in cells.items():
                lines.append((portfolio, underlying, k, v))
    return pd.DataFrame(lines, columns=["portfolio", "underlying", "shock", "value"])


def test_every_portfolio_with_a_loss_gets_a_line_and_its_determinants():
    matrix = matrix_of({
        "P1": {"a": row(lambda k: 100.0 * k), "b": row(lambda k: 10.0 * k)},
        "P2": {"a": row(lambda k: 1.0 * k)},
        "P3": {"b": row(lambda k: 50.0 * k)},
    })
    losses = pd.Series({"P1": 150.0, "P2": 100.0})
    portfolios, determinants = rs.reverse_stress(matrix, losses, correlation(["a", "b"], 0.2))

    assert list(portfolios["portfolio"]) == ["P1", "P2"]
    first = portfolios.set_index("portfolio")
    assert first.loc["P1", "reachable"] and first.loc["P1", "determinant"] == "a"
    assert not first.loc["P2", "reachable"]
    assert set(determinants["portfolio"]) == {"P1"}
    assert list(determinants["row"]) == ["a", "b"]


@pytest.mark.parametrize("changes, expected", [
    ([-100.0], 1.0),
    ([-50.0, -50.0], 2.0),
    ([-25.0, -25.0, -25.0, -25.0, 40.0], 4.0),
    ([10.0], 0.0),
])
def test_the_carriers_are_the_effective_number_of_losing_rows(changes, expected):
    assert rs.carriers(changes) == pytest.approx(expected)


def test_a_loss_spread_over_equal_independent_rows_is_carried_by_all_of_them():
    rows = {name: row(lambda k: 10.0 * k) for name in "abcd"}
    portfolios, _ = rs.reverse_stress(
        matrix_of({"P": rows}), pd.Series({"P": 40.0}), correlation(list("abcd")))
    assert portfolios["carriers"].iloc[0] == pytest.approx(4.0, rel = 1e-3)


def test_contract_types_on_the_same_underlying_are_summed_into_one_row():
    matrix = pd.concat([matrix_of({"P": {"a": row(lambda k: 60.0 * k)}}),
                        matrix_of({"P": {"a": row(lambda k: 40.0 * k)}})])
    portfolios, determinants = rs.reverse_stress(matrix, pd.Series({"P": 100.0}), correlation(["a"]))
    assert portfolios["rows"].iloc[0] == 1
    assert determinants["movement"].iloc[0] == pytest.approx(-1.0, abs = 1e-4)


# The movements
# --------------------------------------------------------------------------


def prices_of(days = 120, seed = 3):
    rng = np.random.default_rng(seed)
    dates = pd.bdate_range("2026-03-02", periods = days)
    usd = 1.1 * np.exp(np.cumsum(rng.normal(0, 0.005, days)))
    gbp = 0.85 * np.exp(np.cumsum(rng.normal(0, 0.004, days)))
    share = 50 * np.exp(np.cumsum(rng.normal(0, 0.02, days)))
    rate = 2.0 + np.cumsum(rng.normal(0, 0.01, days))
    frames = [pd.DataFrame({"ref_date": dates, "instr_id": name, "value": values})
              for name, values in [("EUR/USD", usd), ("EUR/GBP", gbp), ("AT0000743059", share), ("ON-ESTR", rate)]]
    return pd.concat(frames, ignore_index=True)


def test_the_kind_of_a_row_follows_its_name():
    assert rs.row_kind("eur/usd") == "pair"
    assert rs.row_kind("eur") == "curve"
    assert rs.row_kind("at0000743059") == "quote"


def test_the_movements_are_standardised_and_a_row_without_prices_is_absent():
    prices = prices_of()
    moves = rs.standardised_moves(prices, ["eur/usd", "gbp/usd", "at0000743059", "eur", "xx0000000000"],
                                  "2026-12-31", short_rate = lambda ccy: {"EUR": "ON-ESTR"}.get(ccy))
    assert list(moves.columns) == ["eur/usd", "gbp/usd", "at0000743059", "eur"]
    assert moves.std().to_numpy() == pytest.approx(1.0)


def test_the_scale_of_a_row_is_kept_in_the_units_it_is_shocked_in():
    prices = prices_of()
    moves = rs.standardised_moves(prices, ["eur", "eur/usd"], "2026-12-31",
                                  short_rate = lambda ccy: {"EUR": "ON-ESTR"}.get(ccy))
    wide = prices.pivot_table(index="ref_date", columns="instr_id", values="value")
    assert moves.attrs["sigma"]["eur"] == pytest.approx((wide["ON-ESTR"] / 100).diff().std())
    assert moves.attrs["sigma"]["eur/usd"] == pytest.approx(np.log(wide["EUR/USD"]).diff().std())


def test_a_pair_against_the_euro_moves_with_its_rate_and_a_cross_through_both():
    prices = prices_of()
    moves = rs.standardised_moves(prices, ["eur/usd", "gbp/usd"], "2026-12-31", short_rate = lambda ccy: None)
    wide = prices.pivot_table(index="ref_date", columns="instr_id", values="value")
    direct = np.log(wide["EUR/USD"]).diff().dropna()
    cross = np.log(wide["EUR/USD"] / wide["EUR/GBP"]).diff().dropna()
    assert np.corrcoef(moves["eur/usd"], direct)[0, 1] == pytest.approx(1.0)
    assert np.corrcoef(moves["gbp/usd"], cross)[0, 1] == pytest.approx(1.0)


def test_the_window_keeps_the_latest_movements_up_to_the_reference_date():
    prices = prices_of()
    moves = rs.standardised_moves(prices, ["eur/usd"], "2026-06-30", window = 30, short_rate = lambda ccy: None)
    assert len(moves) == 30 and moves.index.max() <= pd.Timestamp("2026-06-30")


def test_the_correlation_is_positive_definite_and_has_a_unit_diagonal():
    # Three series of which the pairwise estimates on different days cannot
    # come from one joint distribution.
    moves = pd.DataFrame({"a": [1, 2, 3, 4, np.nan, np.nan], "b": [1, 2, 3, 4, 1, 2],
                          "c": [np.nan, np.nan, -1, -2, 1, 2]}, dtype = float)
    corr = rs.correlation_of(moves, min_observations = 2)
    assert np.linalg.eigvalsh(corr.to_numpy()).min() > 0
    assert np.diag(corr.to_numpy()) == pytest.approx(1.0)


def test_a_pair_with_too_few_common_days_is_uncorrelated():
    moves = pd.DataFrame({"a": [1.0, 2.0, 3.0, np.nan], "b": [1.0, 2.0, 3.1, 4.0]})
    assert rs.correlation_of(moves, min_observations = 10).loc["a", "b"] == 0.0


@pytest.mark.parametrize("name, movement, sigma, expected", [
    ("eur/usd", -2.0, 0.005, (math.exp(-0.01) - 1) * 100),
    ("at0000743059", 1.0, 0.02, (math.exp(0.02) - 1) * 100),
    ("eur", 3.0, 0.0002, 6.0),
    ("eur", 3.0, None, None),
])
def test_a_movement_is_stated_in_the_units_of_its_row(name, movement, sigma, expected):
    result = rs.natural_movement(name, movement, sigma)
    assert result == (pytest.approx(expected) if expected is not None else None)
