"""The most plausible joint movement of market prices that costs a portfolio a given loss.

A reverse stress test asks which market movement would cost a portfolio a
given loss, rather than what a given movement would cost. Read one risk
factor at a time -- the smallest movement of a single price that produces the
loss -- it misses the combinations of smaller movements, each harmless on its
own, that produce the same loss together, and which of those combinations is
the one to worry about depends on how the prices have moved together. This
module answers the question jointly: *given a loss, which movement of all risk
factors together is the most plausible one to produce it, and which factors
carry it?* Those factors are the determinants of the portfolio's
vulnerability.

A portfolio is described by its **matrix**: one row per risk factor, one column
per movement of that factor in standard deviations of its daily movement, and
in each cell the change of the portfolio's value when that factor alone moves
so far. The forward-looking analysis of EMIR in finsupverse writes such
matrices for derivative portfolios by revaluing every contract in full, and
the contagion monitoring of finsupverse builds them for the securities an
entity holds; the search below needs nothing else.

**The problem.** The movements are measured as the matrix measures them, in
standard deviations ``x_u`` of the daily movement of each row ``u``. They are
treated as jointly normal with the correlation ``R`` of their recent history,
so the plausibility of a movement ``x`` is its Mahalanobis distance
``d(x) = sqrt(x' R^-1 x)``. The loss in a movement is read off the matrix,
which revalues every contract in full along each row: each contract depends on
one row only, so the change of the portfolio is the sum of the rows' changes,
``V(x) = sum_u f_u(x_u)``, with ``f_u`` the row of the matrix, linear between
the movements it was priced at. The scenario is the solution of

    minimise d(x)  subject to  V(x) <= -loss,  x within the priced grid.

This is the design point of the first-order reliability method (Hasofer and
Lind, 1974), and ``d`` is its reliability index: were the loss linear in the
movements, ``Phi(-d)`` would be the probability that one day's movement costs
at least the loss. With options in the portfolio it is not linear, and the
index is a ranking of portfolios rather than a probability.

**What stays unknown.** A row is not extrapolated beyond the movements it was
priced at, since an option's value beyond them is not known. Because the loss
is a sum over rows, the largest loss the grid can produce is the sum of each
row's worst cell, so whether a loss can be produced at all is decided exactly
before anything is searched for; a loss beyond that is reported as not
reachable within the grid rather than as a scenario. A row without a usable
history enters as uncorrelated with the others and is named as such.

**Search.** The rows of options make the problem non-convex, so the search is
started from several points -- the scenario a linear portfolio would have, the
smallest single-row movement producing the loss together with the movements
the correlation implies for the other rows, and the worst cell of every row --
and the closest feasible solution is kept. It needs scipy, which is an extra of
the package (``pip install 'fincommons[stress]'``).
"""

from __future__ import annotations

import math

import numpy as np
import pandas as pd

#: How many daily movements the correlation is estimated over by default, as
#: the standard deviations of the pricers are.
DEFAULT_WINDOW = 250

#: Fewer common observations than this leave a pair of rows uncorrelated.
MIN_OBSERVATIONS = 60

#: The smallest eigenvalue a correlation matrix is allowed, so that it can be
#: inverted; a matrix estimated pairwise need not be positive definite.
MIN_EIGENVALUE = 1e-4

#: How far a solution may fall short of the loss and still count as producing
#: it, as a share of the loss.
TOLERANCE = 1e-6


def _scipy_optimize():
    try:
        from scipy import optimize
    except ImportError as exc:  # pragma: no cover - depends on the environment
        raise ImportError(
            "The joint reverse stress test needs scipy, which is not installed. "
            "Install it with the 'stress' extra of the package, "
            "pip install 'fincommons[stress]', or on its own."
        ) from exc
    return optimize


# The movements of the rows
# --------------------------------------------------------------------------


def row_kind(row):
    """How a row of the matrix moves: ``pair``, ``curve`` or ``quote``.

    A currency pair ``AAA/BBB`` moves by its log return, the curve of a
    currency -- a row named by the three letters of the currency -- by the
    change of its overnight rate, and every other row, a share, an index or a
    commodity, by the log return of its quote. These are the movements the
    pricers scale their shocks by.
    """
    row = str(row)
    if "/" in row:
        return "pair"
    if len(row) == 3 and row.isalpha():
        return "curve"
    return "quote"


def standardised_moves(prices, rows, refdt, window = DEFAULT_WINDOW, short_rate = None):
    """The daily movements of the rows, each divided by its standard deviation.

    Parameters
    ----------
    prices: pandas.DataFrame
        ``ref_date``, ``instr_id`` and ``value``, as the Silver price table of
        :mod:`fincommons.marketpricedata` holds them, with exchange rates
        quoted against the euro as ``EUR/XXX``.
    rows: iterable
        The rows of the matrix, in any case.
    refdt: str
        The last date to use, as ``YYYY-MM-DD``.
    window: int
        How many daily movements to keep.
    short_rate: callable
        Optional. The instrument of a currency's overnight rate; by default
        :func:`fincommons.marketpricedata.curves.short_rate_instrument`.

    Returns
    -------
    pandas.DataFrame
        One column per row that has a history, indexed by date, in the case
        the rows were given in; a missing movement is ``NaN``. A row without a
        history is absent. ``attrs["sigma"]`` holds the standard deviation each
        row was divided by, in the units the pricers shock it in -- a log
        return, or a rate held as a fraction -- for :func:`natural_movement`.
    """
    if short_rate is None:
        from fincommons.marketpricedata import curves
        short_rate = curves.short_rate_instrument

    history = prices[pd.to_datetime(prices["ref_date"]) <= pd.Timestamp(refdt)].copy()
    history["ref_date"] = pd.to_datetime(history["ref_date"])
    wide = history.pivot_table(index="ref_date", columns="instr_id", values="value").sort_index()
    one = pd.Series(1.0, index=wide.index)

    def euro_rate(ccy):
        return one if ccy == "EUR" else wide.get(f"EUR/{ccy}")

    series, sigmas = {}, {}
    for row in rows:
        name, kind = str(row).upper(), row_kind(row)
        if kind == "pair":
            first, second = name.split("/")
            rate_first, rate_second = euro_rate(first), euro_rate(second)
            if rate_first is None or rate_second is None:
                continue
            move = np.log(rate_second / rate_first).diff()
        elif kind == "curve":
            instrument = short_rate(name)
            if instrument is None or instrument not in wide:
                continue
            # Rates are quoted in per cent and shocked as fractions.
            move = (wide[instrument] / 100.0).diff()
        else:
            if name not in wide:
                continue
            move = np.log(wide[name]).diff()
        move = move.dropna().tail(window)
        if len(move) < 2 or not move.std() > 0:
            continue
        series[row], sigmas[row] = move / move.std(), float(move.std())
    moves = pd.DataFrame(series)
    moves.attrs["sigma"] = sigmas
    return moves


def correlation_of(moves, min_observations = MIN_OBSERVATIONS):
    """The correlation of the standardised movements, usable for inversion.

    Pairs are estimated on their common days; a pair with fewer than
    ``min_observations`` of them is set uncorrelated. The result is made
    positive definite by raising its eigenvalues to ``MIN_EIGENVALUE`` and
    rescaling the diagonal to one.
    """
    if moves.shape[1] == 0:
        return pd.DataFrame()
    corr = moves.corr(min_periods=min_observations).fillna(0.0)
    values = corr.to_numpy(copy=True)
    np.fill_diagonal(values, 1.0)
    eigenvalues, vectors = np.linalg.eigh((values + values.T) / 2)
    if eigenvalues.min() < MIN_EIGENVALUE:
        values = vectors @ np.diag(np.maximum(eigenvalues, MIN_EIGENVALUE)) @ vectors.T
        scale = np.sqrt(np.diag(values))
        values = values / np.outer(scale, scale)
    return pd.DataFrame(values, index=corr.index, columns=corr.columns)


# The rows of the matrix as functions
# --------------------------------------------------------------------------


class Row:
    """One row of a portfolio's matrix: the change of its value, linear between the cells.

    The current state, a movement of zero and a change of zero, is added to
    the cells, and the row is defined only between its smallest and its
    largest movement.
    """

    def __init__(self, cells):
        cells = pd.Series(cells, dtype=float).dropna()
        cells = cells.groupby(level=0).sum()
        if 0.0 not in cells.index:
            cells.loc[0.0] = 0.0
        cells = cells.sort_index()
        self.shocks = cells.index.to_numpy(dtype=float)
        self.values = cells.to_numpy(dtype=float)
        self.lower, self.upper = float(self.shocks[0]), float(self.shocks[-1])

    def __call__(self, x):
        return float(np.interp(x, self.shocks, self.values))

    def slope(self, x):
        """The slope of the segment ``x`` lies on, the right one at a cell."""
        position = int(np.clip(np.searchsorted(self.shocks, x, side="right") - 1, 0, len(self.shocks) - 2))
        ks, vs = self.shocks[position:position + 2], self.values[position:position + 2]
        return float((vs[1] - vs[0]) / (ks[1] - ks[0]))

    def worst(self):
        """The movement of the worst cell and the change there."""
        position = int(np.argmin(self.values))
        return float(self.shocks[position]), float(self.values[position])

    def smallest_movement_to(self, loss):
        """The smallest movement, by size, at which the row alone loses ``loss``; ``None`` where none does."""
        best = None
        for side in (self.shocks[self.shocks >= 0], self.shocks[self.shocks <= 0][::-1]):
            values = np.array([self(k) for k in side])
            hit = np.nonzero(values <= -loss)[0]
            if len(hit) == 0:
                continue
            i = hit[0]
            if i == 0:
                k = float(side[0])
            else:
                k0, k1, v0, v1 = side[i - 1], side[i], values[i - 1], values[i]
                k = float(k0 + (-loss - v0) * (k1 - k0) / (v1 - v0))
            if best is None or abs(k) < abs(best):
                best = k
        return best


# The scenario of one portfolio
# --------------------------------------------------------------------------


def most_plausible_scenario(rows, correlation, loss):
    """The most plausible joint movement in which a portfolio loses ``loss``.

    Parameters
    ----------
    rows: dict
        Row name to the cells of its matrix, a mapping from movement to change
        of value.
    correlation: pandas.DataFrame
        The correlation of the rows' movements, as :func:`correlation_of`
        returns it. A row it does not cover is uncorrelated with the others.
    loss: float
        The loss, positive, in the currency of the matrix.

    Returns
    -------
    dict
        ``reachable`` -- whether any movement within the grid produces the
        loss; ``worst_within_grid`` -- the largest loss the grid can produce;
        ``distance`` and ``probability`` -- the Mahalanobis distance of the
        scenario and ``Phi(-distance)``, ``None`` where the loss is not
        reachable; ``moves`` -- a frame with one row per row of the matrix:
        ``movement`` in standard deviations, ``change`` of value in it and
        ``share`` of the loss, and ``correlated`` whether the row had a
        history.
    """
    if loss <= 0:
        raise ValueError(f"The loss is {loss}; it has to be positive.")
    names = list(rows)
    functions = [Row(rows[name]) for name in names]
    n = len(names)

    covered = [name in correlation.index for name in names]
    corr = np.eye(n)
    known = [i for i in range(n) if covered[i]]
    if known:
        sub = correlation.loc[[names[i] for i in known], [names[i] for i in known]].to_numpy()
        corr[np.ix_(known, known)] = sub
    precision = np.linalg.inv(corr)

    worst = [f.worst() for f in functions]
    worst_loss = -sum(v for _, v in worst)
    result = {"reachable": worst_loss >= loss * (1 - TOLERANCE), "worst_within_grid": worst_loss,
              "distance": None, "probability": None, "moves": None}
    if not result["reachable"]:
        return result

    def value(x):
        return sum(f(xi) for f, xi in zip(functions, x))

    def gradient(x):
        return np.array([f.slope(xi) for f, xi in zip(functions, x)])

    def distance(x):
        return math.sqrt(max(float(x @ precision @ x), 0.0))

    bounds = [(f.lower, f.upper) for f in functions]
    lower, upper = np.array([b[0] for b in bounds]), np.array([b[1] for b in bounds])
    feasible = lambda x: value(x) <= -loss * (1 - TOLERANCE)  # noqa: E731

    # Starting points.
    starts = [np.array([k for k, _ in worst])]
    g = np.array([(f(0.01) - f(-0.01)) / 0.02 for f in functions])
    if g @ corr @ g > 0:
        starts.append(np.clip(-loss * (corr @ g) / (g @ corr @ g), lower, upper))
    for i, f in enumerate(functions):
        k = f.smallest_movement_to(loss)
        if k is not None:
            starts.append(np.clip(k * corr[:, i], lower, upper))

    optimize = _scipy_optimize()
    candidates = [x for x in starts if feasible(x)]
    for start in starts:
        found = optimize.minimize(
            lambda x: 0.5 * float(x @ precision @ x), start, jac=lambda x: precision @ x,
            method="SLSQP", bounds=bounds,
            constraints=[{"type": "ineq", "fun": lambda x: -loss - value(x), "jac": lambda x: -gradient(x)}],
            options={"maxiter": 200, "ftol": 1e-10})
        x = np.clip(found.x, lower, upper)
        if feasible(x):
            candidates.append(x)
    if not candidates:
        # The worst cells always produce the loss, so this is not reached; it
        # stays as a guard against a change of the starting points.
        candidates = [starts[0]]
    best = min(candidates, key=distance)

    changes = np.array([f(xi) for f, xi in zip(functions, best)])
    d = distance(best)
    result.update(
        distance=d,
        probability=0.5 * math.erfc(d / math.sqrt(2)),
        moves=pd.DataFrame({"row": names, "movement": best, "change": changes,
                            "share": changes / -loss, "correlated": covered})
            .sort_values("change").reset_index(drop=True))
    return result


def reverse_stress(matrix, losses, correlation):
    """The most plausible scenario of every portfolio, and its determinants.

    Parameters
    ----------
    matrix: pandas.DataFrame
        ``portfolio``, ``underlying``, ``shock`` and ``value``: the output
        matrix summed to the portfolios. The rows of other columns, such as the
        contract type, are summed per underlying, since a movement of the
        underlying moves all of them.
    losses: pandas.Series
        The loss to produce per portfolio, indexed by portfolio. How it is
        defined -- a share of the value of the portfolio, of its notional, of
        a buffer -- is a modelling choice, which is why it is passed in. A
        portfolio without a loss is left out.
    correlation: pandas.DataFrame
        The correlation of the rows, as :func:`correlation_of` returns it.

    Returns
    -------
    tuple of pandas.DataFrame
        The portfolios -- ``portfolio``, ``loss``, ``reachable``,
        ``worst_within_grid``, ``distance``, ``probability``, ``rows``,
        ``determinant`` (the row carrying the largest part of the loss) and
        ``carriers`` (how many rows carry it, see :func:`carriers`) -- and
        the determinants -- ``portfolio``, ``row``, ``movement``, ``change``,
        ``share`` and ``correlated``, one line per row of a reachable
        portfolio, the largest contributor to the loss first.
    """
    summed = matrix.groupby(["portfolio", "underlying", "shock"], as_index=False)["value"].sum()
    portfolios, determinants = [], []
    for portfolio, cells in summed.groupby("portfolio", sort=True):
        if portfolio not in losses.index or not losses[portfolio] > 0:
            continue
        rows = {row: c.set_index("shock")["value"] for row, c in cells.groupby("underlying")}
        found = most_plausible_scenario(rows, correlation, float(losses[portfolio]))
        moves = found["moves"]
        portfolios.append({
            "portfolio": portfolio, "loss": float(losses[portfolio]), "reachable": found["reachable"],
            "worst_within_grid": found["worst_within_grid"], "distance": found["distance"],
            "probability": found["probability"], "rows": len(rows),
            "determinant": moves["row"].iloc[0] if moves is not None else None,
            "carriers": carriers(moves["change"]) if moves is not None else None,
        })
        if moves is not None:
            determinants.append(moves.assign(portfolio=portfolio))
    columns = ["portfolio", "row", "movement", "change", "share", "correlated"]
    return (pd.DataFrame(portfolios, columns=["portfolio", "loss", "reachable", "worst_within_grid", "distance",
                                              "probability", "rows", "determinant", "carriers"]),
            pd.concat(determinants, ignore_index=True)[columns] if determinants
            else pd.DataFrame(columns=columns))


def carriers(changes):
    """How many rows carry a loss: the effective number of the losing rows.

    The losses ``l_u`` of the rows that lose are read as shares of their sum,
    and the result is ``(sum l_u)^2 / sum l_u^2`` -- one where a single row
    carries the loss, ``n`` where ``n`` rows carry equal parts of it. Rows
    that gain are hedges and are not counted.
    """
    losses = -np.asarray(changes, dtype=float)
    losses = losses[losses > 0]
    if len(losses) == 0:
        return 0.0
    return float(losses.sum() ** 2 / (losses ** 2).sum())


def natural_movement(row, movement, sigma):
    """A movement in standard deviations in the units of its row.

    A pair or a quote moves by ``exp(movement * sigma) - 1``, returned in per
    cent; a curve by ``movement * sigma`` of a rate held as a fraction,
    returned in basis points. ``None`` where the standard deviation is unknown.
    """
    if sigma is None or not np.isfinite(sigma):
        return None
    if row_kind(row) == "curve":
        return movement * sigma * 1e4
    return (math.exp(movement * sigma) - 1) * 100
