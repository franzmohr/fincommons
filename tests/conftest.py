"""Configuration shared by the whole test suite.

The Spark session every test runs against is built by
:mod:`fincommons.testing`, which packages building on fincommons import as
well, so that every suite runs against the same configuration.

Every test that needs the session, directly or through another fixture, is
marked ``spark`` as it is collected, so that the suite splits into two tiers
without anyone having to remember to mark a test:

* ``pytest -m "not spark"`` runs the tests that need no Spark session, in
  seconds, and is what to run while working;
* ``pytest`` runs everything, which takes the better part of an hour on a
  laptop and is what the continuous integration runs on every pull request.

``--shard K/N`` keeps the K-th of N shards of the tests selected, counted
from one. The continuous integration splits a module whose Spark tests
outlast one job into shards, each a job of its own. The tests are dealt out
in turn rather than in blocks, which keeps the slow tests of one file apart.
"""

import pytest

from fincommons.testing import spark  # noqa: F401


def pytest_addoption(parser):
    parser.addoption("--shard", default=None, metavar="K/N",
                     help="run the K-th of N shards of the tests selected")


def pytest_itemcollected(item):
    # Marked as each test is collected, so that ``-m`` sees the mark when it
    # selects the tests.
    if "spark" in getattr(item, "fixturenames", ()):
        item.add_marker(pytest.mark.spark)


@pytest.hookimpl(trylast=True)
def pytest_collection_modifyitems(config, items):
    # Last, so that the shards divide the tests ``-m`` and ``-k`` left.
    shard = config.getoption("shard")
    if not shard:
        return
    try:
        k, n = (int(part) for part in shard.split("/"))
    except ValueError:
        raise pytest.UsageError(f"--shard takes K/N, not {shard!r}") from None
    if not 1 <= k <= n:
        raise pytest.UsageError(f"--shard {shard}: K must lie between 1 and N")
    kept = [item for i, item in enumerate(items) if i % n == k - 1]
    dropped = [item for i, item in enumerate(items) if i % n != k - 1]
    if dropped:
        config.hook.pytest_deselected(items=dropped)
    items[:] = kept
