"""The figures behind the reports on financial statements.

The calculations are in R, beside the templates that source them. What can be
held without R is held here on the catalogue of concepts; the rest is the
script `tests/r/fundamentals.R`, which runs where R and the packages it needs
are installed, and in a job of its own in the continuous integration.
"""

from __future__ import annotations

import csv
import re
import shutil
import subprocess
from collections import Counter
from pathlib import Path

import pytest

PACKAGE = Path(__file__).resolve().parents[1] / "src" / "fincommons"
CATALOGUE = PACKAGE / "data" / "financialreport_fundamentals.csv"
TEMPLATES = PACKAGE / "templates"
SCRIPT = Path(__file__).parent / "r" / "fundamentals.R"


@pytest.fixture(scope="module")
def rows():
    with CATALOGUE.open(encoding="utf-8", newline="") as handle:
        return list(csv.DictReader(handle))


def test_every_concept_is_of_the_taxonomy_its_framework_names(rows):
    prefix = {"IFRS": "ifrs-full:", "US-GAAP": "us-gaap:"}
    for row in rows:
        assert row["concept"].startswith(prefix[row["framework"]]), row


def test_a_line_names_a_concept_once_and_orders_its_choices(rows):
    assert max(Counter((r["key"], r["concept"]) for r in rows).values()) == 1
    ranks = Counter((r["key"], r["framework"], r["priority"]) for r in rows)
    assert max(ranks.values()) == 1


def test_a_line_has_one_label_and_one_kind(rows):
    for column in ("label", "kind"):
        seen = {}
        for row in rows:
            assert seen.setdefault(row["key"], row[column]) == row[column], row
    assert {r["kind"] for r in rows} <= {"flow", "instant", "per_share", "shares"}


def test_the_scripts_the_reports_source_are_in_the_package():
    for path in PACKAGE.rglob("templates/*.qmd"):
        for name in re.findall(r'"(r-[a-z0-9-]+\.R)"', path.read_text(encoding="utf-8")):
            assert (TEMPLATES / name).is_file(), f"{path.name} sources {name}"


def has_r():
    if shutil.which("Rscript") is None:
        return False
    check = 'quit(status = !all(sapply(c("dplyr", "tidyr"), requireNamespace, quietly = TRUE)))'
    return subprocess.run(["Rscript", "-e", check], capture_output=True).returncode == 0


@pytest.mark.skipif(not has_r(), reason="R with dplyr and tidyr is not installed")
def test_the_calculations_give_the_figures_worked_out_by_hand():
    run = subprocess.run(["Rscript", str(SCRIPT), str(TEMPLATES)],
                         capture_output=True, text=True, timeout=300)
    assert run.returncode == 0, run.stderr[-3000:]
