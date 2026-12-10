"""Tests of fincommons.nace: the shipped tables and the lookups on them.

The lookups need neither Spark nor the network. The refresh from the
Publications Office is tested against a fake session that answers the two
kinds of query it sends.
"""

from __future__ import annotations

import gzip
import io
import logging

import pandas as pd
import pytest

from fincommons import nace


# The shipped tables
# ------------------------------------------------------------------------------

def test_every_revision_is_complete_and_its_hierarchy_closed():
    for revision, count in (("2.1", 1047), ("2", 996)):
        table = nace.codes(revision)
        assert len(table) == count
        assert table["code"].is_unique
        assert set(table["level"]) == set(nace.LEVELS)
        known = set(table["code"])
        parents = table.loc[table["level"] != "section", "parent"]
        assert set(parents) <= known
        assert (table.loc[table["level"] == "section", "parent"].isna()).all()


def test_the_sections_of_finance_differ_between_the_revisions():
    assert nace.section_of("64.19", "2.1") == "L"
    assert nace.section_of("64.19", "2") == "K"
    assert nace.title("K", revision="2.1").startswith("TELECOMMUNICATION")


def test_every_code_has_a_title_in_every_language_of_its_revision():
    assert nace.languages("2.1") == nace.LANGUAGES
    assert nace.languages("2") == tuple(l for l in nace.LANGUAGES if l != "ga")
    for revision in nace.REVISIONS:
        for language in nace.languages(revision):
            assert nace.titles(language, revision)["title"].str.len().gt(0).all()


def test_a_language_a_revision_lacks_is_refused():
    with pytest.raises(ValueError, match="no titles in 'ga'"):
        nace.titles("ga", revision="2")
    with pytest.raises(ValueError, match="not one of"):
        nace.titles("no")


def test_the_short_titles_cover_the_sections_and_divisions_of_rev_2_1():
    table = nace.codes("2.1")
    wanted = set(table.loc[table["level"].isin(["section", "division"]), "code"])
    for language in ("en", "de"):
        written = nace.short_titles(language)
        assert set(written["code"]) == wanted
        assert written["short_title"].str.len().max() <= 33
        official = nace.titles(language).set_index("code")["title"]
        assert (written["short_title"].str.len()
                <= written["code"].map(official).str.len()).all()


# Codes
# ------------------------------------------------------------------------------

@pytest.mark.parametrize("given, written", [
    ("64.19", "64.19"), ("6419", "64.19"), ("L6419", "64.19"), ("L64.19", "64.19"),
    (" l6419 ", "64.19"), ("641", "64.1"), ("64.1", "64.1"), ("64", "64"),
    ("L", "L"), ("l", "L"), ("01.11", "01.11"),
])
def test_a_code_is_read_in_any_of_its_usual_forms(given, written):
    assert nace.normalise_code(given) == written


@pytest.mark.parametrize("given", [
    "K6419",    # the section of 64.19 in Rev. 2, not in Rev. 2.1
    "64.199", "6", "64.1.9", "W", "", None, float("nan"), "64.80",
])
def test_what_is_no_code_of_the_revision_is_none(given):
    assert nace.normalise_code(given) is None


def test_a_code_with_the_section_of_rev_2_is_a_code_of_rev_2():
    assert nace.normalise_code("K6419", revision="2") == "64.19"


def test_the_division_of_a_code():
    assert nace.division_of("64.19") == "64"
    assert nace.division_of("L") is None


# Titles
# ------------------------------------------------------------------------------

def test_the_official_title_in_two_languages():
    assert nace.title("64.19") == "Other monetary intermediation"
    assert nace.title("L6419", language="de") == "Kreditinstitute, ohne Spezialkreditinstitute"


def test_a_short_title_and_the_official_one_where_there_is_none():
    assert nace.title("L", short=True) == "Finance and insurance"
    assert nace.title("64", language="de", short=True) == "Finanzdienstleistungen"
    assert nace.title("64.19", short=True) == nace.title("64.19")             # a class
    assert nace.title("L", language="fr", short=True) == nace.title("L", language="fr")
    assert nace.title("K", revision="2", short=True) == nace.title("K", revision="2")


def test_the_title_of_what_is_no_code_is_refused():
    with pytest.raises(ValueError, match="not a code of NACE Rev. 2.1"):
        nace.title("99.99")


def test_a_column_is_labelled_at_its_own_level_or_above(caplog):
    values = pd.Series(["64.19", "6511", "x", None, "L"], name="nace")
    with caplog.at_level(logging.WARNING, logger="fincommons.nace"):
        sections = nace.label(values, level="section", short=True)
    assert sections.name == "nace"
    assert sections.tolist()[:2] == ["Finance and insurance"] * 2
    assert sections.iloc[2:4].isna().all() and sections.iloc[4] == "Finance and insurance"
    assert "1 values are not codes" in caplog.text           # the missing value is no error

    divisions = nace.label(values, level="division")
    assert divisions.iloc[0] == nace.title("64")
    assert pd.isna(divisions.iloc[4])                         # a section has no division
    assert nace.label(["64.19"]).tolist() == ["Other monetary intermediation"]


def test_a_level_the_module_does_not_know_is_refused():
    with pytest.raises(ValueError, match="level"):
        nace.label(["64.19"], level="subclass")


# Refreshing the shipped tables
# ------------------------------------------------------------------------------

S = "http://data.europa.eu/ux2/nace2.1/"


class FakeResponse:
    def __init__(self, text):
        self.content = text.encode("utf-8")

    def raise_for_status(self):
        pass


class FakeSession:
    """Answers the query for the codes, and the one for each language's titles."""

    def __init__(self, titles):
        self.titles = titles

    def get(self, url, params, headers, timeout):
        assert url == nace.SPARQL_ENDPOINT and headers["Accept"] == "text/csv"
        query = params["query"]
        if "?parent" in query:
            rows = [(S + "L", "L", ""), (S + "64", "64", S + "L"),
                    (S + "641", "64.1", S + "64"), (S + "6419", "64.19", S + "641"),
                    (S + "6411", "64.11", S + "641")]
            frame = pd.DataFrame(rows, columns=["concept", "code", "parent"])
        else:
            language = query.split('LANG(?title) = "')[1][:2]
            frame = pd.DataFrame(
                [(code, f"{title} [{language}]") for code, title in self.titles.items()
                 if language in ("en", "de")],
                columns=["code", "title"])
        return FakeResponse(frame.to_csv(index=False))


TITLES = {"L": "FINANCE", "64": "Financial services", "64.1": "Monetary",
          "64.11": "Central banking", "64.19": " Other monetary intermediation"}


def test_a_revision_is_fetched_in_order_with_its_hierarchy(caplog):
    with caplog.at_level(logging.INFO, logger="fincommons.nace"):
        table, names = nace.fetch_nace("2.1", session=FakeSession(TITLES))

    assert table["code"].tolist() == ["L", "64", "64.1", "64.11", "64.19"]
    one = table.set_index("code").loc["64.19"]
    assert (one["level"], one["parent"], one["section"], one["division"], one["group"]) \
        == ("class", "64.1", "L", "64", "64.1")
    assert table.set_index("code").loc["L", "division"] == ""
    assert set(names["language"]) == {"de", "en"}             # the others have none
    assert names.loc[(names["code"] == "64.19") & (names["language"] == "en"), "title"] \
        .item() == "Other monetary intermediation [en]"        # stripped
    assert "has no titles in 'fr'" in caplog.text


def test_a_code_without_a_title_in_a_language_others_have_is_refused():
    titles = {code: title for code, title in TITLES.items() if code != "64.11"}
    with pytest.raises(ValueError, match="1 codes without a title in 'de'"):
        nace.fetch_nace("2.1", session=FakeSession(titles))


def test_the_shipped_files_are_written_and_read_back(tmp_path):
    nace.write_shipped_tables(tmp_path, session=FakeSession(TITLES))

    codes = pd.read_csv(tmp_path / nace.CODES_FILE, dtype=str, keep_default_na=False)
    assert set(codes["revision"]) == {"2.1", "2"}
    with open(tmp_path / nace.TITLES_FILE, "rb") as handle:
        raw = handle.read()
    titles = pd.read_csv(io.BytesIO(gzip.decompress(raw)), dtype=str)
    assert len(titles) == 2 * 2 * len(TITLES)                  # two revisions, two languages
    nace.write_shipped_tables(tmp_path, session=FakeSession(TITLES))
    with open(tmp_path / nace.TITLES_FILE, "rb") as handle:
        assert handle.read() == raw                            # a refresh that changes nothing
