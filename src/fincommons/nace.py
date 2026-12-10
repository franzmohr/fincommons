"""The titles of the NACE codes, in the languages of the EU.

NACE is the statistical classification of economic activities in the European
Union. A code says what an entity does -- ``64.19`` is other monetary
intermediation, which is what a bank does -- and registers such as the
OeNB's or the national business registers describe an entity by one. This
module turns a code into its title::

    >>> from fincommons import nace
    >>> nace.title("64.19")
    'Other monetary intermediation'
    >>> nace.title("64.19", language="de")
    'Kreditinstitute, ohne Spezialkreditinstitute'
    >>> nace.title("L", short=True)
    'Finance and insurance'

Two revisions are covered, :data:`REVISIONS`. NACE Rev. 2.1 applies from
2025 (ÖNACE 2025 in Austria, WZ 2025 in Germany) and NACE Rev. 2 before it.
The division numbers of the financial sector stayed the same between the two,
but the section letters did not: finance is section ``K`` in Rev. 2 and ``L``
in Rev. 2.1, where ``K`` is telecommunication and IT. Every function
therefore takes the revision, and Rev. 2.1 is the default.

**The official titles** are those of the Publications Office of the EU, which
publishes the classification on Eurostat's behalf in the official languages
of the EU (:data:`LANGUAGES`): all 24 for Rev. 2.1, and all but Irish for
Rev. 2 (:func:`languages`). They are shipped with the package in
``data/nace_codes.csv`` and ``data/nace_titles.csv.gz``, so a lookup needs no
network; :func:`fetch_nace` and :func:`write_shipped_tables` refresh the two
files when the classification is amended. A section title is written in
capitals, as the classification writes it.

**The short titles** are fincommons' own, not Eurostat's: the classification
has none, and a title such as "Telecommunication, computer programming,
consulting, computing infrastructure and other information service
activities" does not fit the axis of a chart. They are written for the
sections and divisions of Rev. 2.1, in English and German, in
``data/nace_short_titles.csv``. Where a code has no short title in the
language asked for -- a group, a class, a code of Rev. 2, another language --
the official title stands in for it, so a chart is always labelled.

**A code may be given in any of the usual forms**: as the classification
writes it (``64.19``), without the dots (``6419``), and with the letter of
its section in front, as Eurostat's statistics write it (``L6419``,
``L64.19``). A code is best kept as text: as a number, ``01.11`` loses its
leading zero and reads as the group ``11.1``.

The module needs neither Spark nor a data lake. Its tables are pandas data
frames; ``spark.createDataFrame(nace.titles())`` makes one of them a table to
join to.
"""

from __future__ import annotations

import gzip
import io
import logging
import os
import re
from functools import lru_cache
from importlib import resources

import pandas as pd
import requests

logger = logging.getLogger(__name__)

__all__ = [
    "LANGUAGES", "LEVELS", "REVISIONS", "SPARQL_ENDPOINT",
    "codes", "division_of", "fetch_nace", "label", "languages", "normalise_code",
    "section_of", "short_titles", "title", "titles", "write_shipped_tables",
]

#: The revisions of NACE the module knows, the current one first.
REVISIONS = ("2.1", "2")

#: The official languages of the EU, by their ISO 639-1 code: the languages
#: the Publications Office gives the titles in. Rev. 2 has no Irish titles;
#: :func:`languages` says which a revision has.
LANGUAGES = ("bg", "cs", "da", "de", "el", "en", "es", "et", "fi", "fr", "ga",
             "hr", "hu", "it", "lt", "lv", "mt", "nl", "pl", "pt", "ro", "sk",
             "sl", "sv")

#: The levels of the classification, from the broadest: a section is a
#: letter, a division two digits, a group three and a class four.
LEVELS = ("section", "division", "group", "class")

#: The SPARQL endpoint of the Publications Office of the EU, which publishes
#: the classifications of Eurostat.
SPARQL_ENDPOINT = "https://publications.europa.eu/webapi/rdf/sparql"

#: The concept scheme of each revision at the Publications Office.
SCHEMES = {
    "2.1": "http://data.europa.eu/ux2/nace2.1/nace2.1",
    "2": "http://data.europa.eu/ux2/nace2/nace2",
}

#: The files the tables are shipped in, in ``fincommons/data``.
CODES_FILE = "nace_codes.csv"
TITLES_FILE = "nace_titles.csv.gz"
SHORT_TITLES_FILE = "nace_short_titles.csv"

#: How long a request to the endpoint may take, in seconds.
TIMEOUT = 120

_CODE = re.compile(r"^(?:([A-Z])\s*)?(\d{2})(?:\.?(\d))?(\d)?$")


def _check_revision(revision):
    if revision not in REVISIONS:
        raise ValueError(f"NACE revision {revision!r} is not one of {REVISIONS}")


def _check_language(language, revision):
    if language not in LANGUAGES:
        raise ValueError(f"language {language!r} is not one of {LANGUAGES}")
    if language not in languages(revision):
        raise ValueError(f"NACE Rev. {revision} has no titles in {language!r}")


def _shipped(name):
    return resources.files(__package__).joinpath("data", name)


@lru_cache(maxsize=None)
def _codes():
    with _shipped(CODES_FILE).open(encoding="utf-8") as handle:
        return pd.read_csv(handle, dtype=str, keep_default_na=False, na_values=[""])


@lru_cache(maxsize=None)
def _titles():
    with _shipped(TITLES_FILE).open("rb") as handle:
        return pd.read_csv(io.BytesIO(gzip.decompress(handle.read())), dtype=str,
                           keep_default_na=False)


@lru_cache(maxsize=None)
def _short_titles():
    with _shipped(SHORT_TITLES_FILE).open(encoding="utf-8") as handle:
        return pd.read_csv(handle, dtype=str, keep_default_na=False)


def codes(revision="2.1"):
    """Every code of a revision, with where it stands in the classification.

    Columns: ``code`` (as the classification writes it, ``64.19``),
    ``level`` (:data:`LEVELS`), ``parent`` (the code one level up; empty for a
    section), ``section``, ``division`` and ``group`` (the code at that level
    the code belongs to, itself included; empty above it). In the order of the
    classification.
    """
    _check_revision(revision)
    table = _codes()
    return table[table["revision"] == revision].drop(columns="revision") \
        .reset_index(drop=True)


def titles(language="en", revision="2.1", short=False):
    """Every code of a revision with its title in ``language``.

    Columns: ``code``, ``level`` and ``title``. With ``short`` the title is
    the short one where fincommons has written one, and the official one
    where it has not; see the module's docstring.
    """
    _check_revision(revision)
    _check_language(language, revision)
    table = _titles()
    official = table[(table["revision"] == revision) & (table["language"] == language)]
    frame = codes(revision)[["code", "level"]].merge(
        official[["code", "title"]], on="code", how="left")
    if short:
        written = short_titles(language, revision)
        frame = frame.merge(written[["code", "short_title"]], on="code", how="left")
        frame["title"] = frame["short_title"].fillna(frame["title"])
        frame = frame.drop(columns="short_title")
    return frame


@lru_cache(maxsize=None)
def languages(revision="2.1"):
    """The languages of :data:`LANGUAGES` a revision has its titles in."""
    _check_revision(revision)
    table = _titles()
    present = set(table.loc[table["revision"] == revision, "language"])
    return tuple(language for language in LANGUAGES if language in present)


def short_titles(language="en", revision="2.1"):
    """The short titles fincommons has written for a revision and language.

    Columns: ``code``, ``level``, ``short_title``. Only the codes that have
    one: the sections and divisions of Rev. 2.1, in English and German. The
    table is empty for anything else.
    """
    _check_revision(revision)
    if language not in LANGUAGES:
        raise ValueError(f"language {language!r} is not one of {LANGUAGES}")
    table = _short_titles()
    chosen = table[(table["revision"] == revision) & (table["language"] == language)]
    return chosen[["code", "level", "short_title"]].reset_index(drop=True)


def normalise_code(code, revision="2.1"):
    """The code as the classification writes it, or ``None`` if it is none.

    Accepts the forms the module's docstring names: ``64.19``, ``6419``,
    ``L6419`` and ``L64.19`` give ``64.19``; ``64.1`` and ``641`` give the
    group ``64.1``; ``64`` the division; ``L`` or ``l`` the section. A
    section letter in front of a code must be the code's section in
    ``revision``: ``K6419`` is a code of Rev. 2, and of Rev. 2.1 it is
    ``None``.
    """
    _check_revision(revision)
    if code is None or (not isinstance(code, str) and pd.isna(code)):
        return None
    text = str(code).strip().upper()
    known = _known(revision)
    if len(text) == 1 and text.isalpha():
        return text if text in known else None
    match = _CODE.match(text)
    if not match:
        return None
    letter, division, group, klass = match.groups()
    if klass is not None and group is None:
        return None
    written = division + (f".{group}" if group else "") + (klass or "")
    if written not in known:
        return None
    if letter and known[written] != letter:
        return None
    return written


@lru_cache(maxsize=None)
def _known(revision):
    """Each code of ``revision``, to the section it belongs to."""
    table = codes(revision)
    return dict(zip(table["code"], table["section"]))


def _resolve(code, revision):
    written = normalise_code(code, revision)
    if written is None:
        raise ValueError(f"{code!r} is not a code of NACE Rev. {revision}")
    return written


def section_of(code, revision="2.1"):
    """The section letter of a code: ``section_of("64.19")`` is ``"L"``."""
    return _known(revision)[_resolve(code, revision)]


def division_of(code, revision="2.1"):
    """The division of a code: ``"64"`` for ``64.19``; ``None`` for a section."""
    written = _resolve(code, revision)
    return None if written.isalpha() else written[:2]


def title(code, language="en", revision="2.1", short=False):
    """The title of one code.

    Raises
    ------
    ValueError
        If ``code`` is not a code of ``revision``, or the language or the
        revision is not one the module knows.
    """
    written = _resolve(code, revision)
    table = titles(language, revision, short)
    return table.loc[table["code"] == written, "title"].iloc[0]


def label(values, language="en", revision="2.1", short=False, level=None):
    """The titles of a column of codes, as a series of the same length.

    ``values`` is anything pandas makes a series of. With ``level`` the title
    is that of the code's section or division (or group) instead of its own,
    which is how a chart groups classes: ``label(frame["nace"], level="section",
    short=True)``. A value that is not a code of ``revision``, and a code
    above ``level`` -- a section asked for its division -- give a missing
    title; the number of values that are not codes is logged as a warning.
    """
    if level is not None and level not in LEVELS:
        raise ValueError(f"level {level!r} is not one of {LEVELS}")
    series = pd.Series(values)
    written = series.map(lambda value: normalise_code(value, revision))
    unknown = int((written.isna() & series.notna()).sum())
    if unknown:
        logger.warning("%d values are not codes of NACE Rev. %s", unknown, revision)
    if level is not None:
        table = codes(revision).set_index("code")
        if level == "class":
            written = written.where(written.map(table["level"]) == "class")
        else:
            written = written.map(table[level])
    lookup = titles(language, revision, short).set_index("code")["title"]
    return written.map(lookup).rename(series.name)


# Refreshing the shipped tables
# ------------------------------------------------------------------------------

def _query(query, session):
    response = session.get(SPARQL_ENDPOINT, params={"query": query},
                           headers={"Accept": "text/csv"}, timeout=TIMEOUT)
    response.raise_for_status()
    return pd.read_csv(io.StringIO(response.content.decode("utf-8")), dtype=str,
                       keep_default_na=False)


def _level(code):
    if code.isalpha():
        return "section"
    digits = code.replace(".", "")
    return {2: "division", 3: "group", 4: "class"}[len(digits)]


def fetch_nace(revision="2.1", session=None):
    """The codes and titles of a revision, as the Publications Office has them.

    Returns two data frames in the shape of the shipped files (see
    :func:`write_shipped_tables`): the codes, with their level and their
    parent, section, division and group, and the official titles in every
    language of :data:`LANGUAGES` the revision has, one row per code and
    language. The title is the title without the code in front of it
    (``skos:altLabel``). A language the revision has no title in at all --
    Irish, for Rev. 2 -- is left out and logged.

    Raises
    ------
    ValueError
        If a code lacks a title in a language other codes have one in, or the
        hierarchy does not lead every code to a section.
    """
    _check_revision(revision)
    session = session or requests.Session()
    scheme = SCHEMES[revision]
    prefixes = "PREFIX skos: <http://www.w3.org/2004/02/skos/core#> "
    found = _query(
        prefixes + "SELECT ?concept ?code ?parent WHERE { "
        f"?concept skos:inScheme <{scheme}> ; skos:notation ?code . "
        f"OPTIONAL {{ ?concept skos:broader ?parent . ?parent skos:inScheme <{scheme}> }} }}",
        session)
    notation = dict(zip(found["concept"], found["code"]))
    table = pd.DataFrame({
        "revision": revision,
        "code": found["code"],
        "parent": found["parent"].map(notation).fillna(""),
    })
    table["level"] = table["code"].map(_level)
    parent = dict(zip(table["code"], table["parent"]))

    def ancestor(code, level):
        while code and _level(code) != level:
            if LEVELS.index(_level(code)) < LEVELS.index(level):
                return ""
            code = parent[code]
        return code

    for level in ("section", "division", "group"):
        table[level] = table["code"].map(lambda code, level=level: ancestor(code, level))
    if (table["section"] == "").any():
        raise ValueError(f"NACE Rev. {revision}: codes without a section, "
                         f"{sorted(table.loc[table['section'] == '', 'code'])[:5]}")
    table["_order"] = table["section"] + table["code"].str.replace(".", "", regex=False) \
        .where(table["level"] != "section", "")
    table = table.sort_values("_order").drop(columns="_order")[
        ["revision", "code", "level", "parent", "section", "division", "group"]] \
        .reset_index(drop=True)

    parts = []
    for language in LANGUAGES:
        labelled = _query(
            prefixes + "SELECT ?code ?title WHERE { "
            f"?concept skos:inScheme <{scheme}> ; skos:notation ?code ; skos:altLabel ?title . "
            f'FILTER(LANG(?title) = "{language}") }}',
            session)
        labelled = labelled.drop_duplicates("code")
        if labelled.empty:
            logger.info("NACE Rev. %s has no titles in %r", revision, language)
            continue
        missing = sorted(set(table["code"]) - set(labelled["code"]))
        if missing:
            raise ValueError(f"NACE Rev. {revision}: {len(missing)} codes without a "
                             f"title in {language!r}, e.g. {missing[:5]}")
        parts.append(labelled.assign(revision=revision, language=language))
    names = pd.concat(parts, ignore_index=True)
    names["title"] = names["title"].str.strip()
    order = {code: number for number, code in enumerate(table["code"])}
    names = names.assign(_order=names["code"].map(order)) \
        .sort_values(["language", "_order"])[["revision", "code", "language", "title"]] \
        .reset_index(drop=True)
    logger.info("NACE Rev. %s: %d codes, titles in %d languages",
                revision, len(table), names["language"].nunique())
    return table, names


def write_shipped_tables(folder, session=None):
    """Fetch every revision and write the shipped tables into ``folder``.

    This is how the files in ``fincommons/data`` are made: run it against
    that folder of a checkout when Eurostat amends the classification, and
    commit the result. The short titles are written by hand and left alone.
    """
    tables, names = zip(*(fetch_nace(revision, session) for revision in REVISIONS))
    pd.concat(tables).to_csv(os.path.join(folder, CODES_FILE), index=False)
    text = pd.concat(names).to_csv(index=False).encode("utf-8")
    with open(os.path.join(folder, TITLES_FILE), "wb") as handle:
        # mtime 0 keeps the file the same from one run to the next where the
        # titles are, so a refresh that changes nothing changes no file.
        handle.write(gzip.compress(text, compresslevel=9, mtime=0))
    for name in (CODES_FILE, TITLES_FILE):
        logger.info("wrote %s", os.path.join(folder, name))
