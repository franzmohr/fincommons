"""Tests of the history of the entity master data.

A history is fed by complete builds, each a full copy of one day, so the tests
are about the cases a build distinguishes for a key -- new, unchanged,
changed, gone, back again -- and about applying the last day a second time,
which a corrected proprietary list does. They run on small frames in memory;
the storage of the history is tested with the module in
``test_entitymasterdata.py``.
"""

from __future__ import annotations

from datetime import date

from pyspark.sql import functions as F

from fincommons.entitymasterdata import history

#: The columns of a build in these tests: the key, one column that states
#: something, and the reference date, which states nothing.
COLUMNS = "lei string, sector string, ref_date date"

KEYS = history.KEYS["public"]


def build(spark, rows, day):
    """One build of ``day`` from ``(lei, sector)`` pairs, dated by ``day``."""
    frame = spark.createDataFrame([(lei, sector, day) for lei, sector in rows], COLUMNS)
    return history.prepare_incoming(frame, KEYS, day)


def carried(spark, days):
    """A history begun from the first of ``days`` and carried through the rest.

    ``days`` is a list of ``(day, rows)``.
    """
    (first, rows), *rest = days
    table = history.initialise_history(build(spark, rows, first))
    for day, rows in rest:
        table = history.apply_build(table, build(spark, rows, day), KEYS, day)
    return table


def versions(table, lei):
    """The versions of one LEI, oldest first, as (sector, from, to, latest)."""
    return [(r.sector, r.valid_from, r.valid_to, r.latest_record)
            for r in table.where(F.col("lei") == lei).orderBy("valid_from").collect()]


D1, D2, D3 = date(2026, 1, 5), date(2026, 2, 2), date(2026, 3, 2)


def test_a_history_begins_with_every_row_of_its_first_build_in_force(spark):
    table = carried(spark, [(D1, [("LEI1", "CDTI"), ("LEI2", None)])])

    assert versions(table, "LEI1") == [("CDTI", D1, None, True)]
    assert versions(table, "LEI2") == [(None, D1, None, True)]


def test_a_key_that_states_the_same_begins_no_version(spark):
    table = carried(spark, [(D1, [("LEI1", "CDTI")]), (D2, [("LEI1", "CDTI")])])

    assert versions(table, "LEI1") == [("CDTI", D1, None, True)]


def test_a_change_closes_the_version_on_the_day_before_and_begins_one(spark):
    table = carried(spark, [(D1, [("LEI1", "CDTI")]), (D2, [("LEI1", "OFI")])])

    assert versions(table, "LEI1") == [
        ("CDTI", D1, date(2026, 2, 1), False),
        ("OFI", D2, None, True),
    ]


def test_a_value_becoming_empty_is_a_change(spark):
    """The digest is taken of the columns as JSON, which leaves out an empty
    one, so an empty value has to differ from any other all the same."""
    table = carried(spark, [(D1, [("LEI1", "CDTI")]), (D2, [("LEI1", None)])])

    assert [v[0] for v in versions(table, "LEI1")] == ["CDTI", None]


def test_a_newer_reference_date_alone_begins_no_version(spark):
    """Every copy of GLEIF carries a newer reference date, whether or not it
    changed anything about the entity."""
    first = history.prepare_incoming(
        spark.createDataFrame([("LEI1", "CDTI", D1)], COLUMNS), KEYS, D1)
    second = history.prepare_incoming(
        spark.createDataFrame([("LEI1", "CDTI", D2)], COLUMNS), KEYS, D2)
    table = history.apply_build(history.initialise_history(first), second, KEYS, D2)

    assert [(r.valid_from, r.ref_date) for r in table.collect()] == [(D1, D1)]


def test_a_key_no_longer_built_ends_and_stays_the_latest(spark):
    table = carried(spark, [(D1, [("LEI1", "CDTI"), ("LEI2", "OFI")]),
                            (D2, [("LEI2", "OFI")])])

    assert versions(table, "LEI1") == [("CDTI", D1, date(2026, 2, 1), True)]
    assert versions(table, "LEI2") == [("OFI", D1, None, True)]


def test_a_key_that_ended_and_comes_back_begins_a_new_version(spark):
    table = carried(spark, [(D1, [("LEI1", "CDTI")]), (D2, []), (D3, [("LEI1", "CDTI")])])

    assert versions(table, "LEI1") == [
        ("CDTI", D1, date(2026, 2, 1), False),
        ("CDTI", D3, None, True),
    ]
    assert history.records_as_of(table, date(2026, 2, 15)).count() == 0


def test_a_key_that_ended_stays_ended_while_it_is_not_built(spark):
    table = carried(spark, [(D1, [("LEI1", "CDTI")]), (D2, []), (D3, [])])

    assert versions(table, "LEI1") == [("CDTI", D1, date(2026, 2, 1), True)]


def test_what_held_on_a_day_is_one_version_per_key(spark):
    table = carried(spark, [(D1, [("LEI1", "CDTI"), ("LEI2", "OFI")]),
                            (D2, [("LEI1", "OFI"), ("LEI2", "OFI")])])

    def on(day):
        return sorted((r.lei, r.sector) for r in history.records_as_of(table, day).collect())

    assert on(date(2026, 1, 31)) == [("LEI1", "CDTI"), ("LEI2", "OFI")]
    assert on(D2) == [("LEI1", "OFI"), ("LEI2", "OFI")]
    assert on(date(2026, 1, 4)) == []


def test_undoing_the_last_day_restores_the_history_before_it(spark):
    before = carried(spark, [(D1, [("LEI1", "CDTI"), ("LEI2", "OFI"), ("LEI3", "IF")]),
                             (D2, [("LEI1", "CDTI"), ("LEI2", "MMF")])])
    after = history.apply_build(
        before, build(spark, [("LEI1", "CCP"), ("LEI3", "IF"), ("LEI4", "IF")], D3), KEYS, D3)

    undone = history.undo_day(after, KEYS, D3)

    def rows(table):
        return sorted(tuple(r) for r in table.select(
            "lei", "sector", "valid_from", "valid_to", "latest_record").collect())

    assert rows(undone) == rows(before)


def test_the_last_day_applied_again_replaces_what_it_did(spark):
    """A corrected build of the day leaves no trace of the first one."""
    table = carried(spark, [(D1, [("LEI1", "CDTI"), ("LEI2", "OFI")]),
                            (D2, [("LEI1", "OFI")])])
    again = history.apply_build(history.undo_day(table, KEYS, D2),
                                build(spark, [("LEI1", "CDTI"), ("LEI2", "OFI")], D2),
                                KEYS, D2)

    assert versions(again, "LEI1") == [("CDTI", D1, None, True)]
    assert versions(again, "LEI2") == [("OFI", D1, None, True)]


def test_an_entity_is_keyed_by_its_lei_or_else_its_internal_identifier(spark):
    frame = spark.createDataFrame(
        [("LEI1", "A1"), (None, "A2")], "lei string, internal_id_1 string")

    keys = [r[0] for r in frame.select(history.entity_key()).orderBy("lei").collect()]

    assert sorted(keys) == ["LEI1", "internal:A2"]
