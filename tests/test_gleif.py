"""The GLEIF history: which publications it reads, and what each does to it.

The records below are made up, and only in the columns the rules look at; a
full GLEIF record has some forty of the columns the history keeps. The rules
are the same for both levels, so most are shown on Level 1 and the ones only
Level 2 has -- a relationship deleted, a period found by its type -- on it.
"""

from __future__ import annotations

import io
import os
import zipfile
from datetime import date, datetime, timedelta

import pytest
import yaml

from fincommons.gleif import common, history, landing
from fincommons.gleif.landing import Publication, plan_publications


# Which publications are read
# --------------------------------------------------------------------------


def publication(when, deltas=True):
    full = {level: f"https://x/{when:%Y%m%d-%H%M}-{level}-full" for level in common.LEVELS}
    delta = ({level: f"https://x/{when:%Y%m%d-%H%M}-{level}-delta" for level in common.LEVELS}
             if deltas else {})
    return Publication(when, full, delta)


def test_a_day_whose_delta_is_missing_is_read_from_its_full_copy():
    """Skipped, the day's changes would be dated a day late."""
    publications = [publication(datetime(2026, 11, 1)),
                    publication(datetime(2026, 11, 2), deltas=False),
                    publication(datetime(2026, 11, 3))]

    plan = plan_publications(publications, date(2026, 11, 1), None, 1, None)

    assert [(p.label, kind) for p, kind in plan] == [
        ("20261101-0000", common.FULL), ("20261102-0000", common.FULL),
        ("20261103-0000", common.DELTA)]


def test_the_newest_publication_without_its_deltas_yet_is_waited_for():
    """Its deltas may not be attached yet; a full copy would cost half a
    gigabyte for nothing."""
    publications = [publication(datetime(2026, 11, 2)),
                    publication(datetime(2026, 11, 3), deltas=False)]

    assert plan_publications(publications, date(2026, 11, 1), "20261102-0000", 1, None) == []


def test_a_history_is_not_begun_from_a_publication_lacking_a_full_file():
    lacking = publication(datetime(2026, 11, 1), deltas=False)
    lacking = Publication(lacking.when, {"level_1": lacking.full["level_1"]}, {})
    publications = [lacking, publication(datetime(2026, 11, 2), deltas=False)]

    plan = plan_publications(publications, date(2026, 11, 1), None, 1, None)

    assert [(p.label, kind) for p, kind in plan] == [("20261102-0000", common.FULL)]


def test_a_sunday_lacking_a_full_file_is_read_from_its_delta():
    sunday = publication(datetime(2026, 11, 22))
    sunday = Publication(sunday.when, {"level_1": sunday.full["level_1"]}, sunday.delta)
    publications = [publication(datetime(2026, 11, 21)), sunday]

    plan = plan_publications(publications, date(2026, 11, 21))

    assert labels(plan) == [("20261121-0000", common.FULL), ("20261122-0000", common.DELTA)]


def test_two_days_whose_deltas_are_missing_are_each_read_from_their_full_copy():
    publications = [publication(datetime(2026, 11, 1)),
                    publication(datetime(2026, 11, 2), deltas=False),
                    publication(datetime(2026, 11, 3), deltas=False),
                    publication(datetime(2026, 11, 4))]

    plan = plan_publications(publications, date(2026, 11, 1), None, 1, None)

    assert [(p.label, kind) for p, kind in plan] == [
        ("20261101-0000", common.FULL), ("20261102-0000", common.FULL),
        ("20261103-0000", common.FULL), ("20261104-0000", common.DELTA)]


def test_a_run_resumed_on_a_bridged_day_bridges_the_next_one_too():
    publications = [publication(datetime(2026, 11, 3), deltas=False),
                    publication(datetime(2026, 11, 4), deltas=False),
                    publication(datetime(2026, 11, 5))]

    plan = plan_publications(publications, date(2026, 11, 1), "20261103-0000", 1, None)

    assert [(p.label, kind) for p, kind in plan] == [
        ("20261104-0000", common.FULL), ("20261105-0000", common.DELTA)]


def test_a_full_copy_is_taken_only_from_a_publication_offering_both_levels():
    """A publication whose full file of one level is missing would fail to
    download on every run, holding the history up for good."""
    lacking = publication(datetime(2026, 12, 1), deltas=False)
    lacking = Publication(lacking.when, {"level_1": lacking.full["level_1"]}, {})
    publications = [publication(datetime(2026, 11, 1), deltas=False), lacking,
                    publication(datetime(2026, 12, 2), deltas=False)]

    plan = plan_publications(publications, date(2026, 11, 1), None, 1, None)

    assert [(p.label, kind) for p, kind in plan] == [
        ("20261101-0000", common.FULL), ("20261202-0000", common.FULL)]


def daily(first, last, hours=(0, 8, 16), deltas=True):
    found = []
    day = first
    while day <= last:
        for hour in hours:
            found.append(publication(datetime.combine(day, datetime.min.time())
                                     + timedelta(hours=hour), deltas))
        day += timedelta(days=1)
    return found


def labels(plan):
    return [(p.label, kind) for p, kind in plan]


def test_a_history_is_begun_from_the_first_full_copy_on_its_start_date():
    publications = daily(date(2026, 11, 1), date(2026, 11, 3))

    plan = plan_publications(publications, date(2026, 11, 2))

    assert labels(plan)[0] == ("20261102-0000", common.FULL)


def test_it_is_carried_forward_by_the_delta_of_each_day_at_its_hour():
    publications = daily(date(2026, 11, 1), date(2026, 11, 4))

    plan = plan_publications(publications, date(2026, 11, 1), full_weekday=None)

    assert labels(plan) == [
        ("20261101-0000", common.FULL),
        ("20261102-0000", common.DELTA),
        ("20261103-0000", common.DELTA),
        ("20261104-0000", common.DELTA),
    ]


def test_before_the_deltas_begin_it_steps_a_month_at_a_time():
    """Delta files are kept for some two months; before that, full copies."""
    old = daily(date(2026, 1, 1), date(2026, 3, 31), hours=(0,), deltas=False)
    recent = daily(date(2026, 4, 1), date(2026, 4, 3), hours=(0,))

    plan = plan_publications(old + recent, date(2026, 1, 15), full_weekday=None)

    assert labels(plan) == [
        ("20260115-0000", common.FULL),
        ("20260215-0000", common.FULL),
        ("20260315-0000", common.FULL),
        ("20260401-0000", common.FULL),
        ("20260402-0000", common.DELTA),
        ("20260403-0000", common.DELTA),
    ]


def test_a_missing_day_is_bridged_by_a_full_copy():
    publications = [p for p in daily(date(2026, 11, 1), date(2026, 11, 5), hours=(0,))
                    if p.day != date(2026, 11, 3)]

    plan = plan_publications(publications, date(2026, 11, 1), full_weekday=None)

    assert labels(plan) == [
        ("20261101-0000", common.FULL),
        ("20261102-0000", common.DELTA),
        ("20261104-0000", common.FULL),
        ("20261105-0000", common.DELTA),
    ]


def test_a_full_copy_is_read_once_a_week_instead_of_the_delta():
    """The deltas miss some deletions; Sunday's full copy closes them."""
    publications = daily(date(2026, 11, 20), date(2026, 11, 24), hours=(0,))

    plan = plan_publications(publications, date(2026, 11, 20))

    assert labels(plan) == [
        ("20261120-0000", common.FULL),
        ("20261121-0000", common.DELTA),
        ("20261122-0000", common.FULL),
        ("20261123-0000", common.DELTA),
        ("20261124-0000", common.DELTA),
    ]


def test_a_history_is_carried_on_from_where_it_stands():
    publications = daily(date(2026, 11, 1), date(2026, 11, 3))

    plan = plan_publications(publications, date(2026, 1, 1), applied="20261102-0000",
                             full_weekday=None)

    assert labels(plan) == [("20261103-0000", common.DELTA)]


def test_it_waits_for_the_publication_of_its_hour():
    """Today's 08:00 and 16:00 are out, tomorrow's 00:00 is not: nothing to do."""
    publications = daily(date(2026, 11, 2), date(2026, 11, 2))

    plan = plan_publications(publications, date(2026, 1, 1), applied="20261102-0000")

    assert plan == []


def test_the_files_are_named_as_gleif_names_them():
    p = publication(datetime(2026, 11, 26, 16))
    name = landing.landing_name(p, "level_2", common.DELTA)

    assert name == "20261126-1600-gleif-goldencopy-rr-last-day.csv.zip"
    assert landing.parse_landing_name(name) == ("20261126-1600", "level_2", common.DELTA)


def test_the_api_list_is_read_back_to_the_day_asked_for():
    def entry(when, deltas=True):
        files = {"full_file": {"csv": {"url": "u"}}}
        if deltas:
            files["delta_files"] = {"LastDay": {"csv": {"url": "d"}}}
        return {"publish_date": when, "lei2": files, "rr": files}

    pages = {
        1: [entry("2026-11-03 00:00:00"), entry("2026-11-02 16:00:00")],
        2: [entry("2026-11-02 08:00:00"), entry("2026-11-01 16:00:00", False)],
        3: [entry("2026-11-01 08:00:00")],
    }

    class Response:
        def __init__(self, page):
            self.page = page

        def raise_for_status(self):
            pass

        def json(self):
            return {"data": pages[self.page],
                    "meta": {"pagination": {"total_pages": 3}}}

    class Session:
        asked = []

        def get(self, url, timeout, params):
            self.asked.append(params["page"])
            return Response(params["page"])

    session = Session()
    found = landing.list_publications(date(2026, 11, 2), session=session)

    assert [p.label for p in found] == ["20261102-0800", "20261102-1600", "20261103-0000"]
    assert session.asked == [1, 2]


# What a publication does to the history
# --------------------------------------------------------------------------

LEVEL_1 = {"LEI": "lei", "Entity.LegalName": "legal_name",
           "Entity.LegalAddress.Country": "legal_address_country",
           "Registration.LastUpdateDate": "last_update_date"}


def records(spark, rows):
    """Level 1 records in the Silver names, from (lei, name, country, update)."""
    return spark.createDataFrame(
        rows, "lei string, legal_name string, legal_address_country string, "
              "last_update_date string")


def prepared(spark, rows, label):
    published = datetime.strptime(label, "%Y%m%d-%H%M").date()
    return history.prepare_incoming(records(spark, rows), "level_1", label, published)


def applied(spark, steps):
    """The history after a list of (label, full, rows)."""
    label, _, rows = steps[0]
    current = history.initialise_history(prepared(spark, rows, label))
    for label, full, rows in steps[1:]:
        incoming = prepared(spark, rows, label)
        changes = history.plan_changes(history.latest_records(current), incoming,
                                       "level_1", full)
        current = history.apply_changes(current, changes, "level_1").cache()
    return current


def versions(frame, key="lei"):
    return sorted(
        (row[key], row["legal_name"], str(row["valid_from"]),
         str(row["valid_to"]) if row["valid_to"] else None, row["latest_record"])
        for row in frame.collect())


START = ("20261101-0000", True, [
    ("A", "Alpha AG", "AT", "2025-03-01T10:00:00Z"),
    ("B", "Beta SE", "DE", "2026-10-20T10:00:00Z"),
])


def test_a_full_copy_begins_every_record_on_its_last_update(spark):
    assert versions(applied(spark, [START])) == [
        ("A", "Alpha AG", "2025-03-01", None, True),
        ("B", "Beta SE", "2026-10-20", None, True),
    ]


def test_a_change_opens_a_version_on_the_day_of_its_update(spark):
    result = applied(spark, [START, ("20261103-0000", False, [
        ("A", "Alpha Holding AG", "AT", "2026-11-02T09:00:00Z")])])

    assert versions(result) == [
        ("A", "Alpha AG", "2025-03-01", "2026-11-01", False),
        ("A", "Alpha Holding AG", "2026-11-02", None, True),
        ("B", "Beta SE", "2026-10-20", None, True),
    ]


def test_a_record_read_again_unchanged_opens_nothing(spark):
    result = applied(spark, [START, ("20261103-0000", False, [
        ("A", "Alpha AG", "AT", "2026-11-02T09:00:00Z")])])

    assert len(versions(result)) == 2


def test_a_change_without_a_new_update_day_begins_on_the_publication(spark):
    """GLEIF changed the record without the issuer touching it."""
    result = applied(spark, [START, ("20261103-0000", False, [
        ("B", "Beta SE", "FR", "2026-10-20T10:00:00Z")])])

    assert ("B", "Beta SE", "2026-11-03", None, True) in versions(result)
    assert ("B", "Beta SE", "2026-10-20", "2026-11-02", False) in versions(result)


def test_two_states_of_one_day_leave_the_last(spark):
    result = applied(spark, [
        START,
        ("20261103-0000", False, [("A", "Alpha 1", "AT", "2026-11-02T09:00:00Z")]),
        ("20261103-0800", False, [("A", "Alpha 2", "AT", "2026-11-02T12:00:00Z")]),
    ])

    assert [v for v in versions(result) if v[0] == "A"] == [
        ("A", "Alpha 2", "2026-11-02", None, True),
        ("A", "Alpha AG", "2025-03-01", "2026-11-01", False),
    ]


def test_a_record_a_full_copy_no_longer_lists_is_closed(spark):
    result = applied(spark, [START, ("20261201-0000", True, [
        ("A", "Alpha AG", "AT", "2025-03-01T10:00:00Z")])])

    assert ("B", "Beta SE", "2026-10-20", "2026-11-30", True) in versions(result)


def test_a_new_record_is_inserted(spark):
    result = applied(spark, [START, ("20261103-0000", False, [
        ("C", "Gamma NV", "NL", "2026-11-02T09:00:00Z")])])

    assert ("C", "Gamma NV", "2026-11-02", None, True) in versions(result)


def test_the_records_of_a_day_are_the_versions_holding_on_it(spark):
    result = applied(spark, [START, ("20261103-0000", False, [
        ("A", "Alpha Holding AG", "AT", "2026-11-02T09:00:00Z")])])

    def names(day):
        return sorted(r["legal_name"] for r in history.records_as_of(result, day).collect())

    assert names("2026-11-01") == ["Alpha AG", "Beta SE"]
    assert names("2026-11-02") == ["Alpha Holding AG", "Beta SE"]
    assert names("2025-01-01") == []


# Level 2: relationships, and their deletion
# --------------------------------------------------------------------------


def relationship_bronze(spark, rows):
    """Level 2 rows as the Bronze layer holds them, from
    (start, end, status, period 1 type, period 1 start, period 2 type,
    period 2 start, update, deleted)."""
    columns = common.LEVEL_2_SOURCE_COLUMNS
    frames = []
    for start, end, status, t1, s1, t2, s2, update, deleted in rows:
        row = dict.fromkeys(columns)
        row.update({
            "Relationship.StartNode.NodeID": start,
            "Relationship.EndNode.NodeID": end,
            "Relationship.RelationshipType": "IS_ULTIMATELY_CONSOLIDATED_BY",
            "Relationship.RelationshipStatus": status,
            "Relationship.Period.1.periodType": t1,
            "Relationship.Period.1.startDate": s1,
            "Relationship.Period.2.periodType": t2,
            "Relationship.Period.2.startDate": s2,
            "Registration.LastUpdateDate": update,
            "DeletedAt": deleted,
        })
        frames.append(tuple(row[c] for c in columns))
    return spark.createDataFrame(frames, ", ".join(f"`{c}` string" for c in columns))


def test_the_period_of_a_relationship_is_found_by_its_type(spark):
    bronze = relationship_bronze(spark, [
        ("A", "P", "ACTIVE", "ACCOUNTING_PERIOD", "2025-01-01",
         "RELATIONSHIP_PERIOD", "2019-06-01", "2026-10-01T00:00:00Z", None)])

    row = history.level_2_from_bronze(bronze, common.RELATIONSHIP_GROUPS).collect()[0]

    assert row["relationship_start"] == "2019-06-01"
    assert row["accounting_period_start"] == "2025-01-01"


def test_a_relationship_deleted_by_a_delta_is_closed_the_day_before(spark):
    def incoming(rows, label):
        published = datetime.strptime(label, "%Y%m%d-%H%M").date()
        return history.prepare_incoming(
            history.level_2_from_bronze(relationship_bronze(spark, rows),
                                        common.RELATIONSHIP_GROUPS),
            "level_2", label, published)

    start = history.initialise_history(incoming([
        ("A", "P", "ACTIVE", "RELATIONSHIP_PERIOD", "2019-06-01", None, None,
         "2026-10-01T00:00:00Z", None)], "20261101-0000"))
    delta = incoming([
        ("A", "P", "ACTIVE", "RELATIONSHIP_PERIOD", "2019-06-01", None, None,
         "2026-11-02T00:00:00Z", "2026-11-02T08:00:00Z")], "20261103-0000")
    changes = history.plan_changes(history.latest_records(start), delta,
                                   "level_2", full=False)
    result = history.apply_changes(start, changes, "level_2").collect()

    assert len(result) == 1
    assert str(result[0]["valid_to"]) == "2026-11-01"
    assert result[0]["latest_record"] is True


# The storage: a Delta table carried forward by tagged merges
# --------------------------------------------------------------------------


@pytest.fixture
def lake(tmp_path):
    base = tmp_path / "lake"
    config = tmp_path / "paths.yaml"
    config.write_text(yaml.safe_dump({"gleif": {
        layer: str(base / layer) for layer in ("landing", "bronze", "silver")}}))
    return str(config)


def level_1_bronze(spark, lake, label, kind, rows):
    """A Bronze table of Level 1 from (lei, name, country, update)."""
    columns = common.SOURCE_COLUMNS["level_1"]
    frame = []
    for lei, name, country, update in rows:
        row = dict.fromkeys(columns)
        row.update({"LEI": lei, "Entity.LegalName": name,
                    "Entity.LegalAddress.Country": country,
                    "Registration.LastUpdateDate": update})
        frame.append(tuple(row[c] for c in columns))
    path = os.path.join(common.path_bronze(lake, "level_1"), f"{label}-{kind}.parquet")
    (spark.createDataFrame(frame, ", ".join(f"`{c}` string" for c in columns))
     .write.parquet(path))
    return path


def test_the_merge_applies_what_the_rules_say(spark, lake):
    from fincommons.gleif import silver

    steps = [
        ("20261101-0000", common.FULL, START[2]),
        ("20261103-0000", common.DELTA, [
            ("A", "Alpha Holding AG", "AT", "2026-11-02T09:00:00Z"),
            ("C", "Gamma NV", "NL", "2026-11-02T09:00:00Z")]),
        ("20261201-0000", common.FULL, [
            ("A", "Alpha Holding AG", "AT", "2026-11-02T09:00:00Z"),
            ("C", "Gamma NV", "NL", "2026-11-02T09:00:00Z")]),
    ]
    for label, kind, rows in steps:
        path = level_1_bronze(spark, lake, label, kind, rows)
        silver.apply_publication(spark, lake, "level_1", label, kind, path)

    stored = common.connect_to_gleif(spark, lake, "level_1")
    assert versions(stored) == [
        ("A", "Alpha AG", "2025-03-01", "2026-11-01", False),
        ("A", "Alpha Holding AG", "2026-11-02", None, True),
        ("B", "Beta SE", "2026-10-20", "2026-11-30", True),
        ("C", "Gamma NV", "2026-11-02", None, True),
    ]
    assert silver.applied_publication(spark, lake, "level_1") == "20261201-0000"


#: The publications of test_the_merge_applies_what_the_rules_say, and what
#: they leave.
MERGED = [
    ("20261101-0000", common.FULL, START[2]),
    ("20261103-0000", common.DELTA, [
        ("A", "Alpha Holding AG", "AT", "2026-11-02T09:00:00Z"),
        ("C", "Gamma NV", "NL", "2026-11-02T09:00:00Z")]),
    ("20261201-0000", common.FULL, [
        ("A", "Alpha Holding AG", "AT", "2026-11-02T09:00:00Z"),
        ("C", "Gamma NV", "NL", "2026-11-02T09:00:00Z")]),
]
MERGED_VERSIONS = [
    ("A", "Alpha AG", "2025-03-01", "2026-11-01", False),
    ("A", "Alpha Holding AG", "2026-11-02", None, True),
    ("B", "Beta SE", "2026-10-20", "2026-11-30", True),
    ("C", "Gamma NV", "2026-11-02", None, True),
]


def commits(spark, lake, level="level_1"):
    """The commits of a level, oldest first: operation, tag, rows written."""
    from fincommons.gleif import silver

    rows = (silver.delta_table(spark, common.ref_silver(lake, level)).history()
            .select("version", "operation", "userMetadata", "operationMetrics")
            .collect())
    return [(r["operation"], r["userMetadata"],
             (r["operationMetrics"] or {}).get("numOutputRows"))
            for r in sorted(rows, key=lambda r: r["version"])]


def test_a_merge_is_tagged_in_a_commit_of_its_own(spark, lake):
    """Databricks serverless compute does not let a session set the setting a
    merge takes its tag from, so the tag follows the merge as an append of no
    rows, which a write can label everywhere."""
    from fincommons.gleif import silver

    for label, kind, rows in MERGED[:2]:
        path = level_1_bronze(spark, lake, label, kind, rows)
        silver.apply_publication(spark, lake, "level_1", label, kind, path)

    logged = commits(spark, lake)
    assert [(operation, tag) for operation, tag, _ in logged] == [
        ("WRITE", "gleif-silver-level_1:20261101-0000:full"),
        ("MERGE", None),
        ("WRITE", "gleif-silver-level_1:20261103-0000:delta"),
    ]
    assert logged[-1][2] == "0"


def test_a_publication_applied_twice_changes_nothing(spark, lake):
    """What resuming a run that died between a merge and its tag rests on:
    the run applies the publication again."""
    from fincommons.gleif import silver

    for label, kind, rows in MERGED:
        path = level_1_bronze(spark, lake, label, kind, rows)
        silver.apply_publication(spark, lake, "level_1", label, kind, path)
        before = versions(common.connect_to_gleif(spark, lake, "level_1"))
        counts = silver.apply_publication(spark, lake, "level_1", label, kind, path)
        assert counts == {"inserted": 0, "changed": 0}
        assert versions(common.connect_to_gleif(spark, lake, "level_1")) == before

    assert versions(common.connect_to_gleif(spark, lake, "level_1")) == MERGED_VERSIONS


def test_a_run_that_died_between_merge_and_tag_is_resumed(monkeypatch, spark, lake):
    """The merge went through but its tag did not, so the history stands at
    the publication before it, and applying the publication again leaves the
    history as one application would."""
    from fincommons.gleif import silver

    for label, kind, rows in MERGED[:1]:
        path = level_1_bronze(spark, lake, label, kind, rows)
        silver.apply_publication(spark, lake, "level_1", label, kind, path)

    label, kind, rows = MERGED[1]
    path = level_1_bronze(spark, lake, label, kind, rows)
    def died(*args, **kwargs):
        raise RuntimeError("the run died here")

    with monkeypatch.context() as patched:
        patched.setattr(silver, "label_commit", died)
        with pytest.raises(RuntimeError, match="died"):
            silver.apply_publication(spark, lake, "level_1", label, kind, path)
    assert silver.applied_publication(spark, lake, "level_1") == MERGED[0][0]

    silver.apply_publication(spark, lake, "level_1", label, kind, path)
    label, kind, rows = MERGED[2]
    path = level_1_bronze(spark, lake, label, kind, rows)
    silver.apply_publication(spark, lake, "level_1", label, kind, path)

    assert versions(common.connect_to_gleif(spark, lake, "level_1")) == MERGED_VERSIONS
    assert silver.applied_publication(spark, lake, "level_1") == "20261201-0000"


def test_an_empty_full_copy_is_refused_rather_than_closing_every_record(spark, lake):
    from fincommons.gleif import silver

    for label, kind, rows in MERGED[:2]:
        path = level_1_bronze(spark, lake, label, kind, rows)
        silver.apply_publication(spark, lake, "level_1", label, kind, path)
    before = versions(common.connect_to_gleif(spark, lake, "level_1"))
    path = level_1_bronze(spark, lake, "20261201-0000", common.FULL, [])

    with pytest.raises(ValueError, match="holds no records"):
        silver.apply_publication(spark, lake, "level_1", "20261201-0000",
                                 common.FULL, path)
    assert versions(common.connect_to_gleif(spark, lake, "level_1")) == before
    assert silver.applied_publication(spark, lake, "level_1") == MERGED[1][0]


def level_2_bronze(spark, lake, label, kind, rows):
    """A Bronze table of Level 2 from (start, end, type, update)."""
    columns = common.SOURCE_COLUMNS["level_2"]
    frame = []
    for start, end, kind_of, update in rows:
        row = dict.fromkeys(columns)
        row.update({"Relationship.StartNode.NodeID": start,
                    "Relationship.EndNode.NodeID": end,
                    "Relationship.RelationshipType": kind_of,
                    "Relationship.RelationshipStatus": "ACTIVE",
                    "Registration.LastUpdateDate": update})
        frame.append(tuple(row[c] for c in columns))
    path = os.path.join(common.path_bronze(lake, "level_2"), f"{label}-{kind}.parquet")
    (spark.createDataFrame(frame, ", ".join(f"`{c}` string" for c in columns))
     .write.parquet(path))
    return path


def test_an_empty_full_copy_of_one_level_leaves_both_where_they_stood(
        monkeypatch, spark, lake):
    """Both levels are checked before either is applied: Level 1 merged and
    Level 2 refused would leave the history split between two publications."""
    from datetime import datetime as moment

    from fincommons.gleif import silver

    begun, label = "20261101-0000", "20261108-0000"
    silver.apply_publication(spark, lake, "level_1", begun, common.FULL,
                             level_1_bronze(spark, lake, begun, common.FULL, START[2]))
    silver.apply_publication(spark, lake, "level_2", begun, common.FULL, level_2_bronze(
        spark, lake, begun, common.FULL, [("A", "B", "IS_DIRECTLY_CONSOLIDATED_BY",
                                           "2026-10-01T00:00:00Z")]))
    paths = {"level_1": level_1_bronze(spark, lake, label, common.FULL, START[2]),
             "level_2": level_2_bronze(spark, lake, label, common.FULL, [])}
    publication = landing.Publication(moment(2026, 11, 8), {}, {})
    monkeypatch.setattr(silver, "list_publications", lambda since, session=None: [publication])
    monkeypatch.setattr(silver, "plan_publications", lambda *args: [(publication, common.FULL)])
    monkeypatch.setattr(silver, "download_publication", lambda *args, **kwargs: paths)
    monkeypatch.setattr(silver, "import_file", lambda spark, config_path, path: path)

    with pytest.raises(ValueError, match="level_2 holds no records"):
        silver.update_gleif(spark, lake, start_date="2026-11-01")

    assert silver.applied_publication(spark, lake, "level_1") == begun
    assert silver.applied_publication(spark, lake, "level_2") == begun


def test_levels_without_tags_carry_on_from_the_later_of_them(monkeypatch, spark, lake):
    """With the log cleaned up past the tags, a level whose last publication
    only closed versions reads earlier than the other; that is no split, and
    the other level is not taken back to it, since applying a full copy again
    onto a history that has gone past it would close and reopen what came
    after."""
    from fincommons.gleif import silver

    monkeypatch.setattr(silver, "commit_tag", lambda *args: "untagged")
    for label, kind, rows in MERGED:
        silver.apply_publication(spark, lake, "level_1", label, kind,
                                 level_1_bronze(spark, lake, label, kind, rows))
    silver.apply_publication(spark, lake, "level_2", MERGED[0][0], common.FULL, level_2_bronze(
        spark, lake, MERGED[0][0], common.FULL,
        [("A", "B", "IS_DIRECTLY_CONSOLIDATED_BY", "2026-10-01T00:00:00Z")]))

    assert silver.standing_publication(spark, lake) == MERGED[1][0]


def test_without_tags_a_level_that_has_not_begun_is_refused(monkeypatch, spark, lake):
    """Carried on from the other level, the next delta would be applied to it
    and then refused for the level without a history, which needs a full
    copy: the levels would part."""
    from fincommons.gleif import silver

    monkeypatch.setattr(silver, "commit_tag", lambda *args: "untagged")
    label, kind, rows = MERGED[0]
    silver.apply_publication(spark, lake, "level_1", label, kind,
                             level_1_bronze(spark, lake, label, kind, rows))

    with pytest.raises(RuntimeError, match="level_2 has not begun"):
        silver.standing_publication(spark, lake)


def test_the_last_publication_is_found_however_many_commits_follow_it(spark, lake):
    """A vacuum writes two commits and a run that applies nothing still
    vacuums, so a week without a publication buries the last tag under more
    commits than a window of the latest ones would search; begun again from
    start_date, the history would be rewritten from it."""
    from fincommons.addressing import label_commit
    from fincommons.gleif import silver

    for label, kind, rows in MERGED:
        path = level_1_bronze(spark, lake, label, kind, rows)
        silver.apply_publication(spark, lake, "level_1", label, kind, path)
    ref = common.ref_silver(lake, "level_1")
    for upkeep in range(30):
        label_commit(spark, ref, f"upkeep-{upkeep}")

    assert silver.applied_publication(spark, lake, "level_1") == MERGED[-1][0]


def test_a_history_whose_tags_are_gone_stands_at_its_newest_publication(
        monkeypatch, spark, lake):
    """Delta cleans its log up after a month; with no tag left, the newest
    publication a version was written by is where the history stands. That
    can be before the last one applied -- the last full copy here only
    closed a version, which keeps the publication that wrote it -- and what
    follows it is applied again, which changes nothing."""
    from fincommons.gleif import silver

    monkeypatch.setattr(silver, "commit_tag", lambda *args: "untagged")
    paths = []
    for label, kind, rows in MERGED:
        paths.append(level_1_bronze(spark, lake, label, kind, rows))
        silver.apply_publication(spark, lake, "level_1", label, kind, paths[-1])

    assert silver.applied_publication(spark, lake, "level_1") == MERGED[1][0]
    label, kind, _ = MERGED[2]
    silver.apply_publication(spark, lake, "level_1", label, kind, paths[2])
    assert versions(common.connect_to_gleif(spark, lake, "level_1")) == MERGED_VERSIONS


def parquet_files(lake, level="level_1"):
    path = common.ref_silver(lake, level).path
    return sorted(n for n in os.listdir(path) if n.endswith(".parquet"))


def test_a_vacuum_keeps_the_history_and_drops_the_files_it_replaced(spark, lake):
    """Every merge rewrites the files of the versions it closes; the history
    is read from the validity of its versions, so the current one is enough."""
    from fincommons.gleif import silver

    for label, kind, rows in MERGED:
        path = level_1_bronze(spark, lake, label, kind, rows)
        silver.apply_publication(spark, lake, "level_1", label, kind, path)
    before = parquet_files(lake)
    latest = sorted(silver.latest_entities(spark, lake).collect())

    assert silver.vacuum_gleif(spark, lake, retention_hours=0) == ["level_1"]

    assert len(parquet_files(lake)) < len(before)
    assert sorted(silver.latest_entities(spark, lake).collect()) == latest
    assert silver.applied_publication(spark, lake, "level_1") == MERGED[-1][0]


def test_the_default_vacuum_keeps_a_week_of_files(spark, lake):
    from fincommons.gleif import silver

    for label, kind, rows in MERGED:
        path = level_1_bronze(spark, lake, label, kind, rows)
        silver.apply_publication(spark, lake, "level_1", label, kind, path)
    before = parquet_files(lake)

    silver.vacuum_gleif(spark, lake)

    assert parquet_files(lake) == before


def test_a_history_not_yet_begun_is_not_vacuumed(spark, lake):
    from fincommons.gleif import silver

    assert silver.vacuum_gleif(spark, lake, retention_hours=0) == []


def test_a_history_cannot_begin_with_a_delta(spark, lake):
    from fincommons.gleif import silver

    path = level_1_bronze(spark, lake, "20261103-0000", common.DELTA, START[2])
    with pytest.raises(ValueError, match="full copy"):
        silver.apply_publication(spark, lake, "level_1", "20261103-0000",
                                 common.DELTA, path)


def test_a_downloaded_file_is_imported_with_every_column_it_keeps(spark, lake):
    from fincommons.gleif import bronze

    rest = [c for c in common.SOURCE_COLUMNS["level_1"]
            if c not in ("LEI", "Entity.LegalName", "Entity.LegalAddress.Country")]
    header = ["LEI", "Entity.LegalName", "Entity.LegalAddress.Country", "Unwanted", *rest]
    empty = "," * len(rest)
    text = (",".join(f'"{c}"' for c in header)
            + f'\nA,"Alpha, ""the"" AG",AT,x{empty}\nB,,NA,y{empty}\n')
    folder = common.path_landing(lake, "level_1")
    os.makedirs(folder)
    path = os.path.join(folder, "20261101-0000-gleif-goldencopy-lei2-golden-copy.csv.zip")
    with zipfile.ZipFile(path, "w") as archive:
        archive.writestr("x.csv", text)

    target = bronze.import_file(spark, lake, path)
    rows = {r["LEI"]: r for r in spark.read.parquet(target).collect()}

    assert set(spark.read.parquet(target).columns) == set(common.SOURCE_COLUMNS["level_1"])
    assert rows["A"]["Entity.LegalName"] == 'Alpha, "the" AG'
    assert rows["B"]["Entity.LegalName"] is None
    # Namibia is a country and not a missing value.
    assert rows["B"]["Entity.LegalAddress.Country"] == "NA"
    assert bronze.bronze_files(lake, "level_1") == [("20261101-0000", "full", target)]


def gleif_zip(lake, level, name, header, values=None):
    """A GLEIF file in the landing zone with ``header``, and one row of
    ``values`` by column name, empty where left out."""
    folder = common.path_landing(lake, level)
    os.makedirs(folder, exist_ok=True)
    path = os.path.join(folder, name)
    values = values or {}
    with zipfile.ZipFile(path, "w") as archive:
        archive.writestr("x.csv", ",".join(f'"{c}"' for c in header) + "\n"
                         + ",".join(values.get(c, "") for c in header) + "\n")
    return path


def test_a_file_missing_a_column_the_one_before_delivered_is_refused(spark, lake):
    """A header GLEIF renamed would otherwise empty that column in every
    record and open a new version of each."""
    from fincommons.gleif import bronze

    full = common.SOURCE_COLUMNS["level_1"]
    bronze.import_file(spark, lake, gleif_zip(
        lake, "level_1", "20261101-0000-gleif-goldencopy-lei2-golden-copy.csv.zip", full,
        {"LEI": "A", "Entity.LegalName": "Alpha AG"}))
    header = [c for c in full if c != "Entity.LegalName"]
    path = gleif_zip(lake, "level_1",
                     "20261108-0000-gleif-goldencopy-lei2-golden-copy.csv.zip", header)

    with pytest.raises(ValueError, match="Entity.LegalName"):
        bronze.import_file(spark, lake, path)
    assert [f[0] for f in bronze.bronze_files(lake, "level_1")] == ["20261101-0000"]


def test_a_delta_missing_a_column_is_set_against_the_last_full_copy(spark, lake):
    """A delta of a few records can leave a sparse column empty; the delta
    after it lacking that column has still lost a column GLEIF publishes."""
    from fincommons.gleif import bronze

    full = common.SOURCE_COLUMNS["level_1"]
    bronze.import_file(spark, lake, gleif_zip(
        lake, "level_1", "20261101-0000-gleif-goldencopy-lei2-golden-copy.csv.zip", full,
        {"LEI": "A", "Entity.LegalName": "Alpha AG"}))
    bronze.import_file(spark, lake, gleif_zip(
        lake, "level_1", "20261102-0000-gleif-goldencopy-lei2-last-day.csv.zip", full,
        {"LEI": "B"}))
    header = [c for c in full if c != "Entity.LegalName"]
    path = gleif_zip(lake, "level_1",
                     "20261103-0000-gleif-goldencopy-lei2-last-day.csv.zip", header)

    with pytest.raises(ValueError, match="Entity.LegalName"):
        bronze.import_file(spark, lake, path)


def test_a_full_copy_of_level_2_may_lack_the_deletions(spark, lake):
    """The deletions are only reported by a delta: a full copy lacks them
    even after a delta that delivered some, and a delta lacking them after
    one that did is refused."""
    from fincommons.gleif import bronze

    full = common.SOURCE_COLUMNS["level_2"]
    without = [c for c in full if c != "DeletedAt"]
    bronze.import_file(spark, lake, gleif_zip(
        lake, "level_2", "20261101-0000-gleif-goldencopy-rr-last-day.csv.zip", full,
        {"Relationship.StartNode.NodeID": "A", "DeletedAt": "2026-10-31T10:00:00Z"}))
    copy = bronze.import_file(spark, lake, gleif_zip(
        lake, "level_2", "20261102-0000-gleif-goldencopy-rr-golden-copy.csv.zip", without))

    assert "DeletedAt" in spark.read.parquet(copy).columns
    with pytest.raises(ValueError, match="DeletedAt"):
        bronze.import_file(spark, lake, gleif_zip(
            lake, "level_2", "20261103-0000-gleif-goldencopy-rr-last-day.csv.zip", without))


def test_a_column_not_yet_published_is_left_empty_and_one_dropped_is_refused(
        spark, lake):
    """A history begun in 2018 reads copies from before GLEIF added some of
    its columns; a column the copy before delivered and this one lacks has
    been renamed or dropped."""
    from fincommons.gleif import bronze

    old = [c for c in common.SOURCE_COLUMNS["level_1"] if c != "ConformityFlag"]
    first = gleif_zip(lake, "level_1",
                      "20180601-0000-gleif-goldencopy-lei2-golden-copy.csv.zip", old)
    assert "ConformityFlag" in spark.read.parquet(bronze.import_file(spark, lake, first)).columns

    # The next copy carries the column, with a value.
    bronze.import_file(spark, lake, gleif_zip(
        lake, "level_1", "20180701-0000-gleif-goldencopy-lei2-golden-copy.csv.zip",
        common.SOURCE_COLUMNS["level_1"], {"LEI": "A", "ConformityFlag": "CONFORMING"}))

    dropped = gleif_zip(lake, "level_1",
                        "20180801-0000-gleif-goldencopy-lei2-golden-copy.csv.zip", old)
    with pytest.raises(ValueError, match="ConformityFlag"):
        bronze.import_file(spark, lake, dropped)


def test_a_download_is_decoded_and_must_be_a_zip(lake):
    """GLEIF sends its archives gzip-encoded; a file that is still not a zip
    once decoded is refused rather than left for the import to fail on."""
    import gzip

    archive = io.BytesIO()
    with zipfile.ZipFile(archive, "w") as z:
        z.writestr("x.csv", "LEI\nA\n")

    class Raw(io.BytesIO):
        """The body as GLEIF sends it, gzip-encoded; decoded only when asked."""
        decode_content = False

        def read(self, *args):
            data = super().read(*args)
            return gzip.decompress(data) if self.decode_content and data else data

    class Response:
        def __init__(self, body):
            self.raw = Raw(body)

        def __enter__(self):
            return self

        def __exit__(self, *_):
            pass

        def raise_for_status(self):
            pass

    class Session:
        def __init__(self, body):
            self.body = body

        def get(self, url, stream, timeout):
            return Response(self.body)

    p = publication(datetime(2026, 11, 26))
    paths = landing.download_publication(lake, p, common.FULL,
                                         session=Session(gzip.compress(archive.getvalue())))
    assert all(zipfile.is_zipfile(path) for path in paths.values())

    with pytest.raises(ValueError, match="not a zip"):
        landing.download_publication(lake, publication(datetime(2026, 11, 27)),
                                     common.FULL,
                                     session=Session(gzip.compress(b"junk")))
    assert not [n for n in os.listdir(common.path_landing(lake, "level_1"))
                if n.startswith("20261127")]


def test_a_download_cut_short_leaves_nothing_behind(lake):
    """A full copy is half a gigabyte; a connection that breaks off leaves no
    partial file in the landing zone."""
    import requests

    class Raw:
        decode_content = False

        def read(self, *args):
            raise requests.ConnectionError("reset by peer")

    class Response:
        raw = Raw()

        def __enter__(self):
            return self

        def __exit__(self, *_):
            pass

        def raise_for_status(self):
            pass

    class Session:
        def get(self, url, stream, timeout):
            return Response()

    with pytest.raises(requests.ConnectionError):
        landing.download_publication(lake, publication(datetime(2026, 11, 28)),
                                     common.FULL, session=Session())
    assert not os.listdir(common.path_landing(lake, "level_1"))


# The data contracts
# --------------------------------------------------------------------------


def assert_meets_contract(table, identifier):
    """The table is the table its contract describes: the same columns in
    the same order and of the same types, no empty value where the contract
    says a column is required, and one row per value of the primary key."""
    from pyspark.sql import functions as F
    from fincommons.contracts import load_contract, spark_schema

    contract = load_contract(identifier)
    properties = contract["schema"][0]["properties"]

    assert [(f.name, f.dataType) for f in table.schema] == \
        [(f.name, f.dataType) for f in spark_schema(contract)]
    for prop in properties:
        if prop.get("required"):
            assert table.where(F.col(prop["name"]).isNull()).count() == 0, prop["name"]
    key = [p["name"] for p in sorted((p for p in properties if p.get("primaryKey")),
                                     key=lambda p: p["primaryKeyPosition"])]
    assert table.groupBy(*key).count().where("count > 1").count() == 0
    return key


def test_the_tables_are_the_tables_their_contracts_describe(spark, lake):
    """Both levels carried through a full copy, a delta that changes, adds
    and deletes, and a full copy that drops, so that each table holds closed
    and open versions."""
    from fincommons.gleif import silver

    for label, kind, rows in [
        ("20261101-0000", common.FULL, START[2]),
        ("20261103-0000", common.DELTA, [
            ("A", "Alpha Holding AG", "AT", "2026-11-02T09:00:00Z"),
            ("C", "Gamma NV", "NL", "2026-11-02T09:00:00Z")]),
        ("20261201-0000", common.FULL, [
            ("A", "Alpha Holding AG", "AT", "2026-11-02T09:00:00Z")]),
    ]:
        path = level_1_bronze(spark, lake, label, kind, rows)
        silver.apply_publication(spark, lake, "level_1", label, kind, path)

    period = ("RELATIONSHIP_PERIOD", "2019-06-01", None, None)
    for label, kind, rows in [
        ("20261101-0000", common.FULL, [
            ("A", "P", "ACTIVE", *period, "2026-10-01T00:00:00Z", None),
            ("B", "P", "ACTIVE", *period, "2026-10-01T00:00:00Z", None)]),
        ("20261103-0000", common.DELTA, [
            ("A", "P", "INACTIVE", *period, "2026-11-02T00:00:00Z", None),
            ("B", "P", "ACTIVE", *period, "2026-11-02T00:00:00Z", "2026-11-02T08:00:00Z")]),
        ("20261201-0000", common.FULL, [
            ("A", "P", "INACTIVE", *period, "2026-11-02T00:00:00Z", None)]),
    ]:
        path = os.path.join(common.path_bronze(lake, "level_2"), f"{label}-{kind}.parquet")
        relationship_bronze(spark, rows).write.parquet(path)
        silver.apply_publication(spark, lake, "level_2", label, kind, path)

    entities = common.connect_to_gleif(spark, lake, "level_1")
    relationships = common.connect_to_gleif(spark, lake, "level_2")
    assert entities.where("valid_to IS NOT NULL").count() > 0
    assert relationships.where("valid_to IS NOT NULL").count() > 0
    assert assert_meets_contract(entities, "fincommons.gleif.silver.entities") == \
        list(history.KEYS["level_1"]) + [history.VALID_FROM]
    assert assert_meets_contract(relationships, "fincommons.gleif.silver.relationships") == \
        list(history.KEYS["level_2"]) + [history.VALID_FROM]


# The MIC-to-LEI mapping
# --------------------------------------------------------------------------


def mic_file(rows):
    """A MIC-to-LEI file's rows from (lei, mic) pairs, under GLEIF's names."""
    import pandas

    return pandas.DataFrame({"LEI": [r[0] for r in rows], "MIC": [r[1] for r in rows]})


def mic_versions(snapshots):
    from fincommons.gleif import mic_lei

    frame = mic_lei.mic_lei_versions(
        [(date.fromisoformat(day), mic_file(rows)) for day, rows in snapshots])
    return [(r.mic, r.lei, str(r.valid_from), None if r.valid_to is None else str(r.valid_to),
             bool(r.latest_record)) for r in frame.itertuples(index=False)]


def test_a_mic_holds_its_lei_until_a_file_names_another():
    assert mic_versions([
        ("2026-11-02", [("L1", "XWBO"), ("L1", "WBAH")]),
        ("2026-11-09", [("L1", "XWBO"), ("L1", "WBAH")]),
        ("2026-11-16", [("L2", "XWBO"), ("L1", "WBAH")]),
    ]) == [
        ("WBAH", "L1", "2026-11-02", None, True),
        ("XWBO", "L1", "2026-11-02", "2026-11-15", False),
        ("XWBO", "L2", "2026-11-16", None, True),
    ]


def test_a_mic_a_file_no_longer_names_ends_the_day_before_it():
    """And one named again later opens a version of its own, since nothing is
    known of the days between."""
    assert mic_versions([
        ("2026-11-02", [("L1", "XWBO")]),
        ("2026-11-09", []),
        ("2026-11-16", [("L1", "XWBO")]),
    ]) == [
        ("XWBO", "L1", "2026-11-02", "2026-11-08", False),
        ("XWBO", "L1", "2026-11-16", None, True),
    ]


def test_a_mic_gleif_dropped_keeps_its_last_version_as_the_latest():
    assert mic_versions([
        ("2026-11-02", [("L1", "XWBO"), ("L1", "WBAH")]),
        ("2026-11-09", [("L1", "XWBO")]),
    ])[0] == ("WBAH", "L1", "2026-11-02", "2026-11-08", True)


def test_the_files_give_the_same_history_in_whatever_order_they_come():
    snapshots = [("2026-11-02", [("L1", "XWBO")]), ("2026-11-09", [("L2", "XWBO")])]
    assert mic_versions(snapshots) == mic_versions(snapshots[::-1])


def test_codes_are_written_as_iso_writes_them():
    assert mic_versions([("2026-11-02", [("l1 ", " xwbo"), ("", "XNOT"), ("L3", "")])]) \
        == [("XWBO", "L1", "2026-11-02", None, True)]


def test_a_mic_linked_to_two_leis_in_one_file_takes_the_first(caplog):
    import logging

    with caplog.at_level(logging.WARNING, logger="fincommons"):
        versions = mic_versions([("2026-11-02", [("L2", "XWBO"), ("L1", "XWBO")])])

    assert versions == [("XWBO", "L1", "2026-11-02", None, True)]
    assert any("more than one LEI" in r.getMessage() for r in caplog.records)


class MicSession:
    """GLEIF's mapping API and its files, from a dict of url to answer."""

    def __init__(self, answers, turned_away=0):
        self.answers, self.calls, self.turned_away = answers, [], turned_away

    def get(self, url, headers=None, stream=False, timeout=None):
        self.calls.append(url)
        answer = self.answers[url]
        status = 200
        if self.turned_away:
            self.turned_away -= 1
            status = 429

        class Response:
            raw = io.BytesIO(answer) if isinstance(answer, bytes) else None
            status_code = status
            headers = {"Retry-After": "34"} if status == 429 else {}

            def close(self):
                pass

            def __enter__(self):
                return self

            def __exit__(self, *_):
                pass

            def raise_for_status(self):
                pass

            def json(self):
                return answer

        return Response()


def mic_entry(day, uploaded=None, valid=True, name=None):
    return {"type": "mic-lei", "id": day, "attributes": {
        "fileName": name or f"LEI-MIC-{day}.zip",
        "uploadedAt": uploaded or f"{day[:4]}-{day[4:6]}-{day[6:]}T12:00:00Z",
        "downloadLink": f"https://mapping.gleif.org/api/v2/mic-lei/{day}{uploaded or ''}/download",
        "processed": True, "valid": valid}}


def mic_archive(rows, name="lei-mic.csv"):
    buffer = io.BytesIO()
    with zipfile.ZipFile(buffer, "w") as archive:
        archive.writestr(name, mic_file(rows).to_csv(index=False))
    return buffer.getvalue()


FIRST_PAGE = "https://mapping.gleif.org/api/v2/mic-lei?page%5Bsize%5D=100"


def test_every_file_gleif_holds_is_listed_oldest_first():
    from fincommons.gleif import mic_lei

    second = "https://mapping.gleif.org/api/v2/mic-lei?page%5Bnumber%5D=2"
    session = MicSession({
        FIRST_PAGE: {"data": [mic_entry("20261116"), mic_entry("20261109", valid=False),
                              mic_entry("20261102", "2026-11-02T09:00:00Z")],
                     "links": {"next": second}},
        second: {"data": [mic_entry("20261102", "2026-11-02T18:00:00Z"),
                          mic_entry("20261026", name="readme.txt")], "links": {}},
    })

    files = mic_lei.list_mic_lei_files(session=session)

    assert [f.label for f in files] == ["20261102", "20261116"]
    # Of two files of one day, the one uploaded last.
    assert files[0].url.endswith("2026-11-02T18:00:00Z/download")


def test_a_request_turned_away_as_too_many_waits_as_gleif_says(monkeypatch):
    from fincommons.gleif import mic_lei

    waits = []
    monkeypatch.setattr(mic_lei.time, "sleep", waits.append)
    session = MicSession({FIRST_PAGE: {"data": [mic_entry("20261116")]}}, turned_away=2)

    assert [f.label for f in mic_lei.list_mic_lei_files(session=session)] == ["20261116"]
    assert waits == [34, 34]
    assert session.calls == [FIRST_PAGE] * 3


def test_an_api_that_names_no_file_is_refused():
    from fincommons.gleif import mic_lei

    with pytest.raises(ValueError, match="names no MIC-to-LEI file"):
        mic_lei.list_mic_lei_files(session=MicSession({FIRST_PAGE: {"data": []}}))


def test_the_mapping_is_brought_in_and_kept_as_its_contract_says(spark, lake):
    """Two runs: the first brings in both files GLEIF holds, the second only
    the one published since, and keeps the history of the first although
    GLEIF no longer lists its oldest file."""
    from fincommons.gleif import mic_lei

    first = {FIRST_PAGE: {"data": [mic_entry("20261109"), mic_entry("20261102")]}}
    first[mic_entry("20261102")["attributes"]["downloadLink"]] = \
        mic_archive([("L1", "XWBO"), ("L1", "WBAH")])
    first[mic_entry("20261109")["attributes"]["downloadLink"]] = \
        mic_archive([("L2", "XWBO"), ("L1", "WBAH")])
    assert mic_lei.update_gleif_mic_lei(spark, lake, session=MicSession(first)) == \
        ["20261102", "20261109"]

    later = {FIRST_PAGE: {"data": [mic_entry("20261116"), mic_entry("20261109")]}}
    later[mic_entry("20261116")["attributes"]["downloadLink"]] = \
        mic_archive([("L2", "XWBO")])
    session = MicSession(later)
    assert mic_lei.update_gleif_mic_lei(spark, lake, session=session) == ["20261116"]
    assert session.calls == [FIRST_PAGE, mic_entry("20261116")["attributes"]["downloadLink"]]

    table = mic_lei.connect_to_mic_lei(spark, lake)
    assert sorted((r.mic, r.lei, str(r.valid_from), r.valid_to and str(r.valid_to))
                  for r in table.collect()) == [
        ("WBAH", "L1", "2026-11-02", "2026-11-15"),
        ("XWBO", "L1", "2026-11-02", "2026-11-08"),
        ("XWBO", "L2", "2026-11-09", None),
    ]
    assert {r.mic: r.lei for r in mic_lei.mic_lei_as_of(spark, lake, "2026-11-10").collect()} \
        == {"WBAH": "L1", "XWBO": "L2"}
    assert [r.mic for r in mic_lei.current_mic_lei(spark, lake).collect()] == ["XWBO"]
    assert assert_meets_contract(table, "fincommons.gleif.silver.mic_lei") == \
        list(mic_lei.MIC_LEI_KEY) + [history.VALID_FROM]


def test_a_file_not_named_as_gleif_names_it_is_refused(lake):
    from fincommons.gleif import mic_lei

    folder = common.path_landing_mic_lei(lake)
    os.makedirs(folder)
    path = os.path.join(folder, "mic.zip")
    with open(path, "wb") as f:
        f.write(mic_archive([("L1", "XWBO")]))

    with pytest.raises(ValueError, match="LEI-MIC-YYYYMMDD"):
        mic_lei.import_mic_lei_file(lake, path)


# The BIC-to-LEI and PermID-to-LEI mappings
# --------------------------------------------------------------------------


def mapping_versions(name, snapshots):
    import pandas

    from fincommons.gleif import mapping

    found = mapping.as_mapping(name)
    frame = mapping.mapping_versions(name, [
        (date.fromisoformat(day),
         pandas.DataFrame({"LEI": [r[0] for r in rows],
                           found.source_code: [r[1] for r in rows]}))
        for day, rows in snapshots])
    return [(getattr(r, found.code), r.lei, str(r.valid_from),
             None if r.valid_to is None else str(r.valid_to), bool(r.latest_record))
            for r in frame.itertuples(index=False)]


def test_a_bic_linked_to_two_leis_is_a_version_of_each_link():
    """A BIC is a link between two codes that can each have more than one
    partner, so the history is keyed by the pair and nothing is dropped."""
    assert mapping_versions("bic", [
        ("2026-10-30", [("L1", "BANKATWWXXX"), ("L2", "BANKATWWXXX"), ("L1", "BANKATWW123")]),
        ("2026-11-27", [("L1", "BANKATWWXXX"), ("L1", "BANKATWW123")]),
    ]) == [
        ("BANKATWW123", "L1", "2026-10-30", None, True),
        ("BANKATWWXXX", "L1", "2026-10-30", None, True),
        ("BANKATWWXXX", "L2", "2026-10-30", "2026-11-26", True),
    ]


def test_a_permid_that_moves_to_another_lei_ends_one_link_and_begins_another():
    assert mapping_versions("permid", [
        ("2026-11-02", [("L1", "4295")]),
        ("2026-11-09", [("L2", "4295")]),
        ("2026-11-16", [("L2", "4295"), ("L1", " 4295 ")]),
    ]) == [
        ("4295", "L1", "2026-11-02", "2026-11-08", False),
        ("4295", "L1", "2026-11-16", None, True),
        ("4295", "L2", "2026-11-09", None, True),
    ]


def test_an_unknown_mapping_is_refused():
    from fincommons.gleif import mapping

    with pytest.raises(ValueError, match="isin"):
        mapping.as_mapping("isin")


def test_the_bics_are_brought_in_and_kept_as_their_contract_says(spark, lake):
    from fincommons.gleif import mapping

    page = "https://mapping.gleif.org/api/v2/bic-lei?page%5Bsize%5D=100"

    def entry(day):
        return {"type": "bic-lei", "id": day, "attributes": {
            "fileName": f"LEI-BIC-{day}.zip", "uploadedAt": f"{day}T00:00:00Z",
            "downloadLink": f"https://mapping.gleif.org/api/v2/bic-lei/{day}/download",
            "processed": True, "valid": True}}

    def archive(rows):
        import pandas

        buffer = io.BytesIO()
        with zipfile.ZipFile(buffer, "w") as zipped:
            zipped.writestr("lei-bic.csv", pandas.DataFrame(
                {"LEI": [r[0] for r in rows], "BIC": [r[1] for r in rows]}).to_csv(index=False))
        return buffer.getvalue()

    answers = {page: {"data": [entry("20261127"), entry("20261030")]},
               entry("20261030")["attributes"]["downloadLink"]:
                   archive([("L1", "BANKATWWXXX"), ("L2", "BANKATWWXXX")]),
               entry("20261127")["attributes"]["downloadLink"]:
                   archive([("L1", "BANKATWWXXX")])}

    assert mapping.update_gleif_mapping(spark, lake, "bic", session=MicSession(answers)) \
        == ["20261030", "20261127"]

    # A second run asks GLEIF for its list and downloads none of the files
    # imported already.
    again = MicSession(answers)
    assert mapping.update_gleif_mapping(spark, lake, "bic", session=again) == []
    assert again.calls == [page]

    table = mapping.connect_to_mapping(spark, lake, "bic")
    assert sorted((r.bic, r.lei, r.valid_to and str(r.valid_to)) for r in table.collect()) \
        == [("BANKATWWXXX", "L1", None), ("BANKATWWXXX", "L2", "2026-11-26")]
    assert sorted(r.lei for r in mapping.mapping_as_of(spark, lake, "bic", "2026-11-01")
                  .collect()) == ["L1", "L2"]
    assert [r.lei for r in mapping.current_mapping(spark, lake, "bic").collect()] == ["L1"]
    assert assert_meets_contract(table, "fincommons.gleif.silver.bic_lei") == \
        list(mapping.as_mapping("bic").key) + [history.VALID_FROM]
