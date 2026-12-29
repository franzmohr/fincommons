"""The history of the entity master data: one version of an entity per state it held.

The two tables ``public`` and ``main`` of the Silver layer are tables of
versions, built as the GLEIF history of :mod:`fincommons.gleif.history` is
built from its full copies, and read the same way as that and the FIRDS
history of :mod:`fincommons.firds.history`:

``valid_from`` / ``valid_to``
    the first and the last day the version held, both inclusive,
    ``valid_to`` empty while it still does;
``latest_record``
    whether the version is the most recent one known for its key, including
    one that has ended;
``record_hash``
    a digest of what the version states, so that a change is a difference of
    two hashes.

**A build is a full copy of a day.** The registers of the entity master data
publish their current state and nothing about when it changed, so the history
is fed by complete builds, each dated by the day it describes: the public
table by the registers as they stood on the day, the main one by the public
table on the day with the proprietary list in front of it. A build is set
against the latest version of every key:

* a key the history does not know begins a version on the day;
* a key whose open version states something else has it closed on the day
  before and begins a new one on the day;
* a key whose open version states the same is left alone;
* a key that is open in the history and not in the build has its version
  closed on the day before, and keeps ``latest_record``: it is the last state
  known, and it ended;
* a key that had ended and is in the build again begins a new version on the
  day.

**A version begins on the day of the build that first held it,** which is as
precise as the builds are frequent: a register that changed on a Tuesday and
was downloaded on the Friday is a version of the Friday. The reference date of
the GLEIF data, ``ref_date``, is kept with a version but is not part of what
it states, so a newer copy of GLEIF that changed nothing about an entity
begins no version of it.

**A day is applied once; applying it again replaces it.** A second build of
the last day applied -- the proprietary list corrected in the afternoon, say
-- first takes back what that day did, and then applies the new build: the
versions it began are removed and the versions it closed are opened again.
Every version a day closes ends on the day before it, and no earlier day
closes on that day, so what a day did can be told from the table alone. A day
before the last one applied cannot be applied without rewriting what came
after it, and is refused; :func:`fincommons.entitymasterdata.rebuild_entitymasterdata_history`
builds the history again from the start instead.

The logic is expressed as transformations of data frames, independently of
how the history is stored, which is what makes it testable without a data
lake; :mod:`fincommons.entitymasterdata.silver` writes the result over the
Delta table in one commit.
"""

from __future__ import annotations

import datetime

from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.window import Window

VALID_FROM = "valid_from"
VALID_TO = "valid_to"
LATEST_RECORD = "latest_record"
RECORD_HASH = "record_hash"

#: The bookkeeping columns every version carries beside what it states, in the
#: order they follow it in.
BOOKKEEPING = (RECORD_HASH, VALID_FROM, VALID_TO, LATEST_RECORD)

#: The key of the main table: the LEI, or for an entity the proprietary list
#: holds without one, its first internal identifier. The list is refused where
#: such an identifier has the form of an LEI, so that the two can never meet.
ENTITY_KEY = "id"

#: What :data:`ENTITY_KEY` was called in the tables fincommons wrote before
#: 0.15. A history that has it still is read under the new name, and written
#: with it by the next update.
FORMER_ENTITY_KEY = "entity_key"

#: The subsector fincommons gave a fund only GLEIF categorises as one before
#: 0.16. It said where the sector came from and nothing about the fund. A
#: history that has it still is read without it, and written without it by the
#: next update.
FORMER_GLEIF_SUBSECTOR = "GLEIF"

#: What an :data:`ENTITY_KEY` taken from ``internal_id_1`` began with before
#: 0.16. A history that has it still is read without it, and written without
#: it by the next update.
FORMER_INTERNAL_KEY_PREFIX = "internal:"

#: The keys of the two tables.
KEYS = {
    "public": ("lei",),
    "main": (ENTITY_KEY,),
}

#: Columns kept on a version but not part of what it states, so that a change
#: of them alone begins no version. The reference date of the GLEIF data moves
#: with every copy GLEIF publishes, whether or not the entity changed.
NOT_HASHED = ("ref_date",)


def with_entity_key(frame: DataFrame) -> DataFrame:
    """A history with its key as :data:`ENTITY_KEY` is now, whatever it was written with.

    The column has its present name, and a key taken from ``internal_id_1`` is
    that identifier, without :data:`FORMER_INTERNAL_KEY_PREFIX`. The key is no
    part of what a version states, so no version begins for it.
    """
    if FORMER_ENTITY_KEY in frame.columns and ENTITY_KEY not in frame.columns:
        frame = frame.withColumnRenamed(FORMER_ENTITY_KEY, ENTITY_KEY)
    if ENTITY_KEY not in frame.columns:
        return frame
    prefixed = F.col("lei").isNull() & (
        F.col(ENTITY_KEY) == F.concat(F.lit(FORMER_INTERNAL_KEY_PREFIX), F.col("internal_id_1")))
    return frame.withColumn(
        ENTITY_KEY, F.when(prefixed, F.col("internal_id_1")).otherwise(F.col(ENTITY_KEY)))


def entity_key(lei: str = "lei", internal_id: str = "internal_id_1") -> F.Column:
    """The key of an entity of the main table, from its LEI or its internal identifier."""
    return F.coalesce(F.col(lei), F.col(internal_id))


def content_columns(frame: DataFrame, keys) -> list:
    """The columns of a version that state something, the keys excluded."""
    return [c for c in frame.columns if c not in (*keys, *BOOKKEEPING)]


def record_hash(frame: DataFrame, keys) -> F.Column:
    """The hash of what a version states, by which a change of it is recognised."""
    hashed = [c for c in content_columns(frame, keys) if c not in NOT_HASHED]
    return F.sha2(F.to_json(F.struct(*hashed)), 256)


def without_gleif_subsector(frame: DataFrame, keys) -> DataFrame:
    """A history without the subsector :data:`FORMER_GLEIF_SUBSECTOR`, whatever it was written with.

    The versions that carry it have an empty subsector instead, and the hash
    that goes with it, so that dropping the label begins no version of its own.
    """
    labelled = F.coalesce(
        (F.col("sector") == "IF") & (F.col("subsector") == FORMER_GLEIF_SUBSECTOR),
        F.lit(False))
    marked = frame.withColumn("_labelled", labelled).withColumn(
        "subsector", F.when(~F.col("_labelled"), F.col("subsector")))
    return marked.withColumn(
        RECORD_HASH,
        F.when(F.col("_labelled"), record_hash(marked.drop("_labelled"), keys))
        .otherwise(F.col(RECORD_HASH))).drop("_labelled")


def prepare_incoming(build: DataFrame, keys, day) -> DataFrame:
    """One build, its rows hashed and dated by ``day``, ready to be set against the history.

    Parameters
    ----------
    build:
        One row per key: what the table states on ``day``.
    keys:
        The columns that identify a row.
    day:
        The day the build describes, a :class:`datetime.date`.
    """
    return (build
            .withColumn(RECORD_HASH, record_hash(build, keys))
            .withColumn(VALID_FROM, F.lit(day).cast("date")))


def initialise_history(incoming: DataFrame) -> DataFrame:
    """The history begun from one build: every row an open version."""
    return (incoming
            .withColumn(VALID_TO, F.lit(None).cast("date"))
            .withColumn(LATEST_RECORD, F.lit(True)))


def _with_latest(history: DataFrame, keys) -> DataFrame:
    """The history with ``latest_record`` set on the newest version of every key."""
    newest = F.max(VALID_FROM).over(Window.partitionBy(*keys))
    return history.withColumn(LATEST_RECORD, F.col(VALID_FROM) == newest)


def undo_day(history: DataFrame, keys, day) -> DataFrame:
    """The history as it stood before ``day`` was applied to it.

    ``day`` has to be the last day applied: the versions it began are removed,
    and those it closed -- every version that ends on the day before, since
    each day closes what it closes on the day before it -- are opened again.
    """
    reference = F.lit(day).cast("date")
    kept = history.where(F.col(VALID_FROM) != reference)
    reopened = kept.withColumn(
        VALID_TO,
        F.when(F.col(VALID_TO) == F.date_sub(reference, 1), F.lit(None).cast("date"))
        .otherwise(F.col(VALID_TO)))
    return _with_latest(reopened, keys).select(*history.columns)


def apply_build(history: DataFrame, incoming: DataFrame, keys, day) -> DataFrame:
    """The history with the build of ``day`` applied, as a new frame.

    ``day`` has to be later than every version of the history begins; see
    :func:`undo_day` for applying the last day again.

    Parameters
    ----------
    history:
        The table of versions.
    incoming:
        From :func:`prepare_incoming`, dated ``day``.
    keys:
        The columns that identify a row.
    day:
        The day of the build, a :class:`datetime.date`.
    """
    keys = list(keys)
    columns = history.columns
    before = F.date_sub(F.lit(day).cast("date"), 1)

    earlier = history.where(~F.col(LATEST_RECORD))
    latest = history.where(F.col(LATEST_RECORD)).join(
        incoming.select(*keys, F.col(RECORD_HASH).alias("_new_hash")), keys, "left")

    present = F.col("_new_hash").isNotNull()
    is_open = F.col(VALID_TO).isNull()
    same = present & is_open & (F.col(RECORD_HASH) == F.col("_new_hash"))

    # A version followed by a new one is no longer the latest, and ends on the
    # day before the new one where it had not ended already. One whose key is
    # no longer in the build ends on the day before and stays the latest.
    latest = latest.withColumn("_same", same).select(
        *[
            F.when(~F.col("_same") & present & is_open, before)
            .when(~present & is_open, before)
            .otherwise(F.col(VALID_TO)).alias(VALID_TO) if c == VALID_TO else
            F.when(~F.col("_same") & present, F.lit(False))
            .otherwise(F.col(LATEST_RECORD)).alias(LATEST_RECORD) if c == LATEST_RECORD else
            F.col(c)
            for c in columns
        ],
        F.col("_same"),
    )
    unchanged = latest.where(F.col("_same")).select(*keys)
    began = (incoming.join(unchanged, keys, "left_anti")
             .withColumn(VALID_TO, F.lit(None).cast("date"))
             .withColumn(LATEST_RECORD, F.lit(True))
             .select(*columns))
    return earlier.unionByName(latest.drop("_same")).unionByName(began)


def current_records(history: DataFrame) -> DataFrame:
    """The versions in force: one per key that has not ended."""
    return history.where(F.col(VALID_TO).isNull())


def latest_records(history: DataFrame) -> DataFrame:
    """The most recent version of every key, including those that have ended."""
    return history.where(F.col(LATEST_RECORD))


def records_as_of(history: DataFrame, day) -> DataFrame:
    """The version of every key that held on ``day``.

    A key that had not begun by then, or had ended, has none.
    """
    reference = F.to_date(F.lit(str(day)))
    return history.where(
        (F.col(VALID_FROM) <= reference)
        & (F.col(VALID_TO).isNull() | (F.col(VALID_TO) >= reference))
    )


def as_date(day) -> datetime.date:
    """``day`` as a :class:`datetime.date`; a datetime is taken by its date."""
    if isinstance(day, datetime.datetime):
        return day.date()
    if isinstance(day, datetime.date):
        return day
    return datetime.date.fromisoformat(str(day))


__all__ = [
    "BOOKKEEPING",
    "ENTITY_KEY",
    "FORMER_ENTITY_KEY",
    "FORMER_GLEIF_SUBSECTOR",
    "FORMER_INTERNAL_KEY_PREFIX",
    "KEYS",
    "LATEST_RECORD",
    "NOT_HASHED",
    "RECORD_HASH",
    "VALID_FROM",
    "VALID_TO",
    "apply_build",
    "as_date",
    "content_columns",
    "current_records",
    "entity_key",
    "with_entity_key",
    "without_gleif_subsector",
    "initialise_history",
    "latest_records",
    "prepare_incoming",
    "records_as_of",
    "undo_day",
]
