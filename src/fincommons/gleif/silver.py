"""The history of the GLEIF data in the Silver layer, and the pipeline that keeps it.

Each level has one Delta table of versions, built by the rules of
:mod:`fincommons.gleif.history`. A publication is applied to a level in one
merge, and a commit of its own right after the merge names the publication in
its ``userMetadata``: ``gleif-silver-level_1:20261126-0000:delta``. The last
tagged commit says how far the history has been carried, and a run that died
is resumed by applying the next publication after it, as the FIRDS history is
resumed from its tags.

The tag is a commit of its own because a merge cannot carry one everywhere:
Delta takes the ``userMetadata`` of a merge from a session setting that
Databricks serverless compute does not let a session set (see
:func:`fincommons.addressing.label_commit`). A run that dies between the merge
and its tag leaves the publication applied but not recorded, and the next run
applies it again. That changes nothing, because a publication applied twice
plans nothing the second time: every record it carries already stands in the
history with the same hash, every version it closes is closed already, and
every version it opens is open.

The two levels are carried forward together, one publication at a time, so
that on any day the entities and the relationships of the history describe the
same publication.
"""

from __future__ import annotations

from datetime import date, datetime

from pyspark.sql import functions as F

from ..compute import cache, uncache
from . import common, history
from .bronze import import_file, read_bronze, bronze_files
from .landing import (FULL_WEEKDAY, download_publication, list_publications,
                      plan_publications)
from ..addressing import (VACUUM_RETENTION_HOURS, delta_table,
                          delta_table_exists, label_commit, read_delta,
                          vacuum_delta, write_delta)
import logging

from ..log import context, pipeline_run

logger = logging.getLogger(__name__)

#: The prefix of the ``userMetadata`` of a commit that applied a publication.
COMMIT_TAG_PREFIX = "gleif-silver"

def commit_tag(level, label, kind):
    """The ``userMetadata`` of the commit that applied one publication."""
    return f"{COMMIT_TAG_PREFIX}-{level}:{label}:{kind}"


def applied_publication(spark, config_path, level):
    """The label of the last publication applied to a level, or ``None``.

    The whole log is searched for the newest tag, not a window of the latest
    commits: besides the merge and its tag, a level is written by Delta's
    upkeep, a vacuum among them (two commits each), and a run that applies
    nothing still vacuums. A window would lose the tag after a week or so
    without a new publication, and the history would then be begun again
    from ``start_date`` over the one that stands.

    Where no tag is found in a table that holds versions -- its log was
    cleaned up past the last tag, which Delta does after
    ``delta.logRetentionDuration`` -- the newest publication any version was
    written by is returned instead. It is at most the one last applied, and
    applying again what was applied after it changes nothing.

    ``None`` only where the level has no history yet.
    """
    ref = common.ref_silver(config_path, level)
    if not delta_table_exists(spark, ref):
        return None
    prefix = f"{COMMIT_TAG_PREFIX}-{level}:"
    tagged = (delta_table(spark, ref).history()
              .where(F.col("userMetadata").startswith(prefix))
              .orderBy(F.col("version").desc())
              .select("userMetadata").first())
    if tagged is not None:
        return tagged["userMetadata"].split(":")[1]
    return read_delta(spark, ref).agg(F.max(history.PUBLICATION)).first()[0]


def incoming_records(spark, path, level, label):
    """The records of one Bronze table, ready to be set against the history."""
    bronze = read_bronze(spark, path)
    if level == "level_1":
        records = history.level_1_from_bronze(bronze, common.LEVEL_1_COLUMNS)
    else:
        records = history.level_2_from_bronze(bronze, common.RELATIONSHIP_GROUPS)
    published = datetime.strptime(label, "%Y%m%d-%H%M").date()
    return history.prepare_incoming(records, level, label, published)


def apply_publication(spark, config_path, level, label, kind, path):
    """Apply one Bronze table of a level to its history, and tag it as applied.

    The first publication of a level begins its history and has to be a full
    copy, written in one commit that carries the tag. Any later one is merged
    into it, and the tag follows the merge in a commit of its own; applying a
    publication whose merge went through but whose tag did not changes
    nothing, so a run that died between the two is resumed by applying the
    publication again.

    Returns
    -------
    dict
        How many versions the publication inserted and how many it changed.
    """
    ref = common.ref_silver(config_path, level)
    incoming = incoming_records(spark, path, level, label)
    tag = commit_tag(level, label, kind)

    if not delta_table_exists(spark, ref):
        if kind != common.FULL:
            raise ValueError(
                f"the history of {level} has to begin with a full copy, and "
                f"{label} is a delta"
            )
        begun = history.initialise_history(incoming)
        write_delta(begun, ref, mode="overwrite", options={"userMetadata": tag})
        return {"inserted": read_delta(spark, ref).count(), "changed": 0}

    current = read_delta(spark, ref)
    latest = history.latest_records(current)
    changes = cache(history.plan_changes(latest, incoming, level,
                                         full=kind == common.FULL))
    try:
        counts = {row[history.OPERATION]: row["count"] for row in
                  changes.groupBy(history.OPERATION).count().collect()}
        keys = history.KEYS[level]
        condition = " AND ".join(
            [f"tgt.`{k}` = src.`{k}`" for k in keys]
            + [f"tgt.`{history.VALID_FROM}` = src.`{history.TARGET_VALID_FROM}`"])
        columns = current.columns
        content = [c for c in columns if c not in (*keys, history.VALID_FROM,
                                                   history.VALID_TO,
                                                   history.LATEST_RECORD)]
        source = changes.select(*{*columns, history.OPERATION,
                                  history.TARGET_VALID_FROM})
        (delta_table(spark, ref).alias("tgt")
         .merge(source.alias("src"), condition)
         .whenMatchedUpdate(
             condition=f"src.`{history.OPERATION}` IN "
                       f"('{history.CLOSE}', '{history.SUPERSEDE}')",
             set={history.VALID_TO: f"src.`{history.VALID_TO}`",
                  history.LATEST_RECORD: f"src.`{history.LATEST_RECORD}`"})
         .whenMatchedUpdate(
             condition=f"src.`{history.OPERATION}` = '{history.REPLACE}'",
             set={c: f"src.`{c}`" for c in content})
         .whenNotMatchedInsert(
             condition=f"src.`{history.OPERATION}` = '{history.INSERT}'",
             values={c: f"src.`{c}`" for c in columns})
         .execute())
        label_commit(spark, ref, tag)
    finally:
        uncache(changes)
    return {"inserted": counts.get(history.INSERT, 0),
            "changed": sum(v for k, v in counts.items() if k != history.INSERT)}


def update_gleif(spark, config_path, start_date, months=1, until=None,
                 session=None, full_weekday=FULL_WEEKDAY):
    """Carry the history of both levels forward to GLEIF's latest publication.

    The first run begins the history from the first publication on or after
    ``start_date``; every later run carries it from where it stands. See
    :mod:`fincommons.gleif.landing` for which publications are read, as full
    copies or as deltas.

    Parameters
    ----------
    spark: pyspark.sql.session.SparkSession
        An open Spark session with Delta Lake.
    config_path: str
        Path to the configuration file, where paths are specified. This must be a yaml-file.
    start_date: datetime.date or str
        The first day the history covers. It decides where a history begins
        and nothing once it has: a later run carries the history on from the
        publication it stands at.
    months: int
        The step between two full copies before the delta files begin.
    until: datetime.date or str, optional
        Carry the history no further than the publications of this day; the
        latest publication by default.
    session: requests.Session, optional
        The session to read GLEIF's API and files with.
    full_weekday: int or None
        The day of the week on which a full copy is read instead of the
        delta, Sunday by default; see
        :data:`fincommons.gleif.landing.FULL_WEEKDAY`.

    Returns
    -------
    list of str
        The labels of the publications applied.
    """
    start_date = _as_date(start_date)
    until = _as_date(until) if until is not None else None
    common.create_directory_tree(config_path)
    with pipeline_run(logger, "update_gleif", module="gleif", layer="silver",
                      config_path=config_path) as outcome:
        applied = {level: applied_publication(spark, config_path, level)
                   for level in common.LEVELS}
        if len(set(applied.values())) != 1:
            # One level was carried further than the other by a run that died
            # between them; the one behind is brought level first.
            behind = min((v or "", k) for k, v in applied.items())[1]
            raise RuntimeError(
                f"the levels of the GLEIF history stand at different "
                f"publications: {applied}. Apply the missing publication to "
                f"{behind} with apply_publication before updating."
            )
        last = applied["level_1"]
        since = (datetime.strptime(last, "%Y%m%d-%H%M").date()
                 if last else start_date)
        publications = list_publications(since, session=session)
        if until is not None:
            publications = [p for p in publications if p.day <= until]
        plan = plan_publications(publications, start_date, last, months,
                                 full_weekday)
        done = []
        for publication, kind in plan:
            paths = download_publication(config_path, publication, kind,
                                         session=session)
            for level in common.LEVELS:
                bronze = import_file(spark, config_path, paths[level])
                counts = apply_publication(spark, config_path, level,
                                           publication.label, kind, bronze)
                logger.info("Applied", extra=context(
                    module="gleif", layer="silver", level=level,
                    publication=publication.label, kind=kind, **counts))
            done.append(publication.label)
        outcome["applied"] = len(done)
        outcome["publication"] = done[-1] if done else last
    return done


def vacuum_gleif(spark, config_path, retention_hours=VACUUM_RETENTION_HOURS):
    """Delete the files of the history of both levels that no recent version reads.

    Nothing the history holds is removed. A merge keeps no deletion vectors
    here: every publication rewrites the files of the versions it closes,
    which for the entities is every file of the table, and the files it
    replaced stay until they are vacuumed. Carried daily from September to
    early December 2026, the entities took 37 gigabytes on disk for one
    gigabyte of history.

    What a vacuum costs is time travel, which the history does not need: the
    days it describes are read from the validity of its versions, and the tags
    of the publications applied stand in the log, which a vacuum leaves alone.
    A run that died between a merge and its tag is resumed by applying the
    publication again, which reads the current version only. So any retention
    is safe while no update is writing to the table; ``retention_hours=0``
    keeps the current version alone.

    Parameters
    ----------
    spark: pyspark.sql.session.SparkSession
        An open Spark session with Delta Lake.
    config_path: str
        Path to the configuration file, where paths are specified. This must be a yaml-file.
    retention_hours: int or float
        How old a file no longer needed has to be for it to be deleted, a week
        by default; see :data:`fincommons.addressing.VACUUM_RETENTION_HOURS`.

    Returns
    -------
    list of str
        The levels vacuumed: those whose history has begun.
    """
    done = []
    for level in common.LEVELS:
        ref = common.ref_silver(config_path, level)
        if not delta_table_exists(spark, ref):
            continue
        logger.info("Vacuuming the history", extra=context(
            module="gleif", layer="silver", level=level,
            retention_hours=retention_hours))
        vacuum_delta(spark, ref, retention_hours)
        done.append(level)
    return done


def _as_date(day):
    if isinstance(day, datetime):
        return day.date()
    if isinstance(day, date):
        return day
    return date.fromisoformat(str(day))


def entities_as_of(spark, config_path, day):
    """The entities as GLEIF described them on ``day``, one row per LEI."""
    return history.records_as_of(
        common.connect_to_gleif(spark, config_path, "level_1"), day)


def relationships_as_of(spark, config_path, day):
    """The relationships GLEIF reported as standing on ``day``."""
    return history.records_as_of(
        common.connect_to_gleif(spark, config_path, "level_2"), day)


def latest_entities(spark, config_path):
    """The latest version of every LEI, including those that have ended."""
    return history.latest_records(
        common.connect_to_gleif(spark, config_path, "level_1"))


def latest_relationships(spark, config_path):
    """The latest version of every relationship, including those that have ended."""
    return history.latest_records(
        common.connect_to_gleif(spark, config_path, "level_2"))


__all__ = [
    "COMMIT_TAG_PREFIX",
    "applied_publication",
    "apply_publication",
    "commit_tag",
    "entities_as_of",
    "incoming_records",
    "latest_entities",
    "latest_relationships",
    "relationships_as_of",
    "update_gleif",
    "vacuum_gleif",
]
