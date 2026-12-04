"""FIRDS: the historical database in the Silver layer.

The Silver layer holds the historical database described in section 4.2 of
ESMA's *Instructions on download and use of full, delta and cancellations
reference data files* (ESMA65-8-5014 rev 3). The algorithm itself lives in
:mod:`fincommons.firds.history`, which expresses it as transformations of data
frames; this module applies it to the Delta table that stores the history and
keeps track of which delta files have already been processed.
"""

from datetime import datetime, timedelta
import contextlib
import logging
import os
import time

import pyspark.sql.functions as func
from pyspark.sql import DataFrame
from pyspark.sql.types import StructType
import functools

from ..compute import cache, uncache
from . import common
from . import history
from .landing import (
    clear_late_day, read_landing_state, record_applied_through,
    record_history_from,
)
from .utilities import (PARTITION_PREFIX, missing_parts, parse_file_name,
                        unimported_listed_files)
from ..log import context, pipeline_run

logger = logging.getLogger(__name__)


#: The format reference dates are spelled in, both in the names of the Bronze
#: partitions and in the metadata that records how far the history has been
#: built.
REFERENCE_DATE_FORMAT = "%Y-%m-%d"

#: Prefix of the ``userMetadata`` the commits of a daily update carry. The tag
#: of a commit is the prefix, the reference date and the step, e.g.
#: ``firds-silver-main:2026-09-06:append``. A batch of several dates applied
#: together names the first and the last of them instead, joined by
#: :data:`SPAN_SEPARATOR`, e.g. ``firds-silver-main:2026-09-01..2026-09-05:merge``.
COMMIT_TAG_PREFIX = "firds-silver-main"

#: What separates the first and the last date of a batch in a commit tag.
SPAN_SEPARATOR = ".."

#: The operations after which the history of the table starts afresh.
REWRITING_OPERATIONS = ("CREATE TABLE", "REPLACE TABLE", "CREATE OR REPLACE TABLE")

#: Compact on the delta file of each Friday, which is what the daily job has
#: always done and what a run that asks for nothing gets. The cadence is a
#: week because the cost of a compaction follows the size of the history and
#: not the number of files it has to bin; see :func:`compact_silver_main`.
COMPACT_WEEKLY = "weekly"

#: Do not compact while the dates are applied. This is what a backfill asks
#: for, and it leaves the caller to compact once at the end with
#: :func:`compact_silver_main`.
COMPACT_NEVER = "never"

#: The weekday :data:`COMPACT_WEEKLY` compacts on, as :meth:`date.weekday`
#: numbers them.
COMPACTION_WEEKDAY = 4


def parse_reference_date(datadt):
    """Return the reference date spelled by ``datadt`` as a date."""
    return datetime.strptime(datadt, REFERENCE_DATE_FORMAT).date()


def format_reference_date(date):
    """Return the spelling of ``date`` used by partitions and metadata."""
    return date.strftime(REFERENCE_DATE_FORMAT)


def list_reference_dates(path):
    """Return the reference dates of the partitions of ``path``, in order.

    The partitions are directories named ``DATADT=<date>``. Their dates are
    parsed before they are sorted, so that the chronological order in which the
    files have to be applied does not rest on the dates being spelled in a way
    that happens to sort as text.
    """
    if not os.path.isdir(path):
        # A data lake need not hold every message definition: one whose
        # history begins after 2022-02-01 never sees auth.036.001.02 at all.
        return []
    dates = [
        parse_reference_date(name[len(PARTITION_PREFIX):])
        for name in os.listdir(path)
        if name.startswith(PARTITION_PREFIX)
    ]
    dates.sort()
    return dates


def dltins_reference_dates(config_path):
    """The reference dates the Bronze layer holds a delta partition for.

    ESMA published the delta file under three message definitions and each has
    a folder of its own, so a date may sit in any of them. The history cares
    only about the date, so the folders are read as one.
    """
    dates = set()
    for path in common.paths_bronze_dltins(config_path):
        dates.update(list_reference_dates(path))
    return sorted(dates)


def dltins_partitions(config_path, datadt):
    """The delta folders holding a partition for ``datadt``.

    Normally one: a day's delta file is published under one definition. Both
    are returned where both hold the date, so that a day split across the
    change of definition is read whole rather than half.
    """
    return [
        path
        for path in common.paths_bronze_dltins(config_path)
        if os.path.isdir(os.path.join(path, PARTITION_PREFIX + datadt))
    ]


def read_dltins_partition(spark, config_path, datadt, records=()):
    """Read the delta partition of one reference date, whichever folder holds it.

    Parameters
    ----------
    spark: pyspark.sql.session.SparkSession
        An open Spark session.
    config_path: str
        Path to the configuration file, where paths are specified. This must be
        a yaml-file.
    datadt: str
        The reference date.
    records: tuple of str
        The record types to read, as :func:`read_bronze_partition` takes them.
    """
    frames = [
        read_bronze_partition(spark, path, datadt, records=records)
        for path in dltins_partitions(config_path, datadt)
    ]
    if not frames:
        raise RuntimeError(
            f"The Bronze layer holds no delta partition for {datadt} under "
            "any message definition."
        )
    # Both folders are read through the paths of SOURCE_FIELDS and cast to the
    # types named there, so the frames agree whichever definition they came
    # from and can simply be put together.
    return functools.reduce(DataFrame.unionByName, frames)


def fulins_reference_dates(config_path):
    """The reference dates the Bronze layer holds a full file for.

    ESMA published the full file under a draft message definition before
    ``auth.017.001.02``, and each has a folder of its own; see
    :func:`fincommons.firds.common.paths_bronze_fulins`.
    """
    dates = set()
    for path in common.paths_bronze_fulins(config_path):
        dates.update(list_reference_dates(path))
    return sorted(dates)


def read_fulins_partition(spark, config_path, datadt):
    """Read the full file of one reference date, whichever folder holds it."""
    frames = [
        read_bronze_partition(spark, path, datadt)
        for path in common.paths_bronze_fulins(config_path)
        if os.path.isdir(os.path.join(path, PARTITION_PREFIX + datadt))
    ]
    if not frames:
        raise RuntimeError(
            f"The Bronze layer holds no full file for {datadt} under any "
            "message definition."
        )
    return functools.reduce(DataFrame.unionByName, frames)


def commit_tag(datadt, step):
    """The ``userMetadata`` of the commit ``step`` of the update for ``datadt``.

    ``datadt`` is a reference date, or the label :func:`span_label` gives the
    dates of a batch.
    """
    return f"{COMMIT_TAG_PREFIX}:{datadt}:{step}"


def span_label(dates):
    """The label the commits of the update of ``dates`` are tagged with.

    A single date is its own label, which is what the tags of a date applied
    on its own have always been. Several are labelled by the first and the
    last of them, since the dates of a batch are the dates to apply that lie
    between those two; see :func:`update_from_bronze_to_silver_main`.
    """
    if len(dates) == 1:
        return dates[0]
    return f"{dates[0]}{SPAN_SEPARATOR}{dates[-1]}"


def span_bounds(label):
    """The first and the last reference date a label of :func:`span_label` names."""
    first, _, last = label.partition(SPAN_SEPARATOR)
    return first, last or first


def _parse_tag(tag):
    """The first date, the last date and the step a commit tag names.

    ``None`` for a commit that is not one of this module's, or carries no tag.
    """
    if not tag or not tag.startswith(COMMIT_TAG_PREFIX + ":"):
        return None
    _, label, step = tag.split(":", 2)
    first, last = span_bounds(label)
    return first, last, step


def tagged_commits(spark, ref, limit=None):
    """The commits of the table since it was last written from scratch.

    Returned newest first, as pairs of version and tag, where the tag is the
    ``userMetadata`` of the commit and is ``None`` for a commit that carries
    none. The walk stops after the commit that wrote the table from scratch,
    so that a history built again does not inherit the tags of the one it
    replaced.

    Parameters
    ----------
    spark: pyspark.sql.session.SparkSession
        An open Spark session.
    ref:
        Where the table lives, from
        :func:`fincommons.firds.common.ref_silver_main` and the like.
    limit: int or None
        How many of the most recent commits to look at, all of them by
        default. Delta reads the commit files of that window and no others, so
        a caller that knows the commits it is after are among the most recent
        pays a cost that does not grow with the log; see
        :data:`RESUME_COMMITS`.

        A window cannot make a tag of a replaced history look like one of the
        history as it stands. Either the commit that wrote the table from
        scratch is inside the window, and the walk stops at it as it would
        without one, or it is older than every commit in the window and every
        tag in the window therefore belongs to the history as it stands.
    """
    commits = (
        common.delta_table(spark, ref).history(limit)
        .select(
            "version",
            "operation",
            func.col("operationParameters").getItem("mode").alias("_mode"),
            "userMetadata",
        )
        .collect()
    )
    walked = []
    for commit in sorted(commits, key=lambda c: c["version"], reverse=True):
        walked.append((commit["version"], commit["userMetadata"]))
        rewritten = (
            commit["operation"].startswith(REWRITING_OPERATIONS)
            or (commit["operation"] == "WRITE" and commit["_mode"] == "Overwrite")
        )
        if rewritten:
            break
    return walked


def watermark_from_commits(spark, ref):
    """Return the reference date the table has been built up to, from its log.

    The watermark is kept in a table of its own, and a run that dies between
    writing the history and writing the watermark leaves the second behind.
    The commits of the history name the reference date they applied, so the
    watermark can be recovered from them rather than the database having to be
    built again.

    A date whose append was committed has been applied in full. A date whose
    merge was only begun or committed has not, so the watermark is the day
    before it and the date is applied again, which
    :func:`upsert_from_bronze_daily` resumes rather than starts afresh. A batch
    of dates is one merge and one append, so a batch whose append was
    committed has been applied up to its last date, and one whose merge was
    only begun or committed has not been applied from its first date on.

    Returns ``None`` where no commit names a reference date, as for a database
    that was not built by this code.
    """
    for _, tag in tagged_commits(spark, ref):
        parsed = _parse_tag(tag)
        if parsed is None:
            continue
        first, last, step = parsed
        if step == "merge":
            return format_reference_date(
                parse_reference_date(first) - timedelta(days=1)
            )
        return last
    return None


#: How many of the most recent commits of the historical database
#: :func:`committed_steps` looks at.
#:
#: The tags it looks for are those of a date that a previous run left applied
#: in part, and such a date is the one the table was written by last: the
#: update applies one date at a time and writes nothing else to the table
#: between them, so a date contributes the tag of its merge, the merge, an
#: append and, on the day of the week the compaction falls on, an
#: ``OPTIMIZE``. A handful of commits is
#: therefore enough, and the window is set well above that handful rather
#: than at it.
#:
#: What the window is for is the cost. Asked for the whole log, Delta reads
#: every commit file in it, and the log of the historical database grows by
#: those few commits for every date applied. A run that builds the history
#: from the start of the sample applies some hundreds of dates and would read
#: a log of some thousands of commit files once per date, so the reading of
#: the log alone would grow with the square of the dates applied. Within a
#: window it is a fixed cost per date.
RESUME_COMMITS = 50


def committed_steps(spark, ref, datadt):
    """Return the versions at which the steps of ``datadt`` were committed.

    The update of one reference date is three commits -- the tag that begins
    its merge, the merge, and an append -- followed by the watermark in a
    table of its own. A run that dies between them leaves the watermark
    behind, and the next run starts the same date again. What it must then do
    depends on what was committed, which the tags of the commits tell; see
    :func:`upsert_from_bronze_daily`. Only the commits since the table was
    last written from scratch count, so a history built again does not inherit
    the tags of the one it replaced.

    Only the most recent commits are looked at, as many as
    :data:`RESUME_COMMITS` names, because a date applied in part is the one
    the table was written by last.

    Returns
    -------
    dict
        Maps ``'merge'`` to the version of the commit tagged ``merge`` -- the
        tag that begins the merge, or the merge itself in a history written
        before the two were separate commits -- and ``'append'`` to the
        version of the append, for each of them that was committed, and
        ``'current'`` to the version the table is at.
    """
    wanted = {commit_tag(datadt, step): step for step in ("merge", "append")}
    commits = tagged_commits(spark, ref, limit=RESUME_COMMITS)
    found = {"current": commits[0][0]}
    for version, tag in commits:
        step = wanted.get(tag)
        if step is not None:
            found.setdefault(step, version)
    return found


def span_in_flight(spark, ref, after):
    """The dates the table was last written by, where the watermark is behind them.

    A run that dies once the merge of a batch has begun, or after its append
    but before the watermark, leaves the watermark at ``after`` and the table
    written by the dates past it. The next run has to apply exactly those dates as one
    batch again, whatever batch size it was asked for, because only a batch
    with the same label finds the commits it is resumed by; see
    :func:`committed_steps`. Planned under another label, a batch would read
    the table as the merge left it and insert the versions that merge had
    replaced a second time.

    Only the most recent commit of this module is looked at, within the
    window of :data:`RESUME_COMMITS`, because the update writes nothing else
    to the table between the commits of one batch and those of the next.

    Parameters
    ----------
    spark: pyspark.sql.session.SparkSession
        An open Spark session.
    ref:
        Where the table lives.
    after: datetime.date
        The watermark.

    Returns
    -------
    tuple of datetime.date or None
        The first and the last date of the batch, or ``None`` where the table
        was last written by dates the watermark already covers.
    """
    for _, tag in tagged_commits(spark, ref, limit=RESUME_COMMITS):
        parsed = _parse_tag(tag)
        if parsed is None:
            continue
        first, last, step = parsed
        if step not in ("merge", "append"):
            return None
        last = parse_reference_date(last)
        if last <= after:
            return None
        return parse_reference_date(first), last
    return None


def finished_files(config_path):
    """The names of the files the Bronze layer has been built from."""
    path = common.path_landing_finished(config_path)
    return os.listdir(path) if os.path.isdir(path) else []


def quarantined_files(config_path):
    """The names of the files that were set aside instead of being imported."""
    path = common.path_landing_error(config_path)
    return os.listdir(path) if os.path.isdir(path) else []


def reference_dates_to_apply(config_path, after):
    """The reference dates that have to be applied after ``after``, in order.

    The dates are taken from the landing zone as well as from the Bronze
    layer. A day whose delta file was quarantined has no Bronze partition at
    all, and taking the dates from the Bronze layer alone would pass over it
    and apply the day after it, which moves the watermark beyond a day whose
    records can then never be applied: the update only ever looks at dates
    after the watermark.
    """
    dates = set(dltins_reference_dates(config_path))
    for name in finished_files(config_path) + quarantined_files(config_path):
        parsed = parse_file_name(name)
        if parsed is not None and parsed["kind"] == "DLTINS":
            dates.add(parsed["date"])
    # The days the landing zone last saw the register list. A day whose files
    # never arrived leaves no trace in the data lake at all, and applying the
    # days after it would move the watermark past it for good.
    dates.update(
        parse_reference_date(day)
        for day in read_landing_state(config_path)["published"]
    )
    return sorted(d for d in dates if d > after)


def moved_back_to(state):
    """The earlier full file the history has to be built again from, if any.

    The landing zone records two dates: the full file it downloads the delta
    files after, under ``full_sample``, and the one the Silver layer built the
    history from, under ``history_from``; see
    :func:`fincommons.firds.landing.read_landing_state`. They are the same
    date until a run is asked to start the history before the full file it
    was built from and the landing zone moves the start back to an earlier
    one, which is the case this reports.

    Returns ``None`` where the two agree, where the landing zone has recorded
    neither -- a data lake filled by hand -- and where the full file the
    history was built from is not recorded, since nothing can then be
    concluded from the one date that is. It also returns ``None`` where the
    landing zone records a *later* full file than the history was built from:
    that is the ordinary state of a lake whose history reaches further back
    than the sample the landing zone last listed, and the delta files between
    the two have been applied to the history already.

    Parameters
    ----------
    state: dict
        What the landing zone knows, from
        :func:`fincommons.firds.landing.read_landing_state`.
    """
    listed = state["full_sample"]
    started = state["history_from"]
    if listed is None or started is None:
        return None
    wanted = listed.get("date")
    if wanted is None or wanted >= started:
        return None
    return wanted


def _partition_holds_records(config_path, datadt):
    """Whether the Bronze partition of ``datadt`` holds a file.

    The Bronze layer creates the partition of a delta file that carries no
    records as an empty directory, so that the date is known to have been
    imported. Such a date has nothing to apply.
    """
    # dltins_partitions names the folders that hold the date, so the partition
    # itself has to be joined on: walking the folder would find the files of
    # every other date in it and call an empty partition full.
    return any(
        name.endswith(".parquet")
        for folder in dltins_partitions(config_path, datadt)
        for _, _, names in os.walk(os.path.join(folder, PARTITION_PREFIX + datadt))
        for name in names
    )


def update_from_bronze_to_silver_main(spark, config_path,
                                      compact=COMPACT_WEEKLY, batch=1):
    """Update the historical FIRDS database from the Bronze layer.

    The function initialises the database from the full file if it does not
    exist yet, and then applies every delta file that is newer than the state
    recorded in the metadata, one reference date at a time and in chronological
    order. The order matters: a delta file states what changed since the
    previous one, so applying them out of order would attribute the wrong
    validity periods to the versions.

    A reference date is only applied once every part of its delta file is in
    the finished folder of the landing zone. The first date that is not
    complete stops the update: the dates before it are applied, it and the
    ones after it are not, and the function raises. Applying past it would move
    the watermark beyond it, and its missing records could then never be
    applied.

    The history is also built again where a run of the landing zone has been
    asked to start it before the full file it stands on and has moved the
    start back to an earlier one; see
    :func:`fincommons.firds.landing.update_landing_import` and
    :func:`moved_back_to`. That full file and the delta files between it and
    the one the history was built from are all older than the watermark, so
    there is no applying them: the history has to start from the earlier full
    file, and every delta file since is then applied to it as usual. The
    rebuild replaces the database in one transaction, so a reader sees either
    the history as it stood or the one built from the earlier full file.

    Parameters
    ----------
    spark: pyspark.sql.session.SparkSession
        An open Spark session.
    config_path: str
        Path to the configuration file, where paths are specified. This must be
        a yaml-file.
    compact: str or int, optional
        How often the historical database is compacted while the dates are
        applied.

        :data:`COMPACT_WEEKLY`, the default, compacts on the delta file of
        each Friday, which is what the daily job has always done and what a
        run that names nothing gets. A whole number *n* compacts after every
        *n* dates the run applied records for. :data:`COMPACT_NEVER` does not
        compact at all and leaves it to the caller.

        The argument exists because the cost of a compaction follows the size
        of the history rather than the number of dates since the last one; see
        :func:`compact_silver_main`. A daily run applies one date and pays
        that cost once a week, which is the trade deletion vectors are there
        to make. A backfill applies the dates of months or years in one run,
        and the weekly cadence then rewrites a growing history once per week
        of the period being built -- some forty times over a year -- for a
        clustering that the end of the run would have given it once.

        A backfill is therefore the case for naming something here, and what
        it wants is a cadence loose enough that the rewrites are few and tight
        enough that the merges are not left reading a history whose deleted
        rows have been accumulating for months. Which is the right figure is a
        property of the machine and of the period, not something this function
        can know, so it is asked for rather than guessed; what the run must
        not do is end uncompacted, so a run that names
        :data:`COMPACT_NEVER` or a cadence its last date did not fall on is
        expected to call :func:`compact_silver_main` when it is done.

        Where dates are applied in batches, the compaction is made after a
        batch that holds a date the cadence falls on, and so at most once per
        batch.
    batch: int, optional
        How many dates are applied together, one by default.

        Each date applied on its own is a plan, a merge and an append, and the
        plan and the merge each read the whole history to find the versions
        in force that the date's records meet, however few those are. A
        backfill pays those two reads once per date. Applied together, the
        records of several dates are planned as one delta file would be --
        :func:`fincommons.firds.history.prepare_incoming` chains the records
        an instrument receives in order, across the files as within one --
        and the history is read twice per batch instead. The history that
        results is the one the dates build applied one after another.

        A batch holds only dates whose delta file carries records. It ends
        early before a date whose file held none, which is passed as before,
        and before a date the update stops at, so that the dates before it
        are applied. A batch is committed as one merge and one append, tagged
        with its first and last date, and a run that died within one resumes
        that same batch whatever size it is then given. Batches are refused
        where a delta file begins a version before one an earlier file of the
        batch began, which applied one after another is refused too; see
        :func:`fincommons.firds.history.check_file_order`.

        What a batch costs is the size of the records it plans, which are held
        in memory for the plan, so the figure is a property of the machine as
        the cadence of ``compact`` is. Twenty delta files of October 2026 are
        about 26 million records and 3.6 GB of cache. A batch too large for
        the heap first slows down, as the session spends its time collecting
        garbage, and only then runs out of memory. A daily run has one date to
        apply and gains nothing from a larger figure.

    Raises
    ------
    ValueError
        If ``compact`` names neither of the two cadences nor a whole number of
        dates of at least one, or if ``batch`` is not a whole number of at
        least one.
    """
    compact = _checked_compaction(compact)
    batch = _checked_batch(batch)
    with pipeline_run(
        logger,
        "update_from_bronze_to_silver_main",
        module="firds",
        layer="silver",
        table="MAIN",
        config_path=config_path,
        compact=compact,
        batch=batch,
    ) as outcome:
        _update_from_bronze_to_silver_main(
            spark, config_path, outcome, compact, batch
        )


def _checked_batch(batch):
    """Return ``batch`` where it is a whole number of dates, and raise where not.

    ``True`` is refused although it is an :class:`int`, for the reason
    :func:`_checked_compaction` refuses it: it reads as "yes, batch" and would
    mean batches of one date, which is not batching at all.
    """
    if isinstance(batch, bool) or not isinstance(batch, int) or batch < 1:
        raise ValueError(
            f"batch is {batch!r}; it names how many dates are applied "
            "together, which is a whole number of at least one."
        )
    return batch


def _update_from_bronze_to_silver_main(spark, config_path, outcome,
                                       compact=COMPACT_WEEKLY, batch=1):
    """Do the work of :func:`update_from_bronze_to_silver_main`."""

    state = read_landing_state(config_path)
    moved = moved_back_to(state)

    # Whether the database exists is asked directly rather than inferred from a
    # read failing. Catching every exception here would treat a permission
    # problem or an unreadable transaction log as an empty database, and the
    # next step overwrites the history from the full file.
    if not common.delta_table_exists(spark, common.ref_silver_main(config_path)):
        logger.info(
            "Initialising historical database",
            extra=context(module="firds", layer="silver", table="MAIN"),
        )
        initialise_firds_database(spark, config_path)
        state = read_landing_state(config_path)
    elif moved is not None:
        # A run of the landing zone was asked to start the history before the
        # full file it was built from and moved it back to an earlier one; see
        # :func:`fincommons.firds.landing.update_landing_import`. That full
        # file and the delta files between it and the one the history stands
        # on are all older than the watermark, so the update would pass over
        # every one of them and report that there was nothing to do. The
        # history is built again from the earlier full file instead, which is
        # the only way its records reach it.
        logger.warning(
            "The start of the history was moved back, so it is built again "
            "from the earlier full file",
            extra=context(
                module="firds", layer="silver", table="MAIN",
                datadt=moved, started=state["history_from"],
            ),
        )
        initialise_firds_database(spark, config_path)
        state = read_landing_state(config_path)
    elif state["full_sample"] is not None and state["history_from"] is None:
        # Which full file the history was built from is not recorded, so a
        # run that moves the start back cannot be noticed and the history
        # would quietly stay where it is. The log of the historical database
        # is no substitute: the commit that names the full file is cleaned out
        # once it is older than the log retention.
        logger.warning(
            "The full file the history was built from is not recorded, so a "
            "start date moved back cannot be noticed. Record it with "
            "fincommons.firds.record_history_from(config_path, day)",
            extra=context(
                module="firds", layer="silver", table="MAIN",
                datadt=state["full_sample"].get("date"),
            ),
        )

    recorded = common.get_metadata_maxdate(spark, config_path, "MAIN")

    if recorded is None:
        # The history is written before the watermark, so a run that died
        # between the two leaves a database whose watermark is missing. The
        # commits of the history name the reference dates they applied, which
        # is enough to put it back.
        recorded = watermark_from_commits(
            spark, common.ref_silver_main(config_path)
        )
        if recorded is not None:
            logger.warning(
                "The watermark was missing and has been recovered from the "
                "commits of the historical database",
                extra=context(
                    module="firds", layer="silver", table="MAIN", datadt=recorded
                ),
            )
            common.update_metadata_maxdate(
                spark, config_path, table="MAIN", maxdate=recorded
            )

    if recorded is None:
        raise RuntimeError(
            "The historical database exists but carries no watermark, so there "
            "is no way to tell which delta files have already been applied. "
            "Record the reference date the database was last built up to with "
            "fincommons.firds.common.update_metadata_maxdate(spark, "
            "config_path, table='MAIN', maxdate=<date>) before updating."
        )

    maxdate = parse_reference_date(recorded)

    # A database that holds the amounts as doubles cannot take the decimals
    # the Bronze layer is read as. Such a database is rewritten with decimals
    # here; one that already holds decimals is left alone.
    migrate_silver_main_to_decimal(spark, config_path)

    # A delta file that ESMA published after its own day had been settled.
    # Where the history has already been built past that day, its records are
    # not in it and applying the days after it would not put them there. The
    # record is the one read above, which is the one a history built again in
    # the meantime has already had its days taken off.
    passed = sorted(
        day for day in state["late"] if parse_reference_date(day) <= maxdate
    )
    if passed:
        outcome["blocked"] = passed[0]
        raise RuntimeError(
            "The delta file of "
            + ", ".join(passed)
            + " was published after the history had been built past that day, "
            "so its records are missing from the history. Rebuild the history "
            "from that day, or accept the gap with "
            "fincommons.firds.clear_late_day(config_path, day) before "
            "updating again."
        )

    periods = reference_dates_to_apply(config_path, after=maxdate)

    if len(periods) == 0:
        outcome["periods"] = 0
        logger.warning(
            "Nothing to update, consider updating the Bronze layer",
            extra=context(
                module="firds", layer="silver", table="MAIN", datadt=recorded
            ),
        )
        return

    finished = finished_files(config_path)
    in_bronze = set(dltins_reference_dates(config_path))
    outcome["periods"] = 0
    outcome["empty"] = 0
    outcome["compactions"] = 0

    # A batch a previous run left half-committed is applied again as the same
    # batch, whatever size this run was given; see span_in_flight.
    in_flight = span_in_flight(spark, common.ref_silver_main(config_path), maxdate)
    if in_flight is not None:
        logger.warning(
            "The dates the historical database was last written by are past "
            "the watermark, so they are applied again as the batch they were",
            extra=context(
                module="firds", layer="silver", table="MAIN",
                datadt=format_reference_date(in_flight[1]),
                first=format_reference_date(in_flight[0]),
            ),
        )

    pending = []

    def apply_pending():
        """Apply the dates gathered so far as one batch."""
        if not pending:
            return
        if (
            in_flight is not None
            and pending[0] <= in_flight[1]
            and (pending[0], pending[-1]) != in_flight
        ):
            raise RuntimeError(
                "A previous run left the dates "
                f"{format_reference_date(in_flight[0])} to "
                f"{format_reference_date(in_flight[1])} applied in part, but "
                "the dates to apply no longer begin and end there, so they "
                "cannot be resumed as the batch they were. The Bronze layer "
                "or the landing zone has changed since; the history is not "
                "updated further until the dates are back as they were."
            )
        dates = [format_reference_date(day) for day in pending]
        # One partition at a time, and only once the date is known to be
        # there. Reading the whole folder would put files written with
        # different vintages of the XML schema under one schema, and reading
        # it before the checks below would fail with a complaint about the
        # schema of a folder that holds no file yet, which says nothing about
        # what is actually missing.
        bronze = functools.reduce(DataFrame.unionByName, [
            read_dltins_partition(
                spark, config_path, datadt, records=history.ACTION_TYPES
            )
            for datadt in dates
        ])
        upsert_from_bronze(
            spark=spark, bronze=bronze, config_path=config_path, dates=dates
        )

        applied = outcome["periods"]
        outcome["periods"] += len(pending)

        # Cluster the files written since the last compaction, at the cadence
        # the caller asked for. Only half of what this does is incremental,
        # and the other half rewrites most of the history, which is why the
        # cadence is an argument and why a backfill has one to choose; see
        # compact_silver_main and the compact argument of
        # update_from_bronze_to_silver_main. A batch is compacted after at
        # most once, where any of its dates is one the cadence falls on.
        if any(
            _compaction_is_due(compact, day, applied + position)
            for position, day in enumerate(pending, start=1)
        ):
            compact_silver_main(spark, config_path)
            outcome["compactions"] += 1

        outcome["datadt"] = dates[-1]
        # The landing zone cannot read the watermark of the historical
        # database and needs to know how far it stands, so that it can tell a
        # file for a day still to come from one for a day left behind.
        record_applied_through(config_path, dates[-1])
        for datadt in dates:
            if datadt in state["late"]:
                # It arrived late but still before the history reached its day.
                clear_late_day(config_path, datadt)
        pending.clear()

    def stop(datadt, message):
        """Apply the dates before ``datadt`` and refuse to go past it."""
        if in_flight is not None and parse_reference_date(datadt) <= in_flight[1]:
            # The batch left half-committed cannot be applied in part: a
            # batch under another label would not find the commits it is
            # resumed by.
            outcome["blocked"] = datadt
            raise RuntimeError(
                message + " It lies within the dates "
                f"{format_reference_date(in_flight[0])} to "
                f"{format_reference_date(in_flight[1])}, which a previous run "
                "left applied in part and which are resumed as one batch, so "
                "none of them is applied until it is resolved."
            )
        apply_pending()
        outcome["blocked"] = datadt
        raise RuntimeError(message)

    for d in periods:
        datadt = format_reference_date(d)
        missing = missing_parts(finished, "DLTINS", d)
        if missing:
            stop(datadt, (
                f"The delta file of {datadt} is incomplete, missing "
                f"{', '.join(missing)}. The history has been built up to the "
                f"day before and is not updated further until the missing "
                f"parts have been imported into the Bronze layer."
            ))
        if d not in in_bronze:
            stop(datadt, (
                f"Every part of the delta file of {datadt} has been imported, "
                "but the Bronze layer holds no partition for it, not even an "
                "empty one. A partition has gone missing; the history is not "
                "updated further until it is back, or until the watermark is "
                "moved past this date by hand."
            ))
        if not _partition_holds_records(config_path, datadt):
            if in_flight is not None and d <= in_flight[1]:
                stop(datadt, (
                    f"The delta file of {datadt} holds no records, but it "
                    "did when the dates around it were last applied."
                ))
            # The file of that date carried no records. There is nothing to
            # apply, and the date is passed rather than left to be applied
            # again on the next run, once the dates before it are.
            apply_pending()
            outcome["empty"] += 1
            logger.warning(
                "The delta file of this date held no records, nothing to apply",
                extra=context(
                    module="firds", layer="silver", table="MAIN", datadt=datadt
                ),
            )
            common.update_metadata_maxdate(
                spark, config_path, table="MAIN", maxdate=datadt
            )
            outcome["datadt"] = datadt
            record_applied_through(config_path, datadt)
            if datadt in state["late"]:
                clear_late_day(config_path, datadt)
            continue

        pending.append(d)
        if in_flight is not None and d <= in_flight[1]:
            # The batch left half-committed ends where it ended before.
            if d == in_flight[1]:
                apply_pending()
        elif len(pending) == batch:
            apply_pending()

    apply_pending()


def declare_silver_main_layout(spark, config_path):
    """Declare how the historical database lays its files out.

    The table is clustered by the instrument key rather than partitioned by
    trading venue. Partitioning by ``trading_venue`` puts the table into one
    directory per venue, which is far too fine a grain for its size -- the
    partitions average well under a megabyte -- and it buys no pruning, because
    a delta file touches most venues at once and the merge therefore reads
    every partition anyway. What it does buy is a file per (writing task,
    venue) pair on every append, so the table grows thousands of files of a
    few kilobytes a day and every later merge has to open all of them.

    Clustering keeps the columns of the merge condition together in the same
    files without cutting the table into directories, so the statistics of a
    file can rule it out. The clustering key is :data:`history.KEY_COLUMNS`
    itself, so that it cannot drift away from the condition the merges are
    written with. ``optimizeWrite`` sizes the files of the writes that follow,
    which is what keeps a small delta file from arriving as several hundred of
    them.

    Deletion vectors keep the daily merge from rewriting the history. Without
    them a merge rewrites every file it touches in full, and since a delta file
    touches instruments all over the table, that is every file: applying one
    that changes 172 versions copies all 17 million rows of the history and
    takes 54 seconds. With them the merge marks the changed rows as deleted in
    a small side file and writes only the new versions, which takes 15 seconds
    on the same file, and the cost follows the size of the file rather than that
    of the history. The weekly ``OPTIMIZE`` rewrites the files whose deleted
    rows have accumulated. Enabling them raises the reader version of the
    table to 3, so a reader outside Spark needs deletion-vector support.

    The statements are idempotent, so the function can be called again on a
    database that already carries the layout.

    Parameters
    ----------
    spark: pyspark.sql.session.SparkSession
        An open Spark session.
    config_path: str
        Path to the configuration file, where paths are specified. This must be
        a yaml-file.
    """
    table = common.sql_table(common.ref_silver_main(config_path))
    clustering = ", ".join(history.KEY_COLUMNS)

    spark.sql(f"ALTER TABLE {table} CLUSTER BY ({clustering})")
    spark.sql(
        f"ALTER TABLE {table} SET TBLPROPERTIES "
        "('delta.autoOptimize.optimizeWrite' = 'true', "
        "'delta.enableDeletionVectors' = 'true')"
    )


#: The size the weekly compaction aims at for a file of the historical
#: database, in bytes.
#:
#: Delta aims at a gigabyte, and a table left at that was found to hold files
#: of that size beside the small ones of the days since the last compaction. A
#: gigabyte is eight times ``spark.sql.files.maxPartitionBytes``, so a read of
#: such a file is split only as far as its row groups allow, and one task's
#: share of the plan of a day then unrolls to several hundred megabytes --
#: enough for the cache of the plan not to fit in the storage memory of a
#: session that has plenty, which is reported as a file that could not be
#: cached and spills to disk instead.
#:
#: The size is the one :data:`fincommons.layout.TARGET_FILE_SIZE` states for
#: the Parquet tables and for the same reason: large enough that opening a
#: file costs little against reading it, small enough that a few hundred
#: megabytes are still read by several tasks at once. It is stated again here
#: because a Delta table is sized through ``OPTIMIZE`` rather than through
#: that module, and the two mechanisms are free to part company.
OPTIMIZE_FILE_SIZE = 128 * 1024 * 1024

#: The settings :func:`compaction_file_size` holds. ``maxFileSize`` is what a
#: bin is filled to; ``minFileSize`` is which files are eligible for a bin at
#: all.
OPTIMIZE_SIZE_CONFS = (
    "spark.databricks.delta.optimize.maxFileSize",
    "spark.databricks.delta.optimize.minFileSize",
)


@contextlib.contextmanager
def compaction_file_size(spark, size=OPTIMIZE_FILE_SIZE):
    """Hold the session at ``size`` for the files a compaction writes.

    Open-source Delta takes the size from the session and not from the table.
    ``delta.targetFileSize``, which would record it on the table itself, is a
    property of Databricks' Delta and this one refuses it outright -- it
    validates every ``delta.`` property and raises ``DELTA_UNKNOWN
    CONFIGURATION`` for one it does not know -- so there is nowhere on the
    table to put it. The settings are therefore put in place around the
    compaction and restored afterwards, so that a session shared with other
    tables is left as it was found rather than having this table's layout
    imposed on it: a setting the session carried keeps its value, and one it
    did not carry is unset again rather than being left at this size or at
    Delta's.

    Both settings are needed. Left at Delta's gigabyte, ``minFileSize`` makes
    every file below a gigabyte eligible, so each run would rewrite files it
    had already compacted towards the smaller maximum; set to the same size,
    only the files below it are binned and the ones already at it are left
    alone.

    Note that this says what a compaction writes from now on and nothing about
    what is already written: a file at or above ``size`` is not eligible, so
    the gigabyte files a table accumulated under the old setting stay as they
    are until something rewrites them, such as the history being built again.

    Parameters
    ----------
    spark: pyspark.sql.session.SparkSession
        An open Spark session.
    size: int
        The size in bytes, :data:`OPTIMIZE_FILE_SIZE` by default.
    """
    with _held_settings(spark, {key: size for key in OPTIMIZE_SIZE_CONFS}):
        yield


@contextlib.contextmanager
def _held_settings(spark, settings):
    """Put ``settings`` in place on the session and restore it afterwards.

    A setting the session carried keeps its value, and one it did not carry is
    unset again, also when the body raises.
    """
    # Read with a default rather than bare, because that is what distinguishes
    # a setting the session carries from one that merely resolves to Delta's
    # own default. A bare read raises for a setting that is not there, but
    # only until Delta's configuration object has been initialised in the JVM
    # -- the first Delta write does it -- after which it answers with the
    # default instead and the two cannot be told apart. Restoring that default
    # as though the session had asked for it would pin the value of the Delta
    # in use into the session and hide a later one's.
    previous = {key: spark.conf.get(key, None) for key in settings}
    for key, value in settings.items():
        spark.conf.set(key, str(value))
    try:
        yield
    finally:
        for key, value in previous.items():
            if value is None:
                spark.conf.unset(key)
            else:
                spark.conf.set(key, value)


#: The size a row group of the historical database is filled to, in bytes.
#:
#: A row group is the unit a Parquet reader holds in memory: each column of it
#: is read as one chunk, and a chunk is allocated in one piece. Parquet's own
#: default of 128 megabytes is a limit on the buffered size of the group, which
#: the history's text columns more than triple once read -- the compaction of
#: the main FIRDS lake wrote groups of 2.7 million rows, 380 megabytes read,
#: whose ``full_name`` alone came to 136 megabytes. Eight tasks reading such
#: groups at once exhausted a driver of 14 gigabytes on the first batch of a
#: run, since allocations of that size need contiguous room on the heap and
#: fail on a fragmented one with most of it free. A quarter of the default
#: keeps the largest chunk to some 35 megabytes, while a file of
#: :data:`OPTIMIZE_FILE_SIZE` still holds few enough groups for its footer to
#: cost nothing.
ROW_GROUP_SIZE = 32 * 1024 * 1024

#: The setting :func:`row_group_size` holds. Spark copies the settings of the
#: session into the Hadoop configuration a write is made with, so Parquet
#: finds it there, for a Delta append, MERGE and OPTIMIZE alike.
ROW_GROUP_SIZE_CONF = "parquet.block.size"


@contextlib.contextmanager
def row_group_size(spark, size=ROW_GROUP_SIZE):
    """Hold the session at ``size`` for the row groups the writes write.

    Delta has no property that records the size on the table, so it is held
    on the session around every write to the historical database and restored
    afterwards, as :func:`compaction_file_size` does for the size of a file.
    It says what is written from now on: the groups already written keep
    their size until a compaction rewrites their file.

    Parameters
    ----------
    spark: pyspark.sql.session.SparkSession
        An open Spark session.
    size: int
        The size in bytes, :data:`ROW_GROUP_SIZE` by default.
    """
    with _held_settings(spark, {ROW_GROUP_SIZE_CONF: size}):
        yield


def compact_silver_main(spark, config_path):
    """Cluster and compact the files of the historical database.

    Two things at once, and only one of them is incremental. The clustering
    takes the files that have arrived since the previous compaction and leaves
    the ones it has already clustered alone. The rewriting does not: the table
    carries deletion vectors, so the compaction also rewrites the files in
    which the rows the merges marked deleted have accumulated, and a delta
    file touches instruments all over the table, so that is most of it.
    Measured on a history of 17 million versions it took 87 seconds and
    rewrote all 17 million rows.

    The cost therefore follows the size of the history and not the number of
    dates applied since the last compaction, which is what makes the cadence
    worth choosing rather than fixing: a run that applies one date pays it
    once a week, and a backfill that applies three hundred would pay it some
    forty times over a history that is growing the whole while. See the
    ``compact`` argument of :func:`update_from_bronze_to_silver_main`.

    Leaving it undone has a cost of its own, which is why a backfill wants a
    compaction at the end rather than none at all. The rows the merges mark
    deleted stay in the files they were written to until something rewrites
    them, and every later merge reads those files to find the versions in
    force. A history left uncompacted is read with its deleted rows still in
    it, and the files a day appends are never binned into the 128 megabytes
    :data:`OPTIMIZE_FILE_SIZE` names.

    The files are sized to :data:`OPTIMIZE_FILE_SIZE` rather than to Delta's
    gigabyte; see :func:`compaction_file_size`. Their row groups are held at
    :data:`ROW_GROUP_SIZE`; see :func:`row_group_size`.

    Parameters
    ----------
    spark: pyspark.sql.session.SparkSession
        An open Spark session.
    config_path: str
        Path to the configuration file, where paths are specified. This must be
        a yaml-file.
    """
    logger.info(
        "Compacting the historical database",
        extra=context(module="firds", layer="silver", table="MAIN"),
    )
    table = common.delta_table(spark, common.ref_silver_main(config_path))
    with compaction_file_size(spark), row_group_size(spark):
        table.optimize().executeCompaction()


#: How long the files a version no longer needs are kept, in hours, by
#: default. It is Delta's own default, ``delta.deletedFileRetentionDuration``,
#: so a week of the history can still be read as it stood.
VACUUM_RETENTION_HOURS = 168

#: The setting with which Delta refuses a retention below the table's own.
#: :func:`vacuum_silver_main` lifts it, for the vacuum alone, where it is
#: asked for a shorter one.
RETENTION_CHECK_CONF = "spark.databricks.delta.retentionDurationCheck.enabled"


def vacuum_silver_main(spark, config_path, retention_hours=VACUUM_RETENTION_HOURS):
    """Delete the files of the historical database no recent version reads.

    Nothing the history holds is removed. A merge marks the versions it closes
    in deletion vectors, a compaction rewrites the files those have
    accumulated in, and both leave behind the files they replaced, which only
    the versions of the table before them still read. Those files stay until
    they are vacuumed, so the table on disk grows with every merge and every
    compaction while the history in it grows only with the records: the main
    FIRDS lake built from 27 December 2025 to 17 November 2026 took 39
    gigabytes for 261 million versions.

    What a vacuum costs is time travel: a version of the table older than
    ``retention_hours`` can no longer be read. The default keeps a week, as
    Delta does. A backfill wants less, since every file it replaced is only
    hours old and the default frees none of them; ``retention_hours=0``
    keeps the current version alone.

    A batch whose merge is committed and whose append is not is resumed from
    the version before that merge (see :func:`upsert_from_bronze`), which is
    the version a short retention removes. The vacuum is therefore refused
    while the most recent commit of the update is such a merge; the update
    run again completes the batch, and the vacuum can follow it.

    A retention below a week must not run while an update is writing to the
    table, since the update reads the version it started from to the end.

    Parameters
    ----------
    spark: pyspark.sql.session.SparkSession
        An open Spark session.
    config_path: str
        Path to the configuration file, where paths are specified. This must be
        a yaml-file.
    retention_hours: int or float
        How old a file no longer needed has to be for it to be deleted,
        :data:`VACUUM_RETENTION_HOURS` by default.
    """
    retention_hours = _checked_retention(retention_hours)
    ref = common.ref_silver_main(config_path)

    for _, tag in tagged_commits(spark, ref, limit=RESUME_COMMITS):
        parsed = _parse_tag(tag)
        if parsed is None:
            continue
        first, last, step = parsed
        if step == "merge":
            raise RuntimeError(
                f"The batch {first}..{last} has its merge committed and not its "
                "append, and it is resumed from the version before that merge. "
                "Run update_from_bronze_to_silver_main to complete it before "
                "vacuuming the historical database."
            )
        break

    logger.info(
        "Vacuuming the historical database",
        extra=context(
            module="firds", layer="silver", table="MAIN",
            retention_hours=retention_hours,
        ),
    )
    settings = {}
    if retention_hours < VACUUM_RETENTION_HOURS:
        settings[RETENTION_CHECK_CONF] = "false"
    with _held_settings(spark, settings):
        common.delta_table(spark, ref).vacuum(retention_hours)


def _checked_retention(retention_hours):
    # A bool is an int to Python, and True would be a retention of one hour.
    if isinstance(retention_hours, bool) or not isinstance(
        retention_hours, (int, float)
    ):
        raise TypeError(
            f"retention_hours must be a number of hours, not {retention_hours!r}"
        )
    if retention_hours < 0:
        raise ValueError(
            f"retention_hours must not be negative, not {retention_hours!r}"
        )
    return retention_hours


def _compaction_is_due(compact, day, applied):
    """Whether the date just applied is one the run compacts after.

    ``applied`` counts the dates this run has applied records for, the one
    just applied included, so that a cadence given as a number counts the
    dates that wrote something rather than the days of the calendar. A date
    whose delta file held no records writes nothing and leaves nothing to
    compact.
    """
    if compact == COMPACT_NEVER:
        return False
    if compact == COMPACT_WEEKLY:
        return day.weekday() == COMPACTION_WEEKDAY
    return applied % compact == 0


def _checked_compaction(compact):
    """Return ``compact`` where it names a cadence, and raise where it does not.

    ``True`` is refused although it is an :class:`int`, because it reads as
    "yes, compact" and would mean compacting after every single date, which is
    the most expensive cadence there is and the opposite of what the caller
    that wrote it meant.
    """
    if compact in (COMPACT_WEEKLY, COMPACT_NEVER):
        return compact
    if isinstance(compact, bool) or not isinstance(compact, int) or compact < 1:
        raise ValueError(
            f"compact is {compact!r}; it names the cadence the historical "
            f"database is compacted at, which is {COMPACT_WEEKLY!r} for the "
            f"delta file of each Friday, {COMPACT_NEVER!r} for not at all "
            "while the dates are applied, or a whole number of applied dates."
        )
    return compact


def migrate_silver_main_to_decimal(spark, config_path):
    """Rewrite a historical database that carries its amounts as doubles.

    The money and rate fields of the database are the ``decimal`` types of
    :data:`DECIMAL_COLUMNS`, the types the Bronze layer is read as. Where the
    main table holds any of them as ``double``, the daily update cannot append
    to it, and Delta cannot widen a ``double`` column into a ``decimal`` one in
    place. The table is therefore read, those columns are cast, and the result
    is written back over it once, in one transaction; a reader sees the table
    before the rewrite or after it, never a part of either.

    An overwrite starts the history of the table afresh as far as
    :func:`tagged_commits` is concerned, so the rewrite carries the watermark
    in a tag of its own, from which :func:`watermark_from_commits` recovers it
    as it would from the append of that date. It also replaces what the table
    declares about itself, so the layout is declared again afterwards.

    Nothing is written where a value would not fit its ``decimal``: the cast
    would turn it into a null, or raise under ANSI mode, and the loss of an
    amount is not something to find out about later. Nor is anything written
    while the update of a date stands half-committed, since the rewrite would
    drop the tags it is resumed by.

    Parameters
    ----------
    spark: pyspark.sql.session.SparkSession
        An open Spark session.
    config_path: str
        Path to the configuration file, where paths are specified. This must be
        a yaml-file.

    Returns
    -------
    bool
        Whether the table was rewritten. A database that already carries the
        ``decimal`` types is left alone, so the function can be called on
        every run.
    """
    ref = common.ref_silver_main(config_path)
    table = common.read_delta(spark, ref)
    types = dict(table.dtypes)
    stale = {
        column: wanted
        for column, wanted in DECIMAL_COLUMNS.items()
        if column in types and types[column] != wanted
    }
    if not stale:
        return False

    tags = [
        tag for _, tag in tagged_commits(spark, ref)
        if tag and tag.startswith(COMMIT_TAG_PREFIX + ":")
    ]
    if tags and tags[0].endswith(":merge"):
        raise RuntimeError(
            "The historical database carries its amounts as doubles and has to "
            "be rewritten as decimals, but the update of "
            f"{tags[0].split(':')[1]} stands half-committed. Rewriting now "
            "would drop the tags that update is resumed by; finish it with the "
            "code that started it first."
        )

    watermark = (
        common.get_metadata_maxdate(spark, config_path, "MAIN")
        or watermark_from_commits(spark, ref)
    )

    # try_cast rather than cast: a value that does not fit comes back null
    # under either setting of ANSI mode, so the count below finds it.
    cast = {
        column: func.expr(f"try_cast(`{column}` AS {wanted})")
        for column, wanted in stale.items()
    }
    lost = table.agg(*[
        func.count(func.when(func.col(column).isNotNull() & cast[column].isNull(), 1))
        .alias(column)
        for column in stale
    ]).first().asDict()
    lost = {column: n for column, n in lost.items() if n}
    if lost:
        raise RuntimeError(
            "The historical database was not rewritten as decimals, because "
            "some of its values do not fit the decimal type of their column: "
            + ", ".join(
                f"{n} in {column} ({stale[column]})" for column, n in lost.items()
            )
            + "."
        )

    migrated = table.select(*[
        cast[column].alias(column) if column in cast else func.col(column)
        for column in table.columns
    ])
    options = {"overwriteSchema": "true"}
    if watermark is not None:
        options["userMetadata"] = commit_tag(watermark, "decimal")
    with row_group_size(spark):
        common.write_delta(migrated, ref, options=options)
    declare_silver_main_layout(spark, config_path)

    logger.warning(
        "The historical database has been rewritten with decimal amounts",
        extra=context(
            module="firds",
            layer="silver",
            table="MAIN",
            datadt=watermark,
        ),
    )
    return True


def initialise_firds_database(spark, config_path):
    """Register the full file as the first state of the historical database.

    This is paragraph 27.a of the instructions. The records of the FULINS file
    are registered with the start of their publication period as ``valid_from``,
    an empty ``valid_to`` and ``latest_record`` set, see
    :func:`fincommons.firds.history.initialise_history`.

    Parameters
    ----------
    spark: pyspark.sql.session.SparkSession
        An open Spark session.
    config_path: str
        Path to the configuration file, where paths are specified. This must be
        a yaml-file.
    """
    dates = fulins_reference_dates(config_path)

    if len(dates) == 0:
        raise RuntimeError(
            "There is no full file (FULINS) in the Bronze layer at "
            f"{' or '.join(common.paths_bronze_fulins(config_path))}, so the "
            "historical database cannot be initialised. Download and import "
            "one first."
        )

    # The history starts from the full file the landing zone downloads, whose
    # parts it records as the register listed them: the oldest it holds, so
    # that every delta file after it is fetched, and an earlier one where a
    # run was asked to start the history before it. Starting from a later
    # full file would pass over the delta files between the two. Without that
    # record, in a data lake filled by hand, the newest full file is the state
    # to start from: an older one holds instruments the newest one no longer
    # carries, and taking them along would register them as in force.
    listed = read_landing_state(config_path)["full_sample"]
    held = {format_reference_date(d): d for d in dates}
    if listed is not None:
        maxdate = listed.get("date")
        if maxdate not in held:
            raise RuntimeError(
                f"The landing zone starts the history from the full file of "
                f"{maxdate}, which the Bronze layer does not hold. The "
                "historical database is not initialised until it has been "
                "imported into the Bronze layer."
            )
    else:
        maxdate = format_reference_date(dates[-1])
        logger.warning(
            "The landing zone holds no list of the full file's parts, so a "
            "letter of the CFI code of which no part arrived cannot be noticed",
            extra=context(module="firds", layer="silver", table="MAIN", datadt=maxdate),
        )
    if len(dates) > 1:
        logger.warning(
            "The Bronze layer holds several full files, one of them is used",
            extra=context(
                module="firds",
                layer="bronze",
                datadt=maxdate,
                files=len(dates),
            ),
        )

    # A full file is published in parts, and an instrument missing from it
    # would only reappear in the history once a delta file changed it.
    missing = missing_parts(finished_files(config_path), "FULINS", held[maxdate])
    if missing:
        raise RuntimeError(
            f"The full file is incomplete, missing {', '.join(missing)}. The "
            "historical database is not initialised until every part has been "
            "imported into the Bronze layer."
        )

    # The parts that arrived only show what is missing of a letter of the CFI
    # code that sent some. A letter of which no part arrived is noticed only
    # against the parts the register listed, which the landing zone records;
    # without that record the history would lack the asset class until delta
    # files happened to change its instruments.
    if listed is not None:
        unimported = unimported_listed_files(
            finished_files(config_path), listed.get("files", [])
        )
        if unimported:
            raise RuntimeError(
                f"The full file is incomplete, missing {', '.join(unimported)}, "
                "which the register lists. The historical database is not "
                "initialised until every part has been imported into the "
                "Bronze layer."
            )

    df = read_fulins_partition(spark, config_path, maxdate)
    df = translate_xml_to_analytics_schema_017_001_02(df)
    df = check_instrument_key(df, f"the full file of {maxdate}")
    df = check_publication_period(df, f"the full file of {maxdate}")
    df = history.initialise_history(df)

    # The commit names the reference date the history starts at, so that the
    # watermark can be recovered from it if this run does not reach it.
    #
    # The write replaces a database that already stands, which is how a
    # history whose start was moved back is built again, so the schema is
    # replaced along with it: the database may hold its amounts as doubles,
    # which Delta will not widen into the decimals the Bronze layer is read
    # as, and refusing the write over a vintage that is being discarded
    # anyway would leave the history where it is.
    with row_group_size(spark):
        common.write_delta(
            df,
            common.ref_silver_main(config_path),
            options={
                "userMetadata": commit_tag(maxdate, "init"),
                "overwriteSchema": "true",
            },
        )
    declare_silver_main_layout(spark, config_path)

    common.initialise_metadata(spark, config_path, maxdate=maxdate)
    # The landing zone cannot read which full file the history was built
    # from, and needs to know it to tell that a run has moved the start back;
    # see record_history_from. It is recorded last, because it also says that
    # the history has applied nothing after this date.
    record_history_from(config_path, maxdate)


#: The paths of the XML schema that the translation to the analytics schema
#: reads, with the type the analytics schema gives each of them. The Bronze
#: layer is read through these paths and no others, and every one of them is
#: cast to the type named here.
#:
#: Both of those are what makes the read robust against a change in the XML
#: schema a Bronze file was written with. The schemas in
#: :mod:`fincommons.schemas` are derived from ESMA's XSD files, and deriving
#: them again can change a type. Two vintages of the Bronze layer differ in
#: this way: one holds the money and rate fields as ``double`` and the other as
#: ``decimal``, and one holds ``<CancRcrd>`` as a full reference data record and
#: the other as the reduced one the schema states. The Bronze layer keeps the
#: files it has already written, so it comes to hold files of more than one
#: vintage, and Parquet will not hand a column
#: written as ``double`` to a reader that asks for ``decimal``. Naming the paths
#: keeps a change in a field the pipeline does not use out of sight altogether,
#: and casting them keeps the schema of the historical database the same
#: whichever vintage the file it is fed has.
#:
#: The types are the ones the historical database carries, so that a file of
#: either vintage lands in it unchanged. The money and rate fields are the
#: ``decimal`` types the XML schema derives from the XSD rather than
#: ``double``: an amount of up to eighteen integer digits and five decimals is
#: more than a double holds exactly, and these are figures reported to a
#: supervisor. A file of the older vintage states them as ``double`` and is
#: cast up to them. A database that holds them as ``double`` is rewritten
#: with them as ``decimal`` by :func:`migrate_silver_main_to_decimal`, since
#: Delta cannot widen a ``double`` column into a ``decimal`` one in place.
SOURCE_FIELDS = {
    "FinInstrmGnlAttrbts.Id": "string",
    "FinInstrmGnlAttrbts.FullNm": "string",
    "FinInstrmGnlAttrbts.ClssfctnTp": "string",
    "FinInstrmGnlAttrbts.CmmdtyDerivInd": "boolean",
    "FinInstrmGnlAttrbts.ShrtNm": "string",
    "FinInstrmGnlAttrbts.NtnlCcy": "string",
    "Issr": "string",
    "TradgVnRltdAttrbts.Id": "string",
    "TradgVnRltdAttrbts.IssrReq": "boolean",
    "TradgVnRltdAttrbts.AdmssnApprvlDtByIssr": "timestamp",
    "TradgVnRltdAttrbts.ReqForAdmssnDt": "timestamp",
    "TradgVnRltdAttrbts.FrstTradDt": "timestamp",
    "TradgVnRltdAttrbts.TermntnDt": "timestamp",
    "DebtInstrmAttrbts.TtlIssdNmnlAmt._VALUE": "decimal(23,5)",
    "DebtInstrmAttrbts.TtlIssdNmnlAmt._Ccy": "string",
    "DebtInstrmAttrbts.MtrtyDt": "date",
    "DebtInstrmAttrbts.NmnlValPerUnit._VALUE": "decimal(23,5)",
    "DebtInstrmAttrbts.NmnlValPerUnit._Ccy": "string",
    "DebtInstrmAttrbts.IntrstRate.Fxd": "decimal(21,10)",
    "DebtInstrmAttrbts.IntrstRate.Fltg.RefRate.ISIN": "string",
    "DebtInstrmAttrbts.IntrstRate.Fltg.RefRate.Indx": "string",
    "DebtInstrmAttrbts.IntrstRate.Fltg.RefRate.Nm": "string",
    "DebtInstrmAttrbts.IntrstRate.Fltg.Term.Val": "long",
    "DebtInstrmAttrbts.IntrstRate.Fltg.Term.Unit": "string",
    "DebtInstrmAttrbts.IntrstRate.Fltg.BsisPtSprd": "long",
    "DebtInstrmAttrbts.DebtSnrty": "string",
    "DerivInstrmAttrbts.XpryDt": "date",
    "DerivInstrmAttrbts.PricMltplr": "decimal(35,17)",
    "DerivInstrmAttrbts.OptnTp": "string",
    "DerivInstrmAttrbts.OptnExrcStyle": "string",
    "DerivInstrmAttrbts.DlvryTp": "string",
    # The publication period is a choice, and ESMA uses more than one of its
    # branches in the same file: one delta file of January 2020 states
    # <PblctnPrd><FrDt> for 32,875 of its records and
    # <PblctnPrd><FrDtToDt><FrDt> for 19,630 more. Every branch the schemas
    # define is read here, and the translation coalesces them, because a
    # branch that is not read comes back null rather than failing, and a null
    # VLDFROM cannot be closed: date_sub(NULL, 1) is NULL, so the version it
    # supersedes stays in force and the instrument ends up with two.
    "TechAttrbts.PblctnPrd.Dt": "date",
    "TechAttrbts.PblctnPrd.FrDt": "date",
    "TechAttrbts.PblctnPrd.ToDt": "date",
    "TechAttrbts.PblctnPrd.FrDtToDt.FrDt": "date",
    "TechAttrbts.PblctnPrd.FrDtToDt.ToDt": "date",
    "TechAttrbts.RlvntCmptntAuthrty": "string",
    "TechAttrbts.RlvntTradgVn": "string",
}

#: The columns of the historical database that carry a money or rate field,
#: with the ``decimal`` type :data:`SOURCE_FIELDS` reads it as.
DECIMAL_COLUMNS = {
    "total_issued_nominal_amount": SOURCE_FIELDS["DebtInstrmAttrbts.TtlIssdNmnlAmt._VALUE"],
    "nominal_value_per_unit_amount": SOURCE_FIELDS["DebtInstrmAttrbts.NmnlValPerUnit._VALUE"],
    "interest_rate_fixed": SOURCE_FIELDS["DebtInstrmAttrbts.IntrstRate.Fxd"],
    "price_multiplier": SOURCE_FIELDS["DerivInstrmAttrbts.PricMltplr"],
}

#: The element whose absence says that a record is not of the type the column
#: it sits in stands for. :func:`read_daily_changes` tells the four record
#: types of a delta file apart by it, so the read has to leave it empty where
#: the file leaves it empty; the other elements are rebuilt whether the file
#: states them or not, since the translation only ever reads their leaves.
TECHNICAL = "TechAttrbts"


def _type_at(schema, path):
    """The type at ``path`` of ``schema``, or ``None`` if it has no such path.

    Parameters
    ----------
    schema: pyspark.sql.types.StructType
        The schema to look in.
    path: str
        A path of element names separated by dots, e.g.
        ``'NewRcrd.TechAttrbts.PblctnPrd.FrDt'``.
    """
    current = schema
    for name in path.split("."):
        if not isinstance(current, StructType) or name not in current.fieldNames():
            return None
        current = current[name].dataType
    return current.simpleString()


def _by_first_element(paths):
    """Group ``paths`` by their first element, with the rest of each path."""
    groups = {}
    for path, wanted_as in paths.items():
        first, _, rest = path.partition(".")
        groups.setdefault(first, {})[rest] = wanted_as
    return groups


def _fields_to_read(schema, prefix, paths):
    """The elements of ``prefix`` to read, as ``(name, type)`` pairs.

    The type of a path is the one the file states, not the one the analytics
    schema wants: Parquet hands a column over as it was written and refuses to
    convert it, so the conversion is asked for afterwards, by
    :func:`_projection`. A path the file does not state is asked for with the
    type the analytics schema wants and comes back empty.
    """
    fields = []
    for first, below in _by_first_element(paths).items():
        full = f"{prefix}.{first}" if prefix else first
        if "" in below:
            fields.append((first, _type_at(schema, full) or below[""]))
        else:
            inner = _fields_to_read(schema, full, below)
            fields.append((first, _as_struct(inner)))
    return fields


def _as_struct(fields):
    """The ``(name, type)`` pairs as the spelling of a struct type."""
    return "struct<" + ",".join(f"`{name}`:{type_}" for name, type_ in fields) + ">"


def _projection(prefix, paths):
    """The elements of ``prefix`` the pipeline reads, in one fixed shape.

    Every path is cast to the type the analytics schema wants, so that the
    frame this produces has the same schema whichever vintage of the XML
    schema the file was written with.
    """
    columns = []
    for first, below in _by_first_element(paths).items():
        full = f"{prefix}.{first}" if prefix else first
        if "" in below:
            columns.append(func.col(full).cast(below[""]).alias(first))
            continue
        built = func.struct(*_projection(full, below))
        if first == TECHNICAL:
            # A struct built out of empty fields is itself not empty, so the
            # element that says which record type a row belongs to is kept
            # empty by hand where the file leaves it empty.
            built = func.when(func.col(full).isNotNull(), built)
        columns.append(built.alias(first))
    return columns


def read_bronze_partition(spark, path, datadt, records=()):
    """Read one Bronze partition, through the paths the pipeline reads.

    The files of a partition are grouped by the schema they were written with
    and each group is read on its own, because one read can ask for only one
    type per column and Parquet will not convert a column into another. Within
    a group the read asks for the paths named in :data:`SOURCE_FIELDS` and for
    nothing else, so a field the pipeline does not use can change its type
    without being noticed, and the groups are brought together by
    :func:`_projection`, which casts every path to the type the analytics
    schema wants. What comes back therefore has the same schema whatever the
    partition holds.

    The schema of every file is read, which costs one look at its footer. That
    is nothing next to reading a delta file, of which a partition holds one to
    four, and it is paid once for the forty files of a full one.

    Parameters
    ----------
    spark: pyspark.sql.session.SparkSession
        An open Spark session.
    path: str
        The Bronze folder of a schema, e.g. the one named by
        :func:`fincommons.firds.common.paths_bronze_dltins`.
    datadt: str
        The reference date of the partition, spelled ``'YYYY-MM-DD'``.
    records: tuple of str
        The elements the records sit in, i.e.
        :data:`fincommons.firds.history.ACTION_TYPES` for a delta file. A
        full file states its records directly and takes the default.
    """
    partition = os.path.join(path, PARTITION_PREFIX + datadt)
    files = sorted(
        os.path.join(root, name)
        for root, _, names in os.walk(partition)
        for name in names
        if name.endswith(".parquet")
    )
    if not files:
        raise RuntimeError(
            f"The Bronze partition {partition} holds no file, so there is "
            "nothing to read."
        )

    prefixes = records or ("",)
    groups = {}
    for file in files:
        schema = spark.read.parquet(file).schema
        written_as = tuple(
            _type_at(schema, f"{prefix}.{name}" if prefix else name)
            for prefix in prefixes
            for name in SOURCE_FIELDS
        )
        groups.setdefault(written_as, (schema, []))[1].append(file)

    if len(groups) > 1:
        logger.warning(
            "The files of this partition were written with different schemas "
            "and are read one schema at a time",
            extra=context(
                module="firds", layer="bronze", datadt=datadt,
                files=len(files), schemas=len(groups),
            ),
        )

    frames = []
    for schema, group in groups.values():
        if records:
            fields = [
                (record, _as_struct(_fields_to_read(schema, record, SOURCE_FIELDS)))
                for record in records
            ]
            columns = [
                func.struct(*_projection(record, SOURCE_FIELDS)).alias(record)
                for record in records
            ]
        else:
            fields = _fields_to_read(schema, "", SOURCE_FIELDS)
            columns = _projection("", SOURCE_FIELDS)
        asked = ", ".join(f"`{name}` {type_}" for name, type_ in fields)
        frame = spark.read.schema(asked).parquet(*group)
        frames.append(
            frame.select(*columns, func.lit(datadt).cast("date").alias("DATADT"))
        )
    return functools.reduce(DataFrame.unionByName, frames)


#: The element of a delta file that reports a cancellation. It is the one
#: record type of ``auth.036.001.03`` that does not carry a full reference
#: data record, so it is translated on its own.
CANCELLATION = "CancRcrd"


def read_daily_changes(incoming, file_date=False):
    """Flatten the four record types of a delta file into one table.

    A delta file reports a change in one of four elements -- ``<NewRcrd>``,
    ``<ModfdRcrd>``, ``<CancRcrd>`` and ``<TermntdRcrd>`` -- which are separate
    columns of the Bronze layer. The element a record was reported in is what
    determines how it changes the history, so it is carried along in
    ``action_type``.

    Three of the four carry a full reference data record and are translated
    the same way. ``<CancRcrd>`` does not: the schema types it as a reduced
    record that states the instrument and the trading venue whose combination
    is cancelled and nothing else, so it has no ``TechAttrbts`` and is read by
    :func:`read_cancellations` instead. Recognising a record by that element,
    as the other three are, dropped every cancellation before it reached the
    history.

    Parameters
    ----------
    incoming: pyspark.sql.DataFrame
        Bronze partitions of the schema auth.036.001.03, with the reference
        date in ``DATADT``. They may be those of several dates.
    file_date: bool, optional
        Whether every record carries the reference date of its file in
        :data:`fincommons.firds.history.FILE_DATE`, which is what orders the
        records of several files that begin on the same day; see
        :func:`fincommons.firds.history.prepare_incoming`. The partitions of
        several dates are then flattened in one pass rather than one date at
        a time.
    """
    keep = ()
    if file_date:
        incoming = incoming.withColumn(
            history.FILE_DATE, func.to_date(func.col("DATADT"))
        )
        keep = (history.FILE_DATE,)

    dfs = []
    for colname in history.ACTION_TYPES:
        if colname == CANCELLATION:
            dfs.append(read_cancellations(incoming, keep=keep))
            continue
        # The reference date comes along so that a termination stating no
        # publication period can fall back on it; see :func:`_period_start`.
        df = incoming.select(f"{colname}.*", "DATADT", *keep).filter(
            func.col("TechAttrbts").isNotNull()
        )
        df = translate_xml_to_analytics_schema_036_001_03(df, keep=keep)
        df = df.withColumn("action_type", func.lit(colname))
        dfs.append(df)
    return functools.reduce(DataFrame.unionByName, dfs).select(
        *ANALYTICS_COLUMNS, "action_type", *keep
    )


def read_cancellations(incoming, keep=()):
    """The ``<CancRcrd>`` records of a delta file, in the analytics schema.

    A cancellation says that the combination of an instrument and a trading
    venue is withdrawn. It carries none of the reference data fields, so those
    columns are left empty; they are still produced, and with the types the
    other three record types give them, because the four are unioned by name.

    The reduced record carries no publication period either, and the validity
    of a version is derived from one. The reference date of the file is used
    in its place: it is the day the cancellation was published, which is what
    ``TechAttrbts/PblctnPrd/FrDt`` states for the records that have it.

    Parameters
    ----------
    incoming: pyspark.sql.DataFrame
        One Bronze partition of a delta file, i.e. the schema
        auth.036.001.03 and the reference date in ``DATADT``.
    keep: tuple of str, optional
        Columns of ``incoming`` that come along after ``action_type``.
    """
    complete = next(
        name for name in history.ACTION_TYPES if name != CANCELLATION
    )
    typed = dict(
        translate_xml_to_analytics_schema_036_001_03(
            incoming.select(f"{complete}.*")
        ).dtypes
    )
    stated = {
        "isin": func.col(f"{CANCELLATION}.FinInstrmGnlAttrbts.Id"),
        "trading_venue": func.col(f"{CANCELLATION}.TradgVnRltdAttrbts.Id"),
        "tech_publication_period_from_date": func.to_date(func.col("DATADT")),
    }
    return incoming.select(
        *[
            stated.get(name, func.lit(None)).cast(typed[name]).alias(name)
            for name in ANALYTICS_COLUMNS
        ],
        func.lit(CANCELLATION).alias("action_type"),
        *keep,
    ).filter(func.col("isin").isNotNull())


def check_publication_period(records, source):
    """Refuse records whose publication period could not be read.

    The validity of a version is derived from the start of its publication
    period: ``valid_from`` is that date, and the version a record supersedes is
    closed on the day before it. Where the date is missing the closing date is
    ``date_sub(NULL, 1)``, which is null as well, so the superseded version is
    never closed and the instrument comes to have two versions in force.

    Nothing fails at that point, which is what makes it worth refusing here.
    The history goes on building, ``latest_record`` becomes ambiguous, and the
    fault surfaces days later as a merge that matches several source rows
    against one target row -- an error that points at the merge rather than at
    the record that caused it.

    ``TechAttrbts.PblctnPrd`` is a choice, and reading only its ``FrDt``
    branch leaves the records stating ``FrDtToDt`` without a start: in the
    real data that gives 132,977 instruments up to eight versions in force
    each before a merge refuses to carry on. Every branch is therefore read,
    and a termination stating no period at all falls back on the reference
    date of its file; see :func:`_period_start`. What is left for this to
    catch is a record whose period cannot be read for a reason not yet known.

    Parameters
    ----------
    records: pyspark.sql.DataFrame
        Records in the analytics schema, carrying ``tech_publication_period_from_date``.
    source: str
        What was being read, for the message.

    Returns
    -------
    pyspark.sql.DataFrame
        ``records`` unchanged, so the check can stand in a chain of reads.

    Raises
    ------
    ValueError
        If any record states no publication start date.
    """
    count = records.filter(_period_is_missing()).count()
    if not count:
        return records
    raise _no_publication_period(records, source, count)


def _period_is_missing():
    """The condition a record stating no publication start date meets."""
    return func.col("tech_publication_period_from_date").isNull()


def _no_publication_period(records, source, count):
    """The error :func:`check_publication_period` refuses ``count`` records with."""
    columns = [c for c in ("isin", "trading_venue", "action_type") if c in records.columns]
    examples = [
        tuple(row)
        for row in records.filter(_period_is_missing())
        .select(*columns).limit(3).collect()
    ]
    return ValueError(
        f"{count} records of {source} state no publication start date. The "
        f"validity of a version is derived from it, so the versions these "
        f"supersede could not be closed and their instruments would come to "
        f"have more than one version in force. Examples, as "
        f"({', '.join(columns)}): {examples}."
    )


def check_instrument_key(records, source):
    """Refuse records that do not say which instrument they are about.

    An instrument is identified by the pair ``(isin, trading_venue)``, and every
    comparison the history makes on it is an equality: the join of
    :func:`fincommons.firds.history.plan_changes` against the versions in
    force, and the condition the merge of
    :func:`upsert_from_bronze_daily` matches on. Neither matches a null,
    because nothing does.

    A record missing either half of the key is therefore never found to
    supersede anything, and is inserted again by every file that carries it.
    The instrument comes to have one version in force per delivery,
    ``latest_record`` is set on all of them, and the compact table counts the
    instrument once per version. As with
    :func:`check_publication_period`, nothing fails while this happens, which
    is why it is refused here rather than left to be noticed.

    ``<CancRcrd>`` is the one record type read from a column that is empty for
    most rows of a partition, so :func:`read_cancellations` drops the rows
    whose ISIN is null to find the cancellations at all; a cancellation
    stating no trading venue still reaches this check.

    Parameters
    ----------
    records: pyspark.sql.DataFrame
        Records in the analytics schema, carrying the key columns.
    source: str
        What was being read, for the message.

    Returns
    -------
    pyspark.sql.DataFrame
        ``records`` unchanged, so the check can stand in a chain of reads.

    Raises
    ------
    ValueError
        If any record leaves either half of the key empty.
    """
    count = records.filter(_key_is_missing()).count()
    if not count:
        return records
    raise _no_instrument_key(records, source, count)


def _key_is_missing():
    """The condition a record leaving either half of the key empty meets."""
    return functools.reduce(
        lambda left, right: left | right,
        [func.col(name).isNull() for name in history.KEY_COLUMNS],
    )


def _no_instrument_key(records, source, count):
    """The error :func:`check_instrument_key` refuses ``count`` records with."""
    columns = [
        c for c in (*history.KEY_COLUMNS, "action_type", "tech_publication_period_from_date")
        if c in records.columns
    ]
    examples = [
        tuple(row)
        for row in records.filter(_key_is_missing())
        .select(*columns).limit(3).collect()
    ]
    return ValueError(
        f"{count} records of {source} state no "
        f"{' or '.join(history.KEY_COLUMNS)}. The history identifies an "
        f"instrument by that pair and matches on it with an equality, which "
        f"no null meets, so these records would be inserted again by every "
        f"file that carries them and their instrument would come to have one "
        f"version in force per delivery. Examples, as "
        f"({', '.join(columns)}): {examples}."
    )


def check_incoming_records(records, source):
    """Refuse the records of a file that neither check accepts, in one pass.

    What :func:`check_instrument_key` and :func:`check_publication_period`
    refuse, refused together. Each of them counts on its own, which is a pass
    over the records apiece, and the records of a delta file are read again by
    the plan afterwards; counting both at once leaves the update of a date
    with one pass for the checks instead of two. The records are examined for
    the examples of the message only where there is something to refuse, so
    the ordinary case is the one aggregate and nothing else.

    The checks are reported in the order they are made in separately -- the
    key first, the publication period second -- so that a file refused by
    both is refused with the same message as before.

    Parameters
    ----------
    records: pyspark.sql.DataFrame
        Records in the analytics schema, carrying the key columns and
        ``tech_publication_period_from_date``.
    source: str
        What was being read, for the message.

    Returns
    -------
    pyspark.sql.DataFrame
        ``records`` unchanged, so the check can stand in a chain of reads.

    Raises
    ------
    ValueError
        If any record leaves either half of the key empty, or states no
        publication start date.
    """
    counted = records.agg(
        func.count(func.when(_key_is_missing(), 1)).alias("_key"),
        func.count(func.when(_period_is_missing(), 1)).alias("_period"),
    ).first()
    if counted["_key"]:
        raise _no_instrument_key(records, source, counted["_key"])
    if counted["_period"]:
        raise _no_publication_period(records, source, counted["_period"])
    return records


def upsert_from_bronze_daily(spark, bronze, config_path: str, datadt: str):
    """Apply the delta file of one reference date to the historical database.

    The records of the file are classified by
    :func:`fincommons.firds.history.plan_changes` into the three operations of
    paragraph 27.b, which are then applied to the Delta table:

    1. the versions that the file supersedes are closed on the day before the
       incoming record starts and lose the latest record flag,
    2. a version terminated in the ordinary way is replaced by the incoming
       record, and
    3. the remaining incoming records are inserted.

    The first two steps read the state of the table before any of them is
    applied, and they concern disjoint sets of instruments, so their order does
    not matter. The insert has to come last, because it would otherwise add a
    second open version for the instruments that step one closes.

    The first two steps are one commit and the third another, and the
    watermark follows in a table of its own, so a run can die with the date
    applied in part. Applying it again from the table as it then stands would
    close the versions the date has just inserted. A date is therefore
    resumed rather than started again, by what the log of the table says:

    * a commit tagged ``merge`` comes before the merge and records that the
      merge of the date has begun; it holds no rows, because Delta takes the
      tag of a merge from a session setting Databricks serverless compute
      does not let a session set (see
      :func:`fincommons.addressing.label_commit`);
    * the append carries the tag ``append`` itself, as a write can.

    * If its append was committed, the date is not applied again, and only
      the watermark is recorded.
    * If its merge was begun, the plan is made from the table as it stood
      before the ``merge`` tag, and the merge is run again before the append.
      Whether or not the merge of the run that died went through, the second
      leaves the table as one merge would have. It meets only versions still
      in force, and each version the plan names is in one of three states:
      untouched, and changed now; closed by the first merge, and so no
      longer in force for the second to meet; or replaced by the first merge
      with the very record the second writes over it again. A history whose merges
      carried their tag themselves, as they did before the tag became a
      commit of its own, is resumed the same way.
    """
    upsert_from_bronze(spark, bronze, config_path, [datadt])


def upsert_from_bronze(spark, bronze, config_path: str, dates):
    """Apply the delta files of several reference dates to the historical database.

    What :func:`upsert_from_bronze_daily` does for one date, done for the
    records of several at once: they are planned together, each carrying the
    date of its file in :data:`fincommons.firds.history.FILE_DATE`, and applied
    in one merge and one append. The history that results is the one the
    dates build applied one after another, which is what
    :func:`fincommons.firds.history.prepare_incoming` makes of records of
    several files, and :func:`fincommons.firds.history.check_file_order`
    refuses the files where it would not be.

    The commits are tagged with the label :func:`span_label` gives the dates,
    and a batch is resumed as a single date is. Resuming rests on the batch
    being made of the same dates as the one that died, which
    :func:`update_from_bronze_to_silver_main` sees to.

    Parameters
    ----------
    spark: pyspark.sql.session.SparkSession
        An open Spark session.
    bronze: pyspark.sql.DataFrame
        The Bronze partitions of the dates, with the reference date in
        ``DATADT``.
    config_path: str
        Path to the configuration file, where paths are specified. This must be
        a yaml-file.
    dates: list of str
        The reference dates, in chronological order.
    """
    dates = list(dates)
    datadt = dates[-1]
    label = span_label(dates)
    source = (
        f"the delta file of {datadt}" if len(dates) == 1
        else f"the delta files of {dates[0]} to {datadt}"
    )

    logger.info(
        "Applying delta file" if len(dates) == 1 else "Applying delta files",
        extra=context(
            module="firds", layer="silver", table="MAIN", datadt=datadt,
            **({} if len(dates) == 1 else {"first": dates[0], "dates": len(dates)}),
        ),
    )

    # A batch of a backfill runs for many minutes between the line above and
    # the next date's, so each phase reports when it is done and how long it
    # took: reading and checking the records, planning, the merge and the
    # append. Spark computes lazily, so a phase is timed by the actions run in
    # it, and a frame an earlier phase did not cache is computed again in the
    # phase that needs it.
    started = phase_started = time.monotonic()

    def phase_done(message):
        nonlocal phase_started
        now = time.monotonic()
        logger.info(
            message,
            extra=context(
                module="firds", layer="silver", table="MAIN", datadt=datadt,
                elapsed=f"{now - phase_started:.1f}s",
            ),
        )
        phase_started = now

    # The references to the cached frames are kept, because the blocks are of
    # no use once the date is applied. Rebinding the names would leave them in
    # the cache for the rest of the session, and a backfill applies one file
    # after another.
    #
    # The flattened records are held, since the checks, the keys of the plan
    # and the plan itself all read them again. The Bronze rows they are made
    # from are not: the four record types are flattened in one pass over all
    # the dates, each record carrying the date of its file (which orders the
    # records of several files that begin on the same day; see
    # history.prepare_incoming), and each record type reads only its own
    # column of the Parquet files, so Bronze is read about once either way.
    #
    # Caching the Bronze rows as well, and flattening them one date at a time,
    # is what this replaced. The nested rows of twenty dates took some 7 GB of
    # a 14 GB heap, and each of the eighty date and record type branches
    # scanned the whole of that cache, since a filter on a cached frame skips
    # no partition of it: some ten thousand partitions per batch, and a heap
    # the batch spent most of its time collecting.
    daily = bronze.filter(func.col("DATADT").isin(dates))
    incoming = cache(read_daily_changes(daily, file_date=True))
    incoming = check_incoming_records(incoming, source)
    if len(dates) > 1:
        history.check_file_order(incoming, source)
    phase_done("Read and checked the incoming records")

    ref = common.ref_silver_main(config_path)
    committed = committed_steps(spark, ref, label)

    if "append" in committed:
        logger.warning(
            "Delta file had already been applied, only the watermark was recorded",
            extra=context(
                module="firds", layer="silver", table="MAIN", datadt=datadt
            ),
        )
        uncache(incoming)
        common.update_metadata_maxdate(spark, config_path, table="MAIN", maxdate=datadt)
        return

    # The plan is made from a fixed version of the table: the one before the
    # merge of this date. The merge does not fill the cache of the plan, so
    # the append computes the plan again, and a read of the table that is not
    # pinned would then see the table as the merge left it. A version the
    # merge has replaced is no longer in force there, and the record that
    # replaced it would be planned as an insert and added a second time.
    #
    # Where the merge was begun by a run that died, the version before its
    # tag is the table before the merge: the tag is committed first. A history
    # whose merge carried the tag itself reads the same off the log.
    if "merge" in committed:
        base_version = committed["merge"] - 1
    else:
        base_version = committed["current"]
    main = common.read_delta_version(spark, ref, base_version)
    columns = main.columns

    planned = cache(history.plan_changes(main, incoming))
    history.check_supersession(planned, source)
    phase_done("Planned the changes to the history")
    table = common.delta_table(spark, ref)
    # The condition is built from the key the history identifies an
    # instrument by, so that it cannot drift away from it.
    condition = " AND ".join(
        [f"tgt.{name} = src.{name}" for name in history.KEY_COLUMNS]
        + [f"tgt.{history.VALID_TO} IS NULL"]
    )

    # Closing a superseded version and replacing a terminated one are applied
    # together. Both look for the version in force under the same condition,
    # and an instrument is subject to at most one of them, so a second merge
    # would read the table again to reach a disjoint set of rows. The clauses
    # are told apart by the tag records_to_change attaches; should a file ever
    # produce two rows for one instrument the merge fails rather than picking
    # one of them.
    #
    # The tag that records the merge as begun is committed before it, and a
    # date whose merge was begun runs it again: see the docstring of
    # upsert_from_bronze_daily for why the second merge changes nothing the
    # first one did.
    if "merge" in committed:
        logger.warning(
            "Resuming a delta file whose merge had already begun",
            extra=context(
                module="firds", layer="silver", table="MAIN", datadt=datadt,
                version=committed["merge"],
            ),
        )
    else:
        common.label_commit(spark, ref, commit_tag(label, "merge"))
    changing = history.records_to_change(planned, columns)
    tag = func.col(f"src.{history.OPERATION}")
    with row_group_size(spark):
        table.alias("tgt").merge(
            changing.alias("src"), condition
        ).whenMatchedUpdate(
            condition=tag == func.lit(history.CLOSE_AND_INSERT),
            set={"valid_to": "src.valid_to", "latest_record": func.lit(False)},
        ).whenMatchedUpdate(
            condition=tag == func.lit(history.REPLACE),
            set={name: func.col(f"src.`{name}`") for name in columns},
        ).execute()
    phase_done("Merged the closed and replaced versions")

    # The file sizing of the append is left to optimizeWrite, which
    # declare_silver_main_layout turns on. The plan carries as many tasks as
    # the window functions of plan_changes left behind, and one day of a delta
    # file would otherwise arrive as a few hundred files of a few kilobytes
    # each, which every later merge has to open again.
    inserting = history.records_to_insert(planned, columns)
    with row_group_size(spark):
        common.write_delta(
            inserting, ref, mode="append",
            options={"userMetadata": commit_tag(label, "append")},
        )
    phase_done("Appended the new versions")

    uncache(planned)
    uncache(incoming)
    common.update_metadata_maxdate(spark, config_path, table="MAIN", maxdate=datadt)
    logger.info(
        "Applied delta file" if len(dates) == 1 else "Applied delta files",
        extra=context(
            module="firds", layer="silver", table="MAIN", datadt=datadt,
            elapsed=f"{time.monotonic() - started:.1f}s",
        ),
    )


def get_analytical_fields():
    """Return the reference data fields carried by the historical database.

    The columns of :data:`ANALYTICS_COLUMNS` that state something about the
    instrument, i.e. all but the key and the technical attributes.
    """
    return [
        name for name in ANALYTICS_COLUMNS
        if name not in history.KEY_COLUMNS and not name.startswith("TECH_")
    ]


def update_from_silver_main_to_silver_compact(spark, config_path,
                                              file_format = None):
    """Prepares FIRDS data so that there is only one entry per ISIN in the data set.

    The table is rebuilt from the main table in full, so the write replaces it
    rather than adding to it.

    Parameters
    ----------
    spark: pyspark.sql.session.SparkSession
        An open Spark session.
    config_path: str
        Path to the configuration file, where paths are specified. This must be a yaml-file.
    file_format: str, optional
        Format the compact table is written in, ``'parquet'`` or ``'delta'``.
        Delta is worth asking for where a reader may be querying the table
        while it is rebuilt, since the rebuild then replaces it in one
        transaction; see :func:`fincommons.storage.write_silver`. It says
        nothing about the main table, which is always Delta.

        Only a compact table addressed by path and not yet written has a
        choice: one addressed by catalogue name is a Delta table, and one that
        already stands keeps the format it is stored in, so the argument may
        only confirm either. Left out, the format is
        :data:`fincommons.storage.DEFAULT_SILVER_FORMAT` for a table addressed
        by path and Delta for one addressed by name; see
        :func:`fincommons.storage.silver_format`.
    """
    common.silver_format(common.ref_silver_compact(config_path), file_format)
    with pipeline_run(
        logger,
        "update_from_silver_main_to_silver_compact",
        module="firds",
        layer="silver",
        table="COMPACT",
        config_path=config_path,
        file_format=file_format,
    ):
        _update_from_silver_main_to_silver_compact(spark, config_path, file_format)


def _only_value(name):
    """The value of ``name`` if all rows of the group agree on it, else null.

    Several values cannot be joined into one date or number, and choosing one
    of them would state something the venues do not agree on. A venue that
    states nothing is not a venue that disagrees: ``collect_set`` leaves a
    null out, so one venue's value stands for an ISIN the others say nothing
    about, and a group in which nobody states a value is empty.
    """
    values = func.collect_set(name)
    return func.when(func.size(values) == 1, values[0])


def _joined_values(name):
    """The values of ``name`` in the group, in order, joined with ``+``.

    The values are sorted before they are joined, so that the string an ISIN
    gets is decided by the set of values and not by the order a hash set
    happens to iterate in. ``collect_set`` defines no order, and the compact
    table is rebuilt in full on every run: without sorting, a venue added to
    an ISIN can land anywhere in the string rather than beside the others,
    and two lakes holding the same rows need not spell the column the same
    way.

    A group in which no row states a value is empty rather than the empty
    string, which is what ``concat_ws`` answers for an empty array. The
    typed columns of :func:`_only_value` are empty in that situation, and a
    reader should not have to tell ``NULL`` and ``''`` apart to ask the same
    question of two columns of one table.
    """
    values = func.collect_set(name)
    return func.when(
        func.size(values) > 0, func.array_join(func.array_sort(values), "+")
    )


def _update_from_silver_main_to_silver_compact(spark, config_path, file_format):
    """Do the work of :func:`update_from_silver_main_to_silver_compact`.

    The text columns join the different values the trading venues report for
    an ISIN with ``+``, in order; see :func:`_joined_values`. The dates and
    the price multiplier keep their type -- for the multiplier the ``decimal``
    of :data:`DECIMAL_COLUMNS` -- and hold the value the venues agree on, and
    are empty where they do not.

    A cancelled record is left out. The history carries it as the version in
    force of its instrument and venue, as section 4.2 of the instructions
    prescribes, but it states nothing about the instrument and what it does
    say is that the instrument was never admitted to that venue. Counted, it
    would list that venue among the ones the instrument trades on. An ISIN
    whose every venue was cancelled therefore leaves the compact table
    altogether, which is the same statement one row further out.
    """
    compact = common.read_delta(spark, common.ref_silver_main(config_path)) \
        .filter(func.col("latest_record")) \
        .filter(~func.col(history.ACTION_TYPE).eqNullSafe(CANCELLATION)) \
        .groupBy("isin") \
        .agg(
            _joined_values("cfi").alias("cfi"),
            _joined_values("issuer").alias("issuer"),
            _joined_values("trading_venue").alias("trading_venue"),
            _joined_values("short_name").alias("short_name"),
            _only_value("maturity_date").alias("maturity_date"),
            _only_value("expiry_date").alias("expiry_date"),
            _only_value("price_multiplier").alias("price_multiplier"),
            # The reference data a transaction report states for an
            # instrument that is not on a trading venue, RTS 22 fields 42 to
            # 56 of MiFIR. They are properties of the instrument rather than
            # of the venue it trades on, so where two venues disagree the
            # value is unknown rather than both: a name joined with a plus is
            # no name, and CALL+PUTO is not an option type. That is the same
            # argument the three above are aggregated under.
            _only_value("full_name").alias("full_name"),
            _only_value("notional_currency").alias("notional_currency"),
            _only_value("option_type").alias("option_type"),
            _only_value("option_exercise_style").alias("option_exercise_style"),
            _only_value("delivery_type").alias("delivery_type"),
        ) \
        .withColumn("maturity_date", func.to_date(func.col("maturity_date"))) \
        .withColumn("expiry_date", func.to_date(func.col("expiry_date"))) \
        .withColumn("price_multiplier", func.col("price_multiplier").cast(DECIMAL_COLUMNS["price_multiplier"]))

    common.write_silver(
        compact, common.ref_silver_compact(config_path), file_format = file_format
    )


#: The columns of the historical database, in the order the table carries
#: them. The full file and the delta files state the same fields, so one
#: translation serves both.
ANALYTICS_COLUMNS = [
    "isin", "full_name", "cfi", "commodity_derivative_indicator", "issuer",
    "trading_venue", "short_name", "issuer_request",
    "admission_approval_date_by_issuer", "request_for_admission_date",
    "first_trade_date", "termination_date", "notional_currency",
    "total_issued_nominal_amount", "total_issued_nominal_currency",
    "maturity_date", "nominal_value_per_unit_amount",
    "nominal_value_per_unit_currency", "interest_rate_fixed",
    "interest_rate_floating_id_type", "interest_rate_floating_id",
    "interest_rate_floating_term_value",
    "interest_rate_floating_term_unit", "interest_rate_floating_spread",
    "debt_seniority", "expiry_date", "price_multiplier", "option_type",
    "option_exercise_style", "delivery_type",
    "tech_publication_period_from_date", "tech_publication_period_to_date",
    "tech_relevant_competent_authority", "tech_relevant_trading_venue",
]


def _period_start(df):
    """The places a record's publication period may begin, in order.

    ``TechAttrbts/PblctnPrd`` is a choice, ESMA uses more than one of its
    branches in the same file, and which branch a kind of record uses has
    changed between vintages, so the kind of record does not say which one to
    expect. Two files, measured:

    * the delta file of 5 January 2020 states ``<FrDt>`` for the 32,875
      records reported as new or modified, and of its 24,107 terminations
      states the closed range ``<FrDtToDt>`` for 19,630 -- the publication
      period has ended, so the file gives both of its ends -- and no period
      at all for the remaining 4,477, which carry nothing in ``TechAttrbts``
      but the competent authority and the trading venue;
    * the delta file of 18 October 2026 states ``<FrDt>`` for every one of
      its 242,654 terminations, uses ``<FrDtToDt>`` for none of them, and
      leaves none of them without a period.

    Every branch is therefore read and the first one that is filled is taken,
    rather than the branch being chosen by the element the record was
    reported in.

    A termination that states no period at all falls back on the reference
    date of the file: it is the day the termination was published, which is
    what the period states for the records that have one, and it is the same
    substitution :func:`read_cancellations` makes for ``<CancRcrd>``, which
    carries no period either.

    The reference date is only offered where the frame carries it, so that a
    caller reading records outside a Bronze partition gets no silent default.
    """
    places = [
        func.col("TechAttrbts.PblctnPrd.FrDt"),
        func.col("TechAttrbts.PblctnPrd.FrDtToDt.FrDt"),
        func.col("TechAttrbts.PblctnPrd.Dt"),
    ]
    if "DATADT" in df.columns:
        places.append(func.to_date(func.col("DATADT")))
    return places


def translate_xml_to_analytics_schema(df, keep=()):
    """Transform to analytics schema.

    Transforms the data frame so that it follows the analytics schema. The
    fields sit at the same paths in ``auth.017.001.02``, the full file, and in
    a record of ``auth.036.001.03``, a delta file, so the same translation
    applies to both.

    Parameters
    ----------
    df: pyspark.sql.DataFrame
        A spark data frame that follows the schema auth.017.001.02, or one
        record type of the schema auth.036.001.03.
    keep: tuple of str, optional
        Columns of ``df`` that come along after the analytics columns.
    """

    df = df \
    .withColumn("isin", func.col("FinInstrmGnlAttrbts.Id")) \
    .withColumn("full_name", func.col("FinInstrmGnlAttrbts.FullNm")) \
    .withColumn("cfi", func.col("FinInstrmGnlAttrbts.ClssfctnTp")) \
    .withColumn("commodity_derivative_indicator", func.col("FinInstrmGnlAttrbts.CmmdtyDerivInd")) \
    .withColumn("issuer", func.col("Issr")) \
    .withColumn("trading_venue", func.col("TradgVnRltdAttrbts.Id")) \
    .withColumn("short_name", func.col("FinInstrmGnlAttrbts.ShrtNm")) \
    .withColumn("issuer_request", func.col("TradgVnRltdAttrbts.IssrReq")) \
    .withColumn("admission_approval_date_by_issuer", func.col("TradgVnRltdAttrbts.AdmssnApprvlDtByIssr")) \
    .withColumn("request_for_admission_date", func.col("TradgVnRltdAttrbts.ReqForAdmssnDt")) \
    .withColumn("first_trade_date", func.col("TradgVnRltdAttrbts.FrstTradDt")) \
    .withColumn("termination_date", func.col("TradgVnRltdAttrbts.TermntnDt")) \
    .withColumn("notional_currency", func.col("FinInstrmGnlAttrbts.NtnlCcy")) \
    .withColumn("total_issued_nominal_amount", func.col("DebtInstrmAttrbts.TtlIssdNmnlAmt._VALUE")) \
    .withColumn("total_issued_nominal_currency", func.col("DebtInstrmAttrbts.TtlIssdNmnlAmt._Ccy")) \
    .withColumn("maturity_date", func.col("DebtInstrmAttrbts.MtrtyDt")) \
    .withColumn("nominal_value_per_unit_amount", func.col("DebtInstrmAttrbts.NmnlValPerUnit._VALUE")) \
    .withColumn("nominal_value_per_unit_currency", func.col("DebtInstrmAttrbts.NmnlValPerUnit._Ccy")) \
    .withColumn("interest_rate_fixed", func.col("DebtInstrmAttrbts.IntrstRate.Fxd")) \
    .withColumn("interest_rate_floating_id_type", func.when(func.col("DebtInstrmAttrbts.IntrstRate.Fltg.RefRate.ISIN").isNotNull(), "ISIN")
                                          .when(func.col("DebtInstrmAttrbts.IntrstRate.Fltg.RefRate.Indx").isNotNull(), "Index")
                                          .when(func.col("DebtInstrmAttrbts.IntrstRate.Fltg.RefRate.Nm").isNotNull(), "Name")) \
    .withColumn("interest_rate_floating_id", func.when(func.col("interest_rate_floating_id_type") == "ISIN" ,func.col("DebtInstrmAttrbts.IntrstRate.Fltg.RefRate.ISIN"))
                                           .when(func.col("interest_rate_floating_id_type") == "Index", func.col("DebtInstrmAttrbts.IntrstRate.Fltg.RefRate.Indx")) \
                                           .when(func.col("interest_rate_floating_id_type") == "Name", func.col("DebtInstrmAttrbts.IntrstRate.Fltg.RefRate.Nm"))) \
    .withColumn("interest_rate_floating_term_value", func.col("DebtInstrmAttrbts.IntrstRate.Fltg.Term.Val")) \
    .withColumn("interest_rate_floating_term_unit", func.col("DebtInstrmAttrbts.IntrstRate.Fltg.Term.Unit")) \
    .withColumn("interest_rate_floating_spread", func.col("DebtInstrmAttrbts.IntrstRate.Fltg.BsisPtSprd")) \
    .withColumn("debt_seniority", func.col("DebtInstrmAttrbts.DebtSnrty")) \
    .withColumn("expiry_date", func.col("DerivInstrmAttrbts.XpryDt")) \
    .withColumn("price_multiplier", func.col("DerivInstrmAttrbts.PricMltplr")) \
    .withColumn("option_type", func.col("DerivInstrmAttrbts.OptnTp")) \
    .withColumn("option_exercise_style", func.col("DerivInstrmAttrbts.OptnExrcStyle")) \
    .withColumn("delivery_type", func.col("DerivInstrmAttrbts.DlvryTp")) \
    .withColumn("tech_publication_period_from_date", func.coalesce(*_period_start(df))) \
    .withColumn("tech_publication_period_to_date", func.coalesce(
        func.col("TechAttrbts.PblctnPrd.ToDt"),
        func.col("TechAttrbts.PblctnPrd.FrDtToDt.ToDt"),
        func.col("TechAttrbts.PblctnPrd.Dt"))) \
    .withColumn("tech_relevant_competent_authority", func.col("TechAttrbts.RlvntCmptntAuthrty")) \
    .withColumn("tech_relevant_trading_venue", func.col("TechAttrbts.RlvntTradgVn")) \
    .select(*ANALYTICS_COLUMNS, *keep)

    return df


#: The two schemas the translation is applied to. The names are kept because
#: they say which file the frame came from where it is called.
translate_xml_to_analytics_schema_017_001_02 = translate_xml_to_analytics_schema
translate_xml_to_analytics_schema_036_001_03 = translate_xml_to_analytics_schema


#: What this module offers. The historical database and the compact table of the Silver layer.
__all__ = [
    "ANALYTICS_COLUMNS",
    "COMMIT_TAG_PREFIX",
    "COMPACTION_WEEKDAY",
    "COMPACT_NEVER",
    "COMPACT_WEEKLY",
    "DECIMAL_COLUMNS",
    "OPTIMIZE_FILE_SIZE",
    "OPTIMIZE_SIZE_CONFS",
    "PARTITION_PREFIX",
    "REFERENCE_DATE_FORMAT",
    "RESUME_COMMITS",
    "RETENTION_CHECK_CONF",
    "REWRITING_OPERATIONS",
    "ROW_GROUP_SIZE",
    "ROW_GROUP_SIZE_CONF",
    "SOURCE_FIELDS",
    "SPAN_SEPARATOR",
    "VACUUM_RETENTION_HOURS",
    "check_incoming_records",
    "check_instrument_key",
    "check_publication_period",
    "commit_tag",
    "committed_steps",
    "compact_silver_main",
    "declare_silver_main_layout",
    "dltins_partitions",
    "dltins_reference_dates",
    "finished_files",
    "format_reference_date",
    "fulins_reference_dates",
    "get_analytical_fields",
    "initialise_firds_database",
    "list_reference_dates",
    "compaction_file_size",
    "migrate_silver_main_to_decimal",
    "moved_back_to",
    "parse_reference_date",
    "read_bronze_partition",
    "read_cancellations",
    "read_daily_changes",
    "read_dltins_partition",
    "read_fulins_partition",
    "row_group_size",
    "span_bounds",
    "span_in_flight",
    "span_label",
    "tagged_commits",
    "translate_xml_to_analytics_schema",
    "translate_xml_to_analytics_schema_017_001_02",
    "translate_xml_to_analytics_schema_036_001_03",
    "update_from_bronze_to_silver_main",
    "update_from_silver_main_to_silver_compact",
    "upsert_from_bronze",
    "upsert_from_bronze_daily",
    "vacuum_silver_main",
    "watermark_from_commits",
]
