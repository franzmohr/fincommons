"""The GLEIF files of the landing zone, as the Bronze layer keeps them.

One parquet table per file, named as the file is -- the publication, the level
and whether it is a full copy or a delta -- and holding the columns of
:data:`fincommons.gleif.common.SOURCE_COLUMNS` under the names GLEIF gives
them, every one as text. A column a file lacks is empty rather
than missing, so every file of a level has the same columns. A file may lack
a column GLEIF did not yet publish when it was written -- a history begun in
2018 reads copies from before several were added -- or one GLEIF leaves out
of it, the deletions only a delta of Level 2 reports
(:data:`MAY_BE_MISSING`). It is refused where it lacks a column the latest
full copy before it delivered (the latest delta, for the deletions; see
:func:`check_missing_columns`): GLEIF renaming a header would otherwise empty that
column in every record, and the history would open a new version of each of
them.

Spark reads the csv, since the full copy of Level 1 is 4.7 GB unzipped; see
:func:`fincommons.entitymasterdata.bronze.import_registers_with_spark` for why
it is extracted beside the Bronze layer rather than into a temporary directory
and why the reader needs both the quote as escape and ``multiLine``.
"""

from __future__ import annotations

import os
import shutil
import zipfile

from . import common
from .landing import parse_landing_name
import logging

from ..log import context

logger = logging.getLogger(__name__)


#: The columns of :data:`fincommons.gleif.common.SOURCE_COLUMNS` a file of a
#: level and kind may lack: a full copy of Level 2 carries no deletions.
MAY_BE_MISSING = {("level_2", common.FULL): ("DeletedAt",)}


def bronze_name(label, kind):
    """The name of the Bronze table of one file of a level."""
    return f"{label}-{kind}.parquet"


def bronze_files(config_path, level):
    """The files of one level the Bronze layer holds, oldest first.

    Returns
    -------
    list of tuple
        ``(label, kind, path)``.
    """
    folder = common.path_bronze(config_path, level)
    if not os.path.isdir(folder):
        return []
    found = []
    for name in os.listdir(folder):
        if not name.endswith(".parquet"):
            continue
        label, _, kind = name[:-len(".parquet")].rpartition("-")
        if kind in (common.FULL, common.DELTA) and label:
            found.append((label, kind, os.path.join(folder, name)))
    return sorted(found)


def check_missing_columns(spark, config_path, level, label, kind, missing, name):
    """Refuse a file that lacks a column the files before it delivered.

    Each missing column is set against the latest Bronze table of the level
    with an earlier label that can be expected to fill it: the latest full
    copy, which carries every record and so every column GLEIF publishes --
    a delta of a few thousand records can leave a sparse column empty --
    and, for a column only a delta carries (:data:`MAY_BE_MISSING`), the
    latest delta. A column that table held values in and this file does not
    carry has been renamed or dropped, and read as empty it would open a new
    version of every record. A column it held nothing in, or did not have,
    or no table before it at all, is a column not yet published, which is
    logged and left empty.

    Raises
    ------
    ValueError
        Where a missing column held values in the table it is set against.
    """
    from pyspark.sql import functions as func

    earlier = [f for f in bronze_files(config_path, level) if f[0] < label]
    fulls = [f for f in earlier if f[1] == common.FULL]
    deltas = [f for f in earlier if f[1] == common.DELTA]
    delta_only = set(MAY_BE_MISSING.get((level, common.FULL), ()))
    against = {}
    for column in missing:
        pool = (deltas if column in delta_only else fulls) or earlier
        if pool:
            against.setdefault(pool[-1], []).append(column)
    delivered, before = [], []
    for table, columns in sorted(against.items()):
        frame = read_bronze(spark, table[2])
        columns = [c for c in columns if c in frame.columns]
        if not columns:
            continue
        counts = frame.agg(
            *[func.count(func.col(f"`{c}`")).alias(c) for c in columns]).first()
        found = [c for c in columns if counts[c]]
        if found:
            delivered += found
            before.append(f"{table[0]}-{table[1]}")
    if delivered:
        raise ValueError(
            f"{name} lacks {len(delivered)} of the columns of {level} that "
            f"{' and '.join(before)} delivered: {', '.join(delivered[:5])}"
            f"{' ...' if len(delivered) > 5 else ''}. GLEIF may have renamed "
            f"them; see fincommons.gleif.common.SOURCE_COLUMNS."
        )
    logger.warning(
        "The file lacks columns not yet published, they are left empty",
        extra=context(module="gleif", layer="bronze", level=level, file=name,
                      columns="|".join(missing)),
    )


def import_file(spark, config_path, path):
    """Import one downloaded file into the Bronze layer.

    A file already imported is not imported again, and the table is written
    under another name and renamed once complete, so an import that dies half
    way leaves nothing the Silver layer would read.

    Returns
    -------
    str
        The path of the Bronze table.
    """
    from pyspark.sql import functions as func

    parsed = parse_landing_name(os.path.basename(path))
    if parsed is None:
        raise ValueError(f"{path!r} is not named as a GLEIF file is")
    label, level, kind = parsed
    folder = common.path_bronze(config_path, level)
    os.makedirs(folder, exist_ok=True)
    target = os.path.join(folder, bronze_name(label, kind))
    if os.path.exists(target):
        return target
    unzipped = target + ".unzip"
    partial = target + ".partial"
    try:
        with zipfile.ZipFile(path) as archive:
            members = [m for m in archive.namelist() if m.lower().endswith(".csv")]
            if len(members) != 1:
                raise ValueError(f"{path!r} holds {len(members)} csv files, not one")
            shutil.rmtree(unzipped, ignore_errors=True)
            os.makedirs(unzipped)
            archive.extract(members[0], unzipped)
        raw = (spark.read
               .option("header", "true")
               .option("inferSchema", "false")
               .option("nullValue", "")
               .option("quote", '"')
               .option("escape", '"')
               .option("multiLine", "true")
               .csv(os.path.join(unzipped, members[0])))
        if not set(raw.columns) & set(common.SOURCE_COLUMNS[level]):
            # A file cut short or a page saved under its name, not a header
            # GLEIF renamed: it has to be downloaded again.
            raise ValueError(
                f"{path!r} holds none of the columns of {level}. Delete it, so "
                f"that the next update downloads it again."
            )
        allowed = MAY_BE_MISSING.get((level, kind), ())
        missing = [name for name in common.SOURCE_COLUMNS[level]
                   if name not in raw.columns and name not in allowed]
        if missing:
            check_missing_columns(spark, config_path, level, label, kind,
                                  missing, os.path.basename(path))
        columns = [
            (func.col(f"`{name}`") if name in raw.columns
             else func.lit(None)).cast("string").alias(name)
            for name in common.SOURCE_COLUMNS[level]
        ]
        shutil.rmtree(partial, ignore_errors=True)
        raw.select(*columns).write.mode("overwrite").parquet(partial)
        os.replace(partial, target)
    finally:
        shutil.rmtree(unzipped, ignore_errors=True)
        shutil.rmtree(partial, ignore_errors=True)
    logger.info("Imported", extra=context(module="gleif", layer="bronze",
                                   level=level, file=os.path.basename(target)))
    return target


def read_bronze(spark, path):
    """One Bronze table of a level."""
    return spark.read.parquet(path)


__all__ = ["MAY_BE_MISSING", "bronze_files", "check_missing_columns", "bronze_name", "import_file", "read_bronze"]
