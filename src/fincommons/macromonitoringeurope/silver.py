"""Macroeconomic monitoring for Europe: the table of the observations in the Silver layer.

The table is rebuilt area by area. An area's partition is read afresh from
every file the Bronze layer holds for it -- the series of this run and those
of earlier runs alike -- and replaces the partition the table held, leaving
the other areas as they were. The series the module computes are computed
from the rows of their inputs on the way; see
:func:`fincommons.macromonitoringeurope.parse.compute`. The internal data set
of the area, where there is one, comes last and replaces a published series
it also holds; see :mod:`fincommons.macromonitoringeurope.internal`.

The table holds a few hundred thousand rows for all areas together, so the
files are read on the driver, in plain Python, and Spark is used for the
write alone.
"""

import logging
import os
import traceback

import pandas

from ..log import context, pipeline_run
from ..storage import replace_silver_partitions, silver_format
from .common import *
from .internal import internal_rows
from .parse import COLUMNS, AnswerError, compute, observations

logger = logging.getLogger(__name__)


def area_rows(config_path, area, catalogue=None):
    """The rows of the Silver table of one area, from its files in the Bronze layer.

    Returns the rows, as a pandas frame in the columns of the table, and the
    indicators whose file could not be read, which are left out and logged.
    The series of the internal data set of the area replace the published
    ones of the same indicator; a series the module computes is computed from
    the published inputs.
    """
    catalogue = indicators() if catalogue is None else catalogue
    frames, failed = [], []
    published = catalogue[catalogue["agency"] != COMPUTED]
    for _, row in published.iterrows():
        path = path_bronze_series(config_path, area, row["indicator"])
        if not applies_to(row, area) or not os.path.exists(path):
            continue
        try:
            with open(path, encoding="utf-8") as handle:
                frames.append(observations(row, area, handle.read()))
        except (AnswerError, ValueError, OSError):
            failed.append(row["indicator"])
            logger.error("A file of the Bronze layer cannot be read\n%s",
                         traceback.format_exc(),
                         extra=context(module=SOURCE, area=area, indicator=row["indicator"],
                                       path=path))
    rows = pandas.concat(frames, ignore_index=True) if frames \
        else pandas.DataFrame(columns=COLUMNS)
    computed = [compute(row, area, rows)
                for _, row in catalogue[catalogue["agency"] == COMPUTED].iterrows()
                if applies_to(row, area)]
    computed = [frame for frame in computed if len(frame)]
    if computed:
        rows = pandas.concat([rows] + computed, ignore_index=True)
    own = internal_rows(config_path, area)
    if len(own):
        rows = rows[~rows["indicator"].isin(set(own["indicator"]))]
        rows = pandas.concat([rows, own], ignore_index=True) if len(rows) else own
    return rows[COLUMNS].reset_index(drop=True), failed


def update_silver_macromonitoringeurope(spark, config_path, areas, file_format=None):
    """Rebuild the partitions of some areas from the Bronze layer.

    An area the Bronze layer holds no series for is left as it was in the
    table, so that a run that reached no publisher does not empty it.

    Parameters
    ----------
    spark: pyspark.sql.session.SparkSession
        An active Spark session.
    config_path: str
        Path to the configuration file, where paths are specified. This must be a yaml-file.
    areas: str or list of str
        The areas, see :func:`fincommons.macromonitoringeurope.check_area`.
    file_format: str, optional
        Format of the table, ``'parquet'`` or ``'delta'``. Where it is left
        out the configuration file and the table on disk decide.

    Returns
    -------
    dict
        The outcome: ``rows`` written, ``areas`` rebuilt, and ``failed`` and
        ``failed_sources`` for the files that could not be read, named
        ``silver/<area>/<indicator>``.
    """
    areas = check_areas(areas)
    ref = ref_silver_macromonitoringeurope(config_path)
    file_format = silver_format(ref, file_format)
    with pipeline_run(logger, "update_silver_macromonitoringeurope", module=SOURCE,
                      areas=",".join(areas), file_format=file_format) as outcome:
        outcome.update(rows=0, areas=[], failed=0, failed_sources=[])
        catalogue = indicators()
        frames = []
        for area in areas:
            rows, failed = area_rows(config_path, area, catalogue)
            outcome["failed"] += len(failed)
            outcome["failed_sources"] += [f"silver/{area}/{name}" for name in failed]
            if rows.empty:
                logger.warning("The Bronze layer holds no series of the area; its "
                               "partition is left as it was",
                               extra=context(module=SOURCE, area=area))
                continue
            frames.append(rows)
            outcome["areas"].append(area)
        if frames:
            rows = pandas.concat(frames, ignore_index=True)[silver_schema.names]
            # pandas 3 keeps text in Arrow-backed columns, which Spark's Arrow
            # conversion does not take and falls back from, row by row, with a
            # warning. As plain Python objects they convert directly.
            rows = rows.astype({c: object for c in rows.columns
                                if pandas.api.types.is_string_dtype(rows[c])})
            df = spark.createDataFrame(rows, schema=silver_schema)
            replace_silver_partitions(df, ref, "ref_area", outcome["areas"], file_format)
            outcome["rows"] = len(rows)
    return outcome


__all__ = ["area_rows", "update_silver_macromonitoringeurope"]
