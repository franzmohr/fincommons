"""Macroeconomic monitoring for Europe: the whole pipeline in one call."""

import logging

from ..log import context, pipeline_run
from ..storage import silver_format
from .bronze import update_bronze_macromonitoringeurope
from .common import (EA_MD_QD_AREAS, SOURCE, check_areas, create_directory_tree,
                     ref_silver_macromonitoringeurope)
from .silver import update_silver_macromonitoringeurope

logger = logging.getLogger(__name__)


def update_macromonitoringeurope(spark, config_path, areas=EA_MD_QD_AREAS,
                                 indicators=None, file_format=None):
    """Brings the macroeconomic series of some areas up to date, from the publishers to the table.

    This is the call a job scheduler makes. It sets up the directory tree,
    requests every series of the catalogue for each area from its publisher
    into the Bronze layer, and rebuilds the partitions of those areas in the
    Silver table. Nothing is kept as history: the table holds each series as
    its publisher last published it. The internal data set, where there is
    one, goes into the partitions of the areas it holds that the run
    rebuilds; see :mod:`fincommons.macromonitoringeurope.internal`. An
    internal data set the module cannot take stops the update of the Silver
    table, as a proprietary list of :mod:`fincommons.entitymasterdata` does,
    since the table would otherwise hold the published series where the
    organisation's own are meant to be.

    A series that fails is set aside and the run carries on, as in
    :func:`fincommons.marketpricedata.update_marketpricedata`; the failures
    are counted in the outcome and in a closing ``WARNING``, and the function
    returns rather than raises, so that the script a scheduler runs decides
    what a count above nought means.

    Parameters
    ----------
    spark: pyspark.sql.session.SparkSession
        An active Spark session.
    config_path: str
        Path to the configuration file, where paths are specified. This must be a yaml-file.
    areas: str or list of str
        The areas: one country by its ISO 3166-1 alpha-2 code (``"AT"``),
        several, or ``"EA"`` for the euro area. The euro area and the ten
        countries of EA-MD-QD where left out.
    indicators: list of str, optional
        Update these indicators only, with the inputs of the computed ones;
        every indicator of the catalogue where left out. The partitions of
        the areas are rebuilt from every file the Bronze layer holds, so the
        other indicators stay in the table.
    file_format: str, optional
        Format of the Silver table, ``'parquet'`` or ``'delta'``. Where it is
        left out the configuration file and the table on disk decide.

    Returns
    -------
    dict
        The outcome of the run. ``failed`` counts the series set aside in the
        two layers together and ``failed_sources`` names them;
        ``unavailable`` counts the series a publisher has none of for an
        area, which is no failure.

    Examples
    --------
    >>> outcome = update_macromonitoringeurope(spark, "paths.yaml", areas="AT")
    >>> outcome["failed"]
    0
    """
    areas = check_areas(areas)
    file_format = silver_format(ref_silver_macromonitoringeurope(config_path), file_format)
    with pipeline_run(logger, "update_macromonitoringeurope", module=SOURCE,
                      config_path=config_path, areas=",".join(areas),
                      file_format=file_format) as outcome:
        create_directory_tree(config_path)
        bronze = update_bronze_macromonitoringeurope(config_path, areas, indicators)
        silver = update_silver_macromonitoringeurope(spark, config_path, areas, file_format)
        outcome["collected"] = bronze["collected"]
        outcome["unavailable"] = bronze["unavailable"]
        outcome["rows"] = silver["rows"]
        outcome["failed"] = bronze["failed"] + silver["failed"]
        outcome["failed_sources"] = bronze["failed_sources"] + silver["failed_sources"]
        if outcome["failed"]:
            logger.warning("Series were set aside, the run did not update them",
                           extra=context(module=SOURCE, stage="update_macromonitoringeurope",
                                         failed=outcome["failed"],
                                         sources=",".join(outcome["failed_sources"])))
    return outcome


__all__ = ["update_macromonitoringeurope"]
