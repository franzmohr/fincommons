"""Market price data: the exchange rates in the Silver layer.

The exchange rates are not downloaded again here. They are read from the Silver
table of :mod:`fincommons.exchangerate`, which is the one place they are
maintained, and a rate enters the combined table as the price of a currency
pair named ``BASE/QUOTE``.

Only the days a rate was quoted on are taken. The other table carries a rate
over weekends and holidays, and those days, marked ``imputed`` there, would
stand here as days the rate did not move: a volatility estimated from the
table came out up to a quarter too low.
"""

import logging

from pyspark.errors import AnalysisException
from pyspark.sql.functions import col, concat_ws

from .. import exchangerate as ex
from ..addressing import delta_table, delta_table_exists
from ..log import context
from .common import *

logger = logging.getLogger(__name__)


def update_silver_exchangerate(spark, config_path):
    """Import exchange rate data into Silver layer.

    Rates carried from an earlier day are left out, and removed from the table
    where an earlier version merged them.

    Parameters
    ----------
    spark: pyspark.sql.session.SparkSession
        An open Spark session.
    config_path: str
        Path to the configuration file, where paths are specified. This must be a yaml-file.

    Examples
    --------
    >>> update_silver_exchangerate(spark, "path/to/configuration/file")
    """

    # The table belongs to another module and may not be there: the
    # configuration may name no exchange rate layer (KeyError), or the layer
    # may hold no table yet (AnalysisException). Either way there is nothing to
    # merge and the run says so. Anything else is a failure of the source and
    # is raised, so that the run sets it aside with its traceback.
    try:
        bronze = ex.connect_to_exchangerate(spark, config_path)
        bronze.schema
    except (KeyError, AnalysisException) as err:
        bronze = None
        logger.warning(
            "The exchange rate table cannot be read, nothing is merged",
            extra=context(module="marketpricedata", layer="silver",
                          source="EXCHANGERATE", error=type(err).__name__))

    if bronze is not None:

        # Bring into the correct format
        bronze = bronze \
            .withColumn("instr_id", concat_ws("/", col("base"), col("quote"))) \
            .select("ref_date", "instr_id", "value", "imputed")

        _remove_carried_rates(spark, config_path, bronze.filter(col("imputed")))
        standard_upsert(spark, config_path,
                        bronze.filter(~col("imputed")).drop("imputed"))


def _remove_carried_rates(spark, config_path, carried):
    """Take the carried rates an earlier version merged out of the table.

    A row is removed only where it holds the carried value, so that a price
    another source has for the pair on that day stays.
    """
    ref = ref_silver_marketpricedata(config_path)
    if not delta_table_exists(spark, ref):
        return
    same = ["ref_date", "instr_id", "value"]
    held = delta_table(spark, ref).toDF().select(*same).filter(col("instr_id").contains("/"))
    if len(held.join(carried.select(*same), on=same, how="left_semi").head(1)) == 0:
        return
    delta_table(spark, ref).alias("s") \
        .merge(carried.select(*same).alias("c"),
               "s.instr_id = c.instr_id AND s.ref_date = c.ref_date AND s.value = c.value") \
        .whenMatchedDelete() \
        .execute()
    logger.info(
        "Carried exchange rates were removed from the Silver table",
        extra=context(module="marketpricedata", layer="silver", source="EXCHANGERATE"))
