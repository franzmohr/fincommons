"""Market price data: the overnight rates of five more central banks in the Silver layer.

Each rate reaches the table under an identifier that names the rate and not
the publisher, as ``ON-SOFR`` and ``ON-SONA`` do: ``ON-SARON``, ``ON-TONA``,
``ON-SWESTR``, ``ON-NOWA`` and ``ON-CORRA``. The rates are in per cent per
annum, as the publishers write them. What the Bronze layer holds beside the
rate stays there; see the Bronze module of each bank, from
:mod:`~fincommons.marketpricedata.bronze_snb` to
:mod:`~fincommons.marketpricedata.bronze_boc`.
"""

import pyspark.sql.functions as func

from .common import *

#: The Silver identifier of each rate, the Bronze data set it is read from,
#: the column holding it and, for a data set holding several rates, the row
#: it is on.
CENTRAL_BANK_RATES = {
    "SNB": ("ON-SARON", path_bronze_snb_saron, "value", ("series", "SARON")),
    "BOJ": ("ON-TONA", path_bronze_boj_tona, "tona", None),
    "RIKSBANK": ("ON-SWESTR", path_bronze_riksbank_swestr, "swestr", None),
    "NORGESBANK": ("ON-NOWA", path_bronze_norgesbank_nowa, "nowa", None),
    "BOC": ("ON-CORRA", path_bronze_boc_corra, "corra", None),
}


def _update_silver_central_bank(spark, config_path, source):
    instr_id, path, value_column, row = CENTRAL_BANK_RATES[source]

    bronze = read_bronze(spark, path(config_path), source)
    if bronze is None:
        return

    if row is not None:
        bronze = bronze.filter(func.col(row[0]) == row[1])

    bronze = bronze \
        .filter(func.col(value_column).isNotNull()) \
        .withColumn("instr_id", func.lit(instr_id)) \
        .withColumnRenamed("date", "ref_date") \
        .withColumnRenamed(value_column, "value") \
        .select("ref_date", "instr_id", "value")

    standard_upsert(spark, config_path, bronze)


def update_silver_snb(spark, config_path):
    """Import SARON into the Silver layer as ``ON-SARON``."""
    _update_silver_central_bank(spark, config_path, "SNB")


def update_silver_boj(spark, config_path):
    """Import TONA into the Silver layer as ``ON-TONA``."""
    _update_silver_central_bank(spark, config_path, "BOJ")


def update_silver_riksbank(spark, config_path):
    """Import SWESTR into the Silver layer as ``ON-SWESTR``."""
    _update_silver_central_bank(spark, config_path, "RIKSBANK")


def update_silver_norgesbank(spark, config_path):
    """Import NOWA into the Silver layer as ``ON-NOWA``."""
    _update_silver_central_bank(spark, config_path, "NORGESBANK")


def update_silver_boc(spark, config_path):
    """Import CORRA into the Silver layer as ``ON-CORRA``."""
    _update_silver_central_bank(spark, config_path, "BOC")
