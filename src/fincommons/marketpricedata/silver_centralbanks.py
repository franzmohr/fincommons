"""Market price data: the overnight rates of seven more central banks in the Silver layer.

Each rate reaches the table under an identifier that names the rate and not
the publisher, as ``ON-SOFR`` and ``ON-SONA`` do: ``ON-SARON``, ``ON-TONA``,
``ON-SWESTR``, ``ON-NOWA``, ``ON-CORRA`` and ``ON-DESTR``. The HKMA's two
HIBOR fixings are interbank rates and reach it as ``IBOR-HKDON`` and
``IBOR-HKD1M``, the identifiers of the other interbank fixings. The rates of the
Bundesschatz, the savings product of the Republic of Austria, reach it as
``BS-`` and their term, such as ``BS-12M``. The rates are in per cent per
annum, as the publishers write them. What the Bronze layer holds beside the
rate stays there; see the Bronze module of each bank, from
:mod:`~fincommons.marketpricedata.bronze_snb` to
:mod:`~fincommons.marketpricedata.bronze_boc`.
"""

import warnings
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
    "DANMARKSNATIONALBANK": ("ON-DESTR", path_bronze_danmarksnationalbank_destr, "destr", None),
}

#: The HIBOR fixings of the HKMA: the Silver identifier of each and the Bronze
#: column it is read from.
HKMA_RATES = {"IBOR-HKDON": "hibor_overnight", "IBOR-HKD1M": "hibor_fixing_1m"}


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


def update_silver_danmarksnationalbank(spark, config_path):
    """Import DESTR into the Silver layer as ``ON-DESTR``."""
    _update_silver_central_bank(spark, config_path, "DANMARKSNATIONALBANK")


def update_silver_hkma(spark, config_path):
    """Import the overnight and one-month HIBOR as ``IBOR-HKDON`` and ``IBOR-HKD1M``."""
    bronze = read_bronze(spark, path_bronze_hkma_hibor(config_path), "HKMA")
    if bronze is None:
        return

    rates = None
    for instr_id, column in HKMA_RATES.items():
        one = bronze \
            .filter(func.col(column).isNotNull()) \
            .select(func.col("date").alias("ref_date"), func.lit(instr_id).alias("instr_id"),
                    func.col(column).alias("value"))
        rates = one if rates is None else rates.unionByName(one)

    standard_upsert(spark, config_path, rates)


def update_silver_bundesschatz(spark, config_path):
    """Import the Bundesschatz rates as ``BS-1M``, ``BS-6MG``, ``BS-12M`` and so on.

    The reference date is the value date a rate holds for. Where several runs
    read a rate for one term and value date, the one read last is kept; see
    :mod:`~fincommons.marketpricedata.bronze_bundesschatz`.
    """
    from pyspark.sql.window import Window

    from .bronze_bundesschatz import BUNDESSCHATZ_PREFIX

    bronze = read_bronze(spark, path_bronze_bundesschatz_rates(config_path), "BUNDESSCHATZ")
    if bronze is None:
        return

    unit = func.upper(func.col("period_interval"))
    instr_id = func.when(
        unit.isin("M", "Y") & (func.col("period_value") > 0),
        func.concat(func.lit(BUNDESSCHATZ_PREFIX), func.col("period_value").cast("string"), unit,
                    func.when(func.col("green"), func.lit("G")).otherwise(func.lit(""))))
    latest = Window.partitionBy("ref_date", "instr_id").orderBy(func.col("retrieved_at").desc())
    rates = bronze \
        .filter(func.col("interest_rate").isNotNull()) \
        .select(func.col("date").alias("ref_date"), instr_id.alias("instr_id"),
                func.col("interest_rate").alias("value"), "retrieved_at") \
        .filter(func.col("instr_id").isNotNull()) \
        .withColumn("_latest", func.row_number().over(latest)) \
        .filter(func.col("_latest") == 1) \
        .select("ref_date", "instr_id", "value")

    standard_upsert(spark, config_path, rates)


# The names before the source was renamed from NATIONALBANKEN after 0.8.0, kept
# for a release so that code calling them keeps working; they warn.

def update_silver_nationalbanken(spark, config_path):
    """Deprecated: :func:`update_silver_danmarksnationalbank`."""
    warnings.warn("update_silver_nationalbanken is now update_silver_danmarksnationalbank",
                  DeprecationWarning, stacklevel=2)
    update_silver_danmarksnationalbank(spark, config_path)
