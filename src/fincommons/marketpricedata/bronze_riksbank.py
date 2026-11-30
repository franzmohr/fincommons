"""Market price data: the series published by Sveriges Riksbank.

SWESTR, the Swedish krona short-term rate, is the risk-free overnight rate of
the krona. The Riksbank publishes it from the 1st of September 2021 through its
SWESTR API, which answers as JSON.

Beside the rate the Riksbank states the percentiles and the volume it was drawn
from, how many transactions and agents it rests on, whether it was calculated
by the alternative method and whether it was republished. All of it is kept in
the Bronze layer, because the Silver table can hold the rate alone.

The series is downloaded whole on every run, as SOFR and SONIA are: it is one
small answer, and asking for all of it is how a revision of an older value
arrives.

Source: https://developer.api.riksbank.se
"""

from pyspark.sql.types import (BooleanType, DoubleType, LongType, StringType,
                               StructField, StructType)

from .common import *
from .download import downloaded, parse_rate, read_answer_json, write_whole_series

#: Where the SWESTR API answers, and what is asked for: the whole history.
RIKSBANK_SWESTR_URL = "https://api.riksbank.se/swestr/v1/all/SWESTR"
RIKSBANK_PARAMETERS = {"fromDate": "2021-09-01"}

#: The shape the Bronze layer stores SWESTR in, with what is stated beside it.
RIKSBANK_SCHEMA = StructType([
    StructField("date", StringType(), nullable=False),
    StructField("swestr", DoubleType(), nullable=True),
    StructField("percentile12_5", DoubleType(), nullable=True),
    StructField("percentile87_5", DoubleType(), nullable=True),
    StructField("volume", DoubleType(), nullable=True),
    StructField("number_of_transactions", LongType(), nullable=True),
    StructField("number_of_agents", LongType(), nullable=True),
    StructField("alternative_calculation", BooleanType(), nullable=True),
    StructField("alternative_calculation_reason", StringType(), nullable=True),
    StructField("publication_time", StringType(), nullable=True),
    StructField("republication", BooleanType(), nullable=True),
])


def update_bronze_riksbank(spark, config_path):
    """Import the Sveriges Riksbank data sets into the Bronze layer.

    Parameters
    ----------
    spark: pyspark.sql.session.SparkSession
        An open Spark session.
    config_path: str
        Path to the configuration file, where paths are specified. This must be a yaml-file.

    Examples
    --------
    >>> update_bronze_riksbank(spark, "path/to/configuration/file")
    """
    # SWESTR
    update_bronze_riksbank_swestr(spark, config_path)


def update_bronze_riksbank_swestr(spark, config_path):
    """Download SWESTR from Sveriges Riksbank into the Bronze layer.

    Parameters
    ----------
    spark: pyspark.sql.session.SparkSession
        An open Spark session.
    config_path: str
        Path to the configuration file, where paths are specified. This must be a yaml-file.

    Examples
    --------
    >>> update_bronze_riksbank_swestr(spark, "path/to/configuration/file")
    """
    with downloaded(RIKSBANK_SWESTR_URL, "RIKSBANK", params=RIKSBANK_PARAMETERS,
                    file_name="download.json") as file_path:
        answer = read_answer_json(file_path, "RIKSBANK", RIKSBANK_SWESTR_URL)
        rows = [
            (str(item.get("date")), parse_rate(item.get("rate")),
             parse_rate(item.get("pctl12_5")), parse_rate(item.get("pctl87_5")),
             parse_rate(item.get("volume")),
             item.get("numberOfTransactions"), item.get("numberOfAgents"),
             item.get("alternativeCalculation"), item.get("alternativeCalculationReason"),
             item.get("publicationTime"), item.get("republication"))
            for item in (answer if isinstance(answer, list) else [])
            if isinstance(item, dict)
        ]

        write_whole_series(spark, rows, RIKSBANK_SCHEMA, "swestr", "RIKSBANK",
                           RIKSBANK_SWESTR_URL, path_bronze_riksbank_swestr(config_path))
