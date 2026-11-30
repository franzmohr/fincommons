"""Market price data: the series published by the Bank of Canada.

CORRA, the Canadian overnight repo rate average, is the risk-free overnight
rate of the Canadian dollar. The Bank publishes it as series ``AVG.INTWO`` of
its Valet service, which answers as JSON.

The series is downloaded whole on every run, as SOFR and SONIA are: it is one
small answer, and asking for all of it is how a revision of an older value
arrives.

Source: https://www.bankofcanada.ca/valet/docs
"""

from pyspark.sql.types import DoubleType, StringType, StructField, StructType

from .common import *
from .download import downloaded, parse_rate, read_answer_json, write_whole_series

#: Where the Valet service answers. Asked for without a start date it answers
#: with the whole history.
BOC_CORRA_URL = "https://www.bankofcanada.ca/valet/observations/AVG.INTWO/json"

#: The shape the Bronze layer stores CORRA in.
BOC_SCHEMA = StructType([
    StructField("date", StringType(), nullable=False),
    StructField("corra", DoubleType(), nullable=True),
])


def update_bronze_boc(spark, config_path):
    """Import the Bank of Canada data sets into the Bronze layer.

    Parameters
    ----------
    spark: pyspark.sql.session.SparkSession
        An open Spark session.
    config_path: str
        Path to the configuration file, where paths are specified. This must be a yaml-file.

    Examples
    --------
    >>> update_bronze_boc(spark, "path/to/configuration/file")
    """
    # CORRA
    update_bronze_boc_corra(spark, config_path)


def update_bronze_boc_corra(spark, config_path):
    """Download CORRA from the Bank of Canada into the Bronze layer.

    Each observation of the answer is a date and the rate written as text.

    Parameters
    ----------
    spark: pyspark.sql.session.SparkSession
        An open Spark session.
    config_path: str
        Path to the configuration file, where paths are specified. This must be a yaml-file.

    Examples
    --------
    >>> update_bronze_boc_corra(spark, "path/to/configuration/file")
    """
    with downloaded(BOC_CORRA_URL, "BOC", file_name="download.json") as file_path:
        answer = read_answer_json(file_path, "BOC", BOC_CORRA_URL)
        observations = answer.get("observations") if isinstance(answer, dict) else None
        rows = [
            (str(item.get("d")), parse_rate((item.get("AVG.INTWO") or {}).get("v")))
            for item in observations or []
            if isinstance(item, dict)
        ]

        write_whole_series(spark, rows, BOC_SCHEMA, "corra", "BOC", BOC_CORRA_URL,
                           path_bronze_boc_corra(config_path))
