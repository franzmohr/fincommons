"""Market price data: the series published by the Hong Kong Monetary Authority.

The HKMA publishes the overnight and the one-month HIBOR, the Hong Kong
interbank offered rate, among its daily figures of interbank liquidity, which
its open API answers as JSON a thousand days at a time. Both are kept: they are
the short end of the curve of the Hong Kong dollar, which is an interbank curve
in this package -- HONIA, the risk-free overnight rate, is not among the
series the API offers -- and reach the table as ``IBOR-HKDON`` and
``IBOR-HKD1M``, as WIBOR and PRIBOR do.

The series is downloaded whole on every run, one page after another, as the
other central bank rates are: the history from 2002 is a few thousand rows, and
asking for all of it is how a revision of an older value arrives.

Source: https://apidocs.hkma.gov.hk/documentation/market-data-and-statistics/daily-monetary-statistics/daily-figures-interbank-liquidity/
"""

from pyspark.sql.types import DoubleType, StringType, StructField, StructType

from .common import *
from .download import downloaded, parse_rate, read_answer_json, write_whole_series

#: Where the API answers.
HKMA_HIBOR_URL = ("https://api.hkma.gov.hk/public/market-data-and-statistics/"
                  "daily-monetary-statistics/daily-figures-interbank-liquidity")

#: How many days one page holds; the API answers at most a thousand.
HKMA_PAGE_SIZE = 1000

#: The shape the Bronze layer stores the two rates in.
HKMA_SCHEMA = StructType([
    StructField("date", StringType(), nullable=False),
    StructField("hibor_overnight", DoubleType(), nullable=True),
    StructField("hibor_fixing_1m", DoubleType(), nullable=True),
])


def update_bronze_hkma(spark, config_path):
    """Import the HKMA data sets into the Bronze layer.

    Parameters
    ----------
    spark: pyspark.sql.session.SparkSession
        An open Spark session.
    config_path: str
        Path to the configuration file, where paths are specified. This must be a yaml-file.

    Examples
    --------
    >>> update_bronze_hkma(spark, "path/to/configuration/file")
    """
    update_bronze_hkma_hibor(spark, config_path)


def update_bronze_hkma_hibor(spark, config_path):
    """Download the overnight and one-month HIBOR into the Bronze layer.

    The pages are asked for in date order until one comes back short. A page
    whose answer is not the series fails the run, naming the source, and the
    Bronze layer keeps what the last run wrote.

    Parameters
    ----------
    spark: pyspark.sql.session.SparkSession
        An open Spark session.
    config_path: str
        Path to the configuration file, where paths are specified. This must be a yaml-file.

    Examples
    --------
    >>> update_bronze_hkma_hibor(spark, "path/to/configuration/file")
    """
    rows = []
    offset = 0
    while True:
        params = {"pagesize": HKMA_PAGE_SIZE, "offset": offset, "sortby": "end_of_date",
                  "sortorder": "asc", "fields": "end_of_date,hibor_overnight,hibor_fixing_1m"}
        with downloaded(HKMA_HIBOR_URL, "HKMA", params=params, file_name="download.json") as file_path:
            answer = read_answer_json(file_path, "HKMA", HKMA_HIBOR_URL)
        records = answer.get("result", {}).get("records", []) if isinstance(answer, dict) else []
        if not isinstance(records, list):
            records = []
        rows.extend((str(r.get("end_of_date", "")), parse_rate(r.get("hibor_overnight")),
                     parse_rate(r.get("hibor_fixing_1m")))
                    for r in records if isinstance(r, dict))
        if len(records) < HKMA_PAGE_SIZE:
            break
        offset += HKMA_PAGE_SIZE

    # A day is kept where either fixing is published: the two are separate
    # series, and a day without an overnight fixing still has its one-month one.
    write_whole_series(spark, rows, HKMA_SCHEMA, ("hibor_overnight", "hibor_fixing_1m"), "HKMA",
                       HKMA_HIBOR_URL, path_bronze_hkma_hibor(config_path))
