"""Market price data: the series published by the Bank of Japan.

TONA, the uncollateralised overnight call rate, is the risk-free overnight rate
of the yen. The Bank publishes it as series ``STRDCLUCON`` of its financial
markets database ``FM01``, which its statistics API answers as JSON.

The Bank answers with every calendar day up to the end of the period asked
for, and a day without a rate -- a weekend, a holiday, a day still to come --
carries ``null``. Those are dropped, as an empty value is everywhere else in
the module.

The series is downloaded whole on every run, as SOFR and SONIA are: it is one
small answer, and asking for all of it is how a revision of an older value
arrives.

Source: https://www.stat-search.boj.or.jp/info/api_manual_en.pdf
"""

from pyspark.sql.types import DoubleType, StringType, StructField, StructType

from .common import *
from .download import downloaded, parse_rate, read_answer_json, write_whole_series

#: Where the statistics API answers, and what is asked for: the whole history.
BOJ_API_URL = "https://www.stat-search.boj.or.jp/api/v1/getDataCode"
BOJ_PARAMETERS = {"format": "json", "lang": "en", "db": "FM01",
                  "code": "STRDCLUCON", "startDate": "198501",
                  # The API refuses a period beyond 2050.
                  "endDate": "205012"}

#: The shape the Bronze layer stores TONA in.
BOJ_SCHEMA = StructType([
    StructField("date", StringType(), nullable=False),
    StructField("tona", DoubleType(), nullable=True),
])


def update_bronze_boj(spark, config_path):
    """Import the Bank of Japan data sets into the Bronze layer.

    Parameters
    ----------
    spark: pyspark.sql.session.SparkSession
        An open Spark session.
    config_path: str
        Path to the configuration file, where paths are specified. This must be a yaml-file.

    Examples
    --------
    >>> update_bronze_boj(spark, "path/to/configuration/file")
    """
    # TONA
    update_bronze_boj_tona(spark, config_path)


def update_bronze_boj_tona(spark, config_path):
    """Download TONA from the Bank of Japan into the Bronze layer.

    The answer holds the dates and the rates as two parallel lists, dates
    written ``YYYYMMDD``.

    Parameters
    ----------
    spark: pyspark.sql.session.SparkSession
        An open Spark session.
    config_path: str
        Path to the configuration file, where paths are specified. This must be a yaml-file.

    Examples
    --------
    >>> update_bronze_boj_tona(spark, "path/to/configuration/file")
    """
    with downloaded(BOJ_API_URL, "BOJ", params=BOJ_PARAMETERS,
                    file_name="download.json") as file_path:
        answer = read_answer_json(file_path, "BOJ", BOJ_API_URL)
        rows = []
        for series in (answer.get("RESULTSET") if isinstance(answer, dict) else None) or []:
            values = series.get("VALUES") or {}
            for day, rate in zip(values.get("SURVEY_DATES") or [], values.get("VALUES") or []):
                day = str(day)
                rows.append((f"{day[:4]}-{day[4:6]}-{day[6:]}", parse_rate(rate)))

        write_whole_series(spark, rows, BOJ_SCHEMA, "tona", "BOJ", BOJ_API_URL,
                           path_bronze_boj_tona(config_path))
