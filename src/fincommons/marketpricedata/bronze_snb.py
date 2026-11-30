"""Market price data: the series published by the Swiss National Bank.

SARON, the Swiss average rate overnight, is the risk-free overnight rate of the
Swiss franc. It is taken from the SNB's data portal, cube ``snbgwdzid``, which
the Bank answers as CSV.

The cube holds several rates, and the rate of a day on which it was not fixed
is an empty field. SARON is the row whose dimension ``D0`` is ``SARON``; it is
rounded to two decimals in this cube. The cube of repo rates states it to six,
but is published two weeks later, and for a discount curve a current rate
matters more than a fourth decimal.

The series is downloaded whole on every run, as SOFR and SONIA are: it is one
small answer, and asking for all of it is how a revision of an older value
arrives.

Source: https://data.snb.ch/en/topics/ziredev
"""

from pyspark.sql.types import DoubleType, StringType, StructField, StructType

from .common import *
from .download import downloaded, parse_rate, read_answer_text, write_whole_series

#: Where the cube SARON is published in answers. The request asks for the
#: whole history.
SNB_CUBE_URL = "https://data.snb.ch/api/cube/snbgwdzid/data/csv/en"

#: The shape the Bronze layer stores the cube in: every rate of it, by date.
SNB_SCHEMA = StructType([
    StructField("date", StringType(), nullable=False),
    StructField("series", StringType(), nullable=False),
    StructField("value", DoubleType(), nullable=True),
])


def update_bronze_snb(spark, config_path):
    """Import the Swiss National Bank data sets into the Bronze layer.

    Parameters
    ----------
    spark: pyspark.sql.session.SparkSession
        An open Spark session.
    config_path: str
        Path to the configuration file, where paths are specified. This must be a yaml-file.

    Examples
    --------
    >>> update_bronze_snb(spark, "path/to/configuration/file")
    """
    # SARON
    update_bronze_snb_saron(spark, config_path)


def update_bronze_snb_saron(spark, config_path):
    """Download the SNB cube SARON is published in into the Bronze layer.

    The whole cube is kept, every rate of it, since it is one small answer;
    the Silver stage takes SARON from it. The answer opens with three lines
    describing the cube, which are skipped: the observations begin after the
    line ``"Date";"D0";"Value"``.

    Parameters
    ----------
    spark: pyspark.sql.session.SparkSession
        An open Spark session.
    config_path: str
        Path to the configuration file, where paths are specified. This must be a yaml-file.

    Examples
    --------
    >>> update_bronze_snb_saron(spark, "path/to/configuration/file")
    """
    with downloaded(SNB_CUBE_URL, "SNB", file_name="download.csv") as file_path:
        rows = []
        for line in read_answer_text(file_path).splitlines():
            fields = [field.strip().strip('"') for field in line.split(";")]
            if len(fields) == 3 and fields[0][:1].isdigit():
                rows.append((fields[0], fields[1], parse_rate(fields[2])))

        write_whole_series(spark, rows, SNB_SCHEMA, "value", "SNB", SNB_CUBE_URL,
                           path_bronze_snb_saron(config_path))
