"""Market price data: the series published by Norges Bank.

NOWA, the Norwegian overnight weighted average, is the risk-free overnight rate
of the krone. Norges Bank publishes it as series ``B.NOWA.ON.R`` of its
``SHORT_RATES`` data flow, which its SDMX API answers as CSV.

Beside the rate the Bank states how each day's rate was arrived at -- traded,
calculated normally, estimated, calculated by the alternative method or set to
the key policy rate -- and that is kept in the Bronze layer, because the Silver
table can hold the rate alone.

The series is downloaded whole on every run, as SOFR and SONIA are: it is one
small answer, and asking for all of it is how a revision of an older value
arrives.

Source: https://app.norges-bank.no/query/
"""

from pyspark.sql.types import DoubleType, StringType, StructField, StructType

from .common import *
from .download import downloaded, parse_rate, read_answer_text, write_whole_series

#: Where the SDMX API answers, and what is asked for: the whole history.
NORGESBANK_NOWA_URL = "https://data.norges-bank.no/api/data/SHORT_RATES/B.NOWA.ON.R"
NORGESBANK_PARAMETERS = {"format": "csv", "startPeriod": "1990-01-01", "locale": "en"}

#: The shape the Bronze layer stores NOWA in, with its calculation method.
NORGESBANK_SCHEMA = StructType([
    StructField("date", StringType(), nullable=False),
    StructField("nowa", DoubleType(), nullable=True),
    StructField("calculation_method", StringType(), nullable=True),
])


def update_bronze_norgesbank(spark, config_path):
    """Import the Norges Bank data sets into the Bronze layer.

    Parameters
    ----------
    spark: pyspark.sql.session.SparkSession
        An open Spark session.
    config_path: str
        Path to the configuration file, where paths are specified. This must be a yaml-file.

    Examples
    --------
    >>> update_bronze_norgesbank(spark, "path/to/configuration/file")
    """
    # NOWA
    update_bronze_norgesbank_nowa(spark, config_path)


def update_bronze_norgesbank_nowa(spark, config_path):
    """Download NOWA from Norges Bank into the Bronze layer.

    The answer is SDMX in CSV, separated by semicolons, with a code and a label
    for every dimension. The rate is ``OBS_VALUE`` and the date
    ``TIME_PERIOD``; ``CALC_METHOD`` is kept beside it.

    Parameters
    ----------
    spark: pyspark.sql.session.SparkSession
        An open Spark session.
    config_path: str
        Path to the configuration file, where paths are specified. This must be a yaml-file.

    Examples
    --------
    >>> update_bronze_norgesbank_nowa(spark, "path/to/configuration/file")
    """
    with downloaded(NORGESBANK_NOWA_URL, "NORGESBANK", params=NORGESBANK_PARAMETERS,
                    file_name="download.csv") as file_path:
        lines = read_answer_text(file_path).splitlines()
        rows = []
        if lines:
            header = lines[0].split(";")
            if {"TIME_PERIOD", "OBS_VALUE"} <= set(header):
                at = {name: header.index(name) for name in header}
                for line in lines[1:]:
                    fields = line.split(";")
                    if len(fields) != len(header):
                        continue
                    rows.append((fields[at["TIME_PERIOD"]], parse_rate(fields[at["OBS_VALUE"]]),
                                 fields[at["CALC_METHOD"]] if "CALC_METHOD" in at else None))

        write_whole_series(spark, rows, NORGESBANK_SCHEMA, "nowa", "NORGESBANK",
                           NORGESBANK_NOWA_URL, path_bronze_norgesbank_nowa(config_path))
