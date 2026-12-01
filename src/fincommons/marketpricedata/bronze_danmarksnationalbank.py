"""Market price data: the series published by Danmarks Nationalbank.

DESTR, the Danish krone short-term rate, is the risk-free overnight rate of the
krone. Danmarks Nationalbank publishes it in its table ``DNRENTD`` of interest
rates and share indices by day, which the Statbank API of Statistics Denmark
answers as CSV: instrument ``DESNAA``, the reference rate, measured as the
daily rate in per cent (``OPGOER=E``).

The answer writes a date as ``2023M07D26`` and a number with a decimal comma,
and a day without a rate as ``..``. Its rows are not in date order.

The series is downloaded whole on every run, as SOFR and NOWA are: it is one
small answer, and asking for all of it is how a revision of an older value
arrives.

Source: https://www.statbank.dk/DNRENTD
"""

import re
import warnings

from pyspark.sql.types import DoubleType, StringType, StructField, StructType

from .common import *
from .download import downloaded, read_answer_text, write_whole_series

#: Where the Statbank API answers, and what is asked for: the whole history.
DANMARKSNATIONALBANK_DESTR_URL = "https://api.statbank.dk/v1/data/DNRENTD/BULK"
DANMARKSNATIONALBANK_PARAMETERS = {"INSTRUMENT": "DESNAA", "LAND": "DK", "OPGOER": "E",
                             "Tid": "*", "delimiter": "Semicolon"}

#: The shape the Bronze layer stores DESTR in.
DANMARKSNATIONALBANK_SCHEMA = StructType([
    StructField("date", StringType(), nullable=False),
    StructField("destr", DoubleType(), nullable=True),
])

_STATBANK_DAY = re.compile(r"^(\d{4})M(\d{2})D(\d{2})$")


def parse_statbank_day(text):
    """``2023M07D26`` as ``2023-07-26``; anything else is returned as it is,
    so that the strict parsing of the date in the Bronze step refuses it."""
    match = _STATBANK_DAY.match(text.strip())
    return "-".join(match.groups()) if match else text


def parse_statbank_number(text):
    """A number written with a decimal comma, or None for ``..`` and empty."""
    text = text.strip().strip('"')
    if text in ("", "..", "."):
        return None
    return float(text.replace(".", "").replace(",", ".")) if "," in text else float(text)


def update_bronze_danmarksnationalbank(spark, config_path):
    """Import the Danmarks Nationalbank data sets into the Bronze layer.

    Parameters
    ----------
    spark: pyspark.sql.session.SparkSession
        An open Spark session.
    config_path: str
        Path to the configuration file, where paths are specified. This must be a yaml-file.

    Examples
    --------
    >>> update_bronze_danmarksnationalbank(spark, "path/to/configuration/file")
    """
    update_bronze_danmarksnationalbank_destr(spark, config_path)


def update_bronze_danmarksnationalbank_destr(spark, config_path):
    """Download DESTR from Statbank into the Bronze layer.

    Parameters
    ----------
    spark: pyspark.sql.session.SparkSession
        An open Spark session.
    config_path: str
        Path to the configuration file, where paths are specified. This must be a yaml-file.

    Examples
    --------
    >>> update_bronze_danmarksnationalbank_destr(spark, "path/to/configuration/file")
    """
    with downloaded(DANMARKSNATIONALBANK_DESTR_URL, "DANMARKSNATIONALBANK", params=DANMARKSNATIONALBANK_PARAMETERS,
                    file_name="download.csv") as file_path:
        lines = read_answer_text(file_path).splitlines()
        rows = []
        if lines:
            header = [name.strip() for name in lines[0].split(";")]
            if {"TID", "INDHOLD"} <= set(header):
                at = {name: header.index(name) for name in header}
                for line in lines[1:]:
                    fields = line.split(";")
                    if len(fields) != len(header):
                        continue
                    rows.append((parse_statbank_day(fields[at["TID"]]),
                                 parse_statbank_number(fields[at["INDHOLD"]])))

        write_whole_series(spark, rows, DANMARKSNATIONALBANK_SCHEMA, "destr", "DANMARKSNATIONALBANK",
                           DANMARKSNATIONALBANK_DESTR_URL, path_bronze_danmarksnationalbank_destr(config_path))


# The names before the source was renamed from NATIONALBANKEN after 0.8.0, kept
# for a release so that code calling them keeps working; they warn.

def update_bronze_nationalbanken(spark, config_path):
    """Deprecated: :func:`update_bronze_danmarksnationalbank`."""
    warnings.warn("update_bronze_nationalbanken is now update_bronze_danmarksnationalbank",
                  DeprecationWarning, stacklevel=2)
    update_bronze_danmarksnationalbank(spark, config_path)


def update_bronze_nationalbanken_destr(spark, config_path):
    """Deprecated: :func:`update_bronze_danmarksnationalbank_destr`."""
    warnings.warn("update_bronze_nationalbanken_destr is now update_bronze_danmarksnationalbank_destr",
                  DeprecationWarning, stacklevel=2)
    update_bronze_danmarksnationalbank_destr(spark, config_path)
