"""Market price data: the interest rates of the Bundesschatz.

The Bundesschatz is the savings product the Republic of Austria sells to
private investors through the Österreichische Bundesfinanzierungsagentur
(OeBFA): a deposit with a fixed rate for a term from one month to ten years,
classic or "green". The site https://www.bundesschatz.at shows the rate of
each term, and reads it from a JSON answer of its own backend, which this
module reads too. A rate holds for the money that arrives on its date, its
value date, and stays fixed for the whole term.

**The answer holds no history.** It gives each term's rate for the next value
date or two (the rate shown switches to the next banking day at noon), never
the rates of the past. So the Bronze layer is not written over, as it is for
the central bank rates, but added to: each run appends what it read, with the
time it read it, and the history is what the runs have collected. A value date
the runs missed has no rate; to have every banking day, run the update every
banking day. Where two runs read a rate for the same value date, the later one
is the one the Silver layer keeps.

Each term reaches the table as ``BS-`` with its length and unit and, for a
green Bundesschatz, a trailing ``G``: ``BS-1M``, ``BS-6MG``, ``BS-12M``,
``BS-4YG``, ``BS-10Y``. A term the site starts to offer is named the same way
without a change here. The rate is in per cent per annum, as the site shows
it.

Source: https://www.bundesschatz.at
"""

import datetime

from pyspark.sql.types import (BooleanType, DateType, DoubleType, IntegerType, StringType, StructField,
                               StructType, TimestampType)

from .common import *
from .download import downloaded, read_answer_json

#: Where the site reads the rates. It asks the first address and falls back
#: to the second, which is the one answering at present; so does this module.
BUNDESSCHATZ_URLS = (
    "https://www.bundesschatz.at/public-backend/api/public-products",
    "https://www.bundesschatz.at/customer-backend/api/public-products",
)

#: The unit letter of a term in the answer and in the Silver identifier.
BUNDESSCHATZ_PERIODS = {"M": "M", "Y": "Y"}

#: The prefix of the Silver identifier of a Bundesschatz rate.
BUNDESSCHATZ_PREFIX = "BS-"

#: The shape the Bronze layer stores each rate read in.
BUNDESSCHATZ_SCHEMA = StructType([
    StructField("date", DateType(), nullable=False),
    StructField("product_key", StringType(), nullable=True),
    StructField("period_interval", StringType(), nullable=True),
    StructField("period_value", IntegerType(), nullable=True),
    StructField("green", BooleanType(), nullable=True),
    StructField("bond_isin", StringType(), nullable=True),
    StructField("interest_rate", DoubleType(), nullable=True),
    StructField("retrieved_at", TimestampType(), nullable=False),
])


def bundesschatz_identifier(period_interval, period_value, green):
    """The Silver identifier of a Bundesschatz term, or None for a term it cannot name.

    Examples
    --------
    >>> bundesschatz_identifier("M", 6, True)
    'BS-6MG'
    >>> bundesschatz_identifier("Y", 10, False)
    'BS-10Y'
    """
    unit = BUNDESSCHATZ_PERIODS.get(str(period_interval or "").upper())
    if unit is None or not isinstance(period_value, int) or isinstance(period_value, bool) \
            or period_value <= 0:
        return None
    return f"{BUNDESSCHATZ_PREFIX}{period_value}{unit}{'G' if green else ''}"


def _whole_number(value):
    if isinstance(value, bool):
        return None
    if isinstance(value, int):
        return value
    if isinstance(value, float) and value.is_integer():
        return int(value)
    return None


def _rate(value):
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        return None
    return float(value)


def read_bundesschatz_answer(answer, retrieved_at):
    """The rows of the Bronze layer in an answer of the site.

    A product the answer does not describe as a term in months or years, and a
    rate that is no number or whose date is no ``YYYY-MM-DD`` date, is no row.
    """
    products = answer.get("data") if isinstance(answer, dict) else None
    rows = []
    for product in products if isinstance(products, list) else []:
        if not isinstance(product, dict):
            continue
        info = product.get("productDisplayInfo")
        info = info if isinstance(info, dict) else {}
        interval = info.get("periodInterval")
        value = _whole_number(info.get("periodValue"))
        green = info.get("green") is True
        if bundesschatz_identifier(interval, value, green) is None:
            continue
        rates = product.get("interestRates")
        for rate in rates if isinstance(rates, list) else []:
            if not isinstance(rate, dict):
                continue
            text, interest = str(rate.get("date")), _rate(rate.get("interestRate"))
            try:
                date = datetime.date.fromisoformat(text) if len(text) == 10 else None
            except ValueError:
                date = None
            if date is None or interest is None:
                continue
            rows.append((date, info.get("productKey"), str(interval).upper(), value, green,
                         info.get("bondIsin") or None, interest, retrieved_at))
    return rows


def _now():
    """The time a run reads the rates, in UTC to the second."""
    return datetime.datetime.now(datetime.timezone.utc).replace(tzinfo=None, microsecond=0)


def update_bronze_bundesschatz(spark, config_path):
    """Add the Bundesschatz rates the site shows today to the Bronze layer.

    The rates are appended, not written over what earlier runs collected; see
    the module docstring. An answer without a single rate fails the run,
    naming the source, and adds nothing.

    Parameters
    ----------
    spark: pyspark.sql.session.SparkSession
        An open Spark session.
    config_path: str
        Path to the configuration file, where paths are specified. This must be a yaml-file.

    Examples
    --------
    >>> update_bronze_bundesschatz(spark, "path/to/configuration/file")
    """
    retrieved_at = _now()
    rows, url, failure = [], None, None
    for url in BUNDESSCHATZ_URLS:
        try:
            with downloaded(url, "BUNDESSCHATZ", file_name="download.json") as file_path:
                rows = read_bundesschatz_answer(
                    read_answer_json(file_path, "BUNDESSCHATZ", url), retrieved_at)
        except Exception as error:      # the site falls back to the next address too
            failure = error
            continue
        if rows:
            break
    if not rows:
        if failure is not None:
            raise failure
        raise ValueError(
            f"The answer of BUNDESSCHATZ to {url} holds no rate. Nothing is "
            "added to the Bronze layer, which keeps the rates it held.")

    spark.createDataFrame(rows, BUNDESSCHATZ_SCHEMA) \
        .write.mode("append").parquet(path_bronze_bundesschatz_rates(config_path))
