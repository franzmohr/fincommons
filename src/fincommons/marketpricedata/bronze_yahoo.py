"""Market price data: the closing prices published by Yahoo Finance.

The instruments to be downloaded are named by the mapping table shipped with
the package, which pairs an ISIN with the ticker Yahoo knows it under. The
Bronze layer is partitioned by the date of the download rather than overwritten,
because the source is queried for a date range and not for the whole history:
the partitions already present are what tells the next run where to carry on
from, which is what :func:`get_start_date` reads.

**The prices are the closes the instruments traded at.** Yahoo Finance adjusts
its history by default, and it adjusts it for two things: every dividend since
a date lowers the close shown for that date, and every split since it divides
the close by the split ratio. Neither is a price anyone dealt at -- an Allianz
share that closed at 156 euro on the 4th of January 2016 is shown at 92 once a
decade of dividends has been taken off it -- and both keep moving as new
dividends and splits come in, so a history collected in pieces would be adjusted
to a different day in every piece. :func:`traded_closes` takes the history
without the dividend adjustment and undoes the splits.
"""

from datetime import date, timedelta
from importlib import resources
import logging
import os
import time

import pandas as pd
from pyspark.sql.functions import to_date

from ..layout import rebalanced
from ..log import context
from .common import *

logger = logging.getLogger(__name__)


#: The first date a Yahoo Finance source is asked for where its Bronze layer
#: holds nothing yet.
#:
#: It is a default rather than a required argument so that a scheduled run needs
#: to say nothing at all: the value only ever applies to the first run of a
#: source, because every run after it carries on from the partitions. Yahoo
#: answers a request that begins before an instrument existed with whatever it
#: has, so a ticker listed later simply comes back from its own first day.
YAHOO_FIRST_DATE = "2000-01-01"

#: How many days before the end of the last download a run asks for again.
#:
#: Yahoo Finance does not fail a download when it cannot answer for some of the
#: tickers -- when it is rate limiting, typically -- but leaves those tickers
#: out and returns the rest. A run that carried on exactly where the last one
#: stopped would never go back for them, so one bad morning would leave a gap
#: in those series for good. Asking for the last fortnight again closes such a
#: gap on the next run that succeeds, and a fortnight is longer than any market
#: closure, so a ticker that brings back nothing over it is a ticker that
#: failed. The days asked for again are written into the new partition, and
#: the Silver stage keeps the newest delivery of each day.
YAHOO_REVISIT_DAYS = 14

#: The first date a ticker is asked for when it is added to a Bronze layer that
#: already holds a history.
#:
#: A run carries on from the partitions of its layer, which are shared by every
#: ticker in it, so a row added to the mapping table after the first run would
#: otherwise be asked for the last :data:`YAHOO_REVISIT_DAYS` days and never for
#: anything before them. A ticker the layer holds no price for is therefore
#: asked for from this date instead. It is later than :data:`YAHOO_FIRST_DATE`
#: on purpose: the mapping table was extended by some six thousand European
#: listings at once, and a quarter of a century of each would make that run the
#: largest the source ever makes.
YAHOO_NEW_TICKER_FIRST_DATE = "2020-01-01"

#: How many tickers one request to Yahoo Finance asks for. The source answers
#: a request for thousands of tickers slowly and in part, and a request that
#: fails costs only its own batch.
YAHOO_BATCH_SIZE = 200

#: How long a run waits between two batches, in seconds. Yahoo throttles a
#: client that asks too quickly, and a throttled request is not refused but
#: answered with no prices, which reads as a batch of tickers that did not trade.
YAHOO_BATCH_PAUSE = 5


def _yfinance():
    """The ``yfinance`` module, imported where it is used.

    yfinance is a dependency of fincommons, but only this source uses it, so
    it is imported by the one function that downloads from Yahoo rather than
    at the top of this file, which the package imports: importing
    ``fincommons.marketpricedata`` does not load it. Where it is missing all
    the same -- fincommons installed with ``--no-deps``, say -- the ECB, the
    FRED and the internal sources still run, and its absence is reported in
    terms of what the caller was doing rather than as a bare
    ``ModuleNotFoundError`` from an import line they never wrote.
    """
    try:
        import yfinance
    except ImportError as exc:  # pragma: no cover - depends on the environment
        raise ImportError(
            "Downloading from Yahoo Finance needs yfinance, which is not "
            "installed. It is a dependency of fincommons: reinstall fincommons "
            "with its dependencies, or pip install 'yfinance>=1.8'."
        ) from exc
    return yfinance


def load_list_of_yahoo_tickers():
    """Read the ISIN to Yahoo ticker mapping shipped with the package.

    Its columns are ``isin``, ``yahoo``, ``first_date``, ``name`` and
    ``currency``. The ISIN is named as the Silver table names it, since that
    is the table the mapping is read beside. ``currency`` is the currency of
    the quote as Yahoo states it (``GBp`` for pence), filled where a listing
    is quoted in another currency than its exchange usually is -- a dollar
    ETF in London -- and for the rows added from the EMIR underlyings; where
    it is empty, the exchange's currency applies.

    The data directory is located relative to this module rather than through a
    hard coded package name, as in :mod:`fincommons.schemas`, so that the
    package works whether it is imported as ``fincommons`` or, from the
    project root, as ``src.fincommons``.
    """
    root = __package__.rpartition(".")[0]
    with resources.as_file(
        resources.files(root).joinpath("data", "isin_yahoo.csv")
    ) as f:
        file = f
    return pd.read_csv(file)


def load_list_of_yahoo_commodities():
    """Read the commodity to Yahoo ticker mapping shipped with the package.

    A commodity future has no ISIN, so this table pairs the identifier the
    commodity reaches the Silver table under with the ticker it is downloaded
    by, where the instrument table pairs an ISIN with a ticker. It also states
    the currency and unit of the quote, which the price table does not record
    and which differ between the futures: TTF is quoted in euros per MWh,
    Brent in dollars per barrel.
    """
    root = __package__.rpartition(".")[0]
    with resources.as_file(
        resources.files(root).joinpath("data", "commodity_yahoo.csv")
    ) as f:
        file = f
    return pd.read_csv(file)


#: The letters a futures exchange names the delivery months by, January first.
MONTH_CODES = "FGHJKMNQUVXZ"


def load_list_of_yahoo_dated_commodities(today=None):
    """The dated contracts of the commodities, in the shape of the front months.

    A front month future says what a commodity costs to have delivered next.
    A contract for a later delivery has a price and a volatility of its own,
    so the contracts themselves are collected as well, from the current month
    on, for as many months ahead as the shipped table
    ``commodity_yahoo_dated.csv`` states. A contract is held under the
    identifier of its commodity followed by the year and month of delivery,
    ``CO-BRENT-202803``.

    The list is made from the calendar, not from what Yahoo quotes, and Yahoo
    leaves out contracts that hardly trade; a run names those in a warning.

    Parameters
    ----------
    today: datetime.date
        Optional. The day the list starts from, by default the current one.

    Returns
    -------
    pandas.DataFrame
        ``INSTRID``, ``yahoo``, ``currency`` and ``unit``.
    """
    today = today or date.today()
    root = __package__.rpartition(".")[0]
    with resources.as_file(
        resources.files(root).joinpath("data", "commodity_yahoo_dated.csv")
    ) as f:
        table = pd.read_csv(f)
    front = load_list_of_yahoo_commodities().set_index("INSTRID")

    rows = []
    for item in table.itertuples():
        for ahead in range(item.months):
            years, month = divmod(today.month - 1 + ahead, 12)
            year = today.year + years
            rows.append((f"{item.INSTRID}-{year}{month + 1:02d}",
                         f"{item.root}{MONTH_CODES[month]}{year % 100:02d}{item.suffix}",
                         front.loc[item.INSTRID, "currency"],
                         front.loc[item.INSTRID, "unit"]))
    return pd.DataFrame(rows, columns=["INSTRID", "yahoo", "currency", "unit"])


def start_date_from_partitions(path, min_date):
    """The first date a partitioned Bronze layer still has to be queried for.

    See :func:`get_start_date`, which is this function pointed at the listed
    instruments. It is separate because the commodities are downloaded into a
    Bronze layer of their own and carry on from their own partitions.
    """
    if not os.path.isdir(path):
        return min_date

    files_in_bronze = [k for k in os.listdir(path) if 'LASTDT' in k]
    if len(files_in_bronze) == 0:
        start_date = min_date
    else:
        start_date = max(files_in_bronze).replace("LASTDT=", "")
    return start_date


def revisit_start_date(path, carry_on, min_date):
    """The first date a download asks for, the revisited days included.

    Where the Bronze layer holds a download already, that is
    :data:`YAHOO_REVISIT_DAYS` before the day it stopped at, ``carry_on``, but
    never before ``min_date``; where it holds none, ``carry_on`` is the start
    of the history and there is nothing to revisit.
    """
    if not os.path.isdir(path) or \
            not any("LASTDT" in k for k in os.listdir(path)):
        return carry_on

    revisit = str(date.fromisoformat(carry_on)
                  - timedelta(days=YAHOO_REVISIT_DAYS))
    return max(revisit, min_date)


def traded_closes(answer):
    """The closes an answer of ``yfinance.download`` says were traded.

    The answer has to be asked for with ``auto_adjust=False``, which leaves the
    dividends out of the closes, and ``actions=True``, which brings the splits
    with it. What remains is the split adjustment: Yahoo divides every close
    before a split by its ratio, so that NVIDIA, which traded at about 1,200
    dollars the week before its ten-for-one split in June 2024, is shown at
    about 120. Multiplying each close by the product of the splits that took
    effect after its date undoes that, and it needs only the splits within the
    answer, because a split before the first date asked for did not change any
    close the answer holds.

    Returns a frame of closes with one column per ticker, indexed by date.
    """
    if answer is None or answer.empty or \
            "Close" not in answer.columns.get_level_values(0):
        return pd.DataFrame()

    answer = answer.sort_index()
    closes = answer["Close"]

    if "Stock Splits" in answer.columns.get_level_values(0):
        # A day without a split carries a ratio of 0 rather than 1.
        splits = answer["Stock Splits"].reindex(columns=closes.columns) \
                                       .fillna(0.0)
        splits = splits.where(splits > 0, 1.0)
        # For each day, the product of the ratios of the days after it.
        later = splits.iloc[::-1].cumprod().iloc[::-1].shift(-1).fillna(1.0)
        closes = closes * later

    closes.index.name = "Date"
    closes.columns.name = "Ticker"
    return closes


def paid_dividends(answer):
    """The cash dividends an answer of ``yfinance.download`` carries.

    The answer asked for with ``actions=True`` carries a column ``Dividends``
    beside the closes, the cash dividend per share on its ex-date and zero on
    every other day. Yahoo adjusts the dividends for splits as it adjusts the
    closes, dividing a dividend paid before a split by its ratio, and the
    adjustment is undone in the same way as in :func:`traded_closes`, so that
    a dividend and the close of its day are in the same shares.

    Returns a frame with one column per ticker, indexed by date, holding the
    dividends paid and nothing on the days without one.
    """
    if answer is None or answer.empty or \
            "Dividends" not in answer.columns.get_level_values(0):
        return pd.DataFrame()

    answer = answer.sort_index()
    dividends = answer["Dividends"]

    if "Stock Splits" in answer.columns.get_level_values(0):
        splits = answer["Stock Splits"].reindex(columns=dividends.columns) \
                                       .fillna(0.0)
        splits = splits.where(splits > 0, 1.0)
        later = splits.iloc[::-1].cumprod().iloc[::-1].shift(-1).fillna(1.0)
        dividends = dividends * later

    dividends = dividends.where(dividends > 0)
    dividends.index.name = "Date"
    dividends.columns.name = "Ticker"
    return dividends


def download_yahoo_prices(spark, mapping, identifier, parquet_path, min_date,
                          dividends_path=None):
    """Download the closing prices of a set of tickers into a Bronze layer.

    The listed instruments and the commodities are downloaded the same way and
    differ only in what names them: a table pairing an ISIN with a ticker in the
    one case and a commodity identifier with a ticker in the other. The download
    is therefore written once and told which column carries the identifier.

    The closes are the traded ones, see :func:`traded_closes`, and the last
    :data:`YAHOO_REVISIT_DAYS` days of what is held are asked for again. A
    ticker that comes back with nothing is named in a warning and the others
    are written; an answer with nothing for any ticker is raised, because it is
    a failed download and not a quiet day. The exception is a run that asks
    only for tickers the layer has never received a price for: the mapping
    keeps the tickers of delisted instruments for historic reasons, and their
    silence is named in a warning.

    Parameters
    ----------
    spark: pyspark.sql.session.SparkSession
        An open Spark session.
    mapping: pandas.DataFrame
        A table with a ``yahoo`` column of tickers and one further column naming
        what each ticker is.
    identifier: str
        Name of that further column.
    parquet_path: str
        Path of the partitioned parquet data set that should be appended to.
    min_date: str
        Earliest reference date to be collected, in the format YYYY-MM-DD. It
        only applies to the first run.
    dividends_path: str
        Optional. Where the cash dividends the same answer carries are
        appended, see :func:`paid_dividends`. Only the listed instruments pay
        them, so only their download passes one. A download without a
        dividend writes no partition there, and a layer without a partition
        beside closes that hold a history is first filled with the dividends
        of that history, see :func:`backfill_yahoo_dividends`.
    """
    if dividends_path is not None:
        backfill_yahoo_dividends(spark, mapping, identifier, parquet_path,
                                 dividends_path, min_date)

    carry_on = start_date_from_partitions(parquet_path, min_date)
    end_date = str(date.today())
    start_date = revisit_start_date(parquet_path, carry_on, min_date)

    # A ticker the layer has never delivered a price for is asked for its own
    # history rather than for the days the others are missing -- also on a
    # day the others have nothing left to fetch, or a row added after the
    # day's run would wait for tomorrow's.
    held = held_identifiers(spark, parquet_path, identifier)
    new = set(mapping.loc[~mapping[identifier].isin(held), "yahoo"]) \
        if held else set()
    current = carry_on >= end_date
    if current and not new:
        logger.info(
            "The Bronze layer is current, nothing to download",
            extra=context(module="marketpricedata", layer="bronze",
                          source=os.path.basename(parquet_path.rstrip("/\\")),
                          end=end_date))
        return

    tickers = sorted(set(mapping["yahoo"]) & new) if current \
        else sorted(set(mapping["yahoo"]))
    starts = new_ticker_starts(mapping, min_date, start_date)
    wanted = [(t, starts[t] if t in new else start_date) for t in tickers]
    if new:
        logger.info(
            "%d tickers are new to the layer and are asked for their own "
            "history, from %s", len(new), min(starts[t] for t in new),
            extra=context(module="marketpricedata", layer="bronze",
                          source=os.path.basename(parquet_path.rstrip("/\\"))))

    frames, paid_frames = [], []
    for number, (first, batch) in enumerate(_batches(wanted)):
        if number:
            time.sleep(YAHOO_BATCH_PAUSE)
        # The query runs to the day after the run, one day further than the
        # range that is kept, so that a split taking effect on the day of the
        # run is among the actions the answer carries: Yahoo has already
        # divided the closes before it by the ratio, and they could not be put
        # right without it.
        answer = _yfinance().download(
            batch, start = first,
            end = str(date.today() + timedelta(days=1)),
            auto_adjust = False, actions = True, progress = False)
        closes = traded_closes(answer)
        if not closes.empty:
            frames.append(closes[closes.index < pd.Timestamp(end_date)])
        if dividends_path is not None:
            paid = paid_dividends(answer)
            if not paid.empty:
                paid_frames.append(paid[paid.index < pd.Timestamp(end_date)])

    yahoo_data = pd.concat(
        [pd.melt(c, ignore_index=False).dropna().reset_index() for c in frames],
        ignore_index=True) if frames else pd.DataFrame()
    yahoo_data = yahoo_data.rename(columns = {"Date": "REFDT",
                                              "Ticker": "yahoo",
                                              "value": "VALUE"})

    returned = set(yahoo_data["yahoo"]) if "yahoo" in yahoo_data else set()
    if not returned and new and set(tickers) <= new:
        # The mapping keeps the tickers of instruments that are no longer
        # listed, for the history they have or had at the source. Such a
        # ticker is new to a layer that never received a price for it, and on
        # a day the others are current it is all a run asks for. Its silence
        # is then no failed download but the delisting, and is written down
        # like a ticker missing from a larger answer.
        logger.warning(
            "Yahoo Finance returned no price for any of the %d tickers new "
            "to the layer: %s", len(tickers), ", ".join(tickers),
            extra=context(module="marketpricedata", layer="bronze",
                          source=os.path.basename(parquet_path.rstrip("/\\"))))
        return
    if not returned:
        raise RuntimeError(
            f"Yahoo Finance returned no price for any of the {len(tickers)} "
            f"tickers between {start_date} and {end_date}. Nothing is written, "
            "so the next run asks for the same days again."
        )
    missing = [t for t in tickers if t not in returned]
    if missing:
        # Written down rather than raised: the others are worth keeping, and
        # the next run asks for these days again. A ticker named here run
        # after run has stopped trading or been renamed at the source.
        logger.warning(
            "Yahoo Finance returned no price for %d of %d tickers: %s",
            len(missing), len(tickers), ", ".join(missing),
            extra=context(module="marketpricedata", layer="bronze",
                          source=os.path.basename(parquet_path.rstrip("/\\"))),
        )

    result = yahoo_data.merge(mapping, on = "yahoo", how = "left")[
        ["REFDT", identifier, "VALUE"]]
    result.loc[:, "LASTDT"] = end_date
    rebalanced(spark.createDataFrame(result)
               .withColumn("REFDT", to_date("REFDT")), "LASTDT") \
        .write.partitionBy("LASTDT").mode("append") \
        .parquet(parquet_path)

    # Written after the closes, so that a failure in between leaves the
    # dividends of a delivery missing rather than the closes; the next run
    # asks for the revisited days again, and their dividends with them.
    _write_dividends(spark, paid_frames, mapping, identifier, end_date,
                     dividends_path)


def _write_dividends(spark, paid_frames, mapping, identifier, last_date,
                     dividends_path):
    """Append the dividends of a download to their Bronze layer.

    Nothing is written when the download carried no dividend, so a layer
    without a partition is one that has never been filled.
    """
    if not paid_frames:
        return
    paid = pd.concat(
        [pd.melt(p, ignore_index=False).dropna().reset_index() for p in paid_frames],
        ignore_index=True).rename(columns={"Date": "REFDT", "Ticker": "yahoo",
                                           "value": "VALUE"})
    if paid.empty:
        return
    paid = paid.merge(mapping, on = "yahoo", how = "left")[
        ["REFDT", identifier, "VALUE"]]
    paid.loc[:, "LASTDT"] = last_date
    spark.createDataFrame(paid).withColumn("REFDT", to_date("REFDT")) \
        .write.partitionBy("LASTDT").mode("append") \
        .parquet(dividends_path)


def _has_partitions(path):
    return os.path.isdir(path) and any("LASTDT" in k for k in os.listdir(path))


def backfill_yahoo_dividends(spark, mapping, identifier, parquet_path,
                             dividends_path, min_date):
    """Fill an empty Bronze layer of dividends with the history of the closes.

    The dividends arrive in the same answer as the closes, but the closes
    carry on from their own partitions and ask only for the last
    :data:`YAHOO_REVISIT_DAYS` days again. A dividend layer added beside a
    layer of closes that already holds a history -- as it was, when the
    dividends were first collected -- would therefore only ever receive the
    dividends from that day on, and a trailing yield would stay short of a
    year for a year. Where the dividend layer holds no partition and the
    closes do, the tickers are asked once for the actions from
    :data:`YAHOO_NEW_TICKER_FIRST_DATE` (never before ``min_date``) up to the
    day the closes carry on from, and only the dividends are kept.

    Nothing is written when either layer is in the state this does not
    apply to: an empty layer of closes is filled with its whole history, and
    its dividends with it, by the download itself; a dividend layer with a
    partition has been filled already. A backfill without a dividend
    writes nothing, and the next run asks again.
    """
    if _has_partitions(dividends_path) or not _has_partitions(parquet_path):
        return

    end_date = start_date_from_partitions(parquet_path, min_date)
    start_date = max(YAHOO_NEW_TICKER_FIRST_DATE, min_date)
    if start_date >= end_date:
        return
    tickers = sorted(set(mapping["yahoo"]))
    logger.info(
        "The dividend layer is empty and is filled with the history of the closes",
        extra=context(module="marketpricedata", layer="bronze",
                      source=os.path.basename(dividends_path.rstrip("/\\")),
                      start=start_date, end=end_date, tickers=len(tickers)))

    paid_frames = []
    for number, (first, batch) in enumerate(_batches([(t, start_date) for t in tickers])):
        if number:
            time.sleep(YAHOO_BATCH_PAUSE)
        # The query runs to the day the closes carry on from, so the days after
        # it are left to the regular download; the split adjustment of a
        # dividend is undone with the splits within this answer, which are the
        # ones Yahoo divided it by.
        answer = _yfinance().download(
            batch, start = first, end = end_date,
            auto_adjust = False, actions = True, progress = False)
        paid = paid_dividends(answer)
        if not paid.empty:
            paid_frames.append(paid)

    _write_dividends(spark, paid_frames, mapping, identifier, end_date,
                     dividends_path)


def new_ticker_starts(mapping, min_date, start_date):
    """The first date each ticker is asked for if the layer holds none of it.

    That is :data:`YAHOO_NEW_TICKER_FIRST_DATE`, unless the mapping table
    gives the row a ``first_date`` of its own: a small market added whole,
    such as the Ho Chi Minh City exchange, is worth its full history, where
    thousands of European listings added at once are not. It is never
    before ``min_date`` and never after the date the others carry on from.
    """
    default = max(YAHOO_NEW_TICKER_FIRST_DATE, min_date)
    own = mapping["first_date"] if "first_date" in mapping else \
        pd.Series(index=mapping.index, dtype=object)
    starts = {}
    for ticker, first in zip(mapping["yahoo"], own):
        wanted = max(str(first), min_date) if isinstance(first, str) and first else default
        starts[ticker] = min(wanted, start_date)
    return starts


def held_identifiers(spark, parquet_path, identifier):
    """The identifiers a Bronze layer holds at least one price for."""
    if not os.path.isdir(parquet_path) or \
            not any("LASTDT" in k for k in os.listdir(parquet_path)):
        return set()
    held = spark.read.parquet(parquet_path).select(identifier).distinct().collect()
    return {row[identifier] for row in held}


def _batches(wanted):
    """Group ``(ticker, start)`` pairs into downloads of one start each.

    Yields ``(start, tickers)`` with at most :data:`YAHOO_BATCH_SIZE` tickers.
    """
    by_start = {}
    for ticker, start in wanted:
        by_start.setdefault(start, []).append(ticker)
    for start in sorted(by_start):
        tickers = by_start[start]
        for k in range(0, len(tickers), YAHOO_BATCH_SIZE):
            yield start, tickers[k:k + YAHOO_BATCH_SIZE]


def get_start_date(config_path, min_date):
    """The first date the source still has to be queried for.

    A download queries the half-open range ``[start_date, end_date)`` -- the end
    of a Yahoo Finance query is exclusive -- and records ``end_date``, the day it
    was run on, as its partition. A partition is therefore named after the first
    day its download does *not* hold rather than the last day it does, and the
    next run carries on from that day itself.

    The distinction is the whole of this function. The name ``LASTDT`` invites
    the reading that the partition is the last date collected, and a run that
    starts a day after it skips exactly one reference date every time, quietly
    and for good: the range of the next run begins a day beyond where the last
    one stopped, and nothing ever goes back for what fell between them.

    Parameters
    ----------
    config_path: str
        Path to the configuration file, where paths are specified. This must be a yaml-file.
    min_date: str
        Earliest reference date to be collected, in the format YYYY-MM-DD. It
        is returned where the Bronze layer holds nothing yet.
    """
    return start_date_from_partitions(
        path_bronze_yahoo_marketpricedata(config_path), min_date)


def update_bronze_yahoo(spark, config_path, min_date=YAHOO_FIRST_DATE):
    """Download closing prices into the Bronze layer.

    Parameters
    ----------
    spark: pyspark.sql.session.SparkSession
        An open Spark session.
    config_path: str
        Path to the configuration file, where paths are specified. This must be a yaml-file.
    min_date: str
        Earliest reference date to be collected, in the format YYYY-MM-DD. It
        only applies to the first run, see :func:`get_start_date`.

    Examples
    --------
    >>> update_bronze_yahoo(spark, "path/to/configuration/file", "2024-01-01")
    """
    # The Bronze layer keeps the name it was written with, ISIN, while the
    # mapping names the column as the Silver table does; the download writes
    # the column it is told the identifier is in, so it is told the Bronze one.
    download_yahoo_prices(spark,
                          load_list_of_yahoo_tickers().rename(columns={"isin": "ISIN"}),
                          "ISIN",
                          path_bronze_yahoo_marketpricedata(config_path),
                          min_date,
                          dividends_path=path_bronze_yahoo_dividends(config_path))


def update_bronze_yahoo_commodities(spark, config_path, min_date=YAHOO_FIRST_DATE):
    """Download commodity closing prices into the Bronze layer.

    These are the energy and industrial commodities, as the front month future
    of each. Gold and silver are not among them: they are benchmarks with a body
    that sets them and are taken from the LBMA, see
    :mod:`fincommons.marketpricedata.bronze_lbma`.

    A front month future is not a spot price. It is the price of the nearest
    contract still trading, so the series steps whenever one contract expires
    and the next becomes the front month, and the step is not a movement in the
    market. It is the closest thing to a daily commodity price that can be read
    without a licence, which is why it is what the module collects.

    The contracts for later months are collected beside it where Yahoo quotes
    them, see :func:`load_list_of_yahoo_dated_commodities`.

    Parameters
    ----------
    spark: pyspark.sql.session.SparkSession
        An open Spark session.
    config_path: str
        Path to the configuration file, where paths are specified. This must be a yaml-file.
    min_date: str
        Earliest reference date to be collected, in the format YYYY-MM-DD. It
        only applies to the first run.

    Examples
    --------
    >>> update_bronze_yahoo_commodities(spark, "path/to/configuration/file", "2024-01-01")
    """
    download_yahoo_prices(spark,
                          pd.concat([load_list_of_yahoo_commodities(),
                                     load_list_of_yahoo_dated_commodities()],
                                    ignore_index=True),
                          "INSTRID",
                          path_bronze_yahoo_commodities(config_path),
                          min_date)


def load_list_of_yahoo_volatility():
    """Read the volatility index to ticker mapping shipped with the package."""
    root = __package__.rpartition(".")[0]
    with resources.as_file(
        resources.files(root).joinpath("data", "volatility_yahoo.csv")
    ) as f:
        file = f
    return pd.read_csv(file)


def load_list_of_yahoo_indices():
    """Read the stock index to ticker mapping shipped with the package.

    This is the second place indices are named. Ten of them travel in the
    instrument table under their published index ISIN; these are named directly,
    because an index is not admitted to trading and FIRDS holds no ISIN for one,
    so an index ISIN written here could not be checked against anything.
    Inventing identifiers that cannot be verified is the thing a reference table
    must not do, so the ones that have no well-known ISIN are named instead.
    """
    root = __package__.rpartition(".")[0]
    with resources.as_file(
        resources.files(root).joinpath("data", "index_yahoo.csv")
    ) as f:
        file = f
    return pd.read_csv(file)


def update_bronze_yahoo_volatility(spark, config_path, min_date=YAHOO_FIRST_DATE):
    """Download the volatility indices into the Bronze layer.

    These are implied volatilities read off option prices -- what the market
    pays for protection rather than what a price has done -- so they are a
    forward looking number and not a realised one.

    They are US indices. There is no European equivalent the module can collect:
    VSTOXX is STOXX's and is not served by the source the rest of these come
    from, and neither is VDAX. That is a gap in the data rather than a choice.

    Parameters
    ----------
    spark: pyspark.sql.session.SparkSession
        An open Spark session.
    config_path: str
        Path to the configuration file, where paths are specified. This must be a yaml-file.
    min_date: str
        Earliest reference date to be collected, in the format YYYY-MM-DD. It
        only applies to the first run.

    Examples
    --------
    >>> update_bronze_yahoo_volatility(spark, "path/to/configuration/file", "2024-01-01")
    """
    download_yahoo_prices(spark,
                          load_list_of_yahoo_volatility(),
                          "INSTRID",
                          path_bronze_yahoo_volatility(config_path),
                          min_date)


def update_bronze_yahoo_indices(spark, config_path, min_date=YAHOO_FIRST_DATE):
    """Download the stock indices named by ticker into the Bronze layer.

    The ten benchmark indices of the instrument table are not downloaded again
    here: they travel there under their ISIN and are collected with the listed
    instruments.

    Central and eastern Europe is missing from this list, and not by choice. The
    source answers with nothing for the Warsaw WIG20 under any of its tickers,
    and likewise for the Budapest BUX and the Prague PX, so those markets have
    no series here at all. It is the same gap that leaves VSTOXX out of the
    volatility list: the source carries the large western and Asian indices
    well and thins out from there.

    Parameters
    ----------
    spark: pyspark.sql.session.SparkSession
        An open Spark session.
    config_path: str
        Path to the configuration file, where paths are specified. This must be a yaml-file.
    min_date: str
        Earliest reference date to be collected, in the format YYYY-MM-DD. It
        only applies to the first run.

    Examples
    --------
    >>> update_bronze_yahoo_indices(spark, "path/to/configuration/file", "2024-01-01")
    """
    download_yahoo_prices(spark,
                          load_list_of_yahoo_indices(),
                          "INSTRID",
                          path_bronze_yahoo_indices(config_path),
                          min_date)


def load_list_of_yahoo_fx():
    """Read the exchange rate to Yahoo ticker mapping shipped with the package.

    It names only the currencies the ECB does not fix a reference rate for.
    Each is named ``EUR/XXX``, units of the currency per euro, which is how the
    ECB rates are named and quoted, so a reader converts a price with either in
    the same way.
    """
    root = __package__.rpartition(".")[0]
    with resources.as_file(
        resources.files(root).joinpath("data", "fx_yahoo.csv")
    ) as f:
        file = f
    return pd.read_csv(file)


def update_bronze_yahoo_fx(spark, config_path, min_date=YAHOO_FIRST_DATE):
    """Download the exchange rates the ECB does not publish into the Bronze layer.

    The Bangladeshi taka is the reason this source exists: the DSE prices are
    quoted in it, and the ECB fixes no reference rate for it, so without one a
    Dhaka share could not be priced in euro at all. Yahoo's rate is a market
    quote at the close of its own day rather than a fixing, and it is noisier
    than an ECB rate for it -- the taka is managed, and its quotes move in
    steps where the central bank lets it move.

    Parameters
    ----------
    spark: pyspark.sql.session.SparkSession
        An open Spark session.
    config_path: str
        Path to the configuration file, where paths are specified. This must be a yaml-file.
    min_date: str
        Earliest reference date to be collected, in the format YYYY-MM-DD. It
        only applies to the first run.

    Examples
    --------
    >>> update_bronze_yahoo_fx(spark, "path/to/configuration/file")
    """
    download_yahoo_prices(spark,
                          load_list_of_yahoo_fx(),
                          "INSTRID",
                          path_bronze_yahoo_fx(config_path),
                          min_date)
