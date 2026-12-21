"""Market price data: the download the publishers that send one file share.

The ECB, the New York Fed, the Bank of England and the LBMA each publish a
series as one file, which is downloaded whole on every run and written over the
Bronze layer. The download is the same for all four -- a temporary directory on
the driver, one streamed request, the response closed whatever happens -- and so
is the danger it carries: a series that is overwritten whole is lost whole when
what is written over it is not the series. It is therefore written once, here,
together with the check that stands between an answer and the history it would
replace.

The central banks whose overnight rates are added beside them -- the SNB, the
Bank of Japan, Sveriges Riksbank, Norges Bank and the Bank of Canada -- each
have a Bronze module of their own, but differ only in how their answer is
shaped, so reading it and writing the series over the Bronze layer are shared
here too: :func:`parse_rate`, :func:`read_answer_text`,
:func:`read_answer_json` and :func:`write_whole_series`.
"""

import json
import os
import shutil
import tempfile
import uuid
from contextlib import contextmanager

import requests

from .common import HTTP_TIMEOUT, USER_AGENT


#: The directory beside a Bronze data set that a download Spark reads is staged
#: in. Its name starts with an underscore, which Spark passes over when it reads
#: the directory above it.
STAGING_DIRECTORY = "_downloads"


@contextmanager
def staging_directory(beside):
    """A fresh directory beside a Bronze data set, removed when the block ends.

    **A file Spark is to read has to lie where Spark looks.** A path on the
    local disk of the driver is one Python sees and Spark does not: Spark
    resolves a bare path against the default file system of the cluster, so on
    Databricks ``/tmp/...`` is read as ``dbfs:/tmp/...``, which serverless
    compute refuses outright (``DBFS_DISABLED``). The Bronze layer is the one
    place both see under the same path -- a Unity Catalog volume on Databricks,
    an ordinary directory elsewhere -- so the download is staged in a directory
    of its own next to the data set it becomes, and removed again afterwards,
    also when reading it fails.

    Parameters
    ----------
    beside: str
        Path of the Bronze data set the download is written to.

    Yields
    ------
    str
        Path of the directory, empty.
    """
    root = os.path.join(os.path.dirname(os.path.normpath(beside)), STAGING_DIRECTORY)
    path = os.path.join(root, uuid.uuid4().hex)
    os.makedirs(path)
    try:
        yield path
    finally:
        shutil.rmtree(path, ignore_errors=True)
        try:
            os.rmdir(root)   # only when no other download is staged there
        except OSError:
            pass


@contextmanager
def downloaded(url, source, params=None, file_name="download", beside=None):
    """Download one answer into a temporary file and yield its path.

    Where Spark is going to read the file, ``beside`` names the Bronze data set
    it becomes, and the file is staged next to it (see
    :func:`staging_directory`); without it the file goes into a temporary
    directory on the local disk of the driver, which is enough for an answer
    read in Python. Either way it is deleted as soon as the block that reads it
    has finished, so whatever reads the file has to have written its result
    before the block ends, because Spark reads lazily and the file is gone
    afterwards.

    The request carries a user agent and a timeout. Several of the publishers
    serve their files through a content delivery network that refuses a request
    without a user agent, and a request without a timeout waits on a connection
    that has gone quiet for as long as the operating system lets it; see
    :data:`HTTP_TIMEOUT`. The response is closed whether or not the download
    succeeds.

    **An answer with an error status or without a single byte is refused.**
    Neither can be the series, and both would otherwise reach the reader and,
    through it, the Bronze layer. An answer that has bytes but is still not the
    series -- an error page sent with status 200 -- can only be recognised once
    it has been parsed, which is what :func:`refuse_empty_answer` is for.

    Parameters
    ----------
    url: str
        Address of the file.
    source: str
        Name of the publisher, used in the message of a refusal.
    params: dict, optional
        Query parameters of the request.
    file_name: str
        Name the answer is written under in the temporary directory.
    beside: str, optional
        Path of the Bronze data set the answer is written to, where Spark reads
        the file.

    Yields
    ------
    str
        Path of the downloaded file.
    """
    staged = staging_directory(beside) if beside else tempfile.TemporaryDirectory()
    with staged as workspace:
        file_path = os.path.join(workspace, file_name)

        resp = requests.get(
            url,
            params=params,
            headers={"User-Agent": USER_AGENT},
            stream=True,
            timeout=HTTP_TIMEOUT,
        )
        try:
            resp.raise_for_status()
            with open(file_path, 'wb') as fd:
                for chunk in resp.iter_content(chunk_size=8192):
                    fd.write(chunk)
        finally:
            resp.close()

        if os.path.getsize(file_path) == 0:
            raise ValueError(
                f"The answer of {source} to {url} is empty. It is not written "
                "over the Bronze layer, which keeps the series it held."
            )

        yield file_path


def refuse_empty_answer(frame, source, url):
    """Raise unless a parsed answer holds at least one observation.

    The series of these publishers are written over the Bronze layer whole, so
    an answer that parses to nothing would replace years of history with
    nothing -- and the run would report success, since the Silver stage then
    finds nothing to take and the table simply stops moving. That is how an
    error page served with status 200 arrives: a CSV reader given an HTML page
    returns a table of one column and no rows, and a JSON reader a record whose
    fields are all null.

    The check is made on the frame exactly as it is going to be written, and it
    is made before the write rather than by it. A file-based write in overwrite
    mode removes what the path held before it runs, so a parse that fails
    during the write would take the history with it. Where reading the answer
    fails here -- a date that does not parse under ANSI mode, for instance --
    the failure is raised as a refusal naming the source, with the error of the
    reader chained to it.

    Parameters
    ----------
    frame: pyspark.sql.DataFrame
        The answer as it is about to be written, observations without a value
        already removed.
    source: str
        Name of the publisher, used in the message.
    url: str
        Address the answer was downloaded from, used in the message.
    """
    try:
        empty = frame.limit(1).count() == 0
    except Exception as err:
        raise ValueError(
            f"The answer of {source} to {url} could not be read as the series. "
            "It is not written over the Bronze layer, which keeps the series "
            "it held."
        ) from err

    if empty:
        raise ValueError(
            f"The answer of {source} to {url} holds no observation. It is not "
            "written over the Bronze layer, which keeps the series it held."
        )


def parse_rate(text):
    """A rate as the publisher wrote it, or None where it wrote none."""
    if text is None:
        return None
    text = str(text).strip().strip('"')
    return float(text) if text not in ("", "null") else None


def read_answer_text(file_path):
    """The downloaded answer as text, a byte order mark at its start dropped."""
    with open(file_path, encoding="utf-8-sig") as fd:
        return fd.read()


def read_answer_json(file_path, source, url):
    """The parsed answer, or a refusal naming the source where it is no JSON."""
    try:
        return json.loads(read_answer_text(file_path))
    except ValueError as err:
        raise ValueError(
            f"The answer of {source} to {url} could not be read as the series. "
            "It is not written over the Bronze layer, which keeps the series "
            "it held."
        ) from err


def write_whole_series(spark, rows, schema, value_column, source, url, parquet_path):
    """Write one downloaded series over its Bronze data set.

    The rows carry the date as ``YYYY-MM-DD`` text in the column ``date``. The
    dates are parsed strictly, so that a date the publisher wrote in another
    form fails the refusal of :func:`refuse_empty_answer` instead of becoming
    an empty date, and a row without a rate is dropped. ``value_column`` may
    name several rates, as the HKMA's two fixings are; a row is then dropped
    only where it holds none of them.
    """
    from pyspark.sql.functions import col, to_date

    values = [value_column] if isinstance(value_column, str) else list(value_column)
    answer = spark.createDataFrame(rows, schema) \
        .withColumn("date", to_date(col("date"), "yyyy-MM-dd")) \
        .dropna(subset=["date"]) \
        .dropna(how="all", subset=values) \
        .orderBy("date")

    refuse_empty_answer(answer, source, url)

    answer.write.mode("overwrite").parquet(parquet_path)
