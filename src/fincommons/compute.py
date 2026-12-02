"""What a pipeline may ask of the compute it runs on.

The pipelines run on a workstation, on a classic Databricks cluster and on
Databricks serverless compute, and the last of these refuses some things the
other two allow. Caching a DataFrame is the one the package relies on:
serverless compute answers ``DataFrame.cache()`` and ``persist()`` with
``NOT_SUPPORTED_WITH_SERVERLESS`` ("PERSIST TABLE is not supported"), and a
pipeline that cached a frame to read it twice failed there instead of reading
it twice.

:func:`cache` and :func:`uncache` stand in for the two calls. Where the
compute caches, they cache, so a classic cluster keeps the saving; where it
refuses, the frame is returned as it was and is computed again where it is
read again, which is slower but gives the same result. The refusal is
remembered for the session, so it is asked about and logged once.

A cache is only ever a saving here and never a guarantee: nothing in the
package may depend on a cached frame staying the same between two reads, since
a cache can be evicted on any compute. Where a large intermediate result is
read many times, writing it to a table and reading that back is the way that
works everywhere.
"""

from __future__ import annotations

import logging

from .log import context

logger = logging.getLogger(__name__)

#: What the refusal of a cache says, in the error Databricks serverless
#: compute raises. An error that carries none of them is not a refusal and is
#: raised as it came.
REFUSAL_MARKERS = (
    "NOT_SUPPORTED_WITH_SERVERLESS",
    "PERSIST TABLE is not supported",
)

# The sessions that refused a cache, by identity: a refusal is a property of
# the compute and does not change within a session.
_REFUSED: set[int] = set()


def _is_refusal(error: BaseException) -> bool:
    return any(marker in str(error) for marker in REFUSAL_MARKERS)


def cache(df, storage_level=None):
    """Cache a frame where the compute allows it.

    Parameters
    ----------
    df: pyspark.sql.DataFrame
        The frame to cache.
    storage_level: pyspark.StorageLevel, optional
        Where to keep it, as :meth:`DataFrame.persist` takes it; the default
        is that of :meth:`DataFrame.cache`.

    Returns
    -------
    pyspark.sql.DataFrame
        The cached frame, or ``df`` itself where the compute refuses to cache.

    Raises
    ------
    Exception
        Whatever the cache raised, where it is not the refusal of serverless
        compute.
    """
    session = id(df.sparkSession)
    if session in _REFUSED:
        return df
    try:
        return df.cache() if storage_level is None else df.persist(storage_level)
    except Exception as error:  # noqa: BLE001 - the refusal has no class of its own
        if not _is_refusal(error):
            raise
        _REFUSED.add(session)
        logger.warning(
            "The compute does not cache, frames are computed again where they are read again",
            extra=context(module="compute", reason=str(error).splitlines()[0][:200]),
        )
        return df


def uncache(df) -> None:
    """Release a frame :func:`cache` was given.

    Nothing is done where the compute refused the cache, and a frame that was
    not cached is released without complaint, as :meth:`DataFrame.unpersist`
    does.
    """
    if id(df.sparkSession) in _REFUSED:
        return
    try:
        df.unpersist()
    except Exception as error:  # noqa: BLE001
        if not _is_refusal(error):
            raise
        _REFUSED.add(id(df.sparkSession))


__all__ = ["REFUSAL_MARKERS", "cache", "uncache"]
