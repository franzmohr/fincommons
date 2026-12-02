"""The cache helper: caching where the compute allows it, carrying on where not.

Databricks serverless compute refuses ``DataFrame.cache()``; these tests stand
in a frame that refuses the way it does, so they need no Spark.
"""

from __future__ import annotations

import pytest

from fincommons import compute


class Session:
    """A session is identified by the object; nothing else is read from it."""


class Frame:
    def __init__(self, session, refuse=None):
        self.sparkSession = session
        self.refuse = refuse
        self.calls = []

    def _maybe_refuse(self):
        if self.refuse is not None:
            raise self.refuse

    def cache(self):
        self.calls.append("cache")
        self._maybe_refuse()
        return ("cached", self)

    def persist(self, level):
        self.calls.append(("persist", level))
        self._maybe_refuse()
        return ("persisted", self)

    def unpersist(self):
        self.calls.append("unpersist")
        self._maybe_refuse()


SERVERLESS = Exception("[NOT_SUPPORTED_WITH_SERVERLESS] PERSIST TABLE is not supported "
                       "on serverless compute. SQLSTATE: 0A000")


def test_a_frame_is_cached_where_the_compute_caches():
    frame = Frame(Session())
    assert compute.cache(frame) == ("cached", frame)
    compute.uncache(frame)
    assert frame.calls == ["cache", "unpersist"]


def test_a_storage_level_is_passed_to_persist():
    frame = Frame(Session())
    assert compute.cache(frame, "MEMORY_AND_DISK") == ("persisted", frame)
    assert frame.calls == [("persist", "MEMORY_AND_DISK")]


def test_where_the_compute_refuses_the_frame_comes_back_as_it_was(caplog):
    frame = Frame(Session(), refuse=SERVERLESS)
    assert compute.cache(frame) is frame
    assert "does not cache" in caplog.text


def test_a_refusal_is_asked_about_once_per_session():
    session = Session()
    first, second = Frame(session, refuse=SERVERLESS), Frame(session, refuse=SERVERLESS)
    compute.cache(first)
    assert compute.cache(second) is second
    compute.uncache(second)
    assert second.calls == []


def test_another_error_is_raised_as_it_came():
    frame = Frame(Session(), refuse=RuntimeError("out of memory"))
    with pytest.raises(RuntimeError, match="out of memory"):
        compute.cache(frame)


def test_releasing_a_frame_the_compute_would_not_cache_does_not_fail():
    frame = Frame(Session(), refuse=SERVERLESS)
    compute.uncache(frame)
    assert frame.calls == ["unpersist"]
