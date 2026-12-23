"""Macroeconomic monitoring for Europe: collecting the series into the Bronze layer.

Every series of the catalogue is requested for every area asked for, one
request per series and area, from the SDMX REST service of its publisher --
Eurostat, the ECB, the OECD or the BIS -- in SDMX-CSV. The answer is written
into the folder of the area as it came, byte for byte, so that the Bronze
layer holds what the publisher published and nothing else.

A request ends in one of three ways, and the record of the area's
collection, ``_collection.json``, says which:

``collected``
    the answer is one series with at least one observation, and replaces the
    file the area held for it,
``unavailable``
    the publisher has no such series for the area -- it answers ``404``, or
    ``400`` because the area is not in the dataflow's code list, or sends
    the header of an empty series -- and the area holds no file for it. This
    is the normal case for a series EA-MD-QD has for some areas only,
``failed``
    the publisher could not be reached, answered with another error, or sent
    something that is not one series, or it no longer has a series the area
    holds a file for. The file the area held is kept, so that a failed
    download leaves the series as it was, and the failure is counted in the
    outcome of the run.

A series that was there and is not any more counts as failed because the
answer does not say why: a dataflow or a code that was renamed is answered
like a series that was withdrawn, and the history of either would be lost
with the file. Where a series was withdrawn for good, deleting its file by
hand ends the failure and takes the series out of the table at the next run.
"""

import datetime
import logging
import os
import time
import traceback
from concurrent.futures import ThreadPoolExecutor

import requests

from ..log import context, pipeline_run
from .common import *
from .parse import AnswerError, parse_answer

logger = logging.getLogger(__name__)

#: How many requests run at once. The publishers are public services, and a
#: few requests at a time keep a run of one area to a minute or two without
#: asking more of them than a person browsing would.
PARALLEL_REQUESTS = 4

#: How often a request is tried where the publisher answers that it is busy
#: (429, 502, 503, 504) or the connection fails, with a pause that doubles.
ATTEMPTS = 3

#: The answers that mean the series does not exist for the area.
UNAVAILABLE = (400, 404)

#: What the record says of a series the publisher no longer has, before what
#: the publisher answered.
WITHDRAWN = ("the publisher no longer has the series; the file collected "
             "before is kept")


def fetch(url, session=None, attempts=ATTEMPTS, pause=2.0, headers=None):
    """Request one answer. Returns the HTTP status and the text.

    A busy publisher or a connection that fails is tried again, ``attempts``
    times in all; what remains of the failure after that is raised.
    ``headers`` are sent beside those of every request.
    """
    session = session or requests
    for attempt in range(1, attempts + 1):
        try:
            response = session.get(url, timeout=HTTP_TIMEOUT,
                                   headers={"User-Agent": USER_AGENT,
                                            "Accept-Encoding": "gzip",
                                            **(headers or {})})
        except requests.RequestException:
            if attempt == attempts:
                raise
        else:
            if response.status_code not in (429, 502, 503, 504) or attempt == attempts:
                if getattr(response, "encoding", "") is None:
                    # Where the publisher names no encoding, requests would
                    # guess one from the whole answer, which takes long.
                    response.encoding = "utf-8"
                return response.status_code, response.text
        time.sleep(pause * 2 ** (attempt - 1))
    raise AssertionError("unreachable")


def collect_series(config_path, row, area, session=None, now=None):
    """Collect one series of one area into the Bronze layer.

    Returns the entry of the collection record for it; see
    :func:`fincommons.macromonitoringeurope.read_collection`.
    """
    now = now or datetime.datetime.now(datetime.timezone.utc)
    url = request_url(row, area)
    path = path_bronze_series(config_path, area, row["indicator"])
    entry = {"url": url, "series_key": series_key(row, area),
             "dataflow": dataflow_id(row), "collected": now.isoformat(timespec="seconds"),
             "http_status": None, "observations": 0, "message": None}
    try:
        status, text = fetch(url, session)
    except requests.RequestException as error:
        entry.update(status="failed", message=f"{type(error).__name__}: {error}")
        return entry
    entry["http_status"] = status
    if status in UNAVAILABLE:
        entry.update(status="unavailable", message=text[:300].strip() or None)
    elif status != 200:
        entry.update(status="failed", message=text[:300].strip() or None)
        return entry
    else:
        try:
            obs = parse_answer(text, eurostat=row["agency"] == "ESTAT") if text.strip() else []
        except AnswerError as error:
            entry.update(status="failed", message=str(error))
            return entry
        if len(obs):
            write_text(path, text)
            entry.update(status="collected", observations=len(obs))
            return entry
        entry.update(status="unavailable", message="the answer holds no observation")
    if os.path.exists(path):
        answer = entry["message"]
        entry.update(status="failed",
                     message=f"{WITHDRAWN}: {answer}" if answer else WITHDRAWN)
    return entry


def update_bronze_macromonitoringeurope(config_path, areas, only=None,
                                        session=None):
    """Collect the series of the catalogue for some areas into the Bronze layer.

    Parameters
    ----------
    config_path: str
        Path to the configuration file, where paths are specified. This must be a yaml-file.
    areas: str or list of str
        The areas, see :func:`fincommons.macromonitoringeurope.check_area`.
    only: list of str, optional
        Collect these indicators only. The inputs of a computed one are
        collected with it. Every indicator of the catalogue where left out.
    session: requests.Session, optional
        The session the requests go through; a new connection each where
        left out.

    Returns
    -------
    dict
        The outcome: ``collected``, ``unavailable`` and ``failed`` count the
        series, ``failed_sources`` names the failed ones as
        ``bronze/<area>/<indicator>``.
    """
    areas = check_areas(areas)
    catalogue = select(only)
    with pipeline_run(logger, "update_bronze_macromonitoringeurope",
                      module=SOURCE, areas=",".join(areas)) as outcome:
        outcome.update(collected=0, unavailable=0, failed=0, failed_sources=[])
        for area in areas:
            rows = [row for _, row in catalogue.iterrows()
                    if row["agency"] != COMPUTED and applies_to(row, area)]
            os.makedirs(path_bronze_area(config_path, area), exist_ok=True)
            with ThreadPoolExecutor(PARALLEL_REQUESTS) as pool:
                entries = list(pool.map(
                    lambda r: (r["indicator"], _collect(config_path, r, area, session)), rows))
            record = read_collection(config_path, area)
            record.update(dict(entries))
            write_collection(config_path, area, record)
            for indicator, entry in entries:
                outcome[entry["status"]] += 1
                if entry["status"] == "failed":
                    outcome["failed_sources"].append(f"bronze/{area}/{indicator}")
                    logger.error("A series could not be collected",
                                 extra=context(module=SOURCE, area=area,
                                               indicator=indicator, url=entry["url"],
                                               message=entry["message"]))
    return outcome


def _collect(config_path, row, area, session):
    try:
        return collect_series(config_path, row, area, session)
    except Exception as error:  # noqa: BLE001 -- one series must not stop the others
        logger.error("Collecting a series raised\n%s", traceback.format_exc(),
                     extra=context(module=SOURCE, area=area, indicator=row["indicator"]))
        return {"url": request_url(row, area), "series_key": series_key(row, area),
                "dataflow": dataflow_id(row), "status": "failed",
                "collected": datetime.datetime.now(datetime.timezone.utc).isoformat(timespec="seconds"),
                "http_status": None, "observations": 0,
                "message": f"{type(error).__name__}: {error}"}


def select(only=None):
    """The rows of the catalogue a run covers, with the inputs of computed ones.

    An indicator the catalogue does not hold is a ValueError naming it.
    """
    from .parse import operands

    catalogue = indicators()
    if only is None:
        return catalogue
    wanted = [only] if isinstance(only, str) else list(only)
    unknown = sorted(set(wanted) - set(catalogue["indicator"]))
    if unknown:
        raise ValueError(f"indicators not in the catalogue: {', '.join(unknown)}")
    formulas = catalogue.set_index("indicator")["formula"]
    for name in list(wanted):
        if formulas[name]:
            wanted += [o for o in operands(formulas[name]) if o not in wanted]
    return catalogue[catalogue["indicator"].isin(wanted)].reset_index(drop=True)


__all__ = ["ATTEMPTS", "PARALLEL_REQUESTS", "collect_series", "fetch", "select",
           "update_bronze_macromonitoringeurope"]
