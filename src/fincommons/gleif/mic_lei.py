"""GLEIF's mapping of market identifier codes to LEIs, and a history of it.

A market identifier code (MIC, ISO 10383) names a trading venue or a segment
of one, and GLEIF links every MIC to the LEI of the entity that operates the
market. It publishes the mapping about weekly, as a zipped csv file of two
columns, ``LEI`` and ``MIC``, named after its day: ``LEI-MIC-20261116.zip``.
Its mapping API lists every file it still holds, back to August 2022.

The pipeline is apart from the one of the golden copy, because nothing about
it follows the publications of the golden copy: the files come on a day of
their own, about weekly, and are a few dozen kilobytes each.

``list_mic_lei_files``
    which files GLEIF holds,
``download_mic_lei_file`` and ``import_mic_lei_file``
    a file into the landing zone, and from there into the Bronze layer, one
    parquet file per day,
``mic_lei_versions``
    the rules a history is built by, independently of its storage, and
``update_gleif_mic_lei``
    the pipeline, which brings in every file the Bronze layer lacks and
    rebuilds the history from the files it holds.

A version of a MIC holds from the day of the first file that links it to its
LEI to the day before the first file that no longer does -- because it names
another LEI or does not name the MIC at all. The files carry no dates of their
own, so a change is dated by the file it was first read in, which is up to a
week after GLEIF made it. Before the first file the Bronze layer holds nothing
is known.

The history is rebuilt from the Bronze layer on every run rather than merged
into, since all the files together hold some eighty thousand rows. A rebuild
gives the same history as the files did whatever order they were brought in.

The functions of this module are those of :mod:`fincommons.gleif.mapping`
for the mapping ``"mic"``, which keeps the BICs and the PermIDs by the same
rules.
"""

from __future__ import annotations

import time  # noqa: F401 - the rate limit waits with it, and tests replace it

from . import common
from . import mapping as _mapping
from .mapping import MappingFile as MicLeiFile

#: The mapping this module is about.
MIC = _mapping.MAPPINGS["mic"]

#: GLEIF's mapping API: the MIC-to-LEI files it holds, newest first.
MIC_LEI_URL = MIC.url

#: How many files the API is asked for per page; it holds some eighty.
MIC_LEI_PAGE_SIZE = _mapping.MAPPING_PAGE_SIZE

#: How often a request GLEIF turns away as too many is made, and the longest
#: wait between two attempts, in seconds; see :mod:`fincommons.gleif.mapping`.
MIC_LEI_ATTEMPTS = _mapping.MAPPING_ATTEMPTS
MIC_LEI_MAX_WAIT = _mapping.MAPPING_MAX_WAIT

#: How GLEIF names a MIC-to-LEI file.
MIC_LEI_FILE_NAME = MIC.file_name

#: The columns of a MIC-to-LEI file, by GLEIF's names.
MIC_LEI_SOURCE_COLUMNS = MIC.source_columns

#: The key of the history: a MIC is linked to one LEI at a time.
MIC_LEI_KEY = MIC.key

#: The columns of the history, in the order they are stored in.
MIC_LEI_COLUMNS = MIC.columns

#: The history in Spark's types, as its contract states it.
MIC_LEI_SCHEMA = common.mic_lei_schema


def mic_lei_day(name):
    """The day a MIC-to-LEI file is of, read off its name, or ``None``."""
    return _mapping.mapping_file_day(MIC, name)


def list_mic_lei_files(session=None, timeout=60):
    """The MIC-to-LEI files GLEIF holds, oldest first; see :func:`~fincommons.gleif.mapping.list_mapping_files`."""
    return _mapping.list_mapping_files(MIC, session=session, timeout=timeout)


def download_mic_lei_file(config_path, file, session=None, timeout=120):
    """Download one MIC-to-LEI file into the landing zone; see :func:`~fincommons.gleif.mapping.download_mapping_file`."""
    return _mapping.download_mapping_file(config_path, MIC, file, session=session,
                                          timeout=timeout)


def bronze_mic_lei_path(config_path, day):
    """The Bronze file of the MIC-to-LEI file of one day."""
    return _mapping.bronze_mapping_path(config_path, MIC, day)


def bronze_mic_lei_files(config_path):
    """The MIC-to-LEI files the Bronze layer holds, oldest first, as ``(day, path)``."""
    return _mapping.bronze_mapping_files(config_path, MIC)


def import_mic_lei_file(config_path, path):
    """Import one MIC-to-LEI file into the Bronze layer; see :func:`~fincommons.gleif.mapping.import_mapping_file`."""
    return _mapping.import_mapping_file(config_path, MIC, path)


def mic_lei_mapping(frame, label=""):
    """The MIC-to-LEI file of one day as a dict of each MIC's LEI.

    The codes are written without blanks and in upper case, and a row missing
    either is left out. A MIC a file links to two LEIs -- which no file GLEIF
    published up to December 2026 did -- is given the first of them in
    order, so that the history is the same on every run, and is named in a
    warning.
    """
    links = _mapping.mapping_links(MIC, frame, label)
    return dict(zip(links["mic"], links["lei"]))


def mic_lei_versions(snapshots):
    """The history of the MIC-to-LEI mapping from the files of every day.

    See :func:`~fincommons.gleif.mapping.mapping_versions`: one row per version
    of a MIC, in :data:`MIC_LEI_COLUMNS`.
    """
    return _mapping.mapping_versions(MIC, snapshots)


def mic_lei_history(spark, config_path):
    """The history built from every MIC-to-LEI file the Bronze layer holds."""
    return _mapping.mapping_history(spark, config_path, MIC)


def write_mic_lei_history(spark, config_path):
    """Rebuild the history from the files the Bronze layer holds and write it."""
    return _mapping.write_mapping_history(spark, config_path, MIC)


def update_gleif_mic_lei(spark, config_path, session=None):
    """Bring the history of the MIC-to-LEI mapping up to GLEIF's latest file.

    See :func:`~fincommons.gleif.mapping.update_gleif_mapping`.

    Returns
    -------
    list of str
        The days of the files brought in, ``YYYYMMDD``.
    """
    return _mapping.update_gleif_mapping(spark, config_path, MIC, session=session)


def connect_to_mic_lei(spark, config_path):
    """Open the history of the MIC-to-LEI mapping, every version of every MIC."""
    return _mapping.connect_to_mapping(spark, config_path, MIC)


def mic_lei_held(spark, config_path):
    """Whether the history of the MIC-to-LEI mapping is there to read."""
    return _mapping.mapping_held(spark, config_path, MIC)


def mic_lei_as_of(spark, config_path, day):
    """Which LEI operated which MIC on ``day``, one row per MIC."""
    return _mapping.mapping_as_of(spark, config_path, MIC, day)


def current_mic_lei(spark, config_path):
    """The MICs the latest file links to an LEI, one row per MIC."""
    return _mapping.current_mapping(spark, config_path, MIC)


__all__ = [
    "MIC_LEI_ATTEMPTS",
    "MIC_LEI_COLUMNS",
    "MIC_LEI_MAX_WAIT",
    "MIC_LEI_FILE_NAME",
    "MIC_LEI_KEY",
    "MIC_LEI_PAGE_SIZE",
    "MIC_LEI_SCHEMA",
    "MIC_LEI_SOURCE_COLUMNS",
    "MIC_LEI_URL",
    "MicLeiFile",
    "bronze_mic_lei_files",
    "bronze_mic_lei_path",
    "connect_to_mic_lei",
    "current_mic_lei",
    "download_mic_lei_file",
    "import_mic_lei_file",
    "list_mic_lei_files",
    "mic_lei_as_of",
    "mic_lei_day",
    "mic_lei_held",
    "mic_lei_history",
    "mic_lei_mapping",
    "mic_lei_versions",
    "update_gleif_mic_lei",
    "write_mic_lei_history",
]
