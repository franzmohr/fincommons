"""FIRDS: the files of ESMA in the Bronze layer.

Each full and delta file is read with the schema of its message definition and
written as parquet, keeping the fields under the names the message gives them,
and partitioned by ``DATADT``: the reference date of the file a record was read
from, the publication date of the full or delta file. The Bronze layer has no
data contract; the Silver tables have one each.
"""

from concurrent.futures import ThreadPoolExecutor
import logging
import ntpath
import os
import pyspark.sql.functions as func
import shutil

from ..layout import rebalanced
from ..log import context, pipeline_run
from ..schemas import load_pyspark_schema
from .common import *
from .utilities import *

logger = logging.getLogger(__name__)


#: The time zone the timestamps of the draft message definitions are read in.
#:
#: The files ESMA published under the drafts state their timestamps without a
#: zone -- ``2019-01-02T08:00:00`` where a later file states
#: ``2019-09-23T08:43:16Z`` -- and Spark reads such a timestamp in the time zone
#: of the session. Read in Europe/Vienna, the first trading day above came out
#: as 07:00 UTC, and a termination at midnight fell on the day before once it
#: was taken as a date. The figures of FIRDS are stated in UTC, so the drafts
#: are read in UTC whatever the session says.
DRAFT_TIME_ZONE = "UTC"


def _read_fulins(spark, file, options=None):
    """Read a full file of either message definition."""
    reconstructed_schema = load_pyspark_schema("firds_schema_017_001_02")

    df = spark.read.format("xml") \
                .options(rowTag='RefData', **(options or {})) \
                .schema(reconstructed_schema) \
                .load(file)

    return df


def read_xml_017_001_02(spark, file):
    """Reads FIRDS data from an XML file.
    
    Reads FIRDS data from an XML file with the schema auth.017.001.02.
    
    Parameters
    ----------
    spark: pyspark.sql.session.SparkSession
        An open Spark session.
    file: str
        File that should be imported.
    """
    return _read_fulins(spark, file)


def read_xml_draft13_017_001_01(spark, file):
    """Reads FIRDS data from a full file of the draft definition.

    Reads a full file with the schema DRAFT13auth.017.001.01, which ESMA
    published before ``auth.017.001.02``, up to and including 2019-09-21. Every
    element path its files use is present in the newer schema, so it is read
    with that one, as the older delta files are; see :data:`DLTINS_SCHEMA`. Its
    timestamps carry no time zone and are read in :data:`DRAFT_TIME_ZONE`.

    Parameters
    ----------
    spark: pyspark.sql.session.SparkSession
        An open Spark session.
    file: str
        File that should be imported.
    """
    return _read_fulins(spark, file, {"timeZone": DRAFT_TIME_ZONE})


#: The schema every delta message definition is read with.
#:
#: ESMA published the delta file as the draft ``DRAFT6auth.036.001.01``, then as
#: ``auth.036.001.02``, and revised it to ``auth.036.001.03``; a history that
#: reaches back far enough is therefore built from files of all three. They are read with the schema derived from the
#: newer XSD rather than one schema each. Every element path the older files
#: use is present in it, so nothing they state is dropped, and the elements it
#: adds come back empty for a file that does not state them, which is what an
#: explicit schema does for any absent element.
#:
#: The alternative, a schema of its own for the older definition, would give
#: the Bronze layer two shapes for one data set. The Silver layer reads that
#: layer through the named paths of
#: :data:`fincommons.firds.silver.SOURCE_FIELDS` precisely so that it need not
#: know which vintage a file was written with, and two shapes would put that
#: back on it for no gain.
DLTINS_SCHEMA = "firds_schema_036_001_03"


def _read_dltins(spark, file, options=None):
    """Read a delta file of any of the message definitions.

    Parameters
    ----------
    spark: pyspark.sql.session.SparkSession
        An open Spark session.
    file: str
        File that should be imported.
    options: dict, optional
        Further options of the XML reader.
    """
    reconstructed_schema = load_pyspark_schema(DLTINS_SCHEMA)

    df = spark.read.format("xml") \
                .options(rowTag='FinInstrm', **(options or {})) \
                .schema(reconstructed_schema) \
                .load(file)

    return df


def read_xml_036_001_03(spark, file):
    """Reads FIRDS data from an XML file.

    Reads FIRDS data from an XML file with the schema auth.036.001.03.

    Parameters
    ----------
    spark: pyspark.sql.session.SparkSession
        An open Spark session.
    file: str
        File that should be imported.
    """
    return _read_dltins(spark, file)


def read_xml_036_001_02(spark, file):
    """Reads FIRDS data from an XML file.

    Reads FIRDS data from a delta file with the schema auth.036.001.02, which
    is the message definition ESMA published before ``auth.036.001.03``. A
    record has the same shape in both: it is a ``<FinInstrm>`` holding one of
    ``<NewRcrd>``, ``<ModfdRcrd>``, ``<TermntdRcrd>`` or ``<CancRcrd>``, and
    the file is read with :data:`DLTINS_SCHEMA` for the reasons given there.

    The reader is named after the older definition all the same, rather than
    the newer one being reused for both, so that the import says which
    definition a file was recognised as and so that a schema of its own can be
    given to the older files later without moving anything else.

    Parameters
    ----------
    spark: pyspark.sql.session.SparkSession
        An open Spark session.
    file: str
        File that should be imported.
    """
    return _read_dltins(spark, file)


def read_xml_draft6_036_001_01(spark, file):
    """Reads FIRDS data from a delta file of the draft definition.

    Reads a delta file with the schema DRAFT6auth.036.001.01, which ESMA
    published before ``auth.036.001.02``, up to and including 2019-09-21. Its
    records have the shape of the later definitions and are read with
    :data:`DLTINS_SCHEMA`; its timestamps carry no time zone and are read in
    :data:`DRAFT_TIME_ZONE`.

    Parameters
    ----------
    spark: pyspark.sql.session.SparkSession
        An open Spark session.
    file: str
        File that should be imported.
    """
    return _read_dltins(spark, file, {"timeZone": DRAFT_TIME_ZONE})


def read_xml_102_001_01(spark, file):
    """Reads FIRDS cancellations data from an XML file.

    Reads FIRDS data from an XML file with the schema auth.102.001.01, the
    cancellations file. A record of such a file is a ``<CxlData>`` element and
    carries nothing but the instrument and the trading venue whose combination
    was cancelled.

    Parameters
    ----------
    spark: pyspark.sql.session.SparkSession
        An open Spark session.
    file: str
        File that should be imported.
    """

    reconstructed_schema = load_pyspark_schema("firds_schema_102_001_01")

    df = spark.read.format("xml") \
                .options(rowTag='CxlData') \
                .schema(reconstructed_schema) \
                .load(file)

    return df


def update_from_landing_to_bronze(spark, config_path, workers=1):
    """FIRDS: Import raw data into Bronze layer.

    Parameters
    ----------
    spark: pyspark.sql.session.SparkSession
        An open Spark session.
    config_path: str
        Path to the configuration file, where paths are specified. This must be a yaml-file.
    workers: int, optional
        How many files are read at a time. One, the default, imports them one
        after another, as the stage always has.

        A higher figure is worth it because a file is read by a single task
        whatever the session is given: the XML reader reports a file as one it
        cannot split, so a 164 MB file comes back as one partition and
        ``local[1]`` and ``local[4]`` take the same time over it. The cores a
        session has are therefore idle for all but one of them, and the way to
        use them is to have several files in flight rather than to give one
        file more. Measured on four cores over 394 MB of delta files, four
        workers took 14.7 s against 33.3 s, and more workers than cores added
        nothing.

        The figure is bounded by memory rather than by cores: each file being
        read is held in the driver heap, so the parts of a full file want
        fewer workers than the daily delta files do. In local mode the
        executors live in the driver JVM and ``spark.driver.memory`` is the
        whole of it.
    """
    if workers < 1:
        raise ValueError(
            f"workers is {workers!r}; a run imports at least one file at a time."
        )

    with pipeline_run(
        logger,
        "update_from_landing_to_bronze",
        module="firds",
        layer="bronze",
        config_path=config_path,
        workers=workers,
    ) as outcome:
        _update_from_landing_to_bronze(spark, config_path, outcome, workers)


#: The schemas the import recognises, with the name of the reader, the Bronze
#: folder and the function reading the publication date off the file name.
#: The readers are named rather than referenced, so that they are looked up
#: when a file is read.
SCHEMAS = {
    "auth.017.001.02": ("read_xml_017_001_02", path_bronze_auth_017_001_02, get_fulins_data_date),
    "auth.036.001.03": ("read_xml_036_001_03", path_bronze_auth_036_001_03, get_dltins_data_date),
    # The delta message definition ESMA published before auth.036.001.03, up
    # to and including 2022-01-31. It has a folder of its own, named after it
    # like every other folder of the Bronze layer, so that the layer says
    # which message each file was published under. The Silver layer reads the
    # two folders together; see
    # :func:`fincommons.firds.common.paths_bronze_dltins`.
    "auth.036.001.02": ("read_xml_036_001_02", path_bronze_auth_036_001_02, get_dltins_data_date),
    # The drafts ESMA published the full and the delta file under before the
    # definitions above, up to and including 2019-09-21. Their identifiers
    # carry the draft's number, ``DRAFT13auth.017.001.01`` and
    # ``DRAFT6auth.036.001.01``, so none of the keys above is part of them.
    "DRAFT13auth.017.001.01": ("read_xml_draft13_017_001_01", path_bronze_draft13auth_017_001_01, get_fulins_data_date),
    "DRAFT6auth.036.001.01": ("read_xml_draft6_036_001_01", path_bronze_draft6auth_036_001_01, get_dltins_data_date),
    "auth.102.001.01": ("read_xml_102_001_01", path_bronze_auth_102_001_01, get_fulcan_data_date),
}


#: The element each reader takes for one record.
ROW_TAGS = {
    "read_xml_017_001_02": "RefData",
    "read_xml_draft13_017_001_01": "RefData",
    "read_xml_036_001_03": "FinInstrm",
    "read_xml_036_001_02": "FinInstrm",
    "read_xml_draft6_036_001_01": "FinInstrm",
    "read_xml_102_001_01": "CxlData",
}


def _base_name(name):
    """The name of a file without any of its extensions."""
    return ntpath.basename(name).split(".")[0]


def _route(file, zip_path, folder):
    """Move a file out of the import folder into ``folder``.

    For an archive, the archive is moved and the XML extracted from it is
    removed. Either may already be gone when a previous step failed half-way,
    which is not a reason to fail again. A file of the same name already in
    ``folder`` is replaced.
    """
    source = file
    if zip_path is not None:
        if file is not None and os.path.exists(file):
            os.remove(file)
        source = zip_path
    if os.path.exists(source):
        target = os.path.join(folder, ntpath.basename(source))
        shutil.move(source, target + ".moving")
        os.replace(target + ".moving", target)


#: Prefix of the directory the records of one file are written into before
#: they are moved into the partition of their reference date. Spark and Arrow
#: both pass over a folder whose name begins with a dot, so a reader never
#: takes the directory for a partition while it exists; an underscore would
#: not do, for the reason :mod:`fincommons.layout` gives.
STAGING_PREFIX = ".importing_"


def _write_one_file(spark, config_path, name, reader, path_of, file, datadt):
    """Write the records of one file into the folder ``path_of`` names.

    The frame is written into a directory of its own and the files it
    produced are moved into the partition of the reference date afterwards.
    Writing straight into the folder cannot be done by more than one file at a
    time: Spark's commit protocol stages the output under
    ``<folder>/_temporary`` and removes that whole directory when a job
    finishes, which takes with it whatever every job still running had staged
    there. Nor does a run fail cleanly on it. The writes that lost their
    staging raise ``FileNotFoundException``, the loop quarantines those files
    as it does any other failure, and what is left is a Bronze layer missing
    whole files whose names sit in the error folder as though they had been
    malformed.

    Writing aside has a second use where one file is imported at a time: the
    import of a file becomes atomic, so a write that fails leaves the folder
    as it was rather than a partition half filled.

    The records written are counted against those the file states before they
    are moved. Spark reads a file that is cut short or malformed as far as it
    can and turns a record it cannot parse into an empty row, without an
    error, so the count is what tells.

    Returns
    -------
    int
        How many files were moved into the partition, which is zero where the
        file carried no records.

    Raises
    ------
    ValueError
        If the file is cut short, or fewer records were read than it states.
    """
    stated = count_elements(file, ROW_TAGS[reader])
    folder = path_of(config_path)
    staging = os.path.join(folder, STAGING_PREFIX + _base_name(name))
    shutil.rmtree(staging, ignore_errors=True)
    try:
        rebalanced(globals()[reader](spark, file)
                   .withColumn("DATADT", func.lit(datadt)), "DATADT") \
            .write.partitionBy("DATADT").mode("overwrite").parquet(staging)

        written = os.path.join(staging, PARTITION_PREFIX + datadt)
        read = 0
        if os.path.isdir(written):
            records = spark.read.parquet(written)
            read = records.dropna(how="all").count()
        if read < stated:
            raise ValueError(
                f"{_base_name(name)} states {stated} records and {read} of them "
                "could be read."
            )
        parts = []
        if os.path.isdir(written):
            parts = [part for part in sorted(os.listdir(written))
                     if not part.startswith((".", "_"))]
        if parts:
            partition = os.path.join(folder, PARTITION_PREFIX + datadt)
            os.makedirs(partition, exist_ok=True)
            for part in parts:
                # Every part carries a UUID of its own, so moving it into a
                # partition that another file has written to already never
                # collides with what is there.
                shutil.move(os.path.join(written, part),
                            os.path.join(partition, part))
        return len(parts)
    finally:
        shutil.rmtree(staging, ignore_errors=True)


def _import_one_file(spark, config_path, name, dirs):
    """Read one file of the import folder into the Bronze layer.

    Returns ``True`` where the file was imported and ``False`` where it was
    quarantined. Every failure is caught and turned into the second, because a
    bulk import of files delivered by a third party has to carry on with the
    next file; see :func:`_update_from_landing_to_bronze`.
    """
    dir_import, dir_finished, dir_error = dirs

    # The extension is tested at the end of the name, as it is where the
    # candidates are collected: a name that merely carries ".zip" somewhere is
    # not an archive, and feeding it to the unpacker would quarantine a file
    # that reads perfectly well.
    is_zip = name.lower().endswith(".zip")
    zip_path = os.path.join(dir_import, name) if is_zip else None
    file = None if is_zip else os.path.join(dir_import, name)

    if is_zip:
        try:
            file = os.path.join(dir_import, unzip_and_get_names(config_path, name))
        # Every way unpacking can fail is caught, not ValueError alone: a
        # truncated download raises zipfile.BadZipFile, which derives from
        # Exception directly, and a handler narrower than this one lets it end
        # the run instead of quarantining the file.
        except Exception:
            logger.exception(
                "Could not unpack the archive, the file was quarantined",
                extra=context(module="firds", layer="bronze", file=name),
            )
            _route(None, zip_path, dir_error)
            return False

    # The header is read inside the try, because reading it is one of the ways
    # a file fails: it is decoded as UTF-8 text, and a file that is not text at
    # all -- a truncated download, a stray binary -- raises before the loop can
    # quarantine it, which would leave the files behind it stranded in the
    # import folder.
    schema = None

    try:
        beginning_of_xml_file = read_first_n_chars(file, 2000)
        schema = extract_between_keywords(beginning_of_xml_file, "MsgDefIdr")
        known = next((key for key in SCHEMAS if schema and key in schema), None)

        if known is None:
            _route(file, zip_path, dir_error)
            logger.warning(
                "Schema not recognized, the file was quarantined",
                extra=context(
                    module="firds", layer="bronze", file=name, schema=schema,
                ),
            )
            return False

        reader, path_of, date_of = SCHEMAS[known]
        datadt = date_of(file)
        parts = _write_one_file(
            spark, config_path, name, reader, path_of, file, datadt,
        )

        # A file that carries no records writes nothing, and the reference
        # date would then have no partition at all. The Silver layer takes a
        # date whose file has been imported but has no partition for a
        # partition that has gone missing, and refuses to carry on, so the
        # empty partition is created to say that the date was imported and had
        # nothing in it.
        partition = os.path.join(path_of(config_path), PARTITION_PREFIX + datadt)
        if not parts and not os.path.isdir(partition):
            # Another file of the same date, read at the same time, may create
            # the partition between the test above and this line.
            os.makedirs(partition, exist_ok=True)
            logger.warning(
                "The file holds no records, its reference date is empty",
                extra=context(
                    module="firds", layer="bronze", file=name,
                    schema=known, datadt=datadt,
                ),
            )
    except Exception:
        _route(file, zip_path, dir_error)
        logger.exception(
            "Import failed, the file was quarantined",
            extra=context(
                module="firds", layer="bronze", file=name, schema=schema,
            ),
        )
        return False

    # The records are in the Bronze layer from here on, so a failure to move
    # the file is not caught: quarantining it would have it downloaded and
    # imported a second time. The run stops instead, and the file, which is
    # still in the import folder, needs moving to the finished folder by hand
    # before the next one.
    _route(file, zip_path, dir_finished)
    logger.info(
        "Imported file into the Bronze layer",
        extra=context(
            module="firds", layer="bronze", file=name,
            schema=known, datadt=datadt,
        ),
    )
    return True


#: The rank of each kind of file in the order of the import.
_KIND_ORDER = {"FULINS": 0, "DLTINS": 1, "FULCAN": 2}


def import_order(name):
    """The key the files of the import folder are imported in the order of.

    The full file comes first, then the delta files by date, the cancellations
    file last, and a name that does not follow ESMA's convention after them
    all. Sorted by name alone, the full file came last -- ``DLTINS`` sorts
    before ``FULCAN`` and ``FULINS`` -- although the history starts from it:
    an import that stopped part way left delta files in the Bronze layer and
    no full file to apply them to, so the Silver layer could build nothing.
    The parts of the full file are also the largest files, each read whole
    into the driver, so they are read while the run is still being watched.
    """
    parsed = parse_file_name(name)
    if parsed is None:
        return (len(_KIND_ORDER), None, name)
    return (_KIND_ORDER[parsed["kind"]], parsed["date"], name)


def _update_from_landing_to_bronze(spark, config_path, outcome, workers=1):
    """Do the work of :func:`update_from_landing_to_bronze`.

    A file that cannot be read is moved to the error folder and the import
    carries on with the next one, which is what a bulk import of files
    delivered by a third party has to do. That decision is deliberate and
    predates the logging: what the log adds is that the failure keeps its
    traceback, so that a malformed XML file and a failing write to the Bronze
    layer can be told apart afterwards, and that the closing record reports how
    many files were set aside. An import that quarantines everything is
    otherwise indistinguishable from a clean run.

    A file whose name is already in the finished folder is not imported again
    but set aside as well. The Bronze layer is only ever appended to, so a
    second import would put every record of the file into it twice. The names
    are settled before any file is read, in the order of :func:`import_order`,
    so that which of two copies is kept does not depend on how many files are
    read at a time.

    The files are imported in the order of :func:`import_order`: the full
    file first, then the delta files by date, the cancellations file last.

    ``workers`` files are read at a time; see
    :func:`update_from_landing_to_bronze` for why reading more than one at
    once is what uses the cores of the session. The files that are read
    concurrently share nothing: each writes aside and moves its own output
    into place, each moves its own file out of the import folder, and the
    counts are taken from what the imports returned rather than added up as
    they go.
    """
    remove_duplicates_from_landing_import_folder(config_path)
    files_in_folder = sorted(get_candidates_for_import(config_path), key=import_order)
    dir_import = path_landing_import(config_path)
    dir_finished = path_landing_finished(config_path)
    dir_error = path_landing_error(config_path)
    dirs = (dir_import, dir_finished, dir_error)
    already_imported = {_base_name(name) for name in os.listdir(dir_finished)}

    outcome["candidates"] = len(files_in_folder)

    # The copies are settled first and in order, so that the file that is kept
    # is the first of its name however many files are read at a time.
    pending = []
    duplicates = []
    for name in files_in_folder:
        base = _base_name(name)
        if base in already_imported:
            duplicates.append(name)
            continue
        already_imported.add(base)
        pending.append(name)

    for name in duplicates:
        is_zip = name.lower().endswith(".zip")
        _route(
            None if is_zip else os.path.join(dir_import, name),
            os.path.join(dir_import, name) if is_zip else None,
            dir_error,
        )
        logger.warning(
            "File was already imported, the copy was quarantined",
            extra=context(module="firds", layer="bronze", file=name),
        )

    def run(name):
        return _import_one_file(spark, config_path, name, dirs)

    if workers == 1:
        results = [run(name) for name in pending]
    else:
        with ThreadPoolExecutor(max_workers=workers) as pool:
            results = list(pool.map(run, pending))

    imported = sum(1 for done in results if done)
    quarantined = len(duplicates) + sum(1 for done in results if not done)

    outcome["imported"] = imported
    outcome["quarantined"] = quarantined

    if quarantined:
        logger.warning(
            "Files were quarantined and are waiting in the error folder",
            extra=context(
                module="firds",
                layer="bronze",
                files=quarantined,
                path=dir_error,
            ),
        )


#: What this module offers. Reading the files of the landing zone into the Bronze layer.
__all__ = [
    "SCHEMAS",
    "DRAFT_TIME_ZONE",
    "STAGING_PREFIX",
    "read_xml_draft13_017_001_01",
    "read_xml_017_001_02",
    "read_xml_draft6_036_001_01",
    "read_xml_036_001_02",
    "read_xml_036_001_03",
    "read_xml_102_001_01",
    "update_from_landing_to_bronze",
]
