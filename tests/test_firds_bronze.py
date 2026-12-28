"""Tests of the import from the landing zone into the Bronze layer.

The import decides what a file is from the schema named in its head, reads it
with the reader for that schema and then moves it out of the import folder:
into ``finished`` when it was read, into ``error`` when it was not. That routing
is what the tests below are about. The readers themselves are replaced, because
what is at stake here is where a file ends up rather than how FIRDS XML is
parsed -- the parsing is covered by the Silver tests, which work on the frames
the readers produce. The exception is the readers of the drafts ESMA published
before 2019-09-22, whose timestamps state no time zone: what they make of one
is a question of parsing, and is tested on records of those files.
"""

from __future__ import annotations

import calendar
from datetime import date, datetime
import logging
import os
import zipfile

import pytest
import yaml

from fincommons.firds import bronze, common


@pytest.fixture
def config(tmp_path):
    """A configuration file pointing at an empty data lake."""
    base = tmp_path / "lake"
    config_path = tmp_path / "paths.yaml"
    config_path.write_text(
        yaml.safe_dump(
            {"firds": {name: str(base / name)
                       for name in ("metadata", "landing", "bronze", "silver")}}
        )
    )
    config_path = str(config_path)
    common.create_directory_tree(config_path)
    return config_path


def document(schema):
    """The head of a FIRDS file, as far as the import reads it."""
    return f"<?xml version='1.0'?><BizData><Hdr><AppHdr><MsgDefIdr>{schema}</MsgDefIdr>" \
           f"</AppHdr></Hdr><Pyld/></BizData>"


def put_xml(config_path, name, schema):
    path = os.path.join(common.path_landing_import(config_path), name)
    with open(path, "w") as handle:
        handle.write(document(schema))
    return path


def put_zip(config_path, name, member, schema):
    path = os.path.join(common.path_landing_import(config_path), name)
    with zipfile.ZipFile(path, "w") as archive:
        archive.writestr(member, document(schema))
    return path


@pytest.fixture
def readers(monkeypatch, spark):
    """Replace the XML readers with one that returns a single row."""
    def read(session, file):
        return spark.createDataFrame([("ISIN1",)], "ISIN string")

    monkeypatch.setattr(bronze, "read_xml_draft13_017_001_01", read)
    monkeypatch.setattr(bronze, "read_xml_017_001_02", read)
    monkeypatch.setattr(bronze, "read_xml_draft6_036_001_01", read)
    monkeypatch.setattr(bronze, "read_xml_036_001_02", read)
    monkeypatch.setattr(bronze, "read_xml_036_001_03", read)
    monkeypatch.setattr(bronze, "read_xml_102_001_01", read)
    return read


def landing_folders(config_path):
    return (
        sorted(os.listdir(common.path_landing_import(config_path))),
        sorted(os.listdir(common.path_landing_finished(config_path))),
        sorted(os.listdir(common.path_landing_error(config_path))),
    )


# Files that are read
# --------------------------------------------------------------------------


def test_a_cancellations_file_is_imported_and_moved_to_finished(spark, config, readers):
    """The cancellations file carries its own schema, auth.102.001.01, and so
    reaches the Bronze layer through a reader and a folder of its own rather
    than being mistaken for a delta file."""
    put_xml(config, "FULCAN_20240103_01of01.xml", "auth.102.001.01")

    bronze.update_from_landing_to_bronze(spark, config)

    imports, finished, errors = landing_folders(config)
    assert imports == []
    assert finished == ["FULCAN_20240103_01of01.xml"]
    assert errors == []


def test_a_cancellations_file_is_written_under_its_publication_date(
    spark, config, readers
):
    put_xml(config, "FULCAN_20240103_01of01.xml", "auth.102.001.01")

    bronze.update_from_landing_to_bronze(spark, config)

    written = os.listdir(common.path_bronze_auth_102_001_01(config))
    assert "DATADT=2024-01-03" in written


def test_the_parts_of_one_cancellations_file_are_kept_together(spark, config, readers):
    """A cancellations file is published in several parts that share a date.
    Each part is appended, because a part that replaced the partition would
    leave the Bronze layer holding the last part alone."""
    put_xml(config, "FULCAN_20240103_01of02.xml", "auth.102.001.01")
    put_xml(config, "FULCAN_20240103_02of02.xml", "auth.102.001.01")

    bronze.update_from_landing_to_bronze(spark, config)

    frame = spark.read.parquet(common.path_bronze_auth_102_001_01(config))
    assert frame.count() == 2


def test_a_full_file_is_imported_and_moved_to_finished(spark, config, readers):
    put_xml(config, "FULINS_E_20240101_01of01.xml", "auth.017.001.02")

    bronze.update_from_landing_to_bronze(spark, config)

    imports, finished, errors = landing_folders(config)
    assert imports == []
    assert finished == ["FULINS_E_20240101_01of01.xml"]
    assert errors == []


def test_a_delta_file_is_imported_and_moved_to_finished(spark, config, readers):
    put_xml(config, "DLTINS_20240102_01of01.xml", "auth.036.001.03")

    bronze.update_from_landing_to_bronze(spark, config)

    imports, finished, errors = landing_folders(config)
    assert imports == []
    assert finished == ["DLTINS_20240102_01of01.xml"]
    assert errors == []


def test_the_file_is_partitioned_by_the_date_in_its_name(spark, config, readers):
    put_xml(config, "DLTINS_20240102_01of01.xml", "auth.036.001.03")

    bronze.update_from_landing_to_bronze(spark, config)

    partitions = os.listdir(common.path_bronze_auth_036_001_03(config))
    assert "DATADT=2024-01-02" in partitions


def test_a_delta_file_of_the_older_definition_is_imported(spark, config, readers):
    """ESMA published the delta file as auth.036.001.02 before revising it, so
    a history reaching back far enough is built from files of both."""
    put_xml(config, "DLTINS_20200105_01of01.xml", "auth.036.001.02")

    bronze.update_from_landing_to_bronze(spark, config)

    imports, finished, errors = landing_folders(config)
    assert imports == []
    assert finished == ["DLTINS_20200105_01of01.xml"]
    assert errors == []


def test_each_delta_definition_goes_to_its_own_folder(spark, config, readers):
    """Every folder of the Bronze layer is named after the message definition
    it holds, so the layer says which message a file was published under."""
    put_xml(config, "DLTINS_20200105_01of01.xml", "auth.036.001.02")
    put_xml(config, "DLTINS_20240102_01of01.xml", "auth.036.001.03")

    bronze.update_from_landing_to_bronze(spark, config)

    older = os.listdir(common.path_bronze_auth_036_001_02(config))
    newer = os.listdir(common.path_bronze_auth_036_001_03(config))
    assert "DATADT=2020-01-05" in older and "DATADT=2024-01-02" not in older
    assert "DATADT=2024-01-02" in newer and "DATADT=2020-01-05" not in newer


def test_the_silver_layer_sees_a_date_in_either_delta_folder(spark, config, readers):
    """The history is built from both definitions without caring which, so
    every part of it that looks for a reference date looks in both folders."""
    put_xml(config, "DLTINS_20200105_01of01.xml", "auth.036.001.02")
    put_xml(config, "DLTINS_20240102_01of01.xml", "auth.036.001.03")

    bronze.update_from_landing_to_bronze(spark, config)

    from fincommons.firds import silver
    assert [str(d) for d in silver.dltins_reference_dates(config)] == [
        "2020-01-05", "2024-01-02"
    ]


def test_the_full_and_delta_files_go_to_their_own_folders(spark, config, readers):
    put_xml(config, "FULINS_E_20240101_01of01.xml", "auth.017.001.02")
    put_xml(config, "DLTINS_20240102_01of01.xml", "auth.036.001.03")

    bronze.update_from_landing_to_bronze(spark, config)

    assert "DATADT=2024-01-01" in os.listdir(common.path_bronze_auth_017_001_02(config))
    assert "DATADT=2024-01-02" in os.listdir(common.path_bronze_auth_036_001_03(config))


def test_the_files_of_the_drafts_go_to_their_own_folders(spark, config, readers):
    """Before 2019-09-22 ESMA published the full and the delta file under
    drafts of their message definitions, which a history starting in 2018
    is built from."""
    put_xml(config, "FULINS_C_20181229_01of01.xml", "DRAFT13auth.017.001.01")
    put_xml(config, "DLTINS_20190101_01of01.xml", "DRAFT6auth.036.001.01")

    bronze.update_from_landing_to_bronze(spark, config)

    imports, finished, errors = landing_folders(config)
    assert imports == []
    assert finished == ["DLTINS_20190101_01of01.xml", "FULINS_C_20181229_01of01.xml"]
    assert errors == []
    assert "DATADT=2018-12-29" in os.listdir(common.path_bronze_draft13auth_017_001_01(config))
    assert "DATADT=2019-01-01" in os.listdir(common.path_bronze_draft6auth_036_001_01(config))
    assert os.listdir(common.path_bronze_auth_017_001_02(config)) == []
    assert os.listdir(common.path_bronze_auth_036_001_02(config)) == []


def test_the_silver_layer_sees_a_date_in_every_folder(spark, config, readers):
    put_xml(config, "FULINS_C_20181229_01of01.xml", "DRAFT13auth.017.001.01")
    put_xml(config, "FULINS_C_20190928_01of01.xml", "auth.017.001.02")
    put_xml(config, "DLTINS_20190101_01of01.xml", "DRAFT6auth.036.001.01")
    put_xml(config, "DLTINS_20200105_01of01.xml", "auth.036.001.02")

    bronze.update_from_landing_to_bronze(spark, config)

    from fincommons.firds import silver
    assert [str(d) for d in silver.fulins_reference_dates(config)] == [
        "2018-12-29", "2019-09-28"
    ]
    assert [str(d) for d in silver.dltins_reference_dates(config)] == [
        "2019-01-01", "2020-01-05"
    ]


# The drafts' timestamps
# --------------------------------------------------------------------------

#: A record of the delta file of 2019-01-01 and one of the full file of
#: 2018-12-29, as ESMA published them: their timestamps state no time zone.
DRAFT_DLTINS = (
    "<?xml version='1.0' encoding='UTF-8'?>"
    "<BizData xmlns='urn:iso:std:iso:20022:tech:xsd:head.003.001.01'><Hdr><AppHdr>"
    "<MsgDefIdr>DRAFT6auth.036.001.01</MsgDefIdr></AppHdr></Hdr><Pyld>"
    "<Document xmlns='urn:iso:std:iso:20022:tech:xsd:DRAFT6auth.036.001.01'>"
    "<FinInstrmRptgRefDataDltaRpt><FinInstrm><NewRcrd>"
    "<FinInstrmGnlAttrbts><Id>CH0456025623</Id><ClssfctnTp>RWINPA</ClssfctnTp>"
    "</FinInstrmGnlAttrbts><TradgVnRltdAttrbts><Id>STUB</Id>"
    "<FrstTradDt>2019-01-02T08:00:00</FrstTradDt>"
    "<TermntnDt>2020-06-18T21:00:00</TermntnDt></TradgVnRltdAttrbts>"
    "<TechAttrbts><RlvntCmptntAuthrty>DE</RlvntCmptntAuthrty>"
    "<PblctnPrd><FrDt>2019-01-01</FrDt></PblctnPrd></TechAttrbts>"
    "</NewRcrd></FinInstrm></FinInstrmRptgRefDataDltaRpt></Document></Pyld></BizData>"
)
DRAFT_FULINS = (
    "<?xml version='1.0' encoding='UTF-8'?>"
    "<BizData xmlns='urn:iso:std:iso:20022:tech:xsd:head.003.001.01'><Hdr><AppHdr>"
    "<MsgDefIdr>DRAFT13auth.017.001.01</MsgDefIdr></AppHdr></Hdr><Pyld>"
    "<Document xmlns='urn:iso:std:iso:20022:tech:xsd:DRAFT13auth.017.001.01'>"
    "<FinInstrmRptgRefDataRpt><RefData>"
    "<FinInstrmGnlAttrbts><Id>JE00B23SZL05</Id><ClssfctnTp>CBCGXQ</ClssfctnTp>"
    "</FinInstrmGnlAttrbts><TradgVnRltdAttrbts><Id>XMSM</Id>"
    "<FrstTradDt>2009-07-02T15:10:08.800</FrstTradDt></TradgVnRltdAttrbts>"
    "<TechAttrbts><RlvntCmptntAuthrty>IE</RlvntCmptntAuthrty>"
    "<PblctnPrd><FrDt>2018-10-15</FrDt></PblctnPrd></TechAttrbts>"
    "</RefData></FinInstrmRptgRefDataRpt></Document></Pyld></BizData>"
)


@pytest.fixture
def vienna(spark):
    """A session that reads a timestamp without a zone as one in Vienna."""
    before = spark.conf.get("spark.sql.session.timeZone")
    spark.conf.set("spark.sql.session.timeZone", "Europe/Vienna")
    yield spark
    spark.conf.set("spark.sql.session.timeZone", before)


def seconds(dt):
    return calendar.timegm(dt.timetuple())


def test_a_draft_delta_file_states_its_timestamps_in_utc(vienna, tmp_path):
    """Read in the session's zone, 08:00 would come out as 07:00 UTC, and a
    termination at midnight would fall on the day before."""
    func = pytest.importorskip("pyspark.sql.functions")
    path = tmp_path / "DLTINS_20190101_01of01.xml"
    path.write_text(DRAFT_DLTINS)

    row = bronze.read_xml_draft6_036_001_01(vienna, str(path)).select(
        func.col("NewRcrd.FinInstrmGnlAttrbts.Id").alias("isin"),
        func.col("NewRcrd.TradgVnRltdAttrbts.FrstTradDt").cast("long").alias("first"),
        func.col("NewRcrd.TradgVnRltdAttrbts.TermntnDt").cast("long").alias("term"),
        func.col("NewRcrd.TechAttrbts.PblctnPrd.FrDt").alias("from_date"),
    ).first()

    assert row["isin"] == "CH0456025623"
    assert row["first"] == seconds(datetime(2019, 1, 2, 8, 0))
    assert row["term"] == seconds(datetime(2020, 6, 18, 21, 0))
    assert row["from_date"] == date(2019, 1, 1)


def test_a_draft_full_file_states_its_timestamps_in_utc(vienna, tmp_path):
    func = pytest.importorskip("pyspark.sql.functions")
    path = tmp_path / "FULINS_C_20181229_01of01.xml"
    path.write_text(DRAFT_FULINS)

    row = bronze.read_xml_draft13_017_001_01(vienna, str(path)).select(
        func.col("FinInstrmGnlAttrbts.Id").alias("isin"),
        func.col("TradgVnRltdAttrbts.FrstTradDt").cast("double").alias("first"),
        func.col("TechAttrbts.PblctnPrd.FrDt").alias("from_date"),
    ).first()

    assert row["isin"] == "JE00B23SZL05"
    assert row["first"] == seconds(datetime(2009, 7, 2, 15, 10, 8)) + 0.8
    assert row["from_date"] == date(2018, 10, 15)


# Archives
# --------------------------------------------------------------------------


def test_an_archive_is_unpacked_and_only_the_archive_is_kept(spark, config, readers):
    """The extracted XML is removed and the archive is what moves on, so that
    the landing zone keeps what was published rather than what was unpacked."""
    put_zip(config, "DLTINS_20240102_01of01.zip", "DLTINS_20240102_01of01.xml",
            "auth.036.001.03")

    bronze.update_from_landing_to_bronze(spark, config)

    imports, finished, errors = landing_folders(config)
    assert imports == []
    assert finished == ["DLTINS_20240102_01of01.zip"]
    assert errors == []


# Files that are not read
# --------------------------------------------------------------------------


def test_a_file_of_an_unknown_schema_is_moved_to_error(spark, config, readers):
    put_xml(config, "DLTINS_20240102_01of01.xml", "auth.999.001.01")

    bronze.update_from_landing_to_bronze(spark, config)

    imports, finished, errors = landing_folders(config)
    assert imports == []
    assert finished == []
    assert errors == ["DLTINS_20240102_01of01.xml"]


def test_a_file_that_names_no_schema_is_moved_to_error(spark, config, readers):
    path = os.path.join(common.path_landing_import(config), "DLTINS_20240102_01of01.xml")
    with open(path, "w") as handle:
        handle.write("<BizData><Hdr/></BizData>")

    bronze.update_from_landing_to_bronze(spark, config)

    imports, finished, errors = landing_folders(config)
    assert imports == []
    assert errors == ["DLTINS_20240102_01of01.xml"]


def test_a_file_the_reader_cannot_read_is_moved_to_error(monkeypatch, spark, config, readers):
    def refuse(session, file):
        raise ValueError("the file is not readable")

    monkeypatch.setattr(bronze, "read_xml_036_001_03", refuse)
    put_xml(config, "DLTINS_20240102_01of01.xml", "auth.036.001.03")

    bronze.update_from_landing_to_bronze(spark, config)

    imports, finished, errors = landing_folders(config)
    assert imports == []
    assert finished == []
    assert errors == ["DLTINS_20240102_01of01.xml"]


def test_one_unreadable_file_does_not_stop_the_others(monkeypatch, spark, config, readers):
    """The import runs unattended, so a single bad file has to be set aside
    rather than abandon the files behind it in the folder."""
    calls = {"n": 0}

    def refuse_the_first(session, file):
        calls["n"] += 1
        if calls["n"] == 1:
            raise ValueError("the file is not readable")
        return spark.createDataFrame([("ISIN1",)], "ISIN string")

    monkeypatch.setattr(bronze, "read_xml_036_001_03", refuse_the_first)
    put_xml(config, "DLTINS_20240102_01of01.xml", "auth.036.001.03")
    put_xml(config, "DLTINS_20240103_01of01.xml", "auth.036.001.03")

    bronze.update_from_landing_to_bronze(spark, config)

    imports, finished, errors = landing_folders(config)
    assert imports == []
    assert errors == ["DLTINS_20240102_01of01.xml"]
    assert finished == ["DLTINS_20240103_01of01.xml"]


def test_a_corrupt_archive_is_quarantined(spark, config, readers):
    """ESMA's files arrive as ZIP archives and a download can be truncated.
    zipfile raises BadZipFile, which does not derive from ValueError, so a
    handler narrower than that lets it end the run."""
    path = os.path.join(common.path_landing_import(config), "DLTINS_20240102_01of01.zip")
    with open(path, "w") as handle:
        handle.write("this is not a zip file")

    bronze.update_from_landing_to_bronze(spark, config)

    assert landing_folders(config) == ([], [], ["DLTINS_20240102_01of01.zip"])


def test_a_file_that_cannot_be_decoded_is_quarantined(spark, config, readers):
    """The header is read as UTF-8 text. A file that is not text at all --
    a truncated download, a stray binary -- has to be set aside like any
    other rather than end the run before the loop can quarantine it."""
    path = os.path.join(common.path_landing_import(config), "DLTINS_20240102_01of01.xml")
    with open(path, "wb") as handle:
        handle.write(b"\xff\xfe\x00\x00 not utf-8 \xc3\x28")

    bronze.update_from_landing_to_bronze(spark, config)

    assert landing_folders(config) == ([], [], ["DLTINS_20240102_01of01.xml"])


def test_a_file_that_cannot_be_decoded_does_not_strand_the_rest(spark, config, readers):
    path = os.path.join(common.path_landing_import(config), "AAA_bad.xml")
    with open(path, "wb") as handle:
        handle.write(b"\xff\xfe\x00\x00 not utf-8 \xc3\x28")
    put_xml(config, "DLTINS_20240103_01of01.xml", "auth.036.001.03")

    bronze.update_from_landing_to_bronze(spark, config)

    imports, finished, errors = landing_folders(config)
    assert imports == []
    assert finished == ["DLTINS_20240103_01of01.xml"]
    assert errors == ["AAA_bad.xml"]


# Nothing to do
# --------------------------------------------------------------------------


def test_an_empty_import_folder_is_not_an_error(spark, config, readers):
    bronze.update_from_landing_to_bronze(spark, config)

    assert landing_folders(config) == ([], [], [])


# What the run leaves behind in the log
# --------------------------------------------------------------------------

# A file that cannot be read is set aside and the import carries on, which is
# what a bulk import of files delivered by a third party has to do. The log is
# then the only record that anything was set aside at all, so it has to carry
# the traceback -- a malformed file and a failing write to the Bronze layer are
# otherwise indistinguishable afterwards -- and a count, because an import that
# quarantines everything looks from the outside like a clean run.


def test_a_quarantined_file_is_recorded_with_its_traceback(
    monkeypatch, spark, config, readers, caplog
):
    def refuse(session, file):
        raise ValueError("the file is not readable")

    monkeypatch.setattr(bronze, "read_xml_036_001_03", refuse)
    put_xml(config, "DLTINS_20240102_01of01.xml", "auth.036.001.03")

    with caplog.at_level(logging.INFO, logger="fincommons"):
        bronze.update_from_landing_to_bronze(spark, config)

    failures = [r for r in caplog.records if r.levelno == logging.ERROR]
    assert len(failures) == 1
    assert failures[0].ctx["file"] == "DLTINS_20240102_01of01.xml"
    assert "the file is not readable" in caplog.text
    assert failures[0].exc_info is not None


def test_the_closing_record_counts_what_was_imported_and_what_was_set_aside(
    monkeypatch, spark, config, readers, caplog
):
    calls = {"n": 0}

    def refuse_the_first(session, file):
        calls["n"] += 1
        if calls["n"] == 1:
            raise ValueError("the file is not readable")
        return spark.createDataFrame([("ISIN1",)], "ISIN string")

    monkeypatch.setattr(bronze, "read_xml_036_001_03", refuse_the_first)
    put_xml(config, "DLTINS_20240102_01of01.xml", "auth.036.001.03")
    put_xml(config, "DLTINS_20240103_01of01.xml", "auth.036.001.03")

    with caplog.at_level(logging.INFO, logger="fincommons"):
        bronze.update_from_landing_to_bronze(spark, config)

    finished = [r for r in caplog.records if r.msg == "%s finished"]
    assert finished[-1].ctx["candidates"] == 2
    assert finished[-1].ctx["imported"] == 1
    assert finished[-1].ctx["quarantined"] == 1


def test_an_unrecognised_schema_is_recorded_as_a_warning(
    spark, config, readers, caplog
):
    put_xml(config, "DLTINS_20240102_01of01.xml", "auth.999.001.01")

    with caplog.at_level(logging.INFO, logger="fincommons"):
        bronze.update_from_landing_to_bronze(spark, config)

    warnings = [
        r for r in caplog.records
        if r.levelno == logging.WARNING and "Schema" in r.msg
    ]
    assert len(warnings) == 1
    assert warnings[0].ctx["schema"] == "auth.999.001.01"


def test_a_zip_of_an_unrecognised_schema_is_recorded_too(
    spark, config, readers, caplog
):
    """The archive was quarantined without a word before, because the message
    sat in the branch that handles a plain file."""
    put_zip(config, "DLTINS_20240102_01of01.zip", "DLTINS_20240102_01of01.xml",
            "auth.999.001.01")

    with caplog.at_level(logging.INFO, logger="fincommons"):
        bronze.update_from_landing_to_bronze(spark, config)

    warnings = [
        r for r in caplog.records
        if r.levelno == logging.WARNING and "Schema" in r.msg
    ]
    assert len(warnings) == 1
    assert warnings[0].ctx["file"] == "DLTINS_20240102_01of01.zip"


def test_a_clean_run_records_no_warning(spark, config, readers, caplog):
    put_xml(config, "DLTINS_20240102_01of01.xml", "auth.036.001.03")

    with caplog.at_level(logging.INFO, logger="fincommons"):
        bronze.update_from_landing_to_bronze(spark, config)

    assert [r for r in caplog.records if r.levelno >= logging.WARNING] == []


# A file imported before
# --------------------------------------------------------------------------


def test_a_file_already_imported_is_not_imported_again(spark, config, readers, caplog):
    """The Bronze layer is only ever appended to, so a second import would put
    every record of the file into it twice."""
    put_xml(config, "DLTINS_20240102_01of01.xml", "auth.036.001.03")
    bronze.update_from_landing_to_bronze(spark, config)
    put_zip(config, "DLTINS_20240102_01of01.zip", "DLTINS_20240102_01of01.xml",
            "auth.036.001.03")

    with caplog.at_level(logging.WARNING, logger="fincommons"):
        bronze.update_from_landing_to_bronze(spark, config)

    frame = spark.read.parquet(common.path_bronze_auth_036_001_03(config))
    assert frame.count() == 1
    imports, finished, errors = landing_folders(config)
    assert imports == []
    assert finished == ["DLTINS_20240102_01of01.xml"]
    assert errors == ["DLTINS_20240102_01of01.zip"]
    assert any("already imported" in r.msg for r in caplog.records)


def test_a_quarantined_copy_replaces_an_older_one(spark, config, readers):
    open(os.path.join(common.path_landing_error(config), "AAA_bad.xml"), "w").close()
    put_xml(config, "AAA_bad.xml", "auth.999")

    bronze.update_from_landing_to_bronze(spark, config)

    assert landing_folders(config) == ([], [], ["AAA_bad.xml"])


# A file that carries no records
# --------------------------------------------------------------------------


def test_a_file_without_records_still_marks_its_reference_date(spark, config, monkeypatch):
    """Writing nothing would leave the date without a partition, and the Silver
    layer cannot tell that from a partition that has gone missing."""
    monkeypatch.setattr(
        bronze, "read_xml_036_001_03",
        lambda session, file: spark.createDataFrame([], "ISIN string"),
    )
    put_xml(config, "DLTINS_20240102_01of01.xml", "auth.036.001.03")

    bronze.update_from_landing_to_bronze(spark, config)

    partition = os.path.join(common.path_bronze_auth_036_001_03(config),
                             "DATADT=2024-01-02")
    assert os.path.isdir(partition)
    assert os.listdir(partition) == []
    imports, finished, errors = landing_folders(config)
    assert finished == ["DLTINS_20240102_01of01.xml"]
    assert errors == []


def test_a_file_without_records_is_not_set_aside_for_a_partition_just_made(
    spark, config, monkeypatch
):
    """Read at the same time as another file of its date, a file without
    records can find the partition missing and then see it created before it
    creates it itself. That is the partition it wanted, not a failure of the
    import, and the file must not be quarantined for it."""
    monkeypatch.setattr(
        bronze, "read_xml_036_001_03",
        lambda session, file: spark.createDataFrame([], "ISIN string"),
    )
    put_xml(config, "DLTINS_20240102_01of01.xml", "auth.036.001.03")
    partition = os.path.join(common.path_bronze_auth_036_001_03(config),
                             "DATADT=2024-01-02")
    isdir = os.path.isdir

    def made_meanwhile(path):
        # The other file creates the partition just after it was looked for.
        if os.path.normpath(path) == os.path.normpath(partition) and not isdir(path):
            os.mkdir(partition)
            return False
        return isdir(path)

    monkeypatch.setattr(bronze.os.path, "isdir", made_meanwhile)

    bronze.update_from_landing_to_bronze(spark, config)

    imports, finished, errors = landing_folders(config)
    assert finished == ["DLTINS_20240102_01of01.xml"]
    assert errors == []


# Reading more than one file at a time
# --------------------------------------------------------------------------


def test_every_file_is_imported_when_several_are_read_at_a_time(
    spark, config, readers
):
    """The concurrent import writes the same rows as the sequential one. The
    files are read at once but each writes aside and moves its own output into
    place, so none of them loses what another staged."""
    for day in range(2, 12):
        put_xml(config, f"DLTINS_202401{day:02d}_01of01.xml", "auth.036.001.03")

    bronze.update_from_landing_to_bronze(spark, config, workers=4)

    imports, finished, errors = landing_folders(config)
    assert imports == []
    assert len(finished) == 10
    assert errors == []
    partitions = sorted(os.listdir(common.path_bronze_auth_036_001_03(config)))
    assert partitions == [f"DATADT=2024-01-{day:02d}" for day in range(2, 12)]
    frame = spark.read.parquet(common.path_bronze_auth_036_001_03(config))
    assert frame.count() == 10


def test_a_file_that_fails_is_the_only_one_set_aside(spark, config, readers):
    """A run that reads several files at a time still quarantines one file on
    its own: the others must not be taken down with it."""
    for day in range(2, 8):
        put_xml(config, f"DLTINS_202401{day:02d}_01of01.xml", "auth.036.001.03")
    path = os.path.join(common.path_landing_import(config),
                        "DLTINS_20240120_01of01.zip")
    with open(path, "wb") as handle:
        handle.write(b"not an archive at all")

    bronze.update_from_landing_to_bronze(spark, config, workers=4)

    imports, finished, errors = landing_folders(config)
    assert imports == []
    assert len(finished) == 6
    assert errors == ["DLTINS_20240120_01of01.zip"]
    assert spark.read.parquet(common.path_bronze_auth_036_001_03(config)).count() == 6


def test_no_staging_directory_is_left_behind(spark, config, readers):
    """The directory a file is written into is removed once its output has
    been moved, so that nothing beside the partitions survives a run."""
    for day in range(2, 8):
        put_xml(config, f"DLTINS_202401{day:02d}_01of01.xml", "auth.036.001.03")

    bronze.update_from_landing_to_bronze(spark, config, workers=4)

    left = [name for name in os.listdir(common.path_bronze_auth_036_001_03(config))
            if name.startswith(bronze.STAGING_PREFIX)]
    assert left == []


def test_a_write_that_fails_leaves_the_folder_as_it_was(spark, config, readers,
                                                        monkeypatch):
    """The records are written aside and moved in afterwards, so a write that
    fails leaves no partition half filled and no staging directory behind."""
    def explode(df, *columns):
        raise RuntimeError("the write failed")

    monkeypatch.setattr(bronze, "rebalanced", explode)
    put_xml(config, "DLTINS_20240102_01of01.xml", "auth.036.001.03")

    bronze.update_from_landing_to_bronze(spark, config)

    folder = common.path_bronze_auth_036_001_03(config)
    assert os.listdir(folder) == []
    imports, finished, errors = landing_folders(config)
    assert finished == []
    assert errors == ["DLTINS_20240102_01of01.xml"]


def test_the_copy_that_is_kept_does_not_depend_on_the_workers(
    spark, config, readers, caplog
):
    """Which of two copies of a file is kept is settled before any file is
    read, so that it does not turn on the order the reads happen to finish
    in."""
    name = "DLTINS_20240102_01of01.xml"
    open(os.path.join(common.path_landing_finished(config), name), "w").close()
    put_xml(config, name, "auth.036.001.03")

    with caplog.at_level(logging.WARNING):
        bronze.update_from_landing_to_bronze(spark, config, workers=4)

    imports, finished, errors = landing_folders(config)
    assert imports == []
    assert finished == [name]
    assert errors == [name]
    assert "File was already imported" in caplog.text


def test_fewer_than_one_worker_is_refused(spark, config):
    with pytest.raises(ValueError, match="at least one file"):
        bronze.update_from_landing_to_bronze(spark, config, workers=0)


def test_the_full_file_is_imported_first_then_the_deltas_by_date_then_the_cancellations():
    """Sorted by name the full file came last, so an import that stopped part
    way left delta files with nothing to apply them to."""
    names = ["notes.zip", "FULCAN_20261128_01of02.zip", "DLTINS_20261129_01of01.zip",
             "FULINS_S_20181229_01of05.zip", "DLTINS_20181230_01of01.zip",
             "FULINS_C_20181229_01of01.zip", "DLTINS_20230929_02of02.xml"]

    assert sorted(names, key=bronze.import_order) == [
        "FULINS_C_20181229_01of01.zip", "FULINS_S_20181229_01of05.zip",
        "DLTINS_20181230_01of01.zip", "DLTINS_20230929_02of02.xml",
        "DLTINS_20261129_01of01.zip", "FULCAN_20261128_01of02.zip", "notes.zip"]


# A file that is damaged
# --------------------------------------------------------------------------


def delta_file(number):
    """A delta file of ``number`` new records, and where its records end."""
    head, rest = DRAFT_DLTINS.replace("DRAFT6auth.036.001.01", "auth.036.001.03") \
        .split("<FinInstrm>")
    record, tail = rest.split("</FinInstrm>")
    record = "<FinInstrm>" + record + "</FinInstrm>"
    return head, [record.replace("CH0456025623", f"CH{i:010d}") for i in range(number)], tail


@pytest.mark.parametrize("damage", ["inside a record", "between records", "malformed"])
def test_a_damaged_file_is_quarantined_rather_than_read_in_part(spark, config, damage, caplog):
    """Spark reads such a file as far as it can and raises nothing, so the
    records behind the damage were missing from the history unnoticed."""
    head, records, tail = delta_file(6)
    text = {
        "inside a record": head + "".join(records)[:-200],
        "between records": head + "".join(records[:3]),
        "malformed": head + "".join(records).replace("<Id>CH0000000003", "<Id>A & B", 1) + tail,
    }[damage]
    name = "DLTINS_20240102_01of01.xml"
    with open(os.path.join(common.path_landing_import(config), name), "w") as handle:
        handle.write(text)

    with caplog.at_level(logging.ERROR, logger="fincommons"):
        bronze.update_from_landing_to_bronze(spark, config)

    imports, finished, errors = landing_folders(config)
    assert (imports, finished, errors) == ([], [], [name])
    assert os.listdir(common.path_bronze_auth_036_001_03(config)) == []
    assert any("quarantined" in record.message for record in caplog.records)


def test_a_sound_file_is_read_whole(spark, config):
    head, records, tail = delta_file(6)
    name = "DLTINS_20240102_01of01.xml"
    with open(os.path.join(common.path_landing_import(config), name), "w") as handle:
        handle.write(head + "".join(records) + tail)

    bronze.update_from_landing_to_bronze(spark, config)

    assert landing_folders(config) == ([], [name], [])
    assert spark.read.parquet(common.path_bronze_auth_036_001_03(config)).count() == 6


def test_an_archive_that_fails_to_unpack_leaves_nothing_behind(spark, config, readers):
    """The part unpacked before the failure used to stay in the import folder,
    where the next run took it for the whole file."""
    import random
    name = "DLTINS_20240102_01of01.zip"
    path = os.path.join(common.path_landing_import(config), name)
    noise = random.Random(1).randbytes(300_000).hex()
    with zipfile.ZipFile(path, "w", zipfile.ZIP_DEFLATED) as archive:
        archive.writestr("DLTINS_20240102_01of01.xml", document("auth.036.001.03") + noise)
    with open(path, "r+b") as handle:
        handle.seek(250_000)
        handle.write(b"\xff" * 2_000)

    bronze.update_from_landing_to_bronze(spark, config)

    assert landing_folders(config) == ([], [], [name])
