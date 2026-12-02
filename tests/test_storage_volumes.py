"""make_directory: the schema and volume of a /Volumes path are created first.

os.makedirs cannot create a Unity Catalog volume or its schema, so a data lake
whose paths point into a volume that does not exist yet could not be set up
by create_directory_tree. These tests stand in a session that records the SQL
it is given and a file system without the volume; they need no Spark.
"""

from __future__ import annotations

import pytest

from fincommons import storage


class Session:
    def __init__(self, refuse=None):
        self.statements = []
        self.refuse = refuse

    def sql(self, statement):
        self.statements.append(statement)
        if self.refuse:
            raise self.refuse


@pytest.fixture
def no_volume(monkeypatch):
    """A file system that holds no volume, and records the folders made."""
    made = []
    monkeypatch.setattr(storage.os.path, "isdir", lambda path: False)
    monkeypatch.setattr(storage.os, "makedirs", lambda path, exist_ok: made.append(path))
    return made


@pytest.mark.parametrize("path, volume", [
    ("/Volumes/dev/bronze/emir/landing/import", ("dev", "bronze", "emir")),
    ("/Volumes/dev/bronze/emir", ("dev", "bronze", "emir")),
    ("/Volumes/dev/bronze", None),
    ("/data/emir/bronze", None),
    (r"C:\lake\emir", None),
    ("Volumes/dev/bronze/emir", None),
])
def test_the_volume_of_a_path_is_read_off_it(path, volume):
    assert storage.volume_of(path) == volume


def test_a_missing_volume_is_created_with_its_schema(no_volume):
    session = Session()
    path = "/Volumes/dev_biv_playground/bronze/emir/landing"

    assert storage.make_directory(path, spark=session) == path

    assert session.statements == [
        "CREATE SCHEMA IF NOT EXISTS `dev_biv_playground`.`bronze`",
        "CREATE VOLUME IF NOT EXISTS `dev_biv_playground`.`bronze`.`emir`",
    ]
    assert no_volume == [path]


def test_the_catalog_is_never_created(no_volume):
    session = Session()
    storage.make_directory("/Volumes/dev/bronze/emir/landing", spark=session)
    assert not any("CATALOG" in statement for statement in session.statements)


def test_an_existing_volume_is_left_alone(monkeypatch):
    session = Session()
    monkeypatch.setattr(storage.os.path, "isdir", lambda path: True)
    monkeypatch.setattr(storage.os, "makedirs", lambda path, exist_ok: None)
    storage.make_directory("/Volumes/dev/bronze/emir/landing", spark=session)
    assert session.statements == []


def test_a_local_path_needs_no_session(tmp_path):
    path = tmp_path / "lake" / "bronze"
    storage.make_directory(str(path))
    assert path.is_dir()


def test_a_refusal_says_what_the_catalog_needs(no_volume):
    session = Session(refuse=Exception("[NO_SUCH_CATALOG_EXCEPTION] Catalog 'dev' was not found."))
    with pytest.raises(RuntimeError, match="The catalog 'dev' has to exist"):
        storage.make_directory("/Volumes/dev/bronze/emir/landing", spark=session)
    assert no_volume == []


def test_without_a_session_the_volume_cannot_be_created(no_volume, monkeypatch):
    from pyspark.sql import SparkSession
    monkeypatch.setattr(SparkSession, "getActiveSession", staticmethod(lambda: None))
    with pytest.raises(RuntimeError, match="no Spark session"):
        storage.make_directory("/Volumes/dev/bronze/emir/landing")


def test_a_name_with_a_backtick_is_quoted(no_volume):
    session = Session()
    storage.make_directory("/Volumes/dev/odd`schema/emir/x", spark=session)
    assert session.statements[0] == "CREATE SCHEMA IF NOT EXISTS `dev`.`odd``schema`"
