"""Tests of the entity master data module.

The module joins five registers on the LEI, so the tests are about the rules
that govern those joins: which register describes an entity that appears in
more than one of them, which relationship of the GLEIF Level 2 file becomes the
parent and which the manager, and what a proprietary list displaces. The
landing zone fixtures are written inline, in the shapes the publishers use, so
that every assertion refers to an entity that is known by construction.

Nothing here reaches GLEIF or GitHub. The two downloads are given a response of
their own, so what is asserted is what the module does with an answer rather
than what those two happen to be serving that day.
"""

from __future__ import annotations

import datetime
import io
import json
import logging
import os
import shutil
import uuid
import zipfile

import pandas
import pytest
import requests

import fincommons.entitymasterdata as em


@pytest.fixture
def data_lake(tmp_path):
    """A configuration file pointing at an empty entity master data lake.

    It has a ``gleif`` section as well, since the module reads GLEIF from the
    history of fincommons.gleif and from nowhere else.
    """
    from fincommons.gleif import common as gleif_common

    config_path = tmp_path / "paths.yaml"
    config_path.write_text(
        "entitymasterdata:\n"
        f"  landing: {tmp_path / 'landing'}\n"
        f"  bronze: {tmp_path / 'bronze'}\n"
        f"  silver: {tmp_path / 'silver'}\n"
        "gleif:\n"
        f"  landing: {tmp_path / 'gleif' / 'landing'}\n"
        f"  bronze: {tmp_path / 'gleif' / 'bronze'}\n"
        f"  silver: {tmp_path / 'gleif' / 'silver'}\n",
        encoding="utf-8",
    )
    config_path = str(config_path)
    em.create_directory_tree(config_path)
    gleif_common.create_directory_tree(config_path)
    return config_path


# Writing the landing zone, and the GLEIF history
# --------------------------------------------------------------------------


def zipped_csv(name, frame):
    """One csv file in a zip archive, as GLEIF publishes its files."""
    buffer = io.BytesIO()
    with zipfile.ZipFile(buffer, "w") as archive:
        archive.writestr(name, frame.to_csv(index=False))
    return buffer.getvalue()


#: The publication the GLEIF histories of the tests are begun from, unless a
#: test says otherwise: its day is the reference date of the entities.
GLEIF_PUBLICATION = "20260724-0000"

#: The last update every record of those histories carries.
GLEIF_UPDATE = "2026-07-01T00:00:00Z"


def apply_gleif(spark, config_path, level, rows, label=GLEIF_PUBLICATION, kind="full"):
    """Apply one publication of one level to the history of fincommons.gleif,
    from rows given as dicts of GLEIF's column names."""
    from fincommons.gleif import common as gleif, silver as gleif_silver

    columns = gleif.SOURCE_COLUMNS[level]
    records = [tuple(row.get(c) for c in columns) for row in rows]
    path = os.path.join(gleif.path_bronze(config_path, level), f"{label}-{kind}.parquet")
    spark.createDataFrame(records, ", ".join(f"`{c}` string" for c in columns)) \
        .write.parquet(path)
    gleif_silver.apply_publication(spark, config_path, level, label, kind, path)


def write_gleif_level_1(spark, config_path, lei, legal_name, country, category=None):
    """Begin the Level 1 history of fincommons.gleif with these entities.

    ``category`` gives the entity category of each, GLEIF's
    ``Entity.EntityCategory``; where it is left out every entity has none.
    """
    category = category or [None] * len(lei)
    apply_gleif(spark, config_path, "level_1", [
        {"LEI": l, "Entity.LegalName": name, "Entity.LegalAddress.Country": ctry,
         "Entity.EntityCategory": cat, "Registration.LastUpdateDate": GLEIF_UPDATE}
        for l, name, ctry, cat in zip(lei, legal_name, country, category)])


def write_gleif_level_2(spark, config_path, relationships):
    """Begin the Level 2 history of fincommons.gleif from ``(start, end, type)``
    triples.

    A fourth element states the status of the relationship, for the tests that
    turn on it. Where it is left out the relationship is a current one, which
    is what the rest of the suite is about.
    """
    apply_gleif(spark, config_path, "level_2", [
        {"Relationship.StartNode.NodeID": r[0],
         "Relationship.EndNode.NodeID": r[1],
         "Relationship.RelationshipType": r[2],
         "Relationship.RelationshipStatus": r[3] if len(r) > 3 else "ACTIVE",
         "Registration.LastUpdateDate": GLEIF_UPDATE}
        for r in relationships])


def write_ecb_investment_fund(config_path, leis, file_name="IF_2026_03.xlsx",
                              ucits="UCITS compliant"):
    """Write the ECB list of investment funds.

    ``ucits`` is what the register says about compliance, which is what the
    subsector of a fund is read off: a UCITS becomes ``UCIT``, an AIF ``AIFD``,
    and anything else ``INVF``; the sector of every fund is ``IF``. It can be given per fund or once for all of
    them.
    """
    compliance = list(ucits) if isinstance(ucits, (list, tuple)) else [ucits] * len(leis)
    frame = pandas.DataFrame(
        {
            "LEI": list(leis),
            "Investment policy": ["Bond funds"] * len(leis),
            "Type of investment fund": ["Exchange traded fund (ETF)"] * len(leis),
            "UCITS compliance": compliance,
        }
    )
    path = os.path.join(em.path_landing_ecb_investment_fund(config_path), file_name)
    frame.to_excel(path, index=False)
    return path


def write_ecb_mfi(config_path, rows, file_name="20260724.xlsx", postal=None):
    """Write an MFI register from ``(lei, category)`` pairs."""
    frame = pandas.DataFrame(
        {
            "LEI": [r[0] for r in rows],
            "CATEGORY": [r[1] for r in rows],
            "HEAD_LEI": [None] * len(rows),
            "BOX": [None] * len(rows),
            "POSTAL": postal if postal is not None else ["1010"] * len(rows),
        }
    )
    path = os.path.join(em.path_landing_ecb_mfi(config_path), file_name)
    frame.to_excel(path, index=False)
    return path


def write_eiopa(config_path, leis, file_name="20260724.xlsx"):
    frame = pandas.DataFrame(
        {
            "Identification code": [f"IC{i}" for i in range(len(leis))],
            "LEI": list(leis),
            "Street Name": ["Wipplingerstrasse"] * len(leis),
            "Street Number": ["7"] * len(leis),
            "Post Code": ["1010"] * len(leis),
            "Registration start date": ["01/01/2020"] * len(leis),
            "Registration end date": ["31/12/2030"] * len(leis),
            "Operation Start Date": ["01/01/2020"] * len(leis),
            "Operation End Date": ["31/12/2030"] * len(leis),
        }
    )
    path = os.path.join(em.path_landing_eiopa_insurance_undertaking(config_path), file_name)
    frame.to_excel(path, index=False)
    return path


def write_iorp(config_path, leis, file_name="20260724.xlsx"):
    """Write EIOPA's register of institutions for occupational retirement provision.

    The columns are the ones the Bronze import settles the type of, so that a
    change to that list is caught here rather than against the real export.
    """
    frame = pandas.DataFrame(
        {
            "Name of NCA": ["FMA"] * len(leis),
            "Official name of the entity": [f"IORP {lei}" for lei in leis],
            "Home Country": ["AT"] * len(leis),
            "EU Country where the entity operates": ["AT"] * len(leis),
            "Type of IORP": ["Pensionskasse"] * len(leis),
            "Street name": ["Wipplingerstrasse"] * len(leis),
            "Street number": ["7"] * len(leis),
            "Post Code": ["1010"] * len(leis),
            "City": ["Wien"] * len(leis),
            "Legal name of the managing entity": [None] * len(leis),
            "Address of the managing entity": [None] * len(leis),
            "Cross border status": ["National"] * len(leis),
            "Cross border activity": [None] * len(leis),
            "LEI": list(leis),
            "Identification Code": [f"IORP{i}" for i in range(len(leis))],
            "Website address": [None] * len(leis),
            "Registration Start Date": ["01/01/2020"] * len(leis),
            "Registration End Date": ["31/12/2030"] * len(leis),
        }
    )
    path = os.path.join(em.path_landing_eiopa_iorp(config_path), file_name)
    frame.to_excel(path, index=False)
    return path


def write_ccp(config_path, rows, day="20261001"):
    """Write the list of CCPs of ``day`` from ``(lei, sector, subsector)`` triples."""
    frame = pandas.DataFrame(
        {
            "LEI": [r[0] for r in rows],
            "SECTOR": [r[1] for r in rows],
            "SUBSECTOR": [r[2] for r in rows],
        }
    )
    path = os.path.join(em.path_landing_esma_ccp(config_path), f"{day}.csv")
    frame.to_csv(path, index=False)
    return path


def write_internal(config_path, frame):
    """Write the optional proprietary list as the CSV the module expects."""
    path = os.path.join(
        em.path_bronze_internal_entitymasterdata(config_path),
        "entitymasterdata_internal.csv",
    )
    frame.to_csv(path, index=False)
    return path


def populated(spark, config_path, leis=("LEI1", "LEI2"), ccp=True):
    """A GLEIF history of ``leis``, and a landing zone holding one file of
    every other register, imported."""
    write_gleif_level_1(
        spark,
        config_path,
        lei=leis,
        legal_name=[f"Entity {lei}" for lei in leis],
        country=["AT"] * len(leis),
    )
    write_gleif_level_2(spark, config_path, [])
    populated_without_gleif(config_path, ccp)


def populated_without_gleif(config_path, ccp=True):
    """A landing zone holding one file of every register but GLEIF, imported."""
    write_ecb_investment_fund(config_path, [])
    write_ecb_mfi(config_path, [])
    write_eiopa(config_path, [])
    write_iorp(config_path, [])
    if ccp:
        write_ccp(config_path, [])
    em.update_from_landing_to_bronze(config_path)


def main(spark, config_path, catch_all=False):
    """Read the entity master data set back as a pandas frame.

    The catch-all entities every table carries are left out unless they are
    asked for, since most tests are about the entities they put there.
    """
    frame = em.connect_to_entitymasterdata(spark, config_path).toPandas()
    if catch_all:
        return frame
    return frame[~frame.lei.isin(list(em.CATCH_ALL_ENTITIES))].reset_index(drop=True)


def public(spark, config_path):
    """The public entity master data in force, without the bookkeeping of its history."""
    history = em.connect_to_entitymasterdata(spark, config_path, "public")
    return em.history.current_records(history).select(*em.PUBLIC_COLUMNS).toPandas()


def entity(frame, lei):
    """The single row describing one LEI."""
    rows = frame[frame.lei == lei]
    assert len(rows) == 1, f"expected one row for {lei}, got {len(rows)}"
    return rows.iloc[0]


# The data lake
# --------------------------------------------------------------------------


def test_the_directory_tree_is_created(data_lake):
    for folder in [
        em.path_landing_ecb_investment_fund(data_lake),
        em.path_landing_ecb_mfi(data_lake),
        em.path_landing_eiopa_insurance_undertaking(data_lake),
        em.path_landing_eiopa_iorp(data_lake),
        em.path_landing_esma_ccp(data_lake),
        em.path_bronze_ecb_investment_fund(data_lake),
        em.path_bronze_ecb_mfi(data_lake),
        em.path_bronze_eiopa_insurance_undertaking(data_lake),
        em.path_bronze_eiopa_iorp(data_lake),
        em.path_bronze_esma_ccp(data_lake),
        em.path_bronze_internal_entitymasterdata(data_lake),
        em.path_silver_base(data_lake),
    ]:
        assert os.path.isdir(folder)


def test_creating_the_tree_twice_is_harmless(data_lake):
    em.create_directory_tree(data_lake)


def test_the_tree_is_created_below_parents_that_do_not_exist(tmp_path):
    """The configuration may put the layers below a directory that has not been
    created yet, and setting the tree up should not require creating the path
    to it by hand first."""
    config_path = tmp_path / "paths.yaml"
    config_path.write_text(
        "entitymasterdata:\n"
        f"  landing: {tmp_path / 'volume' / 'entitymasterdata' / 'landing'}\n"
        f"  bronze: {tmp_path / 'volume' / 'entitymasterdata' / 'bronze'}\n"
        f"  silver: {tmp_path / 'volume' / 'entitymasterdata' / 'silver'}\n",
        encoding="utf-8",
    )
    config_path = str(config_path)

    em.create_directory_tree(config_path)

    assert os.path.isdir(em.path_landing_esma_ccp(config_path))
    assert os.path.isdir(em.path_silver_base(config_path))


def test_an_unknown_table_is_reported_as_such(spark, data_lake):
    with pytest.raises(ValueError, match="not recognised"):
        em.connect_to_entitymasterdata(spark, data_lake, "gold")


def test_a_table_that_has_never_been_built_is_reported_as_such(spark, data_lake):
    """Spark's own answer is that the path does not exist, which is true and
    silent about the update that would create it."""
    with pytest.raises(FileNotFoundError, match="Silver layer has to be updated"):
        em.connect_to_entitymasterdata(spark, data_lake)


def test_the_module_does_not_re_export_what_it_imported(data_lake):
    """The package is assembled from star imports, so a submodule without an
    ``__all__`` puts the modules it imported on the package as well. That would
    make ``entitymasterdata.pandas`` part of the surface, and
    ``entitymasterdata.logger`` whichever submodule was imported last."""
    for name in ["os", "yaml", "requests", "pandas", "pyarrow", "zipfile",
                 "logging", "func", "Window", "logger", "context", "pipeline_run"]:
        assert not hasattr(em, name), f"{name} is re-exported by the package"


# The downloads
# --------------------------------------------------------------------------


#: A readable zip archive, for the downloads whose target is one.
ARCHIVE = zipped_csv("lei2.csv", pandas.DataFrame({"LEI": ["LEI1"]}))


class FakeResponse:
    """The part of a streamed ``requests`` response the module uses.

    The module reads the answer through a ``with`` block, so the double is a
    context manager and records having been closed on the way out. ``status``
    is what :meth:`raise_for_status` goes on, and an answer that fails half way
    through is expressed by ``fail_after``.
    """

    def __init__(self, payload, status=200, fail_after=None):
        self.payload = payload
        self.status_code = status
        self.fail_after = fail_after
        self.closed = False

    def __enter__(self):
        return self

    def __exit__(self, *exception):
        self.close()
        return False

    def raise_for_status(self):
        if self.status_code >= 400:
            raise requests.HTTPError(f"{self.status_code} for url")

    def iter_content(self, chunk_size):
        for written, start in enumerate(range(0, len(self.payload), chunk_size)):
            if self.fail_after is not None and written == self.fail_after:
                raise requests.ConnectionError("the connection was dropped")
            yield self.payload[start:start + chunk_size]

    def close(self):
        self.closed = True


def serve(monkeypatch, response):
    """Answer every request of the module with ``response``.

    The keyword arguments are taken and discarded rather than spelled out, so
    that the double does not have to be revisited when the module passes the
    request one more option.
    """
    calls = []

    def get(url, **options):
        calls.append((url, options))
        return response

    monkeypatch.setattr("fincommons.entitymasterdata.landing.requests.get", get)
    return calls


def test_the_update_carries_on_when_the_list_of_ccps_cannot_be_downloaded(
    monkeypatch, data_lake, caplog
):
    """The list is downloaded without being asked for, so a cluster without
    internet access must still import the registers and build the tables.
    GLEIF is taken from fincommons.gleif before anything else."""
    from fincommons.entitymasterdata import silver

    def unreachable(config_path):
        raise requests.ConnectionError("no route to host")

    stages = []
    monkeypatch.setattr(silver, "take_gleif",
                        lambda spark, config_path, start_date: stages.append("gleif"))
    monkeypatch.setattr(silver, "download_esma_ccp", unreachable)
    monkeypatch.setattr(silver, "download_eiopa_insurance_undertaking", unreachable)
    monkeypatch.setattr(silver, "download_eiopa_iorp", unreachable)
    monkeypatch.setattr(silver, "download_ecb_mfi", unreachable)
    monkeypatch.setattr(silver, "download_ecb_investment_fund", unreachable)
    monkeypatch.setattr(silver, "download_ecb_fvc", unreachable)
    monkeypatch.setattr(silver, "download_ecb_psri", unreachable)
    monkeypatch.setattr(silver, "download_pra", unreachable)
    monkeypatch.setattr(silver, "download_fdic", unreachable)
    monkeypatch.setattr(silver, "update_from_landing_to_bronze",
                        lambda config_path: stages.append("bronze"))
    monkeypatch.setattr(silver, "update_silver_entitymasterdata_public",
                        lambda **kwargs: stages.append("public"))
    monkeypatch.setattr(silver, "update_silver_entitymasterdata",
                        lambda **kwargs: stages.append("main"))

    with caplog.at_level(logging.ERROR, logger="fincommons"):
        silver._update_entitymasterdata(None, data_lake, None, None)

    assert stages == ["gleif", "bronze", "public", "main"]
    failed = [r.getMessage() for r in caplog.records
              if "could not be downloaded" in r.getMessage()]
    assert len(failed) == 9


def test_the_response_is_closed_when_the_download_fails(monkeypatch, data_lake):
    response = FakeResponse(ARCHIVE)
    serve(monkeypatch, response)

    with pytest.raises(FileNotFoundError):
        em.landing.download_file("https://example.org/x.zip", "/no/such/folder/x.zip")

    assert response.closed


def test_every_request_is_given_a_timeout(monkeypatch, data_lake):
    """A stalled connection would otherwise hold the run indefinitely."""
    calls = serve(monkeypatch, FakeResponse(ARCHIVE))
    folder = em.path_landing_ecb_investment_fund(data_lake)

    em.landing.download_file("https://example.org/x.zip", os.path.join(folder, "x.zip"))

    assert [options["timeout"] for _, options in calls] == [em.landing.TIMEOUT]


def test_an_error_answer_is_not_stored_as_the_register(monkeypatch, data_lake):
    """The failure to expect: a link taken from a page some time ago is stale,
    and the answer is an error page. Stored under the name of the register it
    would be read as the register being there, and every later run of the
    Bronze import would break on it until it was removed by hand."""
    serve(monkeypatch, FakeResponse(b"<html>404 Not Found</html>", status=404))
    folder = em.path_landing_ecb_investment_fund(data_lake)

    with pytest.raises(requests.HTTPError):
        em.landing.download_file("https://example.org/x.zip", os.path.join(folder, "x.zip"))

    assert os.listdir(folder) == []


def test_an_answer_that_is_not_an_archive_is_not_stored_as_the_register(monkeypatch, data_lake):
    """The same page served with a success status, which a proxy or a login
    wall does."""
    serve(monkeypatch, FakeResponse(b"<html>sign in to continue</html>"))
    folder = em.path_landing_ecb_investment_fund(data_lake)

    with pytest.raises(zipfile.BadZipFile):
        em.landing.download_file("https://example.org/x.zip", os.path.join(folder, "x.zip"))

    assert os.listdir(folder) == []


def test_an_interrupted_download_leaves_nothing_behind(monkeypatch, data_lake):
    """Not even under the name that marks it incomplete, so that the next
    attempt starts from an empty landing zone. The chunks are small so that the
    connection drops after some of the file has already been written, which is
    the case the partial name is there for."""
    serve(monkeypatch, FakeResponse(ARCHIVE, fail_after=3))
    folder = em.path_landing_ecb_investment_fund(data_lake)
    target = os.path.join(folder, "20260724.zip")

    with pytest.raises(requests.ConnectionError):
        em.landing.download_file("https://example.org/x.zip", target, chunk_size=16)

    assert os.listdir(folder) == []


# ESMA's lists of CCPs
# --------------------------------------------------------------------------


def pdf(*pages):
    """A pdf file whose pages hold text and bars at the positions given.

    Each page is a list of ``(x, y, text)`` -- text in Helvetica of 8 points,
    ``y`` its baseline -- and ``(x, y, width, height)`` for a filled
    rectangle: the strike-through ESMA draws over a withdrawn CCP, and the
    rules of its tables. ESMA's own files are not shipped with the tests.
    """
    objects = ["<< /Type /Catalog /Pages 2 0 R >>", None,
               "<< /Type /Font /Subtype /Type1 /BaseFont /Helvetica >>"]
    kids = []
    for items in pages:
        stream = []
        for item in items:
            if isinstance(item[2], str):
                x, y, text = item
                stream.append(f"BT /F1 8 Tf 1 0 0 1 {x} {y} Tm ({text}) Tj ET")
            else:
                stream.append("{} {} {} {} re f".format(*item))
        content = "\n".join(stream).encode("latin-1")
        objects.append(f"<< /Length {len(content)} >>\nstream\n"
                       + content.decode("latin-1") + "\nendstream")
        objects.append(f"<< /Type /Page /Parent 2 0 R /MediaBox [0 0 842 595] "
                       f"/Resources << /Font << /F1 3 0 R >> >> "
                       f"/Contents {len(objects)} 0 R >>")
        kids.append(f"{len(objects)} 0 R")
    objects[1] = f"<< /Type /Pages /Kids [{' '.join(kids)}] /Count {len(kids)} >>"
    out, offsets = b"%PDF-1.4\n", []
    for number, body in enumerate(objects, 1):
        offsets.append(len(out))
        out += f"{number} 0 obj\n{body}\nendobj\n".encode("latin-1")
    xref = len(out)
    out += f"xref\n0 {len(objects) + 1}\n0000000000 65535 f \n".encode()
    out += "".join(f"{o:010d} 00000 n \n" for o in offsets).encode()
    out += (f"trailer\n<< /Size {len(objects) + 1} /Root 1 0 R >>\n"
            f"startxref\n{xref}\n%%EOF\n").encode()
    return out


def struck(x, y, width=90):
    """The bar ESMA draws through a cell whose baseline is at ``y``."""
    return (x, y + 1.6, width, 0.4)


#: ESMA's list of CCPs authorised in the Union, as far as the reader looks at
#: it: the heading of Table 1, a row whose LEI is wrapped over two lines, a
#: row struck through, and Table 1 bis, which lists the CCPs again.
EU_LIST = pdf(
    [(90, 520, "Table"), (114, 520, "1:"), (125, 520, "List of CCPs that have been authorised"),
     (60, 413, "1"), (90, 413, "Nasdaq OMX Clearing AB"),
     (166, 413, "54930002A8LR1AA"), (191, 403, "UCU78"),
     (166, 370, "F226TOH6YD6XJB"), struck(166, 370), (191, 360, "17KS62"), struck(191, 360, 30),
     (90, 360, "LCH Ltd"), struck(90, 360, 40),
     (60, 330, "2"), (166, 330, "529900LN3S50JPU"), (191, 320, "47S06")],
    [(120, 520, "Table"), (144, 520, "1 bis:"), (160, 520, "List of CCPs that have been granted"),
     (60, 480, "1"), (166, 480, "6SI7IOVECKBHVYB"), (191, 470, "TB459")],
)

#: ESMA's list of recognised third-country CCPs: one of Tier 1, one of
#: Tier 2, one withdrawn and one withdrawn and recognised again.
TC_LIST = pdf(
    [(60, 520, "Table"), (84, 520, "1:"), (95, 520, "List of CCPs established in a third country"),
     (60, 480, "1"), (285, 480, "549300ZD7BBOVZFVHK49"), (700, 480, "Tier 1"),
     (285, 450, "213800PJDCEXAVMM3J32"), struck(285, 450, 100), (700, 450, "Tier 1"),
     (285, 420, "213800QL3V1PYPQMLU38"), struck(285, 420, 100), (700, 420, "Tier 1"),
     (60, 390, "2"), (285, 390, "F226TOH6YD6XJB17KS62"), (700, 390, "Tier 2"),
     (60, 360, "3"), (285, 360, "213800QL3V1PYPQMLU38"), (700, 360, "Tier 1"),
     (60, 300, "Table 2: Classes of financial instruments"),
     (285, 260, "549300JQL1BXTGCCGP11"), (700, 260, "Tier 1")],
)


def test_an_lei_is_known_by_its_check_digits():
    assert em.lei_is_valid("54930002A8LR1AAUCU78")
    assert not em.lei_is_valid("54930002A8LR1AAUCU79")
    assert not em.lei_is_valid("54930002A8LR1AA")


def test_a_wrapped_lei_is_joined_and_a_struck_row_is_withdrawn():
    ccps = em.ccps_from_pdf(EU_LIST)

    # Table 1 only: the CCP of Table 1 bis is not read.
    assert ccps == {
        "54930002A8LR1AAUCU78": {"current": True, "tier": None},
        "F226TOH6YD6XJB17KS62": {"current": False, "tier": None},
        "529900LN3S50JPU47S06": {"current": True, "tier": None},
    }


def test_a_recognised_ccp_keeps_its_tier_and_a_recognition_again_counts():
    ccps = em.ccps_from_pdf(TC_LIST)

    assert ccps == {
        "549300ZD7BBOVZFVHK49": {"current": True, "tier": "1"},
        "213800PJDCEXAVMM3J32": {"current": False, "tier": None},
        "213800QL3V1PYPQMLU38": {"current": True, "tier": "1"},
        "F226TOH6YD6XJB17KS62": {"current": True, "tier": "2"},
    }


def test_a_ccp_takes_the_tier_on_its_own_line_when_rows_are_close():
    """With single-line rows 10 points apart, the Tier of the next row is
    within reach of an LEI too; the one on its own line is the nearest."""
    close = pdf([(60, 520, "Table"), (84, 520, "1:"),
                 (95, 520, "List of CCPs established in a third country"),
                 (285, 500, "549300ZD7BBOVZFVHK49"), (700, 500, "Tier 2"),
                 (285, 490, "F226TOH6YD6XJB17KS62"), (700, 490, "Tier 1")])

    ccps = em.ccps_from_pdf(close)

    assert ccps["549300ZD7BBOVZFVHK49"]["tier"] == "2"
    assert ccps["F226TOH6YD6XJB17KS62"]["tier"] == "1"


def test_the_list_of_ccps_holds_the_current_ccps_of_both_lists(monkeypatch):
    monkeypatch.setattr(em.landing, "ESMA_CCP_MINIMUM", {"EU": 1, "TC": 1})

    ccps = em.esma_ccp_list(EU_LIST, TC_LIST)

    # LCH Ltd is no longer authorised in the Union since Brexit, but
    # recognised as a third-country CCP of Tier 2.
    assert ccps.set_index("LEI")["SUBSECTOR"].to_dict() == {
        "529900LN3S50JPU47S06": "EUCCP",
        "54930002A8LR1AAUCU78": "EUCCP",
        "213800QL3V1PYPQMLU38": "T1CCP",
        "549300ZD7BBOVZFVHK49": "T1CCP",
        "F226TOH6YD6XJB17KS62": "T2CCP",
    }
    assert set(ccps["SECTOR"]) == {"CCP"}


def test_a_list_read_as_naming_too_few_ccps_is_refused():
    """A layout the reader no longer understands yields few CCPs or none."""
    with pytest.raises(ValueError, match="naming 2 current CCPs"):
        em.esma_ccp_list(EU_LIST, TC_LIST)


def serve_esma(monkeypatch, eu=EU_LIST, tc=TC_LIST):
    def get(url, **options):
        assert options["timeout"] and options["headers"]["User-Agent"]
        return FakePage(eu if url == em.ESMA_EU_CCP_URL else tc)

    monkeypatch.setattr("fincommons.entitymasterdata.landing.requests.get", get)
    monkeypatch.setattr(em.landing, "ESMA_CCP_MINIMUM", {"EU": 1, "TC": 1})


def test_the_list_of_ccps_is_downloaded_into_the_landing_zone(monkeypatch, data_lake):
    serve_esma(monkeypatch)

    assert em.download_esma_ccp(data_lake, today=datetime.date(2026, 11, 20)) == 5

    assert os.listdir(em.path_landing_esma_ccp(data_lake)) == ["20261120.csv"]
    path = os.path.join(em.path_landing_esma_ccp(data_lake), "20261120.csv")
    assert io.open(path, encoding="utf-8").readline().strip() == "LEI,SECTOR,SUBSECTOR"


def test_an_answer_that_is_not_a_list_does_not_replace_the_list_of_ccps(
        monkeypatch, data_lake):
    """A second download on the same day would replace the list of that day, so
    one that fails must leave it as it was."""
    today = datetime.date(2026, 11, 20)
    serve_esma(monkeypatch)
    em.download_esma_ccp(data_lake, today=today)

    serve_esma(monkeypatch, tc=b"<html>502 Bad Gateway</html>")
    with pytest.raises(ValueError, match="did not answer with a pdf"):
        em.download_esma_ccp(data_lake, today=today)

    path = os.path.join(em.path_landing_esma_ccp(data_lake), "20261120.csv")
    assert os.listdir(em.path_landing_esma_ccp(data_lake)) == ["20261120.csv"]
    assert "F226TOH6YD6XJB17KS62,CCP,T2CCP" in io.open(path, encoding="utf-8").read()


# GLEIF, taken from fincommons.gleif
# --------------------------------------------------------------------------


def stand_in_for_gleif(monkeypatch, held=False, mic_held=False, fails=None,
                       mic_fails=None):
    """Stand in for the functions of fincommons.gleif that take_gleif calls.

    ``held`` and ``mic_held`` say whether the histories are there to begin
    with -- ``mic_held`` for every mapping, the MICs, BICs and PermIDs; a
    history that is begun is held from then on. ``fails`` and ``mic_fails``
    are raised by the builds instead, ``mic_fails`` by the MIC-to-LEI one.
    """
    from fincommons.entitymasterdata import silver
    from fincommons.gleif import mapping, silver as gleif_silver

    state = {"gleif": held, "mic": mic_held, "bic": mic_held,
             "permid": mic_held, "calls": []}

    def update_gleif(spark, config_path, start_date):
        state["calls"].append(("update_gleif", start_date))
        if fails is not None:
            raise fails
        state["gleif"] = True

    def update_gleif_mapping(spark, config_path, name):
        state["calls"].append(("update_gleif_mapping", name))
        if mic_fails is not None and name == "mic":
            raise mic_fails
        state[name] = True

    monkeypatch.setattr(silver, "gleif_history_held",
                        lambda spark, config_path: state["gleif"])
    monkeypatch.setattr(gleif_silver, "update_gleif", update_gleif)
    monkeypatch.setattr(mapping, "mapping_held",
                        lambda spark, config_path, name: state[name])
    monkeypatch.setattr(mapping, "update_gleif_mapping", update_gleif_mapping)
    return state


def test_a_gleif_history_that_is_held_is_read_as_it_stands(monkeypatch, data_lake):
    """The module receives GLEIF: carrying the history forward is the
    business of fincommons.gleif, so nothing is downloaded where it is held."""
    state = stand_in_for_gleif(monkeypatch, held=True, mic_held=True)

    taken = em.take_gleif(None, data_lake)

    assert taken == {"gleif": "held", "mic_lei": "held", "bic_lei": "held",
                     "permid_lei": "held"}
    assert state["calls"] == []


def test_a_gleif_history_that_is_missing_is_begun_by_fincommons_gleif(
        monkeypatch, data_lake):
    """From yesterday where no day is given, so that it begins with the latest
    publication."""
    state = stand_in_for_gleif(monkeypatch)

    taken = em.take_gleif(None, data_lake)

    yesterday = datetime.date.today() - datetime.timedelta(days=1)
    assert taken == {"gleif": "begun", "mic_lei": "begun", "bic_lei": "begun",
                     "permid_lei": "begun"}
    assert state["calls"] == [("update_gleif", yesterday),
                              ("update_gleif_mapping", "mic"),
                              ("update_gleif_mapping", "bic"),
                              ("update_gleif_mapping", "permid")]


def test_the_day_a_gleif_history_is_begun_from_can_be_given(monkeypatch, data_lake):
    state = stand_in_for_gleif(monkeypatch, mic_held=True)

    em.take_gleif(None, data_lake, datetime.date(2026, 1, 1))

    assert state["calls"] == [("update_gleif", datetime.date(2026, 1, 1))]


def test_a_gleif_history_that_cannot_be_begun_stops_the_update(monkeypatch, data_lake):
    """The entity master data cannot be built without GLEIF."""
    stand_in_for_gleif(monkeypatch, fails=requests.ConnectionError("no route to host"))

    with pytest.raises(requests.ConnectionError):
        em.take_gleif(None, data_lake)


def test_a_mic_history_that_cannot_be_built_does_not_stop_the_update(
        monkeypatch, data_lake, caplog):
    """The MICs only add an identifier to entities the table describes
    already, so their absence leaves ``mic`` empty and is logged."""
    stand_in_for_gleif(monkeypatch, held=True,
                       mic_fails=requests.ConnectionError("no route to host"))

    with caplog.at_level(logging.ERROR, logger="fincommons"):
        taken = em.take_gleif(None, data_lake)

    # The other mappings are built all the same.
    assert taken == {"gleif": "held", "mic_lei": "failed", "bic_lei": "begun",
                     "permid_lei": "begun"}
    assert any("MIC-to-LEI" in r.getMessage() for r in caplog.records)


def test_without_the_gleif_history_nothing_is_built(spark, data_lake):
    """GLEIF is read from fincommons.gleif and from nowhere else, so a lake
    whose history has not been built says so rather than building a table
    without names."""
    populated_without_gleif(data_lake)

    with pytest.raises(FileNotFoundError, match="fincommons.gleif"):
        em.update_silver_entitymasterdata_public(spark, data_lake)


# EIOPA's registers
# --------------------------------------------------------------------------

#: A register page of EIOPA as far as the export reads it: the form, its
#: hidden fields, and the "CSV" and "Excel" links that post it back.
EIOPA_PAGE = """
<form method="post" action="./register-of-iorps?TermStoreId=a&amp;TermId=b" id="aspnetForm">
<input type="hidden" name="__VIEWSTATE" id="__VIEWSTATE" value="state&amp;more" />
<input type="hidden" name="__EVENTVALIDATION" id="__EVENTVALIDATION" value="valid" />
<input type="text" name="search" value="not sent" />
Export IORPs Data to
<a href="javascript:WebForm_DoPostBackWithOptions(new WebForm_PostBackOptions(&quot;ctl00$ctl34$g_1$lkbtnExport&quot;, &quot;&quot;, true))">CSV</a> |
<a href="javascript:WebForm_DoPostBackWithOptions(new WebForm_PostBackOptions(&quot;ctl00$ctl34$g_1$lkbtnExcelExport&quot;, &quot;&quot;, true))">Excel</a>
</form>
"""

#: A register as EIOPA's CSV export writes it: quoted, separated by
#: semicolons, every line ending in a separator.
REGISTER = ('"Official name of the entity";"LEI";"Registration Start Date";'
            '"Registration End Date";\r\n'
            '"Österreichische Pensionskasse";"31570010000000066734";'
            '"14/11/2013 00:00:00";"";\r\n'
            '"Fund B";"";"1990-12-10T00:00:00Z";"20/12/2023 00:00:00";\r\n'
            ).encode("utf-8")


class FakePage(FakeResponse):
    """An answer read whole: a page as ``text``, a workbook as ``content``."""

    def __init__(self, payload, status=200):
        if isinstance(payload, str):
            payload = payload.encode()
        super().__init__(payload, status)
        self.text = payload.decode("utf-8", "replace")
        self.content = payload
        self.cookies = {"ApplicationGatewayAffinity": "backend-1"}


def serve_register(monkeypatch, page=EIOPA_PAGE, answer=None):
    """EIOPA's register: the page for a GET, the workbook for the form."""
    calls = []

    def get(url, **options):
        calls.append(("GET", url, options))
        return FakePage(page)

    def post(url, **options):
        calls.append(("POST", url, options))
        return answer or FakePage(REGISTER)

    monkeypatch.setattr("fincommons.entitymasterdata.landing.requests.get", get)
    monkeypatch.setattr("fincommons.entitymasterdata.landing.requests.post", post)
    # An export turned away is waited for; the tests do not wait.
    monkeypatch.setattr("fincommons.entitymasterdata.landing.time.sleep",
                        lambda seconds: None)
    return calls


def test_the_export_form_is_read_off_the_page():
    url = "https://register.eiopa.europa.eu/registers/register-of-iorps"

    action, fields = em.export_form(EIOPA_PAGE, url)

    assert action == url + "?TermStoreId=a&TermId=b"
    assert fields == {
        "__VIEWSTATE": "state&more",
        "__EVENTVALIDATION": "valid",
        "__EVENTTARGET": "ctl00$ctl34$g_1$lkbtnExport",
        "__EVENTARGUMENT": "",
    }


def test_a_page_without_the_export_is_refused():
    with pytest.raises(ValueError, match="no form with the export"):
        em.export_form("<html>Service unavailable</html>", em.EIOPA_IORP_URL)


@pytest.mark.parametrize("download, folder", [
    ("download_eiopa_iorp", "path_landing_eiopa_iorp"),
    ("download_eiopa_insurance_undertaking",
     "path_landing_eiopa_insurance_undertaking"),
])
def test_a_register_of_eiopa_is_downloaded_under_the_day(
        monkeypatch, data_lake, download, folder):
    import datetime
    calls = serve_register(monkeypatch)

    getattr(em, download)(data_lake, today=datetime.date(2026, 10, 28))

    landing = getattr(em, folder)(data_lake)
    assert os.listdir(landing) == ["20261028.csv"]
    with open(os.path.join(landing, "20261028.csv"), "rb") as handle:
        assert handle.read() == REGISTER
    (_, _, get), (method, _, post) = calls
    assert method == "POST"
    # The CSV export: the workbook stores an LEI of digits as a number.
    assert post["data"]["__EVENTTARGET"].endswith("$lkbtnExport")
    # The export goes to the server that issued the form's view state.
    assert post["cookies"] == {"ApplicationGatewayAffinity": "backend-1"}
    assert get["timeout"] and post["timeout"]
    assert get["headers"]["User-Agent"]


def registered(members):
    """An export of the register from pairs of a home country and an LEI."""
    return ('"Home Country";"LEI";\r\n' + "".join(
        f'"{country}";"{lei}";\r\n' for country, lei in members)).encode()


@pytest.mark.parametrize("missing, refused", [
    (lambda country, i: country == "BE", "everything from BE"),
    (lambda country, i: country == "DE" and i % 10 == 0, "lacks 20 of the 210"),
    (lambda country, i: country == "DE" and i < 3, None),
    (lambda country, i: country == "US", None),
])
def test_an_export_lacking_much_of_the_register_held_is_refused(
        monkeypatch, data_lake, missing, refused):
    """EIOPA served an export without Belgium and Romania for six days in
    December 2026, and 461 insurers lost their sector to it."""
    members = [("DE", i) for i in range(200)] + [("BE", i) for i in range(6)] \
        + [("US", i) for i in range(4)]
    lei = lambda country, i: f"{country}{i:018d}"
    folder = em.path_bronze_eiopa_insurance_undertaking(data_lake)
    pandas.DataFrame({"Home Country": [c for c, _ in members],
                      "LEI": [lei(c, i) for c, i in members]}).to_parquet(
        os.path.join(folder, "20261211.parquet"))
    serve_register(monkeypatch, answer=FakePage(registered(
        [(c, lei(c, i)) for c, i in members if not missing(c, i)])))
    landing = em.path_landing_eiopa_insurance_undertaking(data_lake)

    if refused is None:
        em.download_eiopa_insurance_undertaking(data_lake)
        assert len(os.listdir(landing)) == 1
    else:
        with pytest.raises(ValueError, match=refused):
            em.download_eiopa_insurance_undertaking(data_lake)
        assert os.listdir(landing) == []


def test_an_export_that_is_not_the_register_is_not_stored(monkeypatch, data_lake):
    """A form the server no longer accepts is answered with the page again."""
    serve_register(monkeypatch, answer=FakePage(EIOPA_PAGE))

    with pytest.raises(ValueError, match="did not answer the export with the register"):
        em.download_eiopa_iorp(data_lake)

    assert os.listdir(em.path_landing_eiopa_iorp(data_lake)) == []


def serve_pages(monkeypatch, answers):
    """The ECB: each address answered from ``answers``, a 404 otherwise."""
    calls = []

    def get(url, **options):
        calls.append(url)
        body = answers.get(url.split("?")[0])
        return FakePage(body) if body is not None else FakePage(b"", status=404)

    monkeypatch.setattr("fincommons.entitymasterdata.landing.requests.get", get)
    return calls


def lists_archive(names):
    """An archive of the lists of investment funds, packed as the ECB packs it."""
    buffer = io.BytesIO()
    with zipfile.ZipFile(buffer, "w") as archive:
        for name in names:
            archive.writestr(f"ecb.ifd_overview_2026.en/IF_overview_2026/{name}",
                             b"workbook " + name.encode())
        archive.writestr("ecb.ifd_overview_2026.en/IF_overview_2026/Read.me.rtf", b"x")
        archive.writestr("ecb.ifd_overview_2026.en/IF_overview_2026/~$ead.me.rtf", b"x")
    return buffer.getvalue()


ECB = "https://www.ecb.europa.eu"
LISTS_PAGE = """
<a href="/stats/pdf/money/ecb.ifd_overview_2026.en.zip?b3d2">IFs Overview 2026</a>
<a href="/stats/pdf/money/ecb.ifd_overview_2025.en.zip?c255">IFs Overview 2025</a>
<a href="/stats/pdf/money/ecb.ifd_overview_2019-2024.en.zip?6c81">IFs Overview 2019-2024</a>
<a href="/stats/pdf/money/fvc/ecb.fvcd_overview_2026.en.zip">FVCs Overview 2026</a>
"""


def test_the_lists_of_investment_funds_the_bronze_layer_lacks_are_unpacked(
        monkeypatch, data_lake):
    archive = lists_archive(["IF_2026_01.xlsx", "IF_2026_02.xlsx", "IF_2025_Q4.xlsx"])
    calls = serve_pages(monkeypatch, {
        em.ECB_LISTS_URL: LISTS_PAGE,
        ECB + "/stats/pdf/money/ecb.ifd_overview_2026.en.zip": archive,
    })
    bronze = em.path_bronze_ecb_investment_fund(data_lake)
    os.makedirs(bronze, exist_ok=True)
    open(os.path.join(bronze, "2026-01-31.parquet"), "wb").close()

    stored = em.download_ecb_investment_fund(data_lake)

    # The archive of the latest single year, not the one of several years.
    assert calls[1] == ECB + "/stats/pdf/money/ecb.ifd_overview_2026.en.zip"
    assert stored == ["IF_2025_Q4.xlsx", "IF_2026_02.xlsx"]
    landing = em.path_landing_ecb_investment_fund(data_lake)
    assert sorted(os.listdir(landing)) == ["IF_2025_Q4.xlsx", "IF_2026_02.xlsx"]
    with open(os.path.join(landing, "IF_2026_02.xlsx"), "rb") as handle:
        assert handle.read() == b"workbook IF_2026_02.xlsx"


@pytest.mark.parametrize("name, prefix, end", [
    ("FVC_2026_Q3.xlsx", "FVC", "2026-09-30"),
    ("FVC_2024_Q1.xlsx", "FVC", "2024-03-31"),
    ("PSRIs_2021.xlsx", "PSRIs", "2021-12-31"),
    ("PSRIs_2026_H1.xlsx", "PSRIs", "2026-06-30"),
    ("PSRIs_2025_H2.xlsx", "PSRIs", "2025-12-31"),
])
def test_a_list_of_fvcs_or_psris_is_dated_at_the_end_of_its_period(name, prefix, end):
    from fincommons.entitymasterdata import bronze
    assert bronze.end_of_period(name, prefix) == end


def test_a_list_named_otherwise_is_refused():
    from fincommons.entitymasterdata import bronze
    with pytest.raises(ValueError, match="does not spell out the period"):
        bronze.end_of_period("FVC list Q3.xlsx", "FVC")


def test_the_lists_of_psris_are_unpacked_and_imported_as_text(monkeypatch, data_lake):
    from fincommons.entitymasterdata import bronze
    lists = {}
    for name, postal in [("PSRIs_2021.xlsx", 1070), ("PSRIs_2026_H1.xlsx", "1012 AB")]:
        buffer = io.BytesIO()
        pandas.DataFrame({"ID": ["BE0205764318"], "LEI": ["549300DYPOFMXOR7XM56"],
                          "Postal Code": [postal]}).to_excel(buffer, index=False)
        lists[name] = buffer.getvalue()
    archive = io.BytesIO()
    with zipfile.ZipFile(archive, "w") as handle:
        for name, content in lists.items():
            handle.writestr(f"ecb.psrid_overview.en/{name}", content)
        handle.writestr("ecb.psrid_overview.en/Read.me.rtf", b"x")
    page = '<a href="/stats/pdf/money/psri/ecb.psrid_overview.en.zip?2125">PSRIs</a>'
    serve_pages(monkeypatch, {
        em.ECB_LISTS_URL: page,
        ECB + "/stats/pdf/money/psri/ecb.psrid_overview.en.zip": archive.getvalue(),
    })

    assert em.download_ecb_psri(data_lake) == ["PSRIs_2021.xlsx", "PSRIs_2026_H1.xlsx"]
    assert bronze.update_bronze_ecb_psri(data_lake) == 2

    folder = em.path_bronze_ecb_psri(data_lake)
    assert sorted(os.listdir(folder)) == ["2021-12-31.parquet", "2026-06-30.parquet"]
    frame = pandas.read_parquet(os.path.join(folder, "2021-12-31.parquet"))
    assert frame["Postal Code"].tolist() == ["1070"]
    assert frame["REFDT"].tolist() == ["2021-12-31"]
    # Held in the Bronze layer, the lists are not unpacked again.
    assert em.download_ecb_psri(data_lake) == []


def test_a_page_without_an_archive_of_investment_funds_is_refused(
        monkeypatch, data_lake):
    serve_pages(monkeypatch, {em.ECB_LISTS_URL: "<html>moved</html>"})

    with pytest.raises(ValueError, match="links no archive"):
        em.download_ecb_investment_fund(data_lake)


MFI_PAGE = """
<a href="/stats/money/mfi/general/html/dla/mfi_MID/mfi_csv_261027.csv.gz">gz</a>
<a href="/stats/money/mfi/general/html/dla/mfi_MID/mfi_csv_261027.csv">csv</a>
<a href="/stats/money/mfi/general/html/dla/mfi_MID/mfi_csv_update_261027.csv">update</a>
"""
MFI_URL = ECB + "/stats/money/mfi/general/html/dla/mfi_MID/mfi_csv_261027.csv"
MFI_LIST = ("RIAD_CODE\tLEI\tPOSTAL\tCATEGORY\r\n"
            "DE05833\t391200DPSK6G0VJNFN83\t00187\tCredit Institution\r\n"
            "DE05843\t\t1012 AB\tCredit Institution\r\n").encode("utf-16")


def test_the_list_of_mfis_of_the_day_is_downloaded_and_read_as_text(
        monkeypatch, data_lake):
    from fincommons.entitymasterdata import bronze
    serve_pages(monkeypatch, {em.ECB_MFI_URL: MFI_PAGE, MFI_URL: MFI_LIST})

    assert em.download_ecb_mfi(data_lake) == "20261027.csv"

    landing = em.path_landing_ecb_mfi(data_lake)
    assert os.listdir(landing) == ["20261027.csv"]
    assert bronze.update_bronze_ecb_mfi(data_lake) == 1
    frame = pandas.read_parquet(os.path.join(em.path_bronze_ecb_mfi(data_lake),
                                             "20261027.parquet"))
    assert list(frame["POSTAL"]) == ["00187", "1012 AB"]
    assert frame["LEI"].isna().tolist() == [False, True]
    assert set(frame["REFDT"]) == {"2026-10-27"}


def test_the_list_of_mfis_the_bronze_layer_holds_is_not_downloaded_again(
        monkeypatch, data_lake):
    calls = serve_pages(monkeypatch, {em.ECB_MFI_URL: MFI_PAGE, MFI_URL: MFI_LIST})
    bronze = em.path_bronze_ecb_mfi(data_lake)
    os.makedirs(bronze, exist_ok=True)
    open(os.path.join(bronze, "20261027.parquet"), "wb").close()

    assert em.download_ecb_mfi(data_lake) is None
    assert calls == [em.ECB_MFI_URL]


def test_an_answer_that_is_not_the_list_of_mfis_is_not_stored(monkeypatch, data_lake):
    serve_pages(monkeypatch, {em.ECB_MFI_URL: MFI_PAGE,
                              MFI_URL: b"<html>Service unavailable</html>"})

    with pytest.raises(ValueError, match="did not answer with the list of MFIs"):
        em.download_ecb_mfi(data_lake)

    assert os.listdir(em.path_landing_ecb_mfi(data_lake)) == []


def test_an_export_turned_away_is_asked_for_again_from_a_fresh_page(
        monkeypatch, data_lake):
    """EIOPA's gateway answered the first live download with 403 and served
    the same export a moment later."""
    from fincommons.entitymasterdata import landing
    answers = [FakePage("<html>403</html>", status=403), FakePage(REGISTER)]
    calls = serve_register(monkeypatch)
    waits = []
    monkeypatch.setattr(landing.time, "sleep", waits.append)
    post = landing.requests.post

    def turned_away_once(url, **options):
        post(url, **options)
        return answers.pop(0)

    monkeypatch.setattr("fincommons.entitymasterdata.landing.requests.post",
                        turned_away_once)

    em.download_eiopa_iorp(data_lake)

    assert [method for method, _, _ in calls] == ["GET", "POST", "GET", "POST"]
    assert waits == [landing.EIOPA_WAIT]
    assert len(os.listdir(em.path_landing_eiopa_iorp(data_lake))) == 1


def test_the_csv_export_is_imported_as_text_with_its_dates_read(data_lake):
    from fincommons.entitymasterdata import bronze
    landing = em.path_landing_eiopa_iorp(data_lake)
    with open(os.path.join(landing, "20261028.csv"), "wb") as handle:
        handle.write(REGISTER)
    raw = bronze.read_eiopa_register(os.path.join(landing, "20261028.csv"),
                                     "EIOPA_IORP")

    # The LEI of digits is kept as it is, the empty column at the end dropped,
    # and both spellings of a date read.
    assert list(raw.columns) == ["Official name of the entity", "LEI",
                                 "Registration Start Date", "Registration End Date"]
    assert raw["LEI"].tolist()[0] == "31570010000000066734"
    assert raw["Registration Start Date"].tolist() == ["2013-11-14", "1990-12-10"]
    assert raw["Registration End Date"].isna().tolist() == [True, False]
    assert raw["Official name of the entity"][0] == "Österreichische Pensionskasse"


def test_a_workbook_with_mixed_cells_is_imported_as_text(data_lake, tmp_path):
    """EIOPA's workbook holds a commercial name that is a date and street
    numbers that are numbers; pyarrow refuses a column mixing them."""
    import datetime
    from fincommons.entitymasterdata import bronze
    path = str(tmp_path / "20261028.xlsx")
    pandas.DataFrame({
        "Local/Commercial name": ["Name AG", datetime.datetime(2024, 9, 30)],
        "Street Number": [1, "12a"],
        "LEI": ["529900T8BM49AURSDO55", None],
        "Registration start date": [datetime.datetime(2013, 11, 14), "29/04/2004"],
        "Registration end date": [None, None],
        "Operation Start Date": [None, None],
        "Operation End Date": [None, None],
    }).to_excel(path, index=False)

    raw = bronze.read_eiopa_register(path, "EIOPA_IC")

    assert all(str(t) == "string" for t in raw.dtypes)
    assert raw["Street Number"].tolist() == ["1", "12a"]
    assert raw["Registration start date"].tolist() == ["2013-11-14", "2004-04-29"]
    bronze.write_parquet(raw, str(tmp_path / "out.parquet"))


def test_a_date_that_is_not_one_is_refused():
    from fincommons.entitymasterdata import bronze
    with pytest.raises(ValueError, match="not dates"):
        bronze.eiopa_dates(pandas.Series(["14/11/2013 00:00:00", "soon"]))


def test_an_error_answer_to_the_export_is_not_stored(monkeypatch, data_lake):
    serve_register(monkeypatch, answer=FakePage("<html>500</html>", status=500))

    with pytest.raises(requests.HTTPError):
        em.download_eiopa_insurance_undertaking(data_lake)

    assert os.listdir(em.path_landing_eiopa_insurance_undertaking(data_lake)) == []


# The Bronze layer
# --------------------------------------------------------------------------


def test_a_file_that_cannot_be_read_stays_in_the_landing_zone(data_lake):
    """The run stops with the file still in place. Reporting the error and
    carrying on would leave a gap in the Bronze layer that nothing points at."""
    path = os.path.join(em.path_landing_esma_ccp(data_lake), "20261001.csv")
    pandas.DataFrame({"SOMETHING": ["else"]}).to_csv(path, index=False)

    with pytest.raises(ValueError):
        em.update_bronze_esma_ccp(data_lake)

    assert os.path.isfile(path)


def test_a_value_pandas_would_take_for_missing_is_kept_as_written(data_lake):
    """'NA' is the country code of Namibia, and a name may well read 'NULL'.
    Only an empty field is the absence of a value."""
    write_ccp(data_lake, [("LEI1", "CCP", "NA"), ("LEI2", "CCP", "NULL")])

    em.update_bronze_esma_ccp(data_lake)

    written = pandas.read_parquet(
        os.path.join(em.path_bronze_esma_ccp(data_lake), "20261001.parquet")
    )
    assert list(written["SUBSECTOR"]) == ["NA", "NULL"]


def test_an_import_that_dies_while_writing_leaves_no_bronze_file(monkeypatch, data_lake):
    """A truncated file under the name of a reference date would be taken by
    the Silver layer as the most recent register."""
    landing = write_ccp(data_lake, [("LEI1", "CCP", "EUCCP")])

    def die(table, path):
        with open(path, "wb") as f:
            f.write(b"PAR1 truncated")
        raise OSError("disk full")

    monkeypatch.setattr("fincommons.entitymasterdata.bronze.pyarrow.parquet.write_table", die)

    with pytest.raises(OSError, match="disk full"):
        em.update_bronze_esma_ccp(data_lake)

    assert os.listdir(em.path_bronze_esma_ccp(data_lake)) == []
    assert os.path.isfile(landing)


def test_two_lists_of_funds_ending_on_the_same_day_are_refused(data_lake):
    """A monthly and a quarterly list that end on the same day would be stored
    under the same name, the second replacing the first without a word."""
    monthly = write_ecb_investment_fund(data_lake, ["LEI1"], file_name="IF_2026_03.xlsx")
    quarterly = write_ecb_investment_fund(data_lake, ["LEI2"], file_name="IF_2026_Q1.xlsx")

    with pytest.raises(ValueError, match="replace one another"):
        em.update_bronze_ecb_investment_fund(data_lake)

    assert os.listdir(em.path_bronze_ecb_investment_fund(data_lake)) == []
    assert os.path.isfile(monthly) and os.path.isfile(quarterly)


def test_files_of_another_kind_are_left_alone(data_lake):
    note = os.path.join(em.path_landing_esma_ccp(data_lake), "readme.txt")
    with open(note, "w") as f:
        f.write("where these files come from")

    em.update_bronze_esma_ccp(data_lake)

    assert os.path.isfile(note)
    assert os.listdir(em.path_bronze_esma_ccp(data_lake)) == []


def test_a_file_of_another_kind_is_named_in_a_warning(data_lake, caplog):
    """The registers are placed in the landing zone by hand, so a file of the
    wrong kind is as likely to be the register saved in the wrong format as it
    is to be a note. Leaving it alone is right; doing so in silence is not."""
    stray = os.path.join(em.path_landing_ecb_mfi(data_lake), "20260724.xls")
    with open(stray, "wb") as f:
        f.write(b"a workbook in the format the module does not read")

    with caplog.at_level(logging.WARNING, logger="fincommons"):
        em.update_bronze_ecb_mfi(data_lake)

    assert os.path.isfile(stray)
    assert any(
        r.ctx.get("files") == "20260724.xls"
        for r in caplog.records if r.levelno == logging.WARNING
    ), [getattr(r, "ctx", None) for r in caplog.records]


def test_a_workbook_the_module_reads_is_not_named_in_a_warning(data_lake, caplog):
    write_ecb_mfi(data_lake, [("LEI1", "Credit Institution")])

    with caplog.at_level(logging.WARNING, logger="fincommons"):
        em.update_bronze_ecb_mfi(data_lake)

    assert not [
        r for r in caplog.records
        if r.levelno == logging.WARNING and "files" in getattr(r, "ctx", {})
    ]


def test_the_list_of_ccps_leaves_the_landing_zone_when_it_is_imported(data_lake):
    write_ccp(data_lake, [("LEI1", "CCP", "EUCCP")])

    assert em.update_bronze_esma_ccp(data_lake) == 1
    assert os.listdir(em.path_landing_esma_ccp(data_lake)) == []
    assert os.listdir(em.path_bronze_esma_ccp(data_lake)) == ["20261001.parquet"]


def test_a_list_of_ccps_is_kept_for_every_day_it_was_downloaded(
        monkeypatch, data_lake):
    """ESMA publishes only the current list, so the lists kept are the only
    record of how it changed: a later list sits beside the earlier one."""
    serve_esma(monkeypatch)
    em.download_esma_ccp(data_lake, today=datetime.date(2026, 11, 19))
    em.update_bronze_esma_ccp(data_lake)
    em.download_esma_ccp(data_lake, today=datetime.date(2026, 11, 20))
    em.update_bronze_esma_ccp(data_lake)

    assert sorted(os.listdir(em.path_bronze_esma_ccp(data_lake))) == [
        "20261119.parquet", "20261120.parquet",
    ]
    bronze = pandas.read_parquet(
        os.path.join(em.path_bronze_esma_ccp(data_lake), "20261120.parquet")
    )
    assert set(bronze["REFDT"]) == {"2026-11-20"}
    assert list(bronze.columns) == ["LEI", "SECTOR", "SUBSECTOR", "REFDT"]


def written_on(path, day):
    stamp = datetime.datetime.combine(day, datetime.time(12)).timestamp()
    os.utime(path, (stamp, stamp))


def test_an_undated_list_of_ccps_is_dated_by_the_day_it_was_written(data_lake):
    """An earlier version stored the list as ccp_list, which sorts after every
    date and would be taken for the latest list."""
    landing = os.path.join(em.path_landing_esma_ccp(data_lake), "ccp_list.csv")
    pandas.DataFrame({"LEI": ["LEI1"], "SECTOR": ["CCP"], "SUBSECTOR": ["EUCCP"]}) \
        .to_csv(landing, index=False)
    written_on(landing, datetime.date(2026, 11, 2))
    bronze = os.path.join(em.path_bronze_esma_ccp(data_lake), "ccp_list.parquet")
    pandas.DataFrame({"LEI": ["LEI0"], "SECTOR": ["CCP"], "SUBSECTOR": ["EUCCP"]}) \
        .to_parquet(bronze)
    written_on(bronze, datetime.date(2026, 10, 15))

    assert em.update_bronze_esma_ccp(data_lake) == 1

    assert os.listdir(em.path_landing_esma_ccp(data_lake)) == []
    assert sorted(os.listdir(em.path_bronze_esma_ccp(data_lake))) == [
        "20261015.parquet", "20261102.parquet",
    ]


def test_an_undated_list_of_ccps_does_not_replace_a_dated_one(data_lake):
    write_ccp(data_lake, [("LEI1", "CCP", "EUCCP")], day="20261102")
    em.update_bronze_esma_ccp(data_lake)
    bronze = os.path.join(em.path_bronze_esma_ccp(data_lake), "ccp_list.parquet")
    pandas.DataFrame({"LEI": ["LEI0"], "SECTOR": ["CCP"], "SUBSECTOR": ["EUCCP"]}) \
        .to_parquet(bronze)
    written_on(bronze, datetime.date(2026, 11, 2))

    with pytest.raises(FileExistsError, match="ccp_list.parquet"):
        em.update_bronze_esma_ccp(data_lake)

    assert sorted(os.listdir(em.path_bronze_esma_ccp(data_lake))) == [
        "20261102.parquet", "ccp_list.parquet",
    ]


def test_a_quarterly_list_of_investment_funds_is_dated_at_the_end_of_the_quarter(data_lake):
    """The ECB publishes the list per month or per quarter. The quarter used to
    be looked for in the list the period sat in rather than in the period
    itself, which never found it and sent the file into the parser for
    months."""
    write_ecb_investment_fund(data_lake, ["LEI1"], file_name="IF_2026_Q1.xlsx")

    em.update_bronze_ecb_investment_fund(data_lake)

    assert os.listdir(em.path_bronze_ecb_investment_fund(data_lake)) == [
        "2026-03-31.parquet"
    ]


def test_a_monthly_list_of_investment_funds_is_dated_at_the_end_of_the_month(data_lake):
    write_ecb_investment_fund(data_lake, ["LEI1"], file_name="IF_2026_02.xlsx")

    em.update_bronze_ecb_investment_fund(data_lake)

    assert os.listdir(em.path_bronze_ecb_investment_fund(data_lake)) == [
        "2026-02-28.parquet"
    ]


def test_an_mfi_without_an_lei_keeps_a_missing_one(data_lake):
    """Reading the column as text turns a missing LEI into the string 'nan',
    which then travels into the joins of the Silver layer as though it were
    one."""
    write_ecb_mfi(data_lake, [(None, "Credit Institution")])

    em.update_bronze_ecb_mfi(data_lake)

    written = pandas.read_parquet(
        os.path.join(em.path_bronze_ecb_mfi(data_lake), "20260724.parquet")
    )
    assert written["LEI"].isna().all()


def test_an_mfi_postcode_is_kept_as_the_register_writes_it(data_lake):
    """Taking the postcodes for numbers dropped the leading zero of an Italian
    one and turned a Dutch one into a missing value."""
    write_ecb_mfi(
        data_lake,
        [("LEI1", "Credit Institution"), ("LEI2", "Credit Institution"),
         ("LEI3", "Credit Institution")],
        postal=["00187", "1012 AB", 1010],
    )

    em.update_bronze_ecb_mfi(data_lake)

    written = pandas.read_parquet(
        os.path.join(em.path_bronze_ecb_mfi(data_lake), "20260724.parquet")
    )
    assert written["POSTAL"].tolist() == ["00187", "1012 AB", "1010"]


def test_a_list_of_investment_funds_is_imported_as_text(data_lake):
    """A column mixing numbers and text, as a postcode does, is refused by
    pyarrow unless it is read as text, and an identifier read as a number
    loses what makes it one."""
    frame = pandas.DataFrame({"LEI": ["LEI1", "LEI2"], "Postal Code": [1010, "1012 AB"],
                              "ID": [12345, "AT0001"]})
    frame.to_excel(os.path.join(em.path_landing_ecb_investment_fund(data_lake),
                                "IF_2026_03.xlsx"), index=False)

    assert em.update_bronze_ecb_investment_fund(data_lake) == 1

    folder = em.path_bronze_ecb_investment_fund(data_lake)
    written = pandas.read_parquet(os.path.join(folder, os.listdir(folder)[0]))
    assert written["Postal Code"].tolist() == ["1010", "1012 AB"]
    assert written["ID"].tolist() == ["12345", "AT0001"]


def test_the_registers_are_imported_in_one_call(data_lake):
    write_ecb_investment_fund(data_lake, ["LEI1"])
    write_ecb_mfi(data_lake, [("LEI2", "Credit Institution")])
    write_eiopa(data_lake, ["LEI3"])
    write_iorp(data_lake, [])
    write_ccp(data_lake, [("LEI4", "CCP", "EUCCP")])

    em.update_from_landing_to_bronze(data_lake)

    for folder in [
        em.path_bronze_ecb_investment_fund(data_lake),
        em.path_bronze_ecb_mfi(data_lake),
        em.path_bronze_eiopa_insurance_undertaking(data_lake),
        em.path_bronze_esma_ccp(data_lake),
    ]:
        assert len(os.listdir(folder)) == 1


def test_the_import_carries_on_when_the_list_of_ccps_was_not_downloaded(data_lake):
    """The list is fetched over the network rather than placed by hand, so a
    landing zone without it means the download has not been run. The registers
    that are there are still imported."""
    write_ecb_investment_fund(data_lake, [])
    write_ecb_mfi(data_lake, [])
    write_eiopa(data_lake, [])
    write_iorp(data_lake, [])

    em.update_from_landing_to_bronze(data_lake)

    assert os.listdir(em.path_bronze_esma_ccp(data_lake)) == []
    assert len(os.listdir(em.path_bronze_ecb_mfi(data_lake))) == 1


def test_a_register_that_fails_to_import_does_not_keep_the_others_out(
        monkeypatch, data_lake):
    """EIOPA and ESMA cannot be downloaded again for a day gone by, so the
    registers after one that fails are imported all the same, and the run
    then says which failed."""
    from fincommons.entitymasterdata import bronze

    write_ecb_investment_fund(data_lake, ["LEI1"])
    write_ecb_mfi(data_lake, [("LEI2", "Credit Institution")])
    write_eiopa(data_lake, ["LEI3"])
    write_iorp(data_lake, [])
    write_ccp(data_lake, [("LEI4", "CCP", "EUCCP")])
    def broken(config_path):
        raise ValueError("a workbook that cannot be read")
    monkeypatch.setattr(bronze, "update_bronze_ecb_investment_fund", broken)

    with pytest.raises(RuntimeError, match="ECB_IF"):
        em.update_from_landing_to_bronze(data_lake)

    assert os.listdir(em.path_bronze_ecb_investment_fund(data_lake)) == []
    for folder in [
        em.path_bronze_ecb_mfi(data_lake),
        em.path_bronze_eiopa_insurance_undertaking(data_lake),
        em.path_bronze_esma_ccp(data_lake),
    ]:
        assert len(os.listdir(folder)) == 1


# The PRA and the FDIC
# --------------------------------------------------------------------------


def pra_csv(title, tables, quoted=True):
    """A PRA list as the Bank of England publishes it: notes, a title with its
    day, and tables of firms under headings of their own. ``tables`` is a list
    of (heading, LEI header, rows of (name, FRN, LEI))."""
    q = (lambda v: f'"{v}"') if quoted else (lambda v: v)
    lines = ['﻿"BANK OF ENGLAND (PRA)",,',
             '"This document provides a list of Authorised Firms.",,', ",,",
             f'"{title}",,', ",,"]
    for heading, lei_header, rows in tables:
        lines += [f'"{heading}",,', ",,", ",".join(q(c) for c in ("Firm Name", "FRN", lei_header))]
        lines += [",".join(q(c) for c in row) for row in rows]
        lines.append(",,")
    return "\n".join(lines) + "\n"


BANKS_DEC = pra_csv("List of PRA-regulated Banks as at  01 December 2026", [
    ("Banks incorporated in the UK authorised to accept deposits", "LEI",
     [("Alpha Bank Plc", "149025", "LEI1"), ("Beta Bank Limited", "1004742", "")]),
    ("Banks incorporated outside the UK authorised to accept deposits through a branch in the UK",
     "Head Office LEI", [("Gamma Bank AG", "204567", "LEI2")]),
])


def write_pra(config_path, kind, text, day="20261201"):
    folder = {"bank": em.path_landing_pra_bank,
              "building_society": em.path_landing_pra_building_society,
              "investment_firm": em.path_landing_pra_investment_firm}[kind](config_path)
    with open(os.path.join(folder, f"{day}.csv"), "w", encoding="utf-8") as handle:
        handle.write(text)


def write_fdic(config_path, rows, day="20261205"):
    frame = pandas.DataFrame(rows, columns=["CERT", "NAME", "LEI"])
    frame.to_csv(os.path.join(em.path_landing_fdic_institution(config_path), f"{day}.csv"),
                 index=False)


def test_a_pra_list_is_read_table_by_table_with_the_lei_of_a_branch_its_head_office(tmp_path):
    path = tmp_path / "20261201.csv"
    path.write_text(BANKS_DEC, encoding="utf-8")

    frame = em.read_pra_list(str(path))

    assert frame["Firm Name"].tolist() == ["Alpha Bank Plc", "Beta Bank Limited", "Gamma Bank AG"]
    assert frame["LEI"].tolist()[0] == "LEI1" and pandas.isna(frame["LEI"].tolist()[1])
    assert frame["LEI"].tolist()[2] == "LEI2"
    assert frame["Section"].tolist()[2].startswith("Banks incorporated outside the UK")
    assert frame["FRN"].tolist() == ["149025", "1004742", "204567"]


def test_an_older_pra_list_without_quotes_is_read_the_same(tmp_path):
    path = tmp_path / "20260201.csv"
    path.write_text(pra_csv("List of PRA-regulated Banks as at 01 February 2026", [
        ("Banks incorporated in the UK authorised to accept deposits", "LEI",
         [("Alpha Bank Plc", "149025", "LEI1")])], quoted=False), encoding="utf-8")

    assert em.read_pra_list(str(path))["LEI"].tolist() == ["LEI1"]


def test_the_day_a_pra_list_describes_is_read_off_its_title():
    assert em.pra_reference_date(BANKS_DEC) == datetime.date(2026, 12, 1)
    with pytest.raises(ValueError, match="as at"):
        em.pra_reference_date("Firm Name,FRN,LEI")


PRA_PAGE = (
    '<a href="/-/media/pra/2026/banks-list-2611.csv">Nov</a>'
    '<a href="/-/media/pra/2026/banks-list-2612.csv?la=en">Dec</a>'
    '<a href="/-/media/pra/2026/building-societies-list-2612.csv">BS</a>'
    '<a href="/-/media/pra/2025/list-of-designated-firms.csv">DIF</a>'
    '<a href="/-/media/pra/2026/insurers-list-2612.csv">Insurers</a>'
)


def serve_pra(monkeypatch, files):
    """The page of the PRA, and the lists it links: a URL's ending maps to its
    text, and a list that is not there is a 404."""
    fetched = []

    def get(url, **options):
        assert options["timeout"] and options["headers"]["User-Agent"]
        fetched.append(url)
        if url == em.PRA_LISTS_URL:
            return FakePage(PRA_PAGE)
        for ending, text in files.items():
            if url.endswith(ending):
                return FakePage(text)
        return FakePage("not found", status=404)

    monkeypatch.setattr("fincommons.entitymasterdata.landing.requests.get", get)
    return fetched


def test_the_pra_lists_not_yet_held_are_stored_under_their_day(monkeypatch, data_lake):
    nov = BANKS_DEC.replace("01 December 2026", "01 November 2026")
    bs = pra_csv("List of PRA-regulated Building Societies as at 01 December 2026", [
        ("Building Societies incorporated in the UK", "LEI", [("Delta BS", "206026", "LEI3")])])
    dif = pra_csv("List of PRA-regulated Designated Investment Firms as at 01 August 2026", [
        ("", "LEI", [("Epsilon International", "124431", "LEI4")])])
    fetched = serve_pra(monkeypatch, {"banks-list-2611.csv": nov,
                                      "banks-list-2612.csv": BANKS_DEC,
                                      "list-of-designated-firms.csv": dif})
    # November is held already; the list of building societies is linked but
    # not served.
    os.makedirs(em.path_bronze_pra_bank(data_lake), exist_ok=True)
    open(os.path.join(em.path_bronze_pra_bank(data_lake), "2026-11-01.parquet"), "w").close()

    stored = em.download_pra(data_lake)

    assert sorted(os.path.relpath(p, em.path_landing_pra(data_lake)) for p in stored) == [
        os.path.join("bank", "20261201.csv"),
        os.path.join("investment_firm", "20260801.csv")]
    assert not any(url.endswith("banks-list-2611.csv") for url in fetched)
    assert not any("insurers" in url for url in fetched)

    em.update_from_landing_to_bronze(data_lake)
    assert em.download_pra(data_lake) == []


class FakeApi(FakePage):
    def __init__(self, body):
        super().__init__(json.dumps(body))
        self.body = body

    def json(self):
        return self.body


def serve_fdic(monkeypatch, institutions, total=None, page=2):
    calls = []

    def get(url, **options):
        assert url == em.FDIC_INSTITUTIONS_URL and options["params"]["filters"] == "ACTIVE:1"
        calls.append(options["params"]["offset"])
        start = options["params"]["offset"]
        rows = institutions[start:start + page]
        return FakeApi({"meta": {"total": len(institutions) if total is None else total},
                        "data": [{"data": r} for r in rows]})

    monkeypatch.setattr("fincommons.entitymasterdata.landing.requests.get", get)
    monkeypatch.setattr(em.landing, "FDIC_PAGE", page)
    return calls


def test_the_fdic_institutions_are_downloaded_page_by_page_under_the_day(
        monkeypatch, data_lake):
    monkeypatch.setattr(em.landing, "FDIC_MINIMUM", 3)
    institutions = [{"CERT": 1, "NAME": "One Bank", "LEI": "LEI1", "FED_RSSD": "11"},
                    {"CERT": 2, "NAME": "Two Bank", "LEI": "", "FED_RSSD": "22"},
                    {"CERT": 3, "NAME": "Three Bank", "LEI": None, "FED_RSSD": "33"}]
    calls = serve_fdic(monkeypatch, institutions)

    path = em.download_fdic(data_lake, today=datetime.date(2026, 12, 5))

    assert calls == [0, 2]
    assert os.path.basename(path) == "20261205.csv"
    frame = em.read_fdic_list(path)
    assert frame["CERT"].tolist() == ["1", "2", "3"]
    assert frame["LEI"].tolist()[0] == "LEI1" and frame["LEI"].isna().tolist()[1:] == [True, True]


def test_an_fdic_answer_with_too_few_institutions_stores_nothing(monkeypatch, data_lake):
    serve_fdic(monkeypatch, [{"CERT": 1, "NAME": "One Bank", "LEI": "LEI1"}])

    with pytest.raises(ValueError, match="fewer than"):
        em.download_fdic(data_lake, today=datetime.date(2026, 12, 5))
    assert os.listdir(em.path_landing_fdic_institution(data_lake)) == []


def test_a_pra_list_that_is_not_one_does_not_keep_the_others_out(monkeypatch, data_lake):
    """The page has linked months it does not serve, and a server can answer
    such a link with a page of its own and a success status."""
    serve_pra(monkeypatch, {"banks-list-2611.csv": "<html>Page not found</html>",
                            "banks-list-2612.csv": BANKS_DEC})

    with pytest.raises(ValueError, match="banks-list-2611.csv"):
        em.download_pra(data_lake)

    assert os.listdir(em.path_landing_pra_bank(data_lake)) == ["20261201.csv"]


def test_an_mfi_of_another_category_keeps_it_over_a_pra_or_fdic_bank(spark, data_lake):
    """The ECB's description of an institution of the Union wins over that
    of the list of its UK branch."""
    write_gleif_level_1(spark, data_lake, ["LEI1"], ["Alpha"], ["DE"])
    write_gleif_level_2(spark, data_lake, [])
    write_ecb_mfi(data_lake, [("LEI1", "Money Market Fund")])
    write_pra(data_lake, "bank", BANKS_DEC)
    write_fdic(data_lake, [("1", "Alpha Bank", "LEI1")])
    em.update_from_landing_to_bronze(data_lake)

    em.update_silver_entitymasterdata_public(spark, data_lake)

    row = entity(public(spark, data_lake), "LEI1")
    assert row.sector == "MMF" and pandas.isna(row.subsector)


def test_a_lake_set_up_before_the_pra_and_the_fdic_gets_their_folders(data_lake):
    """The folders of a register added since the lake was set up are created
    by the import, which would otherwise fail on every one of them."""
    import shutil

    for path in (em.path_landing_pra, em.path_landing_fdic,
                 em.path_bronze_pra, em.path_bronze_fdic):
        shutil.rmtree(path(data_lake))

    em.update_from_landing_to_bronze(data_lake)

    assert os.path.isdir(em.path_landing_pra_bank(data_lake))
    assert os.path.isdir(em.path_bronze_fdic_institution(data_lake))


def test_the_fdic_describes_an_institution_the_pra_lists_as_well(spark, data_lake):
    """The PRA's lists carry firms of other jurisdictions, so an institution
    the FDIC insures can stand on one of them; the FDIC, its home, describes
    it, even where the PRA's list says another sector."""
    write_gleif_level_1(spark, data_lake, ["LEI2"], ["Gamma"], ["US"])
    write_gleif_level_2(spark, data_lake, [])
    write_pra(data_lake, "investment_firm", pra_csv(
        "List of PRA-regulated Designated Investment Firms as at 01 August 2026", [
            ("", "LEI", [("Gamma Securities", "124431", "LEI2")])]), day="20260801")
    write_fdic(data_lake, [("1", "Gamma Bank", "LEI2")])
    em.update_from_landing_to_bronze(data_lake)

    em.update_silver_entitymasterdata_public(spark, data_lake)

    row = entity(public(spark, data_lake), "LEI2")
    assert row.sector == "CDTI" and pandas.isna(row.subsector)


def test_a_pra_list_with_a_firm_lacking_frn_and_lei_keeps_the_rows_after_it(tmp_path):
    """A firm row with only its name filled is not a heading."""
    path = tmp_path / "list.csv"
    path.write_text(pra_csv("List of PRA-regulated Banks as at 01 December 2026", [
        ("Banks incorporated in the UK authorised to accept deposits", "LEI",
         [("Alpha Bank Plc", "", ""), ("Aleph Bank Plc", "", ""),
          ("Beta Bank Limited", "1004742", "LEI2"), ("Bet Bank Plc", "", "")]),
        ("Banks incorporated outside the UK", "Head Office LEI",
         [("Gamma Bank AG", "204567", "LEI3")])]),
        encoding="utf-8")

    table = em.read_pra_list(str(path))

    assert list(table["Firm Name"]) == [
        "Alpha Bank Plc", "Aleph Bank Plc", "Beta Bank Limited", "Bet Bank Plc", "Gamma Bank AG"]
    assert table["Section"].iloc[-1] == "Banks incorporated outside the UK"


def test_the_banks_of_the_pra_and_the_fdic_are_credit_institutions(spark, data_lake):
    """A UK bank and a US bank are credit institutions with no subsector, as a
    bank on the ECB's list is, a designated investment firm an investment firm,
    and the head office of a branch in the UK that the ECB lists as an MFI
    keeps the ECB's description, which is the same."""
    write_gleif_level_1(spark, data_lake, ["LEI1", "LEI2", "LEI3", "LEI4", "LEI5", "LEI6"],
                        ["Alpha", "Gamma", "Delta", "Epsilon", "Zeta", "Eta"],
                        ["GB", "DE", "GB", "GB", "US", "US"])
    write_gleif_level_2(spark, data_lake, [])
    write_ecb_mfi(data_lake, [("LEI2", "Credit Institution")])
    write_pra(data_lake, "bank", BANKS_DEC)
    write_pra(data_lake, "building_society", pra_csv(
        "List of PRA-regulated Building Societies as at 01 December 2026", [
            ("Building Societies incorporated in the UK", "LEI", [("Delta BS", "206026", "LEI3")])]))
    write_pra(data_lake, "investment_firm", pra_csv(
        "List of PRA-regulated Designated Investment Firms as at 01 August 2026", [
            ("", "LEI", [("Epsilon International", "124431", "LEI4")])]), day="20260801")
    write_fdic(data_lake, [("1", "Zeta Bank", "LEI5"), ("2", "Theta Bank", "")])
    em.update_from_landing_to_bronze(data_lake)

    em.update_silver_entitymasterdata_public(spark, data_lake)

    table = em.history.current_records(em.connect_to_entitymasterdata(spark, data_lake, "public"))
    assert {row.lei: (row.sector, row.subsector) for row in table.collect()} == {
        "LEI1": ("CDTI", None), "LEI2": ("CDTI", None), "LEI3": ("CDTI", None),
        "LEI4": ("IFRM", None), "LEI5": ("CDTI", None), "LEI6": (None, None),
    }


# The public entity master data
# --------------------------------------------------------------------------


def test_without_any_register_the_table_is_built_from_gleif_alone(spark, data_lake, caplog):
    """Every register but GLEIF is optional: one never imported -- because its
    site refuses the download from where the pipeline runs, say -- is left
    out with a warning, rather than stopping the build."""
    write_gleif_level_1(spark, data_lake, ["LEI1"], ["One"], ["AT"])
    write_gleif_level_2(spark, data_lake, [])

    with caplog.at_level("WARNING"):
        em.update_silver_entitymasterdata_public(spark, data_lake)
    frame = public(spark, data_lake)

    assert entity(frame, "LEI1")["name"] == "One"
    assert pandas.isna(entity(frame, "LEI1").sector)
    missing = [r for r in caplog.records if "never been imported" in r.getMessage()]
    assert sorted(r.ctx["register"] for r in missing) == sorted(em.SNAPSHOT_REGISTERS)


def test_a_register_never_imported_is_left_out_and_named(spark, data_lake, caplog):
    """The list of CCPs missing, as where ESMA's site cannot be reached; the
    other registers are read as before."""
    populated(spark, data_lake, leis=["LEI1"], ccp=False)

    with caplog.at_level("WARNING"):
        em.update_silver_entitymasterdata_public(spark, data_lake)

    assert entity(public(spark, data_lake), "LEI1")["name"] == "Entity LEI1"
    # The registers beyond the Union are not among those populated() writes.
    beyond = {"pra_bank", "pra_building_society", "pra_investment_firm", "fdic"}
    missing = [r for r in caplog.records if "never been imported" in r.getMessage()
               and r.ctx["register"] not in beyond]
    assert [r.ctx["register"] for r in missing] == ["ccp"]
    assert "ESMA" in missing[0].ctx["source"]


def test_the_registers_as_of_a_day_leave_out_one_never_imported(spark, data_lake):
    populated(spark, data_lake, leis=["LEI1"], ccp=False)

    combined, used = em.entities_as_of(spark, data_lake, datetime.date.today())

    assert used["ccp"] is None
    assert combined.filter("lei = 'LEI1'").count() == 1


def test_gleif_supplies_the_name_and_the_country(spark, data_lake):
    populated(spark, data_lake, leis=["LEI1"])

    em.update_silver_entitymasterdata_public(spark, data_lake)
    frame = public(spark, data_lake)

    assert entity(frame, "LEI1")["name"] == "Entity LEI1"
    assert entity(frame, "LEI1").country == "AT"


def test_an_entity_no_register_covers_has_no_sector(spark, data_lake):
    populated(spark, data_lake, leis=["LEI1"])

    em.update_silver_entitymasterdata_public(spark, data_lake)
    frame = public(spark, data_lake)

    assert pandas.isna(entity(frame, "LEI1").sector)


def test_each_register_contributes_its_sector(spark, data_lake):
    write_gleif_level_1(
        spark, data_lake,
        ["LEI1", "LEI2", "LEI3", "LEI4", "LEI5"],
        ["One", "Two", "Three", "Four", "Five"],
        ["AT"] * 5,
    )
    write_gleif_level_2(spark, data_lake, [])
    write_ccp(data_lake, [("LEI1", "CCP", "EUCCP")])
    write_eiopa(data_lake, ["LEI2"])
    write_iorp(data_lake, ["LEI5"])
    write_ecb_mfi(data_lake, [("LEI3", "Credit Institution")])
    write_ecb_investment_fund(data_lake, ["LEI4"])
    em.update_from_landing_to_bronze(data_lake)

    em.update_silver_entitymasterdata_public(spark, data_lake)
    frame = public(spark, data_lake)

    assert entity(frame, "LEI1").sector == "CCP"
    assert entity(frame, "LEI2").sector == "INUN"
    assert entity(frame, "LEI3").sector == "CDTI"
    assert entity(frame, "LEI4").sector == "IF"
    assert entity(frame, "LEI5").sector == "ORPI"
    assert entity(frame, "LEI4").if_type == "ETF"
    assert entity(frame, "LEI4").if_ucits_compl == "UCITS"


def test_an_mfi_category_the_module_does_not_know_still_yields_a_sector(spark, data_lake):
    """The MFI register is converted through a spreadsheet program by hand, so
    a category can reach the Bronze layer spelled in a way the mapping does not
    cover. Leaving the sector empty would be the worse answer: the list of MFIs
    takes precedence over the list of investment funds, so the empty sector
    would win and take the fund description down with it."""
    write_gleif_level_1(spark, data_lake, ["LEI1"], ["One"], ["AT"])
    write_gleif_level_2(spark, data_lake, [])
    write_ccp(data_lake, [])
    write_eiopa(data_lake, [])
    write_iorp(data_lake, [])
    # The same category the register uses, relabelled in its second word.
    write_ecb_mfi(data_lake, [("LEI1", "Credit institution")])
    write_ecb_investment_fund(data_lake, [])
    em.update_from_landing_to_bronze(data_lake)

    em.update_silver_entitymasterdata_public(spark, data_lake)
    frame = public(spark, data_lake)

    assert entity(frame, "LEI1").sector == em.MFI_SECTOR_OTHER


def test_an_unknown_mfi_category_is_logged_with_the_spelling_it_carried(spark, data_lake, caplog):
    """The result stays valid but is coarser than the register would allow,
    which is what a warning naming the category is for."""
    write_gleif_level_1(spark, data_lake, ["LEI1"], ["One"], ["AT"])
    write_gleif_level_2(spark, data_lake, [])
    write_ccp(data_lake, [])
    write_eiopa(data_lake, [])
    write_iorp(data_lake, [])
    write_ecb_mfi(data_lake, [("LEI1", "Credit institution")])
    write_ecb_investment_fund(data_lake, [])
    em.update_from_landing_to_bronze(data_lake)

    with caplog.at_level(logging.WARNING, logger="fincommons"):
        em.update_silver_entitymasterdata_public(spark, data_lake)

    warnings = [r for r in caplog.records if r.levelno == logging.WARNING]
    assert any(
        r.ctx.get("categories") == "Credit institution" for r in warnings
    ), [getattr(r, "ctx", None) for r in warnings]


def test_a_known_mfi_category_is_not_logged_as_unknown(spark, data_lake, caplog):
    populated(spark, data_lake, leis=["LEI1"])
    write_ecb_mfi(data_lake, [("LEI1", "Credit Institution")])
    em.update_from_landing_to_bronze(data_lake)

    with caplog.at_level(logging.WARNING, logger="fincommons"):
        em.update_silver_entitymasterdata_public(spark, data_lake)

    assert not [
        r for r in caplog.records
        if r.levelno == logging.WARNING and "categories" in getattr(r, "ctx", {})
    ]


def test_an_institution_on_the_mfi_register_is_never_read_as_uncovered(spark, data_lake):
    """The distinction the fallback preserves. An empty sector is what an entity
    no register covers carries, so an unknown category must not leave it on an
    institution that is on the register: that would make it indistinguishable
    from one that is on none of them -- including from the entity on the fund
    register next to it, which the precedence of the registers would then have
    nothing to yield to."""
    write_gleif_level_1(spark, data_lake, ["LEI1", "LEI2"], ["One", "Two"], ["AT", "AT"])
    write_gleif_level_2(spark, data_lake, [])
    write_ccp(data_lake, [])
    write_eiopa(data_lake, [])
    write_iorp(data_lake, [])
    write_ecb_mfi(data_lake, [("LEI1", "Money market fund")])
    write_ecb_investment_fund(data_lake, [])
    em.update_from_landing_to_bronze(data_lake)

    em.update_silver_entitymasterdata_public(spark, data_lake)
    frame = public(spark, data_lake)

    assert entity(frame, "LEI1").sector == em.MFI_SECTOR_OTHER
    assert pandas.isna(entity(frame, "LEI2").sector)


@pytest.mark.parametrize(
    "order",
    [
        [("LEI1", "CCP", "T2CCP"), ("LEI1", "CCP", "EUCCP")],
        [("LEI1", "CCP", "EUCCP"), ("LEI1", "CCP", "T2CCP")],
    ],
    ids=["the-later-one-first", "the-earlier-one-first"],
)
def test_a_register_carrying_an_lei_twice_answers_the_same_way_either_way(spark, data_lake, order):
    """A central counterparty authorised under more than one heading stands in
    the list of CCPs once per heading. The rank settles which register
    describes an entity and nothing about which of a register's own rows is
    taken, so the order has to run on past it.

    The two cases are the same rows in the two orders the file can hold them
    in. Asserting one pick would pass just as well against an order that
    stopped at the sector, since Spark reads a small test file in one
    partition; what makes the test bite is that both orders have to agree."""
    write_gleif_level_1(spark, data_lake, ["LEI1"], ["One"], ["AT"])
    write_gleif_level_2(spark, data_lake, [])
    write_ccp(data_lake, order)
    write_eiopa(data_lake, [])
    write_iorp(data_lake, [])
    write_ecb_mfi(data_lake, [])
    write_ecb_investment_fund(data_lake, [])
    em.update_from_landing_to_bronze(data_lake)

    em.update_silver_entitymasterdata_public(spark, data_lake)
    row = entity(public(spark, data_lake), "LEI1")

    assert row.sector == "CCP"
    assert row.subsector == "EUCCP"


def test_gleif_before_its_history_began_holds_what_stood_on_its_first_day(
        spark, data_lake):
    """An LEI issued, and a relationship begun, after the history was begun
    are not read into a day before it."""
    write_gleif_level_1(spark, data_lake, ["LEI1"], ["Alpha"], ["AT"])
    write_gleif_level_2(spark, data_lake, [("LEI1", "LEI2", "IS_ULTIMATELY_CONSOLIDATED_BY")])
    later = "20261110-0000"
    apply_gleif(spark, data_lake, "level_1", [
        {"LEI": "LEI3", "Entity.LegalName": "Gamma", "Entity.LegalAddress.Country": "DE",
         "Registration.LastUpdateDate": "2026-11-09T10:00:00Z"}], label=later, kind="delta")
    apply_gleif(spark, data_lake, "level_2", [
        {"Relationship.StartNode.NodeID": "LEI3",
         "Relationship.EndNode.NodeID": "LEI1",
         "Relationship.RelationshipType": "IS_ULTIMATELY_CONSOLIDATED_BY",
         "Relationship.RelationshipStatus": "ACTIVE",
         "Registration.LastUpdateDate": "2026-11-09T10:00:00Z"}], label=later, kind="delta")

    entities, relationships, read_as_of = em.gleif_from_history(
        spark, data_lake, day=datetime.date(2026, 6, 30))

    assert sorted(r.lei for r in entities.collect()) == ["LEI1"]
    assert [r["Relationship.StartNode.NodeID"] for r in relationships.collect()] == ["LEI1"]
    assert read_as_of == datetime.date(2026, 7, 24)


def registers_of(spark, data_lake, file_of=None):
    """Each register normalised: GLEIF from its history as it stands, and
    every other register from the file ``file_of`` picks in its Bronze folder,
    the latest by default."""
    file_of = file_of or em.latest_bronze_file
    def read(folder):
        return spark.read.parquet(file_of(folder))
    entities, relationships, _ = em.gleif_from_history(spark, data_lake)
    return dict(
        gleif_1=em.normalise_gleif_level_1(entities),
        relationships=em.normalise_gleif_level_2(relationships),
        ccp=em.normalise_esma_ccp(read(em.path_bronze_esma_ccp(data_lake))),
        inun=em.normalise_eiopa_insurance_undertaking(
            read(em.path_bronze_eiopa_insurance_undertaking(data_lake))),
        orpi=em.normalise_eiopa_iorp(read(em.path_bronze_eiopa_iorp(data_lake))),
        mfi=em.normalise_ecb_mfi(read(em.path_bronze_ecb_mfi(data_lake))),
        invfund=em.normalise_ecb_investment_fund(
            read(em.path_bronze_ecb_investment_fund(data_lake))),
    )


def rows_of(frame):
    return sorted(tuple(row) for row in frame.collect())


def test_the_public_table_is_the_latest_registers_combined(spark, data_lake):
    """The rules that combine the registers are written once, so that a history
    built from every snapshot and the table built from the latest ones cannot
    part company."""
    write_gleif_level_1(spark, data_lake, ["LEI1", "LEI2", "LEI3", "LEI4", "LEI5", "LEI6"],
                        ["One", "Two", "Three", "Four", "Five", "Six"],
                        ["AT", "DE", "FR", "IT", "ES", "NL"])
    write_gleif_level_2(spark, data_lake, [("LEI5", "LEI1", "IS_ULTIMATELY_CONSOLIDATED_BY"),
                                    ("LEI5", "LEI6", "IS_FUND-MANAGED_BY")])
    write_ccp(data_lake, [("LEI1", "CCP", "EUCCP")])
    write_eiopa(data_lake, ["LEI2"])
    write_iorp(data_lake, ["LEI3"])
    write_ecb_mfi(data_lake, [("LEI4", "Credit Institution")])
    write_ecb_investment_fund(data_lake, ["LEI4", "LEI5"])
    em.update_from_landing_to_bronze(data_lake)
    em.update_silver_entitymasterdata_public(spark, data_lake)

    combined = em.combine_registers(**registers_of(spark, data_lake))

    table = em.history.current_records(
        em.connect_to_entitymasterdata(spark, data_lake, "public")).select(*em.PUBLIC_COLUMNS)
    assert combined.columns == table.columns
    assert rows_of(combined) == rows_of(table)
    assert {row.lei: row.sector for row in table.collect()} == {
        "LEI1": "CCP", "LEI2": "INUN", "LEI3": "ORPI", "LEI4": "CDTI",
        "LEI5": "IF", "LEI6": None,
    }


def test_an_earlier_snapshot_combines_into_what_held_then(spark, data_lake):
    """A history applies the snapshots of every date, not just the latest."""
    write_gleif_level_1(spark, data_lake, ["LEI1"], ["One"], ["AT"])
    write_gleif_level_2(spark, data_lake, [])
    write_ccp(data_lake, [])
    write_eiopa(data_lake, [], file_name="20261001.xlsx")
    write_eiopa(data_lake, ["LEI1"], file_name="20261101.xlsx")
    write_iorp(data_lake, ["LEI1"])
    write_ecb_mfi(data_lake, [])
    write_ecb_investment_fund(data_lake, [])
    em.update_from_landing_to_bronze(data_lake)

    def first(folder):
        return os.path.join(folder, sorted(os.listdir(folder))[0])

    earlier = registers_of(spark, data_lake)
    earlier["inun"] = em.normalise_eiopa_insurance_undertaking(spark.read.parquet(
        first(em.path_bronze_eiopa_insurance_undertaking(data_lake))))
    later = registers_of(spark, data_lake)

    assert em.combine_registers(**earlier).first().sector == "ORPI"
    assert em.combine_registers(**later).first().sector == "INUN"


def test_sectors_are_counted_on_every_date_a_register_was_published(spark, data_lake):
    """Each date combines the latest snapshot of every register on or before
    it; a register not yet published on a date contributes nothing and says
    so, rather than counting as a sector without entities."""
    write_gleif_level_1(spark, data_lake, ["LEI1", "LEI2", "LEI3"], ["One", "Two", "Three"],
                        ["AT", "DE", "FR"])
    write_gleif_level_2(spark, data_lake, [])
    write_ccp(data_lake, [])
    write_eiopa(data_lake, ["LEI1"], file_name="20260301.xlsx")
    write_iorp(data_lake, [])
    write_ecb_mfi(data_lake, [("LEI2", "Credit Institution")], file_name="20260601.xlsx")
    write_ecb_investment_fund(data_lake, ["LEI3"], file_name="IF_2026_03.xlsx")
    write_ecb_investment_fund(data_lake, [], file_name="IF_2026_06.xlsx")
    em.update_from_landing_to_bronze(data_lake)

    counts, coverage = em.sector_counts_over_time(
        spark, data_lake, dates=[datetime.date(2026, 3, 31), datetime.date(2026, 6, 30)])

    def on(day):
        frame = counts[counts["date"] == day]
        return {(r.sector, None if pandas.isna(r.subsector) else r.subsector): r.entities
                for r in frame.itertuples()}

    assert on(datetime.date(2026, 3, 31)) == {("INUN", None): 1, ("IF", "UCIT"): 1}
    assert on(datetime.date(2026, 6, 30)) == {("INUN", None): 1, ("CDTI", None): 1}
    used = {(r.date, r.register): r.snapshot for r in coverage.itertuples()}
    assert used[(datetime.date(2026, 3, 31), "mfi")] is None
    assert used[(datetime.date(2026, 6, 30), "mfi")] == datetime.date(2026, 6, 1)
    assert used[(datetime.date(2026, 6, 30), "invfund")] == datetime.date(2026, 6, 30)


def test_the_dates_default_to_those_of_the_sectoral_snapshots(data_lake):
    for folder, names in (
        (em.path_bronze_ecb_mfi(data_lake), ["20260601.parquet", "notes.txt"]),
        (em.path_bronze_esma_ccp(data_lake), ["ccp_list.parquet", "20261120.parquet"]),
    ):
        for name in names:
            open(os.path.join(folder, name), "w").close()
    undated = os.path.join(em.path_bronze_esma_ccp(data_lake), "ccp_list.parquet")
    stamp = datetime.datetime(2026, 10, 15, 12).timestamp()
    os.utime(undated, (stamp, stamp))

    # The undated list of an earlier version counts from the day it was written.
    assert [d for d, _ in em.snapshot_dates(em.path_bronze_esma_ccp(data_lake))] == [
        datetime.date(2026, 10, 15), datetime.date(2026, 11, 20)]
    snapshots = em.snapshot_dates(em.path_bronze_ecb_mfi(data_lake))
    assert em.snapshot_as_of(snapshots, datetime.date(2026, 5, 31)) is None
    assert em.snapshot_as_of(snapshots, datetime.date(2026, 6, 1))[0] == datetime.date(2026, 6, 1)


def test_a_row_that_states_a_subsector_beats_one_that_does_not(spark, data_lake):
    """Nulls sort last, which is the opposite of what ``orderBy`` does on its
    own. A null is the absence of a statement, so the row that says something
    is the one to keep."""
    write_gleif_level_1(spark, data_lake, ["LEI1"], ["One"], ["AT"])
    write_gleif_level_2(spark, data_lake, [])
    write_ccp(data_lake, [("LEI1", "CCP", None), ("LEI1", "CCP", "EUCCP")])
    write_eiopa(data_lake, [])
    write_iorp(data_lake, [])
    write_ecb_mfi(data_lake, [])
    write_ecb_investment_fund(data_lake, [])
    em.update_from_landing_to_bronze(data_lake)

    em.update_silver_entitymasterdata_public(spark, data_lake)

    assert entity(public(spark, data_lake), "LEI1").subsector == "EUCCP"


def test_a_money_market_fund_keeps_what_the_fund_register_says_about_it(spark, data_lake):
    """A money market fund stands on the list of MFIs by definition, and that
    register wins the sector. The fund characteristics are not part of that
    contest -- no other register carries them -- so they must not be lost with
    the row the sector step discards."""
    write_gleif_level_1(spark, data_lake, ["LEI1"], ["One"], ["AT"])
    write_gleif_level_2(spark, data_lake, [])
    write_ccp(data_lake, [])
    write_eiopa(data_lake, [])
    write_iorp(data_lake, [])
    write_ecb_mfi(data_lake, [("LEI1", "Money Market Fund")])
    write_ecb_investment_fund(data_lake, ["LEI1"])
    em.update_from_landing_to_bronze(data_lake)

    em.update_silver_entitymasterdata_public(spark, data_lake)
    row = entity(public(spark, data_lake), "LEI1")

    assert row.sector == "MMF"
    assert row.if_ucits_compl == "UCITS"
    assert row.if_type == "ETF"
    assert row.if_policy == "Bond funds"


def test_the_subsector_stays_the_statement_of_the_register_that_won(spark, data_lake):
    """The decision the previous test rests on. SECTOR and SUBSECTOR are one
    statement from one register, so SUBSECTOR is not filled in from the fund
    register once another register has taken the sector -- that would pair a
    sector from one taxonomy with a refinement from another. Nothing is lost by
    it: the investment policy the fund register would have contributed as
    SUBSECTOR is what IF_POLICY carries."""
    write_gleif_level_1(spark, data_lake, ["LEI1", "LEI2"], ["One", "Two"], ["AT", "AT"])
    write_gleif_level_2(spark, data_lake, [])
    # LEI2 is a central counterparty as well as a fund, and the CCP register
    # has a subsector of its own.
    write_ccp(data_lake, [("LEI2", "CCP", "EUCCP")])
    write_eiopa(data_lake, [])
    write_iorp(data_lake, [])
    write_ecb_mfi(data_lake, [("LEI1", "Money Market Fund")])
    write_ecb_investment_fund(data_lake, ["LEI1", "LEI2"])
    em.update_from_landing_to_bronze(data_lake)

    em.update_silver_entitymasterdata_public(spark, data_lake)
    frame = public(spark, data_lake)

    # The MFI register has no subsector, and the fund register does not supply
    # one in its place.
    assert pandas.isna(entity(frame, "LEI1").subsector)
    assert entity(frame, "LEI1").if_policy == "Bond funds"
    # The CCP register does have one, and it is the one that stands.
    assert entity(frame, "LEI2").subsector == "EUCCP"
    assert entity(frame, "LEI2").if_policy == "Bond funds"


def test_a_fund_on_no_other_register_is_described_by_the_fund_register_alone(spark, data_lake):
    """The unchanged case: where the fund register wins the sector, it supplies
    the subsector as well."""
    write_gleif_level_1(spark, data_lake, ["LEI1"], ["One"], ["AT"])
    write_gleif_level_2(spark, data_lake, [])
    write_ccp(data_lake, [])
    write_eiopa(data_lake, [])
    write_iorp(data_lake, [])
    write_ecb_mfi(data_lake, [])
    write_ecb_investment_fund(data_lake, ["LEI1"])
    em.update_from_landing_to_bronze(data_lake)

    em.update_silver_entitymasterdata_public(spark, data_lake)
    row = entity(public(spark, data_lake), "LEI1")

    assert row.sector == "IF"
    assert row.subsector == "UCIT"
    assert row.if_policy == "Bond funds"


def test_a_fund_no_register_describes_takes_its_sector_from_gleif(spark, data_lake):
    """GLEIF's category of a fund is the fallback below every register: it
    fills a sector no register gives, leaves the subsector empty, and gives
    way to any register that describes the entity."""
    write_gleif_level_1(
        spark, data_lake,
        ["LEI1", "LEI2", "LEI3", "LEI4", "LEI5"],
        ["Fund on no register", "Fund on the ECB list", "Pension fund",
         "Company", "Uncategorised"],
        ["KY", "AT", "AT", "AT", "AT"],
        category=["FUND", "FUND", "FUND", "GENERAL", None],
    )
    write_gleif_level_2(spark, data_lake, [])
    write_ccp(data_lake, [])
    write_eiopa(data_lake, [])
    write_iorp(data_lake, ["LEI3"])
    write_ecb_mfi(data_lake, [])
    write_ecb_investment_fund(data_lake, ["LEI2"])
    em.update_from_landing_to_bronze(data_lake)

    em.update_silver_entitymasterdata_public(spark, data_lake)
    frame = public(spark, data_lake)

    assert entity(frame, "LEI1").sector == "IF"
    assert pandas.isna(entity(frame, "LEI1").subsector)
    assert pandas.isna(entity(frame, "LEI1").if_ucits_compl)
    assert (entity(frame, "LEI2").sector, entity(frame, "LEI2").subsector) == ("IF", "UCIT")
    assert entity(frame, "LEI3").sector == "ORPI"
    assert pandas.isna(entity(frame, "LEI3").subsector)
    for lei in ("LEI4", "LEI5"):
        assert pandas.isna(entity(frame, lei).sector), lei
        assert pandas.isna(entity(frame, lei).subsector), lei


def test_the_gleif_fallback_is_a_sector_the_contract_knows(spark, data_lake):
    """The public table with a fund described by GLEIF alone keeps every rule
    of its contract, with the sector of a fund and no subsector."""
    from fincommons import contracts

    write_gleif_level_1(spark, data_lake, ["LEI1"], ["Fund"], ["KY"], category=["FUND"])
    write_gleif_level_2(spark, data_lake, [])
    em.update_silver_entitymasterdata_public(spark, data_lake)

    table = em.history_frame(spark, data_lake, "public")
    assert (table.first().sector, table.first().subsector) == ("IF", None)
    results = contracts.check_quality(
        table, contracts.load_contract("fincommons.entitymasterdata.silver.public"))
    assert contracts.quality_failures(results) == []


def test_an_entity_on_no_fund_register_has_no_fund_characteristics(spark, data_lake):
    write_gleif_level_1(spark, data_lake, ["LEI1"], ["One"], ["AT"])
    write_gleif_level_2(spark, data_lake, [])
    write_ccp(data_lake, [])
    write_eiopa(data_lake, [])
    write_iorp(data_lake, [])
    write_ecb_mfi(data_lake, [("LEI1", "Credit Institution")])
    write_ecb_investment_fund(data_lake, [])
    em.update_from_landing_to_bronze(data_lake)

    em.update_silver_entitymasterdata_public(spark, data_lake)
    row = entity(public(spark, data_lake), "LEI1")

    assert row.sector == "CDTI"
    assert pandas.isna(row.if_policy)
    assert pandas.isna(row.if_type)
    assert pandas.isna(row.if_ucits_compl)


def test_an_iorp_is_described_as_one_rather_than_as_the_fund_it_also_stands_in(spark, data_lake):
    """An institution for occupational retirement provision can be listed as an
    investment fund as well. EIOPA names the specific kind of undertaking and
    the ECB list only says that it is a fund, so the EIOPA description wins."""
    write_gleif_level_1(spark, data_lake, ["LEI1"], ["One"], ["AT"])
    write_gleif_level_2(spark, data_lake, [])
    write_ccp(data_lake, [])
    write_eiopa(data_lake, [])
    write_iorp(data_lake, ["LEI1"])
    write_ecb_mfi(data_lake, [])
    write_ecb_investment_fund(data_lake, ["LEI1"])
    em.update_from_landing_to_bronze(data_lake)

    em.update_silver_entitymasterdata_public(spark, data_lake)
    frame = public(spark, data_lake)

    assert entity(frame, "LEI1").sector == "ORPI"


def test_an_insurer_running_a_pension_scheme_is_described_by_its_authorisation(spark, data_lake):
    """A handful of entities stand in both EIOPA registers: insurers that also
    run occupational pension business, the Pensionskassen constituted as
    insurers among them. The insurance register wins, because it states the
    authorisation the entity holds while the IORP register states an activity
    carried on under it."""
    write_gleif_level_1(spark, data_lake, ["LEI1"], ["Pensionsversicherung"], ["DE"])
    write_gleif_level_2(spark, data_lake, [])
    write_ccp(data_lake, [])
    write_eiopa(data_lake, ["LEI1"])
    write_iorp(data_lake, ["LEI1"])
    write_ecb_mfi(data_lake, [])
    write_ecb_investment_fund(data_lake, [])
    em.update_from_landing_to_bronze(data_lake)

    em.update_silver_entitymasterdata_public(spark, data_lake)
    frame = public(spark, data_lake)

    assert entity(frame, "LEI1").sector == "INUN"


def test_a_fund_is_described_by_its_ucits_status(spark, data_lake):
    """The ECB list of investment funds does not yield one sector but three.
    A fund compliant with the UCITS directive is described as such, one
    reported as an alternative investment fund as an AIF, and a fund the
    register says neither about keeps the generic description."""
    write_gleif_level_1(
        spark, data_lake,
        ["LEI1", "LEI2", "LEI3"],
        ["A UCITS", "An AIF", "Neither"],
        ["AT"] * 3,
    )
    write_gleif_level_2(spark, data_lake, [])
    write_ccp(data_lake, [])
    write_eiopa(data_lake, [])
    write_iorp(data_lake, [])
    write_ecb_mfi(data_lake, [])
    write_ecb_investment_fund(
        data_lake,
        ["LEI1", "LEI2", "LEI3"],
        ucits=["UCITS compliant", "Non-UCITS compliant, AIF", "Not reported"],
    )
    em.update_from_landing_to_bronze(data_lake)

    em.update_silver_entitymasterdata_public(spark, data_lake)
    frame = public(spark, data_lake)

    assert {entity(frame, lei).sector for lei in ("LEI1", "LEI2", "LEI3")} == {"IF"}
    assert entity(frame, "LEI1").subsector == "UCIT"
    assert entity(frame, "LEI2").subsector == "AIFD"
    assert entity(frame, "LEI3").subsector == "INVF"
    # The compliance column itself keeps its own vocabulary, which is not the
    # sector: the sector says what the entity is, the column what the register
    # reported about it.
    assert entity(frame, "LEI1").if_ucits_compl == "UCITS"
    assert entity(frame, "LEI2").if_ucits_compl == "AIF"


def test_the_narrower_register_wins_where_two_describe_the_same_entity(spark, data_lake):
    """A central counterparty is licensed as a credit institution as well, so
    it stands in both registers. Which of the two wins must hold by
    construction and not by the order in which the rows of the union happen to
    arrive."""
    write_gleif_level_1(spark, data_lake, ["LEI1"], ["One"], ["AT"])
    write_gleif_level_2(spark, data_lake, [])
    write_ccp(data_lake, [("LEI1", "CCP", "EUCCP")])
    write_ecb_mfi(data_lake, [("LEI1", "Credit Institution")])
    write_eiopa(data_lake, [])
    write_iorp(data_lake, [])
    write_ecb_investment_fund(data_lake, [])
    em.update_from_landing_to_bronze(data_lake)

    em.update_silver_entitymasterdata_public(spark, data_lake)
    frame = public(spark, data_lake)

    assert entity(frame, "LEI1").sector == "CCP"
    assert entity(frame, "LEI1").subsector == "EUCCP"


def test_the_ultimate_parent_and_the_manager_come_from_different_relationships(spark, data_lake):
    """Both relationships point away from the same entity, so telling them
    apart is the whole of the Level 2 step."""
    write_gleif_level_1(spark, data_lake, ["LEI1"], ["One"], ["AT"])
    write_gleif_level_2(
        spark, data_lake,
        [
            ("LEI1", "PARENT", "IS_ULTIMATELY_CONSOLIDATED_BY"),
            ("LEI1", "MANAGER", "IS_FUND-MANAGED_BY"),
            ("LEI1", "DIRECT", "IS_DIRECTLY_CONSOLIDATED_BY"),
        ],
    )
    write_ccp(data_lake, [])
    write_eiopa(data_lake, [])
    write_iorp(data_lake, [])
    write_ecb_mfi(data_lake, [])
    write_ecb_investment_fund(data_lake, [])
    em.update_from_landing_to_bronze(data_lake)

    em.update_silver_entitymasterdata_public(spark, data_lake)
    frame = public(spark, data_lake)

    assert entity(frame, "LEI1").ultimate_parent_lei == "PARENT"
    assert entity(frame, "LEI1").amc == "MANAGER"


def test_an_entity_without_relationships_keeps_them_empty(spark, data_lake):
    populated(spark, data_lake, leis=["LEI1"])

    em.update_silver_entitymasterdata_public(spark, data_lake)
    frame = public(spark, data_lake)

    assert pandas.isna(entity(frame, "LEI1").ultimate_parent_lei)
    assert pandas.isna(entity(frame, "LEI1").amc)


def test_a_relationship_that_has_ended_is_not_the_current_one(spark, data_lake):
    """The golden copy keeps a relationship after it has ended, so an entity
    whose parent changed stands in two records of the same type. The parents
    are named so that the lapsed one sorts first: ordering the rows is what
    made the choice repeatable, and it is not what makes it right."""
    write_gleif_level_1(spark, data_lake, ["LEI1"], ["One"], ["AT"])
    write_gleif_level_2(
        spark, data_lake,
        [
            ("LEI1", "AAOLDPARENT", "IS_ULTIMATELY_CONSOLIDATED_BY", "INACTIVE"),
            ("LEI1", "ZZNEWPARENT", "IS_ULTIMATELY_CONSOLIDATED_BY", "ACTIVE"),
            ("LEI1", "AAOLDMANAGER", "IS_FUND-MANAGED_BY", "INACTIVE"),
            ("LEI1", "ZZNEWMANAGER", "IS_FUND-MANAGED_BY", "ACTIVE"),
        ],
    )
    write_ccp(data_lake, [])
    write_eiopa(data_lake, [])
    write_iorp(data_lake, [])
    write_ecb_mfi(data_lake, [])
    write_ecb_investment_fund(data_lake, [])
    em.update_from_landing_to_bronze(data_lake)

    em.update_silver_entitymasterdata_public(spark, data_lake)
    frame = public(spark, data_lake)

    assert entity(frame, "LEI1").ultimate_parent_lei == "ZZNEWPARENT"
    assert entity(frame, "LEI1").amc == "ZZNEWMANAGER"


def test_an_entity_whose_only_relationship_has_ended_has_no_parent(spark, data_lake):
    """An entity that is no longer consolidated by anyone is not consolidated
    by the entity that used to consolidate it."""
    write_gleif_level_1(spark, data_lake, ["LEI1"], ["One"], ["AT"])
    write_gleif_level_2(
        spark, data_lake,
        [("LEI1", "FORMER", "IS_ULTIMATELY_CONSOLIDATED_BY", "INACTIVE")],
    )
    write_ccp(data_lake, [])
    write_eiopa(data_lake, [])
    write_iorp(data_lake, [])
    write_ecb_mfi(data_lake, [])
    write_ecb_investment_fund(data_lake, [])
    em.update_from_landing_to_bronze(data_lake)

    em.update_silver_entitymasterdata_public(spark, data_lake)
    frame = public(spark, data_lake)

    assert pandas.isna(entity(frame, "LEI1").ultimate_parent_lei)


def test_gleif_is_read_as_its_history_stands_now(spark, data_lake):
    populated(spark, data_lake, leis=["LEI1"])
    # A publication a week later renames the entity.
    apply_gleif(spark, data_lake, "level_1", [
        {"LEI": "LEI1", "Entity.LegalName": "Entity renamed",
         "Entity.LegalAddress.Country": "AT",
         "Registration.LastUpdateDate": "2026-07-30T00:00:00Z"}],
        label="20260801-0000")

    em.update_silver_entitymasterdata_public(spark, data_lake)
    frame = public(spark, data_lake)

    assert entity(frame, "LEI1")["name"] == "Entity renamed"


# The entity master data set
# --------------------------------------------------------------------------


@pytest.fixture
def built(spark, data_lake):
    """A Silver layer built from the public sources alone."""
    populated(spark, data_lake, leis=["LEI1", "LEI2"])
    em.update_silver_entitymasterdata_public(spark, data_lake)
    return data_lake


def test_the_public_data_passes_through_where_there_is_no_internal_list(spark, built):
    em.update_silver_entitymasterdata(spark, built)
    frame = main(spark, built)

    assert sorted(frame.lei) == ["LEI1", "LEI2"]
    assert frame["internal_id_1"].isna().all()


def test_an_entity_with_an_lei_is_known_by_it(spark, built):
    em.update_silver_entitymasterdata(spark, built)
    frame = main(spark, built)

    assert sorted(frame.id) == ["LEI1", "LEI2"]


def test_an_entity_keeps_its_key_when_others_come_and_go(spark, built):
    """The number compact used to have moved for every entity behind a new one,
    so a reference kept elsewhere named another entity after the next update."""
    def keys(rows):
        write_internal(built, pandas.DataFrame(rows, columns=["lei", "internal_id_1", "name"]))
        em.update_silver_entitymasterdata(spark, built)
        return dict(main(spark, built)[["name", "id"]].values)

    before = keys([(None, "B1", "Beta"), (None, "C1", "Gamma")])
    after = keys([(None, "A1", "Alpha"), (None, "C1", "Gamma, renamed"), (None, "B1", "Beta")])

    assert before["Beta"] == after["Beta"] == "B1"
    assert before["Gamma"] == after["Gamma, renamed"] == "C1"
    assert after["Alpha"] == "A1"


def test_the_columns_are_the_ones_the_module_promises(spark, built):
    em.update_silver_entitymasterdata(spark, built)

    assert list(main(spark, built).columns) == em.silver.COLUMNS


def test_the_internal_list_replaces_the_public_description(spark, built):
    write_internal(
        built,
        pandas.DataFrame(
            {
                "lei": ["LEI1"],
                "internal_id_1": ["A1"],
                "name": ["As we call it"],
                "country": ["DE"],
                "sector": ["CDTI"],
            }
        ),
    )

    em.update_silver_entitymasterdata(spark, built)
    frame = main(spark, built)

    assert entity(frame, "LEI1")["name"] == "As we call it"
    assert entity(frame, "LEI1").sector == "CDTI"
    assert entity(frame, "LEI1").internal_id_1 == "A1"
    # The entity the internal list is silent about keeps its public description.
    assert entity(frame, "LEI2")["name"] == "Entity LEI2"


def test_entities_the_internal_list_does_not_cover_are_kept(spark, built):
    write_internal(
        built, pandas.DataFrame({"lei": ["LEI1"], "internal_id_1": ["A1"], "name": ["One"]})
    )

    em.update_silver_entitymasterdata(spark, built)

    assert sorted(main(spark, built).lei) == ["LEI1", "LEI2"]


def test_internal_entities_without_an_lei_are_all_kept(spark, built):
    """There is nothing to match them on, so none of them is a duplicate of
    another. Deduplicating them along with the rest would collapse them into
    a single row, because they share a missing key."""
    write_internal(
        built,
        pandas.DataFrame(
            {
                "lei": [None, None],
                "internal_id_1": ["A1", "A2"],
                "name": ["One", "Two"],
            }
        ),
    )

    em.update_silver_entitymasterdata(spark, built)
    frame = main(spark, built)

    assert sorted(frame[frame.lei.isna()].internal_id_1) == ["A1", "A2"]
    assert len(frame) == 4


def test_an_internal_identifier_keeps_its_leading_zeros(spark, built):
    """The identifiers are codes rather than numbers, and a code that happens
    to be all digits must not be read as one."""
    write_internal(
        built, pandas.DataFrame({"lei": ["LEI1"], "internal_id_1": ["007"], "name": ["One"]})
    )

    em.update_silver_entitymasterdata(spark, built)

    assert entity(main(spark, built), "LEI1").internal_id_1 == "007"


def test_a_quotation_mark_in_the_internal_list_is_read_as_part_of_the_value(spark, tmp_path):
    names = ['Verein "Haus", Wien', '"Alpha" GmbH', 'Beta "B"', "Gamma\\", 'Delta, "D\\"', "Eps, Zeta"]
    path = str(tmp_path / "internal.csv")
    pandas.DataFrame({"internal_id_1": [str(i) for i in range(len(names))], "lei": None,
                      "name": names, "country": "AT", "sector": "OFI"}).to_csv(path, index=False)

    rows = em.silver.read_internal_list(spark, path).orderBy("internal_id_1").collect()

    assert [row["name"] for row in rows] == names
    assert {(row.country, row.sector) for row in rows} == {("AT", "OFI")}


def test_an_internal_list_in_the_upper_case_header_is_refused(spark, built):
    """The list follows the naming convention of the package; the upper-case
    names of the registers are not read as the snake_case ones."""
    write_internal(
        built, pandas.DataFrame({"LEI": ["LEI1"], "INTERNALID_1": ["007"],
                                 "CTRY": ["AT"]})
    )

    with pytest.raises(ValueError, match="no lei column.*'LEI', 'INTERNALID_1', 'CTRY'"):
        em.update_silver_entitymasterdata(spark, built)


def test_an_internal_list_that_misnames_a_column_is_refused(spark, built):
    """A name close to a Silver name is not taken for it."""
    write_internal(
        built, pandas.DataFrame({"lei": ["LEI1"], "ctry": ["AT"]})
    )

    with pytest.raises(ValueError, match="ctry"):
        em.update_silver_entitymasterdata(spark, built)


def test_compact_is_parquet_unless_delta_is_asked_for(spark, built):
    """Parquet is the default, because it is what every engine reads without a
    further dependency."""
    em.update_silver_entitymasterdata(spark, built)

    path = em.path_silver_compact(built)
    assert not os.path.isdir(os.path.join(path, "_delta_log"))
    assert any(name.endswith(".parquet") for name in os.listdir(path))


def test_compact_is_a_delta_table_where_that_is_asked_for(spark, built):
    """A Delta table replaces itself in one transaction, so a reader never sees
    the half-written file that overwriting a parquet file in place would leave
    behind."""
    em.update_silver_entitymasterdata(spark, built, file_format="delta")

    assert os.path.isdir(os.path.join(em.path_silver_compact(built), "_delta_log"))


def test_a_table_is_read_back_in_the_format_it_was_written_in(spark, built):
    """The reader takes the format from the table rather than from the caller.
    Reading a Delta table as plain parquet would not fail; it would return the
    superseded files of earlier versions along with the current ones."""
    em.update_silver_entitymasterdata(spark, built, file_format="delta")
    # A second run leaves the first version of the table behind on disk.
    em.update_silver_entitymasterdata(spark, built, file_format="delta")

    assert sorted(main(spark, built).lei) == ["LEI1", "LEI2"]


def test_an_unknown_file_format_is_reported_as_such(data_lake):
    # The format is checked before the session is put to work, which is why
    # there is no session here to put to work.
    with pytest.raises(ValueError, match="csv"):
        em.update_silver_entitymasterdata(None, data_lake, file_format="csv")


def test_a_second_update_replaces_the_table_rather_than_adding_to_it(spark, built):
    em.update_silver_entitymasterdata(spark, built)
    em.update_silver_entitymasterdata(spark, built)

    assert len(main(spark, built)) == 2


# A Silver layer in the catalogue
# --------------------------------------------------------------------------


def catalogued(tmp_path, schema):
    """A configuration file whose Silver layer is a schema in the catalogue.

    The GLEIF history it reads stays in directories of its own.
    """
    from fincommons.gleif import common as gleif_common

    config_path = tmp_path / "paths.yaml"
    config_path.write_text(
        "entitymasterdata:\n"
        f"  landing: {tmp_path / 'landing'}\n"
        f"  bronze: {tmp_path / 'bronze'}\n"
        "  silver:\n"
        f"    table: {schema}\n"
        "gleif:\n"
        f"  landing: {tmp_path / 'gleif' / 'landing'}\n"
        f"  bronze: {tmp_path / 'gleif' / 'bronze'}\n"
        f"  silver: {tmp_path / 'gleif' / 'silver'}\n",
        encoding="utf-8",
    )
    config_path = str(config_path)
    em.create_directory_tree(config_path)
    gleif_common.create_directory_tree(config_path)
    return config_path


def test_a_silver_layer_in_the_catalogue_is_addressed_by_name(tmp_path):
    """A catalogue entry is not a directory, so a layer indexed as one would
    make the module fail before it reached the catalogue."""
    config_path = catalogued(tmp_path, "lake")

    assert em.ref_silver_public(config_path).name == "lake.public"
    assert em.ref_silver_main(config_path).name == "lake.main"
    assert em.ref_silver_compact(config_path).name == "lake.compact"
    assert em.path_silver_base(config_path) is None
    assert em.path_silver_main(config_path) is None
    assert em.silver_format(em.ref_silver_compact(config_path)) == "delta"
    # The landing zone and the Bronze layer are still set up as directories.
    assert os.path.isdir(em.path_bronze_esma_ccp(config_path))


def test_the_folders_can_be_renamed_beside_a_silver_layer_in_the_catalogue(tmp_path):
    config_path = catalogued(tmp_path, "lake")

    assert em.migrate_folder_names(config_path) == []


@pytest.mark.parametrize(
    "update",
    ["update_silver_entitymasterdata", "update_entitymasterdata"],
)
def test_parquet_is_refused_for_a_silver_layer_in_the_catalogue(tmp_path, update):
    # Refused before the session is put to work, or anything downloaded.
    config_path = catalogued(tmp_path, "lake")

    with pytest.raises(ValueError, match="cannot be written as 'parquet'"):
        getattr(em, update)(None, config_path, file_format="parquet")


@pytest.fixture
def schema(spark, tmp_path):
    """A schema in the session catalogue whose tables live below ``tmp_path``.

    It stands in for a Unity Catalog schema: the tables in it are addressed by
    name, and the catalogue decides where their files go.
    """
    name = f"entitymasterdata_{uuid.uuid4().hex[:12]}"
    spark.sql(f"CREATE SCHEMA {name} LOCATION '{(tmp_path / 'warehouse').as_posix()}'")
    yield name
    spark.sql(f"DROP SCHEMA IF EXISTS {name} CASCADE")


def test_the_silver_layer_is_written_into_the_catalogue_where_the_configuration_says_so(
    spark, tmp_path, schema
):
    """A change of the configuration file is all it takes: the updates are
    called exactly as they are against a directory."""
    config_path = catalogued(tmp_path, schema)
    populated(spark, config_path, leis=["LEI1", "LEI2"])

    em.update_silver_entitymasterdata_public(spark, config_path)
    em.update_silver_entitymasterdata(spark, config_path)
    # A second run replaces the tables rather than adding to them.
    em.update_silver_entitymasterdata(spark, config_path)

    for table in ["public", "main", "compact"]:
        name = f"{schema}.{table}"
        assert spark.catalog.tableExists(name)
        assert spark.sql(f"DESCRIBE DETAIL {name}").first()["format"] == "delta"
    assert sorted(main(spark, config_path).lei) == ["LEI1", "LEI2"]
    assert sorted(public(spark, config_path).lei) == ["LEI1", "LEI2"]


def test_a_table_missing_from_the_catalogue_is_reported_as_such(spark, tmp_path, schema):
    config_path = catalogued(tmp_path, schema)

    with pytest.raises(LookupError, match="Silver layer has to be updated"):
        em.connect_to_entitymasterdata(spark, config_path)


# How an LEI is written
# --------------------------------------------------------------------------

#: Two LEIs of the form GLEIF gives them, so that nothing about them is
#: malformed but the slip a test puts in.
KDPW = "2594000K576D5CQXI987"
FUND = "815600EABF185F5AF852"


def registers(spark, config_path, leis, ccp=(), iorp=(), mfi=()):
    """A landing zone of GLEIF entities and the three registers named, imported."""
    write_gleif_level_1(spark, config_path, leis, [f"Entity {lei}" for lei in leis],
                        ["PL"] * len(leis))
    write_gleif_level_2(spark, config_path, [])
    write_ccp(config_path, list(ccp))
    write_iorp(config_path, list(iorp))
    write_ecb_mfi(config_path, list(mfi))
    write_eiopa(config_path, [])
    write_ecb_investment_fund(config_path, [])
    em.update_from_landing_to_bronze(config_path)


def test_an_lei_with_a_trailing_space_still_finds_its_entity(spark, data_lake):
    """The list of CCPs of September 2026 carried six LEIs with a trailing
    space, and two central counterparties were left without a sector."""
    registers(spark, data_lake, [KDPW], ccp=[(KDPW + " ", "CCP", "EUCCP")])

    em.update_silver_entitymasterdata_public(spark, data_lake)

    assert entity(public(spark, data_lake), KDPW).sector == "CCP"


def test_an_lei_in_lower_case_still_finds_its_entity(spark, data_lake):
    """The IORP register of the same month carried three in lower case."""
    registers(spark, data_lake, [FUND], iorp=[FUND.lower()])

    em.update_silver_entitymasterdata_public(spark, data_lake)

    assert entity(public(spark, data_lake), FUND).sector == "ORPI"


def test_the_apostrophe_a_spreadsheet_marks_text_with_is_removed(spark, data_lake):
    """The PRA's list of banks of December 2026 carried one LEI so."""
    registers(spark, data_lake, [KDPW], mfi=[("'" + KDPW, "Credit Institution")])

    em.update_silver_entitymasterdata_public(spark, data_lake)

    assert entity(public(spark, data_lake), KDPW).sector == "CDTI"


def test_a_non_breaking_space_is_removed_as_well(spark, data_lake):
    """What a spreadsheet leaves behind, and what trim does not remove."""
    registers(spark, data_lake, [KDPW], mfi=[(" " + KDPW, "Credit Institution")])

    em.update_silver_entitymasterdata_public(spark, data_lake)

    assert entity(public(spark, data_lake), KDPW).sector == "CDTI"


def test_a_parent_written_differently_is_written_as_gleif_writes_it(spark, data_lake):
    write_gleif_level_1(spark, data_lake, [KDPW], ["KDPW_CCP"], ["PL"])
    write_gleif_level_2(spark, data_lake, [(KDPW.lower(), FUND + " ", "IS_ULTIMATELY_CONSOLIDATED_BY")])
    for write in (write_ccp, write_iorp, write_ecb_mfi, write_eiopa, write_ecb_investment_fund):
        write(data_lake, [])
    em.update_from_landing_to_bronze(data_lake)

    em.update_silver_entitymasterdata_public(spark, data_lake)

    assert entity(public(spark, data_lake), KDPW).ultimate_parent_lei == FUND


def test_an_lei_that_is_malformed_even_so_is_named_with_its_register(spark, data_lake, caplog):
    """It is kept, but it will not match GLEIF, and the run says so."""
    registers(spark, data_lake, [KDPW], iorp=["81560OEABF185F5AF85"])

    with caplog.at_level(logging.WARNING, logger="fincommons"):
        em.update_silver_entitymasterdata_public(spark, data_lake)

    warnings = [getattr(r, "ctx", {}) for r in caplog.records if r.levelno == logging.WARNING]
    assert {"source": "EIOPA_IORP", "leis": "81560OEABF185F5AF85"}.items() \
        <= next(w for w in warnings if w.get("source") == "EIOPA_IORP").items()
    assert not [w for w in warnings if w.get("source") in ("GLEIF_L1", "ESMA_CCP")]


# What a proprietary list may say
# --------------------------------------------------------------------------


def test_an_internal_lei_with_a_trailing_space_displaces_the_public_row(spark, built):
    """Written differently, it still has to displace the public row, or the
    entity would stand in the table twice, once under either spelling."""
    write_internal(built, pandas.DataFrame(
        {"lei": ["lei1 "], "internal_id_1": ["A1"], "name": ["As we call it"]}))

    em.update_silver_entitymasterdata(spark, built)
    frame = main(spark, built)

    assert entity(frame, "LEI1")["name"] == "As we call it"
    assert len(frame) == 2


def test_an_internal_list_describing_an_lei_twice_is_refused(spark, built):
    """Where the two rows agree on internal_id_1 the one kept would be whichever
    Spark read first. Written differently, they are still the same LEI."""
    write_internal(built, pandas.DataFrame(
        {"lei": ["LEI1", "lei1"], "internal_id_1": ["A1", "A1"], "name": ["One", "Uno"]}))

    with pytest.raises(ValueError, match="LEIs described more than once.*LEI1"):
        em.update_silver_entitymasterdata(spark, built)


def test_an_internal_column_the_table_does_not_have_is_refused(spark, built):
    """Dropped when the table is written, it would take everything the list
    says under it with it, and nothing would say so."""
    write_internal(built, pandas.DataFrame(
        {"lei": ["LEI1"], "name": ["One"], "Sector": ["CDTI"]}))

    with pytest.raises(ValueError, match="does not have.*'Sector'"):
        em.update_silver_entitymasterdata(spark, built)


def test_an_internal_list_without_an_lei_column_is_refused(spark, built):
    write_internal(built, pandas.DataFrame({"name": ["One"], "sector": ["CDTI"]}))

    with pytest.raises(ValueError, match="no lei column"):
        em.update_silver_entitymasterdata(spark, built)


def test_internal_entities_without_an_lei_are_not_duplicates_of_one_another(spark, built):
    """The duplicate check is about LEIs, and a row without one has none."""
    write_internal(built, pandas.DataFrame(
        {"lei": [None, " "], "internal_id_1": ["A1", "A2"]}))

    em.update_silver_entitymasterdata(spark, built)
    frame = main(spark, built)

    assert sorted(frame[frame.lei.isna()].internal_id_1) == ["A1", "A2"]


# The catch-all entities
# --------------------------------------------------------------------------


def lei_checksum_holds(lei):
    """ISO 7064 MOD 97-10, the check ISO 17442 puts on the last two digits."""
    return int("".join(str(int(character, 36)) for character in lei)) % 97 == 1


@pytest.mark.parametrize("lei", [em.LEI_OTHER, em.LEI_UNKNOWN])
def test_a_catch_all_lei_has_the_form_of_an_lei(lei):
    """Placeholders such as XOTHERX and XUNKNOWNX would pass no check an LEI
    is put to, the module's own warning among them."""
    import re

    assert re.match(em.LEI_PATTERN, lei)
    assert lei_checksum_holds(lei)


def test_the_catch_all_entities_are_in_the_table(spark, built):
    em.update_silver_entitymasterdata(spark, built)
    frame = main(spark, built, catch_all=True)

    assert entity(frame, em.LEI_OTHER)["name"] == "Other"
    assert entity(frame, em.LEI_UNKNOWN)["name"] == "Unknown"
    assert len(frame) == 4


def test_a_catch_all_entity_the_internal_list_describes_is_described_by_it(spark, built):
    write_internal(built, pandas.DataFrame(
        {"lei": [em.LEI_OTHER], "name": ["Rest of the market"]}))

    em.update_silver_entitymasterdata(spark, built)
    frame = main(spark, built, catch_all=True)

    assert entity(frame, em.LEI_OTHER)["name"] == "Rest of the market"


def test_the_catch_all_entities_are_not_named_as_malformed(spark, built, caplog):
    write_internal(built, pandas.DataFrame({"lei": [em.LEI_UNKNOWN], "name": ["Unknown"]}))

    with caplog.at_level(logging.WARNING, logger="fincommons"):
        em.update_silver_entitymasterdata(spark, built)

    assert not [r for r in caplog.records
                if getattr(r, "ctx", {}).get("source") == "INTERNAL"]


# GLEIF from the history of fincommons.gleif
# --------------------------------------------------------------------------


def write_gleif_history(spark, config_path, steps):
    """A GLEIF history, from (label, kind, entities, relationships), where an
    entity is (lei, name, country, update) and a relationship is (child,
    parent, type, update)."""
    for label, kind, entities, relationships in steps:
        level_1 = [{"LEI": lei, "Entity.LegalName": name,
                    "Entity.LegalAddress.Country": country,
                    "Registration.LastUpdateDate": update}
                   for lei, name, country, update in entities]
        level_2 = [{"Relationship.StartNode.NodeID": child,
                    "Relationship.EndNode.NodeID": parent,
                    "Relationship.RelationshipType": kind_,
                    "Relationship.RelationshipStatus": "ACTIVE",
                    "Registration.LastUpdateDate": update}
                   for child, parent, kind_, update in relationships]
        for level, rows in (("level_1", level_1), ("level_2", level_2)):
            apply_gleif(spark, config_path, level, rows, label=label, kind=kind)


def test_gleif_is_read_from_its_history_as_it_stands_and_as_it_stood(spark, data_lake):
    """The names, the countries and the parents come from the history of
    fincommons.gleif, now and on a day in the past."""
    write_gleif_history(spark, data_lake, [
        ("20261101-0000", "full",
         [("LEI1", "One", "AT", "2025-01-01T00:00:00Z"),
          ("LEI2", "Two", "DE", "2025-01-01T00:00:00Z")],
         [("LEI2", "LEI1", "IS_ULTIMATELY_CONSOLIDATED_BY", "2025-01-01T00:00:00Z")]),
        ("20261103-0000", "delta",
         [("LEI1", "One Holding", "AT", "2026-11-02T09:00:00Z")], []),
    ])
    write_ccp(data_lake, [])
    write_eiopa(data_lake, ["LEI2"])
    write_iorp(data_lake, [])
    write_ecb_mfi(data_lake, [])
    write_ecb_investment_fund(data_lake, [])
    em.update_from_landing_to_bronze(data_lake)

    assert em.gleif_history_held(spark, data_lake)
    em.update_silver_entitymasterdata_public(spark, data_lake)
    table = {r.lei: r for r in em.connect_to_entitymasterdata(spark, data_lake, "public").collect()}
    assert table["LEI1"].name == "One Holding"
    assert table["LEI2"].ultimate_parent_lei == "LEI1"
    assert table["LEI2"].sector == "INUN"

    then, used = em.entities_as_of(spark, data_lake, datetime.date(2026, 11, 1))
    assert {r.lei: r.name for r in then.collect()}["LEI1"] == "One"
    assert used["gleif_1"] == datetime.date(2026, 11, 1)


# The data contracts
# --------------------------------------------------------------------------


CONTRACTS = {"public": "fincommons.entitymasterdata.silver.public",
             "main": "fincommons.entitymasterdata.silver.main",
             "compact": "fincommons.entitymasterdata.silver.compact"}


def test_the_columns_the_module_writes_are_those_of_its_contracts():
    """The module names the columns of its tables in PUBLIC_HISTORY_COLUMNS,
    MAIN_HISTORY_COLUMNS and COLUMNS, and a reader is told the contracts, so
    the two must agree in names and order."""
    from fincommons.contracts import load_contract, spark_schema

    assert spark_schema(load_contract(CONTRACTS["public"])).names == em.PUBLIC_HISTORY_COLUMNS
    assert spark_schema(load_contract(CONTRACTS["main"])).names == em.MAIN_HISTORY_COLUMNS
    assert spark_schema(load_contract(CONTRACTS["compact"])).names == em.COLUMNS


def test_the_tables_are_the_tables_their_contracts_describe(spark, data_lake):
    """Built from every register and a proprietary list, each table is the one
    its contract describes -- columns, types and order, no empty value where
    one is required, one row per key -- and meets its quality rules."""
    from pyspark.sql import functions as F

    from fincommons.contracts import check_quality, load_contract, spark_schema

    write_gleif_level_1(spark, data_lake, ["LEI1", "LEI2", "LEI3", "LEI4", "LEI5", "LEI6"],
                        ["One", "Two", "Three", "Four", "Five", "Six"],
                        ["AT", "DE", "FR", "IT", "ES", "NL"])
    write_gleif_level_2(spark, data_lake, [("LEI5", "LEI1", "IS_ULTIMATELY_CONSOLIDATED_BY"),
                                    ("LEI5", "LEI6", "IS_FUND-MANAGED_BY")])
    write_ccp(data_lake, [("LEI1", "CCP", "EUCCP")])
    write_eiopa(data_lake, ["LEI2"])
    write_iorp(data_lake, ["LEI3"])
    write_ecb_mfi(data_lake, [("LEI4", "Credit Institution")])
    write_ecb_investment_fund(data_lake, ["LEI4", "LEI5"])
    em.update_from_landing_to_bronze(data_lake)
    write_internal(data_lake, pandas.DataFrame(
        {"lei": ["LEI6", None], "internal_id_1": ["007", "008"], "name": ["Six", "Eight"]}))
    # Two days apart, with a change in between, so that the histories hold
    # versions that ended as well as versions in force.
    em.update_silver_entitymasterdata_public(spark, data_lake, day=datetime.date(2026, 10, 1))
    em.update_silver_entitymasterdata(spark, data_lake, day=datetime.date(2026, 10, 1))
    write_internal(data_lake, pandas.DataFrame(
        {"lei": ["LEI6", None], "internal_id_1": ["007", "008"], "name": ["Six", "Nine"]}))
    em.update_silver_entitymasterdata_public(spark, data_lake, day=datetime.date(2026, 11, 1))
    em.update_silver_entitymasterdata(spark, data_lake, day=datetime.date(2026, 11, 1))
    assert em.connect_to_entitymasterdata(spark, data_lake, "main") \
        .where("valid_to IS NOT NULL").count() == 1

    for table, identifier in CONTRACTS.items():
        frame = em.connect_to_entitymasterdata(spark, data_lake, table)
        contract = load_contract(identifier)
        properties = contract["schema"][0]["properties"]

        assert [(f.name, f.dataType) for f in frame.schema] == \
            [(f.name, f.dataType) for f in spark_schema(contract)], table
        for prop in properties:
            if prop.get("required"):
                assert frame.where(F.col(prop["name"]).isNull()).count() == 0, prop["name"]
        key = [p["name"] for p in sorted((p for p in properties if p.get("primaryKey")),
                                         key=lambda p: p["primaryKeyPosition"])]
        assert key == {"public": ["lei", "valid_from"],
                       "main": [em.history.ENTITY_KEY, "valid_from"],
                       "compact": [em.history.ENTITY_KEY]}[table]
        assert frame.groupBy(*key).count().where("count > 1").count() == 0
        assert [r for r in check_quality(frame, contract) if r.passed is False] == [], table


def test_the_public_table_is_dated_by_the_latest_publication_of_gleif(spark, data_lake):
    """Read from the history of fincommons.gleif, the public table has the
    columns of its contract and is dated by the latest publication the
    history applied."""
    from fincommons.contracts import check_quality, load_contract, spark_schema

    write_gleif_history(spark, data_lake, [
        ("20261101-0000", "full", [("LEI1", "One", "AT", "2025-01-01T00:00:00Z")], []),
        ("20261103-0000", "delta",
         [("LEI1", "One Holding", "AT", "2026-11-02T09:00:00Z")], []),
    ])
    write_ccp(data_lake, [])
    write_eiopa(data_lake, ["LEI1"])
    write_iorp(data_lake, [])
    write_ecb_mfi(data_lake, [])
    write_ecb_investment_fund(data_lake, [])
    em.update_from_landing_to_bronze(data_lake)
    em.update_silver_entitymasterdata_public(spark, data_lake)

    frame = em.connect_to_entitymasterdata(spark, data_lake, "public")
    contract = load_contract(CONTRACTS["public"])

    assert [(f.name, f.dataType) for f in frame.schema] == \
        [(f.name, f.dataType) for f in spark_schema(contract)]
    assert [r.ref_date for r in frame.collect()] == [datetime.date(2026, 11, 3)]
    assert [r for r in check_quality(frame, contract) if r.passed is False] == []


# The market identifier codes, from fincommons.gleif
# --------------------------------------------------------------------------


def with_mic_lei(spark, config_path, files):
    """Build the MIC-to-LEI history of fincommons.gleif from ``files``, a dict
    of a day to (lei, mic) pairs."""
    from fincommons.gleif import common as gleif_common
    from fincommons.gleif import mic_lei

    for day, pairs in files.items():
        frame = pandas.DataFrame({"LEI": [p[0] for p in pairs],
                                  "MIC": [p[1] for p in pairs]})
        path = os.path.join(gleif_common.path_landing_mic_lei(config_path),
                            f"LEI-MIC-{day}.zip")
        with open(path, "wb") as f:
            f.write(zipped_csv("lei-mic.csv", frame))
        mic_lei.import_mic_lei_file(config_path, path)
    mic_lei.write_mic_lei_history(spark, config_path)


def with_gleif_mapping(spark, config_path, name, files):
    """Build the history of one of fincommons.gleif's mappings from ``files``,
    a dict of a day to (lei, code) pairs."""
    from fincommons.gleif import common as gleif_common
    from fincommons.gleif import mapping

    found = mapping.as_mapping(name)
    folder = gleif_common.path_landing_mapping(config_path, found.table)
    os.makedirs(folder, exist_ok=True)
    for day, pairs in files.items():
        frame = pandas.DataFrame({"LEI": [p[0] for p in pairs],
                                  found.source_code: [p[1] for p in pairs]})
        path = os.path.join(folder, f"{found.file_prefix}-{day}.zip")
        with open(path, "wb") as f:
            f.write(zipped_csv("mapping.csv", frame))
        mapping.import_mapping_file(config_path, name, path)
    mapping.write_mapping_history(spark, config_path, name)


def test_an_entity_is_given_its_bics_and_its_permid(spark, data_lake):
    """A bank holds a BIC per branch, so ``bic`` is a sorted list; an LEI has
    one PermID, the smallest by number where GLEIF links two."""
    with_gleif_mapping(spark, data_lake, "bic", {"20261127": [
        ("LEI1", "BANKATWWXXX"), ("lei1", "bankatww123"), ("LEI2", "BANKATWWXXX"),
        ("LEI9", "NOTKNOWNXXX")]})
    with_gleif_mapping(spark, data_lake, "permid", {"20261214": [
        ("LEI1", "5000000010"), ("LEI1", "900000001"), ("LEI2", "4295")]})
    populated(spark, data_lake, leis=["LEI1", "LEI2", "LEI3"])

    em.update_silver_entitymasterdata_public(spark, data_lake)
    frame = public(spark, data_lake)

    assert list(entity(frame, "LEI1").bic) == ["BANKATWW123", "BANKATWWXXX"]
    # A BIC linked to two LEIs is given to both.
    assert list(entity(frame, "LEI2").bic) == ["BANKATWWXXX"]
    assert entity(frame, "LEI3").bic is None
    assert entity(frame, "LEI1").permid == "900000001"
    assert entity(frame, "LEI2").permid == "4295"
    assert pandas.isna(entity(frame, "LEI3").permid)
    assert sorted(frame.lei) == ["LEI1", "LEI2", "LEI3"]


def test_the_bics_of_a_day_are_those_gleif_linked_then(spark, data_lake):
    with_gleif_mapping(spark, data_lake, "bic", {
        "20261030": [("LEI1", "BANKATWWXXX")],
        "20261127": [("LEI2", "BANKATWWXXX")]})
    populated(spark, data_lake, leis=["LEI1", "LEI2"])

    entities, _ = em.entities_as_of(spark, data_lake, datetime.date(2026, 11, 10))

    assert {r.lei: r.bic for r in entities.collect()} == \
        {"LEI1": ["BANKATWWXXX"], "LEI2": None}


def test_the_table_is_built_without_the_bic_and_permid_histories(
        spark, data_lake, caplog):
    populated(spark, data_lake, leis=["LEI1"])

    with caplog.at_level(logging.WARNING, logger="fincommons"):
        em.update_silver_entitymasterdata_public(spark, data_lake)

    row = entity(public(spark, data_lake), "LEI1")
    assert row.bic is None and pandas.isna(row.permid)
    assert any("BIC-to-LEI history" in r.getMessage() for r in caplog.records)
    assert any("PermID-to-LEI history" in r.getMessage() for r in caplog.records)


def test_a_history_written_before_the_bics_is_carried_forward(spark, data_lake):
    """A history written by fincommons 0.12 lacks ``bic`` and ``permid``. It
    is carried forward with them empty, and only an entity they say something
    about begins a new version."""
    from fincommons.addressing import read_delta, write_delta
    from fincommons.entitymasterdata import common as em_common

    populated(spark, data_lake, leis=["LEI1", "LEI2"])
    em.update_silver_entitymasterdata_public(spark, data_lake, datetime.date(2026, 11, 16))
    ref = em_common.ref_silver_public(data_lake)
    old = read_delta(spark, ref).drop("bic", "permid")
    write_delta(old, ref, mode="overwrite", options={"overwriteSchema": "true"})

    with_gleif_mapping(spark, data_lake, "permid", {"20261116": [("LEI1", "4295")]})
    em.update_silver_entitymasterdata_public(spark, data_lake, datetime.date(2026, 11, 17))

    table = read_delta(spark, ref)
    assert {"bic", "permid"} <= set(table.columns)
    versions = sorted((r.lei, str(r.valid_from), r.permid) for r in table.collect())
    assert versions == [("LEI1", "2026-11-16", None), ("LEI1", "2026-11-17", "4295"),
                        ("LEI2", "2026-11-16", None)]


def test_the_main_table_is_built_on_a_public_history_written_before_the_bics(
        spark, data_lake):
    """The proprietary list taken in on the day, after an upgrade from 0.12:
    the public history lacks ``bic`` and ``permid`` until a day is applied to
    it, and is read with them empty rather than failing."""
    from fincommons.addressing import read_delta, write_delta
    from fincommons.entitymasterdata import common as em_common

    day = datetime.date(2026, 11, 16)
    populated(spark, data_lake, leis=["LEI1"])
    em.update_silver_entitymasterdata_public(spark, data_lake, day)
    ref = em_common.ref_silver_public(data_lake)
    old = read_delta(spark, ref).drop("bic", "permid")
    write_delta(old, ref, mode="overwrite", options={"overwriteSchema": "true"})

    em.update_silver_entitymasterdata(spark, data_lake, day=day)

    row = entity(main(spark, data_lake), "LEI1")
    assert row.bic is None and pandas.isna(row.permid)


def test_an_entity_is_given_every_market_it_operates(spark, data_lake):
    """An operator runs a MIC per market and per segment, so the column is a
    list, sorted so that it is the same on every run."""
    with_mic_lei(spark, data_lake, {"20261116": [
        ("LEI1", "XWBO"), ("lei1 ", "wbah"), ("LEI9", "XNOT")]})
    populated(spark, data_lake, leis=["LEI1", "LEI2"])

    em.update_silver_entitymasterdata_public(spark, data_lake)
    frame = public(spark, data_lake)

    assert list(entity(frame, "LEI1").mic) == ["WBAH", "XWBO"]
    assert entity(frame, "LEI2").mic is None
    # A MIC whose LEI GLEIF Level 1 does not know adds no entity.
    assert sorted(frame.lei) == ["LEI1", "LEI2"]


def test_the_mics_are_those_gleif_links_to_the_lei_now(spark, data_lake):
    with_mic_lei(spark, data_lake, {"20261109": [("LEI1", "XWBO"), ("LEI1", "XOLD")],
                                    "20261116": [("LEI1", "XWBO"), ("LEI2", "XOLD")]})
    populated(spark, data_lake, leis=["LEI1", "LEI2"])

    em.update_silver_entitymasterdata_public(spark, data_lake)
    frame = public(spark, data_lake)

    assert list(entity(frame, "LEI1").mic) == ["XWBO"]
    assert list(entity(frame, "LEI2").mic) == ["XOLD"]


def test_the_mics_of_a_day_are_those_gleif_linked_then(spark, data_lake):
    with_mic_lei(spark, data_lake, {"20261109": [("LEI1", "XOLD")],
                                    "20261116": [("LEI2", "XOLD")]})
    populated(spark, data_lake, leis=["LEI1", "LEI2"])

    entities, _ = em.entities_as_of(spark, data_lake, datetime.date(2026, 11, 10))

    assert {r.lei: r.mic for r in entities.collect()} == {"LEI1": ["XOLD"], "LEI2": None}


def test_the_table_is_built_without_the_mic_lei_history(spark, data_lake, caplog):
    populated(spark, data_lake, leis=["LEI1"])

    with caplog.at_level(logging.WARNING, logger="fincommons"):
        em.update_silver_entitymasterdata_public(spark, data_lake)

    assert entity(public(spark, data_lake), "LEI1").mic is None
    assert any("MIC-to-LEI history" in r.getMessage() for r in caplog.records)


def test_an_entity_the_internal_list_describes_keeps_its_mics(spark, data_lake):
    """The MICs are GLEIF's identifier for a market, not a description of the
    entity the proprietary list could state otherwise."""
    with_mic_lei(spark, data_lake, {"20261116": [("LEI1", "XWBO"), ("LEI2", "XFRA")]})
    populated(spark, data_lake, leis=["LEI1", "LEI2"])
    em.update_silver_entitymasterdata_public(spark, data_lake)
    write_internal(data_lake, pandas.DataFrame(
        {"lei": ["LEI1", None], "internal_id_1": ["A1", "A2"],
         "name": ["As we call it", "No LEI"]}))

    em.update_silver_entitymasterdata(spark, data_lake)
    frame = main(spark, data_lake)

    assert list(entity(frame, "LEI1").mic) == ["XWBO"]
    assert entity(frame, "LEI1")["name"] == "As we call it"
    assert list(entity(frame, "LEI2").mic) == ["XFRA"]
    assert frame[frame.lei.isna()].mic.isna().all()


def test_a_mic_column_in_the_internal_list_is_refused(spark, built):
    write_internal(built, pandas.DataFrame({"lei": ["LEI1"], "MIC": ["XWBO"]}))

    with pytest.raises(ValueError, match="does not have"):
        em.update_silver_entitymasterdata(spark, built)


# The histories and the compact table
# --------------------------------------------------------------------------


def versions_of(spark, config_path, table, key, column="sector"):
    """The versions of one key of a history, oldest first, as (value, from, to)."""
    frame = em.connect_to_entitymasterdata(spark, config_path, table)
    name = "lei" if table == "public" else em.history.ENTITY_KEY
    return [(r[column], r.valid_from, r.valid_to)
            for r in frame.where(frame[name] == key).orderBy("valid_from").collect()]


def registers_on_two_days(spark, config_path):
    """LEI1 an insurer from 1 November 2026, LEI2 an MFI throughout."""
    write_gleif_level_1(spark, config_path, ["LEI1", "LEI2"], ["One", "Two"], ["AT", "DE"])
    write_gleif_level_2(spark, config_path, [])
    write_ccp(config_path, [])
    write_eiopa(config_path, [], file_name="20261001.xlsx")
    write_eiopa(config_path, ["LEI1"], file_name="20261101.xlsx")
    write_iorp(config_path, [])
    write_ecb_mfi(config_path, [("LEI2", "Credit Institution")])
    write_ecb_investment_fund(config_path, [])
    em.update_from_landing_to_bronze(config_path)


OCT, NOV = datetime.date(2026, 10, 1), datetime.date(2026, 11, 1)


@pytest.fixture
def built_in_october(spark, data_lake):
    """A public history begun on 1 October 2026, from the public sources alone."""
    populated(spark, data_lake, leis=["LEI1", "LEI2"])
    em.update_silver_entitymasterdata_public(spark, data_lake, day=OCT)
    return data_lake


def test_the_public_history_records_what_changed_from_one_day_to_the_next(spark, data_lake):
    registers_on_two_days(spark, data_lake)

    em.update_silver_entitymasterdata_public(spark, data_lake, day=OCT)
    em.update_silver_entitymasterdata_public(spark, data_lake, day=NOV)

    assert versions_of(spark, data_lake, "public", "LEI1") == [
        (None, OCT, datetime.date(2026, 10, 31)), ("INUN", NOV, None)]
    assert versions_of(spark, data_lake, "public", "LEI2") == [("CDTI", OCT, None)]


def test_the_history_is_rebuilt_from_every_snapshot_of_the_bronze_layer(spark, data_lake):
    registers_on_two_days(spark, data_lake)

    steps = em.rebuild_entitymasterdata_history(spark, data_lake)

    assert [s["day"] for s in steps] == sorted(em.history_days(data_lake))
    assert NOV in [s["day"] for s in steps]
    assert [v[0] for v in versions_of(spark, data_lake, "public", "LEI1")] == [None, "INUN"]
    on_oct = em.entities_on(spark, data_lake, datetime.date(2026, 10, 15), "public")
    assert {r.lei: r.sector for r in on_oct.collect()} == {"LEI1": None, "LEI2": "CDTI"}


def test_a_rebuild_replaces_the_history_there_was(spark, data_lake):
    registers_on_two_days(spark, data_lake)
    em.update_silver_entitymasterdata_public(spark, data_lake, day=datetime.date(2026, 12, 1))

    em.rebuild_entitymasterdata_history(spark, data_lake)

    assert em.applied_day(spark, em.ref_silver_public(data_lake), "public") == \
        max(em.history_days(data_lake))
    assert versions_of(spark, data_lake, "public", "LEI2")[0][1] == min(em.history_days(data_lake))


def test_a_rebuild_that_stopped_is_continued_with_the_remaining_days(spark, data_lake):
    """The second run is given the days the first did not reach, and carries
    the history on from where it stopped rather than beginning it again."""
    registers_on_two_days(spark, data_lake)
    days = sorted(em.history_days(data_lake))
    first, rest = [d for d in days if d < NOV], [d for d in days if d >= NOV]

    em.rebuild_entitymasterdata_history(spark, data_lake, days=first)
    em.rebuild_entitymasterdata_history(spark, data_lake, days=rest)

    assert versions_of(spark, data_lake, "public", "LEI2")[0][1] == days[0]
    assert [v[0] for v in versions_of(spark, data_lake, "public", "LEI1")] == [None, "INUN"]


def test_a_rebuild_overtaken_by_an_update_is_refused_rather_than_cut_short(
        spark, data_lake):
    """An update applied today after the rebuild stopped; re-run with the days
    it had left, the rebuild would begin the history again from them and
    drop everything before."""
    registers_on_two_days(spark, data_lake)
    days = sorted(em.history_days(data_lake))
    em.rebuild_entitymasterdata_history(spark, data_lake, days=[d for d in days if d < NOV])
    em.update_silver_entitymasterdata_public(spark, data_lake, day=datetime.date(2026, 12, 1))

    with pytest.raises(ValueError, match="dropping what came before"):
        em.rebuild_entitymasterdata_history(spark, data_lake, days=[d for d in days if d >= NOV])
    assert versions_of(spark, data_lake, "public", "LEI2")[0][1] == days[0]


def test_what_the_history_held_on_a_day_is_what_the_snapshots_combine_into(spark, data_lake):
    registers_on_two_days(spark, data_lake)
    em.rebuild_entitymasterdata_history(spark, data_lake)
    stated = [c for c in em.PUBLIC_COLUMNS if c != "ref_date"]

    for day in (datetime.date(2026, 10, 15), datetime.date(2026, 11, 15)):
        recorded = em.entities_on(spark, data_lake, day, "public").select(*stated)
        combined, _ = em.entities_as_of(spark, data_lake, day)
        assert rows_of(recorded) == rows_of(combined.select(*stated)), day


def test_a_day_before_the_last_one_applied_is_refused(spark, data_lake):
    registers_on_two_days(spark, data_lake)
    em.update_silver_entitymasterdata_public(spark, data_lake, day=NOV)

    with pytest.raises(ValueError, match="before the last one applied"):
        em.update_silver_entitymasterdata_public(spark, data_lake, day=OCT)


def test_the_list_corrected_on_the_day_replaces_what_the_day_recorded(spark, built_in_october):
    write_internal(built_in_october, pandas.DataFrame(
        {"lei": ["LEI1"], "internal_id_1": ["A1"], "sector": ["CDTI"]}))
    em.update_silver_entitymasterdata(spark, built_in_october, day=NOV)
    write_internal(built_in_october, pandas.DataFrame(
        {"lei": ["LEI1"], "internal_id_1": ["A1"], "sector": ["OFI"]}))
    em.update_silver_entitymasterdata(spark, built_in_october, day=NOV)

    assert versions_of(spark, built_in_october, "main", "LEI1") == [("OFI", NOV, None)]


def test_the_list_changed_on_a_later_day_begins_a_version(spark, built_in_october):
    later = datetime.date(2026, 11, 20)
    write_internal(built_in_october, pandas.DataFrame(
        {"lei": ["LEI1"], "internal_id_1": ["A1"], "sector": ["CDTI"]}))
    em.update_silver_entitymasterdata(spark, built_in_october, day=NOV)
    write_internal(built_in_october, pandas.DataFrame(
        {"lei": ["LEI1"], "internal_id_1": ["A1"], "sector": ["OFI"]}))
    em.update_silver_entitymasterdata(spark, built_in_october, day=later)

    assert versions_of(spark, built_in_october, "main", "LEI1") == [
        ("CDTI", NOV, datetime.date(2026, 11, 19)), ("OFI", later, None)]
    assert entity(main(spark, built_in_october), "LEI1").sector == "OFI"


def test_an_entity_taken_off_the_list_ends_and_leaves_compact(spark, built_in_october):
    later = datetime.date(2026, 11, 20)
    path = write_internal(built_in_october, pandas.DataFrame(
        {"lei": [None], "internal_id_1": ["A1"], "name": ["One"]}))
    em.update_silver_entitymasterdata(spark, built_in_october, day=NOV)
    os.remove(path)
    em.update_silver_entitymasterdata(spark, built_in_october, day=later)

    assert versions_of(spark, built_in_october, "main", "A1", "name") == [
        ("One", NOV, datetime.date(2026, 11, 19))]
    assert main(spark, built_in_october).lei.notna().all()
    held = em.entities_on(spark, built_in_october, NOV)
    assert held.where(held[em.history.ENTITY_KEY] == "A1").count() == 1


def test_compact_is_the_versions_in_force(spark, built):
    em.update_silver_entitymasterdata(spark, built)

    compact = em.connect_to_entitymasterdata(spark, built)
    current = em.history.current_records(em.connect_to_entitymasterdata(spark, built, "main"))

    assert compact.columns == em.COLUMNS
    assert sorted(r.lei for r in compact.collect()) == sorted(r.lei for r in current.collect())
    assert sorted(r.id for r in compact.collect()) == \
        sorted(r.id for r in current.collect())


@pytest.mark.parametrize("name", ["entity_key", "id"])
def test_a_history_with_a_former_key_is_carried_on_under_id(spark, built, name):
    """fincommons before 0.15 called the key of main entity_key, and before
    0.16 began one taken from internal_id_1 with internal:. The table is read
    with the key as it is now, and the next update writes it so, every version
    and its dates as they were."""
    from pyspark.sql import functions

    write_internal(built, pandas.DataFrame(
        {"lei": [None], "internal_id_1": ["A1"], "name": ["Ours"]}))
    first, second = datetime.date.today(), datetime.date.today() + datetime.timedelta(days=1)
    em.update_silver_entitymasterdata(spark, built, day=first)
    path = em.common.ref_silver_main(built).path
    tag = em.silver.commit_tag("main", first)
    stored = spark.read.format("delta").load(path)
    versions = sorted(map(tuple, stored.collect()), key=str)
    former = stored.withColumn("id", functions.expr(
        "if(lei is null, concat('internal:', internal_id_1), id)"))
    if name != "id":
        former = former.withColumnRenamed("id", name)
    former = spark.createDataFrame(former.collect(), former.schema)
    assert former.where(f"{name} = 'internal:A1'").count() == 1
    former.write.format("delta").mode("overwrite") \
        .option("overwriteSchema", "true").option("userMetadata", tag).save(path)

    assert em.entities_on(spark, built, first).where("id = 'A1'").count() == 1
    em.update_silver_entitymasterdata(spark, built, day=second)

    after = spark.read.format("delta").load(path)
    assert after.columns == em.MAIN_HISTORY_COLUMNS
    assert sorted(map(tuple, after.collect()), key=str) == versions
    assert em.connect_to_entitymasterdata(spark, built).columns == em.COLUMNS


@pytest.mark.parametrize("table", ["public", "main"])
def test_the_subsector_gleif_leaves_a_history_without_a_new_version(spark, data_lake, table):
    """fincommons before 0.16 gave a fund only GLEIF names the subsector
    GLEIF. The table is read without it, and the next update writes it so,
    every version, its hash and its dates as if it had never been there."""
    from pyspark.sql import functions

    write_gleif_level_1(spark, data_lake, ["LEI1", "LEI2"], ["Fund", "Company"],
                        ["KY", "AT"], category=["FUND", "GENERAL"])
    write_gleif_level_2(spark, data_lake, [])
    first, second = datetime.date.today(), datetime.date.today() + datetime.timedelta(days=1)
    em.update_silver_entitymasterdata_public(spark, data_lake)
    em.update_silver_entitymasterdata(spark, data_lake, day=first)
    ref = {"public": em.common.ref_silver_public, "main": em.common.ref_silver_main}[table](data_lake)
    clean = spark.read.format("delta").load(ref.path)
    # The rows as they are now: the frame would follow the table as it is rewritten.
    clean = spark.createDataFrame(clean.collect(), clean.schema)
    versions = sorted(map(tuple, clean.collect()), key=str)
    keys = em.history.KEYS[table]
    old = clean.withColumn(
        "subsector", functions.when(functions.col("sector") == "IF", "GLEIF"))
    old = old.withColumn("record_hash", em.history.record_hash(old, keys))
    assert sorted(map(tuple, old.collect()), key=str) != versions
    old.write.format("delta").mode("overwrite") \
        .option("userMetadata", em.silver.commit_tag(table, first)).save(ref.path)

    assert sorted(map(tuple, em.history_frame(spark, data_lake, table).collect()),
                  key=str) == versions
    build = clean.drop(*em.history.BOOKKEEPING)
    step = em.silver.apply_day(spark, ref, table, build, second)

    assert (step["began"], step["closed"]) == (0, 0)
    assert sorted(map(tuple, spark.read.format("delta").load(ref.path).collect()),
                  key=str) == versions


def test_the_main_history_cannot_begin_before_the_public_one(spark, built):
    with pytest.raises(ValueError, match="public history begins"):
        em.update_silver_entitymasterdata(spark, built, day=datetime.date(2000, 1, 1))


def test_an_internal_identifier_in_the_form_of_an_lei_is_refused_without_an_lei(spark, built):
    """The entity would be known by it beside the LEIs of the others."""
    like = "5299009N55YRQC69CN08"
    write_internal(built, pandas.DataFrame(
        {"lei": [None], "internal_id_1": [like], "name": ["Ours"]}))

    with pytest.raises(ValueError, match=f"form of an LEI, among them {like}"):
        em.update_silver_entitymasterdata(spark, built)


def test_an_internal_entity_with_neither_an_lei_nor_an_identifier_is_refused(spark, built):
    write_internal(built, pandas.DataFrame(
        {"lei": [None], "internal_id_1": [None], "name": ["Nobody"]}))

    with pytest.raises(ValueError, match="neither an LEI nor an internal_id_1"):
        em.update_silver_entitymasterdata(spark, built)


def test_two_internal_entities_without_an_lei_may_not_share_an_identifier(spark, built):
    write_internal(built, pandas.DataFrame(
        {"lei": [None, None], "internal_id_1": ["A1", "A1 "], "name": ["One", "Two"]}))

    with pytest.raises(ValueError, match="more than one entity without an LEI.*internal_id_1 A1"):
        em.update_silver_entitymasterdata(spark, built)


@pytest.mark.parametrize("column", em.INTERNAL_ID_COLUMNS)
def test_an_internal_identifier_given_to_two_leis_is_refused(spark, built, column):
    """Which of the two LEIs the identifier stands for is the organisation's to
    say; the table would otherwise give it two ids."""
    write_internal(built, pandas.DataFrame(
        {"lei": ["LEI1", "LEI2"], column: ["A1", " A1"], "name": ["One", "Two"]}))

    with pytest.raises(ValueError, match=f"more than one LEI.*{column} A1: LEI1, LEI2"):
        em.update_silver_entitymasterdata(spark, built)


def test_an_internal_identifier_other_than_the_first_is_not_shared_without_an_lei(spark, built):
    write_internal(built, pandas.DataFrame(
        {"lei": [None, None], "internal_id_1": ["A1", "A2"], "internal_id_3": ["C", "C"]}))

    with pytest.raises(ValueError, match="more than one entity without an LEI.*internal_id_3 C"):
        em.update_silver_entitymasterdata(spark, built)


def test_an_entity_listed_with_and_without_its_lei_is_one_entity(spark, built):
    """The row with the LEI describes it, and takes over the identifiers only
    the others hold, so that none of them is lost. The rows are joined through
    any of the four columns, and through one another."""
    write_internal(built, pandas.DataFrame({
        "lei": ["LEI1", None, None, None],
        "internal_id_1": ["A1", "A1 ", "A1", "B1"],
        "internal_id_2": [None, "X", None, None],
        "internal_id_3": [None, None, "Y", None],
        "name": ["One", "One without", "One again", "Other"],
        "sector": [None, "CDTI", None, None]}))

    em.update_silver_entitymasterdata(spark, built)
    frame = main(spark, built)

    one = frame[frame.internal_id_1 == "A1"]
    assert list(one.lei) == ["LEI1"]
    assert list(one["name"]) == ["One"] and one.sector.isna().all()
    assert (one.iloc[0].internal_id_2, one.iloc[0].internal_id_3) == ("X", "Y")
    assert sorted(frame.lei.dropna()) == ["LEI1", "LEI2"]
    assert list(frame[frame.lei.isna()].internal_id_1) == ["B1"]


def test_rows_joined_by_an_identifier_may_not_disagree_on_another(spark, built):
    """A fund that shares its second identifier with its manager is not its
    manager: merging them would lose the identifier one of them is known by."""
    write_internal(built, pandas.DataFrame(
        {"lei": ["LEI1", None], "internal_id_1": ["A1", "A2"], "internal_id_2": ["G", "G"]}))

    with pytest.raises(ValueError, match="disagree on another.*internal_id_2 G: internal_id_1 A1, A2"):
        em.update_silver_entitymasterdata(spark, built)


def test_rows_joined_only_through_a_third_row_may_not_hold_two_leis(spark, built):
    write_internal(built, pandas.DataFrame(
        {"lei": ["LEI1", "LEI2", None], "internal_id_1": ["A1", None, "A1"],
         "internal_id_2": [None, "X", "X"]}))

    with pytest.raises(ValueError, match="more than one LEI.*internal_id_1 A1, internal_id_2 X: LEI1, LEI2"):
        em.update_silver_entitymasterdata(spark, built)


def test_the_same_code_in_two_identifier_columns_is_no_duplicate(spark, built):
    """Each column is a system of identifiers of its own, and an empty one
    stands for no entity."""
    write_internal(built, pandas.DataFrame(
        {"lei": ["LEI1", "LEI2"], "internal_id_1": ["7", "8"], "internal_id_2": ["8", "7"],
         "internal_id_3": [" ", " "]}))

    em.update_silver_entitymasterdata(spark, built)
    frame = main(spark, built)

    assert entity(frame, "LEI1").internal_id_2 == "8"
    assert frame.internal_id_3.isna().all()


def test_an_entity_given_its_lei_later_stands_in_compact_once(spark, built):
    write_internal(built, pandas.DataFrame(
        {"lei": [None], "internal_id_1": ["A1"], "name": ["One"]}))
    today = datetime.date.today()
    em.update_silver_entitymasterdata(spark, built, day=today)
    write_internal(built, pandas.DataFrame(
        {"lei": ["LEI1", None], "internal_id_1": ["A1", "A1"], "name": ["One", "One"]}))
    em.update_silver_entitymasterdata(spark, built, day=today + datetime.timedelta(days=1))

    frame = main(spark, built)

    assert list(frame[frame.internal_id_1 == "A1"].lei) == ["LEI1"]


@pytest.mark.parametrize("table", ["public", "main"])
@pytest.mark.parametrize("file_format", ["parquet", "delta"])
def test_a_table_written_before_the_history_is_refused(spark, data_lake, table, file_format):
    """Begun over the table of one row per entity, the history would begin
    today and say nothing of the snapshots the Bronze layer still holds."""
    from fincommons.entitymasterdata import common

    populated(spark, data_lake)
    old = spark.createDataFrame([("LEI1", "One")], "lei string, name string")
    common.write_silver(old, common.TABLES[table](data_lake), file_format=file_format)

    update = {"public": em.update_silver_entitymasterdata_public,
              "main": em.update_silver_entitymasterdata}[table]
    with pytest.raises(ValueError, match="Move it aside"):
        update(spark, data_lake)


def test_the_history_is_a_delta_table_whatever_compact_is(spark, built):
    em.update_silver_entitymasterdata(spark, built, file_format="parquet")

    for path in [em.path_silver_public(built), em.path_silver_main(built)]:
        assert os.path.isdir(os.path.join(path, "_delta_log"))
    assert not os.path.isdir(os.path.join(em.path_silver_compact(built), "_delta_log"))


def test_each_day_applied_is_named_by_its_commit(spark, data_lake):
    from fincommons.addressing import delta_table

    registers_on_two_days(spark, data_lake)
    em.update_silver_entitymasterdata_public(spark, data_lake, day=OCT)
    em.update_silver_entitymasterdata_public(spark, data_lake, day=NOV)

    tags = [r.userMetadata for r in delta_table(spark, em.ref_silver_public(data_lake))
            .history().orderBy("version").collect()]
    assert tags == ["entitymasterdata-silver-public:2026-10-01",
                    "entitymasterdata-silver-public:2026-11-01"]


# Registrations that have ended
# --------------------------------------------------------------------------


def test_an_insurer_whose_registration_has_ended_is_none(spark):
    """EIOPA keeps an undertaking on its register after its registration has
    ended; read as one still registered, a quarter of the insurers were none."""
    home, abroad = "Domestic undertaking", "EEA FPS"
    leis = {name: f"{name:X<18}00" for name in ("OPEN", "ENDED", "LATER", "MOVED", "STALE", "BRANCH", "ODD")}
    rows = [
        ("OPEN", home, None), ("OPEN", abroad, "2020-01-01"),
        ("ENDED", home, "2016-05-01"), ("ENDED", home, "2026-12-23"),
        ("LATER", home, "2026-12-24"),
        ("MOVED", home, "2016-05-01"), ("MOVED", home, None),
        ("STALE", home, "2016-05-01"), ("STALE", abroad, None),
        ("BRANCH", abroad, None),
        ("ODD", home, "soon"),
    ]
    register = spark.createDataFrame(
        [(leis[name], status, end, "2026-12-23") for name, status, end in rows],
        "LEI string, `Cross border status` string, `Registration end date` string, REFDT string")

    found = em.normalise_eiopa_insurance_undertaking(register).collect()

    assert {row.lei for row in found} == {leis[n] for n in ("OPEN", "LATER", "MOVED", "BRANCH", "ODD")}
    assert {row.sector for row in found} == {"INUN"}


def test_a_pension_fund_whose_registration_has_ended_is_none(spark):
    register = spark.createDataFrame(
        [("A" * 18 + "00", None, "2026-12-23"), ("B" * 18 + "00", "2024-12-31", "2026-12-23")],
        "LEI string, `Registration End Date` string, REFDT string")

    found = em.normalise_eiopa_iorp(register).collect()

    assert [(row.lei, row.sector) for row in found] == [("A" * 18 + "00", "ORPI")]
