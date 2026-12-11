"""The configuration file may say which format a new Silver table is written in.

``format`` is read under the top-level ``storage`` key, in a data set's section
and in a layer's mapping, the most specific winning. It is a default: the
caller's argument and a table already on disk come first, and a table in the
catalogue is Delta whatever the file says.
"""

from __future__ import annotations

import os

import pytest
import yaml

from fincommons import storage
from fincommons.addressing import TableRef, resolve


def configuration(tmp_path, document):
    path = tmp_path / "paths.yaml"
    path.write_text(yaml.safe_dump(document), encoding="utf-8")
    return str(path)


def silver(tmp_path, **mapping):
    return {"path": str(tmp_path / "silver"), **mapping}


def test_without_the_key_a_new_table_at_a_path_is_parquet(tmp_path):
    config = configuration(tmp_path, {"exchangerate": {"silver": str(tmp_path / "silver")}})
    ref = resolve(config, "exchangerate", "silver", "main")
    assert ref.format is None
    assert storage.silver_format(ref) == "parquet"


def test_the_storage_section_sets_the_format_of_the_whole_lake(tmp_path):
    config = configuration(tmp_path, {"storage": {"format": "delta"},
                                      "exchangerate": {"silver": str(tmp_path / "silver")}})
    assert storage.silver_format(resolve(config, "exchangerate", "silver", "main")) == "delta"


def test_the_most_specific_setting_wins(tmp_path):
    config = configuration(tmp_path, {
        "storage": {"format": "delta"},
        "exchangerate": {"format": "parquet", "silver": silver(tmp_path)},
        "firds": {"format": "parquet", "silver": silver(tmp_path, format="delta")},
        "gleif": {"silver": str(tmp_path / "gleif")},
    })
    assert resolve(config, "exchangerate", "silver", "main").format == "parquet"
    assert resolve(config, "firds", "silver", "main").format == "delta"
    assert resolve(config, "gleif", "silver", "main").format == "delta"


def test_the_callers_format_wins_over_the_configuration(tmp_path):
    config = configuration(tmp_path, {"storage": {"format": "delta"},
                                      "exchangerate": {"silver": str(tmp_path / "silver")}})
    ref = resolve(config, "exchangerate", "silver", "main")
    assert storage.silver_format(ref, "parquet") == "parquet"


def test_a_table_on_disk_keeps_its_format_whatever_the_configuration_says(tmp_path):
    table = tmp_path / "silver" / "main"
    os.makedirs(table)
    (table / "part-0.parquet").write_bytes(b"")
    config = configuration(tmp_path, {"storage": {"format": "delta"},
                                      "exchangerate": {"silver": str(tmp_path / "silver")}})
    assert storage.silver_format(resolve(config, "exchangerate", "silver", "main")) == "parquet"


def test_a_table_in_the_catalogue_is_delta_whatever_the_lake_asks_for(tmp_path):
    config = configuration(tmp_path, {"storage": {"format": "parquet"},
                                      "exchangerate": {"format": "parquet",
                                                       "silver": {"table": "fincommons.exchangerate"}}})
    ref = resolve(config, "exchangerate", "silver", "main")
    assert ref.format is None
    assert storage.silver_format(ref) == "delta"


def test_parquet_asked_of_a_catalogue_layer_itself_is_refused(tmp_path):
    config = configuration(tmp_path, {"exchangerate": {
        "silver": {"table": "fincommons.exchangerate", "format": "parquet"}}})
    with pytest.raises(ValueError, match="catalogue table"):
        resolve(config, "exchangerate", "silver", "main")


@pytest.mark.parametrize("document", [
    {"storage": {"format": "csv"}},
    {"exchangerate": {"format": "Delta"}},
    {"exchangerate": {"silver": {"format": "orc"}}},
])
def test_an_unknown_format_is_refused_naming_where_it_was_set(tmp_path, document):
    document = {**document}
    section = document.setdefault("exchangerate", {})
    section.setdefault("silver", {})
    if isinstance(section["silver"], dict):
        section["silver"].setdefault("path", str(tmp_path / "silver"))
    config = configuration(tmp_path, document)
    with pytest.raises(ValueError, match="storage format"):
        resolve(config, "exchangerate", "silver", "main")


def test_a_storage_section_that_is_no_mapping_is_refused(tmp_path):
    config = configuration(tmp_path, {"storage": "delta",
                                      "exchangerate": {"silver": str(tmp_path / "silver")}})
    with pytest.raises(TypeError, match="'storage' section"):
        resolve(config, "exchangerate", "silver", "main")


def test_a_reference_with_an_unknown_format_is_refused():
    with pytest.raises(ValueError, match="storage format"):
        TableRef(path="/lake/table", format="csv")
