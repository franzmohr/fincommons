"""Tests of the anonymisation of a column for a report.

What is pinned here is what a report relies on: no name is left in the column,
an entity has one name in every table, nothing else changes, the numbers do
not follow the alphabet or the table, and a report rendered again can keep
its names.
"""

from __future__ import annotations

import pandas
import pytest

from fincommons.anonymisation import anonymise

ROWS = [("LEI1", "LEI2", 1.0), ("LEI2", "LEI1", 2.0), ("LEI1", None, 3.0), ("Bänk", "LEI3", 4.0)]
COLUMNS = ["from_entity", "to_entity", "value"]


def frame():
    return pandas.DataFrame(ROWS, columns=COLUMNS)


def many(n=40):
    return pandas.DataFrame({"name": [f"Name {i:02d}" for i in range(n)]})


def test_an_entity_has_one_name_in_every_column_and_table():
    names = {}
    first = anonymise(frame(), ["from_entity", "to_entity"], label="Bank", names=names)
    second = anonymise(pandas.DataFrame({"lei": ["LEI3", "LEI1", "LEI9"]}), "lei",
                       label="Bank", names=names)

    assert first["from_entity"][0] == first["from_entity"][2] == first["to_entity"][1]
    assert second["lei"].tolist() == [first["to_entity"][3], first["from_entity"][0], "Bank 5"]
    assert set(first["from_entity"]) | set(first["to_entity"].dropna()) == {
        "Bank 1", "Bank 2", "Bank 3", "Bank 4"}
    assert names["LEI1"] == first["from_entity"][0]


def test_the_rest_of_the_table_and_the_table_given_are_unchanged():
    table = frame()

    result = anonymise(table, "to_entity")

    pandas.testing.assert_frame_equal(table, frame())
    assert list(result.columns) == COLUMNS
    assert result[["from_entity", "value"]].equals(table[["from_entity", "value"]])
    assert result["to_entity"].isna().tolist() == [False, False, True, False]


def test_the_names_sort_as_they_count():
    result = anonymise(many(12), "name", label="Fund")

    assert sorted(result["name"]) == [f"Fund {i:02d}" for i in range(1, 13)]


@pytest.mark.parametrize("arguments, wanted", [
    ({}, "Entity 1"), ({"label": "Bank"}, "Bank 1"), ({"label": ""}, "1"), ({"label": None}, "1")])
def test_the_label_may_be_left_out(arguments, wanted):
    assert anonymise(many(1), "name", **arguments)["name"].tolist() == [wanted]


SECTORS = pandas.DataFrame({
    "name": ["A", "B", "C", "D", "A", "E"],
    "sector": ["CDTI", "CDTI", "IF", None, "CDTI", " "]})


def test_a_column_gives_the_label_and_each_label_its_own_numbers():
    """An entity without a sector gets the label of the call."""
    names = {}
    result = anonymise(SECTORS, "name", label_from="sector", names=names)

    assert {names["A"], names["B"]} == {"CDTI 1", "CDTI 2"}
    assert names["C"] == "IF 1"
    assert {names["D"], names["E"]} == {"Entity 1", "Entity 2"}
    assert result["name"][0] == result["name"][4]
    assert result["sector"].equals(SECTORS["sector"])


def test_an_entity_has_one_name_whatever_the_column_says_about_it():
    """The first label in the alphabet is taken, and a name once given stays."""
    names = {}
    table = pandas.DataFrame({"name": ["A", "A", "A"], "sector": [None, "OFI", "CDTI"]})
    first = anonymise(table, "name", label_from="sector", names=names)
    later = anonymise(table[1:2], "name", label_from="sector", names=names)

    assert first["name"].tolist() == ["CDTI 1"] * 3
    assert later["name"].tolist() == ["CDTI 1"]


def test_every_column_has_a_label_column_of_its_own():
    table = pandas.DataFrame({"from": ["A", "B"], "to": ["C", "A"],
                              "from_sector": ["CDTI", "IF"], "to_sector": ["INUN", "CDTI"]})

    result = anonymise(table, ["from", "to"], label_from=["from_sector", "to_sector"])

    assert result[["from", "to"]].values.tolist() == [["CDTI 1", "INUN 1"], ["IF 1", "CDTI 1"]]
    with pytest.raises(ValueError, match="1 columns for the 2 to anonymise"):
        anonymise(table, ["from", "to"], label_from="from_sector")
    with pytest.raises(ValueError, match="Not in the table: sector"):
        anonymise(table, "from", label_from="sector")


def test_a_later_call_gives_no_name_twice():
    """The first call numbered with one digit, the second needs two."""
    names = {}
    anonymise(many(9), "name", names=names)
    anonymise(many(40), "name", names=names)

    assert len(names) == len(set(names.values())) == 40


def test_the_numbers_follow_neither_the_alphabet_nor_the_last_report():
    first, second = (anonymise(many(), "name")["name"].tolist() for _ in range(2))

    assert first != sorted(first)
    assert first != second


def test_a_seed_gives_the_same_names_whatever_the_order_of_the_rows():
    first, second = {}, {}
    anonymise(many(), "name", names=first, seed=7)
    anonymise(many()[::-1], "name", names=second, seed=7)

    assert first == second


@pytest.mark.parametrize("keep", ["LEI1", ["LEI1"], {"LEI1", "not there"}])
def test_a_value_to_keep_is_shown_and_takes_no_number(keep):
    result = anonymise(frame(), "from_entity", label="Bank", keep=keep)

    assert result["from_entity"][0] == result["from_entity"][2] == "LEI1"
    assert {result["from_entity"][1], result["from_entity"][3]} == {"Bank 1", "Bank 2"}


@pytest.mark.parametrize("table, columns, error, message", [
    (frame(), "lei", ValueError, "Not in the table: lei"),
    (frame(), [], ValueError, "No column"),
    ([1, 2], "value", TypeError, "data frame, not list"),
])
def test_what_cannot_be_anonymised_is_refused(table, columns, error, message):
    with pytest.raises(error, match=message):
        anonymise(table, columns)


def test_a_category_becomes_text_without_the_names_it_stood_for():
    """A chart takes its legend from the categories, which would still name them."""
    table = pandas.DataFrame({"name": pandas.Categorical(["A Bank", "B Bank", None])})

    result = anonymise(table, "name")

    assert result["name"].dtype == "string"
    assert set(result["name"].dropna()) == {"Entity 1", "Entity 2"}


def test_spark_and_pandas_give_the_same_table(spark):
    table = spark.createDataFrame(ROWS, "from_entity string, to_entity string, value double")
    names = {}

    result = anonymise(table, COLUMNS[:2], label="Bank", names=names, keep="LEI3", seed=1)
    wanted = anonymise(frame(), COLUMNS[:2], label="Bank", keep="LEI3", seed=1)

    assert result.columns == COLUMNS
    assert result.schema["value"] == table.schema["value"]
    assert set(names) == {"LEI1", "LEI2", "Bänk"}
    assert {r.value: (r.from_entity, r.to_entity) for r in result.collect()} == {
        v: (a, None if pandas.isna(b) else b) for a, b, v in wanted.itertuples(index=False)}


def test_spark_and_pandas_take_the_same_labels(spark):
    table = spark.createDataFrame(
        [("A", "CDTI"), ("B", "CDTI"), ("C", "IF"), ("D", None), ("A", "CDTI"), ("E", " ")],
        "name string, sector string")
    from_spark, from_pandas = {}, {}

    result = anonymise(table, "name", label_from="sector", names=from_spark, seed=3)
    anonymise(SECTORS, "name", label_from="sector", names=from_pandas, seed=3)

    assert from_spark == from_pandas
    assert sorted(r["name"] for r in result.collect()) == sorted(
        from_pandas[n] for n in SECTORS["name"])


def test_a_spark_column_of_any_name_and_type_is_replaced(spark):
    table = spark.createDataFrame([(1, "x"), (2, "y"), (None, "z")], "`a.b` int, other string")

    rows = {r["other"]: r["a.b"] for r in anonymise(table, "a.b").collect()}

    assert {rows["x"], rows["y"]} == {"Entity 1", "Entity 2"} and rows["z"] is None
