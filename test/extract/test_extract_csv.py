import pandas as pd
import pytest

from extract.csv import (
    enforce_schema,
    get_column_type,
    get_column_types,
    load_csv_with_types,
    to_bool,
)
from mario.metadata import Item, Metadata


# ============================================================================
# Test helpers
# ============================================================================

def create_item(name, properties=None):
    item = Item()
    item.name = name

    for key, value in (properties or {}).items():
        item.set_property(key, value)

    return item


def create_metadata(items):
    metadata = Metadata()

    for item in items:
        metadata.add_item(item)

    return metadata


# ============================================================================
# get_column_type
# ============================================================================

@pytest.mark.parametrize(
    "properties,expected",
    [
        ({"format": "INT"}, "Int32"),
        ({"DATA_TYPE": "int"}, "Int32"),
        ({"DATA_TYPE": "float"}, "float64"),
        ({"format": "bigint"}, "Int64"),
        ({"format": "varchar"}, "string"),
        ({"DATA_TYPE": "int", "format": "float"}, "float64"),
        ({"format": "unknown"}, "string"),
        ({}, "string"),
    ],
)
def test_get_column_type(properties, expected):
    item = create_item("col", properties)

    assert get_column_type(item) == expected


def test_get_column_type_logs_warning_for_legacy_attribute(caplog):
    item = create_item("col", {"DATA_TYPE": "int"})

    with caplog.at_level("WARNING"):
        get_column_type(item)

    assert "legacy" in caplog.text


# ============================================================================
# get_column_types
# ============================================================================

def test_get_column_types():
    metadata = create_metadata(
        [
            create_item("id", {"format": "integer"}),
            create_item("value", {"format": "float"}),
            create_item("name", {}),
        ]
    )

    assert get_column_types(metadata) == {
        "id": "Int32",
        "value": "float64",
        "name": "string",
    }


def test_get_column_types_empty():
    assert get_column_types(create_metadata([])) == {}


# ============================================================================
# to_bool
# ============================================================================

@pytest.mark.parametrize(
    "value,expected",
    [
        (True, True),
        (False, False),
        (1, True),
        (0, False),
        (1.0, True),
        (0.0, False),
        ("1", True),
        ("0", False),
        ("1.0", True),
        ("0.0", False),
        ("true", True),
        ("false", False),
        ("TRUE", True),
        ("FALSE", False),
        (" True ", True),
        (" False ", False),
    ],
)
def test_to_bool_valid_values(value, expected):
    assert to_bool(value) == expected


@pytest.mark.parametrize(
    "value",
    [
        None,
        pd.NA,
        float("nan"),
    ],
)
def test_to_bool_null_values(value):
    assert pd.isna(to_bool(value))


@pytest.mark.parametrize(
    "value",
    [
        2,
        -1,
        0.5,
        99,
        "yes",
        "no",
        "random",
        "1.00",
        "0.00",
        "1e0",
        "0e0",
    ],
)
def test_to_bool_invalid_values(value):
    assert pd.isna(to_bool(value))


def test_to_bool_works_with_series():
    series = pd.Series(["1", "0", "true", "false", "bad", None])

    result = series.map(to_bool)

    expected = [True, False, True, False, pd.NA, pd.NA]

    for actual, expected_value in zip(result, expected):
        if pd.isna(expected_value):
            assert pd.isna(actual)
        else:
            assert actual == expected_value


# ============================================================================
# enforce_schema
# ============================================================================

def test_enforce_schema_float():
    df = pd.DataFrame({"value": ["1.5", "2.5", "bad"]})

    result = enforce_schema(df, {"value": "float64"})

    assert str(result["value"].dtype) == "float64"
    assert result["value"].iloc[0] == 1.5
    assert result["value"].iloc[1] == 2.5
    assert pd.isna(result["value"].iloc[2])


def test_enforce_schema_integer():
    df = pd.DataFrame({"value": ["1", "2", "bad"]})

    result = enforce_schema(df, {"value": "Int32"})

    assert str(result["value"].dtype) == "Int32"
    assert result["value"].iloc[0] == 1
    assert result["value"].iloc[1] == 2
    assert pd.isna(result["value"].iloc[2])


def test_enforce_schema_boolean():
    df = pd.DataFrame({"flag": ["true", "false", "bad"]})

    result = enforce_schema(df, {"flag": "boolean"})

    assert str(result["flag"].dtype) == "boolean"
    assert result["flag"].iloc[0] == True
    assert result["flag"].iloc[1] == False
    assert pd.isna(result["flag"].iloc[2])


def test_enforce_schema_datetime():
    df = pd.DataFrame(
        {
            "date": [
                "2024-01-01",
                "invalid",
            ]
        }
    )

    result = enforce_schema(df, {"date": "datetime64[ns]"})

    assert pd.api.types.is_datetime64_any_dtype(result["date"])
    assert result["date"].iloc[0] == pd.Timestamp("2024-01-01")
    assert pd.isna(result["date"].iloc[1])


def test_enforce_schema_string():
    df = pd.DataFrame({"name": [1, 2, None]})

    result = enforce_schema(df, {"name": "string"})

    assert str(result["name"].dtype) == "string"


def test_enforce_schema_ignores_missing_columns():
    df = pd.DataFrame({"a": [1]})

    result = enforce_schema(
        df,
        {
            "a": "Int32",
            "missing": "string",
        },
    )

    assert "missing" not in result.columns


# ============================================================================
# csv_to_df
# ============================================================================

def test_load_csv_with_types_enforces_schema(tmp_path):
    csv_file = tmp_path / "test.csv"

    csv_file.write_text(
        "\n".join(
            [
                "id,name,active,date",
                "1,Alice,true,2024-01-01",
                "bad,Bob,false,invalid",
            ]
        )
    )

    result = load_csv_with_types(
        str(csv_file),
        {
            "id": "Int32",
            "name": "string",
            "active": "boolean",
            "date": "datetime64[ns]",
        },
    )

    assert str(result["id"].dtype) == "Int32"
    assert str(result["name"].dtype) == "string"
    assert str(result["active"].dtype) == "boolean"
    assert pd.api.types.is_datetime64_any_dtype(result["date"])

    assert pd.isna(result["id"].iloc[1])
    assert pd.isna(result["date"].iloc[1])


def test_load_csv_with_types_filters_missing_columns(tmp_path):
    csv_file = tmp_path / "test.csv"

    csv_file.write_text(
        "\n".join(
            [
                "id,name",
                "1,Alice",
            ]
        )
    )

    result = load_csv_with_types(
        str(csv_file),
        {
            "id": "Int32",
            "name": "string",
            "missing": "float64",
        },
    )

    assert list(result.columns) == ["id", "name"]


def test_load_csv_with_types_boolean_conversion(tmp_path):
    csv_file = tmp_path / "test.csv"

    csv_file.write_text(
        "\n".join(
            [
                "flag",
                "true",
                "false",
                "1",
                "0",
                "bad",
            ]
        )
    )

    result = load_csv_with_types(
        str(csv_file),
        {"flag": "boolean"},
    )

    assert str(result["flag"].dtype) == "boolean"
    assert list(result["flag"][:4]) == [True, False, True, False]
    assert pd.isna(result["flag"].iloc[4])