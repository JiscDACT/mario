import pandas as pd
import pytest
from data_types import (
    LogicalDataType,
    TypeDefinition,
    enforce_schema,
    get_column_definitions,
    get_type_definition,
    parse_format,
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

def test_parse_string():
    result = parse_format("string")

    assert result.data_type == LogicalDataType.STRING


def test_parse_string_with_length():
    result = parse_format("string(255)")

    assert result.data_type == LogicalDataType.STRING
    assert result.length == 255


def test_parse_decimal():
    result = parse_format("decimal(10,2)")

    assert result.data_type == LogicalDataType.DECIMAL
    assert result.precision == 10
    assert result.scale == 2


def test_parse_timestamp_alias():
    result = parse_format("timestamp")

    assert result.data_type == LogicalDataType.DATETIME


def test_parse_invalid_type():
    with pytest.raises(ValueError):
        parse_format("banana")


@pytest.mark.parametrize(
    "properties,expected",
    [
        ({"format": "INT"}, LogicalDataType.INT),
        ({"DATA_TYPE": "int"}, LogicalDataType.INT),
        ({"DATA_TYPE": "float"}, LogicalDataType.DOUBLE),
        ({"format": "bigint"}, LogicalDataType.BIGINT),
        ({"format": "varchar"}, LogicalDataType.STRING),
        ({"DATA_TYPE": "int", "format": "float"}, LogicalDataType.DOUBLE),
        ({"format": "unknown"}, LogicalDataType.STRING),
        ({}, LogicalDataType.STRING),
    ],
)
def test_get_column_type(properties, expected):
    item = create_item("col", properties)
    assert get_type_definition(item).data_type == expected


def test_get_column_type_logs_warning_for_legacy_attribute(caplog):
    item = create_item("col", {"DATA_TYPE": "int"})

    with caplog.at_level("WARNING"):
        get_type_definition(item)

    assert "legacy" in caplog.text


# ============================================================================
# get_column_types
# ============================================================================

def test_get_column_definitions():
    metadata = create_metadata(
        [
            create_item("id", {"format": "integer"}),
            create_item("value", {"format": "float"}),
            create_item("name", {}),
        ]
    )
    definitions = get_column_definitions(metadata)

    assert definitions["id"].data_type == LogicalDataType.INT
    assert definitions["value"].data_type == LogicalDataType.DOUBLE
    assert definitions["name"].data_type == LogicalDataType.STRING
    assert get_column_definitions(metadata) == {
        "id": TypeDefinition(LogicalDataType.INT),
        "value": TypeDefinition(LogicalDataType.DOUBLE),
        "name": TypeDefinition(LogicalDataType.STRING),
    }


def test_get_column_types_empty():
    assert get_column_definitions(create_metadata([])) == {}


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

    result = enforce_schema(
        df,
        {
            "value": TypeDefinition(
                LogicalDataType.DOUBLE
            )
        }
    )

    assert str(result["value"].dtype) == "float64"
    assert result["value"].iloc[0] == 1.5
    assert result["value"].iloc[1] == 2.5
    assert pd.isna(result["value"].iloc[2])


def test_enforce_schema_integer():
    df = pd.DataFrame({"value": ["1", "2", "bad"]})

    result = enforce_schema(
        df,
        {
            "value": TypeDefinition(
                LogicalDataType.INT
            )
        }
    )

    assert str(result["value"].dtype) == "Int32"
    assert result["value"].iloc[0] == 1
    assert result["value"].iloc[1] == 2
    assert pd.isna(result["value"].iloc[2])


def test_enforce_schema_boolean():
    df = pd.DataFrame({"flag": ["true", "false", "bad"]})

    result = enforce_schema(
        df,
        {
            "flag": TypeDefinition(
                LogicalDataType.BOOLEAN
            )
        }
    )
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

    result = enforce_schema(
        df,
        {
            "date": TypeDefinition(
                LogicalDataType.DATETIME
            )
        }
    )

    assert pd.api.types.is_datetime64_any_dtype(result["date"])
    assert result["date"].iloc[0] == pd.Timestamp("2024-01-01")
    assert pd.isna(result["date"].iloc[1])


def test_enforce_schema_string():
    df = pd.DataFrame({"name": [1, 2, None]})

    result = enforce_schema(df, {"name": TypeDefinition(LogicalDataType.STRING)})

    assert str(result["name"].dtype) == "string"


def test_enforce_schema_ignores_missing_columns():
    df = pd.DataFrame({"a": [1]})

    result = enforce_schema(
        df,
        {
            "a": TypeDefinition(LogicalDataType.INT),
            "missing": TypeDefinition(LogicalDataType.STRING),
        },
    )

    assert "missing" not in result.columns


