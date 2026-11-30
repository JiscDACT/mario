import pandas as pd
import pytest

from data_types import TypeDefinition, LogicalDataType
from extract.csv import (
    load_csv_with_types,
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
# csv_to_df
# ============================================================================

def test_load_csv_with_types_enforces_schema(tmp_path):
    csv_file = tmp_path / "test.csv"

    csv_file.write_text(
        "id,name,active,date\n1,Alice,true,2024-01-01\nbad,Bob,false,invalid"
    )
    result = load_csv_with_types(
        str(csv_file),
        {
            "id": TypeDefinition(LogicalDataType.INT),
            "name": TypeDefinition(LogicalDataType.STRING),
            "active": TypeDefinition(LogicalDataType.BOOLEAN),
            "date": TypeDefinition(LogicalDataType.DATETIME),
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
        "id,name\n1,Alice"
    )

    result = load_csv_with_types(
        str(csv_file),
        {
            "id": TypeDefinition(LogicalDataType.INT),
            "name": TypeDefinition(LogicalDataType.STRING),
            "missing": TypeDefinition(LogicalDataType.DECIMAL),
        },
    )

    assert list(result.columns) == ["id", "name"]


def test_load_csv_with_types_boolean_conversion(tmp_path):
    csv_file = tmp_path / "test.csv"

    csv_file.write_text(
        "flag\ntrue\nfalse\n1\n0\nbad"
    )

    result = load_csv_with_types(
        str(csv_file),
        {
            "flag": TypeDefinition(LogicalDataType.BOOLEAN),
        },
    )

    assert str(result["flag"].dtype) == "boolean"
    assert list(result["flag"][:4]) == [True, False, True, False]
    assert pd.isna(result["flag"].iloc[4])