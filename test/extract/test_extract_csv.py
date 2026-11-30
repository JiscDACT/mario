import pandas as pd
from extract.csv import (
    load_csv_with_types,
)
from helpers import create_item

from mario.metadata import Metadata
from test_data_types import create_type_handler


# ============================================================================
# csv_to_df
# ============================================================================

def test_load_csv_with_types_enforces_schema(tmp_path):
    csv_file = tmp_path / "test.csv"
    metadata = Metadata()
    metadata.add_item(create_item("id", {"format": "int"}))
    metadata.add_item(create_item("name", {"format": "str"}))
    metadata.add_item(create_item("active", {"format": "boolean"}))
    metadata.add_item(create_item("date", {"format": "date"}))
    data_type_handler = create_type_handler(metadata.items)


    csv_file.write_text(
        "id,name,active,date\n1,Alice,true,2024-01-01\nbad,Bob,false,invalid"
    )
    result = load_csv_with_types(
        str(csv_file),
        data_type_handler,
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

    metadata = Metadata()
    metadata.add_item(create_item("id", {"format": "int"}))
    metadata.add_item(create_item("name", {"format": "str"}))
    metadata.add_item(create_item("missing", {"format": "decimal"}))
    data_type_handler = create_type_handler(metadata.items)
    result = load_csv_with_types(
        str(csv_file),
        data_type_handler,
    )

    assert list(result.columns) == ["id", "name"]


def test_load_csv_with_types_boolean_conversion(tmp_path):
    csv_file = tmp_path / "test.csv"

    csv_file.write_text(
        "flag\ntrue\nfalse\n1\n0\nbad"
    )

    metadata = Metadata()
    metadata.add_item(create_item("flag", {"format": "boolean"}))
    data_type_handler = create_type_handler(metadata.items)
    result = load_csv_with_types(
        str(csv_file),
        data_type_handler,
    )

    assert str(result["flag"].dtype) == "boolean"
    assert list(result["flag"][:4]) == [True, False, True, False]
    assert pd.isna(result["flag"].iloc[4])