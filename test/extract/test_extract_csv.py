import pandas as pd
import pytest
from io import StringIO

from mario.data_types import DataTypeHandler
from mario.dataset_specification import DatasetSpecification, Measure
from mario.mapping import FieldMapping
from mario.extract.csv import (
    MissingColumnsError,
    load_csv_with_types,
)
from test.helpers import create_item, create_type_handler

from mario.metadata import Metadata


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
    data_type_handler = create_type_handler(metadata.items, coerce_errors=True)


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


def test_load_csv_with_types_raises_for_missing_declared_column(tmp_path):
    csv_file = tmp_path / "test.csv"
    csv_file.write_text("id,name\n1,Alice")

    metadata = Metadata()
    metadata.add_item(create_item("id", {"format": "int"}))
    metadata.add_item(create_item("name", {"format": "str"}))
    metadata.add_item(create_item("missing", {"format": "decimal"}))
    with pytest.raises(MissingColumnsError, match="missing"):
        load_csv_with_types(str(csv_file), create_type_handler(metadata.items))


@pytest.mark.parametrize(
    "header",
    [" Academic Year ", "academic_year", "ACADEMIC  YEAR", "Academic Year"],
)
def test_load_csv_normalises_header_names_before_typing(header):
    metadata = Metadata()
    metadata.add_item(create_item("Academic Year", {"format": "int"}))
    result = load_csv_with_types(
        StringIO(f"{header}\n2024\n"),
        create_type_handler(metadata.items),
    )

    assert list(result.columns) == ["Academic Year"]
    assert str(result["Academic Year"].dtype) == "Int32"


def test_load_csv_normalises_header_for_snake_case_mapping():
    metadata = Metadata()
    metadata.add_item(create_item("Academic Year", {"format": "int"}))
    handler = create_type_handler(metadata.items)
    handler.mapping = FieldMapping("snake_case", ["Academic Year"])
    result = load_csv_with_types(StringIO("Academic Year\n2024\n"), handler)

    assert list(result.columns) == ["academic_year"]
    assert str(result["academic_year"].dtype) == "Int32"


def test_load_csv_ambiguous_header_is_reported_missing():
    metadata = Metadata()
    metadata.add_item(create_item("Year", {"format": "int"}))
    with pytest.raises(MissingColumnsError):
        load_csv_with_types(
            StringIO("year,YEAR\n1,2\n"),
            create_type_handler(metadata.items),
        )


def test_load_csv_with_types_ignores_missing_calculated_measure():
    dataset = DatasetSpecification()
    dataset.dimensions = ["id"]
    dataset.measures = [Measure("double_id", formula="id * 2")]
    handler = DataTypeHandler(dataset_specification=dataset, metadata=Metadata())
    result = load_csv_with_types(StringIO("id\n1\n"), handler)

    assert list(result.columns) == ["id"]


def test_load_csv_with_types_keeps_leading_zeros_and_big_integers(tmp_path):
    csv_file = tmp_path / "test.csv"
    csv_file.write_text("zip,big,whole\n01234,9007199254740993,3.0\n,,4\n")

    metadata = Metadata()
    metadata.add_item(create_item("zip", {"format": "string"}))
    metadata.add_item(create_item("big", {"format": "bigint"}))
    metadata.add_item(create_item("whole", {"format": "int"}))
    result = load_csv_with_types(
        str(csv_file),
        create_type_handler(metadata.items),
    )

    assert result["zip"].iloc[0] == "01234"
    assert pd.isna(result["zip"].iloc[1])
    assert result["big"].iloc[0] == 9007199254740993
    assert pd.isna(result["big"].iloc[1])
    assert result["whole"].tolist() == [3, 4]


def test_load_csv_with_types_boolean_conversion(tmp_path):
    csv_file = tmp_path / "test.csv"

    csv_file.write_text(
        "flag\ntrue\nfalse\n1\n0\nbad"
    )

    metadata = Metadata()
    metadata.add_item(create_item("flag", {"format": "boolean"}))
    data_type_handler = create_type_handler(metadata.items, coerce_errors=True)
    result = load_csv_with_types(
        str(csv_file),
        data_type_handler,
    )

    assert str(result["flag"].dtype) == "boolean"
    assert list(result["flag"][:4]) == [True, False, True, False]
    assert pd.isna(result["flag"].iloc[4])