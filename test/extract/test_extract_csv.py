from io import StringIO

import pandas as pd
import pytest

from mario.dataset_specification import DatasetSpecification, Measure
from mario.extract.csv import load_csv
from mario.mapping import MissingColumnsError
from mario.metadata import Metadata
from test.helpers import create_item, load_csv_of_items

# ============================================================================
# csv_to_df
# ============================================================================

def test_load_csv_enforces_schema(tmp_path):
    csv_file = tmp_path / "test.csv"
    metadata = Metadata()
    metadata.add_item(create_item("id", {"format": "int"}))
    metadata.add_item(create_item("name", {"format": "str"}))
    metadata.add_item(create_item("active", {"format": "boolean"}))
    metadata.add_item(create_item("date", {"format": "date"}))

    csv_file.write_text(
        "id,name,active,date\n1,Alice,true,2024-01-01\nbad,Bob,false,invalid"
    )
    result = load_csv_of_items(str(csv_file), metadata.items, coerce_errors=True)

    assert str(result["id"].dtype) == "Int32"
    assert str(result["name"].dtype) == "string"
    assert str(result["active"].dtype) == "boolean"
    assert pd.api.types.is_datetime64_any_dtype(result["date"])

    assert pd.isna(result["id"].iloc[1])
    assert pd.isna(result["date"].iloc[1])


def test_load_csv_raises_for_missing_declared_column(tmp_path):
    csv_file = tmp_path / "test.csv"
    csv_file.write_text("id,name\n1,Alice")

    metadata = Metadata()
    metadata.add_item(create_item("id", {"format": "int"}))
    metadata.add_item(create_item("name", {"format": "str"}))
    metadata.add_item(create_item("missing", {"format": "decimal"}))
    with pytest.raises(MissingColumnsError, match="missing"):
        load_csv_of_items(str(csv_file), metadata.items)


@pytest.mark.parametrize(
    "header",
    [" Academic Year ", "academic_year", "ACADEMIC  YEAR", "Academic Year"],
)
def test_load_csv_normalises_header_names_before_typing(header):
    metadata = Metadata()
    metadata.add_item(create_item("Academic Year", {"format": "int"}))
    result = load_csv_of_items(StringIO(f"{header}\n2024\n"), metadata.items)

    assert list(result.columns) == ["Academic Year"]
    assert str(result["Academic Year"].dtype) == "Int32"


def test_load_csv_ignores_missing_calculated_measure():
    dataset_specification = DatasetSpecification()
    dataset_specification.dimensions = ["id"]
    dataset_specification.measures = [Measure("double_id", formula="id * 2")]
    result = load_csv(StringIO("id\n1\n"), dataset_specification, Metadata())

    assert list(result.columns) == ["id"]


def test_load_csv_keeps_leading_zeros_and_big_integers(tmp_path):
    csv_file = tmp_path / "test.csv"
    csv_file.write_text("zip,big,whole\n01234,9007199254740993,3.0\n,,4\n")

    metadata = Metadata()
    metadata.add_item(create_item("zip", {"format": "string"}))
    metadata.add_item(create_item("big", {"format": "bigint"}))
    metadata.add_item(create_item("whole", {"format": "int"}))
    result = load_csv_of_items(str(csv_file), metadata.items)

    assert result["zip"].iloc[0] == "01234"
    assert pd.isna(result["zip"].iloc[1])
    assert result["big"].iloc[0] == 9007199254740993
    assert pd.isna(result["big"].iloc[1])
    assert result["whole"].tolist() == [3, 4]


def test_load_csv_boolean_conversion(tmp_path):
    csv_file = tmp_path / "test.csv"

    csv_file.write_text(
        "flag\ntrue\nfalse\n1\n0\nbad"
    )

    metadata = Metadata()
    metadata.add_item(create_item("flag", {"format": "boolean"}))
    result = load_csv_of_items(str(csv_file), metadata.items, coerce_errors=True)

    assert str(result["flag"].dtype) == "boolean"
    assert list(result["flag"][:4]) == [True, False, True, False]
    assert pd.isna(result["flag"].iloc[4])


def test_csv_extractor_preserves_leading_zeros_without_metadata(tmp_path):
    """CSV dimensions must be read as text even without metadata."""
    from mario.dataset_specification import DatasetSpecification
    from mario.extract.csv import load_csv

    source = tmp_path / "data.csv"
    source.write_text(
        "region,count\n"
        "001,10\n"
        "002,20\n",
        encoding="utf-8",
    )

    spec = DatasetSpecification()
    spec.dimensions = ["region"]

    result = load_csv(
        filepath_or_buffer=str(source),
        dataset_specification=spec,
        metadata=None,
    )

    assert result["region"].tolist() == ["001", "002"]
    assert result["region"].dtype.name == "string"


def test_csv_extractor_preserves_input_then_enforces_numeric_type(tmp_path):
    from mario.dataset_specification import DatasetSpecification
    from mario.extract.configuration import Configuration
    from mario.extract.csv import CsvExtractor
    from mario.metadata import Item, Metadata

    source = tmp_path / "data.csv"
    source.write_text(
        "region\n"
        "001\n"
        "002\n",
        encoding="utf-8",
    )

    spec = DatasetSpecification()
    spec.dimensions = ["region"]

    item = Item()
    item.name = "region"
    item.set_property("format", "int")

    metadata = Metadata()
    metadata.add_item(item)

    extractor = CsvExtractor(
        configuration=Configuration(file_path=str(source)),
        dataset_specification=spec,
        metadata=metadata,
    )

    # Reading preserves the original textual representation.
    raw = extractor.read()

    assert raw["region"].tolist() == ["001", "002"]
    assert raw["region"].dtype.name == "string"

    # Extraction enforces the metadata-defined numeric type.
    result = extractor.extract()

    assert result["region"].tolist() == [1, 2]
    assert str(result["region"].dtype) == "Int32"