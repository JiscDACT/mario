from io import StringIO

import pandas as pd
import pytest

from mario.data_types import DataConversionError
from mario.dataset_specification import Constraint, DatasetSpecification
from mario.extract.csv import load_csv
from mario.mapping import Mapping
from test.helpers import create_item, create_metadata


def test_load_csv_basic():
    metadata = create_metadata(
        [
            create_item("id", {"format": "int"}),
            create_item("name", {"format": "string"}),
        ]
    )
    dataset_specification = DatasetSpecification()
    dataset_specification.dimensions = ['id', 'name']

    csv_data = StringIO(
        "id,name\n"
        "1,Alice\n"
        "2,Bob\n"
    )

    df = load_csv(
        csv_data,
        dataset_specification,
        metadata,
        Mapping.for_specification(dataset_specification, metadata),
    )

    assert list(df.columns) == ["id", "name"]
    assert str(df["id"].dtype) == "Int32"  # pandas type
    assert str(df["name"].dtype) == "string"
    assert len(df) == 2


def test_load_csv_ignores_missing_metadata():
    metadata = create_metadata(
        [
            create_item("id", {"format": "int"}),
        ]
    )

    dataset_specification = DatasetSpecification()
    dataset_specification.dimensions = ['id', 'missing']

    csv_data = StringIO(
        "id, missing\n"
        "1,2\n"
    )

    df = load_csv(
        csv_data,
        dataset_specification,
        metadata,
        Mapping.for_specification(dataset_specification, metadata),
    )

    assert list(df.columns) == ["id", "missing"]
    assert len(df) == 1


def test_load_csv_removed_extra_fields():
    metadata = create_metadata(
        [
            create_item("id", {"format": "int"}),
        ]
    )

    dataset_specification = DatasetSpecification()
    dataset_specification.dimensions = ['id']

    csv_data = StringIO(
        "id, missing\n"
        "1,2\n"
    )

    df = load_csv(
        csv_data,
        dataset_specification,
        metadata,
        Mapping.for_specification(dataset_specification, metadata),
    )

    assert list(df.columns) == ["id"]
    assert len(df) == 1

def test_load_csv_datetime():
    metadata = create_metadata(
        [
            create_item(
                "created",
                {"format": "datetime"},
            ),
        ]
    )

    dataset_specification = DatasetSpecification()
    dataset_specification.dimensions = ['created']

    csv_data = StringIO(
        "created\n"
        "2024-01-01\n"
        "invalid\n"
    )

    df = load_csv(
        csv_data,
        dataset_specification,
        metadata,
        Mapping.for_specification(dataset_specification, metadata),
        coerce_errors=True,
    )

    assert pd.api.types.is_datetime64_any_dtype(
        df["created"]
    )
    assert df["created"].iloc[0] == pd.Timestamp(
        "2024-01-01"
    )
    assert pd.isna(df["created"].iloc[1])


def test_load_csv_datetime_fails_by_default():
    metadata = create_metadata([create_item("created", {"format": "datetime"})])
    dataset_specification = DatasetSpecification()
    dataset_specification.dimensions = ['created']

    with pytest.raises(DataConversionError):
        load_csv(
            StringIO("created\n2024-01-01\ninvalid\n"),
            dataset_specification,
            metadata,
            Mapping.for_specification(dataset_specification, metadata),
        )


def test_load_csv_with_mapping():
    metadata = create_metadata(
        [
            create_item(
                "logical_id",
                {"format": "int", "source_field_name": "physical_id"},
            ),
        ]
    )

    dataset_specification = DatasetSpecification()
    dataset_specification.dimensions = ['logical_id']

    csv_data = StringIO(
        "physical_id\n"
        "1\n"
        "2\n"
    )

    df = load_csv(
        csv_data,
        dataset_specification,
        metadata,
        Mapping.for_specification(dataset_specification, metadata),
    )

    assert list(df.columns) == ["logical_id"]
    assert str(df["logical_id"].dtype) == "Int32"
    assert df["logical_id"].tolist() == [1, 2]


def test_load_csv_does_not_skip_first_data_row():
    metadata = create_metadata(
        [
            create_item(
                "id",
                {"format": "int"},
            ),
        ]
    )

    dataset_specification = DatasetSpecification()
    dataset_specification.dimensions = ['id']

    csv_data = StringIO(
        "id\n"
        "1\n"
        "2\n"
    )

    df = load_csv(
        csv_data,
        dataset_specification,
        metadata,
        Mapping.for_specification(dataset_specification, metadata),
    )

    assert len(df) == 2
    assert df["id"].tolist() == [1, 2]


def test_load_csv_from_file_path_returns_dataframe(tmp_path):
    csv_file = tmp_path / "test.csv"

    csv_file.write_text(
        "id\n"
        "1\n"
    )

    metadata = create_metadata(
        [
            create_item("id", {"format": "int"})
        ]
    )

    dataset_specification = DatasetSpecification()
    dataset_specification.dimensions = ["id"]

    result = load_csv(
        str(csv_file),
        dataset_specification,
        metadata,
        Mapping.for_specification(dataset_specification, metadata),
    )

    assert result is not None
    assert len(result) == 1


def test_load_csv_applies_constraint():
    metadata = create_metadata(
        [
            create_item("gender", {"format": "string"}),
            create_item("id", {"format": "int"}),
        ]
    )

    dataset_specification = DatasetSpecification()
    dataset_specification.dimensions = ["id"]
    dataset_specification.constraints = [
        Constraint(
            item="gender",
            allowed_values=["Male"],
        )
    ]

    csv_data = StringIO(
        "gender,id\n"
        "Male,1\n"
        "Female,2\n"
        "Male,3\n"
    )

    df = load_csv(
        csv_data,
        dataset_specification,
        metadata,
        Mapping.for_specification(dataset_specification, metadata),
    )

    assert df["id"].tolist() == [1, 3]
    assert list(df.columns) == ["id"]


def test_load_csv_applies_effective_onward_use_constraint():
    metadata = create_metadata(
        [
            create_item(
                "Onward use category 2",
                {"format": "int"},
            ),
            create_item(
                "id",
                {"format": "int"},
            ),
        ]
    )

    dataset_specification = DatasetSpecification()
    dataset_specification.dimensions = ["id"]
    dataset_specification.set_property(
        DatasetSpecification.ONWARD_USE_CATEGORY,
        2,
    )

    csv_data = StringIO(
        "Onward use category 2,id\n"
        "1,1\n"
        "0,2\n"
        "1,3\n"
    )

    df = load_csv(
        csv_data,
        dataset_specification,
        metadata,
        Mapping.for_specification(dataset_specification, metadata),
    )

    assert df["id"].tolist() == [1, 3]
    assert list(df.columns) == ["id"]


def test_load_csv_raises_when_constraint_column_missing():
    metadata = create_metadata(
        [
            create_item(
                "id",
                {"format": "int"},
            ),
        ]
    )

    dataset_specification = DatasetSpecification()
    dataset_specification.dimensions = ["id"]
    dataset_specification.constraints = [
        Constraint(
            item="gender",
            allowed_values=["Male"],
        )
    ]

    csv_data = StringIO(
        "id\n"
        "1\n"
        "2\n"
    )

    with pytest.raises(ValueError) as exc_info:
        load_csv(
            csv_data,
            dataset_specification,
            metadata,
            Mapping.for_specification(dataset_specification, metadata),
        )

    assert "gender" in str(exc_info.value)
    assert "missing from the data" in str(exc_info.value)