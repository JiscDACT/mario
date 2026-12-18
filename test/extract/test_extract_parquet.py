import pandas as pd
import pytest

from mario.data_types import DataConversionError
from mario.dataset_specification import (
    Constraint,
    DatasetSpecification,
    Measure,
)
from mario.extract.configuration import Configuration
from mario.extract.parquet import ParquetExtractor
from mario.mapping import Mapping, MissingColumnsError
from mario.metadata import Metadata
from test.helpers import create_item


class DummyConfiguration(Configuration):
    def __init__(self, file_path, coerce_errors=False):
        super().__init__(file_path=file_path, coerce_errors=coerce_errors)


def test_parquet_extractor_applies_constraints_and_minimises(
    tmp_path,
):
    df = pd.DataFrame(
        {
            "Gender": ["Male", "Female", "Male"],
            "Age": ["18", "19", "20"],
            "Student Count": [10, 20, 30],
        }
    )

    parquet_file = tmp_path / "test.parquet"
    df.to_parquet(parquet_file)

    dataset_specification = DatasetSpecification()
    dataset_specification.dimensions = ["Age"]
    dataset_specification.measures = [
        Measure("Student Count")
    ]
    dataset_specification.constraints = [
        Constraint(
            item="Gender",
            allowed_values=["Male"],
        )
    ]

    extractor = ParquetExtractor(
        configuration=DummyConfiguration(
            str(parquet_file)
        ),
        dataset_specification=dataset_specification,
        metadata=None,
    )

    result = extractor.extract()

    expected = pd.DataFrame(
        {
            "Age": ["18", "20"],
            "Student Count": [10, 30],
        }
    )

    pd.testing.assert_frame_equal(
        result.reset_index(drop=True),
        expected,
    )

def test_parquet_extractor_fails_when_constraint_column_missing(
    tmp_path,
):
    df = pd.DataFrame(
        {
            "Age": ["18", "19"],
            "Student Count": [10, 20],
        }
    )

    parquet_file = tmp_path / "test.parquet"
    df.to_parquet(parquet_file)

    dataset_specification = DatasetSpecification()
    dataset_specification.dimensions = ["Age"]
    dataset_specification.measures = [
        Measure("Student Count")
    ]
    dataset_specification.constraints = [
        Constraint(
            item="Gender",
            allowed_values=["Male"],
        )
    ]

    extractor = ParquetExtractor(
        configuration=DummyConfiguration(str(parquet_file)),
        dataset_specification=dataset_specification,
        metadata=None,
    )

    with pytest.raises(MissingColumnsError):
        extractor.extract()


def test_parquet_extractor_applies_effective_constraints(
    tmp_path,
):
    df = pd.DataFrame(
        {
            "Onward use category 2": [1, 0, 1],
            "Age": ["18", "19", "20"],
            "Student Count": [10, 20, 30],
        }
    )

    parquet_file = tmp_path / "test.parquet"
    df.to_parquet(parquet_file)

    dataset_specification = DatasetSpecification()
    dataset_specification.dimensions = ["Age"]
    dataset_specification.measures = [
        Measure("Student Count")
    ]
    dataset_specification.set_property(
        DatasetSpecification.ONWARD_USE_CATEGORY,
        2,
    )

    extractor = ParquetExtractor(
        configuration=DummyConfiguration(
            str(parquet_file)
        ),
        dataset_specification=dataset_specification,
        metadata=None,
    )

    result = extractor.extract()

    assert len(result) == 2
    assert "Onward use category 2" not in result.columns


def test_parquet_extractor_translates_physical_names_with_mapping(tmp_path):
    pd.DataFrame(
        {
            "gender": ["Male", "Female", "Male"],
            "age_band": ["18", "19", "20"],
            "student_count": [10, 20, 30],
        }
    ).to_parquet(tmp_path / "test.parquet")

    dataset_specification = DatasetSpecification()
    dataset_specification.dimensions = ["Age Band"]
    dataset_specification.measures = [Measure("Student Count")]
    dataset_specification.constraints = [Constraint(item="Gender", allowed_values=["Male"])]

    extractor = ParquetExtractor(
        configuration=DummyConfiguration(str(tmp_path / "test.parquet")),
        dataset_specification=dataset_specification,
        metadata=None,
        mapping=Mapping.for_specification(dataset_specification, None, "snake_case"),
    )

    result = extractor.extract().reset_index(drop=True)

    pd.testing.assert_frame_equal(
        result,
        pd.DataFrame({"Age Band": ["18", "20"], "Student Count": [10, 30]}),
    )


def test_factory_returns_parquet_extractor_for_parquet_files():
    from mario.extract.factory import get_extractor

    extractor = get_extractor(DummyConfiguration("data.parquet"), DatasetSpecification())

    assert isinstance(extractor, ParquetExtractor)


def _typed_extractor(tmp_path, data, formats, coerce_errors=False):
    path = tmp_path / "typed.parquet"
    pd.DataFrame(data).to_parquet(path)
    metadata = Metadata()
    for name, fmt in formats.items():
        metadata.add_item(create_item(name, {"format": fmt}))
    dataset_specification = DatasetSpecification()
    dataset_specification.dimensions = list(formats)
    return ParquetExtractor(
        configuration=DummyConfiguration(str(path), coerce_errors=coerce_errors),
        dataset_specification=dataset_specification,
        metadata=metadata,
    )


def test_parquet_extractor_passes_already_typed_columns_through(tmp_path):
    result = _typed_extractor(
        tmp_path,
        {"id": [1, 2], "name": ["a", None]},
        {"id": "int", "name": "string"},
    ).extract()

    assert result["id"].tolist() == [1, 2]
    assert pd.isna(result["name"].iloc[1])


def test_parquet_extractor_type_mismatch_is_strict_unless_coerced(tmp_path):
    data = {"id": ["1", "x"]}
    with pytest.raises(DataConversionError):
        _typed_extractor(tmp_path, data, {"id": "int"}).extract()

    result = _typed_extractor(tmp_path, data, {"id": "int"}, coerce_errors=True).extract()
    assert result["id"].iloc[0] == 1
    assert pd.isna(result["id"].iloc[1])


def test_parquet_extractor_raises_missing_columns_error(tmp_path):
    with pytest.raises(MissingColumnsError, match="missing"):
        _typed_extractor(
            tmp_path, {"id": [1]}, {"id": "int", "absent": "string"}
        ).extract()
