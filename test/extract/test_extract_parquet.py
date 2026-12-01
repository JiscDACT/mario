import pandas as pd
import pytest
from mario.extract.configuration import Configuration

from mario.dataset_specification import (
    Constraint,
    DatasetSpecification,
    Measure,
)
from mario.extract.parquet import ParquetExtractor
from mario.mapping import Mapping


class DummyConfiguration(Configuration):
    def __init__(self, file_path):
        self.file_path = file_path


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

    with pytest.raises(Exception):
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
