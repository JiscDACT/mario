import pandas as pd
import pytest

from mario.dataset_specification import Constraint, DatasetSpecification, Measure
from mario.mapping import Mapping, MissingColumnsError
from mario.metadata import Metadata
from test.helpers import create_item


def _mapping(items, query_format=None, metadata=None, required=None):
    return Mapping(query_format=query_format, items=items, metadata=metadata, required=required)


@pytest.mark.parametrize(
    "header",
    [" Academic Year ", "academic_year", "ACADEMIC  YEAR", "Academic Year"],
)
def test_header_is_matched_after_normalising(header):
    assert _mapping(["Academic Year"]).to_logical_names([header]) == ["Academic Year"]


def test_exact_physical_name_wins_over_normalised_match():
    mapping = _mapping(["Year"])
    assert mapping.to_logical_names(["year", "Year"]) == ["year", "Year"]


def test_ambiguous_header_is_reported_missing():
    with pytest.raises(MissingColumnsError, match="Year"):
        _mapping(["Year"]).to_logical_names(["year", "YEAR"])


def test_snake_case_physical_names_translate_to_logical_names():
    mapping = _mapping(["Academic Year"], query_format="snake_case")
    assert mapping.to_logical_names(["Academic Year", "other"]) == ["Academic Year", "other"]
    assert mapping.to_logical_names(["academic_year"]) == ["Academic Year"]


def test_source_field_name_is_the_physical_name():
    metadata = Metadata()
    metadata.add_item(create_item("logical_id", {"source_field_name": "physical_id"}))
    mapping = _mapping(["logical_id"], metadata=metadata)
    assert mapping.to_physical("logical_id") == "physical_id"
    assert mapping.to_logical_names(["physical_id"]) == ["logical_id"]


def test_unmatched_headers_pass_through():
    assert _mapping(["a"]).to_logical_names(["a", "extra"]) == ["a", "extra"]


def test_not_required_items_may_be_absent():
    mapping = _mapping(["a", "b"], required=["a"])
    assert mapping.to_logical_names(["a"]) == ["a"]
    with pytest.raises(MissingColumnsError):
        mapping.to_logical_names(["b"])


def test_require_all_false_skips_the_missing_check():
    assert _mapping(["a", "b"]).to_logical_names(["a"], require_all=False) == ["a"]


def test_items_with_the_same_physical_name_are_rejected():
    with pytest.raises(ValueError, match="both map to"):
        _mapping(["Academic Year", "academic_year"], query_format="snake_case")


def test_to_logical_renames_dataframe_columns():
    mapping = _mapping(["Academic Year"], query_format="snake_case")
    df = mapping.to_logical(pd.DataFrame({"academic_year": [1]}))
    assert list(df.columns) == ["Academic Year"]


def test_for_specification_maps_constraint_items_and_excludes_calculated_from_required():
    dataset_specification = DatasetSpecification()
    dataset_specification.dimensions = ["id"]
    dataset_specification.measures = [Measure("double_id", formula="id * 2")]
    dataset_specification.constraints = [Constraint(item="gender", allowed_values=["Male"])]
    mapping = Mapping.for_specification(dataset_specification)

    assert mapping.to_logical_names(["id", "gender"]) == ["id", "gender"]
    with pytest.raises(MissingColumnsError, match="gender"):
        mapping.to_logical_names(["id"])
