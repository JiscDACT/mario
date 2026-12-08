import json
import os
import tempfile

import pytest

from mario.manifest import ManifestValidator, manifest_from_dict
from mario.metadata import Item, Metadata


def get_validator():
    metadata = Metadata(name="Test Metadata")
    sex = Item()
    sex.name = "Sex"
    sex.set_property(
        "domain",
        ["Female", "Male", "Unknown"]
    )
    sex.set_property(
        "years",
        "(2021/22 and prior)"
    )
    metadata.add_item(sex)
    region = Item()
    region.name = "Region"
    region.set_property(
        "domain",
        ["London", "North East"]
    )
    region.set_property(
        "years",
        "(2018/19 onwards)")
    metadata.add_item(region)
    return ManifestValidator(metadata)

def get_valid_manifest():

    return {
        "requested_by": "Test User",
        'prepared_by': "testuser@example.com",
        "datasource": "Students",
        "order_reference": 123,
        "customer_reference": "ABC",
        "format": "CSV - Labelled",
        "access_until": "2027-01-01",
        "name": "Test Dataset",
        "scope": "student",
        "context": "superset",
        "dimensions": ["Sex"],
        "measures": [
            {
                "name": "Student Count",
                "aggregation": "sum"
            }
        ],
        "years": "2020/21",
        "constraints": [
            {
                "item": "Sex",
                "allowedValues": ["Female"]
            }
        ]
    }


class DummyMetadataItem:
    def __init__(self, domain=None, years=None):
        self._domain = domain
        self._years = years

    def get_property(self, name):
        if name == "domain":
            return self._domain
        if name == "years":
            return self._years
        return None


class DummyMetadata:
    def __init__(self, items):
        self.items = items

    def get_metadata(self, name):
        return self.items.get(name)


def test_constraint_domain_validation_passes():
    validator = ManifestValidator(
        metadata=DummyMetadata(
            {
                "Gender": DummyMetadataItem(
                    domain=["Male", "Female"]
                )
            }
        )
    )

    manifest = manifest_from_dict(
        {
            "dimensions": [],
            "measures": [],
            "constraints": [
                {
                    "item": "Gender",
                    "allowedValues": ["Male"],
                }
            ],
        }
    )

    validator.check_constraint_domains(manifest)

    assert validator.errors == []


def test_constraint_domain_validation_fails_for_invalid_value():
    validator = ManifestValidator(
        metadata=DummyMetadata(
            {
                "Gender": DummyMetadataItem(
                    domain=["Male", "Female"]
                )
            }
        )
    )

    manifest = manifest_from_dict(
        {
            "dimensions": [],
            "measures": [],
            "constraints": [
                {
                    "item": "Gender",
                    "allowedValues": ["Robot"],
                }
            ],
        }
    )

    validator.check_constraint_domains(manifest)

    assert any(
        "Robot" in error
        for error in validator.errors
    )


def test_constraint_domain_validation_fails_for_missing_metadata_item():
    validator = ManifestValidator(
        metadata=DummyMetadata({})
    )

    manifest = manifest_from_dict(
        {
            "dimensions": [],
            "measures": [],
            "constraints": [
                {
                    "item": "Gender",
                    "allowedValues": ["Male"],
                }
            ],
        }
    )

    validator.check_constraint_domains(manifest)

    assert any(
        "does not exist in metadata"
        in error
        for error in validator.errors
    )


def test_year_scope_allows_onwards_range():
    validator = ManifestValidator(
        metadata=DummyMetadata(
            {
                "Age": DummyMetadataItem(
                    years="2020/21 onwards"
                )
            }
        )
    )

    manifest = manifest_from_dict(
        {
            "dimensions": ["Age"],
            "measures": [],
            "years": "2022/23",
        }
    )

    validator.check_year_scope(manifest)

    assert validator.warnings == []


def test_year_scope_warns_when_dimension_outside_scope():
    validator = ManifestValidator(
        metadata=DummyMetadata(
            {
                "Age": DummyMetadataItem(
                    years="2023/24 onwards"
                )
            }
        )
    )

    manifest = manifest_from_dict(
        {
            "dimensions": ["Age"],
            "measures": [],
            "years": "2021/22",
        }
    )

    validator.check_year_scope(manifest)

    assert any(
        "not available for requested year"
        in warning
        for warning in validator.warnings
    )


def test_year_scope_warns_when_metadata_scope_missing():
    validator = ManifestValidator(
        metadata=DummyMetadata(
            {
                "Age": DummyMetadataItem()
            }
        )
    )

    manifest = manifest_from_dict(
        {
            "dimensions": ["Age"],
            "measures": [],
            "years": "2021/22",
        }
    )

    validator.check_year_scope(manifest)

    assert any(
        "no metadata year scope"
        in warning
        for warning in validator.warnings
    )


def create_manifest_file(manifest):
    with tempfile.NamedTemporaryFile(
        delete=False,
        suffix=".json",
        mode="w",
        encoding="utf-8"
    ) as temp_file:
        json.dump(manifest, temp_file)
        temp_file.flush()
        temp_file.close()
    return temp_file.name

def test_valid_manifest():
    validator = get_validator()
    manifest_path = create_manifest_file(
        get_valid_manifest()
    )
    errors, warnings = validator.validate(manifest_path)
    assert errors == []
    assert warnings == []
    os.remove(manifest_path)

def test_missing_required_property():
    validator = get_validator()
    manifest = get_valid_manifest()
    del manifest["requested_by"]
    manifest_path = create_manifest_file(manifest)
    errors, _warnings = validator.validate(manifest_path)
    assert "Missing required property 'requested_by'" in errors
    os.remove(manifest_path)

def test_no_dimensions():
    validator = get_validator()
    manifest = get_valid_manifest()
    manifest["dimensions"] = []
    manifest_path = create_manifest_file(manifest)
    errors, _warnings = validator.validate(manifest_path)
    assert "No dimensions specified" in errors
    os.remove(manifest_path)

def test_prepared_by_is_optional():
    validator = get_validator()
    manifest = get_valid_manifest()

    del manifest["prepared_by"]

    manifest_path = create_manifest_file(manifest)
    errors, _warnings = validator.validate(manifest_path)

    assert "Missing required property 'prepared_by'" not in errors
    assert errors == []

    os.remove(manifest_path)

def test_duplicate_dimensions():
    validator = get_validator()
    manifest = get_valid_manifest()
    manifest["dimensions"] = [
        "Sex",
        "Region",
        "Sex"]
    manifest_path = create_manifest_file(manifest)
    errors, _warnings = validator.validate(manifest_path)
    assert ("Duplicate dimension 'Sex' specified" in errors)
    os.remove(manifest_path)

def test_no_measures():
    validator = get_validator()
    manifest = get_valid_manifest()
    manifest["measures"] = []
    manifest_path = create_manifest_file(manifest)
    errors, _warnings = validator.validate(manifest_path)
    assert "No measures specified" in errors
    os.remove(manifest_path)

def test_measure_without_aggregation():
    validator = get_validator()
    manifest = get_valid_manifest()
    manifest["measures"] = [
        {
            "name": "Student Count"
        }
    ]
    manifest_path = create_manifest_file(manifest)
    errors, _warnings = validator.validate(manifest_path)
    assert errors == []
    os.remove(manifest_path)

@pytest.mark.parametrize("aggregation",["sum", "avg", "min", "max", "count"])
def test_valid_aggregations(aggregation):
    validator = get_validator()
    manifest = get_valid_manifest()
    manifest["measures"] = [
        {
            "name": "Student Count",
            "aggregation": aggregation
        }
    ]
    manifest_path = create_manifest_file(manifest)
    errors, _warnings = validator.validate(manifest_path)
    assert errors == []
    os.remove(manifest_path)

def test_invalid_aggregation():
    validator = get_validator()
    manifest = get_valid_manifest()
    manifest["measures"] = [
        {
            "name": "Student Count",
            "aggregation": "meridian"
        }
    ]
    manifest_path = create_manifest_file(manifest)
    errors, _warnings = validator.validate(manifest_path)
    assert ("Measure Student Count has unsupported aggregation 'meridian'" in errors)
    os.remove(manifest_path)

def test_constraint_missing_allowed_values():
    validator = get_validator()
    manifest = get_valid_manifest()
    manifest["constraints"] = [
        {
            "item": "Sex"
        }
    ]
    manifest_path = create_manifest_file(manifest)
    errors, _warnings = validator.validate(manifest_path)
    assert "Constraint at index 0 is missing 'allowedValues'" in errors
    os.remove(manifest_path)

def test_constraint_empty_allowed_values():
    validator = get_validator()
    manifest = get_valid_manifest()
    manifest["constraints"] = [
        {
            "item": "Sex",
            "allowedValues": []
        }
    ]
    manifest_path = create_manifest_file(manifest)
    errors, _warnings = validator.validate(manifest_path)
    assert "Constraint at index 0 is missing 'allowedValues'" in errors
    os.remove(manifest_path)

def test_constraint_domain_validation():
    validator = get_validator()
    manifest = get_valid_manifest()
    manifest["constraints"] = [
        {
            "item": "Sex",
            "allowedValues": ["Other"]
        }
    ]
    manifest_path = create_manifest_file(manifest)
    errors, _warnings = validator.validate(manifest_path)
    assert "'Other' is not in domain of 'Sex'" in errors
    os.remove(manifest_path)

@pytest.mark.parametrize("format_name",["CSV - Labelled", "CSV - Unlabelled", "Text - Labelled",
                                                     "Text - Unlabelled",
                                                     "Excel", "Excel - Pivot", "Parquet - Labelled",
                                                     "Parquet - Unlabelled"])
def test_valid_formats(format_name):
    validator = get_validator()
    manifest = get_valid_manifest()
    manifest["format"] = format_name
    manifest_path = create_manifest_file(manifest)
    errors, _warnings = validator.validate(manifest_path)
    assert errors == []
    os.remove(manifest_path)

def test_invalid_format():
    validator = get_validator()
    manifest = get_valid_manifest()
    manifest["format"] = "banana"
    manifest_path = create_manifest_file(manifest)
    errors, _warnings = validator.validate(manifest_path)
    assert "Invalid value 'banana' for property 'format'" in errors
    os.remove(manifest_path)

def test_invalid_format_type():
    validator = get_validator()
    manifest = get_valid_manifest()
    manifest["format"] = 123
    manifest_path = create_manifest_file(manifest)
    errors, _warnings = validator.validate(manifest_path)
    assert ("Invalid value '123' for property 'format'" in errors)
    os.remove(manifest_path)

def test_constraint_unknown_metadata_item():
    validator = get_validator()
    manifest = get_valid_manifest()
    manifest["constraints"] = [
        {
            "item": "Unknown Field",
            "allowedValues": ["Test"]
        }
    ]
    manifest_path = create_manifest_file(manifest)
    errors, _warnings = validator.validate(manifest_path)
    assert ("Constraint item 'Unknown Field' does not exist in metadata" in errors)
    os.remove(manifest_path)

def test_year_scope_validation_prior():
    validator = get_validator()
    manifest = get_valid_manifest()
    manifest["years"] = "2024/25"
    manifest_path = create_manifest_file(manifest)
    errors, warnings = validator.validate(manifest_path)
    assert len(errors) == 0
    assert (
        "'Sex' is not available for requested year(s): "
        "2024. Valid scope is '(2021/22 and prior)'"
        in warnings)
    os.remove(manifest_path)

def test_year_scope_validation_onwards():
    validator = get_validator()
    manifest = get_valid_manifest()
    manifest["dimensions"] = ["Region"]
    manifest["years"] = "2017/18"
    manifest_path = create_manifest_file(manifest)
    _errors, warnings = validator.validate(manifest_path)
    assert (
        "'Region' is not available for requested year(s): "
        "2017. Valid scope is '(2018/19 onwards)'"
        in warnings)
    os.remove(manifest_path)

def test_year_scope_validation_valid():
    validator = get_validator()
    manifest = get_valid_manifest()
    manifest["dimensions"] = ["Region"]
    manifest["years"] = "2024/25"
    manifest_path = create_manifest_file(manifest)
    errors, warnings = validator.validate(manifest_path)
    assert errors == []
    assert warnings == []
    os.remove(manifest_path)


def test_year_scope_warns_for_explicit_year_list():
    validator = ManifestValidator(
        metadata=DummyMetadata(
            {
                "Age": DummyMetadataItem(
                    years=[2021, 2022]
                )
            }
        )
    )

    manifest = manifest_from_dict(
        {
            "dimensions": ["Age"],
            "measures": [],
            "years": "2024/25",
        }
    )

    validator.check_year_scope(manifest)

    assert any(
        "not available for requested year"
        in warning
        for warning in validator.warnings
    )


def test_year_scope_warns_for_unrecognised_scope_format():
    validator = ManifestValidator(
        metadata=DummyMetadata(
            {
                "Age": DummyMetadataItem(
                    years="sometimes"
                )
            }
        )
    )

    manifest = manifest_from_dict(
        {
            "dimensions": ["Age"],
            "measures": [],
            "years": "2024/25",
        }
    )

    validator.check_year_scope(manifest)

    assert any(
        "format is not recognised"
        in warning
        for warning in validator.warnings
    )


def test_year_scope_warns_for_invalid_metadata_scope_type():
    validator = ManifestValidator(
        metadata=DummyMetadata(
            {
                "Age": DummyMetadataItem(
                    years=123
                )
            }
        )
    )

    manifest = manifest_from_dict(
        {
            "dimensions": ["Age"],
            "measures": [],
            "years": "2024/25",
        }
    )

    validator.check_year_scope(manifest)

    assert any(
        "neither a string nor a list"
        in warning
        for warning in validator.warnings
    )

def test_year_scope_allows_explicit_year_list():
    validator = ManifestValidator(
        metadata=DummyMetadata(
            {
                "Age": DummyMetadataItem(
                    years=[2021, 2022, 2024]
                )
            }
        )
    )

    manifest = manifest_from_dict(
        {
            "dimensions": ["Age"],
            "measures": [],
            "years": "2022/23",
        }
    )

    validator.check_year_scope(manifest)

    assert validator.warnings == []


def test_constraint_domain_validation_reports_missing_item():
    validator= ManifestValidator(
        metadata=DummyMetadata({})
    )

    manifest = manifest_from_dict(
        {
            "dimensions": [],
            "measures": [],
            "constraints": [
                {
                    "allowedValues": ["Male"]
                }
            ],
        }
    )

    validator.check_constraint_domains(manifest)

    assert (
        "Constraint at index 0 is missing 'item'"
        in validator.errors
    )


def test_constrant_domain_validation_skips_items_without_domain():
    validator = ManifestValidator(
        metadata=DummyMetadata(
            {
                "Gender": DummyMetadataItem(
                    domain=[]
                )
            }
        )
    )

    manifest = manifest_from_dict(
        {
            "dimensions": [],
            "measures": [],
            "constraints": [
                {
                    "item": "Gender",
                    "allowedValues": ["Robot"],
                }
            ],
        }
    )

    validator.check_constraint_domains(manifest)

    assert validator.errors == []


def test_year_scope_ignores_dimension_missing_from_metadata():
    validator = ManifestValidator(
        metadata=DummyMetadata({})
    )

    manifest = manifest_from_dict(
        {
            "dimensions": ["Age"],
            "measures": [],
            "years": "2024/25",
        }
    )

    validator.check_year_scope(manifest)

    assert validator.errors == []
    assert validator.warnings == []


def test_year_scope_returns_when_no_years_specified():
    validator = ManifestValidator(
        metadata=DummyMetadata(
            {
                "Age": DummyMetadataItem(
                    years="2020/21 onwards"
                )
            }
        )
    )

    manifest = manifest_from_dict(
        {
            "dimensions": ["Age"],
            "measures": [],
        }
    )

    validator.check_year_scope(manifest)

    assert validator.errors == []
    assert validator.warnings == []