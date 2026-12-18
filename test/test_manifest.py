from mario.dataset_specification import Measure
from mario.manifest import Manifest, manifest_from_dict


def test_manifest_from_dict_returns_manifest():
    manifest = manifest_from_dict(
        {
            "name": "Test",
            "datasource": "Student Record",
            "scope": "Student",
            "context": "Reporting",
            "requested_by": "Scott",
            "dimensions": ["Age"],
            "measures": [
                {"name": "Count"}
            ],
        }
    )

    assert isinstance(manifest, Manifest)


def test_manifest_from_dict_preserves_constraints():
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

    assert len(manifest.constraints) == 1
    assert manifest.constraints[0].item == "Gender"


def test_manifest_from_dict_preserves_properties():
    manifest = manifest_from_dict(
        {
            "requested_by": "Scott",
            "datasource": "Student Record",
            "scope": "Student",
            "context": "Reporting",
            "dimensions": [],
            "measures": [],
        }
    )

    assert manifest.get_property("requested_by") == "Scott"
    assert manifest.get_property("datasource") == "Student Record"


def test_manifest_requires_requested_by():
    manifest = Manifest()

    manifest.dimensions = ["Age"]
    manifest.measures = [Measure("Count")]

    manifest.validate()

    assert any(
        "requested_by" in error
        for error in manifest.errors
    )


def test_manifest_accepts_valid_format():
    manifest = manifest_from_dict(
        {
            "requested_by": "Scott",
            "datasource": "Student Record",
            "scope": "Student",
            "context": "Reporting",
            "dimensions": ["Age"],
            "measures": [{"name": "Count"}],
            "format": "Parquet - Labelled",
        }
    )

    manifest.validate()

    assert manifest.errors == []


def test_manifest_replaces_deprecated_attributes():
    manifest = manifest_from_dict(
        {
            "requested_by": "Scott",
            "datasource": "Student Record",
            "scope": "Student",
            "context": "Reporting",
            "dimensions": ["Age"],
            "measures": [{"name": "Count"}],
            "format": "Parquet - Labelled",
            "onwardsUseCategory": 1
        }
    )

    manifest.validate()

    assert manifest.errors == []
    assert 'OnwardsUseCategory' not in manifest.properties
    assert 'onward_use_category' not in manifest.properties




def test_add_normalises_name():
    manifest = Manifest()
    manifest.add_properties(
        {"onwardUseCategory": 2}
    )

    assert manifest.get_property("onward_use_category") == 2


def test_manifest_rejects_invalid_onward_use_category():
    manifest = manifest_from_dict(
        {
            "requested_by": "Scott",
            "datasource": "Student Record",
            "scope": "Student",
            "context": "Reporting",
            "dimensions": ["Age"],
            "measures": [{"name": "Count"}],
            "onward_use_category": 99,
        }
    )

    manifest.validate()

    assert (
        "Invalid value '99' for property 'onward_use_category'"
        in manifest.errors
    )

