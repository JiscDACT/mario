from mario.dataset_specification import Measure
from mario.manifest import Manifest, ManifestValidator, manifest_from_dict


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


def test_add_normalises_name():
    manifest = Manifest()
    manifest.add_properties(
        {"onwardUseCategory": 2}
    )

    assert manifest.get_property("onward_use_category") == 2
