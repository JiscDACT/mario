import pytest

from mario.base import Attribute, MarioBase, canonical_name


class ExampleModel(MarioBase):

    def __init__(self):
        super().__init__()

        self.attributes = {
            "academic_year_start": Attribute(
                int,
                required=True,
            ),
            "output_format": Attribute(
                str,
                allowed_values=["csv", "parquet"],
            ),
        }

# ---------------------------------------------------------------------------
# canonical_name
# ---------------------------------------------------------------------------

@pytest.mark.parametrize(
    ("source", "expected"),
    [
        ("academic_year_start", "academic_year_start"),
        ("academic-year-start", "academic_year_start"),
        ("academicYearStart", "academic_year_start"),
        ("AcademicYearStart", "academic_year_start"),
        ("ACADEMIC_YEAR_START", "academic_year_start"),
    ],
)
def test_canonical_name_normalises_to_snake_case(
    source,
    expected,
):
    assert canonical_name(source) == expected


# ---------------------------------------------------------------------------
# set_property / get_property
# ---------------------------------------------------------------------------

@pytest.mark.parametrize(
    "property_name",
    [
        "academic_year_start",
        "academic-year-start",
        "academicYearStart",
        "AcademicYearStart",
    ],
)
def test_set_property_accepts_multiple_naming_conventions(
    property_name,
):
    model = ExampleModel()

    model.set_property(property_name, 2024)

    assert model.get_property("academic_year_start") == 2024


@pytest.mark.parametrize(
    "property_name",
    [
        "academic_year_start",
        "academic-year-start",
        "academicYearStart",
        "AcademicYearStart",
    ],
)
def test_get_property_accepts_multiple_naming_conventions(
    property_name,
):
    model = ExampleModel()

    model.set_property("academic_year_start", 2024)

    assert model.get_property(property_name) == 2024


def test_properties_are_stored_using_canonical_names():
    model = ExampleModel()

    model.set_property("academicYearStart", 2024)

    assert model.properties == {
        "academic_year_start": 2024,
    }


# ---------------------------------------------------------------------------
# attributes
# ---------------------------------------------------------------------------

def test_attributes_are_stored_using_canonical_names():
    model = MarioBase()

    model.attributes = {
        "academicYearStart": Attribute(int),
        "output-format": Attribute(str),
    }

    assert set(model.attributes.keys()) == {
        "academic_year_start",
        "output_format",
    }


# ---------------------------------------------------------------------------
# add_properties
# ---------------------------------------------------------------------------

def test_add_properties_accepts_camel_case():
    model = ExampleModel()

    model.add_properties({
        "academicYearStart": 2024,
    })

    assert model.get_property("academic_year_start") == 2024


def test_add_properties_accepts_kebab_case():
    model = ExampleModel()

    model.add_properties({
        "academic-year-start": 2024,
    })

    assert model.get_property("academic_year_start") == 2024


def test_add_properties_respects_exclude_list():
    model = ExampleModel()

    model.add_properties(
        {
            "academicYearStart": 2024,
            "outputFormat": "csv",
        },
        exclude=["academic_year_start"],
    )

    assert model.get_property("academic_year_start") is None
    assert model.get_property("output_format") == "csv"


# ---------------------------------------------------------------------------
# validation
# ---------------------------------------------------------------------------

def test_required_property_found_via_canonical_name():
    model = ExampleModel()

    model.set_property("academicYearStart", 2024)

    model.validate()

    assert model.errors == []


def test_missing_required_property_is_reported():
    model = ExampleModel()

    model.validate()

    assert "Missing required property 'academic_year_start'" in model.errors


def test_unknown_property_detection_uses_canonical_names():
    model = ExampleModel()

    model.set_property("unknownProperty", "value")

    model.validate()

    assert "Unknown property 'unknown_property'" in model.warnings


def test_allowed_values_validation_passes():
    model = ExampleModel()

    model.set_property("academic_year_start", 2024)
    model.set_property("outputFormat", "csv")

    model.validate()

    assert not any(
        "Invalid value" in error
        for error in model.errors
    )


def test_allowed_values_validation_fails():
    model = ExampleModel()

    model.set_property("academic_year_start", 2024)
    model.set_property("outputFormat", "json")

    model.validate()

    assert (
        "Invalid value 'json' for property 'output_format'"
        in model.errors
    )


def test_type_validation_accepts_correct_type():
    model = ExampleModel()

    model.set_property("academicYearStart", 2024)

    model.validate()

    assert not any(
        "expected int" in warning
        for warning in model.warnings
    )


def test_type_validation_warns_for_incorrect_type():
    model = ExampleModel()

    model.set_property("academicYearStart", "2024")

    model.validate()

    assert any(
        "expected int" in warning
        for warning in model.warnings
    )


# ---------------------------------------------------------------------------
# regression tests
# ---------------------------------------------------------------------------

def test_property_can_be_set_in_one_format_and_read_in_another():
    model = ExampleModel()

    model.set_property("academicYearStart", 2024)

    assert model.get_property("academic_year_start") == 2024
    assert model.get_property("academic-year-start") == 2024
    assert model.get_property("AcademicYearStart") == 2024


def test_only_one_property_key_is_created():
    model = ExampleModel()

    model.set_property("academic_year_start", 2024)
    model.set_property("academicYearStart", 2025)

    assert list(model.properties.keys()) == [
        "academic_year_start"
    ]

    assert model.properties["academic_year_start"] == 2025


# --------------------------------------------------------------------------
# has_property
# ---------------------------------------------------------------------------

def test_has_property_accepts_multiple_naming_conventions():
    model = ExampleModel()

    model.set_property("academicYearStart", 2024)

    assert model.has_property("academic_year_start")
    assert model.has_property("academic-year-start")
    assert model.has_property("AcademicYearStart")


def test_has_property_returns_false_when_missing():
    model = ExampleModel()

    assert not model.has_property("academic_year_start")

# ---------------------------------------------------------------------------
# deprecated properties
# ---------------------------------------------------------------------------

class DeprecatedModel(MarioBase):
    def __init__(self):
        super().__init__()

        self.attributes = {
            "old_property": Attribute(
                str,
                deprecated=True,
            ),
        }


def test_check_deprecated_reports_deprecated_properties():
    model = DeprecatedModel()

    model.check_deprecated()

    assert (
        "Property 'old_property' is deprecated"
        in model.warnings
    )

# ---------------------------------------------------------------------------
# required attributes supplied via class property
# ---------------------------------------------------------------------------

class PropertyBackedModel(MarioBase):
    def __init__(self):
        super().__init__()

        self.attributes = {
            "academic_year_start": Attribute(
                int,
                required=True,
            )
        }

    @property
    def academic_year_start(self):
        return 2024


def test_required_property_can_be_supplied_by_attribute():
    model = PropertyBackedModel()

    model.validate()

    assert model.errors == []


# ---------------------------------------------------------------------------
# list type validation
# ---------------------------------------------------------------------------

class ListModel(MarioBase):
    def __init__(self):
        super().__init__()

        self.attributes = {
            "years": Attribute(list[int]),
        }


def test_list_type_validation_warns_when_value_is_not_a_list():
    model = ListModel()

    model.set_property(
        "years",
        "2024",
    )

    model.validate()

    assert any(
        "expected list" in warning
        for warning in model.warnings
    )


def test_list_type_validation_warns_when_items_have_wrong_type():
    model = ListModel()

    model.set_property(
        "years",
        [2024, "2025"],
    )

    model.validate()

    assert any(
        "contains items that are not int"
        in warning
        for warning in model.warnings
    )


def test_list_type_validation_accepts_correct_type():
    model = ListModel()

    model.set_property(
        "years",
        [2024, 2025],
    )

    model.validate()

    assert not any(
        "expected list" in warning
        or "contains items that are not int" in warning
        for warning in model.warnings
    )


def test_list_type_validation_accepts_empty_list():
    model = ListModel()

    model.set_property(
        "years",
        [],
    )

    model.validate()

    assert not any(
        "contains items that are not int"
        in warning
        for warning in model.warnings
    )