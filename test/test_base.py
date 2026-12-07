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