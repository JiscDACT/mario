import os

import pytest

from mario.dataset_specification import (
    Constraint,
    DatasetSpecification,
    Measure,
    dataset_specification_from_dict,
    dataset_specification_from_json,
    dataset_specification_to_json,
    filter_measures,
    get_year_starts,
)
from mario.manifest import manifest_from_dict


def test_import_dataset():
    specification_file = os.path.join('test', 'fixtures', 'dataset.json')
    specification = dataset_specification_from_json(file_path=specification_file)

    assert specification.get_property('collection') == 'superstore'
    assert len(specification.measures) == 4
    assert specification.get_property('description') is not None


def test_effective_constraints_returns_explicit_constraints():
    dataset_specification = DatasetSpecification()

    dataset_specification.constraints = [
        Constraint(
            item="Gender",
            allowed_values=["Male"],
        )
    ]

    constraints = dataset_specification.effective_constraints

    assert len(constraints) == 1
    assert constraints[0].item == "Gender"
    assert constraints[0].allowed_values == ["Male"]


def test_effective_constraints_adds_onward_use_constraint():
    dataset_specification = DatasetSpecification()

    dataset_specification.set_property(
        DatasetSpecification.ONWARD_USE_CATEGORY,
        2,
    )

    constraints = dataset_specification.effective_constraints

    assert len(constraints) == 1
    assert constraints[0].item == "Onward use category 2"
    assert constraints[0].allowed_values == [1]


def test_effective_constraints_keeps_explicit_constraints():
    dataset_specification = DatasetSpecification()

    dataset_specification.constraints = [
        Constraint(
            item="Gender",
            allowed_values=["Male"],
        )
    ]

    dataset_specification.set_property(
        DatasetSpecification.ONWARD_USE_CATEGORY,
        2,
    )

    constraints = dataset_specification.effective_constraints

    assert len(constraints) == 2
    assert {"Gender", "Onward use category 2"} == {
        c.item for c in constraints
    }


def test_get_item_names_returns_dimensions_and_measures():
    dataset_specification = DatasetSpecification()

    dataset_specification.dimensions = ["Age"]
    dataset_specification.measures = [
        Measure("Student Count")
    ]

    items = dataset_specification.get_item_names()

    assert items == [
        "Age",
        "Student Count",
    ]


def test_get_item_names_excludes_calculated_measures_when_requested():
    dataset_specification = DatasetSpecification()
    dataset_specification.dimensions = ["Age"]
    dataset_specification.measures = [
        Measure("Student Count"),
        Measure("Double Count", formula="[Student Count] * 2"),
    ]

    assert dataset_specification.get_item_names() == ["Age", "Student Count", "Double Count"]
    assert dataset_specification.get_item_names(exclude_calculated=True) == ["Age", "Student Count"]


def test_get_item_names_includes_constraints_when_requested():
    dataset_specification = DatasetSpecification()

    dataset_specification.dimensions = ["Age"]

    dataset_specification.constraints = [
        Constraint(
            item="Gender",
            allowed_values=["Male"],
        )
    ]

    items = dataset_specification.get_item_names(
        include_constraints=True
    )

    assert items == [
        "Age",
        "Gender",
    ]


def test_get_item_names_includes_effective_constraints():
    dataset_specification = DatasetSpecification()

    dataset_specification.dimensions = ["Age"]

    dataset_specification.set_property(
        DatasetSpecification.ONWARD_USE_CATEGORY,
        2,
    )

    items = dataset_specification.get_item_names(
        include_constraints=True
    )

    assert "Onward use category 2" in items


def test_years_property_returns_year_starts():
    dataset_specification = DatasetSpecification()

    dataset_specification.set_property(
        DatasetSpecification.YEARS,
        "2021/22,2022/23,2023/24",
    )

    assert dataset_specification.years == [2021, 2022, 2023]


def test_years_property_empty_when_not_specified():
    dataset_specification = DatasetSpecification()

    assert dataset_specification.years == []


def test_dataset_from_dict_loads_constraint():
    dataset_specification = dataset_specification_from_dict(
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

    assert len(dataset_specification.constraints) == 1
    assert dataset_specification.constraints[0].item == "Gender"
    assert dataset_specification.constraints[0].allowed_values == ["Male"]


def test_dataset_from_dict_loads_measure_attributes():
    dataset_specification = dataset_specification_from_dict(
        {
            "measures": [
                {
                    "name": "Count",
                    "aggregation": "count",
                    "round_to": 5,
                    "suppress_below": 3,
                    "formula": "A/B",
                    "label": "Rate",
                }
            ]
        }
    )

    measure = dataset_specification.measures[0]

    assert measure.name == "Count"
    assert measure.aggregation == "count"
    assert measure.round_to == 5
    assert measure.suppress_below == 3
    assert measure.formula == "A/B"
    assert measure.label == "Rate"


def test_dataset_to_json_uses_explicit_constraints_by_default():
    dataset_specification = DatasetSpecification()

    dataset_specification.constraints = [
        Constraint(
            item="Gender",
            allowed_values=["Male"],
        )
    ]

    dataset_specification.set_property(
        DatasetSpecification.ONWARD_USE_CATEGORY,
        2,
    )

    result = dataset_specification_to_json(dataset_specification)

    assert len(result["constraints"]) == 1
    assert result["constraints"][0]["item"] == "Gender"


def test_dataset_to_json_can_use_effective_constraints():
    dataset_specification = DatasetSpecification()

    dataset_specification.set_property(
        DatasetSpecification.ONWARD_USE_CATEGORY,
        2,
    )

    result = dataset_specification_to_json(
        dataset_specification,
        use_effective_constraints=True,
    )

    assert result["constraints"] == [
        {
            "item": "Onward use category 2",
            "allowed_values": [1],
        }
    ]


def test_get_year_starts():
    assert get_year_starts(
        ["2021/22", "2022/23", "2023/24"]
    ) == [2021, 2022, 2023]


def test_effective_constraints_does_not_modify_constraints():
    dataset_specification = DatasetSpecification()

    dataset_specification.constraints = [
        Constraint(
            item="Gender",
            allowed_values=["Male"],
        )
    ]

    dataset_specification.set_property(
        DatasetSpecification.ONWARD_USE_CATEGORY,
        2,
    )

    _ = dataset_specification.effective_constraints

    assert len(dataset_specification.constraints) == 1
    assert dataset_specification.constraints[0].item == "Gender"


def test_dataset_roundtrip():
    source = {
        "name": "Test",
        "dimensions": ["Age"],
        "measures": [
            {
                "name": "Count",
            }
        ],
        "constraints": [
            {
                "item": "Gender",
                "allowed_values": ["Male"],
            }
        ],
        "onward_use": 2,
    }

    dataset_specification = dataset_specification_from_dict(source)

    result = dataset_specification_to_json(dataset_specification)

    assert result["constraints"] == source["constraints"]
    assert result["onward_use"] == 2


def test_validate_accepts_mean_and_avg_aggregations():
    dataset_specification = DatasetSpecification()
    dataset_specification.dimensions = ["Age"]
    dataset_specification.measures = [
        Measure(name="A", aggregation="mean"),
        Measure(name="B", aggregation="avg"),
    ]

    dataset_specification.validate()

    assert not dataset_specification.errors
    assert [m.aggregation for m in dataset_specification.measures] == ["mean", "avg"]


def test_validate_rejects_invalid_measure_aggregation():
    dataset_specification = DatasetSpecification()

    dataset_specification.dimensions = ["Age"]

    dataset_specification.measures = [
        Measure(
            name="Count",
            aggregation="banana",
        )
    ]

    dataset_specification.validate()

    assert any(
        "unsupported aggregation"
        in error
        for error in dataset_specification.errors
    )


def test_validate_rejects_duplicate_dimensions():
    dataset_specification = DatasetSpecification()

    dataset_specification.dimensions = [
        "Age",
        "Age",
    ]

    dataset_specification.measures = [
        Measure("Count"),
    ]

    dataset_specification.validate()

    assert any(
        "Duplicate dimension"
        in error
        for error in dataset_specification.errors
    )


def test_items_returns_dimensions_and_measure_objects():
    dataset_specification = DatasetSpecification()

    measure = Measure("Count")

    dataset_specification.dimensions = ["Age"]
    dataset_specification.measures = [measure]

    assert dataset_specification.items == [
        "Age",
        measure,
    ]


def test_effective_constraints_adds_year_constraint():
    dataset_specification = DatasetSpecification()

    dataset_specification.set_property(
        DatasetSpecification.YEARS,
        "2021/22,2022/23",
    )

    constraints = dataset_specification.effective_constraints

    assert len(constraints) == 1

    constraint = constraints[0]

    assert constraint.item == "Academic year start"
    assert constraint.allowed_values == [2021, 2022]


def test_get_item_names_includes_derived_year_constraint():
    dataset_specification = DatasetSpecification()

    dataset_specification.set_property(
        DatasetSpecification.YEARS,
        "2021/22",
    )

    items = dataset_specification.get_item_names(
        include_constraints=True
    )

    assert "Academic year start" in items

LEGACY = {
    "dimensions": ["Age"],
    "measures": ["Count", {"name": "Rate", "aggregation": "avg"}],
    "constraints": [{"item": "Age", "allowed_values": ["18"]}],
}


def test_strict_rejects_legacy_shapes():
    with pytest.raises(ValueError, match="Measure 'Count'"):
        dataset_specification_from_dict(LEGACY, strict=True)


def test_standard_shapes_do_not_warn():
    dataset_specification_from_dict(
        {"measures": [{"name": "Count"}], "constraints": [{"item": "Age", "allowedValues": ["18"]}]},
        strict=True,
    )


def test_manifest_carries_upgrade_warnings():
    with pytest.warns(FutureWarning):
        manifest = manifest_from_dict(LEGACY)

    assert len(manifest.warnings) == 1


def test_measures_setter_rejects_non_measures():
    specification = DatasetSpecification()

    with pytest.raises(TypeError, match="index 1"):
        specification.measures = [Measure("Count"), {"name": "Rate"}]


def test_constraint_keys_are_normalised():
    spec = dataset_specification_from_dict(
        {
            "dimensions": ["Provider"],
            "measures": [{"name": "Count"}],
            "constraints": [
                {
                    "item": "Provider",
                    "allowedValues": ["ABC"]
                }
            ]
        }
    )

    assert spec.constraints[0].allowed_values == ["ABC"]


@pytest.mark.parametrize(
    "value, expected",
    [
        ("2024", [2024]),
        ("2024,2025", [2024, 2025]),
        ("2024, 2025", [2024, 2025]),
        ("2024/25", [2024]),
        ("2024/25,2025/26", [2024, 2025]),
        ([2024], [2024]),
        ([2024, 2025], [2024, 2025]),
        (["2024"], [2024]),
        (["2024", "2025"], [2024, 2025]),
        (["2024/25"], [2024]),
        (["2024/25", "2025/26"], [2024, 2025]),
        (["2024", "2025/26"], [2024, 2025]),
    ],
)
def test_years_normalises_to_year_start_integers(value, expected):
    ds = DatasetSpecification()
    ds.set_property("years", value)

    assert ds.years == expected


def test_years_returns_empty_list_when_not_set():
    ds = DatasetSpecification()

    assert ds.years == []


def test_years_creates_effective_constraint():
    ds = DatasetSpecification()

    ds.set_property("years", "2024/25")

    constraints = {
        c.item: c.allowed_values
        for c in ds.effective_constraints
    }

    assert constraints == {
        "Academic year start": [2024]
    }


def test_years_constraint_uses_multiple_years():
    ds = DatasetSpecification()

    ds.set_property(
        "years",
        ["2023/24", "2024/25"],
    )

    constraints = {
        c.item: c.allowed_values
        for c in ds.effective_constraints
    }

    assert constraints == {
        "Academic year start": [2023, 2024]
    }


def test_years_constraint_is_added_to_explicit_constraints():
    ds = DatasetSpecification()

    ds.constraints = []

    ds.set_property(
        "years",
        "2024/25",
    )

    assert len(ds.effective_constraints) == 1

    constraint = ds.effective_constraints[0]

    assert constraint.item == "Academic year start"
    assert constraint.allowed_values == [2024]


def test_years_constraint_coexists_with_other_constraints():
    ds = DatasetSpecification()

    ds.constraints = [
        Constraint(
            item="Institution",
            allowed_values=["1001"],
        )
    ]

    ds.set_property(
        "years",
        "2024/25",
    )

    constraints = {
        c.item: c.allowed_values
        for c in ds.effective_constraints
    }

    assert constraints == {
        "Institution": ["1001"],
        "Academic year start": [2024],
    }


def test_years_deduplicates_equivalent_values():
    ds = DatasetSpecification()

    ds.set_property(
        "years",
        ["2024", "2024/25"],
    )

    assert ds.years == [2024]


def test_validate_rejects_non_constraint_objects():
    ds = DatasetSpecification()

    ds.dimensions = ["Age"]
    ds.measures = [Measure("Count")]
    ds.constraints = ["not a constraint"]

    ds.validate()

    assert any(
        "Constraint at index 0 must be an object"
        in error
        for error in ds.errors
    )

def test_validate_rejects_constraint_without_item():
    ds = DatasetSpecification()

    ds.dimensions = ["Age"]
    ds.measures = [Measure("Count")]
    ds.constraints = [
        Constraint(
            item=None,
            allowed_values=["Male"],
        )
    ]

    ds.validate()

    assert any(
        "missing 'item'"
        in error
        for error in ds.errors
    )

def test_validate_rejects_constraint_without_allowed_values():
    ds = DatasetSpecification()

    ds.dimensions = ["Age"]
    ds.measures = [Measure("Count")]
    ds.constraints = [
        Constraint(
            item="Gender",
            allowed_values=None,
        )
    ]

    ds.validate()

    assert any(
        "missing 'allowedValues'"
        in error
        for error in ds.errors
    )


def test_validate_rejects_measure_without_name():
    ds = DatasetSpecification()

    ds.dimensions = ["Age"]

    measure = Measure("")
    ds.measures = [measure]

    ds.validate()

    assert any(
        "missing 'name'"
        in error
        for error in ds.errors
    )


def test_validate_requires_dimensions():
    ds = DatasetSpecification()

    ds.measures = [Measure("Count")]

    ds.validate()

    assert "No dimensions specified" in ds.errors


def test_validate_requires_measures():
    ds = DatasetSpecification()

    ds.dimensions = ["Age"]

    ds.validate()

    assert "No measures specified" in ds.errors


def test_contains_measure_accepts_string():
    ds = DatasetSpecification()

    ds.measures = [
        Measure("Count"),
    ]

    assert ds.contains_measure("Count")
    assert not ds.contains_measure("Rate")


def test_contains_measure_accepts_measure_object():
    ds = DatasetSpecification()

    measure = Measure("Count")

    ds.measures = [measure]

    assert ds.contains_measure(measure)


def test_filter_measures_removes_calculated_measures():
    ds = DatasetSpecification()

    ds.measures = [
        Measure("Count"),
        Measure(
            "Double Count",
            formula="[Count] * 2",
        ),
    ]

    filtered = filter_measures(ds)

    assert [
        m.name
        for m in filtered.measures
    ] == ["Count"]


def test_filter_measures_does_not_modify_source():
    ds = DatasetSpecification()

    ds.measures = [
        Measure("Count"),
        Measure(
            "Double Count",
            formula="[Count] * 2",
        ),
    ]

    _ = filter_measures(ds)

    assert len(ds.measures) == 2


def test_years_accepts_mixed_string_and_integer_values():
    ds = DatasetSpecification()

    ds.set_property(
        "years",
        [2024, "2025/26"],
    )

    assert ds.years == [2024, 2025]


def test_import_strips_dimension_names():
    spec = dataset_specification_from_dict({
        "dimensions": [" Academic year ", " Provider "],
        "measures": [{"name": "Students"}],
    })

    assert spec.dimensions == ["Academic year", "Provider"]


def test_import_strips_measure_names():
    spec = dataset_specification_from_dict({
        "dimensions": ["Academic year"],
        "measures": [
            {"name": " Students "},
            {"name": "\tFPE\n"},
        ],
    })

    assert spec.measure_names == ["Students", "FPE"]


def test_import_strips_constraint_item_names():
    spec = dataset_specification_from_dict({
        "dimensions": ["Academic year"],
        "measures": [{"name": "Students"}],
        "constraints": [
            {
                "item": " Provider ",
                "allowed_values": ["ABC"],
            }
        ],
    })

    assert spec.constraints[0].item == "Provider"