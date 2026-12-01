import os

from mario.dataset_specification import (
    Constraint,
    DatasetSpecification,
    Measure,
    dataset_specification_from_dict,
    dataset_specification_from_json,
    dataset_specification_to_json,
    get_year_starts,
)


def test_import_dataset():
    specification_file = os.path.join('test', 'fixtures', 'dataset.json')
    specification = dataset_specification_from_json(file_path=specification_file)

    assert specification.get_property('collection') == 'superstore'
    assert len(specification.measures) == 4
    assert specification.get_property('description') is not None


def test_effective_constraints_returns_explicit_constraints():
    dataset = DatasetSpecification()

    dataset.constraints = [
        Constraint(
            item="Gender",
            allowed_values=["Male"],
        )
    ]

    constraints = dataset.effective_constraints

    assert len(constraints) == 1
    assert constraints[0].item == "Gender"
    assert constraints[0].allowed_values == ["Male"]


def test_effective_constraints_adds_onward_use_constraint():
    dataset = DatasetSpecification()

    dataset.set_property(
        DatasetSpecification.ONWARD_USE_CATEGORY,
        2,
    )

    constraints = dataset.effective_constraints

    assert len(constraints) == 1
    assert constraints[0].item == "Onward use category 2"
    assert constraints[0].allowed_values == [1]


def test_effective_constraints_keeps_explicit_constraints():
    dataset = DatasetSpecification()

    dataset.constraints = [
        Constraint(
            item="Gender",
            allowed_values=["Male"],
        )
    ]

    dataset.set_property(
        DatasetSpecification.ONWARD_USE_CATEGORY,
        2,
    )

    constraints = dataset.effective_constraints

    assert len(constraints) == 2
    assert {"Gender", "Onward use category 2"} == {
        c.item for c in constraints
    }


def test_get_item_names_returns_dimensions_and_measures():
    dataset = DatasetSpecification()

    dataset.dimensions = ["Age"]
    dataset.measures = [
        Measure("Student Count")
    ]

    items = dataset.get_item_names()

    assert items == {
        "Age",
        "Student Count",
    }


def test_get_item_names_excludes_calculated_measures_when_requested():
    dataset = DatasetSpecification()
    dataset.dimensions = ["Age"]
    dataset.measures = [
        Measure("Student Count"),
        Measure("Double Count", formula="[Student Count] * 2"),
    ]

    assert dataset.get_item_names() == {"Age", "Student Count", "Double Count"}
    assert dataset.get_item_names(exclude_calculated=True) == {"Age", "Student Count"}


def test_get_item_names_includes_constraints_when_requested():
    dataset = DatasetSpecification()

    dataset.dimensions = ["Age"]

    dataset.constraints = [
        Constraint(
            item="Gender",
            allowed_values=["Male"],
        )
    ]

    items = dataset.get_item_names(
        include_constraints=True
    )

    assert items == {
        "Age",
        "Gender",
    }


def test_get_item_names_includes_effective_constraints():
    dataset = DatasetSpecification()

    dataset.dimensions = ["Age"]

    dataset.set_property(
        DatasetSpecification.ONWARD_USE_CATEGORY,
        2,
    )

    items = dataset.get_item_names(
        include_constraints=True
    )

    assert "Onward use category 2" in items


def test_years_property_returns_year_starts():
    dataset = DatasetSpecification()

    dataset.set_property(
        DatasetSpecification.YEARS,
        "2021/22,2022/23,2023/24",
    )

    assert dataset.years == [2021, 2022, 2023]


def test_years_property_empty_when_not_specified():
    dataset = DatasetSpecification()

    assert dataset.years == []


def test_dataset_from_dict_loads_constraint():
    dataset = dataset_specification_from_dict(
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

    assert len(dataset.constraints) == 1
    assert dataset.constraints[0].item == "Gender"
    assert dataset.constraints[0].allowed_values == ["Male"]


def test_dataset_from_dict_loads_measure_attributes():
    dataset = dataset_specification_from_dict(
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

    measure = dataset.measures[0]

    assert measure.name == "Count"
    assert measure.aggregation == "count"
    assert measure.round_to == 5
    assert measure.suppress_below == 3
    assert measure.formula == "A/B"
    assert measure.label == "Rate"


def test_dataset_to_json_uses_explicit_constraints_by_default():
    dataset = DatasetSpecification()

    dataset.constraints = [
        Constraint(
            item="Gender",
            allowed_values=["Male"],
        )
    ]

    dataset.set_property(
        DatasetSpecification.ONWARD_USE_CATEGORY,
        2,
    )

    result = dataset_specification_to_json(dataset)

    assert len(result["constraints"]) == 1
    assert result["constraints"][0]["item"] == "Gender"


def test_dataset_to_json_can_use_effective_constraints():
    dataset = DatasetSpecification()

    dataset.set_property(
        DatasetSpecification.ONWARD_USE_CATEGORY,
        2,
    )

    result = dataset_specification_to_json(
        dataset,
        use_effective_constraints=True,
    )

    assert result["constraints"] == [
        {
            "item": "Onward use category 2",
            "allowedValues": [1],
        }
    ]


def test_get_year_starts():
    assert get_year_starts(
        ["2021/22", "2022/23", "2023/24"]
    ) == [2021, 2022, 2023]


def test_effective_constraints_does_not_modify_constraints():
    dataset = DatasetSpecification()

    dataset.constraints = [
        Constraint(
            item="Gender",
            allowed_values=["Male"],
        )
    ]

    dataset.set_property(
        DatasetSpecification.ONWARD_USE_CATEGORY,
        2,
    )

    _ = dataset.effective_constraints

    assert len(dataset.constraints) == 1
    assert dataset.constraints[0].item == "Gender"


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
                "allowedValues": ["Male"],
            }
        ],
        "onward_use": 2,
    }

    dataset = dataset_specification_from_dict(source)

    result = dataset_specification_to_json(dataset)

    assert result["constraints"] == source["constraints"]
    assert result["onward_use"] == 2


def test_validate_rejects_invalid_measure_aggregation():
    dataset = DatasetSpecification()

    dataset.dimensions = ["Age"]

    dataset.measures = [
        Measure(
            name="Count",
            aggregation="banana",
        )
    ]

    dataset.validate()

    assert any(
        "unsupported aggregation"
        in error
        for error in dataset.errors
    )


def test_validate_rejects_duplicate_dimensions():
    dataset = DatasetSpecification()

    dataset.dimensions = [
        "Age",
        "Age",
    ]

    dataset.measures = [
        Measure("Count"),
    ]

    dataset.validate()

    assert any(
        "Duplicate dimension"
        in error
        for error in dataset.errors
    )


def test_items_returns_dimensions_and_measure_objects():
    dataset = DatasetSpecification()

    measure = Measure("Count")

    dataset.dimensions = ["Age"]
    dataset.measures = [measure]

    assert dataset.items == [
        "Age",
        measure,
    ]


def test_effective_constraints_adds_year_constraint():
    dataset = DatasetSpecification()

    dataset.set_property(
        DatasetSpecification.YEARS,
        "2021/22,2022/23",
    )

    constraints = dataset.effective_constraints

    assert len(constraints) == 1

    constraint = constraints[0]

    assert constraint.item == "Academic year start"
    assert constraint.allowed_values == [2021, 2022]


def test_get_item_names_includes_derived_year_constraint():
    dataset = DatasetSpecification()

    dataset.set_property(
        DatasetSpecification.YEARS,
        "2021/22",
    )

    items = dataset.get_item_names(
        include_constraints=True
    )

    assert "Academic year start" in items