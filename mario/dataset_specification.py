import json
import warnings
from copy import deepcopy

from mario.base import Attribute, MarioBase, canonical_name

VALID_AGGREGATIONS = ["sum", "avg", "mean", "min", "max", "count", "median"]


class Constraint:
    """
    A restriction placed on the values of a dimension within a
    dataset specification.

    Constraints define which subset of data should be included
    in an extract.
    """
    def __init__(self, item: str | None = None, allowed_values: list | None  = None):
        self.item = item
        self.allowed_values = allowed_values

    def __eq__(self, other: object) -> bool:
        if not isinstance(other, Constraint):
            return False
        return (
                self.item == other.item
                and set(self.allowed_values or []) == set(other.allowed_values or [])
        )

    def to_dict(self) -> dict:
        return {
            "item": self.item,
            "allowed_values": self.allowed_values
        }


class Measure:
    """
    An item that is aggregated, calculated, or analysed.
    """
    def __init__(self,
                 name: str,
                 round_to = None,
                 suppress_below = None,
                 aggregation = 'sum',
                 formula = None,
                 label = None
                 ):
        self.name = name
        self.round_to: float | int | None = round_to
        self.suppress_below: float | int | None = suppress_below
        self.aggregation: str = aggregation
        self.formula: str | None = formula
        self.label: str | None = label

    def __eq__(self, other: object) -> bool:
        if not isinstance(other, Measure):
            return False
        if self.name != other.name:
            return False
        if self.aggregation != other.aggregation:
            return False
        if self.round_to != other.round_to:
            return False
        if self.suppress_below != other.suppress_below:
            return False
        if self.formula != other.formula:
            return False
        return self.label == other.label


    def to_dict(self) -> dict:
        d = {
            "name": self.name,
            "aggregation": self.aggregation,
        }
        if self.round_to is not None:
            d['round_to'] = str(self.round_to)
        if self.suppress_below is not None:
            d['suppress_below'] = str(self.suppress_below)
        if self.formula is not None:
            d['formula'] = self.formula
        if self.label is not None:
            d['label'] = self.label

        return d



class DatasetSpecification(MarioBase):
    """
    Describes a dataset used in analytics, including its dimensions,
    measures, constraints, and associated properties.

    Dataset specifications are used to define the data that should
    be extracted from a data source.
    """
    ONWARD_USE_CATEGORY = 'onward_use_category'
    YEARS = 'years'

    def __init__(self):
        super().__init__()
        self._name: str = ''
        self._measures: list[Measure] = []
        self._dimensions: list[str] = []
        self._constraints: list[Constraint] = []
        self.validation.extend([
            self.check_constraints, self.check_dimensions, self.check_measures
        ])

        self.attributes = {
            # Common attributes
            "name": Attribute(str),
            "description": Attribute(str),
            'datasource': Attribute(str),
            'scope': Attribute(str),
            'context': Attribute(str),
            # Dataset Specification Attributes
            'dimensions':  Attribute(list),
            'measures': Attribute(list[Measure]),
            'constraints': Attribute(list[Constraint]),
            'transformations': Attribute(list),
            'years': Attribute(str),
            'collection':  Attribute(str),
            'population': Attribute(str),
            'onward_use':  Attribute(int)
        }

    def contains_measure(self, measure: str | Measure):
        if isinstance(measure, Measure):
            measure = measure.name
        return measure in self.measure_names

    @property
    def name(self) -> str:
        return self._name

    @name.setter
    def name(self, name: str):
        self._name = name

    @property
    def measures(self) -> list[Measure]:
        return self._measures

    @property
    def measure_names(self) -> list[str]:
        return [m.name for m in self._measures]

    @measures.setter
    def measures(self, measures: list[Measure]):
        for idx, measure in enumerate(measures):
            if not isinstance(measure, Measure):
                raise TypeError(
                    f"Measure at index {idx!s} must be a Measure, not {type(measure).__name__}; "
                    "use dataset_specification_from_dict to build a specification from a dict"
                )
        self._measures = measures

    @property
    def dimensions(self) -> list[str]:
        return self._dimensions

    @dimensions.setter
    def dimensions(self, dimensions: list[str]):
        self._dimensions = dimensions

    @property
    def constraints(self) -> list[Constraint]:
        """
        Returns the constraints explicitly defined with this dataset specification.
        :return:
        """
        return self._constraints

    @property
    def effective_constraints(self) -> list[Constraint]:
        """
        Returns a list of constraints that should be used when extracting
        a dataset for this dataset specification.
        This includes both the constraints that are explicitly
        defined by constraints in the dataset specification, and the
        constraints that are implied by properties in the dataset specification.
        :return:
        """
        constraints = list(self._constraints)

        onward_use = self.get_property(self.ONWARD_USE_CATEGORY)

        if onward_use is not None:
            constraints.append(
                Constraint(
                    item=f"Onward use category {onward_use}",
                    allowed_values=[1],
                )
            )

        if self.years:
            constraints.append(
                Constraint(
                    item="Academic year start",
                    allowed_values=self.years,
                )
            )

        return constraints

    @constraints.setter
    def constraints(self, constraints: list[Constraint]):
        self._constraints = constraints

    @property
    def items(self):
        """
        Returns all items in the dataset specification.
        Items comprise both dimensions and measures.
        """
        return self.dimensions + self.measures

    def get_item_names(
            self,
            include_constraints: bool = False,
            exclude_calculated: bool = False
    ) -> list[str]:
        """
        Returns the names of all items in the dataset specification.

        Items include dimensions and measures. When
        include_constraints=True, items referenced by effective
        constraints are also included. When exclude_calculated=True,
        measures with a formula are left out, leaving only the items
        that must exist in source data.
        """
        items = list[str](self.dimensions)

        items.extend(
            m.name
            for m in self.measures
            if not (exclude_calculated and m.formula)
        )

        if include_constraints:
            items.extend(
                constraint.item
                for constraint in self.effective_constraints if constraint.item
            )

        return list(dict.fromkeys(items))

    @property
    def years(self) -> list[int]:
        """
        Converts a 'years' property into a list of integers
        Examples:
            "2024, 2025" -> [2024, 2025]
            "2024/25" -> [2024]
            ["2024/25", "2025/26"] -> [2024, 2025]
            ["2024", "2024/25"] -> [2024]
        """

        if DatasetSpecification.YEARS in self.properties:
            normalised_years = []
            if isinstance(self.properties[DatasetSpecification.YEARS], str):
                years = self.properties[DatasetSpecification.YEARS].split(',')
            else:
                years = self.properties[DatasetSpecification.YEARS]
            for year in years:
                if isinstance(year, int):
                    normalised_years.append(year)
                else:
                    normalised_years.append(int(year.strip()[:4]))
            return list(dict.fromkeys(normalised_years))
        return []

    def save(self, file_path: str):
        json_representation = {
            "name": self.name,
            "dimensions": self.dimensions,
            "measures": self.measures
        }
        with open(file_path, 'w', encoding='utf-8') as file:
            json.dump(json_representation, file, default=vars)

    def check_dimensions(self):
        if not self.dimensions:
            self.errors.append("No dimensions specified")
            return
        duplicate_dimensions = {
            dimension
            for dimension in self.dimensions
            if self.dimensions.count(dimension) > 1}
        for dimension in duplicate_dimensions:
            self.errors.append(f"Duplicate dimension '{dimension}' specified")

    def check_measures(self):
        if not self.measures:
            self.errors.append("No measures specified")
        for idx, measure in enumerate(self.measures):
            if not isinstance(measure, Measure):
                self.errors.append(f"Measure at index {idx!s} must be an object")
                continue
            if not measure.name:
                self.errors.append(f"Measure at index {idx!s} is missing 'name'")
            if measure.aggregation and measure.aggregation not in VALID_AGGREGATIONS:
                self.errors.append(f"Measure {measure.name} has unsupported aggregation '{measure.aggregation}'")

    def check_constraints(self):
        for idx, constraint in enumerate(self.constraints):
            if not isinstance(constraint, Constraint):
                self.errors.append(f"Constraint at index {idx!s} must be an object")
                continue
            if not constraint.item:
                self.errors.append(f"Constraint at index {idx!s} is missing 'item'")
            if not constraint.allowed_values:
                self.errors.append(f"Constraint at index {idx!s} is missing 'allowedValues'")


def dataset_specification_from_json(file_path: str, strict: bool = False) -> DatasetSpecification:
    with open(file_path, mode='r', encoding='utf-8') as source_file:
        spec = json.load(source_file)
    return dataset_specification_from_dict(spec, strict=strict)


def get_year_starts(years):
    """
    Converts the array of academic year strings for a request into an array of year start integers
    :return: an array of integers for each year start
    """
    year_starts = []
    for year in years:
        year_start = int(year.split('/')[0])
        year_starts.append(year_start)
    return year_starts


def dataset_specification_from_dict(d: dict, strict: bool = False) -> DatasetSpecification:
    """
    A DatasetSpecification from the "dataset" section of a config.json, as a dict.
    Used for config.json itself and, in bypass mode, for the dataset the app names
    for a request.
    """
    dataset_specification = DatasetSpecification()
    dataset_specification.name = d.get('name', 'Dataset')
    dataset_specification.add_properties(d, exclude=['measures', 'constraints', 'dimensions'])
    dataset_specification.constraints = []
    dataset_specification.dimensions = d.get('dimensions', [])
    legacy = []
    for idx, _constraint in enumerate(d.get('constraints') or []):
        constraint = Constraint()
        constraint_data = {
            canonical_name(k): v
            for k, v in _constraint.items()
        }
        constraint.item = constraint_data.get("item")
        constraint.allowed_values = constraint_data.get("allowed_values")
        dataset_specification.constraints.append(constraint)
    measures = []
    for _measure in d.get('measures') or []:
        if isinstance(_measure, str):
            legacy.append(
                f"Measure '{_measure}' is a string; use an object, e.g. {{\"name\": \"{_measure}\"}}"
            )
            measures.append(Measure(_measure))
            continue
        measure = Measure(_measure['name'])
        measure.aggregation = _measure.get('aggregation', 'sum')
        if 'round_to' in _measure:
            measure.round_to = _measure['round_to']
        if 'suppress_below' in _measure:
            measure.suppress_below = _measure['suppress_below']
        if 'formula' in _measure:
            measure.formula = _measure['formula']
        if 'label' in _measure:
            measure.label = _measure['label']
        measures.append(measure)
    dataset_specification.measures = measures
    if legacy:
        message = "Legacy dataset specification upgraded: " + "; ".join(legacy)
        if strict:
            raise ValueError(message)
        dataset_specification.warnings.append(message)
        warnings.warn(message, FutureWarning, stacklevel=2)

    # Clean up names on import, removing any leading or trailing whitespace
    dataset_specification.dimensions = [
        d.strip() for d in dataset_specification.dimensions
    ]
    for measure in dataset_specification.measures:
        measure.name = measure.name.strip()
    for constraint in dataset_specification.constraints:
        if constraint.item is not None:
            constraint.item = constraint.item.strip()

    return dataset_specification


def dataset_specification_to_json(dataset_specification: DatasetSpecification, use_effective_constraints: bool = False) -> dict:
    if use_effective_constraints:
        _constraints = dataset_specification.effective_constraints
    else:
        _constraints = dataset_specification.constraints
    json_representation = {
        "name": dataset_specification.name,
        "dimensions": dataset_specification.dimensions,
        "measures": [
            measure.to_dict() for measure in dataset_specification.measures
        ],
        "constraints": [
            constraint.to_dict() for constraint in _constraints
        ]
    }
    for prop in dataset_specification.properties:
        if prop.lower() not in ['name', 'measures', 'dimensions', 'constraints']:
            json_representation[prop] = dataset_specification.get_property(prop.lower())

    return json_representation


def filter_measures(dataset_specification: DatasetSpecification) -> DatasetSpecification:
    """
    Filters the measures in a dataset specification to only include non-calculated measures
    :param dataset_specification:
    :return: the dataset specification with the calculated measures removed
    """
    filtered = deepcopy(dataset_specification)
    filtered.measures.clear()
    for measure in dataset_specification.measures:
        if not measure.formula:
            filtered.measures.append(measure)
    return filtered