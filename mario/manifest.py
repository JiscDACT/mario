import logging

from mario.base import Attribute
from mario.dataset_specification import (
    Constraint,
    DatasetSpecification,
    Measure,
    dataset_specification_from_dict,
    dataset_specification_from_json,
)

logger = logging.getLogger(__name__)


class Manifest(DatasetSpecification):

    def __init__(self):
        super().__init__()
        self.attributes = {
            # Common attributes
            "name": Attribute(str, required=True),
            "description": Attribute(str),
            'datasource': Attribute(str, required=True),
            'scope': Attribute(str, required=True),
            'context': Attribute(str, required=True),
            # Dataset Specification Attributes
            'dimensions': Attribute(list, required=True),
            'measures': Attribute(list[Measure], required=True),
            'constraints': Attribute(list[Constraint]),
            'transformations': Attribute(list),
            'years': Attribute(str),
            'collection': Attribute(str),
            'population': Attribute(str),
            # Manifest attributes
            "requested_by": Attribute(str, required=True),
            'prepared_by': Attribute(str),
            'order_reference': Attribute(int),
            'customer_reference': Attribute(str),
            'item_number': Attribute(int),
            'format': Attribute(str,
                                allowed_values=["CSV - Labelled", "CSV - Unlabelled", "Text - Labelled",
                                                     "Text - Unlabelled",
                                                     "Excel", "Excel - Pivot", "Parquet - Labelled",
                                                     "Parquet - Unlabelled"],
                                default_value='CSV - Labelled'
                                ),
            'onward_use_category': Attribute(int, allowed_values=[1, 2, 3]),
            'onwardsUseCategory': Attribute(int, allowed_values=[1, 2, 3], deprecated=True, replace='onward_use_category'),
            'jobCompleted': Attribute(str),
            'field_name_attribute': Attribute(str),
            'access_until': Attribute(str),
            'total': Attribute(str),
        }

def manifest_from_json(file_path: str, strict: bool = False) -> Manifest:
    specification: DatasetSpecification = dataset_specification_from_json(file_path, strict=strict)
    manifest = Manifest()
    manifest.constraints = specification.constraints
    manifest.dimensions = specification.dimensions
    manifest.measures = specification.measures
    manifest._properties = specification.properties
    manifest.warnings.extend(specification.warnings)
    return manifest

def manifest_from_dict(d: dict, strict: bool = False) -> Manifest:
    specification: DatasetSpecification = dataset_specification_from_dict(d, strict=strict)
    manifest = Manifest()
    manifest.constraints = specification.constraints
    manifest.dimensions = specification.dimensions
    manifest.measures = specification.measures
    manifest._properties = specification.properties
    manifest.warnings.extend(specification.warnings)
    return manifest


class ManifestValidator:
    """
    Validates a manifest.json against the expected manifest specification.
    """

    def __init__(self, metadata = None):
        self.metadata = metadata
        self.errors = []
        self.warnings = []

    def validate(self, manifest_path: str):
        """Validates a manifest and returns any errors or warnings."""

        manifest: Manifest = manifest_from_json(manifest_path)
        manifest.validate()
        self.errors = manifest.errors
        self.warnings = manifest.warnings

        if self.metadata is not None:
            self.check_constraint_domains(manifest)
            self.check_year_scope(manifest)

        for warning in self.warnings:
            logger.warning("Manifest validation warning: %s", warning)

        for validation_error in self.errors:
            logger.error("Manifest validation error: %s", validation_error)
        return self.errors, self.warnings

    def check_constraint_domains(self, manifest):
        """Checks that constraint values exist within the item's valid domain."""
        constraints = manifest.constraints
        for idx, constraint in enumerate(constraints):
            item_name = constraint.item
            allowed_values = constraint.allowed_values
            if item_name is None:
                self.errors.append(f"Constraint at index {idx!s} is missing 'item'")
                continue
            if allowed_values is None:
                self.errors.append(f"Constraint at index {idx!s} is missing 'allowedValues'")
                continue
            metadata_item = self.metadata.get_metadata(item_name)
            if metadata_item is None:
                self.errors.append(f"Constraint item '{item_name}' does not exist in metadata")
                continue
            domain = metadata_item.get_property("domain")
            if not domain:
                continue
            for value in allowed_values:
                if value not in domain:
                    self.errors.append(f"'{value}' is not in domain of '{item_name}'")

    def __get_year_start__(self, year_string: str):
        """Converts 2021/22 into 2021."""
        return int(year_string.split("/")[0])

    def __year_in_scope__(self, requested_year: int, metadata_scope):
        """Returns True if the requested year falls within the metadata scope."""
        # Handle string-based year scope
        if isinstance(metadata_scope, str):
            scope = metadata_scope.strip("()")
            if "and prior" in scope:
                end_year = self.__get_year_start__(scope.replace(" and prior", ""))
                return requested_year <= end_year
            if "onwards" in scope:
                start_year = self.__get_year_start__(scope.replace(" onwards", ""))
                return requested_year >= start_year
            self.warnings.append(
                f"Unable to validate year scope '{metadata_scope}' "
                f"because the format is not recognised")
            return True
        # Handle explicit list of supported years
        if isinstance(metadata_scope, list):
            return requested_year in metadata_scope
        # Handle unsupported metadata types
        self.warnings.append(f"Unable to validate year scope '{metadata_scope}' "
                             f"because it is neither a string nor a list")
        return True

    def check_year_scope(self, manifest):
        """Checks whether selected dimensions are valid for requested years."""
        requested_years = manifest.years
        if not requested_years:
            return
        dimensions = manifest.dimensions
        for dimension in dimensions:
            metadata_item = self.metadata.get_metadata(dimension)
            if metadata_item is None:
                continue
            metadata_year_scope = metadata_item.get_property("years")
            if not metadata_year_scope:
                self.warnings.append(
                    f"Unable to validate year scope for '{dimension}' because no metadata year scope was provided")
                continue
            invalid_years = []
            for year in requested_years:
                if not self.__year_in_scope__(year, metadata_year_scope):
                    invalid_years.append(str(year))
            if invalid_years:
                self.warnings.append(
                    f"'{dimension}' is not available for requested year(s): "
                    f"{', '.join(invalid_years)}. Valid scope is "
                    f"'{metadata_year_scope}'")