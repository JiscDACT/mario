import logging
import re
from typing import get_args, get_origin

logger = logging.getLogger(__name__)


def canonical_name(name: str) -> str:
    name = name.replace("-", "_")

    # FooBar -> Foo_Bar
    name = re.sub(r"(.)([A-Z][a-z]+)", r"\1_\2", name)

    # fooBAR -> foo_BAR
    name = re.sub(r"([a-z0-9])([A-Z])", r"\1_\2", name)

    name = re.sub(r"_+", "_", name)

    return name.strip("_").lower()


class Attribute:
    """
    used to define attribute specifications
    """

    def __init__(self,
                 type, required=False,
                 default_value=None,
                 allowed_values=None,
                 deprecated=False,
                 ):
        self.type = type
        self.default_value = default_value
        self.allowed_values = allowed_values
        self.required = required
        self.deprecated = deprecated


class MarioBase:

    def __init__(self):
        self._properties = {}
        self.attributes: dict[str, Attribute] = {}
        self.warnings = []
        self.errors = []
        self.validation = [
            self.check_unknown_properties,
            self.check_required_properties,
            self.check_property_types,
            self.check_allowed_values
        ]

    @property
    def attributes(self) -> dict[str, Attribute]:
        return self._attributes

    @attributes.setter
    def attributes(self, value: dict[str, Attribute]) -> None:
        """
        Always store attributes using canonical snake_case names.
        """
        self._attributes = {
            canonical_name(name): attr
            for name, attr in value.items()
        }

    def set_property(self, name: str, value) -> None:
        self._properties[canonical_name(name)] = value

    def get_property(self, name: str):
        return self._properties.get(canonical_name(name))

    def has_property(self, name: str) -> bool:
        return canonical_name(name) in self._properties

    def validate(self):
        for validator in self.validation:
            validator()

    def check_deprecated(self):
        for property_name, attr in self.attributes.items():
            if attr.deprecated:
                self.warnings.append(f"Property '{property_name}' is deprecated")

    def check_unknown_properties(self):
        for property_name in self._properties:
            if property_name not in self.attributes:
                self.warnings.append(f"Unknown property '{property_name}'")

    def check_required_properties(self):
        for property_name, attr in self.attributes.items():
            has_property = (
                    property_name in self._properties
                    or hasattr(self, property_name)
            )
            if attr.required and not has_property:
                self.errors.append(
                    f"Missing required property '{property_name}'"
                )

    def check_allowed_values(self):
        for property_name, attr in self.attributes.items():
            if property_name in self.properties and attr.allowed_values:
                value = self.get_property(property_name)
                if value not in attr.allowed_values:
                    self.errors.append(f"Invalid value '{value}' for property '{property_name}'")


    def check_property_types(self):
        """Checks that properties are of the expected data types."""

        for name, attr in self.attributes.items():
            value = self.get_property(name)

            if value is None:
                continue

            expected = attr.type
            origin = get_origin(expected)

            # Simple types: str, int, Measure, etc.
            if origin is None:
                if not isinstance(value, expected):
                    self.warnings.append(
                        f'Property {name} is {type(value)}; expected {expected.__name__}'
                    )
                continue

            # list[T]
            if origin is list:
                if not isinstance(value, list):
                    self.warnings.append(
                        f'Property {name} is {type(value)}; expected list'
                    )
                    continue

                (item_type,) = get_args(expected)

                if not all(isinstance(item, item_type) for item in value):
                    self.warnings.append(
                        f'Property {name} contains items that are not {item_type.__name__}'
                    )

    @property
    def properties(self):
        return self._properties

    def add_properties(self, source, exclude: list[str] | None = None):
        excluded = {
            canonical_name(item)
            for item in exclude
        } if exclude else set()

        for prop_name, value in source.items():

            canonical_prop = canonical_name(prop_name)

            if canonical_prop in excluded:
                continue

            self.set_property(canonical_prop, value)
