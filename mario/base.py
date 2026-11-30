import logging
from typing import get_args, get_origin

logger = logging.getLogger(__name__)

class Attribute:
    """
    used to define attribute specifications
    """

    def __init__(self,
                 type, required=False,
                 default_value=None,
                 allowed_values=None,
                 deprecated=False,
                 replace: str | None = None,
                 ):
        self.type = type
        self.default_value = default_value
        self.allowed_values = allowed_values
        self.required = required
        self.deprecated = deprecated
        self.replace: str | None = replace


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

    def set_property(self, name, value):
        self._properties[name.lower()] = value

    def get_property(self, name):
        if name.lower() in self._properties:
            return self._properties[name.lower()]
        return None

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
        for prop in source:
            if exclude is None or prop not in exclude:
                # Rename deprecated properties
                if prop in self.attributes and self.attributes[prop] and self.attributes[prop].replace:
                    replace = self.attributes[prop].replace
                    logger.info(f"Replacing property '{prop}' with '{replace}'")
                    self.set_property(replace, source[prop])
                else:
                    self.set_property(prop, source[prop])