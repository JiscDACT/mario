import json
import logging

from mario.base import Attribute, MarioBase
from mario.dataset_specification import DatasetSpecification, Measure

logger = logging.getLogger(__name__)


class Item(MarioBase):

    FIELD_NAME = 'source_field_name'

    def __init__(self):
        super().__init__()
        self._name = ''
        self._description = ''
        self.attributes = {
            # Common attributes
            "name": Attribute(str, required=True),
            "description": Attribute(str, required=True),
            'scope': Attribute(str, required=True),
            'context': Attribute(str, required=True),
            # Metadata attributes
            'extends': Attribute(str),
            'groups': Attribute(list),
            'hierarchies': Attribute(list),
            'formula': Attribute(str),
            'measure': Attribute(str),
            'domain': Attribute(list[str]),
            'range': Attribute(str),
            'pattern': Attribute(str),
            'nullable': Attribute(str),
            'free_text': Attribute(str),
            'format': Attribute(str),
            'default_format': Attribute(str),
            'semantic_role': Attribute(str),
            'continuous': Attribute(str),
            'quality_report_url': Attribute(str),
            'source_field_name': Attribute(str),
            'source_field_id': Attribute(str),
            'definition_url': Attribute(str),
            'notes': Attribute(str),
            'complexity': Attribute(str),
            'datavalue': Attribute(str),
            'identification_risk': Attribute(str),
            'sensitivity': Attribute(str),
            'special_category': Attribute(str),
            # Deprecated
            'data_type': Attribute(str, deprecated=True),
        }

    @property
    def name(self):
        return self._name

    @name.setter
    def name(self, value):
        self._name = value

    @property
    def description(self):
        return self._description

    @description.setter
    def description(self, value):
        self._description = value

    def to_json(self):
        json_representation = {
            "name": self.name,
            "description": self.description
        }
        for key, value in self._properties.items():
            json_representation[key] = value
        return json_representation


def item_from_json(json_representation: dict) -> Item:
    item = Item()
    item._name = json_representation['name']
    item._description = json_representation['description']
    for key, value in json_representation.items():
        if key not in ['name', 'description']:
            item.set_property(key, value)
    return item



class Metadata(Item):

    def __init__(self, name: str = 'Metadata'):
        super().__init__()
        self._items: list[Item] = []
        self.name = name

    def get_metadata(self, item: str | Measure):
        if isinstance(item, Measure):
            name = item.name
        else:
            name = item

        for _item in self._items:
            if _item.name == name:
                return _item
        return None

    @property
    def items(self):
        return self._items

    def add_item(self, item: Item) -> None:
        self._items.append(item)

    def merge_items(self, metadata) -> None:
        for item in metadata.items:
            self.add_item(item)

    def get_hierarchies(self):
        """ Returns a list of all hierarchies in the metadata """
        hierarchies = set()
        for item in self.items:
            if item.get_property('hierarchies') is not None:
                for hierarchy in item.get_property('hierarchies'):
                    hierarchies.add(hierarchy['hierarchy'])
        return list(hierarchies)

    def get_hierarchy(self, name):
        """ Returns an ordered list of the item names in the specified hierarchy """
        items = []
        for item in self.items:
            if item.get_property('hierarchies') is not None:
                for hierarchy in item.get_property('hierarchies'):
                    if hierarchy['hierarchy'] == name:
                        items.append({'name': item.name, 'level': hierarchy['level']})

        # Sort the list of dictionaries by 'level'
        sorted_items = sorted(items, key=lambda x: x['level'])
        # Extract the 'name' values in order
        item_names_in_order = [item['name'] for item in sorted_items]
        return item_names_in_order

    def save(self, file_path: str) -> None:
        json_representation = {
            "collection": {
                "name": self.name,
                "items": []
            }
        }
        for prop in self.properties:
            json_representation['collection'][prop] = self.get_property(prop)

        for item in self._items:
            json_representation['collection']['items'].append(item.to_json())

        with open(file_path, mode='w', encoding='utf-8') as file:
            json.dump(json_representation, file, default=vars)


def metadata_from_json(file_path: str) -> Metadata:
    """ Factory method for creating a Metadata instance from a JSON file"""
    metadata = Metadata()

    with open(file_path, encoding='utf-8') as metadata_file:
        metadata_json = json.load(metadata_file)

    collection = metadata_json['collection']
    metadata.name = collection['name']
    items = 'items'
    name = 'name'

    metadata.add_properties(source=collection, exclude=[name, items])

    for item in collection[items]:
        metadata_item = Item()
        metadata_item.name = item[name]
        if 'description' in item:
            metadata_item.description = item['description']
        metadata_item.add_properties(source=item, exclude=[name, 'description'])
        metadata.add_item(metadata_item)

    return metadata


def remove_redundant_hierarchies(metadata: Metadata):
    """
    Modifies the metadata to remove any hierarchies that contain
    only one item.
    """
    for hierarchy in metadata.get_hierarchies():
        items = metadata.get_hierarchy(hierarchy)
        if len(items) == 1:
            for item in metadata.items:
                if 'hierarchies' in item.properties:
                    item.set_property('hierarchies',  [h for h in item.get_property('hierarchies') if h['hierarchy'] != hierarchy])


def validate_metadata(dataset_specification: DatasetSpecification, metadata: Metadata) :
    """ Checks whether the metadata matches the specification"""
    not_included = []

    for field in dataset_specification.items:
        if metadata.get_metadata(field) is None:
            not_included.append(field)

    if not_included:
        logger.error(dataset_specification.name + ": Some metadata is missing")
        logger.error(not_included)
        return False

    logger.info(dataset_specification.name + ": All metadata present")
    return True