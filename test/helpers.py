# ============================================================================
# Test helpers
# ============================================================================
from mario.data_types import DataTypeHandler
from mario.dataset_specification import DatasetSpecification
from mario.extract.csv import load_csv
from mario.metadata import Item, Metadata


def load_csv_of_items(source, items: list[Item], coerce_errors: bool = False):
    """Loads a CSV whose dimensions are exactly the given items, typed by their formats"""
    dataset_specification = DatasetSpecification()
    dataset_specification.dimensions = [item.name for item in items]
    metadata = Metadata()
    for item in items:
        metadata.add_item(item)
    return load_csv(source, dataset_specification, metadata, coerce_errors=coerce_errors)


def create_type_handler(items:list[Item], coerce_errors: bool = False):
    dataset_specification = DatasetSpecification()
    dataset_specification.dimensions = [item.name for item in items]
    metadata = Metadata()
    for item in items:
        metadata.add_item(item)
    data_type_handler = DataTypeHandler(
        metadata=metadata,
        dataset_specification=dataset_specification,
        coerce_errors=coerce_errors,
    )
    return data_type_handler


def create_item(name, properties=None):
    item = Item()
    item.name = name

    for key, value in (properties or {}).items():
        item.set_property(key, value)

    return item


def create_metadata(items):
    metadata = Metadata()

    for item in items:
        metadata.add_item(item)

    return metadata