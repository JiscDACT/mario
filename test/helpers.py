# ============================================================================
# Test helpers
# ============================================================================
from mario.data_types import DataTypeHandler
from mario.dataset_specification import DatasetSpecification
from mario.metadata import Item, Metadata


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