import os
import tempfile

from mario.dataset_specification import DatasetSpecification, Measure
from mario.metadata import (
    Item,
    Metadata,
    metadata_from_json,
    remove_redundant_hierarchies,
    validate_metadata,
)

METADATA_FILE = os.path.join('test', 'fixtures', 'metadata.json')


def test_load_metadata():
    metadata = metadata_from_json(file_path=METADATA_FILE)
    assert metadata.get_metadata('Ship Mode') is not None
    assert metadata.get_metadata('Ship Mode').description is not None
    assert metadata.get_metadata('Ship Mode').get_property('groups') == ['Shipping']
    assert metadata.get_property('description') is not None


def test_save_metadata():
    metadata = metadata_from_json(file_path=METADATA_FILE)
    metadata.set_property("fruit", "banana")
    with tempfile.NamedTemporaryFile() as file:
        file.close()
        metadata.save(file_path=file.name)
        metadata = metadata_from_json(file.name)
        assert metadata.get_property('fruit') == 'banana'


def test_get_hierarchies():
    metadata = metadata_from_json(METADATA_FILE)
    hierarchies = metadata.get_hierarchies()
    assert len(hierarchies) == 2
    assert 'Product' in hierarchies
    assert 'Location' in hierarchies


def test_get_hierarchy():
    metadata = metadata_from_json(METADATA_FILE)
    products = metadata.get_hierarchy('Product')
    assert products == ['Category', 'Product Name']


def test_get_metadata_returns_none_for_unknown_item():
    metadata = metadata_from_json(METADATA_FILE)

    assert metadata.get_metadata("DOES NOT EXIST") is None


def test_get_metadata_accepts_measure():
    metadata = metadata_from_json(METADATA_FILE)

    item = metadata.get_metadata(
        Measure("Ship Mode")
    )

    assert item is not None
    assert item.name == "Ship Mode"


def test_merge_items_appends_items():
    left = Metadata("left")
    right = Metadata("right")

    item = Item()
    item.name = "Age"

    right.add_item(item)

    left.merge_items(right)

    assert len(left.items) == 1
    assert left.items[0].name == "Age"


def test_remove_redundant_hierarchies_removes_single_item_hierarchy():
    metadata = Metadata()

    item = Item()
    item.name = "Category"

    item.set_property(
        "hierarchies",
        [
            {
                "hierarchy": "Product",
                "level": 1,
            }
        ],
    )

    metadata.add_item(item)

    remove_redundant_hierarchies(metadata)

    assert item.get_property("hierarchies") == []


def test_remove_redundant_hierarchies_keeps_multi_item_hierarchy():
    metadata = Metadata()

    parent = Item()
    parent.name = "Category"
    parent.set_property(
        "hierarchies",
        [{"hierarchy": "Product", "level": 1}]
    )

    child = Item()
    child.name = "Product Name"
    child.set_property(
        "hierarchies",
        [{"hierarchy": "Product", "level": 2}]
    )

    metadata.add_item(parent)
    metadata.add_item(child)

    remove_redundant_hierarchies(metadata)

    assert parent.get_property("hierarchies")
    assert child.get_property("hierarchies")


def test_validate_metadata_passes_when_all_metadata_exists():
    ds = DatasetSpecification()
    ds.dimensions = ["Ship Mode"]
    ds.measures = []

    metadata = metadata_from_json(METADATA_FILE)

    assert validate_metadata(ds, metadata)


def test_validate_metadata_fails_when_metadata_missing():
    ds = DatasetSpecification()
    ds.dimensions = ["Does Not Exist"]
    ds.measures = []

    metadata = metadata_from_json(METADATA_FILE)

    assert not validate_metadata(ds, metadata)


def test_validate_metadata_passes_when_metadata_exists():
    ds = DatasetSpecification()
    ds.dimensions = ["Ship Mode"]
    ds.measures = []

    metadata = metadata_from_json(METADATA_FILE)

    assert validate_metadata(ds, metadata)