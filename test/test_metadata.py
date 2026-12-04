import os
import tempfile

from mario.metadata import metadata_from_json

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