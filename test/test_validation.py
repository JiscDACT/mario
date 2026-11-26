import os

import pytest

from extract.data_extractor import DataExtractor, Configuration
from mario.dataset_specification import dataset_from_json, Measure
from mario.metadata import metadata_from_json, Item
from mario.validation import DataFrameValidator, SqlValidator


def get_validator(nulls=False):
    dataset = dataset_from_json(os.path.join('test', 'dataset.json'))
    metadata = metadata_from_json(os.path.join('test', 'metadata.json'))
    filename = 'orders.csv'
    if nulls:
        filename = 'orders_with_nulls.csv'
    _path = os.path.join('test', filename)

    configuration = Configuration(
        file_path=_path
    )
    extractor = DataExtractor(
        dataset_specification=dataset,
        metadata=metadata,
        configuration=configuration
    )
    validator = DataFrameValidator(
        dataset_specification=dataset,
        metadata=metadata,
        data=extractor.get_data_frame()
    )
    return validator


def test_no_nulls():
    validator = get_validator()
    assert validator.validate_data(allow_nulls=False)
    assert len(validator.errors) == 0


def test_nulls():
    validator = get_validator(nulls=True)
    validator.validate_data(allow_nulls=True)
    assert len(validator.errors) == 0
    assert "Validation warning: 'Postal Code' contains NULLs" in validator.warnings

    with pytest.raises(ValueError):
        validator.validate_data(allow_nulls=False)
    assert len(validator.errors) == 1
    assert "Validation error: 'Postal Code' contains NULLs" in validator.errors

def test_missing_column():
    dataset = dataset_from_json(os.path.join('test', 'dataset.json'))
    dataset.dimensions.append('bigliness')
    metadata = metadata_from_json(os.path.join('test', 'metadata.json'))
    item = Item()
    item.name='bigliness'
    metadata.add_item(item)
    _path = os.path.join('test', 'orders.csv')

    configuration = Configuration(
        file_path=_path
    )
    extractor = DataExtractor(
        dataset_specification=dataset,
        metadata=metadata,
        configuration=configuration
    )

    validator = DataFrameValidator(
        dataset_specification=dataset,
        metadata=metadata,
        data=extractor.get_data_frame()
    )

    with pytest.raises(ValueError):
        validator.validate_data(allow_nulls=True)
    assert len(validator.errors) == 1
    assert validator.errors[0] == "Validation error: 'bigliness' in specification is missing from dataset"



# TODO
# Range checks

def test_domain_check():
    dataset = dataset_from_json(os.path.join('test', 'dataset.json'))
    metadata = metadata_from_json(os.path.join('test', 'metadata.json'))
    item = metadata.get_metadata('Ship Mode')
    item.set_property('domain', ["First Class", "Second Class", "Standard Class"])
    _path = os.path.join('test', 'orders.csv')

    configuration = Configuration(
        file_path=_path
    )
    extractor = DataExtractor(
        dataset_specification=dataset,
        metadata=metadata,
        configuration=configuration
    )

    validator = DataFrameValidator(
        dataset_specification=dataset,
        metadata=metadata,
        data=extractor.get_data_frame()
    )

    with pytest.raises(ValueError):
        validator.validate_data(allow_nulls=True)
    assert len(validator.errors) == 1
    assert validator.errors[0] == "Validation error: 'Same Day' is not in domain of 'Ship Mode'"



def test_range_check():
    dataset = dataset_from_json(os.path.join('test', 'dataset.json'))
    metadata = metadata_from_json(os.path.join('test', 'metadata.json'))
    item = metadata.get_metadata('Discount')
    item.set_property('range', [0.0, 0.2])
    _path = os.path.join('test', 'orders.csv')

    configuration = Configuration(
        file_path=_path
    )
    extractor = DataExtractor(
        dataset_specification=dataset,
        metadata=metadata,
        configuration=configuration
    )

    validator = DataFrameValidator(
        dataset_specification=dataset,
        metadata=metadata,
        data=extractor.get_data_frame()
    )

    with pytest.raises(ValueError):
        validator.validate_data(allow_nulls=True)
    assert len(validator.errors) == 1
    assert validator.errors[0] == "Validation error: 'Discount': '0.8' is greater than '0.2'"


def test_pattern_validation_passes():
    dataset = dataset_from_json(os.path.join('test', 'dataset.json'))
    metadata = metadata_from_json(os.path.join('test', 'metadata.json'))
    dataset.dimensions.append('Order Identifier')
    file_path = os.path.join('test', 'orders.csv')

    configuration = Configuration(
        file_path=file_path
    )
    extractor = DataExtractor(
        dataset_specification=dataset,
        metadata=metadata,
        configuration=configuration
    )

    validator = DataFrameValidator(
        dataset_specification=dataset,
        metadata=metadata,
        data=extractor.get_data_frame()
    )

    validator.validate_data(allow_nulls=True)
    assert len(validator.errors) == 0


def test_pattern_validation_fails():
    dataset = dataset_from_json(os.path.join('test', 'dataset.json'))
    metadata = metadata_from_json(os.path.join('test', 'metadata.json'))
    dataset.dimensions.append('Order Identifier')
    item = metadata.get_metadata('Order Identifier')
    item.set_property('pattern', 'US-20\d\d-\d{6}')
    item.set_property('source_field_name', 'Order ID')
    file_path = os.path.join('test', 'orders.csv')

    configuration = Configuration(
        file_path=file_path
    )
    extractor = DataExtractor(
        dataset_specification=dataset,
        metadata=metadata,
        configuration=configuration
    )

    validator = DataFrameValidator(
        dataset_specification=dataset,
        metadata=metadata,
        data=extractor.get_data_frame()
    )

    with pytest.raises(ValueError):
        validator.validate_data(allow_nulls=True)
    assert len(validator.errors) == 102
    assert "Validation error: 'Order Identifier': 'CA-2019-115238' does not match the pattern 'US-20\\d\\d-\\d{6}'" in validator.errors


def test_get_hierarchy_data():
    dataset = dataset_from_json(os.path.join('test', 'dataset.json'))
    metadata = metadata_from_json(os.path.join('test', 'metadata.json'))
    file_path = os.path.join('test', 'orders.csv')

    configuration = Configuration(
        file_path=file_path
    )
    extractor = DataExtractor(
        dataset_specification=dataset,
        metadata=metadata,
        configuration=configuration
    )

    validator = DataFrameValidator(
        dataset_specification=dataset,
        metadata=metadata,
        data=extractor.get_data_frame()
    )

    dimensions = validator.__get_data_for_hierarchy__('Product')
    assert len(dimensions) == 1849
    assert len(dimensions.columns) == 2


def test_check_hierarchies():
    dataset = dataset_from_json(os.path.join('test', 'dataset.json'))
    metadata = metadata_from_json(os.path.join('test', 'metadata.json'))
    file_path = os.path.join('test', 'orders.csv')

    configuration = Configuration(
        file_path=file_path
    )
    extractor = DataExtractor(
        dataset_specification=dataset,
        metadata=metadata,
        configuration=configuration
    )

    validator = DataFrameValidator(
        dataset_specification=dataset,
        metadata=metadata,
        data=extractor.get_data_frame()
    )
    validator.check_hierarchies()

    assert validator.errors == ["Inconsistent hierarchy: 92024 at level Postal Code is represented in multiple higher level categories ('United States', 'West', 'California', 'Encinitas') and ('United States', 'West', 'California', 'San Diego')."]


def test_category_anomalies():
    dataset = dataset_from_json(os.path.join('test', 'dataset.json'))
    metadata = metadata_from_json(os.path.join('test', 'metadata.json'))
    file_path = os.path.join('test', 'orders.csv')

    configuration = Configuration(
        file_path=file_path
    )
    extractor = DataExtractor(
        dataset_specification=dataset,
        metadata=metadata,
        configuration=configuration
    )

    # Introduce a segmentation variable
    df = extractor.get_data_frame()
    df['Year'] = df['Ship Date'].str[-4:]

    validator = DataFrameValidator(
        dataset_specification=dataset,
        metadata=metadata,
        data=df
    )
    validator.check_category_anomalies('Year')

    assert "Validation warning: 'Ship Mode' has potentially anomalous data when segmented by 'Year'" in validator.warnings


def test_all_checks():
    dataset = dataset_from_json(os.path.join('test', 'dataset.json'))
    metadata = metadata_from_json(os.path.join('test', 'metadata.json'))
    file_path = os.path.join('test', 'orders.csv')

    configuration = Configuration(
        file_path=file_path
    )
    extractor = DataExtractor(
        dataset_specification=dataset,
        metadata=metadata,
        configuration=configuration
    )

    # Introduce a segmentation variable
    df = extractor.get_data_frame()
    df['Year'] = df['Ship Date'].str[-4:]

    validator = DataFrameValidator(
        dataset_specification=dataset,
        metadata=metadata,
        data=df
    )
    with pytest.raises(ValueError):
        validator.validate_data(check_hierarchies=True, detect_anomalies=True, segmentation='Year')
    assert len(validator.errors) == 1
    assert len(validator.warnings) == 10


def test_all_checks_sql():
    # Skip this test if we don't have a connection string
    if not os.environ.get('CONNECTION_STRING'):
        pytest.skip("Skipping SQL test as no database configured")

    dataset = dataset_from_json(os.path.join('test', 'dataset.json'))
    metadata = metadata_from_json(os.path.join('test', 'metadata.json'))

    configuration = Configuration(
        view='superstore',
        schema='dev',
        connection_string=os.environ.get("CONNECTION_STRING")
    )

    validator = SqlValidator(
        dataset_specification=dataset,
        metadata=metadata,
        configuration=configuration
    )

    with pytest.raises(ValueError):
        validator.validate_data(check_hierarchies=True, detect_anomalies=False)

    assert len(validator.errors) == 2
    assert len(validator.warnings) == 7


def test_checks_iteratively():
    dataset = dataset_from_json(os.path.join('test', 'dataset.json'))
    metadata = metadata_from_json(os.path.join('test', 'metadata.json'))
    file_path = os.path.join('test', 'orders.csv')

    configuration = Configuration(
        file_path=file_path
    )
    extractor = DataExtractor(
        dataset_specification=dataset,
        metadata=metadata,
        configuration=configuration
    )
    validator = DataFrameValidator(
        dataset_specification=dataset,
        metadata=metadata,
        data=extractor.get_data_frame()
    )
    for item in dataset.items:
        validator.errors = []
        validator.warnings = []
        validator.validate_data_item(item, allow_nulls=False)
        assert validator.errors == []
        if isinstance(item, Measure):
            item = item.name
        if item in ['Ship Date', 'Country/Region', 'State/Province', 'City', 'Product Name', 'Sales', 'Profit']:
            assert len(validator.warnings) == 1
        else:
            assert len(validator.warnings) == 0


def test_check_anomalies_single_field():
    dataset = dataset_from_json(os.path.join('test', 'dataset.json'))
    metadata = metadata_from_json(os.path.join('test', 'metadata.json'))
    file_path = os.path.join('test', 'orders.csv')

    configuration = Configuration(
        file_path=file_path
    )
    extractor = DataExtractor(
        dataset_specification=dataset,
        metadata=metadata,
        configuration=configuration
    )

    # Introduce a segmentation variable
    df = extractor.get_data_frame()
    df['Year'] = df['Ship Date'].str[-4:]

    validator = DataFrameValidator(
        dataset_specification=dataset,
        metadata=metadata,
        data=df
    )
    validator.check_item_for_anomalies('Ship Mode', 'Year')
    assert "Validation warning: 'Ship Mode' has potentially anomalous data when segmented by 'Year'" in validator.warnings

