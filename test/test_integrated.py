import os

import pytest

from mario.dataset_specification import Constraint, dataset_specification_from_json
from mario.extract.data_extractor import Configuration, DataExtractor
from mario.extract.query_builder import SubsetQueryBuilder
from mario.metadata import metadata_from_json


def test_sql_extraction():
    # Skip this test if we don't have a connection string
    if not os.environ.get('CONNECTION_STRING'):
        pytest.skip("Skipping SQL test as no database configured")

    # Set up local test database, drivers and connection string to run this
    dataset_specification = dataset_specification_from_json(os.path.join('test', 'fixtures', 'dataset.json'))
    metadata = metadata_from_json(os.path.join('test', 'fixtures', 'metadata.json'))
    # Add constraints so we test parameter generation
    constraint = Constraint()
    constraint.item = 'Ship Mode'
    constraint.allowed_values = ['First Class']
    dataset_specification.constraints.append(constraint)
    constraint = Constraint()
    constraint.item = 'City'
    constraint.allowed_values = ['Dallas']
    dataset_specification.constraints.append(constraint)

    configuration = Configuration(
        connection_string=os.environ.get("CONNECTION_STRING"),
        schema='dev',
        view='superstore',
        query_builder=SubsetQueryBuilder
    )
    extractor = DataExtractor(
        dataset_specification=dataset_specification,
        metadata=metadata,
        configuration=configuration
    )
    extractor.validate_data(extractor.get_data_frame())
    sql_path = os.path.join('output', 'test_sql_extraction', 'query.sql')
    csv_path = os.path.join('output', 'test_sql_extraction', 'data.csv')
    os.makedirs(os.path.join('output', 'test_sql_extraction'), exist_ok=True)
    extractor.save_data_as_csv(csv_path)
    extractor.save_query(sql_path)


