import os

import pytest

from mario.dataset_specification import DatasetSpecification
from mario.extract.configuration import Configuration
from mario.metadata import Item, Metadata
from mario.validation import SqlValidator

SCHEMA = 'val"schema'
VIEW = "o'brien \"view\""


@pytest.fixture
def validator():
    from sqlalchemy import create_engine, text
    connection_string = os.environ["CONNECTION_STRING"]
    engine = create_engine(connection_string)
    with engine.begin() as connection:
        connection.execute(text('CREATE SCHEMA IF NOT EXISTS "val""schema"'))
        connection.execute(text('DROP TABLE IF EXISTS "val""schema"."o\'brien ""view"""'))
        connection.execute(text('CREATE TABLE "val""schema"."o\'brien ""view""" '
                                '(country text, city_name text, year int)'))
        connection.execute(text(
            'INSERT INTO "val""schema"."o\'brien ""view""" VALUES '
            "('UK', 'Bath', 2023), ('UK', 'Leeds', 2023), ('France', 'Bath', 2024)"))

    spec = DatasetSpecification()
    spec.dimensions.extend(['Country', 'City'])
    metadata = Metadata()
    for name, level in (('Country', 10), ('City', 20)):
        item = Item()
        item.name = name
        item.set_property('hierarchies', [{'hierarchy': 'Geography', 'level': level}])
        metadata.add_item(item)
    # The physical column comes from the metadata, then the query format
    metadata.get_metadata('City').set_property('source_field_name', 'City Name')

    configuration = Configuration(
        schema=SCHEMA, view=VIEW, connection_string=connection_string, query_format='snake_case')
    with SqlValidator(spec, metadata, configuration) as validator:
        yield validator
    engine.dispose()


def test_sql_validator_with_awkward_names_and_mapped_columns(validator):
    with pytest.raises(ValueError):
        validator.validate_data(check_hierarchies=True)

    # 'Bath' appears under both UK and France; the other checks pass
    assert len(validator.errors) == 1
    assert "Inconsistent hierarchy: Bath" in validator.errors[0]


def test_sql_validator_maps_segmentation_column(validator):
    item = validator.metadata.get_metadata('Country')
    result = validator.__get_column_with_segmentation__(item, 'Year')
    assert len(result) == 2


def test_sql_validator_missing_column_is_reported(validator):
    validator.view = VIEW
    item = Item()
    item.name = 'Missing'
    assert validator.check_column_present(item) is False
    assert "'Missing' in specification is missing" in validator.errors[0]
