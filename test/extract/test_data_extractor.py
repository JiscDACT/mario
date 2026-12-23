import logging
import os
import tempfile
from copy import deepcopy

import pandas as pd
import pytest

from mario.dataset_specification import (
    Constraint,
    Measure,
    dataset_specification_from_json,
)
from mario.extract.csv import CsvExtractor
from mario.extract.data_extractor import Configuration, DataExtractor, DataFrameSource
from mario.extract.query_builder import SubsetQueryBuilder, ViewBasedQueryBuilder
from mario.extract.streaming import PartitioningExtractor, StreamingSQLDataExtractor
from mario.metadata import metadata_from_json

logger = logging.getLogger(__name__)

DATASET = dataset_specification_from_json(os.path.join('test', 'fixtures', 'dataset.json'))
METADATA = metadata_from_json(os.path.join('test', 'fixtures', 'metadata.json'))
ORDERS_PATH = os.path.join('test', 'fixtures', '../fixtures/orders.csv')

def test_data_extractor_loads_csv():

    extractor = DataExtractor(
        configuration=Configuration(
            file_path=ORDERS_PATH
    ),
        dataset_specification=DATASET,
        metadata=METADATA,
    )

    df = extractor.get_data_frame()

    assert len(df) > 2


def test_csv_to_csv():
    configuration = Configuration(
        file_path=ORDERS_PATH
    )
    extractor = DataExtractor(
        dataset_specification=DATASET,
        metadata=METADATA,
        configuration=configuration
    )
    extractor.validate_data(extractor.get_data_frame())
    with tempfile.NamedTemporaryFile(suffix='.csv') as file:
        file.close()
        extractor.save_data_as_csv(file_path=file.name)


def test_stream_sql_to_csv():
    # Skip this test if we don't have a connection string
    if not os.environ.get('CONNECTION_STRING'):
        pytest.skip("Skipping SQL test as no database configured")

    configuration = Configuration(
        connection_string=os.environ.get('CONNECTION_STRING'),
        schema="dev",
        view="superstore",
        query_builder=ViewBasedQueryBuilder
    )
    extractor = StreamingSQLDataExtractor(
        dataset_specification=DATASET,
        metadata=METADATA,
        configuration=configuration
    )
    with tempfile.NamedTemporaryFile(suffix='.csv') as file:
        extractor.stream_sql_to_csv(file_path=file.name, chunk_size=1000)
        df = pd.read_csv(file)
    assert len(df) == 10194


def test_stream_sql_to_csv_with_compression():
    # Skip this test if we don't have a connection string
    if not os.environ.get('CONNECTION_STRING'):
        pytest.skip("Skipping SQL test as no database configured")

    configuration = Configuration(
        connection_string=os.environ.get('CONNECTION_STRING'),
        schema="dev",
        view="superstore",
        query_builder=ViewBasedQueryBuilder
    )
    extractor = StreamingSQLDataExtractor(
        dataset_specification=DATASET,
        metadata=METADATA,
        configuration=configuration
    )
    with tempfile.TemporaryDirectory() as temp_dir:
        file = os.path.join(temp_dir, 'test.csv')
        gzip_path = extractor.stream_sql_to_csv(file_path=file, chunk_size=1000, compress_using_gzip=True)
        df = pd.read_csv(gzip_path)
    assert len(df) == 10194



def test_stream_sql_to_parquet():
    # Skip this test if we don't have a connection string
    if not os.environ.get('CONNECTION_STRING'):
        pytest.skip("Skipping SQL test as no database configured")

    configuration = Configuration(
        connection_string=os.environ.get('CONNECTION_STRING'),
        schema="dev",
        view="superstore",
        query_builder=ViewBasedQueryBuilder
    )
    extractor = StreamingSQLDataExtractor(
        dataset_specification=DATASET,
        metadata=METADATA,
        configuration=configuration
    )
    with tempfile.NamedTemporaryFile(suffix='.parquet') as file:
        extractor.stream_sql_to_parquet(file_path=file.name, chunk_size=1000)
        df = pd.read_parquet(file)
    assert len(df) == 10194


def test_stream_sql_to_csv_with_validation():
    # Skip this test if we don't have a connection string
    if not os.environ.get('CONNECTION_STRING'):
        pytest.skip("Skipping SQL test as no database configured")

    # Restrict ship modes so that validation fails
    metadata = deepcopy(METADATA)
    metadata.get_metadata('Ship Mode').set_property('domain', ["First Class", "Second Class"])
    configuration = Configuration(
        connection_string=os.environ.get('CONNECTION_STRING'),
        schema="dev",
        view="superstore",
        query_builder=ViewBasedQueryBuilder
    )
    extractor = StreamingSQLDataExtractor(
        dataset_specification=DATASET,
        metadata=metadata,
        configuration=configuration
    )
    with tempfile.NamedTemporaryFile(suffix='.csv') as file, pytest.raises(ValueError):
        extractor.stream_sql_to_csv(file_path=file.name, validate=True, chunk_size=1000)


def test_stream_sql_to_csv_only_returns_dataset_items():
    # Skip this test if we don't have a connection string
    if not os.environ.get('CONNECTION_STRING'):
        pytest.skip("Skipping SQL test as no database configured")

    # Remove ship mode
    dataset_specification = deepcopy(DATASET)
    dataset_specification.dimensions.remove('Ship Mode')
    configuration = Configuration(
        connection_string=os.environ.get('CONNECTION_STRING'),
        schema="dev",
        view="superstore",
        query_builder=ViewBasedQueryBuilder
    )
    extractor = StreamingSQLDataExtractor(
        dataset_specification=dataset_specification,
        metadata=METADATA,
        configuration=configuration
    )
    with tempfile.NamedTemporaryFile(suffix='.csv') as file:
        extractor.stream_sql_to_csv(file_path=file.name, validate=False, chunk_size=1000)
        df = pd.read_csv(file.name)
    assert 'Ship Mode' not in df.columns
    # Calculated fields have no physical column to select
    expected = {
        name for name in dataset_specification.get_item_names()
        if not METADATA.get_metadata(name).get_property('formula')
    }
    assert set(df.columns) == expected


def test_column_mapping():
    # Skip this test if we don't have a connection string
    if not os.environ.get('CONNECTION_STRING'):
        pytest.skip("Skipping SQL test as no database configured")

    # Rename 'region' to area
    dataset_specification = deepcopy(DATASET)
    dataset_specification.dimensions.remove('Region')
    dataset_specification.dimensions.append('Area')
    metadata = deepcopy(METADATA)
    meta = metadata.get_metadata('Region')
    meta.name = 'Area'
    meta.set_property('source_field_name', 'Region')
    assert metadata.get_metadata('Area') is not None
    assert metadata.get_metadata('Region') is None
    assert 'Area' in dataset_specification.dimensions
    assert 'Region' not in dataset_specification.dimensions

    configuration = Configuration(
        connection_string=os.environ.get('CONNECTION_STRING'),
        schema="dev",
        view="superstore",
        query_builder=ViewBasedQueryBuilder
    )
    extractor = StreamingSQLDataExtractor(
        dataset_specification=dataset_specification,
        metadata=metadata,
        configuration=configuration
    )
    with tempfile.NamedTemporaryFile(suffix='.csv') as file:
        extractor.stream_sql_to_csv(
            file_path=file.name,
            validate=True,
            chunk_size=1000
        )
        df = pd.read_csv(file.name)
    assert 'Area' in df.columns
    assert 'Region' not in df.columns


def test_csv_extractor_maps_constraint_columns_with_snake_case(tmp_path):
    from mario.dataset_specification import DatasetSpecification
    from test.helpers import create_item, create_metadata

    metadata = create_metadata([
        create_item("Academic Year", {"format": "int"}),
        create_item("Gender", {"format": "string"}),
        create_item("Count", {"format": "int"}),
    ])
    dataset_specification = DatasetSpecification()
    dataset_specification.dimensions = ["Academic Year"]
    dataset_specification.measures = [Measure("Count")]
    dataset_specification.constraints = [Constraint(item="Gender", allowed_values=["F"])]
    path = tmp_path / "data.csv"
    path.write_text("academic_year,gender,count\n2024,F,1\n2024,M,2\n")

    df = DataExtractor(
        configuration=Configuration(file_path=str(path), query_format="snake_case"),
        dataset_specification=dataset_specification,
        metadata=metadata,
    ).get_data_frame()

    assert list(df.columns) == ["Academic Year", "Count"]
    assert df["Count"].tolist() == [1]


def test_csv_totals():
    configuration = Configuration(
        file_path=ORDERS_PATH
    )
    extractor = DataExtractor(
        dataset_specification=DATASET,
        metadata=METADATA,
        configuration=configuration
    )
    extractor.validate_data(extractor.get_data_frame())
    assert extractor.get_total() == 2326534.3543
    assert extractor.get_total(measure=Measure('Sales')) == 2326534.3543
    assert round(extractor.get_total(measure=Measure('Profit')), 4) == 292296.8146


def test_csv_total_profit():
    dataset_specification = deepcopy(DATASET)
    dataset_specification.measures = [Measure(name='Profit')]
    configuration = Configuration(
        file_path=ORDERS_PATH
    )
    extractor = DataExtractor(
        dataset_specification=dataset_specification,
        metadata=METADATA,
        configuration=configuration
    )
    extractor.validate_data(extractor.get_data_frame())
    assert round(extractor.get_total(), 4) == 292296.8146


def test_csv_total_no_measures():
    dataset_specification = deepcopy(DATASET)
    dataset_specification.measures = []
    configuration = Configuration(
        file_path=ORDERS_PATH
    )
    extractor = DataExtractor(
        dataset_specification=dataset_specification,
        metadata=METADATA,
        configuration=configuration
    )
    extractor.validate_data(extractor.get_data_frame())
    assert extractor.get_total() == 10194
    with pytest.raises(ValueError):
        extractor.get_total(measure=Measure('Sales'))


def test_stream_sql_subset_to_csv_with_total():
    # Skip this test if we don't have a connection string
    if not os.environ.get('CONNECTION_STRING'):
        pytest.skip("Skipping SQL test as no database configured")

    dataset_specification = deepcopy(DATASET)
    dataset_specification.measures = [Measure('Sales'), Measure('Profit')]
    dataset_specification.dimensions = ['Product Name']
    configuration = Configuration(
        connection_string=os.environ.get('CONNECTION_STRING'),
        schema="dev",
        view="superstore",
        query_builder=SubsetQueryBuilder
    )
    extractor = StreamingSQLDataExtractor(
        dataset_specification=dataset_specification,
        metadata=METADATA,
        configuration=configuration
    )
    with tempfile.NamedTemporaryFile(suffix='.csv') as file:
        extractor.stream_sql_to_csv(file_path=file.name, chunk_size=1000)
        df = pd.read_csv(file)
    assert len(df) == 1849
    assert round(extractor.get_total(), 4) == 2326534.3543
    assert round(extractor.get_total(measure=Measure('Sales')), 4) == 2326534.3543
    assert round(extractor.get_total(measure=Measure('Profit')), 4) == 292296.8146


def test_stream_sql_view_to_csv_with_total():
    # Skip this test if we don't have a connection string
    if not os.environ.get('CONNECTION_STRING'):
        pytest.skip("Skipping SQL test as no database configured")

    dataset_specification = deepcopy(DATASET)
    dataset_specification.measures = [Measure('Sales')]
    dataset_specification.dimensions = ['Product Name']
    configuration = Configuration(
        connection_string=os.environ.get('CONNECTION_STRING'),
        schema="dev",
        view="superstore",
        query_builder=ViewBasedQueryBuilder
    )
    extractor = StreamingSQLDataExtractor(
        dataset_specification=dataset_specification,
        metadata=METADATA,
        configuration=configuration
    )
    with tempfile.NamedTemporaryFile(suffix='.csv') as file:
        extractor.stream_sql_to_csv(file_path=file.name, chunk_size=1000)
        total = extractor.get_total()
        df = pd.read_csv(file)
    assert len(df) == 10194
    assert round(total, 2) == 2326534.35


def test_streaming_extractor_has_no_data_frame():
    # Skip this test if we don't have a connection string
    if not os.environ.get('CONNECTION_STRING'):
        pytest.skip("Skipping SQL test as no database configured")

    configuration = Configuration(
        connection_string=os.environ.get('CONNECTION_STRING'),
        schema="dev",
        view="superstore",
        query_builder=ViewBasedQueryBuilder
    )
    extractor = StreamingSQLDataExtractor(
        dataset_specification=DATASET,
        metadata=METADATA,
        configuration=configuration
    )
    with pytest.raises(NotImplementedError):
        extractor.get_data_frame()


def test_dataframe_extractor():
    configuration = Configuration()
    configuration.file_path = ORDERS_PATH
    csv_extractor = CsvExtractor(
        configuration=configuration,
        dataset_specification=DATASET,
        metadata=METADATA,
    )
    df = csv_extractor.extract()
    extractor = DataExtractor(
        configuration=Configuration(),
        dataset_specification=DATASET,
        metadata=METADATA,
        extractor=DataFrameSource(df)
    )
    assert extractor.validate_data(extractor.get_data_frame())
    assert extractor.get_total() == 2326534.3543


def test_dataframe_extractor_rejects_incorrect_column_types():
    df = pd.read_csv(ORDERS_PATH)
    extractor = DataExtractor(
        configuration=Configuration(),
        dataset_specification=DATASET,
        metadata=METADATA,
        extractor=DataFrameSource(df)
    )
    with pytest.raises(ValueError):
        extractor.validate_data(extractor.get_data_frame())
    assert extractor.get_total() == 2326534.3543


def test_partitioning_extractor_streaming():
    # Skip this test if we don't have a connection string
    if not os.environ.get('CONNECTION_STRING'):
        pytest.skip("Skipping SQL test as no database configured")

    constraint = Constraint()
    constraint.item = 'City'
    constraint.allowed_values = ['Houston', 'Laredo', 'Springfield']
    dataset_specification = deepcopy(DATASET)
    dataset_specification.constraints.append(constraint)
    configuration = Configuration(
        connection_string=os.environ.get('CONNECTION_STRING'),
        schema="dev",
        view="superstore",
        query_builder=SubsetQueryBuilder
    )
    extractor = PartitioningExtractor(
        configuration=configuration,
        dataset_specification=dataset_specification,
        metadata=METADATA,
        partition_column='City'
    )

    path = os.path.join('output', 'test_partitioning_extractor_streaming')
    csv_file = os.path.join(path, 'test.csv')

    os.makedirs(path, exist_ok=True)

    result = extractor.stream_sql_to_csv(
        file_path=csv_file,
        compress_using_gzip=True
    )
    assert pd.read_csv(result)['City'].nunique() == 3


def test_partitioning_extractor_partition_sql_no_data_in_partition():
    # Skip this test if we don't have a connection string
    if not os.environ.get('CONNECTION_STRING'):
        pytest.skip("Skipping SQL test as no database configured")

    constraint = Constraint()
    constraint.item = 'City'
    constraint.allowed_values = ['Houston', 'Laredo', 'Springfield', 'Banana']
    dataset_specification = deepcopy(DATASET)
    dataset_specification.constraints.append(constraint)
    configuration = Configuration(
        connection_string=os.environ.get('CONNECTION_STRING'),
        schema="dev",
        view="superstore",
        query_builder=SubsetQueryBuilder
    )
    extractor = PartitioningExtractor(
        configuration=configuration,
        dataset_specification=dataset_specification,
        metadata=METADATA,
        partition_column='City'
    )

    path = os.path.join('output', 'test_partitioning_extractor_streaming')
    os.path.join(path, 'test.hyper')
    csv_file = os.path.join(path, 'test.csv')

    os.makedirs(path, exist_ok=True)

    result = extractor.stream_sql_to_csv(
        file_path=csv_file,
        compress_using_gzip=True
    )
    assert pd.read_csv(result)['City'].nunique() == 3


def test_streaming_extractor_get_row_count():
    # Skip if no DB configured
    if not os.environ.get('CONNECTION_STRING'):
        pytest.skip("Skipping SQL test as no database configured")

    configuration = Configuration(
        connection_string=os.environ.get('CONNECTION_STRING'),
        schema="dev",
        view="superstore",
        query_builder=ViewBasedQueryBuilder
    )

    extractor = StreamingSQLDataExtractor(
        dataset_specification=DATASET,
        metadata=METADATA,
        configuration=configuration
    )

    # Trigger streaming so internal totals/row_count are computed
    with tempfile.NamedTemporaryFile(suffix=".csv") as file:
        extractor.stream_sql_to_csv(file_path=file.name, chunk_size=1000)

    # Validate row count
    assert extractor.get_row_count() == 10194


def test_streaming_extractor_get_total():
    # Skip if no DB configured
    if not os.environ.get('CONNECTION_STRING'):
        pytest.skip("Skipping SQL test as no database configured")

    configuration = Configuration(
        connection_string=os.environ.get('CONNECTION_STRING'),
        schema="dev",
        view="superstore",
        query_builder=ViewBasedQueryBuilder
    )

    extractor = StreamingSQLDataExtractor(
        dataset_specification=DATASET,
        metadata=METADATA,
        configuration=configuration
    )

    with tempfile.NamedTemporaryFile(suffix=".csv") as file:
        extractor.stream_sql_to_csv(file_path=file.name, chunk_size=1000)

    # Default measure (dataset.measures[0])
    total_default = extractor.get_total()

    # Explicit measure
    total_sales = extractor.get_total(measure=Measure('Sales'))

    assert round(total_default, 6) == round(2326534.3543, 6)
    assert round(total_sales, 6) == round(2326534.3543, 6)


def test_streaming_extractor_get_total_multiple_measures():
    if not os.environ.get('CONNECTION_STRING'):
        pytest.skip("Skipping SQL test as no database configured")

    dataset_specification = deepcopy(DATASET)
    dataset_specification.measures = [Measure('Sales'), Measure('Profit')]

    configuration = Configuration(
        connection_string=os.environ.get('CONNECTION_STRING'),
        schema="dev",
        view="superstore",
        query_builder=ViewBasedQueryBuilder
    )

    extractor = StreamingSQLDataExtractor(
        dataset_specification=dataset_specification,
        metadata=METADATA,
        configuration=configuration
    )

    with tempfile.NamedTemporaryFile(suffix=".csv") as file:
        extractor.stream_sql_to_csv(file_path=file.name, chunk_size=1000)

    assert round(extractor.get_total(measure=Measure("Sales")), 4) == 2326534.3543
    assert round(extractor.get_total(measure=Measure("Profit")), 4) == 292296.8146


def test_streaming_extractor_get_total_no_measures():
    if not os.environ.get('CONNECTION_STRING'):
        pytest.skip("Skipping SQL test as no database configured")

    dataset_specification = deepcopy(DATASET)
    dataset_specification.measures = []  # no measures

    configuration = Configuration(
        connection_string=os.environ.get('CONNECTION_STRING'),
        schema="dev",
        view="superstore",
        query_builder=ViewBasedQueryBuilder
    )

    extractor = StreamingSQLDataExtractor(
        dataset_specification=dataset_specification,
        metadata=METADATA,
        configuration=configuration
    )

    with tempfile.NamedTemporaryFile(suffix=".csv") as file:
        extractor.stream_sql_to_csv(file_path=file.name, chunk_size=1000)

    # Falls back to row count
    assert extractor.get_total() == 10194

    with pytest.raises(ValueError):
        extractor.get_total(measure=Measure("Sales"))


def test_get_data_frame_fails_when_extractor_returns_none():
    class EmptyExtractor:
        def extract(self):
            return None

    extractor = DataExtractor(
        configuration=Configuration(),
        dataset_specification=DATASET,
        metadata=METADATA,
        extractor=EmptyExtractor(),
    )

    with pytest.raises(
        RuntimeError,
        match="Extractor returned no dataset",
    ):
        extractor.get_data_frame()


def test_save_data_as_csv_with_compression(tmp_path):
    extractor = DataExtractor(
        configuration=Configuration(file_path=ORDERS_PATH),
        dataset_specification=DATASET,
        metadata=METADATA,
    )

    path = tmp_path / "output.csv"

    extractor.save_data_as_csv(
        str(path),
        compress_using_gzip=True,
    )

    compressed = tmp_path / "output.csv.gz"

    assert compressed.exists()

    df = pd.read_csv(compressed)

    assert len(df) == 10194


def test_save_data_as_parquet(tmp_path):
    extractor = DataExtractor(
        configuration=Configuration(file_path=ORDERS_PATH),
        dataset_specification=DATASET,
        metadata=METADATA,
    )

    expected = extractor.get_data_frame()

    path = tmp_path / "output.parquet"
    extractor.save_data_as_parquet(str(path))

    actual = pd.read_parquet(path)

    assert list(actual.columns) == list(expected.columns)
    assert len(actual) == len(expected)

    assert round(actual["Sales"].sum(), 4) == round(
        expected["Sales"].sum(), 4
    )
    assert round(actual["Profit"].sum(), 4) == round(
        expected["Profit"].sum(), 4
    )


def test_save_data_as_parquet_fails_without_dataset(tmp_path):
    class EmptyExtractor:
        def extract(self):
            return None

    extractor = DataExtractor(
        configuration=Configuration(),
        dataset_specification=DATASET,
        metadata=METADATA,
        extractor=EmptyExtractor(),
    )

    with pytest.raises(
        RuntimeError,
        match="Extractor returned no dataset",
    ):
        extractor.save_data_as_parquet(
            str(tmp_path / "output.parquet")
        )

def test_data_extractor_only_extracts_once():
    from unittest.mock import Mock

    source = Mock()
    source.extract.return_value = pd.DataFrame({
        "Sales": [10, 20, 30],
    })

    extractor = DataExtractor(
        configuration=Configuration(),
        dataset_specification=DATASET,
        metadata=METADATA,
        extractor=source,
    )

    first = extractor.get_data_frame()
    second = extractor.get_data_frame()

    assert first is second
    source.extract.assert_called_once()


def test_get_total_rejects_unknown_measure():
    extractor = DataExtractor(
        configuration=Configuration(file_path=ORDERS_PATH),
        dataset_specification=DATASET,
        metadata=METADATA,
    )

    with pytest.raises(
        ValueError,
        match="does not exist in dataset specification",
    ):
        extractor.get_total(
            measure=Measure("Unknown")
        )