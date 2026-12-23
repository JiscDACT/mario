import os

import pandas as pd
import pytest

from mario.dataset_specification import Constraint, DatasetSpecification, Measure
from mario.extract.configuration import Configuration
from mario.extract.query_builder import SubsetQueryBuilder
from mario.extract.streaming import StreamingSQLDataExtractor
from mario.metadata import Item, Metadata
from test.extract.mocks import FakeQueryExecutor


def test_streaming_applies_query_parameters(tmp_path):
    from sqlalchemy import create_engine, text
    connection_string = os.environ["CONNECTION_STRING"]
    engine = create_engine(connection_string)
    with engine.begin() as connection:
        connection.execute(text("CREATE SCHEMA IF NOT EXISTS stream_test"))
        connection.execute(text("DROP TABLE IF EXISTS stream_test.fruit"))
        connection.execute(text("CREATE TABLE stream_test.fruit (fruit text, volume int)"))
        connection.execute(text(
            "INSERT INTO stream_test.fruit VALUES ('apple', 1), ('o''range', 2), ('%(fruit0)s', 4)"))

    spec = DatasetSpecification()
    spec.dimensions.append('fruit')
    spec.measures.append(Measure('volume'))
    spec.constraints = [Constraint(item='fruit', allowed_values=["o'range", "%(fruit0)s"])]
    configuration = Configuration(
        schema='stream_test', view='fruit', connection_string=connection_string,
        query_builder=SubsetQueryBuilder, query_format='snake_case')

    metadata = Metadata()
    for name in ('fruit', 'volume'):
        item = Item()
        item.name = name
        metadata.add_item(item)
    extractor = StreamingSQLDataExtractor(configuration, spec, metadata)
    csv_path = str(tmp_path / "out.csv")
    extractor.stream_sql_to_csv(csv_path)
    parquet_path = str(tmp_path / "out.parquet")
    extractor.stream_sql_to_parquet(parquet_path)

    for df in (pd.read_csv(csv_path), pd.read_parquet(parquet_path)):
        assert sorted(df["fruit"]) == ["%(fruit0)s", "o'range"]
        assert df["volume"].sum() == 6
    engine.dispose()


def test_streaming_closes_connection_on_error(tmp_path):
    spec = DatasetSpecification()
    spec.dimensions.append('fruit')
    spec.measures.append(Measure('volume'))
    metadata = Metadata()
    for name in ('fruit', 'volume'):
        item = Item()
        item.name = name
        metadata.add_item(item)
    frame = pd.DataFrame({'fruit': ['a', 'b', 'c'], 'volume': [1, 2, 3]})
    executor = FakeQueryExecutor(frame, fail_after=1)
    configuration = Configuration(schema='s', view='v', query_builder=SubsetQueryBuilder,
                                  query_executor=executor)
    extractor = StreamingSQLDataExtractor(configuration, spec, metadata)

    for save in (extractor.stream_sql_to_csv, extractor.stream_sql_to_parquet):
        executor.closed = 0
        with pytest.raises(RuntimeError):
            save(str(tmp_path / "out"), chunk_size=1)
        assert executor.closed == 1
