import os

import pandas as pd
import pytest

from mario.dataset_specification import Constraint, DatasetSpecification, Measure
from mario.extract.configuration import Configuration
from mario.extract.query_builder import SubsetQueryBuilder
from mario.extract.streaming import StreamingDataExtractor
from mario.metadata import Item, Metadata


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
    extractor = StreamingDataExtractor(configuration, spec, metadata)
    csv_path = str(tmp_path / "out.csv")
    extractor.stream_sql_to_csv(csv_path)
    parquet_path = str(tmp_path / "out.parquet")
    extractor.stream_sql_to_parquet(parquet_path)

    for df in (pd.read_csv(csv_path), pd.read_parquet(parquet_path)):
        assert sorted(df["fruit"]) == ["%(fruit0)s", "o'range"]
        assert df["volume"].sum() == 6
    engine.dispose()


def test_streaming_closes_connection_on_error(tmp_path):
    from unittest.mock import MagicMock

    spec = DatasetSpecification()
    spec.dimensions.append('fruit')
    spec.measures.append(Measure('volume'))
    metadata = Metadata()
    for name in ('fruit', 'volume'):
        item = Item()
        item.name = name
        metadata.add_item(item)
    configuration = Configuration(schema='s', view='v', query_builder=SubsetQueryBuilder,
                                  connection_string='postgresql://unused')
    extractor = StreamingDataExtractor(configuration, spec, metadata)
    connection = MagicMock(spec=["close"])
    extractor.get_connection = lambda: connection

    for save in (extractor.stream_sql_to_csv, extractor.stream_sql_to_parquet):
        connection.reset_mock()
        with pytest.raises(Exception):
            save(str(tmp_path / "out"))
        connection.close.assert_called_once()
