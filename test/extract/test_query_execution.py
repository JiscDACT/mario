import sqlite3

import pandas as pd
import pytest

from mario.dataset_specification import Constraint, DatasetSpecification, Measure
from mario.extract.configuration import Configuration
from mario.extract.data_extractor import DataExtractor
from mario.extract.query_builder import SubsetQueryBuilder, ViewBasedQueryBuilder
from mario.extract.query_execution import (
    HookQueryExecutor,
    SqlAlchemyQueryExecutor,
    execute_query,
    fetch_total,
    get_executor,
)
from mario.extract.sql import SqlExtractor
from mario.extract.streaming import PartitioningExtractor, StreamingSQLDataExtractor
from mario.metadata import Item, Metadata
from test.extract.mocks import FakeQueryExecutor


def make_spec_and_metadata(constrained=False):
    spec = DatasetSpecification()
    spec.dimensions.append('Fruit Name')
    spec.measures.append(Measure('Volume'))
    metadata = Metadata()
    for name in ('Fruit Name', 'Volume'):
        item = Item()
        item.name = name
        metadata.add_item(item)
    if constrained:
        constraint = Constraint()
        constraint.item = 'Fruit Name'
        constraint.allowed_values = ['apple']
        spec.constraints.append(constraint)
    return spec, metadata


PHYSICAL = pd.DataFrame({'fruit_name': ['a', 'b', 'c'], 'volume': [1, 2, 3]})


def test_get_executor_precedence():
    explicit = FakeQueryExecutor()
    hook = object()
    assert get_executor(Configuration(query_executor=explicit, hook=hook,
                                      connection_string='sqlite://')) is explicit
    assert isinstance(get_executor(Configuration(hook=hook, connection_string='sqlite://')),
                      HookQueryExecutor)
    assert isinstance(get_executor(Configuration(connection_string='sqlite://')),
                      SqlAlchemyQueryExecutor)
    with pytest.raises(ValueError):
        get_executor(Configuration())


def test_constrained_query_sql_and_params():
    spec, metadata = make_spec_and_metadata(constrained=True)
    executor = FakeQueryExecutor(PHYSICAL)
    configuration = Configuration(schema='s', view='v', query_builder=SubsetQueryBuilder,
                                  query_executor=executor)
    extractor = StreamingSQLDataExtractor(configuration, spec, metadata)
    extractor.__build_query__()
    expected_sql, expected_params = extractor._query
    assert expected_params

    with execute_query(configuration, extractor._query) as frames:
        list(frames)
    sql, params, chunk_size = executor.calls[0]
    assert (sql, params, chunk_size) == (expected_sql, expected_params, None)


def test_streaming_chunks_and_maps_to_logical_names(tmp_path):
    spec, metadata = make_spec_and_metadata()
    executor = FakeQueryExecutor(PHYSICAL)
    configuration = Configuration(schema='s', view='v', query_builder=SubsetQueryBuilder,
                                  query_format='snake_case', query_executor=executor)
    extractor = StreamingSQLDataExtractor(configuration, spec, metadata)

    csv_path = tmp_path / "out.csv"
    extractor.stream_sql_to_csv(str(csv_path), chunk_size=2, validate=False)
    assert list(pd.read_csv(csv_path).columns) == ['Fruit Name', 'Volume']
    assert len(pd.read_csv(csv_path)) == 3
    assert executor.calls[0][2] == 2

    parquet_path = tmp_path / "out.parquet"
    extractor.stream_sql_to_parquet(str(parquet_path), chunk_size=2, validate=False)
    result = pd.read_parquet(parquet_path)
    assert list(result.columns) == ['Fruit Name', 'Volume']
    assert len(result) == 3


def test_totals_go_through_executor():
    spec, metadata = make_spec_and_metadata()
    executor = FakeQueryExecutor(pd.DataFrame({'total': [42]}))
    configuration = Configuration(schema='s', view='v', query_builder=SubsetQueryBuilder,
                                  query_executor=executor)
    assert fetch_total(configuration, spec, metadata, spec.measures[0]) == 42
    assert executor.closed == 1


def test_early_stop_releases_connection():
    executor = FakeQueryExecutor(PHYSICAL)
    configuration = Configuration(query_executor=executor)
    with execute_query(configuration, ['select 1', []], chunk_size=1) as frames:
        next(frames)
    assert executor.closed == 1


class SqliteHook:
    def __init__(self, path):
        self.path = path
        self.connections = []

    def get_conn(self):
        connection = sqlite3.connect(self.path)
        self.connections.append(connection)
        return connection


def test_hook_executor_reads_and_closes(tmp_path):
    path = str(tmp_path / "db.sqlite")
    with sqlite3.connect(path) as connection:
        connection.execute("create table tbl (fruit_name text, volume int)")
        connection.executemany("insert into tbl values (?, ?)", [('a', 1), ('b', 2), ('c', 3)])
    hook = SqliteHook(path)
    executor = HookQueryExecutor(hook)

    frames = list(executor.run("select * from tbl", None, chunk_size=2))
    assert [len(f) for f in frames] == [2, 1]
    with pytest.raises(sqlite3.ProgrammingError):
        hook.connections[0].execute("select 1")


def test_hook_extraction_returns_logical_names(tmp_path):
    path = str(tmp_path / "db.sqlite")
    with sqlite3.connect(path) as connection:
        connection.execute("create table tbl (fruit_name text, volume int)")
        connection.execute("insert into tbl values ('a', 1)")
    spec, metadata = make_spec_and_metadata()
    configuration = Configuration(schema='main', view='tbl', query_builder=ViewBasedQueryBuilder,
                                  query_format='snake_case', hook=SqliteHook(path))
    extractor = DataExtractor(configuration, spec, metadata)
    assert isinstance(extractor.extractor, SqlExtractor)
    df = extractor.get_data_frame()
    assert list(df.columns) == ['Fruit Name', 'Volume']


def make_partitioner(frames, executor_kwargs=None):
    spec, metadata = make_spec_and_metadata(constrained=True)
    spec.constraints[0].allowed_values = ['apple', 'pear']
    executor = FakeQueryExecutor(frames_per_call=frames, **(executor_kwargs or {}))
    configuration = Configuration(schema='s', view='v', query_builder=SubsetQueryBuilder,
                                  query_executor=executor)
    return PartitioningExtractor(configuration, spec, metadata, partition_column='Fruit Name')


def test_partitioned_csv_contains_every_partition(tmp_path):
    extractor = make_partitioner([
        pd.DataFrame({'Fruit Name': ['apple'], 'Volume': [1]}),
        pd.DataFrame({'Fruit Name': ['pear'], 'Volume': [2]}),
    ])
    path = tmp_path / "out.csv"
    extractor.save_data_as_csv(str(path), validate=False)
    assert path.read_text().splitlines() == ['Fruit Name,Volume', 'apple,1', 'pear,2']


def test_partitioned_csv_skips_empty_partitions_and_gzips(tmp_path):
    extractor = make_partitioner([
        pd.DataFrame({'Fruit Name': [], 'Volume': []}),
        pd.DataFrame({'Fruit Name': ['pear'], 'Volume': [2]}),
        pd.DataFrame({'Fruit Name': ['plum'], 'Volume': [3]}),
    ])
    extractor.dataset_specification.constraints[0].allowed_values = ['apple', 'pear', 'plum']
    result = extractor.stream_sql_to_csv(str(tmp_path / "out.csv"), compress_using_gzip=True,
                                         validate=False)
    assert result.endswith('.gz')
    assert list(pd.read_csv(result)['Fruit Name']) == ['pear', 'plum']
