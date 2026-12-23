import logging
from abc import ABC, abstractmethod
from collections.abc import Iterator
from contextlib import contextmanager

import pandas as pd

from mario.dataset_specification import DatasetSpecification, Measure
from mario.extract.configuration import Configuration
from mario.extract.query_builder import build_query, build_totals_query
from mario.mapping import Mapping
from mario.metadata import Metadata

logger = logging.getLogger(__name__)


class QueryExecutor(ABC):
    """
    The adapter that runs SQL against a data source. It owns its connection
    and must release it when iteration finishes, fails or is abandoned.
    """

    @abstractmethod
    def run(self, sql: str, params, chunk_size: int | None = None) -> Iterator[pd.DataFrame]:
        """
        Runs the SQL and yields the result as DataFrames: a single DataFrame
        when chunk_size is None, otherwise chunks of at most chunk_size rows.
        """


class ConnectionQueryExecutor(QueryExecutor, ABC):
    """A QueryExecutor that reads through a DBAPI or SQLAlchemy connection"""

    @abstractmethod
    def connect(self, streaming: bool):
        """Opens a connection; streaming is True when the result will be read in chunks"""

    def run(self, sql, params, chunk_size=None):
        connection = self.connect(streaming=chunk_size is not None)
        try:
            result = pd.read_sql(sql, connection, params=params, chunksize=chunk_size)
            if chunk_size is None:
                yield result
            else:
                yield from result
        finally:
            engine = getattr(connection, "engine", None)
            connection.close()
            if engine is not None:
                engine.dispose()


class SqlAlchemyQueryExecutor(ConnectionQueryExecutor):
    def __init__(self, connection_string: str):
        self.connection_string = connection_string

    def connect(self, streaming):
        from sqlalchemy import create_engine

        connection = create_engine(self.connection_string).connect()
        if streaming:
            connection = connection.execution_options(stream_results=True)
        return connection


class HookQueryExecutor(ConnectionQueryExecutor):
    """Uses the connection of a hook, such as an Airflow database hook"""

    def __init__(self, hook):
        self.hook = hook

    def connect(self, streaming):
        return self.hook.get_conn()


def get_executor(configuration: Configuration) -> QueryExecutor:
    if configuration.query_executor is not None:
        return configuration.query_executor
    if configuration.hook is not None:
        return HookQueryExecutor(configuration.hook)
    if configuration.connection_string:
        return SqlAlchemyQueryExecutor(configuration.connection_string)
    raise ValueError("No query executor, hook or connection string provided")


@contextmanager
def execute_query(
        configuration: Configuration,
        query: list,
        mapping: Mapping | None = None,
        chunk_size: int | None = None,
):
    """
    Runs a built query and gives the resulting DataFrames, with logical column
    names when a mapping is given. The connection is released when the block
    exits, even if the caller stops reading early or raises.
    """
    logger.info("Executing query")
    results = get_executor(configuration).run(query[0], query[1], chunk_size)
    try:
        yield (mapping.to_logical(df) if mapping else df for df in results)
    finally:
        close = getattr(results, "close", None)
        if close is not None:
            close()


def extract_frame(
        configuration: Configuration,
        dataset_specification: DatasetSpecification,
        metadata: Metadata | None,
        mapping: Mapping | None,
) -> pd.DataFrame:
    """Builds and runs the query for a dataset specification, returning one DataFrame"""
    query = build_query(configuration, dataset_specification, metadata)
    with execute_query(configuration, query, mapping) as frames:
        return next(frames)


def fetch_total(
        configuration: Configuration,
        dataset_specification: DatasetSpecification,
        metadata: Metadata | None,
        measure: Measure | None = None,
):
    """The total of a measure, or the row count when no measure is given"""
    query = build_totals_query(configuration, dataset_specification, metadata, measure)
    with execute_query(configuration, query) as frames:
        return next(frames).iat[0, 0]
