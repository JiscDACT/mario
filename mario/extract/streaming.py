import logging
from contextlib import contextmanager

import pandas as pd
from mario.extract.options import CsvOptions, OutputOptions

from mario.dataset_specification import DatasetSpecification, Measure
from mario.extract.configuration import Configuration
from mario.extract.data_extractor import (
    GET_TOTAL_WITHOUT_MEASURE,
    DataExtractor,
    Extractor,
)
from mario.metadata import Metadata

logger = logging.getLogger(__name__)


class StreamingDataExtractor(DataExtractor):
    """
    Extension to basic data extractor with additional functions
    supporting streaming data from SQL to output formats without
    holding any data in memory using a data frame
    """

    def __init__(self,
                 configuration: Configuration,
                 dataset_specification: DatasetSpecification,
                 metadata: Metadata,
                 extractor: Extractor | None = None,
                 ):
        super().__init__(configuration, dataset_specification, metadata, extractor)
        self._data = None

    def __build_query__(self):
        logger.info("Building query")
        self._query = ''
        if self.configuration.query_builder is not None:
            from mario.extract.query_builder import QueryBuilder
            query_builder: QueryBuilder = self.configuration.query_builder(
                configuration=self.configuration,
                metadata=self.metadata,
                dataset_specification=self.dataset_specification)
            self._query = query_builder.create_query()
        else:
            raise NotImplementedError

    def get_data_frame(self) -> pd.DataFrame:
        if self._data is None:
            raise NotImplementedError("Dataframe is not available when using a streaming extractor")
        else:
            return self._data

    def get_connection(self):
        from sqlalchemy import create_engine

        if self.configuration.hook is not None:
            return self.configuration.hook.get_conn()

        assert self.configuration.connection_string
        engine = create_engine(self.configuration.connection_string)
        connection = engine.connect().execution_options(stream_results=True)
        return connection

    @contextmanager
    def connection(self):
        """
        Opens a connection with get_connection() and always closes it (and
        disposes the SQLAlchemy engine it came from) when the block exits.
        """
        connection = self.get_connection()
        try:
            yield connection
        finally:
            engine = getattr(connection, "engine", None)
            connection.close()
            if engine is not None:
                engine.dispose()

    def save_data_as_csv(self, file_path: str, **kwargs):
        self.stream_sql_to_csv(file_path=file_path, **kwargs)

    def save_data_as_parquet(self, file_path: str, **kwargs):
        self.stream_sql_to_parquet(
            file_path=file_path,
            **kwargs,
        )

    def _get_measure_total(self, measure: Measure | None):
        if self.configuration.query_builder is not None:
            from mario.extract.query_builder import QueryBuilder
            logger.info("Building totals query")
            query_builder: QueryBuilder = self.configuration.query_builder(
                configuration=self.configuration,
                metadata=self.metadata,
                dataset_specification=self.dataset_specification)
            totals_query = query_builder.create_totals_query(measure=measure)
            with self.connection() as connection:
                totals_df = pd.read_sql(totals_query[0], connection, params=totals_query[1])
            return totals_df.iat[0, 0]
        else:
            raise NotImplementedError

    def get_row_count(self):
        return self._get_measure_total(None)

    def get_total(self, measure: Measure | None = None):
        """
        For totals when streaming data we need to run a totals SQL query separate
        from the main query and use the results of this
        :return: the total value of the query
        """
        if measure is None:
            logger.warning(GET_TOTAL_WITHOUT_MEASURE)
        elif not isinstance(measure, Measure):
            raise TypeError("Measure must be of type Measure")
        measure = self._get_measure(measure)
        if measure is None:
            return self.get_row_count()
        return self._get_measure_total(measure)


    def stream_sql_to_parquet(self, file_path: str, **kwargs):
        """
        Write From SQL to parquet using streaming. No data is held in memory
        apart from chunks of rows as they are read.
        Optionally, data can be validated as it is read.
        """
        import pyarrow as pa
        import pyarrow.parquet as pq

        options = OutputOptions(**kwargs)
        self.__build_query__()
        logger.info("Executing query")

        writer = None
        try:
            with self.connection() as connection:
                for df in pd.read_sql(self._query[0], connection, params=self._query[1],
                                      chunksize=options.chunk_size):
                    df = self.mapping.df_to_logical(df)
                    if options.validate:
                        self.validate_data(allow_nulls=options.allow_nulls, data=df)
                    table = pa.Table.from_pandas(df)
                    if writer is None:
                        writer = pq.ParquetWriter(file_path, table.schema)

                    writer.write_table(table)
        finally:
            if writer is not None:
                writer.close()

    def stream_sql_query_to_csv(self, file_path, query, connection, **kwargs):
        options = CsvOptions(**kwargs)
        if options.compress_using_gzip:
            compression_options = {"method": 'gzip'}
            file_path = file_path + '.gz'
        else:
            compression_options = None

        mode = 'w'
        header = True

        for df in pd.read_sql(query[0], connection, params=query[1], chunksize=options.chunk_size):
            df = self.mapping.df_to_logical(df)
            if options.validate:
                self.validate_data(allow_nulls=options.allow_nulls, data=df)
            df.to_csv(file_path, mode=mode, header=header, index=False, compression=compression_options)
            if header:
                header = False
                mode = "a"


    def stream_sql_to_csv(self, file_path, **kwargs):
        """
        Write From SQL to CSV using streaming. No data is held in memory
        apart from chunks of rows as they are read.
        Optionally, data can be validated as it is read.
        """
        self.__build_query__()
        options = CsvOptions(**kwargs)
        logger.info("Executing query")
        with self.connection() as connection:
            self.stream_sql_query_to_csv(
                file_path=file_path,
                query=self._query,
                connection=connection,
                **kwargs
            )
        if options.compress_using_gzip:
            file_path = file_path + '.gz'
        return file_path


class PartitioningExtractor(StreamingDataExtractor):
    """
    A data extractor that loads from SQL in batches using a specified constraint
    to partition by
    """

    def __init__(self,
                 configuration: Configuration,
                 dataset_specification: DatasetSpecification,
                 metadata: Metadata,
                 partition_column: str
                 ):
        super().__init__(configuration, dataset_specification, metadata)
        self._data = None
        self.partition_column = partition_column
        if partition_column is None:
            raise ValueError("Partition column cannot be None")

    def __get_partition_values__(self) -> list:
        for constraint in self.dataset_specification.constraints:
            if constraint.item == self.partition_column:
                if not constraint.allowed_values:
                    raise ValueError("Partition value cannot be empty")
                return constraint.allowed_values
        raise ValueError(f"Partition column {self.partition_column} not found in constraints")

    def __build_query_using_partition__(self, partition_value):
        logger.info(f"Building query for partition {self.partition_column} with value {partition_value}")
        from copy import deepcopy
        specification = deepcopy(self.dataset_specification)

        partition_found = False
        for constraint in specification.constraints:
            if constraint.item == self.partition_column:
                constraint.allowed_values = [partition_value]
                partition_found = True

        if not partition_found:
            raise ValueError("Partition not found in constraints")

        if self.configuration.query_builder is not None:
            from mario.extract.query_builder import QueryBuilder
            query_builder: QueryBuilder = self.configuration.query_builder(
                configuration=self.configuration,
                metadata=self.metadata,
                dataset_specification=specification)
            query = query_builder.create_query()
        else:
            raise NotImplementedError

        return query

    def __extract_from_sql_using_partition__(self, partition_value):
        logger.info("Executing query")
        assert self.configuration.connection_string
        query = self.__build_query_using_partition__(partition_value=partition_value)
        from sqlalchemy import create_engine
        engine = create_engine(self.configuration.connection_string)
        try:
            with engine.connect() as connection:
                df = pd.read_sql(sql=query[0], con=connection, params=query[1])
        finally:
            engine.dispose()
        if self._data is None:
            self._data = df
        else:
            self._data = pd.concat([self._data, df], axis=0)

    def __extract_from_sql__(self):
        for value in self.__get_partition_values__():
            self.__extract_from_sql_using_partition__(partition_value=value)

    def get_data_frame(self) -> pd.DataFrame:
        raise NotImplementedError()

    def get_row_count(self):
        raise NotImplementedError()

    def get_total(self, measure=None):
        raise NotImplementedError()

    def save_data_as_csv(self, file_path: str, **kwargs):
        self.stream_partition_sql_to_csv(file_path=file_path, **kwargs)

    def stream_partition_sql_to_csv(self, file_path, **kwargs):
        """
        Write From SQL to CSV using streaming. No data is held in memory
        apart from chunks of rows as they are read.
        Optionally, data can be validated as it is read.
        """
        logger.info("Executing query")
        with self.connection() as connection:
            for partition_value in self.__get_partition_values__():
                query = self.__build_query_using_partition__(partition_value=partition_value)
                self.stream_sql_query_to_csv(
                    connection=connection,
                    query=query,
                    file_path=file_path,
                    **kwargs
                )

        return file_path