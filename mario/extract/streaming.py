import logging
from abc import ABC, abstractmethod

import pandas as pd

from mario.data_types import DataTypeHandler
from mario.dataset_specification import DatasetSpecification, Measure
from mario.extract.configuration import Configuration
from mario.extract.data_extractor import (
    GET_TOTAL_WITHOUT_MEASURE,
    DataExtractor,
    Extractor,
)
from mario.extract.options import CsvOptions, OutputOptions
from mario.extract.query_builder import build_query
from mario.extract.query_execution import execute_query, fetch_total
from mario.metadata import Metadata

logger = logging.getLogger(__name__)


class StreamingDataExtractor(DataExtractor, ABC):
    """
     Extension to basic data extractor with additional functions
     supporting streaming data to output formats without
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

    @abstractmethod
    def stream_data_to_csv(self, file_path: str, **kwargs) -> str:
        pass

    @abstractmethod
    def stream_data_to_parquet(self, file_path: str, **kwargs) -> str:
        pass

    def save_data_as_csv(self, file_path: str, **kwargs) -> str:
        return self.stream_data_to_csv(file_path=file_path, **kwargs)

    def save_data_as_parquet(self, file_path: str, **kwargs) -> str:
        return self.stream_data_to_parquet(file_path=file_path, **kwargs)


class StreamingSQLDataExtractor(StreamingDataExtractor):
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

    def stream_data_to_csv(self, file_path: str, **kwargs) -> str:
        return self.stream_sql_to_csv(file_path=file_path, **kwargs)

    def stream_data_to_parquet(self, file_path: str, **kwargs) -> str:
        return self.stream_sql_to_parquet(file_path=file_path, **kwargs)

    def __build_query__(self):
        self._query = build_query(self.configuration, self.dataset_specification, self.metadata)

    def get_data_frame(self) -> pd.DataFrame:
        if self._data is None:
            raise NotImplementedError("Dataframe is not available when using a streaming extractor")
        else:
            return self._data

    def _get_measure_total(self, measure: Measure | None):
        return fetch_total(self.configuration, self.dataset_specification, self.metadata, measure)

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

        handler = DataTypeHandler(
            dataset_specification=self.dataset_specification,
            metadata=self.metadata
        )
        schema = handler.get_arrow_schema()

        writer = None
        try:
            with execute_query(self.configuration, self._query, self.mapping,
                               options.chunk_size) as frames:
                for df in frames:

                    if set(df.columns) != set(schema.names):
                        raise ValueError(
                            f"DataFrame columns do not match Arrow schema. "
                            f"Expected: {schema.names}, "
                            f"Actual: {df.columns.tolist()}"
                        )

                    handler.enforce_schema(df)

                    if options.validate:
                        self.validate_data(allow_nulls=options.allow_nulls, data=df)
                    table = pa.Table.from_pandas(df, schema=schema, preserve_index=False)
                    if writer is None:
                        writer = pq.ParquetWriter(file_path, schema)

                    writer.write_table(table)
        finally:
            if writer is not None:
                writer.close()

        return file_path

    def stream_sql_query_to_csv(self, file_path, query, append=False, **kwargs) -> bool:
        """
        Streams a query to CSV. With append, rows are added to a file that already has a header.
        Returns True if any rows were written.
        """
        options = CsvOptions(**kwargs)
        if options.compress_using_gzip:
            compression_options = {"method": 'gzip'}
            file_path = file_path + '.gz'
        else:
            compression_options = None

        mode = 'a' if append else 'w'
        header = not append
        written = False

        with execute_query(self.configuration, query, self.mapping, options.chunk_size) as frames:
            for df in frames:
                if options.validate:
                    self.validate_data(allow_nulls=options.allow_nulls, data=df)
                df.to_csv(file_path, mode=mode, header=header, index=False, compression=compression_options)
                header = False
                mode = "a"
                written = True
        return written

    def stream_sql_to_csv(self, file_path, **kwargs):
        """
        Write From SQL to CSV using streaming. No data is held in memory
        apart from chunks of rows as they are read.
        Optionally, data can be validated as it is read.
        """
        self.__build_query__()
        options = CsvOptions(**kwargs)
        self.stream_sql_query_to_csv(
            file_path=file_path,
            query=self._query,
            **kwargs
        )
        if options.compress_using_gzip:
            file_path = file_path + '.gz'
        return file_path


class PartitioningExtractor(StreamingSQLDataExtractor):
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

        return build_query(self.configuration, specification, self.metadata)

    def get_data_frame(self) -> pd.DataFrame:
        raise NotImplementedError()

    def get_row_count(self):
        raise NotImplementedError()

    def get_total(self, measure=None):
        raise NotImplementedError()

    def stream_sql_to_csv(self, file_path, **kwargs):
        """
        Write From SQL to a single CSV using streaming, running one query per
        partition value. No data is held in memory apart from chunks of rows as
        they are read. Optionally, data can be validated as it is read.
        """
        options = CsvOptions(**kwargs)
        written = False
        for partition_value in self.__get_partition_values__():
            query = self.__build_query_using_partition__(partition_value=partition_value)
            written = self.stream_sql_query_to_csv(
                query=query,
                file_path=file_path,
                append=written,
                **kwargs
            ) or written

        if options.compress_using_gzip:
            file_path = file_path + '.gz'
        return file_path