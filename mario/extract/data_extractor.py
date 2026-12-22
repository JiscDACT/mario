import logging
from abc import ABC, abstractmethod

import pandas as pd
from pandas import DataFrame

from mario.data_types import DataTypeHandler
from mario.dataset_specification import DatasetSpecification, Measure
from mario.extract import factory
from mario.extract.configuration import Configuration
from mario.extract.options import CsvOptions
from mario.mapping import Mapping
from mario.metadata import Metadata

logger = logging.getLogger(__name__)


GET_TOTAL_WITHOUT_MEASURE = 'Deprecation warning: Calling get_total() without any measure specified, or with None, ' \
                            'is going to be deprecated in future. Instead you should either call get_row_count(), ' \
                            'or get_total(measure) where the measure exists in the dataset.'


class Extractor(ABC):
    """
    An Extractor is used to extract a dataset from a data source
    according to a dataset specification and a configuration.
    It leverages metadata and uses a mapping to link logical items
    to physical items.
    """

    def __init__(self,
                 configuration: Configuration,
                 dataset_specification: DatasetSpecification,
                 metadata: Metadata | None = None,
                 mapping: Mapping | None = None,
                 ):
        self.configuration = configuration
        self.dataset_specification = dataset_specification
        self.metadata = metadata
        self.mapping = mapping

    @abstractmethod
    def extract(self) -> pd.DataFrame:
        pass


class DataFrameSource(Extractor):
    """
    An extractor that uses a Pandas DataFrame as its data source.
    """

    def __init__(self, dataframe: DataFrame):
        self.dataframe = dataframe

    def extract(self) -> DataFrame:
        return self.dataframe


class DataExtractor:
    """
    A single interface used to extract a dataset from a data source using a dataset specification.
    The actual Extractor can be either explicitly provided, or discovered based
    on the configuration.
    """
    def __init__(self,
                 configuration: Configuration,
                 dataset_specification: DatasetSpecification,
                 metadata: Metadata | None = None,
                 extractor: Extractor | None = None):
        self.configuration = configuration
        self.dataset_specification = dataset_specification
        self.metadata = metadata
        self._data: DataFrame | None = None
        self._query = None
        self._total = 0
        self.mapping = Mapping.for_specification(dataset_specification, metadata, configuration.query_format)

        # Configure dataframe extractor
        if extractor is None:
            self.extractor: Extractor = factory.get_extractor(
                configuration=configuration,
                dataset_specification=dataset_specification,
                metadata=metadata,
                mapping=self.mapping
            )
        else:
            self.extractor: Extractor = extractor

    def __extract__(self):
        """
        Extracts the dataset from the data source using an Extractor. This is
        invoked as necessary and should not be called directly.
        """
        self._data = self.extractor.extract()

    def _get_measure(self, measure: Measure | None = None):
        if measure is None:
            if len(self.dataset_specification.measures) > 0:
                measure = self.dataset_specification.measures[0]
        else:
            if not self.dataset_specification.contains_measure(measure):
                raise ValueError(f"Measure {measure.name} does not exist in dataset specification")
        return measure

    def get_row_count(self):
        """
        Returns the number of rows in the dataset.
        """
        df = self.get_data_frame()
        return len(df)

    def get_total(self, measure: Measure | None = None):
        """
        Returns the total from the dataset, using either the supplied measure, or
        the default measure from the dataset specification if no measure is supplied.
        If an invalid measure is supplied, a ValueError will be raised.
        If no measure is supplied, and no measure exists in the dataset, the row_count()
        is returned instead.
        :param measure: the measure to use
        :return: the sum of the data with the measure
        """
        if measure is None:
            logger.warning(GET_TOTAL_WITHOUT_MEASURE)
        measure = self._get_measure(measure)
        if measure is None:
            return self.get_row_count()
        df = self.get_data_frame()
        self._total = df[measure.name].sum()
        return self._total

    def validate_data(self, data, allow_nulls=True):
        """
        Validates the dataset using the metadata associated with each item.
        """
        from mario.validation import DataFrameValidator

        validator = DataFrameValidator(
            dataset_specification=self.dataset_specification,
            metadata=self.metadata,
            data=data
        )
        return validator.validate_data(allow_nulls)

    def get_data_frame(self) -> DataFrame:
        """
        Returns the dataset as a Pandas DataFrame
        """
        if self._data is None:
            self.__extract__()
        if self._data is None:
            raise RuntimeError(
                "Extractor returned no dataset"
            )
        return self._data

    def save_query(self, file_path: str, formatted: bool = False):
        """
        If the extractor uses a structured query language such as SQL,
        save the query used for extraction to a file.
        :param file_path: the path to save the query to
        :param formatted: whether to format parameters inline; defaults to False
        """
        from mario.extract.query_builder import build_query, get_formatted_query

        if self._query is None:
            self._query = build_query(
                configuration=self.configuration,
                dataset_specification=self.dataset_specification,
                metadata=self.metadata,
            )
        sql = self._query[0]
        if formatted:
            sql = get_formatted_query(self._query[0], self._query[1])
        with open(file_path, mode='w') as file:
            file.write(sql)

    def save_data_as_csv(self, file_path: str, **kwargs) -> str:
        """
        Saves the dataset as a CSV file
        :param file_path: the path to save the dataset to
        :param kwargs: additional arguments to pass to the CSV file
        """
        options = CsvOptions(**kwargs)

        if self._data is None:
            self.__extract__()

        data = self._data.copy()

        if options.validate:
            self.validate_data(data=data, allow_nulls=options.allow_nulls)
        if options.compress_using_gzip:
            compression_options = {'method': 'gzip'}
            file_path = file_path + '.gz'
        else:
            compression_options = None
        data.to_csv(file_path, index=False, compression=compression_options)
        return file_path

    def save_data_as_parquet(self, file_path: str, **kwargs) -> str:
        """
        Saves the dataset as a parquet file
        :param file_path: the path to save the dataset to
        :param kwargs: additional arguments to pass to the parquet file
        """
        if self._data is None:
            self.__extract__()
        if self._data is None:
            raise RuntimeError(
                "Extractor returned no dataset"
            )

        data = self._data.copy()

        handler = DataTypeHandler(
            dataset_specification=self.dataset_specification,
            metadata=self.metadata,
            coerce_errors=self.configuration.coerce_errors,
        )

        schema = handler.get_arrow_schema(
            columns=data.columns.tolist()
        )

        data.to_parquet(file_path, index=False, schema=schema)

        return file_path


