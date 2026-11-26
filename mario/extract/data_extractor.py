import logging
from abc import abstractmethod, ABC

import pandas as pd
from pandas import DataFrame

from mario.extract.configuration import Configuration
from mario.dataset_specification import DatasetSpecification, Measure
from mario.metadata import Metadata
from extract.options import CsvOptions
from mario.mapping import FieldMapping

logger = logging.getLogger(__name__)


GET_TOTAL_WITHOUT_MEASURE = 'Deprecation warning: Calling get_total() without any measure specified, or with None, ' \
                            'is going to be deprecated in future. Instead you should either call get_row_count(), ' \
                            'or get_total(measure) where the measure exists in the dataset.'


class Extractor(ABC):

    def __init__(self,
                 configuration: Configuration,
                 dataset_specification: DatasetSpecification,
                 metadata: Metadata,
                 mapping: FieldMapping,
                 ):
        self.configuration = configuration
        self.dataset_specification = dataset_specification
        self.metadata = metadata
        self.mapping = mapping

    @abstractmethod
    def extract(self) -> pd.DataFrame:
        pass


class DataFrameSource(Extractor):

    def __init__(self, dataframe: DataFrame):
        self.dataframe = dataframe

    def extract(self) -> DataFrame:
        return self.dataframe


def get_extractor(
        configuration: Configuration,
        dataset_specification: DatasetSpecification,
        metadata: Metadata,
        mapping: FieldMapping,
):
    if not configuration:
        raise ValueError("No configuration provided")
    if configuration.file_path is not None and configuration.file_path.endswith('.csv'):
        from mario.extract.csv import CsvExtractor
        return CsvExtractor(
            configuration=configuration,
            dataset_specification=dataset_specification,
            metadata=metadata,
            mapping=mapping
        )
    elif configuration.hook is not None:
        from mario.extract.airflow import AirflowExtractor
        return AirflowExtractor(
            configuration=configuration,
            dataset_specification=dataset_specification,
            metadata=metadata,
            mapping=mapping
        )
    elif configuration.connection_string is not None:
        from mario.extract.sql import SqlExtractor
        return SqlExtractor(
            configuration=configuration,
            dataset_specification=dataset_specification,
            metadata=metadata,
            mapping=mapping
        )
    raise ValueError(
        "Unable to determine extractor type"
    )

class DataExtractor:

    def __init__(self,
                 configuration: Configuration,
                 dataset_specification: DatasetSpecification,
                 metadata: Metadata,
                 extractor: Extractor | None = None):
        self.configuration = configuration
        self.dataset_specification = dataset_specification
        self.metadata = metadata
        self._data: DataFrame | None = None
        self._query = None
        self._total = 0
        self.mapping = FieldMapping(
            query_format=configuration.query_format,
            items=dataset_specification.get_item_names(),
            metadata=metadata
        )

        # Configure dataframe extractor
        if extractor is None:
            self.extractor: Extractor = get_extractor(
                configuration=configuration,
                dataset_specification=dataset_specification,
                metadata=metadata,
                mapping=self.mapping
            )
        else:
            self.extractor: Extractor = extractor

    def __load__(self):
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
        :return: the number of rows in the data
        """
        df = self.get_data_frame()
        return len(df)

    def _get_measure_total(self, measure: Measure):
        df = self.get_data_frame()
        self._total = df[measure.name].sum()
        return self._total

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
        return self._get_measure_total(measure)

    def validate_data(self, data, allow_nulls=True):
        from mario.validation import DataFrameValidator

        validator = DataFrameValidator(
            self.dataset_specification,
            self.metadata,
            data=data
        )
        return validator.validate_data(allow_nulls)

    def get_data_frame(self) -> DataFrame:
        if self._data is None:
            self.__load__()
        if self._data is None:
            raise RuntimeError(
                "Extractor returned no dataframe"
            )
        return self._data

    def save_query(self, file_path: str, formatted: bool = False):
        """
        Output the query used
        :param file_path:
        :param formatted: whether to format parameters inline; defaults to False
        :return:
        """
        from extract.query_builder import get_formatted_query, build_query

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

    def save_data_as_csv(self, file_path: str, **kwargs):
        options = CsvOptions(**kwargs)

        if self._data is None:
            self.__load__()

        data = self._data.copy()

        if options.validate:
            self.validate_data(data=data, allow_nulls=options.allow_nulls)
        if options.compress_using_gzip:
            compression_options = dict(method='gzip')
            file_path = file_path + '.gz'
        else:
            compression_options = None
        data.to_csv(file_path, index=False, compression=compression_options)

    def save_data_as_parquet(self, file_path: str, **kwargs):
        if self._data is None:
            self.__load__()

        data = self._data.copy()

        data.to_parquet(file_path, index=False)


