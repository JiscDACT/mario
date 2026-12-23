import logging

import pandas as pd

from mario.dataset_specification import DatasetSpecification
from mario.extract.configuration import Configuration
from mario.extract.file import FileExtractor
from mario.mapping import Mapping
from mario.metadata import Metadata

logger = logging.getLogger(__name__)


class CsvExtractor(FileExtractor):

    def read(self) -> pd.DataFrame:
        """
        Reads the CSV with logical column names. The header is first resolved by the
        mapping, which raises MissingColumnsError if the data lacks a column that the
        dataset specification declares. Every column with a declared type is read as
        text, so that pandas never guesses a type (which can lose leading zeros or
        precision); the conversion is done in one place, DataTypeHandler.enforce_schema.
        """
        source = self.configuration.file_path
        mapping = self.mapping or Mapping.for_specification(self.dataset_specification)
        declared = self.data_type_handler.get_type_definitions()
        logical_header = mapping.to_logical_names(_read_header(source))

        # Preserve dimension identifiers regardless of metadata availability.
        text_columns = (
                set(self.dataset_specification.dimensions)
                | set(declared)
        )
        text_dtype_map = {
            col: "string"
            for col in logical_header
            if col in text_columns
        }

        return pd.read_csv(
            source,
            header=0,
            names=logical_header,
            dtype=text_dtype_map or None,
        )


def _read_header(filepath_or_buffer):
    """Reads the header row, leaving a buffer ready to be read from the start again"""
    if hasattr(filepath_or_buffer, "seek"):
        position = filepath_or_buffer.tell()
        header = list(pd.read_csv(filepath_or_buffer, nrows=0).columns)
        filepath_or_buffer.seek(position)
        return header
    return list(pd.read_csv(filepath_or_buffer, nrows=0).columns)


def load_csv(filepath_or_buffer,
             dataset_specification: DatasetSpecification,
             metadata: Metadata | None = None,
             mapping: Mapping | None = None,
             coerce_errors: bool = False):
    """
    Loads a CSV file into a Pandas DataFrame, with type enforcement,
    and maps the returned columns using a mapping if supplied
    :param filepath_or_buffer:
    :param dataset_specification:
    :param metadata:
    :param mapping:
    :param coerce_errors: if True, values that cannot be converted become nulls
    instead of raising a DataConversionError
    :return:
    """
    return CsvExtractor(
        configuration=Configuration(file_path=filepath_or_buffer, coerce_errors=coerce_errors),
        dataset_specification=dataset_specification,
        metadata=metadata,
        mapping=mapping,
    ).extract()