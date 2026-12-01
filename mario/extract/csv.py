import logging

import pandas as pd

from mario.data_types import DataTypeHandler

from mario.dataset_specification import DatasetSpecification
from mario.extract.data_extractor import Extractor
from mario.mapping import Mapping
from mario.metadata import Metadata

logger = logging.getLogger(__name__)


class CsvExtractor(Extractor):

    def extract(self) -> pd.DataFrame:
        return load_csv(
            filepath_or_buffer=self.configuration.file_path,
            dataset_specification=self.dataset_specification,
            metadata=self.metadata,
            mapping=self.mapping,
            coerce_errors=self.configuration.coerce_errors
        )


def minimise_df(df: pd.DataFrame, dataset_specification: DatasetSpecification):
    valid_columns = set(
        dataset_specification.get_item_names(include_constraints=False)
    )
    return df[[col for col in df.columns if col in valid_columns]]

def apply_constraints(
    df: pd.DataFrame,
    dataset: DatasetSpecification
):
    for constraint in dataset.effective_constraints:
        if constraint.item not in df.columns:
            raise ValueError(
                f"Cannot apply constraint '{constraint.item}': "
                f"column not found in dataframe. "
                f"Available columns: {list(df.columns)}"
            )
        df = df[
            df[constraint.item].isin(
                constraint.allowed_values
            )
        ]
    return df

def _read_header(filepath_or_buffer):
    """Reads the header row, leaving a buffer ready to be read from the start again"""
    if hasattr(filepath_or_buffer, "seek"):
        position = filepath_or_buffer.tell()
        header = list(pd.read_csv(filepath_or_buffer, nrows=0).columns)
        filepath_or_buffer.seek(position)
        return header
    return list(pd.read_csv(filepath_or_buffer, nrows=0).columns)


def load_csv_with_types(
        filepath_or_buffer,
        data_type_handler: DataTypeHandler,
        mapping: Mapping | None = None,
):
    """
    Loads a CSV file into a Pandas DataFrame, with type enforcement.
    The header is first resolved to logical names by the mapping, which raises
    MissingColumnsError if the data lacks a column that the dataset
    specification declares. Every column with a declared type is read as text,
    so that pandas never guesses a type (which can lose leading zeros or
    precision); the conversion is done in one place, DataTypeHandler.enforce_schema.
    :param data_type_handler:
    :param filepath_or_buffer: filepath or buffer to load
    :param mapping: maps physical header names to logical names; with none,
    header names are taken to be logical already
    :return: DataFrame with logical column names
    """
    if mapping is None:
        mapping = Mapping.for_specification(data_type_handler.dataset_specification)
    declared = data_type_handler.get_type_definitions()
    logical_header = mapping.to_logical_names(_read_header(filepath_or_buffer))
    text_dtype_map = {col: "string" for col in logical_header if col in declared}

    df = pd.read_csv(
        filepath_or_buffer,
        header=0,
        names=logical_header,
        dtype=text_dtype_map or None,
    )

    return data_type_handler.enforce_schema(df)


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
    data_type_handler = DataTypeHandler(
        dataset_specification=dataset_specification,
        metadata=metadata,
        coerce_errors=coerce_errors,
    )

    df = load_csv_with_types(
        filepath_or_buffer=filepath_or_buffer,
        data_type_handler=data_type_handler,
        mapping=mapping,
    )

    # Apply constraints
    df = apply_constraints(df, dataset_specification)

    # Remove columns not in dataset spec
    df = minimise_df(df, dataset_specification)

    return df