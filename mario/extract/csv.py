import logging

import pandas as pd

from mario.data_types import (
    LogicalDataType,
    DataTypeHandler,
)

from mario.dataset_specification import DatasetSpecification
from mario.extract.data_extractor import Extractor
from mario.mapping import FieldMapping
from mario.metadata import Metadata

logger = logging.getLogger(__name__)


class CsvExtractor(Extractor):

    def extract(self) -> pd.DataFrame:
        return load_csv(
            filepath_or_buffer=self.configuration.file_path,
            dataset_specification=self.dataset_specification,
            metadata=self.metadata,
            mapping=self.mapping
        )


SAFE_EARLY_TYPES = {
    LogicalDataType.STRING,
    LogicalDataType.DOUBLE,
    LogicalDataType.DECIMAL,
}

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

def load_csv_with_types(
        filepath_or_buffer,
        data_type_handler: DataTypeHandler
):
    """
    Loads a CSV file into a Pandas DataFrame, with type enforcement,
    :param data_type_handler:
    :param filepath_or_buffer: filepath or buffer to load
    :return: DataFrame
    """
    safe_dtype_map = {}

    for col, definition in data_type_handler.get_type_definitions().items():
        if definition in SAFE_EARLY_TYPES:
            safe_dtype_map[col] = definition.pandas_type

    df = pd.read_csv(
        filepath_or_buffer,
        dtype=safe_dtype_map or None,
    )

    return data_type_handler.enforce_schema(df)


def load_csv(filepath_or_buffer,
             dataset_specification: DatasetSpecification,
             metadata: Metadata | None = None,
             mapping: FieldMapping | None = None):
    """
    Loads a CSV file into a Pandas DataFrame, with type enforcement,
    and maps the returned columns using a mapping if supplied
    :param filepath_or_buffer:
    :param dataset_specification:
    :param metadata:
    :param mapping:
    :return:
    """
    # Read columns and types from metadata
    data_type_handler = DataTypeHandler(
        dataset_specification=dataset_specification,
        metadata=metadata,
        mapping=mapping,
    )

    df = load_csv_with_types(
        filepath_or_buffer=filepath_or_buffer,
        data_type_handler=data_type_handler
    )

    # Strip spaces from input columns
    df.columns = [c.strip() for c in df.columns]

    # Map physical to logical column names
    if mapping:
        df = mapping.df_to_logical(df)

    # Strip spaces from output columns
    df.columns = [c.strip() for c in df.columns]

    # Apply constraints
    df = apply_constraints(df, dataset_specification)

    # Remove columns not in dataset spec
    df = minimise_df(df, dataset_specification)


    return df