import logging

import pandas as pd
from data_types import (
    LogicalDataType,
    TypeDefinition,
    enforce_schema,
    get_type_definition,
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
        column_definitions: dict[str, TypeDefinition],
):
    """
    Loads a CSV file into a Pandas DataFrame, with type enforcement,
    :param filepath_or_buffer: filepath or buffer to load
    :param column_types: dict of column types to use
    :return: DataFrame
    """
    safe_dtype_map = {}

    for col, definition in column_definitions.items():
        if definition in SAFE_EARLY_TYPES:
            safe_dtype_map[col] = definition.pandas_type

    df = pd.read_csv(
        filepath_or_buffer,
        dtype=safe_dtype_map or None,
    )

    return enforce_schema(
        df,
        column_definitions,
    )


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

    column_definitions = {}
    if metadata is not None:
        for item in dataset_specification.items:
            meta = metadata.get_metadata(item)
            if meta:
                name = meta.name
                if mapping:
                    name = mapping.map_item(name)
                column_definitions[name] = get_type_definition(meta)

    df = load_csv_with_types(
        filepath_or_buffer,
        column_definitions,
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