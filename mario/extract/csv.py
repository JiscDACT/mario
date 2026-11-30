import logging
from pathlib import Path

import pandas as pd

from mario.dataset_specification import DatasetSpecification
from mario.extract.data_extractor import Extractor
from mario.mapping import FieldMapping
from mario.metadata import Item, Metadata

logger = logging.getLogger(__name__)


class CsvExtractor(Extractor):

    def extract(self) -> pd.DataFrame:
        return load_csv(
            filepath_or_buffer=self.configuration.file_path,
            dataset_specification=self.dataset_specification,
            metadata=self.metadata,
            mapping=self.mapping
        )


INT_TYPES = {"Int16", "Int32", "Int64"}
SAFE_EARLY_TYPES = {"string", "float64"}


TYPE_MAPPINGS = {
    "tinyint": "Int16",
    "smallint": "Int16",
    "integer": "Int32",
    "int": "Int32",
    "bigint": "Int64",
    "float": "float64",
    "double": "float64",
    "real": "float64",
    "numeric": "float64",
    "decimal": "float64",
    "varchar": "string",
    "nvarchar": "string",
    "char": "string",
    "text": "string",
    "varbinary": "string",
    "boolean": "boolean",
    "timestamp": "datetime64[ns]",
    "date": "datetime64[ns]"
}


def get_column_type(item: Item) -> str:
    """
    :param item: a metadata item
    :return: the Pandas column type for the item, based on its metadata
    """
    source_type = 'string'
    # legacy attribute
    if 'DATA_TYPE' in item.properties:
        logger.warning(f'Item {item.name} uses the legacy "DATA_TYPE" attribute; use "format" instead in future')
        source_type = item.get_property('DATA_TYPE').lower()
    # standard attribute
    if 'format' in item.properties:
        source_type = item.get_property('format').lower()
    if source_type in TYPE_MAPPINGS:
        return TYPE_MAPPINGS[source_type]
    return 'string'


def get_column_types(metadata: Metadata) -> dict[str, str]:
    """
    Returns the set of column type mappings for the metadata
    :param metadata:
    :return:
    """
    column_types = {
        item.name: get_column_type(item)
        for item in metadata.items
    }
    return column_types


def to_bool(x):
    if pd.isna(x):
        return pd.NA

    if isinstance(x, bool):
        return x

    # Handle numeric types explicitly
    if isinstance(x, (int, float)):
        if x == 1:
            return True
        if x == 0:
            return False
        return pd.NA

    x_str = str(x).lower().strip()
    if x_str in {"true", "1", "1.0"}:
        return True
    if x_str in {"false", "0", "0.0"}:
        return False
    return pd.NA


def enforce_schema(df: pd.DataFrame, column_types: dict[str, str]) -> pd.DataFrame:
    for col, dtype in column_types.items():
        if col not in df.columns:
            continue

        if dtype == "float64":
            df[col] = pd.to_numeric(df[col], errors="coerce").astype("float64")

        elif dtype in INT_TYPES:
            df[col] = pd.to_numeric(df[col], errors="coerce").astype(dtype)

        elif dtype == "boolean":
            df[col] = df[col].map(to_bool).astype("boolean")

        elif dtype == "datetime64[ns]":
            df[col] = pd.to_datetime(df[col], errors="coerce")

        else:
            df[col] = df[col].astype("string")

    return df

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
        column_types: dict[str, str],
):
    """
    Loads a CSV file into a Pandas DataFrame, with type enforcement,
    :param filepath_or_buffer: filepath or buffer to load
    :param column_types: dict of column types to use
    :return: DataFrame
    """
    import csv

    # Read columns and types from CSV file or buffer
    if isinstance(filepath_or_buffer, (str, Path)):
        with open(filepath_or_buffer, newline="") as f:
            csv_columns = next(csv.reader(f))
    else:
        position = filepath_or_buffer.tell()
        csv_columns = next(csv.reader(filepath_or_buffer))
        filepath_or_buffer.seek(position)
    _column_types = {k: v for k, v in column_types.items() if k in csv_columns}

    # Set to values where given
    for _col, _type in column_types.items():
        _column_types[_col] = _type

    # Create the final column type mappings and date column list
    safe_dtype_map = {}
    date_cols = []
    for col, dtype in column_types.items():
        if dtype in SAFE_EARLY_TYPES:
            safe_dtype_map[col] = dtype
        elif dtype == "datetime64[ns]":
            date_cols.append(col)

    df = pd.read_csv(
        filepath_or_buffer,
        dtype=safe_dtype_map if safe_dtype_map else None,
        parse_dates=date_cols if date_cols else None,
    )

    df = enforce_schema(df, column_types)

    return df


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
    column_types = {}
    if metadata is not None:
        for item in dataset_specification.items:
            meta = metadata.get_metadata(item)
            if meta:
                name = meta.name
                if mapping:
                    name = mapping.map_item(name)
                column_types[name] = meta.get_property('format')

    df = load_csv_with_types(
        filepath_or_buffer,
        column_types,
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