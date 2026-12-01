import logging

import pandas as pd

from mario.data_types import DataTypeHandler

from mario.dataset_specification import DatasetSpecification
from mario.extract.data_extractor import Extractor
from mario.mapping import FieldMapping
from mario.metadata import Metadata
from mario.utils import to_snake_case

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

class MissingColumnsError(ValueError):
    """Raised when columns declared in the dataset specification are not in the data"""


def _read_header(filepath_or_buffer):
    """Reads the header row, leaving a buffer ready to be read from the start again"""
    if hasattr(filepath_or_buffer, "seek"):
        position = filepath_or_buffer.tell()
        header = list(pd.read_csv(filepath_or_buffer, nrows=0).columns)
        filepath_or_buffer.seek(position)
        return header
    return list(pd.read_csv(filepath_or_buffer, nrows=0).columns)


def resolve_columns(header: list[str], required: list[str], declared) -> dict[str, str]:
    """
    Matches the columns the dataset specification expects to the CSV header.
    Exact names win; otherwise a header is accepted if it is the only one that
    matches once whitespace, case and punctuation are normalised (so ' Academic Year '
    matches 'academic_year'). Returns a mapping of header name to expected name, and
    raises MissingColumnsError if a required column still cannot be found.
    """
    wanted = list(dict.fromkeys([*required, *declared]))
    renames = {}
    for name in wanted:
        if name in header:
            continue
        key = to_snake_case(name)
        candidates = [
            h for h in header
            if to_snake_case(h) == key and h not in wanted and h not in renames
        ]
        if len(candidates) == 1:
            renames[candidates[0]] = name

    found = set(header) | set(renames.values())
    missing = [name for name in required if name not in found]
    if missing:
        raise MissingColumnsError(
            f"Columns declared in the dataset specification are missing from the data: "
            f"{missing}. Columns found: {header}"
        )
    return renames


def load_csv_with_types(
        filepath_or_buffer,
        data_type_handler: DataTypeHandler
):
    """
    Loads a CSV file into a Pandas DataFrame, with type enforcement.
    Every column with a declared type is read as text, so that pandas never
    guesses a type (which can lose leading zeros or precision); the conversion
    is done in one place, DataTypeHandler.enforce_schema.
    Raises MissingColumnsError if the data lacks a column that the dataset
    specification declares, after normalising the header names.
    :param data_type_handler:
    :param filepath_or_buffer: filepath or buffer to load
    :return: DataFrame
    """
    declared = data_type_handler.get_type_definitions()
    required = data_type_handler.dataset_specification.get_item_names(
        include_constraints=True, exclude_calculated=True
    )
    if data_type_handler.mapping:
        required = {data_type_handler.mapping.map_item(n) for n in required}
    header = _read_header(filepath_or_buffer)
    renames = resolve_columns(header, sorted(required), declared)
    text_dtype_map = {
        col: "string" for col in header if renames.get(col, col) in declared
    }

    df = pd.read_csv(
        filepath_or_buffer,
        dtype=text_dtype_map or None,
    )
    df = df.rename(columns=renames)

    return data_type_handler.enforce_schema(df)


def load_csv(filepath_or_buffer,
             dataset_specification: DatasetSpecification,
             metadata: Metadata | None = None,
             mapping: FieldMapping | None = None,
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
    # Read columns and types from metadata
    data_type_handler = DataTypeHandler(
        dataset_specification=dataset_specification,
        metadata=metadata,
        mapping=mapping,
        coerce_errors=coerce_errors,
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