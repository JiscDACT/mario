import logging
import re
from dataclasses import dataclass
from decimal import Decimal, InvalidOperation
from enum import Enum

import numpy as np
import pandas as pd
import pyarrow as pa

from mario.dataset_specification import DatasetSpecification
from mario.mapping import FieldMapping
from mario.metadata import Item, Metadata

logger = logging.getLogger(__name__)


class LogicalDataType(Enum):
    STRING = "string"
    INT = "int"
    BIGINT = "bigint"
    DOUBLE = "double"
    DECIMAL = "decimal"
    BOOLEAN = "boolean"
    DATE = "date"
    DATETIME = "datetime"
    VARBINARY = "varbinary"

    @property
    def pandas_type(self) -> str:
        return PANDAS_TYPES[self]

    @property
    def sql_type(self) -> str:
        return SQL_TYPES[self]

    @staticmethod
    def infer_logical_type(dtype: str) -> LogicalDataType:
        dtype = str(dtype).lower()

        if dtype in {"str", "string", "category", "object"} or dtype.startswith(
            ("string[", "large_string[")
        ):
            return LogicalDataType.STRING

        if dtype == "int32":
            return LogicalDataType.INT

        if dtype == "int64":
            return LogicalDataType.BIGINT

        if dtype.startswith("decimal"):
            return LogicalDataType.DECIMAL

        if dtype in {"float64", "double[pyarrow]"}:
            return LogicalDataType.DOUBLE

        if dtype in {"boolean", "bool", "bool[pyarrow]"}:
            return LogicalDataType.BOOLEAN

        if dtype.startswith("datetime64"):
            return LogicalDataType.DATETIME

        raise ValueError(f"Could not infer type from {dtype}")

    @staticmethod
    def infer_sql_type(dtype: str) -> LogicalDataType:
        dtype = str(dtype).lower()

        if dtype in ['tinyint', 'int']:
            return LogicalDataType.INT
        if dtype == "bigint":
            return LogicalDataType.BIGINT
        if dtype in ['char', 'varchar', 'nvarchar', 'varbinary', 'text']:
            return LogicalDataType.STRING
        if dtype in ['real', 'decimal', 'double precision']:
            return LogicalDataType.DOUBLE
        if dtype in ['date']:
            return LogicalDataType.DATE
        if dtype in ['datetime']:
            return LogicalDataType.DATETIME

        raise ValueError(f"Could not infer type from {dtype}")


@dataclass(frozen=True)
class TypeDefinition:
    data_type: LogicalDataType
    length: int | None = None
    precision: int | None = None
    scale: int | None = None
    date_format: str | None = None  # strptime format; None means day-first
    @property
    def pandas_type(self) -> str:
        return self.data_type.pandas_type

    @property
    def sql_type(self) -> str:
        return self.data_type.sql_type


FORMAT_TYPES = {
    "string": LogicalDataType.STRING,
    "text": LogicalDataType.STRING,
    "int": LogicalDataType.INT,
    "integer": LogicalDataType.INT,
    "bigint": LogicalDataType.BIGINT,
    "double": LogicalDataType.DOUBLE,
    "float": LogicalDataType.DOUBLE,
    "decimal": LogicalDataType.DECIMAL,
    "boolean": LogicalDataType.BOOLEAN,
    "date": LogicalDataType.DATE,
    "datetime": LogicalDataType.DATETIME,
    "timestamp": LogicalDataType.DATETIME,
    "varbinary": LogicalDataType.VARBINARY,
}

PANDAS_TYPES = {
    LogicalDataType.STRING: "string",
    LogicalDataType.INT: "Int32",
    LogicalDataType.BIGINT: "Int64",
    LogicalDataType.DOUBLE: "float64",
    LogicalDataType.DECIMAL: "float64",
    LogicalDataType.BOOLEAN: "boolean",
    # Pandas has no native DATE type
    LogicalDataType.DATE: "datetime64[ns]",
    LogicalDataType.DATETIME: "datetime64[ns]",
    LogicalDataType.VARBINARY: "string",
}

SQL_TYPES = {
    LogicalDataType.STRING: "VARCHAR",
    LogicalDataType.INT: "INT",
    LogicalDataType.BIGINT: "BIGINT",
    LogicalDataType.DOUBLE: "DOUBLE",
    LogicalDataType.DECIMAL: "DECIMAL",
    LogicalDataType.BOOLEAN: "BOOLEAN",
    LogicalDataType.DATE: "DATE",
    LogicalDataType.DATETIME: "TIMESTAMP",
    LogicalDataType.VARBINARY: "VARBINARY",
}

INTEGER_TYPES = {
    LogicalDataType.INT,
    LogicalDataType.BIGINT,
}


INTEGER_NUMPY_TYPES = {
    LogicalDataType.INT: np.int32,
    LogicalDataType.BIGINT: np.int64,
}


class DataConversionError(ValueError):
    """Raised when values cannot be converted to the type declared for their column"""


class DataTypeHandler:

    def __init__(self,
                dataset_specification: DatasetSpecification,
        metadata:Metadata | None = None,
        mapping: FieldMapping | None = None,
        coerce_errors: bool = False):

        self.dataset_specification = dataset_specification
        self.metadata = metadata
        self.mapping = mapping
        self.column_definitions = None
        self.coerce_errors = coerce_errors
        self.coerced_counts: dict[str, int] = {}

    def enforce_schema(
            self,
            df: pd.DataFrame,
    ) -> pd.DataFrame:
        """
        Converts the columns of a DataFrame to the types declared in the metadata.
        Values that cannot be converted raise a DataConversionError, unless the handler
        was created with coerce_errors=True, in which case they become null and are
        counted in self.coerced_counts.
        """
        if self.column_definitions is None:
            self.get_type_definitions()
        self.coerced_counts = {}
        column_types = self.column_definitions
        for col, type_definition in column_types.items():
            if col not in df.columns:
                continue

            data_type = type_definition.data_type
            original = df[col]

            if data_type == LogicalDataType.DECIMAL and type_definition.precision is not None:
                df[col] = self._to_decimal(col, original, type_definition)

            elif data_type in (
                    LogicalDataType.DOUBLE,
                    LogicalDataType.DECIMAL,
            ):
                converted = pd.to_numeric(original, errors="coerce")
                self._check(col, original, converted.isna())
                df[col] = converted.astype("float64")

            elif data_type in INTEGER_TYPES:
                df[col] = self._to_integer(col, original, type_definition)

            elif data_type == LogicalDataType.BOOLEAN:
                converted = original.map(to_bool).astype("boolean")
                self._check(col, original, converted.isna())
                df[col] = converted

            elif data_type in (
                    LogicalDataType.DATE,
                    LogicalDataType.DATETIME,
            ):
                df[col] = self._to_datetime(col, original, type_definition)

            else:
                df[col] = original.astype("string")

        return df

    def _check(self, col: str, original: pd.Series, failed: pd.Series):
        """
        Handles values that were present in the source but could not be converted
        """
        failed = failed & original.notna()
        count = int(failed.sum())
        if count == 0:
            return
        if not self.coerce_errors:
            samples = list(original[failed].astype(str).unique()[:5])
            raise DataConversionError(
                f"Column '{col}' has {count} value(s) that cannot be converted "
                f"to its declared type, e.g. {samples}. Set coerce_errors=True "
                f"on the Configuration to convert them to nulls instead."
            )
        logger.warning(
            "Column '%s': %d value(s) could not be converted and were set to null",
            col, count
        )
        self.coerced_counts[col] = count

    def _to_datetime(self, col: str, original: pd.Series, type_definition: TypeDefinition):
        """
        Converts to datetimes. With an explicit date_format that format is used.
        Otherwise year-first (ISO) values are read as such and all other values
        are read day-first (DD-MM-YY), so '01/02/2024' is 1 February.
        """
        if pd.api.types.is_datetime64_any_dtype(original):
            return original

        text = original.astype("string").reset_index(drop=True)
        try:
            if type_definition.date_format:
                converted = pd.to_datetime(
                    text, format=type_definition.date_format, errors="coerce"
                )
            else:
                iso = text.str.match(
                    r"^\s*(?:\d{4}[-/.]\d{1,2}[-/.]\d{1,2}|\d{8}(?:\D|$))"
                ).fillna(False).astype(bool)
                parsed_iso = pd.to_datetime(
                    text[iso], format="mixed", errors="coerce"
                )
                other = text[~iso]
                parsed_other = pd.to_datetime(
                    other, format="mixed", dayfirst=True, errors="coerce"
                )
                # pandas quietly falls back to month-first when a day-first
                # reading is impossible (e.g. 04-13-2024); that is an error here
                parts = other.str.extract(r"^\s*(\d{1,2})[-/.](\d{1,2})[-/.]\d{2,4}")
                numeric = parts[0].notna()
                day_first = (
                    (parsed_other.dt.day == pd.to_numeric(parts[0]))
                    & (parsed_other.dt.month == pd.to_numeric(parts[1]))
                )
                parsed_other = parsed_other.mask(numeric & ~day_first.fillna(False))
                converted = pd.concat([parsed_iso, parsed_other]).sort_index()
        except ValueError as exc:
            raise DataConversionError(
                f"Column '{col}' could not be converted to dates: {exc}"
            ) from exc

        converted.index = original.index
        self._check(col, original, converted.isna())
        return converted

    def _to_integer(self, col: str, original: pd.Series, type_definition: TypeDefinition):
        """
        Converts to a nullable integer column without going via float, so that
        large values stay exact. Whole-number text such as '3' or '3.0' is accepted.
        """
        limits = np.iinfo(INTEGER_NUMPY_TYPES[type_definition.data_type])
        values = []
        failed = []
        for value in original:
            if pd.isna(value):
                values.append(None)
                failed.append(False)
                continue
            try:
                if isinstance(value, (bool, np.bool_)):
                    raise InvalidOperation
                if isinstance(value, (int, np.integer)):
                    number = int(value)
                else:
                    d = Decimal(str(value).strip())
                    if not d.is_finite() or d != d.to_integral_value():
                        raise InvalidOperation
                    number = int(d)
                if number < limits.min or number > limits.max:
                    raise InvalidOperation
            except InvalidOperation:
                values.append(None)
                failed.append(True)
                continue
            values.append(number)
            failed.append(False)
        self._check(col, original, pd.Series(failed, index=original.index))
        return pd.Series(
            pd.array(values, dtype="Int64"), index=original.index
        ).astype(type_definition.pandas_type)

    def _to_decimal(self, col: str, original: pd.Series, type_definition: TypeDefinition):
        """
        Converts to an exact Arrow decimal column, checking precision and scale
        """
        precision, scale = type_definition.precision, type_definition.scale
        values = []
        failed = []
        for value in original:
            if pd.isna(value):
                values.append(None)
                failed.append(False)
                continue
            try:
                d = Decimal(str(value).strip())
                if not d.is_finite():
                    raise InvalidOperation
                sign, digits, exponent = d.normalize().as_tuple()
                fraction_digits = max(0, -exponent)
                integer_digits = max(len(digits) + exponent, 0)
                if fraction_digits > scale or integer_digits > precision - scale:
                    raise InvalidOperation
            except InvalidOperation:
                values.append(None)
                failed.append(True)
                continue
            values.append(d)
            failed.append(False)
        self._check(col, original, pd.Series(failed, index=original.index))
        return pd.Series(
            pd.array(values, dtype=pd.ArrowDtype(pa.decimal128(precision, scale))),
            index=original.index,
        )

    def get_type_definition(self, item: Item):
        format_string = "string"

        if "data_type" in item.properties:
            logger.warning(
                f'Item {item.name} uses the legacy "DATA_TYPE" '
                f'attribute; use "format" instead in future'
            )
            format_string = item.get_property("DATA_TYPE")

        if "format" in item.properties:
            format_string = item.get_property("format")

        try:
            return self.parse_format(format_string=format_string)
        except ValueError:
            logger.warning(
                "Unknown format '%s' for item '%s', "
                "defaulting to string",
                format_string,
                item.name,
            )

            return TypeDefinition(
                LogicalDataType.STRING
            )

    def get_type_definitions(self):
        column_definitions = {}
        if self.metadata is not None:
            for item in self.dataset_specification.items:
                meta = self.metadata.get_metadata(item)
                if meta:
                    name = meta.name
                    if self.mapping:
                        name = self.mapping.map_item(name)
                    column_definitions[name] = self.get_type_definition(meta)
        self.column_definitions = column_definitions
        return column_definitions

    @staticmethod
    def parse_format(format_string: str) -> TypeDefinition:
        format_string = format_string.strip()

        match = re.fullmatch(
            r"([A-Za-z]+)\s*(?:\((.*)\))?",
            format_string,
        )

        if not match:
            raise ValueError(
                f"Invalid format '{format_string}'"
            )

        data_type_name, parameters = match.groups()
        data_type_name = data_type_name.lower()

        if data_type_name not in FORMAT_TYPES:
            raise ValueError(
                f"Unsupported format '{format_string}'"
            )

        data_type = FORMAT_TYPES[data_type_name]

        if parameters is None:
            return TypeDefinition(data_type)

        if data_type in (LogicalDataType.DATE, LogicalDataType.DATETIME):
            return TypeDefinition(
                data_type=data_type,
                date_format=to_strptime_format(parameters),
            )

        if data_type in (
                LogicalDataType.STRING,
                LogicalDataType.VARBINARY,
        ):
            try:
                length = int(parameters)
            except ValueError:
                raise ValueError(
                    f"Length must be an integer: '{format_string}'"
                )

            return TypeDefinition(
                data_type=data_type,
                length=length,
            )

        if data_type == LogicalDataType.DECIMAL:
            parts = [x.strip() for x in parameters.split(",")]

            if len(parts) != 2:
                raise ValueError(
                    f"Decimal format must be decimal(precision,scale): "
                    f"'{format_string}'"
                )

            precision, scale = map(int, parts)

            return TypeDefinition(
                data_type=data_type,
                precision=precision,
                scale=scale,
            )

        raise ValueError(
            f"{data_type.value} does not accept parameters"
        )


DATE_FORMAT_TOKENS = {
    "YYYY": "%Y", "YY": "%y", "MM": "%m", "DD": "%d",
    "HH": "%H", "mm": "%M", "SS": "%S",
}


def to_strptime_format(date_format: str) -> str:
    """
    Converts a metadata date format such as 'DD/MM/YYYY HH:mm:ss' into a
    strptime format. MM is the month and mm is the minute; YYYY, YY, DD, HH
    and SS (seconds) are case-insensitive. A format already containing '%'
    is used as it is.
    """
    date_format = date_format.strip()
    if not date_format:
        raise ValueError("Date format is empty")
    if "%" in date_format:
        return date_format

    def replace(token):
        text = token.group(0)
        if text == "mm":
            return "%M"
        return DATE_FORMAT_TOKENS[text.upper()]

    result = re.sub(r"YYYY|YY|DD|HH|SS|MM|mm", replace, date_format, flags=re.IGNORECASE)
    if re.search(r"[A-Za-z]", re.sub(r"%[A-Za-z]|T", "", result)):
        raise ValueError(f"Unsupported date format '{date_format}'")
    return result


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
