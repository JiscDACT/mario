from __future__ import annotations

import logging
import re
from dataclasses import dataclass
from decimal import Decimal, InvalidOperation
from enum import Enum

import numpy as np
import pandas as pd
import pyarrow as pa

from mario.dataset_specification import DatasetSpecification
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

    @property
    def arrow_type(self) -> pa.DataType:
        return ARROW_TYPES[self]

    @staticmethod
    def infer_logical_type(dtype: str) -> LogicalDataType:
        """
        Maps a pandas dtype name (numpy, nullable or pyarrow-backed) to a logical type.
        Integers up to 32 bits (and unsigned up to 16 bits) are INT; larger are BIGINT.
        """
        dtype = str(dtype).lower()

        if dtype in {"str", "string", "category", "object"} or dtype.startswith(
            ("string[", "large_string", "large_utf8")
        ):
            return LogicalDataType.STRING

        integer = re.fullmatch(r"(u?)int(\d+)(\[pyarrow\])?", dtype)
        if integer:
            unsigned, bits = integer.group(1) == "u", int(integer.group(2))
            return LogicalDataType.INT if bits < (32 if unsigned else 33) else LogicalDataType.BIGINT

        if dtype.startswith("decimal"):
            return LogicalDataType.DECIMAL

        if re.fullmatch(r"float(16|32|64)?(\[pyarrow\])?|double(\[pyarrow\])?|halffloat(\[pyarrow\])?", dtype):
            return LogicalDataType.DOUBLE

        if dtype in {"boolean", "bool", "bool[pyarrow]"}:
            return LogicalDataType.BOOLEAN

        if dtype.startswith(("date32", "date64")):
            return LogicalDataType.DATE

        if dtype.startswith(("datetime64", "timestamp")):
            return LogicalDataType.DATETIME

        raise ValueError(f"Could not infer type from {dtype}")

    @staticmethod
    def infer_sql_type(dtype: str) -> LogicalDataType:
        """
        Maps a SQL type name (as reported by information_schema, Athena or
        Trino, with any length or precision ignored) to a logical type.
        """
        dtype = " ".join(re.sub(r"\(.*?\)", "", str(dtype).lower()).split())

        if dtype in SQL_TYPE_NAMES:
            return SQL_TYPE_NAMES[dtype]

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

    @property
    def arrow_type(self) -> pa.DataType:
        if (
                self.data_type == LogicalDataType.DECIMAL
                and self.precision is not None
        ):
            return pa.decimal128(self.precision, self.scale)

        return self.data_type.arrow_type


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

ARROW_TYPES = {
    LogicalDataType.STRING: pa.string(),
    LogicalDataType.INT: pa.int32(),
    LogicalDataType.BIGINT: pa.int64(),
    LogicalDataType.DOUBLE: pa.float64(),
    LogicalDataType.BOOLEAN: pa.bool_(),
    LogicalDataType.DATE: pa.date32(),
    LogicalDataType.DATETIME: pa.timestamp("ns"),
    LogicalDataType.VARBINARY: pa.binary(),
    LogicalDataType.DECIMAL: pa.float64(),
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

SQL_TYPE_NAMES = {
    **dict.fromkeys(["tinyint", "smallint", "int", "integer", "int2", "int4", "mediumint"], LogicalDataType.INT),
    **dict.fromkeys(["bigint", "int8"], LogicalDataType.BIGINT),
    **dict.fromkeys(
        ["char", "character", "bpchar", "nchar", "varchar", "nvarchar", "character varying",
         "varbinary", "text", "string"],
        LogicalDataType.STRING),
    **dict.fromkeys(["real", "float", "float4", "float8", "double", "double precision"], LogicalDataType.DOUBLE),
    **dict.fromkeys(["decimal", "numeric"], LogicalDataType.DECIMAL),
    **dict.fromkeys(["boolean", "bool"], LogicalDataType.BOOLEAN),
    "date": LogicalDataType.DATE,
    **dict.fromkeys(
        ["datetime", "datetime2", "timestamp", "timestamptz", "timestamp without time zone",
         "timestamp with time zone"],
        LogicalDataType.DATETIME),
}

TEXT_TYPES = {
    LogicalDataType.STRING,
    LogicalDataType.VARBINARY,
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
        coerce_errors: bool = False):

        self.dataset_specification = dataset_specification
        self.metadata = metadata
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

            # Fast path: avoid unnecessary conversion and allocation.
            if self._is_schema_compliant_dtype(original, type_definition):
                continue

            if data_type not in TEXT_TYPES:
                original = self._blank_to_null(original)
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
                converted = self._to_datetime(col, original, type_definition)
                if data_type == LogicalDataType.DATE:
                    converted = self._to_date(col, converted)
                df[col] = converted

            else:
                converted = original.astype("string")
                if data_type == LogicalDataType.STRING and type_definition.length is not None:
                    too_long = converted.str.len() > type_definition.length
                    self._check(col, converted, too_long.fillna(False).astype(bool),
                                reason=f"exceed the declared length of {type_definition.length}")
                    converted = converted.mask(too_long.fillna(False).astype(bool))
                df[col] = converted

        return df

    def _to_date(self, col: str, converted: pd.Series):
        """A date has no time of day: values with one are errors, the rest are set to midnight"""
        has_time = (converted != converted.dt.normalize()).fillna(False).astype(bool)
        self._check(col, converted, has_time, reason="have a time component but the column is a date")
        return converted.mask(has_time).dt.normalize()

    @staticmethod
    def _is_schema_compliant_dtype(
            series: pd.Series,
            type_definition: TypeDefinition,
    ) -> bool:
        """
        Returns True when the existing dtype guarantees that no conversion
        or additional value validation is required.

        Constrained types are only skipped when their dtype also guarantees
        the declared constraints.
        """
        dtype = series.dtype
        data_type = type_definition.data_type

        if data_type == LogicalDataType.STRING:
            return (
                    isinstance(dtype, pd.StringDtype)
                    and type_definition.length is None
            )

        if data_type == LogicalDataType.INT:
            return dtype == pd.Int32Dtype()

        if data_type == LogicalDataType.BIGINT:
            return dtype == pd.Int64Dtype()

        if data_type == LogicalDataType.DOUBLE:
            return dtype == np.dtype("float64")

        if data_type == LogicalDataType.BOOLEAN:
            return dtype == pd.BooleanDtype()

        if data_type == LogicalDataType.DATETIME:
            return dtype == np.dtype("datetime64[ns]")

        if data_type == LogicalDataType.DECIMAL:
            if type_definition.precision is None:
                return dtype == np.dtype("float64")

            return dtype == pd.ArrowDtype(
                type_definition.arrow_type
            )

        return False

    @staticmethod
    def _blank_to_null(series: pd.Series) -> pd.Series:
        if not (
                pd.api.types.is_string_dtype(series)
                or pd.api.types.is_object_dtype(series)
        ):
            return series

        if pd.api.types.is_object_dtype(series):
            # Preserve mixed object columns without converting numbers to strings.
            blank = series.map(
                lambda v: isinstance(v, str) and not v.strip()
            )
        else:
            blank = series.str.fullmatch(r"\s*").fillna(False)

        return series.mask(blank)

    def _check(self, col: str, original: pd.Series, failed: pd.Series,
               reason: str = "cannot be converted to its declared type"):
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
                f"Column '{col}' has {count} value(s) that {reason}, e.g. {samples}. "
                f"Set coerce_errors=True on the Configuration to convert them to nulls instead."
            )
        logger.warning(
            "Column '%s': %d value(s) %s and were set to null",
            col, count, reason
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
                _sign, digits, exponent = d.normalize().as_tuple()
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

    def get_type_definition(
            self,
            item: Item,
            default_type: LogicalDataType = LogicalDataType.STRING,
    ) -> TypeDefinition:
        format_string = default_type.value

        if "data_type" in item.properties:
            logger.warning(
                'Item %s uses the legacy "DATA_TYPE" attribute; '
                'use "format" instead in future',
                item.name
            )
            format_string = item.get_property("DATA_TYPE")

        if "format" in item.properties:
            format_string = item.get_property("format")

        try:
            return self.parse_format(format_string)
        except ValueError:
            logger.warning(
                "Unknown format '%s' for item '%s', defaulting to %s",
                format_string,
                item.name,
                default_type.value,
            )
            return self.parse_format(default_type.value)

    def get_type_definitions(self, include_constraints: bool = True):
        column_definitions = {}
        if self.metadata is not None:
            items = self.dataset_specification.get_item_names(include_constraints=include_constraints, exclude_calculated=True)
            for item in items:
                default_type = LogicalDataType.STRING
                if item in self.dataset_specification.measure_names:
                    default_type = LogicalDataType.DOUBLE
                meta = self.metadata.get_metadata(item)
                if meta:
                    column_definitions[meta.name] = self.get_type_definition(meta, default_type=default_type)
        self.column_definitions = column_definitions
        return column_definitions

    def get_arrow_schema(self, columns: list[str] | None = None) -> pa.Schema:
        """
        Construct a PyArrow schema from the dataset specification's
        declared metadata types.
        """
        definitions = self.get_type_definitions()

        if columns is not None:
            definitions = {name: definitions[name] for name in columns}

        return pa.schema([
            pa.field(
                name,
                definition.arrow_type,
                nullable=True
            )
            for name, definition in definitions.items()
        ])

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
