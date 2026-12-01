import logging
import re
from dataclasses import dataclass
from enum import Enum

import pandas as pd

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


class DataTypeHandler:

    def __init__(self,
                dataset_specification: DatasetSpecification,
        metadata:Metadata | None = None,
        mapping: FieldMapping | None = None):

        self.dataset_specification = dataset_specification
        self.metadata = metadata
        self.mapping = mapping
        self.column_definitions = None

    def enforce_schema(
            self,
            df: pd.DataFrame,
    ) -> pd.DataFrame:
        if self.column_definitions is None:
            self.get_type_definitions()
        column_types = self.column_definitions
        for col, type_definition in column_types.items():
            if col not in df.columns:
                continue

            if type_definition.data_type in (
                    LogicalDataType.DOUBLE,
                    LogicalDataType.DECIMAL,
            ):
                df[col] = (
                    pd.to_numeric(
                        df[col],
                        errors="coerce",
                    )
                    .astype("float64")
                )

            elif type_definition.data_type in INTEGER_TYPES:
                df[col] = (
                    pd.to_numeric(
                        df[col],
                        errors="coerce",
                    )
                    .astype(type_definition.pandas_type)
                )

            elif type_definition.data_type == LogicalDataType.BOOLEAN:
                df[col] = (
                    df[col]
                    .map(to_bool)
                    .astype("boolean")
                )

            elif type_definition.data_type in (
                    LogicalDataType.DATE,
                    LogicalDataType.DATETIME,
            ):
                df[col] = pd.to_datetime(
                    df[col],
                    format="mixed",
                    errors="coerce",
                )

            else:
                df[col] = df[col].astype("string")

        return df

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
        format_string = format_string.strip().lower()

        match = re.fullmatch(
            r"([a-z]+)(?:\((.*?)\))?",
            format_string,
        )

        if not match:
            raise ValueError(
                f"Invalid format '{format_string}'"
            )

        data_type_name, parameters = match.groups()

        if data_type_name not in FORMAT_TYPES:
            raise ValueError(
                f"Unsupported format '{format_string}'"
            )

        data_type = FORMAT_TYPES[data_type_name]

        if parameters is None:
            return TypeDefinition(data_type)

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
