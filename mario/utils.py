import logging
import os
import shutil
from datetime import datetime

logger = logging.getLogger(__name__)


def append_current_date_to_file_name(file_name: str) -> str:
    date_time = datetime.now().strftime("%Y_%m_%d")
    filename = os.path.splitext(os.path.basename(file_name))[0]
    extension = os.path.splitext(os.path.basename(file_name))[1]
    return filename + '_' + date_time + extension


def to_snake_case(name: str) -> str:
    """
    Convert a name to lowercase_with_underscores.
    Example: "Academic Year" -> "academic_year".
    """
    import re
    name = name.strip().lower()
    name = re.sub(r"[^\w]+", "_", name)
    name = re.sub(r"__+", "_", name).strip("_")
    return name


def gzip_file(input_path, output_path=None):
    import gzip
    if output_path is None:
        output_path = input_path + ".gz"
    try:
        with open(input_path, "rb") as f_in, gzip.open(output_path, "wb") as f_out:
            shutil.copyfileobj(f_in, f_out)
    except Exception:
        if os.path.exists(output_path):
            os.remove(output_path)
        raise
    return output_path


def decompress_gzip_file(input_path, output_path=None):
    import gzip
    import os
    import shutil
    if not input_path.endswith(".gz"):
        raise ValueError(f"Input path must end with '.gz': {input_path}")

    if output_path is None:
        output_path = input_path.removesuffix(".gz")

    # Create output directory if not exists
    output_dir = os.path.dirname(output_path)
    if output_dir:
        os.makedirs(output_dir, exist_ok=True)

    if os.path.exists(output_path):
        logger.warning(f"Output file already exists and will be overwritten: {output_path}")

    with gzip.open(input_path, "rb") as f_in, open(output_path, "wb") as f_out:
        shutil.copyfileobj(f_in, f_out)

    return output_path


def get_arrow_schema(connection, sql):
    """
    Determine the PyArrow schema from SQL Server query metadata.

    Uses the query result types rather than inferring types
    from the returned data.
    """
    from sqlalchemy import text
    import pyarrow as pa

    metadata_sql = text("""
        SELECT
            name,
            system_type_name,
            is_nullable,
            error_number,
            error_message
        FROM sys.dm_exec_describe_first_result_set(
            :sql,
            NULL,
            0
        )
    """)

    result = connection.execute(metadata_sql, {"sql": sql})

    fields = []

    for row in result:
        if row.error_number is not None:
            raise ValueError(
                f"Unable to determine SQL schema: {row.error_message}"
            )

        fields.append(
            pa.field(
                row.name,
                sql_type_to_arrow(row.system_type_name),
                nullable=bool(row.is_nullable)
            )
        )

    if not fields:
        raise ValueError("SQL query returned no schema information")

    return pa.schema(fields)

def sql_type_to_arrow(sql_type: str):
    import pyarrow as pa
    import re
    """Convert a SQL Server data type to a PyArrow data type."""

    sql_type = sql_type.lower().strip()
    base_type = sql_type.split("(")[0].strip()

    type_mapping = {
        "bit": pa.bool_(),
        "tinyint": pa.uint8(),
        "smallint": pa.int16(),
        "int": pa.int32(),
        "bigint": pa.int64(),
        "real": pa.float32(),
        "float": pa.float64(),
        "money": pa.decimal128(19, 4),
        "smallmoney": pa.decimal128(10, 4),
        "char": pa.string(),
        "varchar": pa.string(),
        "nchar": pa.string(),
        "nvarchar": pa.string(),
        "text": pa.string(),
        "ntext": pa.string(),
        "uniqueidentifier": pa.string(),
        "date": pa.date32(),
        "datetime": pa.timestamp("ns"),
        "datetime2": pa.timestamp("ns"),
        "smalldatetime": pa.timestamp("ns"),
        "datetimeoffset": pa.timestamp("ns", tz="UTC"),
        "time": pa.time64("ns"),
        "binary": pa.binary(),
        "varbinary": pa.binary(),
    }

    if base_type in ("decimal", "numeric"):
        match = re.search(r"\((\d+),\s*(\d+)\)", sql_type)

        if match:
            precision, scale = map(int, match.groups())
            return pa.decimal128(precision, scale)

        return pa.decimal128(18, 0)

    if base_type not in type_mapping:
        raise ValueError(f"Unsupported SQL type: {sql_type}")

    return type_mapping[base_type]