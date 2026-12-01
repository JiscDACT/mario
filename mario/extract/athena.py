import datetime
import logging
import numbers
import os
import re
import tempfile

import awswrangler as wr
import pandas as pd
from pyathena import connect

from mario.extract.configuration import Configuration
from mario.extract.csv import CsvExtractor
from mario.extract.options import CsvOptions
from mario.extract.query_builder import build_query
from mario.extract.sql import SqlExtractor
from mario.extract.streaming import StreamingDataExtractor
from mario.mapping import FieldMapping, rewrite_csv_header_with_fieldmapping
from mario.utils import gzip_file

logger = logging.getLogger(__name__)


class AthenaConfiguration(Configuration):
    """
    Extended configuration
    """

    def __init__(self):
        super().__init__()
        self.aws_s3_staging_dir = None
        self.aws_region_name = None
        self.aws_athena_workgroup = 'primary'
        self.catalog = 'awsdatacatalog'
        self.query_format = 'snake_case'


class AthenaDataExtractor(StreamingDataExtractor):
    """
    Streaming extractor using Athena + PyAthena.
    Extends StreamingDataExtractor; only get_connection() is Athena-specific.
    """

    def __init__(self, configuration: AthenaConfiguration, dataset_specification, metadata):
        mapping = FieldMapping(
            query_format=configuration.query_format,
            items=dataset_specification.get_item_names(include_constraints=True),
            metadata=metadata
        )

        extractor = SqlExtractor(
            configuration=configuration,
            dataset_specification=dataset_specification,
            metadata=metadata,
            mapping=mapping
        )

        super().__init__(
            configuration=configuration,
            dataset_specification=dataset_specification,
            metadata=metadata,
            extractor=extractor
        )
        self.configuration = configuration

    def get_connection(self):
        """
        PyAthena provides a DBAPI connection compatible with pandas.read_sql().
        """
        cfg = self.configuration

        if cfg.hook:
            # If the user provided a hook, delegate to it
            # See: https://airflow.apache.org/docs/apache-airflow-providers-amazon/stable/_api/airflow/providers/amazon/aws/hooks/athena_sql/index.html
            return cfg.hook.get_conn()

        # Expect these in configuration:
        return connect(
            s3_staging_dir=cfg.aws_s3_staging_dir,
            region_name=cfg.aws_region_name,
            work_group=cfg.aws_athena_workgroup,
            schema_name=cfg.schema,
            catalog_name=cfg.catalog
        )

    def run_query(self) -> str:
        """
        Runs the SQL query in Athena and returns the
        result path in S3
        :return: the S3 path where the result is stored
        """
        import boto3

        # Build SQL
        raw_sql, parameters = build_query(
            configuration=self.configuration,
            dataset_specification=self.dataset_specification,
            metadata=self.metadata,
        )
        sql = interpolate_athena_sql(raw_sql, parameters)
        cfg = self.configuration

        # 1. Run SQL via Wrangler
        qid = wr.athena.start_query_execution(
            sql=sql,
            database=cfg.schema,
            workgroup=cfg.aws_athena_workgroup,
            s3_output=cfg.aws_s3_staging_dir,
        )
        wr.athena.wait_query(qid)

        # 2. Get S3 CSV result path
        client = boto3.client("athena")
        meta = client.get_query_execution(QueryExecutionId=qid)
        s3_uri = meta["QueryExecution"]["ResultConfiguration"]["OutputLocation"]

        return s3_uri

    def get_data_frame(self) -> pd.DataFrame:
        """
        Download the CSV file, and extract it with a CsvExtractor
        """
        with tempfile.NamedTemporaryFile() as tmp:
            self.save_data_as_csv(tmp.name)
            configuration = Configuration()
            configuration.file_path = tmp.name
            csv_extractor = CsvExtractor(
                configuration=configuration,
                dataset_specification=self.dataset_specification,
                metadata=self.metadata,
            )
            df = csv_extractor.extract()
        return df

    def save_data_as_parquet(self, file_path: str, **kwargs):
        raise NotImplementedError(
            "Athena parquet export not yet implemented"
        )

    def save_data_as_csv(self, file_path: str, **kwargs):
        """
        Athena doesn't support streaming, but natively saves CSV files
        in S3 as output, so we really don't need to do anything else
        other than run the query and download the results from S3
        :param file_path:
        :param kwargs:
        :return:
        """
        import awswrangler as wr

        # Parse options
        options = CsvOptions(**kwargs)

        # Run query and get output location
        s3_uri = self.run_query()

        # Download raw Athena CSV
        wr.s3.download(path=s3_uri, local_file=file_path)

        # Rewrite header with FieldMapping
        try:
            rewrite_csv_header_with_fieldmapping(file_path, self.mapping)
        except Exception:
            if os.path.exists(file_path):
                os.remove(file_path)
            raise

        if options.compress_using_gzip:
            gz_path = gzip_file(file_path)
            # Delete original
            os.remove(file_path)
            return gz_path

        return file_path


ATHENA_PARAM_PATTERN = re.compile(r'%\((?P<name>[a-zA-Z0-9_]+)\)s')


def athena_escape_string(value: str) -> str:
    """
    Escape a Python string for safe Athena SQL literal usage.
    Athena uses standard SQL single-quoted strings; internal quotes doubled.
    """
    return value.replace("'", "''")


def athena_literal(value):
    """
    Convert a Python value into an Athena-safe SQL literal.
    """
    # None -> NULL
    if value is None:
        return "NULL"

    # Boolean -> true/false
    if isinstance(value, bool):
        return "true" if value else "false"

    # Number -> raw
    if isinstance(value, numbers.Number):
        return str(value)

    # Date / datetime
    if isinstance(value, (datetime.date, datetime.datetime)):
        return f"'{value.isoformat()}'"

    # List/tuple -> comma-separated list of literals
    if isinstance(value, (list, tuple)):
        return ", ".join(athena_literal(v) for v in value)

    # Everything else -> string literal
    return f"'{athena_escape_string(str(value))}'"


def interpolate_athena_sql(sql: str, params: dict):
    """
    Replace all %(name)s placeholders using Athena-safe literals.
    """

    def repl(match):
        name = match.group("name")
        if name not in params:
            raise KeyError(f"Missing SQL parameter: {name}")
        return athena_literal(params[name])

    return ATHENA_PARAM_PATTERN.sub(repl, sql)
