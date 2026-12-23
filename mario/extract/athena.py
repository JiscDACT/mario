import logging
import os
import tempfile

import awswrangler as wr
import pandas as pd
from pyathena import connect

from mario.extract.configuration import Configuration
from mario.extract.csv import CsvExtractor
from mario.extract.options import CsvOptions
from mario.extract.query_builder import build_query
from mario.extract.query_execution import ConnectionQueryExecutor
from mario.extract.s3 import stream_csv_from_source
from mario.extract.sql import SqlExtractor
from mario.extract.sql_literals import interpolate_sql
from mario.extract.streaming import StreamingSQLDataExtractor
from mario.mapping import Mapping

logger = logging.getLogger(__name__)


class AthenaQueryExecutor(ConnectionQueryExecutor):
    """
    PyAthena provides a DBAPI connection compatible with pandas.read_sql().
    The configuration is read when connecting, so it can be completed after
    the executor is created.
    """

    def __init__(self, configuration: "AthenaConfiguration"):
        self.configuration = configuration

    def connect(self, streaming):
        cfg = self.configuration

        if cfg.hook:
            # If the user provided a hook, delegate to it
            # See: https://airflow.apache.org/docs/apache-airflow-providers-amazon/stable/_api/airflow/providers/amazon/aws/hooks/athena_sql/index.html
            return cfg.hook.get_conn()

        return connect(
            s3_staging_dir=cfg.aws_s3_staging_dir,
            region_name=cfg.aws_region_name,
            work_group=cfg.aws_athena_workgroup,
            schema_name=cfg.schema,
            catalog_name=cfg.catalog
        )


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
        self.query_executor = AthenaQueryExecutor(self)


class AthenaDataExtractor(StreamingSQLDataExtractor):
    """
    Streaming extractor using Athena + PyAthena.
    Extends StreamingDataExtractor; the Athena-specific parts are the
    AthenaQueryExecutor and the awswrangler export to CSV.
    """

    def __init__(self, configuration: AthenaConfiguration, dataset_specification, metadata):
        mapping = Mapping.for_specification(dataset_specification, metadata, configuration.query_format)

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
        sql = interpolate_sql(raw_sql, parameters)
        cfg = self.configuration

        # 1. Run SQL via Wrangler
        logger.info("Executing Athena query")
        qid = wr.athena.start_query_execution(
            sql=sql,
            database=cfg.schema,
            workgroup=cfg.aws_athena_workgroup,
            s3_output=cfg.aws_s3_staging_dir,
        )
        wr.athena.wait_query(qid)

        # 2. Get S3 CSV result path
        logger.info("Athena query executed; locating S3 results CSV")
        client = boto3.client("athena")
        meta = client.get_query_execution(QueryExecutionId=qid)
        s3_uri = meta["QueryExecution"]["ResultConfiguration"]["OutputLocation"]

        return s3_uri

    def get_data_frame(self) -> pd.DataFrame:
        if self._data is None:
            with tempfile.TemporaryDirectory() as tmpdir:
                output = self.stream_data_to_csv(
                    file_path=os.path.join(tmpdir, "data.csv"),
                    compress_using_gzip=True,
                )

                extractor = CsvExtractor(
                    configuration=Configuration(
                        file_path=output,
                    ),
                    dataset_specification=self.dataset_specification,
                    metadata=self.metadata,
                    mapping=self.mapping,
                )

                self._data = extractor.data_type_handler.enforce_schema(
                    extractor.read()
                )
        return self._data

    def stream_data_to_parquet(self, file_path: str, **kwargs) -> str:
        raise NotImplementedError(
            "Athena parquet export not yet implemented"
        )

    def stream_data_to_csv(self, file_path: str, **kwargs) -> str:
        """
        Execute the Athena query and save its result as CSV.

        Compressed output streams directly from S3 into a local
        gzip file, avoiding an intermediate uncompressed CSV.

        Uncompressed output downloads the CSV and atomically
        rewrites its headers.
        """
        options = CsvOptions(**kwargs)

        if options.validate:
            raise NotImplementedError(
                "Validation is not implemented for Athena CSV streaming. "
                "Validate the downloaded CSV using a CsvExtractor instead."
            )

        logger.info("Running query")
        s3_uri = self.run_query()

        return stream_csv_from_source(
            output_file_path=file_path,
            source=s3_uri,
            options=options,
            mapping=self.mapping,
        )
