"""
DataAPI: Direct querying and DataFrame retrieval.
DataAPIExtractor: Adapts the Data API to Mario's extractor interface.
StreamingDataAPIExtractor: Streams CSV output and can construct a cached DataFrame from the streamed file.
"""
import logging
import os
import tempfile
from copy import deepcopy

import pandas as pd
import requests

from mario.api.aws import get_auth
from mario.api.metadata import MetadataAPI
from mario.dataset_specification import (
    DatasetSpecification,
    dataset_specification_to_json,
    filter_measures,
)
from mario.extract.configuration import Configuration
from mario.extract.csv import CsvExtractor
from mario.extract.data_extractor import Extractor
from mario.extract.options import CsvOptions
from mario.extract.s3 import stream_csv_from_source
from mario.extract.streaming import StreamingDataExtractor
from mario.mapping import Mapping
from mario.metadata import Metadata

log = logging.getLogger(__name__)


class DataAPIExtractor(Extractor):

    def extract(self) -> pd.DataFrame:
        data_api = DataAPI()
        df = data_api.get_data(
            dataset_specification=self.dataset_specification,
            metadata=self.metadata,
            mapping=self.mapping,
        )
        return df


class StreamingDataAPIExtractor(StreamingDataExtractor):

    """
    Streams data from the Data API.
    """

    def __init__(
            self,
            configuration: Configuration,
            dataset_specification: DatasetSpecification,
            metadata: Metadata | None = None,
    ):

        if metadata is None:
            metadata = MetadataAPI().get_metadata(dataset_specification)

        extractor = DataAPIExtractor(
            configuration=configuration,
            dataset_specification=dataset_specification,
            metadata=metadata,
        )

        super().__init__(
            configuration=configuration,
            dataset_specification=dataset_specification,
            metadata=metadata,
            extractor=extractor,
        )

    # Inherited from DataExtractor
    def get_row_count(self):
        raise NotImplementedError

    def get_total(self, measure=None):
        raise NotImplementedError

    # Inherited from StreamingDataExtractor
    def stream_data_to_parquet(self, file_path: str, **kwargs):
        raise NotImplementedError

    def stream_data_to_csv(self, file_path: str, **kwargs):
        """
        Execute the Data API query and save its result as CSV.

        Compressed output streams directly from S3 into a local
        gzip file, avoiding an intermediate uncompressed CSV.

        Uncompressed output downloads the CSV and atomically
        rewrites its headers.
        """
        data_api = DataAPI()
        ds = deepcopy(self.dataset_specification)
        options = CsvOptions(**kwargs)

        if options.validate:
            raise NotImplementedError("Validation is not implemented for streaming; instead you should "
                                      "validate the CSV after downloading it using a CsvExtractor.")

        log.info("Running query")
        http_uri = data_api.run_query(ds)

        return stream_csv_from_source(
            output_file_path=file_path,
            source=http_uri,
            options=options,
            mapping=self.mapping,
        )


class DataAPI:
    """
    Handles calls to the Data API and returns result sets
    as pandas DataFrames.
    """
    BASE_URL = os.getenv('DATA_API_URL')

    def __init__(self, version=1):
        self.api_version = version

    def run_query(self, dataset_specification: DatasetSpecification) -> str:
        """
        Calls the API and runs the query, returning the location of the results
        :param dataset_specification: the specification for the dataset to retrieve
        :return: the URL of the CSV containing the query results
        """

        validate_dataset_specification(dataset_specification)

        # Remove all formula-based measures
        ds = filter_measures(dataset_specification)

        # IMPORTANT because we use the dataset specification for the purposes of querying
        # an API, we need to use the effective constraints which maps implied
        # constraints into actual constraint objects, as we do not rely
        # on the API implementation to map these.
        payload = dataset_specification_to_json(ds, use_effective_constraints=True)

        if self.api_version == 1:
            # In API v1, the Data API uses the older DatasetSpecification
            #   that handles measures as a list of strings
            payload['measures'] = [m['name'] for m in payload['measures']]

            # In API v1, the Data API required 'allowedValues' only, not 'allowed_values'
            for constraint in payload.get('constraints', []):
                if 'allowed_values' in constraint:
                    constraint['allowedValues'] = constraint.pop('allowed_values')

            # In API v1, the Data API fails if 'collection' is not included.
            if 'collection' not in ds.properties:
                payload['collection'] = ds.name or 'dataset'

            # In API v1, the Data API only supports a limited set of properties, so we remove any others
            api_v1_properties = [
                "name",
                "datasource",
                "collection",
                "description",
                "scope",
                "context",
                "dimensions",
                "measures",
                "constraints",
            ]
            for prop in deepcopy(payload):
                if prop not in api_v1_properties:
                    payload.pop(prop, None)

        url = f"{self.BASE_URL}/v{self.api_version!s}/data/query"

        # Run the query
        auth = get_auth()
        response = requests.post(
            url,
            auth=auth,
            json=payload
        )
        response.raise_for_status()
        result = response.json()

        try:
            download_url = result["result"]["downloadUrl"]
            return download_url
        except KeyError:
            raise RuntimeError(
                f"Unexpected API response: {result}"
            )

    def get_data(self,
                 dataset_specification: DatasetSpecification,
                 metadata: Metadata | None = None,
                 mapping: Mapping | None = None
    ) -> pd.DataFrame:
        """
        Execute a Data API query and return its results as a DataFrame.

        If metadata is not supplied, it is retrieved from the Metadata API.
        If mapping is not supplied, a default snake_case mapping is constructed.
        """

        ds = deepcopy(dataset_specification)
        download_url = self.run_query(ds)

        # Get the metadata if necessary
        if metadata is None:
            metadata = MetadataAPI().get_metadata(dataset_specification)
        if mapping is None:
            mapping = Mapping.for_specification(
                dataset_specification=ds,
                metadata=metadata,
                include_constraints=False,
                query_format="snake_case",
            )

        with tempfile.TemporaryDirectory() as tmpdir:
            output = stream_csv_from_source(
                output_file_path=os.path.join(tmpdir, "data.csv"),
                source=download_url,
                options=CsvOptions(compress_using_gzip=True),
                mapping=mapping,
            )

            extractor = CsvExtractor(
                configuration=Configuration(
                    file_path=output,
                ),
                dataset_specification=ds,
                metadata=metadata,
                mapping=mapping,
            )

            df = extractor.data_type_handler.enforce_schema(
                extractor.read()
            )

        log.info(f"Fetched {len(df)!s} rows from data API")

        return df


def validate_dataset_specification(dataset_specification: DatasetSpecification):
    dataset_specification.validate()
    if dataset_specification.errors:
        raise ValueError(dataset_specification.errors)

    filtered = filter_measures(dataset_specification)
    if not filtered.measures:
        raise ValueError(
            "Dataset specification must contain at least one non-formula measure"
        )

