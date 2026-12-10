import logging
import os
from copy import deepcopy
from io import StringIO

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
from mario.mapping import Mapping
from mario.metadata import Metadata

log = logging.getLogger(__name__)


class DataAPIExtractor(Extractor):

    def extract(self) -> pd.DataFrame:
        data_api = DataAPI()
        df = data_api.get_data(
            dataset_specification=self.dataset_specification,
            metadata=self.metadata
        )
        return df


class DataAPI:
    """
    Handles calls to the Data API and returns result sets
    as pandas DataFrames.
    """
    BASE_URL = os.getenv('DATA_API_URL')

    def __init__(self, version=1):
        self.api_version = version

    def get_data(self, dataset_specification: DatasetSpecification, metadata: Metadata | None = None) -> pd.DataFrame:
        ds = deepcopy(dataset_specification)

        validate_dataset_specification(ds)

        # Remove all formula-based measures
        ds = filter_measures(ds)

        # In API v1, the Data API fails if 'transformations' is included.
        if 'transformations' in ds.properties and self.api_version == 1:
            ds.properties.pop('transformations')

        # In API v1, the Data API fails if 'collection' is not included.
        if 'collection' not in ds.properties and self.api_version == 1:
            ds.set_property('collection', ds.name or 'dataset')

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
        except KeyError:
            raise RuntimeError(
                f"Unexpected API response: {result}"
            )

        # Download and process the CSV
        response = requests.get(download_url, timeout=300)
        response.raise_for_status()

        # Get the metadata if necessary
        if not metadata:
           metadata = MetadataAPI().get_metadata(dataset_specification)

        # Load CSV into a dataframe
        extractor = CsvExtractor(
            configuration=Configuration(
                file_path=StringIO(response.text)
            ),
            dataset_specification=ds,
            metadata=metadata,
            mapping=Mapping.for_specification(
                dataset_specification=ds,
                metadata=metadata,
                include_constraints=False,
                query_format="snake_case",
            ),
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

