import logging
import os
from copy import deepcopy
from io import StringIO

import pandas as pd
import requests
from mario.extract.csv import load_csv
from mario.extract.data_extractor import Extractor
from mario.metadata import Metadata

from mario.api.aws import get_auth
from mario.api.metadata import MetadataAPI
from mario.dataset_specification import (
    DatasetSpecification,
    dataset_specification_to_json,
)
from mario.mapping import FieldMapping

log = logging.getLogger(__name__)


class DataAPIExtractor(Extractor):

    def extract(self) -> pd.DataFrame:
        data_api = DataAPI()
        df = data_api.get_data(
            dataset=self.dataset_specification,
            metadata=self.metadata
        )
        return df


class DataAPI:
    """
    Handles calls to the Data API and returns result sets
    as pandas DataFrames.
    """
    BASE_URL = os.getenv('DATA_API_URL')

    def __init__(self):
        pass

    def get_data(self, dataset: DatasetSpecification, metadata: Metadata | None) -> pd.DataFrame:
        validate_dataset(dataset)

        # IMPORTANT because we use the dataset for the purposes of quering
        # an API, we need to use the effective constraints which maps implied
        # constraints into actual constraint objects, as we do not rely
        # on the API implementation to map these.
        payload = dataset_specification_to_json(dataset, use_effective_constraints=True)
        # TODO as of Nov 2026, the Data API uses the older DatasetSpecification
        #   that handles measures as a list of strings
        payload['measures'] = [m['name'] for m in payload['measures']]
        # TODO as of Nov 2026, the Data API doesn't know to handle onward_use
        #  ... and the metadata seems to be wrong
        payload.pop(DatasetSpecification.ONWARD_USE_CATEGORY, None)

        url = f"{self.BASE_URL}/v1/data/query"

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
           metadata = MetadataAPI().get_metadata(dataset)

        # Load CSV into a dataframe
        df = load_csv(
            filepath_or_buffer=StringIO(response.text),
            dataset_specification=dataset,
            metadata=metadata,
            mapping=FieldMapping(
                'snake_case',
                dataset.get_item_names(include_constraints=True),
                metadata=metadata
            )
        )

        log.info(f"Fetched {len(df)!s} rows from data API")

        return df


def filter_measures(dataset: DatasetSpecification) -> DatasetSpecification:
    ds = deepcopy(dataset)
    ds.measures.clear()
    for measure in dataset.measures:
        if not measure.formula:
            ds.measures.append(measure)
    return ds


def validate_dataset(dataset: DatasetSpecification):
    dataset.validate()
    if dataset.errors:
        raise ValueError(dataset.errors)

    ds = filter_measures(dataset)
    if not ds.measures:
        raise ValueError(
            "Dataset must contain at least one non-formula measure"
        )

