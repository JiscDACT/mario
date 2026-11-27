import logging
import os
from copy import deepcopy
from io import StringIO

import pandas as pd
import requests

from extract.csv import load_csv
from extract.data_extractor import Extractor
from mario.dataset_specification import Constraint, DatasetSpecification
from mario.mapping import FieldMapping
from mario.api.metadata import MetadataAPI
from mario.api.aws import get_auth
from metadata import Metadata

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

        payload = dataset_to_payload(dataset)
        url = f"{self.BASE_URL}/v1/data/query"

        # Get the metadata if necessary
        if not metadata:
            metadata = MetadataAPI().get_metadata(payload)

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
        df = load_csv(
            filepath_or_buffer=StringIO(response.text),
            dataset_specification=dataset,
            metadata=metadata,
            mapping=FieldMapping('snake_case', dataset.get_item_names())
        )

        log.info(f"Fetched {len(df)!s} rows from data API")

        return df


def filter_measures(dataset: DatasetSpecification) -> DatasetSpecification:
    # TODO as of Nov 2026, the Data API uses the older DatasetSpecification
    #   that handles measures as a list of strings
    ds = deepcopy(dataset)
    ds.measures.clear()
    for measure in dataset.measures:
        if isinstance(measure, str):
            ds.measures.append(measure)
        elif "formula" not in measure:
            ds.measures.append(measure["name"])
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


def dataset_to_payload(dataset: DatasetSpecification) -> dict:
    """
    Converts a DatasetSpecification into a payload-ready JSON
    structure, only including properties that are understood and
    needed by the Data API
    :param dataset: a DatasetSpecification
    :return: dict ready for API
    """
    # Remove formula-based measures
    #  as these are not necessarily in metadata or data.
    ds = filter_measures(dataset)

    payload = {
        "name": ds.name or "dataset API result",
        "datasource": ds.get_property('datasource'),
        "dimensions": ds.dimensions,
        "measures": ds.measures,
        "scope": ds.get_property('scope'),
        "context": ds.get_property('context'),
    }

    # Convert onwards use category into a constraint
    if 'onwardsUseCategory' in dataset.properties:
        category = str(dataset.get_property('onwardsUseCategory'))
        oc_constraint = Constraint()
        oc_constraint.item = 'onward_use_category_' + category
        oc_constraint.allowed_values = [1]
        if dataset.constraints is None:
            dataset.constraints = []
        dataset.constraints.append(oc_constraint)

    if dataset.constraints:
        constraints = []
        for constraint in dataset.constraints:
            if constraint.item and constraint.allowed_values:
                constraints.append({"item": constraint.item, "allowedValues": constraint.allowed_values})
        payload["constraints"] = constraints


    return payload
