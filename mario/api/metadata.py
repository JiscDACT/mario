#
# Helper for calling metadata API
#
import json
import logging
import os
import tempfile
from copy import deepcopy

import requests

from mario.api.aws import get_auth
from mario.dataset_specification import (
    DatasetSpecification,
    dataset_specification_to_json,
    filter_measures,
)
from mario.metadata import metadata_from_json

log = logging.getLogger(__name__)


class MetadataAPI:
    """
    Handles calls to the Metadata API
    """

    BASE_URL = os.getenv('METADATA_API_URL')

    def __init__(self, version: int = 1):
        self.api_version = version
        self._metadata_cache = {}
        self._repository_cache = {}

    def get_metadata(self, dataset_specification: DatasetSpecification):
        log.info("Loading metadata from API")
        ds = deepcopy(dataset_specification)
        ds = filter_measures(ds)

        # In API v1, the MetaData API fails if 'collection' is not included.
        if 'collection' not in ds.properties and self.api_version == 1:
            ds.set_property('collection', ds.name or 'dataset')

        cache_key = ds.get_property("path")
        if cache_key in self._metadata_cache:
            return self._metadata_cache[cache_key]

        payload = dataset_specification_to_json(ds)

        # MetaData API v1 uses the older DatasetSpecification that handles measures as a list of strings
        if self.api_version == 1:
            payload['measures'] = [m['name'] for m in payload['measures']]

        url = f"{self.BASE_URL}/v1/metadata/specification"

        response = requests.post(
            url,
            auth=get_auth(),
            json=payload
        )
        response.raise_for_status()

        with tempfile.NamedTemporaryFile(
                mode="w",
                suffix=".json",
                encoding="utf-8",
                delete=False
        ) as f:
            json.dump(response.json(), f)
            file_name = f.name

        metadata = metadata_from_json(file_name)
        self._metadata_cache[cache_key] = metadata

        return metadata

