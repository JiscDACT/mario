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
)
from mario.metadata import Item, Metadata, metadata_from_json

log = logging.getLogger(__name__)


class MetadataAPI:
    """
    Handles calls to the Metadata API
    """

    BASE_URL = os.getenv('METADATA_API_URL')

    def __init__(self):

        self._metadata_cache = {}
        self._repository_cache = {}

    def get_metadata(self, dataset_specification: DatasetSpecification):
        log.info("Loading metadata from API")

        cache_key = dataset_specification.get_property("path")
        if cache_key in self._metadata_cache:
            return self._metadata_cache[cache_key]

        payload = dataset_specification_to_json(dataset_specification)

        # TODO as of Nov 2026, the Data API uses the older DatasetSpecification
        #   that handles measures as a list of strings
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



def get_defaults(dataset_specification: DatasetSpecification):
    specification = deepcopy(dataset_specification)
    metadata = Metadata()
    for item in specification.items:
        item_metadata = Item()
        item_metadata.name = item
        metadata.add_item(item_metadata)
    return metadata