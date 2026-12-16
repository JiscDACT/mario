#
# Helper for calling metadata API
#
import json
import logging
import os
import tempfile
from copy import deepcopy
from json import JSONDecodeError

import requests
from requests import HTTPError

from mario.api.aws import get_auth
from mario.dataset_specification import (
    DatasetSpecification,
    dataset_specification_to_json,
    filter_measures,
)
from mario.metadata import Item, Metadata, item_from_json, metadata_from_json

log = logging.getLogger(__name__)


class MetadataAPI:
    """
    Handles calls to the Metadata API
    """

    BASE_URL = os.getenv('METADATA_API_URL')

    def __init__(self, version: int = 1):
        self.api_version = version


    def get_metadata_item(self, name: str, context: str, scope: str) -> Item | None:
        if not name or not context or not scope:
            raise ValueError("Item name, context and scope is required")

        params = {
            'name': name,
            'context': context,
            'scope': scope,
        }

        url = f"{self.BASE_URL}/v{self.api_version!s}/metadata/item"

        response = requests.get(
            url,
            auth=get_auth(),
            params=params
        )

        if response.status_code == 404:
            log.warning(f"Item {scope}::{context}::{name} not found")
            return None
        else:
            response.raise_for_status()

        try:
            return item_from_json(response.json())
        except JSONDecodeError as e:
            log.error(f"Item {scope}::{context}::{name} was returned in an invalid format")
            raise ValueError(f"API returned invalid response: {e}")


    def get_metadata_where_available(self, dataset_specification: DatasetSpecification) -> Metadata:
        """
        Tries to get all metadata items, and ignores any that aren't found
        :param dataset_specification:
        :return:
        """
        try:
            return self.get_metadata(dataset_specification)
        except HTTPError as e:
            if e.response is None or e.response.status_code not in (400, 404):
                raise

        metadata = Metadata(name=dataset_specification.name)

        for name in dataset_specification.get_item_names():
            item = self.get_metadata_item(
                name=name,
                scope=dataset_specification.get_property("scope"),
                context=dataset_specification.get_property("context"),
            )

            if item is not None:
                metadata.add_item(item)

        return metadata




    def get_metadata(self, dataset_specification: DatasetSpecification):
        log.info("Loading metadata from API")
        ds = deepcopy(dataset_specification)
        ds = filter_measures(ds)

        # In API v1, the MetaData API fails if 'collection' is not included.
        if 'collection' not in ds.properties and self.api_version == 1:
            ds.set_property('collection', ds.name or 'dataset')

        payload = dataset_specification_to_json(ds)

        # MetaData API v1 uses the older DatasetSpecification that handles measures as a list of strings
        if self.api_version == 1:
            payload['measures'] = [m['name'] for m in payload['measures']]

        url = f"{self.BASE_URL}/v{self.api_version!s}/metadata/specification"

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

        return metadata

