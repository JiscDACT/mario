import os

import pytest

from mario.api.metadata import MetadataAPI
from mario.metadata import Item

pytestmark = pytest.mark.skipif(
    not os.getenv("METADATA_API_URL"),
    reason="METADATA_API_URL is not set",
)


@pytest.fixture(scope="module")
def api():
    return MetadataAPI()


@pytest.fixture(scope="module")
def item_details():
    """
    Known item in the Metadata API.

    Override these values using environment variables
    appropriate to the target environment.
    """
    return {
        "name": os.getenv("METADATA_TEST_ITEM_NAME"),
        "context": os.getenv("METADATA_TEST_ITEM_CONTEXT"),
        "scope": os.getenv("METADATA_TEST_ITEM_SCOPE"),
    }


@pytest.fixture
def known_item(item_details) -> dict:
    if not all(item_details.values()):
        pytest.skip("Metadata test item not configured")

    return item_details


def test_get_metadata_item_success(api, known_item):
    item = api.get_metadata_item(
        name=known_item["name"],
        scope=known_item["scope"],
        context=known_item["context"],
    )

    assert item is not None
    assert isinstance(item, Item)
    assert item.name == known_item["name"]


def test_get_metadata_item_not_found(api):
    item = api.get_metadata_item(
        name="__nonexistent_test_item_123456__",
        context="__nonexistent_test_context__",
        scope="__nonexistent_test_scope__",
    )

    assert item is None


@pytest.mark.parametrize(
    "name,context,scope",
    [
        ("", "student", "global"),
        ("age", "", "global"),
        ("age", "student", ""),
        (None, "student", "global"),
        ("age", None, "global"),
        ("age", "student", None),
    ],
)
def test_get_metadata_item_invalid_parameters(
    api, name, context, scope
):
    with pytest.raises(
        ValueError,
        match="Item name, context and scope is required",
    ):
        api.get_metadata_item(
            name=name,
            context=context,
            scope=scope,
        )


def test_get_metadata_item_consistent_results(
    api, known_item
):
    first = api.get_metadata_item(**known_item)
    second = api.get_metadata_item(**known_item)

    assert first is not None
    assert second is not None

    assert isinstance(first, Item)
    assert isinstance(second, Item)

    assert first.name == second.name