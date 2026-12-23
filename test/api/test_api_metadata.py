from unittest.mock import Mock, patch

import pytest
import requests
from requests import JSONDecodeError, Response
from requests.exceptions import HTTPError

from mario.api.metadata import MetadataAPI
from mario.metadata import Metadata


@pytest.fixture
def api(monkeypatch):
    monkeypatch.setattr(
        MetadataAPI,
        "BASE_URL",
        "https://example.com",
    )
    return MetadataAPI(version=2)


@pytest.fixture
def dataset_specification():
    ds = Mock()
    ds.name = "test_dataset"

    ds.get_item_names.return_value = [
        "Academic year",
        "Institution",
        "Student count",
    ]

    ds.get_property.side_effect = {
        "scope": "student",
        "context": "tdsa",
    }.get

    return ds


@pytest.mark.parametrize(
    "name,context,scope",
    [
        ("", "student", "global"),
        ("age", "", "global"),
        ("age", "student", ""),
    ],
)
def test_get_metadata_item_requires_parameters(
    api, name, context, scope
):
    with patch("mario.api.metadata.requests.get") as mock_get:
        with pytest.raises(ValueError):
            api.get_metadata_item(name, context, scope)

        mock_get.assert_not_called()


def test_get_metadata_item_success(api):
    payload = {"name": "age"}
    expected_item = Mock()

    response = Mock(status_code=200)
    response.json.return_value = payload

    with (
        patch(
            "mario.api.metadata.requests.get",
            return_value=response,
        ) as mock_get,
        patch(
            "mario.api.metadata.get_auth",
            return_value="test-auth",
        ),
        patch(
            "mario.api.metadata.item_from_json",
            return_value=expected_item,
        ) as mock_parser,
    ):
        result = api.get_metadata_item(
            "age", "student", "global"
        )

    assert result is expected_item

    mock_get.assert_called_once_with(
        "https://example.com/v2/metadata/item",
        auth="test-auth",
        params={
            "name": "age",
            "context": "student",
            "scope": "global",
        },
    )

    mock_parser.assert_called_once_with(payload)
    response.raise_for_status.assert_called_once()


def test_get_metadata_item_not_found(api):
    response = Mock(status_code=404)

    with (
        patch(
            "mario.api.metadata.requests.get",
            return_value=response,
        ),
        patch("mario.api.metadata.get_auth"),
    ):
        result = api.get_metadata_item(
            "unknown", "student", "global"
        )

    assert result is None
    response.raise_for_status.assert_not_called()


def test_get_metadata_item_http_error(api):
    response = Mock(status_code=500)
    response.raise_for_status.side_effect = (
        requests.HTTPError("Internal Server Error")
    )

    with (
        patch(
            "mario.api.metadata.requests.get",
            return_value=response,
        ),
        patch("mario.api.metadata.get_auth"),pytest.raises(requests.HTTPError)
    ):
        api.get_metadata_item(
            "age", "student", "global"
        )


def test_get_metadata_item_invalid_json(api):
    response = Mock(status_code=200)
    response.json.side_effect = JSONDecodeError("Invalid JSON", "test", 0)

    with (
        patch(
            "mario.api.metadata.requests.get",
            return_value=response,
        ),
        patch("mario.api.metadata.get_auth"),pytest.raises(
        ValueError,
        match="API returned invalid response",
    )
    ):
        api.get_metadata_item(
            "age", "student", "global"
        )


def test_get_metadata_item_invalid_item(api):
    response = Mock(status_code=200)
    response.json.return_value = {"invalid": "data"}


def http_error(status_code):
    response = Response()
    response.status_code = status_code
    return HTTPError(
        f"HTTP {status_code}",
        response=response,
    )


def test_get_metadata_where_available_bulk_success(
    api, dataset_specification
):
    expected = Metadata(name="test_dataset")

    with (
        patch.object(
            api,
            "get_metadata",
            return_value=expected,
        ) as mock_bulk,
        patch.object(
            api,
            "get_metadata_item",
        ) as mock_item,
    ):
        result = api.get_metadata_where_available(
            dataset_specification
        )

    assert result is expected
    mock_bulk.assert_called_once_with(dataset_specification)
    mock_item.assert_not_called()


@pytest.mark.parametrize("status_code", [400, 404])
def test_get_metadata_where_available_fallback(
    api, dataset_specification, status_code
):
    items = [
        Mock(name="academic_year"),
        Mock(name="institution"),
        Mock(name="student_count"),
    ]

    with (
        patch.object(
            api,
            "get_metadata",
            side_effect=http_error(status_code),
        ),
        patch.object(
            api,
            "get_metadata_item",
            side_effect=items,
        ) as mock_item,
        patch(
            "mario.api.metadata.Metadata.add_item"
        ) as mock_add,
    ):
        result = api.get_metadata_where_available(
            dataset_specification
        )

    assert isinstance(result, Metadata)
    assert result.name == "test_dataset"

    assert mock_item.call_count == 3

    mock_item.assert_any_call(
        name="Academic year",
        scope="student",
        context="tdsa",
    )
    mock_item.assert_any_call(
        name="Institution",
        scope="student",
        context="tdsa",
    )
    mock_item.assert_any_call(
        name="Student count",
        scope="student",
        context="tdsa",
    )

    assert mock_add.call_count == 3

    for item in items:
        mock_add.assert_any_call(item)


def test_get_metadata_where_available_partial(
    api, dataset_specification
):
    academic_year = Mock(name="academic_year")
    student_count = Mock(name="student_count")

    with (
        patch.object(
            api,
            "get_metadata",
            side_effect=http_error(400),
        ),
        patch.object(
            api,
            "get_metadata_item",
            side_effect=[
                academic_year,
                None,
                student_count,
            ],
        ),
        patch(
            "mario.api.metadata.Metadata.add_item"
        ) as mock_add,
    ):
        result = api.get_metadata_where_available(
            dataset_specification
        )

    assert isinstance(result, Metadata)

    assert mock_add.call_count == 2
    mock_add.assert_any_call(academic_year)
    mock_add.assert_any_call(student_count)


def test_get_metadata_where_available_none_found(
    api, dataset_specification
):
    with (
        patch.object(
            api,
            "get_metadata",
            side_effect=http_error(404),
        ),
        patch.object(
            api,
            "get_metadata_item",
            return_value=None,
        ) as mock_item,
        patch(
            "mario.api.metadata.Metadata.add_item"
        ) as mock_add,
    ):
        result = api.get_metadata_where_available(
            dataset_specification
        )

    assert isinstance(result, Metadata)
    assert result.name == "test_dataset"

    assert mock_item.call_count == 3
    mock_add.assert_not_called()


@pytest.mark.parametrize("status_code", [401, 403, 500])
def test_get_metadata_where_available_bulk_error(
    api, dataset_specification, status_code
):
    with (
        patch.object(
            api,
            "get_metadata",
            side_effect=http_error(status_code),
        ),
        patch.object(
            api,
            "get_metadata_item",
        ) as mock_item,pytest.raises(HTTPError) as exc
    ):
        api.get_metadata_where_available(
            dataset_specification
        )

    assert exc.value.response.status_code == status_code
    mock_item.assert_not_called()


def test_get_metadata_where_available_item_http_error(
    api, dataset_specification
):
    with (
        patch.object(
            api,
            "get_metadata",
            side_effect=http_error(400),
        ),
        patch.object(
            api,
            "get_metadata_item",
            side_effect=http_error(500),
        ),pytest.raises(HTTPError) as exc
    ):
        api.get_metadata_where_available(
            dataset_specification
        )

    assert exc.value.response.status_code == 500


def test_get_metadata_where_available_item_value_error(
    api, dataset_specification
):
    with (
        patch.object(
            api,
            "get_metadata",
            side_effect=http_error(400),
        ),
        patch.object(
            api,
            "get_metadata_item",
            side_effect=ValueError("Invalid metadata"),
        ),pytest.raises(
        ValueError,
        match="Invalid metadata",
    )
    ):
        api.get_metadata_where_available(
            dataset_specification
        )