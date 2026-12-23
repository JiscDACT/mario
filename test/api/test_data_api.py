"""
Regression coverage for Mario DataAPI response handling.
HTTP and authentication are mocked.
CSV mapping and type enforcement are exercised using real Mario objects.
"""

import json
from copy import deepcopy
from unittest.mock import MagicMock, Mock

import pandas as pd
import pytest

from mario.api import data as api_module
from mario.dataset_specification import dataset_specification_from_json
from mario.metadata import Item, Metadata


@pytest.fixture
def specification(tmp_path):
    path = tmp_path / "dataset.json"

    path.write_text(
        json.dumps({
            "name": "student results",
            "datasource": "student_fpe",
            "scope": "student",
            "context": "tdsa",
            "dimensions": [
                "Academic year",
                "HE Provider",
            ],
            "measures": [
                {
                    "name": "Unrounded FPE",
                    "aggregation": "sum",
                },
            ],
            "constraints": [
                {
                    "item": "Age of student (basic)",
                    "allowed_values": [
                        "18-20 years",
                        "21-24 years",
                    ],
                },
            ],
        }),
        encoding="utf-8",
    )

    return dataset_specification_from_json(str(path))


@pytest.fixture
def metadata():
    metadata = Metadata(name="student_fpe")

    for name, data_type in [
        ("Academic year", "string"),
        ("HE Provider", "string"),
        ("Unrounded FPE", "number"),
        ("Age of student (basic)", "string"),
    ]:
        item = Item()
        item.name = name
        item.description = name
        item.set_property("scope", "student")
        item.set_property("context", "tdsa")
        item.set_property("format", data_type)

        metadata.add_item(item)

    return metadata


@pytest.fixture
def fake_http(monkeypatch):
    monkeypatch.setattr(
        api_module,
        "get_auth",
        Mock(return_value=Mock()),
    )

    csv_content = (
        '"Academic year","HE Provider","Unrounded FPE"\n'
        '"2024/25","1001","25"\n'
    )

    post_response = Mock()
    post_response.json.return_value = {
        "result": {
            "downloadUrl": "https://example.test/result.csv"
        }
    }
    post_response.raise_for_status.return_value = None

    get_response = MagicMock()
    get_response.raise_for_status.return_value = None

    get_response.iter_content.return_value = iter([
        csv_content.encode("utf-8")
    ])

    get_response.__enter__.return_value = get_response

    monkeypatch.setattr(
        api_module.requests,
        "post",
        Mock(return_value=post_response),
    )

    monkeypatch.setattr(
        api_module.requests,
        "get",
        Mock(return_value=get_response),
    )

    post_mock = Mock(return_value=post_response)
    get_mock = Mock(return_value=get_response)

    monkeypatch.setattr(
        api_module.requests,
        "post",
        post_mock,
    )

    monkeypatch.setattr(
        api_module.requests,
        "get",
        get_mock,
    )

    return post_mock, get_mock


def test_constraint_only_dimension_is_not_required_in_csv(
    specification,
    fake_http,
    monkeypatch,
):
    """
    API-side filtering must not be repeated against aggregated results.
    """
    metadata = Mock()

    mapping = Mock()
    mapping.to_logical_names.return_value = [
        "Academic year",
        "HE Provider",
        "Unrounded FPE",
    ]

    factory = Mock(return_value=mapping)

    monkeypatch.setattr(
        api_module.Mapping,
        "for_specification",
        factory,
    )

    from mario.extract.csv import CsvExtractor

    original_init = CsvExtractor.__init__

    def init_with_types(self, *args, **kwargs):
        original_init(self, *args, **kwargs)

        self.data_type_handler.get_type_definitions = Mock(
            return_value={}
        )

        self.data_type_handler.enforce_schema = Mock(
            side_effect=lambda df: df
        )

    monkeypatch.setattr(
        CsvExtractor,
        "__init__",
        init_with_types,
    )

    df = api_module.DataAPI().get_data(
        specification,
        metadata=metadata,
    )

    assert list(df.columns) == [
        "Academic year",
        "HE Provider",
        "Unrounded FPE",
    ]

    assert len(df) == 1
    assert df.iloc[0]["Academic year"] == "2024/25"
    assert "Age of student (basic)" not in df.columns

    assert factory.call_args.kwargs["include_constraints"] is False

    payload = fake_http[0].call_args.kwargs["json"]

    assert "Age of student (basic)" not in payload["dimensions"]

    assert any(
        constraint["item"] == "Age of student (basic)"
        for constraint in payload["constraints"]
    )


def test_constraint_only_dimension_with_real_metadata(
    specification,
    metadata,
    fake_http,
):
    """
    An API response must load successfully when a constraint-only
    dimension is absent from the returned aggregated CSV.

    Uses real Mario metadata, mapping, CSV reading and type enforcement.
    """
    df = api_module.DataAPI().get_data(
        dataset_specification=specification,
        metadata=metadata,
    )

    assert list(df.columns) == [
        "Academic year",
        "HE Provider",
        "Unrounded FPE",
    ]

    assert len(df) == 1

    assert df.iloc[0]["Academic year"] == "2024/25"
    assert df.iloc[0]["HE Provider"] == "1001"
    assert df.iloc[0]["Unrounded FPE"] == 25

    assert pd.api.types.is_numeric_dtype(
        df["Unrounded FPE"]
    )

    assert "Age of student (basic)" not in df.columns

    payload = fake_http[0].call_args.kwargs["json"]

    assert "Age of student (basic)" not in payload["dimensions"]

    assert any(
        constraint["item"] == "Age of student (basic)"
        for constraint in payload["constraints"]
    )


def test_api_uses_copied_specification_for_mapping(
    specification,
    fake_http,
    monkeypatch,
):
    original = deepcopy(specification)

    extractor = Mock()
    extractor.read.return_value = pd.DataFrame({
        "Academic year": ["2024/25"],
    })

    extractor.data_type_handler.enforce_schema.side_effect = (
        lambda df: df
    )

    constructor = Mock(return_value=extractor)
    mapping = Mock()
    mapping.to_logical_names.return_value = [
        "Academic year",
        "HE Provider",
        "Unrounded FPE",
    ]

    mapping_factory = Mock(return_value=mapping)

    monkeypatch.setattr(
        api_module,
        "CsvExtractor",
        constructor,
    )

    monkeypatch.setattr(
        api_module.Mapping,
        "for_specification",
        mapping_factory,
    )

    api_module.DataAPI().get_data(
        specification,
        metadata=Mock(),
    )

    mapped = mapping_factory.call_args.kwargs[
        "dataset_specification"
    ]

    decoded = constructor.call_args.kwargs[
        "dataset_specification"
    ]

    assert mapped is decoded
    assert mapped is not specification

    assert specification.dimensions == original.dimensions
    assert specification.properties == original.properties

    assert [
        measure.name for measure in specification.measures
    ] == [
        measure.name for measure in original.measures
    ]

    extractor.extract.assert_not_called()
    extractor.read.assert_called_once_with()


def test_api_delegates_download_to_streaming(
    specification,
    fake_http,
    monkeypatch,
):
    """
    Verify that DataAPI passes the download URL to the
    shared streaming implementation.
    """
    expected_url = "https://example.test/result.csv"

    stream = Mock(return_value="/tmp/data.csv.gz")

    monkeypatch.setattr(
        api_module,
        "stream_csv_from_source",
        stream,
    )

    csv_extractor = Mock()
    csv_extractor.read.return_value = pd.DataFrame()
    csv_extractor.data_type_handler.enforce_schema.return_value = (
        pd.DataFrame()
    )

    monkeypatch.setattr(
        api_module,
        "CsvExtractor",
        Mock(return_value=csv_extractor),
    )

    mapping = Mock()
    monkeypatch.setattr(
        api_module.Mapping,
        "for_specification",
        Mock(return_value=mapping),
    )

    api_module.DataAPI().get_data(
        specification,
        metadata=Mock(),
    )

    stream.assert_called_once()

    kwargs = stream.call_args.kwargs

    assert kwargs["source"] == expected_url
    assert kwargs["mapping"] is mapping
    assert kwargs["options"].compress_using_gzip is True


def test_formula_based_measure_is_not_required_in_api_response(
    specification,
    metadata,
    fake_http,
):
    """
    Formula-based measures are calculated downstream and must not
    be requested from the DataAPI or required in its CSV response.

    Uses real Mario metadata, mapping and type enforcement.
    """
    from mario.dataset_specification import Measure

    calculated = Measure("Calculated FPE")
    calculated.formula = "Unrounded FPE / 100"

    specification.measures.append(calculated)

    df = api_module.DataAPI().get_data(
        dataset_specification=specification,
        metadata=metadata,
    )

    # The API should only request source measures.
    payload = fake_http[0].call_args.kwargs["json"]

    assert payload["measures"] == ["Unrounded FPE"]

    # The returned CSV should not require calculated measures.
    assert list(df.columns) == [
        "Academic year",
        "HE Provider",
        "Unrounded FPE",
    ]

    assert "Calculated FPE" not in df.columns

    # Source measures should still be correctly converted.
    assert len(df) == 1
    assert df.iloc[0]["Unrounded FPE"] == 25

    assert pd.api.types.is_numeric_dtype(
        df["Unrounded FPE"]
    )

    # The original specification must remain unchanged.
    assert [measure.name for measure in specification.measures] == [
        "Unrounded FPE",
        "Calculated FPE",
    ]

    assert specification.measures[1].formula == (
        "Unrounded FPE / 100"
    )