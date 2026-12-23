from unittest.mock import Mock

import pandas as pd
import pytest

import mario.api.data as data_module
from mario.api.data import StreamingDataAPIExtractor
from mario.dataset_specification import DatasetSpecification
from mario.extract.configuration import Configuration


@pytest.fixture
def extractor():
    dataset_specification = DatasetSpecification()
    instance = StreamingDataAPIExtractor(
        configuration=Configuration(),
        dataset_specification=dataset_specification,
        metadata=Mock()
    )
    instance.mapping = Mock()
    return instance


def test_save_data_as_csv_delegates_to_s3(
    extractor,
    monkeypatch,
    tmp_path,
):
    """
    Verify that Data API query results are passed to the
    shared S3 streaming implementation.
    """
    s3_uri = "s3://test-bucket/results/query.csv"  # pii: allow
    output_path = tmp_path / "result.csv"
    expected_output = f"{output_path}.gz"

    run_query = Mock(return_value=s3_uri)
    stream = Mock(return_value=expected_output)

    monkeypatch.setattr(
        data_module.DataAPI,
        "run_query",
        run_query,
    )
    monkeypatch.setattr(
        data_module,
        "stream_csv_from_source",
        stream,
    )

    result = extractor.save_data_as_csv(
        str(output_path),
        compress_using_gzip=True,
    )

    assert result == expected_output

    run_query.assert_called_once()

    stream.assert_called_once()

    kwargs = stream.call_args.kwargs

    assert kwargs["source"] == s3_uri
    assert kwargs["output_file_path"] == str(output_path)
    assert kwargs["mapping"] is extractor.mapping
    assert kwargs["options"].compress_using_gzip is True


def test_save_data_as_csv_supports_uncompressed_output(
    extractor,
    monkeypatch,
    tmp_path,
):
    """
    Verify that compression can be disabled.
    """
    output_path = str(tmp_path / "result.csv")

    monkeypatch.setattr(
        data_module.DataAPI,
        "run_query",
        Mock(return_value="s3://bucket/result.csv"),
    )

    stream = Mock(return_value=output_path)

    monkeypatch.setattr(
        data_module,
        "stream_csv_from_source",
        stream,
    )

    result = extractor.save_data_as_csv(
        output_path,
        compress_using_gzip=False,
    )

    assert result == output_path

    assert (
        stream.call_args.kwargs["options"].compress_using_gzip
        is False
    )


def test_get_data_frame_delegates_to_data_api_extractor(
    extractor,
    monkeypatch,
):
    expected = pd.DataFrame({
        "academic_year": ["2024"],
        "students": [100],
    })

    extract_mock = Mock(return_value=expected)

    monkeypatch.setattr(
        extractor.extractor,
        "extract",
        extract_mock,
    )

    result = extractor.get_data_frame()

    pd.testing.assert_frame_equal(result, expected)
    extract_mock.assert_called_once_with()

    # Verify subsequent calls reuse the cached DataFrame.
    second_result = extractor.get_data_frame()

    assert second_result is result
    extract_mock.assert_called_once_with()


def test_uses_data_api_extractor(extractor):
    assert isinstance(
        extractor.extractor,
        data_module.DataAPIExtractor,
    )

    assert (
        extractor.extractor.dataset_specification
        is extractor.dataset_specification
    )

    assert extractor.extractor.metadata is extractor.metadata
