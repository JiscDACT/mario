import gzip
from pathlib import Path
from unittest.mock import Mock

import pandas as pd
import pytest

import mario.api.data as data_module
from mario.api.data import StreamingDataAPIExtractor


@pytest.fixture
def extractor():
    """
    Construct the extractor without invoking its base-class
    initialization, allowing us to isolate its behaviour.
    """
    instance = StreamingDataAPIExtractor.__new__(
        StreamingDataAPIExtractor
    )

    instance.dataset_specification = Mock()
    instance.metadata = Mock()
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


def test_extract_uses_supplied_metadata(
    extractor,
    monkeypatch,
):
    """
    Verify that supplied metadata is reused rather than
    fetched again.
    """
    expected = pd.DataFrame({
        "academic_year": ["2024"],
        "students": [100],
    })

    metadata_api = Mock()
    monkeypatch.setattr(
        data_module,
        "MetadataAPI",
        metadata_api,
    )

    def fake_save(file_path, **kwargs):
        output = Path(f"{file_path}.gz")

        with gzip.open(output, "wt") as file:
            file.write("academic_year,students\n2024,100\n")

        return str(output)

    monkeypatch.setattr(
        extractor,
        "save_data_as_csv",
        fake_save,
    )

    mapping = Mock()

    monkeypatch.setattr(
        data_module.Mapping,
        "for_specification",
        Mock(return_value=mapping),
    )

    csv_extractor = Mock()
    csv_extractor.read.return_value = expected
    csv_extractor.data_type_handler.enforce_schema.return_value = expected

    csv_factory = Mock(return_value=csv_extractor)

    monkeypatch.setattr(
        data_module,
        "CsvExtractor",
        csv_factory,
    )

    result = extractor.extract()

    pd.testing.assert_frame_equal(result, expected)

    metadata_api.assert_not_called()

    csv_factory.assert_called_once()

    assert csv_factory.call_args.kwargs["metadata"] is extractor.metadata
    assert csv_factory.call_args.kwargs["mapping"] is mapping


def test_extract_fetches_metadata_when_missing(
    extractor,
    monkeypatch,
):
    """
    Verify that metadata is retrieved when not supplied.
    """
    extractor.metadata = None

    expected_metadata = Mock()
    expected = pd.DataFrame({"students": [100]})

    metadata_api = Mock()
    metadata_api.return_value.get_metadata.return_value = expected_metadata

    monkeypatch.setattr(
        data_module,
        "MetadataAPI",
        metadata_api,
    )

    def fake_save(file_path, **kwargs):
        output = Path(f"{file_path}.gz")

        with gzip.open(output, "wt") as file:
            file.write("students\n100\n")

        return str(output)

    monkeypatch.setattr(
        extractor,
        "save_data_as_csv",
        fake_save,
    )

    monkeypatch.setattr(
        data_module.Mapping,
        "for_specification",
        Mock(return_value=Mock()),
    )

    csv_extractor = Mock()
    csv_extractor.read.return_value = expected
    csv_extractor.data_type_handler.enforce_schema.return_value = expected

    csv_factory = Mock(return_value=csv_extractor)

    monkeypatch.setattr(
        data_module,
        "CsvExtractor",
        csv_factory,
    )

    result = extractor.extract()

    pd.testing.assert_frame_equal(result, expected)

    metadata_api.return_value.get_metadata.assert_called_once()

    assert csv_factory.call_args.kwargs["metadata"] is expected_metadata


def test_extract_removes_temporary_files(
    extractor,
    monkeypatch,
):
    """
    Verify that temporary output is removed after extraction.
    """
    output_paths = []

    def fake_save(file_path, **kwargs):
        output = Path(f"{file_path}.gz")

        with gzip.open(output, "wt") as file:
            file.write("students\n100\n")

        output_paths.append(output)

        return str(output)

    monkeypatch.setattr(
        extractor,
        "save_data_as_csv",
        fake_save,
    )

    monkeypatch.setattr(
        data_module.Mapping,
        "for_specification",
        Mock(return_value=Mock()),
    )

    csv_extractor = Mock()
    csv_extractor.read.return_value = pd.DataFrame(
        {"students": [100]}
    )
    csv_extractor.data_type_handler.enforce_schema.side_effect = (
        lambda df: df
    )

    monkeypatch.setattr(
        data_module,
        "CsvExtractor",
        Mock(return_value=csv_extractor),
    )

    extractor.extract()

    assert len(output_paths) == 1
    assert not output_paths[0].exists()
    assert not output_paths[0].parent.exists()


def test_extract_cleans_up_when_csv_read_fails(
    extractor,
    monkeypatch,
):
    """
    Verify that temporary files are removed when CSV
    extraction raises an exception.
    """
    output_paths = []

    def fake_save(file_path, **kwargs):
        output = Path(f"{file_path}.gz")

        with gzip.open(output, "wt") as file:
            file.write("students\n100\n")

        output_paths.append(output)

        return str(output)

    monkeypatch.setattr(
        extractor,
        "save_data_as_csv",
        fake_save,
    )

    monkeypatch.setattr(
        data_module.Mapping,
        "for_specification",
        Mock(return_value=Mock()),
    )

    csv_extractor = Mock()
    csv_extractor.read.side_effect = RuntimeError("CSV read failed")

    monkeypatch.setattr(
        data_module,
        "CsvExtractor",
        Mock(return_value=csv_extractor),
    )

    with pytest.raises(RuntimeError, match="CSV read failed"):
        extractor.extract()

    assert len(output_paths) == 1
    assert not output_paths[0].exists()
    assert not output_paths[0].parent.exists()