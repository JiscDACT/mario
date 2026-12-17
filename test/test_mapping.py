# tests/test_mapping.py

import gzip
import os
from pathlib import Path
from unittest.mock import Mock

import pytest

from mario.mapping import rewrite_csv_header_with_mapping
from mario.utils import gzip_file


class DummyMapping:
    def to_logical_names(self, header, require_all=True):
        return [{"col1": "Column 1", "col2": "Column 2"}.get(h, h) for h in header]


def test_rewrite_csv_header_success(tmp_path):
    csv_file = tmp_path / "test.csv"

    csv_file.write_text(
        "col1,col2\n"
        "a,b\n"
        "c,d\n",
        encoding="utf-8",
    )

    rewrite_csv_header_with_mapping(
        str(csv_file),
        DummyMapping(),
    )

    lines = csv_file.read_text(encoding="utf-8").splitlines()

    assert lines[0] == "Column 1,Column 2"
    assert lines[1] == "a,b"
    assert lines[2] == "c,d"


def test_rewrite_csv_header_removes_temp_file_on_failure(
    tmp_path,
    monkeypatch,
):
    csv_file = tmp_path / "test.csv"

    csv_file.write_text(
        "col1,col2\n"
        "a,b\n",
        encoding="utf-8",
    )

    import mario.mapping as mapping_module

    original_mkstemp = mapping_module.tempfile.mkstemp
    temp_file_path = None

    def tracked_mkstemp(*args, **kwargs):
        nonlocal temp_file_path
        fd, path = original_mkstemp(*args, **kwargs)
        temp_file_path = path
        return fd, path

    monkeypatch.setattr(
        mapping_module.tempfile,
        "mkstemp",
        tracked_mkstemp,
    )

    monkeypatch.setattr(
        mapping_module.os,
        "replace",
        lambda *_: (_ for _ in ()).throw(RuntimeError("replace failed"))
    )

    with pytest.raises(RuntimeError, match="replace failed"):
        rewrite_csv_header_with_mapping(
            str(csv_file),
            DummyMapping(),
        )

    assert temp_file_path is not None
    assert not os.path.exists(temp_file_path)

    # Original file should still exist
    assert csv_file.exists()


def test_gzip_file_success(tmp_path):
    source = tmp_path / "test.csv"

    source.write_text(
        "hello\nworld\n",
        encoding="utf-8",
    )

    gz_path = gzip_file(str(source))

    assert os.path.exists(gz_path)

    with gzip.open(gz_path, "rt") as f:
        assert f.read() == "hello\nworld\n"


def test_gzip_file_removes_partial_output_on_failure(
    tmp_path,
    monkeypatch,
):
    source = tmp_path / "test.csv"

    source.write_text(
        "hello\nworld\n",
        encoding="utf-8",
    )

    import mario.utils as utils_module

    output_path = str(source) + ".gz"

    def broken_copyfileobj(src, dst, *args, **kwargs):
        dst.write(b"partial")
        raise RuntimeError("copy failed")

    monkeypatch.setattr(
        utils_module.shutil,
        "copyfileobj",
        broken_copyfileobj,
    )

    with pytest.raises(RuntimeError, match="copy failed"):
        gzip_file(str(source))

    assert not os.path.exists(output_path)


def test_save_data_as_csv_streams_from_s3_without_local_csv(
    tmp_path,
    monkeypatch,
):
    import csv
    import io

    import boto3

    import mario.extract.athena as athena_module
    from mario.mapping import Mapping

    extractor = athena_module.AthenaDataExtractor.__new__(
        athena_module.AthenaDataExtractor
    )

    extractor.mapping = Mapping(
        query_format="snake_case",
        items=["Column 1", "Column 2"],
    )

    monkeypatch.setattr(
        extractor,
        "run_query",
        lambda: "s3://dummy/result.csv",
    )

    csv_content = (
        b"column_1,column_2\n"
        b"a,b\n"
        b"c,d\n"
    )

    s3_client = Mock()
    s3_client.get_object.return_value = {
        "Body": io.BytesIO(csv_content),
    }

    monkeypatch.setattr(
        boto3,
        "client",
        lambda service: s3_client,
    )

    def unexpected_download(*args, **kwargs):
        raise AssertionError(
            "Compressed extraction must not download the CSV"
        )

    monkeypatch.setattr(
        athena_module.wr.s3,
        "download",
        unexpected_download,
    )

    csv_path = tmp_path / "result.csv"

    gz_path = extractor.save_data_as_csv(
        file_path=str(csv_path),
        compress_using_gzip=True,
    )

    assert gz_path == f"{csv_path}.gz"
    assert not csv_path.exists()

    with gzip.open(gz_path, "rt", encoding="utf-8") as f:
        rows = list(csv.reader(f))

    assert rows == [
        ["Column 1", "Column 2"],
        ["a", "b"],
        ["c", "d"],
    ]

    s3_client.get_object.assert_called_once_with(
        Bucket="dummy",
        Key="result.csv",
    )


def test_save_data_as_csv_removes_downloaded_file_if_header_rewrite_fails(
    tmp_path,
    monkeypatch,
):
    import mario.extract.athena as athena_module

    extractor = athena_module.AthenaDataExtractor.__new__(
        athena_module.AthenaDataExtractor
    )
    extractor.mapping = DummyMapping()

    monkeypatch.setattr(
        extractor,
        "run_query",
        lambda: "s3://dummy/result.csv",
    )

    monkeypatch.setattr(
        athena_module.wr.s3,
        "download",
        lambda path, local_file: Path(local_file).write_text(
            "col1,col2\n"
            "a,b\n",
            encoding="utf-8",
        ),
    )

    def explode(*args, **kwargs):
        raise RuntimeError("rewrite failed")

    monkeypatch.setattr(
        athena_module,
        "rewrite_csv_header_with_mapping",
        explode,
    )

    csv_path = tmp_path / "result.csv"

    with pytest.raises(RuntimeError, match="rewrite failed"):
        extractor.save_data_as_csv(
            file_path=str(csv_path),
            compress_using_gzip=False,
        )

    # Downloaded file should have been cleaned up
    assert not csv_path.exists()


def test_save_data_as_csv_removes_partial_gzip_if_compression_fails(
    tmp_path,
    monkeypatch,
):
    import mario.extract.athena as athena_module

    extractor = athena_module.AthenaDataExtractor.__new__(
        athena_module.AthenaDataExtractor
    )

    extractor.mapping = DummyMapping()

    monkeypatch.setattr(
        extractor,
        "run_query",
        lambda: "s3://dummy/result.csv",
    )

    csv_path = tmp_path / "result.csv"
    gz_path = tmp_path / "result.csv.gz"

    def fail_streaming(*args, **kwargs):
        # Simulate a partially written gzip file
        gz_path.write_bytes(b"partial")
        raise RuntimeError("streaming failed")

    monkeypatch.setattr(
        athena_module,
        "rewrite_csv_header_with_mapping",
        fail_streaming,
    )

    with pytest.raises(RuntimeError, match="streaming failed"):
        extractor.save_data_as_csv(
            file_path=str(csv_path),
            compress_using_gzip=True,
        )

    assert not gz_path.exists()
    assert not csv_path.exists()



