"""Regression tests for Mario 2.0 CSV header rewriting and S3 streaming."""
import csv
import gzip
import io
from pathlib import Path
from unittest.mock import Mock

import pytest

from mario.extract.s3 import rewrite_csv_header_with_mapping
from mario.mapping import Mapping


@pytest.fixture
def mapping():
    return Mapping(query_format="snake_case", items=["Academic Year", "Course Title"])


@pytest.fixture
def csv_bytes():
    return (b'academic_year,course_title,extra\r\n'
            b'2024,"History, Politics",x\r\n'
            b'2025,"Line one\nLine two",y\r\n')


def read_rows(binary_data):
    return list(csv.reader(io.StringIO(binary_data.decode("utf-8"), newline="")))


def expected_rows():
    return [
        ["Academic Year", "Course Title", "extra"],
        ["2024", "History, Politics", "x"],
        ["2025", "Line one\nLine two", "y"],
    ]


def test_local_uncompressed_rewrites_header_and_keeps_records(tmp_path, mapping, csv_bytes):
    source = tmp_path / "input.csv"
    source.write_bytes(csv_bytes)
    result = rewrite_csv_header_with_mapping(source, mapping)
    assert Path(result) == source
    assert read_rows(source.read_bytes()) == expected_rows()
    assert list(tmp_path.iterdir()) == [source]


def test_local_gzip_preserves_source_and_records(tmp_path, mapping, csv_bytes):
    source = tmp_path / "input.csv"
    output = tmp_path / "output.csv.gz"
    source.write_bytes(csv_bytes)
    result = rewrite_csv_header_with_mapping(source, mapping, gzip_output_path=output)
    assert Path(result) == output
    assert source.read_bytes() == csv_bytes
    with gzip.open(output, "rb") as f:
        assert read_rows(f.read()) == expected_rows()


def test_s3_streams_into_gzip_without_local_csv(tmp_path, monkeypatch, mapping, csv_bytes):
    import boto3
    body = io.BytesIO(csv_bytes)
    client = Mock()
    client.get_object.return_value = {"Body": body}
    monkeypatch.setattr(boto3, "client", lambda service: client if service == "s3" else None)
    output = tmp_path / "result.csv.gz"

    result = rewrite_csv_header_with_mapping(
        "s3://example-bucket/athena/results/data.csv", mapping, gzip_output_path=output
    )

    assert Path(result) == output
    client.get_object.assert_called_once_with(
        Bucket="example-bucket", Key="athena/results/data.csv"
    )
    assert body.closed
    assert list(tmp_path.iterdir()) == [output]
    with gzip.open(output, "rb") as f:
        assert read_rows(f.read()) == expected_rows()


def test_s3_requires_gzip_destination(mapping):
    with pytest.raises(ValueError, match="gzip_output_path is required"):
        rewrite_csv_header_with_mapping("s3://bucket/result.csv", mapping)


@pytest.mark.parametrize("source_kind", ["local", "s3"])
def test_partial_gzip_removed_on_csv_failure(
    tmp_path, monkeypatch, mapping, source_kind
):
    # Invalid UTF-8 causes a failure after the destination has been opened.
    bad_csv = b"academic_year,course_title\n2024,\xff\n"
    output = tmp_path / "result.gz"
    if source_kind == "local":
        source = tmp_path / "input.csv"
        source.write_bytes(bad_csv)
    else:
        import boto3
        client = Mock()
        client.get_object.return_value = {"Body": io.BytesIO(bad_csv)}
        monkeypatch.setattr(boto3, "client", lambda service: client)
        source = "s3://bucket/result.csv"

    with pytest.raises(UnicodeDecodeError):
        rewrite_csv_header_with_mapping(source, mapping, gzip_output_path=output)
    assert not output.exists()
    if source_kind == "local":
        assert source.read_bytes() == bad_csv


def test_local_atomic_rewrite_preserves_original_on_replace_failure(
    tmp_path, monkeypatch, mapping, csv_bytes
):
    import mario.extract.s3 as module
    source = tmp_path / "input.csv"
    source.write_bytes(csv_bytes)

    def fail_replace(*args):
        raise OSError("replace failed")

    monkeypatch.setattr(module.os, "replace", fail_replace)
    with pytest.raises(OSError, match="replace failed"):
        rewrite_csv_header_with_mapping(source, mapping)
    assert source.read_bytes() == csv_bytes
    assert list(tmp_path.iterdir()) == [source]
