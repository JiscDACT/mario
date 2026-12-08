import gzip
from pathlib import Path

import pytest

from mario.utils import (
    append_current_date_to_file_name,
    decompress_gzip_file,
    gzip_file,
    to_snake_case,
)


def test_append_current_date_to_file_name_preserves_extension():
    result = append_current_date_to_file_name("report.csv")

    assert result.startswith("report_")
    assert result.endswith(".csv")


def test_append_current_date_to_file_name_strips_path():
    result = append_current_date_to_file_name(
        "/some/deep/path/report.csv"
    )

    assert result.startswith("report_")
    assert result.endswith(".csv")
    assert "/" not in result


@pytest.mark.parametrize(
    "value, expected",
    [
        ("Academic Year", "academic_year"),
        ("Academic-Year", "academic_year"),
        ("  Academic Year  ", "academic_year"),
        ("ACADEMIC YEAR", "academic_year"),
        ("Academic   Year", "academic_year"),
        ("Academic.Year", "academic_year"),
        ("academic_year", "academic_year"),
        ("Academic__Year", "academic_year"),
    ],
)
def test_to_snake_case(value, expected):
    assert to_snake_case(value) == expected


def test_gzip_file_creates_gzip_file(tmp_path):
    source = tmp_path / "data.txt"
    source.write_text("hello world")

    compressed = gzip_file(str(source))

    compressed_path = Path(compressed)

    assert compressed_path.exists()

    with gzip.open(compressed_path, "rt") as f:
        assert f.read() == "hello world"


def test_gzip_file_respects_output_path(tmp_path):
    source = tmp_path / "data.txt"
    source.write_text("hello world")

    output = tmp_path / "custom.gz"

    result = gzip_file(
        str(source),
        str(output),
    )

    assert result == str(output)
    assert output.exists()


def test_gzip_file_removes_partial_output_on_failure(
    monkeypatch,
    tmp_path,
):
    source = tmp_path / "data.txt"
    source.write_text("hello world")

    output = tmp_path / "data.txt.gz"
    output.write_text("partial output")

    def raise_error(*args, **kwargs):
        raise RuntimeError("boom")

    monkeypatch.setattr(
        "shutil.copyfileobj",
        raise_error,
    )

    with pytest.raises(RuntimeError):
        gzip_file(
            str(source),
            str(output),
        )

    assert not output.exists()


def test_decompress_gzip_file_creates_output(tmp_path):
    source = tmp_path / "data.txt.gz"

    with gzip.open(source, "wt") as f:
        f.write("hello world")

    output = decompress_gzip_file(
        str(source),
    )

    output_path = Path(output)

    assert output_path.exists()
    assert output_path.read_text() == "hello world"


def test_decompress_gzip_file_respects_output_path(
    tmp_path,
):
    source = tmp_path / "data.txt.gz"

    with gzip.open(source, "wt") as f:
        f.write("hello world")

    output = tmp_path / "nested" / "output.txt"

    result = decompress_gzip_file(
        str(source),
        str(output),
    )

    assert result == str(output)
    assert output.read_text() == "hello world"


def test_decompress_gzip_file_creates_missing_directory(
    tmp_path,
):
    source = tmp_path / "data.txt.gz"

    with gzip.open(source, "wt") as f:
        f.write("hello world")

    output = tmp_path / "a" / "b" / "c" / "output.txt"

    decompress_gzip_file(
        str(source),
        str(output),
    )

    assert output.exists()


def test_decompress_gzip_file_rejects_non_gzip_files():
    with pytest.raises(ValueError):
        decompress_gzip_file(
            "not_a_gzip_file.txt"
        )


def test_decompress_gzip_file_overwrites_existing_output(
    tmp_path,
):
    source = tmp_path / "data.txt.gz"

    with gzip.open(source, "wt") as f:
        f.write("new content")

    output = tmp_path / "data.txt"
    output.write_text("old content")

    decompress_gzip_file(
        str(source),
        str(output),
    )

    assert output.read_text() == "new content"