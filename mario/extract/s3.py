"""
Utilities for reading data from S3, either from an S3 URI or an
HTTPS temporary download URL. Header rows are mapped to their
logical names and the remaining rows are streamed to (usually) a gzipped
CSV file.
"""

import csv
import gzip
import logging
import os
import tempfile

import awswrangler as wr
import requests

from mario.extract.options import CsvOptions
from mario.mapping import Mapping

logger = logging.getLogger(__name__)


def rewrite_csv_header_from_s3_with_compression(
    source,
    mapping,
    gzip_output_path,
):
    import io
    from contextlib import closing
    from urllib.parse import urlparse

    import boto3

    parsed = urlparse(source)

    bucket = parsed.netloc
    key = parsed.path.lstrip("/")

    s3 = boto3.client("s3")

    try:
        response = s3.get_object(
            Bucket=bucket,
            Key=key,
        )

        with closing(response["Body"]) as body, io.TextIOWrapper(
            body,
            encoding="utf-8",
            newline="",
        ) as src, gzip.open(
            gzip_output_path,
            "wt",
            encoding="utf-8",
            newline="",
        ) as dst:

            reader = csv.reader(src)
            writer = csv.writer(
                dst,
                quoting=csv.QUOTE_MINIMAL,
            )

            physical_header = next(reader)
            logical_header = mapping.to_logical_names(physical_header, require_all=False)

            writer.writerow(logical_header)

            for row in reader:
                writer.writerow(row)

    except Exception:
        if os.path.exists(gzip_output_path):
            os.remove(gzip_output_path)
        raise


def rewrite_csv_header_with_mapping_and_compression(
    local_path,
    mapping,
    gzip_output_path,
):

    try:
        with open(local_path, "r", encoding="utf-8", newline="") as src, \
                gzip.open(gzip_output_path, "wt", encoding="utf-8", newline="") as dst:

            reader = csv.reader(src)
            writer = csv.writer(dst, quoting=csv.QUOTE_MINIMAL)

            physical_header = next(reader)
            logical_header = mapping.to_logical_names(physical_header, require_all=False)
            writer.writerow(logical_header)

            for row in reader:
                writer.writerow(row)

    except Exception:
        if os.path.exists(gzip_output_path):
            os.remove(gzip_output_path)
        raise


def rewrite_csv_header_with_mapping_without_compression(
        local_path,
        mapping,
):
    dir_name = os.path.dirname(local_path)
    fd, temp_path = tempfile.mkstemp(dir=dir_name)
    os.close(fd)

    try:
        with open(local_path, "r", encoding="utf-8", newline="") as src, \
                open(temp_path, "w", encoding="utf-8", newline="") as dst:

            reader = csv.reader(src)
            writer = csv.writer(dst, quoting=csv.QUOTE_MINIMAL)

            physical_header = next(reader)
            logical_header = mapping.to_logical_names(physical_header, require_all=False)
            writer.writerow(logical_header)

            for row in reader:
                writer.writerow(row)

        os.replace(temp_path, local_path)

    except Exception:
        if os.path.exists(temp_path):
            os.remove(temp_path)
        raise


def rewrite_csv_header_with_mapping(
    source,
    mapping,
    gzip_output_path=None,
) -> str:
    """
    Rewrite CSV headers using the supplied field mapping.

    Returns the path to the resulting CSV file.
    """
    if str(source).startswith(("https://", "http://")):
        if gzip_output_path is None:
            raise ValueError(
                "gzip_output_path is required for HTTP sources"
            )

        rewrite_csv_header_from_http_with_compression(
            source,
            mapping,
            gzip_output_path,
        )
        return gzip_output_path

    if str(source).startswith("s3://"):
        if gzip_output_path is None:
            raise ValueError(
                "gzip_output_path is required for S3 sources"
            )

        rewrite_csv_header_from_s3_with_compression(
            source,
            mapping,
            gzip_output_path,
        )
        return str(gzip_output_path)

    if gzip_output_path is not None:
        rewrite_csv_header_with_mapping_and_compression(
            local_path=source,
            mapping=mapping,
            gzip_output_path=gzip_output_path,
        )
        return str(gzip_output_path)

    rewrite_csv_header_with_mapping_without_compression(
        local_path=source,
        mapping=mapping,
    )
    return str(source)


def rewrite_csv_header_from_http_with_compression(
    source,
    mapping,
    gzip_output_path,
):
    """
    Stream CSV from HTTP directly into a local gzip file,
    rewriting the header without an intermediate CSV.
    """
    import codecs

    def decoded_lines(response):
        decoder = codecs.getincrementaldecoder("utf-8")()
        buffer = ""

        for chunk in response.iter_content(chunk_size=1024 * 1024):
            if not chunk:
                continue

            buffer += decoder.decode(chunk)

            while "\n" in buffer:
                line, buffer = buffer.split("\n", 1)
                yield line + "\n"

        buffer += decoder.decode(b"", final=True)

        if buffer:
            yield buffer

    try:
        with requests.get(
            source,
            stream=True,
            timeout=(30, 300),
        ) as response:
            response.raise_for_status()

            with gzip.open(
                gzip_output_path,
                "wt",
                encoding="utf-8",
                newline="",
            ) as dst:

                reader = csv.reader(
                    decoded_lines(response)
                )

                writer = csv.writer(
                    dst,
                    quoting=csv.QUOTE_MINIMAL,
                )

                physical_header = next(reader)

                logical_header = mapping.to_logical_names(
                    physical_header,
                    require_all=False,
                )

                writer.writerow(logical_header)

                for row in reader:
                    writer.writerow(row)

    except Exception:
        if os.path.exists(gzip_output_path):
            os.remove(gzip_output_path)
        raise


def download_csv_from_http(source, output_file_path):
    """
    Stream an HTTP response into a local CSV file.
    """
    with requests.get(
        source,
        stream=True,
        timeout=(30, 300),
    ) as response:
        response.raise_for_status()

        with open(output_file_path, "wb") as dst:
            for chunk in response.iter_content(
                chunk_size=1024 * 1024,
            ):
                if chunk:
                    dst.write(chunk)


def stream_csv_from_source(
    source: str,
    output_file_path: str,
    options: CsvOptions,
    mapping: Mapping,
) -> str:
    """
    Stream CSV from an S3 URI or HTTP URL.

    Apply physical-to-logical header mapping and optionally
    compress the output using gzip.

    Compressed output streams directly from the remote source
    without creating an intermediate uncompressed CSV.
    """
    gz_path = f"{output_file_path}.gz"

    try:
        if options.compress_using_gzip:
            logger.info("Rewriting and compressing remote CSV")

            rewrite_csv_header_with_mapping(
                source=source,
                mapping=mapping,
                gzip_output_path=gz_path,
            )

            return gz_path

        if source.startswith(("https://", "http://")):
            logger.info("Downloading CSV from HTTP")

            download_csv_from_http(
                source=source,
                output_file_path=output_file_path,
            )

        elif source.startswith("s3://"):
            logger.info("Downloading CSV from S3")

            wr.s3.download(
                path=source,
                local_file=output_file_path,
            )

        else:
            raise ValueError(
                f"Unsupported CSV source: {source.split(':', 1)[0]}"
            )

        logger.info("Rewriting CSV header without compression")

        rewrite_csv_header_with_mapping(
            source=output_file_path,
            mapping=mapping,
        )

        return output_file_path

    except Exception:
        for path in (output_file_path, gz_path):
            if os.path.exists(path):
                os.remove(path)
        raise