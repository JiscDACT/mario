import csv
import gzip
import os
import tempfile

import pandas as pd

from mario.utils import to_snake_case


class FieldMapping:
    """
    Utility class for holding a set of logical-to-physical item mappings
    """

    def __init__(self, query_format, items: list[str]):
        self._format = query_format

        self.as_physical = {}
        self.as_logical = {}

        for item in items:
            self.as_physical[item] = self.map_item(item)
            self.as_logical[self.map_item(item)] = item

    def map_item(self, item):
        if self._format is None:
            return item
        if self._format == 'snake_case':
            return to_snake_case(item)

    def df_to_logical(self, df: pd.DataFrame) -> pd.DataFrame:
        """
        Renames the columns in the dataframe from their physical to their logical names
        :param df: pandas Dataframe
        :return: pandas Dataframe
        """
        return df.rename(columns=self.as_logical)


def rewrite_csv_header_from_s3_with_compression(
    source,
    field_mapping,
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

            logical_header = [
                field_mapping.as_logical.get(col, col)
                for col in physical_header
            ]

            writer.writerow(logical_header)

            for row in reader:
                writer.writerow(row)

    except Exception:
        if os.path.exists(gzip_output_path):
            os.remove(gzip_output_path)
        raise

    return gzip_output_path


def rewrite_csv_header_with_field_mapping_and_compression(
    local_path,
    field_mapping,
    gzip_output_path,
):
    try:
        with open(local_path, "r", encoding="utf-8", newline="") as src, \
                gzip.open(gzip_output_path, "wt", encoding="utf-8", newline="") as dst:

            reader = csv.reader(src)
            writer = csv.writer(dst, quoting=csv.QUOTE_MINIMAL)

            physical_header = next(reader)
            logical_header = [
                field_mapping.as_logical.get(col, col)
                for col in physical_header
            ]
            writer.writerow(logical_header)

            for row in reader:
                writer.writerow(row)

    except Exception:
        if os.path.exists(gzip_output_path):
            os.remove(gzip_output_path)
        raise

    return gzip_output_path


def rewrite_csv_header_with_field_mapping_without_compression(
        local_path,
        field_mapping,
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
            logical_header = [
                field_mapping.as_logical.get(col, col)
                for col in physical_header
            ]
            writer.writerow(logical_header)

            for row in reader:
                writer.writerow(row)

        os.replace(temp_path, local_path)

    except Exception:
        if os.path.exists(temp_path):
            os.remove(temp_path)
        raise

    return local_path


def rewrite_csv_header_with_field_mapping(
    source,
    field_mapping,
    gzip_output_path=None,
):
    """
    Rewrite CSV headers using the supplied field mapping.

    If source is an S3 URI:
        Stream the source directly from S3 into a local gzip file.

    If source is a local path:
        With gzip_output_path, write a compressed CSV.
        Otherwise, atomically rewrite the local CSV.
    """
    if str(source).startswith("s3://"):
        if gzip_output_path is None:
            raise ValueError(
                "gzip_output_path is required for S3 sources"
            )

        return rewrite_csv_header_from_s3_with_compression(
            source,
            field_mapping,
            gzip_output_path,
        )

    if gzip_output_path is not None:
        return rewrite_csv_header_with_field_mapping_and_compression(
            local_path=source,
            field_mapping=field_mapping,
            gzip_output_path=gzip_output_path,
        )

    return rewrite_csv_header_with_field_mapping_without_compression(
        local_path=source,
        field_mapping=field_mapping,
    )

