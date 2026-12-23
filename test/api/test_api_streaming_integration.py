import gzip
import os

import pandas as pd
import pytest

from mario.api.data import StreamingDataAPIExtractor
from mario.api.metadata import MetadataAPI
from mario.dataset_specification import dataset_specification_from_json
from mario.extract.configuration import Configuration
from mario.extract.data_extractor import DataExtractor

DATASET = dataset_specification_from_json(
    os.path.join("test", "fixtures", "dataset_api.json")
)


@pytest.fixture
def api_configuration():
    if not os.getenv("DATA_API_URL"):
        pytest.skip("Data API URL not set")

    configuration = Configuration()
    configuration.api_url = os.getenv("DATA_API_URL")

    return configuration


@pytest.mark.integration
def test_api_extractor(api_configuration):
    """
    Existing Data API extraction test.
    """
    data_extractor = DataExtractor(
        configuration=api_configuration,
        dataset_specification=DATASET,
    )

    df = data_extractor.get_data_frame()

    assert not df.empty
    assert set(DATASET.dimensions).issubset(df.columns)


@pytest.mark.integration
def test_streaming_api_extractor(api_configuration):
    """
    Exercise the Data API -> S3 -> gzip CSV -> DataFrame pipeline.
    """
    metadata = MetadataAPI().get_metadata(DATASET)

    extractor = StreamingDataAPIExtractor(
        configuration=api_configuration,
        dataset_specification=DATASET,
        metadata=metadata,
    )

    df = extractor.get_data_frame()

    assert isinstance(df, pd.DataFrame)
    assert not df.empty
    assert set(DATASET.dimensions).issubset(df.columns)


@pytest.mark.integration
def test_streaming_api_extractor_compressed_csv(
    api_configuration,
    tmp_path,
):
    """
    Verify that Data API results can be streamed from S3
    into a compressed local CSV.
    """
    metadata = MetadataAPI().get_metadata(DATASET)

    extractor = StreamingDataAPIExtractor(
        configuration=api_configuration,
        dataset_specification=DATASET,
        metadata=metadata,
    )

    output_path = tmp_path / "result.csv"

    result = extractor.save_data_as_csv(
        str(output_path),
        compress_using_gzip=True,
    )

    assert result == str(output_path) + ".gz"
    assert os.path.exists(result)
    assert not output_path.exists()

    with gzip.open(result, "rt", encoding="utf-8") as file:
        df = pd.read_csv(file)

    assert not df.empty
    assert set(DATASET.dimensions).issubset(df.columns)


@pytest.mark.integration
def test_streaming_api_extractor_uncompressed_csv(
    api_configuration,
    tmp_path,
):
    """
    Verify that Data API results can be downloaded from S3
    into an uncompressed local CSV.
    """
    metadata = MetadataAPI().get_metadata(DATASET)

    extractor = StreamingDataAPIExtractor(
        configuration=api_configuration,
        dataset_specification=DATASET,
        metadata=metadata,
    )

    output_path = tmp_path / "result.csv"

    result = extractor.save_data_as_csv(
        str(output_path),
        compress_using_gzip=False,
    )

    assert result == str(output_path)
    assert output_path.exists()

    df = pd.read_csv(result)

    assert not df.empty
    assert set(DATASET.dimensions).issubset(df.columns)