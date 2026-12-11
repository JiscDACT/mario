import os

import pytest

from mario.dataset_specification import dataset_specification_from_json
from mario.extract.configuration import Configuration
from mario.extract.data_extractor import DataExtractor

DATASET = dataset_specification_from_json(os.path.join('test', 'fixtures', 'dataset_api.json'))

@pytest.mark.integration
def test_api_extractor():
    if not os.getenv('DATA_API_URL'):
        return pytest.skip('Data API URL not set')

    configuration = Configuration()
    configuration.api_url = os.getenv('DATA_API_URL')

    data_extractor = DataExtractor(
        configuration=configuration,
        dataset_specification=DATASET,
    )

    df = data_extractor.get_data_frame()

    assert not df.empty
    assert set(DATASET.dimensions).issubset(df.columns)

