import logging

import pandas as pd

from mario.extract.data_extractor import Extractor
from mario.extract.query_execution import extract_frame

logger = logging.getLogger(__name__)

class SqlExtractor(Extractor):

    def extract(self) -> pd.DataFrame:
        return extract_frame(
            self.configuration,
            self.dataset_specification,
            self.metadata,
            self.mapping,
        )
