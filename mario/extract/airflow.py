import logging

from mario.extract.data_extractor import Extractor

logger = logging.getLogger(__name__)

class AirflowExtractor(Extractor):
    def extract(self):
        from mario.extract.query_builder import build_query

        query = build_query(
            configuration=self.configuration,
            dataset_specification=self.dataset_specification,
            metadata=self.metadata,
        )

        logger.info("Executing query using hook")
        return self.configuration.hook.get_pandas_df(sql=query[0], parameters=query[1])
