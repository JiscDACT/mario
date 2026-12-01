import logging

import pandas as pd

from mario.extract.data_extractor import Extractor

logger = logging.getLogger(__name__)

class SqlExtractor(Extractor):

    def extract(self) -> pd.DataFrame:
        from mario.extract.query_builder import build_query

        logger.info("Executing query")
        query = build_query(
            configuration=self.configuration,
            dataset_specification=self.dataset_specification,
            metadata=self.metadata,
        )
        if not self.configuration.connection_string:
            raise ValueError("No connection string provided")
        from sqlalchemy import create_engine
        engine = create_engine(self.configuration.connection_string)
        try:
            with engine.connect() as connection:
                df = pd.read_sql(sql=query[0], con=connection, params=query[1])
        finally:
            engine.dispose()
        if self.mapping:
            df = self.mapping.df_to_logical(df)
        return df
