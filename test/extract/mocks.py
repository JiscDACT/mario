from mario.extract.data_extractor import Configuration
from mario.extract.query_builder import QueryBuilder

from mario.dataset_specification import DatasetSpecification
from mario.metadata import Metadata


class MockQueryBuilder(QueryBuilder):

    def __init__(self,
                 configuration: Configuration,
                 metadata: Metadata,
                 dataset_specification: DatasetSpecification
                 ):
        self.sql = 'SELECT * FROM (SELECT TOP 10 name FROM sys.tables) as tmp'

    def create_query(self):
        return [self.sql, []]
