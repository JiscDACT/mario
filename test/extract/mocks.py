import pandas as pd

from mario.extract.data_extractor import Configuration
from mario.extract.query_builder import QueryBuilder
from mario.extract.query_execution import QueryExecutor

from mario.dataset_specification import DatasetSpecification
from mario.metadata import Metadata


class FakeQueryExecutor(QueryExecutor):
    """Records each run and returns canned frames, split by chunk_size"""

    def __init__(self, frame=None, fail_after=None, frames_per_call=None):
        self.frame = frame if frame is not None else pd.DataFrame()
        self.frames_per_call = list(frames_per_call) if frames_per_call is not None else None
        self.fail_after = fail_after
        self.calls = []
        self.closed = 0

    def run(self, sql, params, chunk_size=None):
        self.calls.append((sql, params, chunk_size))
        frame = self.frames_per_call.pop(0) if self.frames_per_call else self.frame
        try:
            if chunk_size is None:
                yield frame
                return
            for start in range(0, len(frame), chunk_size):
                if self.fail_after is not None and start >= self.fail_after:
                    raise RuntimeError("boom")
                yield frame.iloc[start:start + chunk_size]
        finally:
            self.closed += 1


class MockQueryBuilder(QueryBuilder):

    def __init__(self,
                 configuration: Configuration,
                 metadata: Metadata,
                 dataset_specification: DatasetSpecification
                 ):
        self.sql = 'SELECT * FROM (SELECT TOP 10 name FROM sys.tables) as tmp'

    def create_query(self):
        return [self.sql, []]
