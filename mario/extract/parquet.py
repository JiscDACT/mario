import pyarrow.parquet as pq
from pandas import DataFrame

from mario.extract.data_extractor import Extractor


class ParquetExtractor(Extractor):

    def extract(self) -> DataFrame:
        assert self.configuration.file_path

        columns = []

        for dimension in self.dataset_specification.dimensions:
            columns.append(dimension)

        for measure in self.dataset_specification.measures:
            if measure.formula is None:
                columns.append(measure.name)

        # remove duplicates whilst preserving order
        columns = list(dict.fromkeys(columns))

        table = pq.read_table(
            self.configuration.file_path,
            columns=columns
        )

        df = table.to_pandas()

        df.columns = [c.strip() for c in df.columns]

        for dimension in self.dataset_specification.dimensions:
            if dimension in df.columns:
                df[dimension] = (
                    df[dimension]
                    .astype(str)
                    .str.strip()
                )

        return df