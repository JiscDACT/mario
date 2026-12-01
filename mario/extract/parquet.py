import pyarrow.parquet as pq
from mario.extract.csv import apply_constraints, minimise_df
from pandas import DataFrame

from mario.extract.data_extractor import Extractor
from mario.mapping import Mapping


class ParquetExtractor(Extractor):

    def extract(self) -> DataFrame:
        assert self.configuration.file_path

        columns = self.dataset_specification.dimensions.copy()

        for measure in self.dataset_specification.measures:
            if measure.formula is None:
                columns.append(measure.name)

        # Constraint columns are required for filtering
        for constraint in self.dataset_specification.effective_constraints:
            columns.append(constraint.item)

        # remove duplicates whilst preserving order
        columns = list(dict.fromkeys(columns))

        mapping = self.mapping or Mapping.for_specification(self.dataset_specification)
        columns = [mapping.to_physical(item) for item in columns]

        table = pq.read_table(
            self.configuration.file_path,
            columns=columns
        )

        df = table.to_pandas()

        # Normalise column names
        df.columns = [c.strip() for c in df.columns]
        df = mapping.to_logical(df)

        # Normalise dimensions
        for dimension in self.dataset_specification.dimensions:
            if dimension in df.columns:
                df[dimension] = (
                    df[dimension]
                    .astype(str)
                    .str.strip()
                )

        # Apply dataset constraints
        df = apply_constraints(
            df,
            self.dataset_specification
        )

        # Remove constraint-only columns
        df = minimise_df(
            df,
            self.dataset_specification
        )

        return df