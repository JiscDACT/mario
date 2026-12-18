import pyarrow.parquet as pq
from pandas import DataFrame

from mario.extract.file import FileExtractor
from mario.mapping import Mapping, MissingColumnsError


class ParquetExtractor(FileExtractor):

    def read(self) -> DataFrame:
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

        available = [name.strip() for name in pq.read_schema(self.configuration.file_path).names]
        missing = [column for column in columns if column not in available]
        if missing:
            raise MissingColumnsError(
                f"Columns declared in the dataset specification are missing from the data: "
                f"{missing}. Columns found: {available}"
            )

        table = pq.read_table(
            self.configuration.file_path,
            columns=columns
        )

        df = table.to_pandas()

        # Normalise column names
        df.columns = [c.strip() for c in df.columns]
        return mapping.to_logical(df)