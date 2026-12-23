from abc import ABC, abstractmethod

import pandas as pd

from mario.data_types import DataTypeHandler
from mario.extract.data_extractor import Extractor


class FileExtractor(Extractor, ABC):
    """
    An Extractor that reads a whole file into memory. Subclasses implement read();
    extract() then does the work that a query does for SQL-based extractors:
    enforce the declared types, apply the constraints, and drop columns that are
    not in the dataset specification.
    """

    @property
    def data_type_handler(self) -> DataTypeHandler:
        if getattr(self, "_data_type_handler", None) is None:
            self._data_type_handler = DataTypeHandler(
                dataset_specification=self.dataset_specification,
                metadata=self.metadata,
                coerce_errors=self.configuration.coerce_errors,
            )
        return self._data_type_handler

    @abstractmethod
    def read(self) -> pd.DataFrame:
        """Reads the file into a DataFrame whose columns have logical names"""

    def extract(self) -> pd.DataFrame:
        df = self.data_type_handler.enforce_schema(self.read())
        return self._minimise(self._apply_constraints(df))

    def _apply_constraints(self, df: pd.DataFrame) -> pd.DataFrame:
        for constraint in self.dataset_specification.effective_constraints:
            if constraint.item not in df.columns:
                raise ValueError(
                    f"Cannot apply constraint '{constraint.item}': "
                    f"column not found in dataframe. "
                    f"Available columns: {list(df.columns)}"
                )
            df = df[df[constraint.item].isin(constraint.allowed_values)]
        return df

    def _minimise(self, df: pd.DataFrame) -> pd.DataFrame:
        valid_columns = set(
            self.dataset_specification.get_item_names(include_constraints=False)
        )
        return df[[col for col in df.columns if col in valid_columns]]
