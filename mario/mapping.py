from __future__ import annotations

from collections.abc import Iterable

import pandas as pd

from mario.dataset_specification import DatasetSpecification
from mario.metadata import Metadata
from mario.utils import to_snake_case


class MissingColumnsError(ValueError):
    """Raised when columns declared in the dataset specification are not in the data"""


class Mapping:
    """
    The relationship between the logical name of each item in a dataset
    specification and the physical name used by a data source.

    Build one with Mapping.for_specification. Use to_physical to write queries,
    and to_logical / to_logical_names to translate what comes back, including
    tolerant matching of file headers.
    """

    def __init__(self,
                 query_format,
                 items: Iterable[str],
                 metadata: Metadata | None = None,
                 required: Iterable[str] | None = None):
        self._format = query_format
        self.metadata = metadata
        items = list(items)
        self._required = set(items if required is None else required)

        self._as_physical = {}
        self._as_logical = {}
        for item in items:
            physical = self.to_physical(item)
            if physical in self._as_logical and self._as_logical[physical] != item:
                raise ValueError(
                    f"Items '{self._as_logical[physical]}' and '{item}' both map to "
                    f"the physical name '{physical}'"
                )
            self._as_physical[item] = physical
            self._as_logical[physical] = item

    @classmethod
    def for_specification(cls,
                    dataset_specification: DatasetSpecification,
                    metadata: Metadata | None = None,
                    query_format: str | None = None,
                    include_constraints: bool = True,
                    ) -> Mapping:
        """
        Maps every item the dataset specification uses, including those used
        by constraints if needed. Calculated measures are mapped but not required to
        exist in the data source.
        """
        return cls(
            query_format=query_format,
            items=sorted(dataset_specification.get_item_names(include_constraints=include_constraints)),
            metadata=metadata,
            required=dataset_specification.get_item_names(
                include_constraints=include_constraints, exclude_calculated=True
            ),
        )

    def to_physical(self, item: str) -> str:
        # Lookup physical field name from metadata, if present
        if self.metadata:
            meta = self.metadata.get_metadata(item)
            if meta and meta.get_property('source_field_name'):
                item = meta.get_property('source_field_name')
        if self._format == 'snake_case':
            return to_snake_case(item)
        return item

    def to_logical(self, df: pd.DataFrame) -> pd.DataFrame:
        """
        Renames the columns in the dataframe from their physical to their logical names
        :param df: pandas Dataframe
        :return: pandas Dataframe
        """
        return df.rename(columns=self._as_logical)

    def to_logical_names(self, header: list[str], require_all: bool = True) -> list[str]:
        """
        Translates a header of physical names to logical names.

        Exact physical names win; otherwise a header is accepted if it is the only
        one that matches once whitespace, case and punctuation are normalised (so
        ' Academic Year ' matches 'academic_year'). Headers that match no item are
        returned unchanged. If require_all is True, raises MissingColumnsError when
        an item that must exist in the data cannot be found.
        """
        wanted = list(self._as_logical)
        renames = {}
        for name in wanted:
            if name in header:
                continue
            key = to_snake_case(name)
            candidates = [
                h for h in header
                if to_snake_case(h) == key and h not in wanted and h not in renames
            ]
            if len(candidates) == 1:
                renames[candidates[0]] = name

        if require_all:
            found = set(header) | set(renames.values())
            missing = [
                self._as_physical[item] for item in sorted(self._required)
                if self._as_physical[item] not in found
            ]
            if missing:
                raise MissingColumnsError(
                    f"Columns declared in the dataset specification are missing from the data: "
                    f"{missing}. Columns found: {header}"
                )
        return [self._as_logical.get(renames.get(h, h), renames.get(h, h)) for h in header]

