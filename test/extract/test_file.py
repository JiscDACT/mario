import pandas as pd

from mario.dataset_specification import Constraint, DatasetSpecification
from mario.extract.configuration import Configuration
from mario.extract.file import FileExtractor
from mario.metadata import Metadata
from test.helpers import create_item


class InMemoryFile(FileExtractor):
    def read(self):
        return pd.DataFrame({"id": ["1", "2", "3"], "kind": ["a", "b", "a"], "extra": [0, 0, 0]})


def test_file_extractor_subclass_only_implements_read():
    dataset_specification = DatasetSpecification()
    dataset_specification.dimensions = ["id"]
    dataset_specification.constraints = [Constraint(item="kind", allowed_values=["a"])]
    metadata = Metadata()
    metadata.add_item(create_item("id", {"format": "int"}))

    result = InMemoryFile(
        configuration=Configuration(file_path="unused"),
        dataset_specification=dataset_specification,
        metadata=metadata,
    ).extract()

    assert result.columns.tolist() == ["id"]
    assert result["id"].tolist() == [1, 3]
