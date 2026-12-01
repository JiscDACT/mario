from mario.dataset_specification import DatasetSpecification
from mario.extract.configuration import Configuration
from mario.mapping import Mapping
from mario.metadata import Metadata


def get_extractor(
        configuration: Configuration,
        dataset_specification: DatasetSpecification,
        metadata: Metadata | None = None,
        mapping: Mapping | None = None,
):
    if not configuration:
        raise ValueError("No configuration provided")
    if configuration.file_path is not None and configuration.file_path.endswith('.csv'):
        from mario.extract.csv import CsvExtractor
        return CsvExtractor(
            configuration=configuration,
            dataset_specification=dataset_specification,
            metadata=metadata,
            mapping=mapping
        )
    elif configuration.file_path is not None and configuration.file_path.endswith('.parquet'):
        from mario.extract.parquet import ParquetExtractor
        return ParquetExtractor(
            configuration=configuration,
            dataset_specification=dataset_specification,
            metadata=metadata,
            mapping=mapping
        )
    elif configuration.hook is not None:
        from mario.extract.airflow import AirflowExtractor
        return AirflowExtractor(
            configuration=configuration,
            dataset_specification=dataset_specification,
            metadata=metadata,
            mapping=mapping
        )
    elif configuration.connection_string is not None:
        from mario.extract.sql import SqlExtractor
        return SqlExtractor(
            configuration=configuration,
            dataset_specification=dataset_specification,
            metadata=metadata,
            mapping=mapping
        )
    elif configuration.api_url is not None:
        from mario.api.data import DataAPIExtractor
        return DataAPIExtractor(
            configuration=configuration,
            dataset_specification=dataset_specification,
            metadata=metadata,
            mapping=mapping
        )
    raise ValueError(
        "Unable to determine extractor type"
    )