import os
import shutil
from copy import copy

import pandas as pd
import pytest

from mario.dataset_specification import Constraint, DatasetSpecification, Measure
from mario.extract.athena import AthenaConfiguration, AthenaDataExtractor
from mario.extract.query_builder import SubsetQueryBuilder
from mario.metadata import Item, Metadata
from mario.validation import SqlValidator

AWS_PROFILE = os.environ.get('AWS_PROFILE')
AWS_ATHENA_RESULTS_DIR = os.environ.get('AWS_ATHENA_RESULTS_DIR')
AWS_REGION = os.environ.get('AWS_REGION')


class MockHook:
    def __init__(self, configuration: AthenaConfiguration):
        self.configuration = configuration

    def get_conn(self):
        return self.configuration.query_executor.connect(streaming=False)


def get_test_conf():
    dataset_specification = DatasetSpecification()
    dataset_specification.dimensions = [
        "Academic Year",
        "Mode of study",
        "Country of HE provider"
    ]
    dataset_specification.measures = [Measure('Number')]
    dataset_specification.name = 'student_open_data'
    metadata = Metadata()
    academic_year = Item()
    academic_year.name = 'Academic Year'
    mode_of_study = Item()
    mode_of_study.name = 'Mode of study'
    mode_of_study.set_property('domain', ['Full-time', 'Part-time'])
    country_of_he_provider = Item()
    country_of_he_provider.name = 'Country of HE provider'
    country_of_he_provider.set_property('domain', ['England', 'Wales', 'Scotland', 'Northern Ireland'])
    number_field = Item()
    number_field.name = 'Number'
    number_field.set_property('format', 'bigint')
    metadata.add_item(academic_year)
    metadata.add_item(mode_of_study)
    metadata.add_item(number_field)
    metadata.add_item(country_of_he_provider)

    config = AthenaConfiguration()
    config.aws_s3_staging_dir = AWS_ATHENA_RESULTS_DIR
    config.aws_region_name = AWS_REGION

    return dataset_specification, metadata, config


def test_athena_count():
    if not AWS_PROFILE or not AWS_ATHENA_RESULTS_DIR or not AWS_REGION:
        pytest.skip("Skipping Athena test as AWS not configured")

    dataset_specification, metadata, cfg = get_test_conf()
    cfg.query_builder = SubsetQueryBuilder
    cfg.schema = 'demo'
    cfg.view = 'student_open_data'

    extractor = AthenaDataExtractor(
        configuration=cfg,
        metadata=metadata,
        dataset_specification=dataset_specification
    )

    total = extractor.get_total(measure=dataset_specification.measures[0])
    assert total == 28_733_910


def test_athena_row_count():
    if not AWS_PROFILE or not AWS_ATHENA_RESULTS_DIR or not AWS_REGION:
        pytest.skip("Skipping Athena test as AWS not configured")

    dataset_specification, metadata, cfg = get_test_conf()
    cfg.query_builder = SubsetQueryBuilder
    cfg.schema = 'demo'
    cfg.view = 'student_open_data'

    extractor = AthenaDataExtractor(
        configuration=cfg,
        metadata=metadata,
        dataset_specification=dataset_specification
    )

    total = extractor.get_row_count()
    assert total == 28_733_910


def test_athena_count_with_space():
    if not AWS_PROFILE or not AWS_ATHENA_RESULTS_DIR or not AWS_REGION:
        pytest.skip("Skipping Athena test as AWS not configured")

    dataset_specification, metadata, cfg = get_test_conf()
    dataset_specification.measures = [Measure(name='Number', aggregation='sum')]
    cfg.query_builder = SubsetQueryBuilder
    cfg.query_builder = SubsetQueryBuilder
    cfg.schema = 'demo'
    cfg.view = 'student_open_data'

    extractor = AthenaDataExtractor(
        configuration=cfg,
        metadata=metadata,
        dataset_specification=dataset_specification
    )

    total = extractor.get_total(measure=dataset_specification.measures[0])

    print(dataset_specification.measures[0].name)
    print(extractor.mapping.to_physical(dataset_specification.measures[0].name))

    assert total == 287_339_10

def test_athena_save_data_as_csv():
    if not AWS_PROFILE or not AWS_ATHENA_RESULTS_DIR or not AWS_REGION:
        pytest.skip("Skipping Athena test as AWS not configured")

    shutil.rmtree('output/test_athena', ignore_errors=True)
    os.makedirs('output/test_athena', exist_ok=True)

    dataset_specification, metadata, cfg = get_test_conf()
    cfg.query_builder = SubsetQueryBuilder
    cfg.schema = 'demo'
    cfg.view = 'student_open_data'

    extractor = AthenaDataExtractor(
        configuration=cfg,
        metadata=metadata,
        dataset_specification=dataset_specification
    )

    extractor.save_data_as_csv(
        file_path='output/test_athena/test.csv',
        compress_using_gzip=False,
        do_not_modify_source=True
    )

    # Load and test
    df = pd.read_csv('output/test_athena/test.csv')
    for column in dataset_specification.dimensions:
        assert column in df.columns
    assert 'Number' in df.columns
    for dimension in dataset_specification.dimensions:
        assert dimension in df.columns
    assert len(df.columns) == len(dataset_specification.items)


def test_athena_validate():
    if not AWS_PROFILE or not AWS_ATHENA_RESULTS_DIR or not AWS_REGION:
        pytest.skip("Skipping Athena test as AWS not configured")

    shutil.rmtree('../../output/test_athena', ignore_errors=True)
    os.makedirs('../../output/test_athena', exist_ok=True)

    dataset_specification, metadata, cfg = get_test_conf()
    cfg.query_builder = SubsetQueryBuilder
    cfg.schema = 'demo'
    cfg.view = 'student_open_data'

    AthenaDataExtractor(
        configuration=cfg,
        metadata=metadata,
        dataset_specification=dataset_specification
    )
    mock_hook = MockHook(cfg)
    cfg_validator = copy(cfg)
    cfg_validator.hook = mock_hook
    validator = SqlValidator(
        dataset_specification=dataset_specification,
        configuration=cfg_validator,
        metadata=metadata
    )
    print(metadata.get_metadata('Number').properties)
    validator.validate_data(allow_nulls=False)


def test_athena_save_data_as_csv_with_gzip():
    if not AWS_PROFILE or not AWS_ATHENA_RESULTS_DIR or not AWS_REGION:
        pytest.skip("Skipping Athena test as AWS not configured")

    shutil.rmtree('output/test_athena', ignore_errors=True)
    os.makedirs('output/test_athena', exist_ok=True)

    dataset_specification, metadata, cfg = get_test_conf()
    cfg.query_builder = SubsetQueryBuilder
    cfg.schema = 'demo'
    cfg.view = 'student_open_data'

    extractor = AthenaDataExtractor(
        configuration=cfg,
        metadata=metadata,
        dataset_specification=dataset_specification
    )

    extractor.save_data_as_csv(
        file_path='output/test_athena/test.csv',
        compress_using_gzip=True,
        do_not_modify_source=True
    )

    # Load and test
    df = pd.read_csv('output/test_athena/test.csv.gz')
    for column in dataset_specification.dimensions:
        assert column in df.columns
    assert 'Number' in df.columns
    for dimension in dataset_specification.dimensions:
        assert dimension in df.columns
    assert len(df.columns) == len(dataset_specification.items)


def test_athena_with_constraints():
    if not AWS_PROFILE or not AWS_ATHENA_RESULTS_DIR or not AWS_REGION:
        pytest.skip("Skipping Athena test as AWS not configured")

    shutil.rmtree('output/test_athena_with_constraints', ignore_errors=True)
    os.makedirs('output/test_athena_with_constraints', exist_ok=True)

    dataset_specification, metadata, cfg = get_test_conf()
    level_of_study = Item()
    level_of_study.name = 'Level of study'
    level_constraint = Constraint()
    level_constraint.item = level_of_study.name
    level_constraint.allowed_values = ['Postgraduate (research)', 'Postgraduate (taught)']
    metadata.add_item(level_of_study)
    dataset_specification.dimensions.append(level_of_study.name)
    dataset_specification.constraints.append(level_constraint)
    cfg.query_builder = SubsetQueryBuilder
    cfg.schema = 'demo'
    cfg.view = 'student_open_data'

    extractor = AthenaDataExtractor(
        configuration=cfg,
        metadata=metadata,
        dataset_specification=dataset_specification
    )

    extractor.save_data_as_csv(
        file_path='output/test_athena_with_constraints/test.csv',
        compress_using_gzip=False,
        do_not_modify_source=True
    )

    # Load and test
    df = pd.read_csv('output/test_athena_with_constraints/test.csv')
    for column in dataset_specification.dimensions:
        assert column in df.columns
    assert 'Number' in df.columns
    for dimension in dataset_specification.dimensions:
        assert dimension in df.columns
    assert len(df.columns) == len(dataset_specification.items)
    assert len(df['Level of study'].unique()) == 2


def test_athena_with_constraints_and_apostrophes():
    if not AWS_PROFILE or not AWS_ATHENA_RESULTS_DIR or not AWS_REGION:
        pytest.skip("Skipping Athena test as AWS not configured")

    shutil.rmtree('output/test_athena_with_constraints_and_apostrophes', ignore_errors=True)
    os.makedirs('output/test_athena_with_constraints_and_apostrophes', exist_ok=True)

    dataset_specification, metadata, cfg = get_test_conf()
    provider = Item()
    provider.name = 'HE Provider'
    provider_constraint = Constraint()
    provider_constraint.item = provider.name
    provider_constraint.allowed_values = ["Queen's University Belfast", "City St George's, University of London"]
    metadata.add_item(provider)
    dataset_specification.dimensions.append(provider.name)
    dataset_specification.constraints.append(provider_constraint)
    cfg.query_builder = SubsetQueryBuilder
    cfg.schema = 'demo'
    cfg.view = 'student_open_data'

    extractor = AthenaDataExtractor(
        configuration=cfg,
        metadata=metadata,
        dataset_specification=dataset_specification
    )

    extractor.save_data_as_csv(
        file_path='output/test_athena_with_constraints_and_apostrophes/test.csv',
        compress_using_gzip=False,
        do_not_modify_source=True
    )

    # Load and test
    df = pd.read_csv('output/test_athena_with_constraints_and_apostrophes/test.csv')
    for column in dataset_specification.dimensions:
        assert column in df.columns
    assert 'Number' in df.columns
    for dimension in dataset_specification.dimensions:
        assert dimension in df.columns
    assert len(df.columns) == len(dataset_specification.items)
    assert len(df['HE Provider'].unique()) == 2
    assert "Queen's University Belfast" in df['HE Provider'].unique()


def test_athena_get_data_frame():
    if not AWS_PROFILE or not AWS_ATHENA_RESULTS_DIR or not AWS_REGION:
        pytest.skip("Skipping Athena test as AWS not configured")

    dataset_specification, metadata, cfg = get_test_conf()

    cfg.query_builder = SubsetQueryBuilder
    cfg.schema = "demo"
    cfg.view = "student_open_data"

    extractor = AthenaDataExtractor(
        configuration=cfg,
        metadata=metadata,
        dataset_specification=dataset_specification,
    )

    df = extractor.get_data_frame()

    assert isinstance(df, pd.DataFrame)
    assert len(df) > 0

    assert list(df.columns) == [
        *dataset_specification.dimensions,
        "Number",
    ]

    assert pd.api.types.is_integer_dtype(df["Number"])

    # Verify the DataFrame is cached.
    assert extractor.get_data_frame() is df


from unittest.mock import Mock


def test_athena_stream_data_to_csv(
    monkeypatch,
    tmp_path,
):
    dataset_specification, metadata, cfg = get_test_conf()

    extractor = AthenaDataExtractor(
        configuration=cfg,
        metadata=metadata,
        dataset_specification=dataset_specification,
    )

    run_query = Mock(
        return_value="s3://test-bucket/results.csv" # pii: allow fake bucket
    )

    stream = Mock(
        return_value=str(tmp_path / "result.csv.gz")
    )

    monkeypatch.setattr(
        extractor,
        "run_query",
        run_query,
    )

    monkeypatch.setattr(
        "mario.extract.athena.stream_csv_from_source",
        stream,
    )

    result = extractor.save_data_as_csv(
        file_path=str(tmp_path / "result.csv"),
        compress_using_gzip=True,
    )

    assert result == str(tmp_path / "result.csv.gz")

    run_query.assert_called_once_with()
    stream.assert_called_once_with(
        output_file_path=str(tmp_path / "result.csv"),
        source="s3://test-bucket/results.csv", # pii: allow fake bucket
        options=stream.call_args.kwargs["options"],
        mapping=extractor.mapping,
    )

    assert (
        stream.call_args.kwargs["options"].compress_using_gzip
        is True
    )


def test_athena_parquet_streaming_not_implemented():
    dataset_specification, metadata, cfg = get_test_conf()

    extractor = AthenaDataExtractor(
        configuration=cfg,
        metadata=metadata,
        dataset_specification=dataset_specification,
    )

    with pytest.raises(NotImplementedError):
        extractor.save_data_as_parquet("output.parquet")


def test_athena_streaming_validation_not_implemented(
    monkeypatch,
):
    dataset_specification, metadata, cfg = get_test_conf()

    extractor = AthenaDataExtractor(
        configuration=cfg,
        metadata=metadata,
        dataset_specification=dataset_specification,
    )

    run_query = Mock()

    monkeypatch.setattr(
        extractor,
        "run_query",
        run_query,
    )

    with pytest.raises(NotImplementedError):
        extractor.save_data_as_csv(
            "output.csv",
            validate=True,
        )

    run_query.assert_not_called()