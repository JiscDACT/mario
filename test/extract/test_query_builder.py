import pytest

from mario.extract.data_extractor import Configuration
from mario.extract.query_builder import (
    SubsetQueryBuilder,
    ViewBasedQueryBuilder,
    get_formatted_query,
)

from mario.dataset_specification import Constraint, DatasetSpecification, Measure
from mario.metadata import Item, Metadata


@pytest.mark.parametrize("builder", [ViewBasedQueryBuilder, SubsetQueryBuilder])
def test_totals_query_for_measure_outside_dataset_specification(builder):
    dataset_specification = DatasetSpecification()
    dataset_specification.dimensions.append('fruit')
    dataset_specification.measures.append(Measure('volume'))
    configuration = Configuration(schema='dbo', view='v_extract_test', query_format='snake_case')

    query_builder = builder(
        dataset_specification=dataset_specification,
        configuration=configuration,
        metadata=Metadata(),
    )
    query = query_builder.create_totals_query(Measure('Unit Price'))
    sql = query if isinstance(query, str) else query[0]

    assert '"unit_price"' in sql


def test_identifiers_are_escaped_in_view_queries():
    dataset_specification = DatasetSpecification()
    dataset_specification.dimensions.append('fr"uit')
    dataset_specification.measures.append(Measure('vol"ume'))
    configuration = Configuration(schema='s"x', view='v"y')

    query_builder = ViewBasedQueryBuilder(
        dataset_specification=dataset_specification,
        configuration=configuration,
        metadata=Metadata(),
    )

    assert query_builder.create_query()[0] == 'SELECT "fr""uit", "vol""ume" FROM "s""x"."v""y"'
    assert query_builder.create_totals_query(Measure('vol"ume'))[0] == 'SELECT SUM("vol""ume") FROM "s""x"."v""y"'
    assert query_builder.create_totals_query()[0] == 'SELECT COUNT(*) FROM "s""x"."v""y"'


@pytest.mark.parametrize("builder", [ViewBasedQueryBuilder, SubsetQueryBuilder])
def test_query_for_items_without_metadata(builder):
    dataset_specification = DatasetSpecification()
    dataset_specification.dimensions.append('fruit')
    dataset_specification.measures.append(Measure('volume'))
    configuration = Configuration(schema='dbo', view='v_extract_test')

    query = builder(
        dataset_specification=dataset_specification,
        configuration=configuration,
        metadata=Metadata(),
    ).create_query()

    assert '"fruit"' in query[0]
    assert '"volume"' in query[0]


def test_query_builder():
    dataset_specification = DatasetSpecification()
    dataset_specification.dimensions.append('fruit')
    dataset_specification.measures.append(Measure('volume'))

    metadata = Metadata()

    configuration = Configuration()
    configuration.schema = 'dbo'
    configuration.view = 'v_extract_test'

    query_builder = ViewBasedQueryBuilder(
        dataset_specification=dataset_specification,
        metadata=metadata,
        configuration=configuration
    )

    query = query_builder.create_query()
    assert query[0] == 'SELECT "fruit", "volume" FROM "dbo"."v_extract_test"'


def test_query_builder_requires_items():
    configuration = Configuration()
    configuration.schema = 'dbo'
    configuration.view = 'v_extract_test'

    query_builder = ViewBasedQueryBuilder(
        dataset_specification=DatasetSpecification(),
        metadata=Metadata(),
        configuration=configuration
    )

    with pytest.raises(ValueError):
        query_builder.create_query()


def test_subset_query_builder():
    dataset_specification = DatasetSpecification()
    dataset_specification.dimensions.append('fruit')
    dataset_specification.measures.append(Measure('volume'))

    metadata = Metadata()
    item = Item()
    item.name = 'fruit'
    metadata.add_item(item)
    item = Item()
    item.name = 'volume'
    metadata.add_item(item)

    configuration = Configuration()
    configuration.schema = 'dbo'
    configuration.view = 'v_extract_test'

    assert metadata.get_metadata('volume') is not None

    query_builder = SubsetQueryBuilder(
        dataset_specification=dataset_specification,
        metadata=metadata,
        configuration=configuration
    )

    query = query_builder.create_query()
    assert query[0] == 'SELECT "fruit",SUM("volume") "volume" FROM "dbo"."v_extract_test" ' \
                       'GROUP BY "fruit"'


def test_subset_query_builder_multiple_measures():
    dataset_specification = DatasetSpecification()
    dataset_specification.dimensions.append('fruit')
    dataset_specification.measures.append(Measure('volume'))
    dataset_specification.measures.append(Measure('weight'))

    metadata = Metadata()
    for field in ['fruit', 'volume', 'weight']:
        item = Item()
        item.name = field
        metadata.add_item(item)

    configuration = Configuration()
    configuration.schema = 'dbo'
    configuration.view = 'v_extract_test'

    query_builder = SubsetQueryBuilder(
        dataset_specification=dataset_specification,
        metadata=metadata,
        configuration=configuration
    )

    query = query_builder.create_query()
    assert query[0] == 'SELECT "fruit",SUM("volume") "volume",SUM("weight") "weight" ' \
                       'FROM "dbo"."v_extract_test" GROUP BY "fruit"'


def test_subset_query_builder_with_constraint():
    dataset_specification = DatasetSpecification()
    dataset_specification.dimensions.append('fruit')
    dataset_specification.dimensions.append('colour')
    dataset_specification.measures.append(Measure('volume'))
    constraint = Constraint()
    constraint.item = 'colour'
    constraint.allowed_values=['yellow', 'orange']
    dataset_specification.constraints.append(constraint)

    metadata = Metadata()
    for field in ['fruit', 'colour', 'volume']:
        item = Item()
        item.name = field
        metadata.add_item(item)

    configuration = Configuration()
    configuration.schema = 'dbo'
    configuration.view = 'v_extract_test'

    query_builder = SubsetQueryBuilder(
        dataset_specification=dataset_specification,
        metadata=metadata,
        configuration=configuration
    )

    query = query_builder.create_query()
    assert query[0] == 'SELECT "fruit","colour",SUM("volume") "volume" FROM "dbo"."v_extract_test" ' \
                       'WHERE "colour" IN (%(colour0)s,%(colour1)s) GROUP BY "fruit","colour"'
    assert query[1] == {'colour0': 'yellow', 'colour1': 'orange'}


def test_subset_query_builder_with_calculated_field():
    dataset_specification = DatasetSpecification()
    dataset_specification.dimensions.append('fruit')
    dataset_specification.measures.append(Measure('price'))
    dataset_specification.measures.append(Measure('profit'))
    dataset_specification.measures.append(Measure('profit ratio'))

    metadata = Metadata()
    for field in ['fruit', 'price', 'profit', 'profit ratio']:
        item = Item()
        item.name = field
        metadata.add_item(item)

    metadata.get_metadata('profit ratio').set_property('formula', 'profit/price')

    configuration = Configuration()
    configuration.schema = 'dbo'
    configuration.view = 'v_extract_test'

    query_builder = SubsetQueryBuilder(
        dataset_specification=dataset_specification,
        metadata=metadata,
        configuration=configuration
    )

    query = query_builder.create_query()
    assert query[0] == 'SELECT "fruit",SUM("price") "price",SUM("profit") "profit" ' \
                       'FROM "dbo"."v_extract_test" GROUP BY "fruit"'


def test_formatted_subset_query_builder_with_constraint():
    dataset_specification = DatasetSpecification()
    dataset_specification.dimensions.append('fruit')
    dataset_specification.dimensions.append('colour')
    dataset_specification.measures.append(Measure('volume'))
    constraint = Constraint()
    constraint.item = 'colour'
    constraint.allowed_values=['yellow', 'orange']
    dataset_specification.constraints.append(constraint)

    metadata = Metadata()
    for field in ['fruit', 'colour', 'volume']:
        item = Item()
        item.name = field
        metadata.add_item(item)

    configuration = Configuration()
    configuration.schema = 'dbo'
    configuration.view = 'v_extract_test'

    query_builder = SubsetQueryBuilder(
        dataset_specification=dataset_specification,
        metadata=metadata,
        configuration=configuration
    )

    query = query_builder.create_query()
    formatted_query = get_formatted_query(query[0], query[1])
    assert query[0] == 'SELECT "fruit","colour",SUM("volume") "volume" FROM "dbo"."v_extract_test" ' \
                       'WHERE "colour" IN (%(colour0)s,%(colour1)s) GROUP BY "fruit","colour"'
    assert query[1] == {'colour0': 'yellow', 'colour1': 'orange'}
    assert formatted_query == 'SELECT "fruit","colour",SUM("volume") "volume" FROM "dbo"."v_extract_test" ' \
                              'WHERE "colour" IN (\'yellow\',\'orange\') GROUP BY "fruit","colour"'
