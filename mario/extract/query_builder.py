import logging

from pypika import Criterion, Parameter, Table
from pypika import PostgreSQLQuery as Query
from pypika import functions as fn

from mario.dataset_specification import DatasetSpecification, Measure
from mario.extract.data_extractor import Configuration
from mario.extract.sql_literals import interpolate_sql, quote_identifier, quote_table
from mario.mapping import Mapping
from mario.metadata import Metadata
from mario.utils import to_snake_case

logger = logging.getLogger(__name__)


def _create_query_builder(
        configuration: Configuration,
        dataset_specification: DatasetSpecification,
        metadata: Metadata | None) -> "QueryBuilder":
    if configuration.query_builder is None:
        raise NotImplementedError
    return configuration.query_builder(
        configuration=configuration,
        metadata=metadata,
        dataset_specification=dataset_specification)


def build_query(
        configuration: Configuration,
        dataset_specification: DatasetSpecification,
        metadata: Metadata | None = None) -> list:
    logger.info("Building query")
    query, parameters = _create_query_builder(
        configuration, dataset_specification, metadata).create_query()
    return [query, parameters]


def build_totals_query(
        configuration: Configuration,
        dataset_specification: DatasetSpecification,
        metadata: Metadata | None = None,
        measure: Measure | None = None) -> list:
    """
    Builds the query for the total of a measure, or for the row count when
    no measure is given
    """
    logger.info("Building totals query")
    query, parameters = _create_query_builder(
        configuration, dataset_specification, metadata).create_totals_query(measure=measure)
    return [query, parameters]

def get_formatted_query(query, params):
    """
    Returns the query with its parameters rendered inline as SQL literals, for
    display or for engines without native parameter binding. Don't execute the
    result through SQLAlchemy; pass the parameters to the driver instead.
    """
    return interpolate_sql(query, params)


class QueryBuilder:
    """
    Generic interface for a query builder. Subclass this to create your own custom
    query builders to pass to a DataExtractor in a Configuration.
    """
    def __init__(self,
                 configuration: Configuration,
                 metadata: Metadata,
                 dataset_specification: DatasetSpecification):
        self.configuration = configuration
        self.metadata = metadata
        self.dataset_specification = dataset_specification
        self.mapping = Mapping.for_specification(dataset_specification, metadata, configuration.query_format)

    def create_query(self) -> list:
        raise NotImplementedError

    def create_totals_query(self, measure: Measure | None = None):
        raise NotImplementedError


class ViewBasedQueryBuilder(QueryBuilder):
    """
    Creates a very simple 'get everything from the view' query
    """
    def __init__(self,
                 dataset_specification: DatasetSpecification,
                 configuration: Configuration,
                 metadata: Metadata):
        super().__init__(
            configuration=configuration,
            dataset_specification=dataset_specification,
            metadata=metadata
        )

    def create_totals_query(self, measure: Measure | None = None):
        assert self.configuration.view
        assert self.configuration.schema

        table = quote_table(self.configuration.schema, self.configuration.view)
        if measure is None:
            _sql = f'SELECT COUNT(*) FROM {table}'
        else:
            _sql = f'SELECT SUM({quote_identifier(self.mapping.to_physical(measure.name))}) FROM {table}'

        _params = []
        return [_sql, _params]

    def create_query(self) -> list:
        assert self.configuration.view
        assert self.configuration.schema

        # Only select the items in the dataset specification (not constraint-only columns)
        columns = []
        for item in self.dataset_specification.items:
            name = item.name if isinstance(item, Measure) else item
            meta = self.metadata.get_metadata(name)
            if meta is not None and meta.get_property('formula'):
                continue
            columns.append(quote_identifier(self.mapping.to_physical(name)))

        if not columns:
            raise ValueError("Dataset specification has no items to select")

        _sql = 'SELECT ' + ', '.join(columns) + ' FROM ' + quote_table(
            self.configuration.schema, self.configuration.view)
        _params = []
        return [_sql, _params]


class SubsetQueryBuilder(QueryBuilder):
    """
    Class for building SQL queries as selections from a view with aggregation
    """
    def __init__(self,
                 dataset_specification: DatasetSpecification,
                 configuration: Configuration,
                 metadata: Metadata):
        super().__init__(
            configuration=configuration,
            dataset_specification=dataset_specification,
            metadata=metadata
        )
        assert self.configuration.view
        assert self.configuration.schema

        self.table = Table(self.configuration.view, schema=self.configuration.schema)
        logger.debug("Query builder using table " + str(self.table))


    def create_totals_query(self, measure: Measure | None = None):
        """
        Constructs a 'total only' query by combining the selections and constraints.
        :return: an array containing the query prepared statement, and the parameters
        """
        measures = []
        if measure is None:
            measures.append(fn.Count('*', 'Count'))
        else:
            measure_label = measure.label or measure.name
            measure_phys = self.mapping.to_physical(measure.name)
            measures.append(fn.Sum(self.table[measure_phys], measure_label))

        q = Query().from_(self.table).select(*measures)

        q, parameters = self.create_constraints(q)
        return [q.get_sql(), parameters]

    def create_query(self):
        """
        Constructs the query by combining the selections and constraints.
        :return: an array containing the query prepared statement, and the parameters
        """

        select_fields = []
        for field in self.dataset_specification.items:
            # Don't include calculated fields
            name = field
            if isinstance(field, Measure):
                name = field.name
            meta = self.metadata.get_metadata(name)
            if meta is None or not meta.get_property('formula'):
                select_fields.append(self.mapping.to_physical(name))
        group_fields = select_fields.copy()

        # remove measures from regular select
        measures = []
        for measure_field in self.dataset_specification.measures:
            measure_label = measure_field.label or measure_field.name
            measure = self.mapping.to_physical(measure_field.name)
            if measure in select_fields:
                select_fields.remove(measure)
                group_fields.remove(measure)
                measures.append(fn.Sum(self.table[measure], measure_label))
        select_fields.extend(measures)

        q = Query(). \
            from_(self.table). \
            select(*select_fields). \
            groupby(*group_fields)

        q, parameters = self.create_constraints(q)
        return [q.get_sql(), parameters]

    def create_constraints(self, q):
        """
        Builds a set of constraints from the query; this consists of both
        defined constraints, and the implicit constraint on years. Uses the
        'in' method for determining constraint syntax
        :param q: the Query object
        :return: the Query object with constraints
        """
        clauses = []
        parameters = {}
        # IMPORTANT, always use effective constraints as this adds
        # any contextual constraints based on the dataset properties
        # as well as those explicitly set
        for constraint in self.dataset_specification.effective_constraints:
            column = self.mapping.to_physical(constraint.item)
            placeholders = []
            if constraint.allowed_values:
                for i in range(len(constraint.allowed_values)):
                    parameter_name = to_snake_case(column) + str(i)
                    # Distinct columns can produce the same name (x1 + 0 and x + 10)
                    while parameter_name in parameters:
                        parameter_name += "_"
                    # Postgres style.
                    # TODO Probably need some way of identifying which parameter style to apply.
                    parameter = Parameter('%('+parameter_name+')s')
                    placeholders.append(parameter)
                    parameters[parameter_name] = constraint.allowed_values[i]
                clauses.append(self.table[column].isin(placeholders))

        q = q.where(Criterion.all(clauses))
        return q, parameters
