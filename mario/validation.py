import logging

from mario import metadata
from mario.extract.data_extractor import Configuration
from mario.extract.sql_literals import interpolate_sql, quote_identifier, quote_table
from mario.mapping import FieldMapping
from mario.metadata import Item

from mario.data_types import (
    LogicalDataType,
    DataTypeHandler,
)
from mario.dataset_specification import DatasetSpecification, Measure
from mario.metadata import Metadata

logger = logging.getLogger(__name__)



class Validator:
    """
    Base class for validators. Extended for specific data implementations
    such as Pandas Dataframe, Tableau HyperFile etc.
    """

    def __init__(self,
                 dataset_specification: DatasetSpecification,
                 metadata: Metadata | None = None,
                 mapping: FieldMapping | None = None,
                 ):
        self.dataset_specification = dataset_specification
        self.metadata = metadata
        self.errors = []
        self.warnings = []
        self.data_type_handler = DataTypeHandler(
            dataset_specification=dataset_specification,
            metadata=metadata,
            mapping=mapping,
        )

    def __get_column_name__(self, item: Item):
        """ Returns the column name for a metadata item"""
        if item.get_property(metadata.Item.FIELD_NAME) is not None:
            return item.get_property(metadata.Item.FIELD_NAME)
        return item.name

    def __get_column_data_type__(self, item: Item):
        """ Returns the type of a metadata item from the data"""
        raise NotImplementedError()

    def __get_column_values__(self, item: Item):
        """ Returns an array of the unique values in the data for an item """
        raise NotImplementedError()

    def __get_minimum_maximum_values__(self, item:Item):
        """ Returns the minimum value of an item from the data """
        raise NotImplementedError()

    def __contains_nulls__(self, item: Item):
        """ Returns True if the item has any Null values in the data """
        return None in self.__get_column_values__(item)

    def __get_data_for_hierarchy__(self, name):
        """ Returns the dataframe for a hierarchy """
        raise NotImplementedError()

    def __get_column_with_segmentation__(self, item:Item, segmentation: str):
        """ Returns the data series for an item grouped by the segmentation column specified """
        raise NotImplementedError()

    def __check_hierarchy__(self, name):
        """ Checks whether the named hierarchy conforms to a tree structure """
        # Create a dictionary to store the hierarchy
        hierarchy = {}

        # Get the levels
        levels = self.metadata.get_hierarchy(name)

        # Get the data
        df = self.__get_data_for_hierarchy__(name)

        # Group by all levels except the last one
        grouped = df.groupby(levels[:-1])[levels[-1]].apply(list).reset_index()

        # Check for duplicates at the last level
        for _, row in grouped.iterrows():
            higher_levels = tuple(row[levels[:-1]])
            values = row[levels[-1]]
            for value in values:
                if value not in hierarchy:
                    hierarchy[value] = higher_levels
                elif hierarchy[value] != higher_levels:
                    self.errors.append(f"Inconsistent hierarchy: {value} at level {levels[-1]} is represented in multiple higher level categories {hierarchy[value]} and {higher_levels}.")

    def __check_for_anomalies__(self, series, threshold=1.75):
        """
        Checks a series for anomalies by looking for absolute z-scores above threshold
        :param series: the series to check
        :param threshold:  the threshold level
        :return: True if an anomaly is present
        """
        import numpy as np
        mean = series.mean()
        std = series.std()
        z_scores = (series - mean) / std
        return np.any(np.abs(z_scores) > threshold)

    def check_hierarchies(self):
        """
        Checks the validity of hierarchies, i.e. that they form a tree structure and
        adds any anomalies found to errors/warnings
        """
        for hierarchy in self.metadata.get_hierarchies():
            self.__check_hierarchy__(hierarchy)

    def check_item_for_anomalies(self, item: str, segmentation: str):
        item = self.metadata.get_metadata(item)
        subset = self.__get_column_with_segmentation__(item, segmentation)
        if self.__check_for_anomalies__(subset):
            self.warnings.append(
                f"Validation warning: '{item.name}' has potentially anomalous data when segmented by '{segmentation}'")

    def check_category_anomalies(self, segmentation: str):
        """
        Checks to see if we get anomalies in how categories are split e.g. over time
        and adds them to warnings
        :param segmentation: the field to segment by
        :return: None
        """
        for dimension in self.dataset_specification.dimensions:
            self.check_item_for_anomalies(dimension, segmentation)

    def check_data_type(self, item: Item):
        """ Checks whether the item has the correct data type """
        expected_type = self.data_type_handler.get_type_definition(item).data_type
        actual_type = self.__get_column_data_type__(item)

        if actual_type is None:
            self.warnings.append(f"Validation warning: could not verify the data type of '{item.name}'")
            return True

        if actual_type == expected_type:
            return True

        # Both are held as floating point in the data frame
        if {actual_type, expected_type} == {LogicalDataType.DOUBLE, LogicalDataType.DECIMAL}:
            return True

        if actual_type in (
                LogicalDataType.DATE,
                LogicalDataType.DATETIME,
        ) and expected_type == LogicalDataType.DATE:
            return True

        self.errors.append(f"Validation error: '{item.name}' is of the wrong type - expected {expected_type}, actual {actual_type}")
        return False

    def check_column_present(self, item: Item):
        """ Checks whether the column for an item is present in the data """
        raise NotImplementedError()

    def check_nulls(self, item: Item, allow_nulls=True):
        """ Checks if there are any null values for an item """
        if self.__contains_nulls__(item):
            if allow_nulls:
                self.warnings.append(f"Validation warning: '{item.name}' contains NULLs")
            else:
                self.errors.append(f"Validation error: '{item.name}' contains NULLs")

    def check_domain(self, item: Item):
        """ Checks that the values for an item conform to the domain in its specification """
        if item.get_property('domain') is not None:
            data_domain = self.__get_column_values__(item)
            metadata_domain = item.get_property('domain')
            for element in data_domain:
                if element not in metadata_domain:
                    self.errors.append(f"Validation error: '{element!s}' is not in domain of '{item.name}'")
            for metadata_element in metadata_domain:
                if metadata_element not in data_domain:
                    self.warnings.append(f"Validation warning: '{metadata_element!s}' is in domain of '{item.name}' but not present in the data")

    def check_range(self, item: Item):
        """ Checks whether the values of an item fall within expected range """
        if item.get_property('range') is not None:
            min_value = item.get_property('range')[0]
            max_value = item.get_property('range')[1]
            data_min, data_max = self.__get_minimum_maximum_values__(item)
            if data_min < min_value:
                self.errors.append(f"Validation error: '{item.name}': '{data_min!s}' is less than '{min_value!s}'")
            if data_max > max_value:
                self.errors.append(f"Validation error: '{item.name}': '{data_max!s}' is greater than '{max_value!s}'")

    def check_pattern_match(self, item: Item):
        """ Checks that the values for an item match the pattern in the specification """
        import re
        if item.get_property('pattern') is not None:
            values = self.__get_column_values__(item)
            pattern = re.compile(item.get_property('pattern'))
            for value in values:
                if value is not None and not re.match(pattern, str(value)):
                    self.errors.append(f"Validation error: '{item.name}': '{value!s}' does not match the pattern '{item.get_property('pattern')!s}'")

    def check_quality_checks(self, item: Item):
        """ Checks whether an item has any quality rules used in validation """
        if (item.get_property('formula') is None and item.get_property('range') is None
                and item.get_property('domain') is None) and item.get_property('pattern') is None:
                        self.warnings.append(f"Validation warning: '{item.name}' has no quality rules.")

    def validate_data_item(self, item, allow_nulls=True):
        if isinstance(item, Measure):
            item = item.name
        metadata = self.metadata.get_metadata(item)
        if self.check_column_present(metadata):
            self.check_nulls(metadata, allow_nulls)
            self.check_domain(metadata)
            self.check_range(metadata)
            self.check_quality_checks(metadata)
            self.check_data_type(metadata)
            self.check_pattern_match(metadata)

    def validate_data(self, allow_nulls=True, check_hierarchies=False, detect_anomalies=False, segmentation=None):
        """
        Performs validation of data
        :param allow_nulls: If True, nulls are shown as warnings rather than errors
        :param check_hierarchies: If True, perform hierarchy consistency check
        :param detect_anomalies: If True, perform anomaly detection
        :param segmentation: Optional - field name to use for anomaly detection
        :return: True if no validation errors are found
        """
        for item in self.dataset_specification.items:
            self.validate_data_item(item, allow_nulls)
        if check_hierarchies:
            self.check_hierarchies()
        if detect_anomalies:
            if segmentation is not None:
                self.check_category_anomalies(segmentation)
            else:
                raise ValueError("A segmentation column, e.g. year, must be supplied to detect anomalies.")

        for warning in self.warnings:
            logger.warning(warning)
        for validation_error in self.errors:
            logger.error(validation_error)
        if len(self.errors) != 0:
            raise ValueError("Data validation failed - check the logs for details")
        return True


class DataFrameValidator(Validator):
    """
    A validator for Pandas Dataframes, or data extractors that
    use a dataframe as their internal representation.
    """
    def __init__(self,
                 data,
                 dataset_specification: DatasetSpecification,
                 metadata: Metadata | None = None,
                 ):
        super().__init__(dataset_specification, metadata)
        self.data = data

    def __get_column_data_type__(self, item: Item):
        dtype = str(self.data[item.name].dtype).lower()
        try:
            return LogicalDataType.infer_logical_type(dtype)
        except ValueError:
            logger.warning("Unknown data type '%s'", dtype)
            return None

    def __get_column_values__(self, item: Item):
        import pandas as pd
        column = item.name
        values = self.data[column].replace({pd.NA: None}).unique()
        return list(values)

    def __get_minimum_maximum_values__(self, item:Item):
        column = item.name
        data_min = self.data[column].min()
        data_max = self.data[column].max()
        return data_min, data_max

    def __get_data_for_hierarchy__(self, name):
        fields = self.metadata.get_hierarchy(name)
        return self.data[fields].drop_duplicates().reset_index(drop=True)

    def check_column_present(self, item: Item):
        if item.get_property('formula') is None:
            column = item.name
            if column not in self.data.columns:
                self.errors.append(f"Validation error: '{item.name}' in specification is missing from dataset")
                return False
            return True
        return False

    def __get_column_with_segmentation__(self, item:Item, segmentation: str):
        column = item.name
        return self.data.groupby(segmentation)[column].nunique()


class SqlValidator(Validator):
    def __init__(self,
                 dataset_specification: DatasetSpecification,
                 metadata: Metadata,
                 configuration: Configuration
                 ):
        super().__init__(dataset_specification, metadata)
        if configuration.hook:
            # If the user provided a hook, delegate to it
            self.connection = configuration.hook.get_conn()
        else:
            self.connection = self.__get_connection__(configuration.connection_string)
        self.schema = configuration.schema
        self.view = configuration.view
        self.mapping = FieldMapping(
            query_format=configuration.query_format,
            items=dataset_specification.get_item_names(include_constraints=True),
            metadata=metadata
        )
        self.cached_column_values = {}

    def __get_column_name__(self, item: Item):
        """ Returns the column name for a metadata item"""
        return self.mapping.map_item(item.name)

    def __read_sql__(self, sql: str, parameters: dict | None = None):
        """
        Runs a query, with any %(name)s parameters rendered as strict SQL literals
        so that this also works with connections that can't bind parameters
        """
        import pandas as pd
        return pd.read_sql(interpolate_sql(sql, parameters), self.connection)

    def close(self):
        """Closes the connection and disposes of its engine, if it has one."""
        engine = getattr(self.connection, "engine", None)
        self.connection.close()
        if engine is not None:
            engine.dispose()

    def __enter__(self):
        return self

    def __exit__(self, *exc_info):
        self.close()

    def __get_connection__(self, connection_string: str):
        from sqlalchemy import create_engine
        engine = create_engine(connection_string)
        connection = engine.connect().execution_options(stream_results=True)
        return connection

    def __get_column_with_segmentation__(self, item: Item, segmentation: str):
        column = quote_identifier(self.__get_column_name__(item))
        segment = quote_identifier(self.mapping.map_item(segmentation))
        sql = f"SELECT COUNT(DISTINCT {column}) FROM {self.__table__()} GROUP BY {segment}"
        return self.__read_sql__(sql)

    def __table__(self):
        return quote_table(self.schema, self.view)

    def __get_column_data_type__(self, item: Item):
        column = self.__get_column_name__(item)
        sql = "SELECT DATA_TYPE AS dt FROM INFORMATION_SCHEMA.COLUMNS WHERE TABLE_NAME=%(view)s" \
              " AND TABLE_SCHEMA=%(schema)s AND COLUMN_NAME=%(column)s"
        df = self.__read_sql__(sql, {"view": self.view, "schema": self.schema, "column": column})
        dtype = df.at[0, 'dt']
        try:
            return LogicalDataType.infer_sql_type(dtype)
        except ValueError:
            logger.warning(
                "Unknown SQL type '%s'",
                dtype,
            )
            return None

    def __get_minimum_maximum_values__(self, item:Item):
        column = quote_identifier(self.__get_column_name__(item))
        sql = f"SELECT min({column}) AS min_value, max({column}) AS max_value FROM {self.__table__()}"
        df = self.__read_sql__(sql)
        min_value = df.at[0, 'min_value']
        max_value = df.at[0, 'max_value']
        return min_value, max_value

    def __get_column_values__(self, item: Item):
        column = self.__get_column_name__(item)

        # Get cached values if present
        if column in self.cached_column_values:
            return self.cached_column_values[column]

        # If the column is not present, clear the cache - we don't want to
        # cache all the columns as that uses more memory
        self.cached_column_values = {}

        # Load unique values
        sql = f"SELECT DISTINCT {quote_identifier(column)} AS checkfield FROM {self.__table__()}"
        df = self.__read_sql__(sql)
        values = df['checkfield'].to_list()

        # Cache values so we don't repeat this query
        self.cached_column_values[column] = values
        return values

    def __get_data_for_hierarchy__(self, name):
        # Levels are selected by their physical column but returned under their logical names
        levels = self.metadata.get_hierarchy(name)
        fields = ', '.join(
            f'{quote_identifier(self.mapping.map_item(level))} AS {quote_identifier(level)}'
            for level in levels)
        group_by = ', '.join(quote_identifier(self.mapping.map_item(level)) for level in levels)
        sql = f"SELECT {fields} FROM {self.__table__()} GROUP BY {group_by}"
        return self.__read_sql__(sql)

    def check_column_present(self, item: Item):
        if item.get_property('formula') is not None:
            return False
        sql = "SELECT COLUMN_NAME AS col FROM INFORMATION_SCHEMA.COLUMNS" \
              " WHERE TABLE_NAME=%(view)s AND TABLE_SCHEMA=%(schema)s"
        df = self.__read_sql__(sql, {"view": self.view, "schema": self.schema})
        values = df['col'].to_list()
        if self.__get_column_name__(item) not in values:
            self.errors.append(f"Validation error: '{item.name}' in specification is missing from dataset")
            return False
        return True