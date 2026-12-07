# 2.0

Overall, the goal of 2.0 is to have a much more focussed core library, with an emphasis
on supporting the common standards for configuration-driven data pipelines and services.

## New
* Support for Parquet
* Support for Data API and Metadata API

## Improved
* Core models: DatasetSpecification, Metadata and Manifests are mapped to current standards, and also include full validation support
* Extractor classes: The refactored DataExtractor has a more logical structure, making it easier to add more data sources
* Consistent extraction behaviour: All extractors apply row constraints and only return the items in the dataset specification, not just SQL-based ones. There is no `minimise` option; `ViewBasedQueryBuilder` now selects only those items instead of `SELECT *`
* Testing: More comprehensive test coverage
* Mapping: `FieldMapping` is now `Mapping`, built with `Mapping.for_specification(...)`. It owns all physical/logical name translation, including matching file headers ignoring whitespace, case and punctuation (`to_logical_names`). Two items that resolve to the same physical name raise an error. `map_item` is now `to_physical` and `df_to_logical` is `to_logical`; `DataTypeHandler` and the validators no longer take a mapping
* Parquet: `ParquetExtractor` now honours the `Mapping` (`snake_case` and `source_field_name`) like the other extractors, enforces declared types the same way as CSV (including `coerce_errors`), no longer turns dimensions into text, and raises `MissingColumnsError` for absent columns. CSV and Parquet extractors now subclass the new abstract `FileExtractor` (`mario.extract.file`): subclasses implement `read()`, and `extract()` enforces types, applies constraints and minimises (`apply_constraints` and `minimise_df` are now private methods of `FileExtractor`, no longer in `mario.extract.csv`)
* Better data type management: All data type handling is now in one module
* Partitioned CSV: `PartitioningExtractor` now writes every partition to the CSV (each previously overwrote the last), with one header and no rows lost to empty partitions. `stream_sql_to_csv` and `save_data_as_csv` do the same thing, and `stream_partition_sql_to_csv` is removed. `stream_sql_query_to_csv` takes `append` and returns whether it wrote rows
* Query execution: SQL extraction, totals and streaming all run through `mario.extract.query_execution`, which builds the query, runs it (whole or chunked), applies the `Mapping` and always closes the connection, even on error or early stop. The connection source is a `QueryExecutor` adapter: by default a `hook` selects the hook adapter and a `connection_string` selects SQLAlchemy, or set `Configuration(query_executor=...)`; `AthenaConfiguration` sets the PyAthena one. `AirflowExtractor` is removed: `SqlExtractor` now serves hooks as well as connection strings, and applies the `Mapping` (the old Airflow extractor returned physical names). `StreamingDataExtractor.get_connection()` and `.connection()`, and the unused `PartitioningExtractor` in-memory methods, are removed; `stream_sql_query_to_csv` no longer takes a `connection`
* Dates: `date` and `datetime` formats are read day-first (DD-MM-YY), except year-first ISO values (`2024-03-04`). Override with an explicit format, e.g. `date (MM-DD-YYYY)` or `datetime (DD/MM/YYYY HH:mm:ss)` (`MM` month, `mm` minute). Values that don't match raise `DataConversionError`, including mixed timezone offsets
* Missing columns: CSV extraction raises `MissingColumnsError` if an item in the dataset specification (including constraint items, excluding calculated measures) is not in the data. Header names are normalised first (whitespace, case and punctuation, so ` Academic Year ` matches `academic_year`), and the column is then typed correctly instead of being skipped
* No silent coercion: values that cannot be converted to the type in the metadata (numbers, integers, booleans, dates, decimals) now raise `DataConversionError` naming the column and sample values. Set `Configuration(coerce_errors=True)` to convert them to nulls instead, with a warning giving the count per column. `decimal(p,s)` columns are loaded exactly (Arrow `decimal128`) and checked against their precision and scale. CSV columns with a declared type are read as text and converted only by `DataTypeHandler.enforce_schema`, so leading zeros in string columns and large `bigint` values (even with blanks) are no longer corrupted by pandas type guessing
* SQL parameters: streaming to CSV and Parquet now passes query parameters to the database driver (previously Parquet ignored them, so constraints weren't applied). Where values must be rendered inline (Athena, `get_formatted_query`), a single strict renderer (`mario.extract.sql_literals`) is used: quotes are escaped, values are substituted in one pass, `None` becomes `NULL`, and `nan`/`inf`, empty lists and unsupported types raise instead of being stringified. `athena_literal` and `interpolate_athena_sql` are replaced by `sql_literal` and `interpolate_sql`
* Resource handling: connections and engines created for SQL extraction are now always closed (including on error), and the Parquet writer is closed if a chunk fails. `SqlValidator` can be used as a context manager or closed with `close()`
* Blank values: empty and whitespace-only values in non-string columns (numbers, booleans, dates) are read as null rather than treated as conversion failures; string columns keep them as they are
* Dates and lengths: a `date` column raises `DataConversionError` if a value has a time of day (it is set to null with `coerce_errors=True`), and a `string(n)` column raises if a value is longer than `n` characters. Neither is truncated
* Type validation: dtype inference covers all integer widths, `float32`, and pyarrow-backed types (including `date32` and `timestamp`). SQL type inference recognises Postgres, Athena and Trino names (`integer`, `character varying`, `numeric`, `timestamp without time zone` and so on), which previously produced false "wrong type" errors in `SqlValidator`. A type that can't be identified now gives a warning instead of an error
* SQL identifiers: schema, view and column names are quoted and escaped in the `ViewBasedQueryBuilder` queries and in every `SqlValidator` query (`quote_identifier` in `mario.extract.sql_literals`). Names are matched exactly, including case, and names containing `:` are not supported. `SqlValidator` now finds columns the same way the extractors do (`source_field_name`, then the query format), including hierarchy levels and the segmentation column, and its `information_schema` lookups use escaped literals
* More tolerant attribute handling: while snake_case is canonical, attributes are imported in kebab-case and pascalCase and treated as snake_case. For example, clients no longer need to disambiguate `onwardUseCategory` from `onward_use_category`.

## Legacy specification shapes
* Upgrade at the parsing boundary: `dataset_specification_from_dict`, `dataset_specification_from_json`, `manifest_from_dict` and `manifest_from_json` upgrade measures given as bare strings (to `Measure(name)`, with the standard default `aggregation='sum'`) and constraints using `allowed_values` (to the standard `allowedValues`). Each upgrade is added to the specification's `warnings` and raised as a `FutureWarning` naming the item. Pass `strict=True` to raise `ValueError` instead. This is accepted throughout 2.x and removed in 3.0 (ADR 0005)
* `DatasetSpecification.measures` raises `TypeError` if assigned anything other than `Measure` objects. Build specifications from dicts with `dataset_specification_from_dict`, and use `measure.name` and `measure.formula` rather than `measure['name']`
* Migrating: store measures as objects (`{"name": "Count"}`) and use `allowedValues` in saved specifications

## Aggregations
* `mean` is now accepted as a measure aggregation, as in the standard, alongside `avg`. Values are stored as given. Aggregation is not yet applied by extraction

## Migrating
* See `docs/migrating-to-2.0.md` for the table of renamed, moved and removed names

## Removed
* Row numbering: This was only ever implemented for PostgreSQL streaming
* Dataset Splitter: This was only ever used by one Airflow workflow, so doesn't fit within this library
* Hyper support: We no longer support proprietary .hyper formats
