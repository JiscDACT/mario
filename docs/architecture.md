# Mario Architecture

Mario is a library for extracting a **Dataset** from a **data source** according
to a **manifest** or **dataset specification**. Terms in bold are defined in
[GLOSSARY.md](../GLOSSARY.md); use them in code and documentation.

## Mario package

`MarioBase` (`base.py`)
 ├─ abstract base class for all domain models
 └─ domain models include their own validation to ensure we can check compliance

Domain models
 ├─ Dataset Specification: **dimensions**, **measures** and **constraints**
 ├─ Manifest: extends a Dataset Specification with operational information
 │   (`dataset_specification_from_dict` is the single place legacy shapes are upgraded, with a warning; see ADR 0005)
 └─ Metadata: describes each **item**, including its data type

Supporting modules
 ├─ Mapping (`mapping.py`)
 │   ├─ translates between **logical names** and **physical names**
 │   │   (`snake_case` query format or a `source_field_name` property)
 │   ├─ resolves file headers to logical names, ignoring whitespace, case and punctuation
 │   └─ `MissingColumnsError` when a required item is absent
 ├─ Data types (`data_types.py`)
 │   └─ `DataTypeHandler` is the single place that converts and enforces the types in
 │      Metadata; strict by default, `coerce_errors` turns bad values into nulls
 ├─ Validation (`validation.py`)
 │   └─ `DataFrameValidator` and `SqlValidator` check data against a Dataset Specification
 └─ Utils (`utils.py`)
     └─ helper functions that don't belong anywhere else

## Mario.Extract package

An **extract** takes a Dataset Specification, Metadata and a `Configuration`, and
returns a **Dataset** with **logical names**, only the specified items, and only
the rows allowed by the **constraints**.

Core
 ├─ `Configuration`: details of a data source (file path, connection string, hook,
 │   query builder, query format, `coerce_errors`, `query_executor` ...)
 ├─ `Extractor`: abstract; `extract()` returns the Dataset as a pandas DataFrame
 ├─ `factory.get_extractor`: chooses the Extractor from the Configuration
 │   (`.csv`, `.parquet`, hook / connection string / query executor, or API URL)
 └─ `DataExtractor`: the facade callers use. It builds the Mapping, delegates to the
     Extractor, validates, totals, and saves to CSV or Parquet

File Extractors (`file.py`, `csv.py`, `parquet.py`)
 ├─ `FileExtractor`: abstract. Subclasses implement only `read()`, returning a DataFrame
 │   with logical names. `extract()` then enforces types, applies constraints
 │   and drops other items
 └─ `CsvExtractor`, `ParquetExtractor`

SQL-based extraction
 ├─ Query builders (`query_builder.py`)
 │   └─ `build_query` and `build_totals_query` return `[sql, params]` using the
 │      Configuration's `QueryBuilder` (`ViewBasedQueryBuilder`, `SubsetQueryBuilder`)
 ├─ **Query Execution** (`query_execution.py`)
 │   ├─ `execute_query` runs a built query, whole or in chunks, applies the Mapping, and always
 │   │   releases the connection, even on error or early stop
 │   ├─ `QueryExecutor` is the adapter seam: SQLAlchemy (connection string), hook, or
 │   │   `AthenaQueryExecutor`; select one with `Configuration.query_executor`
 │   └─ `extract_frame` and `fetch_total` build on it
 └─ `SqlExtractor` (`sql.py`): extracts through Query Execution. Used for connection strings
     and Airflow hooks

Streaming and partitioning
 ├─ `StreamingDataExtractor`: a `DataExtractor` that writes SQL results to CSV or Parquet in chunks,
 │   without holding the Dataset in memory
 ├─ `PartitioningExtractor`: streams one query per value of a partition column
 └─ `AthenaDataExtractor` (`athena.py`): streams using Athena. Its CSV export runs the
     query with awswrangler, which sits outside Query Execution

`sql_literals.py` renders parameters into SQL for engines that need literal values.
`options.py` holds the output options for saving.

ExcelBuilder (`excel.py`)
 └─ exports Datasets to Excel workbooks and pivots

## Mario.API package
Modules that access APIs.

DataAPI / `DataAPIExtractor`
 └─ extracts a Dataset from the Data API

MetadataAPI
 └─ looks up Metadata from the Metadata API

## Data flow

    Configuration ─► factory.get_extractor ─► Extractor.extract()
                                               ├─ File: read() ► enforce types ► constraints ► drop items
                                               └─ SQL: build query ► QueryExecutor ► Mapping.to_logical
    DataExtractor ─► validate / totals / save as CSV or Parquet
