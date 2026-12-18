# Data Analytics: Mario

The context is the Mario shared library for Data Analytics.

## Language

**Dataset Specification**:
A description of a dataset used in analytics, including the **dimensions**, **measures**, **constraints** and information
about the purpose of the dataset
_Avoid_: Data Model, Data, Schema

**Manifest**:
A request for, or receipt for, a dataset. Extends a **dataset specification** with
operational information such as who requested the data, when it was extracted,
and the extraction parameters used.
_Avoid_: Dataset, Dataset Specification, Data, Schema

**Metadata**:
Information describing a dimension or measure in a **dataset specification** or a **manifest**
_Avoid_: Data

**Extract**:
The process of extracting a subset of data from a **data source**, usually to fulfill a **manifest**

**Mapping**:
The relationship between the logical name of a measure or dimension, and the physical name used in a **data source**.
It also resolves file headers to logical names, tolerating differences in whitespace, case and punctuation

**Data Source**:
A system or artefact from which data can be extracted. Examples include CSV files, Parquet files, 
SQL databases, Athena query interfaces, and APIs.
_Avoid_: System, Source, Target

**Item**:
A logical item in a **dataset specification** or **manifest**; 
encompasses both **measure** and **dimension**; described using **metadata**
_Avoid_: Field, Column

**Dimension**:
An item used to group, slice, filter, or classify **measures** during analysis. 
Typically, but not always, contains categorical data.
_Avoid_: Field, Column

**Measure**:
An **item** that is aggregated, calculated, or analysed. Typically, but not always, contains numerical data.
_Avoid_: Field, Column

**Constraint**
A restriction placed on the values of a **dimension** within a **dataset specification**
or **manifest**. Constraints define which subset of data should be included in an **extract**.
_Avoid_: Filter, Query, Restriction, Condition

**Allowed Value**
A value explicitly permitted by a constraint.

**Dataset**
The actual data returned by an **extractor**, conforming to a **manifest**.
_Avoid_: Resultset, DataFrame

**Extractor**
A component responsible for performing an **extract** from a **data source**.
_Avoid_: Connector, Reader

**File Extractor**
An **extractor** that reads a whole file into memory, then enforces types, applies
constraints and drops other columns itself, as a query does for SQL-based extractors.
CSV and Parquet are File Extractors; a new file format implements only `read()`.

**Query Execution**
Building, running and releasing a query against a SQL-based **data source**, then translating the result to
**logical names** through the **mapping**. It runs through a `QueryExecutor` adapter (SQLAlchemy, a hook, or Athena),
whole or in chunks, and always releases the connection, even on error or early stop.

**Transformation**
A process that modifies a **dataset** after **extraction**, such as,
rounding, column pruning, enrichment, or renaming.

**Physical Name**
The name used by a **data source** to identify an **item**. A physical name is
mapped to a corresponding **logical name**.
Example:
Logical name: Region
Physical name: region_cd
_Avoid_: Column Name

**Logical Name**
The business-facing name used within a **dataset specification** or **manifest** to identify an 
item independently of any specific data source.
_Avoid_: Business Name