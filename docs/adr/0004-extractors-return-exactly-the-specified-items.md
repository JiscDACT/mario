# Every extractor returns exactly the items in the dataset specification

Every **extractor** returns a **dataset** containing only the **items** named in the **dataset specification** (not constraint-only columns), with **logical names**, and raises if a required item is absent from the **data source**: `MissingColumnsError` for files, and the database's own error for SQL, because the query selects exactly those columns. Calculated measures (those with a formula) are not required to exist in the source. We chose this so callers get the same shape from CSV, Parquet, SQL and API sources, and a missing column fails loudly instead of producing a dataset that quietly lacks it.

## Considered options

- **A `minimise` option (return all columns when off):** rejected. It made the shape of the dataset depend on the data source and on configuration.
- **`SELECT *` for SQL and trim afterwards:** rejected. `ViewBasedQueryBuilder` now selects only the specified items, so the database does the pruning and extra columns never leave it.
- **Skip missing columns:** rejected. Header names are normalised first (whitespace, case and punctuation), then absent items raise, rather than being skipped or typed wrongly.

## Consequences

**File extractors** apply constraints and drop other columns themselves after `read()`, as a query does for SQL. Constraint-only columns must exist in the source to filter on, but are not returned.
