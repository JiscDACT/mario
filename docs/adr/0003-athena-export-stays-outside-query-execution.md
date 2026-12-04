# Athena's awswrangler export stays outside Query Execution

**Query Execution** (`mario/extract/query_execution.py`) builds, runs and releases SQL through a `QueryExecutor` adapter (SQLAlchemy, hook, PyAthena) and returns DataFrames. `AthenaDataExtractor.run_query` deliberately does not use it: awswrangler runs the query inside Athena and writes CSV to S3 without the rows passing through the client, which does not fit a seam that returns DataFrames. It shares only `build_query` and `interpolate_sql` with the module.

## Considered options

- **Route awswrangler through `QueryExecutor`:** rejected. It would force the rows through the client, losing the reason to use Athena's S3 export.
- **Widen `QueryExecutor` to cover exports:** rejected. A second return shape would make the interface shallower for the SQLAlchemy and hook adapters that make up the rest of the module.

## Consequences

Athena's streaming CSV path (via PyAthena) does use Query Execution, but the awswrangler export is a separate path with its own tests that need AWS.
