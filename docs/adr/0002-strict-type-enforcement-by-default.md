# Type enforcement is strict by default

`DataTypeHandler.enforce_schema` raises `DataConversionError`, naming the column and sample values, when a value cannot be converted to the type in the **metadata**. `Configuration(coerce_errors=True)` opts in to converting such values to nulls, with a warning giving the count per column. We chose this because silently turning bad values into nulls hides data quality problems from the people who consume the **dataset**.

## Considered options

- **Coerce by default (pandas behaviour):** rejected. Corrupt or mistyped values disappear without a trace.
- **Per-extractor policy:** rejected. All **file extractors** and SQL results share one policy, read from `Configuration`.

## Consequences

Blank or whitespace values are null for non-string types. String columns are never altered by type guessing. Do not add a lenient default to make a failing extract "just work"; use `coerce_errors`.
