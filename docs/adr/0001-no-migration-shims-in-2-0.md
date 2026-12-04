# No migration shims or aliases in 2.0

Mario 2.0 is a breaking release that has not shipped, so we removed superseded APIs outright (`AirflowExtractor`, `StreamingDataExtractor.get_connection()` and `.connection()`, `load_csv_with_types`, `stream_partition_sql_to_csv`) rather than keeping deprecated aliases. Aliases would carry the old, inconsistent shapes into the first release of the new design. Anything removed is listed in `CHANGES.md`.

## Consequences

Callers of the 1.x APIs must change code when upgrading. Do not add compatibility wrappers inside 2.0 without a new ADR; start deprecation policy from the 2.x line.
