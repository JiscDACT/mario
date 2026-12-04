# Migrating from Mario 0.x to 2.0

2.0 is a deliberately breaking release (ADR 0001: no aliases or shims). Projects pinned
to `~=0.xx` are not affected until they change their pin. Pre-releases need `pip install --pre`.

If you rely on Hyper, `DatasetBuilder` or `DatasetSplitter`, stay on 0.x (see "Removed" below).

## Renamed and moved

| Old | New |
|---|---|
| `mario.dataset_specification.dataset_from_json` | `mario.dataset_specification.dataset_specification_from_json` |
| `mario.dataset_specification.dataset_from_dict` | `mario.dataset_specification.dataset_specification_from_dict` |
| `mario.mapping.FieldMapping` | `mario.mapping.Mapping` (`Mapping.for_specification(...)`) |
| `FieldMapping.map_item` | `Mapping.to_physical` |
| `FieldMapping.df_to_logical` | `Mapping.to_logical` |
| `mario.data_extractor` (`DataExtractor`) | `mario.extract.data_extractor` |
| `mario.data_extractor.Configuration` | `mario.extract.configuration.Configuration` |
| `StreamingDataExtractor`, `PartitioningExtractor` | `mario.extract.streaming` |
| `mario.query_builder` | `mario.extract.query_builder` |
| `mario.athena` (`AthenaConfiguration`, `AthenaDataExtractor`) | `mario.extract.athena` |
| `rotate_list`, `get_worksheet_containing_field` | `mario.extract.excel` |
| `ManifestValidator` | `mario.manifest` |
| `dataset.measures = ["Count"]` / `measure["name"]` | `Measure("Count")` / `measure.name` |
| `dataset.collection` (property) | an ordinary attribute, stored in the specification properties |
| `Constraint.allowed_values` in saved JSON | `allowedValues` |

String measures and `allowed_values` are still read when parsing, with a `FutureWarning`
(ADR 0005); this is removed in 3.0.

## Removed (no replacement)

* Hyper: `HyperFile`, `hyper_utils`, `HyperValidator`
* `DatasetBuilder` and `Format`
* `DatasetSplitter`
* `AirflowExtractor` (use `SqlExtractor`, which now serves hooks and applies the `Mapping`)
* `dataframe_utils` (`csv_to_df`, `get_column_types`)
* `dataset_from_manifest`, `metadata_from_manifest`, `metadata_from_excel`, `dataset_from_excel`
* `stream_partition_sql_to_csv`, `athena_literal`, `interpolate_athena_sql` (see CHANGES.md)

## Behaviour changes to check

* Extractors return exactly the items in the specification (ADR 0004).
* Values that cannot be converted to the declared type raise `DataConversionError` (ADR 0002).
* `mario.api.DataAPI` and `MetadataAPI` read `DATA_API_URL` and `METADATA_API_URL` from the
  environment, with no default.
