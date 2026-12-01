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
* Better data type management: All data type handling is now in one module

## Removed
* Dataset Splitter: This is only ever used by ProviderPreview on Airflow, so doesn't fit within this library
* Hyper support: We no longer support proprietary .hyper formats
