# Mario Architecture

Mario is a library for extracting datasets from data sources according
to a manifest or dataset specification.

## Mario package

MarioBase
 ├─ abstract base class for all models. Any domain models should inherit from MarioBase
 ├─ domain models include their own validation to ensure we can check compliance
 └─ Existing domain models:
    ├─ Dataset Specification
    ├─ Manifest
    └─ Metadata

Domain models
 ├─ These modules represent the core concepts of Mario
 └─ Dataset Specification
     ├─ Dimensions
     ├─ Measures
     └─ Constraints
 └─ Manifest
     └─ extends Dataset Specification
 └─ Metadata
     └─ get metadata for items

Supporting modules
 └─ Mapping
     └─ maps logical items to physical items
 └─ Validation
     └─ validates datasets
 └─ Utils
     └─ helper functions. Anything that doesn't logically belong anywhere else.

## Mario.Extract package
Used for extractors.

Configuration
 └─ contains configuration details for a datasource

Extractor
 └─ extracts a Dataset as a Pandas DataFrame
 └─ subclassed for different data sources: CSV, Parquet, Athena, Airflow ...
 └─ each data source subclass should be in a separate module

DatasetExtractor
 └─ a facade over extractors
 └─ supports export to CSV and Parquet
 └─ StreamingDataExtractor and PartitioningDataExtractor are specialised subclasses

ExcelBuilder
 └─ exports datasets to Excel workbooks and pivots

## Mario.API package
This package is only used for modules that access APIs

DataAPI
 └─ extracts Dataset from Data API

MetadataAPI
 └─ looks up Metadata from Metadata API
