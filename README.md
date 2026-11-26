# General purpose data pipelines 

A set of base classes and helpers for 
common data pipeline tasks, whether using
in local control scripts or in Airflow tasks.

## !WARNING!
This is a public repository for ease of deployment.
Be especially careful not to commit anything
that shouldn't be here.

# Installing
Use pip to install:

`pip install mario-data-pipelines`

...or add to requirements.txt.

# Using

## Models

Mario has the following standard models. Each model inherits
from the same base classes, and has its own `validate()` function
to call to check that an instance conforms to the standard.

* `dataset_specification`: for working with dataset 
specifications, including loading from files.
* `metadata`: for working with 
metadata, including loading from JSON.
* `manifest` for working with JSON requests and responses for
datasets

## Processing - extraction and validation

* `validation`: validates data against a dataset specification
and its metadata.
* `extract/configuration`: drives an extraction process,
and contains all the details needed for accessing a
data source
* `extract/data_extractor`: for extracting and supplying
data, whether its building SQL queries, downloading a 
single view, or reading a CSV or Parquet file. 
* `extract/query_builder`: for building SQL queries - passed as 
part of the configuration for a data_extractor.
* `extract/streaming`: alternative data extractors for larger data
* `extract/athena`: data extractor for Amazon Athena
* `extract/[csv, parquet, sql]`: Extractor implementations for
different types of data source
* `options`: data model for output options for different data
formats

## Processing - delivery

* `deliver/dataset_splitter`: splits data by a dimension for partitioning
* `deliver/excel`: utilities for working with Excel outputs


# APIs

* `api/aws`: authentication to AWS
* `api/metadata`: connector for Metadata API
* `api/data`: connector for Data API

# Building and releasing new versions

* Update the package version in setup.py to the new version you are releasing (for example, 0.66).   
* In the GitHub repository, navigate to Releases: 
    * From the repository home page, select Releases from the right-hand panel, or
    * Open the repository's Releases page directly by appending /releases to the repository URL.
* Select Draft a new release.
* Under Choose a tag, select Create new tag and enter the new version number (e.g. 0.66).
* Enter a release title (e.g. v0.66) and add any relevant release notes.
* Ensure the release is marked as Latest release.
* Click Publish release.
* Once published,the GitHub Actions will automatically publish the package to PyPI.
* Wait for the GitHub Actions workflow to complete and verify that the new version is available on PyPI (https://pypi.org/).

