# General purpose data pipelines 

A set of base classes and helpers for 
common data pipeline tasks, whether using
in local control scripts or in Airflow tasks.

## !WARNING!
This is a public repository for ease of deployment.
Be especially careful not to commit anything
that shouldn't be here. 

Set up pre-commit hooks to ensure you don't commit any secrets or personal
information by running `pre-commit install`.

# Installing
Use pip to install:

`pip install mario-pipeline-tools`

...or add to requirements.txt. Pre-releases (for example `2.0.0rc1`) are only
installed with `pip install --pre mario-pipeline-tools`.

Mario 2.0 is a breaking release. Projects on 0.x should pin `~=0.69` until they
migrate: see [docs/migrating-to-2.0.md](docs/migrating-to-2.0.md) and `CHANGES.md`.
Hyper, `DatasetBuilder` and `DatasetSplitter` have no replacement in 2.x.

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
* `mapping`: translates between logical and physical names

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
* `extract/[csv, parquet, sql, excel]`: Extractor implementations and
helpers for different types of data source
* `options`: data model for output options for different data
formats


# APIs

* `api/aws`: authentication to AWS
* `api/metadata`: connector for Metadata API
* `api/data`: connector for Data API

# Building and releasing new versions

* Update the package version in setup.py to the new version you are releasing (for example, 2.0.0 or 2.0.0rc1).
* In the GitHub repository, navigate to Releases: 
    * From the repository home page, select Releases from the right-hand panel, or
    * Open the repository's Releases page directly by appending /releases to the repository URL.
* Select Draft a new release.
* Under Choose a tag, select Create new tag and enter the new version number (e.g. 2.0.0rc1).
* Enter a release title (e.g. v2.0.0rc1) and add any relevant release notes.
* For a release candidate (`rc`), tick "Set as a pre-release" and do not mark it as the latest release. Otherwise, ensure the release is marked as Latest release.
* Click Publish release.
* Once published,the GitHub Actions will automatically publish the package to PyPI.
* Wait for the GitHub Actions workflow to complete and verify that the new version is available on PyPI (https://pypi.org/).

## Maintenance of 0.x

Critical and security fixes for 0.x (used by pipelines that depend on Hyper,
`DatasetBuilder` or `DatasetSplitter`) are made on the `0.x` branch, created from
the 0.69 tag. Release them as 0.69.x or later 0.x versions. Review the branch when the
projects that depend on those features have moved off them.

