from setuptools import find_packages, setup

setup(
    name='mario-pipeline-tools',
    version='2.0.0rc1',
    packages=find_packages(include=['mario', 'mario.*']),
    url='https://github.com/JiscDACT/mario',
    license='all rights reserved',
    author='scottbw',
    author_email='scott.wilson@jisc.ac.uk',  # pii: allow
    description='Base classes and helpers for common data pipeline tasks',
    long_description='A set of base classes and helpers for common data pipeline tasks, '
                     'whether using in local control scripts or in Airflow tasks.',
    package_data={
        # If any package contains *.ini files, include them
        '': ['*.ini']
    },
    include_package_data=True,
    install_requires=[
        'pandas',
        'pypika',
        'sqlalchemy',
        'openpyxl',
        'pyarrow',
        'requests',
        'requests-aws4auth',
        'boto3'
    ],
    extras_require={
        'Airflow': ['apache-airflow-providers-common-sql'],
        'Athena': ['pyathena', 'awswrangler', 'boto3', 'requests-aws4auth', 'requests']
    }
)
