# aws.py
from os import getenv

import boto3
from requests_aws4auth import AWS4Auth

ROLE_ARN = getenv('ROLE_ARN', None)
EXTERNAL_ID = getenv('EXTERNAL_ID', None)


def get_session() -> boto3.Session:
    if not ROLE_ARN and not EXTERNAL_ID:
        return boto3.Session()

    sts = boto3.client("sts")

    response = sts.assume_role(
        RoleArn=ROLE_ARN,
        RoleSessionName="mario-session",
        ExternalId=EXTERNAL_ID,
    )

    creds = response["Credentials"]

    return boto3.Session(
        aws_access_key_id=creds["AccessKeyId"],
        aws_secret_access_key=creds["SecretAccessKey"],
        aws_session_token=creds["SessionToken"],
    )


def get_auth():
    credentials = (
        get_session()
        .get_credentials()
        .get_frozen_credentials()
    )

    return AWS4Auth(
        credentials.access_key,
        credentials.secret_key,
        "eu-west-2",
        "execute-api",
        session_token=credentials.token
    )
