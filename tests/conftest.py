"""Integration fixtures for a disposable, local S3-compatible server."""

import os
import uuid

import pytest

from minis3 import Connection


@pytest.fixture(scope="session")
def s3_config():
    if "MINIS3_TEST_ENDPOINT" in os.environ:
        return dict(
            endpoint=os.environ["MINIS3_TEST_ENDPOINT"],
            access_key=os.environ["MINIS3_TEST_ACCESS_KEY"],
            secret_key=os.environ["MINIS3_TEST_SECRET_KEY"],
            region=os.environ.get("MINIS3_TEST_REGION", "us-east-1"),
            tls=False,
            path_style=True,
        )
    # Compatibility with the original local MinIO workflow.
    return dict(
        endpoint=os.getenv("MINIO_ENDPOINT", "localhost:9000"),
        access_key=os.getenv("MINIO_ACCESS_KEY", "minioadmin"),
        secret_key=os.getenv("MINIO_SECRET_KEY", "minioadmin"),
        tls=False,
        path_style=True,
    )


@pytest.fixture(scope="session")
def s3_connection(s3_config):
    return Connection(**s3_config)


@pytest.fixture
def test_bucket_name(s3_connection):
    name = f"test-minis3-{uuid.uuid4().hex}"
    s3_connection.create_bucket(name)
    try:
        yield name
    finally:
        for obj in s3_connection.list(bucket=name):
            s3_connection.delete(obj["key"], bucket=name)
        s3_connection.delete_bucket(name)
