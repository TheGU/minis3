"""Wire-level regression checks for AWS S3 and compatible endpoints."""

import base64
import hashlib
from datetime import datetime
from io import BytesIO
from unittest.mock import patch

import pytest
import requests
from botocore.auth import S3SigV4Auth
from botocore.awsrequest import AWSRequest
from botocore.credentials import Credentials
from defusedxml.common import DTDForbidden
from requests_mock import ANY

from minis3 import Connection, Pool
from minis3.auth import S3Auth
from minis3.operations import S3Request
from minis3.operations.multipart_requests import CompleteUploadRequest


@pytest.mark.parametrize("method", ["GET", "PUT"])
def test_signature_matches_aws_sdk(method):
    now = datetime(2025, 1, 2, 3, 4, 5)
    auth = S3Auth("example", "secret", session_token="token+/=", region="eu-west-1")
    url = (
        "https://bucket.s3.eu-west-1.amazonaws.com/a//b%20c%3F?z=1&key=b&key=a&uploads"
    )
    payload = b"abc" if method == "PUT" else None
    headers = {
        "x-amz-meta-note": "ab  cd",
        "User-Agent": "client",
        "x-amz-date": "20250102T030405Z",
    }
    actual = requests.Request(method, url, data=payload, headers=headers).prepare()
    reference = AWSRequest(
        method=method, url=url, headers=dict(actual.headers), data=payload
    )
    credentials = Credentials("example", "secret", "token+/=")
    with patch("botocore.auth.get_current_datetime", return_value=now):
        S3SigV4Auth(credentials, "s3", "eu-west-1").add_auth(reference)
    auth(actual)
    for name in ["Authorization", "x-amz-content-sha256", "x-amz-security-token"]:
        assert actual.headers[name] == reference.headers[name]


def test_pool_signed_upload(requests_mock):
    url = "https://bucket.s3.ap-southeast-1.amazonaws.com/a%20b%2Bc%23%3F%2520"
    requests_mock.put(url)
    fp = BytesIO(b"ignore-body")
    fp.seek(7)
    with Pool(
        "example", "secret", session_token="temporary", region="ap-southeast-1"
    ) as pool:
        pool.upload(
            "a b+c#?%20", fp, bucket="bucket", rewind=False, checksum_algorithm="SHA256"
        ).result()
        assert "temporary" not in repr(pool.auth)
        assert "secret" not in repr(pool.auth)
    req = requests_mock.last_request
    assert req.url == url
    assert req.headers["x-amz-security-token"] == "temporary"
    assert "x-amz-security-token" in req.headers["Authorization"]
    assert req.headers["Content-Length"] == "4"
    assert req.headers["x-amz-content-sha256"] == hashlib.sha256(b"body").hexdigest()
    assert (
        req.headers["x-amz-checksum-sha256"]
        == base64.b64encode(hashlib.sha256(b"body").digest()).decode()
    )
    assert fp.tell() == 7


@pytest.mark.parametrize(
    "host, region",
    [
        ("s3.eu-central-1.amazonaws.com", "eu-central-1"),
        ("s3.dualstack.us-west-2.amazonaws.com", "us-west-2"),
        ("s3.cn-north-1.amazonaws.com.cn", "cn-north-1"),
        ("s3-fips.us-gov-west-1.amazonaws.com", "us-gov-west-1"),
    ],
)
def test_regional_create_bucket(host, region, requests_mock):
    requests_mock.put(f"https://bucket.{host}/")
    conn = Connection("key", "secret", endpoint=host)
    conn.create_bucket("bucket")
    req = requests_mock.last_request
    assert f"/{region}/s3/aws4_request" in req.headers["Authorization"]
    assert f"<LocationConstraint>{region}</LocationConstraint>" in req.text
    assert "x-amz-security-token" not in req.headers


def test_redirect_is_not_followed(requests_mock):
    requests_mock.get(
        "https://bucket.s3.amazonaws.com/key",
        status_code=307,
        headers={"Location": "https://elsewhere.invalid/"},
    )
    with pytest.raises(requests.HTTPError, match="redirect"):
        Connection("example", "secret", session_token="temporary").get(
            "key", bucket="bucket"
        )
    assert requests_mock.call_count == 1


def test_url_boundaries():
    req = S3Request(Connection("a", "b"), params={"uploadId": "a+/= &#"})
    assert (
        req.bucket_url("/prefix//file", "bucket")
        == "https://bucket.s3.amazonaws.com//prefix//file?uploadId=a%2B%2F%3D%20%26%23"
    )
    for bucket in ("example.com/", "bad?query", "user@host", "..", "a#b", "bad:80"):
        with pytest.raises(ValueError):
            req.bucket_url("key", bucket)
    with pytest.raises(ValueError):
        req.bucket_url("key/../other", "bucket")


def test_xml_dtd_rejected(requests_mock):
    requests_mock.get(ANY, text='<!DOCTYPE x [<!ENTITY y "text">]><x>&y;</x>')
    with pytest.raises(DTDForbidden):
        list(Connection("a", "b").list(bucket="bucket"))


def test_missing_continuation_token(requests_mock):
    requests_mock.get(
        ANY,
        text='<ListBucketResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/"><IsTruncated>true</IsTruncated></ListBucketResult>',
    )
    with pytest.raises(ValueError, match="continuation token"):
        list(Connection("a", "b").list(bucket="bucket"))
    assert requests_mock.call_count == 1


def test_embedded_s3_errors_and_escaping(requests_mock):
    body = "<Error><Code>InternalError</Code><Message>Retry</Message></Error>"
    requests_mock.put(ANY, text=body)
    requests_mock.post(ANY, text=body)
    conn = Connection("key", "secret")
    with pytest.raises(requests.HTTPError, match="InternalError"):
        conn.copy("a+b?c", "bucket", "target")
    assert (
        requests_mock.last_request.headers["x-amz-copy-source"] == "/bucket/a%2Bb%3Fc"
    )
    complete = CompleteUploadRequest(
        conn, "key", "bucket", "id", [{"part_number": 1, "etag": "<&>"}]
    )
    with pytest.raises(requests.HTTPError, match="InternalError"):
        complete.run()
    assert "&lt;&amp;&gt;" in requests_mock.last_request.text


def test_credentials_and_endpoint_validation():
    with pytest.raises(ValueError) as exc:
        Connection("key", "secret", session_token="PRIVATE\r\ninvalid")
    assert "PRIVATE" not in str(exc.value)
    for endpoint in ("https://s3.amazonaws.com", "name@host", "host/path"):
        with pytest.raises(ValueError):
            Connection("key", "secret", endpoint=endpoint)


def test_legacy_token_is_signed():
    req = requests.Request(
        "GET",
        "https://bucket.s3.amazonaws.com/key",
        headers={"Date": "Wed, 28 Mar 2007 01:29:59 +0000"},
    ).prepare()
    auth = S3Auth("key", "secret", signature_version="s3", session_token="temporary")
    auth(req)
    assert "x-amz-security-token:temporary" in auth._signer.string_to_sign(req)
    assert "temporary" not in repr(auth)


def test_head_object_headers_and_timeout(requests_mock):
    requests_mock.head(ANY)
    conn = Connection("key", "secret", timeout=(1, 3))
    conn.head_object("key", bucket="bucket", headers={"If-Match": '"etag"'})
    assert requests_mock.last_request.headers["If-Match"] == '"etag"'
    assert requests_mock.last_request.timeout == (1, 3)
