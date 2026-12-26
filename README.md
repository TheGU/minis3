# minis3

[![CI](https://img.shields.io/github/actions/workflow/status/thegu/minis3/ci.yml)](https://github.com/TheGU/minis3/actions)
[![PyPI](https://img.shields.io/pypi/v/minis3.svg)](https://pypi.org/project/minis3/)

A Python client for Amazon S3 general purpose buckets and S3-compatible storage.
Use `Connection` for synchronous requests and `Pool` for concurrent uploads.
The client uses Requests at runtime. Tests compare its Signature Version 4
requests with the AWS SDK's botocore signer.

## Install minis3 1.1.0

Use Python 3.11 or later.

```bash
python -m venv .venv
source .venv/bin/activate
python -m pip install minis3==1.1.0
```

If you're upgrading from 1.0.x, review the [compatibility changes](#upgrading-from-10x)
before deploying.

## Connect to AWS

Supply the region of the bucket and credentials with only the permissions you
need. This example reads existing environment variables. The library does
not automatically discover or refresh credentials.

```python
import os
from minis3 import Connection, Pool

options = dict(
    access_key=os.environ["AWS_ACCESS_KEY_ID"],
    secret_key=os.environ["AWS_SECRET_ACCESS_KEY"],
    session_token=os.getenv("AWS_SESSION_TOKEN"),
    region=os.environ["AWS_REGION"],
    default_bucket="my-bucket",
)
conn = Connection(**options)
with open("report.csv", "rb") as source:
    conn.upload("reports/report.csv", source, checksum_algorithm="SHA256")

response = conn.get("reports/report.csv")
print(response.status_code, len(response.content))
print(conn.head_object("reports/report.csv").headers)

for obj in conn.list(prefix="reports/"):
    print(obj["key"], obj["size"], obj["last_modified"])
```

- HTTPS, certificate verification and Signature Version 4 are enabled by
  default. Pass a CA bundle path as `verify` for a private certificate authority.
  The default connect and read timeouts are 5 and 60 seconds. Override them
  with `timeout=(connect_seconds, read_seconds)`.
- The region selects the AWS endpoint and signing scope. For an explicit
  `endpoint` use a hostname with optional port. Standard regional endpoints
  support region inference. The fallback signing region is `us-east-1`.
  Signed requests refuse redirects. Check the bucket region if one occurs.
- Supply the session token for temporary STS credentials. Create a new
  connection when those credentials change. Never log signed request headers.
- Pass raw keys, including any spaces or literal percent signs. Listing
  automatically follows ListObjectsV2 continuation tokens. For each object
  it returns `key`, `size`, `last_modified`, `etag` and `storage_class`.
- Upload bytes or a seekable binary file. Signing reads the payload in bounded
  chunks, then restores its position before sending. By default uploads rewind
  first. Use `rewind=False` to upload from the current position.
  `checksum_algorithm="SHA256"` also asks S3 to validate and store a checksum.
- Upload and copy omit ACLs by default. Use `public=True` only with services
  and buckets that permit the public-read ACL. Most new AWS buckets disable
  ACLs. Use bucket policies for access control.
- The client targets regional S3 requests. Multi-Region Access Points
  (SigV4a) and S3 Express directory bucket sessions are outside its scope.

## Other storage services

For a local Garage or MinIO instance, set the endpoint, region and credentials
to match the server. Use plaintext HTTP only for isolated local testing.

```python
local = Connection(
    access_key=os.environ["LOCAL_S3_ACCESS_KEY"],
    secret_key=os.environ["LOCAL_S3_SECRET_KEY"],
    endpoint="127.0.0.1:3900",
    region="us-east-1",
    path_style=True,
    tls=False,
)
```

## Bucket and object operations

```python
bucket = "my-new-unique-bucket"
conn.create_bucket(bucket)
conn.upload(
    "notes.txt",
    b"hello",
    bucket=bucket,
    content_type="text/plain",
    expires=3600,
    headers={"x-amz-meta-owner": "example"},
)
conn.copy("notes.txt", bucket, "backup.txt")
conn.update_metadata("backup.txt", {"x-amz-meta-reviewed": "yes"}, bucket=bucket)
conn.delete("notes.txt", bucket=bucket)
conn.delete("backup.txt", bucket=bucket)
conn.delete_bucket(bucket)
```

HTTP errors raise `requests.HTTPError`, including errors embedded in successful
HTTP responses to copy and multipart completion requests.

## Concurrent uploads

```python
with Pool(**options, size=4) as pool:
    futures = [pool.upload(f"item-{i}.txt", str(i).encode()) for i in range(10)]
    for response in pool.as_completed(futures):
        print(response.status_code)
```

Keep file streams open until their futures finish. `as_completed` yields the
resolved responses. Call `future.result()` when working with individual futures.

## Multipart uploads

Use a synchronous connection. For a nonempty file, each part except the last
must contain at least 5 MiB. Choose a part size that fits within 10,000 parts.

```python
upload = conn.initiate_multipart_upload("archive.zip")
try:
    with open("archive.zip", "rb") as source:
        for number, chunk in enumerate(iter(lambda: source.read(8 * 1024**2), b""), 1):
            upload.upload_part_from_file(chunk, number)
    upload.complete_upload()
except Exception:
    upload.cancel_upload()
    raise
```

## Development and testing

From the activated virtual environment, run

```bash
python -m pip install -e . -r requirements-test.txt
python -m pytest --cov=minis3
scripts/test-s3.sh
```

The first test command runs offline unit tests. The script requires Bash,
OpenSSL and Docker Compose v2. It starts a disposable single-node Garage
server on a random loopback port, generates fresh test credentials, waits for
health, runs the live tests and tears down the stack. No AWS account is needed.

To run all live tests against an existing disposable local MinIO server,
set `MINIO_ENDPOINT`, `MINIO_ACCESS_KEY` and `MINIO_SECRET_KEY` and run
`python -m pytest -m live`. This includes the legacy Signature V2 test.
Use local test credentials only. The fixtures use HTTP and create and delete
test buckets. CI also audits the resolved Python dependencies with pip-audit
and imports the built wheel in a clean virtual environment.

## Upgrading from 1.0.x

- Python 2 and Python 3.10 or older are no longer supported.
- `Pool` now defaults to HTTPS, matching `Connection`.
- A leading slash is part of the object key. Remove any leading slash that
  older versions silently stripped. Keys with standalone `.` or `..` segments
  are rejected to prevent the HTTP client from changing the path.
- Servers must support ListObjectsV2. Legacy Signature V2 is still available
  with `signature_version="s3"` on compatible servers.
- The distribution includes the operations and signature subpackages.
  Temporary credential support and the packaging fix incorporate
  [PR #1](https://github.com/TheGU/minis3/pull/1).

## License

MIT. See [license](license). Based on [tinys3](https://github.com/smore-inc/tinys3).
