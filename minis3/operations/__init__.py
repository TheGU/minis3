"""S3 request transport and URL construction."""

import re
from urllib.parse import quote, urlencode

import requests
from defusedxml import ElementTree


def check_embedded_error(response):
    """S3 can return HTTP 200 with an Error document for copy or completion."""
    if response.content:
        root = ElementTree.fromstring(response.content.lstrip(), forbid_dtd=True)
        if root.tag.split("}")[-1] == "Error":
            code = root.findtext("{*}Code") or "S3 error"
            message = root.findtext("{*}Message") or "Operation failed"
            raise requests.HTTPError(f"{code}: {message}", response=response)
    return response


def validate_bucket(bucket):
    if isinstance(bucket, bytes):
        bucket = bucket.decode("utf-8")
    if not re.fullmatch(r"[a-zA-Z0-9_-]+(?:\.[a-zA-Z0-9_-]+)*", bucket):
        raise ValueError("Invalid S3 bucket name")
    return bucket


def encode_key(key):
    """Escape literal keys once. Requests would otherwise normalize dot segments."""
    if isinstance(key, bytes):
        key = key.decode("utf-8")
    if any(segment in {".", ".."} for segment in key.split("/")):
        raise ValueError("Relative path segments are not supported in S3 keys")
    return quote(key, safe="/")


class S3Request:
    def __init__(self, conn, params=None):
        self.auth = conn.auth
        self.tls = conn.tls
        self.endpoint = conn.endpoint
        self.path_style = getattr(conn, "path_style", False)
        self.verify = conn.verify
        self.timeout = getattr(conn, "timeout", (5, 60))
        self.params = params or {}

    def bucket_url(self, key, bucket):
        """Build a path-style or virtual-hosted S3 URL from a raw object key."""
        bucket = validate_bucket(bucket)
        protocol = "https" if self.tls else "http"
        if self.path_style:
            base = f"{protocol}://{self.endpoint}/{bucket}/"
        else:
            base = f"{protocol}://{bucket}.{self.endpoint}/"
        return base + encode_key(key) + self._build_query_string()

    def _build_query_string(self):
        parts = []
        for name, value in sorted(self.params.items()):
            part = quote(name, safe="")
            if value is not None:
                part += "=" + quote(str(value), safe="")
            parts.append(part)
        return "?" + "&".join(parts) if parts else ""

    def adapter(self):
        return requests

    def run(self):
        raise NotImplementedError("Subclasses must implement the run() method")

    def _make_request(self, method, url, **kwargs):
        # SigV4 uses %20, whereas Requests' default form encoding uses '+'.
        params = kwargs.pop("params", None)
        if params:
            query = urlencode(
                [(k, v) for k, v in params.items() if v is not None],
                quote_via=quote,
            )
            url += ("&" if "?" in url else "?") + query

        # A redirect needs a new signature. Never forward credentials or a body.
        response = getattr(self.adapter(), method.lower())(
            url,
            auth=self.auth,
            verify=self.verify,
            timeout=self.timeout,
            allow_redirects=False,
            **kwargs,
        )
        if 300 <= response.status_code < 400 and response.status_code != 304:
            raise requests.HTTPError(
                "S3 redirect refused. Check the endpoint and region.", response=response
            )
        response.raise_for_status()
        return response
