"""AWS Signature Version 4 for regional S3 requests."""

import base64
import hashlib
import hmac
import re
from datetime import UTC
from email.utils import parsedate_to_datetime
from urllib.parse import quote, unquote_to_bytes, urlsplit

from ..datetime_utils import get_utc_datetime
from .base import BaseSignature

# Match the AWS SDK's exclusions for headers that intermediaries can change.
_UNSIGNABLE = {
    "authorization",
    "baggage",
    "connection",
    "expect",
    "keep-alive",
    "proxy-authenticate",
    "proxy-authorization",
    "te",
    "traceparent",
    "tracestate",
    "trailer",
    "transfer-encoding",
    "upgrade",
    "user-agent",
    "x-amzn-trace-id",
}


class SignatureV4(BaseSignature):
    service = "s3"

    def __init__(
        self, access_key, secret_key, endpoint="s3.amazonaws.com", region=None
    ):
        super().__init__(access_key, secret_key, endpoint)
        self.region = region or self._extract_region_from_endpoint(endpoint)

    @staticmethod
    def _extract_region_from_endpoint(endpoint):
        host = urlsplit("//" + endpoint).hostname or ""
        match = re.search(
            r"(?:^|\.)s3(?:-fips)?[.-](?:dualstack\.)?([a-z0-9-]+-\d+)"
            r"\.amazonaws\.com(?:\.cn)?$",
            host,
        )
        return match.group(1) if match else "us-east-1"

    def sign_request(self, request):
        headers = request.headers
        headers.setdefault("Host", urlsplit(request.url).netloc)
        timestamp = self._get_timestamp_from_request(request)
        headers["x-amz-date"] = timestamp
        headers.pop("Date", None)
        headers["x-amz-content-sha256"] = self._get_payload_hash(request)
        if headers.get("x-amz-sdk-checksum-algorithm") == "SHA256":
            checksum = base64.b64encode(bytes.fromhex(headers["x-amz-content-sha256"]))
            headers.setdefault("x-amz-checksum-sha256", checksum.decode("ascii"))
        date = timestamp[:8]
        scope = f"{date}/{self.region}/{self.service}/aws4_request"
        canonical = self._create_canonical_request(request)
        string_to_sign = "\n".join(
            [
                "AWS4-HMAC-SHA256",
                timestamp,
                scope,
                hashlib.sha256(canonical.encode()).hexdigest(),
            ]
        )
        signature = self._calculate_signature(string_to_sign, date)
        headers["Authorization"] = (
            f"AWS4-HMAC-SHA256 Credential={self.access_key}/{scope}, "
            f"SignedHeaders={self._get_signed_headers(headers)}, Signature={signature}"
        )
        return request

    @staticmethod
    def _get_timestamp_from_request(request):
        if "x-amz-date" in request.headers:
            return request.headers["x-amz-date"]
        if "Date" in request.headers:
            return (
                parsedate_to_datetime(request.headers["Date"])
                .astimezone(UTC)
                .strftime("%Y%m%dT%H%M%SZ")
            )
        return get_utc_datetime().strftime("%Y%m%dT%H%M%SZ")

    def _create_canonical_request(self, request):
        # S3 signs the encoded path as sent, including repeated slashes.
        url = urlsplit(request.url)
        return "\n".join(
            [
                request.method.upper(),
                url.path or "/",
                self._get_canonical_query_string(url.query),
                self._get_canonical_headers(request.headers),
                self._get_signed_headers(request.headers),
                request.headers["x-amz-content-sha256"],
            ]
        )

    @staticmethod
    def _get_canonical_query_string(query_string):
        def encode(value):
            return quote(unquote_to_bytes(value), safe="")

        pairs = []
        for param in query_string.split("&"):
            if param:
                key, _, value = param.partition("=")
                pairs.append((encode(key), encode(value)))
        return "&".join(f"{k}={v}" for k, v in sorted(pairs))

    @staticmethod
    def _signed_items(headers):
        return sorted(
            (name.lower(), " ".join(str(value).split()))
            for name, value in headers.items()
            if name.lower() not in _UNSIGNABLE
        )

    def _get_canonical_headers(self, headers):
        return "".join(f"{k}:{v}\n" for k, v in self._signed_items(headers))

    def _get_signed_headers(self, headers):
        return ";".join(k for k, _ in self._signed_items(headers))

    @staticmethod
    def _get_payload_hash(request):
        """Hash the exact remaining bytes, restoring the stream before sending."""
        body = getattr(request, "body", None)
        if body is None:
            body = b""
        if isinstance(body, str):
            body = body.encode()
        if isinstance(body, (bytes, bytearray, memoryview)):
            return hashlib.sha256(body).hexdigest()

        digest = hashlib.sha256()
        size = 0
        try:
            position = body.tell()
            body.seek(position)
        except (AttributeError, OSError) as exc:
            raise ValueError(
                "S3 uploads require bytes or a seekable binary stream"
            ) from exc
        try:
            while chunk := body.read(1024 * 1024):
                if isinstance(chunk, str):
                    raise TypeError("Open upload streams in binary mode")
                digest.update(chunk)
                size += len(chunk)
        finally:
            body.seek(position)
        # Requests selects chunked transfer even for a zero-length stream.
        # S3 needs a fixed length unless using the AWS streaming format.
        request.headers.pop("Transfer-Encoding", None)
        request.headers["Content-Length"] = str(size)
        return digest.hexdigest()

    def _calculate_signature(self, string_to_sign, date_stamp):
        key = ("AWS4" + self.secret_key).encode()
        for component in (date_stamp, self.region, self.service, "aws4_request"):
            key = hmac.digest(key, component.encode(), "sha256")
        return hmac.new(key, string_to_sign.encode(), hashlib.sha256).hexdigest()
