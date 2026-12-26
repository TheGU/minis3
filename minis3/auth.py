"""
minis3.auth
~~~~~~~~~~~

Authentication module for S3-compatible services.
Provides AWS Signature Version 2 and Version 4 support.
"""

from urllib.parse import urlsplit

from requests.auth import AuthBase
from requests.exceptions import InvalidHeader
from requests.utils import check_header_validity

from .datetime_utils import get_utc_datetime
from .signatures import SignatureV2, SignatureV4


class S3Auth(AuthBase):
    """
    S3 Custom Authenticator class for requests.

    This authenticator will sign your requests using either AWS Signature Version 2
    or Version 4, making it compatible with AWS S3 and S3-compatible services.

    Supports:
        - AWS Signature Version 4 (default, recommended)
        - AWS Signature Version 2 (legacy compatibility)
        - Custom S3-compatible endpoints (MinIO, DigitalOcean Spaces, etc.)

    Args:
        access_key (str): Your S3 access key
        secret_key (str): Your S3 secret key
        signature_version (str): 's3v4' for Signature Version 4 (default) or 's3' for Version 2
        endpoint (str): S3 endpoint hostname (default: 's3.amazonaws.com')

    Examples:
        Basic AWS S3 usage:
        >>> auth = S3Auth('AKIAIOSFODNN7EXAMPLE', 'wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY')
        >>> response = requests.get('https://bucket.s3.amazonaws.com/key', auth=auth, allow_redirects=False)

        MinIO usage:
        >>> auth = S3Auth('minioadmin', 'minioadmin', endpoint='localhost:9000')
        >>> response = requests.get('http://bucket.localhost:9000/key', auth=auth, allow_redirects=False)

        Legacy Signature Version 2:
        >>> auth = S3Auth('access', 'secret', signature_version='s3')
    """

    def __init__(
        self,
        access_key,
        secret_key,
        signature_version="s3v4",
        endpoint="s3.amazonaws.com",
        session_token=None,
        region=None,
    ):
        """
        Initialize the S3 authenticator.

        Args:
            access_key (str): Your S3 access key
            secret_key (str): Your S3 secret key
            signature_version (str): 's3v4' for Version 4 (default) or 's3' for Version 2
            endpoint (str): S3 endpoint hostname
            session_token (str, optional): AWS session token for temporary
                credentials (STS). When provided, the ``x-amz-security-token``
                header will be included in every request and signed as part of
                the canonical headers.

        Raises:
            ValueError: If an unsupported signature version is specified
        """
        self.access_key = access_key
        self.secret_key = secret_key
        self.signature_version = signature_version
        if not endpoint or any(c.isspace() or c in "/?#@\\" for c in endpoint):
            raise ValueError("Use an S3 endpoint hostname with an optional port")
        self.endpoint = endpoint
        # Auth hooks add these values after Requests validates caller headers.
        try:
            check_header_validity(("Authorization", access_key))
            if session_token is not None:
                check_header_validity(("x-amz-security-token", session_token))
        except InvalidHeader:
            raise ValueError("Invalid S3 credential header") from None
        self.session_token = session_token

        # Initialize the appropriate signature implementation
        if signature_version == "s3v4":
            self._signer = SignatureV4(access_key, secret_key, endpoint, region)
        elif signature_version == "s3":
            self._signer = SignatureV2(access_key, secret_key, endpoint)
        else:
            raise ValueError(
                "Unsupported signature version: {0}. Use 's3v4' or 's3'.".format(
                    signature_version
                )
            )

    def __call__(self, request):
        """
        Sign the request using the configured signature method.

        This method is called automatically by the requests library when
        the auth object is passed to a request.

        Args:
            request: The PreparedRequest object to sign

        Returns:
            The signed PreparedRequest object
        """
        # Ensure we have the required headers for signing
        self._prepare_request_headers(request)

        # Use the appropriate signer
        return self._signer.sign_request(request)

    def _prepare_request_headers(self, request):
        """
        Prepare request headers for signing.

        Ensures required headers are present and properly formatted.

        Args:
            request: The request object to prepare
        """
        # Ensure we have a date header
        if (
            self.signature_version == "s3"
            and "Date" not in request.headers
            and "x-amz-date" not in request.headers
        ):
            request.headers["Date"] = get_utc_datetime().strftime(
                "%a, %d %b %Y %H:%M:%S GMT"
            )

        # Fix content length for empty body requests
        if request.method in ["PUT", "POST"] and not hasattr(request, "body"):
            request.headers["Content-Length"] = "0"

        # Ensure host header is set correctly
        if "Host" not in request.headers:
            parsed = urlsplit(request.url)
            request.headers["Host"] = parsed.netloc

        # Add x-amz-security-token for temporary credentials (STS)
        if self.session_token is not None:
            request.headers["x-amz-security-token"] = self.session_token

    @property
    def region(self):
        """
        Get the AWS region for this authenticator.

        Returns:
            str: AWS region name
        """
        if hasattr(self._signer, "region"):
            return self._signer.region
        return "us-east-1"  # Default for Signature V2

    def __repr__(self):
        """String representation of the authenticator."""
        parts = [
            "S3Auth",
            "signature_version={0}".format(self.signature_version),
            "endpoint={0}".format(self.endpoint),
        ]
        if self.session_token is not None:
            parts.append("session_token=***")
        return "<{0}>".format(" ".join(parts))
