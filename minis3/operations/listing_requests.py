"""
minis3.operations.listing_requests
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

S3 listing operations (list objects, list multipart uploads, etc.)
"""

import datetime
from urllib.parse import unquote_plus

from defusedxml import ElementTree as ET

from . import S3Request

# XML namespace helper
XML_PARSE_STRING = "{{http://s3.amazonaws.com/doc/2006-03-01/}}{0}"


class ListRequest(S3Request):
    """
    List objects in an S3 bucket.

    Provides an iterator interface for efficiently listing objects,
    handling pagination automatically.

    Args:
        conn: S3 connection object
        prefix (str): Only list objects with this prefix
        bucket (str): S3 bucket name
    """

    def __init__(self, conn, prefix, bucket):
        super(ListRequest, self).__init__(conn)

        self.prefix = prefix
        self.bucket = bucket

    def run(self):
        return iter(self)

    def __iter__(self):
        """ListObjectsV2 returns opaque continuation tokens, not key markers."""
        params = {"list-type": 2, "prefix": self.prefix, "encoding-type": "url"}
        url = self.bucket_url("", self.bucket)
        k = XML_PARSE_STRING.format
        while True:
            response = self._make_request("GET", url, params=params)
            root = ET.fromstring(response.content, forbid_dtd=True)
            encoded = root.findtext(k("EncodingType")) == "url"
            for tag in root.findall(k("Contents")):
                obj = self._extract_object_info(tag, k)
                if obj:
                    if encoded:
                        obj["key"] = unquote_plus(obj["key"])
                    yield obj
            if root.findtext(k("IsTruncated")) != "true":
                return
            token = root.findtext(k("NextContinuationToken"))
            if not token or token == params.get("continuation-token"):
                raise ValueError("Missing or repeated S3 continuation token")
            params["continuation-token"] = token

    def _extract_object_info(self, tag, k):
        """
        Extract object information from XML element.

        Args:
            tag: XML element containing object data
            k: XML namespace formatter function

        Returns:
            dict: Object metadata or None if parsing fails
        """
        try:
            key_elem = tag.find(k("Key"))
            size_elem = tag.find(k("Size"))
            modified_elem = tag.find(k("LastModified"))
            etag_elem = tag.find(k("ETag"))
            storage_elem = tag.find(k("StorageClass"))
            # Ensure all required elements are present
            if not all(
                [
                    key_elem is not None,
                    size_elem is not None,
                    modified_elem is not None,
                    etag_elem is not None,
                ]
            ):
                return None

            return {
                "key": key_elem.text,
                "size": int(size_elem.text),
                "last_modified": datetime.datetime.fromisoformat(
                    modified_elem.text.removesuffix("Z")
                ),
                "etag": etag_elem.text[1:-1],  # Remove quotes
                "storage_class": (
                    storage_elem.text if storage_elem is not None else "STANDARD"
                ),
            }
        except (ValueError, AttributeError, TypeError):
            # Log the error in a real implementation
            return None


class ListMultipartUploadRequest(S3Request):
    """
    List active multipart uploads in a bucket.

    Args:
        conn: S3 connection object
        prefix (str): Only list uploads with this prefix
        bucket (str): S3 bucket name
        max_uploads (int): Maximum number of uploads to return per request
        encoding (str): Encoding type for the response
        key_marker (str): Start listing after this key
        upload_id_marker (str): Start listing after this upload ID
    """

    def __init__(
        self, conn, prefix, bucket, max_uploads, encoding, key_marker, upload_id_marker
    ):
        params = {"uploads": None}
        super(ListMultipartUploadRequest, self).__init__(conn, params)

        self.conn = conn
        self.prefix = prefix
        self.bucket = bucket
        self.max_uploads = max_uploads
        self.encoding = encoding
        self.key_marker = key_marker
        self.upload_id_marker = upload_id_marker

    def run(self):
        """
        Execute the list multipart uploads request.

        Returns:
            iterator: Iterator over MultipartUpload objects
        """
        return iter(self)

    def __iter__(self):
        """
        Iterate over active multipart uploads.

        Yields:
            MultipartUpload: Upload objects with key and uploadId attributes
        """
        more = True
        url = self.bucket_url("", self.bucket)
        k = XML_PARSE_STRING.format

        while more:
            # Make the request
            response = self._make_request(
                "GET",
                url,
                params={
                    "encoding-type": self.encoding,
                    "max-uploads": self.max_uploads,
                    "key-marker": self.key_marker,
                    "prefix": self.prefix,
                    "upload-id-marker": self.upload_id_marker,
                },
            )

            # Parse XML response
            root = ET.fromstring(response.content, forbid_dtd=True)

            # Extract upload information
            for tag in root.findall(k("Upload")):
                upload = self._extract_upload_info(tag, k)
                if upload:
                    yield upload

            # Check pagination
            truncated_element = root.find(k("IsTruncated"))
            more = truncated_element is not None and truncated_element.text == "true"

            if more:
                # Update markers for next page
                next_key = root.find(k("NextKeyMarker"))
                next_upload_id = root.find(k("NextUploadIdMarker"))

                key = next_key.text if next_key is not None else None
                upload_id = next_upload_id.text if next_upload_id is not None else ""
                if self.encoding == "url" and key:
                    key = unquote_plus(key)
                if not key or (key, upload_id) == (
                    self.key_marker,
                    self.upload_id_marker,
                ):
                    raise ValueError("Missing or repeated multipart upload marker")
                self.key_marker, self.upload_id_marker = key, upload_id

    def _extract_upload_info(self, tag, k):
        """
        Extract multipart upload information from XML element.

        Args:
            tag: XML element containing upload data
            k: XML namespace formatter function

        Returns:
            MultipartUpload: Upload object or None if parsing fails
        """
        try:
            key_elem = tag.find(k("Key"))
            upload_id_elem = tag.find(k("UploadId"))

            if not all([key_elem is not None, upload_id_elem is not None]):
                return None

            # Import here to avoid circular imports
            from ..multipart_upload import MultipartUpload

            key = (
                unquote_plus(key_elem.text) if self.encoding == "url" else key_elem.text
            )
            upload = MultipartUpload(self.conn, self.bucket, key)
            upload.uploadId = upload_id_elem.text
            return upload

        except (AttributeError, TypeError):
            return None


class ListPartsRequest(S3Request):
    """
    List parts of a multipart upload.

    Args:
        conn: S3 connection object
        key (str): Object key
        bucket (str): S3 bucket name
        upload_id (str): Multipart upload ID
        max_parts (int): Maximum parts to return per request
        encoding (str): Encoding type for response
        part_number_marker (str): Start listing after this part number
    """

    def __init__(
        self, conn, key, bucket, upload_id, max_parts, encoding, part_number_marker
    ):
        params = {"uploadId": upload_id}
        super(ListPartsRequest, self).__init__(conn, params)

        self.key = key
        self.bucket = bucket
        self.upload_id = upload_id
        self.max_parts = max_parts
        self.encoding = encoding
        self.part_number_marker = part_number_marker

    def run(self):
        """
        Execute the list parts request.

        Returns:
            iterator: Iterator over part information dictionaries
        """
        return iter(self)

    def __iter__(self):
        """
        Iterate over parts of the multipart upload.

        Yields:
            dict: Part metadata with keys: 'part_number', 'last_modified',
                  'etag', 'size'
        """
        more = True
        url = self.bucket_url(self.key, self.bucket)
        k = XML_PARSE_STRING.format

        while more:
            # Make the request
            response = self._make_request(
                "GET",
                url,
                params={
                    "encoding-type": self.encoding,
                    "max-parts": self.max_parts,
                    "part-number-marker": self.part_number_marker,
                },
            )

            # Parse XML response
            root = ET.fromstring(response.content, forbid_dtd=True)

            # Extract part information
            for tag in root.findall(k("Part")):
                part_info = self._extract_part_info(tag, k)
                if part_info:
                    yield part_info

            # Check pagination
            truncated_element = root.find(k("IsTruncated"))
            more = truncated_element is not None and truncated_element.text == "true"

            if more:
                # Update marker for next page
                next_marker = root.find(k("NextPartNumberMarker"))
                if (
                    next_marker is None
                    or not next_marker.text
                    or next_marker.text == str(self.part_number_marker)
                ):
                    raise ValueError("Missing or repeated multipart part marker")
                self.part_number_marker = next_marker.text

    def _extract_part_info(self, tag, k):
        """
        Extract part information from XML element.

        Args:
            tag: XML element containing part data
            k: XML namespace formatter function

        Returns:
            dict: Part metadata or None if parsing fails
        """
        try:
            part_num_elem = tag.find(k("PartNumber"))
            modified_elem = tag.find(k("LastModified"))
            etag_elem = tag.find(k("ETag"))
            size_elem = tag.find(k("Size"))

            if not all(
                [
                    part_num_elem is not None,
                    modified_elem is not None,
                    etag_elem is not None,
                    size_elem is not None,
                ]
            ):
                return None

            return {
                "part_number": int(part_num_elem.text),
                "last_modified": modified_elem.text,
                "etag": etag_elem.text,
                "size": int(size_elem.text),
            }

        except (ValueError, AttributeError, TypeError):
            return None
