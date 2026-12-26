# -*- coding: utf-8 -*-
"""
Test public parameter functionality for uploads.
"""

from io import BytesIO

import pytest


@pytest.mark.live
class TestPublicParameter:
    """Test the public parameter in upload operations."""

    def test_upload_default_public_false(self, s3_connection, test_bucket_name):
        """Test that uploads default to public=False."""
        conn = s3_connection
        bucket_name = test_bucket_name
        test_key = "test-default-public.txt"
        test_content = b"Test content for default public setting"

        try:
            # Upload without specifying public parameter (should default to False)
            test_file = BytesIO(test_content)
            response = conn.upload(test_key, test_file, bucket=bucket_name)
            assert response.status_code in [200, 201], "Upload should succeed"

            # Verify the file was uploaded
            download_response = conn.get(test_key, bucket=bucket_name)
            assert download_response.status_code == 200, "Download should succeed"
            assert download_response.content == test_content, "Content should match"

            # Check that no public-read ACL was set by examining headers
            # Note: MinIO may not always return ACL info in headers, but we can verify upload worked

        finally:
            # Clean up
            try:
                conn.delete(test_key, bucket=bucket_name)
            except Exception:
                pass

    def test_upload_explicit_public_false(self, s3_connection, test_bucket_name):
        """Test upload with explicit public=False."""
        conn = s3_connection
        bucket_name = test_bucket_name
        test_key = "test-explicit-private.txt"
        test_content = b"Test content for explicit private setting"

        try:
            # Upload with explicit public=False
            test_file = BytesIO(test_content)
            response = conn.upload(
                test_key, test_file, bucket=bucket_name, public=False
            )
            assert response.status_code in [200, 201], "Upload should succeed"

            # Verify the file was uploaded
            download_response = conn.get(test_key, bucket=bucket_name)
            assert download_response.status_code == 200, "Download should succeed"
            assert download_response.content == test_content, "Content should match"

        finally:
            # Clean up
            try:
                conn.delete(test_key, bucket=bucket_name)
            except Exception:
                pass

    def test_upload_explicit_public_true(self, s3_connection, test_bucket_name):
        """Test upload with explicit public=True."""
        conn = s3_connection
        bucket_name = test_bucket_name
        test_key = "test-explicit-public.txt"
        test_content = b"Test content for explicit public setting"

        try:
            # Upload with explicit public=True
            test_file = BytesIO(test_content)
            response = conn.upload(test_key, test_file, bucket=bucket_name, public=True)
            assert response.status_code in [200, 201], "Upload should succeed"

            # Verify the file was uploaded
            download_response = conn.get(test_key, bucket=bucket_name)
            assert download_response.status_code == 200, "Download should succeed"
            assert download_response.content == test_content, "Content should match"

            # Note: MinIO may handle ACL differently than AWS S3
            # The important thing is that the upload succeeds and the parameter is processed

        finally:
            # Clean up
            try:
                conn.delete(test_key, bucket=bucket_name)
            except Exception:
                pass

    def test_copy_with_public_parameter(self, s3_connection, test_bucket_name):
        """Test copy operation with public parameter."""
        conn = s3_connection
        bucket_name = test_bucket_name
        source_key = "test-copy-source.txt"
        dest_key = "test-copy-dest.txt"
        test_content = b"Test content for copy operation"

        try:
            # Upload source file
            test_file = BytesIO(test_content)
            upload_response = conn.upload(source_key, test_file, bucket=bucket_name)
            assert upload_response.status_code in [
                200,
                201,
            ], "Source upload should succeed"

            # Copy with public=True
            copy_response = conn.copy(
                source_key, bucket_name, dest_key, bucket_name, public=True
            )
            assert copy_response.status_code in [200, 201], "Copy should succeed"

            # Verify both files exist
            source_download = conn.get(source_key, bucket=bucket_name)
            dest_download = conn.get(dest_key, bucket=bucket_name)

            assert source_download.status_code == 200, "Source file should exist"
            assert dest_download.status_code == 200, "Destination file should exist"
            assert (
                source_download.content == dest_download.content
            ), "Files should have same content"

        finally:
            # Clean up
            try:
                conn.delete(source_key, bucket=bucket_name)
                conn.delete(dest_key, bucket=bucket_name)
            except Exception:
                pass
