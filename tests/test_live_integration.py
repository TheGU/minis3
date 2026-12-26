# -*- coding: utf-8 -*-

import uuid
from io import BytesIO

import pytest
from requests import HTTPError

from minis3 import Connection


@pytest.mark.live
class TestLiveIntegration:
    """Live integration tests that require a local S3 service."""

    @pytest.fixture
    def test_file_content(self):
        """Generate test file content."""
        return b"Hello, minis3! This is test content for S3-compatible storage."

    def test_full_lifecycle(self, s3_connection, test_bucket_name, test_file_content):
        """Test the full lifecycle: create bucket, upload, download, list, delete."""
        conn = s3_connection
        bucket_name = test_bucket_name
        test_key = "test-file.txt"

        try:
            # Step 1: Create a temporary file-like object from test content
            test_file = BytesIO(test_file_content)

            # Step 2: Upload the file
            response = conn.upload(test_key, test_file, bucket=bucket_name)
            assert response.status_code in [200, 201], "Upload should succeed"

            # Step 3: Download the file and verify content
            download_response = conn.get(test_key, bucket=bucket_name)
            assert download_response.status_code == 200, "Download should succeed"
            assert (
                download_response.content == test_file_content
            ), "Downloaded content should match uploaded content"

            # Step 4: List objects in the bucket and verify our file is there
            objects = list(conn.list("", bucket=bucket_name))
            assert len(objects) >= 1, "Should have at least one object in bucket"
            assert any(
                obj["key"] == test_key for obj in objects
            ), "Our test file should be in the list"

            # Step 5: Delete the file
            delete_response = conn.delete(test_key, bucket=bucket_name)
            assert delete_response.status_code in [200, 204], "Delete should succeed"

            # Step 6: Verify the file is gone
            objects_after_delete = list(conn.list("", bucket=bucket_name))
            assert not any(
                obj["key"] == test_key for obj in objects_after_delete
            ), "File should be deleted"

        except Exception as e:
            # Clean up on failure
            try:
                conn.delete(test_key, bucket=bucket_name)
            except Exception:
                pass
            raise e

    def test_upload_with_metadata(
        self, s3_connection, test_bucket_name, test_file_content
    ):
        """Test uploading a file with custom metadata."""
        conn = s3_connection
        bucket_name = test_bucket_name
        test_key = "test-metadata-file.txt"

        try:
            from io import BytesIO

            test_file = BytesIO(test_file_content)

            # Upload with custom headers
            custom_headers = {
                "x-amz-meta-author": "minis3-test",
                "x-amz-meta-purpose": "integration-testing",
            }

            response = conn.upload(
                test_key,
                test_file,
                bucket=bucket_name,
                headers=custom_headers,
                content_type="text/plain",
            )
            assert response.status_code in [
                200,
                201,
            ], "Upload with metadata should succeed"

            # Clean up
            conn.delete(test_key, bucket=bucket_name)

        except Exception as e:
            try:
                conn.delete(test_key, bucket=bucket_name)
            except Exception:
                pass
            raise e

    def test_copy_operation(self, s3_connection, test_bucket_name, test_file_content):
        """Test copying files within the same bucket."""
        conn = s3_connection
        bucket_name = test_bucket_name
        source_key = "source-file.txt"
        destination_key = "destination-file.txt"

        try:
            from io import BytesIO

            test_file = BytesIO(test_file_content)

            # Upload source file
            upload_response = conn.upload(source_key, test_file, bucket=bucket_name)
            assert upload_response.status_code in [
                200,
                201,
            ], "Source upload should succeed"

            # Copy the file
            copy_response = conn.copy(
                source_key, bucket_name, destination_key, bucket_name
            )
            assert copy_response.status_code in [200, 201], "Copy should succeed"

            # Verify both files exist
            source_download = conn.get(source_key, bucket=bucket_name)
            dest_download = conn.get(destination_key, bucket=bucket_name)
            assert source_download.status_code == 200, "Source file should exist"
            assert dest_download.status_code == 200, "Destination file should exist"
            assert (
                source_download.content == dest_download.content
            ), "Files should have same content"

            # Clean up
            conn.delete(source_key, bucket=bucket_name)
            conn.delete(destination_key, bucket=bucket_name)
        except Exception as e:
            try:
                conn.delete(source_key, bucket=bucket_name)
                conn.delete(destination_key, bucket=bucket_name)
            except Exception:
                pass
            raise e

    def test_bucket_operations(self, s3_connection):
        """Test bucket creation, listing, and deletion operations."""
        conn = s3_connection
        bucket_name = "test-bucket-ops-{0}".format(str(uuid.uuid4()).replace("-", ""))

        try:
            # Test bucket creation
            create_response = conn.create_bucket(bucket_name)
            assert create_response.status_code in [
                200,
                409,
            ], "Bucket creation should succeed"

            # Test bucket exists by trying to list objects (should return empty)
            objects = list(conn.list("", bucket=bucket_name))
            assert len(objects) == 0, "New bucket should be empty"

            # Test uploading a file to verify bucket is functional
            from io import BytesIO

            test_content = b"Test content for bucket operations"
            test_file = BytesIO(test_content)
            upload_response = conn.upload(
                "test-file.txt", test_file, bucket=bucket_name
            )
            assert upload_response.status_code in [
                200,
                201,
            ], "Upload to new bucket should succeed"

            # Verify file is in bucket
            objects = list(conn.list("", bucket=bucket_name))
            assert len(objects) == 1, "Bucket should contain one object"
            assert objects[0]["key"] == "test-file.txt", "Object key should match"

            # Clean up the object
            delete_response = conn.delete("test-file.txt", bucket=bucket_name)
            assert delete_response.status_code in [
                200,
                204,
            ], "Object deletion should succeed"

            # Verify bucket is empty again
            objects = list(conn.list("", bucket=bucket_name))
            assert len(objects) == 0, "Bucket should be empty after deletion"

        finally:
            # Clean up bucket
            try:
                # Ensure bucket is empty
                objects = list(conn.list("", bucket=bucket_name))
                for obj in objects:
                    conn.delete(obj["key"], bucket=bucket_name)
                # Delete bucket
                conn.delete_bucket(bucket_name)
            except Exception:
                pass

    def test_object_listing_with_prefix(self, s3_connection, test_bucket_name):
        """Test object listing with different prefixes."""
        conn = s3_connection
        bucket_name = test_bucket_name
        test_content = b"Test content for prefix testing"

        # Upload files with different prefixes
        test_files = [
            "documents/file1.txt",
            "documents/file2.txt",
            "images/photo1.jpg",
            "images/photo2.jpg",
            "videos/clip1.mp4",
            "root-file.txt",
        ]

        try:
            # Upload all test files
            for file_key in test_files:
                test_file = BytesIO(test_content)
                response = conn.upload(file_key, test_file, bucket=bucket_name)
                assert response.status_code in [
                    200,
                    201,
                ], "Upload of {0} should succeed".format(file_key)

            # Test listing all objects
            all_objects = list(conn.list("", bucket=bucket_name))
            assert len(all_objects) >= len(test_files), "Should list all uploaded files"

            # Test listing with 'documents/' prefix
            doc_objects = list(conn.list("documents/", bucket=bucket_name))
            doc_keys = [obj["key"] for obj in doc_objects]
            assert (
                "documents/file1.txt" in doc_keys
            ), "Should include documents/file1.txt"
            assert (
                "documents/file2.txt" in doc_keys
            ), "Should include documents/file2.txt"
            assert (
                "images/photo1.jpg" not in doc_keys
            ), "Should not include images files"

            # Test listing with 'images/' prefix
            img_objects = list(conn.list("images/", bucket=bucket_name))
            img_keys = [obj["key"] for obj in img_objects]
            assert len(img_keys) >= 2, "Should find at least 2 image files"
            assert all(
                "images/" in key for key in img_keys
            ), "All keys should have images/ prefix"

            # Test listing with non-existent prefix
            empty_objects = list(conn.list("nonexistent/", bucket=bucket_name))
            assert (
                len(empty_objects) == 0
            ), "Should return empty list for non-existent prefix"

        finally:
            # Clean up all test files
            for file_key in test_files:
                try:
                    conn.delete(file_key, bucket=bucket_name)
                except Exception:
                    pass

    def test_error_handling(self, s3_connection, test_bucket_name):
        with pytest.raises(HTTPError) as exc:
            s3_connection.get("missing", bucket=test_bucket_name)
        assert exc.value.response.status_code == 404
        assert s3_connection.delete("missing", bucket=test_bucket_name).ok

    def test_file_with_metadata_retrieval(self, s3_connection, test_bucket_name):
        """Test uploading with metadata and attempting to retrieve it."""
        conn = s3_connection
        bucket_name = test_bucket_name
        test_key = "test-metadata-retrieval.txt"
        test_content = b"Test content with metadata"

        try:
            # Upload with custom metadata
            custom_headers = {
                "x-amz-meta-author": "test-user",
                "x-amz-meta-project": "minis3-testing",
                "x-amz-meta-version": "1.0",
            }

            test_file = BytesIO(test_content)
            upload_response = conn.upload(
                test_key,
                test_file,
                bucket=bucket_name,
                headers=custom_headers,
                content_type="text/plain",
            )
            assert upload_response.status_code in [
                200,
                201,
            ], "Upload with metadata should succeed"

            # Download and check if we can access the content
            download_response = conn.get(test_key, bucket=bucket_name)
            assert download_response.status_code == 200, "Download should succeed"
            assert download_response.content == test_content, "Content should match"

            # Note: Metadata retrieval depends on the S3 implementation
            # Some services include metadata in response headers, others don't

        finally:
            try:
                conn.delete(test_key, bucket=bucket_name)
            except Exception:
                pass

    def test_large_key_names(self, s3_connection, test_bucket_name):
        """Test upload/download with long key names and special characters."""
        conn = s3_connection
        bucket_name = test_bucket_name
        test_content = b"Test content for special key names"

        # Test with various key patterns
        test_keys = [
            "very/deeply/nested/folder/structure/file.txt",
            "file-with-dashes-and_underscores.txt",
            "file.with.multiple.dots.in.name.txt",
            "folder with spaces/file with spaces.txt",  # May need URL encoding
            "unicode-文件名.txt",  # Unicode characters
        ]

        test_keys.append("reserved +?#&%2F/key.txt")
        for test_key in test_keys:
            conn.upload(test_key, BytesIO(test_content), bucket=bucket_name)
            assert conn.get(test_key, bucket=bucket_name).content == test_content
        assert {item["key"] for item in conn.list(bucket=bucket_name)} == set(test_keys)
        assert [
            item["key"] for item in conn.list("reserved +?#", bucket=bucket_name)
        ] == [test_keys[-1]]

    @pytest.mark.legacy
    def test_legacy_sigv2(self, s3_config, test_bucket_name, test_file_content):
        """Optional for servers like MinIO that still accept Signature V2."""
        conn = Connection(**s3_config, signature_version="s3")
        response = conn.upload(
            "sigv2", BytesIO(test_file_content), bucket=test_bucket_name
        )
        assert response.status_code in [200, 201]
        assert conn.get("sigv2", bucket=test_bucket_name).content == test_file_content

    def test_multipart(self, s3_connection, test_bucket_name):
        key = "part +?&.bin"
        mp = s3_connection.initiate_multipart_upload(key, bucket=test_bucket_name)
        chunk = b"a" * (5 * 1024 * 1024)
        try:
            mp.upload_part_from_file(BytesIO(chunk), 1)
            mp.upload_part_from_file(BytesIO(b"end"), 2)
            assert [p["part_number"] for p in mp.list_parts(max_parts=1)] == [1, 2]
            mp.complete_upload()
        except Exception:
            mp.cancel_upload()
            raise
        assert s3_connection.get(key, bucket=test_bucket_name).content == chunk + b"end"

    def test_partial_and_empty_streams(self, s3_connection, test_bucket_name):
        for offset in (2, 5):
            data = BytesIO(b"abcde")
            data.seek(offset)
            s3_connection.upload("key", data, bucket=test_bucket_name, rewind=False)
            assert (
                s3_connection.get("key", bucket=test_bucket_name).content
                == data.getvalue()[offset:]
            )

    def test_comprehensive_bucket_operations(self, s3_connection):
        """Test comprehensive bucket creation, object operations, and deletion."""
        conn = s3_connection
        bucket_name = "test-comprehensive-{0}".format(
            str(uuid.uuid4()).replace("-", "")
        )

        try:
            from io import BytesIO

            # Test bucket creation
            create_response = conn.create_bucket(bucket_name)
            assert create_response.status_code in [
                200,
                409,
            ], "Bucket creation should succeed"

            # Test bucket is empty initially
            objects = list(conn.list("", bucket=bucket_name))
            assert len(objects) == 0, "New bucket should be empty"

            # Test file operations
            test_content = b"Comprehensive test content"

            # Upload multiple files with different key patterns
            test_files = [
                "root-file.txt",
                "folder/nested-file.txt",
                "deep/folder/structure/file.txt",
            ]

            # Upload all files
            for file_key in test_files:
                test_file = BytesIO(test_content)
                upload_response = conn.upload(file_key, test_file, bucket=bucket_name)
                assert upload_response.status_code in [
                    200,
                    201,
                ], "Upload of {0} should succeed".format(file_key)

            # Test listing all objects
            all_objects = list(conn.list("", bucket=bucket_name))
            assert len(all_objects) == len(test_files), "Should list all uploaded files"

            # Test prefix-based listing
            folder_objects = list(conn.list("folder/", bucket=bucket_name))
            folder_keys = [obj["key"] for obj in folder_objects]
            assert "folder/nested-file.txt" in folder_keys, "Should find nested file"

            # Test download and content verification
            for file_key in test_files:
                download_response = conn.get(file_key, bucket=bucket_name)
                assert (
                    download_response.status_code == 200
                ), "Download of {0} should succeed".format(file_key)
                assert (
                    download_response.content == test_content
                ), "Content should match for {0}".format(file_key)

            # Test file deletion
            for file_key in test_files:
                delete_response = conn.delete(file_key, bucket=bucket_name)
                assert delete_response.status_code in [
                    200,
                    204,
                ], "Deletion of {0} should succeed".format(file_key)

            # Verify bucket is empty after deletion
            final_objects = list(conn.list("", bucket=bucket_name))
            assert len(final_objects) == 0, "Bucket should be empty after all deletions"

        finally:
            # Clean up bucket
            try:
                # Ensure bucket is empty
                objects = list(conn.list("", bucket=bucket_name))
                for obj in objects:
                    conn.delete(obj["key"], bucket=bucket_name)
                # Delete bucket
                conn.delete_bucket(bucket_name)
            except Exception:
                pass

    def test_sha256_upload(self, s3_connection, test_bucket_name):
        import base64
        import hashlib

        content = b"checked upload"
        response = s3_connection.upload(
            "checksum", content, bucket=test_bucket_name, checksum_algorithm="SHA256"
        )
        assert (
            response.headers["x-amz-checksum-sha256"]
            == base64.b64encode(hashlib.sha256(content).digest()).decode()
        )
        assert s3_connection.get("checksum", bucket=test_bucket_name).content == content

    def test_list_and_cancel_multipart(self, s3_connection, test_bucket_name):
        mp = s3_connection.initiate_multipart_upload(
            "active.bin", bucket=test_bucket_name
        )
        try:
            uploads = list(
                s3_connection.list_multipart_uploads(
                    prefix=mp.key, bucket=test_bucket_name
                )
            )
            assert [(u.key, u.uploadId) for u in uploads] == [(mp.key, mp.uploadId)]
        finally:
            mp.cancel_upload()
        assert not s3_connection.get_all_multipart_uploads(bucket=test_bucket_name)
