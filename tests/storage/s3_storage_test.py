# -*- coding: utf-8 -*-
# Copyright 2021 DataStax, Inc.
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
# http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.
import asyncio
import base64
import datetime
import hashlib
import json
import os
import unittest
import tempfile

from unittest.mock import patch, MagicMock, mock_open
import botocore.utils
from botocore.exceptions import ClientError

from medusa.storage.s3_base_storage import S3BaseStorage
from tests.storage.abstract_storage_test import AttributeDict

BOTOCORE_HTTPSESSION_PATH = 'botocore.httpsession.URLLib3Session'


class S3StorageTest(unittest.TestCase):
    original_call = None

    def setUp(self):
        self.original_call = botocore.utils.FileWebIdentityTokenLoader.__call__

    def tearDown(self):
        botocore.utils.FileWebIdentityTokenLoader.__call__ = self.original_call

    def test_legacy_provider_region_replacement(self):
        assert S3BaseStorage._region_from_provider_name("s3_us_west_oregon") == "us-west-2"

    def test_credentials_from_metadata(self):

        with patch(BOTOCORE_HTTPSESSION_PATH, return_value=_make_instance_metadata_mock()):
            # make an empty temp file to pass as an unconfigured key_file
            with tempfile.NamedTemporaryFile() as empty_file:

                if os.environ.get('AWS_ACCESS_KEY_ID', None):
                    del os.environ['AWS_ACCESS_KEY_ID']
                if os.environ.get('AWS_SECRET_ACCESS_KEY', None):
                    del os.environ['AWS_SECRET_ACCESS_KEY']
                if os.environ.get('AWS_PROFILE', None):
                    del os.environ['AWS_PROFILE']
                if os.environ.get('AWS_STS_REGIONAL_ENDPOINTS', None):
                    del os.environ['AWS_STS_REGIONAL_ENDPOINTS']
                if os.environ.get('AWS_DEFAULT_REGION', None):
                    del os.environ['AWS_DEFAULT_REGION']
                if os.environ.get('AWS_REGION', None):
                    del os.environ['AWS_REGION']
                if os.environ.get('AWS_ROLE_ARN', None):
                    del os.environ['AWS_ROLE_ARN']
                if os.environ.get('AWS_WEB_IDENTITY_TOKEN_FILE', None):
                    del os.environ['AWS_WEB_IDENTITY_TOKEN_FILE']

                self.assertIsNone(os.environ.get('AWS_ACCESS_KEY_ID', None))
                self.assertIsNone(os.environ.get('AWS_SECRET_ACCESS_KEY', None))
                self.assertIsNone(os.environ.get('AWS_PROFILE', None))

                config = AttributeDict({
                    'api_profile': None,
                    'region': 'region-from-config',
                    'storage_provider': 's3_us_west_oregon',
                    'key_file': empty_file.name,
                    'concurrent_transfers': '1'
                })

                credentials = S3BaseStorage._consolidate_credentials(config)
                self.assertEqual('key-from-instance-metadata', credentials.access_key_id)
                self.assertEqual('region-from-config', credentials.region)

    def test_credentials_from_env_without_profile(self):
        with tempfile.NamedTemporaryFile() as empty_file:

            os.environ['AWS_ACCESS_KEY_ID'] = 'key-from-env'
            os.environ['AWS_SECRET_ACCESS_KEY'] = 'secret-from-env'

            config = AttributeDict({
                'api_profile': None,
                'region': 'region-from-config',
                'storage_provider': 's3_us_west_oregon',
                'key_file': empty_file.name,
                'concurrent_transfers': '1'
            })

            credentials = S3BaseStorage._consolidate_credentials(config)
            self.assertEqual('key-from-env', credentials.access_key_id)
            self.assertEqual('region-from-config', credentials.region)

            del os.environ['AWS_ACCESS_KEY_ID']
            del os.environ['AWS_SECRET_ACCESS_KEY']

    def test_credentials_from_file(self):
        credentials_file_content = """
        [default]
        aws_access_key_id = key-from-file
        aws_secret_access_key = secret-from-file
        """
        with tempfile.NamedTemporaryFile() as credentials_file:
            credentials_file.write(credentials_file_content.encode())
            credentials_file.flush()

            # make sure we have clean env
            self.assertIsNone(os.environ.get('AWS_ACCESS_KEY_ID', None))
            self.assertIsNone(os.environ.get('AWS_SECRET_ACCESS_KEY', None))

            config = AttributeDict({
                'api_profile': 'default',
                'region': 'region-from-config',
                'storage_provider': 's3_us_west_oregon',
                'key_file': credentials_file.name,
                'concurrent_transfers': '1'
            })

            credentials = S3BaseStorage._consolidate_credentials(config)
            self.assertEqual('key-from-file', credentials.access_key_id)
            self.assertEqual('region-from-config', credentials.region)

    def test_credentials_from_everything(self):
        credentials_file_content = """
        [test-profile]
        aws_access_key_id = key-from-file
        aws_secret_access_key = secret-from-file
        """
        with patch(BOTOCORE_HTTPSESSION_PATH, return_value=_make_instance_metadata_mock()):
            # make an empty temp file to pass as an unconfigured key_file
            with tempfile.NamedTemporaryFile() as credentials_file:
                credentials_file.write(credentials_file_content.encode())
                credentials_file.flush()

                os.environ['AWS_ACCESS_KEY_ID'] = 'key-from-env'
                os.environ['AWS_SECRET_ACCESS_KEY'] = 'secret-from-env'

                config = AttributeDict({
                    'api_profile': 'test-profile',
                    'region': 'region-from-config',
                    'storage_provider': 's3_us_west_oregon',
                    'key_file': credentials_file.name,
                    'concurrent_transfers': '1'
                })

                credentials = S3BaseStorage._consolidate_credentials(config)
                self.assertEqual('key-from-file', credentials.access_key_id)

                del os.environ['AWS_ACCESS_KEY_ID']
                del os.environ['AWS_SECRET_ACCESS_KEY']

    def test_credentials_with_default_region(self):
        credentials_file_content = """
        [default]
        aws_access_key_id = key-from-file
        aws_secret_access_key = secret-from-file
        """
        with tempfile.NamedTemporaryFile() as credentials_file:
            credentials_file.write(credentials_file_content.encode())
            credentials_file.flush()

            # make sure we have clean env
            self.assertIsNone(os.environ.get('AWS_ACCESS_KEY_ID', None))
            self.assertIsNone(os.environ.get('AWS_SECRET_ACCESS_KEY', None))

            config = AttributeDict({
                'api_profile': 'default',
                'region': 'default',
                'storage_provider': 's3_us_west_oregon',
                'key_file': credentials_file.name,
                'concurrent_transfers': '1'
            })

            credentials = S3BaseStorage._consolidate_credentials(config)
            self.assertEqual('key-from-file', credentials.access_key_id)
            self.assertEqual('us-west-2', credentials.region)

    def test_credentials_with_default_region_and_s3_compatible_storage(self):
        credentials_file_content = """
        [default]
        aws_access_key_id = key-from-file
        aws_secret_access_key = secret-from-file
        """
        with tempfile.NamedTemporaryFile() as credentials_file:
            credentials_file.write(credentials_file_content.encode())
            credentials_file.flush()

            # make sure we have clean env
            self.assertIsNone(os.environ.get('AWS_ACCESS_KEY_ID', None))
            self.assertIsNone(os.environ.get('AWS_SECRET_ACCESS_KEY', None))

            config = AttributeDict({
                'api_profile': 'default',
                'region': 'default',
                'storage_provider': 's3_compatible',
                'key_file': credentials_file.name,
                'concurrent_transfers': '1'
            })

            credentials = S3BaseStorage._consolidate_credentials(config)
            self.assertEqual('key-from-file', credentials.access_key_id)
            # default AWS region
            self.assertEqual('us-east-1', credentials.region)

    def test_make_s3_url(self):
        with patch(BOTOCORE_HTTPSESSION_PATH, return_value=_make_instance_metadata_mock()):
            with tempfile.NamedTemporaryFile() as empty_file:
                config = AttributeDict({
                    'storage_provider': 's3_us_west_oregon',
                    'region': 'default',
                    'key_file': empty_file.name,
                    'api_profile': None,
                    'kms_id': None,
                    'sse_c_key': None,
                    'transfer_max_bandwidth': None,
                    'bucket_name': 'whatever-bucket',
                    'secure': 'True',
                    'ssl_verify': 'False',
                    'host': None,
                    'port': None,
                    'concurrent_transfers': '1',
                    'multipart_chunksize': '5MB',
                    'multipart_max_concurrency': '4',
                    'multi_part_upload_threshold': str(20 * 1024 * 1024)
                })
                s3_storage = S3BaseStorage(config)
                # there are no extra connection args when connecting to regular S3
                self.assertEqual(
                    dict(),
                    s3_storage.connection_extra_args
                )

    def test_make_s3_url_without_secure(self):
        with patch(BOTOCORE_HTTPSESSION_PATH, return_value=_make_instance_metadata_mock()):
            with tempfile.NamedTemporaryFile() as empty_file:
                config = AttributeDict({
                    'storage_provider': 's3_us_west_oregon',
                    'region': 'default',
                    'key_file': empty_file.name,
                    'api_profile': None,
                    'kms_id': None,
                    'sse_c_key': None,
                    'transfer_max_bandwidth': None,
                    'bucket_name': 'whatever-bucket',
                    'secure': 'False',
                    'ssl_verify': 'False',
                    'host': None,
                    'port': None,
                    'concurrent_transfers': '1',
                    'multipart_chunksize': '5MB',
                    'multipart_max_concurrency': '4',
                    'multi_part_upload_threshold': str(20 * 1024 * 1024)
                })
                s3_storage = S3BaseStorage(config)
                # again, no extra connection args when connecting to regular S3
                # we can't even disable HTTPS
                self.assertEqual(
                    dict(),
                    s3_storage.connection_extra_args
                )

    def test_make_s3_compatible_url(self):
        with patch(BOTOCORE_HTTPSESSION_PATH, return_value=_make_instance_metadata_mock()):
            with tempfile.NamedTemporaryFile() as empty_file:
                config = AttributeDict({
                    'storage_provider': 's3_compatible',
                    'region': 'default',
                    'key_file': empty_file.name,
                    'api_profile': None,
                    'kms_id': None,
                    'sse_c_key': None,
                    'transfer_max_bandwidth': None,
                    'bucket_name': 'whatever-bucket',
                    'secure': 'True',
                    'ssl_verify': 'False',
                    'host': 's3.example.com',
                    'port': '443',
                    'concurrent_transfers': '1',
                    'multipart_chunksize': '5MB',
                    'multipart_max_concurrency': '4',
                    'multi_part_upload_threshold': str(20 * 1024 * 1024)
                })
                s3_storage = S3BaseStorage(config)
                self.assertEqual(
                    'https://s3.example.com:443',
                    s3_storage.connection_extra_args['endpoint_url']
                )

    def test_make_s3_compatible_url_without_secure(self):
        with patch(BOTOCORE_HTTPSESSION_PATH, return_value=_make_instance_metadata_mock()):
            with tempfile.NamedTemporaryFile() as empty_file:
                config = AttributeDict({
                    'storage_provider': 's3_compatible',
                    'region': 'default',
                    'key_file': empty_file.name,
                    'api_profile': None,
                    'kms_id': None,
                    'sse_c_key': None,
                    'transfer_max_bandwidth': None,
                    'bucket_name': 'whatever-bucket',
                    'secure': 'False',
                    'ssl_verify': 'False',
                    'host': 's3.example.com',
                    'port': '8080',
                    'concurrent_transfers': '1',
                    'multipart_chunksize': '5MB',
                    'multipart_max_concurrency': '4',
                    'multi_part_upload_threshold': str(20 * 1024 * 1024)
                })
                s3_storage = S3BaseStorage(config)
                self.assertEqual(
                    'http://s3.example.com:8080',
                    s3_storage.connection_extra_args['endpoint_url']
                )

    def test_make_connection_arguments_without_ssl_verify(self):
        with patch(BOTOCORE_HTTPSESSION_PATH, return_value=_make_instance_metadata_mock()):
            config = AttributeDict({
                'storage_provider': 's3_compatible',
                'region': 'default',
                'key_file': '/tmp/whatever',
                'api_profile': None,
                'kms_id': None,
                'sse_c_key': None,
                'transfer_max_bandwidth': None,
                'bucket_name': 'whatever-bucket',
                'secure': 'False',
                'ssl_verify': 'False',
                'host': 's3.example.com',
                'port': '8080',
                'concurrent_transfers': '1',
                'multipart_chunksize': '5MB',
                'multipart_max_concurrency': '4',
                'multi_part_upload_threshold': str(20 * 1024 * 1024)
            })
            s3_storage = S3BaseStorage(config)
            connection_args = s3_storage._make_connection_arguments(config)
            self.assertEqual(False, connection_args['verify'])

    def test_make_connection_arguments_with_ssl_verify(self):
        with patch(BOTOCORE_HTTPSESSION_PATH, return_value=_make_instance_metadata_mock()):
            config = AttributeDict({
                'storage_provider': 's3_compatible',
                'region': 'default',
                'key_file': '/tmp/whatever',
                'api_profile': None,
                'kms_id': None,
                'sse_c_key': None,
                'transfer_max_bandwidth': None,
                'bucket_name': 'whatever-bucket',
                'secure': 'False',
                'ssl_verify': 'True',
                'host': 's3.example.com',
                'port': '8080',
                'concurrent_transfers': '1',
                'multipart_chunksize': '5MB',
                'multipart_max_concurrency': '4',
                'multi_part_upload_threshold': str(20 * 1024 * 1024)
            })
            s3_storage = S3BaseStorage(config)
            connection_args = s3_storage._make_connection_arguments(config)
            self.assertEqual(True, connection_args['verify'])

    def test_assume_role_authentication(self):
        with patch(BOTOCORE_HTTPSESSION_PATH, new=_make_assume_role_with_web_identity_mock()):
            if os.environ.get('AWS_ACCESS_KEY_ID', None):
                del os.environ['AWS_ACCESS_KEY_ID']
            if os.environ.get('AWS_SECRET_ACCESS_KEY', None):
                del os.environ['AWS_SECRET_ACCESS_KEY']
            if os.environ.get('AWS_PROFILE', None):
                del os.environ['AWS_PROFILE']

            self.assertIsNone(os.environ.get('AWS_ACCESS_KEY_ID', None))
            self.assertIsNone(os.environ.get('AWS_SECRET_ACCESS_KEY', None))
            self.assertIsNone(os.environ.get('AWS_PROFILE', None))

            os.environ['AWS_STS_REGIONAL_ENDPOINTS'] = 'regional'
            os.environ['AWS_DEFAULT_REGION'] = 'us-east-1'
            os.environ['AWS_REGION'] = 'us-east-1'
            os.environ['AWS_ROLE_ARN'] = 'arn:aws:iam::123456789012:role/testRole'

            os.environ['AWS_WEB_IDENTITY_TOKEN_FILE'] = '/var/run/secrets/token'

            # Create a mock file with the token
            mock_file_content = 'eyJh...'
            mock_call = mock_open(read_data=mock_file_content)
            config = AttributeDict({
                'storage_provider': 's3_us_west_oregon',
                'region': 'default',
                'key_file': '',
                'api_profile': None,
                'kms_id': None,
                'sse_c_key': None,
                'transfer_max_bandwidth': None,
                'bucket_name': 'whatever-bucket',
                'secure': 'True',
                'ssl_verify': 'False',
                'host': None,
                'port': None,
                'concurrent_transfers': '1'
            })

            # Replace the open function with the mock
            with patch('builtins.open', mock_call):
                credentials = S3BaseStorage._consolidate_credentials(config)

            self.assertEqual(None, credentials.access_key_id)
            self.assertEqual(None, credentials.secret_access_key)

            del os.environ['AWS_STS_REGIONAL_ENDPOINTS']
            del os.environ['AWS_DEFAULT_REGION']
            del os.environ['AWS_REGION']
            del os.environ['AWS_ROLE_ARN']
            del os.environ['AWS_WEB_IDENTITY_TOKEN_FILE']

    def test_transfer_config_uses_configured_values(self):
        # max_concurrency and multipart_threshold must come from config, not be hard-coded,
        # otherwise boto's multipart threshold can drift from the one used for MD5 comparisons.
        # Also covers human-readable sizes ("12MB"); the raw byte count form is covered elsewhere
        # in this file for backward compatibility.
        with patch(BOTOCORE_HTTPSESSION_PATH, return_value=_make_instance_metadata_mock()):
            with tempfile.NamedTemporaryFile() as empty_file:
                config = AttributeDict({
                    'storage_provider': 's3_us_west_oregon',
                    'region': 'default',
                    'key_file': empty_file.name,
                    'api_profile': None,
                    'kms_id': None,
                    'sse_c_key': None,
                    'transfer_max_bandwidth': None,
                    'bucket_name': 'whatever-bucket',
                    'secure': 'True',
                    'ssl_verify': 'False',
                    'host': None,
                    'port': None,
                    'concurrent_transfers': '1',
                    'multipart_chunksize': '5MB',
                    'multipart_max_concurrency': '7',
                    'multi_part_upload_threshold': '12MB'
                })
                s3_storage = S3BaseStorage(config)
                self.assertEqual(7, s3_storage.transfer_config.max_concurrency)
                self.assertEqual(12 * 1024 * 1024, s3_storage.transfer_config.multipart_threshold)

    def test_connect_sets_pool_size_from_config(self):
        # pool must cover concurrent_transfers * multipart_max_concurrency threads, plus headroom,
        # or urllib3 discards connections and warns "Connection pool is full".
        with patch(BOTOCORE_HTTPSESSION_PATH, return_value=_make_instance_metadata_mock()):
            with tempfile.NamedTemporaryFile() as empty_file:
                config = AttributeDict({
                    'storage_provider': 's3_us_west_oregon',
                    'region': 'default',
                    'key_file': empty_file.name,
                    'api_profile': None,
                    'kms_id': None,
                    'sse_c_key': None,
                    'transfer_max_bandwidth': None,
                    'bucket_name': 'whatever-bucket',
                    'secure': 'True',
                    'ssl_verify': 'False',
                    'host': None,
                    'port': None,
                    'concurrent_transfers': '3',
                    'multipart_chunksize': '5MB',
                    'multipart_max_concurrency': '5',
                    'multi_part_upload_threshold': str(20 * 1024 * 1024),
                    's3_addressing_style': 'auto'
                })
                s3_storage = S3BaseStorage(config)
                with patch('medusa.storage.s3_base_storage.boto3.client') as mock_client:
                    s3_storage.connect()
                    boto_config = mock_client.call_args.kwargs['config']
                    self.assertEqual(3 * 5 + 10, boto_config.max_pool_connections)

    def test_connect_disables_flexible_checksums(self):
        # botocore >= 1.36 defaults to always sending/validating flexible checksums (CRC32/CRC64) via
        # chunked transfer encoding, which some S3-compatible stores reject with XAmzContentSHA256Mismatch.
        with patch(BOTOCORE_HTTPSESSION_PATH, return_value=_make_instance_metadata_mock()):
            with tempfile.NamedTemporaryFile() as empty_file:
                config = AttributeDict({
                    'storage_provider': 's3_us_west_oregon',
                    'region': 'default',
                    'key_file': empty_file.name,
                    'api_profile': None,
                    'kms_id': None,
                    'sse_c_key': None,
                    'transfer_max_bandwidth': None,
                    'bucket_name': 'whatever-bucket',
                    'secure': 'True',
                    'ssl_verify': 'False',
                    'host': None,
                    'port': None,
                    'concurrent_transfers': '3',
                    'multipart_chunksize': '5MB',
                    'multipart_max_concurrency': '5',
                    'multi_part_upload_threshold': str(20 * 1024 * 1024),
                    's3_addressing_style': 'auto'
                })
                s3_storage = S3BaseStorage(config)
                with patch('medusa.storage.s3_base_storage.boto3.client') as mock_client:
                    s3_storage.connect()
                    boto_config = mock_client.call_args.kwargs['config']
                    self.assertEqual('when_required', boto_config.request_checksum_calculation)
                    self.assertEqual('when_required', boto_config.response_checksum_validation)

    def test_list_blobs_without_storage_class(self):
        # Some S3-compatible stores omit StorageClass from ListObjectsV2 entries
        with patch(BOTOCORE_HTTPSESSION_PATH, return_value=_make_instance_metadata_mock()):
            with tempfile.NamedTemporaryFile() as empty_file:
                config = AttributeDict({
                    'storage_provider': 's3_compatible',
                    'region': 'default',
                    'key_file': empty_file.name,
                    'api_profile': None,
                    'kms_id': None,
                    'sse_c_key': None,
                    'transfer_max_bandwidth': None,
                    'bucket_name': 'whatever-bucket',
                    'secure': 'True',
                    'ssl_verify': 'False',
                    'host': 's3.example.com',
                    'port': '443',
                    'concurrent_transfers': '1',
                    'multipart_chunksize': '5MB',
                    'multipart_max_concurrency': '5',
                    'multi_part_upload_threshold': str(20 * 1024 * 1024),
                    's3_addressing_style': 'path'
                })
                s3_storage = S3BaseStorage(config)
                last_modified = datetime.datetime(2026, 1, 1, tzinfo=datetime.timezone.utc)
                s3_storage.s3_client = MagicMock()
                paginator = s3_storage.s3_client.get_paginator.return_value
                paginator.paginate.return_value.build_full_result.return_value = {
                    'Contents': [
                        {'Key': 'a/no-class', 'Size': 1, 'ETag': '"abc"', 'LastModified': last_modified},
                        {'Key': 'a/standard', 'Size': 2, 'ETag': '"def"', 'LastModified': last_modified,
                         'StorageClass': 'STANDARD'},
                    ]
                }

                blobs = asyncio.run(s3_storage._list_blobs(prefix='a/'))

                self.assertEqual(2, len(blobs))
                self.assertEqual('a/no-class', blobs[0].name)
                self.assertEqual('abc', blobs[0].hash)
                self.assertIsNone(blobs[0].storage_class)
                self.assertEqual('STANDARD', blobs[1].storage_class)

    def test_get_object_returns_none_for_missing_object(self):
        for code in ('404', 'NoSuchKey'):
            with self.subTest(code=code):
                s3_storage = _make_storage_with_failing_head(code)
                self.assertIsNone(s3_storage.get_object('node1/b1/meta/manifest.json'))
                s3_storage.s3_client.list_objects_v2.assert_not_called()

    def test_get_object_raises_errors_other_than_missing(self):
        # purge deletes the files of a backup whose manifest it takes for missing
        for code in ('400', '403', '500', '503'):
            with self.subTest(code=code):
                s3_storage = _make_storage_with_failing_head(code)
                s3_storage.s3_client.list_objects_v2.return_value = {
                    'Contents': [{'Key': 'node1/b1/meta/manifest.json'}]
                }
                with self.assertRaises(ClientError):
                    s3_storage.get_object('node1/b1/meta/manifest.json')

    def test_get_object_returns_none_for_403_if_object_is_not_listed(self):
        # what S3 does if s3:ListBucket is only allowed for some prefixes
        for contents in ({}, {'Contents': [{'Key': 'node1/b1/meta/manifest.json.bak'}]}):
            with self.subTest(contents=contents):
                s3_storage = _make_storage_with_failing_head('403')
                s3_storage.s3_client.list_objects_v2.return_value = contents
                self.assertIsNone(s3_storage.get_object('node1/b1/meta/manifest.json'))

    def test_get_object_with_403_and_no_listing(self):
        # without s3:ListBucket there is no way to tell, backups have to keep working
        s3_storage = _make_storage_with_failing_head('403')
        s3_storage.s3_client.list_objects_v2.side_effect = _make_client_error('AccessDenied', 'ListObjectsV2')
        self.assertIsNone(s3_storage.get_object('node1/b1/meta/schema.cql'))

        # but if listing worked before, the credentials have s3:ListBucket and something else is wrong
        paginator = s3_storage.s3_client.get_paginator.return_value
        paginator.paginate.return_value.build_full_result.return_value = {}
        s3_storage.list_objects('index/')
        with self.assertRaises(ClientError):
            s3_storage.get_object('node1/b1/meta/schema.cql')

    def test_get_object_with_403_and_failing_listing(self):
        s3_storage = _make_storage_with_failing_head('403')
        s3_storage.s3_client.list_objects_v2.side_effect = _make_client_error('ExpiredToken', 'ListObjectsV2')
        with self.assertRaises(ClientError):
            s3_storage.get_object('node1/b1/meta/schema.cql')

    def test_compare_with_manifest_matches_single_part(self):
        digest = hashlib.md5(b"some file content", usedforsecurity=False).digest()
        actual_hash = digest.hex()
        hash_in_manifest = base64.encodebytes(digest).decode('UTF-8').strip()

        self.assertTrue(S3BaseStorage.compare_with_manifest(
            actual_size=17,
            size_in_manifest=17,
            actual_hash=actual_hash,
            hash_in_manifest=hash_in_manifest,
        ))

    def test_compare_with_manifest_real_multipart_etag_not_reflected_in_manifest(self):
        # actual_hash is what verify sees live on S3: a real multipart ETag (dash present).
        # hash_in_manifest has no dash, e.g. because it was recorded under mismatched
        # threshold/chunksize settings at backup time. Detecting multipart-ness from
        # hash_in_manifest alone used to crash trying to base64-decode actual_hash.
        actual_hash = "d41d8cd98f00b204e9800998ecf8427e-4"
        hash_in_manifest = "1B2M2Y8AsgTpgAmY7PhCfg=="

        matches = S3BaseStorage.compare_with_manifest(
            actual_size=100,
            size_in_manifest=100,
            actual_hash=actual_hash,
            hash_in_manifest=hash_in_manifest,
        )

        self.assertFalse(matches)


def _make_client_error(code, operation):
    return ClientError({'Error': {'Code': code, 'Message': ''}}, operation)


def _make_storage_with_failing_head(code):
    with patch(BOTOCORE_HTTPSESSION_PATH, return_value=_make_instance_metadata_mock()):
        with tempfile.NamedTemporaryFile() as empty_file:
            s3_storage = S3BaseStorage(AttributeDict({
                'storage_provider': 's3_compatible',
                'region': 'default',
                'key_file': empty_file.name,
                'api_profile': None,
                'kms_id': None,
                'sse_c_key': None,
                'transfer_max_bandwidth': None,
                'bucket_name': 'whatever-bucket',
                'secure': 'True',
                'ssl_verify': 'False',
                'host': 's3.example.com',
                'port': '443',
                'concurrent_transfers': '1',
                'multipart_chunksize': '5MB',
                'multipart_max_concurrency': '5',
                'multi_part_upload_threshold': str(20 * 1024 * 1024),
                's3_addressing_style': 'path'
            }))
    s3_storage.s3_client = MagicMock()
    s3_storage.s3_client.head_object.side_effect = _make_client_error(code, 'HeadObject')
    return s3_storage


def _make_instance_metadata_mock():
    # mock a call to the metadata service
    mock_response = MagicMock()
    mock_response.status_code = 200
    in_one_hour = datetime.datetime.now(datetime.timezone.utc) + datetime.timedelta(hours=1)
    mock_response.text = json.dumps({
        "AccessKeyId": 'key-from-instance-metadata',
        "SecretAccessKey": 'secret-from-instance-metadata',
        "Token": 'token-from-metadata',
        "Expiration": in_one_hour.strftime('%Y-%m-%dT%H:%M:%S.%f')[:-3] + 'Z'  # -3 to remove microseconds
    })
    mock_send = MagicMock(return_value=mock_response)
    mock_session = MagicMock()
    mock_session.send = mock_send
    return mock_session


def _make_assume_role_with_web_identity_mock():
    # mock a call to the AssumeRoleWithWebIdentity endpoint
    mock_response = MagicMock()
    mock_response.status_code = 200
    in_one_hour = datetime.datetime.now(datetime.timezone.utc) + datetime.timedelta(hours=1)
    mock_response.text = json.dumps({
        "AccessKeyId": 'key-from-assume-role',
        "SecretAccessKey": 'secret-from-assume-role',
        "SessionToken": 'token-from-assume-role',
        "Expiration": in_one_hour.strftime('%Y-%m-%dT%H:%M:%S.%f')[:-3] + 'Z'  # -3 to remove microseconds
    })
    return MagicMock(return_value=mock_response)
