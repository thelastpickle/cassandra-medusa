# -*- coding: utf-8 -*-
# Copyright 2021- Datastax, Inc. All rights reserved.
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
import datetime
import os
import pathlib
import tempfile
import threading
import time
import unittest
from concurrent.futures.thread import ThreadPoolExecutor
from unittest.mock import MagicMock, patch

import requests

from medusa import backup_node, config
from medusa.cassandra_utils import Cassandra
from medusa.backup_node import BackupMan, check_already_uploaded
from medusa.config import MedusaConfig, StorageConfig, CassandraConfig, \
    SSHConfig, ChecksConfig, MonitoringConfig, LoggingConfig, GrpcConfig, KubernetesConfig
from medusa.storage.abstract_storage import ManifestObject


class BackupNodeTest(unittest.TestCase):
    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)

    def setUp(self):
        self.config = config._build_default_config()
        self.config['grpc'] = {
            'enabled': 'True'
        }
        self.config['cassandra'] = {
            'config_file': MagicMock(),
        }

        self.config['storage'] = {
            'host_file_separator': ',',
            'storage_provider': 'local'
        }
        self.medusa_config = MedusaConfig(
            file_path=os.getcwd(),
            storage=namedtuple_from_dict(StorageConfig, self.config['storage']),
            cassandra=namedtuple_from_dict(CassandraConfig, self.config['cassandra']),
            ssh=namedtuple_from_dict(SSHConfig, self.config['ssh']),
            checks=namedtuple_from_dict(ChecksConfig, self.config['checks']),
            monitoring=namedtuple_from_dict(MonitoringConfig, self.config['monitoring']),
            logging=namedtuple_from_dict(LoggingConfig, self.config['logging']),
            grpc=namedtuple_from_dict(GrpcConfig, self.config['grpc']),
            kubernetes=namedtuple_from_dict(KubernetesConfig, self.config['kubernetes'])
        )

    @patch("medusa.storage.Storage.get_node_backup")
    @patch("medusa.cassandra_utils.Cassandra.__init__")
    @patch("medusa.storage.Storage.__init__")
    @patch("medusa.backup_node.start_backup")
    def test_handle_backup_async(self, mock_start_backup, mock_storage, mock_cassandra, mock_get_node_backup):
        mock_start_backup.return_value = {}
        mock_storage.return_value = None
        mock_cassandra.return_value = None
        mock_node_backup_instance = MagicMock()
        mock_node_backup_instance.exists.return_value = False
        mock_get_node_backup.return_value = mock_node_backup_instance
        test_backup_name = "test-backup"
        with ThreadPoolExecutor(max_workers=1, thread_name_prefix=test_backup_name) as executor:
            BackupMan.register_backup(test_backup_name, is_async=True)
            backup_future = executor.submit(backup_node.handle_backup, config=self.medusa_config,
                                            backup_name_arg=test_backup_name, stagger_time=None,
                                            enable_md5_checks_flag=False, mode="differential")
            mock_future_instance = MagicMock()
            mock_callback = MagicMock()
            mock_future_instance.result.return_value = {"foo": "bar"}
            backup_future.add_done_callback(mock_callback)
            BackupMan.set_backup_future(test_backup_name, mock_future_instance)

        registered_backup_future = BackupMan.get_backup_future(test_backup_name)
        assert registered_backup_future is not None
        result = registered_backup_future.result()
        assert result is not None
        assert result == {"foo": "bar"}

    def test_print_backup_stats_logs_backup_name_and_mode(self):
        for differential, mode in ((True, 'differential'), (False, 'full')):
            node_backup = MagicMock()
            node_backup.name = 'backup-name'
            node_backup.is_differential = differential
            node_backup.size.return_value = 0
            with self.assertLogs(level='INFO') as logs:
                now = datetime.datetime.now()
                backup_node.print_backup_stats(now - now, now, now, node_backup, 0, 0, 0, now)
            self.assertIn('INFO:root:Backup done: backup-name ({})'.format(mode), logs.output)

    def _run_do_backup(self, pitr_enabled, snapshot_time=1500, **kwargs):
        events = []
        snapshot = MagicMock()
        snapshot.__enter__.return_value = snapshot
        snapshot.__exit__.side_effect = lambda *args: events.append('snapshot_deleted')
        snapshot.get_snapshot_time.side_effect = lambda: events.append('snapshot_time_read') or snapshot_time
        cassandra = MagicMock()
        cassandra.create_snapshot.return_value = snapshot
        cassandra.get_snapshot.return_value = snapshot
        node_backup = MagicMock()
        node_backup.is_dse_6 = False
        node_backup.snapshot_time = None
        storage = MagicMock()

        with patch('medusa.backup_node.backup_snapshots', return_value=(1, 0, 0)), \
                patch('medusa.backup_node.add_backup_finish_to_index'), \
                patch('medusa.backup_node.set_latest_backup_in_index'), \
                patch('medusa.backup_node.add_snapshot_time_to_index',
                      side_effect=lambda *args: events.append('index_written')) as add_snapshot_time:
            backup_node.do_backup(cassandra, node_backup, storage, False, 1, 'backup1',
                                  pitr_enabled=pitr_enabled, **kwargs)
        return events, add_snapshot_time, snapshot, storage, node_backup

    def test_do_backup_reads_snapshot_time_before_snapshot_is_deleted(self):
        events, add_snapshot_time, _, storage, node_backup = self._run_do_backup(pitr_enabled=True)

        self.assertEqual(['snapshot_time_read', 'snapshot_deleted', 'index_written'], events)
        self.assertEqual(1500, node_backup.snapshot_time)
        add_snapshot_time.assert_called_once_with(storage, node_backup)

    def test_do_backup_reads_snapshot_time_with_existing_snapshot(self):
        events, add_snapshot_time, _, storage, node_backup = self._run_do_backup(
            pitr_enabled=True, use_existing_snapshot=True)

        self.assertEqual(['snapshot_time_read', 'snapshot_deleted', 'index_written'], events)
        self.assertEqual(1500, node_backup.snapshot_time)
        add_snapshot_time.assert_called_once_with(storage, node_backup)

    def test_do_backup_does_not_read_snapshot_time_when_pitr_disabled(self):
        _, add_snapshot_time, snapshot, storage, node_backup = self._run_do_backup(pitr_enabled=False)

        snapshot.get_snapshot_time.assert_not_called()
        self.assertIsNone(node_backup.snapshot_time)
        add_snapshot_time.assert_called_once_with(storage, node_backup)

    def test_do_backup_does_not_set_snapshot_time_when_there_is_none(self):
        _, add_snapshot_time, _, storage, node_backup = self._run_do_backup(pitr_enabled=True, snapshot_time=None)

        self.assertIsNone(node_backup.snapshot_time)
        add_snapshot_time.assert_called_once_with(storage, node_backup)

    def test_do_backup_with_pitr_disabled_uploads_no_snapshot_time_blob(self):
        # exercise the real index function: no snapshot_time blob must be uploaded
        snapshot = MagicMock()
        snapshot.__enter__.return_value = snapshot
        cassandra = MagicMock()
        cassandra.create_snapshot.return_value = snapshot
        node_backup = MagicMock()
        node_backup.is_dse_6 = False
        node_backup.snapshot_time = None
        storage = MagicMock()
        storage.prefix_path = ''

        with patch('medusa.backup_node.backup_snapshots', return_value=(1, 0, 0)), \
                patch('medusa.backup_node.add_backup_finish_to_index'), \
                patch('medusa.backup_node.set_latest_backup_in_index'):
            backup_node.do_backup(cassandra, node_backup, storage, False, 1, 'backup1', pitr_enabled=False)

        storage.storage_driver.upload_blob_from_string.assert_not_called()

    @patch("medusa.storage")
    @patch("medusa.storage.node_backup.NodeBackup")
    def test_check_already_uploaded(self, mock_storage, mock_node_backup):

        def mo(path, size, hash='whatever'):
            return ManifestObject(path, size, hash)

        mock_node_backup.is_differential = True

        # avoid comparing file sizes, always return True
        mock_storage.storage_driver.file_matches_storage.return_value = True

        files_in_storage = {
            'keyspace1': {
                'table1-cfid': {
                    'nb-1-big-Data.db': mo('nb-1-big-Data.db', 250),
                    'nb-1-big-Statistics.db': mo('nb-1-big-Statistics.db', 120)
                },
                'table1-cfid..test_idx': {
                    'nb-1-big-Statistics.db': mo('nb-1-big-Statistics.db', 70),
                    'nb-1-big-CompressionInfo.db': mo('nb-1-big-CompressionInfo.db', 42)
                }
            },
            'keyspace2': {
                'table2-cfid': {
                    'nb-1-big-Data.db': mo('nb-1-big-Data.db', 252),
                },

            }
        }

        table1_srcs = [
            pathlib.Path('/foo/bar/data/keyspace1/table1-cfid/snapshots/snapshot-name/nb-1-big-Data.db'),
            pathlib.Path('/foo/bar/data/keyspace1/table1-cfid/snapshots/snapshot-name/nb-1-big-Statistics.db'),
        ]
        table1_backup, table1_reupload, table1_already_up = check_already_uploaded(
            mock_storage,
            mock_node_backup,
            multipart_threshold=100,
            multipart_chunksize=None,
            enable_md5_checks=False,
            md5_check_concurrency=2,
            files_in_storage=files_in_storage,
            keyspace='keyspace1',
            srcs=table1_srcs,
            fqtn='keyspace1.table1'
        )

        self.assertEqual(list(), table1_backup)
        self.assertEqual(list(), table1_reupload)
        self.assertEqual(
            [mo('nb-1-big-Data.db', 250), mo('nb-1-big-Statistics.db', 120)],
            table1_already_up
        )

        table1_index_srcs = [
            pathlib.Path('/foo/bar/data/keyspace1/table1-cfid/snapshots/snapshot-name/.test_idx/nb-1-big-Data.db'),
            pathlib.Path('/data/keyspace1/table1-cfid/snapshots/snapshot-name/.test_idx/nb-1-big-Statistics.db'),
            pathlib.Path('/data/keyspace1/table1-cfid/snapshots/snapshot-name/.test_idx/nb-1-big-CompressionInfo.db'),
        ]
        t1_idx_backup, t1_idx_reupload, t1_idx_already_up = check_already_uploaded(
            mock_storage,
            mock_node_backup,
            multipart_threshold=100,
            multipart_chunksize=None,
            enable_md5_checks=False,
            md5_check_concurrency=2,
            files_in_storage=files_in_storage,
            keyspace='keyspace1',
            srcs=table1_index_srcs,
            fqtn='keyspace1.table1'
        )
        # the first file was not in storage, so we need to reuplaod it
        self.assertEqual([table1_index_srcs[0]], t1_idx_backup)
        self.assertEqual([], t1_idx_reupload)
        # the other two files were already backed up
        self.assertEqual([mo('nb-1-big-Statistics.db', 70), mo('nb-1-big-CompressionInfo.db', 42)], t1_idx_already_up)

        # make every file not match storage
        mock_storage.storage_driver.file_matches_storage.return_value = False
        table2_srcs = [
            pathlib.Path('/foo/bar/data/keyspace2/table2-cfid/snapshots/snapshot-name/nb-1-big-Data.db'),
        ]
        t2_backup, t2_reupload, t2_already_up = check_already_uploaded(
            mock_storage,
            mock_node_backup,
            multipart_threshold=100,
            multipart_chunksize=None,
            enable_md5_checks=False,
            md5_check_concurrency=2,
            files_in_storage=files_in_storage,
            keyspace='keyspace2',
            srcs=table2_srcs,
            fqtn='keyspace2.table2'
        )
        self.assertEqual([], t2_backup)
        # the file shows up in the reupload list because it's in the storage, but not at a different shape
        self.assertEqual([table2_srcs[0]], t2_reupload)
        self.assertEqual([], t2_already_up)

    @patch("medusa.storage")
    @patch("medusa.storage.node_backup.NodeBackup")
    def test_check_already_uploaded_respects_md5_check_concurrency(self, mock_storage, mock_node_backup):
        mock_node_backup.is_differential = True

        file_count = 4
        files_in_storage = {
            'keyspace1': {
                'table1-cfid': {
                    f'nb-1-file{i}-Data.db': ManifestObject(f'nb-1-file{i}-Data.db', 100, 'whatever')
                    for i in range(file_count)
                }
            }
        }
        srcs = [
            pathlib.Path(f'/foo/bar/data/keyspace1/table1-cfid/snapshots/snapshot-name/nb-1-file{i}-Data.db')
            for i in range(file_count)
        ]

        active = 0
        max_active = 0
        lock = threading.Lock()

        def fake_file_matches_storage(src, cached_item, threshold, enable_md5_checks, chunk_size):
            nonlocal active, max_active
            with lock:
                active += 1
                max_active = max(max_active, active)
            time.sleep(0.1)
            with lock:
                active -= 1
            return True

        mock_storage.storage_driver.file_matches_storage = fake_file_matches_storage

        start = time.monotonic()
        _, _, already_up = check_already_uploaded(
            mock_storage,
            mock_node_backup,
            multipart_threshold=100,
            multipart_chunksize=None,
            enable_md5_checks=True,
            md5_check_concurrency=2,
            files_in_storage=files_in_storage,
            keyspace='keyspace1',
            srcs=srcs,
            fqtn='keyspace1.table1'
        )
        elapsed = time.monotonic() - start

        self.assertEqual(file_count, len(already_up))
        # 2 workers on 4 files taking 0.1s each: parallelized takes ~0.2s (2 batches of 2),
        # a fully sequential loop would take ~0.4s.
        self.assertLess(elapsed, 0.35)
        self.assertEqual(2, max_active)


if __name__ == '__main__':
    unittest.main()


class SnapshotClearFailureTest(unittest.TestCase):

    def _run_do_backup_with_real_snapshot(self, delete_error=None, upload_error=None):
        parent = MagicMock()
        parent.delete_snapshot.side_effect = delete_error
        snapshot = Cassandra.Snapshot(parent, 'medusa-backup1', False)
        cassandra = MagicMock()
        cassandra.create_snapshot.return_value = snapshot
        node_backup = MagicMock()
        node_backup.is_dse_6 = False
        storage = MagicMock()
        with patch('medusa.backup_node.backup_snapshots', return_value=(1, 0, 0), side_effect=upload_error), \
                patch('medusa.backup_node.add_backup_finish_to_index') as finish, \
                patch('medusa.backup_node.set_latest_backup_in_index'), \
                patch('medusa.backup_node.add_snapshot_time_to_index'):
            backup_node.do_backup(cassandra, node_backup, storage, False, 1, 'backup1')
        return finish, parent

    def test_do_backup_completes_when_snapshot_clear_fails(self):
        delete_error = requests.RequestException('failed to delete snapshot: Query timed out after PT30S')
        with self.assertLogs(level='WARNING') as logs:
            finish, parent = self._run_do_backup_with_real_snapshot(delete_error=delete_error)
        finish.assert_called_once()
        parent.delete_snapshot.assert_called_once_with('medusa-backup1')
        self.assertEqual(1, len(logs.output))
        self.assertIn('medusa-backup1', logs.output[0])
        self.assertIn('Query timed out after PT30S', logs.output[0])
        self.assertIn('nodetool clearsnapshot -t medusa-backup1', logs.output[0])

    def test_do_backup_reports_upload_error_when_snapshot_clear_fails_too(self):
        delete_error = requests.RequestException('failed to delete snapshot')
        with self.assertRaises(IOError) as ctx:
            self._run_do_backup_with_real_snapshot(delete_error=delete_error, upload_error=IOError('upload failed'))
        self.assertEqual('upload failed', str(ctx.exception))

    def test_do_backup_completes_when_dse_snapshot_clear_fails(self):
        with tempfile.TemporaryDirectory() as tmp:
            snapshot_dir = pathlib.Path(tmp) / 'metadata' / 'snapshots' / 'medusa-backup1'
            snapshot_dir.mkdir(parents=True)
            parent = MagicMock()
            parent._dse_root = pathlib.Path(tmp)
            parent._dse_metadata_folder = 'metadata'
            dse = Cassandra.DseSnapshot(parent, 'medusa-backup1')
            cassandra = MagicMock()
            cassandra.create_dse_snapshot.return_value = dse
            node_backup = MagicMock()
            node_backup.is_dse_6 = True
            storage = MagicMock()
            with patch('medusa.backup_node.backup_snapshots', return_value=(1, 0, 0)), \
                    patch('medusa.backup_node.add_backup_finish_to_index') as finish, \
                    patch('medusa.backup_node.set_latest_backup_in_index'), \
                    patch('medusa.backup_node.add_snapshot_time_to_index'), \
                    patch('medusa.cassandra_utils.shutil.rmtree', side_effect=OSError('denied')), \
                    self.assertLogs(level='WARNING') as logs:
                backup_node.do_backup(cassandra, node_backup, storage, False, 1, 'backup1')
        finish.assert_called_once()
        self.assertTrue(any('medusa-backup1' in line for line in logs.output))


def namedtuple_from_dict(cls, data):
    return cls(**{
        field: data.get(field)
        for field in cls._fields
    })
