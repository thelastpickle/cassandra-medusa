# -*- coding: utf-8 -*-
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

import json
import tempfile
import unittest

from types import SimpleNamespace

from medusa.config import ChecksConfig, StorageConfig, _namedtuple_from_dict
from medusa.index import add_backup_finish_to_index, add_backup_start_to_index
from medusa.storage import Storage
from medusa.verify import verify


class VerifyTest(unittest.TestCase):

    def setUp(self):
        self.base_path = tempfile.TemporaryDirectory()
        self.addCleanup(self.base_path.cleanup)
        self.config = SimpleNamespace(
            storage=_namedtuple_from_dict(StorageConfig, {
                'storage_provider': 'local',
                'base_path': self.base_path.name,
                'bucket_name': 'verify_test',
                'fqdn': 'node1',
            }),
            checks=_namedtuple_from_dict(ChecksConfig, {'enable_md5_checks': 'false'}),
        )

    def _make_backup(self, manifests):
        with Storage(config=self.config.storage) as storage:
            for fqdn, manifest in manifests.items():
                node_backup = storage.get_node_backup(fqdn=fqdn, name='backup1')
                node_backup.schema = ''
                node_backup.tokenmap = json.dumps({fqdn: {'tokens': [1]} for fqdn in manifests})
                node_backup.manifest = manifest
                add_backup_finish_to_index(storage, node_backup)
                add_backup_start_to_index(storage, node_backup)

    def test_verify_readable_manifests(self):
        self._make_backup({'node1': '[]', 'node2': '[]'})
        verify(self.config, 'backup1', False)

    def test_verify_fails_on_unreadable_manifest(self):
        for manifest in ('', '[{"keyspace": "k", "objects": [{"pa'):
            with self.subTest(manifest=manifest):
                self._make_backup({'node1': '[]', 'node2': manifest})
                with self.assertRaisesRegex(RuntimeError, 'Manifest validation failed'):
                    verify(self.config, 'backup1', False)


if __name__ == '__main__':
    unittest.main()
