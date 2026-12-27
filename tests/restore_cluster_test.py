# -*- coding: utf-8 -*-
# Copyright 2019 Spotify AB. All rights reserved.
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

import configparser
import json
import os
import pathlib
import tempfile
import unittest
from unittest import mock
from unittest.mock import MagicMock
from unittest.mock import Mock, call

from medusa.config import (MedusaConfig, StorageConfig, _namedtuple_from_dict, CassandraConfig, GrpcConfig,
                           KubernetesConfig, parse_config)
from medusa.restore_cluster import RestoreJob, expand_repeatable_option
from medusa.utils import evaluate_boolean
from medusa.cassandra_utils import CqlSession


class RestoreClusterTest(unittest.TestCase):

    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)

    def setUp(self):
        self.config = self._build_config_parser()
        self.medusa_config = MedusaConfig(
            file_path=None,
            storage=_namedtuple_from_dict(StorageConfig, self.config['storage']),
            monitoring={},
            cassandra=_namedtuple_from_dict(CassandraConfig, self.config['cassandra']),
            ssh=None,
            checks=None,
            logging=None,
            grpc=_namedtuple_from_dict(GrpcConfig, self.config['grpc']),
            kubernetes=_namedtuple_from_dict(KubernetesConfig, self.config['kubernetes']),
        )
        self.tmp_dir = pathlib.Path(tempfile.gettempdir())
        # Useful for a couple of tests
        self.default_restore_job = RestoreJob(cluster_backup=Mock(),
                                              config=self.medusa_config,
                                              temp_dir=self.tmp_dir,
                                              host_list=None,
                                              seed_target=None,
                                              keep_auth=False,
                                              verify=False,
                                              parallel_restores=None)

    @staticmethod
    def _build_config_parser():
        """Build and return a mutable config"""

        config = configparser.ConfigParser(interpolation=None)
        config['storage'] = {
            'host_file_separator': ','
        }
        config['cassandra'] = {
            'config_file': os.path.join(os.path.dirname(__file__),
                                        'resources/yaml/work/cassandra_with_tokens_and_autobootstrap.yaml'),
            'start_cmd': '/etc/init.d/cassandra start',
            'stop_cmd': '/etc/init.d/cassandra stop',
            'is_ccm': '1',
            'resolve_ip_addresses': 'True',
            'use_sudo': 'True',
        }
        config["grpc"] = {
            'enabled': '0'
        }
        config['kubernetes'] = {
            'enabled': '0',
            'cassandra_url': 'None',
            'use_mgmt_api': 'False'
        }
        return config

    # Test that we can properly associate source and target nodes for restore using a host list
    @mock.patch("medusa.network.hostname_resolver.HostnameResolver.resolve_fqdn")
    def test_populate_hostmap(self, resolver_mock):
        # target and source lookups mocked
        resolver_mock.side_effect = ['node1.mydomain.net', 'node1.mydomain.net',
                                     'node2.mydomain.net', 'node2.mydomain.net',
                                     'node3.mydomain.net', 'node4.mydomain.net']
        node_backups = list()
        node_backups.append(Mock())
        with open("tests/resources/restore_cluster_tokenmap.json", 'r') as f:
            cluster_backup = Mock()
            tokenmap = json.loads(f.read())
            cluster_backup.tokenmap.return_value = tokenmap
            host_list = "tests/resources/restore_cluster_host_list.txt"
            restore_job = RestoreJob(cluster_backup, self.medusa_config, self.tmp_dir, host_list, None, False, False,
                                     None, version_target="4.0.0")

            # mock the referenced fqdn_resolver for unit testing, takes a loong time
            restore_job._populate_hostmap()

            assert restore_job.host_map["node1.mydomain.net"]['source'] == ["node1.mydomain.net"]
            assert restore_job.host_map["node2.mydomain.net"]['source'] == ["node2.mydomain.net"]
            assert restore_job.host_map["node3.mydomain.net"]['source'] == ["node4.mydomain.net"]

    # Test that we can properly associate source and target nodes for restore using a token map and rack matching
    @mock.patch("medusa.network.hostname_resolver.HostnameResolver.resolve_fqdn")
    def test_populate_ringmap(self, resolver_mock):

        # resolver checks for seed target w/ resolve as well.
        seed_target = "node1.mydomain.net"
        resolver_mock.side_effect = ['node7.mydomain.net', seed_target, 'node1.mydomain.net',
                                     'node8.mydomain.net', seed_target, 'node2.mydomain.net',
                                     'node9.mydomain.net', seed_target, 'node3.mydomain.net',
                                     'node10.mydomain.net', seed_target, 'node4.mydomain.net',
                                     'node11.mydomain.net', seed_target, 'node5.mydomain.net',
                                     'node12.mydomain.net', seed_target, 'node6.mydomain.net']

        node_backups = list()
        node_backups.append(Mock())
        with open("tests/resources/restore_cluster_tokenmap.json", 'r') as f:
            with open("tests/resources/restore_cluster_tokenmap.target.json", 'r') as f_target:
                tokenmap = json.loads(f.read())
                cluster_backup = MagicMock()
                restore_job = RestoreJob(
                    cluster_backup,
                    self.medusa_config,
                    self.tmp_dir,
                    None,
                    seed_target,
                    False,
                    False,
                    None,
                    bypass_checks=True,
                    version_target="4.0.0",
                    ignore_racks=False)

                target_tokenmap = json.loads(f_target.read())
                restore_job._populate_ringmap(tokenmap, target_tokenmap)
                assert restore_job.use_sstableloader is False

        assert restore_job.host_map["node7.mydomain.net"]['source'] == ["node1.mydomain.net"]
        assert restore_job.host_map["node8.mydomain.net"]['source'] == ["node2.mydomain.net"]
        assert restore_job.host_map["node9.mydomain.net"]['source'] == ["node3.mydomain.net"]
        assert restore_job.host_map["node10.mydomain.net"]['source'] == ["node4.mydomain.net"]
        assert restore_job.host_map["node11.mydomain.net"]['source'] == ["node5.mydomain.net"]
        assert restore_job.host_map["node12.mydomain.net"]['source'] == ["node6.mydomain.net"]

    # Test that we can't restore the cluster if the source and target topology have different sizes
    def test_populate_tokenmap_fail(self):
        node_backups = list()
        node_backups.append(Mock())
        with open("tests/resources/restore_cluster_tokenmap.json", 'r') as f:
            with open("tests/resources/restore_cluster_tokenmap.fail.json", 'r') as f_target:
                tokenmap = json.loads(f.read())
                cluster_backup = MagicMock()
                restore_job = RestoreJob(
                    cluster_backup,
                    self.medusa_config,
                    self.tmp_dir,
                    None,
                    "node1.mydomain.net",
                    False,
                    False,
                    None,
                    bypass_checks=True,
                    version_target="4.0.0",
                    ignore_racks=False
                )

                target_tokenmap = json.loads(f_target.read())
                restore_job._populate_ringmap(tokenmap, target_tokenmap)
                # topologies are different, which forces the use of the sstableloader
                assert restore_job.use_sstableloader is True

    # Test that we can properly associate source and target nodes for restore using a token map
    @mock.patch("medusa.network.hostname_resolver.HostnameResolver.resolve_fqdn")
    def test_populate_ringmap_ignore_racks(self, resolver_mock):

        # resolver checks for seed target w/ resolve as well.
        seed_target = "node1.mydomain.net"
        resolver_mock.side_effect = ['node4.mydomain.net', seed_target, 'node1.mydomain.net',
                                     'node5.mydomain.net', seed_target, 'node2.mydomain.net',
                                     'node6.mydomain.net', seed_target, 'node3.mydomain.net']

        node_backups = list()
        node_backups.append(Mock())
        with open("tests/resources/restore_cluster_tokenmap_ignore_racks.json", 'r') as f:
            with open("tests/resources/restore_cluster_tokenmap_ignore_racks.target.json", 'r') as f_target:
                tokenmap = json.loads(f.read())
                cluster_backup = MagicMock()
                restore_job = RestoreJob(
                    cluster_backup,
                    self.medusa_config,
                    self.tmp_dir,
                    None,
                    seed_target,
                    False,
                    False,
                    None,
                    bypass_checks=True,
                    version_target="4.0.0",
                    ignore_racks=True)

                target_tokenmap = json.loads(f_target.read())
                restore_job._populate_ringmap(tokenmap, target_tokenmap)
                assert restore_job.use_sstableloader is False

        assert restore_job.host_map["node4.mydomain.net"]['source'] == ["node1.mydomain.net"]
        assert restore_job.host_map["node5.mydomain.net"]['source'] == ["node2.mydomain.net"]
        assert restore_job.host_map["node6.mydomain.net"]['source'] == ["node3.mydomain.net"]

    # Test that we can't restore the cluster if the source and target topology have different sizes
    def test_populate_tokenmap_ignore_racks_fail(self):
        node_backups = list()
        node_backups.append(Mock())
        with open("tests/resources/restore_cluster_tokenmap_ignore_racks.json", 'r') as f:
            with open("tests/resources/restore_cluster_tokenmap_ignore_racks_fail.json", 'r') as f_target:
                tokenmap = json.loads(f.read())
                cluster_backup = MagicMock()
                restore_job = RestoreJob(
                    cluster_backup,
                    self.medusa_config,
                    self.tmp_dir,
                    None,
                    "node1.mydomain.net",
                    False,
                    False,
                    None,
                    bypass_checks=True,
                    version_target="4.0.0",
                    ignore_racks=True
                )

                target_tokenmap = json.loads(f_target.read())
                restore_job._populate_ringmap(tokenmap, target_tokenmap)
                # topologies are different, which forces the use of the sstableloader
                assert restore_job.use_sstableloader is True

    # Test that we can't restore the cluster if the source and target topology have different tokens
    def test_populate_tokenmap_fail_tokens(self):
        node_backups = list()
        node_backups.append(Mock())
        with open("tests/resources/restore_cluster_tokenmap.json", 'r') as f:
            with open("tests/resources/restore_cluster_tokenmap.fail_tokens.json", 'r') as f_target:
                tokenmap = json.loads(f.read())
                cluster_backup = MagicMock()
                restore_job = RestoreJob(
                    cluster_backup, self.medusa_config, self.tmp_dir, None, "node1.mydomain.net", False, False, None,
                    version_target="4.0.0"
                )

                target_tokenmap = json.loads(f_target.read())
                restore_job._populate_ringmap(tokenmap, target_tokenmap)
                # topologies are different, which forces the use of the sstableloader
                assert restore_job.use_sstableloader is True

    def test_populate_ringmap_catches_mismatching_tokens_when_using_vnodes(self):
        node_backups = list()
        node_backups.append(Mock())
        with open("tests/resources/restore_cluster_tokenmap_vnodes.json", 'r') as f:
            with open("tests/resources/restore_cluster_tokenmap_vnodes_target_fail.json", 'r') as f_target:
                tokenmap = json.loads(f.read())
                cluster_backup = MagicMock()
                restore_job = RestoreJob(
                    cluster_backup, self.medusa_config, self.tmp_dir, None, "node1.mydomain.net", False, False, None,
                    version_target="4.0.0")
                target_tokenmap = json.loads(f_target.read())
                restore_job._populate_ringmap(tokenmap, target_tokenmap)
                # topologies are different, which forces the use of the sstableloader
                assert restore_job.use_sstableloader is True

    def test_expand_repeatable_option(self):
        option, values = 'keyspace', {}
        result = expand_repeatable_option(option, values)
        assert result == ''

        option, values = 'keyspace', {'k1'}
        result = expand_repeatable_option(option, values)
        assert result == '--keyspace k1'

        option, values = 'keyspace', {'k1', 'k2'}
        result = expand_repeatable_option(option, sorted(list(values)))
        assert result == '--keyspace k1 --keyspace k2'

    def test_restore_is_in_place_no_diff(self):
        node_backups = list()
        node_backups.append(Mock())
        with open("tests/resources/restore_cluster_tokenmap.json", 'r') as f:
            cluster_backup = Mock()
            tokenmap_content = f.read()
            tokenmap = json.loads(tokenmap_content)
            backup_tokenmap = json.loads(tokenmap_content)
            cluster_backup.tokenmap.return_value = tokenmap
            restore_job = RestoreJob(cluster_backup, self.medusa_config, self.tmp_dir, None, None, False, False, None,
                                     version_target="4.0.0")
            in_place = restore_job._is_restore_in_place(tokenmap, backup_tokenmap)
            assert in_place

    def test_restore_is_in_place_one_diff(self):
        node_backups = list()
        node_backups.append(Mock())
        with open("tests/resources/restore_cluster_tokenmap.json", 'r') as f:
            with open("tests/resources/restore_cluster_tokenmap.one_changed.json", 'r') as f2:
                cluster_backup = Mock()
                tokenmap = json.loads(f2.read())
                backup_tokenmap = json.loads(f.read())
                cluster_backup.tokenmap.return_value = tokenmap
                restore_job = RestoreJob(cluster_backup, self.medusa_config, self.tmp_dir, None, None, False, False,
                                         None, version_target="4.0.0")
                in_place = restore_job._is_restore_in_place(tokenmap, backup_tokenmap)
                assert in_place

    def test_restore_is_not_in_place(self):
        node_backups = list()
        node_backups.append(Mock())
        with open("tests/resources/restore_cluster_tokenmap.json", 'r') as f:
            with open("tests/resources/restore_cluster_tokenmap.target.json", 'r') as f2:
                cluster_backup = Mock()
                tokenmap = json.loads(f2.read())
                backup_tokenmap = json.loads(f.read())
                cluster_backup.tokenmap.return_value = tokenmap
                restore_job = RestoreJob(cluster_backup, self.medusa_config, self.tmp_dir, None, None, False, False,
                                         None, version_target="4.0.0")

                in_place = restore_job._is_restore_in_place(tokenmap, backup_tokenmap)
                assert not in_place

    def test_cmd_no_config_specified(self):
        """Ensure that command line is OK when default config file should be used"""
        cmd = self.default_restore_job._build_restore_cmd()
        assert '--config-file' not in cmd

    def test_cmd_with_custom_config_path(self):
        """Ensure that custom config file is honored during a restore"""
        config = MedusaConfig(
            file_path=pathlib.Path('/custom/path/to/medusa.ini'),
            storage=_namedtuple_from_dict(StorageConfig, self.config['storage']),
            monitoring={},
            cassandra=_namedtuple_from_dict(CassandraConfig, self.config['cassandra']),
            ssh=None,
            checks=None,
            logging=None,
            grpc=_namedtuple_from_dict(GrpcConfig, self.config['grpc']),
            kubernetes=_namedtuple_from_dict(KubernetesConfig, self.config['kubernetes']),
        )
        restore_job = RestoreJob(Mock(), config, self.tmp_dir, None, None, False, False, None)
        cmd = restore_job._build_restore_cmd()
        assert '--config-file /custom/path/to/medusa.ini' in cmd

    def test_build_restore_command_default(self):
        """Ensure that a restore uses sudo by default"""
        cmd = self.default_restore_job._build_restore_cmd()
        # sudo is enabled by default
        assert evaluate_boolean(self.medusa_config.cassandra.use_sudo)
        # Ensure that Kubernetes mode is not enabled in default test config
        assert not evaluate_boolean(self.medusa_config.kubernetes.enabled if self.medusa_config.kubernetes else False)
        assert 'sudo' in cmd

    def test_build_restore_command_without_sudo(self):
        """Ensure that a restore can be done without using sudo"""
        config = self._build_config_parser()
        config['cassandra']['use_sudo'] = 'False'

        medusa_config = MedusaConfig(
            file_path=None,
            storage=_namedtuple_from_dict(StorageConfig, config['storage']),
            monitoring={},
            cassandra=_namedtuple_from_dict(CassandraConfig, config['cassandra']),
            ssh=None,
            checks=None,
            logging=None,
            grpc=_namedtuple_from_dict(GrpcConfig, config['grpc']),
            kubernetes=_namedtuple_from_dict(KubernetesConfig, config['kubernetes']),
        )
        restore_job = RestoreJob(Mock(), medusa_config, self.tmp_dir, None, None, False, False, None)
        cmd = restore_job._build_restore_cmd()
        assert not evaluate_boolean(medusa_config.cassandra.use_sudo)
        assert 'sudo' not in cmd, 'command line should not contain sudo when use_sudo is explicitly set to False'

    def test_build_restore_command_kubernetes(self):
        """Ensure Kubernetes mode does not generate a command line with sudo"""
        medusa_config_file = pathlib.Path(__file__).parent / "resources/config/medusa-kubernetes.ini"
        cassandra_yaml = pathlib.Path(__file__).parent / "resources/config/cassandra.yaml"
        args = {'config_file': str(cassandra_yaml)}
        config = parse_config(args, medusa_config_file)

        medusa_config = MedusaConfig(
            file_path=medusa_config_file,
            storage=_namedtuple_from_dict(StorageConfig, config['storage']),
            monitoring={},
            cassandra=_namedtuple_from_dict(CassandraConfig, config['cassandra']),
            ssh=None,
            checks=None,
            logging=None,
            grpc=_namedtuple_from_dict(GrpcConfig, config['grpc']),
            kubernetes=_namedtuple_from_dict(KubernetesConfig, config['kubernetes']),
        )
        restore_job = RestoreJob(Mock(), medusa_config, self.tmp_dir, None, None, False, False, None)
        cmd = restore_job._build_restore_cmd()
        assert evaluate_boolean(medusa_config.kubernetes.enabled if medusa_config.kubernetes else False)
        assert 'sudo' not in cmd, 'Kubernetes mode should not generate command line with sudo'
        assert str(medusa_config_file) in cmd

    def test_create_or_recreate_schema_objects(self):
        session = CqlSession(MagicMock())
        session.execute = Mock()
        session._session.cluster.metadata.keyspaces = {}

        # Simplified schema as created by `parse_schema`
        schema = {
            "tlp_stress2": {
                "create_statement": "CREATE KEYSPACE tlp_stress2",
                "indices": {
                    "value_index": "CREATE INDEX value_index ON tlp_stress2.random_access (value) ..."
                },
                "materialized_views": {
                    "random_access_by_value": "CREATE MATERIALIZED VIEW tlp_stress2.random_access_by_value ..."
                },
                "tables": {
                    "random_access": "CREATE TABLE tlp_stress2.random_access ..."
                },
                "uda": {},
                "udt": {
                    "custom_type": "CREATE TYPE tlp_stress2.custom_type ( id int, value1 text, value2 text ) ...",
                    "custom_type2": "CREATE TYPE tlp_stress2.custom_type2 ( id int, value1 text, value2 text ) ...",
                },
            }
        }

        self.default_restore_job._create_or_recreate_schema_objects(session, "tlp_stress2", schema["tlp_stress2"])

        calls = [
            call('CREATE KEYSPACE tlp_stress2'),
            call('DROP MATERIALIZED VIEW IF EXISTS tlp_stress2.random_access_by_value'),
            call('DROP TABLE IF EXISTS tlp_stress2.random_access'),
            call('DROP TYPE IF EXISTS tlp_stress2.custom_type2'),
            call('DROP TYPE IF EXISTS tlp_stress2.custom_type'),
            call('CREATE TYPE tlp_stress2.custom_type ( id int, value1 text, value2 text ) ...'),
            call('CREATE TYPE tlp_stress2.custom_type2 ( id int, value1 text, value2 text ) ...'),
            call('CREATE TABLE tlp_stress2.random_access ...'),
            call('CREATE INDEX value_index ON tlp_stress2.random_access (value) ...'),
            call('CREATE MATERIALIZED VIEW tlp_stress2.random_access_by_value ...')
        ]

        session.execute.assert_has_calls(calls)

    def test_recreate_nested_udts(self):
        """A type can only be dropped once no other type uses it, and only be created once the types it uses exist"""
        session = CqlSession(MagicMock())
        session.execute = Mock()
        session._session.cluster.metadata.keyspaces = {"ks": Mock()}

        # the driver exports a type after the types it uses, `parse_schema` keeps that order
        schema = {
            "create_statement": "CREATE KEYSPACE ks",
            "indices": {},
            "materialized_views": {},
            "tables": {},
            "uda": {},
            "udt": {
                "page": "CREATE TYPE ks.page ( id int )",
                "field": "CREATE TYPE ks.field ( id int, page frozen<page> )",
                "answer": "CREATE TYPE ks.answer ( field frozen<field> )",
            },
        }

        self.default_restore_job._create_or_recreate_schema_objects(session, "ks", schema)

        assert session.execute.call_args_list == [
            call('DROP TYPE IF EXISTS ks.answer'),
            call('DROP TYPE IF EXISTS ks.field'),
            call('DROP TYPE IF EXISTS ks.page'),
            call('CREATE TYPE ks.page ( id int )'),
            call('CREATE TYPE ks.field ( id int, page frozen<page> )'),
            call('CREATE TYPE ks.answer ( field frozen<field> )'),
        ]


if __name__ == '__main__':
    unittest.main()
