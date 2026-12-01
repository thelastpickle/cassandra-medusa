# -*- coding: utf-8 -*-
# Copyright 2018 Spotify AB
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
import json
import logging
import operator

from medusa.storage.node_backup import ManifestNotFoundError


class ClusterBackup(object):

    def __init__(self, name, node_backups):
        self._name = name
        node_backups = list(node_backups)
        self._first_nodebackup = next(iter(node_backups))
        self.node_backups = {node_backup.fqdn: node_backup for node_backup in node_backups}
        # Cached values
        self._tokenmap = None
        self._schema = None

    def __repr__(self):
        return 'ClusterBackup(name={0.name})'.format(self)

    @property
    def name(self):
        return self._name

    @property
    def started(self):
        return min(map(operator.attrgetter('started'), self.expected_node_backups()))

    @property
    def finished(self):
        if any(self.missing_nodes()):
            return None

        finished_timestamps = list(map(operator.attrgetter('finished'), self.expected_node_backups()))
        if finished_timestamps and all(finished_timestamps):
            return max(finished_timestamps)
        else:
            return None

    def _snapshot_times(self):
        snapshot_times = (node_backup.snapshot_time for node_backup in self.node_backups.values())
        return [snapshot_time for snapshot_time in snapshot_times if snapshot_time is not None]

    @property
    def min_snapshot_time(self):
        snapshot_times = self._snapshot_times()
        return min(snapshot_times) if snapshot_times else None

    @property
    def max_snapshot_time(self):
        snapshot_times = self._snapshot_times()
        return max(snapshot_times) if snapshot_times else None

    @property
    def tokenmap(self):
        if self._tokenmap is None:
            self._tokenmap = json.loads(self._first_nodebackup.tokenmap)
        return self._tokenmap

    @property
    def schema(self):
        if self._schema is None:
            self._schema = self._first_nodebackup.schema
        return self._schema

    @property
    def backup_type(self):
        return "differential" if self._first_nodebackup.is_differential else "full"

    def is_complete(self):
        expected_node_backups = self.expected_node_backups()
        return not self.missing_nodes() and bool(expected_node_backups) \
            and all(map(operator.attrgetter('finished'), expected_node_backups))

    def missing_nodes(self):
        return set(self.tokenmap.keys()) - set(self.node_backups.keys())

    def expected_node_backups(self):
        return [self.node_backups[fqdn]
                for fqdn in self.tokenmap
                if fqdn in self.node_backups]

    def complete_nodes(self):
        return [node_backup
                for node_backup in self.expected_node_backups()
                if node_backup.finished]

    def incomplete_nodes(self):
        return [node_backup
                for node_backup in self.expected_node_backups()
                if node_backup.finished is None]

    def size(self):
        return sum(
            self._node_stats(node_backup)[0]
            for node_backup in self.expected_node_backups()
            if node_backup.finished
        )

    def num_objects(self):
        return sum(
            self._node_stats(node_backup)[1]
            for node_backup in self.expected_node_backups()
            if node_backup.finished
        )

    @staticmethod
    def _node_stats(node_backup):
        # A finished node whose manifest vanished (purge in flight, partial delete) must not fail the whole
        # listing; it is skipped with a warning. NodeBackup itself still raises, so the backup path stays strict.
        try:
            return node_backup.manifest_stats()
        except ManifestNotFoundError as e:
            logging.warning('{}; not counted in the cluster backup stats'.format(e))
            return 0, 0

    def to_json_dict(self):
        nodes_list = []
        incomplete_nodes_list = []
        total_size = 0
        total_objects = 0
        for node_backup in self.node_backups.values():
            node_dict = {
                'fqdn': node_backup.fqdn,
                'started': node_backup.started,
                'finished': node_backup.finished,
                'server_type': node_backup.server_type,
                'release_version': node_backup.release_version
            }
            if node_backup.finished:
                node_size, node_objects = self._node_stats(node_backup)
                node_dict['size'] = node_size
                node_dict['num_objects'] = node_objects
                nodes_list.append(node_dict)
                total_size += node_size
                total_objects += node_objects
            else:
                node_dict['size'] = 0
                node_dict['num_objects'] = 0
                incomplete_nodes_list.append(node_dict)
        missing_nodes = self.missing_nodes()
        return {
            'name': self.name,
            'started': self.started,
            'finished': self.finished,
            'backup_type': self.backup_type,
            'size': total_size,
            'num_objects': total_objects,
            'completed_nodes': len(nodes_list),
            'nodes': nodes_list,
            'incomplete_nodes': len(incomplete_nodes_list),
            'incomplete_nodes_list': incomplete_nodes_list,
            'missing_nodes': len(missing_nodes),
            'missing_nodes_list': list(missing_nodes)
        }
