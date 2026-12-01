# -*- coding: utf-8 -*-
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

"""Stage commitlogs and configure Cassandra archiving in the restore init container."""

import json
import logging
import os
import shutil
import sys
import time
from pathlib import Path

from medusa.config import is_pitr_enabled
from medusa.pitr_utils import (
    download_commitlog_segments,
    find_commitlog_segments,
    find_next_backup,
    generate_commitlog_archiving_properties,
    get_pitr_target_timestamp_s,
)
from medusa.service.grpc.restore import configure_console_logging, create_config, get_pitr_mapping, resolve_node_address
from medusa.storage import Storage


LAST_RESTORE_DIR = Path("/var/lib/cassandra")


def load_restore_mapping():
    """Read the inline restore mapping shared by the shell and Python entrypoint."""
    mapping = json.loads(os.getenv("RESTORE_MAPPING", "{}"))
    if not isinstance(mapping, dict):
        raise ValueError("RESTORE_MAPPING must be a JSON object")
    return mapping


def pod_participates(mapping, pod_name):
    """Determine whether this pod is included in the restore."""
    return bool(mapping.get("in_place", True) or pod_name in mapping.get("host_map", {}))


def read_last_restore_key(path):
    """Read the key recorded by the shell, if a restore has completed."""
    path = Path(path).resolve()
    if path.parent != LAST_RESTORE_DIR.resolve():
        raise ValueError(f"Restore marker must be directly inside {LAST_RESTORE_DIR}")
    try:
        return path.read_text(encoding="utf-8").strip()
    except FileNotFoundError:
        return ""


def stage_commitlogs(config, source_address, backup_name):
    """Download the source node's commitlogs within the assigned backup's restore window."""
    with Storage(config=config.storage) as storage:
        base_backup = storage.get_node_backup(fqdn=source_address, name=backup_name)
        after_snapshot_time_s = base_backup.started
        next_backup = find_next_backup(storage, source_address, base_backup)
        if next_backup is None:
            upper_bound_s = time.time()
        else:
            grace_period_s = int(config.pitr.commitlog_restore_grace_period_seconds)
            upper_bound_s = next_backup.snapshot_time + grace_period_s

        segments = find_commitlog_segments(
            storage,
            config.storage.prefix,
            source_address,
            after_snapshot_time_s,
            upper_bound_s=upper_bound_s,
        )
        download_commitlog_segments(
            storage,
            segments,
            config.pitr.commitlog_staging_dir,
        )


def _clear_staging(staging_dir):
    try:
        shutil.rmtree(staging_dir)
    except FileNotFoundError:
        pass


def _clear_replay_settings(properties_path, staging_dir):
    """Blank Medusa's replay properties and remove their staged segments."""
    try:
        lines = properties_path.read_bytes().splitlines(keepends=True)
    except FileNotFoundError:
        return

    replay_keys = (b"restore_directories=", b"restore_command=", b"restore_point_in_time=")
    cleared = []
    for line in lines:
        key, separator, value = line.partition(b"=")
        if line.startswith(replay_keys) and value.strip():
            # Cassandra rejects a properties file with no entries.
            line = key + separator + b"\n"
        cleared.append(line)
    if cleared != lines:
        # Keep the replay settings until staging is clear so a failed cleanup can be retried.
        _clear_staging(staging_dir)
        properties_path.write_bytes(b"".join(cleared))


def main():
    """Prepare the local commitlogs and properties before Cassandra starts."""
    if len(sys.argv) < 2:
        logging.error("Usage: %s <config_file_path> [restore_key] [last_restore_file]", sys.argv[0])
        sys.exit(1)

    config_file_path = sys.argv[1]
    restore_key = sys.argv[2] if len(sys.argv) > 2 else os.getenv("RESTORE_KEY", "")
    last_restore_file = sys.argv[3] if len(sys.argv) > 3 else "/var/lib/cassandra/.last-restore"

    mapping = load_restore_mapping()
    pitr_mapping = get_pitr_mapping(mapping)
    config = create_config(config_file_path)
    configure_console_logging(config.logging)

    last_restore_value = read_last_restore_key(last_restore_file)
    is_pitr_restore = bool(
        pitr_mapping is not None
        and restore_key
        and last_restore_value != restore_key
        and pod_participates(mapping, os.getenv("POD_NAME"))
    )

    properties_path = Path(config.cassandra.config_file).parent / "commitlog_archiving.properties"
    staging_dir = Path(config.pitr.commitlog_staging_dir)
    archive_enabled = is_pitr_enabled(config)
    if not archive_enabled and not is_pitr_restore:
        _clear_replay_settings(properties_path, staging_dir)
        logging.info("PITR archiving is disabled and no restore is pending")
        return

    if is_pitr_restore:
        target_timestamp_s = get_pitr_target_timestamp_s(pitr_mapping)
        source_address = resolve_node_address(mapping, config)
        backup_name = pitr_mapping["node_backups"][source_address]

    _clear_staging(staging_dir)
    staging_dir.mkdir(parents=True)
    # Cassandra runs restore_command (/bin/mv) as its own uid and has to unlink the staged segments from this
    # directory, which the init container may have created under a different uid.
    staging_dir.chmod(0o777)

    archive_command = None
    if archive_enabled:
        # Cassandra needs a writable spool before the sidecar starts so it can archive the first segment.
        spool_dir = Path(config.pitr.commitlog_spool_dir)
        spool_dir.mkdir(parents=True, exist_ok=True)
        spool_dir.chmod(0o777)
        archive_command = f"/bin/ln %path {config.pitr.commitlog_spool_dir}/%name"
    if is_pitr_restore:
        stage_commitlogs(config, source_address, backup_name)

        properties = generate_commitlog_archiving_properties(
            archive_command=archive_command,
            restore_directories=config.pitr.commitlog_staging_dir,
            target_timestamp_s=target_timestamp_s,
        )
    else:
        properties = generate_commitlog_archiving_properties(
            archive_command=archive_command,
        )

    properties_path.write_text(properties, encoding="utf-8")


if __name__ == '__main__':
    main()
