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

import datetime
import logging
import shutil
import uuid

from medusa.storage import Storage

BEHAVE_DEBUG_ON_ERROR = True

# storage config of the last scenario that used a remote storage, used to delete everything in after_all
_remote_storage_config = None


def setup_debug_on_error(userdata):
    global BEHAVE_DEBUG_ON_ERROR
    BEHAVE_DEBUG_ON_ERROR = userdata.getbool("BEHAVE_DEBUG_ON_ERROR")


def before_all(context):
    if "cassandra-version" in context.config.userdata:
        context.cassandra_version = context.config.userdata["cassandra-version"]
    else:
        context.cassandra_version = "2.2.14"
    context.session = None
    context.storage_prefix_root = "{}-{}".format(datetime.datetime.now().isoformat(), uuid.uuid4())
    if not context.config.log_capture:
        logging.basicConfig(level=logging.DEBUG)
    setup_debug_on_error(context.config.userdata)


def after_step(context, step):
    if BEHAVE_DEBUG_ON_ERROR and step.status == "failed":
        # -- ENTER DEBUGGER: Zoom in on failure location.
        # NOTE: Use IPython debugger, same for pdb (basic python debugger).
        import ipdb
        ipdb.post_mortem(step.exc_traceback)


def before_scenario(context, scenario):
    # a fresh prefix per scenario saves deleting the previous scenario's objects, which is slow on remote storages
    context.storage_prefix = "{}-{}".format(context.storage_prefix_root, uuid.uuid4().hex[:8])
    if "skip-cassandra-2" in scenario.effective_tags and context.cassandra_version.startswith("2."):
        scenario.skip("Skipping scenario on Cassandra 2.x")


def after_scenario(context, scenario):
    global _remote_storage_config
    medusa_config = getattr(context, "medusa_config", None)
    if medusa_config is not None and medusa_config.storage.storage_provider != "local":
        _remote_storage_config = medusa_config.storage
    if "pitr" in scenario.effective_tags:
        _cleanup_pitr(context)


def _cleanup_pitr(context):
    """Stops the gRPC server (and with it the commitlog archiver) and removes the spool and staging directories."""
    grpc_server = getattr(context, "grpc_server", None)
    if grpc_server is not None:
        try:
            grpc_server.destroy()
        except Exception:
            logging.exception("Failed to stop the gRPC server of the PITR scenario")
        context.grpc_server = None

    paths = [
        getattr(context, "pitr_spool_dir", None),
        getattr(context, "pitr_staging_dir", None),
        getattr(context, "pitr_restore_ini_dir", None),
    ]
    for path in paths:
        if path is not None:
            shutil.rmtree(path, ignore_errors=True)


def after_all(context):
    """Deletes the objects of all scenarios; they all share the prefix root."""
    if _remote_storage_config is None:
        return
    try:
        with Storage(config=_remote_storage_config._replace(prefix=context.storage_prefix_root)) as storage:
            objects = storage.storage_driver.list_objects(context.storage_prefix_root)
            storage.delete_objects(objects, concurrent_transfers=64)
    except Exception:
        logging.exception("Failed to delete the objects of the integration tests from the storage")
