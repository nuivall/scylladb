#
# Copyright (C) 2026-present ScyllaDB
#
# SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
#
"""
Administration of nodes of their own over REST, nodetool, system tables and
scylla.yaml: node uptime across a restart, dropping the sstable caches,
system.protocol_servers, system.snapshots and system.runtime_info, and live
updates of compaction_enforce_min_threshold by re-reading scylla.yaml.

Ported from scylla-dtest. Like the dtests' nodes, the nodes use vnodes (256
per node), and are stopped gracefully at the end of each test, as the
dtests' teardown did.
"""

import asyncio
import logging

import pytest

from test import DEBUG_MODES
from test.pylib.scylla_cluster_manager import ScyllaClusterManager

logger = logging.getLogger(__name__)

# Like the dtests' nodes, new keyspaces use vnodes by default, 256 per node.
CONFIG = {'tablets_mode_for_new_keyspaces': 'disabled', 'num_tokens': 256}
# ccm's populate(n): every node in datacenter1/rack1 of the SimpleSnitch.
SIMPLE_SNITCH = {'endpoint_snitch': 'SimpleSnitch'}


############################################################################
# Ported from rest_api_tests.py.

async def uptime_ms(manager: ScyllaClusterManager, server) -> int:
    return int(await manager.api.client.get_text("/system/uptime_ms", host=server.ip_addr))


# Three seconds after two nodes started, the first one is restarted: its
# /system/uptime_ms is more than 3 s lower than the other node's.
@pytest.mark.skip_mode(mode=["dev", "sanitize", *DEBUG_MODES], reason="scylla-dtest gates on it in release mode only")
async def test_compare_node_uptime(manager: ScyllaClusterManager):
    servers = await manager.servers_add(2, config=CONFIG)
    sleep_s = 3
    await asyncio.sleep(sleep_s)
    await manager.server_stop_gracefully(servers[0].server_id)
    await manager.server_start(servers[0].server_id)
    node1_uptime = await uptime_ms(manager, servers[0])
    node2_uptime = await uptime_ms(manager, servers[1])
    assert node2_uptime - node1_uptime > sleep_s * 1000, f"node1: {node1_uptime}, node2: {node2_uptime}"
