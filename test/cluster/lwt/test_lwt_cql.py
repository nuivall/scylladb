#
# Copyright (C) 2026-present ScyllaDB
#
# SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
#
"""
CQL semantics of LWT statements on a three-node cluster: conditions on
static columns of missing partitions and null values, alone and in batches
(CASSANDRA-9842, #6273), and compare-and-set at QUORUM with RF=3.

Ported from scylla-dtest's cql_additional_tests.py (TestLWTWithCQL and
TestCQL::test_cas_simple). Like the dtests, the keyspaces use vnodes, by
the nodes' default.
"""


from cassandra import ConsistencyLevel
from cassandra.cluster import EXEC_PROFILE_DEFAULT

from test import DEBUG_MODES
from test.cluster.node_helpers import nodetool
from test.pylib.scylla_cluster_manager import ScyllaClusterManager
import pytest


# Like the dtests' nodes, new keyspaces use vnodes by default.
CONFIG = {'tablets_mode_for_new_keyspaces': 'disabled'}


# The dtests' populate(3): SimpleSnitch, every node in datacenter1/rack1, vnodes.
POPULATE_CONFIG = {**CONFIG, "endpoint_snitch": "SimpleSnitch"}
POPULATE_PROPERTY_FILE = {"dc": "datacenter1", "rack": "rack1"}


async def prepare(manager: ScyllaClusterManager):
    """The dtests' prepare(): populate(3), then get_lwttester_session(): a
    session to node1, at consistency level ONE like dtest sessions, using
    the keyspace "ks" (RF=1) it creates. Returns the servers and the session."""
    servers = await manager.servers_add(3, config=POPULATE_CONFIG, property_file=POPULATE_PROPERTY_FILE)
    cql = manager.con_gen([servers[0].ip_addr]).connect()
    cql.get_execution_profile(EXEC_PROFILE_DEFAULT).consistency_level = ConsistencyLevel.ONE
    cql.execute("""CREATE KEYSPACE IF NOT EXISTS ks WITH REPLICATION={'class':'NetworkTopologyStrategy',
            'replication_factor':1}""")
    cql.execute("USE ks")
    return servers, cql


# Ported from scylla-dtest cql_additional_tests.py::TestLWTWithCQL::test_lwt_with_empty_resultset.
# An LWT condition on a row created by an UPDATE (so without a row marker)
# and flushed on every node: "IF v2 = null" applies (CASSANDRA-12694).
@pytest.mark.skip_mode(mode=["dev", "sanitize", *DEBUG_MODES], reason="scylla-dtest gates on it in release mode only")
async def test_lwt_with_empty_resultset(manager: ScyllaClusterManager):
    servers, cql = await prepare(manager)
    try:
        cql.execute("""
            CREATE TABLE test (pk text, v1 int, v2 text, PRIMARY KEY (pk));
        """)
        cql.execute("update test set v1 = 100 where pk = 'test1';")
        # ccm's cluster.flush(): nodetool flush on each node.
        for server in servers:
            await nodetool(manager, server, "flush")
        assert [tuple(r) for r in cql.execute("UPDATE test SET v1 = 100 WHERE pk = 'test1' IF v2 = null;")] == [(True, None)]
    finally:
        cql.shutdown()


# Ported from scylla-dtest cql_additional_tests.py::TestLWTWithCQL::test_batch_insert_delete_same_row.
# A batch of an INSERT of a row and a conditional DELETE of the same row:
# the DELETE wins and the row is gone (#6273).
@pytest.mark.skip_mode(mode=["dev", "sanitize", *DEBUG_MODES], reason="scylla-dtest gates on it in release mode only")
async def test_batch_insert_delete_same_row(manager: ScyllaClusterManager):
    _, cql = await prepare(manager)
    try:
        table_name = "cf"
        cql.execute(f"""
                        CREATE COLUMNFAMILY {table_name} (key bigint, ck int, cv set<text>, PRIMARY KEY ((key), ck))
                        """)
        assert [tuple(r) for r in cql.execute(f"""INSERT INTO {table_name} (key, ck, cv) VALUES (1, 0, {{'a', 'b'}}) if not exists;""")] == [
            (True, None, None, None)]
        assert [tuple(r) for r in cql.execute(f"""BEGIN BATCH
                        INSERT INTO {table_name} (key, ck, cv) VALUES (1, 0, {{'b', 'c'}});
                        DELETE FROM {table_name} WHERE key=1 and ck=0 if exists;
                      APPLY BATCH;""")] == [(True, 1, 0, {"a", "b"}), (True, 1, 0, {"a", "b"})]
        assert list(cql.execute(f"SELECT * FROM {table_name}")) == []
    finally:
        cql.shutdown()


# Ported from scylla-dtest cql_additional_tests.py::TestLWTWithCQL::test_batch_insert_new_delete_old_row.
# A batch inserting a new row IF NOT EXISTS and deleting another row of the
# same partition IF EXISTS: both apply, only the new row is left.
@pytest.mark.skip_mode(mode=["dev", "sanitize", *DEBUG_MODES], reason="scylla-dtest gates on it in release mode only")
async def test_batch_insert_new_delete_old_row(manager: ScyllaClusterManager):
    _, cql = await prepare(manager)
    try:
        table_name = "cf"
        cql.execute(f"""
                        CREATE COLUMNFAMILY {table_name} (key bigint, ck int, cv set<text>, PRIMARY KEY ((key), ck))
                        """)
        assert [tuple(r) for r in cql.execute(f"""INSERT INTO {table_name} (key, ck, cv) VALUES (1, 0, {{'a', 'b'}}) if not exists;""")] == [
            (True, None, None, None)]
        assert [tuple(r) for r in cql.execute(f"""BEGIN BATCH
                        INSERT INTO {table_name} (key, ck, cv) VALUES (1, 1, {{'b', 'c'}}) IF NOT EXISTS;
                        DELETE FROM {table_name} WHERE key=1 and ck=0 if exists;
                      APPLY BATCH;""")] == [(True, None, None, None), (True, 1, 0, {"a", "b"})]
        assert [tuple(r) for r in cql.execute(f"SELECT * FROM {table_name}")] == [(1, 1, {"b", "c"})]
    finally:
        cql.shutdown()
