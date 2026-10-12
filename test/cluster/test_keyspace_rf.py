#
# Copyright (C) 2025-present ScyllaDB
#
# SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
#
import pytest
import logging
from collections import defaultdict

from cassandra import ConsistencyLevel
from cassandra.cluster import EXEC_PROFILE_DEFAULT
from cassandra.policies import WhiteListRoundRobinPolicy
from cassandra.protocol import ConfigurationException

from test import DEBUG_MODES
from test.pylib.scylla_cluster_manager import ScyllaClusterManager
from test.pylib.internal_types import ServerUpState
from test.cluster.util import create_new_test_keyspace, get_replication, get_replica_count, stop_servers_gracefully


@pytest.mark.parametrize("tablets_enabled", [True, False])
@pytest.mark.parametrize("rf_rack_valid_keyspaces", [False, True])
async def test_create_keyspace_with_default_replication_factor(manager: ScyllaClusterManager, tablets_enabled: bool, rf_rack_valid_keyspaces: bool, build_mode):
    def get_pf(dc: str, rack: str) -> dict:
        return {'dc': dc, 'rack': rack}

    normal_cfg = {
        'tablets_mode_for_new_keyspaces': 'enabled' if tablets_enabled else 'disabled',
        'rf_rack_valid_keyspaces': rf_rack_valid_keyspaces
    }
    zero_token_cfg = normal_cfg | {'join_ring': False}

    expected_rf = defaultdict(set)

    logging.info("Adding the dc1/r1/s1 server")
    server = await manager.server_add(config=normal_cfg, property_file=get_pf("dc1", "r1"))

    logging.info("Adding dc1/rz rack server as zero-token")
    await manager.server_add(
        config=zero_token_cfg,
        property_file=get_pf("dc1", "rz"),
        expected_server_up_state=ServerUpState.CQL_ALTERNATOR_CONNECTED,
        connect_driver=True,
    )

    logging.info("Adding dc1/r2 rack server")
    await manager.server_add(config=normal_cfg, property_file=get_pf("dc1", "r2"))

    expected_rf["dc1"] = {"r1", "r2"}

    logging.info("Adding dc2/r1 rack server")
    await manager.server_add(config=normal_cfg, property_file=get_pf("dc2", "r1"))

    logging.info("Adding dc2/r2 rack server")
    await manager.server_add(config=normal_cfg, property_file=get_pf("dc2", "r2"))

    expected_rf["dc2"] = {"r1", "r2"}

    if build_mode not in DEBUG_MODES:
        logging.info("Adding dc2/r3 rack server")
        await manager.server_add(config=normal_cfg, property_file=get_pf("dc2", "r3"))

        logging.info("Adding dc2/r4 rack server")
        await manager.server_add(config=normal_cfg, property_file=get_pf("dc2", "r4"))

        expected_rf["dc2"] |= {"r3", "r4"}

    if rf_rack_valid_keyspaces == False:
        logging.info("Adding dc3/rz1 rack server as zero-token")
        await manager.server_add(
            config=zero_token_cfg,
            property_file=get_pf("dc3", "rz"),
            expected_server_up_state=ServerUpState.CQL_ALTERNATOR_CONNECTED,
            connect_driver=True,
        )

        logging.info("Adding dc3/rz2 rack server as zero-token")
        await manager.server_add(
            config=zero_token_cfg,
            property_file=get_pf("dc3", "r2"),
            expected_server_up_state=ServerUpState.CQL_ALTERNATOR_CONNECTED,
            connect_driver=True,
        )

    def verify_rf(cql, ks_name: str):
        rep = get_replication(cql, ks_name)
        assert len(rep) == 3
        assert rep['class'] == 'org.apache.cassandra.locator.NetworkTopologyStrategy'

        def verify_dc_rf(dc: str):
            assert get_replica_count(rep[dc]) == len(expected_rf[dc])
            if tablets_enabled and rf_rack_valid_keyspaces:
                assert set(rep[dc]) == expected_rf[dc]

        verify_dc_rf('dc1')
        verify_dc_rf('dc2')

    cql = manager.con_gen([server.ip_addr], 9042, False,
                        load_balancing_policy=WhiteListRoundRobinPolicy([server.ip_addr])).connect()

    logging.info("Create NetworkTopologyStrategy keyspace with default replication factor")
    ks_name = await create_new_test_keyspace(cql, f"""WITH replication =
                                                {{'class': 'NetworkTopologyStrategy'}}
                                                AND tablets = {{ 'enabled': {str(tablets_enabled).lower()} }}""")
    verify_rf(cql, ks_name)

    logging.info("Try to create SimpleStrategy keyspace with default replication factor")
    with pytest.raises(ConfigurationException, match="SimpleStrategy requires a replication_factor strategy option."):
        await create_new_test_keyspace(cql, f"""WITH replication =
                                                {{'class': 'SimpleStrategy'}}
                                                AND tablets = {{ 'enabled': {str(tablets_enabled).lower()} }}""")

    logging.info("Create keyspace with default replication options")
    ks_name = await create_new_test_keyspace(cql, f"""WITH replication =
                                                {{}}
                                                AND tablets = {{ 'enabled': {str(tablets_enabled).lower()} }}""")
    verify_rf(cql, ks_name)


# The dtests below run on vnodes, with Scylla's default (off) for
# rf_rack_valid_keyspaces, which test.py turns on.
DTEST_CONFIG = {"tablets_mode_for_new_keyspaces": "disabled", "rf_rack_valid_keyspaces": False}
NTS = "org.apache.cassandra.locator.NetworkTopologyStrategy"


@pytest.fixture
async def stop_nodes_gracefully(manager: ScyllaClusterManager):
    """Like the dtests' teardown, stop the nodes gracefully at the end of
    the test: shutdown flushes the memtables and closes the sstables."""
    yield
    await stop_servers_gracefully(manager)


def connect(manager: ScyllaClusterManager, server):
    """A session to the node, like the dtests' patient_cql_connection():
    statements default to consistency level ONE."""
    cql = manager.con_gen([server.ip_addr]).connect()
    cql.get_execution_profile(EXEC_PROFILE_DEFAULT).consistency_level = ConsistencyLevel.ONE
    return cql


def create_ks(cql, name, rf, replication_class="NetworkTopologyStrategy", tablets=None):
    """Like the dtests' create_ks(): an int rf is the replication_factor
    option, a dict gives the factor per DC."""
    if isinstance(rf, int):
        options = f"'class':'{replication_class}', 'replication_factor':{rf}"
    else:
        options = "'class':'NetworkTopologyStrategy', " + ", ".join(f"'{dc}':'{dc_rf}'" for dc, dc_rf in rf.items())
    query = f"CREATE KEYSPACE {name} WITH replication={{{options}}}"
    if tablets is not None:
        query += f" and tablets={{'initial':{tablets}}}" if tablets else " and tablets={'enabled':false}"
    cql.execute(query)
    cql.execute(f"USE {name}")


def replication(cql, ks):
    [row] = cql.execute(f"SELECT replication FROM system_schema.keyspaces WHERE keyspace_name = '{ks}'")
    return dict(row.replication)


def mk_replication(dcs):
    return {"class": NTS} | {dc: str(rf) for dc, rf in dcs.items()}


async def start_three_dcs(manager: ScyllaClusterManager):
    """One node in each of dc1, dc2 and dc3, all in rack1, like the dtests'
    populate([1, 1, 1]) and generate_cluster_topology(dc_num=3, dc_name_prefix="dc")."""
    servers = await manager.servers_add(3, config=DTEST_CONFIG,
                                        property_file=[{"dc": dc, "rack": "rack1"} for dc in ["dc1", "dc2", "dc3"]])
    return connect(manager, servers[0])


# Ported from scylla-dtest replication_test.py::TestRFAutoExpand::test_rf_expand.
# 'replication_factor' in NetworkTopologyStrategy options of CREATE KEYSPACE
# is expanded to every DC the cluster knows, without overriding the DCs given
# explicitly, and an ALTER KEYSPACE with it does not change existing factors.
@pytest.mark.skip_mode(mode=["dev", "sanitize", *DEBUG_MODES], reason="scylla-dtest gates on it in release mode only")
@pytest.mark.usefixtures("stop_nodes_gracefully")
async def test_rf_expand(manager: ScyllaClusterManager):
    cql = await start_three_dcs(manager)

    create_ks(cql, "test_simple", {"replication_factor": 1})
    # simple expansion to all dcs
    assert replication(cql, "test_simple") == mk_replication({"dc1": 1, "dc2": 1, "dc3": 1})

    create_ks(cql, "test_manual", {"replication_factor": 1, "dc3": 3})
    # expand, but respect factors specified manually
    assert replication(cql, "test_manual") == mk_replication({"dc1": 1, "dc2": 1, "dc3": 3})

    # expansion doesn't change existing replication factors
    cql.execute("ALTER KEYSPACE test_manual WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 2}")
    assert replication(cql, "test_manual") == mk_replication({"dc1": 1, "dc2": 1, "dc3": 3})
    cql.shutdown()


# Ported from scylla-dtest replication_test.py::TestRFAutoExpand::test_rf_expand_on_switch.
# Switching a keyspace from SimpleStrategy to NetworkTopologyStrategy without
# options keeps its RF in every DC; with explicit DCs only those are kept, and
# a later ALTER with 'replication_factor' only fills in the DCs not given.
@pytest.mark.skip_mode(mode=["dev", "sanitize", *DEBUG_MODES], reason="scylla-dtest gates on it in release mode only")
@pytest.mark.usefixtures("stop_nodes_gracefully")
async def test_rf_expand_on_switch(manager: ScyllaClusterManager):
    cql = await start_three_dcs(manager)

    create_ks(cql, "test_switch", 3, replication_class="SimpleStrategy")
    # expand when directly switching from SimpleStrategy to NetworkTopologyStrategy
    cql.execute("ALTER KEYSPACE test_switch WITH replication = {'class': 'NetworkTopologyStrategy'}")
    assert replication(cql, "test_switch") == mk_replication({"dc1": 3, "dc2": 3, "dc3": 3})

    create_ks(cql, "test_switch_2", 3, replication_class="SimpleStrategy", tablets=0)
    # don't expand when switching from SimpleStrategy to NTS with manually specified DCs
    cql.execute("ALTER KEYSPACE test_switch_2 WITH replication = {'class': 'NetworkTopologyStrategy', 'dc1': 2}")
    assert replication(cql, "test_switch_2") == mk_replication({"dc1": 2})
    # expand non-specified factors
    cql.execute("ALTER KEYSPACE test_switch_2 WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 3}")
    assert replication(cql, "test_switch_2") == mk_replication({"dc1": 2, "dc2": 3, "dc3": 3})

    # expand non-specified factors with NetworkTopologyStrategy
    create_ks(cql, "test_switch_3", {"dc1": 1})
    cql.execute("ALTER KEYSPACE test_switch_3 WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 3}")
    assert replication(cql, "test_switch_3") == mk_replication({"dc1": 1, "dc2": 3, "dc3": 3})
    cql.shutdown()
