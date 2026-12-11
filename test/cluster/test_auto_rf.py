#
# Copyright (C) 2026-present ScyllaDB
#
# SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.1
#

import asyncio
import contextlib
import logging
import time

import pytest

from test.pylib.internal_types import ServerInfo
from test.pylib.rest_client import read_barrier
from test.pylib.scylla_cluster_manager import ScyllaClusterManager
from test.pylib.tablets import get_all_tablet_replicas
from test.pylib.util import wait_for
from test.cluster.tasks.task_manager_client import TaskManagerClient
from test.cluster.util import create_new_test_keyspace, parse_replication_options


logger = logging.getLogger(__name__)

AUDIT_KS = "audit"
SYSTEM_TRACES_KS = "system_traces"

# Cluster tests default new keyspaces to tablets (test_config.yaml), so the auto-RF keyspaces
# are created on tablets, with rack lists.
AUDIT_CFG = {"audit": "table"}
NO_AUDIT_CFG = {"audit": "none"}
VNODES_CFG = {"tablets_mode_for_new_keyspaces": "disabled"}


async def replication(cql, ks: str) -> dict[str, list[str]]:
    """
    The rack lists of `ks` per DC, each sorted: auto-RF appends racks, so their order means nothing.
    A DC with an empty rack list, which replicates nothing, is left out.
    """
    rows = await cql.run_async(f"SELECT replication, replication_v2 FROM system_schema.keyspaces WHERE keyspace_name='{ks}'")
    assert len(rows) == 1, f"Keyspace {ks} not found"
    options = parse_replication_options(rows[0].replication_v2 or rows[0].replication)
    options.pop("class", None)
    return {dc: sorted(racks) for dc, racks in options.items() if racks}


async def check_tablet_racks(manager: ScyllaClusterManager, servers: list[ServerInfo], ks: str, expected: dict[str, list[str]]) -> None:
    """Every tablet of every table of `ks` has exactly one replica in each rack of `expected`."""
    location = {}
    for s in servers:
        location[await manager.get_host_id(s.server_id)] = (s.datacenter, s.rack)
    expected_racks = sorted((dc, rack) for dc, racks in expected.items() for rack in racks)
    cql = manager.get_cql()
    tables = await cql.run_async(f"SELECT table_name FROM system_schema.tables WHERE keyspace_name='{ks}'")
    for t in tables:
        for tablet in await get_all_tablet_replicas(manager, servers[0], ks, t.table_name):
            racks = sorted(location[host] for host, _ in tablet.replicas)
            assert racks == expected_racks, f"{ks}.{t.table_name} tablet {tablet.last_token}: {racks} != {expected_racks}"


async def join_pending(cql, dc: str, rack: str) -> bool:
    """Whether a normal node of `dc`/`rack` has a join request which is not done yet."""
    rows = await cql.run_async("SELECT datacenter, rack, node_state, request_id FROM system.topology WHERE key = 'topology'")
    for r in rows:
        if r.datacenter == dc and r.rack == rack and r.node_state == "normal" and r.request_id:
            req = await cql.run_async(f"SELECT request_type, done FROM system.topology_requests WHERE id = {r.request_id}")
            if req and req[0].request_type == "join" and not req[0].done:
                return True
    return False


async def check_auto_rf(manager: ScyllaClusterManager, servers: list[ServerInfo], ks: str, expected: dict[str, list[str]]) -> None:
    # The driver may read the schema from any node; make each see the latest group0 state.
    for s in servers:
        await read_barrier(manager.api, s.ip_addr)
    actual = await replication(manager.get_cql(), ks)
    assert actual == expected, f"{ks}: {actual} != {expected}"
    await check_tablet_racks(manager, servers, ks, expected)


@pytest.mark.asyncio
async def test_auto_rf_expands_on_join(manager: ScyllaClusterManager):
    """
    A node which joins a new rack, in a DC audit and system_traces replicate to, adds the
    rack to both, and the join returns once that is done. Nodes which join a listed rack
    change nothing, and neither does a node of a DC the keyspaces do not replicate to:
    adding a DC takes ALTER KEYSPACE, after which its new racks are added too.
    """
    servers = [await manager.server_add(config=AUDIT_CFG, property_file={"dc": "dc1", "rack": "r1"})]
    racks = ["r1"]
    for ks in (AUDIT_KS, SYSTEM_TRACES_KS):
        await check_auto_rf(manager, servers, ks, {"dc1": racks})

    for rack in ("r2", "r3", "r4"):
        servers.append(await manager.server_add(config=AUDIT_CFG, property_file={"dc": "dc1", "rack": rack}))
        racks.append(rack)
        for ks in (AUDIT_KS, SYSTEM_TRACES_KS):
            await check_auto_rf(manager, servers, ks, {"dc1": racks})

    logger.info("A second node in a listed rack changes nothing")
    servers.append(await manager.server_add(config=AUDIT_CFG, property_file={"dc": "dc1", "rack": "r1"}))
    for ks in (AUDIT_KS, SYSTEM_TRACES_KS):
        await check_auto_rf(manager, servers, ks, {"dc1": racks})

    logger.info("A node in a new DC adds nothing")
    servers.append(await manager.server_add(config=AUDIT_CFG, property_file={"dc": "dc2", "rack": "r1"}))
    for ks in (AUDIT_KS, SYSTEM_TRACES_KS):
        await check_auto_rf(manager, servers, ks, {"dc1": racks})

    logger.info("Once ALTER KEYSPACE adds the DC, its new racks are added")
    cql = manager.get_cql()
    dc1 = ", ".join(f"'{r}'" for r in racks)
    for ks in (AUDIT_KS, SYSTEM_TRACES_KS):
        await cql.run_async(f"ALTER KEYSPACE {ks} WITH replication = {{'class': 'NetworkTopologyStrategy', 'dc1': [{dc1}], 'dc2': ['r1']}}")
    servers.append(await manager.server_add(config=AUDIT_CFG, property_file={"dc": "dc2", "rack": "r2"}))
    for ks in (AUDIT_KS, SYSTEM_TRACES_KS):
        await check_auto_rf(manager, servers, ks, {"dc1": racks, "dc2": ["r1", "r2"]})


@pytest.mark.asyncio
async def test_auto_rf_keyspace_created_on_existing_racks(manager: ScyllaClusterManager):
    """
    The audit keyspace, created by the first node which enables auditing, starts with
    every existing rack.
    """
    no_audit = NO_AUDIT_CFG
    servers = [await manager.server_add(config=no_audit, property_file={"dc": "dc1", "rack": rack}) for rack in ("r1", "r2", "r3")]
    servers.append(await manager.server_add(config=AUDIT_CFG, property_file={"dc": "dc1", "rack": "r4"}))
    await check_auto_rf(manager, servers, AUDIT_KS, {"dc1": ["r1", "r2", "r3", "r4"]})


@pytest.mark.asyncio
async def test_auto_rf_rack_removed_by_hand(manager: ScyllaClusterManager):
    """
    Removing a rack follows the usual procedure: drop it from every keyspace, the
    auto-RF ones included, then decommission its nodes. Nothing adds the rack back
    while its nodes are still there, and a node which joins a new rack later adds
    that rack.
    """
    servers = [await manager.server_add(config=AUDIT_CFG, property_file={"dc": "dc1", "rack": rack}) for rack in ("r1", "r2", "r3")]
    cql = manager.get_cql()
    ks = await create_new_test_keyspace(cql, "WITH replication = {'class': 'NetworkTopologyStrategy', 'dc1': ['r1', 'r2', 'r3']}")
    await cql.run_async(f"CREATE TABLE {ks}.t (pk int PRIMARY KEY, v int)")
    await check_auto_rf(manager, servers, AUDIT_KS, {"dc1": ["r1", "r2", "r3"]})
    await check_auto_rf(manager, servers, SYSTEM_TRACES_KS, {"dc1": ["r1", "r2", "r3"]})

    logger.info("Drop r2 from every keyspace which lists it")
    for name, racks in ((ks, "['r1', 'r3']"), (AUDIT_KS, "['r1', 'r3']"), (SYSTEM_TRACES_KS, "['r1', 'r3']")):
        await cql.run_async(f"ALTER KEYSPACE {name} WITH replication = {{'class': 'NetworkTopologyStrategy', 'dc1': {racks}}}")

    logger.info("A node joining a listed rack does not add r2 back")
    servers.append(await manager.server_add(config=AUDIT_CFG, property_file={"dc": "dc1", "rack": "r1"}))
    await check_auto_rf(manager, servers, AUDIT_KS, {"dc1": ["r1", "r3"]})
    await check_auto_rf(manager, servers, SYSTEM_TRACES_KS, {"dc1": ["r1", "r3"]})

    logger.info("Decommission r2's node")
    r2 = next(s for s in servers if s.rack == "r2")
    await manager.decommission_node(r2.server_id)
    servers.remove(r2)

    logger.info("A node joining a new rack adds it to both keyspaces")
    servers.append(await manager.server_add(config=AUDIT_CFG, property_file={"dc": "dc1", "rack": "r4"}))
    await check_auto_rf(manager, servers, AUDIT_KS, {"dc1": ["r1", "r3", "r4"]})
    await check_auto_rf(manager, servers, SYSTEM_TRACES_KS, {"dc1": ["r1", "r3", "r4"]})


@pytest.mark.asyncio
async def test_auto_rf_keyspace_creation_skips_a_dc_without_token_owners(manager: ScyllaClusterManager):
    """
    A DC made of zero-token nodes only (an arbiter DC) cannot host replicas, and a
    tablets keyspace which names it cannot be created. The audit keyspace is created
    while the node that enables auditing starts, so a failure would stop the node.
    The creation has to leave such a DC out.
    """
    no_audit = NO_AUDIT_CFG
    await manager.server_add(config=no_audit, property_file={"dc": "dc1", "rack": "r1"})
    await manager.server_add(config=no_audit | {"join_ring": False}, property_file={"dc": "dc2", "rack": "r1"})
    cql = manager.get_cql()
    rows = await cql.run_async(f"SELECT keyspace_name FROM system_schema.keyspaces WHERE keyspace_name = '{AUDIT_KS}'")
    assert not rows, "the audit keyspace must not exist before auditing is enabled"

    logger.info("Enable auditing on a new node: it creates the audit keyspace while starting")
    await manager.server_add(config=AUDIT_CFG, property_file={"dc": "dc1", "rack": "r2"})

    assert await replication(cql, AUDIT_KS) == {"dc1": ["r1", "r2"]}



@pytest.mark.asyncio
async def test_auto_rf_keyspaces_on_vnodes_without_tablets_by_default(manager: ScyllaClusterManager):
    """
    Where new keyspaces default to vnodes and no auto-RF keyspace uses a rack list, the
    auto-RF keyspaces are created on vnodes with their fixed replication factor.
    """
    await manager.server_add(config=AUDIT_CFG | VNODES_CFG, property_file={"dc": "dc1", "rack": "r1"})
    cql = manager.get_cql()
    for ks in (AUDIT_KS, SYSTEM_TRACES_KS):
        rows = await cql.run_async(f"SELECT initial_tablets FROM system_schema.scylla_keyspaces WHERE keyspace_name = '{ks}'")
        assert not rows or rows[0].initial_tablets is None, f"{ks} uses tablets"


@pytest.mark.asyncio
async def test_auto_rf_keyspace_follows_an_existing_rack_list(manager: ScyllaClusterManager):
    """
    A node which defaults new keyspaces to vnodes still creates the audit keyspace on tablets,
    with rack lists, where system_traces already uses them, so that the auto-RF keyspaces stay
    alike.
    """
    servers = [await manager.server_add(config=NO_AUDIT_CFG, property_file={"dc": "dc1", "rack": "r1"})]
    servers.append(await manager.server_add(config=AUDIT_CFG | VNODES_CFG, property_file={"dc": "dc1", "rack": "r2"}))
    await check_auto_rf(manager, servers, SYSTEM_TRACES_KS, {"dc1": ["r1", "r2"]})
    await check_auto_rf(manager, servers, AUDIT_KS, {"dc1": ["r1", "r2"]})

@pytest.mark.asyncio
@pytest.mark.skip_mode(mode="release", reason="error injections are not supported in release mode")
async def test_auto_rf_join_completes_when_the_adjustment_is_aborted(manager: ScyllaClusterManager):
    """
    The adjust_rf_post_join request of a rack whose only node went down adds the rack to
    no keyspace, and the node's join request stays pending. Aborting the request with the
    task manager consents to the keyspaces missing the rack: the join request completes,
    and the keyspaces stay as they were.
    """
    n1 = await manager.server_add(config=AUDIT_CFG, property_file={"dc": "dc1", "rack": "r1"})
    cql = manager.get_cql()
    await manager.api.enable_injection(n1.ip_addr, "adjust_rf_post_join_pause", one_shot=True)

    n2 = await manager.server_add(config=AUDIT_CFG, property_file={"dc": "dc1", "rack": "r2"}, start=False)
    start_n2 = asyncio.create_task(manager.server_start(n2.server_id))
    await manager.api.wait_for_injection_enter(n1.ip_addr, "adjust_rf_post_join_pause", deadline=time.time() + 120)

    logger.info("Stop the new rack's only node before its adjust_rf_post_join request runs")
    await manager.server_stop(n2.server_id, convict=True)
    with contextlib.suppress(Exception):
        await start_n2
    await manager.api.message_injection(n1.ip_addr, "adjust_rf_post_join_pause")

    task_manager_client = TaskManagerClient(manager.api)

    async def adjustment_task():
        tasks = await task_manager_client.list_tasks(n1.ip_addr, "global_topology_requests")
        pending = [t for t in tasks if t.type == "adjust_rf_post_join" and t.state not in ("done", "failed")]
        return pending or None
    adjustments = await wait_for(adjustment_task, time.time() + 120)
    assert len(adjustments) == 1, adjustments
    assert await join_pending(cql, "dc1", "r2")

    logger.info("Abort the adjust_rf_post_join request with the task manager")
    await task_manager_client.abort_task(n1.ip_addr, adjustments[0].task_id)

    async def join_completed():
        return not await join_pending(cql, "dc1", "r2") or None
    await wait_for(join_completed, time.time() + 120)
    assert await replication(cql, AUDIT_KS) == {"dc1": ["r1"]}
    assert await replication(cql, SYSTEM_TRACES_KS) == {"dc1": ["r1"]}


@pytest.mark.asyncio
@pytest.mark.skip_mode(mode="release", reason="error injections are not supported in release mode")
async def test_auto_rf_join_waits_for_a_running_alter(manager: ScyllaClusterManager):
    """
    When the first node of a rack joins while another RF change of an auto-RF keyspace runs,
    its join request waits for that change, then the rack is added to the replication it
    left, and the join request completes. Other joins go ahead meanwhile.
    """
    servers = [await manager.server_add(config=AUDIT_CFG, property_file={"dc": "dc1", "rack": rack}) for rack in ("r1", "r2")]
    servers.append(await manager.server_add(config=AUDIT_CFG, property_file={"dc": "dc2", "rack": "r1"}))
    cql = manager.get_cql()
    await cql.run_async(f"ALTER KEYSPACE {AUDIT_KS} WITH replication = {{'class': 'NetworkTopologyStrategy', 'dc1': ['r1', 'r2'], 'dc2': ['r1']}}")
    await check_auto_rf(manager, servers, AUDIT_KS, {"dc1": ["r1", "r2"], "dc2": ["r1"]})

    logger.info("Drop dc2 from audit, a multi-RF change held back by an injection")
    for s in servers:
        await manager.api.enable_injection(s.ip_addr, "determine_rf_change_actions_per_rack_throw", one_shot=False)
    alter = cql.run_async(
        f"ALTER KEYSPACE {AUDIT_KS} WITH replication = {{'class': 'NetworkTopologyStrategy', 'dc1': ['r1', 'r2'], 'dc2': []}}")

    async def alter_ongoing():
        rows = await cql.run_async("SELECT ongoing_rf_changes FROM system.topology WHERE key = 'topology'")
        return bool(rows and rows[0].ongoing_rf_changes) or None
    await wait_for(alter_ongoing, time.time() + 60)

    logger.info("The first node of dc1/r3 joins while the ALTER runs")
    join = asyncio.create_task(manager.server_add(config=AUDIT_CFG, property_file={"dc": "dc1", "rack": "r3"}))

    async def r3_join_pending():
        return await join_pending(cql, "dc1", "r3") or None
    await wait_for(r3_join_pending, time.time() + 120)
    assert not join.done()
    assert await replication(cql, AUDIT_KS) == {"dc1": ["r1", "r2"], "dc2": ["r1"]}

    logger.info("Another node joins r1 meanwhile")
    servers.append(await manager.server_add(config=AUDIT_CFG, property_file={"dc": "dc1", "rack": "r1"}))
    assert not join.done()

    for s in servers:
        await manager.api.disable_injection(s.ip_addr, "determine_rf_change_actions_per_rack_throw")
    servers.append(await join)
    # The statement may time out on the client while the change is held back; it completes anyway.
    with contextlib.suppress(Exception):
        await alter
    await check_auto_rf(manager, servers, AUDIT_KS, {"dc1": ["r1", "r2", "r3"]})


async def start_rack_with_down_node(manager: ScyllaClusterManager, n1: ServerInfo, rack: str) -> tuple[ServerInfo, str]:
    """
    Adds the first node of `rack` and stops it before its adjust_rf_post_join request runs, which
    leaves the request waiting for the node. Returns the node and the request's task id.
    """
    await manager.api.enable_injection(n1.ip_addr, "adjust_rf_post_join_pause", one_shot=True)
    node = await manager.server_add(config=AUDIT_CFG, property_file={"dc": "dc1", "rack": rack}, start=False)
    start_node = asyncio.create_task(manager.server_start(node.server_id))
    await manager.api.wait_for_injection_enter(n1.ip_addr, "adjust_rf_post_join_pause", deadline=time.time() + 120)
    await manager.server_stop(node.server_id, convict=True)
    with contextlib.suppress(Exception):
        await start_node
    await manager.api.message_injection(n1.ip_addr, "adjust_rf_post_join_pause")

    task_manager_client = TaskManagerClient(manager.api)

    async def adjustment_task():
        tasks = await task_manager_client.list_tasks(n1.ip_addr, "global_topology_requests")
        pending = [t for t in tasks if t.type == "adjust_rf_post_join" and t.state not in ("done", "failed")]
        return pending or None
    adjustments = await wait_for(adjustment_task, time.time() + 120)
    assert len(adjustments) == 1, adjustments
    return node, adjustments[0].task_id


async def join_request_of(manager: ScyllaClusterManager, server: ServerInfo):
    """The id of the join request of `server`, a normal node."""
    host_id = await manager.get_host_id(server.server_id)
    rows = await manager.get_cql().run_async(f"SELECT request_id FROM system.topology WHERE key = 'topology' AND host_id = {host_id}")
    assert len(rows) == 1 and rows[0].request_id, rows
    return rows[0].request_id


async def wait_for_request_done(cql, request_id) -> str:
    """Waits until request `request_id` is done and returns its error, empty for none."""
    async def done():
        rows = await cql.run_async(f"SELECT done, error FROM system.topology_requests WHERE id = {request_id}")
        return rows[0] if rows and rows[0].done else None
    row = await wait_for(done, time.time() + 120)
    return row.error or ""


@pytest.mark.asyncio
@pytest.mark.skip_mode(mode="release", reason="error injections are not supported in release mode")
async def test_auto_rf_adjustment_fails_when_the_rack_is_lost(manager: ScyllaClusterManager):
    """
    The adjust_rf_post_join request of a rack fails once the rack has no token-owning node which
    is not excluded, here after its only node was excluded, and so does the join request of the node.
    """
    n1 = await manager.server_add(config=AUDIT_CFG, property_file={"dc": "dc1", "rack": "r1"})
    cql = manager.get_cql()
    n2, adjustment = await start_rack_with_down_node(manager, n1, "r2")
    join = await join_request_of(manager, n2)

    logger.info("Exclude the new rack's only node")
    await manager.api.exclude_node(n1.ip_addr, [await manager.get_host_id(n2.server_id)])

    error = await wait_for_request_done(cql, adjustment)
    assert "excluded or gone" in error, error
    error = await wait_for_request_done(cql, join)
    assert "excluded or gone" in error, error
    assert await replication(cql, AUDIT_KS) == {"dc1": ["r1"]}
    assert await replication(cql, SYSTEM_TRACES_KS) == {"dc1": ["r1"]}


@pytest.mark.asyncio
@pytest.mark.skip_mode(mode="release", reason="error injections are not supported in release mode")
async def test_auto_rf_adjustment_fails_when_its_node_leaves(manager: ScyllaClusterManager):
    """
    The adjust_rf_post_join request of a node which is removed from the cluster fails, either
    once removenode excludes the node, the rack's only one, or once the node has left; its join
    request leaves with the node.
    """
    n1 = await manager.server_add(config=AUDIT_CFG, property_file={"dc": "dc1", "rack": "r1"})
    cql = manager.get_cql()
    n2, adjustment = await start_rack_with_down_node(manager, n1, "r2")

    logger.info("Remove the new rack's only node")
    await manager.remove_node(n1.server_id, n2.server_id)

    error = await wait_for_request_done(cql, adjustment)
    assert "excluded or gone" in error or "no longer a member" in error, error
    assert await replication(cql, AUDIT_KS) == {"dc1": ["r1"]}
    assert await replication(cql, SYSTEM_TRACES_KS) == {"dc1": ["r1"]}


@pytest.mark.asyncio
@pytest.mark.skip_mode(mode="release", reason="error injections are not supported in release mode")
async def test_auto_rf_switched_off(manager: ScyllaClusterManager):
    """
    Turning auto_replication_enabled off completes a waiting adjust_rf_post_join request with an
    error and the node's join request without one. A node which joins a new rack while it is off
    adds the rack to no keyspace.
    """
    n1 = await manager.server_add(config=AUDIT_CFG, property_file={"dc": "dc1", "rack": "r1"})
    cql = manager.get_cql()
    n2, adjustment = await start_rack_with_down_node(manager, n1, "r2")
    join = await join_request_of(manager, n2)

    await cql.run_async("ALTER CLUSTER WITH auto_replication_enabled = false")
    error = await wait_for_request_done(cql, adjustment)
    assert "auto_replication_enabled is off" in error, error
    assert await wait_for_request_done(cql, join) == ""

    await manager.remove_node(n1.server_id, n2.server_id)
    n3 = await manager.server_add(config=AUDIT_CFG, property_file={"dc": "dc1", "rack": "r3"})
    tasks = await TaskManagerClient(manager.api).list_tasks(n1.ip_addr, "global_topology_requests")
    assert [t.task_id for t in tasks if t.type == "adjust_rf_post_join"] == [adjustment]
    await check_auto_rf(manager, [n1, n3], AUDIT_KS, {"dc1": ["r1"]})
    await check_auto_rf(manager, [n1, n3], SYSTEM_TRACES_KS, {"dc1": ["r1"]})


async def cloud_alter(cql, ks: str, rf: dict[str, int]) -> None:
    """ALTER KEYSPACE `ks` to a numeric RF per DC, as Scylla Cloud does for system_traces."""
    dcs = ", ".join(f"'{dc}': {n}" for dc, n in rf.items())
    await cql.run_async(f"ALTER KEYSPACE {ks} WITH replication = {{'class': 'NetworkTopologyStrategy', {dcs}}}")


NUMERIC_VS_RACK_LIST = "when the old value was a rack list"


@pytest.mark.asyncio
@pytest.mark.skip_mode(mode="release", reason="error injections are not supported in release mode")
async def test_auto_rf_numeric_alter_while_the_last_rack_lags(manager: ScyllaClusterManager):
    """
    A numeric RF of 3, for 3 racks, is rejected while system_traces lists 2 of them because
    adding the third lags behind the join of its node. Once the third rack is added, the same
    ALTER is accepted and keeps the rack list.
    """
    servers = [await manager.server_add(config=NO_AUDIT_CFG, property_file={"dc": "dc1", "rack": rack}) for rack in ("r1", "r2")]
    cql = manager.get_cql()
    await check_auto_rf(manager, servers, SYSTEM_TRACES_KS, {"dc1": ["r1", "r2"]})
    await manager.api.enable_injection(servers[0].ip_addr, "adjust_rf_post_join_pause", one_shot=True)
    join_r3 = asyncio.create_task(manager.server_add(config=NO_AUDIT_CFG, property_file={"dc": "dc1", "rack": "r3"}))
    await manager.api.wait_for_injection_enter(servers[0].ip_addr, "adjust_rf_post_join_pause", deadline=time.time() + 120)

    with pytest.raises(Exception, match=NUMERIC_VS_RACK_LIST):
        await cloud_alter(cql, SYSTEM_TRACES_KS, {"dc1": 3})
    assert await replication(cql, SYSTEM_TRACES_KS) == {"dc1": ["r1", "r2"]}

    await manager.api.message_injection(servers[0].ip_addr, "adjust_rf_post_join_pause")
    servers.append(await join_r3)
    await cloud_alter(cql, SYSTEM_TRACES_KS, {"dc1": 3})
    await check_auto_rf(manager, servers, SYSTEM_TRACES_KS, {"dc1": ["r1", "r2", "r3"]})


@pytest.mark.asyncio
@pytest.mark.skip_mode(mode="release", reason="error injections are not supported in release mode")
async def test_auto_rf_numeric_alter_while_a_rack_is_being_added(manager: ScyllaClusterManager):
    """
    A numeric RF of 3, for 3 racks, is rejected while system_traces still lists 1 rack and the
    RF change adding the second runs. Once the second and the third rack are added, the same
    ALTER is accepted and keeps the rack list.
    """
    servers = [await manager.server_add(config=NO_AUDIT_CFG, property_file={"dc": "dc1", "rack": "r1"})]
    cql = manager.get_cql()
    await manager.api.enable_injection(servers[0].ip_addr, "determine_rf_change_actions_per_rack_throw", one_shot=False)
    join_r2 = asyncio.create_task(manager.server_add(config=NO_AUDIT_CFG, property_file={"dc": "dc1", "rack": "r2"}))

    async def ongoing_rf_changes(n):
        rows = await cql.run_async("SELECT ongoing_rf_changes FROM system.topology WHERE key = 'topology'")
        return bool(rows and rows[0].ongoing_rf_changes and len(rows[0].ongoing_rf_changes) >= n) or None
    # r2's adjust_rf_post_join request and the keyspace_rf_change it started.
    await wait_for(lambda: ongoing_rf_changes(2), time.time() + 120)
    join_r3 = asyncio.create_task(manager.server_add(config=NO_AUDIT_CFG, property_file={"dc": "dc1", "rack": "r3"}))
    # r3's adjust_rf_post_join request, waiting for the keyspace.
    await wait_for(lambda: ongoing_rf_changes(3), time.time() + 120)

    with pytest.raises(Exception, match=NUMERIC_VS_RACK_LIST):
        await cloud_alter(cql, SYSTEM_TRACES_KS, {"dc1": 3})
    assert await replication(cql, SYSTEM_TRACES_KS) == {"dc1": ["r1"]}

    await manager.api.disable_injection(servers[0].ip_addr, "determine_rf_change_actions_per_rack_throw")
    servers += [await join_r2, await join_r3]
    await cloud_alter(cql, SYSTEM_TRACES_KS, {"dc1": 3})
    await check_auto_rf(manager, servers, SYSTEM_TRACES_KS, {"dc1": ["r1", "r2", "r3"]})


@pytest.mark.asyncio
@pytest.mark.skip_mode(mode="release", reason="error injections are not supported in release mode")
async def test_auto_rf_numeric_alter_before_a_rack_is_added(manager: ScyllaClusterManager):
    """
    A numeric RF of 3, for 3 racks, is rejected while system_traces still lists 1 rack and the
    adjust_rf_post_join request of the second has not started adding it; the request still adds
    the rack. Once the third rack is added too, the same ALTER is accepted and keeps the rack list.
    """
    servers = [await manager.server_add(config=NO_AUDIT_CFG, property_file={"dc": "dc1", "rack": "r1"})]
    cql = manager.get_cql()
    await manager.api.enable_injection(servers[0].ip_addr, "adjust_rf_post_join_pause", one_shot=True)
    join_r2 = asyncio.create_task(manager.server_add(config=NO_AUDIT_CFG, property_file={"dc": "dc1", "rack": "r2"}))
    await manager.api.wait_for_injection_enter(servers[0].ip_addr, "adjust_rf_post_join_pause", deadline=time.time() + 120)

    with pytest.raises(Exception, match=NUMERIC_VS_RACK_LIST):
        await cloud_alter(cql, SYSTEM_TRACES_KS, {"dc1": 3})
    assert await replication(cql, SYSTEM_TRACES_KS) == {"dc1": ["r1"]}

    await manager.api.message_injection(servers[0].ip_addr, "adjust_rf_post_join_pause")
    servers.append(await join_r2)
    servers.append(await manager.server_add(config=NO_AUDIT_CFG, property_file={"dc": "dc1", "rack": "r3"}))
    await cloud_alter(cql, SYSTEM_TRACES_KS, {"dc1": 3})
    await check_auto_rf(manager, servers, SYSTEM_TRACES_KS, {"dc1": ["r1", "r2", "r3"]})


@pytest.mark.asyncio
async def test_auto_rf_decommission_rack(manager: ScyllaClusterManager):
    """
    decommission_rack refuses while a user keyspace lists the rack. Once the user keyspace no
    longer does, it removes the rack from audit and system_traces, and the rack's node can be
    decommissioned.
    """
    servers = [await manager.server_add(config=AUDIT_CFG, property_file={"dc": "dc1", "rack": rack}) for rack in ("r1", "r2", "r3")]
    cql = manager.get_cql()
    ks = await create_new_test_keyspace(cql, "WITH replication = {'class': 'NetworkTopologyStrategy', 'dc1': ['r1', 'r2', 'r3']}")
    for name in (AUDIT_KS, SYSTEM_TRACES_KS):
        await check_auto_rf(manager, servers, name, {"dc1": ["r1", "r2", "r3"]})

    with pytest.raises(Exception, match=f"{ks}.*replicate to rack r3"):
        await manager.api.decommission_rack(servers[0].ip_addr, "dc1", "r3")
    await cql.run_async(f"ALTER KEYSPACE {ks} WITH replication = {{'class': 'NetworkTopologyStrategy', 'dc1': ['r1', 'r2']}}")

    await manager.api.decommission_rack(servers[0].ip_addr, "dc1", "r3")
    r3 = next(s for s in servers if s.rack == "r3")
    servers.remove(r3)
    for name in (AUDIT_KS, SYSTEM_TRACES_KS):
        await check_auto_rf(manager, servers, name, {"dc1": ["r1", "r2"]})
    await manager.decommission_node(r3.server_id)


@pytest.mark.asyncio
@pytest.mark.skip_mode(mode="release", reason="error injections are not supported in release mode")
async def test_auto_rf_decommission_rack_ends_a_pending_addition(manager: ScyllaClusterManager):
    """
    decommission_rack of a rack whose first node's adjust_rf_post_join request has not added it
    yet ends the request as if aborted: the node's join request completes, and the rack is not
    added to audit and system_traces.
    """
    n1 = await manager.server_add(config=AUDIT_CFG, property_file={"dc": "dc1", "rack": "r1"})
    cql = manager.get_cql()
    await manager.api.enable_injection(n1.ip_addr, "adjust_rf_post_join_pause", one_shot=True)
    join_r2 = asyncio.create_task(manager.server_add(config=AUDIT_CFG, property_file={"dc": "dc1", "rack": "r2"}))
    await manager.api.wait_for_injection_enter(n1.ip_addr, "adjust_rf_post_join_pause", deadline=time.time() + 120)

    await manager.api.decommission_rack(n1.ip_addr, "dc1", "r2")
    await manager.api.message_injection(n1.ip_addr, "adjust_rf_post_join_pause")
    n2 = await join_r2
    for name in (AUDIT_KS, SYSTEM_TRACES_KS):
        await check_auto_rf(manager, [n1], name, {"dc1": ["r1"]})
    await manager.decommission_node(n2.server_id)


@pytest.mark.asyncio
@pytest.mark.skip_mode(mode="release", reason="error injections are not supported in release mode")
async def test_auto_rf_disabling_tablet_balancing_ends_rack_additions(manager: ScyllaClusterManager):
    """
    Disabling tablet balancing completes a waiting adjust_rf_post_join request with an error and
    the node's join request without one. A node which joins a new rack while balancing is disabled
    completes its join and adds the rack to no keyspace, and quiesce_topology does not wait for it.
    """
    n1 = await manager.server_add(config=AUDIT_CFG, property_file={"dc": "dc1", "rack": "r1"})
    cql = manager.get_cql()
    n2, adjustment = await start_rack_with_down_node(manager, n1, "r2")
    join = await join_request_of(manager, n2)

    await manager.api.disable_tablet_balancing(n1.ip_addr)
    error = await wait_for_request_done(cql, adjustment)
    assert "tablet balancing is disabled" in error, error
    assert await wait_for_request_done(cql, join) == ""

    await manager.remove_node(n1.server_id, n2.server_id)
    n3 = await manager.server_add(config=AUDIT_CFG, property_file={"dc": "dc1", "rack": "r3"})
    await manager.api.quiesce_topology(n1.ip_addr)
    for name in (AUDIT_KS, SYSTEM_TRACES_KS):
        await check_auto_rf(manager, [n1, n3], name, {"dc1": ["r1"]})
