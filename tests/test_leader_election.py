import asyncio

import pytest

from raft.common_models import State
from raft.network import Network
from raft.server import Server
from raft.admin_commands import CommandController
from raft.client import Client

from typing import List


@pytest.mark.asyncio
async def test_leader_election_initial():
    network = Network(nodes=[0, 1, 2, 3, 4])
    servers = [
        Server(my_id=0, nodes_in_cluster=[0, 1, 2, 3, 4], network=network),
        Server(my_id=1, nodes_in_cluster=[0, 1, 2, 3, 4], network=network),
        Server(my_id=2, nodes_in_cluster=[0, 1, 2, 3, 4], network=network),
        Server(my_id=3, nodes_in_cluster=[0, 1, 2, 3, 4], network=network),
        Server(my_id=4, nodes_in_cluster=[0, 1, 2, 3, 4], network=network),
    ]

    for server in servers:
        await server.start()

    await asyncio.sleep(15)

    leader_count = 0
    for server in servers:
        if server.state == State.LEADER:
            leader_count += 1

    assert leader_count == 1


@pytest.mark.asyncio
async def test_leader_election_after_kill():
    network = Network(nodes=[0, 1, 2, 3, 4])
    servers = {
        0: Server(my_id=0, nodes_in_cluster=[0, 1, 2, 3, 4], network=network),
        1: Server(my_id=1, nodes_in_cluster=[0, 1, 2, 3, 4], network=network),
        2: Server(my_id=2, nodes_in_cluster=[0, 1, 2, 3, 4], network=network),
        3: Server(my_id=3, nodes_in_cluster=[0, 1, 2, 3, 4], network=network),
        4: Server(my_id=4, nodes_in_cluster=[0, 1, 2, 3, 4], network=network),
    }
    client = Client(10, servers, network)

    controller = CommandController(servers=servers, network=network, client=client)

    for server in servers.values():
        await server.start()

    await asyncio.sleep(15)

    leaders: List[Server] = []

    for server in servers.values():
        if server.state == State.LEADER and server._alive:
            leaders.append(server)

    assert len(leaders) == 1, "There are more than one leader"

    old_leader = leaders[0]

    await controller.execute_command(f"kill s {old_leader.my_id}")
    await asyncio.sleep(15)

    leaders.clear()
    for server in servers.values():
        if server.state == State.LEADER and server._alive:
            leaders.append(server)

    assert len(leaders) == 1, "There are more than one leader"
    new_leader = leaders[0]

    assert old_leader.my_id != new_leader.my_id, (
        "Old leader is killed and cannot be active"
    )

