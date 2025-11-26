from dataclasses import dataclass
from typing import Dict, Optional

from raft.common_models import ServerID
from raft.network import Network
from raft.server import Server
from raft.client import Client

from aioconsole import ainput
from loguru import logger


@dataclass
class AdminCommand:
    entity: str
    operation: str
    a: str
    b: Optional[str] = None

    # kill s $server_id
    # revive s $server_id
    # kill n $server_id $server_id
    # revive n $server_id $server_id
    def __init__(self, command_str: str) -> None:
        parts = command_str.split(" ")
        assert len(parts) == 3 or len(parts) == 4, "Invalid admin command"
        self.entity = parts[1].strip()
        self.operation = parts[0].strip()
        self.a = parts[2].strip()
        if len(parts) == 4:
            self.b = parts[3].strip()


class CommandController:
    _servers: Dict[ServerID, Server]
    _network: Network
    _client: Client

    def __init__(
        self, servers: Dict[ServerID, Server], network: Network, client: Client
    ) -> None:
        self._servers = servers
        self._network = network
        self._client = client

    async def execute_command(self, command_str: str):
        command = AdminCommand(command_str)
        await self._execute(command)

    async def _execute(self, command: AdminCommand):
        logger.info(f"Issuing command {command}")
        if command.entity == "s":
            if command.operation == "kill":
                server_to_be_killed: ServerID = int(command.a)
                await self._servers[server_to_be_killed].kill()
                for server in self._servers.values():
                    if server.my_id != server_to_be_killed:
                        await self._network.kill_link(server.my_id, server_to_be_killed)
                await self._network.kill_link(server_to_be_killed, self._client._id)
            elif command.operation == "revive":
                server_to_be_revived: ServerID = int(command.a)
                await self._servers[server_to_be_revived].revive()
                for server in self._servers.values():
                    if server.my_id != server_to_be_revived:
                        await self._network.revive_link(
                            server.my_id, server_to_be_revived
                        )
                await self._network.revive_link(server_to_be_revived, self._client._id)
            elif command.operation == "show":
                server_id: ServerID = int(command.a)
                print(self._servers[server_id].logs)
            else:
                raise Exception("Invalid command operation")
        elif command.entity == "n":
            if command.operation == "kill":
                a = int(command.a)
                assert command.b is not None
                b = int(command.b)  # type: ignore
                await self._network.kill_link(a, b)
            elif command.operation == "revive":
                a = int(command.a)
                b = int(command.b)  # type: ignore
                await self._network.revive_link(a, b)
            else:
                raise Exception("Invalid command operation")
        elif command.entity == "c":
            if command.operation == "g":
                key = command.a
                await self._client.get(key)
            elif command.operation == "p":
                key = command.a
                val = command.b
                assert val is not None, "val cannot be None for put"
                await self._client.put(key, val)
            elif command.operation == "d":
                key = command.a
                await self._client.delete(key)
        else:
            raise Exception("Invalid command")

    async def wait_for_command(self):
        while True:
            command_str = await ainput("Enter command ")
            command = AdminCommand(command_str)
            await self._execute(command)
