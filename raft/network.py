from dataclasses import dataclass
from typing import Any, Awaitable, Callable, Dict, List

from loguru import logger

from raft.common_models import ServerID, ClientResponse

RecvCallback = Callable[[Any], Awaitable[None]]


class ClientHandle:
    id: ServerID

    async def send(self, response: ClientResponse):
        logger.info(f"Client: {ServerID} Sending response {response}")


@dataclass
class BiDirectionalLink:
    a: ServerID
    b: ServerID
    active: bool

    def __init__(self, a: ServerID, b: ServerID, active: bool = True) -> None:
        self.a = a
        self.b = b
        self.active = active


class Network:
    nodes: List[ServerID]
    links: Dict[ServerID, Dict[ServerID, bool]]
    recv_callback: Dict[ServerID, RecvCallback]

    def __init__(self, nodes: List[ServerID]) -> None:
        links: Dict[ServerID, Dict[ServerID, bool]] = {}
        for node1 in nodes:
            for node2 in nodes:
                if node1 == node2:
                    continue
                if node1 not in links:
                    links[node1] = {}
                if node2 not in links:
                    links[node2] = {}
                links[node1][node2] = True
                links[node2][node1] = True

        self.links = links
        self.recv_callback = {}

    async def send(self, src: ServerID, dst: ServerID, payload: Any):
        link_active = self.links[src][dst]
        if link_active:
            await self.recv_callback[dst](payload)

    def register_callback(self, server: ServerID, callback: RecvCallback):
        logger.info(f"Registering callback for {server}")
        if server in self.recv_callback:
            return
        self.recv_callback[server] = callback
