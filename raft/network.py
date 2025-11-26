from dataclasses import dataclass
from typing import Any, Awaitable, Callable, Dict, List
from multiprocessing import Queue

from loguru import logger

from raft.common_models import ServerID


RecvCallback = Callable[[Any], Awaitable[None]]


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
    event_queue: Queue

    def __init__(self, nodes: List[ServerID], event_queue: Queue) -> None:
        self.nodes = nodes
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
        self.event_queue = event_queue

    def register_node(self, new_node: ServerID):
        for node in self.nodes:
            if node not in self.links:
                self.links[node] = {}
            if new_node not in self.links:
                self.links[new_node] = {}
            self.links[node][new_node] = True
            self.links[new_node][node] = True
        self.nodes.append(new_node)

    async def kill_link(self, src: ServerID, dst: ServerID):
        self.links[src][dst] = False
        self.links[dst][src] = False

    async def revive_link(self, src: ServerID, dst: ServerID):
        self.links[src][dst] = True
        self.links[dst][src] = True

    async def send(self, src: ServerID, dst: ServerID, payload: Any):
        link_active = self.links[src][dst]
        if link_active:
            await self.recv_callback[dst](payload)

    def register_callback(self, server: ServerID, callback: RecvCallback):
        logger.info(f"Registering callback for {server}")
        if server in self.recv_callback:
            return
        self.recv_callback[server] = callback
