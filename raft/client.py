from typing import Dict, Optional

from loguru import logger

from raft.common_models import (
    ClientDelRequest,
    ClientDelResponse,
    ClientGetRequest,
    ClientGetResponse,
    ClientPutRequest,
    ClientPutResponse,
    ClientRequest,
    ClientResponse,
    ServerID,
)
from raft.server import Server
from raft.network import Network

from typing import Any, Optional
from asyncio import Queue

import asyncio


class Client:
    _id: ServerID
    _servers: Dict[ServerID, Server]
    _current_leader: Optional[ServerID] = None
    _req_id: int = 0
    _network: Network
    _response_queues: Dict[int, Queue]

    def __init__(
        self, id: int, servers: Dict[ServerID, Server], network: Network
    ) -> None:
        self._id = id
        self._servers = servers
        self._network = network
        self._response_queues = {}

        self._network.register_node(self._id)
        self._network.register_callback(self._id, self.recv_message)

    def _get_log(self, message: str) -> str:
        return f"CLIENT:{self._id} {message}"

    async def recv_message(self, msg: ClientResponse):
        logger.info(self._get_log(f"Received msg {msg}"))
        queue = self._response_queues[msg.req_id]
        await queue.put(msg)

    async def send(self, to: ServerID, msg: ClientRequest) -> Optional[ClientResponse]:
        queue = Queue(maxsize=1)
        self._response_queues[msg.req_id] = queue
        await self._network.send(self._id, to, msg)

        try:
            response = await asyncio.wait_for(queue.get(), timeout=1.0)
            return response
        except asyncio.TimeoutError:
            logger.error(self._get_log(f"Request {msg.req_id} timed out"))
            return None
        finally:
            self._response_queues.pop(msg.req_id)

    async def get(self, key: str):
        self._req_id += 1
        response: Optional[ClientGetResponse]
        request = ClientGetRequest( self._req_id, self._id, key)
        leader = self._current_leader or 0

        response = await self.send(leader, request)  # type: ignore

        if not response:
            # may be leader is not reachable
            for server in self._servers.values():
                if server.my_id != leader:
                    response = await self.send(server.my_id, request)  # type: ignore
                    if response:
                        self._current_leader = server.my_id
                        break

        if not response:
            self._current_leader = None
            logger.error(self._get_log("No healthy servers found"))
            return

        if response.redirect_leader:
            logger.info(
                f"Client {self._id}. Redirecting to new leader {response.redirect_leader}"
            )
            self._current_leader = response.redirect_leader
            leader = self._servers[self._current_leader]
            response = await self.send(server.my_id, request)  # type: ignore

        assert response is not None, "Redirect leader is un-available"

        if not response.status:
            logger.info(self._get_log(f"Error response for request {request}"))
            return

        logger.info(f"Client {self._id}. Success Get {request}. Response {response}")


    async def put(self, key: str, val: str):
        self._req_id += 1
        response: Optional[ClientPutResponse]
        request = ClientPutRequest(self._req_id, self._id, key, val)
        leader = self._current_leader or 0

        logger.info(f"CLIENT {self._id}. Sent request {request}")
        response = await self.send(leader, request)  # type: ignore

        if not response:
            # may be leader is not reachable
            for server in self._servers.values():
                if server.my_id != leader:
                    response = await self.send(server.my_id, request)  # type: ignore
                    if response:
                        self._current_leader = server.my_id
                        break

        if not response:
            self._current_leader = None
            logger.error(self._get_log("No healthy servers found"))
            return

        if response.redirect_leader:
            logger.info(
                f"Client {self._id}. Redirecting to new leader {response.redirect_leader}"
            )
            self._current_leader = response.redirect_leader
            response = await self.send(self._current_leader, request)  # type: ignore

        if not response or not response.status:
            logger.info(self._get_log(f"Error response for request {request}"))
            return

        logger.info(f"Client {self._id}. Success Put {request}. Response {response}")


    async def delete(self, key: str):
        self._req_id += 1
        response: Optional[ClientDelResponse]
        request = ClientDelRequest(self._req_id, self._id, key)
        leader = self._current_leader or 0

        logger.info(f"CLIENT {self._id}. Sent request {request}")
        response = await self.send(leader, request)  # type: ignore

        if not response:
            # may be leader is not reachable
            for server in self._servers.values():
                if server.my_id != leader:
                    response = await self.send(server.my_id, request)  # type: ignore
                    if response:
                        self._current_leader = server.my_id
                        break

        if not response:
            self._current_leader = None
            logger.error(self._get_log("No healthy servers found"))
            return

        if response.redirect_leader:
            logger.info(
                f"Client {self._id}. Redirecting to new leader {response.redirect_leader}"
            )
            self._current_leader = response.redirect_leader
            response = await self.send(self._current_leader, request)  # type: ignore

        if not response or not response.status:
            logger.info(self._get_log(f"Error response for request {request}"))
            return

        logger.info(f"Client {self._id}. Success Del {request}. Response {response}")
