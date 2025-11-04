import asyncio
import math
import time
from typing import Any, List, Optional

from loguru import logger

from raft.common_models import Epoch, Index, Log, ServerID, State, Term
from raft.network import Network
from raft.rpc import (
    AppendEntriesRPCRequest,
    AppendEntriesRPCResponse,
    RequestVoteRPCRequest,
    RequestVoteRPCResponse,
)


class ElectionState:
    in_progress: bool
    total_peers: int
    votes_received_from: List[ServerID]

    def __init__(self, total_peers: int = 5) -> None:
        self.in_progress = False
        self.total_peers = total_peers
        self.votes_received_from = []

    def reset(self) -> None:
        self.votes_received_from.clear()

    def add_vote(self, server_id: ServerID):
        self.votes_received_from.append(server_id)

    def reached_majority(self) -> bool:
        return len(self.votes_received_from) > math.ceil(self.total_peers / 2)


class Server:
    my_id: ServerID

    peers: List[ServerID]

    # Persistent states
    current_term: Term
    voted_for: Optional[ServerID]
    logs: List[Log]

    # Volatile states
    commit_index: Index
    last_applied: Index

    state: State

    # states only on leader
    next_index: List[Index]
    match_index: List[Index]

    # election states
    election_timeout_seconds: int
    last_heartbeat_time: Epoch

    heartbeat_frequency_seconds: int = 5

    election_state: ElectionState

    network: Network

    def __init__(
        self, my_id: ServerID, nodes_in_cluster: List[ServerID], network: Network
    ) -> None:
        self.my_id = my_id

        self.peers = []
        for node in nodes_in_cluster:
            if node != my_id:
                self.peers.append(node)

        self.current_term = 0
        self.voted_for = None
        self.logs = []

        self.commit_index = -1
        self.last_applied = -1

        self.state = State.FOLLOWER

        self.next_index = []
        self.match_index = []

        self.election_timeout_seconds = self.my_id * 10
        self.last_heartbeat_time = time.time()

        self.election_state = ElectionState()

        self.network = network
        self.network.register_callback(self.my_id, self.recv_message)

    def _get_log(self, message: str) -> str:
        return f"SERVER:{self.my_id} {message}"

    @property
    def last_log_index(self) -> Index:
        return len(self.logs)

    @property
    def last_log_term(self) -> Term:
        return self.logs[-1].term if self.last_log_index > 0 else -1
    
    async def send_to_peers(self, msg: Any):
        for peer in self.peers:
            if peer == self.my_id:
                continue
            await self.send_message(to=peer, msg=msg)

    async def _heartbeat_checker(self):
        logger.info(self._get_log("Starting heartbeat checker"))
        while True:
            now = time.time()
            if (
                now - self.last_heartbeat_time > self.election_timeout_seconds
                and self.state != State.LEADER
            ):
                logger.info(
                    self._get_log("Election timeout passed. Triggering election")
                )
                await self.trigger_election()
            await asyncio.sleep(self.election_timeout_seconds)

    async def trigger_election(self):
        logger.info(self._get_log("Starting new election"))
        self.current_term += 1
        self.voted_for = self.my_id
        self.state = State.CANDIDATE
        self.election_state.reset()
        self.election_state.add_vote(self.my_id)
        request_vote_rpc = RequestVoteRPCRequest(
            src_server=self.my_id,
            term=self.current_term,
            candidate_id=self.my_id,
            last_log_index=self.last_log_index,
            last_log_term=self.last_log_term,
        )
        await self.send_to_peers(msg=request_vote_rpc)

    async def send_heartbeat(self):
        while True:
            if self.state == State.LEADER:
                logger.info(self._get_log("Sending heartbeats"))
                request = AppendEntriesRPCRequest(
                    src_server=self.my_id,
                    term=self.current_term,
                    leader_id=self.my_id,
                    prev_log_index=self.last_log_index,
                    prev_log_term=self.last_log_term,
                    entries=[],
                    leader_commit=self.commit_index,
                )
                await self.send_to_peers(msg=request)

            await asyncio.sleep(self.heartbeat_frequency_seconds)

    async def handle_request_vote_rpc(self, request: RequestVoteRPCRequest):
        response_rpc = RequestVoteRPCResponse(
            src_server=self.my_id, term=self.current_term
        )
        if request.term < self.current_term:
            response_rpc.vote_granted = False
            response_rpc.not_grant_reason = "candidate's term < current_term"
        elif self.voted_for is None or self.voted_for == request.candidate_id:
            if request.last_log_term > self.last_log_term:
                response_rpc.vote_granted = True
            elif (
                request.last_log_term == self.last_log_term
                and request.last_log_index >= self.last_log_index
            ):
                response_rpc.vote_granted = True
        else:
            response_rpc.vote_granted = False
            response_rpc.not_grant_reason = "last_log_term & last_log_index < current"
        await self.send_message(to=request.candidate_id, msg=response_rpc)

    async def handle_request_vote_response_rpc(self, response: RequestVoteRPCResponse):
        if response.vote_granted:
            self.election_state.add_vote(response.src_server)
            if self.election_state.reached_majority():
                if self.state != State.LEADER:  # already a leader
                    logger.info(self._get_log("Became LEADER"))
                    self.state = State.LEADER
        elif response.term > self.current_term:
            self.current_term = response.term
            self.state = State.FOLLOWER

    async def handle_append_entries_rpc(self, request: AppendEntriesRPCRequest):
        response = AppendEntriesRPCResponse(
            src_server=self.my_id, term=self.current_term
        )

        if request.term < self.current_term:
            response.success = False
            response.failure_reason = "Leader's term < Follower's term"
        else:
            response.success = True
            if request.term > self.current_term:
                self.state = State.FOLLOWER
            self.last_heartbeat_time = time.time()
            if request.leader_commit > self.commit_index:
                self.commit_index = request.leader_commit

        await self.send_message(to=request.src_server, msg=response)

    async def handle_append_entries_response_rpc(
        self, response: AppendEntriesRPCResponse
    ):
        if response.term > self.current_term:
            self.current_term = response.term
            self.state = State.FOLLOWER

    async def recv_message(self, msg: Any):
        logger.info(self._get_log(f"Received msg {msg}"))
        match msg:
            case RequestVoteRPCRequest():
                await self.handle_request_vote_rpc(request=msg)
            case RequestVoteRPCResponse():
                await self.handle_request_vote_response_rpc(response=msg)
            case AppendEntriesRPCRequest():
                await self.handle_append_entries_rpc(request=msg)
            case AppendEntriesRPCResponse():
                await self.handle_append_entries_response_rpc(response=msg)
            case _:
                logger.error("Unmateched msg")

    async def send_message(self, to: ServerID, msg: Any):
        await self.network.send(self.my_id, to, msg)

    async def start(self):
        asyncio.create_task(self._heartbeat_checker())
        asyncio.create_task(self.send_heartbeat())
