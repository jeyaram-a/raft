import asyncio
import math
import random
import statistics
import time
from collections import deque
from dataclasses import dataclass
from typing import Any, Awaitable, Callable, Deque, List, Optional

from loguru import logger

from raft.common_models import (
    ClientPutRequest,
    ClientPutResponse,
    Command,
    Epoch,
    Index,
    Log,
    Operation,
    ServerID,
    State,
    Term,
)
from raft.network import ClientHandle, Network
from raft.persistent_store import PersistentStore
from raft.rpc import (
    AppendEntriesRPCRequest,
    AppendEntriesRPCResponse,
    RequestVoteRPCRequest,
    RequestVoteRPCResponse,
)
from raft.state_machine import StateMachine


@dataclass
class PendingRequest:
    index: int
    callback: Callable[[], Awaitable[None]]


class ElectionState:
    total_peers: int
    votes_received_from: List[ServerID]

    def __init__(self, total_peers: int = 5) -> None:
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
    persistent_store: PersistentStore

    # Volatile states
    commit_index: Index
    last_applied: Index

    state: State

    # states only on leader
    next_index: List[Index]
    match_index: List[Index]

    # election states
    heartbeat_timeout: int
    heartbeat_frequency: int
    last_heartbeat_time: Epoch

    election_timeout: int

    election_state: ElectionState

    network: Network

    state_machine: StateMachine

    pending_requests: Deque[PendingRequest]

    def __init__(
        self, my_id: ServerID, nodes_in_cluster: List[ServerID], network: Network
    ) -> None:
        self.my_id = my_id

        self.peers = []
        for node in nodes_in_cluster:
            if node != my_id:
                self.peers.append(node)

        self.persistent_store = PersistentStore()

        self.commit_index = -1
        self.last_applied = -1

        self.state = State.FOLLOWER

        self.next_index = []
        self.match_index = []

        self.heartbeat_timeout = 3
        self.heartbeat_frequency = 1
        self.last_heartbeat_time = time.time()

        self.election_timeout = random.randint(7, 15)

        self.election_state = ElectionState()

        self.apply_pending_interval = 10

        self.network = network
        self.network.register_callback(self.my_id, self.recv_message)

        self.state_machine = StateMachine()

        self.pending_requests = deque()

    def _get_log(self, message: str) -> str:
        return f"SERVER:{self.my_id} {message}"

    @property
    def current_term(self):
        return self.persistent_store.current_term

    @current_term.setter
    def current_term(self, value):
        self.persistent_store.current_term = value

    @property
    def voted_for(self):
        return self.persistent_store.voted_for

    @voted_for.setter
    def voted_for(self, value):
        self.persistent_store.voted_for = value

    @property
    def logs(self):
        return self.persistent_store.logs

    @logs.setter
    def logs(self, value):
        self.persistent_store.logs = value

    @property
    def last_log_index(self) -> Index:
        if len(self.logs) == 0:
            return 0
        return self.logs.peekitem()[0]

    @property
    def last_log_term(self) -> Term:
        if len(self.logs) == 0:
            return 0
        return self.logs.peekitem()[1].term

    def _become_leader(self):
        logger.info(self._get_log("Becoming LEADER"))
        self.state = State.LEADER
        self.next_index = [self.last_log_index + 1 for _ in self.peers]
        self.match_index = [0 for _ in self.peers]
        self.last_heartbeat_time = time.time()

    def _become_candidate(self):
        logger.info(self._get_log("Becoming CANDIDATE"))
        self.state = State.CANDIDATE
        self.voted_for = self.my_id
        self.current_term += 1
        self.election_state.reset()
        self.election_state.add_vote(self.my_id)

    def _become_follower_if_applicable(self, incoming_term: int):
        if incoming_term > self.current_term and self.state != State.FOLLOWER:
            logger.info(self._get_log("Becoming FOLLOWER"))
            self.state = State.FOLLOWER
            self.last_heartbeat_time = time.time()
            self.current_term = incoming_term
            self.election_state.reset()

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
                now - self.last_heartbeat_time > self.heartbeat_timeout
                and self.state == State.FOLLOWER
            ):
                logger.info(
                    self._get_log("Election timeout passed. Triggering election")
                )
                await self.trigger_election()
            await asyncio.sleep(self.heartbeat_timeout)

    async def trigger_election(self):
        self._become_candidate()
        request_vote_rpc = RequestVoteRPCRequest(
            src_server=self.my_id,
            term=self.current_term,
            candidate_id=self.my_id,
            last_log_index=self.last_log_index,
            last_log_term=self.last_log_term,
        )
        await self.send_to_peers(msg=request_vote_rpc)
        try:
            await asyncio.wait_for(
                self._await_election_result(), timeout=self.election_timeout
            )
        except asyncio.TimeoutError:
            logger.info(self._get_log("Election timed out — retrying"))
            await self.trigger_election()

    async def _await_election_result(self):
        while self.state == State.CANDIDATE:
            if self.election_state.reached_majority():
                if self.state == State.CANDIDATE:
                    self._become_leader()
            await asyncio.sleep(0.1)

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

            await asyncio.sleep(self.heartbeat_frequency)

    async def handle_request_vote_rpc(self, request: RequestVoteRPCRequest):
        self._become_follower_if_applicable(incoming_term=request.term)

        response_rpc = RequestVoteRPCResponse(
            src_server=self.my_id, term=self.current_term
        )
        if request.term < self.current_term:
            response_rpc.vote_granted = False
            response_rpc.not_grant_reason = "candidate's term < current_term"
        elif self.voted_for is None or self.voted_for == request.candidate_id:
            self.voted_for = request.candidate_id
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
        self._become_follower_if_applicable(incoming_term=request.term)

        response = AppendEntriesRPCResponse(
            src_server=self.my_id, term=self.current_term
        )

        if request.term < self.current_term:
            response.success = False
            response.failure_reason = "Leader's term < Follower's term"
        elif len(request.entries) == 0:  # handle heartbeat
            response.success = True
            self.last_heartbeat_time = time.time()
            if request.leader_commit > self.commit_index:
                self.commit_index = request.leader_commit
            response.last_index = self.last_log_index
        else:  # handle actual appendEntries
            log_to_be_inserted = request.entries[0]
            leader_prev_index = request.prev_log_index
            leader_prev_term = request.prev_log_term

            index_to_be_inserted = leader_prev_index + 1

            log_at_leader_index: Optional[Log] = None
            if leader_prev_index < self.last_log_index:
                log_at_leader_index = self.logs.get(leader_prev_index)

            if (
                log_at_leader_index is None
                or log_at_leader_index.term != self.logs[leader_prev_index].term
            ):
                response.success = False
                response.failure_reason = f"No entries in follower for {leader_prev_index} and {leader_prev_term}"
                await self.send_message(to=request.src_server, msg=response)
                return

            elif index_to_be_inserted <= self.last_log_index:
                if self.logs[index_to_be_inserted].term != log_to_be_inserted.term:
                    # Optimize
                    indices_to_be_removed: List[Index] = []
                    for index in self.logs.keys():
                        if (
                            index >= index_to_be_inserted
                            and index <= self.last_log_index
                        ):
                            indices_to_be_removed.append(index)
                    for index in indices_to_be_removed:
                        self.logs.pop(index)
            self.logs[index_to_be_inserted] = log_to_be_inserted
            if request.leader_commit > self.commit_index:
                self.commit_index = min(request.leader_commit, log_to_be_inserted.index)
            response.last_index = self.last_log_index

        await self.send_message(to=request.src_server, msg=response)

    async def handle_append_entries_response_rpc(
        self, response: AppendEntriesRPCResponse
    ):
        if response.term > self.current_term:
            self.current_term = response.term
            self.state = State.FOLLOWER
        elif response.success:
            assert response.last_index is not None, "response.last_index is None"
            assert self.state == State.LEADER, (
                f"SERVER {self.my_id} is NOT a leader but got a AppendEntriesRPCResponse"
            )
            self.match_index[response.src_server] = response.last_index
            self.next_index[response.src_server] = (
                self.match_index[response.src_server] + 1
            )
        elif not response.success:
            self.next_index[response.src_server] -= 1
        await self.advance_commit_index()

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
                logger.error(self._get_log("Unmateched msg"))

    async def advance_commit_index(self):
        if self.state == State.LEADER:
            start = self.commit_index
            median = int(
                statistics.median(self.match_index)
            )  # int cast is safe because we always have odd number of servers
            if self.commit_index >= median:
                return
            self.commit_index = median
            end = self.commit_index

            while self.pending_requests:
                pending_request = self.pending_requests.popleft()
                if pending_request.index >= start and pending_request.index <= end:
                    assert self.logs[pending_request.index] is not None, (
                        "log for pending request not available"
                    )
                    self.state_machine.apply(self.logs[pending_request.index].command)
                    await pending_request.callback()
                else:
                    break

    async def send_message(self, to: ServerID, msg: Any):
        await self.network.send(self.my_id, to, msg)

    def callback_post_replication(
        self, client_handle: ClientHandle, request: ClientPutRequest
    ) -> Callable[[], Awaitable[None]]:
        response = ClientPutResponse(status=True)
        return lambda: client_handle.send(response)

    async def put(self, client_handle: ClientHandle, request: ClientPutRequest):
        if self.state != State.LEADER:
            return
        command: Command = Command(op=Operation.PUT, key=request.key, value=request.val)
        log = Log(
            term=self.current_term, index=self.last_log_index + 1, command=command
        )
        self.logs[self.last_log_index + 1] = log
        append_entry_rpc = AppendEntriesRPCRequest(
            src_server=self.my_id,
            term=self.current_term,
            leader_id=self.my_id,
            prev_log_term=self.last_log_term,
            prev_log_index=self.last_log_index,
            leader_commit=self.commit_index,
            entries=[log],
        )
        await self.send_to_peers(msg=append_entry_rpc)
        self.pending_requests.append(
            PendingRequest(
                index=self.last_log_index,
                callback=self.callback_post_replication(
                    client_handle=client_handle, request=request
                ),
            )
        )

    async def start(self):
        asyncio.create_task(self._heartbeat_checker())
        asyncio.create_task(self.send_heartbeat())
