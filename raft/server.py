import asyncio
import math
import random
import statistics
import time
from dataclasses import dataclass
from typing import Any, Awaitable, Callable, List, Optional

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

        self.next_index = [0 for _ in nodes_in_cluster]
        self.match_index = [0 for _ in nodes_in_cluster]

        self.heartbeat_timeout = 3
        self.heartbeat_frequency = 1
        self.last_heartbeat_time = time.time()

        self.election_timeout = random.randint(7, 15)

        self.election_state = ElectionState()

        self.apply_pending_interval = 10

        self.network = network
        self.network.register_callback(self.my_id, self.recv_message)

        self.state_machine = StateMachine()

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
            return -1
        return self.logs.peekitem()[0]

    @property
    def last_log_term(self) -> Term:
        if len(self.logs) == 0:
            return 0
        return self.logs.peekitem()[1].term

    def _become_leader(self):
        logger.info(self._get_log("Becoming LEADER"))
        self.state = State.LEADER
        self.next_index = [
            self.last_log_index + 1 for i in range(0, len(self.peers) + 1)
        ]
        self.match_index = [0 for i in range(0, len(self.peers) + 1)]
        self.last_heartbeat_time = time.time()

    def _become_candidate(self):
        logger.info(self._get_log("Becoming CANDIDATE"))
        self.state = State.CANDIDATE
        self.voted_for = self.my_id
        self.current_term += 1
        self.election_state.reset()
        self.election_state.add_vote(self.my_id)

    def _become_follower_if_applicable(self, incoming_term: int):
        if incoming_term > self.current_term:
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
            # random sleep
            await asyncio.sleep(random.uniform(0.15, 0.3))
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

        if self.voted_for is None or self.voted_for == request.candidate_id:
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
        self._become_follower_if_applicable(incoming_term=response.term)
        if response.vote_granted and self.state == State.CANDIDATE:
            self.election_state.add_vote(response.src_server)

    async def handle_append_entries_rpc(self, request: AppendEntriesRPCRequest):
        self._become_follower_if_applicable(incoming_term=request.term)

        response = AppendEntriesRPCResponse(
            src_server=self.my_id, term=self.current_term, success=True
        )

        if len(request.entries) == 0:  # handle heartbeat
            response.success = True
            self.last_heartbeat_time = time.time()
            if request.leader_commit > self.commit_index:
                self.commit_index = request.leader_commit
            response.last_index = self.last_log_index
        else:  # handle actual appendEntries
            log_to_be_inserted = request.entries[0]
            leader_last_log_index = request.prev_log_index
            leader_last_log_term = request.prev_log_term

            index_to_be_inserted = leader_last_log_index + 1

            last_leader_log: Optional[Log] = None
            if leader_last_log_index < self.last_log_index:
                last_leader_log = self.logs.get(leader_last_log_index)

            if (
                leader_last_log_index != -1
                and (  # leader_last_log_index == -1 means this is the first entry in leader
                    last_leader_log is None
                    or last_leader_log.term != self.logs[leader_last_log_index].term
                )
            ):
                response.success = False
                response.failure_reason = f"No entries in follower for {leader_last_log_index} and {leader_last_log_term}"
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
            response.success = True

        await self.send_message(to=request.src_server, msg=response)

    async def _await_client_sync(self, server: ServerID, sync_index: Index):
        while self.state == State.LEADER:
            if self.next_index[server] > sync_index:  # synced sync_index
                return
            await asyncio.sleep(0.1)

    async def _await_client_sync_with_timeout(
        self, server: ServerID, sync_index: Index, timeout: int = 5
    ):
        try:
            return await asyncio.wait_for(
                self._await_client_sync(server=server, sync_index=sync_index),
                timeout=timeout,
            )
        except asyncio.TimeoutError:
            logger.error(
                self._get_log(f"Couldn't sync {sync_index} with server {server}")
            )

    async def handle_append_entries_response_rpc(
        self, response: AppendEntriesRPCResponse
    ):
        # Check
        self._become_follower_if_applicable(incoming_term=response.term)

        if self.state != State.LEADER:
            return

        if response.success:
            assert response.last_index is not None, "response.last_index is None"
            assert self.state == State.LEADER, (
                f"SERVER {self.my_id} is NOT a leader but got a AppendEntriesRPCResponse"
            )
            self.match_index[response.src_server] = response.last_index
            self.next_index[response.src_server] = (
                self.match_index[response.src_server] + 1
            )
        elif not response.success:
            next_index_for_server = self.next_index[response.src_server]
            if next_index_for_server > 0:
                next_index_for_server -= 1
                self.next_index[response.src_server] -= 1
            n_minus_1_index = next_index_for_server
            n_minus_1_log = self.logs.get(n_minus_1_index)
            n_minus_2_index = n_minus_1_index - 1
            n_minus_2_log = self.logs.get(n_minus_2_index)

            prev_log_send_request: AppendEntriesRPCRequest
            if (
                n_minus_1_log is None or n_minus_2_log is None
            ):  # nothing sent or first sent. So re-send first log
                first_log_entry = self.logs.get(self.last_log_index)
                assert first_log_entry is not None, "First log entry is none"
                prev_log_send_request = AppendEntriesRPCRequest(
                    src_server=self.my_id,
                    term=0,
                    prev_log_index=-1,
                    prev_log_term=0,
                    entries=[first_log_entry],
                    leader_commit=self.commit_index,
                )
            else:
                prev_log_send_request = AppendEntriesRPCRequest(
                    src_server=self.my_id,
                    term=self.current_term,
                    prev_log_index=n_minus_1_log.index,
                    prev_log_term=n_minus_1_log.term,
                    entries=[n_minus_1_log],
                    leader_commit=self.commit_index,
                )
            await self.send_message(response.src_server, msg=prev_log_send_request)
            await self._await_client_sync_with_timeout(
                server=response.src_server, sync_index=next_index_for_server
            )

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
            all_matched_indices = sorted(
                [self.last_log_index] + list(self.match_index), reverse=True
            )
            N = len(all_matched_indices)
            majority_replicated_index = all_matched_indices[N // 2]
            majority_replicated_log = self.logs.get(majority_replicated_index)
            if (
                majority_replicated_index > self.commit_index
                and majority_replicated_index <= self.last_log_index
                and majority_replicated_log is not None
                and majority_replicated_log.term == self.current_term
            ):
                self.commit_index = majority_replicated_index

    async def send_message(self, to: ServerID, msg: Any):
        await self.network.send(self.my_id, to, msg)

    def callback_post_replication(
        self, client_handle: ClientHandle, request: ClientPutRequest
    ) -> Callable[[], Awaitable[None]]:
        response = ClientPutResponse(req_id=request.req_id, status=True)
        return lambda: client_handle.send(response)

    async def _await_for_replication(self, waiting_for_index: int) -> bool:
        while self.state == State.LEADER:
            if self.commit_index >= waiting_for_index:
                return True
        await asyncio.sleep(0.1)

        return self.state == State.LEADER

    async def _await_replication_with_timeout(
        self, client_req_id: int, waiting_for_index: int, timeout: int
    ) -> bool:
        try:
            return await asyncio.wait_for(
                self._await_for_replication(waiting_for_index=waiting_for_index),
                timeout=timeout,
            )
        except asyncio.TimeoutError:
            logger.error(
                self._get_log(
                    f"Client request Id:{client_req_id} not replicated with timeout"
                )
            )
            return False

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
            prev_log_term=self.last_log_term,
            prev_log_index=self.last_log_index,
            leader_commit=self.commit_index,
            entries=[log],
        )
        await self.send_to_peers(msg=append_entry_rpc)
        replication_status = await self._await_replication_with_timeout(
            request.req_id, log.index, timeout=5
        )
        self.state_machine.apply(log.command)
        client_response = ClientPutResponse(
            req_id=request.req_id, status=replication_status
        )
        await client_handle.send(client_response)

    async def start(self):
        asyncio.create_task(self._heartbeat_checker())
        asyncio.create_task(self.send_heartbeat())
