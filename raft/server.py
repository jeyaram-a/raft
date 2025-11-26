import asyncio
import math
import random
import time
from dataclasses import dataclass
from typing import Any, Awaitable, Callable, List, Optional
from multiprocessing import Queue

from raft import events
from raft.events import (
    ClientGetRequestEvent,
    ClientGetResponseEvent,
    ElectionStatus,
    StateChangeEvent,
    ElectionStartEvent,
    ElectionCompleteEvent,
    HeartBeatSentEvent,
    HeartBeatSentAckEvent,
    AppendEntrySentEvent,
    AppendEntrySentEventAck,
    KillServerEvent,
    ServerReviveEvent,
)

from loguru import logger

from raft.common_models import (
    ClientDelRequest,
    ClientDelResponse,
    ClientGetRequest,
    ClientGetResponse,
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
from raft.network import Network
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

    def __init__(self, total_peers: int) -> None:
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

    current_leader: Optional[ServerID]

    election_in_progress_lock: asyncio.Lock

    _nodes_in_cluster: List[ServerID]

    _alive: bool

    def _ephemeral_init(self):
        self.commit_index = -1
        self.last_applied = -1

        self.state = State.FOLLOWER

        self.next_index = [0 for _ in self._nodes_in_cluster]
        self.match_index = [0 for _ in self._nodes_in_cluster]

        self.heartbeat_timeout = 3
        self.heartbeat_frequency = 1
        self.last_heartbeat_time = time.time()

        self.election_timeout = random.randint(7, 15)

        self.election_state = ElectionState(total_peers=len(self._nodes_in_cluster))
        self.state_machine = StateMachine()

        self.current_leader = None

        self.election_in_progress_lock: asyncio.Lock = asyncio.Lock()
        self._alive = True

        self._event_queue: Queue

    def __init__(
        self,
        my_id: ServerID,
        nodes_in_cluster: List[ServerID],
        network: Network,
        event_queue: Queue,
    ) -> None:
        self.my_id = my_id
        self._nodes_in_cluster = nodes_in_cluster

        self.peers = []
        for node in nodes_in_cluster:
            if node != my_id:
                self.peers.append(node)

        self.persistent_store = PersistentStore()
        self.network = network
        self.network.register_callback(self.my_id, self.recv_message)

        self._ephemeral_init()
        self._event_queue = event_queue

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

    async def revive(self):
        logger.info(f"Reviving {self.my_id}")
        self._event_queue.put(ServerReviveEvent(_server=self.my_id))
        self._alive = True
        self._ephemeral_init()

    async def kill(self):
        logger.info(f"Killing {self.my_id}")
        self._event_queue.put(KillServerEvent(_server=self.my_id))
        self._alive = False

    def _become_leader(self):
        self._event_queue.put(
            StateChangeEvent(_server=self.my_id, _from=self.state, _to=State.LEADER)
        )
        logger.info(self._get_log("Got Majority, Becoming LEADER"))
        self.state = State.LEADER
        self.next_index = [
            self.last_log_index + 1 for i in range(0, len(self.peers) + 1)
        ]
        self.match_index = [0 for i in range(0, len(self.peers) + 1)]
        self.last_heartbeat_time = time.time()
        self.current_leader = self.my_id

    def _become_candidate(self):
        self._event_queue.put(
            StateChangeEvent(_server=self.my_id, _from=self.state, _to=State.CANDIDATE)
        )
        logger.info(self._get_log("Becoming CANDIDATE"))
        self.state = State.CANDIDATE
        self.voted_for = self.my_id
        self.current_term += 1
        self.election_state.reset()
        self.election_state.add_vote(self.my_id)

    def _become_follower_if_applicable(self, incoming_term: int, from_server: ServerID):
        if incoming_term > self.current_term:
            self._event_queue.put(
                StateChangeEvent(
                    _server=self.my_id, _from=self.state, _to=State.FOLLOWER
                )
            )
            logger.info(self._get_log("Becoming FOLLOWER"))
            self.state = State.FOLLOWER
            self.last_heartbeat_time = time.time()
            self.current_term = incoming_term
            self.election_state.reset()
            self.voted_for = None
            self.current_leader = from_server

    def _send_event(self, msg: Any, to: ServerID):
        if isinstance(msg, AppendEntriesRPCRequest) and len(msg.entries) > 0:
            self._event_queue.put(AppendEntrySentEvent(_server=self.my_id, _to=to))

    async def send_to_peers(self, msg: Any):
        for peer in self.peers:
            if peer == self.my_id:
                continue
            self._send_event(msg=msg, to=peer)
            await self.send_message(to=peer, msg=msg)

    async def _heartbeat_checker(self):
        logger.info(self._get_log("Starting heartbeat checker"))
        while True:
            now = time.time()
            if (
                now - self.last_heartbeat_time > self.heartbeat_timeout
                and self.state == State.FOLLOWER
                and not self.election_in_progress_lock.locked()
                and self._alive
            ):
                logger.info(
                    self._get_log("Election timeout passed. Triggering election")
                )
                await self.trigger_election()
            await asyncio.sleep(self.heartbeat_timeout)

    async def trigger_election(self):
        async with self.election_in_progress_lock:
            self._event_queue.put(ElectionStartEvent(_server=self.my_id))
            self._become_candidate()
            while self.state == State.CANDIDATE:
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
                    if self.state == State.LEADER:
                        await self.send_heartbeat()

                except asyncio.TimeoutError:
                    logger.info(self._get_log("Election timed out — retrying"))
                    await asyncio.sleep(random.uniform(0.15, 0.3))
        self._event_queue.put(
            ElectionCompleteEvent(
                _server=self.my_id,
                _status=ElectionStatus.Completed
                if (self.state == State.LEADER)
                else ElectionStatus.Aborted,
            )
        )
        logger.info(self._get_log(f"Post election state: {self.state}"))

    async def _await_election_result(self):
        while self.state == State.CANDIDATE:
            if self.election_state.reached_majority():
                self._become_leader()
                return
            await asyncio.sleep(0.1)

    async def send_heartbeat(self):
        request = AppendEntriesRPCRequest(
            src_server=self.my_id,
            term=self.current_term,
            prev_log_index=self.last_log_index,
            prev_log_term=self.last_log_term,
            entries=[],
            leader_commit=self.commit_index,
        )
        await self.send_to_peers(msg=request)

    async def send_periodic_heartbeats(self):
        while True:
            if self.state == State.LEADER and self._alive:
                logger.info(self._get_log("Sending heartbeats"))
                await self.send_heartbeat()

            await asyncio.sleep(self.heartbeat_frequency)

    async def handle_request_vote_rpc(self, request: RequestVoteRPCRequest):
        self._become_follower_if_applicable(
            incoming_term=request.term, from_server=request.src_server
        )

        response = RequestVoteRPCResponse(src_server=self.my_id, term=self.current_term)

        if request.term < self.current_term:
            response.vote_granted = False
            response.not_grant_reason = "candidate term < current term"
            await self.send_message(to=request.candidate_id, msg=response)
            return

        logger.info(
            self._get_log(
                f"voted for {self.voted_for}, last_log_term: {self.last_log_term}, last_log_index: {self.last_log_index}, term: {self.current_term}"
            )
        )

        if self.voted_for is None or self.voted_for == request.candidate_id:
            self.voted_for = request.candidate_id
            if request.last_log_term > self.last_log_term:
                response.vote_granted = True
            elif (
                request.last_log_term == self.last_log_term
                and request.last_log_index >= self.last_log_index
            ):
                response.vote_granted = True
        else:
            response.vote_granted = False
            response.not_grant_reason = "last_log_term & last_log_index < current"
        await self.send_message(to=request.candidate_id, msg=response)

    async def handle_request_vote_rpc_response(self, response: RequestVoteRPCResponse):
        self._become_follower_if_applicable(
            incoming_term=response.term, from_server=response.src_server
        )
        if response.vote_granted and self.state == State.CANDIDATE:
            self.election_state.add_vote(response.src_server)

    async def handle_append_entries_rpc(self, request: AppendEntriesRPCRequest):
        self._become_follower_if_applicable(
            incoming_term=request.term, from_server=request.src_server
        )

        response = AppendEntriesRPCResponse(
            src_server=self.my_id, term=self.current_term, success=True
        )

        self._event_queue.put(AppendEntrySentEventAck(_server=self.my_id))

        # handle heartbeat
        if len(request.entries) == 0:
            self._event_queue.put(HeartBeatSentAckEvent(_server=self.my_id))
            response.success = True
            self.last_heartbeat_time = time.time()
            last_commit_index = self.commit_index
            if request.leader_commit > self.commit_index:
                self.commit_index = min(request.leader_commit, self.last_log_index)
            # apply all the logs what the LEADER has committed
            for i in range(last_commit_index + 1, self.commit_index + 1):
                log = self.logs.get(i)
                assert log is not None, "Log should be present"
                self.state_machine.apply(log.command)
            response.last_index = self.last_log_index

            await self.send_message(to=request.src_server, msg=response)
            return

        leader_prev_index = request.prev_log_index
        leader_prev_term = request.prev_log_term

        # leader_prev_index == -1 means this is the first entry in leader
        if leader_prev_index != -1:
            prev = self.logs.get(leader_prev_index)
            if prev is None or prev.term != leader_prev_term:
                response.success = False
                response.failure_reason = f"Log inconsistency at {leader_prev_index} (expected term {leader_prev_term})"
                await self.send_message(to=request.src_server, msg=response)
                return

        # delete conflicts
        for _, entry in enumerate(request.entries):
            existing = self.logs.get(entry.index)
            if existing and existing.term != entry.term:
                for index in list(self.logs.keys()):
                    if index >= entry.index:
                        self.logs.pop(index)
                break

        for entry in request.entries:
            self.logs[entry.index] = entry

        last_commit_index = self.commit_index
        if request.leader_commit > self.commit_index:
            self.commit_index = min(request.leader_commit, self.last_log_index)

        for i in range(last_commit_index + 1, self.commit_index):
            log = self.logs.get(i)
            assert log is not None, "Log should be present"
            self.state_machine.apply(log.command)

        response.last_index = self.last_log_index
        response.success = True

        await self.send_message(to=request.src_server, msg=response)

    async def handle_append_entries_rpc_response(
        self, response: AppendEntriesRPCResponse
    ):
        self._become_follower_if_applicable(
            incoming_term=response.term, from_server=response.src_server
        )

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
            await self.advance_commit_index()
            return

        # Failed
        if self.next_index[response.src_server] > 0:
            self.next_index[response.src_server] -= 1

        next_to_be_send_index = self.next_index[response.src_server]
        prev_log_index = next_to_be_send_index - 1
        prev_log = self.logs.get(prev_log_index)
        prev_log_term = prev_log.term if prev_log else -1

        entries_to_sent = [
            self.logs[i]
            for i in range(next_to_be_send_index, self.last_log_index + 1)
            if i in self.logs
        ]

        request = AppendEntriesRPCRequest(
            src_server=self.my_id,
            term=self.current_term,
            prev_log_index=prev_log_index,
            prev_log_term=prev_log_term,
            entries=entries_to_sent,
            leader_commit=self.commit_index,
        )

        await self.send_message(response.src_server, msg=request)

    async def recv_message(self, msg: Any):
        if not self._alive:
            return
        logger.info(self._get_log(f"Received msg {msg}"))
        match msg:
            case RequestVoteRPCRequest():
                await self.handle_request_vote_rpc(request=msg)
            case RequestVoteRPCResponse():
                await self.handle_request_vote_rpc_response(response=msg)
            case AppendEntriesRPCRequest():
                await self.handle_append_entries_rpc(request=msg)
            case AppendEntriesRPCResponse():
                await self.handle_append_entries_rpc_response(response=msg)
            case ClientGetRequest():
                await self.get(msg)
            case ClientPutRequest():
                await self.put(msg)
            case ClientDelRequest():
                await self.delete(msg)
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
                and majority_replicated_log is not None
                and majority_replicated_log.term == self.current_term
            ):
                self.commit_index = majority_replicated_index

    async def send_message(self, to: ServerID, msg: Any):
        await self.network.send(self.my_id, to, msg)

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

    async def put(self, request: ClientPutRequest):
        logger.info(self._get_log(f"Got request {request}"))
        if self.state != State.LEADER:
            await self.send_message(
                request.src_client,
                ClientPutResponse(
                    req_id=request.req_id,
                    status=False,
                    redirect_leader=self.current_leader,
                ),
            )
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
        await self.send_message(request.src_client, client_response)

    async def delete(self, request: ClientDelRequest):
        logger.info(self._get_log(f"Got request {request}"))
        if self.state != State.LEADER:
            await self.send_message(
                request.src_client,
                ClientDelResponse(
                    req_id=request.req_id,
                    status=False,
                    redirect_leader=self.current_leader,
                ),
            )
            return
        command: Command = Command(op=Operation.DEL, key=request.key)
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
        client_response = ClientDelResponse(
            req_id=request.req_id, status=replication_status
        )
        await self.send_message(request.src_client, client_response)

    async def get(self, request: ClientGetRequest):
        logger.info(self._get_log(f"Got request {request}"))
        self._event_queue.put(
            ClientGetRequestEvent(
                _client=request.src_client, _request_id=request.req_id, _key=request.key
            )
        )
        if self.state != State.LEADER:
            await self.send_message(
                request.src_client,
                ClientGetResponse(
                    req_id=request.req_id,
                    status=False,
                    redirect_leader=self.current_leader,
                ),
            )
            return
        val = self.state_machine.get(request.key)
        client_response = ClientGetResponse(
            req_id=request.req_id,
            status=True,
            value=val,
        )
        self._event_queue.put(
            ClientGetResponseEvent(
                _client=request.src_client, _request_id=request.req_id, _val=val
            )
        )
        await self.send_message(request.src_client, client_response)

    async def start(self):
        asyncio.create_task(self._heartbeat_checker())
        asyncio.create_task(self.send_periodic_heartbeats())
