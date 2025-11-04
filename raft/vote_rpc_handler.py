import math
from abc import ABC, abstractmethod
from typing import Any, List, Optional

from common_models import Index, ServerID, State, Term
from loguru import Logger
from rpc import RequestVoteRPCRequest, RequestVoteRPCResponse


class ElectionState:
    in_progress: bool
    total_peers: int
    votes_received_from: List[ServerID]

    def __init__(self, total_peers: int) -> None:
        self.in_progress = False
        self.total_peers = total_peers
        self.votes_received_from = []

    def reset(self) -> None:
        self.votes_received_from.clear()

    def add_vote(self, server_id: ServerID):
        self.votes_received_from.append(server_id)

    def reached_majority(self) -> bool:
        return len(self.votes_received_from) > math.ceil(self.total_peers / 2)


class RequestVoteRPCHandler(ABC):
    election_state: Optional[ElectionState]

    @property
    @abstractmethod
    def id(self) -> ServerID:
        raise NotImplementedError()

    @property
    @abstractmethod
    def voted_for(self) -> Optional[ServerID]:
        raise NotImplementedError()

    @property
    @abstractmethod
    def last_log_term(self) -> Term:
        raise NotImplementedError()

    @property
    @abstractmethod
    def last_log_index(self) -> Index:
        raise NotImplementedError()

    @abstractmethod
    def send_message(self, to: ServerID, msg: Any):
        raise NotImplementedError()

    @property
    @abstractmethod
    def logger(self) -> Logger:
        raise NotImplementedError()

    @property
    @abstractmethod
    def peers(self) -> List[ServerID]:
        raise NotImplementedError()

    async def handle_request_vote_rpc(self, request: RequestVoteRPCRequest):
        response_rpc = RequestVoteRPCResponse(
            src_server=self.id, term=self.current_term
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
            if self.election_state is None:
                self.election_state = ElectionState(len(self.peers))
            self.election_state.add_vote(response.src_server)
            if self.election_state.reached_majority():
                if self.state != State.LEADER:  # already a leader
                    self.logger.info("BECAME LEADER")
                    self.state = State.LEADER
        elif response.term > self.current_term:
            self.current_term = response.term
            self.state = State.FOLLOWER
