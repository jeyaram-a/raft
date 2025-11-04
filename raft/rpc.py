from raft.common_models import Term, ServerID, Log, Index

from typing import List, Optional

from dataclasses import dataclass


@dataclass
class AppendEntriesRPCRequest:
    src_server: ServerID

    term: Term
    leader_id: ServerID

    prev_log_index: Index
    prev_log_term: Term
    entries: List[Log]

    leader_commit: Index


@dataclass
class AppendEntriesRPCResponse:
    src_server: ServerID

    term: Term
    success: bool = False
    failure_reason: Optional[str] = None


@dataclass
class RequestVoteRPCRequest:
    src_server: ServerID

    term: Term
    candidate_id: ServerID
    last_log_index: Index
    last_log_term: Term


@dataclass
class RequestVoteRPCResponse:
    src_server: ServerID

    term: Term
    vote_granted: bool = False
    not_grant_reason: Optional[str] = None
