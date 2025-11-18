from dataclasses import dataclass
from enum import Enum
from typing import Optional, TypeAlias

Term: TypeAlias = int
ServerID: TypeAlias = int
Index: TypeAlias = int
Epoch: TypeAlias = float


class State(Enum):
    LEADER = 1
    FOLLOWER = 2
    CANDIDATE = 3


class Operation(Enum):
    PUT = 1
    GET = 2
    DEL = 3


@dataclass
class Command:
    op: Operation
    key: str
    value: Optional[str] = None


@dataclass
class Log:
    term: Term
    index: Index
    command: Command


@dataclass
class ClientRequest:
    req_id: int
    src_client: ServerID


@dataclass
class ClientResponse:
    req_id: int
    status: bool
    redirect_leader: Optional[ServerID] = None



@dataclass
class ClientPutRequest(ClientRequest):
    key: str
    val: str


@dataclass
class ClientPutResponse(ClientResponse):
    pass


@dataclass
class ClientGetRequest(ClientRequest):
    key: str


@dataclass
class ClientGetResponse(ClientResponse):
    value: Optional[str] = None


@dataclass
class ClientDelRequest(ClientRequest):
    key: str


@dataclass
class ClientDelResponse(ClientResponse):
    pass
