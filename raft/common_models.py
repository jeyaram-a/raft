from typing import TypeAlias

from enum import Enum

Term: TypeAlias = int
ServerID: TypeAlias = int
Index: TypeAlias = int
Epoch: TypeAlias = float


class State(Enum):
    LEADER = 1
    FOLLOWER = 2
    CANDIDATE = 3


class Log:
    key: str
    value: str
    term: Term
