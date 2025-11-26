from enum import Enum
from abc import ABC, abstractmethod

from pydantic import BaseModel

from raft.common_models import ServerID, State
from datetime import datetime

from typing import Optional


class EventType(Enum):
    StateChangeEventType = 1
    ElectionStartEventType = 2
    ElectionCompleteEventType = 3
    HeartBeatSentEventType = 4
    HeartBeatAckEventType = 5
    AppendEntrySentEventType = 6
    AppendEntryAckEventType = 7
    KillEventType = 8
    ReviveEventType = 9
    NetworkKillEventType = 10
    NetworkReviveEventType = 11
    ClientGetRequestEventType = 12
    ClientPutRequestEventType = 13
    ClientDelRequestEventType = 14
    ClientGetResponseEventType = 15
    ClientPutResponseEventType = 16
    ClientDelResponseEventType = 17
    NoneType = 18


class Event(ABC, BaseModel):
    _time: datetime = datetime.now()

    _type: EventType = EventType.NoneType

    @abstractmethod
    def msg(self) -> str:
        raise NotImplementedError()


class StateChangeEvent(Event):
    _server: ServerID
    _from: State
    _to: State

    _type = EventType.StateChangeEventType

    def msg(self) -> str:
        return f"{self._server} state change {self._from} -> {self._to}"


class ElectionStartEvent(Event):
    _server: ServerID

    _type = EventType.ElectionStartEventType

    def msg(self) -> str:
        return f"{self._server} started election"


class ElectionStatus(Enum):
    Completed = 1
    Aborted = 2


class ElectionCompleteEvent(Event):
    _server: ServerID
    _status: ElectionStatus

    _type = EventType.ElectionCompleteEventType

    def msg(self) -> str:
        if self._status == ElectionStatus.Aborted:
            return f"{self._server} aborted election"
        return f"{self._server} completed election"


class HeartBeatSentEvent(Event):
    _server: ServerID
    _to: ServerID

    _type = EventType.HeartBeatSentEventType

    def msg(self) -> str:
        return f"{self._server} sent heartbeat to {self._to}"


class HeartBeatSentAckEvent(Event):
    _server: ServerID

    _type = EventType.HeartBeatAckEventType

    def msg(self) -> str:
        return f"{self._server} sent heartbeat ack"


class AppendEntrySentEvent(Event):
    _server: ServerID
    _to: ServerID

    _type = EventType.AppendEntrySentEventType

    def msg(self) -> str:
        return f"{self._server} sent append_entry event to {self._to}"


class AppendEntrySentEventAck(Event):
    _server: ServerID

    _type = EventType.AppendEntryAckEventType

    def msg(self) -> str:
        return f"{self._server} sent append_entry ack"


class KillServerEvent(Event):
    _server: ServerID

    _type = EventType.KillEventType

    def msg(self) -> str:
        return f"{self._server} killed"


class ServerReviveEvent(Event):
    _server: ServerID

    _type = EventType.ReviveEventType

    def msg(self) -> str:
        return f"{self._server} killed"


class NetworkKillEvent(Event):
    _a: ServerID
    _b: ServerID

    _type = EventType.NetworkKillEventType

    def msg(self) -> str:
        return f"network link killed between {self._a} & {self._b}"


class NetworkReviveEvent(Event):
    _a: ServerID
    _b: ServerID

    _type = EventType.NetworkReviveEventType

    def msg(self) -> str:
        return f"network link revived between {self._a} & {self._b}"


class ClientGetRequestEvent(Event):
    _client: ServerID
    _request_id: int
    _key: str

    _type = EventType.ClientGetRequestEventType

    def msg(self) -> str:
        return f"client {self._client} GET(req_id:{self._request_id},key:{self._key}"


class ClientGetResponseEvent(Event):
    _client: ServerID
    _request_id: int
    _val: Optional[str]

    _type = EventType.ClientGetResponseEventType

    def msg(self) -> str:
        return (
            f"client {self._client} GET_RESPONSE: {self._request_id}, val:{self._val}"
        )


class ClientPutRequestEvent(Event):
    _client: ServerID
    _request_id: int
    _key: str
    _val: str

    _type = EventType.ClientPutRequestEventType

    def msg(self) -> str:
        return f"client {self._client} PUT(req_id:{self._request_id},key:{self._key}, val:{self._val})"


class ClientPutResponseEvent(Event):
    _client: ServerID
    _request_id: int
    _success: bool

    _type = EventType.ClientPutResponseEventType

    def msg(self) -> str:
        return f"client {self._client} PUT_RESPONSE: {self._request_id}, success: {self._success})"


class ClientDelRequestEvent(Event):
    _client: ServerID
    _request_id: int
    _key: str

    _type = EventType.ClientDelRequestEventType

    def msg(self) -> str:
        return f"client {self._client} DEL(req_id:{self._request_id},key:{self._key})"


class ClientDelResponseEvent(Event):
    _client: ServerID
    _request_id: int
    _success: bool

    _type = EventType.ClientDelResponseEventType

    def msg(self) -> str:
        return f"client {self._client} DEL_RESPONSE: {self._request_id}, success: {self._success})"
