from typing import Dict

from raft.common_models import Command, Operation


class StateMachine:
    data: Dict[str, str]

    def __init__(self) -> None:
        self.data = {}

    def apply(self, command: Command):
        if command.op == Operation.PUT:
            assert command.value is not None, "Command value cannot be None for PUT"
            self.data[command.key] = command.value
        elif command.op == Operation.DEL:
            del self.data[command.key]
