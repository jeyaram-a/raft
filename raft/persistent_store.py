from typing import Optional

from sortedcontainers import SortedDict

from raft.common_models import Index, Log, ServerID, Term


class PersistentStore:
    _current_term: Term
    _voted_for: Optional[ServerID]
    _logs: SortedDict[Index, Log]

    def __init__(self, fresh: bool = True) -> None:
        if fresh:
            self._current_term = 0
            self._voted_for = None
            self._logs = SortedDict()

    @property
    def current_term(self):
        return self._current_term

    @current_term.setter
    def current_term(self, value):
        self._current_term = value

    @property
    def voted_for(self):
        return self._voted_for

    @voted_for.setter
    def voted_for(self, value):
        self._voted_for = value

    @property
    def logs(self):
        return self._logs

    @logs.setter
    def logs(self, value):
        self._logs = value
