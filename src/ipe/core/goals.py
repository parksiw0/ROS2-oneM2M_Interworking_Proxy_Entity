"""Per-action ROS goal snapshots (TR-0079 §§6.4 and 9.2.5.2)."""

from __future__ import annotations

import time
from collections import OrderedDict
from collections.abc import Callable
from typing import Any

TERMINAL = frozenset({4, 5, 6})
_TRANSITIONS = {0: {1}, 1: {2, 3}, 2: {3, 4, 6}, 3: {4, 5, 6}}


class GoalStates:
    """Owned by the ROS executor. Expiry only affects subsequent snapshots."""

    def __init__(self, retention_sec: float) -> None:
        self.retention_sec = retention_sec
        self.status: dict[str, int] = {}
        self._expiry: OrderedDict[str, float] = OrderedDict()

    def prune(self) -> None:
        now = time.monotonic()
        # Per-action retention is fixed. Terminal states are inserted once,
        # so monotonic deadlines are in the same order as the transitions.
        while self._expiry:
            if next(iter(self._expiry.values())) > now:
                break
            goal, _ = self._expiry.popitem(last=False)
            del self.status[goal]

    def transition(self, goal: str, status: int, emit: Callable[[dict[str, Any]], None]) -> None:
        current = self.status.get(goal, 0)
        if current == status or current in TERMINAL:
            return
        # DDS may coalesce status samples. A real terminal observation proves
        # the required predecessor(s), whereas acceptance alone proves none.
        if status == 5 and current in (1, 2):
            self.transition(goal, 3, emit)
        elif status in (4, 6) and current == 1:
            self.transition(goal, 2, emit)
        if status not in _TRANSITIONS.get(self.status.get(goal, 0), set()):
            return
        self.prune()
        self.status[goal] = status
        if status in TERMINAL:
            self._expiry[goal] = time.monotonic() + self.retention_sec
        emit({"goals": [{"goalID": gid, "status": value} for gid, value in self.status.items()]})


def cancel_response(goal: str, code: int) -> dict[str, Any]:
    return {"returnCode": code, "goalsNowCanceling": [{"goalID": goal}] if code == 0 else []}
