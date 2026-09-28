"""AE-side subscribe-first replay for TRANSIENT_LOCAL data containers."""

from __future__ import annotations

import threading
import time
from collections import OrderedDict
from collections.abc import Callable
from typing import Any

from ipe.core.payload import expiration_to_epoch
from ipe.onem2m.notification import _parse_con


class LateJoinReader:
    """Install SUB, buffer notifications, merge history, then consume live CINs.

    The caller owns the SUB and its HTTP/MQTT listener. ``install`` must complete
    SUB registration before returning and route CIN notifications to ``accept``.
    DDS Writer cache lifetime and CSE persistence are distinct retention domains.
    """

    def __init__(
        self,
        durability: str,
        deliver: Callable[[dict[str, Any]], None],
        *,
        timezone: str = "UTC",
        capacity: int = 10000,
    ) -> None:
        if durability not in ("VOLATILE", "TRANSIENT_LOCAL") or capacity < 1:
            raise ValueError("invalid durability or replay capacity")
        self.durability = durability
        self.deliver = deliver
        self.timezone = timezone
        self.capacity = capacity
        self._lock = threading.RLock()
        self._buffering = True
        self._pending: list[dict[str, Any]] = []
        self._seen: OrderedDict[str, None] = OrderedDict()

    def start(
        self, install: Callable[[], None], retrieve: Callable[[], list[dict[str, Any]]]
    ) -> None:
        install()
        history = retrieve() if self.durability == "TRANSIENT_LOCAL" else []
        with self._lock:
            # Query first, then buffered notifications, while deduplicating both.
            for cin in [*history, *self._pending]:
                self._deliver(cin)
            self._pending.clear()
            self._buffering = False

    def accept(self, cin: dict[str, Any]) -> None:
        with self._lock:
            if self._buffering:
                if len(self._pending) >= self.capacity:
                    raise OverflowError("late-join notification buffer full; retry initialization")
                self._pending.append(cin)
            else:
                self._deliver(cin)

    def _deliver(self, cin: dict[str, Any]) -> None:
        con = _parse_con(cin.get("con"))
        if con is None:
            return
        et = expiration_to_epoch(cin.get("et"), self.timezone)
        if cin.get("et") is not None and (et is None or time.time() >= et):
            return
        expires = con.get("expiresAt")
        if isinstance(expires, (int, float)) and time.time() >= expires:
            return
        identity = str(con.get("sampleId") or cin.get("ri") or "")
        if not identity:
            raise ValueError("CIN needs ri or sampleId for replay deduplication")
        if identity in self._seen:
            return
        self.deliver(cin)
        self._seen[identity] = None
        if len(self._seen) > self.capacity:
            self._seen.popitem(last=False)
