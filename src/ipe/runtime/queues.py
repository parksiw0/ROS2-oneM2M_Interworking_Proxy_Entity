"""유한 런타임 큐 (DESIGN v3 §13.8).

InboundQueue는 control(먼저 드레인)/normal 2레인이고 put은 전부 논블로킹 —
False면 포화이며 호출자가 admission 상태 머신을 따른다.
OutboundQueue는 클래스별 정책: TERMINAL은 드롭 금지(포화 시 False, 호출자가
스풀로 강등), OBSERVE_LATEST는 키별 병합(최신 우선), OBSERVE_BULK는 oldest-drop.
"""

from __future__ import annotations

import logging
import threading
import time
from collections import OrderedDict, deque
from collections.abc import Callable, Hashable
from queue import Empty
from typing import Any

from ipe.core.vocab import (  # 정본은 vocab — 재export(기존 import 경로 호환)
    CLASS_OBSERVE_BULK,
    CLASS_OBSERVE_LATEST,
    CLASS_TERMINAL,
    OUTBOUND_CLASSES,
)
from ipe.runtime.scheduling import ReadyIndex


class ProvisioningQueue:
    """Coalesce maintenance jobs but retain successive graph changes in order."""

    KINDS = frozenset(
        {"recover", "reconcile", "catchup", "reconcile_discovery", "remove_interfaces", "cleanup"}
    )

    def __init__(self) -> None:
        self._condition = threading.Condition()
        self._pending: OrderedDict[str, Any] = OrderedDict()
        self._graphs: deque[Any] = deque(maxlen=64)

    def put(self, item: tuple[str, Any]) -> None:
        job, arg = item
        if job not in self.KINDS:
            raise ValueError(f"unknown provisioning job: {job!r}")
        with self._condition:
            if job == "reconcile_discovery":
                if len(self._graphs) == self._graphs.maxlen:
                    logging.getLogger(__name__).warning("graph backlog full, merging latest change")
                    self._graphs.pop()
                self._graphs.append(arg)
                arg = None
            if job == "remove_interfaces":
                merged = dict(self._pending.get(job, []))
                merged.update(arg)
                arg = list(merged.items())
            self._pending[job] = arg
            self._condition.notify()

    def get(self, timeout: float | None = None) -> tuple[str, Any]:
        with self._condition:
            if not self._condition.wait_for(lambda: bool(self._pending), timeout):
                raise Empty
            job, arg = self._pending.popitem(last=False)
            if job == "reconcile_discovery":
                arg = self._graphs.popleft()
                if self._graphs:
                    self._pending[job] = None
            return job, arg

    def qsize(self) -> int:
        with self._condition:
            return len(self._pending) + max(0, len(self._graphs) - 1)


class InboundQueue:
    """유한 2레인 인바운드 큐 (control 레인을 normal보다 먼저 드레인)."""

    def __init__(self, maxsize: int = 1000, control_maxsize: int = 64) -> None:
        if maxsize < 1 or control_maxsize < 1:
            raise ValueError("queue sizes must be >= 1")
        self._lock = threading.Lock()
        self._maxsize = maxsize
        self._control_maxsize = control_maxsize
        self._normal: deque[Any] = deque()
        self._control: deque[Any] = deque()

    def put_normal(self, item: Any) -> bool:
        """논블로킹. False면 normal 레인 포화."""
        with self._lock:
            if len(self._normal) >= self._maxsize:
                return False
            self._normal.append(item)
            return True

    def put_control(self, item: Any) -> bool:
        """논블로킹. control 레인은 normal 포화와 무관."""
        with self._lock:
            if len(self._control) >= self._control_maxsize:
                return False
            self._control.append(item)
            return True

    def get_batch(self, budget: int) -> list[Any]:
        """최대 `budget`개 드레인: control 레인 전부 먼저, 그다음 normal."""
        if budget < 1:
            return []
        out: list[Any] = []
        with self._lock:
            while self._control and len(out) < budget:
                out.append(self._control.popleft())
            while self._normal and len(out) < budget:
                out.append(self._normal.popleft())
        return out

    def depths(self) -> dict[str, int]:
        with self._lock:
            return {"control": len(self._control), "normal": len(self._normal)}

    def empty(self) -> bool:
        with self._lock:
            return not self._control and not self._normal


def _derive_latest_key(op: Any) -> Hashable | None:
    """op에서 (robot, interface, view) 키를 최선껏 추출."""
    if isinstance(op, dict):
        robot = op.get("robot_id", op.get("robot"))
        interface = op.get("interface")
        view = op.get("view")
    else:
        robot = getattr(op, "robot_id", getattr(op, "robot", None))
        interface = getattr(op, "interface", None)
        view = getattr(op, "view", None)
    if robot is None or interface is None:
        return None
    return (robot, interface, view)


def _derive_order_key(op: Any) -> Hashable:
    if isinstance(op, dict):
        robot = op.get("robot_id", op.get("robot"))
        interface = op.get("interface")
    else:
        robot = getattr(op, "robot_id", getattr(op, "robot", None))
        interface = getattr(op, "interface", None)
    if robot is None or interface is None:
        return ("__global__",)
    return (robot, interface)


class _OutboundLane:
    """FIFO entries plus a heap of unblocked interface heads."""

    def __init__(self, active: set[Hashable]) -> None:
        self.entries: OrderedDict[int, tuple[Any, Hashable]] = OrderedDict()
        self.streams: dict[Hashable, OrderedDict[int, None]] = {}
        self.ready = ReadyIndex()
        self.active = active

    def refresh(self, key: Hashable) -> None:
        stream = self.streams.get(key)
        if not stream or key in self.active:
            self.ready.discard(key)
        else:
            self.ready.set(key, next(iter(stream)))

    def put(self, sequence: int, op: Any) -> None:
        key = _derive_order_key(op)
        previous = self.entries.get(sequence)
        if previous is not None:
            if previous[1] == key:
                self.entries[sequence] = op, key
                return
            self._remove_from_stream(sequence, previous[1])
        self.entries[sequence] = op, key
        stream = self.streams.setdefault(key, OrderedDict())
        out_of_order = bool(stream) and sequence < next(reversed(stream))
        stream[sequence] = None
        # Explicit coalescing keys may change interface identity. Preserve the
        # original FIFO position even in that uncommon case.
        if out_of_order:
            self.streams[key] = OrderedDict.fromkeys(sorted(stream))
        self.refresh(key)

    def _remove_from_stream(self, sequence: int, key: Hashable) -> None:
        stream = self.streams[key]
        del stream[sequence]
        if not stream:
            del self.streams[key]
        self.refresh(key)

    def pop(self, sequence: int) -> Any:
        op, key = self.entries.pop(sequence)
        self._remove_from_stream(sequence, key)
        return op


class OutboundQueue:
    """Bounded priority/FIFO queue indexed by ready interface, not backlog length."""

    def __init__(
        self,
        maxsize: int = 5000,
        *,
        terminal_maxsize: int | None = None,
        bulk_maxsize: int | None = None,
        notify: Callable[[], None] | None = None,
        released: Callable[[Hashable], None] | None = None,
    ) -> None:
        if maxsize < 1:
            raise ValueError("maxsize must be >= 1")
        self._terminal_maxsize = terminal_maxsize if terminal_maxsize is not None else maxsize
        self._bulk_maxsize = bulk_maxsize if bulk_maxsize is not None else maxsize
        self._latest_maxsize = maxsize
        if self._terminal_maxsize < 1 or self._bulk_maxsize < 1:
            raise ValueError("queue sizes must be >= 1")
        self._cond = threading.Condition()
        self._active_keys: set[Hashable] = set()
        self._terminal = _OutboundLane(self._active_keys)
        self._latest = _OutboundLane(self._active_keys)
        self._bulk = _OutboundLane(self._active_keys)
        self._lanes = (self._terminal, self._latest, self._bulk)
        self._latest_by_key: dict[Hashable, int] = {}
        self._latest_keys: dict[int, Hashable] = {}
        self._sequence = 0
        self._dropped = {CLASS_OBSERVE_BULK: 0, CLASS_OBSERVE_LATEST: 0}
        self._notify = notify or (lambda: None)
        self._released = released or (lambda _key: None)

    def put(self, op: Any, class_: str, key: Hashable | None = None) -> bool:
        """Keep class priority, latest coalescing positions, and oldest-drop policy."""
        if class_ not in OUTBOUND_CLASSES:
            raise ValueError(f"unknown outbound class: {class_!r}")
        with self._cond:
            self._sequence += 1
            sequence = self._sequence
            if class_ == CLASS_TERMINAL:
                if len(self._terminal.entries) >= self._terminal_maxsize:
                    return False
                lane = self._terminal
            elif class_ == CLASS_OBSERVE_LATEST:
                if key is None:
                    key = _derive_latest_key(op)
                if key is None:
                    raise ValueError("OBSERVE_LATEST op needs a coalesce key")
                lane = self._latest
                if key in self._latest_by_key:
                    sequence = self._latest_by_key[key]
                else:
                    if len(lane.entries) >= self._latest_maxsize:
                        self._pop(lane, next(iter(lane.entries)))
                        self._dropped[class_] += 1
                    self._latest_by_key[key] = sequence
                    self._latest_keys[sequence] = key
            else:
                lane = self._bulk
                if len(lane.entries) >= self._bulk_maxsize:
                    self._pop(lane, next(iter(lane.entries)))
                    self._dropped[class_] += 1
            lane.put(sequence, op)
            self._cond.notify()
        self._notify()
        return True

    def _pop(self, lane: _OutboundLane, sequence: int) -> Any:
        op = lane.pop(sequence)
        if lane is self._latest:
            del self._latest_by_key[self._latest_keys.pop(sequence)]
        return op

    def _take(self, timeout: float | None, *, claim: bool) -> Any:
        deadline = None if timeout is None else time.monotonic() + timeout
        with self._cond:
            while True:
                for lane in self._lanes:
                    if claim:
                        if not lane.ready:
                            continue
                        key, sequence = lane.ready.peek()
                    else:
                        if not lane.entries:
                            continue
                        sequence = next(iter(lane.entries))
                    op = self._pop(lane, int(sequence))
                    if claim:
                        self._reserve(_derive_order_key(op))
                    return op
                remaining = None if deadline is None else deadline - time.monotonic()
                if remaining is not None and remaining <= 0:
                    raise Empty
                self._cond.wait(remaining)

    def get(self, timeout: float | None = None) -> Any:
        """Pop by class priority/FIFO without reserving an interface (shutdown)."""
        return self._take(timeout, claim=False)

    def get_nowait(self) -> Any:
        return self.get(timeout=0)

    def claim(self, timeout: float | None = None) -> Any:
        return self._take(timeout, claim=True)

    def _reserve(self, key: Hashable) -> None:
        self._active_keys.add(key)
        for lane in self._lanes:
            lane.ready.discard(key)

    def try_claim_key(self, key: Hashable) -> bool:
        with self._cond:
            if key in self._active_keys:
                return False
            self._reserve(key)
            return True

    def try_claim(self, op: Any) -> bool:
        return self.try_claim_key(_derive_order_key(op))

    def release_key(self, key: Hashable) -> None:
        with self._cond:
            self._active_keys.discard(key)
            for lane in self._lanes:
                lane.refresh(key)
            self._cond.notify_all()
        # Never call back into the spool scheduler while holding the queue lock.
        self._released(key)
        self._notify()

    def release(self, op: Any) -> None:
        self.release_key(_derive_order_key(op))

    def _depths(self) -> dict[str, int]:
        return dict(
            zip(
                (CLASS_TERMINAL, CLASS_OBSERVE_LATEST, CLASS_OBSERVE_BULK),
                (len(lane.entries) for lane in self._lanes),
                strict=True,
            )
        )

    def snapshot(self) -> dict[str, Any]:
        with self._cond:
            return {"outbound": self._depths(), "outbound_inflight": len(self._active_keys)}

    def depths(self) -> dict[str, int]:
        with self._cond:
            return self._depths()

    def dropped_counters(self) -> dict[str, int]:
        with self._cond:
            return dict(self._dropped)

    def empty(self) -> bool:
        with self._cond:
            return not any(lane.entries for lane in self._lanes)

    def idle(self) -> bool:
        with self._cond:
            return not (self._active_keys or any(lane.entries for lane in self._lanes))
