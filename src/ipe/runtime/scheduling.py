"""Bounded indexes for ready interfaces and durable per-interface retries.

Payloads remain in the memory queue or the database. These indexes hold only
keys and sequence numbers. Callers provide synchronization.
"""

from __future__ import annotations

from collections import OrderedDict
from collections.abc import Hashable


class ReadyIndex:
    """One heap entry per key; replace/remove/pop cost O(log K), without tombstones."""

    def __init__(self) -> None:
        self._heap: list[tuple[float, int, Hashable]] = []
        self._positions: dict[Hashable, int] = {}
        self._serial = 0

    def __bool__(self) -> bool:
        return bool(self._heap)

    def set(self, key: Hashable, priority: float) -> None:
        self.discard(key)
        self._serial += 1
        self._positions[key] = len(self._heap)
        self._heap.append((priority, self._serial, key))
        self._up(len(self._heap) - 1)

    def discard(self, key: Hashable) -> None:
        index = self._positions.pop(key, None)
        if index is None:
            return
        last = self._heap.pop()
        if index < len(self._heap):
            self._heap[index] = last
            self._positions[last[2]] = index
            self._down(self._up(index))

    def peek(self) -> tuple[Hashable, float]:
        priority, _, key = self._heap[0]
        return key, priority

    def pop(self) -> Hashable:
        key, _ = self.peek()
        self.discard(key)
        return key

    def _swap(self, left: int, right: int) -> None:
        self._heap[left], self._heap[right] = self._heap[right], self._heap[left]
        self._positions[self._heap[left][2]] = left
        self._positions[self._heap[right][2]] = right

    def _up(self, index: int) -> int:
        while index and self._heap[index] < self._heap[(index - 1) // 2]:
            parent = (index - 1) // 2
            self._swap(index, parent)
            index = parent
        return index

    def _down(self, index: int) -> None:
        while 2 * index + 1 < len(self._heap):
            child = 2 * index + 1
            if child + 1 < len(self._heap) and self._heap[child + 1] < self._heap[child]:
                child += 1
            if self._heap[index] <= self._heap[child]:
                break
            self._swap(index, child)
            index = child


class SpoolSchedule:
    """Schedule each interface's oldest durable row; failed heads retain order."""

    def __init__(self) -> None:
        self._rows: dict[int, Hashable] = {}
        self._streams: dict[Hashable, OrderedDict[int, None]] = {}
        self._active: set[Hashable] = set()
        self._blocked: set[Hashable] = set()
        self._due: dict[Hashable, tuple[int, float]] = {}
        self._ready = ReadyIndex()
        self._retry = ReadyIndex()

    def add(self, key: Hashable, row_id: int) -> None:
        self._rows[row_id] = key
        stream = self._streams.get(key)
        if stream is None:
            stream = self._streams[key] = OrderedDict()
        stream[row_id] = None
        # Appending behind an existing head cannot change its readiness.
        if len(stream) == 1:
            self._refresh(key)

    def remove(self, row_id: int) -> None:
        key = self._rows.pop(row_id, None)
        if key is None:
            return
        stream = self._streams[key]
        is_head = next(iter(stream)) == row_id
        del stream[row_id]
        if not stream:
            del self._streams[key]
        if is_head:
            self._refresh(key)

    def _refresh(self, key: Hashable) -> None:
        self._ready.discard(key)
        self._retry.discard(key)
        stream = self._streams.get(key)
        if not stream:
            self._due.pop(key, None)
            self._blocked.discard(key)
            return
        head = next(iter(stream))
        due = self._due.get(key)
        if due is not None and due[0] != head:
            self._due.pop(key)
            due = None
        if key in self._active or key in self._blocked:
            return
        if due is None:
            self._ready.set(key, head)
        else:
            self._retry.set(key, due[1])

    def claim(self, now: float) -> tuple[Hashable, int] | None:
        while self._retry and self._retry.peek()[1] <= now:
            key = self._retry.pop()
            self._due.pop(key, None)
            self._refresh(key)
        if not self._ready:
            return None
        key = self._ready.pop()
        self._active.add(key)
        return key, next(iter(self._streams[key]))

    def block(self, key: Hashable) -> None:
        self._active.discard(key)
        self._blocked.add(key)

    def release_interface(self, key: Hashable) -> None:
        if key in self._blocked:
            self._blocked.remove(key)
            self._refresh(key)

    def finish(self, key: Hashable, row_id: int, *, retry_at: float | None) -> None:
        self._active.discard(key)
        if row_id in self._rows:
            if retry_at is None:
                self.remove(row_id)  # Removing the claimed head refreshes its successor.
                return
            self._due[key] = row_id, retry_at
        self._refresh(key)

    def retry_timeout(self, now: float) -> float | None:
        return max(0.0, self._retry.peek()[1] - now) if self._retry else None
