"""Compare indexed scheduling against the original priority/FIFO contract."""

from __future__ import annotations

import random
import unittest
from queue import Empty
from unittest.mock import patch

from ipe.core.vocab import CLASS_OBSERVE_BULK as BULK
from ipe.core.vocab import CLASS_OBSERVE_LATEST as LATEST
from ipe.core.vocab import CLASS_TERMINAL as TERMINAL
from ipe.runtime import queues
from ipe.runtime.queues import OutboundQueue

CLASSES = (TERMINAL, LATEST, BULK)


def operation(number, interface="a", view="history"):
    return {"id": number, "robot_id": "r", "interface": interface, "view": view}


class ReferenceQueue:
    def __init__(self, capacity):
        self.capacity = capacity
        self.lanes = {lane: [] for lane in CLASSES}
        self.active = set()
        self.dropped = {LATEST: 0, BULK: 0}

    def put(self, op, lane, key):
        items = self.lanes[lane]
        if lane == LATEST:
            for index, (_, previous_key) in enumerate(items):
                if key == previous_key:
                    items[index] = op, key
                    return True
        if len(items) == self.capacity:
            if lane == TERMINAL:
                return False
            items.pop(0)
            self.dropped[lane] += 1
        items.append((op, key))
        return True

    def take(self, claim):
        for lane in CLASSES:
            for index, (op, _) in enumerate(self.lanes[lane]):
                if not claim or op["interface"] not in self.active:
                    del self.lanes[lane][index]
                    if claim:
                        self.active.add(op["interface"])
                    return op
        raise Empty


class QueueTests(unittest.TestCase):
    def test_randomized_priority_fifo_coalescing_and_overflow(self):
        for seed in range(5):
            rng = random.Random(seed)
            queue = OutboundQueue(15)
            reference = ReferenceQueue(15)
            for number in range(4000):
                choice = rng.random()
                interface = str(rng.randrange(8))
                if choice < 0.65:
                    op = operation(number, interface, str(rng.randrange(3)))
                    lane = rng.choice(CLASSES)
                    # Sometimes deliberately coalesce across interface identities.
                    key = str(rng.randrange(8)) if number % 7 == 0 else (interface, op["view"])
                    self.assertEqual(queue.put(op, lane, key), reference.put(op, lane, key))
                elif choice < 0.83:
                    claim = rng.random() < 0.85
                    try:
                        expected = reference.take(claim)
                    except Empty:
                        with self.assertRaises(Empty):
                            queue.claim(0) if claim else queue.get(0)
                    else:
                        actual = queue.claim(0) if claim else queue.get(0)
                        self.assertEqual(actual, expected, (seed, number))
                elif choice < 0.94:
                    reference.active.discard(interface)
                    queue.release(operation(-1, interface))
                else:
                    self.assertEqual(
                        queue.try_claim(operation(-1, interface)), interface not in reference.active
                    )
                    reference.active.add(interface)
                self.assertEqual(
                    queue.depths(), {lane: len(items) for lane, items in reference.lanes.items()}
                )
                self.assertEqual(queue.dropped_counters(), reference.dropped)
                self.assertEqual(queue.snapshot()["outbound_inflight"], len(reference.active))
                self.assertEqual(
                    queue.idle(), not reference.active and not any(reference.lanes.values())
                )

    def test_blocked_prefix_does_not_require_backlog_scan(self):
        queue = OutboundQueue(10001)
        busy = operation(0)
        queue.try_claim(busy)
        for number in range(10000):
            queue.put(operation(number), BULK)
        expected = operation(10000, "independent")
        queue.put(expected, BULK)
        with patch.object(queues, "_derive_order_key", wraps=queues._derive_order_key) as derive:
            self.assertEqual(queue.claim(0), expected)
            self.assertLessEqual(derive.call_count, 2)

    def test_inflight_is_not_idle_and_release_restores_fifo(self):
        queue = OutboundQueue()
        queue.put(operation(1), BULK)
        first = queue.claim(0)
        self.assertTrue(queue.empty())
        self.assertFalse(queue.idle())
        queue.put(operation(2), BULK)
        with self.assertRaises(Empty):
            queue.claim(0)
        queue.release(first)
        self.assertEqual(queue.claim(0)["id"], 2)


if __name__ == "__main__":
    unittest.main()
