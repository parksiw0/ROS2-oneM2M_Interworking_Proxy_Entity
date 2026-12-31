"""Wakeup, isolation, FIFO, concurrency, persistence and failure-path regression tests."""

from __future__ import annotations

import os
import tempfile
import threading
import time
import unittest
import uuid
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

from ipe.core.pipeline import Op
from ipe.core.vocab import CLASS_OBSERVE_BULK as BULK
from ipe.onem2m.client import OneM2MResponse, TransportError
from ipe.onem2m.resource_ops import CinResult
from ipe.runtime.outbound import OutboundProcessor
from ipe.runtime.state import StatePersistence


def operation(number, interface="a"):
    return Op(
        "create_cin",
        "/cse/" + interface,
        {"number": number},
        "r",
        interface,
        "history",
        BULK,
        reliable=True,
    )


def success():
    return CinResult(True, False, OneM2MResponse(201, {}, {}, 2001))


def wait_for(predicate, timeout=3):
    deadline = time.monotonic() + timeout
    while not predicate():
        if time.monotonic() >= deadline:
            raise AssertionError("condition did not become true")
        time.sleep(0.005)


class WorkerTests(unittest.TestCase):
    backend = "sqlite"

    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.options = {"path": str(Path(self.temp.name) / "state.db")}
        if self.backend == "postgresql":
            self.options = {
                "backend": self.backend,
                "dsn": os.environ["IPE_TEST_POSTGRES_DSN"],
                "schema": "ipe_worker_test_" + uuid.uuid4().hex,
            }
        self.state = StatePersistence(**self.options)
        self.processors = []

    def tearDown(self):
        for processor in self.processors:
            processor.request_stop()
            processor.join()
        self.state.close()
        if self.backend == "postgresql":
            import psycopg
            from psycopg import sql

            with psycopg.connect(self.options["dsn"], autocommit=True) as connection:
                connection.execute(
                    sql.SQL("DROP SCHEMA {} CASCADE").format(sql.Identifier(self.options["schema"]))
                )
        self.temp.cleanup()

    def processor(self, create, workers=1):
        registry = SimpleNamespace(
            rc=SimpleNamespace(recovery={"retry_delay_ms": 500}, policy={}, logging={}),
            status_paths={},
        )
        processor = OutboundProcessor(
            registry,
            self.state,
            [SimpleNamespace(create_cin=create) for _ in range(workers)],
            lambda _: None,
        )
        self.processors.append(processor)
        return processor

    def test_new_spool_work_wakes_idle_worker_without_poll_delay(self):
        sent = threading.Event()
        waiting = threading.Event()

        def create(*args, **kwargs):
            sent.set()
            return success()

        processor = self.processor(create)
        original_wait = processor._work.wait

        def wait(*args):
            waiting.set()
            return original_wait(*args)

        with patch.object(processor._work, "wait", side_effect=wait):
            processor.start()
            self.assertTrue(waiting.wait(2))
            processor._spool_op(operation(1))
            self.assertTrue(sent.wait(0.4), "new work waited for the old 0.5-second poll")
        wait_for(lambda: processor.diagnostics()["delivery_idle"])

    def test_notification_between_check_and_wait_is_not_lost(self):
        sent = threading.Event()
        processor = self.processor(lambda *a, **k: sent.set() or success())
        original_wait = processor._work.wait
        inserted = False

        def wait(version, timeout):
            nonlocal inserted
            if not inserted:
                inserted = True
                processor._spool_op(operation(1))
            original_wait(version, timeout)

        with patch.object(processor._work, "wait", side_effect=wait):
            processor.start()
            self.assertTrue(sent.wait(1))

    def test_failed_head_retains_fifo_but_other_interface_bypasses_long_backlog(self):
        first_failed = threading.Event()
        independent_sent = threading.Event()
        recover = threading.Event()
        delivered = []
        attempts = []

        def create(path, content, **kwargs):
            attempts.append((path, content["number"], time.monotonic()))
            if path.endswith("/a") and not recover.is_set():
                first_failed.set()
                raise TransportError("injected failure")
            delivered.append((path, content["number"]))
            if path.endswith("/b"):
                independent_sent.set()
            return success()

        processor = self.processor(create)
        for number in range(160):
            processor._spool_op(operation(number))
        processor.start()
        self.assertTrue(first_failed.wait(2))
        processor._spool_op(operation(999, "b"))
        self.assertTrue(independent_sent.wait(0.4), "unrelated work inherited retry delay")
        self.assertEqual([number for path, number, _ in attempts if path.endswith("/a")], [0])
        recover.set()
        wait_for(lambda: processor.diagnostics()["delivery_idle"], 5)
        self.assertEqual(
            [number for path, number in delivered if path.endswith("/a")], list(range(160))
        )
        a_attempts = [stamp for path, _, stamp in attempts if path.endswith("/a")]
        self.assertGreaterEqual(a_attempts[1] - a_attempts[0], 0.49)

    def test_all_workers_can_send_independent_spool_interfaces(self):
        entered = {name: threading.Event() for name in ("a", "b")}
        unblock = threading.Event()
        self.addCleanup(unblock.set)

        def create(path, *args, **kwargs):
            entered[path.rsplit("/", 1)[-1]].set()
            if not unblock.wait(3):
                raise AssertionError("test send was never released")
            return success()

        processor = self.processor(create, workers=2)
        processor._spool_op(operation(1, "a"))
        processor._spool_op(operation(2, "b"))
        processor.start()
        try:
            self.assertTrue(entered["a"].wait(1))
            self.assertTrue(entered["b"].wait(1), "worker 0 monopolized durable delivery")
            self.assertEqual(processor.diagnostics()["outbound_inflight"], 2)
            self.assertFalse(processor.diagnostics()["delivery_idle"])
        finally:
            unblock.set()
        wait_for(lambda: processor.diagnostics()["delivery_idle"])

    def test_single_interface_is_serialized_across_workers(self):
        lock = threading.Lock()
        active = 0
        overlap = []
        delivered = []

        def create(path, content, **kwargs):
            nonlocal active
            with lock:
                active += 1
                if active > 1:
                    overlap.append(content["number"])
            time.sleep(0.001)
            with lock:
                delivered.append(content["number"])
                active -= 1
            return success()

        processor = self.processor(create, workers=4)
        for number in range(80):
            processor._spool_op(operation(number))
        processor.start()
        wait_for(lambda: processor.diagnostics()["delivery_idle"])
        self.assertEqual(overlap, [])
        self.assertEqual(delivered, list(range(80)))

    def test_memory_reservation_release_wakes_blocked_spool(self):
        delivered = threading.Event()
        processor = self.processor(lambda *a, **k: delivered.set() or success())
        held = operation(0)
        processor.queue.try_claim(held)
        processor._spool_op(operation(1))
        processor.start()
        self.assertFalse(delivered.wait(0.05))
        processor.queue.release(held)
        self.assertTrue(delivered.wait(0.4))

    def test_concurrent_producers_and_workers_preserve_each_interface_fifo(self):
        delivered = {name: [] for name in ("a", "b", "c", "d")}
        errors = []

        def create(path, content, **kwargs):
            delivered[path.rsplit("/", 1)[-1]].append(content["number"])
            return success()

        processor = self.processor(create, workers=4)
        processor.start()

        def produce(interface):
            try:
                for number in range(100):
                    processor._spool_op(operation(number, interface))
            except Exception as exc:
                errors.append(exc)

        producers = [threading.Thread(target=produce, args=(name,)) for name in delivered]
        for producer in producers:
            producer.start()
        for producer in producers:
            producer.join(10)
        self.assertFalse(any(producer.is_alive() for producer in producers))
        self.assertEqual(errors, [])
        wait_for(lambda: processor.diagnostics()["delivery_idle"], 10)
        for numbers in delivered.values():
            self.assertEqual(numbers, list(range(100)))

    def test_evicted_head_does_not_leave_stale_schedule_entries(self):
        self.state.max_spool_entries = 2
        delivered = []
        processor = self.processor(
            lambda path, content, **k: delivered.append(content["number"]) or success()
        )
        with self.assertLogs("ipe.runtime.outbound", level="ERROR"):
            for number in range(5):
                processor._spool_op(operation(number))
        processor.start()
        wait_for(lambda: processor.diagnostics()["delivery_idle"])
        self.assertEqual(delivered, [3, 4])

    def test_capacity_does_not_evict_inflight_request(self):
        self.state.max_spool_entries = 1
        started = threading.Event()
        release = threading.Event()
        sent = []

        def create(path, content, **kwargs):
            started.set()
            release.wait(3)
            sent.append(content["number"])
            return success()

        processor = self.processor(create)
        processor._spool_op(operation(1))
        first = self.state.spool_list()[0]["id"]
        processor.start()
        try:
            self.assertTrue(started.wait(2))
            with self.assertLogs("ipe.runtime.outbound", level="ERROR"):
                processor._spool_op(operation(2))
            self.assertEqual([r["id"] for r in self.state.spool_list()], [first])
        finally:
            release.set()
        wait_for(lambda: processor.diagnostics()["delivery_idle"])
        self.assertEqual(sent, [1])

    def test_restart_replays_with_same_resource_name(self):
        first = self.processor(lambda *a, **k: success())
        op = operation(1)
        op.content["label"] = "로봇 🚀"
        first._spool_op(op)
        first.request_stop()
        first.join()
        self.state.close()
        self.state = StatePersistence(**self.options)
        received = []
        second = self.processor(
            lambda path, content, **k: received.append((content, k["rn"])) or success()
        )
        second.start()
        wait_for(lambda: second.diagnostics()["delivery_idle"])
        self.assertEqual(received, [(op.content, op.rn)])

    def test_delete_failure_keeps_row_for_retry_and_releases_interface(self):
        delivered = []
        processor = self.processor(
            lambda path, content, **k: delivered.append(k["rn"]) or success()
        )
        processor._spool_op(operation(1))
        original = self.state.spool_delete

        def delete(ids):
            if len(delivered) == 1:
                raise RuntimeError("injected commit failure")
            return original(ids)

        with (
            patch.object(self.state, "spool_delete", side_effect=delete),
            self.assertLogs("ipe.runtime.outbound", level="ERROR"),
        ):
            processor.start()
            wait_for(lambda: processor.diagnostics()["delivery_idle"])
        self.assertEqual(len(delivered), 2)
        self.assertEqual(delivered[0], delivered[1])


@unittest.skipUnless(os.environ.get("IPE_TEST_POSTGRES_DSN"), "isolated PostgreSQL DSN not set")
class PostgreSQLWorkerTests(WorkerTests):
    backend = "postgresql"


if __name__ == "__main__":
    unittest.main()
