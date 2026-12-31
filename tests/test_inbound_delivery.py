"""Real HTTP, state and queue regressions for oneM2M -> ROS2 delivery."""

from __future__ import annotations

import http.client
import json
import socket
import tempfile
import threading
import time
import unittest
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock

from ipe.onem2m.notification import parse_notification
from ipe.onem2m.notification_server import NotificationServer
from ipe.runtime.dispatcher import RouteTable
from ipe.runtime.inbound import InboundProcessor
from ipe.runtime.state import StatePersistence


def notification(number, **changes):
    cin = {
        "ri": f"cin-{number}",
        "ct": time.strftime("%Y%m%dT%H%M%S", time.gmtime()),
        "con": {"data": str(number)},
    }
    cin.update(changes)
    return {"m2m:sgn": {"nev": {"net": 3, "rep": {"m2m:cin": cin}}}}


def post(server, body):
    connection = http.client.HTTPConnection("127.0.0.1", server.port, timeout=5)
    try:
        connection.request("POST", "/notify/cmd", json.dumps(body))
        reply = connection.getresponse()
        reply.read()
        return reply.status, reply.getheader("X-M2M-RSC")
    finally:
        connection.close()


class InboundTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.state = StatePersistence(str(Path(self.temp.name) / "state.db"))
        self.addCleanup(self.state.close)
        routes = RouteTable()
        routes.add("cmd", "command", "robot", "/cmd")
        from ipe.core.models import TopicSpec
        from ipe.qos.models import QoSSpec

        self.spec = TopicSpec(
            "robot",
            "/cmd",
            "std_msgs/msg/String",
            "command",
            "historical",
            QoSSpec(),
            access_enabled=True,
        )
        registry = SimpleNamespace(
            routes=routes,
            routes_staging=threading.Event(),
            aei="Cipe",
            specs_by_key={("command", "robot", "/cmd"): self.spec},
            rc=SimpleNamespace(
                recovery={"inbound_max": 2},
                dispatch={"drain_budget": 32},
                cse=SimpleNamespace(timezone="UTC"),
                policy={},
            ),
        )
        self.outbound = SimpleNamespace(emit_event=Mock())
        self.processor = InboundProcessor(registry, self.state, None, self.outbound, None, Mock())
        self.adapter = SimpleNamespace(
            publish_command=Mock(return_value=True),
            track_command_ack=Mock(),
            validate_command=Mock(),
        )
        self.processor.attach_adapter(self.adapter, Mock())

    def test_overflow_can_retry_but_duplicate_is_not_published_twice(self):
        def accept(n):
            return self.processor.on_notify("cmd", parse_notification(notification(n)))

        self.assertEqual(accept(1), "ok")
        self.assertEqual(accept(1), "duplicate")
        self.assertEqual(accept(2), "ok")
        self.assertEqual(accept(3), "overflow")
        self.processor.drain()
        self.assertEqual(self.adapter.publish_command.call_count, 2)
        self.assertEqual(accept(3), "ok")
        self.processor.drain()
        self.assertEqual(accept(3), "duplicate")
        self.assertEqual(self.adapter.publish_command.call_count, 3)
        self.assertEqual(self.state.get_processed("robot", "/cmd", "cin-3")["state"], "succeeded")

    def test_malformed_or_wrong_event_never_enters_queue_or_ros(self):
        bad = [
            notification(1, ri=None),
            notification(1, ri=""),
            notification(1, con=None),
            notification(1, con="not JSON"),
            notification(1, ri=[]),
        ]
        wrong_event = notification(1)
        wrong_event["m2m:sgn"]["nev"]["net"] = 1
        bad.append(wrong_event)
        for body in bad:
            self.assertEqual(self.processor.on_notify("cmd", parse_notification(body)), "invalid")
        self.processor.drain()
        self.adapter.publish_command.assert_not_called()
        self.assertTrue(self.processor.queue.empty())

    def test_concurrent_duplicate_notifications_admit_once(self):
        with ThreadPoolExecutor(max_workers=8) as pool:
            results = list(
                pool.map(
                    lambda _: self.processor.on_notify("cmd", parse_notification(notification(1))),
                    range(80),
                )
            )
        self.assertEqual(results.count("ok"), 1)
        self.processor.drain()
        self.adapter.publish_command.assert_called_once()

    def test_publish_exception_is_terminal_and_does_not_stop_next_command(self):
        self.adapter.publish_command.side_effect = [ValueError("invalid payload"), True]
        for number in (1, 2):
            self.processor.on_notify("cmd", parse_notification(notification(number)))
        self.processor.drain()
        self.assertEqual(self.state.get_processed("robot", "/cmd", "cin-1")["state"], "rejected")
        self.assertEqual(self.state.get_processed("robot", "/cmd", "cin-2")["state"], "succeeded")


class NotificationServerTests(unittest.TestCase):
    def server(self, callback, **options):
        server = NotificationServer("127.0.0.1", 0, callback, **options)
        server.start()
        self.addCleanup(server.stop)
        return server

    def test_many_requests_reuse_sqlite_connections_and_close_sockets(self):
        with tempfile.TemporaryDirectory() as folder:
            state = StatePersistence(str(Path(folder) / "state.db"))

            def admit(path, notif):
                state.admit("robot", path, notif.cin_ri, notif.cin_ri, time.time())
                return "ok"

            server = self.server(admit, workers=4)
            before = len(list(Path("/proc/self/fd").iterdir()))
            try:
                with ThreadPoolExecutor(max_workers=8) as pool:
                    replies = list(pool.map(lambda n: post(server, notification(n)), range(500)))
                self.assertEqual(replies, [(200, "2000")] * 500)
                self.assertLessEqual(len(state._all_conns), 5)
                self.assertLess(len(list(Path("/proc/self/fd").iterdir())) - before, 30)
            finally:
                server.stop()
                state.close()

    def test_overload_is_explicit_and_server_recovers(self):
        entered, release = threading.Event(), threading.Event()

        def slow(*_):
            entered.set()
            release.wait(3)
            return "ok"

        server = self.server(slow, workers=1, pending_requests=0)
        with ThreadPoolExecutor(max_workers=1) as pool:
            first = pool.submit(post, server, notification(1))
            self.assertTrue(entered.wait(2))
            try:
                self.assertEqual(post(server, notification(2)), (503, "5207"))
            finally:
                release.set()
            self.assertEqual(first.result(2), (200, "2000"))
        self.assertEqual(post(server, notification(3)), (200, "2000"))

    def test_verification_does_not_admit_and_queue_overflow_is_not_acknowledged(self):
        admit = Mock(return_value="overflow")
        server = self.server(admit)
        self.assertEqual(post(server, {"m2m:sgn": {"vrq": True}}), (200, "2000"))
        admit.assert_not_called()
        self.assertEqual(post(server, notification(1)), (500, "5207"))

    def test_bad_lengths_and_oversized_body_are_rejected_before_admission(self):
        admit = Mock(return_value="ok")
        server = self.server(admit, max_body_bytes=512)
        for length, status in [("-1", 400), ("bad", 400), ("513", 413)]:
            with socket.create_connection(("127.0.0.1", server.port), timeout=2) as client:
                client.sendall(
                    f"POST /notify/cmd HTTP/1.0\r\nContent-Length: {length}\r\n\r\n".encode()
                )
                self.assertIn(f" {status} ".encode(), client.recv(4096))
        admit.assert_not_called()

    def test_stop_unblocks_incomplete_body_and_joins_handlers(self):
        admit = Mock(return_value="ok")
        server = self.server(admit, workers=1)
        with socket.create_connection(("127.0.0.1", server.port), timeout=2) as client:
            client.sendall(b"POST /notify/cmd HTTP/1.0\r\nContent-Length: 100\r\n\r\n{")
            deadline = time.monotonic() + 2
            while not server._httpd._requests and time.monotonic() < deadline:
                time.sleep(0.005)
            start = time.monotonic()
            server.stop()
            self.assertLess(time.monotonic() - start, 2)
            self.assertFalse(server._httpd._requests)
            admit.assert_not_called()
