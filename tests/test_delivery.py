import json
import threading
import time
import unittest
from dataclasses import asdict
from unittest.mock import Mock, patch

from test_mapping import plan

from ipe.core.command import CommandDispatchManager
from ipe.core.payload import ct_to_epoch, epoch_to_onem2m_ts, expiration_to_epoch
from ipe.core.pipeline import Op
from ipe.core.vocab import CLASS_OBSERVE_BULK, CLASS_TERMINAL
from ipe.onem2m.client import TransportError
from ipe.onem2m.late_join import LateJoinReader
from ipe.runtime.bindings import BindingRegistry
from ipe.runtime.exposure import Endpoint
from ipe.runtime.outbound import OutboundProcessor, decode_operation, encode_operation
from ipe.runtime.scheduling import SpoolSchedule
from ipe.runtime.state import StatePersistence


class DeliveryTests(unittest.TestCase):
    def setUp(self):
        self.rc = plan()
        self.state = StatePersistence()
        self.addCleanup(self.state.close)
        self.processor = OutboundProcessor(BindingRegistry(self.rc), self.state, [], Mock())

    def queue(self, topic, seq, expiry=None):
        self.processor._spool_op(
            Op(
                "create_cin",
                topic,
                {"data": seq},
                "r",
                topic,
                "history",
                CLASS_OBSERVE_BULK,
                reliable=True,
                expires_at=expiry,
            )
        )

    def test_parallel_topics_preserve_order(self):
        for topic, seq in [("a", 1), ("a", 2), ("b", 3)]:
            self.queue(topic, seq)
        ops = Mock()
        entered = threading.Event()
        release = threading.Event()

        def create(path, body, **kwargs):
            if body["data"] == 1:
                entered.set()
                release.wait(2)
            return Mock(created=True)

        ops.create_cin.side_effect = create
        worker = threading.Thread(target=self.processor._drain_spool, args=(ops,))
        worker.start()
        try:
            self.assertTrue(entered.wait(1))
            self.assertTrue(self.processor._drain_spool(ops))
            self.assertFalse(self.processor._drain_spool(ops))
        finally:
            release.set()
            worker.join()
        self.assertTrue(self.processor._drain_spool(ops))
        self.assertEqual([c.args[1]["data"] for c in ops.create_cin.call_args_list], [1, 3, 2])
        self.assertFalse(self.state.spool_counts())

    def test_stat_retry_cannot_overwrite_newer_snapshot(self):
        ops = Mock()
        ops.create_cin.side_effect = [
            TransportError("retry"),
            Mock(created=True),
            Mock(created=True),
        ]
        for status in (1, 2):
            body = {"goals": [{"goalID": "a", "status": status}]}
            self.processor.put_terminal(
                Op("create_cin", "/stat", body, "r", "act", "stat", CLASS_TERMINAL, reliable=True)
            )
        self.assertTrue(self.processor._drain_spool(ops))
        self.assertFalse(self.processor._drain_spool(ops))
        with patch("time.monotonic", return_value=time.monotonic() + 60):
            self.assertTrue(self.processor._drain_spool(ops))
            self.assertTrue(self.processor._drain_spool(ops))
        calls = ops.create_cin.call_args_list
        self.assertEqual([c.args[1]["goals"][0]["status"] for c in calls], [1, 1, 2])
        self.assertEqual(calls[0].kwargs["rn"], calls[1].kwargs["rn"])

    def test_d2_expired_requests_cannot_reach_the_responder_on_replay(self):
        endpoint = Endpoint.__new__(Endpoint)
        endpoint.outbound = self.processor
        endpoint.registry = self.processor.registry
        endpoint.spec = Mock(
            robot_id="r",
            interface="demo",
            timeouts={"timeout_ms": 100, "goal_timeout_ms": 200, "cancel_timeout_ms": 300},
        )
        for channel in ("req", "greq", "creq", "stat"):
            endpoint.registry.path_map["r", "demo", "d2_" + channel] = "/" + channel
            endpoint.write(channel, {})
        ops = Mock()
        with patch("time.time", return_value=time.time() + 1):
            for _ in range(4):
                self.assertTrue(self.processor._drain_spool(ops))
        self.assertEqual([c.args[0] for c in ops.create_cin.call_args_list], ["/stat"])

    def test_spool_encoding_preserves_wire_data_without_deep_copy(self):
        op = Op(
            "create_cin",
            "/stat",
            {"goals": [{"goalID": "가", "status": 4}], "samples": [1.5] * 360},
            "r",
            "act",
            "stat",
            CLASS_TERMINAL,
            reliable=True,
            rn="event_12",
            expires_at=444.5,
        )
        expected = json.dumps(asdict(op), ensure_ascii=False)
        payload = encode_operation(op)
        self.assertEqual(expected, payload)
        self.assertEqual(decode_operation(payload, op.queue_class, None), op)
        op.content["samples"].clear()
        self.assertEqual(payload, expected)

    def test_schedule_only_refreshes_changed_heads(self):
        schedule = SpoolSchedule()
        schedule.add("a", 1)
        with patch.object(schedule, "_refresh", wraps=schedule._refresh) as refresh:
            for i in range(2, 101):
                schedule.add("a", i)
            schedule.remove(23)
            refresh.assert_not_called()
            self.assertEqual(schedule.claim(0), ("a", 1))
            schedule.finish("a", 1, retry_at=None)
            refresh.assert_called_once_with("a")
        self.assertEqual(schedule.claim(0), ("a", 2))
        schedule.finish("a", 2, retry_at=100)
        schedule.add("a", 101)
        self.assertIsNone(schedule.claim(50))
        schedule.remove(2)
        self.assertEqual(schedule.claim(50), ("a", 3))

    def test_expired_retry(self):
        self.queue("scan", 1, time.time() - 1)
        ops = Mock()
        self.assertTrue(self.processor._drain_spool(ops))
        ops.create_cin.assert_not_called()

    def test_age_and_replay_are_independent_of_ros_fields(self):
        now = time.time()
        ct = epoch_to_onem2m_ts(now)
        self.assertAlmostEqual(expiration_to_epoch(ct), now, delta=0.001)
        self.assertLess(ct_to_epoch(ct, now, "Asia/Seoul"), now - 32000)
        spec = self.rc.topics[0]
        spec.confirm = "auto"
        publish = Mock(return_value=True)
        manager = CommandDispatchManager(publish)
        self.assertFalse(manager.dispatch(spec, {}, now - 60, time.monotonic()).published)
        publish.assert_not_called()
        received = []
        reader = LateJoinReader("TRANSIENT_LOCAL", received.append)
        body = {"expiresAt": 0, "sampleId": "user"}
        cins = [{"con": body, "ri": ri} for ri in ("1", "1", "2")]
        reader.start(lambda: None, lambda: cins)
        self.assertEqual(len(received), 2)
