"""Expiration during serialization must not submit HTTP or block later samples."""

import tempfile
import time
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

from test_delivery_workers import operation, wait_for

from ipe.onem2m.client import delivery_deadline
from ipe.onem2m.http_client import OneM2MHTTPClient
from ipe.onem2m.resource_ops import ResourceOps
from ipe.runtime.outbound import OutboundProcessor
from ipe.runtime.state import StatePersistence


class SerialExpiryTests(unittest.TestCase):
    def test_expiration_during_serialization_never_reaches_transport(self):
        with tempfile.TemporaryDirectory() as tmp:
            state = StatePersistence(path=str(Path(tmp) / "state.db"))
            client = OneM2MHTTPClient("http://127.0.0.1:9", "Ctest")
            registry = SimpleNamespace(
                rc=SimpleNamespace(recovery={}, policy={}, logging={}), status_paths={}
            )
            processor = OutboundProcessor(registry, state, [ResourceOps(client)], lambda _: None)
            op = operation(0)
            op.expires_at = time.time() + 10
            original = client._serialize

            def serialize(body):
                # Deterministically simulate time passing after the early check.
                delivery_deadline.set(time.time() - 1)
                return original(body)

            processor._spool_op(op)
            try:
                with (
                    patch.object(client, "_serialize", side_effect=serialize),
                    patch("requests.Session.send") as send,
                ):
                    processor.start()
                    wait_for(lambda: processor.diagnostics()["delivery_idle"])
                    send.assert_not_called()
                    self.assertEqual(state.spool_counts(), {})
            finally:
                processor.request_stop()
                processor.join()
                client.stop()
                state.close()

    def test_expired_deadline_context_is_restored_after_delivery(self):
        with tempfile.TemporaryDirectory() as tmp:
            state = StatePersistence(path=str(Path(tmp) / "state.db"))
            client = OneM2MHTTPClient("http://127.0.0.1:9", "Ctest")
            registry = SimpleNamespace(
                rc=SimpleNamespace(recovery={}, policy={}, logging={}), status_paths={}
            )
            processor = OutboundProcessor(registry, state, [ResourceOps(client)], lambda _: None)
            op = operation(0)
            op.expires_at = time.time() + 10
            original = client._serialize

            def serialize(body):
                delivery_deadline.set(time.time() - 1)
                return original(body)

            try:
                with (
                    patch.object(client, "_serialize", side_effect=serialize),
                    patch("requests.Session.send") as send,
                ):
                    self.assertTrue(processor._deliver(op, 0, 0, processor._ops_pool[0]))
                    send.assert_not_called()
                    self.assertIsNone(delivery_deadline.get())
            finally:
                client.stop()
                state.close()

    def test_mqtt_expiry_cleans_pending_request(self):
        from unittest.mock import Mock

        from ipe.onem2m.client import DeliveryExpired, MqttSpec
        from ipe.onem2m.mqtt_client import OneM2MMQTTClient

        transport = Mock()
        client = OneM2MMQTTClient(MqttSpec(), "cse", "base", origin="Ctest", paho_client=transport)
        token = delivery_deadline.set(time.time() - 1)
        try:
            with self.assertRaises(DeliveryExpired):
                client.create("/test", 4, {})
            transport.publish.assert_not_called()
            self.assertFalse(client._pending)
        finally:
            delivery_deadline.reset(token)

    def test_ros_rechecks_after_constructing_command(self):
        from unittest.mock import Mock

        from std_msgs.msg import String

        from ipe.adapter.ros2 import GenericROS2Adapter
        from ipe.core.command import CommandDispatchManager
        from ipe.core.models import TopicSpec
        from ipe.qos.models import QoSSpec

        publisher = Mock()
        spec = TopicSpec(
            "robot",
            "/cmd",
            "std_msgs/msg/String",
            "command",
            "historical",
            QoSSpec(lifespan_ms=100),
            access_enabled=True,
        )
        adapter = SimpleNamespace(
            commands={
                ("robot", "/cmd"): SimpleNamespace(
                    msg_class=String, publisher=publisher, applied_qos=spec.qos
                )
            }
        )

        def publish(spec, data, check):
            return GenericROS2Adapter.publish_command(adapter, spec, data, before_publish=check)

        manager = CommandDispatchManager(publish)
        with patch("ipe.core.command.time.time", side_effect=[10, 10.1]):
            outcome = manager.dispatch(spec, {"data": "ok"}, 10, time.monotonic())
        self.assertEqual(outcome.status, "expired")
        publisher.publish.assert_not_called()
