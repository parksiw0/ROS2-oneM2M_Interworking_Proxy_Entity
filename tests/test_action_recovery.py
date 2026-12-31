"""D1 GetResult failure must not detach an active goal from ROS."""

import unittest
from concurrent.futures import Future
from types import SimpleNamespace
from unittest.mock import Mock, patch
from uuid import uuid4

from tf2_msgs.action import LookupTransform

from ipe.adapter.messages import make_input_example
from ipe.adapter.ros2 import GenericROS2Adapter, _ActionState
from ipe.core.models import ActionSpec


def ready(value):
    future = Future()
    future.set_result(value)
    return future


class ResultRecoveryTests(unittest.TestCase):
    def setUp(self):
        self.adapter = GenericROS2Adapter(Mock(), Mock(), Mock())
        self.spec = ActionSpec("robot", "/test", "tf2_msgs/action/LookupTransform")
        self.state = _ActionState(self.spec, Mock(), LookupTransform)
        self.adapter.actions["robot", "/test"] = self.state
        self.handle = Mock(accepted=True, stamp=SimpleNamespace(sec=1, nanosec=0))
        self.state.client.send_goal_async.return_value = ready(self.handle)
        self.gid = str(uuid4())
        self.response, self.feedback, self.result, self.status = Mock(), Mock(), Mock(), Mock()
        self.success = ready(SimpleNamespace(status=4, result=LookupTransform.Result()))

    def send(self):
        self.assertTrue(
            self.adapter.send_goal(
                self.spec,
                self.gid,
                make_input_example(LookupTransform.Goal),
                self.response,
                self.feedback,
                self.result,
                self.status,
            )
        )
        self.response.assert_called_once_with(self.gid, True, {"sec": 1, "nanosec": 0})

    def tick(self):
        due, _ = self.state.result_retries[self.gid]
        with patch("ipe.adapter.ros2.time.monotonic", return_value=due + 0.01):
            self.adapter.tick()

    def test_transient_failure_retains_cancel_and_status_without_resending_goal(self):
        failed = Future()
        failed.set_exception(RuntimeError("unavailable"))
        self.handle.get_result_async.side_effect = [
            RuntimeError("send failed"),
            failed,
            self.success,
        ]
        with self.assertLogs("ipe.adapter.ros2", "ERROR"):
            self.send()
            self.tick()
        self.state.status_callbacks[self.gid](self.gid, 2)
        self.status.assert_called_once_with(self.gid, 2)
        self.result.assert_not_called()
        self.adapter.cancel_goal(self.spec, self.gid, Mock())
        self.handle.cancel_goal_async.assert_called_once()
        self.tick()
        self.state.client.send_goal_async.assert_called_once()
        self.result.assert_called_once()
        self.assertEqual(self.result.call_args.args[:2], (self.gid, 4))
        self.assertFalse(
            self.state.handles or self.state.status_callbacks or self.state.result_retries
        )

    def test_unknown_status_waits_for_real_terminal_before_last_attempt(self):
        unknown = ready(SimpleNamespace(status=0))
        self.handle.get_result_async.side_effect = [unknown] * 4 + [self.success]
        self.send()
        for _ in range(3):
            self.tick()
        self.result.assert_not_called()
        self.assertFalse(self.state.result_retries)
        self.state.status_callbacks[self.gid](self.gid, 4)
        self.result.assert_called_once()
        self.assertEqual(self.result.call_args.args[1], 4)

    def test_removal_discards_scheduled_retries(self):
        self.handle.get_result_async.return_value = ready(SimpleNamespace(status=0))
        self.send()
        self.adapter.unbind_action(("robot", "/test"))
        self.adapter.tick()
        self.assertFalse(self.state.result_retries)
        self.handle.get_result_async.assert_called_once()
        self.result.assert_not_called()
