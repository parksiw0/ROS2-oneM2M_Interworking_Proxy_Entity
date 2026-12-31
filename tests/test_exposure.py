import unittest
from unittest.mock import Mock, patch
from uuid import UUID

from rclpy.action import CancelResponse, GoalResponse
from std_srvs.srv import SetBool
from test_mapping import provision
from tf2_msgs.action import LookupTransform

from ipe.adapter.messages import make_input_example
from ipe.runtime.bindings import BindingRegistry
from ipe.runtime.exposure import ExposureServers, Goal
from ipe.runtime.planning import resolve
from ipe.runtime.settings import load_config, validate_config


class ExposureTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        cfg = load_config()
        cfg["d2"] = {
            "services": [{"name": "/api/set", "type": "std_srvs/srv/SetBool", "responder": "AE"}],
            "actions": [
                {
                    "name": "/api/lookup",
                    "type": "tf2_msgs/action/LookupTransform",
                    "responder": "AE",
                }
            ],
        }
        rc = resolve(validate_config(cfg))
        _, result = provision(rc)
        self.paths = {
            route["input_cnt_path"].rsplit("/", 1)[-1] for route in result.routes.values()
        }
        out = Mock()
        self.writes = []
        out.put_terminal.side_effect = lambda op: self.writes.append(
            (op.path.split("/")[-1], op.content)
        )
        self.servers = ExposureServers(BindingRegistry(rc, result.path_map), out)
        self.node = Mock(executor=None)
        self.node.create_timer.side_effect = lambda _, expire, **kwargs: expire()
        with patch("rclpy.action.ActionServer"):
            self.servers.start(self.node)
        self.addCleanup(self.servers.close)

    async def test_invalid_responses_do_not_consume_requests(self):
        ep = self.servers.endpoints["services", "/api/set"]
        ep.register("res", "id")
        data = {"success": True, "message": "yes"}
        for fields in ({"data": data, "error": {"code": "TIMEOUT"}}, {"error": {}}):
            ep.receive("res", {"requestID": "id", **fields})
            self.assertFalse(ep.pending["res", "id"].done())
        ep.receive("res", {"requestID": "id", "data": data})
        self.assertTrue(ep.pending["res", "id"].result()["data"].success)
        ep = self.servers.endpoints["actions", "/api/lookup"]
        ep.register("gres", "gid")
        for stamp in (None, {"sec": 0, "nanosec": 10**9}):
            ep.receive("gres", {"goalID": "gid", "accepted": True, "stamp": stamp})
            self.assertFalse(ep.pending["gres", "gid"].done())

    async def test_cancel_result_before_cancel_response(self):
        ep = self.servers.endpoints["actions", "/api/lookup"]
        handle = Mock(request=LookupTransform.Goal())
        goal = Goal("gid", handle)
        ep.goals["gid"] = ep.accepted[id(handle.request)] = goal
        ep.register("rslt", "gid")
        ep.transition("gid", 1)
        ep.transition("gid", 2)

        def reply(*args, **kwargs):
            data = make_input_example(LookupTransform.Result)
            ep.receive("rslt", {"goalID": "gid", "status": 5, "data": data})
            self.assertFalse(ep.pending["rslt", "gid"].done())
            ep.receive("cres", {"returnCode": 0, "goalsNowCanceling": [{"goalID": "gid"}]})

        self.node.create_timer.side_effect = reply
        self.assertEqual(await ep.cancel(handle), CancelResponse.ACCEPT)
        self.assertEqual(ep.pending["rslt", "gid"].result()["status"], 5)
        self.assertEqual(ep.states.status["gid"], 3)

    async def test_service_timeout(self):
        self.assertEqual(self.paths, {"res", "gres", "cres", "rslt", "fbck", "decisions"})
        ep = self.servers.endpoints["services", "/api/set"]
        resp = await ep.call(SetBool.Request(data=True), SetBool.Response())
        self.assertFalse(resp.success)
        self.assertEqual(resp.message, "TIMEOUT")
        rid = self.writes[0][1]["requestID"]
        self.assertEqual(UUID(rid).version, 4)
        self.assertEqual(
            self.writes,
            [
                ("req", {"requestID": rid, "data": {"data": True}}),
                ("res", {"requestID": rid, "error": {"code": "TIMEOUT"}}),
            ],
        )

    async def test_action_timeout_and_early_feedback(self):
        ep = self.servers.endpoints["actions", "/api/lookup"]
        req = LookupTransform.Goal()
        self.assertEqual(await ep.goal(req), GoalResponse.REJECT)
        self.assertFalse(self.writes[-1][1]["accepted"])

        def reply(_, expire, **kw):
            if self.writes[-1][0] == "greq":
                gid = self.writes[-1][1]["goalID"]
                ep.receive("fbck", {"goalID": gid, "data": {}})
                ep.receive(
                    "gres", {"goalID": gid, "accepted": True, "stamp": {"sec": 1, "nanosec": 0}}
                )
            else:
                expire()

        self.node.create_timer.side_effect = reply
        self.assertEqual(await ep.goal(req), GoalResponse.ACCEPT)
        handle = Mock(request=req)
        result = await ep.execute(handle)
        self.assertIsInstance(result, LookupTransform.Result)
        handle.publish_feedback.assert_called_once()
        handle.abort.assert_called_once()
        self.assertEqual(
            [b["goals"][0]["status"] for channel, b in self.writes if channel == "stat"], [1, 2, 6]
        )
        self.assertFalse(ep.goals)
        self.assertFalse(ep.pending)
