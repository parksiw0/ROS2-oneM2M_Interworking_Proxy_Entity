import time
import unittest
from unittest.mock import Mock, patch
from uuid import uuid4

from test_mapping import plan, provision

from ipe.adapter.messages import TranscodeError
from ipe.core.goals import GoalStates
from ipe.runtime.bindings import BindingRegistry
from ipe.runtime.inbound import InboundProcessor
from ipe.runtime.state import StatePersistence


class InvocationTests(unittest.TestCase):
    def setUp(self):
        rc = plan()
        _, result = provision(rc)
        reg = BindingRegistry(rc, result.path_map)
        self.keys = {}
        for key, route in result.routes.items():
            kind = route["kind"]
            reg.routes.add(key, kind, route["robot_id"], route["interface"])
            self.keys[kind] = key
        for kind, spec in (("service", rc.services[0]), ("action", rc.actions[0])):
            reg.specs_by_key[kind, spec.robot_id, spec.interface] = spec
        state = StatePersistence()
        self.addCleanup(state.close)
        self.ops = []
        out = Mock()
        out.put_terminal.side_effect = self.ops.append
        self.processor = InboundProcessor(reg, state, Mock(), out, Mock(), Mock())
        self.adapter = Mock()
        self.processor.attach_adapter(self.adapter, Mock())

    def submit(self, kind, payload):
        verdict = self.processor.catchup_admit(self.keys[kind], str(uuid4()), payload, None)
        self.processor.drain()
        return verdict

    def bodies(self, channel):
        return [op.content for op in self.ops if op.path.endswith("/" + channel)]

    @patch.object(InboundProcessor, "_input_example", return_value={})
    def test_invalid_catchup_and_rejoin(self, _example):
        with self.assertLogs("ipe", "ERROR"):
            self.assertEqual(self.submit("service", "bad"), "invalid")
        for key, spec in self.processor.registry.specs_by_key.items():
            self.processor.publish_contract(key, spec)
            self.processor.publish_contract(key, spec)
        examples = [op for op in self.ops if op.view == "input_example"]
        self.assertEqual(len(examples), 4)
        self.assertTrue(all(op.rn is None for op in examples))

    def test_catchup_checks_creator_without_blocking_later_ae_replies(self):
        import json

        from ipe.onem2m.resource_ops import ResourceOps

        reg = self.processor.registry
        reg.aei = "Cipe"
        reg.routes.add("d2", "d2_res", "d2", "/lab")
        self.processor.servers.is_responder = lambda ev, cr: cr == "Cvalid"
        self.processor.servers.receive = Mock()
        client = Mock()
        client.get.return_value.body = {
            "m2m:cnt": {
                "m2m:cin": [
                    {
                        "ri": f"id{i}",
                        "cr": cr,
                        "ct": "20261010T010101",
                        "con": json.dumps({"requestID": str(i)}),
                    }
                    for i, cr in enumerate(["Cipe", "Cother", "Cvalid"])
                ]
            }
        }
        sweeper = self.processor.catchup
        sweeper.ops = ResourceOps(client)
        sweeper.register("d2", "/lab/res")
        self.assertEqual(sweeper.sweep("test"), {"d2": 1})
        self.processor.drain()
        self.processor.servers.receive.assert_called_once()
        self.assertEqual(self.processor.servers.receive.call_args.args[0].event_id, "id2")

    def test_own_cancel_timeout_cannot_reject_the_next_goal(self):
        from ipe.onem2m.notification import parse_notification
        from ipe.runtime.exposure import CANCEL_TIMEOUT_PREFIX

        self.processor.registry.routes.add("cres", "d2_cres", "d2", "/lab")
        body = {"returnCode": 1, "goalsNowCanceling": []}
        rn = CANCEL_TIMEOUT_PREFIX + "123"
        cin = {"ri": "own", "rn": rn, "con": body}
        notif = parse_notification({"m2m:sgn": {"nev": {"net": 3, "rep": {"m2m:cin": cin}}}})
        self.assertEqual(self.processor.on_notify("cres", notif), "denied")
        self.assertEqual(self.processor.catchup_admit("cres", "own", body, None, rn=rn), "ignored")
        self.assertEqual(self.processor.catchup_admit("cres", "peer", body, None, rn="other"), "ok")

    def test_live_and_recovered_cancel_responses_keep_resource_name(self):
        from ipe.onem2m.notification import parse_notification

        self.processor.registry.routes.add("cres", "d2_cres", "d2", "/lab")
        self.processor.servers.receive = Mock()
        body = {"returnCode": 1, "goalsNowCanceling": []}
        cin = {"ri": "live", "rn": "live-name", "con": body}
        notif = parse_notification({"m2m:sgn": {"nev": {"net": 3, "rep": {"m2m:cin": cin}}}})
        self.assertEqual(self.processor.on_notify("cres", notif), "ok")
        self.processor.catchup_admit("cres", "old", body, None, rn="old-name")
        self.processor.drain()
        calls = self.processor.servers.receive.call_args_list
        self.assertEqual([call.args[0].cin_rn for call in calls], ["live-name", "old-name"])

    def test_service(self):
        with self.assertLogs("ipe", "ERROR"):
            self.assertEqual(self.submit("service", {"requestId": "abc"}), "invalid")
            self.assertEqual(
                self.submit("service", {"requestID": "00000000-0000-0000-0000-000000000000"}),
                "invalid",
            )
        rid = str(uuid4())
        payload = {"requestID": rid, "data": {"a": 3, "b": 4}}
        self.submit("service", payload)
        self.assertEqual(self.submit("service", payload), "duplicate")
        _, data, actual, callback = self.adapter.call_service.call_args.args
        self.assertEqual(actual, rid)
        self.assertEqual(data, payload["data"])
        callback({"sum": 7}, None)
        self.assertEqual(self.bodies("res"), [{"requestID": rid, "data": {"sum": 7}}])

    def test_out_of_order_service_responses(self):
        ids = [str(uuid4()) for _ in range(2)]
        for rid in ids:
            self.submit("service", {"requestID": rid, "data": {"a": 1, "b": 2}})
        for call in reversed(self.adapter.call_service.call_args_list):
            call.args[-1]({"sum": 3}, None)
        self.assertEqual([b["requestID"] for b in self.bodies("res")], ids[::-1])
        self.assertFalse(self.processor._service_pending)

    def test_errors(self):
        for code in ("BAD_REQUEST", "UNAVAILABLE", "CALL_FAILED", "INTERNAL", "TIMEOUT"):
            rid = str(uuid4())
            self.adapter.server_available.return_value = code != "UNAVAILABLE"
            self.adapter.call_service.side_effect = {
                "BAD_REQUEST": TranscodeError("a", "bad"),
                "INTERNAL": RuntimeError(),
            }.get(code)
            with patch("ipe.runtime.inbound.log"):
                self.submit("service", {"requestID": rid, "data": {}})
            if code == "CALL_FAILED":
                self.adapter.call_service.call_args.args[-1](None, "error")
            if code == "TIMEOUT":
                with patch("time.time", return_value=time.time() + 6):
                    self.processor.sweep_timeouts()
                self.adapter.forget_service_request.assert_called_once_with(rid)
                self.adapter.call_service.call_args.args[-1]({"sum": 7}, None)
            self.assertEqual(self.bodies("res")[-1], {"requestID": rid, "error": {"code": code}})
        self.assertEqual(len(self.bodies("res")), 5)

    def goal(self):
        gid = str(uuid4())
        self.submit("action_goal", {"goalID": gid, "data": {"order": 4}})
        _, actual, data, *callbacks = self.adapter.send_goal.call_args.args
        self.assertEqual((actual, data), (gid, {"order": 4}))
        return gid, callbacks

    def test_action_snapshots_and_cancel(self):
        gid, (response, feedback, result, status) = self.goal()
        stamp = {"sec": 1, "nanosec": 2}
        response(gid, True, stamp)
        self.assertEqual(self.bodies("gres"), [{"goalID": gid, "accepted": True, "stamp": stamp}])
        self.assertEqual(self.bodies("stat"), [{"goals": [{"goalID": gid, "status": 1}]}])
        status(gid, 2)
        status(gid, 2)
        for i in range(3):
            feedback(gid, {"sequence": [i]})
        self.assertEqual(len(self.bodies("fbck")), 3)
        self.assertEqual(self.bodies("fbck")[-1], {"goalID": gid, "data": {"sequence": [2]}})
        other, callbacks = self.goal()
        callbacks[0](other, True, stamp)
        self.submit("cancel", {"goalID": gid})
        self.assertFalse(self.bodies("cres"))
        self.assertEqual(len(self.bodies("stat")), 3)
        self.adapter.cancel_goal.call_args.args[-1](0)
        self.assertEqual(
            self.bodies("cres"), [{"returnCode": 0, "goalsNowCanceling": [{"goalID": gid}]}]
        )
        status(gid, 3)
        status(gid, 5)
        result(gid, 5, {})
        result(gid, 5, {})
        self.assertEqual(self.bodies("rslt"), [{"goalID": gid, "status": 5, "data": {}}])
        self.assertEqual([b["goals"][0]["status"] for b in self.bodies("stat")], [1, 2, 2, 3, 5])
        self.assertEqual(self.bodies("stat")[-1]["goals"][1], {"goalID": other, "status": 1})
        for goal, code in [(gid, 3), (str(uuid4()), 2)]:
            self.submit("cancel", {"goalID": goal})
            self.assertEqual(self.bodies("cres")[-1], {"returnCode": code, "goalsNowCanceling": []})

    def test_d1_timeout_does_not_conclude_goal(self):
        self.processor.registry.rc.actions[0].timeout_ms = 100
        gid, (response, _, result, status) = self.goal()
        response(gid, True, {"sec": 1, "nanosec": 0})
        with patch("time.monotonic", return_value=time.monotonic() + 1):
            self.processor.sweep_timeouts()
        self.assertFalse(self.bodies("rslt"))
        self.assertEqual(self.bodies("stat")[-1]["goals"][0]["status"], 1)
        status(gid, 2)
        result(gid, 4, {"sequence": [1]})
        self.assertEqual(self.bodies("rslt")[0]["status"], 4)

    def test_retention_keeps_later_deadlines_and_active_goals(self):
        states = GoalStates(5)
        emit = Mock()
        with patch("ipe.core.goals.time.monotonic") as clock:
            clock.return_value = 10
            for gid in ("a", "b", "active"):
                states.transition(gid, 1, emit)
            states.transition("b", 4, emit)
            clock.return_value = 12
            states.transition("a", 6, emit)
            clock.return_value = 15
            states.prune()
            self.assertEqual(states.status, {"a": 6, "active": 1})
            clock.return_value = 17
            states.prune()
            self.assertEqual(states.status, {"active": 1})

    def test_goal_retention_only_prunes_terminal_states(self):
        self.processor.registry.rc.policy["goal_retention_sec"] = 2
        gid, (response, _, result, _) = self.goal()
        stamp = {"sec": 1, "nanosec": 2}
        response(gid, True, stamp)
        result(gid, 6, {})
        other, (response, _, _, status) = self.goal()
        response(other, True, stamp)
        self.assertEqual(len(self.bodies("stat")[-1]["goals"]), 2)
        with patch("time.monotonic", return_value=time.monotonic() + 3):
            self.processor.sweep_timeouts()
        status(other, 2)
        self.assertEqual(self.bodies("stat")[-1], {"goals": [{"goalID": other, "status": 2}]})

    def test_rejection_and_result_error(self):
        gid, callbacks = self.goal()
        callbacks[0](gid, False, {"sec": 0, "nanosec": 0})
        self.assertFalse(self.bodies("stat"))
        self.assertFalse(self.bodies("gres")[0]["accepted"])
        gid, (response, _, result, status) = self.goal()
        status(gid, 2)
        response(gid, True, {"sec": 0, "nanosec": 0})
        self.submit("cancel", {"goalID": gid})
        self.adapter.cancel_goal.call_args.args[-1](1)
        result(gid, 0, None)
        self.assertEqual(len(self.bodies("stat")), 2)
        self.assertFalse(self.bodies("rslt"))
