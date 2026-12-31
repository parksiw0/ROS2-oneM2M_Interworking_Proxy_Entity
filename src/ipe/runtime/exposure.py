"""TR-0079 D2 servers. All mutable request state belongs to the ROS executor."""

from __future__ import annotations

import logging
import re
import time
from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Any
from uuid import uuid4

from ipe.adapter.messages import from_canonical, parse_message
from ipe.core.goals import TERMINAL, GoalStates, cancel_response
from ipe.core.pipeline import Op
from ipe.core.vocab import CLASS_TERMINAL
from ipe.runtime.dispatcher import InboundEvent
from ipe.runtime.planning import Exposure

if TYPE_CHECKING:
    from ipe.runtime.bindings import BindingRegistry
    from ipe.runtime.outbound import OutboundProcessor

log = logging.getLogger(__name__)

# A responder may reuse the request CIN name under the separate cres CNT.
# This is optional. TR-0079 does not require a particular resource name.
CANCEL_REQUEST_PREFIX = "ipeCancel_"
# Identify local timeouts even if the CSE omits cr.
CANCEL_TIMEOUT_PREFIX = f"ipeCancelTimeout_{uuid4().hex}_"


def message(cls: Any, data: Any) -> Any:
    from rosidl_runtime_py.set_message import set_message_fields

    obj = cls()
    set_message_fields(obj, from_canonical(data, cls))
    return obj


def failure(response: Any, reason: str) -> Any:
    for name in ("success", "successful"):
        if isinstance(getattr(response, name, None), bool):
            setattr(response, name, False)
            for detail in ("message", "failure_reason"):
                if isinstance(getattr(response, detail, None), str):
                    setattr(response, detail, reason)
    return response


@dataclass
class Goal:
    gid: str
    handle: Any = None
    buffered: list[Any] = field(default_factory=list)
    canceled_result: dict[str, Any] | None = None


class Endpoint:
    def __init__(
        self, node: Any, spec: Exposure, registry: BindingRegistry, outbound: OutboundProcessor
    ):
        from rclpy.callback_groups import ReentrantCallbackGroup
        from rosidl_runtime_py.utilities import get_action, get_service

        self.node = node
        self.spec = spec
        self.registry = registry
        self.outbound = outbound
        self.group = ReentrantCallbackGroup()
        self.pending: dict[tuple[str, str], Any] = {}
        self.goals: dict[str, Goal] = {}
        self.accepted: dict[int, Goal] = {}
        self.states = GoalStates(registry.rc.policy.get("goal_retention_sec", 3600))
        self.canceling: str | None = None
        self._cancel_tail: Any = None
        self._cancel_rn: str | None = None
        self._unkeyed_rejection: dict[str, Any] | None = None
        self._missing_cancel_replies = 0
        if spec.branch == "services":
            self.cls = get_service(spec.ros_type)
            self.server = node.create_service(
                self.cls, spec.interface, self.call, callback_group=self.group
            )
        else:
            from rclpy.action import ActionServer

            self.cls = get_action(spec.ros_type)
            self.server = ActionServer(
                node,
                self.cls,
                spec.interface,
                self.execute,
                goal_callback=self.goal,
                cancel_callback=self.cancel,
                callback_group=self.group,
            )

    def close(self) -> None:
        if self.spec.branch == "services":
            self.node.destroy_service(self.server)
        else:
            self.server.destroy()

    def write(self, channel: str, body: dict[str, Any], *, rn: str | None = None) -> None:
        spec = self.spec
        view = "d2_" + channel
        path = self.registry.path_map[spec.robot_id, spec.interface, view]
        deadline_key = {
            "req": "timeout_ms",
            "greq": "goal_timeout_ms",
            "creq": "cancel_timeout_ms",
        }.get(channel)
        # Never start sending a queued request after the ROS caller timed out.
        expiry = time.time() + spec.timeouts[deadline_key] / 1000 if deadline_key else None
        self.outbound.put_terminal(
            Op(
                "create_cin",
                path,
                body,
                spec.robot_id,
                spec.interface,
                view,
                CLASS_TERMINAL,
                rn=rn,
                reliable=True,
                expires_at=expiry,
            )
        )

    def register(self, channel: str, uid: str) -> None:
        from rclpy.task import Future

        future = Future(executor=self.node.executor)
        self.pending[channel, uid] = future

    async def wait(self, channel: str, uid: str, timeout_key: str) -> Any:
        future = self.pending[channel, uid]

        def expired() -> None:
            if not future.done():
                # An anonymous rejection cannot close the window early. A
                # subsequent goal-specific acceptance must still be delivered.
                future.set_result(self._unkeyed_rejection if channel == "cres" else None)

        timer = self.node.create_timer(
            self.spec.timeouts[timeout_key] / 1000, expired, callback_group=self.group
        )
        try:
            return await future
        finally:
            self.node.destroy_timer(timer)
            self.pending.pop((channel, uid), None)

    def receive(self, channel: str, body: dict[str, Any], cin_rn: str | None = None) -> None:
        uid = body.get("requestID" if channel == "res" else "goalID")
        if channel == "cres":
            uid = self.canceling
            named = isinstance(cin_rn, str) and re.fullmatch(
                CANCEL_REQUEST_PREFIX + "[0-9a-f]{32}", cin_rn
            )
            if named and cin_rn != self._cancel_rn:
                return
            code = body.get("returnCode")
            if type(code) is not int or code not in range(4):
                return
            goals = body.get("goalsNowCanceling")
            if goals != cancel_response(uid or "", code)["goalsNowCanceling"]:
                return
            if code != 0 and not named:
                # Each timed-out request can still account for one negative
                # response. A lone late rejection must not suppress the next
                # request's expiry CIN, even when that request gets no reply.
                if self._missing_cancel_replies:
                    self._missing_cancel_replies -= 1
                elif uid is not None:
                    self._unkeyed_rejection = body
                return
        if not isinstance(uid, str):
            return
        if channel == "fbck":
            goal = self.goals.get(uid)
            if goal:
                try:
                    feedback = message(self.cls.Feedback, body.get("data"))
                    if goal.handle is None:
                        goal.buffered.append(feedback)
                    else:
                        goal.handle.publish_feedback(feedback)
                except Exception:
                    log.exception("invalid feedback for %s", uid)
            return
        future = self.pending.get((channel, uid))
        if future is None or future.done():
            return
        if channel == "res":
            if ("error" in body) == ("data" in body):
                return
            if "error" in body:
                error = body["error"]
                if not isinstance(error, dict) or error.get("code") not in (
                    "TIMEOUT",
                    "BAD_REQUEST",
                    "UNAVAILABLE",
                    "CALL_FAILED",
                    "INTERNAL",
                ):
                    return
            else:
                try:
                    body = {**body, "data": message(self.cls.Response, body["data"])}
                except Exception:
                    log.exception("invalid service response for %s", uid)
                    return
        if channel == "gres":
            stamp = body.get("stamp")
            if (
                type(body.get("accepted")) is not bool
                or not isinstance(stamp, dict)
                or type(stamp.get("sec")) is not int
                or not -(2**31) <= stamp["sec"] < 2**31
                or type(stamp.get("nanosec")) is not int
                or not 0 <= stamp["nanosec"] < 10**9
            ):
                return
        if channel == "rslt":
            if type(body.get("status")) is not int or body["status"] not in TERMINAL:
                return
            try:
                body = {**body, "data": message(self.cls.Result, body.get("data"))}
            except Exception:
                log.exception("invalid result for %s", uid)
                return
            # Separate subscriptions can deliver rslt before cres. ROS only
            # accepts CANCELED after its cancel callback has returned ACCEPT.
            if body["status"] == 5 and self.canceling == uid:
                self.goals[uid].canceled_result = body
                return
        future.set_result(body)

    async def call(self, request: Any, response: Any) -> Any:
        uid = str(uuid4())
        self.register("res", uid)
        self.write("req", {"requestID": uid, "data": parse_message(request)})
        reply = await self.wait("res", uid, "timeout_ms")
        if reply is None:
            self.write("res", {"requestID": uid, "error": {"code": "TIMEOUT"}})
            return failure(response, "TIMEOUT")
        if "error" in reply:
            return failure(response, str(reply["error"]))
        return reply["data"]

    def transition(self, gid: str, state: int) -> None:
        self.states.transition(gid, state, lambda body: self.write("stat", body))

    async def goal(self, request: Any) -> Any:
        from rclpy.action import GoalResponse

        gid = str(uuid4())
        self.register("gres", gid)
        self.register("rslt", gid)
        goal = Goal(gid)
        self.goals[gid] = goal
        self.write("greq", {"goalID": gid, "data": parse_message(request)})
        reply = await self.wait("gres", gid, "goal_timeout_ms")
        if reply is None:
            self.write(
                "gres", {"goalID": gid, "accepted": False, "stamp": {"sec": 0, "nanosec": 0}}
            )
        if not reply or not reply["accepted"]:
            self.goals.pop(gid)
            self.pending.pop(("rslt", gid))
            return GoalResponse.REJECT
        self.accepted[id(request)] = goal
        self.transition(gid, 1)
        return GoalResponse.ACCEPT

    async def execute(self, handle: Any) -> Any:
        goal = self.accepted[id(handle.request)]
        gid = goal.gid
        self.transition(gid, 2)
        goal.handle = handle
        for feedback in goal.buffered:
            handle.publish_feedback(feedback)
        goal.buffered.clear()
        reply = await self.wait("rslt", gid, "result_timeout_ms")
        if reply is None:
            status, result = 6, self.cls.Result()
            self.write("rslt", {"goalID": gid, "status": status, "data": parse_message(result)})
        else:
            status, result = reply["status"], reply["data"]
        if status == 5 and not handle.is_cancel_requested:
            # A canceled result must not bypass the ROS CANCELING transition.
            log.error("unexpected CANCELED result without cancellation for %s", gid)
            status, result = 6, self.cls.Result()
        {4: handle.succeed, 5: handle.canceled, 6: handle.abort}[status]()
        self.transition(gid, status)
        del self.goals[gid], self.accepted[id(handle.request)]
        return result

    async def cancel(self, handle: Any) -> Any:
        from rclpy.action import CancelResponse
        from rclpy.task import Future

        # A negative cres contains no goalID. Keep at most one unanswered
        # creq per action, but let further callbacks await their turn without
        # blocking the executor, feedback, or completion of unrelated goals.
        previous = self._cancel_tail
        gate = Future(executor=self.node.executor)
        self._cancel_tail = gate
        try:
            if previous is not None:
                await previous
            goal = self.accepted.get(id(handle.request))
            if goal is None or not handle.is_active or self.states.status.get(goal.gid) in TERMINAL:
                return CancelResponse.REJECT
            return await self._request_cancel(goal, handle)
        finally:
            if self._cancel_tail is gate:
                self._cancel_tail = None
            gate.set_result(None)

    async def _request_cancel(self, goal: Goal, handle: Any) -> Any:
        from rclpy.action import CancelResponse

        gid = goal.gid
        self.canceling = gid
        self._cancel_rn = CANCEL_REQUEST_PREFIX + uuid4().hex
        self.register("cres", gid)
        try:
            self.write("creq", {"goalID": gid}, rn=self._cancel_rn)
            reply = await self.wait("cres", gid, "cancel_timeout_ms")
        finally:
            self.canceling = None
            self._cancel_rn = None
            self._unkeyed_rejection = None
            self.pending.pop(("cres", gid), None)
        if reply is None:
            self._missing_cancel_replies += 1
            self.write("cres", cancel_response(gid, 1), rn=CANCEL_TIMEOUT_PREFIX + uuid4().hex)
        if reply and reply["returnCode"] == 0 and handle.is_active:
            self.transition(gid, 3)
            result = self.pending.get(("rslt", gid))
            if goal.canceled_result and result is not None and not result.done():
                result.set_result(goal.canceled_result)
            return CancelResponse.ACCEPT
        goal.canceled_result = None
        return CancelResponse.REJECT


class ExposureServers:
    def __init__(self, registry: BindingRegistry, outbound: OutboundProcessor):
        self.registry = registry
        self.outbound = outbound
        self.endpoints: dict[tuple[str, str], Endpoint] = {}

    def start(self, node: Any) -> None:
        for spec in self.registry.rc.servers:
            self.endpoints[spec.branch, spec.interface] = Endpoint(
                node, spec, self.registry, self.outbound
            )

    def close(self) -> None:
        for endpoint in self.endpoints.values():
            endpoint.close()
        self.endpoints.clear()

    def lookup(self, ev: InboundEvent) -> Endpoint | None:
        return self.endpoints.get(("services" if ev.kind == "d2_res" else "actions", ev.interface))

    def is_responder(self, ev: InboundEvent, creator: str) -> bool:
        endpoint = self.lookup(ev)
        return endpoint is not None and endpoint.spec.responder == creator

    def receive(self, ev: InboundEvent) -> None:
        endpoint = self.lookup(ev)
        if endpoint is not None:
            endpoint.receive(ev.kind.removeprefix("d2_"), ev.payload or {}, ev.cin_rn)
