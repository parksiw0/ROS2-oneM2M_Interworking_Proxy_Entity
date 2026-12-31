"""Request admission, command/service/action execution, approvals, and QoS requests."""

from __future__ import annotations

import logging
import threading
import time
from collections.abc import Callable
from contextlib import suppress
from typing import TYPE_CHECKING, Any
from uuid import UUID, uuid4

from ipe.adapter.messages import TranscodeError
from ipe.core.command import CommandDispatchManager
from ipe.core.goals import TERMINAL, GoalStates, cancel_response
from ipe.core.models import ActionSpec, ServiceSpec, TopicSpec
from ipe.core.payload import ct_to_epoch as _ct_to_epoch
from ipe.core.payload import expiration_to_epoch
from ipe.core.pipeline import Op
from ipe.core.transaction import ActionTransactionManager, ServiceTransactionManager
from ipe.core.vocab import CLASS_TERMINAL
from ipe.onem2m.catchup import CatchUpSweeper
from ipe.onem2m.notification import Notification
from ipe.onem2m.resource_ops import ResourceOps
from ipe.runtime.dispatcher import InboundEvent
from ipe.runtime.exposure import CANCEL_TIMEOUT_PREFIX, ExposureServers
from ipe.runtime.queues import InboundQueue
from ipe.runtime.state import StatePersistence

if TYPE_CHECKING:
    from ipe.runtime.bindings import BindingRegistry
    from ipe.runtime.outbound import OutboundProcessor
    from ipe.runtime.status import StatusPublisher

log = logging.getLogger(__name__)


class InboundProcessor:
    def __init__(
        self,
        registry: BindingRegistry,
        state: StatePersistence,
        prov_ops: ResourceOps,
        outbound: OutboundProcessor,
        status: StatusPublisher,
        on_binding_event: Callable[[InboundEvent], None],
    ) -> None:
        self.servers = ExposureServers(registry, outbound)
        self.registry = registry
        self.state = state
        self.outbound = outbound
        self.status = status
        self._on_binding_event = on_binding_event
        self.adapter: Any = None
        self._wake: Callable[[], None] = lambda: None
        rec = registry.rc.recovery
        self.queue = InboundQueue(
            maxsize=rec.get("inbound_max", 1000), control_maxsize=rec.get("control_lane_max", 64)
        )
        self._admission_lock = threading.Lock()
        self.catchup = CatchUpSweeper(state, prov_ops, self.catchup_admit)
        self.svc_tx = ServiceTransactionManager(state)
        self.act_tx = ActionTransactionManager(state)
        self.cmd_mgr = CommandDispatchManager(
            self._publish_command,
            lambda spec, payload: self.adapter.validate_command(spec, payload),
        )
        self._inflight: dict[tuple[str, str], set[str]] = {}
        self._goals: dict[tuple[str, str], GoalStates] = {}
        self._goal_deadlines: dict[str, float] = {}
        self._service_pending: dict[str, InboundEvent] = {}
        self._confirm_pending: dict[str, tuple[str, str, str]] = {}
        self._approval_prompter: Any = None
        self._approval_requests_emitted: set[str] = set()

    def attach_adapter(self, adapter: Any, wake: Callable[[], None]) -> None:
        self.adapter = adapter
        self._wake = wake

    def enqueue_internal(self, event: InboundEvent) -> bool:
        if not self.queue.put_control(event):
            return False
        self._wake()
        return True

    def _handle_internal(self, event: InboundEvent) -> None:
        if event.kind == "_control_approval":
            self._apply_popup_control_decision(event)
        else:
            self._on_binding_event(event)

    def diagnostics(self) -> dict[str, Any]:
        return {"inbound": self.queue.depths(), "pending_confirm": dict(self._confirm_pending)}

    def sweep_timeouts(self) -> None:
        now = time.time()
        for corr in self.svc_tx.sweep_timeouts(now):
            ev = self._service_pending.pop(corr, None)
            if ev is not None:
                self.adapter.forget_service_request(corr)
                self._service_response(ev, corr, code="TIMEOUT")
            self._finish_timed_out(corr, now)
            self.outbound.emit_event(
                "serviceStatus", "warning", {"event": "timeout", "requestID": corr}
            )
        for endpoint in self.servers.endpoints.values():
            endpoint.states.prune()
        for states in self._goals.values():
            states.prune()
        for goal, deadline in list(self._goal_deadlines.items()):
            if time.monotonic() >= deadline:
                # A D1 local timeout cannot terminate a ROS goal. Keep listening.
                del self._goal_deadlines[goal]
                self.outbound.emit_event(
                    "actionStatus", "warning", {"event": "timeout", "goalID": goal}
                )

    def _finish_timed_out(self, corr: str, now: float) -> None:
        for (robot, iface), requests in list(self._inflight.items()):
            if corr in requests:
                self._finish(robot, iface, corr, "failed", now)

    def shutdown(self, spin_once: Callable[[float], None]) -> None:
        now = time.time()
        for ev in self.queue.get_batch(10_000):
            corr = ev.dedup_corr or ev.correlation_id or ev.event_id or ""
            if ev.kind == "cancel":
                with suppress(Exception):
                    self._dispatch_one(ev, corr)
            elif ev.kind.startswith("_"):
                continue
            else:
                if ev.kind == "service":
                    self._service_response(ev, corr, code="UNAVAILABLE")
                if ev.kind == "action_goal":
                    self._write(
                        ev,
                        "goalResponse",
                        {"goalID": corr, "accepted": False, "stamp": {"sec": 0, "nanosec": 0}},
                        rn=f"gres_{corr}",
                    )
                self.outbound.emit_event(
                    self._status_category(ev.kind),
                    "warning",
                    {
                        "event": "rejected",
                        "reason": "shuttingDown",
                        "interface": ev.interface,
                        "robot": ev.robot_id,
                        "correlationId": corr,
                    },
                )
                self._finish(ev.robot_id, ev.interface, corr, "shuttingDown", now)
        active_states = {"invoked", "goalSent", "goalAccepted", "executing", "canceling"}
        deadline = time.monotonic() + 5.0
        while time.monotonic() < deadline:
            if not any(t["state"] in active_states for t in self.state.active_transactions()):
                break
            with suppress(Exception):
                spin_once(0.2)
        now = time.time()
        for tx in self.state.active_transactions():
            if tx["state"] in active_states:
                terminal = "shutdownAbandoned" if tx["kind"] == "action" else "failed"
                self.state.update_transaction(tx["corr_id"], terminal, now)
                if tx["kind"] == "service":
                    rid = tx["corr_id"]
                    pending = self._service_pending.pop(rid, None)
                    if pending is not None:
                        self.adapter.forget_service_request(rid)
                        self._service_response(pending, rid, code="UNAVAILABLE")
                        self._finish(pending.robot_id, pending.interface, rid, "failed", now)
                self.outbound.emit_event(
                    "actionStatus" if tx["kind"] == "action" else "serviceStatus",
                    "warning",
                    {"event": "shutdownAbandoned", "correlationId": tx["corr_id"]},
                )

    def on_notify(self, path_key: str, notif: Notification) -> str:
        with self._admission_lock:
            return self._admit(path_key, notif)

    def catchup_admit(
        self,
        path_key: str,
        cin_ri: str,
        con: dict[str, Any] | None,
        ct: str | None,
        et: str | None = None,
        cr: str | None = None,
        rn: str | None = None,
    ) -> str:
        notif = Notification(
            vrq=False,
            sur=None,
            net=3,
            cr=cr,
            cin_ri=cin_ri,
            cin_ct=ct,
            cin_et=et,
            cin_rn=rn,
            con=con,
            raw={},
        )
        with self._admission_lock:
            verdict = self._admit(path_key, notif)
            # Skip a foreign creator or our own timeout CIN. Only a temporary
            # routing gap should stop the sweep before subsequent AE replies.
            if verdict == "denied" and self.registry.routes.get(path_key) is not None:
                return "ignored"
            return verdict

    def _admit(self, path_key: str, notif: Notification) -> str:
        if (
            notif.net != 3
            or not isinstance(notif.cin_ri, str)
            or not notif.cin_ri
            or not isinstance(notif.con, dict)
        ):
            log.error("invalid CIN notification on %s", path_key)
            return "invalid"
        ev = self.registry.routes.route(path_key, notif)
        if ev is None:
            if self.registry.routes_staging.is_set():
                return "denied"
            self.outbound.emit_event(
                "ipeHealth", "warning", {"event": "unknownRoute", "path_key": path_key}
            )
            return "invalid"
        if (
            ev.kind == "d2_cres"
            and isinstance(notif.cin_rn, str)
            and notif.cin_rn.startswith(CANCEL_TIMEOUT_PREFIX)
        ):
            return "denied"
        if notif.cr is not None and notif.cr == self.registry.aei:
            return "denied"  # 알림 루프 방지 불변식 (cr == 자기 aei)
        if ev.kind.startswith("d2_") and notif.cr and not self.servers.is_responder(ev, notif.cr):
            return "denied"
        if ev.kind in ("service", "action_goal", "cancel"):
            try:
                value = ev.correlation_id
                if (
                    not isinstance(value, str)
                    or (ev.kind == "service" and UUID(value).version != 4)
                    or str(UUID(value)) != value.lower()
                ):
                    raise ValueError
            except ValueError:
                log.error("invalid correlation UUID on %s", path_key)
                return "invalid"
        if ev.kind == "decision":
            if not isinstance(ev.correlation_id, str) or not ev.correlation_id:
                return "invalid"
            corr = ev.event_id or ev.correlation_id or ""
        elif ev.kind == "cancel":
            corr = f"cancel:{ev.event_id or ev.correlation_id or ''}"
        else:
            corr = ev.correlation_id or ev.event_id or ""
        ev.dedup_corr = corr  # 드레인의 CAS가 반드시 같은 키를 봐야 한다
        now = time.time()
        verdict = self.state.admit(ev.robot_id, ev.interface, corr, ev.event_id or "", now)
        if verdict == "duplicate":
            self.outbound.emit_event(
                self._status_category(ev.kind),
                "info",
                {
                    "event": "duplicate",
                    "interface": ev.interface,
                    "robot": ev.robot_id,
                    "correlationId": corr,
                },
            )
            return "duplicate"
        ev.ingest_monotonic = time.monotonic()
        # Preserve greq/creq order even when both arrived before executor drain.
        ok = self.queue.put_normal(ev)
        if not ok:
            self.state.mark_overflow(ev.robot_id, ev.interface, corr, now)
            log.error("inbound overflow: %s (%s)", path_key, corr)
            return "overflow"
        self.catchup.mark_processed(path_key, ev.ct)
        self._wake()
        return "ok"

    @staticmethod
    def _status_category(kind: str) -> str:
        return {
            "command": "commandStatus",
            "service": "serviceStatus",
            "action_goal": "actionStatus",
            "cancel": "actionStatus",
            "decision": "provisioningStatus",
        }.get(kind, "ipeHealth")

    def drain(self) -> None:
        budget = int(self.registry.rc.dispatch.get("drain_budget", 32))
        for ev in self.queue.get_batch(budget):
            corr = ev.dedup_corr or ev.correlation_id or ev.event_id or ""
            try:
                self._dispatch_one(ev, corr)
            except Exception as e:
                log.exception("dispatch failed for %s/%s", ev.kind, ev.interface)
                self.outbound.emit_event(
                    self._status_category(ev.kind),
                    "error",
                    {
                        "event": "dispatchError",
                        "interface": ev.interface,
                        "robot": ev.robot_id,
                        "error": str(e),
                        "correlationId": corr,
                    },
                )
                self._finish(ev.robot_id, ev.interface, corr, "failed", time.time())
        if not self.queue.empty():
            self._wake()

    def _dispatch_one(self, ev: InboundEvent, corr: str) -> None:
        if ev.kind.startswith("_"):
            self._handle_internal(ev)
            return
        if not self.state.cas_dispatch(ev.robot_id, ev.interface, corr, time.time()):
            return
        if ev.kind.startswith("d2_"):
            self.servers.receive(ev)
            self._finish(ev.robot_id, ev.interface, corr, "succeeded", time.time())
        elif ev.kind == "command":
            self._dispatch_command(ev, corr)
        elif ev.kind == "service":
            self._dispatch_service(ev, corr)
        elif ev.kind == "action_goal":
            self._dispatch_goal(ev, corr)
        elif ev.kind == "cancel":
            self._dispatch_cancel(ev, corr)
        elif ev.kind == "decision":
            self._dispatch_decision(ev, corr)
        else:
            self.outbound.emit_event(
                "ipeHealth", "warning", {"event": "unhandledKind", "kind": ev.kind}
            )
            self._finish(ev.robot_id, ev.interface, corr, "rejected", time.time())

    def _publish_command(
        self, spec: TopicSpec, payload: dict[str, Any], before_publish: Callable[[], None]
    ) -> bool:
        return bool(self.adapter.publish_command(spec, payload, before_publish=before_publish))

    def _dispatch_command(self, ev: InboundEvent, corr: str) -> None:
        spec = self.registry.specs_by_key.get(("command", ev.robot_id, ev.interface))
        now = time.time()
        if spec is None:
            self.outbound.emit_event(
                "commandStatus",
                "error",
                {
                    "event": "rejected",
                    "reason": "notBound",
                    "interface": ev.interface,
                    "robot": ev.robot_id,
                    "commandId": corr,
                },
            )
            self._finish(ev.robot_id, ev.interface, corr, "rejected", now)
            return
        payload = dict(ev.payload or {})
        outcome = self.cmd_mgr.dispatch(
            spec,
            payload,
            _ct_to_epoch(ev.ct, cse_timezone=self.registry.rc.cse.timezone),
            getattr(ev, "ingest_monotonic", None) or time.monotonic(),
            cin_expires_at=expiration_to_epoch(ev.et, cse_timezone=self.registry.rc.cse.timezone),
            expiration_present=ev.et is not None,
        )
        if outcome.status == "rejected":
            log.error("command rejected on %s: %s", ev.interface, outcome.detail)
        if outcome.published:
            self.adapter.track_command_ack(
                spec, corr, self.registry.rc.policy.get("command_ack_timeout_ms", 5000)
            )
        if outcome.status == "approvalRequired":
            self._request_control_approval(spec, payload)
        self.outbound.emit_event(
            "commandStatus",
            "info" if outcome.published else "warning",
            {
                "event": outcome.status,
                "interface": ev.interface,
                "robot": ev.robot_id,
                "commandId": corr,
                "detail": outcome.detail,
                "clamped": outcome.clamped,
            },
        )
        terminal = {
            "published": "succeeded",
            "expired": "expired",
            "accessDenied": "accessDenied",
        }.get(outcome.status, "rejected")
        self._finish(ev.robot_id, ev.interface, corr, terminal, time.time())

    def _request_control_approval(
        self,
        spec: TopicSpec,
        payload: dict[str, Any],
    ) -> None:
        from ipe.runtime.approval import (
            ApprovalRequest,
            DesktopApprovalPrompt,
            command_preview,
            control_approval_id,
        )

        if not spec.msg_type:
            return
        proposal_id = control_approval_id(
            spec.robot_id,
            spec.interface,
            spec.msg_type,
        )
        key = ("command", spec.robot_id, spec.interface)
        self._confirm_pending[proposal_id] = key
        preview = command_preview(payload)
        if proposal_id not in self._approval_requests_emitted:
            self._approval_requests_emitted.add(proposal_id)
            ae = f"/{self.registry.rc.cse.cse_base}/{self.registry.rc.cse.ae_name}"
            self.outbound.put_terminal(
                Op(
                    "create_cin",
                    f"{ae}/config/pendingMappingProposal",
                    {
                        "proposalId": proposal_id,
                        "kind": "command",
                        "robot": spec.robot_id,
                        "interface": spec.interface,
                        "type": spec.msg_type,
                        "reason": "firstUseOfAmbiguousTopic",
                        "commandPreview": preview,
                    },
                    spec.robot_id,
                    spec.interface,
                    "proposal",
                    CLASS_TERMINAL,
                    rn=f"pmp_{proposal_id}"[:60],
                )
            )
        if self._approval_prompter is None:
            self._approval_prompter = DesktopApprovalPrompt(self._enqueue_popup_control_decision)
        self._approval_prompter.request(
            ApprovalRequest(
                proposal_id=proposal_id,
                robot_id=spec.robot_id,
                interface=spec.interface,
                msg_type=spec.msg_type,
                preview=preview,
            )
        )

    def _enqueue_popup_control_decision(self, request: Any, decision: str) -> None:
        ev = InboundEvent(
            kind="_control_approval",
            robot_id=request.robot_id,
            interface=request.interface,
            correlation_id=request.proposal_id,
            event_id=f"popup:{time.time_ns()}",
            payload={"proposalId": request.proposal_id, "decision": decision},
            ct=None,
        )
        if not self.queue.put_control(ev):
            log.error("control lane full: popup decision was not applied")
            return
        self._wake()

    def _apply_popup_control_decision(self, ev: InboundEvent) -> None:
        payload = ev.payload or {}
        self._apply_control_decision(
            str(payload.get("proposalId", "")),
            str(payload.get("decision", "")),
            source="popup",
        )

    @staticmethod
    def _control_approval_record(spec: TopicSpec) -> dict[str, str]:
        return {
            "robot": spec.robot_id,
            "interface": spec.interface,
            "type": spec.msg_type or "",
        }

    def apply_saved_control_approvals(self, rc: Any) -> None:
        from ipe.runtime.approval import control_approval_id

        saved = self.state.get_kv("control_approvals", {})
        for spec in rc.topics:
            if spec.direction != "both" or spec.confirm != "on_first_use" or not spec.msg_type:
                continue
            proposal_id = control_approval_id(
                spec.robot_id,
                spec.interface,
                spec.msg_type,
            )
            if saved.get(proposal_id) == self._control_approval_record(spec):
                spec.confirm = "auto"

    def _persist_control_approval(self, proposal_id: str, spec: TopicSpec) -> None:
        saved = self.state.get_kv("control_approvals", {})
        saved[proposal_id] = self._control_approval_record(spec)
        self.state.set_kv("control_approvals", saved)

    def _remove_control_approval(self, proposal_id: str) -> None:
        saved = self.state.get_kv("control_approvals", {})
        if proposal_id in saved:
            saved.pop(proposal_id)
            self.state.set_kv("control_approvals", saved)

    def _apply_control_decision(
        self,
        proposal_id: str,
        decision: str,
        *,
        source: str,
    ) -> bool:
        key = self._confirm_pending.get(proposal_id)
        if key is None:
            self.outbound.emit_event(
                "provisioningStatus",
                "warning",
                {"event": "unknownProposal", "proposalId": proposal_id},
            )
            return False
        spec = self.registry.specs_by_key.get(key)
        if spec is None:
            self.outbound.emit_event(
                "provisioningStatus",
                "warning",
                {"event": "proposalNotBound", "proposalId": proposal_id},
            )
            return False
        normalized = decision.lower()
        if normalized == "approve":
            if isinstance(spec, TopicSpec) and not self.adapter.bind_command(spec):
                self.outbound.emit_event(
                    "provisioningStatus",
                    "error",
                    {"event": "approvalBindFailed", "proposalId": proposal_id},
                )
                return False
            spec.confirm = "auto"
            if isinstance(spec, TopicSpec) and spec.direction == "both":
                self._persist_control_approval(proposal_id, spec)
            event = "approved"
            severity = "info"
        elif normalized == "revoke":
            if isinstance(spec, TopicSpec) and spec.direction == "both":
                self.adapter.unbind_command((spec.robot_id, spec.interface))
                spec.confirm = "on_first_use"
                self._remove_control_approval(proposal_id)
            else:
                spec.confirm = "required"
            event = "revoked"
            severity = "warning"
        elif normalized in ("reject", "defer"):
            event = "rejected" if normalized == "reject" else "deferred"
            severity = "warning"
        elif normalized == "unavailable":
            event = "approvalPopupUnavailable"
            severity = "warning"
        else:
            event = "invalidDecision"
            severity = "warning"
        self.outbound.emit_event(
            "provisioningStatus",
            severity,
            {
                "event": event,
                "proposalId": proposal_id,
                "interface": key[2],
                "robot": key[1],
                "source": source,
            },
        )
        return normalized == "approve"

    def _write(
        self, ev: InboundEvent, view: str, content: dict[str, Any], rn: str | None = None
    ) -> None:
        path = self.registry.path_map.get((ev.robot_id, ev.interface, view))
        if path:
            self.outbound.put_terminal(
                Op(
                    "create_cin",
                    path,
                    content,
                    ev.robot_id,
                    ev.interface,
                    view,
                    CLASS_TERMINAL,
                    rn=rn,
                    reliable=ev.kind in ("action_goal", "cancel"),
                )
            )

    def _service_response(
        self,
        ev: InboundEvent,
        corr: str,
        data: dict[str, Any] | None = None,
        *,
        code: str | None = None,
    ) -> None:
        body = {"error": {"code": code}} if code else {"data": data}
        self._write(ev, "response", {"requestID": corr, **body}, rn=f"res_{corr}")

    def _dispatch_service(self, ev: InboundEvent, corr: str) -> None:
        spec: ServiceSpec | None = self.registry.specs_by_key.get(
            ("service", ev.robot_id, ev.interface)
        )
        now = time.time()
        if spec is None or not spec.access_enabled or spec.confirm == "required":
            self._service_response(ev, corr, code="UNAVAILABLE")
            self._service_event(ev, corr, "rejected", "unavailable")
            self._finish(ev.robot_id, ev.interface, corr, "rejected", now)
            return
        if self.svc_tx.begin(corr, now, timeout_ms=spec.timeout_ms) == "duplicate":
            self._service_event(ev, corr, "duplicate", "")
            self._finish(ev.robot_id, ev.interface, corr, "duplicate", now)
            return
        self._service_pending[corr] = ev
        self._inflight.setdefault((ev.robot_id, ev.interface), set()).add(corr)

        def complete(data: dict[str, Any] | None = None, code: str | None = None) -> None:
            t = time.time()
            if spec.timeout_ms and (t - now) * 1000 >= spec.timeout_ms:
                code = "TIMEOUT"
            state = "timeout" if code == "TIMEOUT" else "failed" if code else "responded"
            if not self.svc_tx.set_state(corr, state, t):
                return  # timeout or previous completion won
            self._service_pending.pop(corr, None)
            self._service_response(ev, corr, data, code=code)
            self._service_event(ev, corr, state, code or "")
            self._finish(ev.robot_id, ev.interface, corr, "failed" if code else "succeeded", t)

        def done(resp: dict[str, Any] | None, err: str | None) -> None:
            complete(resp, "CALL_FAILED" if err is not None or resp is None else None)

        data = (ev.payload or {}).get("data")
        if not isinstance(data, dict):
            complete(code="BAD_REQUEST")
            return
        try:
            if not self.adapter.server_available("service", (ev.robot_id, ev.interface)):
                complete(code="UNAVAILABLE")
                return
            self.svc_tx.set_state(corr, "invoked", now)
            if not self.adapter.call_service(spec, data, corr, done):
                complete(code="CALL_FAILED")
        except (TranscodeError, AssertionError, TypeError, OverflowError):
            complete(code="BAD_REQUEST")
        except Exception:
            log.exception("service dispatch failed on %s", ev.interface)
            complete(code="INTERNAL")

    def _service_event(self, ev: InboundEvent, corr: str, status: str, detail: str) -> None:
        self.outbound.emit_event(
            "serviceStatus",
            "warning" if status in ("timeout", "rejected", "failed") else "info",
            {
                "event": status,
                "interface": ev.interface,
                "robot": ev.robot_id,
                "requestID": corr,
                "detail": detail,
            },
        )

    def _states(self, ev: InboundEvent) -> GoalStates:
        key = (ev.robot_id, ev.interface)
        if key not in self._goals:
            self._goals[key] = GoalStates(self.registry.rc.policy.get("goal_retention_sec", 3600))
        return self._goals[key]

    def _transition(self, ev: InboundEvent, gid: str, status: int) -> None:
        states = self._states(ev)
        states.transition(gid, status, lambda body: self._write(ev, "actionStatus", body))
        if status in (2, 3) and states.status.get(gid) == status:
            self.act_tx.set_state(gid, "executing" if status == 2 else "canceling", time.time())

    def _dispatch_goal(self, ev: InboundEvent, corr: str) -> None:
        key = (ev.robot_id, ev.interface)
        spec: ActionSpec | None = self.registry.specs_by_key.get(("action", *key))
        now = time.time()
        timeout = spec.timeout_ms if spec else 0
        if self.act_tx.begin(corr, now, timeout_ms=timeout) == "duplicate":
            self._finish(*key, corr, "duplicate", now)
            return
        self._inflight.setdefault(key, set()).add(corr)
        if timeout:
            self._goal_deadlines[corr] = time.monotonic() + timeout / 1000
        early: list[int] = []
        acknowledged = False

        def status(gid: str, value: int) -> None:
            if not acknowledged:
                early.append(value)
            elif gid in self._inflight.get(key, ()):
                self._transition(ev, gid, value)

        def response(gid: str, accepted: bool, stamp: dict[str, int]) -> None:
            nonlocal acknowledged
            if acknowledged or not self.act_tx.set_state(
                gid, "goalAccepted" if accepted else "goalRejected", time.time()
            ):
                return
            acknowledged = True
            self._write(
                ev,
                "goalResponse",
                {"goalID": gid, "accepted": accepted, "stamp": stamp},
                rn=f"gres_{gid}",
            )
            if not accepted:
                self._finish(*key, gid, "rejected", time.time())
                return
            status(gid, 1)
            for value in early:
                status(gid, value)
            early.clear()

        def feedback(gid: str, data: dict[str, Any]) -> None:
            if gid in self._inflight.get(key, ()):
                self._write(ev, "feedback", {"goalID": gid, "data": data})

        def result(gid: str, value: int, data: dict[str, Any] | None) -> None:
            valid = value in TERMINAL and data is not None
            if not self.act_tx.set_state(gid, "resultReceived" if valid else "failed", time.time()):
                return
            if valid:
                self._transition(ev, gid, value)
                self._write(
                    ev, "result", {"goalID": gid, "status": value, "data": data}, rn=f"rslt_{gid}"
                )
            else:
                self.outbound.emit_event(
                    "actionStatus", "error", {"event": "resultUnavailable", "goalID": gid}
                )
            self._finish(*key, gid, "succeeded" if valid else "failed", time.time())

        data = (ev.payload or {}).get("data")
        try:
            if (
                spec
                and spec.access_enabled
                and spec.confirm != "required"
                and isinstance(data, dict)
                and self.adapter.server_available("action", key)
            ):
                self.act_tx.set_state(corr, "goalSent", now)
                if self.adapter.send_goal(spec, corr, data, response, feedback, result, status):
                    return
        except Exception:
            log.exception("goal rejected on %s", ev.interface)
        response(corr, False, {"sec": 0, "nanosec": 0})

    def _dispatch_cancel(self, ev: InboundEvent, corr: str) -> None:
        key = (ev.robot_id, ev.interface)
        spec = self.registry.specs_by_key.get(("action", *key))
        gid = str(ev.correlation_id)

        def completed(code: int) -> None:
            self._write(ev, "cancelResponse", cancel_response(gid, code))
            if code == 0:
                self._transition(ev, gid, 3)
            self._finish(*key, corr, "succeeded" if code == 0 else "rejected", time.time())

        if self._states(ev).status.get(gid) in TERMINAL:
            completed(3)
        elif gid not in self._inflight.get(key, ()):
            completed(2)
        elif not spec or not spec.access_enabled:
            completed(1)
        else:
            self.adapter.cancel_goal(spec, gid, completed)

    def _dispatch_decision(self, ev: InboundEvent, corr: str) -> None:
        """확인 워크플로 결정 수신(§5.4) — approve는 재시작 없이 게이트를 연다.
        corr는 dedup 키(CIN ri)이고, 제안 식별은 proposalId가 한다."""
        payload = ev.payload or {}
        decision = str(payload.get("decision", "")).lower()
        pid = ev.correlation_id or payload.get("proposalId") or ""
        now = time.time()
        applied = self._apply_control_decision(pid, decision, source="cse")
        accepted = applied or decision in ("reject", "defer", "revoke")
        self._finish(
            ev.robot_id,
            ev.interface,
            corr,
            "succeeded" if accepted else "rejected",
            now,
        )

    def _finish(self, robot: str, iface: str, corr: str, terminal: str, ts: float) -> bool:
        self._goal_deadlines.pop(corr, None)
        requests = self._inflight.get((robot, iface))
        if requests is not None:
            requests.discard(corr)
            if not requests:
                self._inflight.pop((robot, iface), None)
        return bool(self.state.finish(robot, iface, corr, terminal, ts))

    @staticmethod
    def _safe(name: str) -> str:
        import re as _re

        return _re.sub(r"[^A-Za-z0-9_-]", "_", name).strip("_")

    def publish_contracts(self) -> None:
        for key, spec in list(self.registry.specs_by_key.items()):
            self.publish_contract(key, spec)
        self.status.apply_qos_mapping()

    def publish_contract(self, key: tuple[str, str, str], spec: Any) -> None:
        kind, robot, iface = key
        ae = f"/{self.registry.rc.cse.cse_base}/{self.registry.rc.cse.ae_name}"
        if kind == "command" and spec.direction == "both" and spec.msg_type:
            from ipe.runtime.approval import control_approval_id

            proposal_id = control_approval_id(robot, iface, spec.msg_type)
            self._confirm_pending[proposal_id] = key
        # 입력 계약 예시 — 외부 앱이 호출 형식을 참조한다(§3.3)
        if kind in ("command", "service", "action"):
            try:
                example = self._input_example(kind, spec)
            except Exception as e:
                log.debug("input example skipped for %s: %s", iface, e)
                example = None
            if example is not None:
                # Examples contain fresh UUIDs. put_terminal assigns one rn per publication.
                self.outbound.put_terminal(
                    Op(
                        "create_cin",
                        f"{ae}/config/input_example",
                        {
                            "kind": kind,
                            "robot": robot,
                            "interface": iface,
                            "type": getattr(spec, "msg_type", None)
                            or getattr(spec, "srv_type", None)
                            or getattr(spec, "action_type", None),
                            "example": example,
                        },
                        robot,
                        iface,
                        "input_example",
                        CLASS_TERMINAL,
                    )
                )
        # confirm: required → 제안 게시 + 보류 등록(§5.4)
        if kind in ("command", "service", "action") and spec.confirm == "required":
            proposal_id = f"{self._safe(robot)}_{self._safe(iface)}"
            self._confirm_pending[proposal_id] = key
            self.outbound.put_terminal(
                Op(
                    "create_cin",
                    f"{ae}/config/pendingMappingProposal",
                    {
                        "proposalId": proposal_id,
                        "kind": kind,
                        "robot": robot,
                        "interface": iface,
                        "reason": "confirm: required",
                    },
                    robot,
                    iface,
                    "proposal",
                    CLASS_TERMINAL,
                    rn=f"pmp_{proposal_id}"[:60],
                )
            )

    def _input_example(self, kind: str, spec: Any) -> dict[str, Any] | None:
        from rosidl_runtime_py.utilities import get_action, get_message, get_service

        from ipe.adapter.messages import make_input_example

        if kind == "command" and spec.msg_type:
            return make_input_example(get_message(spec.msg_type))
        if kind == "service" and spec.srv_type:
            return {
                "requestID": str(uuid4()),
                "data": make_input_example(get_service(spec.srv_type).Request),
            }
        if kind == "action" and spec.action_type:
            return {
                "goalID": str(uuid4()),
                "data": make_input_example(get_action(spec.action_type).Goal),
            }
        return None

    def terminate_inflight(self, robot: str, iface: str, kind: str) -> None:
        """소멸 확정된 인터페이스의 비종결 트랜잭션을 종결한다 — 무음 대기 금지."""
        now = time.time()
        for corr in list(self._inflight.get((robot, iface), set())):
            tx = self.state.get_transaction(corr)
            if tx is None or tx["kind"] != kind:
                continue
            if tx["kind"] == "action" and not self.act_tx.is_terminal(tx["state"]):
                self.act_tx.set_state(corr, "serverUnavailable", now)
                self.outbound.emit_event(
                    "actionStatus",
                    "warning",
                    {
                        "event": "serverUnavailable",
                        "goalID": corr,
                        "interface": iface,
                        "robot": robot,
                    },
                )
            elif tx["kind"] == "service" and not self.svc_tx.is_terminal(tx["state"]):
                ev = self._service_pending.pop(corr, None)
                if self.svc_tx.set_state(corr, "failed", now) and ev:
                    self._service_response(ev, corr, code="UNAVAILABLE")
                self.outbound.emit_event(
                    "serviceStatus",
                    "warning",
                    {
                        "event": "serverUnavailable",
                        "requestID": corr,
                        "interface": iface,
                        "robot": robot,
                    },
                )
            self._finish(robot, iface, corr, "failed", now)

    def boot_sweep(self) -> None:
        swept = self.state.sweep_boot(time.time())
        for row in swept.get("dispatched", []):
            self.outbound.emit_event(
                "ipeHealth",
                "warning",
                {
                    "event": "outcomeUnknownAtRestart",
                    "interface": row["interface"],
                    "robot": row["robot_id"],
                    "correlationId": row["corr_id"],
                },
            )
        now = time.time()
        for t in self.state.active_transactions("action"):
            if not self.act_tx.is_terminal(t["state"]):
                self.act_tx.set_state(t["corr_id"], "orphanedAtRestart", now)
                self.outbound.emit_event(
                    "actionStatus",
                    "warning",
                    {"event": "orphanedAtRestart", "goalID": t["corr_id"]},
                )
        for t in self.state.active_transactions("service"):
            if not self.svc_tx.is_terminal(t["state"]):
                self.svc_tx.set_state(t["corr_id"], "failed", now)
                self.outbound.emit_event(
                    "serviceStatus",
                    "warning",
                    {"event": "orphanedAtRestart", "requestID": t["corr_id"]},
                )

    def close(self) -> None:
        self.servers.close()
        if self._approval_prompter is not None:
            self._approval_prompter.close()
            self._approval_prompter = None
