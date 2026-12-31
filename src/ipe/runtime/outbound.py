"""Observation processing, bounded delivery workers, and durable terminal replay."""

from __future__ import annotations

import json
import logging
import math
import queue
import threading
import time
import uuid
from collections.abc import Callable, Hashable
from dataclasses import fields
from typing import TYPE_CHECKING, Any

from ipe.core.models import TopicSpec
from ipe.core.pipeline import Op, Pipeline
from ipe.core.vocab import CLASS_OBSERVE_BULK, CLASS_TERMINAL
from ipe.onem2m.client import (
    DeliveryExpired,
    OneM2MResponse,
    OversizeError,
    TransportError,
    backoff_delays,
    classify,
    delivery_deadline,
)
from ipe.onem2m.resource_ops import ResourceOps
from ipe.runtime.queues import OutboundQueue, _derive_order_key
from ipe.runtime.scheduling import SpoolSchedule
from ipe.runtime.state import StatePersistence

if TYPE_CHECKING:
    from ipe.runtime.bindings import BindingRegistry

log = logging.getLogger(__name__)


SEVERITY_ORDER = {"info": 0, "warning": 1, "error": 2}

_UPDATE_KINDS = frozenset({"update_fcnt", "update_cnt"})


class _WorkSignal:
    """Generation-based wakeups: a notification between checking and waiting is retained."""

    def __init__(self) -> None:
        self._condition = threading.Condition()
        self._version = 0

    def version(self) -> int:
        with self._condition:
            return self._version

    def notify(self) -> None:
        with self._condition:
            self._version += 1
            self._condition.notify_all()

    def wait(self, version: int, timeout: float | None) -> None:
        with self._condition:
            self._condition.wait_for(lambda: self._version != version, timeout)


def send_operation(op: Op, ops: Any) -> OneM2MResponse | BaseException | None:
    """Return None on success, otherwise the response/error to classify."""
    try:
        if op.kind in _UPDATE_KINDS:
            response = getattr(ops, op.kind)(op.path, op.content)
        elif op.kind == "update_lbl":
            response = ops.update_lbl(op.path, op.content["labels"])
        elif op.kind == "create_cin":
            result = ops.create_cin(op.path, op.content, rn=op.rn, et=op.et)
            return None if result.created or result.duplicate else result.response
        else:
            return ValueError(f"unknown operation kind: {op.kind!r}")
        return None if response.ok else response
    except (TransportError, OversizeError, ValueError, TypeError, KeyError) as exc:
        return exc


_OP_FIELDS = tuple(field.name for field in fields(Op))


def encode_operation(op: Op) -> str:
    """Persist the operation and its interface identity for serialized replay."""
    # JSON encoding is synchronous. The payload already contains only JSON
    # values, so copying its arrays and nested messages first is unnecessary.
    return json.dumps({name: getattr(op, name) for name in _OP_FIELDS}, ensure_ascii=False)


def decode_operation(payload: str, queue_class: str, legacy_key: str | None) -> Op:
    """Read current rows and older rows whose identity was stored only in key."""
    data = json.loads(payload)
    if not isinstance(data, dict):
        raise ValueError("spool payload must be an object")
    if not isinstance(data.get("kind", "create_cin"), str):
        raise ValueError("spool operation kind must be a string")
    if not isinstance(data.get("path"), str) or not isinstance(data.get("content"), dict):
        raise ValueError("spool operation needs a path and content object")
    if data.get("kind") == "update_lbl" and not isinstance(data["content"].get("labels"), list):
        raise ValueError("update_lbl needs a labels list")
    identity = (legacy_key or "").split(":", 2)
    robot, interface, view = identity if len(identity) == 3 else ("-", data["path"], "-")
    expires_at = data.get("expires_at")
    if expires_at is not None:
        expires_at = float(expires_at)
        if not math.isfinite(expires_at):
            raise ValueError("expires_at must be finite")
    return Op(
        kind=data.get("kind", "create_cin"),
        path=data["path"],
        content=data["content"],
        robot_id=str(data.get("robot_id", robot)),
        interface=str(data.get("interface", interface)),
        view=str(data.get("view", view)),
        queue_class=queue_class,
        rn=data.get("rn"),
        et=data.get("et"),
        expires_at=expires_at,
        oversized=data.get("oversized", False),
        anomalous=data.get("anomalous", False),
        anomaly=data.get("anomaly"),
        reliable=data.get("reliable", False),
    )


class OutboundProcessor:
    """Own delivery state; ROS callbacks only process and enqueue observations."""

    def __init__(
        self,
        registry: BindingRegistry,
        state: StatePersistence,
        ops_pool: list[ResourceOps],
        request_recovery: Callable[[str], None],
    ) -> None:
        self.registry = registry
        self.state = state
        self._work = _WorkSignal()
        self._spool_lock = threading.RLock()
        self._spool_schedule = SpoolSchedule()
        self._inflight_rows: set[int] = set()
        self.queue = OutboundQueue(
            maxsize=registry.rc.recovery.get("outbound_max", 5000),
            notify=self._work.notify,
            released=self._release_interface,
        )
        self._ops_pool = ops_pool
        self._request_recovery = request_recovery
        self._stop = threading.Event()
        self._threads: list[threading.Thread] = []
        # Reconstruct only the scheduling index. The DB remains authoritative
        # for payloads and crash recovery; no second in-memory payload queue.
        cursor = 0
        while rows := state.spool_list(limit=256, after_id=cursor):
            for row in rows:
                try:
                    op = decode_operation(row["payload"], row["class"], row["key"])
                    key = _derive_order_key(op)
                except (ValueError, TypeError):
                    key = ("invalid-spool-row", row["id"])
                self._spool_schedule.add(key, row["id"])
            cursor = rows[-1]["id"]
        self._transport_state_lock = threading.Lock()
        self._cse_transport_down = False
        self.pipeline: Pipeline | None = None
        self._muted_pipeline: set[tuple[str, str]] = set()
        self._anomaly_last: dict[tuple[str, str], float] = {}

    def configure_pipeline(self) -> None:
        rc = self.registry.rc
        self.pipeline = Pipeline(
            rc.topics,
            self.registry.path_map,
            large_payload_bytes=rc.policy.get("suitability", {}).get("large_payload_bytes", 49152),
            cse_timezone=rc.cse.timezone,
        )
        buffers = self.state.get_kv("anomaly_bufs")
        if buffers:
            self.pipeline.anomaly.restore(buffers)

    def update_paths(self) -> None:
        if self.pipeline is not None:
            self.pipeline.path_map = self.registry.path_map

    def add_topic(self, spec: TopicSpec) -> None:
        if self.pipeline is not None:
            self.pipeline.add_spec(spec)

    def remove_topic(self, robot: str, interface: str) -> None:
        if self.pipeline is not None:
            self.pipeline.remove_spec(robot, interface)

    def start(self) -> None:
        self._threads = [
            threading.Thread(
                target=self._outbound_worker,
                args=(index,),
                name=f"onem2m-worker-{index + 1}",
                daemon=True,
            )
            for index in range(len(self._ops_pool))
        ]
        for thread in self._threads:
            thread.start()

    def flush(self, timeout: float = 5.0) -> None:
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            version = self._work.version()
            if self.diagnostics()["delivery_idle"]:
                return
            self._work.wait(version, max(0.0, deadline - time.monotonic()))

    def request_stop(self) -> None:
        self._stop.set()
        self._work.notify()

    def join(self) -> None:
        for thread in self._threads:
            thread.join(timeout=6.0)
            if thread.is_alive():
                log.warning("waiting for %s before closing resources", thread.name)
                thread.join()

    def persist_pending(self) -> None:
        """Called after all producers and delivery workers have stopped."""
        while True:
            try:
                op = self.queue.get_nowait()
            except queue.Empty:
                break
            if op.queue_class == CLASS_TERMINAL:
                self._spool_op(op)
        self.state.set_kv("anomaly_bufs", self.pipeline.anomaly.snapshot() if self.pipeline else {})

    def diagnostics(self) -> dict[str, Any]:
        anomaly = self.pipeline.anomaly if self.pipeline is not None else None
        with self._spool_lock:
            spool = self.state.spool_counts()
            snapshot = self.queue.snapshot()
        idle = not (spool or snapshot["outbound_inflight"] or any(snapshot["outbound"].values()))
        return {
            **snapshot,
            "delivery_idle": idle,
            "dropped": self.queue.dropped_counters(),
            "spool": spool,
            "muted": [f"{r}:{i}" for r, i in self._muted_pipeline],
            "anomaly_suppressed": dict(anomaly.suppressed if anomaly is not None else {}),
        }

    def on_topic_ir(self, ir: Any) -> None:
        if self.pipeline is None:
            return
        try:
            ops = self.pipeline.process(ir)
        except Exception as e:
            # 같은 인터페이스의 반복 실패는 1회만 보고 (이벤트 폭주 방지)
            key = (ir["robot_id"], ir["interface_name"])
            if key not in self._muted_pipeline:
                self._muted_pipeline.add(key)
                self.emit_event(
                    "topicHealth",
                    "error",
                    {
                        "event": "pipelineError",
                        "interface": key[1],
                        "robot": key[0],
                        "error": str(e),
                        "muted": True,
                    },
                )
            return
        for op in ops:
            if op.oversized:
                self.emit_event(
                    "topicHealth",
                    "warning",
                    {"event": "payloadOversize", "interface": op.interface, "robot": op.robot_id},
                )
            if getattr(op, "anomalous", False):
                self._anomaly_event(op)
            if op.reliable:
                # Do not coalesce selected RELIABLE samples, even in the latest view.
                op.queue_class = CLASS_OBSERVE_BULK
                self._spool_op(op)
            elif not self.queue.put(op, op.queue_class) and op.queue_class == CLASS_TERMINAL:
                self._spool_op(op)

    def _anomaly_event(self, op: Any) -> None:
        # CIN 자체는 매번 가고(fast-path), 알림 이벤트만 인터페이스당 5s coalesce
        key = (op.robot_id, op.interface)
        now = time.monotonic()
        last = self._anomaly_last
        if key in last and now - last[key] < 5.0:
            return
        last[key] = now
        self.emit_event(
            "topicHealth",
            "warning",
            {
                "event": "anomalyDetected",
                "interface": op.interface,
                "robot": op.robot_id,
                "anomaly": op.anomaly,
            },
        )

    def _spool_op(self, op: Op) -> None:
        if op.kind == "create_cin" and op.rn is None:
            op.rn = "event_" + uuid.uuid4().hex
        payload = encode_operation(op)
        with self._spool_lock:
            result = self.state.spool_enqueue(
                op.queue_class,
                f"{op.robot_id}:{op.interface}:{op.view}",
                payload,
                time.time(),
                protected_ids=self._inflight_rows,
            )
            for row_id in result.removed_ids:
                self._spool_schedule.remove(row_id)
            if result.row_id not in result.removed_ids:
                self._spool_schedule.add(_derive_order_key(op), result.row_id)
        if result.evicted:
            log.error("deliveryCapacityExceeded: evicted %d pending operation(s)", result.evicted)
        self._work.notify()

    def _release_interface(self, key: Hashable) -> None:
        with self._spool_lock:
            self._spool_schedule.release_interface(key)

    def _mark_cse_unavailable(self) -> None:
        with self._transport_state_lock:
            self._cse_transport_down = True

    def _mark_cse_available(self) -> bool:
        with self._transport_state_lock:
            if not self._cse_transport_down:
                return False
            self._cse_transport_down = False
        self._request_recovery("recover")
        return True

    def _outbound_worker(self, worker_index: int) -> None:
        rec = self.registry.rc.recovery
        retries = int(rec.get("retry_count", 3))
        base_ms = int(rec.get("retry_delay_ms", 500))
        ops = self._ops_pool[worker_index]
        prefer_spool = False
        while not self._stop.is_set():
            version = self._work.version()
            try:
                if prefer_spool and self._drain_spool(ops):
                    prefer_spool = False
                    continue
                try:
                    op = self.queue.claim(timeout=0)
                except queue.Empty:
                    pass
                else:
                    try:
                        self._send_with_retry(op, retries, base_ms, ops)
                    finally:
                        self.queue.release(op)
                    prefer_spool = True
                    continue
                if self._drain_spool(ops):
                    prefer_spool = False
                    continue
                with self._spool_lock:
                    timeout = self._spool_schedule.retry_timeout(time.monotonic())
                if not self._stop.is_set():
                    self._work.wait(version, timeout)
            except Exception:
                log.exception("outbound worker iteration failed (isolated)")
                self._stop.wait(0.5)

    def _send_with_retry(self, op: Op, retries: int, base_ms: int, ops: Any) -> None:
        attempts = retries if op.reliable or op.queue_class == CLASS_TERMINAL else 0
        if not self._deliver(op, attempts, base_ms, ops) and op.queue_class == CLASS_TERMINAL:
            self._spool_op(op)

    def _deliver(self, op: Op, retries: int, base_ms: int, ops: Any) -> bool:
        """True means consumed (sent, expired or rejected); False means retain."""
        factor = 1.0 if self.registry.rc.recovery.get("backoff") == "fixed" else 2.0
        delays = iter(backoff_delays(retries, base_ms, factor=factor))
        for attempt in range(retries + 1):
            if self._stop.is_set():
                return False
            if op.expires_at is not None and time.time() >= op.expires_at:
                return True
            token = delivery_deadline.set(op.expires_at)
            try:
                failure = send_operation(op, ops)
            except DeliveryExpired:
                return True
            finally:
                delivery_deadline.reset(token)
            if failure is None:
                self._mark_cse_available()
                return True
            cls = classify(failure)
            if cls == "non_recoverable":
                if not isinstance(failure, BaseException):
                    self._mark_cse_available()
                self._report_dropped_op(op, failure)
                return True
            if cls == "policy_dependent":
                if not self._mark_cse_available():
                    self._request_recovery("reconcile")
                return False
            if attempt == retries:
                self._mark_cse_unavailable()
                return False
            if self._stop.wait(next(delays) / 1000.0):
                return False
        return False

    def _report_dropped_op(self, op: Op, failure: Any) -> None:
        log.error("non-recoverable op dropped: %s (%s)", op.path, failure)
        # A rejected health event must not recursively generate another one.
        if op.view != "ipeHealth":
            self.emit_event(
                "ipeHealth",
                "error",
                {
                    "event": "opFailed",
                    "path": op.path,
                    "interface": op.interface,
                    "robot": op.robot_id,
                    "kind": op.kind,
                },
            )

    def _drain_spool(self, ops: Any) -> bool:
        """Try one ready interface, preserving its FIFO while others can progress."""
        with self._spool_lock:
            while claim := self._spool_schedule.claim(time.monotonic()):
                key, row_id = claim
                if self.queue.try_claim_key(key):
                    self._inflight_rows.add(row_id)
                    break
                self._spool_schedule.block(key)
            else:
                return False
        consumed = False
        try:
            row = self.state.spool_get(row_id)
            if row is None:
                consumed = True  # Evicted while another worker was completing a claim.
            else:
                try:
                    op = decode_operation(row["payload"], row["class"], row["key"])
                except (ValueError, TypeError) as exc:
                    log.error("invalid spool row %s dropped: %s", row["id"], exc)
                    consumed = True
                else:
                    consumed = self._deliver(op, 0, 0, ops)
        finally:
            delay = max(0.01, self.registry.rc.recovery.get("retry_delay_ms", 500) / 1000.0)
            try:
                with self._spool_lock:
                    try:
                        if consumed:
                            self.state.spool_delete([row_id])
                    except Exception:
                        consumed = False
                        raise
                    finally:
                        self._inflight_rows.discard(row_id)
                        self._spool_schedule.finish(
                            key,
                            row_id,
                            retry_at=None if consumed else time.monotonic() + delay,
                        )
            finally:
                self.queue.release_key(key)
        return True

    def emit_event(self, category: str, severity: str, payload: dict[str, Any]) -> None:
        min_sev = self.registry.rc.logging.get("status_severity_min", "info")
        if SEVERITY_ORDER.get(severity, 0) < SEVERITY_ORDER.get(min_sev, 0):
            return
        body = {"severity": severity, "ts": time.time(), **payload}
        level = {"info": logging.INFO, "warning": logging.WARNING, "error": logging.ERROR}.get(
            severity, logging.WARNING
        )
        log.log(level, "[%s] %s", category, body)
        path = self.registry.status_paths.get(category)
        if path is None:
            return
        self.put_terminal(
            Op(
                "create_cin",
                path,
                body,
                payload.get("robot", "-"),
                payload.get("interface", "-"),
                category,
                CLASS_TERMINAL,
            )
        )

    def put_terminal(self, op: Op) -> None:
        if op.kind == "create_cin" and op.rn is None:
            op.rn = "event_" + uuid.uuid4().hex
        # Ordered streams must share the same FIFO on first send and replay.
        if op.reliable or not self.queue.put(op, CLASS_TERMINAL):
            self._spool_op(op)
