"""범용(타입 무관) ROS2 어댑터 (DESIGN §3, §8, §10-12).

모든 메서드는 반드시 executor 스레드에서 호출해야 한다. 이 모듈은 절대
블로킹하지 않고 CSE I/O도 하지 않는다 — 콜백 결과는 enqueue 전용 훅으로 넘긴다.

Humble 주의점:
- 이벤트 콜백 모듈은 Humble=`rclpy.qos_event`, Iron+/Jazzy=`rclpy.event_handler` (_event_callbacks가 폴백).
- Humble rclpy는 구독 콜백에 메시지별 publisher GID를 노출하지 않아,
  `direction: both`의 자기 에코 억제를 GID 비교 대신
  페이로드 해시 + 시간 창 매칭으로 구현했다.
"""

from __future__ import annotations

import hashlib
import json
import logging
import time
from collections.abc import Callable
from contextlib import suppress
from dataclasses import dataclass, field
from typing import Any
from uuid import UUID

from ipe.adapter.messages import TranscodeError, extract_source_ts, from_canonical, parse_message
from ipe.adapter.qos import build_qos_profile
from ipe.core.goals import TERMINAL
from ipe.core.models import ActionSpec, ServiceSpec, TopicIR, TopicSpec
from ipe.qos import engine as qosmod
from ipe.qos._shared import duration_ms
from ipe.qos.codec import endpoint_to_peer
from ipe.qos.models import ACTION_QOS_CHANNELS

log = logging.getLogger(__name__)

EventHook = Callable[[str, str, dict[str, Any]], None]  # (category, severity, payload)


def _load(kind: str, type_str: str) -> Any:
    if kind == "msg":
        from rosidl_runtime_py.utilities import get_message

        return get_message(type_str)
    if kind == "srv":
        from rosidl_runtime_py.utilities import get_service

        return get_service(type_str)
    from rosidl_runtime_py.utilities import get_action

    return get_action(type_str)


def _event_callbacks(kind: str) -> Any:
    # 콜백 클래스가 Iron에서 rclpy.qos_event -> rclpy.event_handler로 개명됨 (Humble 폴백).
    try:
        from rclpy import event_handler as mod
    except ImportError:
        from rclpy import qos_event as mod
    return getattr(
        mod, "SubscriptionEventCallbacks" if kind == "sub" else "PublisherEventCallbacks"
    )


def _supported_axes(cb_cls: Any, axes: dict[str, Any]) -> tuple[dict[str, Any], list[str]]:
    """콜백 클래스 시그니처에 없는 축 제거 — Humble에는 matched/incompatible_type
    kwarg 자체가 없어 생성자가 TypeError를 낸다(§4.6.1의 배포판 격차)."""
    import inspect

    params = inspect.signature(cb_cls.__init__).parameters
    return ({k: v for k, v in axes.items() if k in params}, [k for k in axes if k not in params])


def _qos_event_fields(info: Any) -> dict[str, Any]:
    """incompatible 계열 상태 구조체 → 구조화 필드(policy/total_count, §4.6.1)."""
    out: dict[str, Any] = {}
    for field_name in (
        "total_count",
        "total_count_change",
        "alive_count",
        "not_alive_count",
        "alive_count_change",
        "not_alive_count_change",
    ):
        value = getattr(info, field_name, None)
        if value is not None:
            out[field_name] = value
    kind = getattr(info, "last_policy_kind", None)
    if kind is not None:
        try:
            from rclpy.qos import qos_policy_name_from_kind

            out["policy"] = qos_policy_name_from_kind(kind)
        except Exception:
            out["policy"] = str(kind)
    return out


# 액션 클라이언트 kwarg 이름은 채널 정본(spec.ACTION_QOS_CHANNELS)에서 파생 —
# 채널 추가 시 spec 한 곳만 고친다. 미지 채널은 기존처럼 KeyError로 드러난다.
_ACTION_CHAN_KWARG = {ch: f"{ch}_qos_profile" for ch in ACTION_QOS_CHANNELS}


@dataclass
class _ObserveState:
    spec: TopicSpec
    subscription: Any
    applied_qos: Any = None  # reconcile+guard 결과 — rebind 비교 기준
    seq: int = 0
    last_arrival_mono: float | None = None
    stale_flagged: bool = False
    writer_lifespans: dict[str, int | None] = field(default_factory=dict)
    offered_peers: list[dict[str, Any]] = field(default_factory=list)
    events: list[str] = field(default_factory=list)


@dataclass
class _CommandState:
    spec: TopicSpec
    publisher: Any
    msg_class: Any
    applied_qos: Any = None
    last_publish_mono: float | None = None
    watchdog_fired: bool = False
    recent_hashes: list[tuple[str, float]] = field(default_factory=list)
    pending_acks: list[tuple[str, float, bool]] = field(default_factory=list)
    requested_peers: list[dict[str, Any]] = field(default_factory=list)
    events: list[str] = field(default_factory=list)


@dataclass
class _ActionState:
    spec: ActionSpec
    client: Any
    action_class: Any
    handles: dict[str, Any] = field(default_factory=dict)
    status_sub: Any = None
    status_callbacks: dict[str, Callable[[str, int], None]] = field(default_factory=dict)
    pending_cancel: dict[str, list[Callable[[int], None]]] = field(default_factory=dict)
    result_retries: dict[str, tuple[float, Callable[[], None]]] = field(default_factory=dict)


class GenericROS2Adapter:
    def __init__(
        self,
        node: Any,
        on_topic_ir: Callable[[TopicIR], None],
        on_event: EventHook,
        qos_strictness: str = "reject",
        *,
        self_echo_window_sec: float = 0.5,
        qos_event_coalesce_sec: float = 5.0,
    ) -> None:
        self.node = node
        self.on_topic_ir = on_topic_ir
        self.on_event = on_event
        self.qos_strictness = qos_strictness
        self.self_echo_window_sec = self_echo_window_sec
        self.qos_event_coalesce_sec = qos_event_coalesce_sec
        self.observes: dict[tuple[str, str], _ObserveState] = {}
        self.commands: dict[tuple[str, str], _CommandState] = {}
        self.services: dict[tuple[str, str], dict[str, Any]] = {}
        # §10.3.1: match each asynchronous ROS handle to its AE request.
        self._service_requests: dict[Any, tuple[str, Any]] = {}
        self.actions: dict[tuple[str, str], _ActionState] = {}
        self._reentrant = None
        self._qos_event_last: dict[tuple[str, ...], float] = {}
        self._qos_dirty: set[tuple[str, str]] = set()
        self._qos_dirty_last: dict[tuple[str, str], float] = {}
        self._unsupported_event_axes_reported: set[tuple[str, str]] = set()

    def _remote_endpoint_infos(self, infos: list[Any]) -> list[Any]:
        """Exclude this IPE node's endpoints from peer QoS reconciliation."""
        try:
            own = (self.node.get_name(), self.node.get_namespace())
        except Exception:
            return list(infos)
        return [
            info
            for info in infos
            if (getattr(info, "node_name", None), getattr(info, "node_namespace", None)) != own
        ]

    @staticmethod
    def type_available(kind: str, type_str: str | None) -> bool:
        if not type_str:
            return False
        try:
            _load(kind, type_str)
            return True
        except Exception:
            return False

    def _report_unsupported_event_axis(self, endpoint: str, axis: str) -> None:
        """배포판 기능 차이는 장애가 아니므로 축별 한 번만 INFO로 기록한다."""
        key = (endpoint, axis)
        if key in self._unsupported_event_axes_reported:
            return
        self._unsupported_event_axes_reported.add(key)
        log.info(
            "ROS 2 %s QoS event axis '%s' is unavailable in this rclpy; disabled",
            endpoint,
            axis,
        )

    def _load_or_report(
        self, kind: str, type_str: str, spec: TopicSpec | ServiceSpec | ActionSpec
    ) -> Any | None:
        """타입 로드 — 실패는 typeLoadError 이벤트로 보고하고 None (bind_* 공용)."""
        try:
            return _load(kind, type_str)
        except Exception as e:
            self._event(
                "provisioningStatus",
                "error",
                {
                    "event": "typeLoadError",
                    "interface": spec.interface,
                    "robot": spec.robot_id,
                    "type": type_str,
                    "error": str(e),
                },
            )
            return None

    # ------------------------------------------------------------------
    # 디스커버리 (폴링 스냅숏)
    # ------------------------------------------------------------------

    def snapshot(self) -> dict[str, Any]:
        """애플리케이션 endpoint를 만들기 전의 ROS graph snapshot.

        topic 방향은 원격 Publisher/Subscription endpoint 수로 계산한다. IPE
        자신의 rosout/parameter endpoint는 제외해 graph가 자기 자신 때문에
        준비 완료로 오판되지 않게 한다.
        """
        from rclpy.action import get_action_names_and_types

        try:
            from rclpy.action import get_action_server_names_and_types_by_node
        except ImportError:  # 구형 rclpy는 전역 action 목록만 제공한다.
            get_action_server_names_and_types_by_node = None

        own_name = self.node.get_name()
        own_ns = self.node.get_namespace()

        def remote(info: Any) -> bool:
            return not (
                getattr(info, "node_name", None) == own_name
                and getattr(info, "node_namespace", None) == own_ns
            )

        def usable_namespace(value: Any) -> bool:
            namespace = str(value or "")
            # ROS graph API의 정상 node namespace는 항상 절대 이름('/...')이다.
            # Fast DDS가 bare DDS participant에 사용하는
            # ``_CREATED_BY_BARE_DDS_APP_`` 같은 placeholder를 Robot 경계로
            # 오인하지 않는다.
            return bool(namespace.startswith("/") and namespace != "/")

        try:
            remote_nodes = [
                (node_name, node_ns)
                for node_name, node_ns in self.node.get_node_names_and_namespaces()
                if not (node_name == own_name and node_ns == own_ns)
            ]
        except Exception:
            remote_nodes = []
        graph_namespaces = sorted(
            {node_ns for _node_name, node_ns in remote_nodes if usable_namespace(node_ns)}
        )
        has_root_nodes = any(node_ns == "/" for _node_name, node_ns in remote_nodes)
        graph_namespace = (
            graph_namespaces[0] if len(graph_namespaces) == 1 and not has_root_nodes else None
        )

        topics: list[tuple[str, list[str]]] = []
        topic_info: dict[str, Any] = {}
        topic_directions: dict[str, str] = {}
        topic_owners: dict[str, list[str]] = {}
        for name, types in self.node.get_topic_names_and_types():
            if "/_action/" in name:
                continue
            try:
                publishers = [x for x in self.node.get_publishers_info_by_topic(name) if remote(x)]
                subscriptions = [
                    x for x in self.node.get_subscriptions_info_by_topic(name) if remote(x)
                ]
            except Exception:
                publishers, subscriptions = [], []
            if not publishers and not subscriptions:
                continue
            topic_info[name] = {
                "publishers": [
                    {**endpoint_to_peer(x, "pub"), "depth": x.qos_profile.depth} for x in publishers
                ],
                "subscriberCount": len(subscriptions),
            }
            topic_directions[name] = (
                "both" if publishers and subscriptions else "observe" if publishers else "command"
            )
            namespaces = {getattr(x, "node_namespace", "") for x in (*publishers, *subscriptions)}
            owners = sorted(x for x in namespaces if usable_namespace(x))
            # Use a graph-wide fallback only when every remote node is namespaced.
            if not owners and graph_namespace:
                owners = [graph_namespace]
            topic_owners[name] = owners
            topics.append((name, list(types)))

        services = self.node.get_service_names_and_types()
        try:
            own_services = {
                name
                for name, _types in self.node.get_service_names_and_types_by_node(own_name, own_ns)
            }
        except Exception:
            own_services = set()
        # 같은 이름을 원격 node도 제공하는 드문 경우를 보존한다.
        remote_services: set[str] = set()
        service_owners: dict[str, set[str]] = {}
        try:
            for node_name, node_ns in remote_nodes:
                try:
                    for name, _types in self.node.get_service_names_and_types_by_node(
                        node_name, node_ns
                    ):
                        remote_services.add(name)
                        service_owners.setdefault(name, set()).add(node_ns)
                except Exception:
                    continue
        except Exception:
            pass
        if hasattr(self.node, "get_service_names_and_types_by_node"):
            # The graph-wide list also includes clients. Our own client must
            # not keep a disappeared remote server in the discovery plan.
            services = [(name, types) for name, types in services if name in remote_services]
        else:
            services = [(name, types) for name, types in services if name not in own_services]
        try:
            actions = get_action_names_and_types(self.node)
        except Exception:
            actions = []
        action_owners: dict[str, set[str]] = {}
        if get_action_server_names_and_types_by_node is not None:
            remote_actions: set[str] = set()
            try:
                for node_name, node_ns in remote_nodes:
                    try:
                        for name, _types in get_action_server_names_and_types_by_node(
                            self.node, node_name, node_ns
                        ):
                            remote_actions.add(name)
                            action_owners.setdefault(name, set()).add(node_ns)
                    except Exception:
                        continue
                actions = [(name, types) for name, types in actions if name in remote_actions]
            except Exception:
                pass
        # 액션 내부 엔티티(/_action/)는 service에서도 숨긴다.
        services = [(n, t) for n, t in services if "/_action/" not in n]
        return {
            "topics": topics,
            "topic_info": topic_info,
            "services": [(n, list(t)) for n, t in services],
            "actions": [(n, list(t)) for n, t in actions],
            "topic_directions": topic_directions,
            "owners": {
                "topics": topic_owners,
                "services": {
                    k: sorted(x for x in v if usable_namespace(x))
                    for k, v in service_owners.items()
                },
                "actions": {
                    k: sorted(x for x in v if usable_namespace(x)) for k, v in action_owners.items()
                },
            },
        }

    # ------------------------------------------------------------------
    # observe (QoS reconcile + 이벤트 + 자기 에코 억제)
    # ------------------------------------------------------------------

    def bind_observe(self, spec: TopicSpec) -> bool:
        key = (spec.robot_id, spec.interface)
        if key in self.observes:
            return True
        if not spec.msg_type:
            return False
        msg_class = self._load_or_report("msg", spec.msg_type, spec)
        if msg_class is None:
            return False

        infos = self._remote_endpoint_infos(self.node.get_publishers_info_by_topic(spec.interface))
        offered = [i.qos_profile for i in infos]
        resolved, events = qosmod.reconcile_observe(
            offered,
            spec.qos_for("observe"),
            has_explicit=spec.qos_explicit,
            explicit_fields=spec.qos_explicit_fields,
        )
        # observe에서 offered보다 엄격한 deadline/lease/liveliness는 매칭을 0으로 만든다
        guarded, strict_events = qosmod.strictness_guard(resolved, offered, self.qos_strictness)
        for ev in strict_events:
            self._event(
                "qosStatus",
                "warning",
                {"event": ev, "interface": spec.interface, "robot": spec.robot_id},
            )
        if strict_events and self.qos_strictness == "reject":
            self._event(
                "provisioningStatus",
                "error",
                {
                    "event": "qosStrictnessViolation",
                    "interface": spec.interface,
                    "robot": spec.robot_id,
                    "violations": strict_events,
                },
            )
            return False
        resolved = guarded
        if (
            offered
            and not any(getattr(p, "depth", 0) > 0 for p in offered)
            and not spec.qos_explicit_fields.intersection({"history", "depth"})
        ):
            self._event(
                "qosStatus",
                "info",
                {
                    "event": "historyDiscoveryUnavailable",
                    "interface": spec.interface,
                    "robot": spec.robot_id,
                    "history": resolved.history,
                    "depth": resolved.depth,
                    "source": "configuredFallback",
                    "reason": "RMW does not expose remote HISTORY/depth",
                },
            )
        for ev in events:
            severity = "info" if ev == "noPublisherFallback" else "warning"
            self._event(
                "qosStatus",
                severity,
                {"event": ev, "interface": spec.interface, "robot": spec.robot_id},
            )
        profile = build_qos_profile(resolved)

        def callback(msg: Any, info: Any) -> None:
            self._on_observe_msg(key, msg, info)

        callback.__dict__["_ipe_message_info"] = True
        sub = self._create_subscription_degrading(msg_class, spec, profile, callback)
        if sub is None:
            return False
        self.observes[key] = _ObserveState(
            spec=spec,
            subscription=sub,
            applied_qos=resolved,
            writer_lifespans={
                bytes(i.endpoint_gid).hex(): duration_ms(i.qos_profile.lifespan) for i in infos
            },
            offered_peers=[endpoint_to_peer(i, "pub") for i in infos],
            events=list(dict.fromkeys([*events, *strict_events])),
        )
        log.info("observe bound: %s [%s] (%s)", spec.interface, spec.msg_type, spec.robot_id)
        return True

    def rebind_changed(self) -> int:
        """디스커버리 변화 재조정 — observe·command 전 키 refresh (§8.2, 설계서 결정 #9).
        executor 스레드 전용. 반환값은 상태(applied/peers/events)가 변한 키 수."""
        changed = 0
        for key in list(self.observes.keys() | self.commands.keys()):
            if self.refresh_qos(key):
                changed += 1
        return changed

    def refresh_qos(self, key: tuple[str, str]) -> bool:
        """한 키의 offered/requested 재조회 → peers 갱신 + 실효값 변화 시 재바인딩.
        True = 게시할 변화가 있음."""
        changed = False
        if key in self.observes:
            changed = self._refresh_observe(key)
        if key in self.commands:
            changed = self._refresh_command(key) or changed
        return changed

    def _refresh_observe(self, key: tuple[str, str]) -> bool:
        st = self.observes[key]
        infos = self._remote_endpoint_infos(
            self.node.get_publishers_info_by_topic(st.spec.interface)
        )
        peers = [endpoint_to_peer(i, "pub") for i in infos]
        changed = peers != st.offered_peers
        st.offered_peers = peers
        st.writer_lifespans = {
            bytes(i.endpoint_gid).hex(): duration_ms(i.qos_profile.lifespan) for i in infos
        }
        if not infos:
            return changed  # publisher 부재는 변화가 아니다 — fallback 유지
        offered = [i.qos_profile for i in infos]
        new_spec, events = qosmod.reconcile_observe(
            offered,
            st.spec.qos_for("observe"),
            has_explicit=st.spec.qos_explicit,
            explicit_fields=st.spec.qos_explicit_fields,
        )
        # applied_qos는 가드 적용 후 값 — 같은 기준으로 비교해야 demote 강등
        # 토픽이 offered 불변인데도 폴마다 rebind를 반복하지 않는다
        guarded_new, strict_events = qosmod.strictness_guard(new_spec, offered, self.qos_strictness)
        if guarded_new == st.applied_qos:
            ev_all = list(dict.fromkeys([*events, *strict_events]))
            if ev_all != st.events:
                st.events = ev_all
                changed = True
            return changed
        seq = st.seq
        self.unbind_observe(key)
        if self.bind_observe(st.spec):
            self.observes[key].seq = seq
            self._event(
                "qosStatus",
                "warning",
                {"event": "qosRebind", "interface": st.spec.interface, "robot": st.spec.robot_id},
            )
        return True

    def _refresh_command(self, key: tuple[str, str]) -> bool:
        st = self.commands[key]
        infos = self._remote_endpoint_infos(
            self.node.get_subscriptions_info_by_topic(st.spec.interface)
        )
        peers = [endpoint_to_peer(i, "sub") for i in infos]
        changed = peers != st.requested_peers
        st.requested_peers = peers
        if not infos:
            return changed  # subscriber 부재 — fallback 유지
        new_spec, events = qosmod.reconcile_command(
            [i.qos_profile for i in infos], st.spec.qos_for("command")
        )
        if new_spec == st.applied_qos:
            ev_all = list(dict.fromkeys(events))
            if ev_all != st.events:
                st.events = ev_all
                changed = True
            return changed
        self.unbind_command(key)
        if self.bind_command(st.spec):
            self._event(
                "qosStatus",
                "warning",
                {
                    "event": "qosRebind",
                    "interface": st.spec.interface,
                    "robot": st.spec.robot_id,
                    "direction": "command",
                },
            )
        return True

    def qos_states(self) -> list[dict[str, Any]]:
        """게시 입력 QoSStateIR 스냅숏 — 방향별 1건 (direction=both는 2건)."""
        out: list[dict[str, Any]] = []
        for (robot, iface), observe_state in self.observes.items():
            out.append(
                {
                    "robot_id": robot,
                    "interface": iface,
                    "direction": "observe",
                    "configured": observe_state.spec.qos_for("observe"),
                    "applied": observe_state.applied_qos,
                    "peers": list(observe_state.offered_peers),
                    "events": list(observe_state.events),
                }
            )
        for (robot, iface), command_state in self.commands.items():
            out.append(
                {
                    "robot_id": robot,
                    "interface": iface,
                    "direction": "command",
                    "configured": command_state.spec.qos_for("command"),
                    "applied": command_state.applied_qos,
                    "peers": list(command_state.requested_peers),
                    "events": list(command_state.events),
                }
            )
        return out

    def pop_qos_dirty(self) -> set[tuple[str, str]]:
        """matched 콜백이 표시한 재조정 대상 키를 소비한다(Iron+, §4.6.1)."""
        dirty, self._qos_dirty = self._qos_dirty, set()
        return dirty

    def _mark_qos_dirty(self, key: tuple[str, str]) -> None:
        now = time.monotonic()
        last = self._qos_dirty_last.get(key)
        if last is not None and now - last < self.qos_event_coalesce_sec:
            return
        self._qos_dirty_last[key] = now
        self._qos_dirty.add(key)

    def _create_subscription_degrading(
        self, msg_class: Any, spec: TopicSpec, profile: Any, callback: Any
    ) -> Any:
        """QoS 이벤트 콜백 등록 — 미지원 축은 하나씩 빼며 재시도(점진 강등)."""
        subscription_callbacks_cls = _event_callbacks("sub")

        key = (spec.robot_id, spec.interface)

        def _mk(name: str, severity: str = "warning") -> Callable[[Any], None]:
            def cb(info: Any) -> None:
                self._event(
                    "qosStatus",
                    severity,
                    {
                        "event": name,
                        "interface": spec.interface,
                        "robot": spec.robot_id,
                        "direction": "observe",
                        **_qos_event_fields(info),
                    },
                )

            return cb

        axes = {
            "deadline": _mk("deadlineMissed"),
            "liveliness": _mk("livelinessChanged", "info"),
            "incompatible_qos": _mk("qosMismatch"),
            "message_lost": _mk("messageLost"),
            "incompatible_type": _mk("incompatibleType"),
            # matched(Iron+)는 CIN을 내지 않는 내부 재조정 트리거(§4.6.1)
            "matched": lambda _info: self._mark_qos_dirty(key),
        }
        axes, unsupported = _supported_axes(subscription_callbacks_cls, axes)
        for axis in unsupported:
            self._report_unsupported_event_axis("subscription", axis)
        while True:
            try:
                return self.node.create_subscription(
                    msg_class,
                    spec.interface,
                    callback,
                    profile,
                    event_callbacks=subscription_callbacks_cls(**axes),
                )
            except Exception as e:
                name = type(e).__name__
                if "UnsupportedEventType" in name and axes:
                    dropped = next(iter(axes))
                    axes.pop(dropped)
                    self._report_unsupported_event_axis("subscription", dropped)
                    continue
                self._event(
                    "provisioningStatus",
                    "error",
                    {
                        "event": "subscribeFailed",
                        "interface": spec.interface,
                        "robot": spec.robot_id,
                        "error": str(e),
                        "key": str(key),
                    },
                )
                return None

    def _on_observe_msg(self, key: tuple[str, str], msg: Any, info: Any = None) -> None:
        st = self.observes.get(key)
        if st is None:
            return
        try:
            now_mono = time.monotonic()
            st.last_arrival_mono = now_mono
            st.stale_flagged = False
            writer = bytes(getattr(info, "publisher_gid", b"")).hex()
            attribution = "ddsPublisherGid"
            if not writer:
                if len(st.writer_lifespans) == 1:
                    writer = next(iter(st.writer_lifespans))
                    attribution = "singleDiscoveredWriter"
                else:
                    writer = "topicAggregate"
                    attribution = "topicAggregate"
            writer_lifespan = st.writer_lifespans.get(writer)
            if attribution == "topicAggregate":
                finite = [ms for ms in st.writer_lifespans.values() if ms is not None]
                writer_lifespan = min(finite) if finite else None
            source_ns = getattr(info, "source_timestamp", 0)
            source_time = source_ns / 1e9 if source_ns > 0 else None
            payload = parse_message(msg)

            # direction=both 자기 에코 억제 (모듈 docstring 참고)
            cmd = self.commands.get(key)
            if cmd is not None and self._is_self_echo(cmd, payload, now_mono):
                return

            sts = st.spec.source_ts
            source_ts = extract_source_ts(
                payload,
                sts.field if sts else None,
                sts.format if sts else None,
            )
            st.seq += 1
            ir = TopicIR(
                interface_type="topic",
                robot_id=st.spec.robot_id,
                interface_name=st.spec.interface,
                message_type=st.spec.msg_type or "",
                source_ts=source_ts,
                ingest_ts=time.time(),
                seq=st.seq,
                payload=payload,
                metadata={
                    "dds_source_ts": source_time,
                    "writer_gid": writer,
                    "applied_qos": st.applied_qos,
                    "writer_lifespan_ms": writer_lifespan,
                    "writer_attribution": attribution,
                },
            )
            self.on_topic_ir(ir)
        except Exception as e:
            self._event(
                "topicHealth",
                "error",
                {
                    "event": "observeError",
                    "interface": st.spec.interface,
                    "robot": st.spec.robot_id,
                    "error": str(e),
                },
            )

    @staticmethod
    def _payload_hash(payload: dict[str, Any]) -> str:
        return hashlib.sha1(json.dumps(payload, sort_keys=True, default=str).encode()).hexdigest()

    def _is_self_echo(self, cmd: _CommandState, payload: dict[str, Any], now: float) -> bool:
        """자기 발행 1회당 정확히 1회만 억제(매칭 해시 소비) — 제3자의 동일
        페이로드가 연속 억제되는 경로를 구조적으로 차단한다(§10)."""
        h = self._payload_hash(payload)
        fresh = [(ph, ts) for ph, ts in cmd.recent_hashes if now - ts < self.self_echo_window_sec]
        for i, (ph, _ts) in enumerate(fresh):
            if ph == h:
                del fresh[i]
                cmd.recent_hashes = fresh
                return True
        cmd.recent_hashes = fresh
        return False

    def unbind_observe(self, key: tuple[str, str]) -> None:
        st = self.observes.pop(key, None)
        if st is not None:
            self.node.destroy_subscription(st.subscription)

    def unbind_command(self, key: tuple[str, str]) -> None:
        st = self.commands.pop(key, None)
        if st is not None:
            self.node.destroy_publisher(st.publisher)

    # ------------------------------------------------------------------
    # command (strongest-requested QoS)
    # ------------------------------------------------------------------

    def bind_command(self, spec: TopicSpec) -> bool:
        key = (spec.robot_id, spec.interface)
        if key in self.commands:
            return True
        if not spec.msg_type:
            return False
        msg_class = self._load_or_report("msg", spec.msg_type, spec)
        if msg_class is None:
            return False

        infos = self._remote_endpoint_infos(
            self.node.get_subscriptions_info_by_topic(spec.interface)
        )
        requested = [i.qos_profile for i in infos]
        resolved, events = qosmod.reconcile_command(requested, spec.qos_for("command"))
        for ev in events:
            severity = "info" if ev == "noSubscriberFallback" else "warning"
            self._event(
                "qosStatus",
                severity,
                {"event": ev, "interface": spec.interface, "robot": spec.robot_id},
            )
        profile = build_qos_profile(resolved)
        pub = self._create_publisher_degrading(msg_class, spec, profile, key)
        self.commands[key] = _CommandState(
            spec=spec,
            publisher=pub,
            msg_class=msg_class,
            applied_qos=resolved,
            requested_peers=[endpoint_to_peer(i, "sub") for i in infos],
            events=list(events),
        )
        log.info("command bound: %s [%s] (%s)", spec.interface, spec.msg_type, spec.robot_id)
        return True

    def _create_publisher_degrading(
        self, msg_class: Any, spec: TopicSpec, profile: Any, key: tuple[str, str]
    ) -> Any:
        """Register offered deadline and liveliness events on the IPE Writer."""
        publisher_callbacks_cls = _event_callbacks("pub")

        def _mk(category: str, severity: str, name: str) -> Callable[[Any], None]:
            def cb(info: Any) -> None:
                self._event(
                    category,
                    severity,
                    {
                        "event": name,
                        "interface": spec.interface,
                        "robot": spec.robot_id,
                        **_qos_event_fields(info),
                    },
                )

            return cb

        axes = {
            "incompatible_qos": _mk("commandStatus", "error", "incompatibleQoS"),
            "deadline": _mk("qosStatus", "warning", "offeredDeadlineMissed"),
            "liveliness": _mk("qosStatus", "warning", "livelinessLost"),
            "incompatible_type": _mk("qosStatus", "warning", "incompatibleType"),
            "matched": lambda _info: self._mark_qos_dirty(key),
        }
        axes, unsupported = _supported_axes(publisher_callbacks_cls, axes)
        for axis in unsupported:
            self._report_unsupported_event_axis("publisher", axis)
        while axes:
            try:
                return self.node.create_publisher(
                    msg_class,
                    spec.interface,
                    profile,
                    event_callbacks=publisher_callbacks_cls(**axes),
                )
            except Exception as e:
                if "UnsupportedEventType" not in type(e).__name__:
                    break
                dropped = next(iter(axes))
                axes.pop(dropped)
                self._report_unsupported_event_axis("publisher", dropped)
        return self.node.create_publisher(msg_class, spec.interface, profile)

    def publish_command(
        self, spec: TopicSpec, canonical: dict[str, Any], *, before_publish: Callable[[], None] | None = None
    ) -> bool:
        key = (spec.robot_id, spec.interface)
        st = self.commands.get(key)
        if st is None:
            return False
        fields = from_canonical(canonical, st.msg_class)  # 잘못된 입력이면 TranscodeError
        msg = st.msg_class()
        from rosidl_runtime_py.set_message import set_message_fields

        set_message_fields(msg, fields)
        if before_publish is not None:
            before_publish()
        st.publisher.publish(msg)
        if st.applied_qos.liveliness == "MANUAL_BY_TOPIC":
            st.publisher.assert_liveliness()
        now = time.monotonic()
        st.last_publish_mono = now
        st.watchdog_fired = False
        if spec.direction == "both":
            st.recent_hashes.append((self._payload_hash(parse_message(msg)), now))
        return True

    def track_command_ack(self, spec: TopicSpec, command_id: str, timeout_ms: int = 5000) -> None:
        """Track DDS receipt separately from publish and robot execution success."""
        st = self.commands.get((spec.robot_id, spec.interface))
        if st is None or st.applied_qos.reliability != "RELIABLE":
            return
        st.pending_acks.append(
            (
                command_id,
                time.monotonic() + timeout_ms / 1000.0,
                st.publisher.get_subscription_count() > 0,
            )
        )

    def _poll_command_acks(self, st: _CommandState, now: float) -> None:
        if not st.pending_acks:
            return
        from rclpy.duration import Duration

        try:
            acked = st.publisher.wait_for_all_acked(Duration(nanoseconds=0))
            matched = st.publisher.get_subscription_count() > 0
        except Exception as exc:
            for command_id, _, _ in st.pending_acks:
                self._event(
                    "commandStatus",
                    "warning",
                    {
                        "event": "ddsAckUnsupported",
                        "commandId": command_id,
                        "robot": st.spec.robot_id,
                        "interface": st.spec.interface,
                        "detail": str(exc),
                    },
                )
            st.pending_acks.clear()
            return
        pending = []
        for command_id, deadline, had_reader in st.pending_acks:
            confirmed = acked and matched and had_reader
            if confirmed or now >= deadline:
                self._event(
                    "commandStatus",
                    "info" if confirmed else "warning",
                    {
                        "event": "ddsAcknowledged" if confirmed else "ddsAckTimeout",
                        "commandId": command_id,
                        "robot": st.spec.robot_id,
                        "interface": st.spec.interface,
                        "scope": "matchedDDSReaders",
                        "readerMatchedAtPublish": had_reader,
                        "readerMatchedNow": matched,
                        "allReadersAcknowledged": acked,
                        "robotExecutionConfirmed": False,
                    },
                )
            else:
                pending.append((command_id, deadline, had_reader))
        st.pending_acks = pending

    def validate_command(self, spec: TopicSpec, canonical: dict[str, Any]) -> None:
        """Validate a command payload without creating or publishing a ROS message."""
        from rosidl_runtime_py.utilities import get_message

        if not spec.msg_type:
            raise TranscodeError("", "message type is unavailable")
        from_canonical(canonical, get_message(spec.msg_type))

    # ------------------------------------------------------------------
    # service
    # ------------------------------------------------------------------

    def _reentrant_group(self) -> Any:
        if self._reentrant is None:
            from rclpy.callback_groups import ReentrantCallbackGroup

            self._reentrant = ReentrantCallbackGroup()
        return self._reentrant

    def bind_service(self, spec: ServiceSpec) -> bool:
        key = (spec.robot_id, spec.interface)
        if key in self.services:
            return True
        if not spec.srv_type:
            return False
        srv_class = self._load_or_report("srv", spec.srv_type, spec)
        if srv_class is None:
            return False
        kwargs: dict[str, Any] = {"callback_group": self._reentrant_group()}
        if spec.qos is not None:
            kwargs["qos_profile"] = build_qos_profile(spec.qos)
        client = self.node.create_client(srv_class, spec.interface, **kwargs)
        self.services[key] = {"spec": spec, "client": client, "srv_class": srv_class}
        return True

    def unbind_service(self, key: tuple[str, str]) -> None:
        entry = self.services.pop(key, None)
        if entry is not None:
            for future, (_, client) in list(self._service_requests.items()):
                if client is entry["client"]:
                    self._service_requests.pop(future)
                    future.cancel()
            self.node.destroy_client(entry["client"])

    def forget_service_request(self, request_id: str) -> None:
        """Release the local future after timeout without inferring server outcome."""
        for future, (rid, client) in list(self._service_requests.items()):
            if rid == request_id:
                self._service_requests.pop(future)
                client.remove_pending_request(future)
                future.cancel()
                break

    def server_available(self, kind: str, key: tuple[str, str]) -> bool:
        if kind == "service":
            entry = self.services.get(key)
            return bool(entry and entry["client"].service_is_ready())
        if kind == "action":
            st = self.actions.get(key)
            return bool(st and st.client.server_is_ready())
        return False

    def call_service(
        self,
        spec: ServiceSpec,
        canonical_request: dict[str, Any],
        request_id: str,
        done_cb: Callable[[dict[str, Any] | None, str | None], None],
    ) -> bool:
        """done_cb(canonical_response, error)는 executor Task로 실행된다."""
        key = (spec.robot_id, spec.interface)
        entry = self.services.get(key)
        if entry is None:
            return False
        srv_class = entry["srv_class"]
        req = srv_class.Request()
        fields = from_canonical(canonical_request, srv_class.Request)
        from rosidl_runtime_py.set_message import set_message_fields

        set_message_fields(req, fields)
        try:
            fut = entry["client"].call_async(req)
        except Exception as exc:
            done_cb(None, str(exc))
            return True

        self._service_requests[fut] = (request_id, entry["client"])

        def _done(f: Any) -> None:
            if self._service_requests.pop(f, None) is None:
                return
            try:
                data = parse_message(f.result())
            except Exception as exc:
                done_cb(None, str(exc))
                return
            done_cb(data, None)

        fut.add_done_callback(_done)
        return True

    # ------------------------------------------------------------------
    # action (pending-cancel 보류, 데드락 없는 콜백 체이닝)
    # ------------------------------------------------------------------

    def bind_action(self, spec: ActionSpec) -> bool:
        key = (spec.robot_id, spec.interface)
        if key in self.actions:
            return True
        if not spec.action_type:
            return False
        action_class = self._load_or_report("action", spec.action_type, spec)
        if action_class is None:
            return False
        from rclpy.action import ActionClient

        kwargs: dict[str, Any] = {"callback_group": self._reentrant_group()}
        for chan, q in (spec.qos or {}).items():
            kwargs[_ACTION_CHAN_KWARG[chan]] = build_qos_profile(q)
        client = ActionClient(self.node, action_class, spec.interface, **kwargs)
        from action_msgs.msg import GoalStatusArray
        from rclpy.qos import qos_profile_action_status_default

        st = _ActionState(spec=spec, client=client, action_class=action_class)

        def status_changed(msg: Any) -> None:
            for item in msg.status_list:
                gid = str(UUID(bytes=bytes(item.goal_info.goal_id.uuid)))
                cb = st.status_callbacks.get(gid)
                if cb:
                    cb(gid, int(item.status))

        st.status_sub = self.node.create_subscription(
            GoalStatusArray,
            f"{spec.interface}/_action/status",
            status_changed,
            kwargs.get("status_sub_qos_profile", qos_profile_action_status_default),
        )
        self.actions[key] = st
        return True

    def unbind_action(self, key: tuple[str, str]) -> None:
        st = self.actions.pop(key, None)
        if st is not None:
            st.result_retries.clear()
            st.handles.clear()
            self.node.destroy_subscription(st.status_sub)
            st.client.destroy()
            for callbacks in st.pending_cancel.values():
                for cb in callbacks:
                    cb(1)

    def send_goal(
        self,
        spec: ActionSpec,
        goal_id: str,
        canonical_goal: dict[str, Any],
        on_goal_response: Callable[[str, bool, dict[str, int]], None],
        on_feedback: Callable[[str, dict[str, Any]], None],
        on_result: Callable[[str, int, dict[str, Any] | None], None],
        on_status: Callable[[str, int], None],
    ) -> bool:
        from rosidl_runtime_py.set_message import set_message_fields
        from unique_identifier_msgs.msg import UUID as RosUUID

        st = self.actions.get((spec.robot_id, spec.interface))
        if st is None:
            return False
        goal = st.action_class.Goal()
        set_message_fields(goal, from_canonical(canonical_goal, st.action_class.Goal))
        uid = UUID(goal_id)

        def feedback(msg: Any) -> None:
            on_feedback(goal_id, parse_message(msg.feedback))

        # A failed GetResult is not a terminal observation. Retain the ROS
        # handle, feedback and status callbacks while the server can still run.
        attempts = 0
        terminal_seen = False
        waiting_for_terminal = False

        def cleanup() -> None:
            st.handles.pop(goal_id, None)
            st.status_callbacks.pop(str(uid), None)
            st.result_retries.pop(goal_id, None)

        def retry_result() -> None:
            nonlocal attempts, waiting_for_terminal
            if goal_id not in st.handles:
                return
            if attempts == 0:
                self._event("actionStatus", "warning", {"event": "resultRetry", "goalID": goal_id})
            if attempts < 3:
                delay = 0.25 * 2**attempts
                attempts += 1
                st.result_retries[goal_id] = (time.monotonic() + delay, request_result)
            elif terminal_seen:
                cleanup()
                on_result(goal_id, 0, None)
            else:
                # No more polling. Make one final read on a real terminal status.
                waiting_for_terminal = True

        def observed_status(_: str, value: int) -> None:
            nonlocal terminal_seen, waiting_for_terminal
            on_status(goal_id, value)
            if value in TERMINAL:
                terminal_seen = True
                if waiting_for_terminal:
                    waiting_for_terminal = False
                    request_result()

        def result_ready(future: Any) -> None:
            if goal_id not in st.handles:
                return
            try:
                response = future.result()
                status = int(response.status)
            except Exception:
                log.exception("failed to retrieve action result %s", goal_id)
                retry_result()
                return
            if status not in TERMINAL:
                retry_result()
                return
            try:
                data = parse_message(response.result)
            except Exception:
                log.exception("failed to decode action result %s", goal_id)
                observed_status(goal_id, status)
                retry_result()
                return
            cleanup()
            on_result(goal_id, status, data)

        def request_result() -> None:
            handle = st.handles.get(goal_id)
            if handle is None:
                return
            try:
                handle.get_result_async().add_done_callback(result_ready)
            except Exception:
                log.exception("failed to request action result %s", goal_id)
                retry_result()

        def acknowledged(future: Any) -> None:
            if self.actions.get((spec.robot_id, spec.interface)) is not st:
                return
            try:
                handle = future.result()
                accepted = bool(handle.accepted)
                stamp = {"sec": handle.stamp.sec, "nanosec": handle.stamp.nanosec}
            except Exception:
                log.exception("failed to send goal %s", goal_id)
                accepted, stamp = False, {"sec": 0, "nanosec": 0}
            on_goal_response(goal_id, accepted, stamp)
            pending = st.pending_cancel.pop(goal_id, [])
            if not accepted:
                cleanup()
                for cb in pending:
                    cb(2)
                return
            st.handles[goal_id] = handle
            for cb in pending:
                self._do_cancel(handle, cb)
            request_result()

        future = st.client.send_goal_async(
            goal, feedback_callback=feedback, goal_uuid=RosUUID(uuid=list(uid.bytes))
        )
        st.status_callbacks[str(uid)] = observed_status
        st.pending_cancel[goal_id] = []
        future.add_done_callback(acknowledged)
        return True

    def cancel_goal(self, spec: ActionSpec, goal_id: str, done: Callable[[int], None]) -> None:
        st = self.actions.get((spec.robot_id, spec.interface))
        if st and goal_id in st.handles:
            self._do_cancel(st.handles[goal_id], done)
        elif st and goal_id in st.pending_cancel:
            st.pending_cancel[goal_id].append(done)
        else:
            done(2)

    @staticmethod
    def _do_cancel(handle: Any, done: Callable[[int], None]) -> None:
        def completed(future: Any) -> None:
            try:
                resp = future.result()
                code = int(resp.return_code)
                if code == 0 and not any(
                    bytes(g.goal_id.uuid) == bytes(handle.goal_id.uuid)
                    for g in resp.goals_canceling
                ):
                    code = 1
            except Exception:
                code = 1
            done(code if code in range(4) else 1)

        try:
            handle.cancel_goal_async().add_done_callback(completed)
        except Exception:
            done(1)

    def tick(self) -> None:
        now = time.monotonic()
        for action in self.actions.values():
            if action.result_retries:
                for gid, (due, retry) in list(action.result_retries.items()):
                    if now >= due:
                        del action.result_retries[gid]
                        retry()
        for observe_state in self.observes.values():
            thr = observe_state.spec.stale_after_ms
            if not thr or observe_state.stale_flagged or observe_state.last_arrival_mono is None:
                continue
            if (now - observe_state.last_arrival_mono) * 1000.0 > thr:
                observe_state.stale_flagged = True
                self._event(
                    "topicHealth",
                    "warning",
                    {
                        "event": "staleTopic",
                        "interface": observe_state.spec.interface,
                        "robot": observe_state.spec.robot_id,
                        "stale_after_ms": thr,
                    },
                )
        for command_state in self.commands.values():
            self._poll_command_acks(command_state, now)
            safety = command_state.spec.command
            if not safety or not safety.watchdog_ms or command_state.last_publish_mono is None:
                continue
            if command_state.watchdog_fired:
                continue
            if (now - command_state.last_publish_mono) * 1000.0 > safety.watchdog_ms:
                command_state.watchdog_fired = True
                try:
                    command_state.publisher.publish(command_state.msg_class())
                    self._event(
                        "commandStatus",
                        "warning",
                        {
                            "event": "watchdogStop",
                            "interface": command_state.spec.interface,
                            "robot": command_state.spec.robot_id,
                        },
                    )
                except Exception as e:
                    self._event(
                        "commandStatus",
                        "error",
                        {
                            "event": "watchdogStopFailed",
                            "interface": command_state.spec.interface,
                            "robot": command_state.spec.robot_id,
                            "error": str(e),
                        },
                    )

    def publish_safety_stops(self) -> None:
        """종료 2단계: 워치독이 걸린 모든 커맨드에 정지 페이로드 발행."""
        for st in self.commands.values():
            if st.spec.command and st.spec.command.watchdog_ms:
                with suppress(Exception):
                    st.publisher.publish(st.msg_class())

    # ------------------------------------------------------------------

    def _event(self, category: str, severity: str, payload: dict[str, Any]) -> None:
        if category == "qosStatus":
            # 플래핑 링크에서 CIN 폭주 방지 — 인터페이스/이벤트당 최소 간격
            k = (
                str(payload.get("robot")),
                str(payload.get("interface")),
                str(payload.get("event")),
                str(payload.get("writer", "")),
                str(payload.get("alive_count", "")),
                str(payload.get("not_alive_count", "")),
            )
            now = time.monotonic()
            last = self._qos_event_last.get(k)
            if last is not None and now - last < self.qos_event_coalesce_sec:
                return
            self._qos_event_last[k] = now
        try:
            self.on_event(category, severity, payload)
        except Exception:
            log.exception("event hook failed (category=%s)", category)

    def shutdown(self) -> None:
        for key in list(self.observes):
            self.unbind_observe(key)
        for command_state in self.commands.values():
            self.node.destroy_publisher(command_state.publisher)
        self.commands.clear()
        for key in list(self.services):
            self.unbind_service(key)
        for key in list(self.actions):
            self.unbind_action(key)


# TranscodeError는 호출자 대상 계약면의 일부.
__all__ = ["GenericROS2Adapter", "TranscodeError"]
