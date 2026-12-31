"""프로비저닝 워커 (DESIGN §6, §14.1, §16.2).

전용 워커 스레드에서 자체 HTTP 세션으로 GET-or-create 체인, SUB 생성·검증,
가용성 라벨, CSE 인스턴스 정체성 감지를 수행한다. ROS2 엔티티는 절대 건드리지
않는다 — 라우트/엔티티 갱신은 인바운드 큐를 통해 executor에 넘긴다.
"""

from __future__ import annotations

import json
import logging
import threading
from dataclasses import dataclass, field
from typing import Any

from ipe.core.pipeline import VIEWS_BY_REPRESENTATION
from ipe.qos.history import container_attrs
from ipe.runtime.planning import ResolvedConfig

log = logging.getLogger(__name__)

IPE_ROOT_CNTS = ("d1", "d2", "status", "config")
ENTITY_CNTS = ("topics", "services", "actions")
SERVICE_CHANNELS = {"request": "req", "response": "res"}
ACTION_CHANNELS = {
    "goal": "greq",
    "goalResponse": "gres",
    "actionStatus": "stat",
    "feedback": "fbck",
    "cancel": "creq",
    "cancelResponse": "cres",
    "result": "rslt",
}
STATUS_CNTS = (
    "topicHealth",
    "nodeStatus",
    "qosStatus",
    "commandStatus",
    "serviceStatus",
    "actionStatus",
    "provisioningStatus",
    "ipeHealth",
)
CONFIG_CNTS = (
    "transferPolicy",
    "accessPolicyConfig",
    "pendingMappingProposal",
    "decisions",
    "input_example",
)


@dataclass
class ProvisionResult:
    ok: bool
    # (robot_id, interface, view) -> oneM2M 절대 경로 (Pipeline path_map)
    path_map: dict[tuple[str, str, str], str] = field(default_factory=dict)
    # path_key -> dict(kind, robot_id, interface, input_cnt_path)
    routes: dict[str, dict[str, Any]] = field(default_factory=dict)
    # 상태 카테고리 -> CNT 절대 경로
    status_paths: dict[str, str] = field(default_factory=dict)
    errors: list[str] = field(default_factory=list)
    fallbacks: list[str] = field(default_factory=list)  # FCNT→CNT 폴백 등 비치명 이탈


class Provisioner:
    def __init__(
        self, rc: ResolvedConfig, ops: Any, state: Any, poa_base: str, *, protocol: str = "http"
    ) -> None:
        self.rc = rc
        self.ops = ops
        self.state = state
        self.poa_base = poa_base.rstrip("/")
        self.protocol = protocol
        self._lock = threading.Lock()
        self._metadata: dict[str, dict[str, Any]] = {}
        self._available_types: dict[str, set[tuple[str, str]]] = {}
        self._startup = True
        self._mapped: set[str] = set()

    # ------------------------------------------------------------------

    def _ae_root(self) -> str:
        return f"/{self.rc.cse.cse_base}/{self.rc.cse.ae_name}"

    def ensure_ae_identity(self) -> str:
        """AE를 등록(또는 재사용)하고 aei를 영속화한다. aei는 절대 추측하지 않는다."""
        cse = self.rc.cse
        parent = f"/{cse.cse_base}"
        # MQTT는 AE에 mqtt POA를 등록해 CSE가 NOTIFY 토픽을 알게 한다(HTTP는 nu가 URL).
        poa = [self.poa_base] if self.protocol == "mqtt" else None
        path, aei = self.ops.ensure_ae(parent, cse.ae_name, api=f"N{self.rc.instance_id}", poa=poa)
        kv_key = f"aei:{cse.ae_name}"
        if aei:
            self.state.set_kv(kv_key, aei)
            return str(aei)
        stored = self.state.get_kv(kv_key)
        if stored:
            return str(stored)
        r = self.ops.retrieve(path)
        body = r.body if (r.ok and isinstance(r.body, dict)) else {}
        aei = body.get("m2m:ae", {}).get("aei")
        if not aei:
            raise RuntimeError(
                f"cannot determine aei for existing AE {path}; refusing to operate "
                f"with a guessed origin (DESIGN §15.2)"
            )
        self.state.set_kv(kv_key, aei)
        return str(aei)

    def check_cse_identity(self) -> str | None:
        """CSEBase ct가 바뀌었으면 'restarted' 반환."""
        r = self.ops.retrieve(f"/{self.rc.cse.cse_base}")
        body = r.body if (r.ok and isinstance(r.body, dict)) else {}
        ct = body.get("m2m:cb", {}).get("ct")
        if not ct:
            return None
        prev = self.state.get_kv("csebase_ct")
        self.state.set_kv("csebase_ct", ct)
        if prev is not None and prev != ct:
            self._metadata.clear()
            return "restarted"
        return None

    # ------------------------------------------------------------------

    def provision_all(self) -> ProvisionResult:
        with self._lock:
            return self._provision_all_locked()

    def _provision_all_locked(self) -> ProvisionResult:
        res = ProvisionResult(ok=True)
        rc = self.rc
        ae = self._ae_root()
        index_key = f"tr79:metadata:{ae}"
        self._mapped = set()
        self._index_graph(rc.graph)
        try:
            for name in IPE_ROOT_CNTS:
                self.ops.ensure_cnt(ae, name)
            for direction in ("d1", "d2"):
                for name in ENTITY_CNTS:
                    self.ops.ensure_cnt(f"{ae}/{direction}", name)
            for name in STATUS_CNTS:
                res.status_paths[name] = self.ops.ensure_cnt(f"{ae}/status", name)
            for name in CONFIG_CNTS:
                self.ops.ensure_cnt(f"{ae}/config", name)
            # 확인 워크플로 입력 채널 — 결정 CIN이 이 CNT로 들어온다
            self._input_sub(
                res, f"{ae}/config/decisions", "decision", "-", "decisions", "decisions"
            )
        except Exception as e:
            res.ok = False
            res.errors.append(f"root provisioning failed: {e}")
            return res

        for t in rc.topics:
            if not t.msg_type:  # ambiguous/missing type는 다음 graph 세대까지 defer
                continue
            try:
                if t.direction in ("observe", "both"):
                    self._topic(res, ae, t, "d1")
                if t.direction in ("command", "both") and t.access_enabled:
                    self._topic(res, ae, t, "d2")
            except Exception as e:
                res.errors.append(f"topic {t.interface}: {e}")
        for s in rc.services:
            if not s.srv_type or not s.access_enabled:
                continue
            try:
                self._operation(res, ae, s, "services")
            except Exception as e:
                res.errors.append(f"service {s.interface}: {e}")
        for a in rc.actions:
            if not a.action_type or not a.access_enabled:
                continue
            try:
                self._operation(res, ae, a, "actions")
            except Exception as e:
                res.errors.append(f"action {a.interface}: {e}")
        for server in rc.servers:
            try:
                self._operation(res, ae, server, server.branch, "d2")
            except Exception as e:
                res.errors.append(f"D2 {server.interface}: {e}")
        if not res.errors:
            # Only retire old resources on initial reconciliation. During a
            # live plan change, the binding manager owns removal after activation.
            previous = self.state.get_kv(index_key, [])
            prior = set(previous) if isinstance(previous, list) else set()
            if self._startup:
                for path in prior - self._mapped:
                    try:
                        self._retire(path.removesuffix("/meta"))
                    except Exception as exc:
                        res.errors.append(f"metadata recovery {path}: {exc}")
                if not res.errors:
                    self._startup = False
                    prior.clear()
            if not res.errors:
                # Keep staged removals recoverable until their SUBs are gone.
                self.state.set_kv(index_key, sorted(prior | self._mapped))
        if res.errors:
            res.ok = False
            log.warning("provisioning completed with %d error(s)", len(res.errors))
        return res

    # ------------------------------------------------------------------

    def _ensure_chain(self, root: str, rel_path: str, mni: int | None = None) -> str:
        parent = root
        segs = [s for s in rel_path.split("/") if s]
        for seg in segs[:-1]:
            parent = self.ops.ensure_cnt(parent, seg)
        return str(self.ops.ensure_cnt(parent, segs[-1], mni=mni))

    def _input_sub(
        self,
        res: ProvisionResult,
        cnt_path: str,
        kind: str,
        robot_id: str,
        interface: str,
        rel_path: str,
        net: list[int] | None = None,
    ) -> None:
        path_key = f"tr79/{kind}/{robot_id}/{rel_path}"
        # mqtt: 모든 SUB가 단일 POA URI를 nu로 공유, 경로 구분은 sur (app이 별칭 등록)
        nu = self.poa_base if self.protocol == "mqtt" else f"{self.poa_base}/notify/{path_key}"
        sub = self.ops.ensure_sub(
            cnt_path, "ipeSub", [nu], net=net if net is not None else [3], nct=1, chty=[4]
        )
        if not sub.ok:
            res.errors.append(f"SUB on {cnt_path} not active: {sub.detail}")
        res.routes[path_key] = {
            "kind": kind,
            "robot_id": robot_id,
            "interface": interface,
            "input_cnt_path": cnt_path,
            "sub_ri": sub.ri,
        }

    def _latest_meta(self, path: str) -> dict[str, Any] | None:
        result = self.ops.retrieve(f"{path}/la")
        if result.status == 404 or result.rsc == 4004:
            return None
        if not result.ok:
            raise RuntimeError(f"cannot read previous metadata at {path}")
        if not isinstance(result.body, dict):
            return None
        content = result.body.get("m2m:cin", {}).get("con")
        if isinstance(content, str):
            content = json.loads(content)
        return content if isinstance(content, dict) else None

    def _meta(self, parent: str, fields: dict[str, Any], *, force: bool = False) -> None:
        path = f"{parent}/meta"
        if force:
            self._mapped.add(path)
        if fields["entityStatus"] == "UNAVAILABLE":
            previous = self._metadata.get(path) or self._latest_meta(path)
            if previous:
                fields = {**previous, "entityStatus": "UNAVAILABLE"}
        if not force and self._metadata.get(path) == fields:
            return
        result = self.ops.create_cin(path, fields)
        if not result.ok:
            raise RuntimeError(f"metadata write failed at {path}: {result.status}")
        self._metadata[path] = fields

    def _index_graph(self, graph: dict[str, Any]) -> None:
        # Rebuild even for in-place graph changes. A name may advertise more
        # than one type and may occur on more than one remote node.
        self._available_types = {
            branch: {(name, typ) for name, types in graph[branch] for typ in types}
            for branch in ENTITY_CNTS
            if branch in graph
        }

    def _available(self, branch: str, interface: str, direction: str, ros_type: str) -> bool:
        if direction == "d2" or branch not in self.rc.graph:
            return True
        if (
            branch == "topics"
            and self.rc.graph.get("topic_directions", {}).get(interface) == "command"
        ):
            return False
        return (interface, ros_type) in self._available_types[branch]

    def _topic_meta(self, t: Any, direction: str) -> dict[str, Any]:
        info = self.rc.graph.get("topic_info", {}).get(t.interface, {})
        pubs = info.get("publishers", [])
        qos = t.qos_for("observe" if direction == "d1" else "command")
        policies = dict(reliability=qos.reliability, durability=qos.durability, depth=qos.depth)
        if direction == "d1" and pubs:
            for key, attr, weak in (
                ("rlb", "reliability", "BEST_EFFORT"),
                ("drb", "durability", "VOLATILE"),
            ):
                values = {p[key] for p in pubs}
                policies[attr] = weak if weak in values else sorted(values)[0]
            depths = [p["depth"] for p in pubs if p.get("depth", 0) > 0]
            if depths:
                policies["depth"] = min(depths)
        return {
            "messageType": t.msg_type,
            "qos": policies,
            "publisherCount": len(pubs) if direction == "d1" else 1,
            "subscriberCount": info.get("subscriberCount", 0),
            "entityStatus": "AVAILABLE"
            if self._available("topics", t.interface, direction, t.msg_type)
            else "UNAVAILABLE",
        }

    def _topic(self, res: ProvisionResult, ae: str, t: Any, direction: str) -> None:
        parent = self._ensure_chain(f"{ae}/{direction}/topics", t.rel_path)
        self.ops.ensure_cnt(parent, "meta")
        self._meta(parent, self._topic_meta(t, direction), force=True)
        qos = t.qos_for("observe" if direction == "d1" else "command")
        attrs = container_attrs(qos, self.rc.policy.get("history_keep_all_limit", 1000))
        data = self.ops.ensure_cnt(parent, "data", mni=attrs["mni"])
        if direction == "d1":
            for view in VIEWS_BY_REPRESENTATION[t.representation]:
                res.path_map[(t.robot_id, t.interface, view)] = data
        else:
            res.path_map[(t.robot_id, t.interface, "command")] = data
            self._input_sub(res, data, "command", t.robot_id, t.interface, t.rel_path)

    def _operation(
        self, res: ProvisionResult, ae: str, spec: Any, branch: str, direction: str = "d1"
    ) -> None:
        parent = self._ensure_chain(f"{ae}/{direction}/{branch}", spec.rel_path)
        if branch == "services":
            typ = spec.srv_type if direction == "d1" else spec.ros_type
            fields = dict(
                serviceType=typ, requestType=typ + "_Request", responseType=typ + "_Response"
            )
            channels = SERVICE_CHANNELS
            inputs = {"request": "service"}
        else:
            typ = spec.action_type if direction == "d1" else spec.ros_type
            fields = dict(
                actionType=typ,
                goalType=typ + "_Goal",
                feedbackType=typ + "_Feedback",
                resultType=typ + "_Result",
            )
            channels = ACTION_CHANNELS
            inputs = {"goal": "action_goal", "cancel": "cancel"}
        self.ops.ensure_cnt(parent, "meta")
        status = (
            "AVAILABLE"
            if self._available(branch, spec.interface, direction, typ)
            else "UNAVAILABLE"
        )
        self._meta(parent, {**fields, "entityStatus": status}, force=True)
        for view, name in channels.items():
            path = self.ops.ensure_cnt(parent, name)
            if direction == "d2":
                res.path_map[(spec.robot_id, spec.interface, "d2_" + name)] = path
                if name in ("res", "gres", "cres", "fbck", "rslt"):
                    self._input_sub(
                        res, path, "d2_" + name, spec.robot_id, spec.interface, spec.rel_path
                    )
                continue
            res.path_map[(spec.robot_id, spec.interface, view)] = path
            if view in inputs:
                self._input_sub(
                    res, path, inputs[view], spec.robot_id, spec.interface, spec.rel_path
                )

    def refresh_metadata(self, graph: dict[str, Any]) -> None:
        self.rc.graph = graph
        self._index_graph(graph)
        for t in self.rc.topics:
            if not t.msg_type:
                continue
            for direction, role in (("d1", "observe"), ("d2", "command")):
                if t.direction in (role, "both") and (direction == "d1" or t.access_enabled):
                    parent = f"{self._ae_root()}/{direction}/topics/{t.rel_path}"
                    self._meta(parent, self._topic_meta(t, direction))

        for branch, specs in (("services", self.rc.services), ("actions", self.rc.actions)):
            for spec in specs:
                parent = f"{self._ae_root()}/d1/{branch}/{spec.rel_path}"
                previous = self._metadata.get(parent + "/meta")
                if previous and spec.access_enabled:
                    status = (
                        "AVAILABLE"
                        if self._available(
                            branch,
                            spec.interface,
                            "d1",
                            previous["serviceType" if branch == "services" else "actionType"],
                        )
                        else "UNAVAILABLE"
                    )
                    self._meta(parent, {**previous, "entityStatus": status})

    def _retire(self, parent: str) -> None:
        """TR-0079 Fig. 10.5-1: retain history, delete only our input SUBs."""
        root = self._ae_root() + "/"
        if not parent.startswith(root):
            raise ValueError("metadata path outside this AE")
        direction, branch, _ = parent.removeprefix(root).split("/", 2)
        path = parent + "/meta"
        fields = self._metadata.get(path) or self._latest_meta(path)
        if fields and fields.get("entityStatus") != "UNAVAILABLE":
            self._metadata[path] = fields
            self._meta(parent, {**fields, "entityStatus": "UNAVAILABLE"})
        channels = {
            ("d1", "services"): ("req",),
            ("d1", "actions"): ("greq", "creq"),
            ("d2", "topics"): ("data",),
            ("d2", "services"): ("res",),
            ("d2", "actions"): ("gres", "fbck", "cres", "rslt"),
        }
        for channel in channels.get((direction, branch), ()):
            sub = f"{parent}/{channel}/ipeSub"
            result = self.ops.delete_resource(sub)
            if not result.ok and result.status != 404 and result.rsc != 4004:
                raise RuntimeError(f"cannot retire subscription {sub}: {result.status}")

    def remove_interface(self, kind: str, spec: Any) -> list[str]:
        """Preserve history and nested entities sharing this namespace (§9.2.3.2)."""
        branches = []
        if kind == "topic":
            if spec.direction in ("observe", "both"):
                branches.append("d1/topics")
            if spec.direction in ("command", "both") and spec.access_enabled:
                branches.append("d2/topics")
        else:
            branches.append(f"d1/{kind}s")
        marked = []
        for branch in branches:
            parent = f"{self._ae_root()}/{branch}/{spec.rel_path}"
            self._retire(parent)
            marked.append(parent)
        index_key = f"tr79:metadata:{self._ae_root()}"
        prior = self.state.get_kv(index_key, [])
        if isinstance(prior, list):
            self.state.set_kv(index_key, sorted(set(prior) - {p + "/meta" for p in marked}))
        return marked
