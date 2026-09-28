"""oneM2M QoS snapshots, labels, and ROS peer metadata encoding."""

from __future__ import annotations

from typing import Any

from ipe.qos._shared import _policy_name, duration_ms


def _inf_ms(ms: int | None) -> str:
    return "INF" if ms is None else str(ms)


def endpoint_to_peer(info: Any, ep: str) -> dict[str, Any]:
    """TopicEndpointInfo -> peers 원소 (§4.2.4).

    UNKNOWN/SYSTEM_DEFAULT/BEST_AVAILABLE은 관측 사실로 통과시킨다 —
    조정 비교에서만 제외될 뿐 보고 가치는 있다.
    """
    q = info.qos_profile
    node = getattr(info, "node_name", "") or ""
    ns = (getattr(info, "node_namespace", "") or "").rstrip("/")
    return {
        "ep": ep,
        "node": f"{ns}/{node}" if node else "",
        "rlb": _policy_name(q.reliability),
        "drb": _policy_name(q.durability),
        "liv": _policy_name(q.liveliness),
        "ddl": _inf_ms(duration_ms(q.deadline)),
        "lse": _inf_ms(duration_ms(q.liveliness_lease_duration)),
        "lsp": _inf_ms(duration_ms(q.lifespan)),
    }
