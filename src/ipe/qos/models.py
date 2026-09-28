"""QoS profiles and endpoint state shared by policy modules."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any, TypedDict


@dataclass(frozen=True)
class QoSSpec:
    reliability: str = "RELIABLE"
    durability: str = "VOLATILE"
    history: str = "KEEP_LAST"
    depth: int = 10
    deadline_ms: int | None = None
    lifespan_ms: int | None = None
    liveliness: str = "AUTOMATIC"
    liveliness_lease_duration_ms: int | None = None
    # Source profile name in config.py (not a DDS policy).
    profile: str | None = None

    def merged(self, override: dict[str, Any]) -> QoSSpec:
        """필드 단위 병합: 프리셋 값 위에 인라인 키가 덮어쓴다."""
        data = {**self.__dict__}
        for k, v in override.items():
            if k == "profile":
                continue
            if k in data and v is not None:
                data[k] = _norm_enum(k, v)
        return QoSSpec(**data)


def _norm_enum(key: str, value: Any) -> Any:
    """enum형 QoS 필드를 UPPERCASE로 정규화; int/None은 그대로 통과."""
    if key in ("reliability", "durability", "history", "liveliness") and isinstance(value, str):
        return value.upper()
    return value


ACTION_QOS_CHANNELS = (
    "goal_service",
    "result_service",
    "cancel_service",
    "feedback_sub",
    "status_sub",
)


class QoSStateIR(TypedDict):
    """Internal adapter snapshot used to apply QoS to data resources."""

    robot_id: str
    interface: str
    direction: str  # "observe" | "command"
    configured: Any  # QoSSpec (config.py 해석 결과)
    applied: Any  # QoSSpec | None — 바인딩 전 None
    peers: list[dict[str, Any]]  # qos.codec.endpoint_to_peer 원소
    events: list[str]  # 마지막 조정·가드 어휘 (§4.6.2)
