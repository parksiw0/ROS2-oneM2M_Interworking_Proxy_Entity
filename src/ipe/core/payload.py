"""관측 정규화 (DESIGN §7.3).

v2 TopicIR -> payload 빌더 입력 dict. selected_fields의 점 표기 경로를 중첩 구조
그대로 투영하고, 비유한 float는 원소 위치를 보존한 채 None으로 치환한다(tinyIoT는
NaN/Inf 리터럴을 거부하지만 null은 받는다). bytes는 트랜스코더가 이미 처리했다.
"""

from __future__ import annotations

import math
from datetime import datetime, timezone
from typing import Any
from zoneinfo import ZoneInfo

from ipe.core.common import get_path
from ipe.core.common import set_path as _set_path
from ipe.core.models import TopicIR


def ct_to_epoch(
    ct: str | None,
    now: float | None = None,
    cse_timezone: str = "UTC",
) -> float | None:
    """Use one configured clock for ct and et. Never reinterpret stale input as fresh."""
    import time

    epoch = expiration_to_epoch(ct, cse_timezone)
    ref = time.time() if now is None else now
    return epoch if epoch is not None and epoch <= ref + 2 else None


def expiration_to_epoch(value: str | None, cse_timezone: str = "UTC") -> float | None:
    """Parse et using the configured CSE timezone; future expiration is valid."""
    if not isinstance(value, str) or not value:
        return None
    base, separator, fraction = value.partition(",")
    if separator and (not fraction.isdigit() or len(fraction) > 6):
        return None
    try:
        parsed = datetime.strptime(base, "%Y%m%dT%H%M%S")
        if cse_timezone != "local":
            parsed = parsed.replace(tzinfo=ZoneInfo(cse_timezone))
        return parsed.timestamp() + (float("0." + fraction) if fraction else 0.0)
    except (ValueError, KeyError, OverflowError):
        return None


def epoch_to_onem2m_ts(epoch: float, timestamp_timezone: str = "UTC") -> str:
    """Format an epoch as a millisecond oneM2M timestamp in the selected timezone."""
    if timestamp_timezone == "local":
        dt = datetime.fromtimestamp(epoch).astimezone()
    elif timestamp_timezone == "UTC":
        dt = datetime.fromtimestamp(epoch, tz=timezone.utc)
    else:
        dt = datetime.fromtimestamp(epoch, tz=ZoneInfo(timestamp_timezone))
    millis = dt.microsecond // 1000
    return f"{dt.strftime('%Y%m%dT%H%M%S')},{millis:03d}"


def sanitize_value(v: Any) -> Any:
    """비유한 float를 재귀적으로 None으로 치환하되 위치를 보존한다.

    리스트/튜플은 길이와 원소 순서를 유지하고(제거 없음 — LaserScan ranges처럼
    index=각도 의미가 살아야 한다), 튜플은 JSON 직렬화를 위해 리스트가 된다.
    """
    if isinstance(v, float) and not math.isfinite(v):
        return None
    if isinstance(v, list | tuple):
        return [sanitize_value(x) for x in v]
    if isinstance(v, dict):
        return {k: sanitize_value(val) for k, val in v.items()}
    return v


def project_fields(payload: dict[str, Any], fields: list[str] | None) -> dict[str, Any]:
    """``selected_fields``(점 표기 중첩 경로)를 투영하고 sanitize한다.

    선택이 없으면 전체 payload를 sanitize. 없는 경로는 조용히 생략한다 —
    부분 메시지가 파이프라인을 죽이면 안 된다.
    """
    if not fields:
        return {k: sanitize_value(v) for k, v in payload.items()}
    out: dict[str, Any] = {}
    for f in fields:
        found, value = get_path(payload, f)
        if found:
            _set_path(out, f, sanitize_value(value))
    return out


def normalize_ir(ir: TopicIR, selected_fields: list[str] | None = None) -> dict[str, Any]:
    """v2 TopicIR -> payload 빌더가 소비하는 형태."""
    return {
        "topic": ir["interface_name"],
        "robot": ir["robot_id"],
        "seq": ir["seq"],
        "source_ts": ir.get("source_ts"),
        "ingest_ts": ir["ingest_ts"],
        "fields": project_fields(ir["payload"], selected_fields),
    }


def build_fcnt_attrs(
    normalized: dict[str, Any],
    field_map: dict[str, str],
) -> dict[str, Any]:
    """정규화된 필드를 SDT 짧은 이름으로 매핑 — field_map 항목만.

    dgt/src/frm을 주입하지 않는다: SDT에 없는 속성을 만들어내면 안 된다.
    None 값은 건너뛴다 — oneM2M UPDATE에서 null은 속성 삭제를 뜻한다.
    """
    fields = normalized["fields"]
    attrs: dict[str, Any] = {}
    for short, src in field_map.items():
        found, value = get_path(fields, src)
        if not found:
            continue
        v = sanitize_value(value)
        if v is not None:
            attrs[short] = v
    return attrs


def build_fcnt_update(fcnt_type: str, attrs: dict[str, Any]) -> dict[str, Any]:
    return {fcnt_type: attrs}
