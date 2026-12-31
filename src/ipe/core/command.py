"""명령 디스패치 매니저 (DESIGN §10).

executor 스레드에서 돈다. 어드미션 dedup은 리스너에서 이미 끝났고, 여기서는
신선도·접근·레이트리밋·클램프 게이트만 맡는다. 조용한 드롭은 없다 — 모든
명령은 publish 아니면 commandStatus 이벤트로 끝난다.
"""

from __future__ import annotations

import time
from collections.abc import Callable
from dataclasses import dataclass, field
from typing import Any

from ipe.core.common import TokenBucket, get_path, set_path
from ipe.core.models import TopicSpec


@dataclass
class CommandOutcome:
    published: bool
    status: str
    detail: str = ""
    clamped: dict[str, Any] = field(default_factory=dict)


class CommandExpired(Exception):
    """The command passed its freshness limit before publication."""


class CommandDispatchManager:
    """publish_fn(spec, payload, before_publish) -> bool — 어댑터가 executor 스레드에서 소유하는 publish."""

    def __init__(
        self,
        publish_fn: Callable[[TopicSpec, dict[str, Any], Callable[[], None]], bool],
        validate_fn: Callable[[TopicSpec, dict[str, Any]], None] | None = None,
    ) -> None:
        self.publish_fn = publish_fn
        self.validate_fn = validate_fn
        self._buckets: dict[tuple[str, str], TokenBucket] = {}

    def dispatch(
        self,
        spec: TopicSpec,
        payload: dict[str, Any],
        cin_ct_epoch: float | None,
        ingest_monotonic: float,
        *,
        cin_expires_at: float | None = None,
        expiration_present: bool = False,
    ) -> CommandOutcome:
        if not spec.access_enabled:
            return CommandOutcome(False, "accessDenied", "access.enabled is false")

        safety = spec.command
        max_age_ms = safety.max_age_ms if safety else 5000
        lifespan_ms = spec.qos_for("command").lifespan_ms

        def before_publish() -> None:
            now = time.time()
            if expiration_present and cin_expires_at is None:
                raise CommandExpired("CIN et unparseable")
            if cin_expires_at is not None and now >= cin_expires_at:
                raise CommandExpired("CIN et reached before ROS publish")
            if lifespan_ms is not None and (
                cin_ct_epoch is None or now >= cin_ct_epoch + lifespan_ms / 1000
            ):
                raise CommandExpired("command lifespan elapsed")
            if max_age_ms > 0:
                if cin_ct_epoch is None or now >= cin_ct_epoch + max_age_ms / 1000:
                    raise CommandExpired("CIN ct missing or too old")
                if time.monotonic() >= ingest_monotonic + max_age_ms / 1000:
                    raise CommandExpired("command queue age exceeded")

        try:
            before_publish()
        except CommandExpired as exc:
            return CommandOutcome(False, "expired", str(exc))

        if spec.confirm in ("required", "on_first_use"):
            try:
                if self.validate_fn is not None:
                    self.validate_fn(spec, payload)
            except Exception as e:
                return CommandOutcome(False, "rejected", f"invalid command: {e}")
            if spec.confirm == "on_first_use":
                return CommandOutcome(
                    False,
                    "approvalRequired",
                    "first use of an ambiguous topic requires approval",
                )
            return CommandOutcome(False, "rejected", "pending confirmation")

        if safety and safety.rate_limit_hz:
            key = (spec.robot_id, spec.interface)
            bucket = self._buckets.get(key)
            if bucket is None:
                bucket = self._buckets[key] = TokenBucket(safety.rate_limit_hz, burst=1.0)
            if not bucket.allow():
                return CommandOutcome(
                    False, "rateLimited", f"rate limit {safety.rate_limit_hz}Hz exceeded"
                )

        clamped: dict[str, Any] = {}
        if safety and safety.clamp:
            for path, (lo, hi) in safety.clamp.items():
                found, v = get_path(payload, path)
                if found and isinstance(v, int | float) and not isinstance(v, bool):
                    cv = min(max(float(v), lo), hi)
                    if cv != v:
                        set_path(payload, path, cv)
                        clamped[path] = cv

        try:
            ok = self.publish_fn(spec, payload, before_publish)
        except CommandExpired as exc:
            return CommandOutcome(False, "expired", str(exc), clamped)
        except Exception as e:  # 인코딩/타입 실패도 이벤트로 드러낸다 — 조용히 삼키지 않음
            return CommandOutcome(False, "rejected", f"encode/publish failed: {e}", clamped)
        if not ok:
            return CommandOutcome(False, "error", "publisher unavailable", clamped)
        return CommandOutcome(True, "published", "", clamped)
