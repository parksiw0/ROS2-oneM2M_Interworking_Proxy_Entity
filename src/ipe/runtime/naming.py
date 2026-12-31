"""robot 식별, 인터페이스->oneM2M 네이밍, 패턴 매칭.

인터페이스의 소속 robot 판정(최장 namespace prefix), 충돌 없는 oneM2M 경로
생성, `{capture}`/`*`/`**` 패턴의 인터페이스 선택과 캡처 세그먼트의 경로 환류 —
브리지를 멀티 robot 안전·설정 주도로 만드는 토대.
"""

from __future__ import annotations

import re
from collections.abc import Iterable
from dataclasses import dataclass
from functools import lru_cache


@dataclass(frozen=True)
class RobotSpec:
    id: str
    namespace: str = ""
    ae_per_robot: bool = False
    ae_name: str | None = None  # 명시적 AE 이름 오버라이드 (기본 C<id>)


def sanitize_segment(seg: str) -> str:
    """TR-0079 §9.2.1. Escape UTF-8 bytes, including literal hyphens."""
    if not seg:
        raise ValueError("empty resource name")
    encoded = "".join(
        chr(b) if chr(b).isascii() and (chr(b).isalnum() or b in b"._") else f"-{b:02X}"
        for b in seg.encode("utf-8")
    )
    return encoded if encoded[0].isalnum() else "0-" + encoded


def resource_path(interface: str) -> str:
    return "/".join(sanitize_segment(part) for part in interface.removeprefix("/").split("/"))


# ---------------------------------------------------------------------------
# 패턴 매칭: 이름 있는 캡처를 지원하는 glob
#   '**' -> '/' 포함 임의 문자      '*' -> '/' 제외 임의 문자
#   '{robot}' -> 세그먼트 하나의 이름 있는 캡처 ('/' 불포함)
# ---------------------------------------------------------------------------


@lru_cache(maxsize=1024)
def compile_pattern(pattern: str) -> re.Pattern[str]:
    """glob+캡처 패턴 컴파일. 캡처 이름을 선제 검증(식별자 문법, 중복 금지)해서
    잘못된 이름이 re.compile의 불투명한 re.error 대신 여기서 ValueError를
    내게 한다(B5)."""
    out: list[str] = ["^"]
    names: set[str] = set()
    i = 0
    n = len(pattern)
    while i < n:
        c = pattern[i]
        if c == "{":
            j = pattern.find("}", i)
            if j == -1:
                raise ValueError(f"pattern '{pattern}': unterminated '{{' capture")
            name = pattern[i + 1 : j]
            if not name.isidentifier():
                raise ValueError(
                    f"pattern '{pattern}': capture name '{name}' is not a valid identifier"
                )
            if name in names:
                raise ValueError(f"pattern '{pattern}': duplicate capture name '{name}'")
            names.add(name)
            out.append(f"(?P<{name}>[^/]+)")
            i = j + 1
        elif c == "*":
            if i + 1 < n and pattern[i + 1] == "*":
                out.append(".*")
                i += 2
            else:
                out.append("[^/]*")
                i += 1
        else:
            out.append(re.escape(c))
            i += 1
    out.append("$")
    return re.compile("".join(out))


def match_pattern(pattern: str, interface: str) -> dict[str, str] | None:
    m = compile_pattern(pattern).match(interface)
    if m is None:
        return None
    return m.groupdict()


def pattern_specificity(pattern: str) -> int:
    """클수록 구체적. 결정론적 우선순위 동률 깨기에 쓴다.

    정규식이 아니라 토큰 순회라서 '*' 뒤의 리터럴도 센다 — '/a/*/b'가
    '/a/*'를 이겨야 한다(B4).
    """
    literal = 0
    penalty = 0
    i = 0
    n = len(pattern)
    while i < n:
        c = pattern[i]
        if c == "{":
            j = pattern.find("}", i)
            if j == -1:  # 형식 오류; compile_pattern이 크게 알린다
                literal += 1
                i += 1
                continue
            penalty += 1
            i = j + 1
        elif c == "*":
            if i + 1 < n and pattern[i + 1] == "*":
                penalty += 2
                i += 2
            else:
                penalty += 1
                i += 1
        else:
            literal += 1
            i += 1
    return literal - penalty


def resolve_robot(interface: str, robots: Iterable[RobotSpec]) -> RobotSpec:
    """가장 긴 비어 있지 않은 namespace prefix가 이긴다; 없으면 첫/기본 robot."""
    best: RobotSpec | None = None
    best_len = -1
    fallback: RobotSpec | None = None
    for r in robots:
        if fallback is None:
            fallback = r
        ns = r.namespace.rstrip("/")
        if ns == "":
            if best is None:
                fallback = r
            continue
        if (interface == ns or interface.startswith(ns + "/")) and len(ns) > best_len:
            best, best_len = r, len(ns)
    if best is not None:
        return best
    # 명시적으로 빈 namespace인 robot을 catch-all로 우선
    for r in robots:
        if r.namespace.rstrip("/") == "":
            return r
    return fallback if fallback is not None else RobotSpec(id="default")
