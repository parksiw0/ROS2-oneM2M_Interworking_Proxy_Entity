"""Apply endpoint QoS to data resources; QoS events use status/qosStatus CINs."""

from __future__ import annotations

import threading
from typing import TYPE_CHECKING, Any

from ipe.core.pipeline import Op
from ipe.core.vocab import CLASS_TERMINAL
from ipe.qos.history import container_attrs

if TYPE_CHECKING:
    from ipe.runtime.bindings import BindingRegistry
    from ipe.runtime.outbound import OutboundProcessor


class StatusPublisher:
    def __init__(self, registry: BindingRegistry, outbound: OutboundProcessor) -> None:
        self.registry = registry
        self.outbound = outbound
        self.adapter: Any = None
        self._resource_cache: dict[str, dict[str, Any]] = {}
        self._republish = threading.Event()

    def attach_adapter(self, adapter: Any) -> None:
        self.adapter = adapter

    def request_republish(self) -> None:
        self._republish.set()

    def invalidate_qos(self, key: tuple[str, str, str]) -> None:
        self._resource_cache.clear()

    def tick(self) -> None:
        self.adapter.tick()
        for key in self.adapter.pop_qos_dirty():
            self.adapter.refresh_qos(key)
            self.apply_qos_mapping(only_key=key)
        if self._republish.is_set():
            self._republish.clear()
            self._resource_cache.clear()
            self.apply_qos_mapping()

    def apply_qos_mapping(self, only_key: tuple[str, str] | None = None) -> None:
        """Queue HISTORY updates directly on data CNTs, without management resources.

        ResourceOps verifies CSE readback. Failed updates remain in the terminal
        delivery path; this cache only suppresses identical queued work.
        """
        limit = self.registry.rc.policy.get("history_keep_all_limit", 1000)
        for state in self.adapter.qos_states():
            robot, iface = state["robot_id"], state["interface"]
            if only_key is not None and (robot, iface) != only_key:
                continue
            applied = state["applied"]
            if applied is None:
                continue
            views = ("history", "latest") if state["direction"] == "observe" else ("command",)
            for view in views:
                path = self.registry.path_map.get((robot, iface, view))
                if path is None:
                    continue
                attrs = container_attrs(applied, limit)
                if self._resource_cache.get(path) == attrs:
                    continue
                self.outbound.put_terminal(
                    Op("update_cnt", path, attrs, robot, iface, "historyQos", CLASS_TERMINAL)
                )
                self._resource_cache[path] = attrs
