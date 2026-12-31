"""Attach the node's ROS graph guard to the rclpy executor (TR-0079 §7.2.3)."""

from __future__ import annotations

import ctypes as ct
from collections.abc import Callable
from typing import Any

from rclpy.impl.implementation_singleton import rclpy_implementation
from rclpy.waitable import NumberOfEntities, Waitable


class GraphChanges(Waitable):
    """Borrow the node-owned guard. Only the single-threaded executor waits on it."""

    def __init__(self, node: Any, refresh: Callable[[], None]):
        # Humble exposes native handle addresses but no Python graph event.
        # Resolve the two public rcl functions from the same module as rclpy.
        # No copying of rcl structs or independent ownership of the guard.
        lib = ct.CDLL(rclpy_implementation.__file__)
        get_guard = lib.rcl_node_get_graph_guard_condition
        get_guard.argtypes = [ct.c_void_p]
        get_guard.restype = ct.c_void_p
        self._add = lib.rcl_wait_set_add_guard_condition
        self._add.argtypes = [ct.c_void_p, ct.c_void_p, ct.POINTER(ct.c_size_t)]
        self._add.restype = ct.c_int
        self._handle = node.handle
        with self._handle:
            self._guard = get_guard(self._handle.pointer)
        if not self._guard:
            raise RuntimeError("ROS node has no graph guard condition")
        self._index = ct.c_size_t()
        self._refresh = refresh
        super().__init__(node.default_callback_group)

    def __enter__(self):
        self._handle.__enter__()
        return self

    def __exit__(self, *args):
        self._handle.__exit__(*args)

    def get_num_entities(self):
        return NumberOfEntities(num_gcs=1)

    def add_to_wait_set(self, wait_set):
        rc = self._add(wait_set.pointer, self._guard, ct.byref(self._index))
        if rc:
            raise RuntimeError(f"rcl_wait_set_add_guard_condition failed ({rc})")

    def is_ready(self, wait_set):
        return wait_set.is_ready("guard_condition", self._index.value)

    def take_data(self):
        # rcl_wait consumes the signal. Query the current graph in execute().
        return None

    async def execute(self, taken_data):
        self._refresh()
