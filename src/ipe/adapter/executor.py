"""Retain DDS MessageInfo on Humble versions that discard it before callbacks.

Only IPE observation subscriptions opt in. Services, events and other
subscriptions keep rclpy's normal executor path. Covered by the live DDS probe.
"""

from __future__ import annotations

from types import SimpleNamespace

from rclpy.executors import SingleThreadedExecutor, await_or_execute


class MessageInfoExecutor(SingleThreadedExecutor):
    def _take_subscription(self, sub):
        if not getattr(sub.callback, "_ipe_message_info", False):
            return super()._take_subscription(sub)
        with sub.handle:
            return sub.handle.take_message(sub.msg_type, sub.raw)

    async def _execute_subscription(self, sub, taken):
        if not getattr(sub.callback, "_ipe_message_info", False):
            await super()._execute_subscription(sub, taken)
        elif taken is not None:
            msg, info = taken
            if isinstance(info, dict):
                info = SimpleNamespace(**info)
            await await_or_execute(sub.callback, msg, info)
