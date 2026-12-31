"""Graph notifications must work even with no periodic discovery timer."""

import os
import time
import unittest
from unittest.mock import patch
from uuid import uuid4

from rclpy.context import Context
from rclpy.node import Node
from std_msgs.msg import Int32

from ipe.adapter.executor import MessageInfoExecutor
from ipe.adapter.graph import GraphChanges
from ipe.runtime.queues import ProvisioningQueue


class GraphChangeTests(unittest.TestCase):
    def test_executor_observes_appearance_and_removal(self):
        context = Context()
        with patch.dict(os.environ, ROS_LOCALHOST_ONLY="1"):
            context.init(args=[], domain_id=76)
        self.addCleanup(context.shutdown)
        node = Node("graph_watcher", context=context)
        self.addCleanup(node.destroy_node)
        peer = Node("graph_peer", context=context)
        self.addCleanup(peer.destroy_node)
        executor = MessageInfoExecutor(context=context)
        self.addCleanup(executor.shutdown)
        executor.add_node(node)
        topic = "/event_" + uuid4().hex
        observations = []
        changes = GraphChanges(node, lambda: observations.append(node.count_publishers(topic)))
        node.add_waitable(changes)
        self.addCleanup(node.remove_waitable, changes)

        def until(expected):
            end = time.monotonic() + 2
            while time.monotonic() < end:
                executor.spin_once(timeout_sec=0.1)
                if observations and observations[-1] == expected:
                    return
            self.fail(f"missing graph event for {expected} publishers: {observations}")

        publisher = peer.create_publisher(Int32, topic, 1)
        until(1)
        peer.destroy_publisher(publisher)
        until(0)

    def test_graph_changes_do_not_overwrite_each_other_during_provisioning(self):
        jobs = ProvisioningQueue()
        for count in (1, 0, 1):
            jobs.put(("reconcile_discovery", count))
        self.assertEqual(jobs.qsize(), 3)
        self.assertEqual([jobs.get(0)[1] for _ in range(3)], [1, 0, 1])
        self.assertEqual(jobs.qsize(), 0)
