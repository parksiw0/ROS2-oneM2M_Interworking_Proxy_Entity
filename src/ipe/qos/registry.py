"""The six ROS 2/rclpy policies implemented by this IPE.

DDS policies outside the agreed mapping document are intentionally absent.
"""

from ipe.qos import deadline, durability, history, lifespan, liveliness, reliability

ACTIVE_POLICIES = (durability, reliability, history, deadline, lifespan, liveliness)
QOS_POLICY_NAMES = tuple(policy.NAME for policy in ACTIVE_POLICIES)
