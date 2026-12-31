import time
import unittest

from geometry_msgs.msg import PoseArray, Twist
from std_msgs.msg import Empty, UInt8MultiArray
from unique_identifier_msgs.msg import UUID

from ipe.adapter.messages import TranscodeError, from_canonical, make_input_example
from ipe.core.models import TopicSpec
from ipe.core.pipeline import Pipeline
from ipe.qos.models import QoSSpec


class MessageTests(unittest.TestCase):
    def test_complete_commands(self):
        command = make_input_example(Twist)
        self.assertEqual(from_canonical(command, Twist), command)
        del command["angular"]["z"]
        with self.assertRaisesRegex(TranscodeError, "angular.z"):
            from_canonical(command, Twist)
        poses = make_input_example(PoseArray)
        poses["poses"] = [{}]
        with self.assertRaisesRegex(TranscodeError, r"poses\[0\].position"):
            from_canonical(poses, PoseArray)
        self.assertEqual(from_canonical({}, Empty), {})

    def test_fixed_bytes_are_json_arrays(self):
        value = make_input_example(UUID)
        self.assertEqual(value, {"uuid": [0] * 16})
        self.assertEqual(from_canonical(value, UUID), value)
        with self.assertRaises(TranscodeError):
            from_canonical({"uuid": "AAAAAAAAAAAAAAAAAAAAAA=="}, UUID)

    def test_byte_arrays(self):
        value = make_input_example(UInt8MultiArray)
        for data in ([1, 2], "AQI="):
            value["data"] = data
            self.assertEqual(list(from_canonical(value, UInt8MultiArray)["data"]), [1, 2])

    def test_latest_configuration_does_not_coalesce_cins(self):
        from ipe.runtime.queues import OutboundQueue

        spec = TopicSpec(
            "r", "/t", "std_msgs/msg/Int32", "observe", "latest", QoSSpec(reliability="BEST_EFFORT")
        )
        pipe = Pipeline([spec], {("r", "/t", "latest"): "/t/data"})
        queue = OutboundQueue(maxsize=4)
        for i in range(3):
            (op,) = pipe.process(
                dict(
                    robot_id="r",
                    interface_name="/t",
                    ingest_ts=time.time(),
                    payload={"data": i},
                    seq=i,
                )
            )
            self.assertTrue(queue.put(op, op.queue_class))
        self.assertEqual(
            [queue.get_nowait().content for _ in range(3)], [{"data": i} for i in range(3)]
        )

    def test_data_is_ros_object_even_for_large_messages(self):
        spec = TopicSpec(
            "r", "/t", "std_msgs/msg/String", "observe", "historical", QoSSpec(lifespan_ms=5000)
        )
        pipe = Pipeline([spec], {("r", "/t", "history"): "/t/data"}, large_payload_bytes=1)
        payload = {"data": "hello"}
        (op,) = pipe.process(
            dict(robot_id="r", interface_name="/t", ingest_ts=time.time(), payload=payload, seq=1)
        )
        self.assertEqual(op.content, payload)
        self.assertTrue(op.et)
        self.assertTrue(op.rn)
