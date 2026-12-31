import json
import unittest
from unittest.mock import Mock, patch

from ipe.adapter.ros2 import GenericROS2Adapter
from ipe.runtime.naming import resource_path
from ipe.runtime.planning import ResolveError, resolve
from ipe.runtime.provisioning import Provisioner
from ipe.runtime.settings import ConfigError, load_config, validate_config


def plan():
    return resolve(
        load_config(),
        {
            "topics": [("/robot1/sensor/scan", ["std_msgs/msg/Int32"])],
            "topic_directions": {"/robot1/sensor/scan": "both"},
            "topic_info": {
                "/robot1/sensor/scan": {
                    "publishers": [{"rlb": "RELIABLE", "drb": "TRANSIENT_LOCAL", "depth": 8}],
                    "subscriberCount": 2,
                }
            },
            "services": [("/robot1/add", ["example_interfaces/srv/AddTwoInts"])],
            "actions": [("/robot1/fib", ["example_interfaces/action/Fibonacci"])],
        },
    )


def provision(rc):
    ops = Mock()
    ops.ensure_cnt.side_effect = lambda parent, name, **kw: parent + "/" + name
    prov = Provisioner(rc, ops, Mock(), "http://localhost")
    result = prov.provision_all()
    assert result.ok, result.errors
    return prov, result


class MappingTests(unittest.TestCase):
    def test_incompatible_overrides(self):
        for key, override in [
            ("topic_observe", {"selected_fields": ["data"]}),
            ("topic_observe", {"filter": {"type": "window"}}),
            ("topic_observe", {"representation": "sampled", "sample": {"rate_hz": 1.0}}),
            ("topic_observe", {"filter": {"type": "delta", "min_change": 1.0}}),
            (
                "topic_observe",
                {"filter": {"type": "anomaly", "fields": ["data"], "anomaly_mode": "suppress"}},
            ),
            ("service", {"request_template": {}}),
            ("action", {"feedback": "sampled"}),
        ]:
            with self.subTest(key=key, override=override):
                cfg = load_config()
                cfg["defaults"][key].update(override)
                with self.assertRaises(ConfigError):
                    validate_config(cfg)

    def test_type_names_are_qualified_by_kind(self):
        cfg = load_config()
        cfg["bridge"]["topics"] = [{"name": "/imu", "type": "sensor_msgs/Imu"}]
        cfg["d2"]["services"] = [
            {"name": "/test", "type": "std_srvs/SetBool", "responder": "Ctest"}
        ]
        checked = validate_config(cfg)
        self.assertEqual(checked["bridge"]["topics"][0]["type"], "sensor_msgs/msg/Imu")
        self.assertEqual(checked["d2"]["services"][0]["type"], "std_srvs/srv/SetBool")
        cfg["d2"]["services"][0]["type"] = "std_msgs/msg/String"
        with self.assertRaises(ConfigError):
            validate_config(cfg)

    def test_discovery_uses_remote_server_types_even_when_old_clients_remain(self):
        node = Mock()
        node.get_name.return_value = "ipe"
        node.get_namespace.return_value = "/"
        node.get_node_names_and_namespaces.return_value = [("ipe", "/"), ("remote", "/r")]
        node.get_topic_names_and_types.return_value = []
        node.get_publisher_names_and_types_by_node.return_value = []
        node.get_service_names_and_types.return_value = [("/s", ["pkg/srv/Old", "pkg/srv/New"])]
        hidden = ("/a/_action/cancel_goal", ["action_msgs/srv/CancelGoal"])
        node.get_service_names_and_types_by_node.return_value = [("/s", ["pkg/srv/New"]), hidden]
        adapter = GenericROS2Adapter(node, Mock(), Mock())
        with patch("rclpy.action.get_action_server_names_and_types_by_node") as action_servers:
            action_servers.return_value = [("/a", ["pkg/action/New"])]
            graph = adapter.snapshot()
        self.assertEqual(graph["services"], [hidden, ("/s", ["pkg/srv/New"])])
        self.assertEqual([s.interface for s in resolve(load_config(), graph).services], ["/s"])
        self.assertEqual(graph["actions"], [("/a", ["pkg/action/New"])])
        node.get_service_names_and_types_by_node.assert_called_once_with("remote", "/r")
        action_servers.assert_called_once_with(node, "remote", "/r")

    def test_read_only_listener_join_does_not_retire_source(self):
        cfg = load_config()
        cfg["defaults"]["topic_command"]["access"]["enabled"] = False
        graph = {"topics": [("/t", ["std_msgs/msg/String"])]}
        for role in ("observe", "both"):
            graph["topic_directions"] = {"/t": role}
            self.assertEqual(resolve(cfg, graph).topics[0].direction, "observe")

    def test_restart_preserves_latest_metadata_for_missing_and_changed_types(self):
        rc = plan()
        prov, _ = provision(rc)
        meta = dict(c.args for c in prov.ops.create_cin.call_args_list)
        prior = prov.state.set_kv.call_args.args[1]
        prov.state.get_kv.return_value = prior
        prov.ops.retrieve.side_effect = lambda path: Mock(
            ok=True,
            status=200,
            body={"m2m:cin": {"con": json.dumps(meta[path.removesuffix("/la")])}},
        )
        prov.ops.create_cin.reset_mock()
        rc.graph = {
            "topics": [],
            "services": [],
            "actions": [("/robot1/fib", ["other/action/Type"])],
        }
        rc.services = []
        new = Provisioner(rc, prov.ops, prov.state, "http://localhost")
        self.assertTrue(new.provision_all().ok)
        new.ops.delete_resource.assert_called_once_with(
            new._ae_root() + "/d1/services/robot1/add/req/ipeSub"
        )
        writes = dict(c.args for c in new.ops.create_cin.call_args_list)
        for path, fields in meta.items():
            if "/d1/" in path:
                self.assertEqual(writes[path], {**fields, "entityStatus": "UNAVAILABLE"})

    def test_segments(self):
        self.assertEqual(
            resource_path("/1/a.b/_action/a-b/한"), "1/a.b/0-_action/a-2Db/0--ED-95-9C"
        )
        self.assertEqual(resource_path("/" + "a" * 100), "a" * 100)
        with self.assertRaises(ResolveError):
            resolve(
                load_config(),
                {"topics": [(name, ["std_msgs/msg/String"]) for name in ("/t", "/t/data/child")]},
            )

    def test_tree_subscriptions_and_meta(self):
        rc = plan()
        prov, result = provision(rc)
        ops = prov.ops
        ae = prov._ae_root()
        topic = ae + "/d1/topics/robot1/sensor/scan"
        action = ae + "/d1/actions/robot1/fib"
        subpaths = {c.args[0] for c in ops.ensure_sub.call_args_list}
        self.assertEqual(
            subpaths,
            {
                ae + "/config/decisions",
                ae + "/d2/topics/robot1/sensor/scan/data",
                ae + "/d1/services/robot1/add/req",
                action + "/greq",
                action + "/creq",
            },
        )
        self.assertTrue(all(c.kwargs["net"] == [3] for c in ops.ensure_sub.call_args_list))
        self.assertIn(topic + "/data", result.path_map.values())
        ops.ensure_cnt.assert_any_call(topic, "data", mni=5)
        meta = dict(c.args for c in ops.create_cin.call_args_list)
        self.assertEqual(meta[topic + "/meta"]["qos"]["depth"], 8)
        self.assertEqual(meta[topic + "/meta"]["subscriberCount"], 2)
        self.assertEqual(
            meta[ae + "/d1/services/robot1/add/meta"]["requestType"],
            "example_interfaces/srv/AddTwoInts_Request",
        )
        self.assertEqual(
            {c.args[1] for c in ops.ensure_cnt.call_args_list if c.args[0] == action},
            {"meta", "greq", "gres", "stat", "fbck", "creq", "cres", "rslt"},
        )
        before = meta[action + "/meta"]
        self.assertEqual(before["resultType"], "example_interfaces/action/Fibonacci_Result")
        prov.remove_interface("action", rc.actions[0])
        ops.create_cin.assert_called_with(
            action + "/meta", {**before, "entityStatus": "UNAVAILABLE"}
        )
        prov.provision_all()
        self.assertEqual(before["entityStatus"], "AVAILABLE")
        self.assertEqual(ops.create_cin.call_args.args[1], before)

    def test_departure_removes_only_owned_subscriptions_and_retries_partial_failure(self):
        rc = plan()
        prov, _ = provision(rc)
        base = prov._ae_root()
        action = base + "/d1/actions/robot1/fib"
        prov.ops.delete_resource.side_effect = [
            Mock(ok=True),
            Mock(ok=False, status=500),
            Mock(ok=False, status=404),
            Mock(ok=True),
            Mock(ok=True),
        ]
        with self.assertRaises(RuntimeError):
            prov.remove_interface("action", rc.actions[0])
        prov.remove_interface("action", rc.actions[0])
        prov.remove_interface("topic", rc.topics[0])
        self.assertEqual(
            [c.args[0] for c in prov.ops.delete_resource.call_args_list],
            [action + "/greq/ipeSub", action + "/creq/ipeSub"] * 2
            + [base + "/d2/topics/robot1/sensor/scan/data/ipeSub"],
        )
        prov.ops.ensure_sub.reset_mock()
        self.assertTrue(prov.provision_all().ok)
        self.assertIn(action + "/greq", [c.args[0] for c in prov.ops.ensure_sub.call_args_list])

    def test_availability_scans_each_graph_branch_once_per_refresh(self):
        class Counted(list):
            scans = 0

            def __iter__(self):
                self.scans += 1
                return super().__iter__()

        topics = Counted([(f"/t{i}", ["std_msgs/msg/String"]) for i in range(100)])
        graph = {"topics": topics}
        rc = resolve(load_config(), graph)
        prov, _ = provision(rc)
        topics.scans = 0
        topics[0] = ("/t0", ["std_msgs/msg/Int32"])
        topics.append(("/t1", ["std_msgs/msg/Int32"]))
        prov.ops.create_cin.reset_mock()
        prov.refresh_metadata(graph)
        self.assertEqual(topics.scans, 1)
        prov.ops.create_cin.assert_called_once()
        self.assertTrue(prov.ops.create_cin.call_args.args[0].endswith("/t0/meta"))
        self.assertEqual(prov.ops.create_cin.call_args.args[1]["entityStatus"], "UNAVAILABLE")

    def test_rejoin_without_replacing_metadata(self):
        rc = plan()
        graph = rc.graph
        prov, _ = provision(rc)
        before = dict(c.args for c in prov.ops.create_cin.call_args_list)
        prov.ops.create_cin.reset_mock()
        prov.refresh_metadata({"topics": [], "services": [], "actions": []})
        changed = dict(c.args for c in prov.ops.create_cin.call_args_list)
        self.assertEqual(len(changed), 4)
        for path, fields in changed.items():
            if "/d2/" in path:
                self.assertEqual(fields, {**before[path], "subscriberCount": 0})
                continue
            self.assertEqual(fields, {**before[path], "entityStatus": "UNAVAILABLE"})
        prov.ops.create_cin.reset_mock()
        prov.refresh_metadata(graph)
        self.assertEqual({c.args[0] for c in prov.ops.create_cin.call_args_list}, set(changed))
        for call in prov.ops.create_cin.call_args_list:
            self.assertEqual(call.args[1], before[call.args[0]])
