import unittest
from unittest.mock import Mock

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
