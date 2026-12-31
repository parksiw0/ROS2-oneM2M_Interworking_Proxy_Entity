"""tinyIoT oneM2M notification addressing with a shared MQTT POA."""

import unittest
from unittest.mock import Mock

from ipe.onem2m.client import OneM2MResponse
from ipe.onem2m.resource_ops import ResourceOps
from ipe.runtime.bindings import BindingManager, BindingRegistry
from ipe.runtime.planning import resolve
from ipe.runtime.provisioning import ProvisionResult
from ipe.runtime.settings import load_config


class MqttRoutes(unittest.TestCase):
    def test_only_configured_cse_may_qualify_subscription(self):
        cfg = load_config()
        cfg["cse"].update(protocol="mqtt", cse_id="tinyiot")
        reg = BindingRegistry(resolve(cfg))
        manager = BindingManager(reg, Mock(), Mock(), Mock(), Mock(), Mock(), Mock())
        route = {
            "kind": "service",
            "interface": "/echo",
            "robot_id": "robot",
            "input_cnt_path": "/TinyIoT/A/d1/services/echo/req",
            "sub_ri": "23-123",
        }
        manager.absorb_provision(ProvisionResult(ok=True, routes={"echo": route}))
        for ref in ("23-123", "TinyIoT/A/d1/services/echo/req/ipeSub"):
            self.assertEqual(reg.routes.resolve_sur(ref), "echo")
            self.assertEqual(reg.routes.resolve_sur("/tinyiot/" + ref), "echo")
            self.assertIsNone(reg.routes.resolve_sur("/foreign/" + ref))
        manager.absorb_provision(ProvisionResult(ok=True, routes={}))
        self.assertIsNone(reg.routes.resolve_sur("/tinyiot/23-123"))

    def test_recreated_subscription_uses_new_ri(self):
        for create_body in ({"m2m:sub": {"ri": "new"}}, None):
            client = Mock()
            client.get.side_effect = [
                OneM2MResponse(200, {"m2m:sub": {"ri": "old", "nu": ["http://old"]}}, {}),
                OneM2MResponse(200, {"m2m:sub": {"ri": "new"}}, {}),
            ]
            client.create.return_value = OneM2MResponse(201, create_body, {})
            result = ResourceOps(client).ensure_sub("/req", "ipeSub", ["mqtt://localhost/A"])
            self.assertTrue(result.ok)
            self.assertEqual(result.ri, "new")
