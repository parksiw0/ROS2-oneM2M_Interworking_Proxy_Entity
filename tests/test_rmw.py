"""RMW auto selection must work with D2 endpoints in the same IPE."""

import os
import unittest
from unittest.mock import patch

from ipe.adapter.rmw import CYCLONE_DDS_RMW, NoRemoteEndpoints, RMWSelection, RMWSelectionError
from ipe.runtime.cli import _configure_ros_environment
from ipe.runtime.planning import resolve
from ipe.runtime.settings import ConfigError, load_config


class RMWTests(unittest.TestCase):
    def setUp(self):
        config = load_config()
        config["discovery"].update(ros_peer="", rmw_implementation="")
        config["d2"]["services"] = [
            {"name": "/test", "type": "std_srvs/srv/SetBool", "responder": "Ctest"}
        ]
        self.rc = resolve(config)
        environment = patch.dict(os.environ, RMW_IMPLEMENTATION="rmw_fastrtps_cpp")
        environment.start()
        self.addCleanup(environment.stop)

    @patch("ipe.runtime.cli.select_rmw")
    def test_static_server_does_not_hide_cyclone_peer(self, select):
        select.return_value = RMWSelection(CYCLONE_DDS_RMW, "01.10", "Cyclone DDS", 1)
        _configure_ros_environment(self.rc)
        self.assertEqual(os.environ["RMW_IMPLEMENTATION"], CYCLONE_DDS_RMW)

    @patch("ipe.runtime.cli.select_rmw")
    def test_only_empty_graph_allows_static_fallback(self, select):
        select.side_effect = NoRemoteEndpoints()
        _configure_ros_environment(self.rc)
        self.assertNotIn("RMW_IMPLEMENTATION", os.environ)
        select.side_effect = RMWSelectionError("Mixed DDS vendors")
        with self.assertRaises(ConfigError):
            _configure_ros_environment(self.rc)

    @patch("ipe.runtime.cli.select_rmw")
    def test_explicit_rmw_skips_probes(self, select):
        self.rc.discovery.update(rmw_implementation=CYCLONE_DDS_RMW, ros_peer="192.0.2.1")
        _configure_ros_environment(self.rc)
        select.assert_not_called()
        self.assertIn('address="192.0.2.1"', os.environ["CYCLONEDDS_URI"])
