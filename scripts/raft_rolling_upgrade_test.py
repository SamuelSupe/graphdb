import http.server
import json
import os
from pathlib import Path
from tempfile import TemporaryDirectory
import threading
import unittest
from unittest.mock import patch
import urllib.error

import raft_rolling_upgrade


class _RedirectHandler(http.server.BaseHTTPRequestHandler):
    def log_message(self, format, *args):
        return

    def do_GET(self):
        self.send_response(302)
        self.send_header("Location", "http://127.0.0.1:1/steal")
        self.send_header("Content-Length", "0")
        self.end_headers()


class RaftRollingUpgradeTest(unittest.TestCase):
    def test_invalid_protocol_version_raises_value_error_not_name_error(self):
        inventory = {"groups": [{"cluster_id": "g1", "protocol_version": 99, "nodes": []}]}
        with self.assertRaises(ValueError):
            raft_rolling_upgrade.upgrade(inventory, False, None, None, 10, lambda *a, **kw: None)

        inventory_bool = {"groups": [{"cluster_id": "g1", "protocol_version": True, "nodes": []}]}
        with self.assertRaises(ValueError):
            raft_rolling_upgrade.upgrade(inventory_bool, False, None, None, 10, lambda *a, **kw: None)

    def test_validate_endpoint_url_rejects_unsafe_urls(self):
        for bad in (
            "file:///etc/passwd",
            "ftp://127.0.0.1:8081",
            "http://127.0.0.1:8081?x=1",
            "http://127.0.0.1:8081#frag",
            "http://:8081",
            "http://127.0.0.1:notaport",
            123,
        ):
            with self.assertRaises(ValueError):
                raft_rolling_upgrade.validate_endpoint_url(bad)
        self.assertEqual(
            raft_rolling_upgrade.validate_endpoint_url("http://127.0.0.1:8081/"),
            "http://127.0.0.1:8081",
        )

    def test_request_blocks_redirects(self):
        server = http.server.ThreadingHTTPServer(("127.0.0.1", 0), _RedirectHandler)
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        self.addCleanup(server.server_close)
        self.addCleanup(thread.join, 2)
        self.addCleanup(server.shutdown)

        url = f"http://127.0.0.1:{server.server_port}"
        with patch.dict(os.environ, {"GRAPHDB_RAFT_TOKEN": "secret-raft-token"}):
            with self.assertRaises(urllib.error.HTTPError) as ctx:
                raft_rolling_upgrade.request({"cluster_id": "c1"}, {"id": 1, "url": url}, "/raft/status")
        self.assertEqual(ctx.exception.code, 302)

    def test_main_rejects_duplicate_router_ids_and_invalid_protocol(self):
        with TemporaryDirectory() as tmp:
            inv_path = Path(tmp) / "inv.json"
            base_nodes = [
                {"id": i, "url": f"http://127.0.0.1:808{i}", "restart": ["true"]}
                for i in (1, 2, 3)
            ]
            # Duplicate router IDs
            inv_path.write_text(json.dumps({
                "groups": [{"cluster_id": "c1", "nodes": base_nodes}],
                "routers": [
                    {"id": "r1", "url": "http://127.0.0.1:9081", "restart": ["true"]},
                    {"id": "r1", "url": "http://127.0.0.1:9082", "restart": ["true"]},
                ],
            }))
            with patch("sys.argv", ["raft_rolling_upgrade.py", "--inventory", str(inv_path)]):
                with self.assertRaises(SystemExit) as ctx:
                    raft_rolling_upgrade.main()
            self.assertEqual(ctx.exception.code, 2)

            # Out-of-range protocol_version
            inv_path.write_text(json.dumps({
                "groups": [{"cluster_id": "c1", "protocol_version": 16, "nodes": base_nodes}],
            }))
            with patch("sys.argv", ["raft_rolling_upgrade.py", "--inventory", str(inv_path)]):
                with self.assertRaises(SystemExit) as ctx:
                    raft_rolling_upgrade.main()
            self.assertEqual(ctx.exception.code, 2)

            # Protocol versions 1..15 are valid
            for proto in (1, 4, 9, 15):
                self.assertEqual(raft_rolling_upgrade.validate_protocol_version(proto), proto)

    def test_build_matches_handles_missing_or_malformed_build(self):
        self.assertFalse(raft_rolling_upgrade._build_matches({}, "2.8.2", "abc"))
        self.assertFalse(raft_rolling_upgrade._build_matches({"build": None}, "2.8.2", "abc"))
        self.assertTrue(raft_rolling_upgrade._build_matches({"build": {"version": "2.8.2", "commit": "abc"}}, "2.8.2", "abc"))


if __name__ == "__main__":
    unittest.main()
