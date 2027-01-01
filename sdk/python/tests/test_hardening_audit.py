from __future__ import annotations

import http.server
import io
import math
import threading
import unittest

from graphdb_sdk import GraphDBAPIError, GraphDBClient
from graphdb_sdk.stream import NDJSONStream


class _AuditHandler(http.server.BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"
    requests: list[tuple[str, str, list[tuple[str, str]]]] = []
    mode = "ok"

    def log_message(self, format, *args):
        return

    def _send(self, status: int, body: bytes, headers: dict[str, str] | None = None) -> None:
        self.send_response(status)
        self.send_header("Content-Length", str(len(body)))
        for key, value in (headers or {}).items():
            self.send_header(key, value)
        self.end_headers()
        self.wfile.write(body)

    def do_GET(self):
        self.__class__.requests.append(("GET", self.path, list(self.headers.items())))
        if self.path == "/v1/capabilities":
            self._send(200, b'{"version":"3.4.0","schema_preset":"cmdb-v1"}', {"Content-Type": "application/json"})
            return
        if self.path == "/v1/query/graphql/schema":
            self._send(200, b"type Query { entities: [Entity!]! }\n", {"Content-Type": "text/plain; charset=utf-8"})
            return
        if self.mode == "multi_close":
            self._send(200, b'{"status":"ok"}', {"Content-Type": "application/json", "Connection": "keep-alive, close"})
            return
        if self.mode == "stream_empty":
            self._send(200, b'{"done":true}\n', {"Content-Type": "application/x-ndjson"})
            return
        if self.mode == "bad_retry_after":
            self.__class__.mode = "committed"
            self._send(
                429,
                b'{"code":"too_many_requests","retry_after_ms":"not-a-number"}',
                {"Content-Type": "application/json", "Retry-After": "0"},
            )
            return
        if self.mode == "zero_retry_after_fallback":
            self._send(
                429,
                b'{"code":"too_many_requests","retry_after_ms":0}',
                {"Content-Type": "application/json", "Retry-After": "3"},
            )
            return
        if self.mode == "committed":
            self._send(
                200,
                b'{"state":"committed","result":{"batch_id":"b1","applied":1,"failed":0}}',
                {"Content-Type": "application/json"},
            )
            return
        if self.mode == "failed_no_result":
            self._send(
                200,
                b'{"state":"failed","last_error":"backend disk full"}',
                {"Content-Type": "application/json"},
            )
            return
        self._send(200, b'{"status":"ok"}', {"Content-Type": "application/json"})

    def do_POST(self):
        length = int(self.headers.get("Content-Length", "0"))
        _ = self.rfile.read(length) if length else b""
        self.__class__.requests.append(("POST", self.path, list(self.headers.items())))
        if self.path == "/v1/query/stream":
            self._send(200, b'{"done":true}\n', {"Content-Type": "application/x-ndjson"})
            return
        if self.path == "/v1/ingest/batches" and self.mode == "failed_no_result":
            self._send(
                202,
                b'{"status_url":"/v1/ingest/batches/s/c/b1","state":"accepted"}',
                {"Content-Type": "application/json"},
            )
            return
        self._send(200, b'{"version":1}', {"Content-Type": "application/json"})


class TestAuditHardening(unittest.TestCase):
    def setUp(self):
        _AuditHandler.requests = []
        _AuditHandler.mode = "ok"
        self.server = http.server.ThreadingHTTPServer(("127.0.0.1", 0), _AuditHandler)
        self.thread = threading.Thread(target=self.server.serve_forever, daemon=True)
        self.thread.start()
        self.base_url = f"http://127.0.0.1:{self.server.server_port}"

    def tearDown(self):
        self.server.shutdown()
        self.server.server_close()
        self.thread.join(timeout=2)

    def test_capabilities_and_graphql_schema(self):
        with GraphDBClient(self.base_url, tenant_id="t1") as client:
            caps = client.capabilities()
            self.assertEqual(caps["schema_preset"], "cmdb-v1")
            _, _, hdrs = _AuditHandler.requests[-1]
            self.assertEqual([v for k, v in hdrs if k.lower() == "x-tenant-id"], [])
            sdl = client.graphql_schema()
            self.assertIn("type Query", sdl)

    def test_rejects_empty_and_dot_path_segments(self):
        with GraphDBClient(self.base_url, tenant_id="t1") as client:
            for bad in ("", ".", ".."):
                with self.assertRaises(ValueError):
                    client.get_entity(bad)
                with self.assertRaises(ValueError):
                    client.get_tenant(bad)
                with self.assertRaises(ValueError):
                    client.delete_tenant(bad)
                with self.assertRaises(ValueError):
                    client.purge_tenant(bad, force=True)
                with self.assertRaises(ValueError):
                    client.drop_index(bad)
                with self.assertRaises(ValueError):
                    client.get_task(bad)
                with self.assertRaises(ValueError):
                    client.run_saved_query(bad)
                with self.assertRaises(ValueError):
                    client.kill_running_query(bad)
                with self.assertRaises(ValueError):
                    client.delete_relation_schema(bad)
        self.assertEqual(_AuditHandler.requests, [])

    def test_validates_base_url_query_fragment_and_timeouts(self):
        for bad_url in (
            "http://127.0.0.1:8080?x=1",
            "http://127.0.0.1:8080?",
            "http://127.0.0.1:8080#frag",
            "http://127.0.0.1:8080#",
        ):
            with self.assertRaises(ValueError):
                GraphDBClient(bad_url)
        for bad_timeout in (0, -1.0, math.nan, math.inf, True):
            with self.assertRaises(ValueError):
                GraphDBClient(self.base_url, timeout=bad_timeout)
        with GraphDBClient(self.base_url, tenant_id="t1") as client:
            for bad_val in (math.nan, math.inf, True):
                with self.assertRaises(ValueError):
                    client.ingest({"source": "s", "collector_id": "c"}, timeout=bad_val)
                with self.assertRaises(ValueError):
                    client.wait_ingest("/v1/ingest/batches/s/c/b1", poll_interval=bad_val)
                with self.assertRaises(ValueError):
                    client.wait_ingest("/v1/ingest/batches/s/c/b1", timeout=bad_val)

    def test_case_insensitive_header_override_prevents_duplicates(self):
        with GraphDBClient(
            self.base_url,
            tenant_id="t1",
            bearer_token="tok1",
            headers={"authorization": "Bearer tok2", "accept": "application/json"},
        ) as client:
            with client.stream_query({"op": "match"}) as stream:
                list(stream)
        _, _, hdrs = _AuditHandler.requests[-1]
        auth_values = [v for k, v in hdrs if k.lower() == "authorization"]
        accept_values = [v for k, v in hdrs if k.lower() == "accept"]
        self.assertEqual(auth_values, ["Bearer tok2"])
        self.assertEqual(accept_values, ["application/x-ndjson"])

    def test_multi_token_connection_close_is_not_reused_in_pool(self):
        _AuditHandler.mode = "multi_close"
        with GraphDBClient(self.base_url) as client:
            self.assertEqual(client.health()["status"], "ok")
            with client._pool._lock:
                self.assertEqual(len(client._pool._idle), 0)

    def test_stream_url_path_omits_trailing_question_mark_on_empty_options(self):
        _AuditHandler.mode = "stream_empty"
        with GraphDBClient(self.base_url, tenant_id="t1") as client:
            with client.stream_entities(kind=None, source="") as stream:
                list(stream)
        self.assertEqual(_AuditHandler.requests[-1][1], "/v1/entities/stream")

    def test_ingest_status_path_rejects_control_chars_backslash_and_bad_percent(self):
        with GraphDBClient(self.base_url, tenant_id="t1") as client:
            for bad in (
                "/v1/ingest/batches/a/b/c\r\nX-Injected: 1",
                "/v1/ingest/batches/a/b/c HTTP/1.1",
                "/v1/ingest/batches/a/b/c\\..\\admin",
                "/v1/ingest/batches/a/b/%ZZ",
            ):
                with self.assertRaises(ValueError):
                    client.get_ingest_status(bad)

    def test_retry_after_normalization_and_wait_ingest_resilience(self):
        _AuditHandler.mode = "zero_retry_after_fallback"
        with GraphDBClient(self.base_url, tenant_id="t1") as client:
            with self.assertRaises(GraphDBAPIError) as ctx:
                client.get_ingest_status("/v1/ingest/batches/s/c/b1")
            self.assertEqual(ctx.exception.retry_after_ms, 3000)

        _AuditHandler.mode = "bad_retry_after"
        with GraphDBClient(self.base_url, tenant_id="t1") as client:
            status = client.wait_ingest("/v1/ingest/batches/s/c/b1", poll_interval=0.005, timeout=2.0)
            self.assertEqual(status["state"], "committed")

    def test_ingest_missing_result_includes_last_error(self):
        _AuditHandler.mode = "failed_no_result"
        with GraphDBClient(self.base_url, tenant_id="t1") as client:
            with self.assertRaises(RuntimeError) as ctx:
                client.ingest({"source": "s", "collector_id": "c", "batch_id": "b1"})
            self.assertIn("backend disk full", str(ctx.exception))

    def test_stream_code_only_terminal_error_raises_api_error(self):
        class _Resp:
            def __init__(self, raw: bytes):
                self._buf = io.BytesIO(raw)
                self.closed = False

            def __iter__(self):
                return iter(self._buf)

            def close(self):
                self.closed = True

        resp = _Resp(b'{"done":true,"code":"internal_error","message":"boom"}\n')
        stream = NDJSONStream(resp, require_done=True)
        with self.assertRaises(GraphDBAPIError) as ctx:
            list(stream)
        self.assertEqual(ctx.exception.code, "internal_error")
        self.assertEqual(ctx.exception.message, "boom")
        self.assertTrue(resp.closed)


if __name__ == "__main__":
    unittest.main()
