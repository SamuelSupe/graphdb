#!/usr/bin/env python3
"""Run a writer/standby/reader recovery test against a disposable S3 bucket.

Set GRAPHDB_S3_ENDPOINT, GRAPHDB_S3_BUCKET and the usual S3 credentials.
Run python3 scripts/v3_s3_e2e.py /path/to/graphdb inside Linux. Each run
leaves its objects under a fresh prefix for inspection.
"""

import argparse
import json
import os
import signal
import socket
import subprocess
import tempfile
import time
import uuid
from contextlib import contextmanager
from urllib.error import HTTPError, URLError
from urllib.request import Request, urlopen


def request(base, path, body=None, expected=200, pending=None, **headers):
    req = Request(base + "/v1/" + path,
                  data=json.dumps(body).encode() if body is not None else None,
                  headers={"X-Tenant-ID": "failover", "Content-Type": "application/json", **headers})
    try:
        response = urlopen(req, timeout=10)
    except HTTPError as exc:
        response = exc
    with response:
        data = response.read()
        if response.status == pending:
            return None
        if response.status != expected:
            raise RuntimeError(f"{req.get_method()} {path}: expected {expected}, got {response.status} {data!r}")
        return json.loads(data)


@contextmanager
def server(binary, prefix, name, mode, flush="100ms"):
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        address = f"127.0.0.1:{sock.getsockname()[1]}"
    base = "http://" + address
    env = {k: v for k, v in os.environ.items() if not k.startswith("GRAPHDB_") or k.startswith("GRAPHDB_S3_")}
    env.update(GRAPHDB_ADDR=address, GRAPHDB_MODE=mode, GRAPHDB_INSTANCE_ID=name,
               GRAPHDB_STORAGE="s3", GRAPHDB_PREFIX=prefix, GRAPHDB_COORD_MODE="s3cas",
               GRAPHDB_WRITER_LEASE_TTL="3s", GRAPHDB_MAINTENANCE_INTERVAL="1s",
               GRAPHDB_INGEST_MODE="wal", GRAPHDB_INGEST_FLUSH_INTERVAL=flush)
    with tempfile.TemporaryFile() as log:
        proc = subprocess.Popen([binary, "serve"], env=env, stdout=log, stderr=subprocess.STDOUT)
        try:
            deadline = time.monotonic() + 20
            while proc.poll() is None and time.monotonic() < deadline:
                try:
                    if request(base, "readiness", pending=503):
                        break
                except URLError:
                    pass
                time.sleep(0.1)
            else:
                raise RuntimeError(f"{name} did not become ready")
            yield base, proc
            if proc.poll() is not None and name != "active":
                raise RuntimeError(f"{name} exited unexpectedly with {proc.returncode}")
        except Exception:
            log.seek(0)
            print(log.read().decode(errors="replace")[-3000:])
            raise
        finally:
            if proc.poll() is None:
                proc.terminate()
                try:
                    proc.wait(timeout=15)
                except subprocess.TimeoutExpired:
                    proc.kill()
                    proc.wait()
                    raise
                if proc.returncode:
                    raise RuntimeError(f"{name} exited with {proc.returncode}")


def check(actual, expected):
    if actual != expected:
        raise RuntimeError(f"expected {expected!r}, got {actual!r}")


def run(binary, prefix):
    seed = {"mutations": {"upsert_entities": [{"id": "host:seed", "kind": "host"}]}}
    batch = {"source": "agent", "collector_id": "test", "batch_id": "one",
             "items": [{"entity": {"id": "host:wal", "kind": "host"}}]}
    lease_path = "control/writer-lease"
    with server(binary, prefix, "standby", "writer") as (backup, _):
        with server(binary, prefix, "active", "writer", "1h") as (active, proc), \
             server(binary, prefix, "reader", "reader") as (reader, _):
            request(active, "tenants", {"tenant_id": "failover"})
            check(request(active, "commits", seed)["version"], 1)
            check(request(reader, "entities/host:seed?min_version=1")["entity"]["id"], "host:seed")
            request(reader, "commits", seed, 405)
            check(request(backup, "commits", seed, 409)["code"], "lease_held")
            lease = request(active, lease_path)
            check(lease["owner_id"], "active")
            print("PASS writer visibility, reader write rejection and live lease exclusion")

            accepted = request(active, "ingest/batches", batch, 202)
            check(accepted["durability"], "durable")
            check(accepted["state"], "accepted")
            status_path = "ingest/batches/agent/test/one"
            check(accepted["status_url"], "/v1/" + status_path)
            check(request(active, status_path)["state"], "accepted")
            proc.kill()
            check(proc.wait(timeout=10), -signal.SIGKILL)
            deadline = time.monotonic() + 30
            while True:
                state = request(backup, status_path, pending=404)
                if state and state["state"] == "committed":
                    break
                if time.monotonic() >= deadline:
                    raise RuntimeError(f"standby failed to replay accepted WAL batch: {state}")
                time.sleep(0.2)
            check(state["result"]["version"], 2)
            new_lease = request(backup, lease_path)
            check(new_lease["owner_id"], "standby")
            if new_lease["fence_epoch"] <= lease["fence_epoch"]:
                raise RuntimeError("writer fence epoch did not advance after failover")
            check(request(reader, "entities/host:wal?min_version=2")["entity"]["id"], "host:wal")
            replay = request(backup, "ingest/batches", batch, Prefer="wait=committed")
            check(replay["skipped"], True)
            print("PASS SIGKILL after durable HTTP 202, orphan WAL takeover and idempotent retry")

    with server(binary, prefix, "cold", "all") as (cold, _):
        for entity in ("host:seed", "host:wal"):
            item = request(cold, f"entities/{entity}?min_version=2")
            check(item["version"], 2)
            check(item["entity"]["id"], entity)
        check(request(cold, status_path)["state"], "committed")
        check(request(cold, "commits", {"mutations": {"upsert_entities": [
            {"id": "host:restart", "kind": "host"}]}})["version"], 3)
        print("PASS cold restart, restored receipt, exact graph version and subsequent commit")


def check_upgrade(previous, binary, prefix):
    seed = {"idempotency_key": "init", "mutations": {"upsert_entities": [
        {"id": "host:seed", "kind": "host"}]}}
    batch = {"source": "agent", "collector_id": "test", "batch_id": "upgrade",
             "items": [{"entity": {"id": "host:wal", "kind": "host"}}]}
    receipt = "ingest/batches/agent/test/upgrade"
    with server(previous, prefix, "upgrade", "all") as (old, _):
        request(old, "tenants", {"tenant_id": "failover"})
        check(request(old, "commits", seed)["version"], 1)
        check(request(old, "ingest/batches", batch, Prefer="wait=committed")["version"], 2)
        before = request(old, "export/snapshot")
        check(request(old, receipt)["state"], "committed")
    with server(binary, prefix, "upgrade", "all") as (new, _):
        check(request(new, "export/snapshot"), before)
        check(request(new, receipt)["state"], "committed")
        check(request(new, "ingest/batches", batch, Prefer="wait=committed")["skipped"], True)
        original = request(new, "graph/at?version=1")
        check(original["version"], 1)
        check(request(new, "commits", {"mutations": {"upsert_entities": [
            {"id": "host:after", "kind": "host"}]}})["version"], 3)
        after = request(new, "export/snapshot")
        check(request(new, "history")["history"][0]["version"], 3)
        request(new, "tenants/failover/branch-at", {"target_tenant_id": "copy", "at": original["timestamp"]},
                expected=201, **{"X-Tenant-ID": ""})
    with server(binary, prefix, "upgrade", "all") as (cold, _):
        check(request(cold, "export/snapshot"), after)
        check(request(cold, "entities/host:seed", **{"X-Tenant-ID": "copy"})["entity"]["id"], "host:seed")
        request(cold, "entities/host:wal", expected=404, **{"X-Tenant-ID": "copy"})
        print("PASS stop/start upgrade, exact snapshots, WAL receipt, history, branch and cold restart")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("binary")
    parser.add_argument("--upgrade-from", help="previous v3 server binary for an additional stop/start upgrade")
    args = parser.parse_args()
    if not os.getenv("GRAPHDB_S3_ENDPOINT") or not os.getenv("GRAPHDB_S3_BUCKET"):
        parser.error("set GRAPHDB_S3_ENDPOINT and GRAPHDB_S3_BUCKET to a disposable test store")
    test_prefix = "v3-e2e-" + uuid.uuid4().hex
    print(f"S3 prefix: {test_prefix}", flush=True)
    run(args.binary, test_prefix)
    if args.upgrade_from:
        check_upgrade(args.upgrade_from, args.binary, test_prefix + "-upgrade")
