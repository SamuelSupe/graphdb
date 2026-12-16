#!/usr/bin/env python3
"""Exercise the offline 2.8.2 upgrade against a disposable S3 bucket.

Pass --source-bin and --target-bin and set GRAPHDB_S3_* as for v3_s3_e2e.py.
Each run leaves its objects in an isolated random prefix for inspection.
"""

import argparse
import json
import os
import signal
import socket
import subprocess
import sys
import tempfile
import time
import uuid
from contextlib import contextmanager
from pathlib import Path
from urllib.error import URLError

from v3_s3_e2e import check, request

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "sdk/python"))
from graphdb_sdk import GraphDBAPIError, GraphDBClient

TENANT = "upgrade282"
EMPTY = "empty282"
FAILURE = "/v1/ingest/batches/agent/collector/rejected-retry"
QUERY = {"op": "match", "kind": "host", "filters": {"hostname": "server-2"}, "limit": 1}


def env_for(prefix):
    env = {k: v for k, v in os.environ.items() if not k.startswith("GRAPHDB_")}
    env.update(GRAPHDB_MODE="all", GRAPHDB_PREFIX=prefix, GRAPHDB_INSTANCE_ID="upgrade-test",
               GRAPHDB_INGEST_MODE="wal", GRAPHDB_INGEST_FLUSH_INTERVAL="100ms",
               GRAPHDB_INGEST_WAL_DURABILITY="sync", GRAPHDB_MAINTENANCE_INTERVAL="0")
    return env


def target_env():
    env = env_for("upgrade-282-" + uuid.uuid4().hex)
    env.update({k: v for k, v in os.environ.items() if k.startswith("GRAPHDB_S3_")})
    env.update(GRAPHDB_STORAGE="s3", GRAPHDB_COORD_MODE="s3cas")
    return env


@contextmanager
def serve(binary, env, work, *, crash=False):
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        address = f"127.0.0.1:{sock.getsockname()[1]}"
    url = "http://" + address
    with tempfile.TemporaryFile() as log:
        proc = subprocess.Popen([binary, "serve"], env={**env, "GRAPHDB_ADDR": address},
                                cwd=work, stdout=log, stderr=subprocess.STDOUT)
        try:
            deadline = time.monotonic() + 30
            while time.monotonic() < deadline and proc.poll() is None:
                try:
                    if request(url, "readiness", pending=503):
                        break
                except URLError:
                    pass
                time.sleep(.1)
            else:
                log.seek(0)
                raise RuntimeError(f"server did not start: {log.read()[-1500:]!r}")
            with GraphDBClient(url, TENANT) as client:
                yield client
        finally:
            if proc.poll() is None:
                if crash:
                    proc.kill()
                else:
                    proc.terminate()
                try:
                    proc.wait(timeout=30)
                except subprocess.TimeoutExpired:
                    proc.kill()
                    proc.wait()
                    raise
            if proc.returncode != (-signal.SIGKILL if crash else 0):
                raise RuntimeError(f"server exited with {proc.returncode}")


def initial_commit(client):
    seed = json.loads((ROOT / "examples/commit.json").read_text())
    entities = seed["mutations"]["upsert_entities"]
    entities[0]["fields"]["serial"] = 9007199254740993
    entities.append({"id": "host:retired", "kind": "host"})
    return client.commit(**seed)


def batch(i):
    return {"source": "agent", "collector_id": "collector", "batch_id": f"c-{i}",
            "idempotency_key": f"ingest-{i}", "cursor": f"cursor-{i}",
            "items": [{"external_id": "host", "entity": {"id": "host:test", "kind": "host",
                                                          "fields": {"hostname": f"server-{i}"}}}]}


def wait_task(client, task):
    deadline = time.monotonic() + 60
    while time.monotonic() < deadline:
        current = client.get_task(task["id"])
        if current["status"] == "succeeded":
            return
        if current["status"] in ("failed", "canceled"):
            raise RuntimeError(current)
        time.sleep(.1)
    raise TimeoutError(f"task {task['id']} did not complete")


def collector_status(client):
    return request(client.base_url, "ingest/collectors/agent/collector", **{"X-Tenant-ID": TENANT})


def state(client):
    check(client.get_tenant(TENANT)["name"], "2.8.2 migration")
    collector = collector_status(client)
    check(collector["last_cursor"], "cursor-2")
    check(collector["last_version"], 3)
    check(client.run_saved_query("server-by-name")["results"][0]["entity"]["id"], "host:test")
    return {
        "graph": client.export_snapshot(),
        "empty": client.for_tenant(EMPTY).export_snapshot(),
        "collector": collector,
        "indexes": client.list_index_definitions(),
        "templates": client.list_queries(),
        "config": client.get_tenant_config(),
        "policy": client.get_source_policy(),
        "schemas": client.list_relation_schemas(),
    }


def source_archives(binary, work):
    env = env_for("legacy")
    env.update(GRAPHDB_STORAGE="local", GRAPHDB_COORDINATION="local",
               GRAPHDB_DATA_DIR=str(work / "data"), GRAPHDB_INGEST_WAL_DIR=str(work / "wal"))
    with serve(binary, env, work) as src:
        src.create_tenant(TENANT, name="2.8.2 migration")
        src.create_tenant(EMPTY, name="No commits")
        src.put_source_policy({"sources": [{"name": "agent", "priority": 100}]})
        src.put_tenant_config({"maintenance": {"keep_snapshots": 3}})
        check(initial_commit(src)["version"], 1)
        src.put_relation_schema("works_at", {"strict": True, "fields": {
            "role": {"type": "string", "required": True}}})
        for i in (1, 2):
            check(src.ingest(batch(i))["version"], i + 1)
        check(src.commit({"delete_entities": ["host:retired"]}, idempotency_key="retire")["version"], 4)
        src.save_query("server-by-name", QUERY)
        wait_task(src, src.create_index("host", "hostname", name="custom-hostname")["task"])
        before = state(src)
        check(before["graph"]["version"], 4)
        check(before["empty"]["version"], 0)
        check(before["indexes"]["indexes"][0]["name"], "custom-hostname")
        check(initial_commit(src)["skipped"], True)
        check(src.ingest(batch(1))["skipped"], True)
        check(src.export_snapshot(), before["graph"])
        # A failed attempt has its own writer-scoped receipt even when
        # its idempotency key already names a different successful batch.
        conflict = {**batch(2), "batch_id": "rejected-retry", "idempotency_key": "ingest-1"}
        try:
            src.ingest(conflict)
        except GraphDBAPIError as exc:
            check((exc.status_code, exc.code), (409, "idempotency_conflict"))
        else:
            raise RuntimeError("source accepted a conflicting retry")
        check(src.get_ingest_status(FAILURE)["state"], "failed")

    def backup(name):
        archive = work / (name + ".backup")
        subprocess.run([binary, "runtime-backup", archive], env=env, cwd=work, timeout=90, check=True)
        return archive

    original = backup("source")
    with serve(binary, env, work) as src:
        result = request(src.base_url, "compact", {}, **{"X-Tenant-ID": TENANT})
        check(result["snapshot_version"], 4)
        check(state(src), before)
    compacted = backup("compacted")

    # Leave one durably accepted request outside the committed graph.
    env["GRAPHDB_INGEST_FLUSH_INTERVAL"] = "1h"
    with serve(binary, env, work, crash=True) as src:
        accepted = src.submit_ingest(batch(3))
        check(accepted["durability"], "durable")
        check(src.get_ingest_status(accepted["status_url"])["state"], "accepted")
    pending = backup("pending")
    print("PASS 2.8.2 local WAL, receipts, collector, index, saved query and offline archives")
    return original, compacted, pending, before


def upgrade(binary, env, archive, tenant, outcome, version=None):
    args = [binary, "upgrade-2.8", "--archive", archive]
    args.extend(["--tenant", tenant] if tenant else ["--all-tenants"])
    if outcome != "ready":
        args.append("--apply")
    result = subprocess.run(args, cwd=archive.parent, env=env, capture_output=True, text=True, timeout=120)
    if outcome == "rejected":
        if result.returncode <= 0:
            raise RuntimeError(f"expected upgrade rejection, got {result.returncode}: {result.stdout}")
        return
    if result.returncode:
        raise RuntimeError(f"upgrade failed for {tenant}: {result.stderr}")
    report = json.loads(result.stdout)
    rows = [report] if tenant else report
    expected = {tenant: version} if tenant else {EMPTY: 0, TENANT: 4}
    check([row["tenant_id"] for row in rows], sorted(expected))
    for row in rows:
        check(row["status"], outcome)
        check(row["dry_run"], outcome == "ready")
        check(row["version"], expected[row["tenant_id"]])


def run(source, target, work):
    info = subprocess.check_output([source, "version"], env=env_for("legacy"), text=True, timeout=10)
    if info.split()[1].removeprefix("v") != "2.8.2":
        raise ValueError(f"expected source binary v2.8.2, got {info.strip()}")
    original, compacted, pending, before = source_archives(source, work)
    verify_upgrade(target, original, pending, before, bulk=False)
    verify_upgrade(target, compacted, pending, before, bulk=True)
    verify_direct(source, target, work)


def verify_direct(source, target, work):
    # With collector materialization disabled, only the batch receipts can
    # recover the cursor. A disabled tenant must also stay read-only on import.
    old = env_for("legacy")
    old.update(GRAPHDB_STORAGE="local", GRAPHDB_COORDINATION="local",
               GRAPHDB_DATA_DIR=str(work / "direct-data"), GRAPHDB_INGEST_MODE="direct",
               GRAPHDB_INGEST_COLLECTOR_STATUS_MATERIALIZED="false")
    with serve(source, old, work) as src:
        src.create_tenant(TENANT, name="Direct writes")
        check(initial_commit(src)["version"], 1)
        for i in (1, 2):
            check(src.ingest(batch(i))["version"], i + 1)
        graph, collector = src.export_snapshot(), collector_status(src)
        check(collector["last_cursor"], "cursor-2")
        src.disable_tenant(TENANT)
        disabled_at = src.get_tenant(TENANT)["disabled_at"]
    archive = work / "direct.backup"
    subprocess.run([source, "runtime-backup", archive], env=old, cwd=work, timeout=90, check=True)
    env = target_env()
    env.update(GRAPHDB_INGEST_MODE="direct", GRAPHDB_INGEST_COLLECTOR_STATUS_MATERIALIZED="true")
    print(archive.name, "S3 prefix:", env["GRAPHDB_PREFIX"], flush=True)
    upgrade(target, env, archive, TENANT, "migrated", 3)
    with serve(target, env, work) as dst:
        meta = dst.get_tenant(TENANT)
        check((meta["status"], meta["disabled_at"]), ("disabled", disabled_at))
        try:
            dst.commit({"upsert_entities": [{"id": "host:forbidden", "kind": "host"}]})
        except GraphDBAPIError as exc:
            check((exc.status_code, exc.code), (403, "tenant_disabled"))
        else:
            raise RuntimeError("disabled tenant accepted a write")
        dst.enable_tenant(TENANT)
        check(dst.export_snapshot(), graph)
        check(collector_status(dst), collector)
        check(dst.ingest(batch(1))["skipped"], True)
        check(dst.ingest(batch(3))["version"], 4)
        check(collector_status(dst)["last_cursor"], "cursor-3")
    print("PASS direct upgrade, disabled tenant and collector progress derived from receipts")


def verify_upgrade(target, archive, pending, before, *, bulk):
    work = archive.parent
    env = target_env()
    print(archive.name, "S3 prefix:", env["GRAPHDB_PREFIX"], flush=True)

    damaged = work / "damaged.backup"
    data = bytearray(archive.read_bytes())
    data[0] ^= 1
    damaged.write_bytes(data)
    upgrade(target, env, damaged, TENANT, "rejected")
    upgrade(target, env, pending, TENANT, "rejected")
    upgrade(target, env, archive, "absent", "rejected")
    tenants = [(None, None)] if bulk else [(TENANT, 4), (EMPTY, 0)]
    for tenant, version in tenants:
        upgrade(target, env, archive, tenant, "ready", version)
    with serve(target, env, work) as dst:
        check(dst.list_tenants().get("tenants") or [], [])
    print("PASS rejected checksum mismatch, outstanding WAL and unknown tenant, dry run left target empty")

    if bulk:
        # A conflict on the second tenant must block the first before any write.
        conflict = {**env, "GRAPHDB_PREFIX": env["GRAPHDB_PREFIX"] + "-conflict"}
        with serve(target, conflict, work) as dst:
            dst.create_tenant(TENANT, name="keep")
        upgrade(target, conflict, archive, None, "rejected")
        with serve(target, conflict, work) as dst:
            check(dst.get_tenant(TENANT)["name"], "keep")
            check([t["tenant_id"] for t in dst.list_tenants()["tenants"]], [TENANT])
        print("PASS bulk preflight rejects a later conflict before migrating any tenant")

    for tenant, version in tenants:
        upgrade(target, env, archive, tenant, "migrated", version)
        upgrade(target, env, archive, tenant, "already_migrated", version)
    with serve(target, env, work) as dst:
        check(state(dst), before)
        check(dst.index_health(deep=True)["status"], "ready")
        check(dst.get_ingest_status(FAILURE)["state"], "failed")
        for i in (1, 2):
            receipt = dst.get_ingest_status(f"/v1/ingest/batches/agent/collector/c-{i}")
            check(receipt["state"], "committed")
            check(receipt["result"]["version"], i + 1)
        check(initial_commit(dst)["skipped"], True)
        check(dst.ingest(batch(1))["skipped"], True)
        alias = dst.ingest({**batch(1), "batch_id": "new-retry-id"})
        check(alias["skipped"], True)
        check(alias["version"], 2)
        check(state(dst), before)
        print("PASS idempotent upgrade, graph, controls, receipts, cursor and stale replay protection")
        change = {"upsert_entities": [{"id": "host:new", "kind": "host"}]}
        check(dst.commit(change, expected_version=4)["version"], 5)
        check(dst.for_tenant(EMPTY).commit(change, expected_version=0)["version"], 1)
        after = dst.export_snapshot()
    upgrade(target, env, archive, TENANT, "rejected")
    with serve(target, env, work) as cold:
        check(cold.export_snapshot(), after)
        check(cold.for_tenant(EMPTY).get_entity("host:new")["id"], "host:new")
        check(cold.ingest(batch(1))["skipped"], True)
        check(cold.export_snapshot(), after)
        print("PASS new writes on both tenants, stale archive protection and cold restart")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--source-bin", type=Path, required=True)
    parser.add_argument("--target-bin", type=Path, required=True)
    args = parser.parse_args()
    if not os.getenv("GRAPHDB_S3_ENDPOINT") or not os.getenv("GRAPHDB_S3_BUCKET"):
        parser.error("set GRAPHDB_S3_ENDPOINT and GRAPHDB_S3_BUCKET to a disposable test store")
    with tempfile.TemporaryDirectory(prefix="upgrade-282-") as directory:
        run(args.source_bin.resolve(), args.target_bin.resolve(), Path(directory))
