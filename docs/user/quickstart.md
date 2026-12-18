# GGraphDB 2.x: quickstart

Applies to **GGraphDB 2.8.2**; see [release validation](../release-checklist.md#282-qualification) and [version boundaries](../naming-and-compatibility.md).

[中文](quickstart.zh-CN.md)

Start a standalone GGraphDB server and query a sample relationship. You will create a tenant, write two entities and follow the `works_at` edge from Alice to her employer, ACME.

## 1. Start the service

With Git, Docker Compose and curl installed, run the following commands in a new directory. If you already have the release source, run only the last command at the repository root.

```sh
git clone --branch v2.8.2 https://github.com/SamuelSupe/graphdb.git
cd graphdb
docker compose up -d --build
```

Check that the service is ready. Keep this terminal in the repository root so the example files resolve correctly.

```sh
curl -fsS http://127.0.0.1:8080/v1/readiness
```

## 2. Create a tenant

Use a fresh tenant for this example. The following requests select it with the `X-Tenant-ID` header.

```sh
curl -fsS -X POST http://127.0.0.1:8080/v1/tenants \
  -H 'Content-Type: application/json' \
  -d '{"tenant_id":"demo","name":"Demo"}'
```

## 3. Write the graph

The [sample commit](../../examples/commit.json) creates `person:alice`, `company:acme` and a directed edge between them.

```sh
curl -fsS -X POST http://127.0.0.1:8080/v1/commits \
  -H 'X-Tenant-ID: demo' \
  -H 'Content-Type: application/json' \
  -H 'Idempotency-Key: demo-commit-001' \
  --data @examples/commit.json
```

## 4. Query Alice’s employer

The [neighbors query](../../examples/query-neighbors.json) follows outgoing `works_at` edges from `person:alice`.

```sh
curl -fsS -X POST http://127.0.0.1:8080/v1/query \
  -H 'X-Tenant-ID: demo' \
  -H 'Content-Type: application/json' \
  --data @examples/query-neighbors.json
```

Look for `company:acme` in `results[0].entity.id`. See [Read and query](read-query.md) for more examples.

## Management console

Open `/ui/` on the combined or management listener after starting the service.
The console switches between English and Simplified Chinese and includes tenant
search/paging, data browsing, queries, schemas and operations. With split listeners,
use the management port; see [console connections and authorization](../management-ui.md#connections-and-authorization).

## Storage and deployment

GGraphDB 2.x defaults to standalone with one process and a persistent local directory. New installations
and replacements of 1.x need a fresh directory; existing 2.0/2.1/2.2 directories can
be reused after stopping the old process. See [version boundaries](../naming-and-compatibility.md).

The same release supports optional [Raft](../raft-ha.zh-CN.md) and [tenant sharding](../sharding.zh-CN.md) with independent replica directories. For cluster administration and upgrades use the [Raft operations guide](../raft-operations.zh-CN.md).

Stop the service before using offline tools on its directory. Use HTTP for live administration. See [Local disk](../local-disk.md) and the [user guide](README.md).
