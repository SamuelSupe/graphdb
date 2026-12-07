# Production Security Boundary

Applies to **GGraphDB 2.7.4**; see [release validation](release-checklist.md#274-qualification) and [version boundaries](naming-and-compatibility.md).

[中文](security-deployment.zh-CN.md)

The embedded [management console](management-ui.md) is served at `/ui/` on the
management/combined listener. The gateway example serves its static shell at
`/admin/ui/`; every API request retains the existing authorization checks.
Add session login to the static route if access to the shell must be restricted.

GGraphDB 2.x keeps authentication and authorization at the gateway or service
mesh. The database does not treat `X-Tenant-ID` as proof of identity. A
production deployment must prevent clients from reaching either GGraphDB
listener directly.

## Secure Defaults

From 2.3.10, write protection rejects browser mutations whose `Origin` authority differs
from `Host`, opaque/null origins, and `Sec-Fetch-Site: cross-site`. Nonempty write
bodies require `application/json`; imports also accept JSONL, CSV and octet-stream.
Bodyless non-browser commands remain supported. The NGINX example preserves the
public Host including its port; retain that header through any reverse proxy.
These checks run before Raft proposal and do not replace gateway authentication.

- `GRAPHDB_PPROF_ENABLED=false` by default.
- The compatibility listener at `GRAPHDB_ADDR` never exposes pprof.
- Set `GRAPHDB_ADMIN_ADDR` to create separate data and admin listeners.
- Enabling pprof requires a distinct `GRAPHDB_ADMIN_ADDR`; startup fails if it
  is absent or equal to `GRAPHDB_ADDR`.
- The data directory is owned by exactly one process. Keep its permissions
  restricted to the GraphDB service account and protect its persistent volume.

Recommended production settings:

```sh
GRAPHDB_ADDR=0.0.0.0:8080
GRAPHDB_ADMIN_ADDR=127.0.0.1:8081
GRAPHDB_PPROF_ENABLED=false
```

Bind the admin listener to loopback, a private pod interface, or a dedicated
management network. Enable pprof temporarily only while diagnosing an incident.

## Listener Responsibilities

When `GRAPHDB_ADMIN_ADDR` is unset, GGraphDB uses a combined data/admin
listener, except that pprof remains disabled. When it is set:

| Listener | Surface |
| --- | --- |
| Data | commits, ingest/import, graph reads, schema reads, query, saved-query execution |
| Admin | tenant lifecycle, policies/config, task control, indexes, maintenance/control, metrics, optional pprof |
| Both | health, readiness, OpenAPI |

Admin routes intentionally return `404` on the data listener. Data mutation and
query routes return `404` on the admin listener.

## Gateway Contract

The reference NGINX configuration is
`deploy/nginx/graphdb.conf.example`. Its identity provider contract is:

1. Validate the client bearer token or mTLS identity.
2. Reject requests without an authorized tenant, and return that tenant as
   `X-GraphDB-Tenant-ID` only on a successful auth response.
3. Enforce the roles supplied in `X-GraphDB-Required-Roles`; the admin auth
   subrequest allows only `admin` and `operator`.
4. The gateway removes every client-supplied `X-Tenant-ID` and writes the
   verified tenant value.
5. Return `401` or `403` from the auth service when identity, tenant, or role
   checks fail.

The example terminates TLS 1.2/1.3 and exposes admin paths under `/admin/` only
at the gateway. Role enforcement stays in the auth service because NGINX
rewrite conditions run before `auth_request`. Adjust role-to-route policy for
your identity platform; do not forward a tenant header supplied by the caller.

The reference role matrix is:

| Route class | Allowed roles |
| --- | --- |
| Graph reads, schema reads, and queries | `reader`, `writer`, `operator`, `admin` |
| Commit, ingest, and import | `writer`, `operator`, `admin` |
| `/admin/` lifecycle, policy, task, index, and control routes | `operator`, `admin` |

The identity provider must treat each comma-separated value as an any-of
requirement and must evaluate the original method, URI, identity, and tenant
together.
`X-Original-Method` carries the saved client method and `X-Original-URI` the
original URI; the gateway replaces any caller-supplied values.

The gateway captures NGINX's normalized `$uri` in the public data location
before the auth subrequest, and selects roles from that saved path. Encoded
paths such as `/v1/%63ommits` require the same write role as `/v1/commits`.
Replace older copies that use `map $request_uri $graphdb_data_roles`, then run
`nginx -t` and reload the gateway. Updating GraphDB alone does not update a
mounted gateway configuration. Mapping `$uri` directly inside the auth
subrequest is also incorrect because it then names the internal auth endpoint.

`GRAPHDB_GATE_IMAGE=<candidate> bash scripts/gateway_gate.sh` checks the actual
TLS gateway with a disposable role provider: read-only tokens cannot use encoded
write routes, writer requests retain the verified tenant, and admin routes stay
protected. It also verifies that auth subrequests retain the original GET/POST
method despite forged client headers. CI and release workflows run this gate;
the fixture does not qualify your external identity provider.

WAL responses use `/v1/ingest/batches/{source}/{collector_id}/{batch_id}`.
Standalone data and status requests address the same process. Raft uses the same HA
entry point and forwards to the leader; sharded routers select the tenant data group.
WAL 202 confirms acceptance, not graph publication.

## Required Network Controls

- Expose only the TLS gateway to clients.
- Deny direct network access to the data and admin listeners.
- Mount the persistent data directory only in the GraphDB service.
- Keep a stable `GRAPHDB_INSTANCE_ID` when reopening its WAL.
- Protect metrics because tenant labels and operational state may be sensitive.
- Send access and audit logs to an append-only or centrally controlled sink.

GGraphDB does not currently implement row-level authorization inside a tenant.
If users need sub-tenant visibility, enforce it upstream or use separate
tenants.

## Private Raft and sharding boundary

Use distinct ports for private Raft and a separate admin listener; if Raft uses
8081, admin can use 8082. `/raft/*` validates a shared Bearer token and cluster
identity. Catalog/shard administration and router drain/diagnostics also require
the private token. These tokens are not user identity or tenant RBAC. Business
traffic still needs gateway authentication, and cross-host transport needs a
protected network or TLS tunnel. The example HAProxy provides health routing,
not authentication or TLS; do not expose it directly to the Internet.

Scrape diagnostics on every replica/router. Readable metrics or successful
readiness do not prove whole-group health. See [Raft operations](raft-operations.zh-CN.md)
and [diagnostic metrics](diagnostics-metrics.zh-CN.md).

## Tenant-scoped and platform management

From 2.3.8, a supplied `X-Tenant-ID` must match every tenant named by lifecycle
operations, including clone targets. Scoped restore tasks bind the backup's source
tenant before exposing its contents or changing the target. Scoped restore drills
use a server-generated isolated target; explicit target tenants/prefixes require
platform authorization. These constraints also apply to generic task submission
and retry. A scope violation returns 403 (`operation_disabled`).

Platform operators can still migrate between tenants through the **private**
management API without `X-Tenant-ID`. Both SDKs omit the implicit default tenant
on lifecycle methods. An authenticated gateway may still inject a scope. Do not
remove the header merely on a client request: provide a separate platform-only
route whose authorization covers both source and target, and strip client headers.
The reference gateway continues to supply a scope for every authenticated request.
These checks supplement gateway authorization; an absent header is not proof of
platform identity on an exposed database listener.

The default Compose host binding is `127.0.0.1`. `GRAPHDB_BIND_ADDRESS` explicitly
changes it; only expose the listener behind the authenticated gateway.
