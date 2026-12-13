# Management console

**GGraphDB 3.1.1** · [简体中文](management-ui.zh-CN.md) · [User guide](user/README.md) · [2.8.1 console archive](https://github.com/SamuelSupe/graphdb/blob/v2.8.1/docs/management-ui.md)

The console is embedded in the Go binary and supports English and Simplified
Chinese. Runtime needs no Node, npm, frontend build or separate UI service.

[Open the console](#open-the-console) · [Page map](#pages) · [Tenant paging](#large-tenant-registries) · [Connections](#connections-and-authorization)

## Open the console

1. Start the [quickstart](user/quickstart.md) or [connect to S3](user/release-deployment.md).
2. Open **[http://127.0.0.1:8080/ui/](http://127.0.0.1:8080/ui/)**.
3. Select a tenant in the top bar. Change language at the bottom of the sidebar.
   The first language follows the browser; a manual choice is saved locally.

| Listener | Where to open the UI |
| --- | --- |
| Combined | `/ui/` on the normal service address |
| Split with `GRAPHDB_ADMIN_ADDR` | `/ui/` on the management listener; the data listener returns 404 |

## Pages

| Page | Main workflows |
| --- | --- |
| Overview | Inspect readiness, object storage, coordination, WAL, tenant usage, concurrency, tasks and versions |
| Data explorer | Entity/edge filters, cursor pages, details, version-checked edits/deletes, neighbors, bounded graph and snapshot export |
| Query workbench | JSON DSL, GraphQL and legacy DSL; examples, plan/profile, table/JSON/graph results, next page, saved queries and process-local cancellation |
| Schema | Inspect/create/edit/delete entity types, relation types and relation field schemas |
| Tenants | Create/edit/select, enable/disable, clone, soft delete and permanent purge |
| Indexes | Create/drop, asynchronous rebuild, definitions, catalog and health |
| Tasks & backups | Inspect/filter/cancel/retry; backup, restore/drill, audit, recovery, repair, cleanup, GC and automation status/reset |
| Ingestion | Atomic commits, collector batches, CSV/JSONL import, collector/batch status, dead letters and replay |
| Governance | Source policy, tenant configuration and storage usage |
| Cluster | View the connected instance's deployment, role, storage, coordination, WAL, readiness and build. Inspect metrics and the selected tenant's writer lease |
| Connection | Set data and management API addresses, enter the shared API bearer token, check connectivity and open the API reference |

## Read the overview charts

Charts use the current API snapshot and update on Refresh or tenant changes.

| Chart | Scope and meaning |
| --- | --- |
| Health / readiness | Local instance status |
| Object storage & coordination | Object store availability, coordinator status and ingest WAL readiness when reported by the connected process |
| Tenant storage | Six largest storage categories plus the remaining categories combined |
| Concurrency | Active requests against each instance admission limit; queue counts shown separately |
| Tasks | Up to 100 most recent tasks for the selected tenant |
| Versions | Published, visible and snapshot versions, with exact numeric labels |

Choose **Object store** under **Object storage & coordination** to open
**Local diagnostics**. Check the reported backend and role. For WAL writers,
inspect `ingest_wal.pending` on the readiness response. Unavailable measurements
are distinct from zero. The charts show the connected process and current tenant.

**Cluster** reads `/v1/diagnostics` and `/v1/readiness` from the management
endpoint. Use **Prometheus metrics** for the process sample and **Writer
generation** for the selected tenant's lease. These observations alone cannot
establish quorum or fleet-wide health. The 2.x router and shard controls
belong to the archived console.

## Edit and inspect records

Records use grouped properties, typed field summaries, tables, status indicators
and task progress/timelines. Entity/schema edits, writes, labels/metadata, task
parameters and governance settings use structured forms with repeatable fields.

| Action | Behavior |
| --- | --- |
| Add a field or array item | Starts empty or with defaults; does not copy an existing record |
| Use advanced JSON | Supports complex/unknown fields; switching views preserves values and large numeric tokens |
| Submit invalid fields | Duplicate names or values incompatible with the selected type block submission |
| Inspect raw responses | Raw JSON is collapsed by default; explicit query JSON results remain available |
| Use a long dialog | Content scrolls while its title and action buttons stay visible |
| Navigate tabs | Arrow, Home and End keys switch tabs |

Controls and explanatory copy are bilingual. API identifiers, custom field names
and original data remain verbatim.

### Complete an operation

1. Review the destination and payload shown before submission.
2. For a destructive action, enter the resource ID. Restore defaults to dry run.
3. For HTTP 202, inspect task or WAL status to confirm completion.

Requests do not retry automatically. After a timeout, inspect server state before
resubmitting. Stopping browser waiting does not guarantee server cancellation;
use Running queries on the relevant process. Deployment and backup requirements
still apply; unsupported operations show the backend error.

## Large tenant registries

| Surface | Search and page size |
| --- | --- |
| Top-bar picker | Server-side ID search; 20 matches per load |
| Tenant table | 25 rows by default, 50/100 options, ID search and next/previous pages |
| Legacy discovery | Explicit opt-in on the tenant page; scans storage objects; select a discovered tenant there |

Refresh and language changes preserve page/filter state. Tenant changes ask
before discarding unfinished edits. Search matches **IDs, not names**. Normal
navigation reads metadata/manifests only for the current page.

### API paging contract

```http
GET /v1/tenants?limit=25&q=team
```

| Parameter / response | Contract |
| --- | --- |
| `limit` | 1–200; supplying only `q` or `cursor` defaults to 50 |
| `q` | Tenant ID substring search |
| `next_cursor` | Last tenant ID; pass it as `cursor` with the same query for the next page |
| Tenant response | `tenants`, matching `total`, optional `next_cursor` |
| No paging parameters | Original full response remains supported |

Pages are live, without snapshot isolation. Paging bounds detail I/O and
browser rendering. The server still reads the ID registry. See
[tenant paging in the SDKs](user/sdk.md#tenant-pages).

## Connections and authorization

| Deployment | Connection settings |
| --- | --- |
| Combined listener | Page origin for data and management APIs |
| Split behind a same-origin gateway | Data: gateway origin; management: `<origin>/admin` |
| Cross-origin gateway | Configure CORS/preflight for `Authorization`, `Content-Type` and `X-Tenant-ID` |

The [gateway example](../deploy/nginx/graphdb.conf.example) maps `/admin/ui/` to
`/ui/` for static assets. `/admin/v1/...` still requires operator/admin authorization.
Same-origin session cookies and entered Bearer tokens are supported. The database
adds no permissive CORS.

**Save & connect** checks `/v1/health` on both endpoints and
`/v1/tenants?limit=1` on the management endpoint. The console uses one entered
token for both endpoints. If your listeners require different credentials,
use an authorized gateway that handles them separately. Protect the console
route as well as the APIs. Select **Clear credentials** to forget the token.

## Saved settings and drafts

| State | Lifetime / behavior |
| --- | --- |
| URLs, tenant, language | Saved locally |
| Tokens | Memory only; clear on page reload |
| Query drafts | Page lifetime, separately for each language; examples replace content only after Load example |
| Ingestion drafts | Page lifetime; valid drafts survive tab changes; unfinished fields/JSON block switching |
| Configuration edits | Warn before discarding changes |

## Display and export limits

| Area | Limit |
| --- | --- |
| Graph views | Returned data only, up to 100 nodes and 200 edges; not the tenant's full graph |
| Numeric precision | Use current Chrome for native lossless parsing of API integers; precision-sensitive field values should use strings under the API contract |
| Browser exports | Use memory; large exports should use CLI or streaming clients |

Lossless browser parsing cannot recover precision already lost in backend numeric fields.

## Development

The executable embeds `internal/adminui/static/` with `go:embed`. Rebuild
and restart after edits. Use Node.js 24 for the console tests. They exercise
lossless integer handling with `JSON.rawJSON` and the JSON reviver's source text.

```sh
node --test internal/adminui/console_test.mjs
go test -mod=readonly ./internal/adminui ./internal/httpapi
```

Validate rendering/interactions in native Chrome and Linux services in OrbStack.
Static checks do not replace runtime browser validation.

<details>
<summary>Rendering and request behavior</summary>

Collapsed details, task checkpoints and raw JSON render on first expansion.
Query results build only the selected table/JSON/graph view; query-list tabs fetch
only their own API. Task inspection fetches the latest detail without reloading
the list. Form validation coalesces after 150 ms idle; submission, navigation and
language changes read current fields synchronously to preserve edits.

</details>
