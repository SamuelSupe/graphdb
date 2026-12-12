# Distinct existing neighbors: contract 1

`POST /v1/query` adds `neighbors_page` and `neighbors_count` for clients that
need exact counts and offset pages of distinct existing outgoing targets.
Both execute against the version selected by the ordinary query handler and
support its tenant isolation, freshness controls, cancellation, cost budget,
`profile`, and `explain` facilities. Existing `neighbors` behavior is unchanged.

## Page example

```json
{
  "op": "neighbors_page",
  "id": "urn:service:default:api",
  "direction": "out",
  "relation_type": "contains",
  "edge_where_expr": {
    "op": "or",
    "children": [
      {"field": "relation", "op": "exists", "value": false},
      {"field": "relation", "op": "eq", "value": null},
      {"field": "relation", "op": "in", "value": ["", "component"]}
    ]
  },
  "limit": 20,
  "cursor": "5000",
  "allow_stale": false,
  "profile": true
}
```

This reads the page at offset 5000, not 5000 raw edges. The operation filters
edges, excludes nonexistent target IDs, deduplicates target IDs, sorts them
using Go string/binary order, and only then counts and pages. Only the current
page requests complete entity details. An optional `project` controls page
fields using existing query projection semantics. `limit` uses existing query
limits; the Kodo public API further constrains page size to 1–100.

`cursor` is an empty string (offset 0) or a nonnegative decimal offset up to
10,000,000. `next_cursor` is the next decimal offset when there are more items.
It is not a snapshot-pinning cursor: separate calls may see intervening writes.

Successful responses contain:

```json
{
  "aggregates": {
    "neighbors_contract": 1,
    "complete": true,
    "parent_exists": true,
    "total_count": 20000
  }
}
```

`results` contains distinct page entities; the normal response includes the
selected `version`, stats and optional profile. A missing parent returns
`parent_exists:false`, `total_count:0`, and empty results. A valid beyond-end
page returns empty results and the true total. A continuation does **not** set
`stats.truncated`: the page and its count are complete.

## Batch count example

```json
{
  "op": "neighbors_count",
  "direction": "out",
  "relation_type": "contains",
  "where": [{"field": "id", "op": "in", "value": ["urn:service:default:api", "urn:service:default:missing"]}],
  "edge_where_expr": {
    "op": "or",
    "children": [
      {"field": "relation", "op": "exists", "value": false},
      {"field": "relation", "op": "eq", "value": null},
      {"field": "relation", "op": "in", "value": ["", "component"]}
    ]
  },
  "allow_stale": false
}
```

The original ID array must contain 1–200 nonempty strings. IDs are deduplicated
in input order. `groups` includes one `{key:{id},aggregates:{count}}` per unique
input, including zero for absent parents. Shared targets count once for each
parent. The response has `neighbors_contract:1` and `complete:true`.
`id`, `cursor`, `limit` and `project` must be omitted for this operation.

Both operations require `direction:out`. Custom node filters, depth, sorting,
aggregation/grouping and path controls are rejected rather than ignored. Edge
filters and relation type selectors use the existing query language. Budget,
cancellation, unreadable index pages and object storage failures are errors;
no partial response is labeled complete.

## Implementation and compatibility

The lazy path visits outgoing adjacency and batches target identity checks.
It groups IDs by physical page, routes range-paged IDs to their covering
ranges, and searches the sorted entities on each page. Batches in one query
reuse the same validated pages even if the shared reader cache evicts them.
On a cold lookup, one additional page read can overlap content validation
when at least two data slots are available. All decodes still share the
process limit and its reservation for control metadata. Local reads use
the catalog count to size the entity slice and validate the decoded page
against the catalog as before.
`EntityExistingBatchLookup` distinguishes proven absence from unavailable or
unreadable entity pages, supports current and legacy shard IDs, and preserves
the all-IDs-required semantics of the existing `GetEntities` method. The
materialized path reads the same logical collection from one graph view.
Missing/unusable indexes may use the server's ordinary materialized fallback;
Kodo never downloads all graph edges or replays edge cursors to produce a page.

Counts still require visiting the selected parents' candidate edges and
identities. Query memory depends on the distinct IDs, per-parent membership
sets and decoded pages touched. A small response can still touch many pages.
The cost limit bounds logical work. The number of decoded bytes depends on
the size and layout of the pages.
Profiles expose `distinct-neighbor-targets`, `distinct-neighbor-existence`, and
`distinct-neighbor-page`; scanned stats count examined edges. Object page
caches and decoded pages can contain other entities in the same shard.

GGraphDB 2.8.1 introduced these operations. Upgrade the server before enabling
dependent Kodo endpoints. Existing Go SDK
`QueryRequest`/`QueryResponse` JSON types can call it without a dependency
replacement; the server must advertise `neighbors_contract:1` on successful
responses. Older server versions reject the new operation names.

Tests cover 5,001 and 20,000 targets, duplicates, dangling edges, absent parents,
page boundaries, shared children, batch completeness, cost/cancellation errors,
materialized/lazy parity, persisted-index HTTP reads without graph loading,
legacy shards and unreadable index pages. Production object-store latency and
memory limits still require deployment-specific load testing.
