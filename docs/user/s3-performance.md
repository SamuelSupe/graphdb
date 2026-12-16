# S3 performance and rollout checks

[中文](s3-performance.zh-CN.md) · [Deployment](release-deployment.md) · [Ingestion](write-ingest.md) · [Maintenance](tasks-maintenance.md)

Use this guide with a 3.x branch build that includes the controls below. Keep the current durability and coordination settings while replaying a peak period in an isolated prefix. Expand the rollout only after verifying the contents of committed batches, index catch-up and successful maintenance.

## Choose how to write

| Workload | Starting point | Watch |
| --- | --- | --- |
| Occasional small batches, synchronous result | Default `direct` | Commit P95 and queue time |
| Concurrent collectors sharing PUTs | `wal` with `sync`, retain each batch identity and body | End-to-end latency, oldest pending age and replay behavior |
| Offline import with flexible latency | Default `10s` flush interval, gradually increase useful work per batch | Tail batches, drain time after bursts and peak memory |
| Independent readers and pagination | Continue with the same cursor, use `min_version` for read-after-write | Cold and warm GETs, bytes, versions and tail latency |

For a concurrent collector trial, configure the bucket, isolated prefix and instance ID as described in the deployment guide. Keep the existing leases, backpressure limits and GC safeguards.

```sh
export GRAPHDB_INGEST_MODE=wal
export GRAPHDB_INGEST_WAL_DURABILITY=sync
export GRAPHDB_INGEST_WAL_MAX_PER_TENANT=4
export GRAPHDB_INGEST_WAL_FSYNC_INTERVAL=5ms
export GRAPHDB_INGEST_FLUSH_INTERVAL=100ms
```

WAL admission defaults to two concurrent requests per tenant. Setting a regular write limit explicitly changes the [sharing rules](release-deployment.md). Compare two and four slots. Higher concurrency can increase memory use. Storage pressure and backlog reduce admission, and one WAL shard still orders each tenant's writes.

- `GRAPHDB_INGEST_WAL_FSYNC_INTERVAL` controls coalescing before the WAL upload. The default is 15 ms. With S3 optimizations and a separate admission limit of at least two, concurrent HTTP acceptances can use up to 15 ms. Filling that tenant’s window ends the wait early. Other paths cap the wait at 10 ms. A shorter configured interval always takes precedence. A successful sync acknowledgment still requires durable storage.
- `GRAPHDB_INGEST_FLUSH_INTERVAL` controls when accepted work publishes a graph. With two to four slots, S3 optimizations and intervals up to one second, four batches can trigger early dispatch. Longer intervals retain the 12-batch threshold. Sparse writes can wait the full interval. Total latency also includes queuing, retries, storage and competition with maintenance.
- `202` confirms WAL acceptance only. Follow `Location` to a terminal result, check failures and read actual fields at the returned version. `Prefer: wait=committed` avoids polling. After disconnects, check status and reuse the exact batch identity and body on retry.
- Keep `GRAPHDB_INGEST_COLLECTOR_STATUS_MATERIALIZED=true`. Turning it off for a collector without a checkpoint can require listing and reading retained batches on first access after restart. GC has to retain that history. Existing checkpoints continue to advance.

## Multiple tenants and throttling

- New arrivals preserve the queue position of a tenant already ready to run. With S3 optimizations, workers take one independent publication group per turn. Recovery keeps a prepared plan and generation together even if the restarted service has smaller batch limits. Retries keep their order and backoff. Measure the age of pending work separately for high-volume and infrequent writers.
- In `s3cas` mode, an immutable WAL segment may receive up to two additional PUT attempts after S3 throttling (HTTP 429, 503 or `SlowDown`). Each retry checks the stream lease after backoff and uses the same key, bytes and `If-None-Match: *`. Cumulative backoff is limited to five seconds or a third of the lease duration, whichever is shorter. A `Retry-After` beyond this budget stops retries. Leases, manifests and receipts retain their own conditional write rules.
- A standalone S3 writer can retry an explicitly throttled create once for an immutable commit segment, index page or hash-addressed catalog revision. The backoff budget is the smaller of one second and a quarter of the writer lease. The writer rechecks the original lease before reusing the same key, body and condition. A longer `Retry-After`, a lost response or a conflict goes through ordinary recovery. Current catalog pointers, manifests, receipts and cursors use their own publication rules.
- Each `ingest_wal_segment_retry` log event identifies the attempt and backoff in milliseconds. Operation latency includes the wait. Storage backpressure uses the final operation outcome. Count each wire request for billing and rate limits. A conflict, lost response or persistent throttling leaves an unconfirmed segment unacknowledged. Check `/v1/readiness` and batch status. After takeover, verify the original writer's acknowledged work before resubmitting unconfirmed requests with the same identity.

## Measure requests, bandwidth and latency together

1. Match graph contents, read mix, cache budgets, durability and topology. Test cold starts, mixed traffic, fixed work and fixed arrival rates. Isolate periodic maintenance first, then enable it through at least one compaction, index rebuild, WAL checkpoint and GC cycle.
2. Count GET, HEAD, PUT, LIST, DELETE, bulk deletes and retries at the store or proxy. Count each request once if GET totals already include LIST. Measure actual body bytes in both directions per successful batch and peak rates per second. `/v1/ops/cost` reports logical operations and PUT groups. Consult provider records for billing.
3. Measure time from submission to acknowledgment, a successful minimum-version read and index catch-up separately. Monitor `ingest_wal` in `/v1/health`, `/v1/indexes/health` and `/v1/metrics`. Track pending counts and bytes, oldest age, version lag, 429/503 responses and process RSS. After stopping submissions, check every terminal outcome and an empty queue. Sample properties, traversals in both directions and historical reads.
4. For equal work, include all requests and bytes until the indexes catch up. Multiply requests per batch by the target batch rate to estimate required QPS. Multiply bytes per batch by the same rate and eight for bit/s. Reserve capacity for peak load, background work and retries. Check tail latency and queue growth alongside averages.

## Storage and maintenance behavior

### Receipts and idempotent replay

- A standalone writer can reuse verified receipt ranges under its current lease. This requires strongly consistent, lexicographically ordered LIST and support for `StartAfter`. Each lookup window reads at most one page. On a long history the writer can request a single successor to check an interval near the new IDs. It keeps checking individual keys on uncertain responses, possible matches and lease changes. Test the cost of a cold start with both ordered and randomly distributed IDs. Independent receipts in one publication group can share ownership checks before and after creation. Batch keys and idempotency aliases still use individual conditional writes. A group spanning several collectors in one tenant can share these checks for up to eight fresh keys, including aliases. Each collector advances its own checkpoint only after all its receipts succeed. A failed group ownership check prevents all of those updates.
- If a standalone S3 `direct` write commits the graph but saves only one receipt, retry with the original batch ID, idempotency key and body. With ingestion optimizations enabled, replay checks the original pair and conditionally creates the missing sibling with the original version and finish time. A failed repair returns an error. Keep the original batch ID until the request succeeds.
- WAL status polling uses an observed empty failure range only within the negative cache TTL. After expiry, sustained polling can trigger a one-key LIST of that range at most once per minute per active source directory. Only new attempts can reuse a fresh empty result. A failure invalidates it. A status GET itself never initiates this LIST.
- S3 batch receipts and collector checkpoints use a more compact Parquet encoding. Old and new objects can coexist. Rollback can use the original checkpoint bytes if the cached ETag matches. On a cache miss, it re-encodes the prior state without another download. Prepared WAL records keep the same JSON format. Checkpoints retain unfinished records separately so completed batches can retire independently.

### Queries and caching

- When the reader cache is full and holds a fresh graph that a query has used, background writes for a new tenant defer admission. Existing graphs, waiting readers and foreground reads can still publish normally. Faster reads can drain the write queue sooner and leave fewer batches to combine. Compare tail latency by tenant alongside PUTs and transferred bytes per batch.
- For paginated field-index matches, a reader can fetch up to 16 candidates at a time on buffered HTTP requests. The query budget and remaining page size plus one lookahead row bound each batch. The reader checks the cursor first. When the index lags, a paged match merges base postings with recent changes from the cursor and can stop before sorting or scanning the full base. A read-only sorted match can reuse one validated list of IDs. The query cost limit still covers all candidates. Measure both first-page latency and peak requests per second on slower links.
- With one indexed equality filter, read-only queries sorted by ID can select the page IDs before fetching entities. An independent S3 reader can also sort by a second, complete string index when the catalog is current, no additional filter or permission predicate applies and fewer cold objects are expected. Missing, ambiguous or non-string keys require entity reads. Limits, cursor checks, ID tie-breaking and candidate costs stay the same. Large or deep pages may see little benefit.
- Unfiltered entity and edge lists use catalog row counts to skip speculative S3 reads when a page and its lookahead row already fit in the current object. A filter or a cursor inside the object can still require prefetching. Counts never determine the result or replace row checks.
- When a list reads from an in-memory graph, the reader can retain one read-only first page of up to 256 entities in that graph’s cache budget. Reuse still requires the requested minimum version and matching filters. Requests with a cursor follow its position and version.
- Independent S3 readers can revalidate a known manifest version with `If-None-Match`. A `304` still counts as one GET, with no manifest body. A changed object is read and checked in full. A gateway that rejects the condition and allows a plain GET falls back to plain reads. A snapshot stream requests a full manifest immediately. Scans and exports can reuse a complete verified response within the same request. A changed tenant generation invalidates the previous read view. Coordinator reads retain their own checks.
- When both the index and snapshot catalogs are absent, a reader can reuse that result for the same graph version until the existing catalog check expires. It still reads the graph. A cancellation or transient error is retried on a later request.
- When the index lags, an independent reader reconstructs the schema at the index version and reads the following commits. If all segments in a range have known sizes of at most 256 KiB, it can fetch up to four at a time. Validation and replay stay in order. Queries fall back to a full graph when a partial graph cannot verify constraints such as uniqueness or identity keys. The reader may reuse this decision for the same catalog and commit head. A cold read of a long commit chain can cause a burst of GETs.
- A query can share a verified full manifest within its request. After a `304`, reconstructing an evicted graph still requires the full body. A version regression or a different commit at the same version invalidates incompatible cached state. Continue to use the offline restore procedure, a fresh prefix and restarted readers for cutover.
- Before the first compaction, sorting against a lagging catalog can require both a full history replay and many entity pages. When the history is small and the reader cache has space, the reader can replay directly into a graph. It can then apply short, verified appends and check the final graph hash. Identical commit prefixes can also share schema replay. Changed, discontinuous or unhashed prefixes require fresh reads. Compare cold and advancing reads both before and after compaction.
- With `GRAPHDB_READ_OBJECT_SINGLEFLIGHT` and S3 index optimizations enabled, concurrent readers share an in-flight HEAD when revalidating the same immutable index object. The next expiry still triggers revalidation. Lease, manifest and GC checks stay separate. A late verification for an old ETag cannot validate replacement bytes.
- Batch lookups group logical shards of one immutable entity object. A worker can reuse a body up to 2 MiB and a HEAD result for the same ETag within the group. Each shard still undergoes content, tenant and version checks. A missing object or a changed ETag invalidates the corresponding raw and lower-level block caches. Decoding cached bytes does not renew the raw object’s remote validation time.
- The block cache groups entries by object. A repair or deletion evicts the whole object, ranges and tail from memory and disk. Earlier reads can finish without refilling invalidated entries. Invalidation also prevents late index reads, prefetches and decodes from repopulating the raw and decoded caches. An ambiguous conditional update must be verified against the origin.
### Index writes, compaction and garbage collection

- The index worker packs small reverse shards, compresses Parquet pages and merges queued deltas within a budget. The primitive Parquet writer can reserve up to 256 KiB for the first page of a plain column. Total memory use can exceed this initial reservation. Readers may use a commit overlay or fall back to graph data more frequently while the index lags. Test large graphs and cold caches separately.
- [Snapshot compaction](tasks-maintenance.md#compact) compresses Parquet data and packs small adjacent shards on S3. An older 3.x reader can fetch one shared object several times during a full cold load. Compare sparse edits, cold starts and full recovery when running mixed builds.
- When every visited S3 index candidate is deferred, the automatic worker waits at least 500 ms before retrying that tenant, or two seconds if a lagging reader protects the catalog. A periodic sweep can skip the rest of a protected index prefix and continue other retention work. The next pass must recheck readers. Track `retry_after_ms`, `pending`, `dropped` and `deleted_objects` in `maintenance_index_candidate_gc_completed`. Dropped hints remain eligible for the regular sweep.
- GC can reuse a page of candidates at the same checkpoint. Current references, writer ownership, retention and readers still govern deletion. Online rebuilds allow up to five seconds for post-publication cleanup. Inspect `result.cleanup_warning`, the latest index version, remaining files and subsequent GC even after task success. Expiring this internal cleanup budget does not count as a burst of storage errors. Actual store failures and parent deadlines still contribute to backpressure.

## Isolate and roll back changes

Drain accepted requests before restarting with configuration changes. Follow [upgrade and recovery](release-deployment.md#upgrade-and-recovery) and replay the same workload. These settings default to `false`. Set one to `true` to isolate its effect.

| Variable | Effect |
| --- | --- |
| `GRAPHDB_S3_DISABLE_RECEIPT_DIRECTORY` | Use per-key probes for receipts. Useful for assessing LIST cost and compatibility. |
| `GRAPHDB_S3_DISABLE_INGEST_OPTIMIZATIONS` | Disable S3 ingestion fast paths, including short-interval WAL scheduling and receipt inventory reuse. |
| `GRAPHDB_S3_DISABLE_INDEX_OPTIMIZATIONS` | Disable S3-specific index merging, encoding, background reader cache admission control and related maintenance optimizations. |

These controls preserve coordination mode and conditional writes. Stop expansion on incorrect reads, duplicate effects, missing acknowledged batches, persistent backlog or failed recovery. Save diagnostics. For a major upgrade, follow the [v2.8.2 offline migration guide](upgrade-2.8.md). After writes reach 3.x, reconcile those writes before returning traffic to the older database.
