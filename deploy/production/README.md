# Production Compose templates for GGraphDB 3.x

Choose one topology for each fresh S3 prefix. Both run one `all` server with
the data API on port 8080, the management API on port 8081 and durable WAL
ingestion. Only the TLS gateway publishes a host port (443).

| Files | Coordination | Persistent state |
| --- | --- | --- |
| `standalone.yml` | Embedded coordinator by default | S3 and the `coord-data` volume |
| `standalone.yml` plus `raft.override.yml` | Three Raft coordinators on port 9100 | S3 and one separate volume per coordinator |

The override changes the control plane. A single Compose host remains a
shared failure domain. Keep coordinator volumes across restarts. Switching
files on an existing deployment does not migrate coordination state.

## Prerequisites

- Set `GRAPHDB_IMAGE` to a tested 3.x image digest with the `graphdb` entrypoint.
- Create the bucket and set `GRAPHDB_S3_BUCKET`, `GRAPHDB_S3_REGION` and a
  deployment-specific `GRAPHDB_PREFIX`. For a custom service, set
  `GRAPHDB_S3_ENDPOINT` and, for path-style requests, `GRAPHDB_S3_PATH_STYLE=true`.
  Supply `GRAPHDB_S3_ACCESS_KEY_ID` and `GRAPHDB_S3_SECRET_ACCESS_KEY` or use
  the AWS SDK credential chain available inside each container.
- Set `GRAPHDB_TLS_DIR` to an absolute directory containing `tls.crt` and
  `tls.key`. Set `GRAPHDB_IDENTITY_IMAGE` to a service implementing the
  [gateway verification contract](../nginx/graphdb.conf.example) on port 8080.
  Configure the gateway hostname for your certificate.
- For Raft, set a stable `GRAPHDB_COORD_CLUSTER_ID` and a shared random
  `GRAPHDB_COORD_AUTH_TOKEN`. Each member runs `graphdb coord serve` with
  its own `--node-id`. The shared `GRAPHDB_COORD_LISTEN` and
  `GRAPHDB_COORD_PEERS` settings define the listener and membership.

## Launch

Run the commands from the repository root. Use the same project name and
file list for subsequent Compose operations.

**Embedded coordinator**

```sh
docker compose -p graphdb-embedded -f deploy/production/standalone.yml config --quiet
docker compose -p graphdb-embedded -f deploy/production/standalone.yml up -d
```

**Three Raft coordinators**

```sh
docker compose -p graphdb-raft -f deploy/production/standalone.yml \
  -f deploy/production/raft.override.yml config --quiet
docker compose -p graphdb-raft -f deploy/production/standalone.yml \
  -f deploy/production/raft.override.yml up -d
```

Check `GET http://graphdb:8080/v1/readiness` from the private network before
routing traffic. The response should report `ready` with available coordination
and object storage. With Raft, wait for a majority to elect a leader.

After an abrupt stop, a replacement writer can report ready before the old
WAL lease expires. Keep the status URLs for recent durable HTTP 202 responses.
A temporary 404 during [WAL takeover](../../docs/user/write-ingest.md) can
resolve once the replacement replays the batch. Poll with backoff and a
deadline before deciding whether to resubmit the original request.

The internal `private` network carries service traffic. GraphDB and the
coordinators also join a dedicated `s3-egress` bridge so they can reach S3
outside the Compose project. Restrict outbound traffic at the host or network
layer as needed. Keep both networks trusted. The template uses internal HTTP
and delegates user authentication to the gateway and identity provider.
