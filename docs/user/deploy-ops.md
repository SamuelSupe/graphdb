# GGraphDB 2.x: deploy-ops

Applies to **GGraphDB 2.8.1**; see [release validation](../release-checklist.md#281-qualification) and [version boundaries](../naming-and-compatibility.md).

[中文](deploy-ops.zh-CN.md)

GGraphDB 2.x defaults to standalone with one process and a persistent local directory. New installations
and replacements of 1.x need a fresh directory; existing 2.0/2.1 directories can
be reused after stopping the old process. See [version boundaries](../naming-and-compatibility.md).

The same release supports optional [Raft](../raft-ha.zh-CN.md) and [tenant sharding](../sharding.zh-CN.md) with independent replica directories. For cluster administration and upgrades use the [Raft operations guide](../raft-operations.zh-CN.md). The examples below start standalone.

- [Start, write, and query](../../README.md)
- [Configuration, directory ownership, recovery, and validation](../local-disk.md)
- [Object-storage snapshots and on-demand restore](../object-backup.md)
- [API user guide](README.md)

Start the container:

```sh
docker compose up -d --build
```

Stop the service before using offline tools on its directory. Use HTTP for live administration.

Version 2.4.3 automatically repairs standalone management metadata during normal access, without extra configuration. A valid recovery copy preserves the original state and fields; without one, a valid manifest and no active purge fence permit reconstruction as active. See the [operations notes](../product-operations.zh-CN.md) for recovery semantics, resource limits and the Raft boundary.
