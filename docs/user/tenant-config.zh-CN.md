# 租户与配置

适用于 **GGraphDB 2.8.1**；[发行验证](../release-checklist.md#281-qualification)与[版本边界](../naming-and-compatibility.zh-CN.md)。

[English](tenant-config.md)

租户生命周期 API 不受租户 header 限制；数据 API 仍通过 `X-Tenant-ID`
限定租户。

## 生命周期

创建：

```sh
curl -sS -X POST "$WRITER/v1/tenants" \
  -H 'Content-Type: application/json' \
  -d '{
    "tenant_id": "demo",
    "name": "Demo",
    "labels": {"env": "dev"}
  }'
```

重复创建已完成初始化且未软删除的租户会返回已有信息，不覆盖名称、配置或 Source
Policy，也不会重新启用已禁用的租户。在 local 协调模式下，对于本实例已经确认注册
且已知 writer fence 的租户，会先走只读快速通道：重新读取并校验元数据、manifest
和 purge 状态，避免等待提交、索引重建或 GC 持有的租户锁。只读路径不续租、不写
注册表；即使维护耗时超过缓存租约期限，只要 fence 与生命周期校验通过，也可返回。
首次创建、缓存未预热、软删除或校验发现生命周期变化时，仍走原有加锁流程；PostgreSQL
协调模式不变。这不是所有创建请求的固定延迟保证。

排查创建延迟时，查看 `graphdb.storage.tenant.create` 下的 `admission_wait`
（同租户创建排队）、`existing`（只读检查）以及下文列出的本地创建阶段；逐对象发布路径
使用 `lock_wait` 记录租户锁等待。`graphdb.tenant.create.fast_path` 表示是否命中快速
通道；`existing` 的 `graphdb.tenant.create.fast_path_result` 记录检查结果。
生命周期 API 的请求取消记录为 HTTP 499，截止时间超时记录为 504，而不是 400。
创建取消日志为 info 级别 `tenant_create_canceled`，超时日志为 error 级别
`tenant_create_timeout`；真实创建失败仍为 `tenant_create_failed`。

配置和 Source Policy 完成后才发布 `active` 管理元数据，模板写入失败可重试。
状态缓存回填会校验读取标记，避免较早开始的读取覆盖已经完成的禁用、删除或缓存失效。
本地创建仍需在保护范围内遍历和发布目录，但临时目录清理在租户读写保护释放后进行；
请求本身仍会等待清理结束，清理期间也禁止关闭存储后重新打开同一目录。

新租户首次写入仍可自动初始化，但会先保存完整的 `active` 管理元数据及创建、更新时间，
再发布图数据；`InitTenant` 也使用相同的元数据保护。已有 manifest 却缺少元数据时，
不会视为新租户，写入及新 WAL 接收返回 HTTP 409 / `repair_required`。
详情和列表中的 `exists:false` 表示管理元数据缺失。应先核实预期生命周期状态再显式
修复，普通写入不会自动补回记录。

逐对象创建、克隆、恢复和迁移会在图数据发布前写入 `initializing` 管理记录。
中途失败保留该记录，并阻止普通数据 API 读写；应重试原生命周期操作，不能用
`enable` 或普通 repair 将半成品直接启用。创建重试必须使用原请求参数；
`initialization_operation` 和 `initialization_hash` 标识未完成操作，不保存请求正文。
本地目录发布要求临时副本包含有效且已完成的管理元数据；迁移也拒绝尚在
`initializing` 的源租户。对象存储覆盖仍非原子操作：失败后阻止访问部分替换的数据，
但不会自动回滚旧图。

应升级所有共享租户存储的实例（包括全部 Raft 副本）后再恢复写入和生命周期操作。
不支持新旧版本混合写入：旧写入方不会创建新的管理记录，旧读取方不能读取新的未完成
元数据表示。显式 purge（包括 HA 副本退役/丢弃）仍会按原设计连同图数据一起删除
管理元数据。

定位管理元数据缺失时，按 `tenant` 和 `trace_id` 关联以下日志：

| event | 关键证据 |
|---|---|
| `tenant_create_started` | 调用方 `remote_addr`、`user_agent`、可用时的请求截止时间，以及是否提供配置/Source Policy |
| `tenant_create_fallback` | 快速通道未命中的 `reason`，区分 `metadata_missing`、`metadata_deleted`、`metadata_read_error`、缓存未预热等 |
| `tenant_create_state` | `metadata_exists`、`metadata_status`、`manifest_exists`、`manifest_version`；`reason=unmanaged_existing` 表示已有 manifest 但缺少管理元数据 |
| `tenant_metadata_read_failed` | 读取、格式、解码或租户标识校验失败；不会将这些错误记录成“不存在” |
| `tenant_metadata_missing_after_present` | 同一缓存项曾确认元数据存在，刷新后首次发现缺失；进程重启或缓存失效/淘汰后不保证保留这段历史 |
| `tenant_lifecycle_phase_started` / `tenant_lifecycle_phase` | 阶段开始/结束、`duration_ms`、`success`、错误和取消状态；`metadata.write` 表示元数据写入 |
| `tenant_metadata_deleted` | purge 确认删除了管理元数据，包含 `operation_id` |
| `tenant_write_rejected` | `reason=metadata_missing`：已有图数据却缺少管理元数据，拒绝写入 |
| `tenant_migration_rejected` | `reason=metadata_missing`：源租户或迁移临时副本缺少管理元数据；`operation=migration` |
| `tenant_create_cleanup_deferred` | journal 尚需恢复或无法检查时保留临时目录 |

存储日志包含 `instance_id`、逻辑 `metadata_key` 和 `staging`，不记录元数据正文。
`staging=true` 的写入成功只表示临时构建成功；本地租户还需看到
`phase=create.publish, success=true` 才能确认正式目录发布成功。
本地备份恢复使用 `phase=restore.publish` 标记目录发布。

Tracing 新增 `graphdb.storage.tenant.metadata.read`，其
`graphdb.tenant.metadata.result` 区分 `present`、`missing`、`read_error`、
`invalid_format`、`decode_error` 和 `tenant_mismatch`。创建阶段包括
`create.pause_ingest`、`create.lock_read_views`、`create.lock_maintenance`、
`create.build`、`create.templates`、`create.lock_directory`、`create.link_tree`、
`create.publish` 和 `create.cleanup`，完整 span 名称均以 `graphdb.storage.tenant.`
开头。`create.link_tree` 还记录遍历目录数、文件数、硬链接数和保留的 staging 文件数。

这些日志可区分未完成初始化、显式 purge、读取失败和“曾存在后缺失”。历史版本已经
发布的半初始化租户、进程外删除、数据卷更换或迁移导致的缺失，仍需结合变更记录核实；
不能仅凭 `missing` 断言文件被某个进程删除，也不会自动重写已有租户的配置。

实际迁移要求源租户有有效的管理元数据（存储前缀下的
`tenants/<tenant>/metadata.parquet`），目标为空或指定覆盖均不能绕过。
离线复制在接触目标前检查源元数据，发布前再次校验临时副本；分片导出和安装也使用
相同约束。迁移保留源租户的启用、禁用或软删除状态，不自动补成 `active`。
历史租户或损坏数据缺少元数据时，应先核实原本的生命周期状态，恢复或显式初始化
源端管理元数据，再重试迁移，不能将“缺失”直接解释为“启用”。`-dry-run` 仍只清点
对象，其成功不代表已满足迁移条件。

列出：

```sh
curl -sS "$WRITER/v1/tenants"
curl -sS "$WRITER/v1/tenants?include_legacy=true"
curl -sS "$WRITER/v1/tenants?details=true"
```

大量租户使用有界分页和租户 ID 搜索：

```sh
curl -sS "$WRITER/v1/tenants?limit=25&q=team"
curl -sS --get "$WRITER/v1/tenants" \
  --data-urlencode 'limit=25' --data-urlencode 'q=team' \
  --data-urlencode 'cursor=team-025'
```

响应包含 `tenants`、匹配的 `total`，存在后续页时才包含 `next_cursor`。
下一页使用响应中的游标并保持原搜索条件；上面的 `team-025` 仅为示例。
`limit` 范围为 1–200；只传 `q` 或 `cursor` 时默认 50。搜索按 ID 子串匹配、
不区分大小写，不匹配名称。分页读取实时数据，不提供同一快照的隔离。
不传分页参数仍返回原有全量列表。`include_legacy=true` 会扫描存储前缀，
只在需要显式发现历史租户时启用。注册表 ID 仍整体读取，仅当前页的元数据和
manifest 读取量受限。[控制台](../management-ui.zh-CN.md#大量租户)和
[SDK](sdk.zh-CN.md#租户分页)使用此接口。

查看：

```sh
curl -sS "$WRITER/v1/tenants/demo"
```

更新元数据：

```sh
curl -sS -X PUT "$WRITER/v1/tenants/demo" \
  -H 'Content-Type: application/json' \
  -d '{"name":"Demo CMDB","labels":{"env":"prod"}}'
```

禁用和启用：

```sh
curl -sS -X POST "$WRITER/v1/tenants/demo/disable"
curl -sS -X POST "$WRITER/v1/tenants/demo/enable"
```

软删除：

```sh
curl -sS -X DELETE "$WRITER/v1/tenants/demo"
```

软删除后清理对象数据：

```sh
curl -sS -X POST "$WRITER/v1/tenants/demo/purge?force=true"
```

克隆：

```sh
curl -sS -X POST "$WRITER/v1/tenants/demo/clone" \
  -H 'Content-Type: application/json' \
  -d '{"target_tenant_id":"demo-repro","name":"Demo Repro"}'
```

## Source Policy

读取：

```sh
curl -sS "$WRITER/v1/source-policy" -H 'X-Tenant-ID: demo'
```

更新：

```sh
curl -sS -X PUT "$WRITER/v1/source-policy" \
  -H 'X-Tenant-ID: demo' \
  -H 'Content-Type: application/json' \
  -d @examples/source-policy.json
```

推荐基线：

```json
{
  "default_priority": 0,
  "sources": [
    {"name": "manual", "priority": 1000},
    {"name": "agent", "priority": 100},
    {"name": "cloud", "priority": 50},
    {"name": "aws", "priority": 50}
  ],
  "field_aliases": [
    {
      "source": "aws",
      "kind": "host",
      "aliases": {
        "privateIpAddress": "private_ip",
        "instanceName": "hostname"
      }
    },
    {
      "source": "agent",
      "aliases": {
        "host_name": "hostname"
      }
    }
  ],
  "field_priorities": [
    {
      "source": "aws",
      "kind": "host",
      "fields": {
        "hostname": 1200,
        "private_ip": 900
      }
    }
  ]
}
```

`field_aliases` 只在写入时重写顶层实体字段。保存的图、索引、查询 DSL、
scan 和 export API 只暴露规范字段名。`field_priorities` 同样使用规范字段名，
只改变字段级合并归属，不改变实体级 source priority。

## Tenant Config

读取：

```sh
curl -sS "$WRITER/v1/tenant-config" -H 'X-Tenant-ID: demo'
```

更新：

```sh
curl -sS -X PUT "$WRITER/v1/tenant-config" \
  -H 'X-Tenant-ID: demo' \
  -H 'Content-Type: application/json' \
  -d @examples/tenant-config.json
```

配置区段：

- `backpressure`：对象延迟阈值、CAS 冲突窗口、commit tail 阈值和重试提示；
- `quota`：租户最大实体数和边数；
- `maintenance`：自动 compact、GC 间隔、保留策略、小文件阈值和孤立索引清理；
- `indexes`：自动重建行为。

根据字段不同，`0` 通常表示没有配额或关闭阈值。

开启 S3 索引优化且已有完整快照和分片目录时，小文件条件要求的新增提交数取
以下值中的最小值，包括 100、`small_file_object_threshold`、正数
`compact_commit_tail_threshold` 的一半和生效的正数背压阈值 `max_commit_tail`
的一半。除法向下取整。原有对象类条件的 16 个版本下限仍然生效。更低的显式
提交尾阈值可以直接触发压实。租户配置本身不会被改写。

成功批次回执可通过 `maintenance.ingest_receipt_max_age_seconds` 设置保留时间
（单位秒，例如 `43200` 表示 12 小时）。省略时继承全局自动清理策略，默认开启并
保留 `12h`；显式 `0` 关闭该租户回执自动清理，正数覆盖保留期。全局配置
`GRAPHDB_INGEST_RECEIPT_GC_ENABLED=false` 可关闭所有租户的回执自动清理，
`GRAPHDB_INGEST_RECEIPT_MAX_AGE=12h` 控制默认保留窗口，两项修改后重启生效。
后台维护和租户 `gc_interval_seconds` 必须启用。保留时间从
批次完成时计算，幂等重放不会续期；保留期内的重放和批次查询保持原有行为。
应按上游可能重试、重放和查询的最长窗口配置；缩短配置也适用于已有回执，
增大配置不能恢复已经清理的回执。更新租户配置时请保留其他已有设置。
详见 [GC 回执清理](tasks-maintenance.zh-CN.md#gc)。

## Tenant Usage

```sh
curl -sS "$WRITER/v1/tenant-usage" -H 'X-Tenant-ID: demo'
```

使用 tenant usage 观察对象数、字节数和分类增长，再决定是否启用硬配额。

## CLI

```sh
go run ./cmd/graphdb list-tenants
go run ./cmd/graphdb tenant demo
go run ./cmd/graphdb create-tenant demo
go run ./cmd/graphdb set-tenant-metadata demo metadata.json
go run ./cmd/graphdb disable-tenant demo
go run ./cmd/graphdb enable-tenant demo
go run ./cmd/graphdb delete-tenant demo
go run ./cmd/graphdb purge-tenant demo --force
go run ./cmd/graphdb clone-tenant demo demo-repro
go run ./cmd/graphdb source-policy demo
go run ./cmd/graphdb set-source-policy demo examples/source-policy.json
go run ./cmd/graphdb tenant-config demo
go run ./cmd/graphdb set-tenant-config demo examples/tenant-config.json
go run ./cmd/graphdb tenant-usage demo
```

若要从配置存储中永久清理所有受管和 legacy 租户，使用带保护的脚本，并先
用 `--dry-run` 检查目标：

```sh
GRAPHDB_BIN=./graphdb scripts/purge_all_tenants.sh --dry-run
GRAPHDB_BIN=./graphdb scripts/purge_all_tenants.sh
```

## 备份自动化

单机的 `backup` 配置控制 S3 定时快照、失败退避、保留清理和可选恢复演练。Raft 拒绝开启内置备份自动化，应由外部调度调用[集群备份 API](../raft-operations.zh-CN.md)；详见[备份自动化指南](../object-backup.zh-CN.md#自动备份)。
