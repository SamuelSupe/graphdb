# 从 GGraphDB v2.8.2 单机版迁移到 3.x

[English](upgrade-2.8.md) · [部署与恢复](release-deployment.zh-CN.md) · [v2.8.2 离线归档](https://github.com/SamuelSupe/graphdb/blob/v2.8.2/docs/product-operations.zh-CN.md#完整运行状态灾备)

本流程需要停写。源端支持 **v2.8.2 单机版** 的 `direct` 和 `wal` 模式。目标使用新的 S3 存储桶或独立前缀、默认的 `s3cas` 协调方式，以及带有 `upgrade-2.8` 命令的 3.x 程序。**此命令尚未包含在 v3.2.1 发布包中。** 可在 `3.0` 分支根目录使用 Go 1.27.3 执行 `go build -mod=readonly -o ./graphdb-3 ./cmd/graphdb`，并运行 `./graphdb-3 help` 确认。

此工具不接受 Raft 副本归档，也不支持原地替换、滚动升级或在线追增量。不要把 2.x 目录直接上传到 3.x 主存储。先用隔离的测试前缀演练，按实际备份、校验、上传和索引重建耗时安排维护窗口。

## 1. 冻结源端并制作归档

1. 暂停所有生产者、自动重试和维护任务。记录租户清单、各租户图版本、关键查询、采集游标和待确认的批次。等待在途请求结束，确认任务没有排队或执行中。WAL 模式下检查 `GET /v1/readiness` 的 `ingest_wal.pending` 降为 0，并逐一核对 HTTP 202 对应的终态和失败项。
2. 正常停止 v2.8.2，保持原数据目录不变。以原服务环境运行以下命令。归档路径必须位于数据和 WAL 目录之外，且文件尚不存在。

```sh
/opt/graphdb-2.8.2/graphdb version
/opt/graphdb-2.8.2/graphdb runtime-backup /backup/source-282.runtime
```

确认版本为 `2.8.2`。归档清单没有完整的源版本号。沿用原来的 `GRAPHDB_DATA_DIR`、`GRAPHDB_PREFIX`、`GRAPHDB_INGEST_MODE` 和 `GRAPHDB_INGEST_WAL_DIR`。如果把 WAL 模式改成 direct，备份可能遗漏外置 WAL，目标端无法从归档发现遗漏。不要使用普通租户备份代替这个归档，它缺少回执和查询模板。

## 2. 在目标环境预检并迁移

使用独立的目标环境，保持 3.x 服务停止。按[部署指南](release-deployment.zh-CN.md)配置 S3 端点、区域、存储桶、访问凭据及路径风格。对象存储需支持条件写入。以下命令沿用这些变量。

```sh
export GRAPHDB_STORAGE=s3 GRAPHDB_COORD_MODE=s3cas GRAPHDB_MODE=all
export GRAPHDB_PREFIX=graphdb-3-migration
archive=/backup/source-282.runtime
./graphdb-3 upgrade-2.8 --archive "$archive" --all-tenants
./graphdb-3 upgrade-2.8 --archive "$archive" --all-tenants --apply
```

只迁移一个租户时，将两处 `--all-tenants` 都换成 `--tenant acme`。保留原租户 ID。即使只选一个租户，也会校验整份归档及源端 WAL。使用 `--max-bytes` 限制整个解压流，默认上限为 1 TiB。为 `TMPDIR` 预留选中租户的解压空间和回执展开空间。执行时按租户加载图，内存还需容纳最大租户的图和索引构建过程。

- 默认只预检。检查归档 SHA-256、WAL、租户状态、图和回执后，核对 JSON 中的 `version`、`data_hash`、实体、边、回执、模板和索引定义数量。新目标返回 `ready`。预检不测试目标写入权限。
- `--apply` 先预检整批，再逐租户写入。目标租户在 `initializing` 期间禁止普通写入。工具重建索引，从存储重新加载图、核对摘要和附属数据，检查索引健康，最后发布租户。成功返回 `migrated`。已彻底清理且仅保留完成标记的租户返回 `skipped_purged`。删除中、未恢复完成或仍有残留的租户会阻止升级。
- 如果迁移中断，保持停写，使用**原归档、相同目标和参数**重跑。必要时等待原写入租约到期。已发布且核验一致的租户返回 `already_migrated`，未完成的租户会显示 `resumed: true`。批次之间没有整体回滚。归档摘要不同、目标已有其他数据或图版本改变时，命令拒绝覆盖。若源端需要恢复 WAL 或重新备份，请换一个空目标前缀重新演练。

## 3. 验收和回退

启动新服务，先保持业务写入关闭。核对租户列表、启用状态、快照、关键查询、索引健康、采集游标和旧批次回执。确认后再切换客户端并从已核对的游标继续。HTTP 仍使用 `/v1`，Go SDK 导入路径改为 `github.com/SamuelSupe/graphdb/v3/sdk/go/graphdb`。

| 内容 | 处理方式 |
| --- | --- |
| 最新已提交图、版本、模型、租户元数据及禁用状态、配置、来源策略、关系约束 | 保留，旧版图历史不随迁 |
| 自定义索引、保存的查询 | 复制定义和模板，按新图重建索引 |
| 提交幂等记录、批次回执及别名、采集检查点、死信 | 迁移源端仍保留的记录。未物化的游标可由批次记录推导 |
| WAL 失败尝试 | 按原写入方身份保留。要查询这些记录，保持相同的 WAL owner 和路由 |
| 历史任务、旧 WAL 文件、旧租约、备份调度和服务环境变量 | 不迁移。按需重新配置 |

源端已过期或已清理的回执无法重建。不要无条件重放积压请求。切流前保留原程序、配置、数据目录及归档。新环境尚未接收写入时，可停止新服务并切回源端。新环境一旦接收写入，先停写并核对、补齐新增数据，直接切回会丢失这些变更。
