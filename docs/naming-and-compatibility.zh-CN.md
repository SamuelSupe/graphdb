# GGraphDB 版本与兼容性

[English](naming-and-compatibility.md) · [部署与升级](user/release-deployment.zh-CN.md) · [已发布版本](https://github.com/SamuelSupe/graphdb/releases)

## 版本标识

| 标识 | 对象存储版 |
| --- | --- |
| Git 分支和发布标签 | `3.0` 和 `v3.2.1` |
| 产品、Go SDK、Python SDK 及 OpenAPI 版本 | `3.2.1` |
| Go 模块 | `github.com/SamuelSupe/graphdb/v3` |
| Go SDK 导入路径 | `github.com/SamuelSupe/graphdb/v3/sdk/go/graphdb` |
| HTTP API 命名空间 | `/v1/...` |
| 逻辑图摘要 | `sha256-shards-v2:` 后接 64 位小写十六进制数字 |

下载时请指定标签。GitHub 的 **Latest** 仍指向 `main` 上的 2.x 本地磁盘版。
HTTP 命名空间和摘要算法分别拥有独立的版本号。接口路径或摘要格式相同，不能据此判断存储兼容性。

## 安装与升级

- **新安装。** 使用新 S3 存储桶或独立前缀。`GRAPHDB_STORAGE=memory` 仅用于临时测试。
  默认协调模式 `s3cas` 依赖对象存储的条件写入。`embedded` 或 `remote`
  模式还可能在图数据对象之外保存协调器持久状态。
- **从 3.0.0、3.1.x 或 3.2.0 升级。** 安排维护窗口，排空待处理 WAL 批次，完整备份对象前缀和协调器状态。
  保留写入实例标识、WAL 分片数和协调器成员配置。
  停机顺序和升级后检查见[升级与恢复](user/release-deployment.zh-CN.md#升级与恢复)。
  混合版本运行和原地降级均未经验证。3.2.1 会单独记录已解决的 WAL 重试。
  如果对象存储不支持条件删除，换回旧写入程序可能再次显示已解决的失败。
  需要回退时，请在隔离环境中恢复升级前的备份。
- **从 v2.8.2 单机版迁移。** 使用带有 `upgrade-2.8` 的分支构建，将[离线归档迁移到新的 S3 前缀](user/upgrade-2.8.zh-CN.md)。v3.2.1 发布包尚无此命令。
- **其他 2.x 或 1.x 部署。** 需单独规划逻辑迁移。本地数据目录、副本目录或历史备份桶
  无法直接作为 3.x 主存储。迁移后的数据、查询结果和应用行为验证通过前，请保留原环境。

## 数据与 API 契约

- **写入。** 在 JSON 请求体中设置 `idempotency_key`。在原结果的保留期内，重试时
  保持请求内容和幂等键一致。可使用 `expected_version` 防止覆盖期间发生的变更。
- **采集。** WAL 模式下，`POST /v1/ingest/batches` 可能返回 HTTP 202。
  请带租户头轮询返回的 `status_url`，也可在提交时发送 `Prefer: wait=committed`。
  收到终态结果后还应检查单条失败项。
- **读取。** 将已提交的 `version` 作为同一租户的 `min_version`，该值是可接受的版本下限。
  要读取指定的保留版本，使用 `GET /v1/graph/at?version=...`。按时间读取时改用 `at`。
- **摘要。** 提交结果的 `data_hash` 标识逻辑图内容，与版本号和运行时间戳无关。
  发行包校验和用于核对文件字节。响应字段详见 [OpenAPI](openapi.yaml)。
- **查询格式。** JSON DSL 使用 `POST /v1/query`，GraphQL 文档使用
  `POST /v1/query/graphql`。已弃用的 `/v1/query/gql` 接口接收旧版
  `FIND` 和 `MATCH` 文本语言。

## 历史资料

[2.8.1 兼容性指南](https://github.com/SamuelSupe/graphdb/blob/v2.8.1/docs/naming-and-compatibility.zh-CN.md)
记录旧版本的本地磁盘格式、重放规则、Raft 协议窗口和回退限制。
历史部署流程和性能结果只适用于相应版本。3.x 可在 `remote` 模式下用 Raft 协调元数据，
图数据仍保存在 S3。

## 构建工具链

模块声明 Go 1.25.0，工具链指定为 Go 1.27.3。发行构建使用 Go 1.27.3，
可用 `graphdb version` 核对产品版本、提交、构建日期和编译器。
[Python SDK](../sdk/python/README.md) 需要 Python 3.10 或更高版本。
