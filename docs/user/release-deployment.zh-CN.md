# 部署 GGraphDB 3.2.1

[English](release-deployment.md) · [快速上手](quickstart.zh-CN.md) · [v3.2.1 发行版](https://github.com/SamuelSupe/graphdb/releases/tag/v3.2.1)

请按 **v3.2.1** 标签下载对象存储版。GitHub 的 **Latest**
仍指向 `main` 上的 2.x 系列。原本地磁盘版和 Raft 部署请参阅
[2.8.2 发行版部署指南](https://github.com/SamuelSupe/graphdb/blob/v2.8.2/docs/user/release-deployment.zh-CN.md)。

## 选择一种发行包安装

以下两种方式任选其一。准备一个空目录，并确认已安装 `curl` 和 `tar`。
每个发行包都配有同名的 `.sha256` 文件。校验通过且程序报告的版本为
`v3.2.1` 后再继续。请在同一终端启动服务，以便沿用 `graphdb` 路径变量。

### Linux 单平台包

| 架构 | 发行包 |
| --- | --- |
| x86_64 | `graphdb-v3.2.1-linux-amd64.tar.gz` |
| aarch64 | `graphdb-v3.2.1-linux-arm64.tar.gz` |

```sh
case "$(uname -m)" in
  x86_64) arch=amd64 ;;
  aarch64|arm64) arch=arm64 ;;
  *) echo 'Unsupported architecture' >&2; exit 1 ;;
esac
archive="graphdb-v3.2.1-linux-$arch.tar.gz"
url="https://github.com/SamuelSupe/graphdb/releases/download/v3.2.1/$archive"
curl -fL -o "$archive" "$url" &&
curl -fL -o "$archive.sha256" "$url.sha256" &&
sha256sum -c "$archive.sha256" &&
tar -xzf "$archive" &&
graphdb="$PWD/${archive%.tar.gz}/graphdb" &&
"$graphdb" version
```

### 完整发行包

`graphdb-v3.2.1.tar.gz` 包含源码、SDK 和以下可执行程序。

| 平台 | 解压后的路径 |
| --- | --- |
| Linux AMD64 | `v3.2.1/bin/graphdb-linux-amd64` |
| Linux ARM64 | `v3.2.1/bin/graphdb-linux-arm64` |
| macOS Apple Silicon | `v3.2.1/bin/graphdb-darwin-arm64` |

以下命令使用 `shasum` 校验。Linux 上如果没有 `shasum`，可将校验命令
替换为 `sha256sum -c "$archive.sha256"`。

```sh
archive=graphdb-v3.2.1.tar.gz
case "$(uname -s)-$(uname -m)" in
  Linux-x86_64) platform=linux-amd64 ;;
  Linux-aarch64|Linux-arm64) platform=linux-arm64 ;;
  Darwin-arm64) platform=darwin-arm64 ;;
  *) echo 'Unsupported platform' >&2; exit 1 ;;
esac
url="https://github.com/SamuelSupe/graphdb/releases/download/v3.2.1/$archive"
curl -fL -o "$archive" "$url" &&
curl -fL -o "$archive.sha256" "$url.sha256" &&
shasum -a 256 -c "$archive.sha256" &&
tar -xzf "$archive" &&
graphdb="$PWD/v3.2.1/bin/graphdb-$platform" &&
"$graphdb" version
```

## 连接 S3 存储

临时内存实例和使用 MinIO 的 Docker Compose 示例见[快速上手](quickstart.zh-CN.md)。
如果已有 S3 兼容服务，请先创建存储桶，新部署使用独立前缀。以下示例假设本地
9000 端口已提供对象存储服务。请按实际环境修改端点、区域、桶名和前缀。
默认的 `s3cas` 模式要求对象存储支持 `If-Match` 和 `If-None-Match` 条件写入。

可通过 AWS SDK 凭据链提供凭据，或同时注入 `GRAPHDB_S3_ACCESS_KEY_ID` 和
`GRAPHDB_S3_SECRET_ACCESS_KEY`。手动注入临时凭据时，还需提供
`GRAPHDB_S3_SESSION_TOKEN`。

```sh
GRAPHDB_ADDR=127.0.0.1:8080 \
GRAPHDB_STORAGE=s3 \
GRAPHDB_S3_ENDPOINT=http://127.0.0.1:9000 \
GRAPHDB_S3_REGION=us-east-1 \
GRAPHDB_S3_BUCKET=graphdb \
GRAPHDB_PREFIX=graphdb-demo \
GRAPHDB_MODE=all \
GRAPHDB_COORD_MODE=s3cas \
GRAPHDB_INSTANCE_ID=demo-writer-1 \
GRAPHDB_INGEST_MODE=wal \
GRAPHDB_INGEST_WAL_SHARDS=1 \
"$graphdb" serve
```

在另一个终端检查进程和就绪状态。

```sh
curl -fsS http://127.0.0.1:8080/v1/health
curl -fsS http://127.0.0.1:8080/v1/readiness
```

确认 `status` 为 `ready` 后，[提交并查询图数据](quickstart.zh-CN.md)。
示例只监听本机回环地址。对外开放前，请配置认证、租户访问控制和 TLS。

## 选择角色与协调方式

- `GRAPHDB_MODE=all` 同时处理读写。独立部署时，将写入发往 `writer`，查询发往
  `reader`。同一部署的实例使用相同的存储桶、前缀和协调模式。每个写入实例
  使用不同的 `GRAPHDB_INSTANCE_ID`。
- `GRAPHDB_COORD_MODE=s3cas` 使用 S3 条件写入。`embedded` 在服务进程内运行
  协调器，不支持独立的 `reader`。协调器使用本地存储时，应持久化
  `GRAPHDB_COORD_DATA_DIR`。
- `GRAPHDB_COORD_MODE=remote` 通过 `GRAPHDB_COORD_ENDPOINTS` 连接协调器。
  先启动 `graphdb coord serve` 进程，再启动客户端服务。使用本地存储时，
  每个协调器成员应使用独立的持久化目录。
- `GRAPHDB_INGEST_MODE=wal` 启用异步采集，程序默认使用 `direct`。
  [SDK 指南](sdk.zh-CN.md)说明了如何在收到 WAL 回执后检查最终结果。
- `GRAPHDB_WRITE_MAX_PER_TENANT` 限制普通写入，默认每租户 `1`。在 WAL 模式下，
  `GRAPHDB_INGEST_WAL_MAX_PER_TENANT` 可单独设置受理并发数（`1` 至 `4`）。
  两项都未设置时，WAL 默认每租户 `2`。只显式配置普通写入上限时，WAL 沿用该共享上限。
  将 WAL 设置为 `0` 也会恢复共享模式。将其设置为 `1` 则独立串行受理。
- 独立模式下，积压、索引或存储压力会让该租户的新 WAL 请求串行受理。普通写入和 WAL
  仍共享全局写入名额和排队超时规则。受理后会先释放名额，再按需等待提交。
  在相同持久化条件下对比 `min_version` 读取耗时、待处理字节、索引延迟、限流和内存。
  增加 WAL 分片数不会拆分同一租户的请求。
- 独立受理上限为 `2` 至 `4` 时，同租户排队达到 12 批即可提前刷新。启用 S3 WAL 优化且
  `GRAPHDB_INGEST_FLUSH_INTERVAL` 不超过 1 秒时，提前刷新门槛为 4 批。
  与突发连续重叠的后续队列一般最多再合并 50 ms，更短的配置间隔优先。慢请求已消耗
  刷新间隔时，调度器会为正在受理的同租户请求留出有界的合并时间。低频写入仍可能等到
  配置间隔（默认 `10s`）。共享模式及独立上限 `1` 保留原调度。
  提前刷新可能增加 PUT 和受理延迟，参见 [S3 调优](s3-performance.zh-CN.md)
  和 [3.2 的突发对照](../wal-burst-3.2.zh-CN.md)。
- 新建的实体页和边索引页首次读取时才缓存正文，首读可能增加对象 GET。
  评估内存时请一并记录读取流量、索引追平耗时和进程 RSS 峰值。
  缓存预算不限制整个 Go 堆，也不包含对象存储服务的内存。

<a id="从-20-升级"></a>

## 升级与恢复

**从 v2.8.2 单机版迁移。** 本分支已提供[离线迁移命令和验收步骤](upgrade-2.8.zh-CN.md)。需要包含 `upgrade-2.8` 的新构建，v3.2.1 发布包不含此命令。

**其他 2.x 部署。** 3.x 服务不能直接打开 2.x 数据目录。请保留原环境，
在新存储桶或独立前缀中单独规划和验证逻辑迁移，再切换流量。

**从 3.0.0、3.1.x 或 3.2.0 升级。** 请安排维护窗口，统一升级所有节点。
混合版本运行和原地降级均未经验证。

1. 暂停写入方，等待在途请求结束。对启用 WAL 的每个写入实例，检查
   `/v1/readiness` 中的 `ingest_wal.pending`，直到待处理数量归零。
   核对已接收批次的最终回执及失败项，并记录代表性租户的版本和查询结果。
2. 正常停止 GraphDB 各服务，再停止所有远程协调器。完整备份对象前缀下的内容，
   包含 WAL 段、检查点和回执，同时保存协调器数据、配置及成员标识。确认备份
   可恢复后再替换程序。
3. 在全部停机期间，将所有服务和协调器程序统一替换为 3.2.1。沿用原存储桶、
   前缀、协调模式、成员配置、`GRAPHDB_INGEST_WAL_SHARDS` 和每个实例原先
   配置的 `GRAPHDB_INSTANCE_ID`。
4. 先启动远程协调器，再启动写入服务和只读实例。核对就绪状态、WAL 恢复、
   租户版本和代表性查询结果。验证幂等写入及带 `min_version` 的只读查询后，
   再恢复流量。

3.2.1 在原始回执之外单独记录已提交 WAL 批次的精确重试。若对象存储不支持条件删除，
即使重试已经成功，旧版写入节点仍可能显示较早的失败记录。

若需恢复至旧版本，先隔离新部署，将已验证的升级前备份恢复到独立环境。
切换流量前需核对并处理备份后接收的写入。不要让旧版程序直接使用 3.2.1
已修改的存储状态。
