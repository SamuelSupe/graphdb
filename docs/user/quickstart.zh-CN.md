# GGraphDB 3.1.1 快速上手

[English](quickstart.md) · [发行版部署](release-deployment.zh-CN.md) · [Go 和 Python SDK](sdk.zh-CN.md)

请使用 `3.0` 分支发布的 [v3.1.1](https://github.com/SamuelSupe/graphdb/releases/tag/v3.1.1)。
GitHub 的 **Latest** 仍指向 2.x。本地磁盘版请参阅 [2.8.1 快速上手](https://github.com/SamuelSupe/graphdb/blob/v2.8.1/docs/user/quickstart.zh-CN.md)。

## 1. 选择一种启动方式

**临时内存环境。** 按[发行包安装步骤](release-deployment.zh-CN.md)设置程序路径变量
`graphdb`，在同一个终端执行以下命令。停止进程后，内存中的数据会丢失。

```sh
GRAPHDB_ADDR=127.0.0.1:8080 GRAPHDB_STORAGE=memory "$graphdb" serve
```

**可保留数据的 Compose 示例。** 也可以从指定版本的源码启动 Docker Compose。
已有 v3.1.1 源码时，在仓库根目录执行最后一条命令即可。

```sh
git clone --depth 1 --branch v3.1.1 https://github.com/SamuelSupe/graphdb.git graphdb-v3.1.1
cd graphdb-v3.1.1
docker compose up -d --build
```

[Compose](../../docker-compose.yml) 启动使用命名数据卷的 MinIO、监听 8080 端口的
`all` 实例和监听 8082 端口的只读实例。示例凭据仅用于本地体验。
已有 S3 存储桶的部署方式见[发行版部署](release-deployment.zh-CN.md)。

## 2. 检查就绪状态

待服务启动后，在另一个终端执行以下命令。

```sh
base=http://127.0.0.1:8080
curl -fsS "$base/v1/health"
curl -fsS "$base/v1/readiness"
```

两个响应的 `status` 应依次为 `ok` 和 `ready`。如果就绪检查返回 HTTP 503，
先检查响应中的对象存储、协调和 WAL 状态，再开始写入。
[管理控制台](http://127.0.0.1:8080/ui/) 默认和 API 共用端口。设置
`GRAPHDB_ADMIN_ADDR` 后，请通过管理端口打开控制台和创建租户。

## 3. 创建租户并提交图数据

请使用全新的演示环境。以下提交与 [examples/commit.json](../../examples/commit.json)
内容相同，创建 Alice 和 ACME 两个实体，并建立从 Alice 指向 ACME 的任职关系。

```sh
curl -fsS "$base/v1/tenants" -H 'Content-Type: application/json' \
  -d '{"tenant_id":"demo","name":"Demo"}'

curl -fsS "$base/v1/commits" -H 'X-Tenant-ID: demo' \
  -H 'Content-Type: application/json' -d '{
    "idempotency_key":"demo-commit-001",
    "mutations":{
      "upsert_relation_types":[
        {"name":"works_at","from_kind":"person","to_kind":"company","directed":true,"cardinality":"many_to_one"}
      ],
      "upsert_entities":[
        {"id":"person:alice","kind":"person","fields":{"name":"Alice","age":31}},
        {"id":"company:acme","kind":"company","fields":{"name":"ACME"}}
      ],
      "upsert_edges":[
        {"id":"edge:alice-acme","type":"works_at","from":"person:alice","to":"company:acme","fields":{"role":"engineer"}}
      ]
    }
  }'
```

空租户首次提交返回 `version: 1`。原样重试提交会得到同一版本和
`idempotent_replay: true`。修改提交内容后请使用新的幂等键。

## 4. 读取已提交的版本

将提交返回的版本作为 `min_version` 传入。要通过 Compose 的独立只读实例查询，
先执行 `base=http://127.0.0.1:8082`。

```sh
curl -fsS "$base/v1/query" -H 'X-Tenant-ID: demo' \
  -H 'Content-Type: application/json' \
  -d '{"op":"match","kind":"person","filters":{"name":"Alice"},"limit":10,"min_version":1}'
```

在 `results` 中应能看到 `person:alice`。如果另用 WAL 模式向
`POST /v1/ingest/batches` 提交采集批次，HTTP 202 表示已接收。请带租户头在写入端
轮询响应中的 `status_url`，等状态为 `committed` 后使用 `result.version`。
也可在提交批次时加上 `Prefer: wait=committed`，直接检查返回的处理结果。

按 Ctrl+C 可停止前台服务。使用 Compose 时，在源码目录执行 `docker compose down`
可停止服务并保留 MinIO 数据卷。
