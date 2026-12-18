# GGraphDB 2.x：quickstart

适用于 **GGraphDB 2.8.2**；[发行验证](../release-checklist.md#282-qualification)与[版本边界](../naming-and-compatibility.zh-CN.md)。

[English](quickstart.md)

本指南用一张只有两个实体的图演示从写入到查询的完整流程。启动单机服务后，创建一个租户，再从 Alice 沿 `works_at` 关系找到她所在的公司 ACME。

## 1. 启动服务

准备好 Git、Docker Compose 和 curl，在新目录中执行以下命令。如果已有该版本源码，在仓库根目录执行最后一行即可。

```sh
git clone --branch v2.8.2 https://github.com/SamuelSupe/graphdb.git
cd graphdb
docker compose up -d --build
```

等待服务启动，检查就绪状态。后续命令都在仓库根目录执行，以便读取示例文件。

```sh
curl -fsS http://127.0.0.1:8080/v1/readiness
```

## 2. 创建租户

示例使用一个新租户 `demo`。后面的写入和查询请求都通过 `X-Tenant-ID` 选择这个租户。

```sh
curl -fsS -X POST http://127.0.0.1:8080/v1/tenants \
  -H 'Content-Type: application/json' \
  -d '{"tenant_id":"demo","name":"Demo"}'
```

## 3. 写入实体和关系

[示例提交](../../examples/commit.json) 会创建 `person:alice`、`company:acme` 两个实体，以及从前者指向后者的一条有向边。

```sh
curl -fsS -X POST http://127.0.0.1:8080/v1/commits \
  -H 'X-Tenant-ID: demo' \
  -H 'Content-Type: application/json' \
  -H 'Idempotency-Key: demo-commit-001' \
  --data @examples/commit.json
```

## 4. 查询 Alice 所在的公司

[邻居查询](../../examples/query-neighbors.json) 从 `person:alice` 出发，只沿 `works_at` 类型的出边查找。

```sh
curl -fsS -X POST http://127.0.0.1:8080/v1/query \
  -H 'X-Tenant-ID: demo' \
  -H 'Content-Type: application/json' \
  --data @examples/query-neighbors.json
```

返回结果中，`results[0].entity.id` 应为 `company:acme`。更多示例见[读取与查询](read-query.zh-CN.md)。

## 管理控制台

服务启动后，在合并或管理监听器打开 `/ui/`。控制台支持中英文切换、租户搜索／分页、
数据浏览、查询、模型和运维。分离监听器时使用管理端口，见[控制台连接与授权](../management-ui.zh-CN.md#连接与授权)。

## 存储与部署

默认部署使用单机单进程和持久化本地目录。新安装及替换 1.x 使用新目录；已有 2.0/2.1/2.2
目录可在停止旧进程后沿用。版本与兼容性见[版本边界](../naming-and-compatibility.zh-CN.md)。

同一发行程序支持独立副本目录的 [Raft](../raft-ha.zh-CN.md) 和[租户分片](../sharding.zh-CN.md)。集群管理与升级见 [Raft 运维手册](../raft-operations.zh-CN.md)。

对同一目录执行离线 CLI 前须先停止服务。在线操作使用 HTTP API。详见[本地磁盘指南](../local-disk.zh-CN.md)和[用户指南](README.zh-CN.md)。
