# 生产安全边界

适用于 **GGraphDB 2.7.7**；发行资格见[版本验证](release-checklist.md#277-qualification)，升级约束见[版本边界](naming-and-compatibility.zh-CN.md)。

[English](security-deployment.md)

内嵌[管理控制台](management-ui.zh-CN.md)位于管理／合并监听器的 `/ui/`。
网关示例通过 `/admin/ui/` 提供静态界面；每项 API 请求仍执行原有授权检查。
需要限制界面本身访问时，请在静态路由接入会话登录。

GGraphDB 2.x 把认证与授权放在网关或服务网格层。数据库不会把
`X-Tenant-ID` 当成身份凭证；生产部署必须阻止客户端直接访问任一
GGraphDB listener。

## 安全默认值

2.3.10 起，写接口拒绝 Origin authority 与 Host 不一致、null Origin，以及
`Sec-Fetch-Site: cross-site` 的浏览器请求。非空写入 body 要求 `application/json`；
import 另支持 JSONL、CSV 和 octet-stream。无 body 的非浏览器命令继续可用。
反代须保留含端口的公共 Host，NGINX 示例已采用该设置。检查发生在 Raft 提议前，
仍需由网关完成身份认证。

- 默认 `GRAPHDB_PPROF_ENABLED=false`。
- `GRAPHDB_ADDR` 兼容监听永不暴露 pprof。
- 配置 `GRAPHDB_ADMIN_ADDR` 后，数据面和管理面使用独立 listener。
- 启用 pprof 时必须配置不同于 `GRAPHDB_ADDR` 的
  `GRAPHDB_ADMIN_ADDR`，否则启动失败。
- 数据目录由单个进程独占，目录权限只授予 GraphDB 服务账号，并保护持久卷。

推荐生产配置：

```sh
GRAPHDB_ADDR=0.0.0.0:8080
GRAPHDB_ADMIN_ADDR=127.0.0.1:8081
GRAPHDB_PPROF_ENABLED=false
```

管理 listener 应只绑定 loopback、Pod 私有网卡或独立管理网络。pprof
只在故障诊断期间临时启用。

## Listener 职责

未设置 `GRAPHDB_ADMIN_ADDR` 时，除默认关闭 pprof 外，仍使用数据与管理接口合并的 listener。设置后：

| Listener | 接口范围 |
| --- | --- |
| 数据面 | commit、ingest/import、图读取、schema 读取、查询、执行 saved query |
| 管理面 | 租户生命周期、policy/config、任务、索引、维护/control、指标、可选 pprof |
| 两者 | health、readiness、OpenAPI |

管理接口在数据 listener 上返回 `404`，数据写入和查询接口在管理
listener 上返回 `404`。

## 网关契约

参考配置为 `deploy/nginx/graphdb.conf.example`。身份服务需要：

1. 验证 bearer token 或 mTLS 身份；
2. 未授权租户必须拒绝请求；仅在鉴权成功时用响应头
   `X-GraphDB-Tenant-ID` 返回已授权租户；
3. 执行请求头 `X-GraphDB-Required-Roles` 指定的角色要求；管理面鉴权子请求
   只允许 `admin` 和 `operator`；
4. 网关删除客户端提供的所有 `X-Tenant-ID`，再写入已验证租户；
5. 身份、租户或角色校验失败时返回 `401` 或 `403`。

示例终止 TLS 1.2/1.3，并只在网关用 `/admin/` 暴露管理路径。请按实际
身份平台细化角色与路径策略。角色判定应留在身份服务中，因为 NGINX
rewrite 条件会早于 `auth_request` 执行；绝不能透传调用方自行提交的租户
header。

参考角色矩阵：

| 路由类型 | 允许角色 |
| --- | --- |
| 图读取、schema 读取和查询 | `reader`、`writer`、`operator`、`admin` |
| commit、ingest 和 import | `writer`、`operator`、`admin` |
| `/admin/` 生命周期、policy、task、index 和 control | `operator`、`admin` |

身份服务必须把逗号分隔角色解释为 any-of，并把原始 method、URI、身份和
租户一起校验。
网关用 `X-Original-Method` 传递保存的客户端方法，用 `X-Original-URI` 传递原始
URI；两个值都由网关覆盖，不能信任调用方自行提交的同名 header。

网关在公共数据 location 中先保存 NGINX 规范化后的 `$uri`，再执行鉴权子请求，
按保存的路径选择角色。因此 `/v1/%63ommits` 与 `/v1/commits` 都要求写入角色。
旧配置若使用 `map $request_uri $graphdb_data_roles`，须替换为当前模板，执行
`nginx -t` 后重新加载网关；仅升级 GraphDB 程序不会更新已挂载的网关配置。
也不能直接在鉴权子请求中按 `$uri` 分类，因为此时它已经是内部鉴权端点。

`GRAPHDB_GATE_IMAGE=<候选镜像> bash scripts/gateway_gate.sh` 使用真实 TLS 网关和
一次性角色服务，检查编码写路径拒绝只读角色、写入与读取保留认证租户、管理面受保护。
同时验证鉴权子请求保留原始 GET/POST 方法，覆盖调用方伪造的同名 header。
CI 和发布流程运行此门禁；测试服务不代表实际生产身份后端已经通过验收。

WAL 响应使用 `/v1/ingest/batches/{source}/{collector_id}/{batch_id}`。
单机的数据请求和状态查询都发送到同一个 GraphDB 进程。Raft 请求使用同一 HA 入口，副本转发到 Leader；分片入口按租户路由到数据组。WAL 202 是受理，不能视为图已经发布。

## 必须落实的网络控制

- 客户端只能访问 TLS 网关；
- 禁止直接访问数据与管理 listener；
- 持久数据目录只挂载给 GraphDB 服务；
- 重开 WAL 时保留稳定的 `GRAPHDB_INSTANCE_ID`；
- 指标可能包含租户标签和运行状态，必须保护；
- 访问日志与审计日志发送到追加写或集中控制的日志系统。

GGraphDB 当前不提供租户内部的行级授权。需要子租户可见性时，应在上游
强制执行，或拆成独立租户。

## Raft 与分片的私有边界

Raft 私有监听器与独立 admin listener 使用不同端口；例如 Raft 使用 8081 时，admin 可配置 8082，不能复用同一地址。
`/raft/*` 校验共享 Bearer 令牌和集群身份；目录、分片管理及 router 的摘流/诊断接口也要求私有令牌。
这些令牌不是用户身份或租户 RBAC。业务流量仍须经过上述网关认证，生产跨主机传输须配置私有网络或 TLS 隧道。
示例 HAProxy 只提供健康选路，不提供认证或 TLS；不要直接作为互联网入口。

所有副本与 router 逐进程采集诊断，禁止把指标可读或 readiness 成功视为整组健康证明。
部署及升级边界见 [Raft 运维](raft-operations.zh-CN.md) 和 [诊断指标](diagnostics-metrics.zh-CN.md)。

## 租户作用域与平台管理

2.3.8 起，请求带 `X-Tenant-ID` 时，生命周期路径、创建目标与克隆目标必须属于该租户。
恢复任务在返回备份内容或修改目标前校验备份源租户；通用任务入口也强制绑定来源，不能通过参数绕过。
带作用域的恢复演练只允许服务端自动生成的隔离目标；自定义目标租户、前缀及跨租户恢复属于平台操作。
作用域冲突返回 403（`operation_disabled`）。

平台管理员仍可通过**私有管理接口**，不带 `X-Tenant-ID` 执行跨租户迁移。两种 SDK 的生命周期
方法不再自动附加默认租户；网关仍可注入身份对应的作用域。平台入口必须单独鉴权、校验源和目标权限、
清除客户端伪造头；不能因为客户端要求就去掉作用域。参考网关继续给所有请求注入租户。
数据库没有内置身份认证，因此不带头本身不代表平台身份，不能直接暴露数据库端口。

默认 Compose 仅绑定 `127.0.0.1`；显式设置 `GRAPHDB_BIND_ADDRESS` 才更改主机监听地址。
