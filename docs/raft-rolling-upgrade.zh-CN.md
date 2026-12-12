# Raft 不停机滚动升级

**GGraphDB 2.8.2** 的大图分片协议按[显式启用与升级](partition-wal-ingestion.zh-CN.md#显式启用与升级)在维护窗口激活。

滚动升级适用于至少三个投票副本的 Raft 组。分片的目录组和每个数据组分别遵守同一流程，入口至少两个 router。Compose 的 HAProxy 持续解析 Docker 服务名，避免替换容器改变 IP 后仍连接旧地址；其他部署需配置对应 DNS/服务发现。每次只替换一个进程，保留节点 ID、配置、数据目录和 Raft 日志；该副本追赶并恢复健康后才操作下一个。始终保留多数派，正常图请求继续执行强一致屏障。

Leader 切换、连接关闭或健康检查传播期间，单次请求仍可能遇到可重试错误。写客户端保留原幂等键或 WAL 批次身份，不能将响应丢失视为未提交。服务端不会自动重放结果不确定的写请求。单机单进程升级仍需重启；本流程不能提供单机不停机保证。跨宿主机按现有决定保留待验收。

从 2.6.2 升级到含此修复的版本时，节点首次打开带旧快照的目录，会核对仍保留的 Raft 日志并持久化其中要求的最高协议。节点在启动兼容性检查前完成核对，延迟写入的快照也会保留已经记录的更高协议。首次核对的耗时取决于保留的日志量。

## 兼容窗口

2.7.2 的标签门禁通过了 **v2.3.0 → v2.7.2、协议 1** 的单组和租户分片滚动验证。测试使用同一宿主机上的独立容器。来源由已发布 v2.3.0 的固定提交构建，目标 Linux AMD64 二进制的 SHA-256 与发行包一致。构建身份和两端摘要见完整版发行包中的 `release/evidence/raft-gate/rolling/metadata.json`。发布结果见[部署验收](raft-release-readiness.zh-CN.md)。

2.8.2 支持 Raft 协议 1–15，默认协议仍为 1。滚动替换二进制时保持已配置的协议。更高协议的激活和持久化格式变更另行安排。其他来源／目标／协议组合，以及跨宿主机带载升级，需要单独验证。尚未验证的组合采用[整组维护或迁移流程](raft-operations.zh-CN.md)。

升到 2.8.2 的混部期间，在新版副本上将 `GRAPHDB_INDEX_FLAT_LAYOUT`、`GRAPHDB_INDEX_INCREMENTAL_PACKING` 和 `GRAPHDB_INGEST_RECEIPT_GC_ENABLED` 设为 `false`。等所有副本升级并追平后再启用新布局、回执清理或条件实体写入。[索引布局升级顺序](index-flat-layout.zh-CN.md#默认行为升级顺序与历史数据)

严格模式要求通信双方声明支持当前协议。历史日志和快照保留各自的编码语义。仅在已经核验的首次桥接窗口内临时允许无协议声明的来源。

### 激活协议 15

协议 15 为后续物化图提交标记合并语义。先保留现有协议升级全部相关副本和 Router，并等待副本追平。在独立维护窗口暂停写入和迁移，按组为全部投票副本设置 `GRAPHDB_RAFT_PROTOCOL_VERSION=15`，核对私有 `/raft/status` 与代表性读写后，再恢复流量。持久化新下限的目录需要支持协议 15 的程序。回退时使用激活前已验证的备份和独立目录。

升级前有 2.7 之前未压缩提交尾部的租户，应在恢复写入前验证冷加载和图摘要。若无法完成验证，按整组维护或迁移流程处理。[历史重放兼容规则](naming-and-compatibility.zh-CN.md#数据与-api-契约)

## 私有运维接口

`/raft/*` 请求携带 `Authorization: Bearer <令牌>` 和 `X-Raft-Cluster: <集群 ID>`，只在受保护的运维网络或本机隧道访问。默认 Compose 不发布私有监听器。

| 接口 | 语义 |
| --- | --- |
| `GET /raft/status` | 节点、集群、构建身份、协议、投票成员、提交/应用位置、错误和 draining 状态 |
| `GET /raft/upgrade` | 检查全组可达、无故障、无其他摘流节点、已追赶、无 learner 或联合配置，返回 `safe_to_restart` 与原因 |
| `POST /raft/drain` | 阻止新本地提案进入、等待已有提案完成，复制一条空操作并等待所有投票副本应用后重新检查全组；Leader 交接到已追赶投票节点后返回 `204`。复制继续运行，本节点 readiness 返回 `503` |
| `POST /raft/upgrade/barrier` | 内部摘流探针：只由 Leader 多数派提交并应用一条空操作，不修改租户图；单次多数派成功本身不许可停副本，drain 还等待全部投票副本应用 |
| `POST /raft/resume` | 放弃升级时恢复本进程 readiness；维护仍进行时拒绝并发操作 |
| `POST /raft/transfer`，正文 `{"target":2}` | 请求向健康投票节点交接。新版 follower 可把自身作为目标，由 Raft 将请求转发给旧版 Leader。未追赶或不安全返回 `409` |

摘流失败不得停止节点。超时或响应丢失后先查询实际状态，不据此推断交接失败。重启清除进程 draining 状态，追赶到当前提交位置后重新准入。检查只是当前观测，不是分布式升级锁：部署控制器必须全组串行，禁止不同主机或 inventory 并行升级同一组；升级时暂停成员变更和租户迁移。

Follower 将正常数据请求经已认证的私有监听器转发到 Leader，由 Leader 执行多数派及应用屏障。转发最多三跳，网络错误和已提交提案失去领导权不会触发自动重放 mutation。就绪检查允许未摘流 follower 通过 Leader 确认服务；健康响应仍描述本地节点，不能使用 readiness 判断其是否是 Leader。隔离节点不能通过该路径提供过时数据。

## 首次桥接

1. 核对上表来源二进制摘要、配置和目录，备份并保留原程序，暂停其他升级、成员变更和迁移，保持业务入口工作。
2. 保留原 Leader，逐个替换两个 follower。新版暂时设置 `GRAPHDB_RAFT_ALLOW_LEGACY_PROTOCOL=true`，每次等待全组追赶。来源没有摘流接口，操作前确认其余两票健康。
3. 向新版 follower 请求 `/raft/transfer`，target 为该新版投票节点。等待全组观察新 Leader、入口健康，再替换原 Leader。`409` 表示尚不满足条件，等待追赶再检查。
4. 目录组和全部数据组完成后，通过冗余入口逐个替换 router。首次升级的旧 router 无摘流接口，先通过负载均衡控制面摘流并等待在途请求完成；不能同时重启两个 router。
5. 全部升级后将 legacy 开关改为 `false`，用新版 drain 接口逐个重启、追赶，关闭旧通信窗口。该开关只临时许可已经校验的来源，不能证明任意旧版本兼容。

## 日常滚动升级

升级追平检查先固定当前 Leader 的已提交位置，再采样全部投票副本；持续写入无需暂停。所有副本必须应用到该固定位置、观察同一 Leader 且没有应用或快照错误，真正落后的副本仍阻止升级。摘流还会提交新的多数派探测并等待在途提案，不以采样到的健康状态替代多数派确认。

[`scripts/raft_rolling_upgrade.py`](../scripts/raft_rolling_upgrade.py) 使用 Python 标准库，先检查整个 inventory，再逐个摘流、替换、核对目标构建并等待全组健康；失败即停止后续节点。目标版本的兼容资格由发布验收保证，脚本不会自动证明兼容或拉取未知镜像。

inventory 为 `{"groups":[{"cluster_id":"graphdb-ha","nodes":[...]}]}`，每个 node 包含 `id`、运维端可访问的私有 `url` 和 `restart` 参数数组。URL 可经 SSH/TLS 隧道转发；例如某节点：

```json
{"id":1,"url":"http://127.0.0.1:19081","restart":["docker","compose","-p","graphdb-ha","-f","docker-compose.raft.yml","up","-d","--no-deps","--no-build","--force-recreate","node1"]}
```

自动滚动脚本只接受协议 1–4 的 inventory，并要求组内全部成员保持已配置的协议。协议 5 及以上按[分片协议升级步骤](partition-wal-ingestion.zh-CN.md#显式启用与升级)执行。持久化新协议后，旧程序须支持已记录的协议下限才能打开该目录。

inventory 必须包含该组全部投票节点。restart 只替换对应进程并复用原数据卷，不经过 shell。相同 inventory 的本机文件锁防止本机重复执行；不同宿主机的串行约束由部署控制器保证。

每个副本 drain 成功后默认等待 7 秒，使示例 HAProxy 的每秒检查、连续三次失败摘流策略完成传播，再执行 restart。顶层 `replica_drain_seconds` 可按实际负载均衡传播时间调整；这段等待不代替全部投票节点追赶和 Leader 交接检查。

```sh
export GRAPHDB_RAFT_TOKEN='<现有令牌>'
export GRAPHDB_HA_IMAGE='<已经验证的目标镜像>'
python3 scripts/raft_rolling_upgrade.py --inventory upgrade.json
python3 scripts/raft_rolling_upgrade.py --inventory upgrade.json --execute \
  --target-version '<目标构建版本>' --target-commit '<目标构建提交>' \
  --report upgrade-results.json
```

分片 inventory 包含目录组和全部数据组，可追加 `routers` 数组，每项为 `id`、router 运维 URL、`restart` 数组，至少两个。脚本逐个调用带令牌的 `POST /v1/router/drain`，等待健康检查摘流后重启；默认等 7 秒，顶层 `router_drain_seconds` 必须覆盖实际入口的检查传播时间。重开验证构建和 readiness 再继续；放弃升级可调用 `POST /v1/router/resume`。令牌默认取 `GRAPHDB_RAFT_TOKEN`，数据组用 `token_env`、router 用顶层 `router_token_env` 指定其他环境变量名。`--force` 用于同构建配置生效或滚动重启，否则跳过已经是目标构建的进程。

副本/router 未恢复时保留其目录和日志，不继续升级。原目录回退须满足已持久化的最低协议和格式要求，并有该版本组合的反向验收。其他情况从升级前的完整备份恢复到独立目录。

## 验收入口

当前版本的滚动门禁与归档见[发布验收](release-checklist.md#282-qualification)。

[`scripts/raft_rolling_gate.py`](../scripts/raft_rolling_gate.py) 绑定真实来源二进制，验收两个不同二进制的混部、换主、旧程序安装新版快照、导入任务、单组与分片持续读写、关闭 legacy 窗口以及严格模式协调脚本。负载按原幂等身份重试，记录尝试次数、重试和最终失败；每个副本轮流成为 Leader 后核对自己的强一致导出。临时独立项目和卷结束后清理。

```sh
export GRAPHDB_ROLLING_BASE_IMAGE='<已核验的 v2.3.0 镜像>'
export GRAPHDB_ROLLING_TARGET_IMAGE='<已核验的 v2.7.2 镜像>'
export GRAPHDB_ROLLING_BASE_COMMIT=91ffe5033e58d49ca38ef9dbb40efd414264538e
export GRAPHDB_ROLLING_BASE_SHA256='<来源镜像内二进制 SHA256>'
export GRAPHDB_ROLLING_TARGET_VERSION=v2.7.2
export GRAPHDB_ROLLING_TARGET_COMMIT='39a387759effc09b5c85e7a8eed1f8f2893d9699'
export GRAPHDB_ROLLING_OUTPUT='<新的证据目录>'
export GRAPHDB_RAFT_TOKEN='<本次临时验收令牌>'
DOCKER_CONTEXT=orbstack python3 scripts/raft_rolling_gate.py
```

本机容器门禁不能替代跨宿主机、真实容量及最终发布资产验收；也不能将本轮结果推广到所有历史或未来版本。

升级到 2.3.8 时，先完成或取消租户生命周期、恢复和恢复演练任务，混合版本窗口暂停这些管理操作；
全部副本升级后再恢复。新版本在日志中记录租户作用域校验语义，回放旧日志仍保持原有授权行为，
避免已经提交的创建／克隆被新规则反向拒绝。租户网关隔离仍必须独立启用；旧节点不提供新校验。

升级包含 Raft 回执 GC 保护的版本前，先完成或取消带正数
`ingest_receipt_max_age_seconds` 的 GC 任务。混合版本期间暂停提交这类任务和
手动回执 GC，全部副本升级并追平后恢复。新 Leader 会在日志中记录
`protect_pending_receipts`，副本按命令生效时已受理的写入保护相应回执；
历史上未携带标记的命令保持原执行结果。已提交依赖这项保护的 GC 后，旧程序会忽略
该标记，不能用它原目录重放这些日志。

## 2.4.4 身份匹配协议 4

协议 4 为新写入启用无歧义的组合身份编码，并把匹配规则记录到提交中。协议 1–3 继续保留历史写入语义，默认协议仍为 1，避免二进制滚动替换意外激活新协议。单机不需要配置，自动采用新规则。

Raft 先保持原协议升级全部副本和 router，确认所有投票成员的 `protocol_max >= 4`，再单独启用 `GRAPHDB_RAFT_PROTOCOL_VERSION=4`。首次提案检查全部投票成员能力；协议激活后不能用旧二进制原目录回退。历史日志仍按其记录的旧语义执行。此变更的本地回归不等于真实双版本滚动发布资格；发布前仍需执行完整升级门禁。


## 2.5.0 引入的大图分片协议 5 预览

协议 5 增加图控制状态、分区准备/发布、持久化版本读租约、分区迁移和分布式 GC。默认仍为协议 1，普通租户继续使用原路径。

启用前先在原协议下升级全部 router、目录组和选中的数据组，确认所有投票成员的 `protocol_max >= 5`，再单独设置 `GRAPHDB_RAFT_PROTOCOL_VERSION=5`。目录组也必须启用协议 5。组内首次提案沿用现有的全部投票成员能力检查；不能通过仅升级 Leader 激活。

旧协议 5 预览构建升级需要维护窗口。暂停图流量及后台推进，统一替换 Router、目录组和数据组后再恢复。新增图命令带修订号，旧日志按原阶段重放。旧安装日志仍需按旧规则检查完整目标根，新安装日志只推进已验证的检查点。

协议 5 的持久化目录不能由最高只支持协议 4 的二进制打开。不得将分片图的旧租户 manifest 当成回退入口；转换成功后旧图对象会分批释放。当前运行验证属于同构建、多组多副本验证，尚未进行真实双版本协议 5 升级资格验证。当前接口和限制见[实施说明](large-graph-sharding-implementation.zh-CN.md)。
