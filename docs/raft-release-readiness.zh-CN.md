# GGraphDB 2.7.2 Raft 发布与部署验收

当前版本的资格和测试证据见 [2.7.4 发布验收](release-checklist.md#274-qualification)。

**2.7.2 已发布。** 标签提交为 `39a387759effc09b5c85e7a8eed1f8f2893d9699`。标签流水线通过全部 10 项任务，包含单机和 Raft 长测、网关、备份恢复，以及 Linux AMD64 和 ARM64 原生运行检查。首轮静态任务中有一个 Raft 维护用例收到 HTTP 504，重跑通过。[发布流水线](https://github.com/SamuelSupe/graphdb/actions/runs/46151431480/attempts/2) · [发行版](https://github.com/SamuelSupe/graphdb/releases/tag/v2.7.2)

| 验收项目 | 范围与证据 |
| --- | --- |
| 单组与租户分片 | 同一宿主机的独立容器通过复制、故障切换、恢复和分片用例。见完整版发行包 `release/evidence/raft-gate/` |
| 滚动升级 | 协议 1 下从 v2.3.0 构建升级到 v2.7.2，覆盖单组和租户分片。来源与目标摘要记录在 `raft-gate/rolling/metadata.json` |
| Raft 维护与长测 | 协议 3 的三十分钟混合负载采用真实容器并进行维护，协议 4 完成身份、恢复与滚动重启检查 |
| 大图分片 WAL | 验证协议 11 的回退防护，以及协议 11 → 12 的日志重放、显式激活和故障恢复 |
| 租户分片查询 | 本地补丁候选通过直连 Router 和 HAProxy 验证 JSON 与 NDJSON 响应体完整性。见 [2.7.2 查询修复与并发验证](https://github.com/SamuelSupe/graphdb/blob/v2.7.2/release/local-disk.md#验证范围) |

## 目标部署仍需验收

- 三个独立故障域中的宿主机失效、网络中断与恢复。标签发行包的滚动报告将跨宿主机资格记录为 `NOT RUN`。
- 其他二进制或协议组合的带载滚动；核对[升级窗口](raft-rolling-upgrade.zh-CN.md#兼容窗口)后，选择滚动或整组维护。
- 日级稳定性、大租户的端到端恢复时间、容量与延迟。按目标字段大小、关系密度、存储资源和维护负载测试。
- 冗余入口、真实身份服务、私有传输和远程备份在目标环境中的配置与恢复演练。参见[Raft 运维](raft-operations.zh-CN.md)、[分片部署](sharding.zh-CN.md)、[备份 worker](backup-automation.zh-CN.md)和[生产安全](security-deployment.zh-CN.md)。
