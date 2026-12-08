# GGraphDB 2.x：deploy-ops

适用于 **GGraphDB 2.8.1**；[发行验证](../release-checklist.md#281-qualification)与[版本边界](../naming-and-compatibility.zh-CN.md)。

[English](deploy-ops.md)

默认部署使用单机单进程和持久化本地目录。新安装及替换 1.x 使用新目录；已有 2.0/2.1
目录可在停止旧进程后沿用。版本与兼容性见[版本边界](../naming-and-compatibility.zh-CN.md)。

同一发行程序支持独立副本目录的 [Raft](../raft-ha.zh-CN.md) 和[租户分片](../sharding.zh-CN.md)。集群管理与升级见 [Raft 运维手册](../raft-operations.zh-CN.md)；以下示例启动默认单机。

- [启动、写入和查询](../../README.zh-CN.md)
- [配置、目录独占、备份恢复与验证](../local-disk.zh-CN.md)
- [对象存储快照备份与按需恢复](../object-backup.zh-CN.md)
- [API 用户手册](README.zh-CN.md)

容器启动：

```sh
docker compose up -d --build
```

停止服务后才能对同一目录执行离线 CLI。在线操作使用 HTTP API。

2.4.3默认支持单机元数据在线自愈，无需额外配置。缺失或损坏的管理记录优先从恢复副本补回；无副本但 manifest 有效且无生效中的 purge 标记时按 active 重建。恢复字段、资源限制及 Raft 边界见[运维说明](../product-operations.zh-CN.md)。
