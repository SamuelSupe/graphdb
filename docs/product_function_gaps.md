# GGraphDB 2.7.3 产品边界

GGraphDB 是在线查询当前状态的多租户属性图数据库。支持本地磁盘单机、独立副本的 Raft 和按租户分片，也可显式启用单租户大图分片。CMDB 是一个应用场景，实体和关系模型由用户定义。详见[数据模型](user/data-model.zh-CN.md)和[版本契约](naming-and-compatibility.zh-CN.md)。

| 主题 | 2.7.3 的边界 |
| --- | --- |
| 查询 | 普通租户支持 JSON DSL、GraphQL 和结果流。查询操作使用可见快照，游标绑定相应版本。任意历史版本及跨租户查询不在公开契约中 |
| 图模型 | 使用属性图实体和关系。公开接口没有原生 RDF/OWL 导入或本体推理 |
| 大图分片 | 普通租户整体归一个组。需要租户内分区时显式启用大图分片。分片图的 GraphQL、导入和在线整图备份恢复等仍有限制，见[分片实施说明](large-graph-sharding-implementation.zh-CN.md#尚未实现及使用边界) |
| 存储 | 活跃数据使用本地磁盘。S3 兼容存储用于逻辑快照备份。包括 WAL、任务与幂等状态在内的完整运行状态恢复使用[离线归档](object-backup.zh-CN.md) |
| 部署和授权 | 最少三个独立副本的 Raft 组提供多数派复制；部署负责配置[入口认证、租户授权、TLS 和网络隔离](security-deployment.zh-CN.md)。公开 API 不提供租户内行级授权 |
| 兼容与容量 | 复用旧目录或激活 Raft 协议前核对[部署及升级条件](user/release-deployment.zh-CN.md)。测试结果限于[验收环境和负载](raft-release-readiness.zh-CN.md) |
