# GGraphDB 3.1.1 文档

[English](README.md) · [项目首页](../README.zh-CN.md) · [发布说明](../release/object-storage.md) · [下载 v3.1.1](https://github.com/SamuelSupe/graphdb/releases/tag/v3.1.1)

## 按任务查阅

| 目标 | 参考 |
| --- | --- |
| 启动服务并查询第一张图 | [快速上手](user/quickstart.zh-CN.md) · [示例](../examples/) |
| 读取历史或从历史图创建租户 | [HTTP 约定](user/README.zh-CN.md) · [历史与分支](../README.zh-CN.md#读取历史和创建分支) |
| 接入应用 | [SDK 指南](user/sdk.zh-CN.md) · [Go](../sdk/go/graphdb/README.md) · [Python](../sdk/python/README.md) · [OpenAPI](openapi.yaml) |
| 浏览数据或检查存储和协调状态 | [管理控制台](management-ui.zh-CN.md) |
| 部署或升级 | [发行版部署](user/release-deployment.zh-CN.md) · [生产 Compose 模板](../deploy/production/README.md) |
| 了解持久化与恢复机制 | [架构](architecture.md) · [版本兼容性](naming-and-compatibility.zh-CN.md) |
| 构建与验证发布包 | [贡献说明](../CONTRIBUTING.md) · [发布检查](release-checklist.md) |

## 版本范围

以上指南适用于 `3.0` 对象存储分支。仓库保留了部分 2.x 历史资料，其中的本地数据目录、数据副本组、租户路由器、磁盘分区 WAL 操作步骤和性能数据不适用于 3.x。维护旧集群时，请查阅 [main 上的 2.x 文档](https://github.com/SamuelSupe/graphdb/tree/main/docs)。
