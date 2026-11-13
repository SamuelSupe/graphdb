# 索引目录扁平化与增量小分片合包

本次优化减少**新发布索引对象**占用的目录与文件 inode。保留现有按租户、按版本发布的模型，catalog 仍记录实际物理对象键；不修改 HTTP API、SDK、WAL 格式或业务提交语义。

两个开关独立，默认只开启目录扁平化：

| 环境变量 | 默认值 | 控制范围 |
|---|---|---|
| `GRAPHDB_INDEX_FLAT_LAYOUT` | `true` | 新写入的版本化 Parquet 索引对象路径 |
| `GRAPHDB_INDEX_INCREMENTAL_PACKING` | `false` | 同一增量更新中新建字段小分片是否合包 |

未配置或配置为空时使用默认值。两个开关均只影响后续写入，不触发历史数据搬迁、重新合包或拆包；读取与 GC 始终兼容新旧布局和已有包。

## 目录扁平化

`GRAPHDB_INDEX_FLAT_LAYOUT` 默认 `true`，未配置或配置为空时开启。新写入的版本化 Parquet 字段索引、实体页、正向边页及带 hash 的 catalog 直接存放在版本目录下：

```text
# 原布局
indexes/parquet/versions/v123/fields/host/status/shards/pack_....parquet
indexes/parquet/versions/v123/entities/pages/packs/pack_....parquet
indexes/parquet/versions/v123/catalogs/<hash>.parquet

# 新布局
indexes/parquet/versions/v124/flat1_<encoded-relative-key>.parquet
indexes/parquet/versions/v124/catalog.parquet
```

`encoded-relative-key` 是原版本内相对路径的小写 Base32hex 无填充编码。编码可逆，GC 可以还原对象类别和字段身份，不额外创建映射文件。统一小写避免在不区分大小写的文件系统上引入编码别名。若编码后文件名超过 255 字节，该对象继续使用原嵌套路径，因此同一版本可以混合两种布局。

固定的 `catalog.parquet` 首次发布别名继续保留，单机 catalog 硬链接复用规则也不变。快照、WAL、反向索引专用命名空间、邻接树、可选的逐实体记录等路径不在本次扁平化范围内。

## 同批增量小分片合包

`GRAPHDB_INDEX_INCREMENTAL_PACKING` 默认 `false`，必须显式设为 `true` 才开启，与目录扁平化开关无关。开启后，同一字段在**一次增量更新中新建**的多个小分片共享一个 Parquet 文件；catalog 为每个逻辑分片保留独立 role，查询仍按原来的值路由。不同字段、不同租户不合包。

- 合并上限：2048 条 posting、64 个逻辑分片、8 MiB 估算逻辑载荷。
- 8 MiB 统计重复的值、实体 ID 及行开销，不是 Parquet 编码大小或进程 RSS 的硬上限。
- 已超限的单个逻辑分片保持独立，不因本次优化拒绝原本合法的数据。
- 已有物理分组保持原来的更新边界；未修改对象继续复用。更新包内一个分片会重写整个物理包。初次合包受上述预算约束，后续包内数据增长仍沿用原有行为，不新增硬限制。
- 不跨提交等待凑包，不增加 flush 等待时间。每批只有一个新分片时，此项优化不减少该批文件数。
- 关闭开关后，新增逻辑分片独立写入；已有物理包继续复用，包内数据修改时仍整体更新，不自动拆包。索引重建、实体页、边页及范围页原有合包规则不受此增量开关控制。

## 默认行为、升级顺序与历史数据

单机模式中，读写与 GC 都由同一个进程执行时，可在升级到新镜像后直接使用默认值：扁平化开启，增量小分片合包关闭。旧进程退出后，新进程继续使用原数据目录，并兼容读取旧布局。显式配置示例：

```yaml
- name: GRAPHDB_INDEX_FLAT_LAYOUT
  value: 'true'
- name: GRAPHDB_INDEX_INCREMENTAL_PACKING
  value: 'false'
```

多节点升级时：

1. 若仍有旧 reader、writer、GC/维护节点或 Raft 副本访问该数据，先对升级后的写入节点显式关闭扁平写入：

   ```yaml
   - name: GRAPHDB_INDEX_FLAT_LAYOUT
     value: 'false'
   ```

2. 全部相关节点升级后，将扁平化统一设为 `true` 或移除该配置，按原有部署策略重启。增量合包保持默认关闭，若需要再独立开启。Raft 同组副本应保持两个开关的配置一致。
3. 对比升级前后新建目录、新建文件速率以及实际可用 inode。新版本无论开关取值如何，都能读取、校验和回收新旧布局。

显式配置 `false` 可以保留后续写入的原目录布局。开关只控制未来新对象路径；开启后不会批量移动历史文件，重建也可能复用未变更对象。旧文件仍按引用、读视图和保留规则交给 GC，历史空目录由既有空目录 GC 回收，不能按旧版本目录名直接删除。

**关闭开关不等于可以降级到旧二进制。** 仍被引用的扁平文件、历史 hash catalog 可能继续存在，旧程序不具备完整的历史定位和 GC 识别能力。本次没有提供自动回迁工具；降级前需用支持新布局的程序完成数据转换并验证所有保留引用。

## 验证效果

已有 `graphdb_local_entries_total` 的 `kind` 分类继续识别扁平对象。重点对比 `entry="directory",operation="created"` 与 `entry="file",operation="created"` 的速率，同时查看 `graphdb_filesystem_available_inodes`；硬链接和正在打开的已删除文件会使路径删除数不同于立即释放的 inode 数。

回归样本包含 11 个索引字段、实体和边，普通页布局的一个版本由 32 个目录降为 1 个，范围页样本由 31 个降为 1 个。显式开启增量合包时，同字段一次新增 10 个小分片写为 1 个新包，保留原有对象引用；默认关闭时则分别写入 10 个文件。数字仅描述测试样本，不代表线上总体 inode 降幅。

验证覆盖新旧路径混用、关闭写入开关后的冷读、重启、包内更新与删除、历史 catalog、GC 与活跃查询并行、无效孤儿保留、发布失败后的恢复与回收，以及备份恢复和复制维护发布。

独立开关回归覆盖四种配置组合：检查实际新增文件数和路径、历史对象引用与内容不变，以及关闭两个开关后已有包的更新、冷读和 GC。
