# 3.0 分支的功能不变量与反例

基线 `c5c2adb0`。这里的「成功」指操作返回成功且相应状态已经发布。表中把旧行为反例、修复后成立的命题、成立所需的假设分开。范围是本地功能正确性，所有运行验证均在 OrbStack 内使用内存对象、临时目录或进程内状态机。未连接外部对象存储，未执行网络安全相关工作。

## 如何读这些证据

- **求解器证明**见 [SMT-LIB 模型](../scripts/invariants/)。每个 `proof` 先确认前提有解，再断言结论的否定，预期结果依次为 `sat` 和 `unsat`。每个 `witness` 明确约束违反条件的轨迹，预期为 `sat`。未决、超时、语法错误和重复编号都会使校验失败。
- **归纳证明**给出初态、保持步骤及结论。只要表中的前提成立，就可把单步引理推广到任意有限操作序列。没有把 Go 源码自动翻译为逻辑公式，代码与模型间的对应关系通过阅读实现、差分检查和回归测试核对。
- **穷举和测试**分别限定输入域或给出可复现的具体执行。一次失败足以否证全称命题。通过测试不能证明所有输入、并发调度、时钟、存储介质和崩溃点均正确。文末列出覆盖边界。

在仓库根目录使用已有的 OrbStack 虚拟机，可离线执行以下命令。模型需要 Python 3 和 Z3 命令行，Go 验证需要仓库声明的工具链及已缓存依赖。

```sh
orb -m ubuntu bash -lc 'python3 scripts/invariants/verify.py'
orb -m ubuntu bash -lc 'GOPROXY=off go test -count=1 ./internal/graph ./internal/query ./internal/coord/engine ./internal/upgrade282'
orb -m ubuntu bash -lc 'GOPROXY=off go test -count=1 -run "^Test(Recovery|ObjectWALPartialPrune|IndexShardFilter|FieldIndexDistinguishes|EntityScanResumesInside|GraphScansRequire|SourcePolicyParquetPreserves|RepairIdentityThreshold)" ./internal/storage'
```

## 图、身份及内容摘要

令 `K(x)` 表示用于相等性比较的键，`H(x)` 表示一条持久化记录的内容摘要。唯一约束维护从约束值到实体的偏函数。实体和边表以规范 ID 为键。

| 编号 | 命题、前提和保持步骤 | 旧行为或验证入口 |
| --- | --- | --- |
| G01 | 对规范 JSON 中的有限浮点数，数值相等当且仅当统一零符号后的位模式相同。空数组和对象显然成立，复合值按下标或键对子值递归，逐层只复制发生变化的容器。用于唯一约束、集合追加、分组和计数的视图共享 `graph.EqualityValue`，持久化值保留原位模式。 | `-0` 和 `+0` 在嵌套值中曾允许两个唯一键所有者，并被聚合成两个桶。见 `TestUniqueAndAppendUniqueAgreeOnSignedZeroInObjects` 和 `TestNumericZeroHasOneBucketAcrossGroupingPaths`。 |
| G02 | `IdentityTuple` 使用十进制字节长度和分隔符编码每一项。空元组编码为空。非空元组的首个长度头能唯一解析，等长前缀消去后两边的首项和剩余串分别相等，对余串归纳即得单射。固定维度的 Go 数组直接逐项比较。 | `("a","b\\0c")` 和 `("a\\0b","c")` 直接用零字节拼接结果相同。包括字段索引、来源策略、别名和合并去重。见 `TestFieldIndexDistinguishesKindAndFieldComponents`、`TestSourcePolicyParquetPreservesDistinctSourceAndKind`。 |
| G03 | 持久化 ID 函数允许碰撞。空槽可插入，占用槽只有原三元组和输入三元组完全相等时才能更新或删除。若其他三元组已存在，则目标槽不同或本次操作失败。合并重定向也先检查完整三元组。 | 原 ID 算法未改变。仅凭拼接后生成的 ID 可覆盖或删除其他边。见 `TestEdgeOperationsCheckTheWholeTripleBeforeReplacing`、`TestCanonicalIDsCannotMergeUnrelatedSources`。 |
| G04 | 设已处理的 ID 序列为 `a[0:n]`，反向表满足每个 `i<n` 有 `pos[a[i]]=i`。空表成立。只允许加入未占用的规范 ID，旧位置不变，新增位置指向 `n`。加载完成后再检查父类型关系、模式和唯一约束，全部通过后才交付图。 | 重复 ID 曾被后写覆盖。来源生成 ID、存储字段名、来源所有权的输入隔离见 `TestSnapshotValidatesEntitiesBeforePublication`、`TestSnapshotResolvesSourceOnlyIDsAndOwnsItsMetadata`、`TestSnapshotPreservesStoredFieldNamesAndOwners`。 |
| G05 | 设摘要是所有条目贡献的异或，缺失贡献为 0。把未变部分记为 R，更换一项得到 `(R xor old) xor old xor new = R xor new`。逐个处理互异的变更键成立。前提是变更集合完整、字节编码一致、每个键只消去一次。 | 这是增量计算等价性，不能据此反推两张图相等。检查时另比对快照及重载后的图内容。 |
| G06 | 对非空来源序列，首项达到阈值等价于首项最大值达到阈值。每加一项，新的最大值达到阈值恰等于旧条件或新项达标。无来源情况按图层缺省语义处理。修复诊断与写入复用 `CIIdentitySignature`，且只报告不同所有者。 | 低置信度记录曾误报身份冲突。见 `TestRepairIdentityThresholdMatchesEntityWrites`。 |
| G07 | 设 N 是显式字段的 JSON 规范化。有限数字、布尔、空值和合法 UTF-8 字符串经 N 再次处理得到相同的比较键。数组和对象按元素归纳，容器变为相同的 JSON 类型，故 N 在比较意义下幂等。整数标量默认值保留 Go 原类型，按相同的 float64 键比较。阈值须有限且在闭区间 [0,1]。 | Go 的 float32(0.1) 直接扩宽与 JSON 最短小数重读曾得到两个不同的唯一键，含有类型化切片的默认值也会在重载时与自身枚举不等。见 `TestSchemaValuesAgreeWithExplicitFieldsAndSnapshots` 和 `TestCISchemaRejectsAmbiguousFieldsAndInvalidIdentityThresholds`。不承诺在 float64 之外无损区分任意精度整数。 |
| G08 | 切换身份编码时从空映射开始，逐条插入目标编码下的签名。已存在的签名只有在拥有者相同时才允许重复，归纳得到每个签名只有一个拥有者。整张映射验证完再替换，失败保留原图。 | `TestIdentityComponentsCannotAliasThroughDelimiters` 复现两个新编码实体切回旧规则后随机覆盖所有者。`TestIdentityEncodingPreservesLegacyReplayAndNewCommits` 保留从一开始就采用旧编码的历史语义。 |
| G09 | 快照时钟 v 非负，图内实体、边的本地修订号 k 满足 0≤k≤v。零可表示早期未记录版本。一次写入可提交的新版本 v+1 严格大于每个 k。外部来源携带的版本不参与这个比较。 | `TestSnapshotValidatesEntitiesBeforePublication` 复现负版本和来自未来的实体、边。普通读和允许丢弃缺失关系边的修复共用检查。 |

归一化冲突、来源桥接冲突、重复的类型名和不可逆的历史覆盖需要通过原始数据排查。若旧快照已舍弃一个对象，新的读路径无法凭空重建它。遇到冲突时保留原数据，通过可追溯的备份或原始写入重新生成无歧义快照。

## 查询、索引与分页

| 编号 | 不变量和证明 | 反例或适用域 |
| --- | --- | --- |
| Q01 | 哈希首字节为 h，旧桶和新桶分别为 h、h mod 64。物理桶 p 与请求桶 q 能命中同一行，当且仅当 p=q、p mod 64=q 或 q mod 64=p。正向对两种布局分别展开，反向取 h=p 或 h=q。无分片页保守读取，行级谓词最终决定命中。 | 例如 `ab` 与 `2b`。原剪枝仅保留相等的桶。除 8 位模型外，`TestIndexShardFilterIncludesAllMatchingPhysicalBuckets` 逐一执行 256 × 2 × 256 种组合。 |
| Q02 | 实体分片名为规范两位十六进制或 `default`，不含零字节，故第一个零字节后的全部字节均属于 ID。边 ID 固定字母表且不含零字节，因此从最后一个分隔符划分。 | 实体 ID `a\\0b` 曾切成错误的游标。见 `TestEntityScanResumesInsideIDContainingSeparator`。 |
| Q03 | 在严格全序下用大顶堆保留前 K 项。空堆成立。新行排名 j，旧行排名 r 变成 `r+[j≤r]`。堆未满时全收，已满且 j<K 时恰好淘汰旧第 K 项。两条排名引理分别覆盖新行和旧行。 | `scan_fallback.go` 中的有界选择，要求比较函数和最终排序完全一致。 |
| Q04 | 固定版本和全序下，已发区间为 `[0,s)`。页长 L>0，多取一项判断后续。下一页发出 `[s,min(n,s+L))`，与此前互斥且并集为更长前缀。只要还有行，剩余行数严格下降。 | 跨版本继续读取需要另行验证游标版本，任意变化的数据集没有这个保证。 |
| Q05 | 读取要求 `graph.Version = manifest.Version ≥ minVersion`，由等式替换得到实际返回的图满足下界。 | 原来清单和下界均为 3 时，版本 2 的图也可能返回成功。见 `TestGraphScansRequireMatchingManifestVersion`。 |
| Q06 | 以 (组, ID) 逐项比较，堆顺序、页内排序和游标后继使用同一严格全序。组由关系名、分隔符和无零字节的分片名构成。在任一有限视图中用各分量的字典序排名替换字符串，模型证明传递性与任意两个不同位置的可比性。 | 组名互为前缀时，比较序列化字符串可能反转顺序，下一页漏边。见 `TestEdgePagesUseTheSameGroupOrderAsTheirCursor`，涵盖图、目录和对象读取。 |
| Q07 | 目录初态每槽计数为零。对实体桶及 (关系, 桶) 分别维护占用表，仅空槽可插入。故遍历列表每个槽最多出现一次。域内不同槽本身仍须遵守分片互斥。 | 重复槽曾令两条实体返回三条，一条边返回两条。见 `TestScansRejectRepeatedCatalogShards`。 |
| Q08 | 设每步可选关系为全局允许集与本步允许集的交集，未指定表示全集。对任一边展开四种限制组合，入选恰好需要同时满足二者。固定步数的路径是这些非空候选集的笛卡尔积的子集，只要有一个必经步骤无候选，结果为空。 | 旧实现把空集编码成合法的零字节关系名，返回不应存在的路径。见 `TestPathLevelWithDisjointFiltersNeverSelectsARealRelation`，同时检查允许该名称的正例，以及物化、惰性和可用的流式路径。 |

## 协调器与本地持久化

协调器的一次状态转移由当前键表、租约表、版本号、操作和提案时间共同决定。持久化修订号是全局序号，一个租约变更也会占用一个修订号。键事件流因此只要求严格递增。

| 编号 | 不变量和证明 | 反例或验证入口 |
| --- | --- | --- |
| C01 | 持久化计数器和临时计数器均在 `[0,2^63−1]`，递增前验证剩余空间。后者对外仅在高位置 1。两区间不交，任一计数器耗尽后不再分配。 | `batchOverlay.advance`、`mutateEphemeral`、`validateSnapshotPayload`。 |
| C02 | 同一所有者续期保持代次。接管从已见的持久化水位和最近租约的最大值增长。令上限为 M，增量 d>0，仅当旧值≤M−d 才执行相加。由归纳得所有成功的接管均严格前进，失效或失败不降低水位。 | 先加再判断会把最大有符号数变成负数。正常接管 d=1，灾备预留 d=1000。各路径复用 `coord.AdvanceEpoch`。 |
| C03 | 快照版本 b 覆盖前缀 `[1,b]`。回放 k 条有效后缀后版本为 b+k。仅在 k=0 时跳过已覆盖记录，此后必须接到 b+k+1。回调每条至多调用一次，有错立即终止，打开失败就不暴露部分状态。 | 实际文件分别注入 1→3、1→2→2 和回调仅首次失败。见 `TestLocalReplayRequiresContiguousSuffixBeyondSnapshot` 和 `TestReplayReturnsFirstApplyErrorWithoutRetry`。 |
| C04 | 存在非零预期版本的条件写入，在同一连续历史内至多成功一次。串行化后首个写入把版本从旧值更新为更大的全局修订号，此后预期值无法再匹配。批内检查也读已暂存的更新。 | 依赖提交锁及同一持久化分支。无条件写入、显式切换到过去快照不适用。 |
| C05 | 环形队列满时淘汰最早事件，压缩水位至少为其修订号。可继续的非零起点不低于水位，故任何需要的事件都比被淘汰者新。重放和注册在同一把锁内完成。慢消费者收到关闭信号后须从最后收到的版本重试。 | 起点 0 只观察后续变化。若起点落后于保留窗口，必须重新读取基线。通知值复制后交给消费者。 |
| C06 | 纳秒时间持久化要求可逆，0 表示未设置，租约更新时间高位另有用途。过期时刻必须能以有符号纳秒数往返，并且在有效期为正时晚于当前时刻。 | 上限再加 1 纳秒原来会解出 1677 年。见 `TestCommittedTTLSurvivesLocalReplay`，同时检查最大可表示值和失败续期。 |
| C07 | 批内状态从已提交状态出发，在临时表里按序折叠。编码失败撤销该步。日志批次持久化失败时拒绝依赖临时结果的请求，成功后在锁内依序发布。模型检验失败时的可见性选择，回滚与实际文件语义另由测试覆盖。 | `engine.flushAndApply`、`TestRejectedFSMInputsDoNotChangeSnapshot`。复制操作要求提案提供时间和必要的租约输入，副本无需在应用步骤自行生成。 |

快照文件名、内部版本和条目范围必须相符。空键、重复键、重复租约或水位会破坏从序列到映射的一一对应，在替换状态前拒绝。上述证明假设持久层按接口承诺提供同步与原子替换，无法证明介质本身不会丢失最后一个完整对象。

## 对象 WAL、接管与归档恢复

对每条仍待处理的请求保留 ACCEPTED 和必要的最后进度。终态移除该请求。设冻结检查点时已经写到 F，旧覆盖水位为 B，要删除的段的最大末位为 P。段的每个 LSN 对应一个完整帧，检查点是稀疏投影，同一个 PREPARED 批拆成多条记录时可共享 LSN。

| 编号 | 不变量和保持步骤 | 反例或验证入口 |
| --- | --- | --- |
| W01 | 清理界限取请求值和所有活跃记录位置的最小值，只删除末位严格更小的段。若已有检查点含活跃记录或保留段属于更早代次，则写出全部活跃记录并覆盖到 F。否则活跃记录位于同代保留段，且 LSN>max(B,P)，恢复仍可见。 | 第一任依次写入 A 受理、A 完成、B 受理。第二任清理到 3 前，原逻辑发布新代次的空检查点。第三任跳过旧代次，B 消失。见 `TestObjectWALPartialPruneAfterTakeoverPreservesLiveTail`。 |
| W02 | 无活跃记录可覆盖到 F。有活跃记录时按 W01 完整覆盖，或只发布 max(B,P)。两者都在 `[B,F]` 内，故旧记录即使尚未物理删除也不会重新回放。 | 覆盖到 6 后又清理到 4 前，原来会回放 4、5、6、7，修复后只回放 7。见 `TestObjectWALPartialPruneNeverRewindsPublishedWatermark`。 |
| W03 | 冻结段前缀、活跃项和写入位置后，后续写入的位置严格大于 F，键不属于冻结的删除集合。提交后拼回保留前缀和全部并发尾段。 | `TestObjectIngestWALConcurrentCheckpointKeepsNewTail`。要求追加内容不可变、同一流只有一个检查点发布者。 |
| W04 | 完整检查点持久化前不得删除前缀。发布前崩溃可以重放旧状态，发布后崩溃由水位屏蔽旧副本，任意部分删除均不改变逻辑结果。协调模式还要求归档成功后才回收。 | `TestWALArchiveFailureRetainsSegmentsUntilRetry`。模型覆盖一个任意活跃键及一次任意删除，依赖后端的条件发布语义。 |
| W05 | 对更早代次，后续所有代次的最小首位是其合法上界的开端。段末位小于此最小值等价于小于每个后续代次的首位。按代次逆向求最小值，逐段检查。 | 排序依据为代次和 LSN，段序号可在清理后重置。前提是每个段原子提交且接管者先读完可见的有效段。 |
| W06 | 对 n 条记录预留下一位置，约束 `n≤MaxUint64−first`。每个 `first+i` 均严格小于后继位置。段内首位与对象名一致，之后严格加一。同样的容量边界适用于孤立写入者回收。 | `TestRecoverySegmentFramesMustMatchTheirObject` 和 `TestRecoveryEpochExhaustionPreservesLastOwner`。 |
| W07 | 排除整段过期的旧写入后，已知位置 a 之后第 k 条应为 a+k。每应用一条均要求当前 LSN 等于前一位置加一，归纳得剩余序列没有重叠或空洞。没有检查点的老流可能已清理前缀，此时以首个有效记录为锚点。 | 中间段 2 缺失时原逻辑仍成功打开 1、3，接管还会清除第 3 段。见 `TestObjectWALGapCannotBeSilentlySkippedByWriterOrOrphan` 及早期跨代重叠回归。 |
| W08 | 对一条活跃请求，受理建立初态，预处理替换计划，旧版发布标记仅更新进度，终态同时移除请求和计划。分别应用四种转移，检查点投影与完整回放保留相同的计划。不同记录号分别更新，批次拆分不改变其他记录的计划。 | 原来的「受理和最后一条状态」会在发布时遗忘计划。见 `TestObjectWALCheckpointPreservesPlanAcrossLegacyPublication`。 |
| W09 | 对每个记录号区分未见、活跃、受理段已清理但仍见进度三种状态。后两种状态不能接受新受理，只有终态能解除。缺少终态时，未匹配进度会使恢复失败。活跃请求本身允许恢复。 | 同一记录号的两个受理曾覆盖首项，孤立的旧式单条计划及发布标记曾被忽略。见 `TestRecoveryRequiresUnambiguousLiveRecords`，包括终态后可复用的反例对照。 |
| W10 | 校验通过后，供回调使用的字节与冻结检查点中的字节不能共用可写内存。批量计划拆开重编码，旧格式单条计划单独复制。对不相交区间的任意单字节写不影响保留值，归纳推广到回调的全部写入。 | 回调清空其缓冲区会损坏下一次回放。见 `TestObjectWALCheckpointOwnsLegacyPreparedBytes`。 |
| W11 | 检查点中序号非递减。相邻同序号仅允许同一批次拆开的准备帧和最后的水位。故任意两个不同的接收帧严格有序，每次恢复排序结果一致。 | 原实现允许两个受理帧序号相同，也允许受理与计划同序号。见 `TestRecoveryCheckpointOrderAndReceiptOwners`。 |
| W12 | 相同序号下，每个记录号至多拥有一份计划。对两个不同键做映射写入可交换，故任意拆分次序有相同结果。不同序号允许重新制定计划。完整回放后，对每个活跃身份和批次状态只接受一个记录号。 | 原实现会覆盖同帧或跨帧重复计划，接管及灾备也未验证两条活跃请求共用批次号或幂等键。现在由 [恢复状态机](../internal/storage/ingest_recovery.go) 共同校验，X05 给出单一所有者引理。 |
| W13 | 由 W01–W12 在检查点位置投影出与直接回放相同的逻辑状态。确定性转移保持两个相同状态相等，逐条归纳得任意相同后缀的恢复结果一致。 | [两请求断点枚举](../internal/storage/ingest_checkpoint_model_test.go) 实际调用检查点写入、解码与重放，最多六步，覆盖重新受理、合并准备、发布、失败及完成。1,900 条非空前缀、10,670 个切分，假设旧段全部保留。对照待处理集合、受理序号、状态、计划、回执和最高序号。此有界实验不证明任意并发写入的线性一致性。 |

| 编号 | 灾备重建规则 | 反例或验证入口 |
| --- | --- | --- |
| D01 | 完整协调快照是截至版本 b 的映射，也包括某键不存在的事实。只有版本大于 b 的归档操作能改变该键。清单、元数据、派生目录还要满足租户删除水位。 | 快照 5 已无 WAL 检查点，归档 4 或 5 的写入不能复活它，6 必须恢复。见 `TestRecoverySnapshotIsAuthoritativeThroughItsRevision`、`TestRecoveryBaseAbsentManifestDoesNotResurrectOldTenant`。 |
| D02 | 同一键的不同提交有唯一修订号。归并选择最大修订号的操作，交换任意两项结果不变，因此对任意排列成立。以删除为最新操作时键必须缺失。 | 这条引理用于按修订号归并的控制记录。清单选择还需核对图版本和所有必需对象，不能用文件名字典序代替。 |
| D03 | 对每个活跃检查点比较重建值并从待核对表移除该键。余项恰为仅存在于重建侧的键，两类互斥。未确认数等于两侧键的对称差加上交集中内容不同的键数。 | 单向比较曾漏报多余的检查点。见 `TestRecoveryNewerArchiveOnlyWALDegradesProbe`。并发发布可能造成暂时保守的告警。 |
| D04 | 检查点必须可完整解析，末尾只有一个水位，检查点中活跃记录能通过恢复状态机的结构检查。外置值读取核对长度和已有内容摘要。损坏的引用不可被当作键从未存在。 | `TestRecoveryInvalidCheckpointStopsBeforePublishing`、`TestRecoveryRejectsUnusableBaseState`、`TestRecoverySpilledValueCannotSilentlyChangeOrDisappear`。 |
| D05 | 分片快照的引用闭包包括目录、模式、每个实体页和每个边分片。逐一核对必需引用，若有一项缺失则该候选不完整。目录的版本及记载的租户应与清单相符。 | `TestRecoveryNewerCatalogWithMissingPageIsNotIntact`。存在性验证不读取每个数据页全文，也不证明其内容正确。 |
| D06 | 旋转写入者、恢复旧版本、删除后重建均会提高协调修订号 r，图版本却可能降低。将完整且越过水位的候选映射为 r，其余映射为 0，归并取最大值。初态为空或完整协调快照，逐项归纳得到最新有效发布。 | `TestRecoveryManifestUsesCoordinatorOrderAcrossRestore` 复现 v99/r8 压过 v2/r10、删除后重建、旧快照覆盖新归档。无编号的旧格式不能证明先后，只在没有覆盖水位时按图版本、代次和时间选择。 |
| D07 | 下一次分配要超过所有观察到的协调修订号和代次，包括已被快照覆盖及因缺少对象而跳过的归档。两个最大值分别折叠，到达上限则拒绝越界。 | 原实现可能跳过 r30 的无效归档后从 r2 重新分配。当前格式从归档名取得旧代次，`TestRecoveryArchiveWinnerIsUniqueWithoutOlderDownloads` 验证过时文件读取次数为零。前提是归档名忠实记录该次写入。 |
| D08 | 同版本且可比较的头提交或同算法摘要不相等时，版本差为零也应标记分歧。未提供两侧身份时只能给出较弱结论。保存的探测报告及每次读取结果分别持有独立副本。 | `TestRecoveryProbeComparesHeadsAndOwnsReport` 中两个分歧曾被报告为健康，外部修改还会污染下一次状态查询。 |
| D09 | 同一键、同一正修订号至多有一份可解码的有效载荷。对尚可能胜出的候选，先比较已解码字节再考察引用完整性。否则当且仅当缺对象者排在前面时冲突会消失。 | `TestRecoveryArchiveWinnerIsUniqueWithoutOlderDownloads` 交换较大图版本所在的文件，两个顺序均拒绝冲突。该检查不下载已经被较新发布覆盖的旧文件。 |
| D10 | 非空控制归档包的最大修订号等于文件名中的上界，且每项均为正修订。故包上界不大于快照进度时包中每项都已覆盖。 | `TestCoordArchiveBundleNameBindsItsContents` 复现名为 r3 的包内含 r7，在快照 r5 时被提前移除。恢复也校验被文件名宣称已覆盖的包，需要额外读取包内容。 |
| D11 | 只识别直接子项，以十进制数值选最新修订。可回退到旧的完整元数据，但分配新修订时须越过已观察到的损坏项，并在探测中单独报告退化。 | `TestRecoveryUsesOnlyDirectMetadataAndSnapshotNames`、`TestCoordRecoverySkipsDamagedMetadataWithoutClaimingAHealthyCopy` 覆盖 9 与 10、嵌套临时对象、损坏的 r50 和计数分类。 |
| D12 | 同键同一候选修订只有操作类型与载荷字节都相同才能合并。幂等重传可交换，PUT 空串与 DEL 仍不同。 | `TestRecoveryConflictingControlRevisionIsNotAnOrderingRule`、`TestCoordControlArchiveRetryNeedsTheSamePayload` 覆盖单条、跨包和混合冲突。 |
| D13 | 由所选图头按修订号从新到旧遍历。第一次遇到较早图版本大于相邻较晚版本时，较晚修订即最近一次可观察回退的起点。与删除、清除修订取最大值 b。若 b>0，只接受修订大于 b 的正反向索引目录，旧版无修订目录不能证明归属。 | `TestCoordRebuildDoesNotJoinIndexesAcrossGraphResets` 对照冷读与实体扫描，曾在图版本 1 读到两个不同实体。验证清单删除、版本回退、协调器快照、控制归档、旧版目录及回退后新建索引。假设保留的清单或删除记录可以识别重建边界，后续索引发布与当前图一致。 |

若恢复拒绝旧对象，应保留源数据，在独立目录从完整的快照和日志恢复。不得通过手改版本号、删除中间段或单独提高水位消除报错。已丢失的整段数据需要从其他副本或备份找回。

## 2.8.2 归档与历史版本

归档核对针对本地 `v2.8.2` 标签的单机写入器和 `internal/upgrade282` 读取器。写入端使用 Castagnoli CRC，序号零保留，双槽持久化记录按奇偶位置交替更新。以下命题的前提是归档有完整清单、对象列表和校验信息。压缩流校验不能发现生成归档之前已经彻底遗失的对象。

| 编号 | 命题和证明 | 反例或验证入口 |
| --- | --- | --- |
| U01 | 非零起始位置 s 满足 `s−1≤through` 等价于起始位置不超过检查点的下一位，不必计算可能溢出的 `through+1`。在读帧前验证还能表示后继，故下一段的检查不能重新进入未初始化分支。 | 最大 uint64 后的 0 号受理曾被当作检查点前的帧跳过，回绕还会让任意下一段通过连续性检查。见 `TestWALRequiresDrainedRequests` 的两条 wrapped 用例。 |
| U02 | 同一回执最多一条散文件和一条数据库记录。仅在散文件不存在时解包数据库值。对四种存在组合逐一展开，存在时恰有一个值，且优先级等于源文件存储。按键排序后，前缀下第一个严格大于游标的对象为下一页起点。 | `TestOpenResolvesPackedAndLooseReceipts`、`TestOpenAllDiscoversTenantsAndSeparatesReceipts`。依赖源数据库完整，独立临时文件仅用于读取。 |
| U03 | 迁移需要彻底排空。对任意 ID，受理或进度置待处理位，终态移除，批次按各成员处理，检查点先填充有效受理集。每步等价于 W09 的活跃或未匹配状态。空表与每个 ID 都没有未完成状态等价。 | `TestWALRequiresDrainedRequests` 覆盖残留终态、检查点接续、缺段、校验失败和仅剩空段。不能根据归档证明原进程所有业务写入都已成功。 |

历史版本是给定时间线上的映射。一个版本可以同时有快照、散提交和一个或多个不可变段的表示。以下的“相同提交”要求规范化持久载荷一致，仅用版本和提交 ID 不能证明。

| 编号 | 命题和证明 | 反例或验证入口 |
| --- | --- | --- |
| P01 | 加载的快照版本须与目录版本或对象名一致。模式版本必须与目录版本相等，非空的租户和内容摘要必须匹配。旧版缺失可选元数据的兼容分支保留，版本零只接受旧格式的精确空布局。 | 完整读曾接受内容摘要错误的模式，历史读也可能使用错放的扁平快照。现在尝试较早的可用基线和完整日志，不能恢复则失败。见 `TestHistoricalSnapshotValidatesSchemaAndRecordIdentity`。 |
| P02 | 段首版本 f 必须为正，后继 v 先检查正数再检查 `v−1=prev`，避免有符号回绕。对条目数归纳得第 i 条的版本为 f+i。允许已压实快照覆盖段的前缀。私有基线从 b 重放连续提交至 t，剩余步数 `t−v` 严格递减。 | 原来首末版本检查不能排除 [1,3]、[1,2,2,3]、[2,1,3] 和 [0,1]。见 `TestCommitSegmentRejectsInteriorGapsDuplicatesAndReversals`。 |
| P03 | 优先采用清单明确引用的记录。没有权威引用时，同一版本的候选集合归并为空、唯一载荷或冲突。空是单位元，冲突是吸收元，操作可交换、可结合且幂等，因此任意遍历顺序都应得到同一判定。 | 同版本同 ID 的散文件与压实段可分别表示不同图，两个旧入口均曾任选其一。见 `TestHistoryAndRepairRequireEqualPayloadsForDuplicateCommitIDs`。仅剩一个未引用候选不代表能证明其发布历史。 |
| P04 | 新分支先深拷贝已验证的图，把正版本及所有者的正修订号映射到目标起始版本 1。操作不改变逻辑字段、关系、别名或来源，不修改源图。版本时间元数据不参与逻辑摘要。版本 0 仍建空分支。 | 原来重发写入会把存储名 `note!` 当成覆盖指令，改写 `note` 并套用新的默认值，还会重置归属和别名。见 `TestBranchPreservesLiteralStoredNamesAndValues`、`TestBranchKeepsAliasesSourceOwnersAndIndependentVersions`。 |
| P05 | 名称预约绑定来源、版本和逻辑摘要。所有对象写好后才以目标空清单的原标签作条件发布。若单次发布改变标签，第二次使用旧标签必失败。激活失败可凭同一身份重试，新分支根是独立快照，不产生合成写入提交。 | `TestBranchRetryOnlyResumesMatchingSourceVersion` 改为在实际的快照写入处模拟中断，原有目标不可写、不同来源版本不得接管、重试和冷读断言保留。另见 `TestBranchRetryAfterManifestPublication`。旧代码创建且内容已变的未完成分支须人工核对。 |
| P06 | 快照覆盖至 b，已回放区间为空或 (b,c]。新段 [l,h] 在 h≤b 时无需应用，否则必须满足 max(b+1,l)=c+1 且 h 不超过目标版本。于是新增区间与旧区间不相交，并集恰为 (b,h]。单提交视为长度一的段，结束时 c 必须等于目标版本。 | `TestCompetingLiveCommitsFailBeforeReadOrRetirement`、`TestRecoveryManifestRequiresAReconstructibleVersionRange`。覆盖检查用于实际消费完整清单的路径。只读取版本号或重用已验证标签的探测无需提供完整的重放路径。 |
| P07 | 单提交的租户、对象键版本和 ID 必须与内容一致。分段载荷还需核对包含已声明末版本的提交 ID。回执恢复确认历史提交时也要遵循这条规则。 | `TestPublishedTailIdentityAcrossReadPaths`、`TestReceiptRequiresIdentityMatchInsideTail` 对照冷读、增量、模式、类型、历史、修复和审计。归档存在性探测不读取每个提交段的正文。 |
| P08 | 读到明确损坏的平铺记录可以继续寻找旧快照。读取中断不能证明较新版本不可用，须由同版本的另一份完整表示证明其状态，或停止重建。 | `TestRepairStopsOnUncertainSnapshotReads` 分别中断平铺记录、目录、模式、实体页和边分片，旧实现五次均将 v2 降为 v1 并返回成功。新实现保留 v2。 |
| P09 | 手动恢复未发布的独立提交时，按版本排序后同版本候选相邻。只有当前版本加一且唯一的候选才能推进。出现歧义后该版本及后续版本均无法满足条件。重试同一集合仍停在同一点。 | `TestRecoverOnlyUnambiguousOrphanPrefix` 以 1、2a、2b、3 为输入。旧实现按文件名发布至 3，新实现停在 1 并报告三项阻塞。显式恢复仍需运维人员确认唯一孤立提交应当发布。 |
| P10 | 修复重叠段时，首先要求同版本重复载荷逻辑相等。若已覆盖至 c，将后段 [l,h] 中的 (c,h] 重新封装。并集不变，交集为空。最后用 P06 核对再发布。 | `TestRepairOverlappingSegmentsPublishOneCopyOfEachVersion` 覆盖 1–2 和 2–4 两段。旧重建结果重复引用版本 2，与严格冷读约束冲突。 |
| P11 | 新提交或丢弃缺失类型边的修复只能在 0≤v<2⁶³−1 时分配版本 v+1。批次接近上界时逐条处理，已提交结果仍可按回执重试。 | `TestRepairNeverPublishesWrappedVersion` 复现修复计划和实际快照从最大值变成最小负数。`TestLastGraphVersionIsUsableOnce` 验证最后一次写入、下一项拒绝、重试及冷读。 |
| P12 | 持久化清单先按原值验算校验和。基线字段为零且快照键有确定版本时按键补全，再校验实际快照版本。结合 P06，可回放的尾部长度为目标版本减基线版本。 | `TestLegacySnapshotBaseInferredAfterManifestChecksum` 验证旧分片清单的 v1 快照加 v2 尾部。空租户 v0 仍由 `TestColdLoadLegacyVersionZeroCatalog` 覆盖。 |
| P13 | 递归列举的文件仅在约定目录的直接子项且名称合法时才是可发现的提交。嵌套副本相对路径至少含一个斜杠，不能被恢复、历史读取或删除流程采纳。显式引用的旧格式对象仍按其清单读取。 | `TestHistoryDiscoveryDoesNotPromoteOrDeleteStagedObjects` 验证散提交与提交段，原恢复流程还会把暂存的散提交提升为当前图。 |
| P14 | 历史版本只有快照时，选择快照键的同时选择该对象的时间。两个表示均可读时优先分片目录，列举顺序不应影响结果。 | `TestHistorySnapshotTimestampSurvivesCommitCleanup` 强制两种表示的修改时间相差一秒，之前按列表时间恢复会误报版本变化。 |
| P15 | 有提交可查且创建时间非零时，历史版本时间以该记录为准。最新图重放时从实际应用的散提交或段中取得头身份和时间，避免因重新发布清单改变时间，无需为此重复下载提交段。 | `TestHistorySegmentHeadUsesCommitTimeAfterManifestRefresh` 复现只含段的头在清单更新时间变化后无法按记录时间恢复。 |

## 自动备份、保留与调度

假设自动任务独占备份前缀，单个清单不可变，分页提供按对象名严格递增的完整结果，清单读取能反映已完成的删除。单次遍历不能替代外部并发写入时的一致快照。本节的实际执行只用内存清单和任务文件，未测远端对象服务。

| 编号 | 命题和证明 | 反例或验证入口 |
| --- | --- | --- |
| B01 | 按创建时间和键升序。每加入一条，旧秩 i 当且仅当插入位置不大于 i 才加一。秩只增不减，故从空表开始，截取前 101 项与最终全量排序取前 101 项相同。自动备份总数 n 中第 i 项恰有 n−i−1 项更新。数量和年龄条件各为前缀，取并仍为前缀。 | `TestBackupRetentionMatchesFullSort` 对照独立全排序，覆盖 60 组策略与验证位置、同时间的跨页并列、手动条目及精确截止时间。忙碌项可以使实际删除量少于上限。 |
| B02 | 完整遍历后，只有匹配验证过的清单、检查点可读、候选符合本轮策略且不是最新或验证项时才允许删除。对已排序的任意一项逐一应用这些条件即得保护性质。 | 旧实现第二次遍历可删除只在第二次出现的新备份，甚至在验证对象缺失、已变或检查点损坏时继续删除。见 `TestBackupRetentionRequiresTheVerifiedCaptureAndOneInventory`、`TestBackupRetentionReadFailurePreservesPendingCheckpoint`。 |
| B03 | 删除前持久化一个待处理项，先移除清单再移除载荷。失败时若清单可见，重算其资格。若列举中缺失，重新读取确认不存在才单独清载荷。计数从零开始，每次成功加一，达到 100 即停止，续做也计入。 | 中断后中间项进入受保护的最新两份时，旧实现仍优先删除它。见 `TestBackupRetentionRechecksPendingAgainstCurrentPolicy`，另有 205 份分三轮删 100、100、2 份和末页失败零删除的测试。 |
| B04 | 仅自动对象备份终态可更新成功历史。已观察任务 ID 与新状态一起持久化。重复观察该 ID 不再更新，失败数饱和于 64。有效策略下，延迟每步翻倍直至封顶，纳秒乘积可表示。 | `TestBackupScheduleObservesEachTerminalTaskOnceAcrossReopen`、`TestBackupScheduleRejectsUnrelatedSuccess`。原实现会把错误关联的手动任务当作自动备份成功。 |
| B05 | 重置必须同时排除本地运行任务和调度记录绑定的非终态任务。清空重试字段保留成功历史。 | 新进程本地表为空，旧实例刚开始捕获且尚无捕获 ID 时，原来允许重置。见 `TestBackupScheduleResetChecksPersistedRunningCapture`。外部实例是否真正停止仍依赖现有失活判定与写入租约。 |

## 增量索引与冷读等价

前提为目录和反向目录对应同一基线，每个发布的对象不可变，日志在基线之后严格连续，实体和边满足上文的身份约束。只在可确定完整依赖集时使用增量，其他场景由完整读处理。代码见 [增量构建和读取](../internal/storage/index_delta_overlay.go) 与 [冷读对照](../internal/storage/index_delta_overlay_test.go)。

| 编号 | 命题和证明 | 反例或验证入口 |
| --- | --- | --- |
| I01 | 固定一个键，把缺失视作独立值。空尾与基线相同。未触及该键的提交保留原值，触及的提交用最新值或删除标记覆盖。对提交数归纳，得到每个键的最终值。前提是每步计算包含所有影响该键的依赖。级联删除需要双向邻接，模式变化、不可局部判断的身份和基数约束回退。 | `TestArch_P2_1_CommitTailDeltaOverlayStrongConsistencyINV47`、`TestResolvedIngestOverlayMatchesColdGraph`。检查范围的长度和按下标计算的期望版本，不计算末版本的后继。 |
| I02 | 对具备类型和两端的边，局部取数与图写入、删除使用同一规范三元组。已存在时取旧边，原字段只在新写入胜出时改变。别名只用于写入的来源信息。 | `TestOverlayUsesCanonicalEdgesAndOwnsReturnedValues` 复现换别名写入丢失旧字段、来源和调用方改动污染后续反向查询。普通访问返回深拷贝。`TestOverlayDeletesByTripleEvenWhenAliasIsPresent` 复现已删除的边仍可见。 |
| I03 | 完整图和子图均优先查直接 ID。要求单条提交内每个待删键只出现一次，且在该步子图中确有直接目标。否则无法排除别名，只能回退。 | `TestOverlayCannotTreatMergedAliasAsMissing` 中 b 合入 a 后按 b 删除，普通删除及带条件的删除都曾在子图中误判为空操作。 |
| I04 | 基线去掉触及项后，与两个已排序的新增流按边 ID、邻居和方向合并。自环的入向和出向为不同项。每次取各非空流的最小头部，剩余项都严格更大，未处理项总数减一。空流移除即退化到二路或单路。终止回调后不再排空尾部。 | `TestOverlayPostingsAndDirectedCursor` 覆盖自环、过滤、游标、每个位置的错误与主动停止。旧实现取消后仍交付后续边。 |
| I05 | 按分片和实体 ID 形成全序，索引层从大于等于游标处读取，查询层验证并跳过相等的唯一项。两步复合恰好留下严格大于游标的后缀，逐页读取无丢失、无重复。 | `TestOverlayValidatesCursorOnChangedEntity` 以每页一项执行真实查询。旧逻辑在增量层先排除了游标实体，第二页报告游标不存在。 |
| I06 | 基线无实体页时，所有存活实体均来自增量。按其实际分片计数，非空增量必有正数个逻辑分片，执行器不会把懒加载外壳判为空图。 | `TestOverlayFirstInsertAfterEmptyBase` 原来在只存在模式的基线上首次插入实体后返回空集且没有错误。非空基线下的统计量仍是计划估算。 |
| I07 | 固定一个标量索引键。旧桶中只保留未触及的 ID，新桶只加入触及且最终仍匹配的 ID。这两类不相交，并集即最终满足条件的 ID 集。相同 ID 的有序多路归并去重，过滤后仍有序。 | `TestOverlayPostingsAndDirectedCursor`、`TestArch_P2_1_CommitTailDeltaOverlayStrongConsistencyINV47` 对照旧值、删除、插入、重复过滤值和起点。 |

## 发布对象、缓存与后台任务

| 编号 | 命题和证明 | 反例或验证入口 |
| --- | --- | --- |
| R01 | 对每个公开可写单元 c 和已发布单元 p，复制后 c≠p。由数组写读公理，对 c 赋值不影响 p。对后续赋值次数归纳，得到切片、嵌套容器与可选配置字段的所有权隔离。只读借用回调遵守不修改、不保留的既有前提。 | 六种返回路径原来共享提交键切片，包括缓存状态查询。见 [缓存所有权测试](../internal/storage/cache_ownership_test.go) 中的 `TestReturnedManifestsDoNotChangePublishedReadSets`。 |
| R02 | 取写缓存前捕获代数 g，在读缓存锁内仅当代数仍为 g 时发布。若中间有 d>0 次失效且计数器未回绕，g+d≠g。检查之后才发生的失效需要同一把锁来清除记录。 | 旧逻辑在取到图后才记代数，存在先取旧图、失效、再读新代数并发布的交错。见 [缓存发布](../internal/storage/cache_revalidate.go) 和 `TestReaderCachePublishFromWriteCacheWinsOverOlderInFlightLoad`。数学条件为单个在途操作中不发生 2⁶⁴ 次失效。 |
| R03 | 读集由租户、布局、图版本、提交头、逻辑摘要、重放规则边界、快照和有序提交引用共同确定。比较各分量即可证明元组相同。完整复用写元数据还需对象存在性与版本标识相符。缺少标识时需相同租约标记。接管后借图只使用新清单和元数据。 | `TestCachedReadSetRequiresSameLogicalHead`、`TestReaderCacheReusesExactWriteCacheForCatchupAndKeepsPublicResultsIsolated`。前提是对象内容不可变且存储端提供的非空 ETag 对同一键有效。提交段大小是估算信息，不参与逻辑相等。 |
| R04 | R01 应用于运行任务和已保存的配置。准入表用任务的持久化表示作私有快照，数值型指针通过配置项解码分配。调用方修改提交值或重用结果时，后续任务合并和限额判断仍由已保存的值决定。 | `TestQueuedTaskOwnsItsParameters`、`TestCommittedTenantConfigOwnsItsValues`。配额在启用写入压力控制的服务配置下验证。 |
| R05 | 持久化任务参数经 JSON 数字归一化，整数 n 要求落在非负 int64 范围且 int64(float64(n))=n，转换前排除上界 2⁶³。二进制浮点模型验证 0 到 2⁵³ 的全部整数。更大的整数逐值验证，备份保留和导入批次另受业务上限约束。 | 2⁵³+1 变为 2⁵³，最大 int64 被舍入成 2⁶³，原先执行时读取失败会回退到默认值。非整数保留数量也曾变为零。见 `TestQueuedTaskRejectsChangedNumericLimits`。约束作用在已经送达存储层的值，无法恢复上游已经损失的精度。 |
| R06 | 读缓存的后台刷新不能用相同版本和路径替换发布身份。现成条目要求读集和对象标签相符，增量复用还要求同一非空写入者令牌、代次及路径前缀。假设清除重建更换令牌，则旧模式不能作为新租户的增量基线。 | `TestSchemaCacheCannotRelabelRecreatedTenant` 使用不带进程内回调的读端，复现重建后 v1 直接刷新及相同快照路径追加到 v2 均返回旧类型。 |
| R07 | 只加载快照的尽力读取报告快照版本，不得包含后来提交的摘要、头 ID、尾部或时间。版本下限接口对于可见版本低于所需版本的结果返回错误。底层可见性查询保留实测版本，便于上层单独处理延迟。 | `TestListCITypesBestEffortSkipsCommitTail`、`TestCatalogReadSetOwnedByItsCaller`。各次返回的清单可独立修改，不增加正常增量读取的快照请求。 |
| R08 | 探测到清单变化后，复用旧图要求经过验证的逻辑摘要相同。对增量路径，重放后的最终摘要须能验证且匹配目标。假设摘要在参与比较的图间无碰撞，否则只允许从新清单冷读。 | `TestReaderCacheLegacyHeadAfterSnapshotPathReuse` 重建同名租户并复用快照路径。缺失摘要或使用未知算法时，过去会把旧实体带入新图，同版本刷新也曾错误复用旧图。 |

## 批次、历史版本与回执

前提是同批的策略和模式来自同一写入视图，受影响的关系集合完整，版本计数可表示。见 [图的顺序应用](../internal/graph/apply.go)、[批次验证](../internal/storage/ingest_batch_apply.go) 和 [重放及回执](../internal/storage/ingest_batch.go)。

| 编号 | 命题和证明 | 反例或验证入口 |
| --- | --- | --- |
| X01 | 对每一维，限额 q 为零表示关闭，其余维度要求新数量不超限或严格下降。令超额为 max(0,n−q)，关闭时为零。每步超额不增，原先有超额时严格下降。独立应用到实体和边，再对逻辑版本归纳。 | q=1 时 1→2→1 曾整体通过，历史版本可读到超额数据。见 `TestIngestDurableBatchRequiresValidIntermediateVersions` 中的实体和边两例。 |
| X02 | 缺少前序证明时，全图校验得到初始证书。在同一模式下，未变边延用上一步结论，变化边重新校验，关系删除同时校验模式引用。由归纳每个可读版本均符合当时的关系约束。 | 同一条边先缺少必填字段、后补齐，原逻辑只看终态。现在检查每步，失败则丢弃私有图并隔离各请求。见同一测试的 required edge field。 |
| X03 | 在可表示范围内，获准且内容变化的请求使版本加一，失败、已重放和空操作保持图与版本不变。故版本连续，成功数等于尾部增量。比较并交换请求组的前置条件仍按共同基线判定。 | `TestIngestDurableBatchCASCohortPreconditionFailureUsesCommonBase`、`TestIngestDurableBatchPublishesOneSegmentAndManifest`。合法批次仍只写一份提交段、一份清单，关系模式只读一次。 |
| X04 | 既有回执是该请求的终态，重复请求仅增加重放标记。对重试次数归纳，原结果、版本和错误码不变，恢复配额不改变已失败请求的结果。 | X01、X02 的三例在较晚版本分别重试全部请求，校验版本、成功和失败项数、原因及错误码。仅针对回执仍在保留期内的相同负载。 |
| X05 | 已重放、已确认冲突的项不再申请新回执。对剩余请求按来源、采集器、命名空间和非空标识逐个认领。若有重复，在写入 PREPARED 与发布前拒绝整组。对认领数归纳，已认领的键都只有一个拥有者。 | 原实现可先发布两个版本才报告冲突，当同一幂等键在第一条中等于批次号时还能无错误双写。`TestIngestDurableBatchReservesFreshReceiptsBeforePublication` 覆盖四类冲突、不同来源范围内的正常并行键和已存回执重复重放。 |

## 回收、保留与续跑

代码见 [回收候选与保护集](../internal/storage/gc.go)、[统一协调对象](../internal/storage/coordinated_store.go) 及 [回归测试](../internal/storage/gc_reachability_test.go)。假设不可变对象键在本次回收期间不被原地替换，列举完整并按键排序，正常写入者遵守现有维护锁与租约，活跃读者按约定更新进度。目录引用检查复用同一轮已解析的当前目录，不为每个分片增加一次远端存在性探测。

| 编号 | 命题和证明 | 反例或验证入口 |
| --- | --- | --- |
| H01 | 对每个必须保留的快照取目录、模式、实体页、边分片的并集。每加一个根，保护集只增不减。显式引用的目录无法读取或身份不符时，不得据此回收历史。没有显式引用的旧扁平快照允许不存在分片目录。 | `TestGCIncompleteSnapshotRootsRetainReusedData` 中第二版只改模式并复用第一版数据。目录缺失、损坏、放错版本或租户时，原回收流程均导致放回正确目录后仍无法冷读。现在四种情形都零删除。 |
| H02 | 读者水位取有效读者可见版本和正快照版本的最小值，快照下界另计，含零。若落后读者依赖提交 v，则包含该提交的段末位至少为 v，大于此读者的快照版本，必定超过全局下界。在其追平之前保留整个段。 | `TestDirectCleanupCommitsRespectsLaggingReader` 复现单独清理跳过读者水位时，原先删除两个独立提交或整个合并段。读者追平后两种形式均可释放。 |
| H03 | 设协调快照文件名为 r、正文为 b。仅可读、r=b、引用可解析的快照能证明已覆盖不大于 b 的修订。所有当前与保留快照的外置引用检查完后才能清理无主对象。 | `TestGCDamagedCoordRootsDoNotAuthorizeRetirement` 复现文件名 100、正文 5 时误删版本 50 的删除标记和版本 60 的归档包，也覆盖损坏指针、不可读快照。租户级检查按需只读取最新快照。 |
| H04 | 只有同类且可识别的版本参与排序和保留计数。已见的有效更新项数是全局更新项数的下界，故每个被删候选至少有 k 个更新项，最后一页保留 k 项。前提是归档生产者使用规定的定宽名称。 | `TestGCArchiveRetentionCountsOnlyRecognizedObjects` 中夹杂三个其他文件曾使最新两份清单、元数据和控制归档丢失。控制记录的末尾删除标记另按 H05 处理。 |
| H05 | 只在 H03 成立、全部旧项已处理且独立历史为空时回收末尾删除标记。若游标落在同一组内，再检查组的第一项。假设有早于游标的残留项，其键必然小于预期的第一项，矛盾。 | `TestGCResumedControlTombstoneChecksPriorRevisions` 模拟过期延迟或迟到的写入位于游标前。确认旧项已消失后可继续回收。 |
| H06 | 在对象集、时间和读者不变且无写入错误的同一轮内，用计划数增加模拟成功删除，按处理项数归纳，预演与真实运行的前序全部完成条件相同。 | `TestGCControlPlanIncludesEligibleTombstone` 中预演过去漏列末尾标记，真实删除两项。现在计划顺序、数量与实际一致。跨轮、跨时刻仍需重新判断。 |
| H07 | n 项历史需分配的保留起始容量为 n−max(0,n−k)，落在 [0,n]，每次列举的额外前瞻有界。 | `TestGCUnlimitedRetentionOnSmallHistory` 复现 k 为平台最大整数时原先计算 k+4 回绕引发 panic。实际保留量未因分页上限而缩小。 |
| H08 | 正宽限期 d 要求退役记录整体解析成功、该键的首次观察时间 t 非零且不早于对象最近变更。首次观察或证据无效时令 t 为当前时刻，故当轮不能满足 now−t≥d。 | `TestGCRequiresWholeRetirementObservation` 复现空时间和部分可解码的记录触发提前删除。宽限期为零时仍按显式即时回收语义处理。 |
| H09 | 按完整键格式识别检查点合法归档、溢出块及其他对象。只有前者可参与数值修订排序，只有确属本系统的、未引用的溢出块才可按孤块回收。 | `TestCoordGCCheckpointArchiveOrderAndOwnership` 复现 9 与 10 字典序颠倒且其他同后缀对象被误删。 |
| H10 | 执行前先持久化退役证据，失败即停止。成功删除序列是计划的前缀。某键最后删除标记排在旧 PUT 之后，任何中断均不能让已删键复活。 | `TestCoordGCRequiresPersistedRetirementObservation`、`TestCoordGCFaultLeavesTombstoneUntilPrefixIsGone` 在写标记和删除中途注入失败，核对计数及重试顺序。 |
| H11 | 同一进程的同一回收器不可重入。每次开始变更前，保守地从上一次成功请求租约的发出时刻计算经过时间，超过一半需续约。 | `TestCoordGCCannotReenterOrUseExpiredLease` 覆盖同一持有者并发调用及暂停三分钟。结论仅涉及操作开始时，不能保证在途对象存储请求在租约到期前完成。 |
| H12 | 仅当已见至少 k 个严格更新且不同的正修订时，才允许按此条件淘汰正修订。当前分页窗口给出的证据在全集仍成立，窗口不足只会多保留。图版本保留条件另外检查。 | `TestGCArchiveRetentionPreservesRecoveryAfterRollback` 覆盖图版本由 99 回退到 1、新图头尚未归档的场景。原实现回收后会从 2 错误恢复成 99。 |
| H13 | 快照保留排名及时间锚点只接受所属目录的规范对象。平铺版本号按固定宽度排序，看到至少 k 个更新的真实锚点才可按数量淘汰。 | `TestSnapshotRetentionCountsOnlyRealAnchors` 复现临时子目录把时间锚点从 2 推到 3，且要求保留两个时删掉第一个。覆盖本地与分页候选。 |
| H14 | 最晚提交时间是对非零时间取最大值。对段长度归纳，这个最大值在窗口内当且仅当至少有一条记录在窗口内，版本上界单独取末条版本。 | `TestHistoryRetentionChecksEveryCommitTimeInSegment` 模拟时钟回拨 90 分钟，旧逻辑只根据末条时间提前回收。再过两小时验证确能回收。 |


## 异步接收、定时与重试

代码见 [接收和摘要](../internal/storage/ingest_accept.go)、[调度器](../internal/storage/ingest_scheduler.go)、[回退时间](../internal/storage/ingest_pending.go) 和 [结果读取](../internal/storage/ingest_service_status.go)。时间模型以持续时间为有符号纳秒数。假设队列有可用工作者、完成事件最终得到处理、同一租户只有一个在途批次。下述到期界限不承诺繁忙时的提交延迟。

| 编号 | 命题和保持步骤 | 反例或验证入口 |
| --- | --- | --- |
| S01 | 首项在本机的计时起点为接收时间和当前时间的较早者。正常定时器的初始截止时间至多晚一个间隔，原有合批等待、显式回退和强制刷新各自处理。压力检测先从非负耗时减去宽限期，避免在最大间隔上相加。持久化时间不变。 | `TestIngestSchedulerClockRollbackAndRetryOrdering` 使用虚拟时钟，恢复记录快一天时旧流程会等待一天。现在两种调度路径都在一秒到期。 |
| S02 | 正间隔 d=100q+r，0≤r<100，抖动比例 p∈[80,120]。目标整数为 qp+⌊rp/100⌋。先计算小余项，对 q 判上界再乘，最终夹在一纳秒和最大间隔之间。指数倍增只在当前值小于 30 秒时执行。 | `TestIngestRetryDurationBounds` 对照任意精度整数，覆盖 41 种比例及四组间隔。旧算法能把正延迟变成零或负数。 |
| S03 | 设已完成前缀为 A，已派发组为 BC，B 成功，C 需重试，未派发后缀为 D，新到为 E。重试后得到 AB 与 CDE，拼接仍为 ABCDE。按派发次数归纳，调度不交换租户内顺序。前提是工作者只退回有序后缀，接收序号无缺口或缺口被显式跳过。 | S01 的同一执行中，另一个租户先到期，受阻租户经过唤醒再按 1、4 的顺序派发。另见 `TestIngestSchedulerPreservesForceDuringFailedFlush`。 |
| S04 | 接收时先分离会被规范化的条件数组。以已编码请求构造独占的挂起对象，幂等键路径还原批次号。等待和状态结果分别复制失败、冲突数组，递归复制其中的 JSON 容器。任一方的写入都落在对方不可达的位置，对后续修改次数归纳即得相互隔离。 | `TestIngestServiceAcceptOwnsDeferredPayload` 曾把已接收的写入改成版本冲突。现在冷读实体、回执与最初的请求一致。`TestIngestServiceWaitAndStatusOwnTerminalDetails` 验证重复读者。 |
| S05 | 时间的规范表示为当地时间减偏移量。其余字段相同时，两个时刻相等当且仅当当地时间差等于偏移量差。行式回执、排队摘要都使用同一 UTC 变换。旧 WAL 摘要不同可按规范请求复核。假设摘要无碰撞，仅变换声明为时间的字段。 | `TestIngestServicePendingAndPersistedReplayUseSameTime` 复现相同请求以 UTC+8 和 UTC 表示时，原先在途冲突而完成后正确重放。 |


## Raft 的本地持久化

代码见 [本地日志](../internal/coord/raft/storage.go)、[记录检查](../internal/coord/raft/storage_validation.go) 与 [单节点验证](../internal/coord/raft/local_store_test.go)。L01 到 L07 的对象是本地投票文件、状态机、日志与快照。假设操作系统正确实现原子替换和同步，调用方拥有唯一目录锁，正常提案由同一提交循环串行化，只对未提交的后缀执行截断。此处没有证明多节点选举或消息传递的正确性。

| 编号 | 命题和保持步骤 | 反例或验证入口 |
| --- | --- | --- |
| L01 | 快照、持久末位、内存末位分别为 s、d、n，满足 0≤s≤d≤n，n 的后继可表示。初始全为零。非空后缀从上一步末位加一开始，任期为正且不减。重复刷盘仅追加 (d,hi]，要求 lo≤d+1，得到新末位 max(d,hi)。重放中只允许完全相同的重叠项，替换须有显式截断。 | `TestRaftLocalLogWritesKeepDurablePrefix` 直接先刷第二帧时旧存储层会确认，重开报缺口。也覆盖重复索引、非法任期、未知类型和跨快照的不相容前缀。`TestRaftLocalLogExhaustion` 检查保留末位的后继。 |
| L02 | 只有写入长度与请求相等且同步成功时才前进持久末位。失败后回到旧位置并同步截断，无法确认磁盘状态时拒绝继续写。 | 写函数返回半段及空错误时曾推进内存末位。测试使用本地写入回调，不能推断正常文件接口会返回相同组合。 |
| L03 | 任期严格增加时重置投票，任期相同时允许从空到指定对象或重复原选择。对持久变更数归纳，每一任期最多一个选择。节点重开时持久任期至少覆盖日志和快照的任期，最大任期不再自增。 | `TestRaftLocalHardStateAndSnapshotTransition` 覆盖持久层改投、清空和回退，`TestRaftLocalStoreSnapshotAndSuffix` 覆盖重开时任期文件缺失。 |
| L04 | 计数头占 4 字节，每个日志项再加入 21 字节头和正文长度。按项数归纳得到最终游标。票据、快照、日志均须完整消费记录，已知格式的校验和正确仍需检查条目域。 | `TestRaftLocalLogRejectsAmbiguousRecords` 复现三类记录多出未消费字节、重复索引、任期下降与未知类型仍被接收。 |
| L05 | 新快照为 k。若 k 处任期匹配，内存保留 n−k 项，磁盘保留 max(0,d−k) 项，后者是前者的前缀。若不匹配，两者清空。先替换快照后替换日志，后一步失败便停止接受新写，直到重开完成核对。 | 原实现可向已经脱离目录的旧文件继续确认写入。用临时目录模拟替换失败。既有 `TestProp_Round5_RaftWriteWALFrameGuardedPartialSnapshotOverlapPreservesTail` 验证匹配的部分重叠。 |
| L06 | 在转成机器整数前检查偏移量处于 [0,n]，仅当限制小于剩余项数时相加，返回末位不超过 n，空尾页成立。 | `TestRaftLocalSliceLimits` 用两个条目与最大整数上限复现切片 panic，另检查超大起始索引。 |
| L07 | 设已提交前缀到 c，替换从 a>c 开始。中断时能确认的末位是原末位、a−1 或新末位之一，都不小于 c。其余不确定位点不得猜测性地丢弃已写数据。 | `TestRaftLocalCrashCutsKeepCommittedPrefix` 对同一截断和替换序列在普通与预分配文件中枚举 158 个字节断点。152 个能接续写入并再次重开，6 个处于预分配区内部分写入的校验码处，保留原文件返回错误。 |

`TestRaftLocalStoreSnapshotAndSuffix` 用独立单投票者和内存协调状态机，不启动监听器。以快照间隔 1、4、1000 分别开启三轮，核对条件写入的成功次数、失败不改变修订、临时值消失和重启后的精确内容。数据修订号只计成功的数据变更，不能拿日志索引代替。


## 验证范围与边界

本轮在本地 3.0 分支完成分阶段验证，使用内存对象存储、临时持久化目录、虚拟时钟和单进程状态机。未运行真实 S3、多节点网络故障或网络安全测试。求解器验证的是上述抽象模型，未证明完整 Go 程序的所有执行，也未穷尽所有隐式不变量。各阶段的测试结果只适用于相应代码状态。

最后一项 D13 的八个恢复场景均通过两轮竞态检查。复验使用以下命令。

```sh
orb -m ubuntu bash -lc 'GOPROXY=off go test -race -count=2 -run "^TestCoordRebuildDoesNotJoinIndexesAcrossGraphResets$" ./internal/storage'
```
