# 第七版 L0 → L2 代码自查

> **[第七版双入口](PIPELINES.md)**　[单域 Test](curator_pretrain/orchestration/domain_test/README.md) · [全局 Product](curator_pretrain/orchestration/product/README.md) · [验收](STREAMING_MATRIX.md)

**复查入口**　[第七版检查项](V7_CHECKLIST.md) 对照 [运行说明](PIPELINES.md)。Test 不得提交 L2，Product 必须检查全局组件和按拟删域选择的直接证据。检查变更前后逐 ID 集合，作用域变化单列。下文第六版自查记录只解释旧版。

## 历史附录 · 第六版旧图与实现

[入口与参数](STREAMING_HANDOFF.md) · [主图](assets/main-pipeline-v1.svg) · [原始要求逐项对照](STREAMING_MATRIX.md) · [配置模板](configs/main-streaming.json)

本次按工作树中的实际调用关系检查。**未运行测试，未启动 GPU、集群作业或发布。** R21 的 40 TB 专项与第 15.4 节不在本轮。现有运行时限额、恢复和超限保护继续生效。没有标注“验收通过”的条目。

## 进入哪条路径

使用同一个 `curator-pretrain run` 入口。配置选择 `execution.scheduler=streaming`，目标为 `--until decontam`。核对 [MainPipeline](curator_pretrain/orchestration/pipeline.py) → [execute、Engine.drain、Engine.run](curator_pretrain/streaming/graph.py)。保留原调度器供兼容和对照。使用旧配置不会自动得到第六版行为。

运行前请确认上游标签、比较范围、实际 Eval 证书及保护审批。缺失域封存件走 `uncovered-scopes.parquet`，已具备条件的支路可以完成。输入损坏、契约矛盾、摘要不符和未关闭的全局贡献不能当成空输入。候选运行成功也不等于获准训练。

## 对照原交接书逐节自查

| 节 | 代码接入与边界 | 静态判定 |
|---|---|---|
| 0 | [dependencies](curator_pretrain/streaming/dependencies.py) 的 `compile` 声明普通分区，`extend_protection` 补入实际联合范围。记录逻辑、引用、资源、可选复用、发布及运行依赖。[graph](curator_pretrain/streaming/graph.py) 按来源就绪推进 | 有调用。14 种暂停未注入 |
| 1 | [contract](curator_pretrain/streaming/contract.py) 限定单主域、域内 Fuzzy、独立属性和执行参数。[publication](curator_pretrain/streaming/publication.py) 区分诊断及正式提交 | 有调用。未改审批政策 |
| 2 | 历史基线只作比较条件。新入口由 [observations](curator_pretrain/streaming/observations.py) 记录实际配置、角色与时钟 | 未拿旧收据代签 |
| 3 | [主图](assets/main-pipeline-v1.svg) 对应 C1 与 MD5 同轮投递、候选签名、范围和联合保护。实际物理任务由 `stream_lane`、`gpu_dispatch`、`native_started` 等事件记录 | 有调用。时间线待采集 |
| 4 | [Engine](curator_pretrain/streaming/graph.py) 独立调度准入、读取、转换、两种键、签名、标记、归约、写入、提交。父 Future 在槽外订阅 | 有调用。交叉暂停与饥饿待测 |
| 5 | [文件继承](curator_pretrain/registry/file_inheritance.py) 与 [Source](curator_pretrain/streaming/source.py) 读取原件，按来源构造、归一化后执行域清洗。清洗前保留基线，逻辑清单只存窄列及父引用 | 有调用。正式 L1 四项零字节待实测 |
| 6 | [DeviceQueue](curator_pretrain/streaming/device.py) 与 [NativeSession](curator_pretrain/infra/runtime.py) 复用 Ray。设备租约、按完成补位、兼容合批、事件回传、让卡与受控重建 | 有调用。吞吐及重叠未知 |
| 7.1–7.3 | [forks](curator_pretrain/streaming/forks.py)、[rank](curator_pretrain/streaming/rank.py)、[fuzzy](curator_pretrain/streaming/fuzzy.py) 共享清洗后键。A 先做局部归约。B 暂定签名在源内筛选后按域重标 | 有调用。最终代表仍须等相应作用域闭合 |
| 7.4–7.5 | [evaluation](curator_pretrain/streaming/evaluation.py) 从独立基线抽样。C1 可以先行，普通 Mark 不依赖 A。联合复算按 Exact 保护并集触发 | 有调用。阈值与逐 ID 等价待测 |
| 7.6 | [join](curator_pretrain/streaming/join.py) 按来源、域与保护组投票。按分区接收 Mark，最终复核到汇总清单的直接引用。[narrow](curator_pretrain/streaming/narrow.py) 分区代表跳转。终态保留可提前暂写，未决阻止发布 | 有调用。不能凭一个桶的结果发布 |
| 8 | [ledger](curator_pretrain/streaming/ledger.py) 封闭区间和分桶收据。[publication](curator_pretrain/streaming/publication.py) 绑定候选、父清单和全部判定。[Snapshot](curator_pretrain/core/artifacts.py) 接管分片并提交 | 有调用。故障恢复待注入 |
| 9 | [资源参数](configs/execution/streaming.json) 控制字节、行数、展开量、文件额度、缓存与溢写。超过不可拆单条预算会报错 | 保留保护。排除 40 TB 专项 |
| 10 | [主入口](curator_pretrain/orchestration/pipeline.py)、[原生会话](curator_pretrain/infra/runtime.py)、[执行目录](curator_pretrain/streaming/)、[NeMo 分桶](../../nemo_curator/stages/deduplication/fuzzy/lsh/lsh.py) 与 [建边](../../nemo_curator/stages/deduplication/fuzzy/buckets_to_edges.py) | 有调用。扁平桶限新版启用 |
| 11 | [观测与回退](STREAMING_HANDOFF.md#五如何读一次运行的证据) 保存配置、等待、角色 I/O、可见时刻与排空时刻 | 有记录入口。E0–E7 未执行 |
| 12 | 下表逐条标出 I、T、M、D、J、P 对应入口。验收清单保留原判据 | 58 项全部待测 |
| 13 | [R01–R90 逐项清单](STREAMING_MATRIX.md#r01)。R05 改成单主域，R06、R07、R20 取消。剩余 87 个编号，其中 R21 的 40 TB 部分排除 | 86 项按完整需求列出调用位置。R21 只核对运行时保护 |
| 14 | [Prefix](curator_pretrain/streaming/forks.py) 按有效计数推进连续的范围，空贡献为零。原位或域逻辑次序决定有符号 64 位计算 ID。永久键始终随出现项传递 | 有调用。未证明顺序时走确定性外排 |
| 15 | ID01–ID14 对应入口见下表。IP00–IP06 保留原分组 | 正确性与性能均待测。15.4 排除 |
| 16 | [文件验证](curator_pretrain/infra/sealed_files.py)、[复用](curator_pretrain/core/reuse.py)、[登记](curator_pretrain/streaming/registration.py) 区分同次凭据、在途合并、独立强审。直接消费仍需验收完毕 | 有调用。发布前排空登记 |
| 17 | [material](curator_pretrain/streaming/material.py) 走原事务。Index、Bloom、Source DF、Global DF 分别有父引用。支持恢复清单、分源提交、分层累加和逐保护组 Mark | 有调用。缺源不得封全局 DF |
| 18 | AC01–AC10 映射见下表。AP00、AP01、AP02、AP10、AP11、AP12 依原对照设计保留 | 联合验收全部待定 |

## 第二轮静态复核

重新从 `MainPipeline` 追至正式提交与恢复读取。以下缺口已修改代码，尚无运行证据。这里的“已接线”只表示调用路径存在。

| 交接书范围 | 复核发现和修正 | 尚需取证 |
|---|---|---|
| §6 设备启动 | [NativeSession](curator_pretrain/infra/runtime.py) 在首次流式请求到达时并行创建已配置的 Actor。各 Actor 在本地准备 CUDA、cuDF、RMM、Unicode 表和去污模块，重建时沿用同一入口。首个成功回包附预热计时 | 冷启动、原生组让卡、Actor 重建。没有实际回包的 Actor 不能计作已参与计算 |
| §6、§7.3 MinHash | [回传及调度](curator_pretrain/streaming/device.py) 原先从配置直接取派生字段 `num_perms`，默认配置可能报错或漏算返回字节。现在从 NeMo Stage 和原生参数对象分别取宽度，分批和合批都检查返回额度 | 32/64 位签名、极短输入、极小回传窗口、关闭异步拷贝 |
| §7.4、§17 DF | [采样计划](curator_pretrain/streaming/forks.py) 在启动候选 Reader 前记录来源、历史引用、基线与规则。实际绑定后复查。独立样本表区分局部及全局前缀，拒绝重复出现 ID | 截点、乱序、空贡献及来源缩减 |
| §8、§17 恢复 | [冻结 DF](curator_pretrain/streaming/evaluation.py) 核对算法参数、两个直接父引用、来源、布局、区间和完整全局贡献。逻辑历史必须指向原基线，物理历史核对原比较快照与基线 | 换同名版本、旧基线替换、损坏收据与恢复 |
| §7.5、§17 Mark | [调度](curator_pretrain/streaming/graph.py) 把应参与来源显式交给汇总器。[发布](curator_pretrain/streaming/publication.py) 重新比对分区、四类材料、评测状态、C1 区间和联合范围的 Exact 父引用。允许显式选择部分 L0，分母由本次输入确定 | 空分区、遗漏或替换分区、混域文件、联合保护、诊断转正式的拒绝路径 |
| §7.6、§14 代表链 | [合流](curator_pretrain/streaming/join.py) 修正安全环的重选原因。仅当选代表记录 `representative_reselected`，入环路径及其他成员保留自身原因 | 与逐记录基准核对环、长尾、未决和排除 |
| §16–17 提交事件 | [Snapshot](curator_pretrain/core/artifacts.py) 在生成清单与完成标记后、正式发布前记录 `fragment_sealed`。计算、提交、审计与可消费事件分开 | 各状态中断后的幂等恢复、观察记录与实物一致性 |

**保留的依赖**　A 的区间键和局部代表可以先算，全局最终代表仍等待冻结来源闭合。B 的暂定签名可提前，域级 LSH 和连通分量等待本域有效选择。C 的普通 Mark 等待自身的 DF 材料，跨域联合 Mark 还要接收 Exact 确定的范围。分区投票可提前，最终 L2 仍要核对全部父证据及未决项。可选的自定义 GPU Substring Stage 在此路径仍会显式拒绝，当前扩展接口只接 CPU Stage。

## 本轮不能通过静态检查证明的事项

- 逻辑 L1 不写正式正文和标签。驱动按四个方向分别拒绝物理产物。历史输入、临时溢写、恢复、排除、窄表和 L2 实际读写分别计量。所有进程物理字节为零须另取证。
- 运行内依赖检查覆盖引擎管理的等待和实际材料父引用。外部存储、原生 Shuffle 及系统内部锁的未知等待需结合运行时间线核实。不能凭任务已入队推断 GPU 已开始计算。
- 资源上限限定项目发放的额度。库或分配器未公开的碎片率、独立进程峰值、存储端放大与 GPU 内核净时长保留未知。设备时间不能跨并行批简单相加。
- 批量属性投票等价于单主域合同的目标行为。必须用原逐条判定核对顺序、空值、嵌套证据、跨桶链和环。尚无逐 ID 一致性或性能结论。

## 第 0.4 节的 14 个暂停变体

下表是依赖自查和后续取证条件。每个暂停实验均待定，未注入延迟或故障。

| 暂停对象 | 放行前应看到什么 | 可以延后且只影响指定范围的结果 | 用例 |
|---|---|---|---|
| B 的源内判定或逻辑父清单封存 | A 的 Exact 属性和 C 的普通 Decon 属性。只暂停清单时 B 的 Fuzzy 也完成，始终禁用正式 L1 读写 | 仍未确定的源内幸存集合，或 L2 最终父证据绑定 | I01、I02、M05、[ID11](STREAMING_MATRIX.md#id11) |
| A 的 Global Exact 归约 | B 的源内结果与域内 Fuzzy，C 的 DF 与普通 Mark | 全局代表、联合保护范围及依赖这些结果的最终决定 | I06、M07 |
| B 的 Fuzzy 归约 | A 的全局属性、C 的普通属性、已闭合来源的选择向量及逻辑清单 | 需要该域 Fuzzy 的记录判定 | I06、M05 |
| C 的 Eval/Bloom 生产 | A、B 可以产出属性。C 对真实正文完成有后续用途的预处理 | 同一材料键的初筛、DF 和最终 Mark | T02、T03、D06 |
| C 的 DF 归约或 Mark 发布 | A、B 继续。暂停 DF 时 C 的初筛可完成。暂停首域 Mark 发布时同键第二域能取到材料 | 对应的去污终值或该域发布 | I07、D07 |
| 延迟首域 Mark，随后让其失败 | 同键第二域完成实际 Mark。四类材料的有效版本不变，其他域可继续 | 首域的结果与依赖其输出的决定 | I07、[AC05](STREAMING_MATRIX.md#ac05) |
| 只延迟某来源的 Source DF 审计 | 其他来源可以提交，C1 和兼容初筛可运行，独立材料键正常释放 | 缺该来源的 Global DF 及对应最终 Mark | [AC06](STREAMING_MATRIX.md#ac06) |
| 缓存注册暂停或崩溃 | 已正式提交且通过审计的不可变产物可凭直接引用使用，独立工作继续 | 当前缓存索引登记，重启后重新验证 | [AC04](STREAMING_MATRIX.md#ac04) |
| 共享 MD5 | C 的正文 GPU 工作、独立基线求键、DF 和普通 Mark | A 与启用源内 Exact 的 B 所需比较 | I03、D13 |
| 只扣住 A 的首区间计数收据，正文照常到达 | 观察 A 的后续局部归约、B 的源内及域内结果、C 的 DF 与普通 Mark | 需要该数字前缀的 A 原生调用、属性定稿和对应合流 | [ID03](STREAMING_MATRIX.md#id03)、[ID08](STREAMING_MATRIX.md#id08) |
| 扣住某域 Fuzzy 的编号收据 | 相关源内结果可封存，其他域 Fuzzy 及 A、普通 C 可完成 | 该域须统一编号的桶、连通分量及其消费者 | [ID06](STREAMING_MATRIX.md#id06)、[ID08](STREAMING_MATRIX.md#id08) |
| 单一域联合保护补算 | 三路普通属性都完成，无关联的分区继续合流与写出 | 涉及该保护组及其代表链的最终决定 | D08、D09、J03 |
| 慢输入、慢 Writer、延迟缓存登记 | 其他有额度的批次继续，低水位后恢复，接收方不会等待自身生产者先提交 | 相应输入尚未闭合的归约、已达容量上限的队列或同版本提交 | I04、T05、J06、J07 |
| A/B/C 同时各有一份慢工作，夹杂空分片与一次失败 | 正常批可前进，所有空贡献有闭合事件。故障分片可重放，所有计数至多一次 | 仅真实依赖受损分片的结果 | T06、T10、J08 |

## 82 项验收与相应实现

每行的左侧链接指向原始用例。右侧为代码检查入口，未运行用例。P02 的 40 TB 子项本轮排除。

### I 组

| 编号和用例 | 自查入口 | 验收 |
|---|---|---|
| [I01 · 父清单暂停](STREAMING_MATRIX.md#case-i01) | [graph](curator_pretrain/streaming/graph.py) · seal、mark、prepare_df | 待定 |
| [I02 · 暂停源内判定](STREAMING_MATRIX.md#case-i02) | [graph](curator_pretrain/streaming/graph.py) · local、exact、prepare_df | 待定 |
| [I03 · 暂停共享 MD5](STREAMING_MATRIX.md#case-i03) | [forks](curator_pretrain/streaming/forks.py) · key_range | 待定 |
| [I04 · 末来源延迟](STREAMING_MATRIX.md#case-i04) | [graph](curator_pretrain/streaming/graph.py) · dispatch_range | 待定 |
| [I05 · 冻结 DF 命中](STREAMING_MATRIX.md#case-i05) | [evaluation](curator_pretrain/streaming/evaluation.py) · frozen_df、mark | 待定 |
| [I06 · 暂停全局或模糊归约](STREAMING_MATRIX.md#case-i06) | [graph](curator_pretrain/streaming/graph.py) · exact、fuzzy、receive_source | 待定 |
| [I07 · 首域 Mark 暂停和失败](STREAMING_MATRIX.md#case-i07) | [graph](curator_pretrain/streaming/graph.py) · bind_scope、prepare_df、mark | 待定 |
| [I08 · 自然运行](STREAMING_MATRIX.md#case-i08) | [observations](curator_pretrain/streaming/observations.py) · event、__exit__ | 待定 |

### T 组

| 编号和用例 | 自查入口 | 验收 |
|---|---|---|
| [T01 · 真实主入口](STREAMING_MATRIX.md#case-t01) | [graph](curator_pretrain/streaming/graph.py) · execute、Engine.run | 待定 |
| [T02 · 依赖图及禁止边](STREAMING_MATRIX.md#case-t02) | [dependencies](curator_pretrain/streaming/dependencies.py) · compile、material、prerequisites | 待定 |
| [T03 · 同轮登记 C1 与 MD5](STREAMING_MATRIX.md#case-t03) | [source](curator_pretrain/streaming/source.py) · stage、queue_probe | 待定 |
| [T04 · 五队列与额度](STREAMING_MATRIX.md#case-t04) | [graph](curator_pretrain/streaming/graph.py) · Engine.__init__、call、read | 待定 |
| [T05 · 延迟三个提交](STREAMING_MATRIX.md#case-t05) | [registration](curator_pretrain/streaming/registration.py) · register、barrier | 待定 |
| [T06 · 按完成补位](STREAMING_MATRIX.md#case-t06) | [infra/runtime](curator_pretrain/infra/runtime.py) · stream_window | 待定 |
| [T07 · 公平与排空](STREAMING_MATRIX.md#case-t07) | [device](curator_pretrain/streaming/device.py) · _take、_dispatch | 待定 |
| [T08 · Ray 所有权](STREAMING_MATRIX.md#case-t08) | [infra/runtime](curator_pretrain/infra/runtime.py) · start、close | 待定 |
| [T09 · 原生 Shuffle 让卡](STREAMING_MATRIX.md#case-t09) | [infra/runtime](curator_pretrain/infra/runtime.py) · reserve、pipeline | 待定 |
| [T10 · 异常和资源回收](STREAMING_MATRIX.md#case-t10) | [graph](curator_pretrain/streaming/graph.py) · drain | 待定 |

### M 组

| 编号和用例 | 自查入口 | 验收 |
|---|---|---|
| [M01 · 首批提前消费](STREAMING_MATRIX.md#case-m01) | [source](curator_pretrain/streaming/source.py) · stage | 待定 |
| [M02 · 混域单主域](STREAMING_MATRIX.md#case-m02) | [registry/file_inheritance](curator_pretrain/registry/file_inheritance.py) · 文件和映射标签 | 待定 |
| [M03 · 跨来源 MD5 合批](STREAMING_MATRIX.md#case-m03) | [device](curator_pretrain/streaming/device.py) · submit、_request | 待定 |
| [M04 · 两次 Exact](STREAMING_MATRIX.md#case-m04) | [rank](curator_pretrain/streaming/rank.py) · local_source、global_exact | 待定 |
| [M05 · 逻辑清单和映射](STREAMING_MATRIX.md#case-m05) | [rank](curator_pretrain/streaming/rank.py) · local_source、seal_logical | 待定 |
| [M06 · A 的全体候选](STREAMING_MATRIX.md#case-m06) | [rank](curator_pretrain/streaming/rank.py) · ranges_for、global_exact | 待定 |
| [M07 · 域内 Fuzzy](STREAMING_MATRIX.md#case-m07) | [fuzzy](curator_pretrain/streaming/fuzzy.py) · sign_range、sign_source、domain_fuzzy | 待定 |
| [M08 · 来源例外与可选去重](STREAMING_MATRIX.md#case-m08) | [fuzzy](curator_pretrain/streaming/fuzzy.py) · _substring、domain_fuzzy | 待定 |
| [M09 · 历史 Pool 与补键](STREAMING_MATRIX.md#case-m09) | [history](curator_pretrain/streaming/history.py) · bind_history、History.recover | 待定 |
| [M10 · 正文复用](STREAMING_MATRIX.md#case-m10) | [ledger](curator_pretrain/streaming/ledger.py) · BodyCache.projection、get | 待定 |

### D 组

| 编号和用例 | 自查入口 | 验收 |
|---|---|---|
| [D01 · 独立基线](STREAMING_MATRIX.md#case-d01) | [source](curator_pretrain/streaming/source.py) · transform、stage | 待定 |
| [D02 · DF 逻辑顺序](STREAMING_MATRIX.md#case-d02) | [rank](curator_pretrain/streaming/rank.py) · local_source | 待定 |
| [D03 · DF 截点](STREAMING_MATRIX.md#case-d03) | [evaluation](curator_pretrain/streaming/evaluation.py) · source_df | 待定 |
| [D04 · DF 去重和 Mark 计数](STREAMING_MATRIX.md#case-d04) | [evaluation](curator_pretrain/streaming/evaluation.py) · fold_counts、global_df、mark | 待定 |
| [D05 · 阈值两侧](STREAMING_MATRIX.md#case-d05) | [evaluation](curator_pretrain/streaming/evaluation.py) · source_df、global_df | 待定 |
| [D06 · 材料冷热与失效](STREAMING_MATRIX.md#case-d06) | [evaluation](curator_pretrain/streaming/evaluation.py) · index、bloom、frozen_df | 待定 |
| [D07 · C1 早筛等价](STREAMING_MATRIX.md#case-d07) | [source](curator_pretrain/streaming/source.py) · _probe、seal_probes | 待定 |
| [D08 · 联合保护](STREAMING_MATRIX.md#case-d08) | [join](curator_pretrain/streaming/join.py) · protection_groups、vote_scope | 待定 |
| [D09 · 部分 Eval 与域隔离](STREAMING_MATRIX.md#case-d09) | [graph](curator_pretrain/streaming/graph.py) · bind_scope、receive_source、uncovered_scopes | 待定 |
| [D10 · 去污设备时间](STREAMING_MATRIX.md#case-d10) | [device](curator_pretrain/streaming/device.py) · _worker、_compute | 待定 |
| [D11 · 相同正文共享键](STREAMING_MATRIX.md#case-d11) | [forks](curator_pretrain/streaming/forks.py) · key_range | 待定 |
| [D12 · 部分改写与基线独有](STREAMING_MATRIX.md#case-d12) | [forks](curator_pretrain/streaming/forks.py) · key_range | 待定 |
| [D13 · 共享键延迟](STREAMING_MATRIX.md#case-d13) | [graph](curator_pretrain/streaming/graph.py) · dispatch_range、prepare_df | 待定 |
| [D14 · 禁用或不兼容](STREAMING_MATRIX.md#case-d14) | [contract](curator_pretrain/streaming/contract.py) · resolve、df_key_algorithm | 待定 |

### J 组

| 编号和用例 | 自查入口 | 验收 |
|---|---|---|
| [J01 · 属性键及错连](STREAMING_MATRIX.md#case-j01) | [material](curator_pretrain/streaming/material.py) · same、routed_view | 待定 |
| [J02 · 分区关联](STREAMING_MATRIX.md#case-j02) | [join](curator_pretrain/streaming/join.py) · _vote_partitions、vote_scope | 待定 |
| [J03 · 代表链](STREAMING_MATRIX.md#case-j03) | [join](curator_pretrain/streaming/join.py) · _resolve、reconcile | 待定 |
| [J04 · 输入守恒](STREAMING_MATRIX.md#case-j04) | [publication](curator_pretrain/streaming/publication.py) · validate | 待定 |
| [J05 · 逐文件标签和反查](STREAMING_MATRIX.md#case-j05) | [core/file_labels](curator_pretrain/core/file_labels.py) · 逐文件标签生成与验收 | 待定 |
| [J06 · 异步 Writer](STREAMING_MATRIX.md#case-j06) | [publication](curator_pretrain/streaming/publication.py) · stage_closed、Writer | 待定 |
| [J07 · 提交中断恢复](STREAMING_MATRIX.md#case-j07) | [source](curator_pretrain/streaming/source.py) · checkpoint、restore、recover | 待定 |
| [J08 · 局部故障](STREAMING_MATRIX.md#case-j08) | [graph](curator_pretrain/streaming/graph.py) · drain、receive_source | 待定 |

### P 组

| 编号和用例 | 自查入口 | 验收 |
|---|---|---|
| [P01 · 同口径基线](STREAMING_MATRIX.md#case-p01) | [observations](curator_pretrain/streaming/observations.py) · __enter__、effective-plan.json | 待定 |
| [P02 · 规模递进](STREAMING_MATRIX.md#case-p02) | [graph](curator_pretrain/streaming/graph.py) · Engine.__init__、read | 待定 |
| [P03 · 完整资源归因](STREAMING_MATRIX.md#case-p03) | [observations](curator_pretrain/streaming/observations.py) · process_resources、event | 待定 |
| [P04 · 自然时间线](STREAMING_MATRIX.md#case-p04) | [dependencies](curator_pretrain/streaming/dependencies.py) · watch、prerequisites | 待定 |
| [P05 · 调度消融](STREAMING_MATRIX.md#case-p05) | [contract](curator_pretrain/streaming/contract.py) · resolve | 待定 |
| [P06 · 分段墙钟](STREAMING_MATRIX.md#case-p06) | [observations](curator_pretrain/streaming/observations.py) · append、__exit__ | 待定 |
| [P07 · 文档同步](STREAMING_MATRIX.md#case-p07) | [STREAMING_HANDOFF.md](STREAMING_HANDOFF.md) · 入口、参数与计量 | 待定 |
| [P08 · 逐项交付](STREAMING_MATRIX.md#case-p08) | [STREAMING_MATRIX.md](STREAMING_MATRIX.md) · 逐项判据 | 待定 |

### ID 组

| 编号和用例 | 自查入口 | 验收 |
|---|---|---|
| [ID01 · 同文、同号和改写](STREAMING_MATRIX.md#id01) | [source](curator_pretrain/streaming/source.py) · stage、record | 待定 |
| [ID02 · 行组和域隔离](STREAMING_MATRIX.md#id02) | [rank](curator_pretrain/streaming/rank.py) · ranges_for、local_source | 待定 |
| [ID03 · 乱序前缀与幂等](STREAMING_MATRIX.md#id03) | [forks](curator_pretrain/streaming/forks.py) · Prefix.deliver、Prefix.closed | 待定 |
| [ID04 · int64 与越界](STREAMING_MATRIX.md#id04) | [rank](curator_pretrain/streaming/rank.py) · number | 待定 |
| [ID05 · Exact 代表次序](STREAMING_MATRIX.md#id05) | [rank](curator_pretrain/streaming/rank.py) · global_exact、local_source | 待定 |
| [ID06 · Fuzzy、单例和例外](STREAMING_MATRIX.md#id06) | [fuzzy](curator_pretrain/streaming/fuzzy.py) · sign_source、domain_fuzzy | 待定 |
| [ID07 · DF 前缀独立性](STREAMING_MATRIX.md#id07) | [evaluation](curator_pretrain/streaming/evaluation.py) · source_df | 待定 |
| [ID08 · 暂停发号](STREAMING_MATRIX.md#id08) | [graph](curator_pretrain/streaming/graph.py) · dispatch_range、inventory | 待定 |
| [ID09 · 错连及代表链](STREAMING_MATRIX.md#id09) | [join](curator_pretrain/streaming/join.py) · reconcile、_resolve | 待定 |
| [ID10 · 重分片与失效](STREAMING_MATRIX.md#id10) | [history](curator_pretrain/streaming/history.py) · bind_history | 待定 |
| [ID11 · L1 零正文与标签 I/O](STREAMING_MATRIX.md#id11) | [observations](curator_pretrain/streaming/observations.py) · payload、proof | 待定 |
| [ID12 · 文件继承与证书](STREAMING_MATRIX.md#id12) | [registry/file_inheritance](curator_pretrain/registry/file_inheritance.py) · 文件范围证书 | 待定 |
| [ID13 · 缓存、溢写与重放](STREAMING_MATRIX.md#id13) | [ledger](curator_pretrain/streaming/ledger.py) · BodyCache.get | 待定 |
| [ID14 · 逻辑父清单](STREAMING_MATRIX.md#id14) | [rank](curator_pretrain/streaming/rank.py) · seal_logical | 待定 |

### AC 组

| 编号和用例 | 自查入口 | 验收 |
|---|---|---|
| [AC01 · 并发与强审](STREAMING_MATRIX.md#ac01) | [infra/sealed_files](curator_pretrain/infra/sealed_files.py) · SealedFileChecks.checksum | 待定 |
| [AC02 · 同尺寸改写与别名](STREAMING_MATRIX.md#ac02) | [infra/sealed_files](curator_pretrain/infra/sealed_files.py) · _identity、seal_version | 待定 |
| [AC03 · 标签、清单及摘要](STREAMING_MATRIX.md#ac03) | [core/artifacts](curator_pretrain/core/artifacts.py) · Snapshot.commit | 待定 |
| [AC04 · 登记中断](STREAMING_MATRIX.md#ac04) | [registration](curator_pretrain/streaming/registration.py) · register、barrier | 待定 |
| [AC05 · 首域暂停和失败](STREAMING_MATRIX.md#ac05) | [graph](curator_pretrain/streaming/graph.py) · bind_scope、mark | 待定 |
| [AC06 · 来源失败和贡献幂等](STREAMING_MATRIX.md#ac06) | [evaluation](curator_pretrain/streaming/evaluation.py) · fold_counts、global_df | 待定 |
| [AC07 · 有序前缀与分母](STREAMING_MATRIX.md#ac07) | [evaluation](curator_pretrain/streaming/evaluation.py) · source_df | 待定 |
| [AC08 · 逐层失效和引用](STREAMING_MATRIX.md#ac08) | [material](curator_pretrain/streaming/material.py) · material、require_material | 待定 |
| [AC09 · 阳性和联合保护](STREAMING_MATRIX.md#ac09) | [evaluation](curator_pretrain/streaming/evaluation.py) · mark、seal_mark | 待定 |
| [AC10 · a04 历史回放](STREAMING_MATRIX.md#ac10) | [observations](curator_pretrain/streaming/observations.py) · __enter__、__exit__ | 待定 |

## 对照实验分组

以下是后续取证规划，不代表各实验都有独立开关。IP 与 AP 的变量和交付项见[原始矩阵](STREAMING_MATRIX.md)。执行时固定代码、来源、逻辑分片、Eval、硬件、缓存和准入政策。E7 单列，不能用于正式结论。

| 编号 | 改变什么 | 主要评价 |
|---|---|---|
| E0 | 原入口，原有同步提交，原 CPU 配额 | 同环境起点，记录当前成功或中止位置 |
| E1 | 只把提交从通用执行位拆出 | 三个位置同时提交时间、首个 MD5 派发、最后一次提交 |
| E2 | 只改为 GPU 优先、按完成补位 | GPU 有就绪工作仍空闲的时间、CPU 和 Writer 是否饿死 |
| E3 | E1 + E2，并连接全部有界队列 | 端到端变化及峰值内存，检查两项是否互相抵消 |
| E4 | 在 E3 上分别打开物理合批、预取、两者组合 | 实际跨来源算子次数、批大小分布、重叠时间、末批等待 |
| E5 | 在表现较好的路径上加常驻 Worker，再加材料共享和增量归约 | 热启动、原生组让卡、重复构建、跨域补算、尾部时间 |
| E6 | 单独调整 Ray CPU、队列、批大小、Writer 与 CUDA 传输 | 保持算法和输出相同，按吞吐与成本寻找合理区间 |
| E7 | 纯计算或取消可选重审、减少 Eval 范围、改变算法 | 只用于估算上限或解释成本，单独列示省略内容 |
