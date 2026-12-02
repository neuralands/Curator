# L0–L2：Marin 最终对齐复查

参考固定为 Marin **`e19b29901a8da95c5898d38973448ecf61509fa2`**，复查日期 2026-12-01。该提交是目前项目已经迁入并可核对的基准；不自动追随上游 main。L0–L4 等级、业务追踪 ID、完整排除记录，以及 L0 原始格式/L1 起 Parquet 的存储边界采用项目约定；L0–L2 的正文处理、匹配和判定采用此版本 Marin。参数定义见 [PARAMETERS.md](PARAMETERS.md)，层级边界见 [LAYERS.md](LAYERS.md)。

0.9.0 将来源过滤与正文构造接在非空检查、内容 ID 和源内 exact 之前；Reader 增加 WARC/HTML、压缩与容器输入，仍复用 NeMo 提取/读写组件。完整来源配方与当前缺口见[292 项来源对照](MARIN_SOURCE_INVENTORY.md)，操作见[来源指南](SOURCE_RECIPES.md)。四阶段参数从[实际配置文件](configs/stages)加载，不再仅写在文档中。L1 起的数据表仍统一 Parquet；旧 binary Parquet 包装不能自动视为上游原件。

**结论：当前有界入口的默认处理政策已按固定源码校正；0.9 的真实 Linux/NeMo/Xenna 合成 CPU 集成已有证据，0.11 的自动化主线仍需独立集成验收。默认 GPU 去重、真实来源与完整 L2 端到端对照仍未通过，不能宣称整条生产流程已经验收。** 下表区分源码/契约核对与真实运行证据。

## 0.11 自动化改造的对齐边界（2026-12-02）

本次没有改变 Marin 的正文归一化数值、源内 exact 例外、跨源去重/去污内核和阈值、来源配方绑定、16个fuzzy保留例外或Eval政策。与组织基线 `3f31aa5` 核对：阶段①已有语义参数、阶段②文件、profile与来源注册、dedup/decontam内核保持原值。新增的是已有 `TrackedRun` 上的保守验证缓存、L0–L2依赖节点、不可抢占owner，以及下载回执→原格式L0引用的接入桥，计算继续调用原有NeMo链。

15项Linux有界契约检查通过，包括真实Parquet归一化、跨run复用、损坏候选、不一致重算、共享盘双进程争抢、进程在发布后退出的恢复、取消发布、严格resume、依赖阻塞和L0引用读取。该范围使用CPU参考与真实ArtifactStore，不授予NeMo/GPU或TB规模验收。新主线的实际NeMo CPU尝试被现有可复用环境缺少 `regex` 阻塞，保留错误证据；没有改检测、补假实现或另建完整环境。默认模型配置不等于真实模型推理。

当前指纹为保守完整闭包，仍可能因不相关配置而重算；没有多机fencing/死owner自动接管、跨attempt分片恢复或分布式属性join。RawObjectRef不复制原件，但仍核对实际SHA并保持容量保护；下载pin与本项目Marin方法pin分别保存。详细接口、参数与限制见[AUTOMATION](AUTOMATION.md)。

## 逐项对照

| 环节 | Marin 标准与当前默认值 | 复查结果及实现边界 |
| --- | --- | --- |
| L0 原件 | 来源版本、文件清单及原始字节保留；L0 是项目标签 | 原格式逐字节封存并保留 SHA-256；L1 起数据表统一 Parquet。已接线格式见阶段①，未知格式只封存；所需依赖和工程预算不能通过丢尾部绕过。 |
| 来源预处理 | 注册 factory 实际调用的 transcript/text 分支，不套同文件的 chat 分支 | NeMo 多输入 Modify 执行版本化薄函数。题答、工具轨迹、仓库排序、来源过滤和字段组合逐项配置；280 项接线、12 项明确尚未支持，不把接线数量当真实语料验证数量。 |
| 正文转换 | bytes 用 UTF-8 replacement 解码，其他值用 `str`；缺失/空白过滤 | 与 `normalize.py::_text_from_value/has_text` 对照。不得把非字符串统一当坏数据；结构化来源仍需正确的来源预处理。 |
| 空白与内容 ID | Unicode 空白段最多保留原来的 128 字符，变化后重算 XXH3-128 | 与 `_make_whitespace_compactor/generate_id` 对照；`id/trace_content_hash` 绑定实际保存正文。NeMo `Modify/Score` 执行。 |
| 全部无正文 | 非空来源全部因正文缺失/空白被过滤时失败 | 已修正原先允许提交空 L1 的差异。L0 和失败 attempt 的 rejected/errors 继续保留；真正零行输入不套用这一失败条件。 |
| Normalize 源内 exact | 默认 `exact`；`none` 是显式来源例外 | 复用 NeMo Exact Workflow 的预计算 XXH3 接口。默认不启用额外词数、数字或重复率过滤。 |
| Normalize 分片与顺序 | `target_partition_bytes=268435456`；`num_shards=max(1, floor(原始文件总字节数/target_partition_bytes))`；片内按 ID 排序 | 当前支持 Marin 公式得到的单分片路径：NeMo Reader 合读、Arrow 排序薄 Stage、原生 Writer；有完整 cohort/顺序提交检查。公式要求多分片时明确停止，分布式 hash repartition 尚待集成，不擅自改成一片。 |
| 跨源 exact | 来源名、normalized shard/row 优先 | 支持的单分片按内容 ID、trace ID 排序，原生 Exact Workflow 消费这一顺序；不再把原始文件行序误用于全局 exact。源内 exact 仍按原始出现顺序。完全重复的源内排序平局由项目 trace ID 确定；真实分布式上游同值平局与来源辅助字段仍需对照，不能声称多分片代表完全等价。 |
| MinHash/LSH | 字符 5-gram、286 分量、26 band、seed 42；CleanText 前截前 500000 字符，`null` 关闭该签名前缀上限 | 复用 NeMo 生命周期/分组与 pinned dupekit 内核，不能直接用 NeMo 默认哈希冒充 Marin。运行时检查 MinHash/LSH golden vectors，并比较 native 与 Python XXH3 64/128-bit 适配。 |
| Fuzzy 最终核验 | word 3-gram containment ≥0.75；小簇界256、稀有探针32、posting512、候选32 | 候选搜索与保留逻辑对照上游函数体；仅 XXH3 API 和异常字符串写法有薄适配。字符、词和 Qwen token 单位不互换。 |
| 文档/簇工作界 | 每文档核验前缀8388608字符；每批268435456字符；大簇拆分界100000文档 | 参数与上游一致。超出已迁入执行范围时停止，不静默换阈值、抽样或发布“全量已去重”。生产大簇拆分/分批尚未完整迁入。 |
| 来源例外 | Marin 的16个具名来源允许保留 fuzzy 标记；exact/decontam 继续执行 | 保存在版本化 profile 绑定中，不在算法里写文件名分支。`bare/drop_fields/dedup_mode` 仍是具名来源配置；不能把这些开关当成已实现全部来源家族的提取/拼页/对话转换。 |
| 去污判定 | word n=13、stride=0、双换行分段、overlap≥0.5、普通分支至少2个不同特征；短整条 exact 最少3词 | 特征、短记录/单特征例外与最终致因匹配集合对照 pinned 函数体；不新增大小写归一化或语义匹配。 |
| Bloom | capacity=50000000，单特征目标 FPR=1e-9 | 与 reference recipe 对照；不是文档级误删保证。缓存、命中索引、原件及决定都保留。 |
| 公共特征 DF | 源内前5000行、比例0.005、min DF5；跨源每源前1000000行、min DF50、至少3源 | 从实际输入 DAG 解析冻结的、清洗前 normalized 视图，保持其 shard/row 前缀，不能用 Cleaner/去重后的并集代替；各源每文档只计一次。检测产物直接消费并登记这些引用，L2 提交再次核验。缺少视图或同一来源出现冲突版本则停止。 |
| Eval 验收 | required 必须完整；best-effort 允许实际加载失败并明确记录 | 已移除“379项都必须下载成功”的额外门槛。仍完整登记379项目录；结合项目明确的完整要求，当前为268必需、111纯 best-effort。必需项不可用 Micro210 代替；TruthfulQA 的纯 Marin 必需部分保留其固定10题范围。 |
| Eval 的两类验收 | LMH 必需任务加载成功、正确 leaf 数且非空；AA 等强制套件逐记录产生特征并自匹配 | 按 `_validate_best_effort_eval_manifest/required_task_failures` 与 `_validate_required_eval_manifest` 分开。2.2 文件用 `reference_id` 绑定模式；不能把 LMH 必需加载升级成逐条 self-match，也不能借 LMH 标记放松其他套件。 |

## 0.7.1 的 Reader 与吞吐复核

raw Parquet 改用 NeMo Reader 的 Arrow 批接口，按固定 Zephyr `iter_parquet_row_groups` 保留物理列；不再经过会丢弃 Pandas 索引列的 `pd.concat(ignore_index=True)`。普通列与旧 Reader 对照，索引列场景以 pinned Marin 为准。旧 L1 不覆盖，从冻结 L0 建新版本。项目 Arrow 交接去掉易失效的 Pandas dtype/index 解释元数据，保留物理列和其他 metadata，避免列表标签及空批次回转失败。读批、线程数和有界 footer 队列是工程参数，不能改变逻辑分区、DF 取样或匹配参数；详见 [SCALING.md](SCALING.md)。

0.7.1 的增量验证包括 14 项 CPU 对照，以及真实 Linux 下 Reader、AttributeJoin、Filter、Modify、Writer 的混合保留、全保留、全排除、空输入交接；Pandas 列表元数据问题已复现并修正。另已通过真实 NeMo/Xenna 的 2 CPU、0 GPU 三阶段管线，验证三个文件分片（含空分片）的追踪 ID、完整三 channel、内容校验和数量守恒。这些证据仍不能替代 GPU 去重、多节点扩展或真实 L2 全流程验收。

## 0.9.0 的实际验证范围

2026-12-01 在专属2 CPU、8 GiB、0 GPU 的 Linux 任务中，复用已有 NeMo 环境并执行当前 fork，结果如下。临时脚本、输入和输出均位于源码仓库外；这不是下载或验收真实训练数据。

| 检查 | 结果与边界 |
| --- | --- |
| 固定 Marin 来源分支对照 | 24/24；直接使用未替换的上游转换函数作 oracle，核对正文、判定、辅助字段、292项注册绑定、142项 Penfever 配置及实际 NeMo 多输入 Modify。 |
| 格式与真实 NeMo 主线 | 8/8；四种压缩流、JSON、ZIP/TAR、实际 WARC/HTML 组件、受保护 eval Parquet、来源 cohort 契约，以及真实 Xenna 多文件/空分片、Code 局部 exact 例外、QA 同题多解和损坏输入不发布 L1。 |
| 参数、DF 与独立调度 | 5/5；参数文件实际改变 Reader 结果、Marin 公共特征 DF、真实 Ray slot 失败隔离、资源排队超时和报告写入失败停止。调度测试未训练模型、未使用 GPU。 |
| 配置与文档静态检查 | 5/5；公共默认值及16个例外未漂移、JSON/Python语法、来源状态/配方定位、文档链接。Ruff lint与76个文件的格式检查通过。 |

运行结束核对了54个实际源码/配置文件的 SHA-256，与本地代码一致。主线 CPU 样例明确使用来源政策允许关闭源内 exact 的 Code 配方；QA 另用显式契约样例配置。它们不能替代默认 GPU exact、真实 Math/Code/Agentic 全量来源、完整 eval 或正式 L2 证据，也不构成 TB 规模吞吐结论。测试过程中发现的 Ray socket 路径长度陷阱见 [SCALING.md](SCALING.md#依赖兼容性)。

## 哪些仍然不能标“完成”

0.7.2 的准备数据审计发现旧入口将 target 的 `required` 直接用于逐记录 self-match，误把两种 Marin gate 合并。现按参考来源区分，LMH 的 leaf 数与行数从实际 Parquet 汇总；强制套件仍检查固定记录数和逐条 self-match。Eval Manifest 升至 2.2，旧冻结 manifest 不覆盖。此修正不改变 n-gram、DF、Bloom 或去重参数。

新增 16 项 CPU 契约回归通过，包括完整合成 manifest 的首次/冻结复查、leaf/记录数、来源身份、best-effort 和旧 schema 拒绝；合成样例不是正式评测材料。另对 294 个已准备参考文件的 1,677,251 条真实记录做了诊断：22,170 条非自匹配记录均来自 LMH，已取得的强制套件没有这类失败。该诊断不代表完整 union 已封存，仍缺的来源和项目范围继续等待。

基线提交 `cfe4313` 的源码方法、真实 Parquet 与提交契约本地回归为 **98/98 通过**；它们不包含真实 Ray/Xenna/GPU 运行。临时测试脚本、数据和环境缓存放在源码仓库外，按项目约定清理，不作为正式评测材料提交。

- 本轮实际 NeMo CPU 主线已运行，依赖通过原站/国内镜像按固定版本与 SHA 获取；此前 RAPIDS 26.8 环境准备未完成，尚无 GPU 主线通过记录。没有降级依赖或用参考 CPU 引擎替代正式 GPU 验收。
- 正式 Eval Manifest 仍未封存。最初的 HumanEval/GSM8K 准备记录与后续下载批次分开保存；最新状态以已验证的批次清单为准，不能把原始资产、部分物化或传输完成当作完整必需范围通过。详见 [EVAL_BENCH.md](EVAL_BENCH.md)。
- 多分片 normalize、生产大簇物化/拆分/分批、对照表中尚未支持的12项来源、共享文件系统并发/故障验证仍有工程工作。`max_records/max_input_bytes` 是当前协调器容量，超限报错；它们不构成新的质量筛选标准。
- L3评分/20域/tokenizer执行器、CLIMB训练评测与训练准入是独立待完成部分，不以本次 L0–L2 参数复查替代。

## 结束前必须复查的使用规则

1. `marin_default@2` 和有效 profile 保留上述基线；用 `components/preflight` 确认实际选择，不只看配置文件名。
2. NeMo 启发式过滤、额外 Cleaner 或新的适用范围默认关闭。启用后属于新方法实验，走同一 L0/L1 的 A/B 路线；不自动升级为 Marin 基线或训练可用数据。
3. 固定原 Pool、实际 eval、分片清单、样本 ID、DF/drop set、处理参数与代码/依赖。重分片或换政策要新版本，不复用旧实验结果。
4. 只完成 normalize/clean/dedup 保持 L1；实际完成固定范围的 dedup＋decontam 后才是无评分/无聚类的 L2。层级标签采用项目定义，不从 Marin 术语推断升级。
5. 先通过来源/算法/契约检查，再取得真实 Linux/Ray/GPU 集成和误删漏检证据。缺少任何证据继续明确标 pending，不补写通过标记。

核对源码：[Normalize](https://github.com/marin-community/marin/blob/e19b29901a8da95c5898d38973448ecf61509fa2/lib/marin/src/marin/datakit/normalize.py)、[Reference Pipeline](https://github.com/marin-community/marin/blob/e19b29901a8da95c5898d38973448ecf61509fa2/experiments/datakit/reference_pipeline.py)、[Global Exact](https://github.com/marin-community/marin/blob/e19b29901a8da95c5898d38973448ecf61509fa2/experiments/datakit/global_exact_dedup.py)、[核验内核](https://github.com/marin-community/marin/blob/e19b29901a8da95c5898d38973448ecf61509fa2/lib/marin/src/marin/processing/classification/deduplication/cluster_dedup.py)、[Decontam](https://github.com/marin-community/marin/blob/e19b29901a8da95c5898d38973448ecf61509fa2/lib/marin/src/marin/datakit/decon.py)、[DF Defaults](https://github.com/marin-community/marin/blob/e19b29901a8da95c5898d38973448ecf61509fa2/experiments/datakit/decontam/config.py)。

## NeMo 与 Marin 的实现并集

全局 exact 与 fuzzy 对相同正文采用同一个来源/normalized 平局顺序。尤其 Code 关闭源内 exact 时，若两路各留一个不同代表，最后将删除标记取 OR 会把整组删空；此处是必要的代表存活修正，不是新增质量规则。

| 工作 | 保留的 NeMo 执行能力 | 必要的 Marin / 项目差异 |
| --- | --- | --- |
| 读取与提取 | BaseFileReader、ParquetReaderStage.iter_file_batches、CommonCrawlWarcIterator、所选原生 HTML extractor | 解码/容器定位、来源输入范围、严格 JSON 错误证据；原件不改写。原生 HTML 算法是显式选择，不能冒充某来源的 Marin 正文提取。 |
| 来源正文 | Modify 多输入字段、Pipeline | 仅补题答/角色/工具/仓库/来源判定纯函数；按完整来源配方选择。NeMo Math/arXiv 提取器已存在，但不能自动加入 LLM cleanup 或额外质量过滤作为 Marin L0–L2 默认。 |
| Normalize / 筛选 | Modify、Score、Filter、ParquetWriter | 稳定业务 ID、内容 XXH3、完整 rejected/errors/decisions/lineage、单分片排序与来源政策追踪；不重建过滤框架。 |
| Exact / Fuzzy | Exact Workflow、MinHashStage、LSHStage/Actor、BucketsToEdges、ConnectedComponents 与属性 join | 原生预计算哈希/顺序接口复用；dupekit CleanText/MinHash/LSH 内核和 Marin containment 判定不可由不同默认算法替换。 |
| Decontam / eval | Reader、ProcessingStage、Score/Modify、Writer、Pipeline | Marin 特征/DF/drop/Bloom 判定，独立保护的 Parquet 参考表、来源覆盖和证据验收；raw eval 保留原始字节，参考表永不进入训练池。 |
| 执行 / 提交 | NeMo 既有后端和 Ray 资源调度 | 项目不可变提交、文件校验与来源 DAG；不新增分布式执行引擎。大规模 join/重分片接线仍待完成。 |

上游自带的质量/cluster 字段仅保存在原始 payload 或来源辅助字段，不提升为本项目 L3。L2 不新增数学正确性、代码编译或 agent 回放门槛；Qwen 训练 tokenization 从联合 L3 开始。
