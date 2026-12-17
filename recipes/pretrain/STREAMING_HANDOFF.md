# L0 → L2 第七版开发交接

> **[第七版双入口](PIPELINES.md)**　[单域 Test](curator_pretrain/orchestration/domain_test/README.md) · [全局 Product](curator_pretrain/orchestration/product/README.md) · [验收](V7_CHECKLIST.md)

**执行入口已迁移**　从 [Test](curator_pretrain/orchestration/domain_test/README.md) 或 [Product](curator_pretrain/orchestration/product/README.md) 开始。旧图见[第六版流程](assets/main-pipeline-v1.svg)。下文整个第六版仅用于旧任务恢复与对照。

## 历史附录 · 第六版旧图与实现

[逐项实现与验收索引](STREAMING_MATRIX.md) · [主入口模板](configs/main-streaming.json) · [运行级参数](configs/execution/streaming.json) · [实现目录](curator_pretrain/streaming/)

**当前为流式入口代码候选，运行验收全部待定。** [按章节和用例自查](STREAMING_REVIEW.md) · [87 项原始要求和判据](STREAMING_MATRIX.md)。保留旧入口，逻辑 L1 与物理 L1 的收据不可互换。范围止于 L2，40 TB 专项不在本轮。诊断产物不能加入正式 Pool。

![三路依赖和最终发布](assets/main-pipeline-v1.svg)

## 交付范围

第六版对应 `domain-l1-cleaning` 工作树。R05 改为单主域，R06、R07、R20 撤销。第十三节以外的依赖、ID、校验与去污要求也在[自查表](STREAMING_REVIEW.md)中逐项列出。表中的“接线”只表示能从入口追到调用和输出。没有本轮实测收据。

| 需要辨别的边界 | 读代码时看哪里 |
|---|---|
| 能先算哪些结果 | `Engine.dispatch_range` 并列分发键、基线、暂定签名和 C 的候选引用。源内选择完成后筛掉无效签名。A 等全体可能贡献者，B 等域内幸存集合，C 等自己的 DF 与保护证据 |
| 哪些结果可以提前使用 | `evaluation` 分开提交 Index、Bloom、Source DF、Global DF。版本可见且验收通过后，其他消费者可拿引用。普通 Mark 无须等待首域 Mark、共享 MD5 或本轮逻辑父清单 |
| 哪些结果可以先写 | `receive_source` 每收到一份 Mark 分区就订阅相应 Exact、Fuzzy 和源内选择。`vote_scope` 按来源、域和保护范围关联。`stage_closed` 取得逻辑父引用后只暂写已确定保留行。联合保护、代表链、排除与标签全部闭合前，外部看不到正式 L2 |
| 哪些内容必须等实测 | 真正的 GPU 重叠、各进程读写量、失败恢复、单卡轮转、设备空转与成本。无可用计数器时保留缺失值。禁止用旧实验代替本次验收 |

## 一、值班接手顺序

1. 确认使用本仓库同一提交的 NeMo 和 `recipes/pretrain`。运行环境需要 GPU、Ray、cuDF、CuPy、NeMo 的去重依赖和 DuckDB。运行时锁见 [环境](environment/pyproject.toml) 和 [uv.lock](environment/uv.lock)。新增加的包为 `curator-pretrain[streaming]` 所需的 DuckDB（`>=1.4,<2`，运行锁选 1.5.6）和 `threadpoolctl>=3`，分别用于主机窄表外排和驱动线程池限流。旧镜像需要补齐依赖。没有做镜像构建或兼容验收。
2. 复制 [main-streaming.json](configs/main-streaming.json) 至个人工作目录，填写 `tracking_root`、每个来源的 `source_id`、`revision`、`input_root`、`files`、`l0_labels`、来源配方和域绑定。相对路径以这份配置为准。使用已有只读上游快照。跟踪目录及临时目录须属于当前作业，分布式读取时各节点需能访问相同绝对路径。
3. 通过 [Pool 与 Eval](POOL_EVAL.md) 配置初建或固定比较集合，并在 `evaluation.domain_manifests` 登记实际使用域的封存件。`diagnostic` 允许满足诊断合同的部分材料，仍要求真实参考表与校验和。空配置或仅有目录不能运行。保留待审的跨域保护策略，不自行批准联合保护。
4. 操作员后续执行的完整入口是 `curator-pretrain run --config run.json --until decontam`。本轮没有执行命令。`execution.scheduler=streaming` 选择新图，`domain_routing.decision_order=independent`，`fuzzy_scope=domain`。缺失的运行参数由同一份运行级文件补齐。阶段①绑定分片模板，阶段②绑定 [CUDA 模板](configs/stages/02-clean-dedup-decontam-cuda.json)。禁止把旧的 `--from-l1` 或中途停在物理 Normalize 的命令接在本图上。
5. 在运行事件里查看 `execution_settings`、`native_driver`、`stream_lane`、`gpu_dispatch`、`stream_device`、`native_reservation`、`material_ready`、`stream_failed`。查快照的 `manifest.json`、`files.jsonl`、`_SUCCESS` 和父引用。只有同一冻结请求和已提交的完整结果可以复用。
6. 回退时另起运行，使用原 [main.json](configs/main.json) 和原阶段文件，去掉 `streaming`、`execution.dedup_id_mode`，保留原始来源及证书。切回 `exact_first` 或修改比较范围会改变政策。记录差异后再比较结果。

### 如何读运行时间线

- `df_sample_plan` 在启动候选 Reader 前冻结本轮来源、历史快照、基线政策及特征规则。`df_population_bound` 记录实际输入引用与布局。两者不代表正文已经处理。
- `stream_actor_warmup` 在每个常驻 Actor 首次成功回包时报告初始化耗时，包含导入、CUDA、模块和 MinHash 准备。仅预热缓存容量内的签名配置，额外配置按需创建。多种 GPU 分配策略并存时，按实际请求初始化对应分配器。预热与有效算子分别计量。
- MinHash 宽度为 `num_bands × minhashes_per_band`。单行回传预算按签名分量数乘以每分量 4 或 8 字节，再加 ID 和列表偏移 16 字节，整批另加末尾偏移 8 字节。异步回传还受每个 Worker 的窗口限制。超限时先拆分，单行仍放不下则拒绝。
- `wait_df_prefix` 记录已有 Bloom 后等待独立来源基线的墙钟时间。`source_df_computed`、`global_df_computed` 只表示本次有计算。复用已封存材料可以跳过计算。`df_bundle_ready` 给出本次保护范围实际绑定的 Index、Bloom、各 Source DF 与 Global DF 摘要。
- Source DF 的 `sample.parquet` 按 `ordinal` 还原从零开始的逻辑顺序，`nonempty` 表示已验证的非空样本，`in_source_prefix` 和 `in_global_prefix` 分别表示参与局部及全局统计。物理行序按回读位置组织，不参与取样。

- `baseline_batch_ready` 和 `clean_batch_ready` 对应同一输入区间的两个视图，恢复批带 `restored=true`。`source_end` 只关闭输入流。若 `complete=false`，不能把已发出的区间视为完整来源。
- `logical-dag.json` 分开记录来源分区和汇总节点。普通 `mark` 的路径不经过 Global Exact。已批准联合保护时，`extend_protection` 用 Exact 发现的实际域组合追加 `joint_mark` 依赖。每张分区判定只订阅自己的 Mark 分区，发布另等汇总引用。
- `compute_slot_returned` 表示计算槽已交回队列，提交仍可在途。`commit_backpressure` 表示该队列的提交额度已用完。恢复时仍需核对父引用、处理指纹和分区收据，不能用计算结束事件充当提交凭据。
- `source_survivors_ready` 表示源内选择已确定，签名可以据此筛选。`logical_manifest_sealed` 才表示逻辑 L1 父清单已提交。混域批次通过 `routes.parquet` 中的行组分发，单域批次直接沿用来源路由。
- Source DF 用逻辑序号 `ordinal` 确定前缀，物理预取或 GPU 完成顺序不改变取样。分区计算等待设备时释放归约连接。`mark_partition_ready` 允许订阅判定，`scope_closed` 仅说明对应范围已完成合流，不能据此认定整批 L2 已发布。
- `spill_bypassed_bytes` 记录放弃溢写的字节量。回读与重放要另计，不能将这些字节并入正式 L1 读写。更换代码后指纹会改变，旧收据不能直接复用。

## 二、数据贡献与证书

**下载端持有 L0 的写权。** 主线读取原格式、原字节，保留相对路径。不得为了走通实验重新打标、改名借用例外或将评测数据标成训练数据。

| 交付方式 | 必填信息与选择条件 | 主线处理 |
|---|---|---|
| 逐记录证书 | 沿用上游完整清单、记录索引和 SHA-256 | 以文件身份和规范定位联查，按批预取，保留记录 ID 和证书指纹 |
| 整文件继承 | `allow_file_inheritance=true` 且上游提供 `file-inheritance-v1`，`scope=file` | 一行 L0 文件标签，`classification_scope=file`。正文继承文件标签并保留 `trace_l0_file_receipt`，不伪造上游记录号 |
| 混域文件 | `scope=mapped`，`selector` 指定原始字符串列，`value_map` 为批准过的闭集 | 映射值必须明确给出单主域。只允许更新域、域状态、语言、类型、子标签及相应证据。未知值停止 |
| 非正文文件 | `scope=no_body`、主域为空列表、状态 `not_applicable` | 证明文件存在，记录零正文贡献。不能把空值当作普通域 |

来源给出 `annotation_root`、`label_revision`、`policy_sha256`、`declaration_profile_sha256` 和 `certificates` 中逐证书的 `path/sha256`。可用 `extraction_code_sha256` 固定提取器。文件证书需有 `status=ready_for_l1`、有效期 `expires_at`（Unix 秒）、`labels_path`、`labels_sha256`，与 `raw_identity` 中来源、版本、相对名、快照、原件 SHA-256 和字节数完全对应。文件标签还需绑定相同的标签版本和政策。

`primary_domain` 必须是单元素列表。`general / math / code / reasoning / agentic / long_context` 各自路由，同一文件内可以不同。文件继承中，`reasoning` 和 `long_context` 可以使用对应选择值的 `reviewed`（整文件用空字符串键），也可使用[经登记的负责人声明](DOMAIN_DECLARATIONS.md)。一旦提供新声明，必须完成全部校验，冲突或缺项不能回退。`data_types` 和 `sublabels` 可多选。`required_sublabels` 按域限定必需子标签。双主域、重复文件、证书过期、不明选择值均返回上游。`quality_score`、`quality_bucket`、`domain_id`、`cluster_id`、`embedding`、`reasoning_quality_score` 等未来字段在标签内用 `waited` 表示未产生，不写入 L2 正文作为模型结果。

## 三、实际依赖和验收边界

| 模块 | 最早可以开始的工作 | 不能越过的边界 |
|---|---|---|
| [入口](curator_pretrain/orchestration/pipeline.py) 与 [图](curator_pretrain/streaming/graph.py) | 校验配置、上游快照与运行资源，独立调度来源和保护组 | 不覆盖用户启动的外部 Ray 会话。不以目录存在判为完成 |
| [来源批次](curator_pretrain/streaming/source.py) | NeMo 原始读取、来源构造、Normalize 和域清洗；同次产生独立的清洗前 DF 正文视图 | 先构造正文再验空。每个输入位置须有候选或排除。清洗后的正文版本须与 MD5 对应 |
| [A 全局 Exact](curator_pretrain/streaming/rank.py) | 从清洗后、源内筛选前的键建立全局候选 | 全局代表需覆盖比较集合，按数值 ID 优先级核对每组唯一幸存者及保护域并集 |
| [B 源内 Exact](curator_pretrain/streaming/rank.py) | 每个来源独立得出选择向量和逻辑序 | `dedup_mode=none` 只影响源内。逻辑清单保留有效数、排序键、选择、原位及父引用，不出版全文或独立 L1 标签 |
| [B 域内 Fuzzy](curator_pretrain/streaming/fuzzy.py) | 仅纳入该域的源内幸存者，复用 NeMo MinHash、LSH、边及连通分量 | 不读 A 删除掩码。核对 ID、签名长度、CC 覆盖与孤点。豁免只保留指定来源的 Fuzzy 重复 |
| [C1 与 GPU 队列](curator_pretrain/streaming/device.py) | 首个清洗批即提交特征候选。Bloom 未就绪时仅排除无可用特征者 | 早期阴性只限相同保护域和政策。不能将命中 Bloom 当成污染事实 |
| [C 去污](curator_pretrain/streaming/evaluation.py) | Eval Index → Bloom；各来源独立 DF 基线与 Bloom 就绪即可分别计算 Source DF | Global DF 必须包含所有预期来源及零贡献。普通 Mark 无需 A 的结果或业务 L1。联合 Mark 需 A 给出保护组，重新按联合语料计算 |
| [合流](curator_pretrain/streaming/join.py) | 关联 Exact、Fuzzy、普通和联合 Mark，按出现 ID 与正文版本双向核对 | 失去代表、未批准的保护域、缺属性或不安全环保留 pending。只对满足判定条件的环重选代表 |
| [最终发布](curator_pretrain/streaming/publication.py) | 通过后按原批取回正文，异步写 L2、排除、决策与血缘 | `release` 需要完整封存、无未决和父证据一致。`diagnostic` 仅输出诊断材料。所有结果 `eligible_for_training=false` |

### 两类 ID 与两种排序

`trace_record_id` 由输入快照与来源定位决定。业务 ID 允许重复。正文重写更新内容指纹 `id/trace_content_hash` 和对应的 MD5，保留一对一出现 ID。拆分或合并必须有显式子序与全部父边；当前一对一入口不接收隐式改行数。来源证书中的记录 ID 只用于上游联查。

去重内部使用有符号 64 位临时 ID。源内与全局顺序按优先级、来源、文件序、行组、行位置和出现 ID。逻辑分片按来源字节数和 `target_partition_bytes` 固定，按内容版本路由，分片内以内容版本和出现 ID 排序。Fuzzy 在域内按来源优先级、来源、逻辑分片、幸存位置及出现 ID 编号。每个区间使用实际行数的前缀和加段内偏移，验证非空键、双向覆盖与连续范围。对每段再检查编号是否越界、相邻比较键是否严格递增。独立以原始键或逻辑键取每组首项，同 GPU 与数值代表比较。批到达顺序、文件名排序和 GPU 编号均不参与代表决策。

### DF 与保护集合

阶段②默认字符 24-gram、20 个 band、每 band 13 个签名分量、seed 42，保持 NeMo 原生。去污按 13 个空白词、双换行段落、覆盖阈值 0.5 和至少两项匹配，短文与回退规则继续交给原有 CUDA 去污组件。来源公共特征按独立基线的前 5,000 文档，阈值为 `max(5, floor(实际本地样本数 × 0.005))`。每源向全局贡献前 1,000,000 文档，同一特征在一篇内只计一次。全局至少 50 篇且来自至少 3 个来源。调整逻辑分片、来源转换或基线版本会改变前缀，需重新核对。详细参数见 [阶段②](parameters/02-clean-dedup-decontam.md)。

### 恢复、追踪与证据

- [Ledger](curator_pretrain/streaming/ledger.py) 以运行、配置和代码身份建立 `runs/<run_id>/streaming/<plan>/`。每个区间绑定输入引用、区间、正文块摘要及排除摘要。先写尝试目录，再写完成收据，持有协调权时原子改名。坏片隔离，同键不同内容报冲突。
- `ranges`、`probes`、`source_selection`、`logical_source`、`baseline_source`、`index`、`bloom`、`source_df`、`global_df`、`global_exact`、`domain_fuzzy`、`mark`、`decisions` 是独立可追踪材料。`df-assets/` 记录表，`reports/` 记录证明，均由现有 ArtifactStore 提交。`ranges/rejected.parquet` 的排除证据可包含原 payload。
- 原件与逐文件标签联合追溯。从 L2 记录的 `trace_logical_parent` 找来源选择和顺序，从 `lineage` 的输入产物 ID、清单 SHA、原位找上游 L0。用 `decisions` 的代表、保护域和原因解释去留。多个清洗方法只能共用同一冻结 L0，不能覆盖旧结果。
- 正式 L1 正文及标签各自的读写目标均为 0 字节。代码禁止在逻辑清单中写入这些列。`physical_l1` 读取协调器的产物统计。任何正式 L1 载荷读写或发布尝试均阻止提交。物理进程级计量仍待独立验收。另报 `spill_bytes`、`spill_read_bytes`、`replay_bytes`、`replay_ranges`、`hashed_bytes`、`reused_sha_bytes` 和区间写量。临时文件、拒绝行、旧参考数据、窄键和最终 L2 成本不得合并为零。
- 单次写入注册可以使用生产者的已验凭据。路径、文件状态或成员变化必须重新核验。独立 `audit` 要重新读字节。禁止手工写入完成标记、拼接旧材料、删除可恢复的来源原件或将部分诊断提升为正式结果。


## 四、运行参数定义

键位于 [运行级配置](configs/execution/streaming.json)。主配置的 `streaming` 对象只填需要覆盖的键。未列出的键拒绝加载。整数以正数为默认约束，允许 0 的选项在表内单列。1 MiB = 1,048,576 字节。数值是初始保护设置，没有通过规模调优。

| 键 | 初始值 | 定义与调整后果 |
|---|---|---|
| `contract` | logical-l1-v1 | 逻辑清单格式版本。变化需要迁移父引用，禁止混接 |
| `df_key_algorithm` | nemo_md5 | 独立基线的匹配键。只借已就绪且出现 ID 和内容版本一致的键。sha256 属于独立对照策略，不能借 MD5。源内 none 时不为基线去重 |
| `material_dispatch` | direct | direct 在提交和校验后交引用。registered 等复用登记。两种模式都要求完整验收 |
| `registration` | background | 后台登记同事务的有效收据。inline 同步等待。冲突在正式发布前传播 |
| `df_reduction / fan_in` | incremental / 8 | incremental 按完成顺序分层归并，扇入是单次最多归并的来源或部分结果数，至少 2。batch 在全体到齐后一次归并。阈值只应用于完整覆盖 |
| `stall_timeout_s` | 1800 | 等待告警的冷启动秒数。积累至少 20 个同类异步样本后用 P99，最低 1 秒。告警不等于判定死锁 |
| `dedup_id_mode` | partitioned | 分段前缀编号。legacy 以同一输入全局窗口编号，shadow 对比两者的完整 ID 映射。与切换调度器是两个不同维度 |
| `audit_mode` | inline | 附加的片段强读。deferred 在合流后、发布前补做，off 仅关闭这次附加读取。强制验收和独立审计保留 |
| `ray_cpus` | 5 | 运行级 CPU 预算。驱动侧同步工作位取配置、Ray 总额、GPU Actor 所需 CPU、本地 CPU 亲和性与 cgroup v2 配额共同允许的数量。不会修改外部集群配置 |
| `host_budget_bytes` | 4 GiB | 主机声明窗口的总预算。覆盖读取、转换、C1、设备入队、预取、正文缓存、Writer 和同时活动的外排连接。启动前检查总和。进程峰值还包括 Python 对象、扩展和 Ray 各自的开销 |
| `prefetch_depth` | 2 | 每来源允许重叠准备的批数，受全局 `ready_batches` 和字节额度共同限制 |
| `join_partition_rows / join_max_partitions` | 250,000 / 1,024 | 合流每桶的目标记录数及桶数上限。小输入单桶直连。大输入取向上取整后的桶数，再受上限约束。倾斜时单桶可能超目标 |
| `partition_timeout_s` | 1800 | 等待单个 Ray CPU 合流分区返回的秒数。超时取消该临时任务，不签发分区收据 |
| `reader_workers / transform_workers` | 1 / 2 | 每运行读取与转换的主机线程上限。上游持续积压时先看单批大小 |
| `commit_workers` | 1 | 逻辑父清单的提交并发，另用作缓存登记池宽度及各生产队列单独保留的提交槽数。慢事务用完本队列预留后产生背压。域内 Fuzzy 直接使用选择向量 |
| `writer_workers / reducer_workers` | 1 / 2 | 协调输出和归约的线程上限。快照实际写入由单一所有者串行落盘，外排并发增加磁盘预算 |
| `gpu_workers / gpu_timeout_s` | 1 / 1800 | Ray 常驻设备槽数与单个请求等待上限（秒）。原生组请求让卡。Actor 异常最多重新派发一次 |
| `ready_batches / ready_bytes` | 2 / 128 MiB | 原始预取与转换中的批数上限及估计字节预算。GPU 请求另按字节和对象存储比例限制。孤立大记录需依赖来源的单条限制 |
| `writer_bytes / writer_target_bytes` | 128 / 256 MiB | 估计待写量和单来源单通道聚合目标。目标取两者较小值，实际 Parquet 压缩后大小另计 |
| `max_rows / max_requests` | 8192 / 8 | 单个合批的行数与请求数目标。单次读取还受阶段①批行数限制，兼容的 DF 请求按临时序号合批，再恢复原来的来源内序号 |
| `coalesce_ms / aging_ms` | 3 / 250 | 首请求等待合批的毫秒数（可为 0）和排队提升优先级的时间。不会打断已经启动的内核 |
| `first_decon_max_bypass_batches` | 1 | 有 C1 就绪时允许先发的其他批数，0 或 1 |
| `md5_bytes / minhash_bytes` | 32 / 16 MiB | 普通与签名算子合并时的 Arrow 输入目标。GPU 特征展开另受 `batch_bytes` 与特征上限控制 |
| `span_window_bytes` | 2 MiB | 大于该字节数的去污批次用 CUDA 分窗识别边界。0 关闭该优化。按文档全局偏移查相邻字节，保留跨窗单词、UTF-8 和段落。窗口越小，边界临时向量越小，内核调用增多 |
| `copy_buffers` | 2 | 每个常驻 GPU Actor 的页锁定输入缓冲槽数。0 使用普通拷贝。增大时同时增大主机预算。独立拷贝流等待分配事件，消费流等待拷贝事件，槽位重新使用前确认完成 |
| `edge_chunk_rows` | 262144 | 单次生成 LSH 相邻边的最大目标条数。块间保留边界连接。GPU 建边工作量随块缩小而下降，但原始桶仍需解码 |
| `memory_bytes / spill_bytes` | 512 MiB / 4 GiB | 可重建正文缓存的主存和磁盘配额，后者可为 0。超过配额逐出后回读 L0 |
| `free_reserve_bytes / open_files` | 1 GiB / 16 | 溢写必须留下的空间、片段及缓存 I/O 信号量上限。外排和原生算子的文件另计 |
| `reducer_memory_bytes / reducer_spill_bytes` | 512 MiB / 8 GiB | 每个 DuckDB 连接的内存预算与外排上限。每连接一个线程，预算不足会失败 |
| `gpu_low / gpu_high` | 0.6 / 0.8 | 显存占用比例，0 < low < high < 1。达到高水位释放可重建缓存，超过低水位按剩余空间判断缩批 |
| `object_store_fraction` | 0.5 | Ray 集群对象存储用于估计输入窗口的比例，取值在 0 和 1 之间。不代替节点实际余量 |

### 长文本与多批次语义

去污使用 [CUDA 窗口](curator_pretrain/stages/s02_curation/gpu_decontamination/compute.cu) 和 [DeviceFeatures](curator_pretrain/stages/s02_curation/gpu_decontamination/features.py)。每个窗口只输出其负责的字节位置，首尾判断仍看全局文档标志，跨窗词的字母状态按完整词归约。全局位置汇总后再做段落计划，按特征块计算 Bloom、DF 和 Mark。窗口边不新增文档、换段或 DF 计数。C1 和 Mark 的强制回传发生在主机需要实际值的边界。超长文档仍需容纳完整输入与位置索引。输入字节、特征数及证据硬上限不变，超限须明确失败。

回归时优先覆盖多字节字符中间、单词中间、连续换行中间、文档首尾、空记录和全数字片段。比较 `span_window_bytes=0` 与窗口路径的词位置、段落位置、特征、清洗决定及证据。仅有同样的总保留数不足以证明等价。

### 恢复与复用的区别

区间恢复绑定原运行 ID、配置和代码。另起运行时，完整材料沿用 ArtifactStore 的生产者、输入清单和策略指纹。只有经过登记的纯调度键可从材料匹配配置中排除，包括合批等待、老化、GPU 与投票超时、C1 插队额度、设备高低水位、预取深度、拷贝槽数和打开文件额度。运行记录保留原值。其他会改变分片、DF、正文、排序、标签、参考范围和保护域的字段均保留。收据或上游身份变化时可能保守重算。

### 物理调度与容量估算

- `execution.native_shuffle_pool_bytes` 在[阶段①配置](configs/stages/01-normalize-partitioned.json)取 536870912 字节，指每个原生 Shuffle Worker 的 RMM 初始池。它不限制峰值。应与同卡常驻分配及临时展开量合计评估。原生组在资源租约内独占设备，之前先释放流式 Actor。
- 输入按照原件定位、行组和稳定区间定义身份。`Source.packages` 只把格式相同、总字节数和任务数都放得下的请求合在一起。上限为 `min(task_window,max_requests)` 个区间和 `min(batch_decoded_bytes,ready_bytes)` 字节。读包、逻辑分片、DF 顺序与输出文件的切分各自独立。一次读取可能保留下一包的首批，应给解码器留余量。
- 设备入口按 Arrow 底层实际引用缓冲和逻辑大小中的较大值扣费。超大切片先复制到独立缓冲并按整记录拆分。候选超过特征预算会缩批。不可再拆的单条必须回到来源限制检查，禁止截断或静默跳过。
- `stream_resources.host_limits` 的窗口包含正文缓存、解码、队列、页锁定缓冲、SQL 和 Writer。还需预留解释器、NeMo、Ray 对象存储和压缩库占用。运行中观测节点内存，不能把主机预算等同于进程 RSS 的硬上限。
- 尺度评估需要原始字节 B、记录数 N、构造后 UTF-8 总字节 T、最大单条 U、特征峰值 F、最大桶长 H 和物理工作包数 W。对约 40 TB 原件，先按各来源的实际文件清单求 B 和 W，再根据各自长度分布估计 T、U、F、H。不要按压缩比直接推算 GPU 批量。窄表空间按 N 乘各列实际压缩后字节、范围收据按 W 乘每份实际字节、输出按入选及排除两侧实际字节分别估算。
- 临时资源还要加上 `spill_bytes + reducer_workers × reducer_spill_bytes`、原生 Shuffle、分区归并和未提交尝试。`free_reserve_bytes` 是本驱动在分片与溢写前预留的下限，不能约束其他作业。设备 Actor 使用按节点、Actor ID 和进程号区分的工作路径。`_OWNER` 只在本次尝试的共享临时目录内有效，Actor 先核对所有权。缓存丢失或校验失败按区间重放，清理前再次核对所有权，严禁手动删除别的作业目录。

## 五、如何读一次运行的证据

| 问题 | 证据及判断 |
|---|---|
| 为什么首个域仍在等 | `bind_scope` 在历史 Pool 扫描前发起 Index 和 Bloom。候选首批清洗结束就能发 `clean_batch_ready` 和 C1。队列满时只排重放引用。冻结 DF 可用后普通 Mark 逐批消费已有 C1。单批无需等到全域结束，封存属性时仍核对完整覆盖。联合 Mark 额外依赖全局 Exact 的保护集合 |
| 一个文件混合多个域会不会读六遍 | `route_proof` 为单域保存原窄文件引用。混域分别在清洗、选择和 C1 三种窄视图上按域分发，`routed_view` 只取当前域需要的列，校验行数与域值。正文缓存被逐出后有重放成本，按 `replay_bytes` 单独观察 |
| 从哪里恢复 | `task_inventory` 保存原始任务的 EOF 和有序区间，每段绑定输入、起点、长度、内容摘要和完成收据。显式恢复只接受原运行、原配置、原代码和原依赖。每个收据核对后才可跳过解码。缺坏的索引隔离后按该任务重读，C1 单独恢复。重放仍以冻结原件和摘要为准 |
| 同批多个 DF 的第 0 篇会不会算成一篇 | 主机暂时把提交位置改为本批连续偏移，设备只返回特征与偏移。`DeviceQueue._deliver` 根据不重叠区间拆回，按原列取回各自 ordinal。越界或缺位置拒收。Mark 只合并同保护范围、Eval、全局 DF、Bloom 和兼容来源删除表的请求 |
| 怎样分清排队与设备时间 | `stream_dependency` 记录等待父结果的时间。`stream_lane.wait_s` 包含入场和线程池等待，`active_s` 是工作墙钟，`thread_cpu_s` 只统计当前主机线程。`stream_device.round_trip_s` 含远程调度，`non_worker_s` 是扣除 Actor 工作墙钟的差值。`cuda_stream_elapsed_ms` 在完成事件尚未就绪时为空，有值时是 CUDA 事件间隔，可能包含流空闲，不能当作内核净耗时。多路重叠时不能把这些时长简单相加 |
| 显存紧张如何退让 | `gpu_dispatch` 记录请求长度、行数、字节和积压。达到高水位缩小后续字节目标，最小为原值 1/16。按设备和算子计算输入速率移动均值，当前值权重为 0.25。输入字节在上一批 0.5 至 2 倍时，若速率低于此前均值的 75% 则暂停增批。低水位且连续四次存在积压、没有明显降速时把目标上调 25%，最高到配置值。`gpu_batch_resized` 记录变化。按节点和设备保存状态，派发时先取各卡中最保守的比例。持续四次高压且已降到下限时，等当前请求返回后重建对应 Actor。单次超限或 OOM 时按字节折半，单条仍超限则报错。Ray 合批算子失败后按原请求隔离重试 |
| Build L2 为什么仍需等齐 | 按来源接收 Mark 分区，复核该分区摘要在最终 Mark 的直接父引用中。小批直接合流。大批可与驻卡工作重叠，按稳定出现 ID 的 MD5 低 64 位取模，桶内用完整 ID 与正文版本判断。桶收据绑定上游清单指纹，不能跨口径套用。若 CPU 和归约连接有余量，按空闲槽在 Ray 上处理不同桶，只传路径，协调端验证结果后提交。否则复用当前连接顺序处理。跨桶代表链、缺代表及环需要全局闭合。正式数据、排除、决定和血缘必须与输入一一对应，候选与参考不得混发 |
| 结果在哪里 | 从 `run_boundary` 取得产物引用。`diagnostic_only=true` 只说明提交了诊断材料，`target_satisfied` 可代表诊断目标完成。只有 `formal_l2_satisfied=true` 才表示正式 L2 提交完成，训练准入仍关闭。产物里的 `logical_sources`、`mark_artifacts`、`eval_seals` 可反查来源和评测材料 |

**移交故障时保留**运行 ID、有效配置、代码身份、来源及原件定位、任务区间、各父清单摘要、最后一个已提交事件及报错。`stream_lane_failed` 区分 I/O、资源、契约与阶段异常。`stream_failed` 带片段键和尝试号。`stream_actor_failure` 给出槽与重试，`stream_gpu_failure` 给出请求边界。`gpu_isolate` 用来定位从联合调用被拆开的请求。若原件或证书改变，回到下载端处理并创建新版本，不得修改现有收据。

### 运行观测文件

每个尝试写入个人跟踪根的 `runs/<run_id>/streaming/<plan>/observations/<attempt>/`。字段 `at_s` 为相对观测开始的单调时钟秒数，`unix_ns` 为驱动墙钟纳秒，`fields` 是该事件的 JSON 属性。调度高频事件按 512 行或约 1 MiB 成批写入，同名事务、异常和收据按原规则独立持久化。退出时关闭 Parquet 后才将 `.partial` 改名。观察文件不能授权恢复或发布。

| 文件 | 可用于回答的问题 | 局限 |
|---|---|---|
| `verification.parquet` | 校验器接收了哪个路径及版本，是否强审、重读、命中缓存或合并在途请求，耗时多少 | 覆盖已挂接的校验器，有事件时生成。未经过校验器的原生读取单独统计 |
| `material-events.parquet` | 比较 `stream_material` 的 requested、building、computed、fragment_sealed、version_committed、audit_passed、registered 与 `material_ready`。复用时可无生产事件。`gpu_dispatch` 记录派发，`stream_device.physical_calls` 包括拆分后的算子尝试 | 算子调用不等于 CUDA kernel 数。`copy_slot_wait_s` 和 `upload_enqueue_s` 分别是输入槽等待和主机发起传输耗时。C1 位图在消费前等拷贝事件，其他算子的部分回传由 cuDF 完成。`result_copy_wall_s` 只计已接入的回传调用 |
| `io-by-role.parquet` | 对照读包、读写、校验、缓存、溢写、重放、算子及局部等待。四项 L1 载荷字节从协调器边界采集，覆盖范围见 coverage 与 end_to_end_verified | Linux 可用时含 `/proc/self/io` 驱动进程差值。存储端物理读写、原生执行器内部打开数和完整放大率需外部计量 |
| `logical-dag.json`、`dependency-edges.parquet` | 声明输入、可选复用、条件及发布边。运行中追加真实材料键和等待边 | 对照来源关闭、域关闭和联合保护，按父引用追到原件 |
| `waits.parquet`、`resources.parquet` | 等待者、资源、持有者、线程、设备、文件额度、进程采样 | 只比较同一时钟域。第三方库内未观测区间保留未知 |
| `id-ranges.parquet`、`id-perf.parquet`、`id-diff.parquet` | 区间计数、连续前缀、算法模式、重标开销及影子差异 | 只在有相应事件时生成。没有差异文件不等于通过 |
| `failure-inputs.parquet` | 设备失败涉及的来源、块、请求成员和编号 | 用块和出现 ID、样本序号或域内位置反查。集合内不一定每条都失败 |
| `performance.md` | 报告本次观测开始至快照可见、队列排空的墙钟以及驱动 CPU 核秒 | 包含预检，缺少集群计费、逐 ID 对照及 profiler，不能充当端到端验收 |

## 六、交接与回退边界

**优先复核的风险**见[逐项矩阵](STREAMING_MATRIX.md)。实际执行前记录开发分支、提交、配置、原件及标签指纹、比较范围、Eval 版本、GPU 绑定和旧入口对照的决策政策。诊断与正式结果、CPU 核秒与墙钟、调度等待与 CUDA 内核时间必须分列。

- 参数修改位置分为来源配方、域扩展、阶段语义和运行级资源四类。新增清洗规则从 [域扩展](DOMAIN_RECIPES.md) 接入，保留原始位置、原 payload 与失败原因。修改特征或保护规则会改变去污结果，不能算作纯调度收益。
- 大分区可用 Ray CPU 归约区间排名与跨桶代表跳转。无并行余量或小分区使用本地限额外排。键的比较规则不随路径切换。末端按全集核验覆盖、未决和父链。LSH 使用扁平桶流，跨页保留前一末成员。单次原生 Shuffle 仍须符合设备预算。
- 设备回传以私有流和完成事件管理 C1、DF 与签名。生产者在 Arrow 消费前排空，不能在设备仍访问时复用槽。主机额度包含序列化、对象存储、输入输出页锁定窗口和 Arrow 投影。外部资源的计量边界见[自查表](STREAMING_REVIEW.md)。
- 历史比较输入必须能证明独立 DF 前缀。新版历史 L2 从 Mark 的 Source DF 引用定位原基线、范围及相应 L0，重放时重新核对块摘要。旧参考输入要求已有冻结 DF 视图。缺基线时停止。任意历史正文均不能替代清洗前的 DF 样本。过滤、错误和证书冲突须分开处理。
- 原生 GPU 组和组件版本可能影响实际可用的资源、空输入行为及性能。大文件区间重放可能从所属行组或压缩流起点重新解码。单条特征超过内核预算仍需受控失败，不能擅自截断。
- 工作区源码、配置、说明和矩阵构成交接内容。本轮没有运行 CLI、提交实验、构建镜像或发布语料。不可沿用历史 H100 测试来代签本次验收。
