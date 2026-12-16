# 阶段②：领域清洗、NeMo Dedup 与 Marin 等价 Decontam

> **[第七版双入口](../PIPELINES.md)**　[单域 Test](../curator_pretrain/orchestration/domain_test/README.md) · [全局 Product](../curator_pretrain/orchestration/product/README.md) · [验收](../STREAMING_MATRIX.md)

**三种计量单位**　[共享 CUDA 配置](../configs/stages/02-clean-dedup-decontam-cuda.json) 的 char_ngrams=24 是字符窗口，20 bands × 13 个分量给出 260 维，seed=42，bands_per_iteration=5。窗口和分带影响召回，每轮 band 数影响显存。核验取 casefold 后去重的连续三词集合，少于三词的非空正文整体计一项。交集除以拟删方集合大小，minimum_containment 默认为 0.75，调高会降低删除率。0.95 只作实验。保护字段见各域定义。verification_limits 限定每簇 4096 行、67108864 正文字节、100000 次比较，超限记复核。去污使用 13 个空白词，重叠阈值 0.5，常规至少 2 项，短文精确分支至少 3 词。

下文标为「旧图」的内容仅供历史回放。新任务按第七版模板执行。

**旧图**　> [第六版参数与作用域](../STREAMING_HANDOFF.md)　新版选用 [CUDA 配置](../configs/stages/02-clean-dedup-decontam-cuda.json)。普通 Mark 和 DF 不依赖业务 L1。


> 主模板使用分片参数，主域由下载端证书唯一确定。请先检查模式和发布边界。 [接入与验收](../L0_L2.md)

源内正文规则随 L0 → L1 执行。跨来源比较、增量引用、专项保护、诊断及封存参数见[Pool/Eval](../POOL_EVAL.md)。

唯一建议值来源是 [02-clean-dedup-decontam.json](../configs/stages/02-clean-dedup-decontam.json)，当前版本3。复制到仓库外修改并由 stage_parameters.clean 选择，完整有效配置进入运行身份。来源差异通过具名 profile 和规则作用范围表达，不按文件名写条件。

## 清洗与可选步骤

`rules=null` 表示没有额外启发式过滤；不是所有域都适用英文网页规则。选择 `nemo_heuristic_rules@1` 后，每条规则声明 id、name、parameters、apply_to.languages/data_types。适用域外不计算原生规则。内置词数、数字比例、重复率的定义见 [参数总表](../PARAMETERS.md#可选-rule-based-过滤原生-nemo-规则)。

新领域规则放在 [domain_rules](../curator_pretrain/stages/s01_normalize/domain_rules)，通过 register_rule、具名验证函数和参数定义接回原生 DocumentFilter/Modify。方法变化须独立验收。

`extensions.substring=null` 默认不启用。选定的版本化组件必须逐条标记 keep/reason，保留正文及身份；框架执行实际筛选并保留排除证据。它不能恢复 Exact/Fuzzy 已排除的行。该接口不自带 Substring 算法；没有实现就不能宣称启用。需要片段删除/重建正文时，走新清洗方法路线，重新计算指纹并完成后续去重去污。

## NeMo 原生 Dedup

| 参数 | 定义、单位与默认 | 调整影响 |
| --- | --- | --- |
| implementation | 固定 nemo，选择原生 GPU 路线 | 使用 NeMo 生成候选，逐对核验由拟删除方的域定义 |
| minhash.char_ngrams | 字符 shingle 长度，正整数，24 | 不是空白词或 Qwen token；改变须重算签名并审计误删漏检 |
| minhash.num_bands | LSH band 数，正整数，20 | 与每 band 分量共同影响候选概率和成本 |
| minhash.minhashes_per_band | 每 band 签名分量数，正整数，13 | 签名总长度=20×13=260 |
| minhash.seed | uint32 随机种子，42 | 改变签名身份 |
| minhash.use_64_bit_hash | 布尔，false，使用原生32位签名 | 切换位宽须重建全部签名及 LSH |
| minhash.normalize_text | 布尔，false | true 使用 NeMo 原生匹配视图归一化，不改写保存正文；不是 Marin CleanText |
| minhash.bands_per_iteration | 每轮 shuffle 的 band 数，1到num_bands，5 | 影响显存/轮数，不改变完整 band 覆盖要求 |
| keep_fuzzy_duplicates | 布尔，默认false，来源例外可true | 保留检测证据，仅改变 Fuzzy 实际排除；不豁免 Exact/Decontam |

源内 Exact 留在 L1，跨源 Exact 比较候选+固定参考 Pool；两者默认使用 NeMo GPU MD5。项目正文/追溯内容指纹仍可保留 XXH3，不能把它误作 Exact 必须使用的键。

第七版 Fuzzy 在 Test 单域或 Product 全局内建立连通分量，再按拟删除方的域做直接核验。默认比较去重三词片段，覆盖率下限 0.75。同簇可保留多个代表。A 与 B、B 与 C 相似，不能推出 C 可以由 A 代表。短文本与字段缺失处理见[执行参数](../PARAMETERS.md)。

`execution.native_shuffle_pool_bytes` 指每个原生 shuffle worker 的 RMM 初始池，单位为字节。默认 `0` 沿用上游自动预算，正值以 256 字节对齐。降低初始池可给同卡其他 worker 留出启动空间，同时会降低自动 spill 水位。自动计算的初始池超过 512 MiB 且 CUDA 明确报告初始显存分配失败时，异步 RMM 会记录原申请量，以 512 MiB 重试一次，并按最终池大小设置自动 spill 水位。显式指定的预算失败会直接报告。对照时保持同一预算并记录 I/O、每卡峰值与端到端时间。

## Marin 等价 Decontam

| 参数 | 定义与默认 |
| --- | --- |
| backend | cpu 或 cuda；默认cpu。CUDA 是独立新后端，验收前不冒称生产已验证 |
| mode / feature_hash | word_ngram / blake2b_64_big_endian；BLAKE2b digest_size=8 后大端解释 |
| ngram_length / stride | 13个空白词；stride=0，实际滑动步长1 |
| paragraph_delimiter | 实际双换行字符，不是两个字面的反斜杠 n |
| overlap_threshold | drop后命中出现次数/有效出现次数最低比例，范围0–1，0.5 |
| min_matched_features | 普通分支所需不同命中哈希数，正整数，2；完整单特征等例外仍保留 |
| min_short_exact_tokens | 固定参考常量3，只允许完整短记录有3到12个词；不是已开放的任意调参开关 |
| estimated_feature_count | Bloom 容量估计，50000000，用于位数组尺寸，不是扫描文档上限 |
| false_positive_rate | Bloom 目标假阳性率，1e-9；不是整个去污过程零误判保证 |
| common_features.source_sample_docs | 每来源归一化固定前缀行数上限，5000 |
| source_common_fraction / source_common_min_abs | 0.005 / 5；局部阈值max(5,floor(0.005×实际非空样本文档数))，达到即drop |
| global_sample_docs | 每来源跨源固定前缀行数上限，1000000，不小于局部上限 |
| global_common_min_abs / global_common_min_sources | 至少50篇文档且3个来源 |
| sample_order | normalized_shard_then_row；先冻结逻辑成员，再分配物理任务 |

同一文档的重复特征只给 DF 一票；overlap 保留出现次数。分母从实际样本文档表统计，空白字符串仍计数。DF 读原始归一化视图，不能用清洗后数据替换。完整规则、Bloom协议、短文不对称、fallback 和因果反例见 [GPU去污说明](../GPU_DECONTAMINATION.md)。

## CUDA 工程设置

以下位于 decontamination.gpu；它们不改变匹配语义。预算触界明确失败，不截断文本或默认为无污染。

| 参数 | 定义、默认与影响 |
| --- | --- |
| batch_bytes | 单批 Arrow/UTF-8 文本字节预算，67108864字节；按完整记录拆批，单条超限须显式增加资源 |
| feature_chunk_rows | 每块最多候选特征行数，262144；跨块保留同一文档状态 |
| max_batch_features | 完整批次候选特征预算，16777216；含字母筛选前的候选也占预算 |
| max_evidence_hashes | 标记阶段不同(记录,段落,命中hash)工作集预算，1048576；不做证据采样或截断 |
| worker_cpus | 每个GPU Stage申请的CPU核数，有限正数，1；每worker申请1GPU |
| rmm_pool_bytes | 可选初始RMM池字节数，null沿用资源策略；显存还需容纳Bloom、特征、drop与shuffle |
| shuffle_partitions | DF原生shuffle输出分区数，null沿用原生策略；增加分区不能自动拆开一个热键 |

CUDA首版仅支持上述13-word、stride0、双换行模式，不支持的组合报错。CPU/GPU运行身份分别记录，逻辑资产只有验证政策/输入一致后才能复用。恢复还需匹配实现/依赖；不能把 CPU 对照通过当成 GPU 已通过。

eval_reference.batch_rows 是参考表读批行数，1024。artifact_io 的 Parquet批量、映射批量、分片行数、打开Writer上限、SQLite缓存和证据字节界属于读写/追踪预算，定义见 [总参数表](../PARAMETERS.md#执行资源恢复与效果参数)。L0–L2不做训练tokenization。

## Artifact I/O 工程参数

阶段②文件版本 **3** 保留 `artifact_io`，供分片、交接和映射接口共用；以下是项目工程默认值，不是 Marin 算法参数。运行配置可覆盖该组的部分字段，完整有效值冻结在 run 中；`import-pool` 也接受清单内 `artifact_io` 覆盖。自行保留的旧版阶段②文件需补齐该组后作为新版本使用，不能把旧 run 改成新参数后继续恢复。

| 参数与默认值 | 定义、单位与调整影响 |
| --- | --- |
| `parquet_batch_rows=1024` | L0–L2 发布时的 cohort/标签/lineage 检查、合流和来源拆分，以及所有层级逐文件标签投影/写入每批的最大行数；正整数。降低可减少批内对象，可能增加调用开销，不限制单行字节数。逐文件标签校验固定按1024行读批，仍检查全部行。与 NeMo Reader 的 `execution.parquet_batch_rows` 分别控制不同边界。 |
| `mapping_batch_rows=8192` | 域映射和索引关联读取批的最大行数；正整数。仅改变 join 批粒度，不能跳过全量身份检查。 |
| `partition_shard_rows=65536` | 来源正文和 lineage 的目标分片行数；正整数。在完整读批后关闭，因此实际文件可超过目标至多一个读批。改变物理产物身份；不重定义 Marin normalized 逻辑分区，也不重排 DF 采样输入。 |
| `maximum_open_writers=16` | 同时活跃的来源 writer 槽位数；正整数，每槽有正文和 lineage 两个 Parquet writer，即至多 32 个此类文件句柄。超过容量按 LRU 关闭。调大增加句柄与内存，调小可能增加小文件。 |
| `sqlite_cache_kib=16384` | L0–L2 发布、fragment采纳和来源交接所用每个临时磁盘身份索引的 SQLite 页缓存目标，单位 KiB，正整数；不代表进程 RSS 上限。索引不启用共享WAL，不替代最终产物的校验和及提交协议。 |
| `index_chunk_sequences=65536` | CPU 扫描 MMIDIDX 长度/指针时每块的 sequence 数，正整数；sequence 不等于文档，不能改变最终文档边界。 |
| `max_evidence_bytes=16777216` | 单个外部证据文件封存时的字节上限，正整数，默认 16 MiB；超过应拆分证据或明确覆盖。导入 JSON 解析先受默认 16 MiB 保护，不能靠清单内覆盖放大其自身解析预算。 |

这些参数不改变去重阈值、来源例外或去污政策。物理重分片仍创建新版本，并核查 normalized ancestry、DF 样本及输出集合。当前正式发布仍有逐记录身份索引与工程预算检查，不能据此宣称几十 TB 的端到端验收已经完成。

## 分支与保护范围

**旧图**　`domain_routing.decision_order` 可选 `exact_first`（默认）和 `independent`（三分支诊断）。它决定 Fuzzy、Mark 看见哪些记录，属于处理政策。单卡与双卡的性能对照应固定该值、`fuzzy_scope`、`exact_protection`、历史比较池和 Eval 版本。各属性的输入范围与等待条件见[比较池与分域 Eval](../POOL_EVAL.md)。

### MinHash 的读取实验

`execution.minhash_input_mode` 默认 `native`，沿用 cuDF 读取。`staged` 通过 NeMo 的 Parquet Reader 投影原有逻辑范围，`prefetch` 在同一 GPU worker 内增加一个后台读线程，最多预读一个范围。后两种模式都为每个 GPU worker 申请两核 CPU。`minhash_tasks_per_call` 是一个原生 Actor Pool 调用最多接收的逻辑任务数，默认 1。`minhash_batch_bytes` 是一次联合计算签名的输入字节目标，默认 0 表示逐任务计算；只有同域同政策的任务参与，单个任务仍须满足 `batch_decoded_bytes`。每个逻辑输入独立写出签名，发布时继续校验全域 ID 与向量宽度。提交报告中的 `native_minhash_loading` 记录实际等待、解码字节和合批数，`native_driver_lock` 记录原生调用的锁等待与持有时间。调参需要同时报告 LSH、去污、标签与最终提交墙钟。[两种卡数的验收方式](../SCALING.md)
