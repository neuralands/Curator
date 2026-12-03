# 阶段②：清洗 → 跨源去重 → Eval去污

建议值由 [02-clean-dedup-decontam.json](../configs/stages/02-clean-dedup-decontam.json) 加载。完整定义、单位及误删漏检提醒见[Dedup参数](../PARAMETERS.md#l1--去重后-l1跨来源-dedup)、[Decontam参数](../PARAMETERS.md#去重后-l1--l2decontam)与[源码比较](../MARIN_ALIGNMENT.md)。

| 参数组 | 定义、建议值与修改边界 |
| --- | --- |
| `rules` | 默认null，即不附加启发式过滤。选用`nemo_heuristic_rules@1`时，filters中每项阈值、适用语种/类型、输出分数均需登记，使用[原生规则定义](../PARAMETERS.md#可选-rule-based-过滤原生-nemo-规则)。这些不是Marin默认质量规则。 |
| `dedup.minhash` | 字符5-gram、286签名分量、26个band（每band11分量）、seed42；原文先截前500000字符再CleanText。text_cap_chars=null表示不截签名视图；不改写保存正文。 |
| `dedup.verification` | rule_version=`containment_ngram3_v2`；casefold后word 3-gram；成员集合被代表包含比例至少0.75。exact_scan_maximum=256是小簇文档数界；probe_ngrams=32是稀有特征探针数；maximum_posting_length=512是优先posting长度界，maximum_candidates=32是排除已删代表之前的候选数界。不能改成Jaccard或把Qwen token当word。 |
| `dedup.limits` | maximum_document_chars=8388608是每篇核验正文前缀字符上限；maximum_cluster_chars=268435456是核验批字符预算；max_cluster_size=100000是物化簇文档界。完整生产拆分/分批仍未接通，触界停止，不能当singleton放行。 |
| `dedup.keep_fuzzy_duplicates` | 默认false；Marin登记的来源例外为true，仅允许保留fuzzy标记，exact和eval去污继续执行。按profile选择，禁止按文件名写算法分支。 |
| `decontamination.mode / feature_hash` | 固定word_ngram / blake2b_64_big_endian；特征使用whitespace words，匹配不使用Qwen token。 |
| `ngram_length / stride / paragraph_delimiter` | 默认13词、stride=0（每个位置均取）、双换行分段；单换行仍可处于同一段。 |
| `overlap_threshold / min_matched_features` | 默认0.5/2，即段落有效特征命中比例下限及不同命中特征最少数；整条单特征与短exact fallback按迁入内核处理。 |
| `min_short_exact_tokens` | 最少3个whitespace words才生成短整条exact特征；纯数字/符号特征跳过，不增加语义召回。 |
| `estimated_feature_count / false_positive_rate` | Bloom容量估计50000000个特征、单特征目标FPR=1e-9；不是文档误删率保证。 |
| `common_features` | 每来源固定normalized顺序前5000行作局部DF；阈值max(5,floor(0.005×实际非空样本数))。全局每源前1000000行、DF至少50且至少3来源。sample_order固定normalized_shard_then_row；单文档内同特征只计一次，公共特征在匹配两端同时排除。 |
| `eval_reference.batch_rows` | 将封存参考文件转换为受保护Parquet表时，每批最多行数，默认1024；只控制写批，不改变受保护正文或eval范围。 |

同一参考Pool的MinHash、核验与去污参数必须一致；来源差异通过profile的明确例外表达。修改算法阈值属于新方法实验，不能混用旧结果。详细数值定义由PARAMETERS维护，此页负责阶段入口与建议值位置。

Eval分三份：原始文件保留原字节；参考表固定benchmark、record_id、split、revision、提取版本与protected_text，独立于训练采样池；命中、排除和决定保存Parquet证据。Verifier/提取方式按每个benchmark固定，未完成物化/覆盖验收时等待，清单存在不等于可以开始去污。两项检查完成并验收后才发布无评分、无聚类的L2。

## Artifact I/O 工程参数

阶段②文件版本 **2** 新增 `artifact_io`，供分片、交接和映射接口共用；以下是项目工程默认值，不是 Marin 算法参数。运行配置可覆盖该组的部分字段，完整有效值冻结在 run 中；`import-pool` 也接受清单内 `artifact_io` 覆盖。自行保留的旧版阶段②文件需补齐该组后作为新版本使用，不能把旧 run 改成新参数后继续恢复。

| 参数与默认值 | 定义、单位与调整影响 |
| --- | --- |
| `parquet_batch_rows=1024` | L0–L2 发布时的 cohort/标签/lineage 检查、合流和来源拆分，以及所有层级逐文件标签投影/写入每批的最大行数；正整数。降低可减少批内对象，可能增加调用开销，不限制单行字节数。逐文件标签校验固定按1024行读批，仍检查全部行。与 NeMo Reader 的 `execution.parquet_batch_rows` 分别控制不同边界。 |
| `mapping_batch_rows=8192` | 域映射和索引关联读取批的最大行数；正整数。仅改变 join 批粒度，不能跳过全量身份检查。 |
| `partition_shard_rows=65536` | 来源正文和 lineage 的目标分片行数；正整数。在完整读批后关闭，因此实际文件可超过目标至多一个读批。改变物理产物身份；不重定义 Marin normalized 逻辑分区，也不重排 DF 采样输入。 |
| `maximum_open_writers=16` | 同时活跃的来源 writer 槽位数；正整数，每槽有正文和 lineage 两个 Parquet writer，即至多 32 个此类文件句柄。超过容量按 LRU 关闭。调大增加句柄与内存，调小可能增加小文件。 |
| `sqlite_cache_kib=16384` | L0–L2 发布、fragment采纳和来源交接所用每个临时磁盘身份索引的 SQLite 页缓存目标，单位 KiB，正整数；不代表进程 RSS 上限。索引不启用共享WAL，不替代最终产物的校验和及提交协议。 |
| `index_chunk_sequences=65536` | CPU 扫描 MMIDIDX 长度/指针时每块的 sequence 数，正整数；sequence 不等于文档，不能改变最终文档边界。 |
| `max_evidence_bytes=16777216` | 单个外部证据文件封存时的字节上限，正整数，默认 16 MiB；超过应拆分证据或明确覆盖。导入 JSON 解析先受默认 16 MiB 保护，不能靠清单内覆盖放大其自身解析预算。 |

这些参数不改变去重阈值、来源例外或去污政策。物理重分片仍创建新版本，并核查 normalized ancestry、DF 样本及输出集合。当前正式发布仍有有界 cohort/内存检查，不能据此宣称几十 TB 的端到端验收已经完成。
