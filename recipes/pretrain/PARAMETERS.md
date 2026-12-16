# 参数选择与修改依据

## 第七版执行参数

从 [Test](configs/pipelines/domain_test.json) 或 [Product](configs/pipelines/product.json) 开始。两个模板均加载 [分片 Normalize](configs/stages/01-normalize-partitioned.json) 与 [GPU 去重配置](configs/stages/02-clean-dedup-decontam-cuda.json)。Test 不启动该文件中的去污算子。兼容模板保留历史值。

| 参数 | 定义、默认值与调整影响 |
| --- | --- |
| `pipeline_mode`、`streaming.contract` | 模板显式选 `test` 或 `product`，契约统一为 `logical-l1-v2`。切换模式需新建独立运行。 |
| `test_domain` | Test 必填单域名，示例 math。在正文参与任何去重前限定范围。Product 禁用。 |
| `candidate_backend` | 两个入口都继承 [shared-v2](configs/pipelines/shared-v2.json) 的 `duckdb`。另一个可选值 `cudf` 仅限 Test 或 Product 诊断。数据量增大时，批量归约与关联可能加速。只有在 [GPU 窗口](SCALING.md) 内才派发相应候选算子。正式审批绑定 `duckdb` |
| `verification.minimum_containment` | 各域参数文件中配置。默认 0.75，范围 (0,1]，分母为拟删方去重后的三词片段数，不足三词使用整段一个特征。无有效特征转复核。提高阈值将减少删除提案。 |
| `verification.protect_fields` 与 `compare_if_present` | 两个不重叠的上游字段名列表。前者默认空，缺值转复核。后者按域配置，双方均无此字段时跳过，仅一方有值时复核。值不一致则拒绝该配对，允许继续比较其他直接代表。 |
| `verification_limits` | 默认每簇最多 4,096 行、67,108,864 字节 UTF-8 正文及 100,000 次比较。均为正整数。超出预算的未判成员进入复核，不能直接删。 |
| `df_view` | 仅 Product。D0 默认从独立基线抽样。D1 从清洗结果抽样并独立计算键。D2 与 D1 取样相同，允许借用已就绪且版本相同的键。三者均对清洗结果执行 Mark。 |
| `diagnostic_pauses` | 默认空对象，仅诊断。键为 prepare、md5、seal、exact、fuzzy，Product 另支持 df、mark、join。prepare、md5、df 可加来源后缀，mark 和 join 可加范围后缀。每个暂停大于 0 且至多 300 秒，最多 32 项。例 `{"mark:math": 15}`。只在观测到 begin 与 end 后计为已触发。 |
| `release_approval` | Product 正式运行必填的审核文件路径，政策摘要与四项证据的要求见[生产入口](curator_pretrain/orchestration/product/README.md)。诊断标签不得用于正式发布。 |

## 每个阶段从哪个文件开始

| 用途 | v2 实际加载位置及影响 |
| --- | --- |
| 来源与输入 | [01-normalize-partitioned.json](configs/stages/01-normalize-partitioned.json) 控制读入、文本、预算和验证。见[阶段①字段表](parameters/01-normalize.md) |
| 精确、模糊去重和评测保护 | [02-clean-dedup-decontam-cuda.json](configs/stages/02-clean-dedup-decontam-cuda.json) 控制公共签名和去污特征。见[阶段②字段表](parameters/02-clean-dedup-decontam.md) |
| 六域覆盖 | 在 [domain_recipes](curator_pretrain/domain_recipes/) 的对应参数文件写 `overrides` 和 `definitions`。核对 `domain-plan` 的继承与作用域、两份计划的 `verifiers` 以及 `plan.operators` |
| 资源 | [流式预算](configs/execution/streaming.json) 由入口覆盖契约。新运行使用 `logical-l1-v2`。按 [SCALING](SCALING.md) 调整 |
| L3 及后续 | [评分聚类](configs/stages/03-quality-domains.json) 与 [分词配比](configs/stages/04-tokenize-mix.json) 在本轮 L0–L2 之外 |

## 对齐复查结论与明确差异

Marin 参考提交为 `e19b29901a8da95c5898d38973448ecf61509fa2`。来源协议、去污特征和异常案例参考该版本。当前候选使用 NeMo 参数，最终核验按成员域。具体见[差异表](MARIN_ALIGNMENT.md)。

## 配置选择与来源差异

大规模处理的粒度、资源定义和测量规则见 [SCALING.md](SCALING.md)。`execution.parquet_batch_rows` 是 normalize 请求的最大批行数，正整数，默认1024；实际还受 `max(1, floor(reader.max_decoded_bytes / reader.max_record_bytes))` 限制，再受 frame 的字节预算约束，默认最多8行。partitioned 的提交验证也采用相同的记录/字节推导；提高单文件总量不会放大验证批。partitioned 的普通 Parquet/JSONL 保留单记录预算，其他路径继续执行累计解码预算；行数仍不是 RSS 上限。`execution.arrow_use_threads` 控制主线文件 Reader 的 Arrow 解码线程，布尔值，默认false，避免外层文件 worker 与内层解码线程相乘。`execution.ray_state_api_limit` 是 Ray dashboard 与 data source 接受的 State API 最大请求行数，整数且至少40000，默认40000；固定 Xenna 0.2.0 会请求40000行。主线创建自有服务前设置对应 Ray 环境变量并检查 API；现有集群由 owner 在启动前配置，客户端设置不会修复已运行的低上限服务。`scale-plan --footer-workers` 是只读规划的并发 footer 读取数，1–32，默认4。`scale-plan --file-details` 是每来源按路径保留的文件明细数，0–1000，默认32；只截断展示，全量汇总继续覆盖所有文件。footer 待处理队列最多为并发数的两倍。这些是工程参数，不替换 Marin 语义参数。

| 参数 | 定义、取值与使用规则 |
| --- | --- |
| `processing_profiles` | profile 文件路径；运行配置中为 `null` 时使用本 recipe 随代码发布的文件。复制工作配置到仓库外后，不需要复制默认 profile。要实验新策略时复制并填写新文件的绝对路径。 |
| `schema_version` | 运行配置与 profile 文件各自的结构版本，分别为字符串 `1.0` 和 `1.1`；不同于数据层级语义版本 `2.0`。 |
| `reference_commit` | profile 对齐的 Marin 完整提交号；当前固定上述版本。修改参考提交需要迁移实现和重新验证。 |
| `default_profile` | 没有显式选择或来源绑定时使用的具名 profile，当前 `marin_default`。 |
| `defaults` | 加载器合成的有效语义树，来自阶段①②参数，再叠加profile覆盖；新schema 1.1文件不保存这个重复字段。旧schema 1.0的defaults仍作为显式覆盖读取并冻结，迁移时核对有效policy哈希。 |
| `profiles.<name>.version` | 该具名策略的版本字符串。正文处理、保留政策或语义参数改变时发布新版本。 |
| `profiles.<name>.description` | 策略目的、适用数据及例外说明，不作为执行条件。 |
| `profiles.<name>.overrides` | 相对 `defaults` 的递归覆盖；未知字段报错，不能以拼错参数得到默认执行。 |
| `source_bindings` | `source_id → profile 名` 的声明式绑定。只用语义来源身份匹配，不匹配文件名、路径或 level。 |
| `sources[].processing_profile` | 当前来源显式选择的 profile；优先于 `source_bindings`，为 `null` 时按绑定、默认策略依次解析。最终选择及有效政策保存在记录和 manifest 中。 |
| `sources[].source_id` | 项目稳定来源身份；不是来源文档原始 ID。原始文档 ID 由 `id_field` 指定。不得通过改名规避政策。 |
| `sources[].text_field / id_field` | 来源构造后供 normalize 使用的正文/原 ID 列，默认 `text/id`；具名来源配方固定其组合，冲突覆盖拒绝。未知来源的现成正文可填写映射；题答、消息、仓库先查[来源配方参数](SOURCE_RECIPES.md#参数分别由谁维护)。`ingest` 不要求这些列。 |
| `sources[].revision / files` | 来源可核实版本和上游原始文件列表。文件按原格式、原字节和 SHA-256 封存为 L0；不存在的版本不编造，填 `null` 并说明。 |
| `sources[].language / data_types / upstream_level` | 语种、实际内容类型列表和外部自报层级。它们不授予本地 L0–L4；完整定义及例子见 README 的标签表。 |

## 可选 rule-based 过滤：原生 NeMo 规则

默认 `extensions.rules=null`，不自动启用额外的通用启发式规则，来源和域处理仍执行。选择 `nemo_heuristic_rules@1` 后，在 Cleaner 与全部 `after_clean` 改写之后，复用 NeMo 的原生 `score_document/keep_document`，通过 `Score/Modify` 留下逐条统计和判定，最后由主线 `Filter` 统一保存保留/排除结果。它是显式的新清洗政策，不属于 Marin 默认参数，需完成清洗方法验证。

| 配置字段 | 定义、默认与使用规则 |
| --- | --- |
| `extensions.rules` | 单个组件选择或 `null`；默认不启用额外规则。选择对象 `name=nemo_heuristic_rules, version=1`。 |
| `parameters.filters` | 非空有序规则列表，选择该组件时必填；所有实际适用规则都通过且正文非空才保留，不做短路，完整保存其他规则证据。 |
| `filters[].name` | 下表列出的原生过滤器名称；未知值报错，不自动忽略。 |
| `filters[].id` | 本规则在政策内的唯一身份，默认等于 `name`；同类规则用于多语种时显式区分 ID。身份不是文件路径。 |
| `filters[].parameters` | 对下表原生默认值的覆盖，默认 `{}`；未知键、布尔数值、非有限/越界阈值拒绝。有效默认值随操作记录。 |
| `filters[].apply_to.languages` | 非空、无重复语种列表；记录语种匹配其中一项才应用。省略表示不限制，未知语种不匹配显式列表。 |
| `filters[].apply_to.data_types` | 非空内容类型列表，使用 LAYERS 中枚举；至少一个类型相交才应用。两类 apply_to 条件同时存在时取 AND，列表内部取 OR。 |

| `name` → NeMo 实现 | 原生参数、默认、定义与接受方向 | 调整影响及陷阱 |
| --- | --- | --- |
| `word_count` → `WordCountFilter` | `min_words=50`、`max_words=100000`：含端点词数区间，非负整数且 max≥min；`lang=en` 为 splitter 身份。en 等按空白，zh 使用 Jieba、ja 使用 MeCab。 | 不是字符数或 Qwen BPE 数；规则语种范围须与 splitter 一致。短问答、代码、长文不能全套用网页阈值；多语种用独立规则 ID。 |
| `non_alphanumeric` → `NonAlphaNumericFilter` | `max_non_alpha_numeric_to_text_ratio=0.25`：原生排除字符数/总字符数的上限，范围 `[0,1]`，接受 `score≤threshold`。允许字符是 ASCII `a-zA-Z0-9` 加换行与 `?!,.`。 | 并非 Unicode isalnum；空格也在分母和排除数中。当前要求显式 `apply_to.languages=["en"]`，防止中文被当作坏字符。阈值越低越严格。 |
| `number_ratio` → `NumbersFilter` | `max_number_to_text_ratio=0.15`：原生数字字符数/全部字符数上限，`[0,1]`，接受 `score≤threshold`。 | 会损伤数学、表格、代码与数值密集文本；显式限定适用范围。阈值越低越严格。 |
| `repeated_lines` → `RepeatedLinesFilter` | `max_repeated_line_fraction=0.7`：**尽管名字为 max，实际为唯一非空行数/全部非空行数的最低值**，`[0,1]`，接受 `score≥threshold`。行按单换行切分并排除纯空白行。 | 0.7 表示至少 70% 行唯一，并非允许 70% 重复。阈值越高越严格；代码与对话模板重复可能有用。 |
| `repeated_paragraphs` → `RepeatedParagraphsFilter` | `max_repeated_paragraphs_ratio=0.7`：**实际为唯一段落数/全部段落数的最低值**，`[0,1]`，接受 `score≥threshold`。段落按双换行切分，原生切分包含空片段。 | 不能套用另一套“最大重复比例”含义；文档格式、连续空段改变结果，需审查格式分层。 |

原生规则实现位置：[字符串/词数规则](../../nemo_curator/stages/text/filters/heuristic/string.py)、[重复规则](../../nemo_curator/stages/text/filters/heuristic/repetition/repetition.py)、[词/行/段切分](../../nemo_curator/stages/text/utils/text_utils.py)。不重写这些分数公式；若要修正上游行为，用新组件版本和对照实验。

输出统计使用 `trace_rule_score_<i>`，原生阈值判断使用 `trace_rule_pass_<i>`；i 是本轮有序列表从 0 开始的下标，不是质量桶。`trace_rule_decision` 定义最终 `keep` 布尔值、`reason_code`，以及失败/跳过/已执行规则 ID 列表。非适用规则的原生统计即使已计算，也不参与最终决定。当前统计为 CPU 的 NeMo 启发式方法，不是 L3 的模型质量评分。

## 运行前检查参数

执行 `curator-pretrain plan --config run.json`、`curator-pretrain domain-plan --config run.json` 及 `curator-pretrain preflight --config run.json`。Test 自动停在域内报告，Product 要核验相应的评测材料。静态检查、真实运行、正式发布分别记证据。

## L0 → L1：Normalize

建议语义值在阶段①的parameters.normalize；加载后出现在有效profile的policy.normalize中。来源字段映射仍在sources。

| 参数 | 定义与默认值 | 调整影响 |
| --- | --- | --- |
| `text_conversion` | 固定 `utf8_replace_else_str`：bytes 按 UTF-8、非法字节替换字符解码；其他非空值用 Python `str` 转为正文。 | 与 Marin 相同；不能把所有非字符串值当作错误过滤。缺失、`None` 或转换后纯空白进入完整 `rejected`；非空来源全部因此被过滤时，按 Marin 停止，保留失败 attempt，不提交空 L1。真正空输入可保存空产物。 |
| `max_whitespace_run_chars` | 连续 Unicode 空白段最多保留的字符数，正整数，默认 **128**；保留该段前 128 个原空白字符，不统一替换成空格。 | 在 normalize 时执行，随后重新计算内容 ID；不等到 Cleaner 才第一次执行。它不是 Qwen token 长度，也不保证对任意 tokenizer 无损。 |
| `target_partition_bytes` | Marin 规划 normalized 分片的目标原文件字节数，正整数，默认 **268435456**（256 MiB）。分片数为 `max(1, floor(原文件总字节数/此值))`。 | bounded 只支持 P=1；partitioned 路线按固定 msgpack/XXH3 路由及 ID 排序写 P 个文件（含空片），单来源一个排序 worker。真实 GPU/规模和代表平局仍单独验收，详见 SCALING。 |
| `dedup_mode` | `exact`（默认）或 `none`，仅影响沿用来源筛选的 DF 样本及历史图 | 可能改变 DF 前缀。v2 清洗后的重复出现项仍全部参与各分支 |
| `bare` | 布尔值，默认 `false`；`true` 不把原始异构附加列提升到统一正文表。 | 有利于处理不同分片的异构 schema；原始文件与 `source_payload_json` 仍完整保留。 |
| `drop_fields` | 要从提升的辅助字段中去掉的列名列表，默认 `[]`。 | 只影响视图，不删除 L0；规范化 `id/text` 和项目追踪列不能因此丢失。 |

内容版本指纹、永久出现项 ID、上游业务 ID 和计算编号各有用途。正文变化重算内容指纹。Exact 按 GPU MD5 分组，另验版本冲突。禁止将内容相同的不同位置提前视为同一出现项。

## L1 → 候选与直接核验

Test 在一个域中建图，Product 在全局比较。按 24 字符窗口、20 个 band、每 band 13 个分量、seed 42 生成候选。直接核验覆盖率的分母是拟删成员的去重词三元组数。字段约束、空特征、预算超限和保留政策详见[域接口](DOMAIN_RECIPES.md)。

## Product 全局去污

`decontamination.backend=cuda` 是独立于 `candidate_backend` 的设置。D0 保留独立规范化基线，D1、D2 需要单独对照。以下阈值均用于特征和判定。

| 参数 | 定义与默认值 | 调整影响 |
| --- | --- | --- |
| `mode` | 当前固定 `word_ngram`。 | 不用普通子串或语义 embedding 替代这一去污标准。 |
| `ngram_length` | 空白切词后的 word n-gram 长度，默认 **13**。 | 不是 Qwen 分词。 |
| `stride` | 相邻起点额外跳过的位置数，默认 **0**，实际步长 `stride+1=1`。 | 当前只支持固定连续基线。 |
| `paragraph_delimiter` | 匹配块分隔符，默认 **双换行 `\n\n`**。 | 影响匹配分母和跨单换行的召回，索引与检测两端必须一致。 |
| `overlap_threshold` | 有效特征命中次数与有效特征出现次数之比下限，默认 **0.5**。 | 公共特征同时从分子、分母排除；不是不同特征数之比。 |
| `min_matched_features` | 普通分支所需不同命中特征哈希数，默认 **2**。 | 短记录和单特征例外由完整 Marin 内核处理，不能简化为永远至少两个命中。 |
| `min_short_exact_tokens` | 整条短记录精确兜底的最低 whitespace-token 数，固定 **3**。 | 不是三条命中证据；13-token 以下、至少含字母的完整短记录有保护规则。 |
| `feature_hash` | 固定 `blake2b_64_big_endian`，即 BLAKE2b 8-byte digest 按大端解释。 | 与 Exact 的 MD5、追溯 XXH3 及 MinHash 的哈希家族独立。 |
| `estimated_feature_count` | 参考生产 Bloom 的容量估计，默认 **50000000** 个特征；对应上游名称 `ESTIMATED_DOC_COUNT`。 | 不是 eval 题目条数。上游辅助函数的 1000000 默认不是参考生产 recipe 的值。 |
| `false_positive_rate` | 未收录单个特征的 Bloom 目标误报概率，默认 **1e-9**。 | 不是整条文档污染判断的误报率；共享片段仍需证据审计。 |
| `common_features.source_sample_docs` | 每来源本地 DF 样本最多规划的行数，默认 **5000**。 | 实际选中的记录 ID 另存，不能每轮随机换样。 |
| `common_features.sample_order` | 固定为 `normalized_shard_then_row`：每来源按冻结 normalized Parquet 文件名排序，再按片内行序读取前缀。 | 不重新按内容 ID 或原始 locator 排序。重分片会改变抽样总体，须生成新快照与 DF；跨框架对照必须使用同一分片清单和行序。 |
| `common_features.source_common_fraction` | 本地 DF 共同特征比例阈值，默认 **0.005**。 | 本地阈值为 `max(source_common_min_abs, int(比例 × 非空样本文档数))`。 |
| `common_features.source_common_min_abs` | 本地共同特征最低文档数，默认 **5**。 | 与上项取较大值；DF 在一篇文档内只计一次。 |
| `common_features.global_sample_docs` | 每来源跨源 DF 样本最多规划的行数，默认 **1000000**。 | 不小于本地样本数；当前有界运行可取到的真实样本通常更少，须保存实际数。 |
| `common_features.global_common_min_abs` | 跨源累积 DF 最低文档数，默认 **50**。 | 还须满足最少来源数。 |
| `common_features.global_common_min_sources` | 跨源特征至少出现的来源数，默认 **3**。 | 全局 drop set 与每来源 drop set 取并集。 |

只统计命中 eval Bloom 的特征；纯数字/标点且没有 Unicode 字母的 n-gram 不进入特征空间。短整条记录、单特征文档、过滤后仅剩一个可用 n-gram，以及所有段都短时的整条回退都保留 pinned 内核行为。正式污染标记以内核返回的**致因命中集合非空**为准，不单独比较 max overlap。

## Eval 联合清单与材料封存

Product 通过 `evaluation.asset_root` 和 `evaluation.domain_manifests` 绑定每域的 Manifest 2.3。见[封存、校验和保护并集](POOL_EVAL.md)。下表保留历史全局 Manifest 2.2 的字段释义，用于复核来源及范围。旧 manifest 不替代当前签署。

| 参数/字段 | 定义与规则 |
| --- | --- |
| `eval_catalog` | 联合目录 JSON 路径；`null` 使用随 recipe 发布的 379 项联合目录。它只定义覆盖义务，不包含实际题目。 |
| `eval_manifest` | 实际评测文件封存清单路径；缺失时为 `null`，正式 decontam 不执行。 |
| manifest `schema_version / kind / status` | 当前 `2.2 / decontamination_eval_manifest / sealed`；模板固定为 draft，填写模板不自动成为 sealed。2.1 的文件需补齐来源绑定并发布新 manifest，不原地改写冻结版本。 |
| `eval_suite_id / revision / catalog_sha256` | 实际评测集合身份、版本及被覆盖目录的 SHA-256。更换目录需重新核对完整材料。 |
| `targets[].target_id / scope_sha256` | 目录目标身份及该完整目录项的内容指纹；379 项均恰好出现一次，包括 best-effort 失败项，不能从 manifest 消失。 |
| `requirement / required_scope` | 从项目明确要求与固定 Marin 引用推导，前者为 `required/best_effort`，后者为实际须覆盖的范围。项目完整要求优先；纯 Marin 混合项只把上游 required 引用列为必需，例如 TruthfulQA 的 Micro210 固定 10 题，不把可失败的完整任务变成硬门槛。 |
| `coverage / expected_records` | 必需或下载完成的范围为 `complete` 与正整数记录数。纯 best-effort 的实际加载失败可为 `unavailable_best_effort` 与整数 0；`pending` 不得封存。Micro210 不能代替项目明确要求的全量。 |
| `failure_reason` | best-effort 实际失败的非空原因，必须与失败报告一致；不能用“待下载”或空目录冒充已经尝试的失败。其他项目保留 `null`。 |
| `scope_details` | 非空结构化范围说明：实际 dataset、split、叶任务/题型、语言、长度、生成 seed/版本等，按任务适用字段填写。 |
| `coverage_report.path / sha256` | 覆盖或实际失败报告及其 SHA-256，路径相对 manifest 目录。含相同 `target_id/scope_sha256/expected_records` 与 `scope_details_sha256=digest(scope_details)`；完成项为 `status=scope_reviewed`，尽力失败为 `status=unavailable_best_effort` 且含一致 `failure_reason`。digest 为规范 JSON 的 SHA-256。程序验证声明和计数，任务范围/失败真实性仍需证据审查。 |
| `files[].target_id / path / sha256` | 文件所属目标、实际 Parquet 相对路径及原始文件 SHA-256，不能越出 manifest 目录或重复计算同目标的一个文件。 |
| `files[].reference_id` | 此文件对应的固定 Marin 引用 ID，例如 `lmh:hellaswag`；新增项目材料用 `project:<target_id>`。一个文件只绑定一个参考项，多个文件可组成一个参考项；所有 Marin 必需引用均须由实际文件覆盖。该身份决定验收模式，不能手填 `require_self_match` 覆盖。 |
| `files[].leaf_task_field / task_loader_commit` | LMH 文件的真实 leaf task 列名，以及 Marin lock 所固定的 harness commit `d5e3391f22cde186c827674d5c3ec7c5f4fe0cab`。每行 leaf 非空，跨文件汇总实际 leaf 数；必需 group 必须匹配目录的 `expected_leaf_tasks`。其他套件不使用这两个字段。 |
| `files[].dataset_id / revision / split` | 真实数据集身份、固定版本及 split，必须填写。不能从目录名称猜测。 |
| `files[].extraction_policy_version` | 选择题目、选项、答案、上下文等待匹配字段的提取策略版本。变更提取范围需重建索引。 |
| `files[].text_field / record_id_field / record_count` | 实际正文列、稳定 eval ID 列及 Parquet 真实行数。正文、ID 非空；同一目标内 ID 唯一，各文件总行数须等于完整 expected_records。 |

项目的 34 项具名要求、7 类留出集与 Marin 参考联合为 **379 个目录目标（268 个必需、111 个纯 best-effort）**。`eval-catalog` 查看义务，`eval-template --output ...` 只生成仓库外的 draft，`eval-check --manifest ...` 验证材料完整性。检查通过仍不是模型评测或训练准入通过。实际去污会封存使用的 Parquet 字节，并保留全部证据索引；缺少实际材料时不替换成样例 benchmark。

Marin 的 LMH gate 检查加载成功、正确的非空 leaf 数和实际行数，不逐条要求 self-match。AA、Uncheatable、固定补充套件及新增 `project:` 必需套件采用逐记录特征/self-match 检查。LMH 无特征记录仍保留在原件和覆盖清单中，不能删掉它们后虚报完整范围。不同参考项的 eval ID 使用稳定来源命名空间，同一题目的关联另存映射，避免同目标内 ID 冲突。

## L3 正文 → L3 Tokenized：训练分词时机

运行配置的 `tokenization` 独立于评分器和 embedding 模型的内部 tokenizer。

| 参数 | 定义、默认与作用 |
| --- | --- |
| `input_level` | 固定 **L3**：评分和 20 域聚类均已合并完成。L0/L1/L2 不发布训练 tokenized 语料。 |
| `tokenizer_id` | 训练 tokenizer 的 Qwen 仓库身份，默认为 `Qwen/Qwen3.5-0.8B-Base`；使用前验证实际资产。 |
| `tokenizer_revision` | 固定 tokenizer revision，默认 `dc7cdfe2ee4154fa7e30f5b51ca41bfa40174e68`；不能仅用浮动 main，更换时与质量长度计数同步。 |
| `tokenizer_assets_sha256` | 完整 tokenizer 文件集合的版本化校验清单指纹，模板 `null`；写入 tokenized 产物。 |
| `add_special_tokens` | 调用 tokenizer 时是否自动加其特定 special tokens，布尔值，默认 `false`。 |
| `append_eod / eod_token_id` | 是否在完整文档末尾加 EOD，默认 `true`；固定 Qwen 默认资产的 `<\|endoftext\|>` ID 为 `248044`，来自其 tokenizer_config。替换资产时重新核对，避免与自动 special tokens 重复。 |
| `truncate` | 当前固定 `false`，保存完整文档 token 序列；截断是新的派生数据方法，不能用库存计算悄悄完成。 |

L3 分两种独立 representation：**`text` 是未训练分词的 Parquet 正文；`tokenized` 是从它派生的 Parquet `input_ids/token_count` 表。** 两者均为 L3，不能因分词升为 L4。Tokenized manifest 必须指向 `text_parent_artifact_id`，继承同一评分、20 域、dedup/eval 证据，并逐文档保留业务 ID、内容 hash、质量结果和域；`token_count` 精确等于 token 列表长度，开启 EOD 时末 token 必须一致。ID 宽度支持完整 Qwen 词表，不能假定 uint16 足够。

评分前后的 Qwen **长度统计**可能需要临时编码，以便构造 token 加权 percentile；它只产生不授予 level 的计数属性，不发布训练 `input_ids`，也不改写原 L2。分类器、encoder 继续使用各自 checkpoint 配套的内部 tokenizer。只有联合 L3 正文发布后，才物化正式 Qwen tokenized 表；packing/sequence sampling 在训练 loader 的独立边界处理。

当前已加表示和提交校验，实际 L3 评分/聚类联合出口、Qwen tokenizer Stage 与 trainer cache 适配仍待接入。`.bin/.idx` 如训练器需要，仅由 L3 tokenized Parquet 重建为缓存；正文版继续保留。

## 执行资源、恢复与效果参数

`execution.backend` 选择 NeMo 执行器，模板使用 `xenna`。`candidate_backend` 只影响受支持的关系算子。CPU 与 GPU 的实际分工、内存和分区规则见 [SCALING](SCALING.md)。

质量与 Data Mix 的模型参数、percentile、20 域、token inventory、Base checkpoint、有效预算、seed、曝光限制继续见 README 共用参考。CPT 和 from-scratch 分组验证，不能混合拟合 Predictor。所有改变正文、筛选、评分或采样行为的 profile/组件仍须完成算法对照、管线集成、配对 Proxy/CPT 与独立复验，程序可运行不等于已发布的策略。

参考源码：[Normalize](https://github.com/marin-community/marin/blob/e19b29901a8da95c5898d38973448ecf61509fa2/lib/marin/src/marin/datakit/normalize.py)、[生产 recipe](https://github.com/marin-community/marin/blob/e19b29901a8da95c5898d38973448ecf61509fa2/experiments/datakit/reference_pipeline.py)、[Decontam](https://github.com/marin-community/marin/blob/e19b29901a8da95c5898d38973448ecf61509fa2/lib/marin/src/marin/datakit/decon.py)、[DF 配置](https://github.com/marin-community/marin/blob/e19b29901a8da95c5898d38973448ecf61509fa2/experiments/datakit/decontam/config.py)。

### 输入完整性检查

当前 `automation.input_verification=run`，可在运行内复用满足文件身份检查的摘要。`operation` 只在一次操作内复用，`call` 每次重新核验。发布和独立审计须核对完整证据。

`call` 每次调用重新读取。选择 `run` 时，协调器可在同次运行跨操作复用封存文件的哈希，逐次核对清单、路径、文件集合、设备号、inode、大小、mtime 和 ctime。在整秒 ctime 的共享存储上，等长改写可能保留全部这些属性，因此此类文件始终重新计算 SHA。缓存上限为 32,768 项，驱逐、进程重启和独立检查会重新读取。原件、逐文件标签与正文适用相同的完整性要求。

`verification_io.sha256_payload_bytes` 是实际送入 SHA-256 的正文、逐文件标签和外部原件字节数；`reused_payload_bytes` 是通过文件身份复用的字节数，`forced_audits` 是强制完整核验次数。它们衡量校验 I/O。全流程耗时另统计 L0 读取至最终分片、标签和清单提交的墙钟。
