# 主流程参数：NeMo 原生 Dedup 与 Marin 等价 Decontam

> **[第七版双入口](PIPELINES.md)**　[单域 Test](curator_pretrain/orchestration/domain_test/README.md) · [全局 Product](curator_pretrain/orchestration/product/README.md) · [验收](STREAMING_MATRIX.md)

**公共、域与资源分开配置**　[执行配置](configs/execution/streaming.json) 管资源。[Normalize](parameters/01-normalize.md) 和 [Dedup / DF](parameters/02-clean-dedup-decontam.md) 管语义。模板覆盖 v1 的 contract。唯一主域由标签提供，不从文件名推断。candidate_backend、df_view 与 verification_limits 是互相独立的变量。

下文标为「旧图」的内容仅供历史回放。新任务按第七版模板执行。

## 第七版执行参数

从 [Test](configs/pipelines/domain_test.json) 或 [Product](configs/pipelines/product.json) 开始。两个模板均加载 [分片 Normalize](configs/stages/01-normalize-partitioned.json) 与 [GPU 去重配置](configs/stages/02-clean-dedup-decontam-cuda.json)。Test 不启动该文件中的去污算子。兼容模板保留历史值。

| 参数 | 定义、默认值与调整影响 |
| --- | --- |
| `pipeline_mode`、`streaming.contract` | 模板显式选 `test` 或 `product`，契约统一为 `logical-l1-v2`。切换模式需新建独立运行。 |
| `test_domain` | Test 必填单域名，示例 math。在正文参与任何去重前限定范围。Product 禁用。 |
| `candidate_backend` | 默认 native。duckdb 和 cudf 是有界诊断候选，不能用于正式发布。cuDF 路径仍使用 DuckDB 处理部分关系运算。核对实际算子及回退，不能把配置名当作全程执行证明。 |
| `verification.minimum_containment` | 各域参数文件中配置。默认 0.75，范围 (0,1]，分母为拟删方去重后的三词片段数，不足三词使用整段一个特征。无有效特征转复核。提高阈值将减少删除提案。 |
| `verification.protect_fields` 与 `compare_if_present` | 两个不重叠的上游字段名列表。前者默认空，缺值转复核。后者按域配置，双方均无此字段时跳过，仅一方有值时复核。值不一致则拒绝该配对，允许继续比较其他直接代表。 |
| `verification_limits` | 默认每簇最多 4,096 行、67,108,864 字节 UTF-8 正文及 100,000 次比较。均为正整数。超出预算的未判成员进入复核，不能直接删。 |
| `df_view` | 仅 Product。D0 默认从独立基线抽样。D1 从清洗结果抽样并独立计算键。D2 与 D1 取样相同，允许借用已就绪且版本相同的键。三者均对清洗结果执行 Mark。 |
| `diagnostic_pauses` | 默认空对象，仅诊断。键为 prepare、md5、seal、exact、fuzzy，Product 另支持 df、mark、join。prepare、md5、df 可加来源后缀，mark 和 join 可加范围后缀。每个暂停大于 0 且至多 300 秒，最多 32 项。例 `{"mark:math": 15}`。只在观测到 begin 与 end 后计为已触发。 |
| `release_approval` | Product 正式运行必填的审核文件路径，政策摘要与四项证据的要求见[生产入口](curator_pretrain/orchestration/product/README.md)。诊断标签不得用于正式发布。 |

六域差异写在 `domain_recipes/<domain>/<domain>_parameters.json`；完整值和逐项来源由 `domain-plan` 展示。Default 的 L1/L2 参数是权威文件，旧 `configs/stages` 入口为兼容链接。继承、允许覆盖、比较范围与资源定义见 [DOMAIN_RECIPES](DOMAIN_RECIPES.md)。

**旧图**　本文件定义贡献者每一步需要填写或审查的参数。[main.json](configs/main.json) 是运行入口；四阶段建议值分别从下表JSON实际加载；[marin-profiles.json](configs/sources/marin-profiles.json)只保留具名来源策略、版本和覆盖，不重复保存默认值。参考固定为 Marin `e19b29901a8da95c5898d38973448ecf61509fa2`，不是随上游 main 自动变化的默认值。所有有效配置、profile 内容与 SHA-256 进入运行记录和恢复校验。

Pool 的模式、记录路由和分域 Eval 字段及调整影响见[比较与保护参数](POOL_EVAL.md)。

## 每个阶段从哪个文件开始

| 阶段 | 实际加载的建议参数 | 定义与使用规则 |
| --- | --- | --- |
| ① Normalize | [01-normalize.json](configs/stages/01-normalize.json) | [逐项定义](parameters/01-normalize.md) |
| ① 来源子标签 | [sublabel-profiles.json](configs/labels/sublabel-profiles.json) | [字段映射、别名、CPU 规则、来源选择与证据定义](SUBLABELS.md)；项目标签扩展，与 Marin 处理阈值独立。 |
| ② Clean/Dedup/Decontam | [02-clean-dedup-decontam.json](configs/stages/02-clean-dedup-decontam.json) | [逐项定义](parameters/02-clean-dedup-decontam.md) |
| ③ Quality/20域 | [03-quality-domains.json](configs/stages/03-quality-domains.json) | [逐项定义](parameters/03-quality-domains.md) |
| ④ Tokenize/CLIMB Mix | [04-tokenize-mix.json](configs/stages/04-tokenize-mix.json) | [逐项定义](parameters/04-tokenize-mix.md) |

每份文件的schema_version是结构版本，stage是1–4阶段编号，version是政策文件版本字符串，parameters包含该阶段的完整参数树。运行配置的stage_parameters为null时选择仓库默认四文件；只替换其中一阶段时，如 `"stage_parameters":{"normalize":"/absolute/path/01-normalize.json"}`。相对路径按工作配置所在目录解析。复制到仓库外再修改，四份有效JSON、版本、SHA-256及展开值均封存进run，恢复必须一致。

优先级：阶段建议文件 → profile覆盖（normalize/dedup/decontam来源策略）或运行配置显式覆盖（execution/limits/quality/domains/tokenization/mix/scheduling）→ source.reader覆盖。后两者用于兼容旧配置；新贡献建议把参数改在所选阶段文件/profile中，main只负责接线。rules由阶段①提供默认，可由extensions.rules显式选择。components展示来源有效profile，run配置保留全部展开值；不能只检查文件名。

修改规则：语种、类型、字段映射、提取策略和来源例外可逐来源登记；共同 Pool 的原生 MinHash 候选配置 和去污语义不得混合。算法/质量/域结构改动需新版本与配对验证，纯工程参数还需证明保留/排除集合及原因不变。阶段③④提供可覆盖的固定模型默认值；资产SHA、实际Pool、Eval、映射和实验预算仍需绑定真实结果。正式运行边界见START_HERE。协调器与缓存参数定义见[AUTOMATION](AUTOMATION.md#所有权与参数)。

## 对齐复查结论与明确差异

**旧图**　NeMo 主导执行、Exact/MinHash/LSH/CC 和默认参数；Marin 固定来源转换参考和去污语义，项目保留标签与追溯。当前不是全链路 Marin 字节等价。源内 Exact 仍在 L1；内容追溯指纹与原生 MD5 去重键分开。

第七版共享 NeMo 字符 24-gram、20 组各 13 个签名，seed 42。连通分量只构造比较范围，决策通过上表的定向核验。去污保留13-word、Bloom、DF和全部因果例外，CPU/CUDA分别验收。原生内核、来源配方及完整 Pool/Eval 下的主线证据不能互相替代。状态与历史记录见[对照表](MARIN_ALIGNMENT.md)，反例见[贡献指南](README.md#nemo-dedup误删和漏检的反面案例)。

归一化视图的冻结布局仍影响DF前缀抽样，重分片不能悄悄改变逻辑样本；改变时更新身份并重建资产。L3评分/percentile、20域和CLIMB选择不属于本次L0–L2改造。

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

**旧图**　内置 `marin_default@2` 保留普通元数据并做源内 exact；`marin_bare@2` 只去掉正文视图中的异构附加字段，保留项目追踪列与原始 payload；`marin_no_local_exact@2` 明确关闭 normalize 中的源内 exact，后续全局 exact 仍执行；`marin_keep_fuzzy@2` 保留被标记的 fuzzy 记录，但仍执行检测、exact 和 eval 去污。

Marin 参考中的 16 个 fuzzy 保留来源绑定在 JSON 的 `source_bindings` 中。新增来源通常填写来源配置即可；新增例外要提交新 profile、原因与验证，不在 `dedup.py` 增加来源常量或 `if filename` 分支。异构 schema、页面拼接、专门文本提取属于不同问题：`bare` 不能代替缺失的来源 Adapter。

同一 Fuzzy 任务共享 MinHash 配置，各保护组使用冻结的去污特征参数；当前加载器拒绝在一次跨源比较中混用这些规则。源内 normalize 的 `bare`、`drop_fields`、`dedup_mode` 和 fuzzy 保留政策可以逐来源配置。

旧的 `dedup.minhash`、`dedup.verification`、`dedup.max_whitespace_run_chars` 兼容配置若保留，必须与默认 profile 完全一致，否则报错。新工作配置优先删除这些重复值，保留固定的参考实现版本并填写 `dedup.pool_mode`。增量模式另填历史 ArtifactRef。

## 可选 rule-based 过滤：原生 NeMo 规则

默认 `extensions.rules=null`，只执行原有的空白处理/非空选择。选择 `nemo_heuristic_rules@1` 后，在 Cleaner 与全部 `after_clean` 改写之后，复用 NeMo 的原生 `score_document/keep_document`，通过 `Score/Modify` 留下逐条统计和判定，最后由主线 `Filter` 统一保存保留/排除结果。它是显式的新清洗政策，不属于 Marin 默认参数，需完成清洗方法验证。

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

**旧图**　`preflight --config <path> --until <boundary>` 检查实际输入与有效政策；`boundary` 为 `ingest/normalize/clean/dedup/decontam`，默认 `clean`。`--from-l0` 和 `--from-l1` 是可重复的固定输入产物 ID 参数，两者互斥；使用它们时检查真实封存路径，不要求旧的外部源文件路径仍存在。`--static-only` 为布尔开关，默认关闭；开启后跳过 Linux/CUDA 模块要求，只确认数据/配置静态检查，不授予本机运行资格。

输出 `errors` 非空则退出码 2；`static_checks_passed` 与 `can_start_formal_run` 分开记录。检查器验证输入格式与字段、source/merged 记录上限、合并字节上限、规则与参考政策、运行模块的可发现性，以及根仓库/recipe 声明的关键依赖版本。选中的规则及有效参数分别在 `selected_rule_policy/effective_rule_filters` 中；自定义规则按其自己的参数校验器检查，不冒充内置规则。合并原始行数只是上界，若 normalize/clean 后可能缩减到上限内则提示，实际提交仍校验真实合流数量。它不执行 Ray/GPU，不证明 NFS 原子提交或模型效果。实际运行也保存该报告并在错误时停止。

`--until ingest` 只检查原文件位置、物理字节数和封存条件，不解压、解析记录或读取 Parquet footer；`rows=null` 表示未读取记录数，不是零条。真正封存时逐字节复制并核对 SHA-256。`normalize` 起，Parquet 检查 footer 与正文列，未压缩 JSONL/NDJSON 则逐行解析并检查字段，坏行也计入记录预算；超过 `max_records` 后停止扫描并令 `rows_exact=false`，该计数只用于证明超限，不能拿前缀当成完整数据提交。

L0允许任意上游原始格式。现有normalize支持Parquet、JSONL/NDJSON、JSON对象/数组、HTML、text、WARC/ARC，以及gzip/bz2/xz/zstd和ZIP/TAR容器；正文提取和Parquet读写复用原生NeMo。依赖与字节/成员边界见阶段①参数页。PDF/OCR等未接线格式仍停在L0。不能改后缀或用 Parquet binary 包装冒充已支持的正文输入。格式选择属于执行适配，不改变 Marin 的正文、去重或去污参数。

## L0 → L1：Normalize

建议语义值在阶段①的parameters.normalize；加载后出现在有效profile的policy.normalize中。来源字段映射仍在sources。

| 参数 | 定义与默认值 | 调整影响 |
| --- | --- | --- |
| `text_conversion` | 固定 `utf8_replace_else_str`：bytes 按 UTF-8、非法字节替换字符解码；其他非空值用 Python `str` 转为正文。 | 与 Marin 相同；不能把所有非字符串值当作错误过滤。缺失、`None` 或转换后纯空白进入完整 `rejected`；非空来源全部因此被过滤时，按 Marin 停止，保留失败 attempt，不提交空 L1。真正空输入可保存空产物。 |
| `max_whitespace_run_chars` | 连续 Unicode 空白段最多保留的字符数，正整数，默认 **128**；保留该段前 128 个原空白字符，不统一替换成空格。 | 在 normalize 时执行，随后重新计算内容 ID；不等到 Cleaner 才第一次执行。它不是 Qwen token 长度，也不保证对任意 tokenizer 无损。 |
| `target_partition_bytes` | Marin 规划 normalized 分片的目标原文件字节数，正整数，默认 **268435456**（256 MiB）。分片数为 `max(1, floor(原文件总字节数/此值))`。 | bounded 只支持 P=1；partitioned 路线按固定 msgpack/XXH3 路由及 ID 排序写 P 个文件（含空片），单来源一个排序 worker。真实 GPU/规模和代表平局仍单独验收，详见 SCALING。 |
| `dedup_mode` | `exact` 或 `none`，默认 `exact`；`exact` 在一个来源的全部已声明分片间按归一化内容 ID 去重。 | 不是仅对当前 batch 去重；重复项另存 Parquet。`none` 只关闭此步骤，不能关闭跨来源全局 exact；normalize 结果仍按 ID 排序。 |
| `bare` | 布尔值，默认 `false`；`true` 不把原始异构附加列提升到统一正文表。 | 有利于处理不同分片的异构 schema；原始文件与 `source_payload_json` 仍完整保留。 |
| `drop_fields` | 要从提升的辅助字段中去掉的列名列表，默认 `[]`。 | 只影响视图，不删除 L0；规范化 `id/text` 和项目追踪列不能因此丢失。 |

正文内容 ID 是 **XXH3-128(UTF-8 正文)** 的 32 位十六进制字符串，写入 `id` 和 `trace_content_hash`。项目 `trace_record_id` 仍由原始快照与记录定位生成；不同来源的相同正文有相同内容 ID，却有不同业务记录 ID。原始 ID 单独保留，不以内容哈希覆盖来源定位。

**旧图**　NeMo `BaseFileReader/ParquetReaderStage` 负责读入，薄 Adapter 处理映射与定位，`Modify` 压缩空白，`Score` 重算内容 ID，扩展后的原生 `ExactDeduplicationWorkflow` 完成源内全局分组；保留/排除仍用 `Filter` 和追踪 Writer。源内 Exact 采用原生 GPU MD5；它与用于内容追溯的 XXH3 分工不同。

## L1 → 去重后 L1：跨来源 Dedup

**旧图**　下述逐步筛选适用于默认 `domain_routing.decision_order=exact_first`。[三分支参数与依赖](POOL_EVAL.md#单独生成-exactfuzzy-和去污属性)列出 `independent` 必须配套的范围和诊断模式。分区执行的 `source_local_selection=fused` 只合并筛选和排序写出，仍需排序。详见[阶段①参数](parameters/01-normalize.md)。

运行配置 dedup.reference_pool_artifact_id 是已提交的原参考 Pool。候选和参考合流产生新版本，不覆盖原Pool；不能用候选自己冒充完整参考范围。来源代表顺序冻结，算法实际决定映射回稳定ID。

当前 implementation=nemo；Test 仅运行域内 Exact，Product 仅运行全局 Exact，均使用 GPU MD5，内容追溯hash仍独立。Fuzzy使用原生char_ngrams=24、num_bands=20、minhashes_per_band=13、seed=42、32位签名、normalize_text=false、bands_per_iteration=5；完整定义、取值域、影响与反例集中在[阶段②参数](parameters/02-clean-dedup-decontam.md#nemo-原生-dedup)。签名总长260，不再有默认Marin截断/containment/探针参数。

keep_fuzzy_duplicates仅影响实际Fuzzy排除；Exact及去污仍执行。extensions.substring是可选的已注册组件，必须保留完整输入、正文及ID并给出逐条keep/reason；不能恢复前面排除的行。默认null不执行，不把接口当作已提供的算法。

## 去重后 L1 → L2：Decontam

新增 backend=cpu/cuda，默认cpu。CUDA计算范围、Bloom协议、DF输入及逐层验收见 [GPU去污](GPU_DECONTAMINATION.md)。全部 GPU 工程参数的定义、单位、默认值和触界处理在 [阶段②](parameters/02-clean-dedup-decontam.md#cuda-工程设置)；它们不改变下表语义。

语义配置位于 `defaults.decontamination`。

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

DF 输入是本轮去全局重复前的固定比较快照；文件清单、样本 ID 与实际范围进入记录。参考 Pool 的数据版本和物理分片不同于 Marin 的源数据时，抽样总体可能不同，不能用相同默认数值声称输出逐字节一致。项目保留全部命中记录、逐条决定及 hash→target/eval ID 的 Parquet 索引，不只留参考 recipe 的每 shard 8 条样例。Bloom 缓存也保存成 Parquet binary 列，索引可从封存 eval 重建。

## Eval 联合清单与材料封存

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

`execution.backend` 选择 `xenna/ray_data` 用于普通 Stage，`executor_config` 原样传入所选 NeMo 执行器。原生 exact/LSH/CC 使用 NeMo 要求的 `RayActorPoolExecutor`；不能强行塞给普通 map executor。当前 dedup 资源采用该执行器默认配置，资源调优接口需随 Linux 适配补齐，不能伪称已支持未接线选项。

当前 Xenna 未接线 `max_workers_per_stage`，项目配置拒绝这个键；贡献者应使用 Stage 的 `num_workers()/num_workers_per_node()` 与 `Resources` 资源声明。具体定义和多核限制见 [SCALING.md](SCALING.md#多核调度与存储)。

**旧图**　`limits.max_records` 默认为 5000、允许 1–100000 条；`limits.max_input_bytes` 默认为 67108864 bytes。它们是本 recipe 当前协调器上限，不是抽样或语义删减开关；参考 Pool 也计入合流记录上限。`ingest` 不解析记录，因此不应用记录数上限，但仍检查原文件合计物理字节预算；封存大原件可以显式调整该字节预算，不代表后续 normalize/dedup 的规模限制已解除。`--resume-run-id` 只在代码、已记录的关键依赖、所有有效配置、profile、输入引用完全相同时恢复；记录包含 Ray/Xenna、PyArrow、RAPIDS/cuDF/图组件、CuPy/RMM 与 dupekit 版本或原生指纹。它不自动认证驱动和硬件的数值等价，改变这些条件仍需运行验证。改变操作需新运行。`--from-l0` 选择封存原件重新 normalize，`--from-l1` 选择已完成域清洗的正式 L1，接续跨源去重与去污；两者不能同时指定。

质量与 Data Mix 的模型参数、percentile、20 域、token inventory、Base checkpoint、有效预算、seed、曝光限制继续见 README 共用参考。CPT 和 from-scratch 分组验证，不能混合拟合 Predictor。所有改变正文、筛选、评分或采样行为的 profile/组件仍须完成算法对照、管线集成、配对 Proxy/CPT 与独立复验，程序可运行不等于已发布的策略。

参考源码：[Normalize](https://github.com/marin-community/marin/blob/e19b29901a8da95c5898d38973448ecf61509fa2/lib/marin/src/marin/datakit/normalize.py)、[生产 recipe](https://github.com/marin-community/marin/blob/e19b29901a8da95c5898d38973448ecf61509fa2/experiments/datakit/reference_pipeline.py)、[Decontam](https://github.com/marin-community/marin/blob/e19b29901a8da95c5898d38973448ecf61509fa2/lib/marin/src/marin/datakit/decon.py)、[DF 配置](https://github.com/marin-community/marin/blob/e19b29901a8da95c5898d38973448ecf61509fa2/experiments/datakit/decontam/config.py)。

### 输入完整性检查

有界版默认 `automation.input_verification=operation`。同一操作多次读取直接父产物时复用已核验的清单，退出操作、提交下游结果、缓存准入和独立审计时均按各自边界核对完整字节。其他操作首次读取该父产物时重新核验。

`call` 每次调用重新读取。显式选择 `run` 时，协调器可在同次运行跨操作复用封存文件的哈希，逐次核对清单、路径、文件集合、设备号、inode、大小、mtime 和 ctime。在整秒 ctime 的共享存储上，等长改写可能保留全部这些属性，因此此类文件始终重新计算 SHA。缓存上限为 32,768 项，驱逐、进程重启和独立检查会重新读取。原件、逐文件标签与正文适用相同的完整性要求。

`verification_io.sha256_payload_bytes` 是实际送入 SHA-256 的正文、逐文件标签和外部原件字节数；`reused_payload_bytes` 是通过文件身份复用的字节数，`forced_audits` 是强制完整核验次数。它们衡量校验 I/O。全流程耗时另统计 L0 读取至最终分片、标签和清单提交的墙钟。

`automation.gpu_eval_material` 控制一次运行中保护组对 GPU 参考材料的复用。有界版 separate 逐组构建。分片版 same_run 使用已提交的索引和 DF 文件。每组先独立检查自己的 Eval 封存。参考文件、提取与自匹配策略、覆盖报告、GPU 去污参数、分批和有序 DF 来源快照必须相同才能复用。复用时重新核验并复制对应文件，将提供这些文件的产物及其 manifest SHA-256 登记为直接输入。正文的逐条血缘仍指向本域输入。每个保护组独立保留证据和准入判断。此选项影响构建时间和共享盘读写量。
