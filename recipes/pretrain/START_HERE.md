# 从 L0 开始：先读这一页

先按[从 L0 到分域 L2](POOL_EVAL.md)核对原件、记录标签、比较范围和 Eval，再选[域配方](DOMAIN_RECIPES.md)与[正文构造](SOURCE_RECIPES.md)。已有 L0 可直接 `--from-l0`。

**先确认这次走哪条路线。** 运行 `curator-pretrain plan --config run.json`，查看 `decision_order`、`fuzzy_scope` 和 `eval_mode`。正式发布走默认 `exact_first`。[三分支诊断](POOL_EVAL.md#单独生成-exactfuzzy-和去污属性) 使用 `independent`、`domain`、`diagnostic`，运行至 `decontam` 也只生成 L1 诊断结果。

当前 L0–L2 使用 NeMo 原生去重，Marin 来源转换参考与等价去污，项目负责标签/追溯。**已有封存 L0 直接引用，跳过重复封存**；源内 Exact 留在 L1，完整去重去污后才是 L2。

准备修改配置或代码时，先查 [贡献入口与现有文件](README.md#contribution-locations)；已落地的目录职责与维护位置见 [仓库设计说明](REPOSITORY_DESIGN.md)。数据、组件和 Infra 贡献各有路线，登记组件不等于主线已经执行。

| 你要贡献什么 | 从哪里开始 |
| --- | --- |
| 新数据、来源映射或清洗结果 | [数据贡献路线](README.md#data-contributors)，先选来源配方；需要新算法时再进入组件路线。 |
| 新正文构造、Cleaner 或其他处理组件 | [组件贡献路线](README.md#component-contributors)，明确注册、配置、主线调用和验收。 |
| 分片、I/O、资源、恢复、任务队列或环境 | [Infra 贡献路线](README.md#infra-contributors)与 [SCALING](SCALING.md)。代码位于独立 `curator_pretrain/infra/`，按[现有代码归位表](REPOSITORY_DESIGN.md#infra-design)修改；镜像/锁文件仍在 `environment/`。 |

Infra 支撑各阶段的工程执行；业务步骤由 orchestration 编排，字段、产物和层级验收由 core 管理。性能改动也要核对结果一致性、恢复、标签链接和 DF 抽样，不能只交付吞吐数字。

## 先判断输入是否在当前支持范围

| 项目 | 当前要求 | 不满足时怎么做 |
| --- | --- | --- |
| 原始格式 | L0 原样保留 JSONL、WARC、Parquet、压缩包等上游格式与字节，附来源、版本和 SHA-256 | `--until ingest` 不解析记录、不解压、不要求正文列；不能把提取正文或 Parquet binary 包装当作上游原件。 |
| 归一化格式 | 支持Parquet、JSONL/NDJSON、JSON、HTML/text、WARC/ARC，含gzip/bz2/xz/zstd及ZIP/TAR，归一化为Parquet L1 | 使用所需NeMo可选依赖与[Reader边界](parameters/01-normalize.md)；PDF/OCR、未知格式先封存L0，不能改后缀绕过。 |
| 输入正文 | 先按[来源配方](SOURCE_RECIPES.md)选择现成正文、题答、消息或仓库构造；原 ID 可缺失，位置追踪必须存在 | 构造在非空、内容 ID 和源内 exact 之前；现成标量正文按 Marin 转换。不要把结构化列表直接 str()，也不要把 Numina 专有有效性字段套到所有 Math 数据。 |
| 规模 | 默认 bounded：5000 条/64MiB 总量，记录最多100000；大输入工程候选选择 partitioned 阶段①文件 | partitioned 已接线原 row-group 任务、有界 frame、多 P、磁盘索引和逐片属性关联；单文件 Reader、frame、scratch 预算仍执行。单来源排序仍为一个 worker，真实 GPU/大簇及目标规模未验收；先查 SCALING，不能只放宽旧总量或独立去重后拼接。 |
| 环境 | 正式运行需要 Linux、同一 fork 的 NeMo 和 recipe；默认源内 exact 需要 CUDA/RAPIDS | `preflight --static-only` 可在其他平台查文件/配置，但不替代正式运行。不要改平台检测或换 CPU 引擎冒充主线。 |
| 数据位置 | 原件、配置、tracking_root、报告和模型均在源码仓库外；默认输出到个人持久盘 | `team/Data` 及其后代/别名默认只读；写入具体团队产物须有当前持续任务中的明确授权，不能用试写探测权限。个人目录不覆盖旧产物。 |
| Eval | `evaluation.mode` 为 `release` 或 `diagnostic`；`eval-check --config run.json --domain math` 验证实际数据 | 缺专项时检查关联域和共享代表；其他无依赖域可完成。 |

## 用已有环境执行五步

1. 按[统一环境指南](ENVIRONMENT.md)使用同一 fork 的 Linux 环境和冻结锁；完整去重选择 cuda13，CPU去污保留cpu_reference。不安装Jupyter、不追加all/vLLM。先检查 environment-report，再按实际停止点 preflight；CUDA后端已有H100合成集成证据，运行范围及剩余门槛见[GPU去污说明](GPU_DECONTAMINATION.md)。
2. 将 [configs/main.json](configs/main.json) 复制到仓库外，如 `/absolute/path/my-run.json`。填写 `tracking_root` 和每个来源的 `source_id/revision/files/text_field/id_field/language/data_types/processing_profile`；定义与例子见[参数说明](PARAMETERS.md#配置选择与来源差异)。`files` 使用实际上游原文件路径，不能照抄占位路径；只封存时不要求这些文件已经是 Parquet。
3. 查看[四阶段参数文件及定义](PARAMETERS.md#每个阶段从哪个文件开始)，按需复制到仓库外并在stage_parameters选择。每阶段参数都须审查；来源差异用profile/reader覆盖，不能在算法中按路径特判。选择版本化处理政策。首次接入使用默认具名 profile（当前名称 marin_default@3，算法已为 NeMo 原生；名称保留来源配置兼容）；它不会自动启用下面的启发式过滤。需要额外规则时，在 `extensions.rules` 选择已登记组件，并明确适用语种和类型。
4. 先查参数与真实输入，再运行：

```bash
python -m curator_pretrain components --config /absolute/path/my-run.json
python -m curator_pretrain preflight --config /absolute/path/my-run.json --until clean
python -m curator_pretrain run --config /absolute/path/my-run.json --until clean
```

5. 从返回的 ArtifactRef 用 `inspect` 核对 manifest，用 `trace` 回溯保留/排除记录。检查全部 `data/rejected/errors/decisions/lineage`；输出都是 Parquet。确认保留数、排除数、错误数和来源范围，交付固定引用。具体命令见[结果检查](README.md#a5-检查产物与回溯记录)。

已有下载原件先看 [L0 接入桥](AUTOMATION.md#已下载原件显式接入不再次复制)，避免重新复制 TB 文件。重复运行默认验证复用成功产物；用 `status/cache-explain` 查看节点和原因。更换配置创建新 run；只有原配置/源码完全相同才用 resume。缺少 Eval/参考 Pool 时依赖节点会阻塞，独立上游可以完成；目标没有完成时仍以非零退出，不授予 L2。

默认模型及 tokenizer 已固定在阶段③④文件；`python -m curator_pretrain model-defaults --config /absolute/path/my-run.json` 可只读查看实际选择。允许贡献者覆盖，不能直接使用浮动 main；更换 Qwen token 资产时同时修改长度计数和正式分词配置。模型文件的实际 SHA、政策、Eval 和数据路径仍须核实，不能把默认模型配置当作运行验收。

上述clean命令适用于已接线的文本Reader；HTML/WARC复用NeMo提取器，压缩和容器记录保留可重放的原件定位。默认仍是 bounded；大输入工程路线选择 [partitioned 阶段①文件](configs/stages/01-normalize-partitioned.json)，先读 [SCALING](SCALING.md) 的单文件预算、单来源排序和实际 GPU/规模边界。未知格式停在 ingest，不改写或改后缀。

`preflight` 在 `ingest` 只检查原文件位置和物理字节预算，不解压、不解析记录；`normalize` 起检查 Parquet metadata/正文列，JSONL、压缩和容器等按阶段① `execution.preflight_sample_records_per_file`（默认128条/文件）做前缀探测。触及上限时 `rows_exact=false`，正式 Reader 仍检查全部记录。它还检查冻结输入、参考范围、规则参数和可发现的运行依赖，不启动 Ray、不下载模型、不授予训练资格。`selected_rule_policy` 显示实际选择；`effective_rule_filters` 展开内置规则参数，自定义组件依其自身定义校验。`--static-only` 跳过运行环境要求，成功也不表示可以在本机执行主线。输出有 `errors` 时退出码为 2，禁止继续；`static_checks_passed` 只说明所列前置检查通过，不代表 GPU、NFS 或逐条内容已经验收。

**已有L0优先 `--from-l0`，不要重新复制封存。** 只封存原件可用 `--until ingest`；重新 normalize 已封存原件用 `--from-l0 <artifact_id> --until normalize`，修改清洗方法也从同一 L0 重新派生 L1。同一 L0/L1 的 A/B 必须另建派生版本；旧快照不改写。`--resume-run-id` 只用于代码、依赖、全部参数及输入完全相同的恢复，换规则不能 resume 旧实验。

## 如何增加 rule-based 过滤

在 `extensions` 中加入以下短配置片段；它不是完整运行配置，也不是已经通过 Proxy 验证的通用配方：

```json
"rules": {"name": "nemo_heuristic_rules", "version": "1", "parameters": {
  "filters": [
    {"name": "word_count", "parameters": {"min_words": 50, "max_words": 100000, "lang": "en"},
     "apply_to": {"languages": ["en"], "data_types": ["web"]}},
    {"name": "repeated_lines", "parameters": {"max_repeated_line_fraction": 0.7},
     "apply_to": {"data_types": ["web"]}}
  ]}}
```

执行顺序是 **Cleaner → 全部 after_clean 改写 → 原生规则评分 → 每条适用规则判定 → 主线统一保留/排除**。任何适用规则失败即排除，但保留全部规则分数与失败原因，不在工厂里直接丢行。未适用的规则标为 skipped；没有任何适用规则时只通过非空检查，不能称为通过了那些未执行的规则。重新清洗会清除旧的规则信号，再计算当前规则。

每条规则可用 `id` 声明唯一身份，省略时使用 `name`；同类规则用于不同语种时必须填不同 `id`。`parameters` 只能使用[参数表](PARAMETERS.md#可选-rule-based-过滤原生-nemo-规则)列出的键；默认值会记录在有效配置中。`apply_to.languages` 与 `apply_to.data_types` 两个条件同时满足才应用；每个列表内部为任一匹配，未写某一条件表示不限制。多类型记录只要有一项匹配即适用，不能把 `web+math` 当成“只含 web”。语种未知时不匹配显式语种范围。

逐条 `trace_rule_score_<i>` 保存第 i 条原生规则统计，`trace_rule_pass_<i>` 保存该规则阈值判断；**最终是否适用**以 `trace_rule_decision` 为准，其中保存 `keep/reason_code/failed_rules/skipped_rules/evaluated_rules`。i 从 0 开始对应本轮 `filters` 顺序。这些是清洗统计，不是 L3 quality score，不授予 L3。完整阈值、规则身份和适用范围保存于本轮配置、操作参数及 `rule_policy`。

## 最容易踩的坑

| 陷阱 | 必须遵循的规则 |
| --- | --- |
| 看到 `clean` 就以为做了全部过滤 | 默认只有空白/非空处理；用 `components` 和 `preflight.effective_rule_filters` 确认实际选择。额外启发式来自 NeMo，不冒称 Marin 默认。 |
| 把 `max_repeated_line_fraction=0.7` 当成“允许 70% 重复” | 原生函数实际要求 **唯一非空行数/全部非空行数 ≥ 0.7**；段落规则同样是最低唯一占比。高阈值更严格。不要只看变量名猜方向。 |
| 英文字符规则用于中文 | `NonAlphaNumericFilter` 使用 ASCII 正则，且把换行与 `?!,.` 也算入允许字符；配置要求显式限制 `languages=["en"]`。中文不能照抄。 |
| 词数当作 Qwen token 数 | NeMo 词数：`en` 等语种按空白切分；`zh` 用 Jieba、`ja` 用 MeCab，需对应依赖。固定 splitter 和语种，不提前物化训练 token 表。 |
| 长度、数字、重复率把 code/math/long_context/agentic 删掉 | 不存在一套对任何内容都安全的通用阈值；配置语种/类型范围，分层审查误删，再按新方法路线验证。数字比例尤其不能全局照搬。 |
| 新文件 schema 漂移或附加字段异构 | 每片正文列都要存在。嵌套/异构元数据不能表示为统一 Arrow 类型时用版本化 `marin_bare` 或合适 Adapter，不能用 try/except 静默丢列；L0 和 payload 仍保留。 |
| 输入自带 `trace_*` 或 quality/domain 标签 | 原始值留在 payload；项目生成可信追踪字段，不继承源数据自报的规则通过/等级。 |
| 空输出算成功就当数据可用 | 真正空输入和实验 Cleaner 的空结果保留追踪；非空原始来源在 normalize 中全部缺正文/空白时按 Marin 报错，不发布 L1。原生 Score 已保留空批的输出字段，空分片不能因缺规则列而中断。 |
| 规则清洗后直接叫 L2/L3 | L2 必须按固定原 Pool 去重且按固定实际 eval 去污，且无 quality/domain；L3 才联合 score/20 域。看[逐层标签与验收](LAYERS.md)。 |
| 不命中 dedup/decontam 就认为绝无重复/污染 | 有概率召回、前缀、大小写、标点、长段稀释等限制；读[去重反面案例](README.md#nemo-dedup误删和漏检的反面案例)和[去污反面案例](README.md#marin-decontam不能把未命中等同于没有污染)。 |

## 交付和验证边界

数据贡献交付来源依据、完整配置、代码版本、输入/输出 ArtifactRef、逐层标签、全部排除/错误/决定及分层审查结果。新 Cleaner、规则阈值或适用范围的变化走[清洗方法 A/B 路线](README.md#路线-b从同一个-l1-贡献新的清洗方法与候选数据)；新增实现代码再看[组件接口](README.md#component-contributors)。算法/契约检查、Linux NeMo 集成、误删/漏检审计、配对 Proxy/CPT 和换 seed 是不同证据，不能互相替代。

[最终 Marin 对齐复查](MARIN_ALIGNMENT.md) 列出 L0–L2 的逐项证据。统一环境已通过实际CPU主线和单卡原生GPU工作流，具体版本、样例范围和正常退出证据见[环境验收](ENVIRONMENT.md#当前验收状态)，不能扩大为生产L2通过。**生产规模、完整eval封存、L3模型/聚类/tokenizer执行器与CLIMB训练评测尚未完成**。DF抽样已改为Marin分片/行前缀规则，但跨布局样本对照和生产大簇流程仍待完整验证；详见[参数对齐复查](PARAMETERS.md#对齐复查结论与明确差异)。因此当前不能承诺“任意格式、任意规模、任意内容的L0均已端到端验收”。
