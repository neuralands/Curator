# L0–L4 标签、产物与验收边界

> **[第七版双入口](PIPELINES.md)**　[单域 Test](curator_pretrain/orchestration/domain_test/README.md) · [全局 Product](curator_pretrain/orchestration/product/README.md) · [验收](STREAMING_MATRIX.md)

**第七版层级**　L0 原件和标签只读。L1 是来源构造、域清洗后的完整出现项清单，按原位继承标签，不发布正式 L1 正文或独立标签副本。Test 的域内建议没有层级晋升效果。Product 的去重、去污染、覆盖审计及正式提交完成后才是 L2。L3、L4 保持原有边界。

下文标为「旧图」的内容仅供历史回放。新任务按第七版模板执行。

> L0 在下载端完成并只读接入。L1 及以后保留主域、记录 ID、版本和证书 SHA。逐文件证据与跨域代表的保护范围分开核对。 [接入与验收](L0_L2.md)

`processing_domain` 是六类 L0–L2 路由；`trace_domain_recipe*` 固定归一化时的配方，派生路由使用 `trace_active_domain_recipe_sha256` 并保存冻结分配。L3 的20域 `domain_id` 独立。已有 L0 后补路由不覆盖原标签。[六域字段与发布边界](DOMAIN_RECIPES.md)。L4 本轮暂缓，历史定义保留。

**旧图**　L0–L2当前执行采用 NeMo 原生Dedup、Marin等价CPU/CUDA去污；层级与逐文件链接契约不变。源内Exact留在L1；仅标记或仅去重仍是L1。Eval/Bloom/DF参考资产有独立文件标签且不赋予训练正文层级，详见 [GPU去污](GPU_DECONTAMINATION.md)。已有封存L0可直接复用，不必再次封存。


本文是[数据贡献路线 A2](README.md#路线-a贡献一个新数据集)的标签细则，也是组件提交接口的共同契约。四阶段流程和数据等级分别记录：**L0 → normalize → L1 → dedup＋decontam → L2 → score＋cluster → L3；专项验收通过后才可将对应 L3 发布为 L4。** 训练分词从联合 L3 开始，产生另一份 L3，不升级层级。

这里的“验收”有三层意思：文件提交检查证明产物完整；方法验收证明改变清洗、评分或配方后有效；训练准入决定某个冻结 Pool/Mix 是否可以用于正式训练。`_SUCCESS` 只代表第一项。当前训练准入执行器尚未接通，所有产物的 `eligible_for_training` 必须为 `false`。

## General 标签如何继承

通用域显示为 **General**，配置和数据字段统一写 `general`。一条通用正文的主域为 `primary_domain=["general"]`，执行域为 `processing_domain="general"`，类型可以是 `data_types=["general","synthetic"]`。主域只能有一个。原件是网页并不自动决定主域，执行时以下载端批准的标签为准。

旧名称只在输入边界兼容。程序读取文件或逐条证书后统一域名，按同一名称选取配方、规则和 Eval。原件、签发证书、`trace_l0_labels_json` 以及历史清单保留原值，审计时用相同映射核对。逻辑 L1 保留标签引用，L2 及后续派生数据沿用规范名称。更名不会改变出现 ID 或正文哈希的计算规则。新旧名称同时出现在同一条主域列表时，仍按多主域拒绝。

## 谁填写标签，标签存在哪里

- 贡献者填写来源身份、真实版本、字段映射、`data_types`、`language` 和处理 profile；提交来源、许可及构造依据。
- 执行器生成 `level`、稳定 ID、内容 hash、处理状态和产物依赖。贡献者不能通过手改等级、填一个报告 ID 或设 `eligible_for_training=true` 获得升级。
- **数据集级标签**保存在 artifact manifest 的 `metadata`：描述整个不可变版本采用的政策、模型和上游证据；**逐条标签**保存在 Parquet：描述该记录的来源、正文、得分及归属。两者必须一致。
- 样本、属性、评分、分桶、域映射、排除、错误、决定、lineage 和验收结果表全部用 Parquet。JSON 只承载配置、manifest、覆盖声明及提交控制信息。失败和部分输出保留在独立 attempt，不覆盖正式产物。

| 共用字段 | 定义、取值与填写规则 |
| --- | --- |
| `level` | `L0` 至 `L4` 的处理完成等级，系统生成。独立属性和报告不授予等级。 |
| `level_schema_version` | 等级语义版本，当前 `2.0`；正文与 metadata 一致。 |
| `publication_schema_version` | 提交检查版本，当前 `1.3`，由 Snapshot 写入；检查完整输入 cohort、逐条标签、实际父 manifest、全部 lineage 和每个文件的独立标签。 |
| `artifact_kind` | `corpus` 为分级语料，`attributes` 为记录属性，`report` 为政策/映射/验证表，`handoff` 为无层级的外部交接、curation Pool 引用或逐文档追踪清单；省略时按 `corpus`。 |
| `data_types` | 可多选 `general/code/math/synthetic/long_context/reasoning/agentic/other`。获准的文件级标签可继承到各行，混合文件按已审核的映射或逐条证书读取。 |
| `language` | 语种字符串，如 `zh/en`；未知显式为 `null`，不能猜测。当前配置不是自动语言识别，修改分类规则须版本化。 |
| `eligible_for_training` | 正式训练准入布尔状态，当前只能为 `false`；技术等级高不代表已进入训练。 |
| `artifact_id` / `ArtifactRef` | 产物身份；后者包含身份、相对存储位置和 manifest SHA-256。输入必须是真实可验证引用，不能只在 metadata 写名字。 |

## 每个文件怎样链接自己的标签

**任何层级、任何来源的数据集，都为每个原件或正式分片生成一份独立的 Parquet 标签文件。** 总表只作目录，不能用一张全数据集标签表替代这些独立文件。提交器 `Snapshot.commit` 统一生成并验收，贡献者通过主线保存记录标签和 lineage，不另写一套标签发布逻辑。

例如 `data/part-000000.parquet` 对应 `labels/data/part-000000.parquet`；另一分片 `part-000001.parquet` 有自己的标签文件。L0 原件 `raw/000000-source.jsonl.gz` 对应 `labels/raw/000000-source.jsonl.parquet`，原始格式和字节保持不变。标签路径镜像目标目录，将最后一个扩展名替换为 `.parquet`。

| 层级或表示 | 独立标签的内容与连接规则 |
| --- | --- |
| **L0 原件** | 下载端签发逐文件及逐记录标签，绑定相对路径、原字节大小、SHA、revision、快照、记录定位和证书。主入口只读。 |
| **L1 归一化数据** | 每个分片保存本文件的逐条 `trace_record_id`、来源、locator、内容 hash、类型/语种和实际记录层级，顺序及行数与目标表一致。 |
| **L2 去重去污结果** | 继续逐文件保存 L1 的追踪与来源标签；去重/去污依赖保存在固定产物引用中。L2 不增加质量分数、桶或域，也不保存训练 token。 |
| **L3 正文** | 本文件的基础标签，加实际产生的各路评分、`quality_bucket/cluster_id/domain_id` 等非 payload 列；模型和政策身份仍由本次固定 manifest 与真实报告绑定。 |
| **L3 tokenized** | 每个 tokenized 分片单独生成标签，绑定它自己的 SHA；保留同一文档 ID、来源、评分/域和 `token_count`，沿父引用回到独立 L3 正文。不能把正文文件的标签直接当成 tokenized 文件的标签。 |
| **L4 专项数据** | 本文件的 L3 标签及实际已有的专项标签；专项协议、结果及父版本由 manifest 固定。出现这些标签不等于已经通过专项验收。 |
| **属性和证据表** | `attributes/rejected/errors/decisions/lineage/reports` 的每个分片也独立生成标签；仅有 payload 的报告使用单行文件标签。无分级属性/报告仍无 level，L2 产物中被排除的 L1 记录也仍为 L1。 |

连接有三个层次：**文件用目标路径＋SHA-256 绑定，文件内的记录用稳定 ID 关联，上下游版本用 ArtifactRef＋lineage 连接。** 行序只用于校验同一文件内的完整投影，不能用相同行号连接不同分片或版本。标签不重复存储 `text/input_ids/embedding/source_payload_json/payload_json`；这些内容从绑定的目标文件读取。

每份标签的 Parquet schema metadata 键 `curator_pretrain.core.file_labels` 独立保存所属 `artifact_id/artifact_kind/artifact_level`、表示、目标路径/SHA/字节数/行数及存储定位。即使脱离总目录，也能判断它绑定哪个文件；记录行的 `level` 与所属产物的 `artifact_level` 分别表达记录和产物的状态。

`file_label_index.parquet` 每个目标文件一行，列出目标和独立标签的路径、SHA、行数及模式；历史 L0 另保留 `source_labels.parquet` 总表。历史引用式 L0 的标签写入当时的产物内，记录实际 `raw_object` 定位，不写回或改动外部原件目录。所有新标签与目标进入同一 manifest/文件清单；`inspect` 校验覆盖、SHA、逐条身份/顺序/值，缺失、额外、调换或篡改都拒绝。`trace` 返回 `file_labels` 和 L0 的 `raw_origin.source_file_label` 路径。

改正文、标签或物理分片布局均发布新版本；历史产物不原地补写。这项存储规则不替代任一层级的算法或方法验收。字段完整定义、长文件名处理和写批参数见[逐文件标签契约](FILE_LABELS.md)。

## L0：完全原始数据

**输入**：尚未按本项目 normalize 的原件。外部号称“clean/high quality”的数据也从这里开始。

**数据集标签**：`level=L0`、`source_id`、`revision`、`source_snapshot_id`、`data_types`、`language`、`files`。`source_id` 是来源的稳定语义名称；`revision` 是可核实的来源版本，未知允许 `null`；`source_snapshot_id` 由来源、版本和文件清单指纹生成。`files` 每项包含 `file_order`（从 0 开始的封存顺序）、`name`、`bytes`（字节数）和 `sha256`（原件 SHA-256）。`upstream_level` 仅记录上游自报等级，不授予本项目等级。

L0 保留上游原始格式和字节：JSONL、WARC、Parquet、压缩包等均直接封存，不要求转成 Parquet 或插入项目 ID。项目的逐条追踪从 L1 建立。L0 封存不解析记录，不验证正文列，也不解压原件；归一化、提取和解压属于 L0 → L1 的独立处理。

历史封存模式的 L0 每个原件都有 `labels/raw/<原文件键末扩展名改为parquet>` 独立标签，原件字节保持不变。同时保留 `source_labels.parquet` 总表，`source_label_schema_version=source-file-labels-v1`。两种表均一行对应一个原文件，包含文件顺序/名称/字节数/SHA，以及 `trace_source_id/trace_source_snapshot_id/trace_source_revision`、`level=L0`、`data_types/language`，与 manifest 来源参数和原件 inventory 逐项一致。L1–L4 每个正文、tokenized 或辅助证据分片同样独立链接标签；协议 `file_label_schema_version=file-labels-v1`、总目录与校验见[逐文件标签](FILE_LABELS.md)。这不改变任一层级的验收边界。

`import-l0` 的引用模式另记 `raw_storage=raw-object-v1`、`raw_object_roots`（本次明确授权的规范化绝对根）、`raw_objects`（逐文件的固定相对位置、字节数与SHA）、`l0_import.scope`（完整plan或显式冻结子集）、下载/方法两个独立pin与plan/file证据。它使用manifest schema 2.0；旧复制模式仍是1.0。原文件继续保留在固定位置，Parquet引用表不替代原始字节。全量未完成时不能把已完成子集称为完整来源；verifier持续核对外部原件，细节见[L0接入规范](AUTOMATION.md#已下载原件显式接入不再次复制)。

当前归一化接线支持 Parquet、JSONL/NDJSON、JSON、HTML/text、WARC/ARC、gzip/bz2/xz/zstd 与 ZIP/TAR，使用原生 NeMo 读写/提取及定位薄适配。`.json` 默认仍按 JSON Lines；对象/数组整文件模式须显式选择。来源转换和文件子集还必须匹配[完整配方](SOURCE_RECIPES.md)；未知格式或尚未支持来源仅封存 L0。既有辅助 binary 归档不改标上游原件。

**提交检查**：封存文件集合与 inventory 完全一致；每文件字节数和 SHA-256 一致；来源快照身份与来源、版本及清单绑定；输出位于仓库外且不可覆盖。失败停在未提交 attempt，不生成 L0。

**旧图**　**下一步参数**：字段映射和 normalize 的全部定义见 [PARAMETERS.md](PARAMETERS.md#l0--l1normalize)。`run --until ingest` 只封存；`--from-l0 <id> --until normalize` 从同一原件生成独立 L1。

<a id="l1来源构造domain-清洗源内-exact-和排序后的正文"></a>
## 旧版物理 L1 的兼容验收

**旧图**　**输入**：实际消费的 L0；修改 Cleaner 可以从冻结 L1 分叉。Normalize 默认包含源内 exact，源内 exact 不等于固定参考 Pool 下的跨源 dedup。

**数据集标签**：`level=L1`、`normalization_status=completed`；来源、profile 名称/版本、有效参数及 SHA-256 随本次操作记录。单独运行清洗或 dedup，不得标成 L2。

| 逐条 Parquet 字段 | 定义与规则 |
| --- | --- |
| `trace_record_id` | 原始 `source_snapshot_id` 与记录 locator 的 SHA-256；单条改写保持该业务 ID，split/merge 须另建 ID 和父子关系。不同原始位置的相同正文具有不同业务 ID。 |
| `trace_source_snapshot_id` / `trace_source_id` | 实际原始快照与语义来源；必须可沿消费的输入 DAG 回到 L0。 |
| `trace_source_locator` | JSON 字符串定位对象：包含原文件顺序、文件名；普通 Parquet 记录 row group/组内行，普通 JSONL 记录物理行和原字节起点。压缩/容器另标 decoded_leaf、成员名/序号、raw_record_sha256 和 Reader policy SHA；该偏移不等于原压缩文件偏移。发布按封存原件和政策重放，物理空行不重编号。 |
| `trace_reader_policy_sha256` | 实际原始Reader完整有效政策的SHA-256；包括plain Parquet/JSONL，不只压缩locator。发布重放使用该版本，不能由清洗组件改写。 |
| `source_id` / `trace_source_record_id` | 沿用 Marin normalize 的文档原 ID；按来源构造后的 id_field 取值，前者保留值类型，后者保存字符串。某些来源转换会先生成文档 ID；L0 原始字段仍在 payload/原件。逐条的 source_id 不是来源名称，来源名称用 trace_source_id。 |
| `trace_source_revision` | 实际来源版本；未知允许空值，不用于替代项目业务 ID。 |
| `text` | 本版本实际保存的非空正文。改写产生新产物，原正文继续保留。 |
| `id` / `trace_content_hash` | 实际 UTF-8 正文的 XXH3-128 内容 ID；相同内容一致，改写后重算；与业务记录 ID 不同。 |
| `source_payload_json` | 原始记录的辅助可读载荷；不能代替 L0 原始字节。原始异构质量/域字段保留在这里，不直接继承为本项目结果。 |
| `level` / `level_schema_version` / `data_types` / `language` | 本条等级、语义版本、实际内容类型与语种；含义见共用字段。 |
| `trace_processing_profile` / `trace_processing_profile_sha256` | 所用具名处理政策及其有效语义指纹；记录来源例外的依据。 |
| `trace_keep_fuzzy_duplicates` | profile 的 fuzzy 保留选择；`true` 不豁免检测、exact 和 eval 去污。 |
| `sublabels` / `sublabel_evidence` | 原始元数据的标准化子标签及来源证据；缺失时按所选 profile 用路径/代码块规则补标，无法识别保留 unknown。允许多标签，不作为 L3 的质量评分或语义域。 |
| `sublabel_schema_version` / `trace_sublabel_profile` / `trace_sublabel_policy_sha256` | 子标签协议、实际选择的 profile 和完整政策指纹；有效参数与规则见 [SUBLABELS](SUBLABELS.md)。随记录进入逐文件旁表，L2 及后续保留，不改写历史产物。 |

**提交检查**：业务 ID 全局唯一、追踪字段非空、来源快照真实存在于输入祖先；locator 与原始文件及行范围一致；当前正文非空且内容 hash 正确；等级与 manifest 一致。删除和错误必须保存完整记录、原因与 lineage。真正空输入及实验清洗的空结果也显式物化，保留原始依赖；非空原始来源在 normalize 中全部缺正文/空白时，按 Marin 失败，不发布 L1。

逐条 `data_types/language/trace_source_revision` 必须和所引用 L0 的来源标签一致。改变来源标签先发布新 L0 标签版本，再处理；不能只改 L1/L2 的几列。上游自带 `quality_score/domain/cluster` 和项目状态同名字段留在 `source_payload_json` 与原件中，不作为本项目结果继承。

`decisions` 的 `parent_artifact_id/parent_manifest_sha256` 标识它判断的输入正文版本；`decision=keep/reject` 和非空 `reason_code` 表示结果。`lineage` 每条同时绑定 `input_artifact_id/input_manifest_sha256/input_record_id`、当前 `application_id/output_artifact_id/output_record_id` 和 `output_role`。正文、排除、错误、决定各通道不能漏掉边。

标签的 `level` 描述该行已经完成的处理：normalize 前被排除的记录仍为 L0；L2 发布时，保留正文为 L2，污染排除和 decision 描述的输入仍为 L1。不能把整个目录中的所有证据行一律标成输出等级。`trace` 会显示到 L0 原文件、SHA、locator 与文件标签表的链接。

**停留规则**：只做 normalize、正文清洗、跨源 exact/fuzzy 或 substring 后，均停在 L1。新 normalize 从同一 L0 得到 L1-A/B；新 Cleaner 从同一封存 L0 独立生成两个已排序 L1；不能用候选方法名称代替新版本。

**旧图**　来源正文构造在非空、内容 ID 与源内 exact 前执行。L1 操作记录完整 source_recipe/name/version/SHA、实际 NeMo source_prepare 组件和有效 profile；原始 payload 不被构造结果覆盖。坏 JSON/解码、来源函数异常或缺片保留失败证据并阻止 L1，不能只发布其余成功记录。正常的来源政策排除则保存 rejected、原因及位置。

**旧图**　正文 map 的诊断快照使用 `processing_role=record_map`、`map_parent_artifact_id` 和 `selection_status=pending`：分别标识一对一变换、真实输入和待保留/排除的状态。它保留同一完整输入集合及原始定位，允许 Cleaner 暂时把正文改成空字符串，以便下一步保存完整 rejected，不能因提前提交检查而中断整批；内容 hash 仍须正确。这类快照不接受为 `--from-l1` 或参考 Pool。只有最终 selection 后的 `selection_status=completed` 结果可作为清洗贡献交付；null 正文仍是组件契约错误。它不构成新的数据层级，始终不能跳到 L2。

可选的逐条 `trace_rule_score_<i>/trace_rule_pass_<i>/trace_rule_decision` 是规则清洗统计与保留证据，不是 L3 模型质量评分；完整字段、scope、默认值与陷阱见[首次贡献指南](START_HERE.md)及[参数表](PARAMETERS.md#可选-rule-based-过滤原生-nemo-规则)。原始来源自带 `trace_*` 不作为项目可信字段提升，原值保留在 payload 和 L0。

### 两次 Exact 与两种排序

L0→L1 内的 Source-local Exact 面向同一来源的全部输入；`dedup_mode=none` 只跳过这一步。Normalize 按内容 ID 路由/排序，原始文件与输出分片不要求一一对应。跨来源 Global Exact 则在固定候选＋参考 Pool 下，先按显式来源优先级，其余按来源名，再按冻结分片、行号和记录 ID 的顺序选择相同正文的代表。`id` 是内容哈希，`trace_record_id` 区分具体副本；关联不能只靠内容 ID。

[三分支诊断](POOL_EVAL.md#单独生成-exactfuzzy-和去污属性) 在 `build.attributes` 汇合属性。诊断输出保留 `level=L1` 和 `diagnostic_only=true`，不可作为正式历史成员或训练输入。

Exact/Fuzzy 属性、逐文件标签 sidecar、rejected/decisions/lineage 是不同产物。算法属性标记不等于已删除；去重筛选结果仍为 L1，固定实际 eval 下完成去污并验收才是 L2。主图见 [SVG](assets/main-pipeline.svg)，实现和规模边界见 [SCALING](SCALING.md)。

## L2：冻结比较范围与实际生效的公共及专项 Eval

首次建池只引用候选 L1，增量另存历史 ArtifactRef。`dedup_comparison_pool_artifact_id` 和域清单共同标识此次验收。部分 Eval 输出标记 `diagnostic_only` 并留在 L1。[逐域验收](POOL_EVAL.md)。

**输入**：候选 L1 与明确的冻结的比较 Pool，并有正式 sealed Eval Manifest。参考 Pool 必须是实际消费的、未评分的 L1/L2。主线输出是本轮候选与参考的处理后新并集，旧 Pool 不覆盖。

**L2 无评分、无聚类。** 正文表不能包含本项目 `quality_score/quality_bucket/domain_id/cluster_id/embedding`；中间评分和聚类结果只能另存为未分级属性。

| 数据集级字段 | 定义与必须值 |
| --- | --- |
| `normalization_status` | `completed`，继承已归一化的事实。 |
| `deduplication_status` / `decontamination_status` | 都为 `completed`；去重后等待 eval 不是完成。 |
| `quality_scoring_status` / `clustering_status` | 都为 `not_run`。 |
| `dedup_reference_pool_artifact_id` | 本轮实际原数据集参考 Pool，不是仅本次新增来源。 |
| `dedup_evidence_artifact_id` | 本轮包含 exact/fuzzy 检测和最终保留决定的真实检测产物。 |
| `dedup_result_artifact_id` | 上述检测对应的保留结果，完整保留 rejected 与逐条 decisions。 |
| `decontamination_evidence_artifact_id` | 实际消费该 dedup 结果的污染检测产物，保存逐条 `trace_decon_result` 和封存 eval 文件。 |
| `evaluation_manifest_sha256` | 本轮完整 Eval Manifest 的 64 位小写 SHA-256；不是联合目录的 SHA-256。 |
| `eval_catalog_sha256` | 覆盖要求目录的指纹；标识需要保护哪些评测及范围，不能代替实际数据。 |

去污检测依赖还须直接包含 `df_normalized_source_artifact_ids`：每来源一个真实、清洗前冻结的 normalized 视图，metadata 与有效参数一致。L2 再核验这些消费引用；清洗或去重后文本不能作为 DF 原样本的替代。

逐条继承 L1 全部追踪、正文和类型标签。去重属性、污染命中、公共特征 DF、完整 rejected、decisions 和 lineage 随对应产物保存；`trace_decon_result.contaminated` 是明确布尔判定，相关特征与 eval 索引用于解释命中。检测属性不构成 quality score。

**提交检查**：真实解析、验证并沿输入依赖消费上述产物；dedup 的保留、排除和决定覆盖完整输入，保留集合与检测决定一致；去污消费同一 dedup 结果，逐条有判定；L2 恰好为未污染集合，正文与来源不变。重新校验本次运行封存的原始 manifest/catalog 字节、生效范围与必需/尽力状态声明、实际 eval Parquet、唯一 eval ID、记录数和 coverage report；不依赖外部原始路径之后仍可访问。

**当前状态**：用户提供的联合目录已接入；实际材料在[团队 eval 目录](EVAL_BENCH.md)准备，完整范围的物化与封存尚未完成。各域分别等待实际保护范围齐备。合成 contract fixture 只验证边界，不是正式 eval 验收。未来更新 eval 或参考 Pool 时生成新 L2，旧版本继续保留其旧范围身份。

## L3：同一 L2 的评分与聚类完整合并

**准备属性**：正文 L2 不改写。评分结果用 `artifact_kind=attributes, attribute_kind=quality`；域结果用 `attribute_kind=domains`。两者均有 `input_level=L2, target_level=L3, l2_parent_artifact_id`，且不写 `level`。`processing_state=partial` 可以保存子集；只有覆盖同一完整 L2 的属性才可以写 `completed` 并用于 L3 合并。

逐文档域/索引追踪清单另用 `artifact_kind=handoff`，其 Parquet 控制表不授予层级，也不能替代上述属性与政策报告。来源拆分 view 必须逐条保持父记录、原层级和完整一对一 lineage；外部文件不能靠交接批准提前成为 L2。接口边界见[逐文档溯源](DOMAIN_INDEX_PROVENANCE.md)和 README 的外部交接说明。

**数据集级标签**：继承 L2 去重/去污证据，增加 `l2_parent_artifact_id`、`quality_attributes_artifact_id`、`domain_attributes_artifact_id`；评分与聚类状态同时为 `completed`。`quality_policy_artifact_id` 指向真实质量政策报告；`domain_mapping_artifact_id` 指向真实的细簇→20 域映射报告。它们必须在实际输入依赖中，不能只是手填字符串。

| L3 正文逐条标签 | 定义、取值与选择规则 |
| --- | --- |
| 每路原始评分，如 `quality_score` | 有限实数，缺失/NaN/Inf 拒绝；多模型保留各自 `score_field`。没有通用的 1–5 范围，不比较不同模型未经校准的原始数值。模型身份和分数方向固定在政策中。 |
| `quality_bucket` | 非负整数桶号；K 个 percentile 切点产生 `0…K` 共 K+1 桶。默认切点 5、10、…、95，故为 `0…19`。切点由冻结参考 Pool 的真实 Qwen token 加权分布拟合；等于切点进入高侧。新数据复用已发布切点，不按新来源重新计算。 |
| `cluster_id` | 合并前细簇的整数编号，范围 `[0, fine_clusters)`；默认计划 5000 个细簇。它不等于最终 domain。 |
| `domain_id` | 固定映射中的字符串身份，例如 `domain_00`；映射全体必须恰好覆盖 20 个 domain。某一个小数据集不必包含全部 20 域；不能为了凑齐数量造样本。 |
| 来源、类型、语种与正文 | 继承同一 L2 的记录身份、正文、内容 hash、定位、`data_types/language`；语义域不能覆盖来源和类型标签。 |

例如，`data_types=["code","reasoning"]` 表示内容性质，`language="en"` 表示语种，`cluster_id=173` 表示细簇，`domain_id="domain_04"` 表示映射后的语义域，`quality_bucket=18` 表示该质量政策下较高分桶；它们互不替代。这里的编号仅为标签例子，不预设第 4 域一定是代码。

**政策报告**：`artifact_kind=report`，`report_schema_version=1.0`，质量报告的 `report_type=quality_policy`，域映射为 `domain_mapping`，均不授予 level。`subject_artifact_ids` 列出实际消费的冻结数据身份。

- 质量政策的 `scorers` 每项定义 `model_id/model_revision`、原始 `score_field`、`score_direction=higher_is_better`（该分数越高表示质量越高）和 `percentile_policy`。原模型分数方向相反时，Adapter 必须显式转换并在策略中记录定义，不能沿用相反方向分桶。后者的 `thresholds` 是冻结实数切点，`percentiles` 是 `(0,100)` 严格递增位置，`reference_artifact_id` 是消费的 L2 参考语料，`scoring_profile_sha256` 固定模型/输入视图，`tokenizer_id/revision` 固定 Qwen 计数资产，`tie_policy=upper`。单模型 `bucket_aggregation=single`，多模型为 `max`，先各自分桶再取最大桶，不能直接取原始分数最大值。
- 域报告的 `domain_ids` 明确 20 个合法字符串，`fine_clusters` 定义细簇数量；`reports` Parquet 的每行 `cluster_id/domain_id` 完整定义映射。`embedding_model_id/revision` 固定 encoder，`mapping_version` 固定映射版本，`method=marin_spherical_kmeans_cosine_average_linkage`，`clustering_parameters` 保存完整有效参数，定义见 README 域构建参考。不是仅写“Marin”就算完成。

**合并检查**：质量属性、域属性和 L3 正文的业务 ID 集合都等于同一 L2；不能静默 inner join 丢掉失败记录。重新按政策计算 bucket，核对每路原始分数；核对 cluster→domain 映射及范围；正文、来源与类型保持不变。缺任一完整属性、非法域或桶号即拒绝 L3，原 L2 不变。

**当前状态**：percentile 数学、属性/政策产物和提交检查已有；实际模型评分、Marin 域构建及 L3 join 的 NeMo 执行器待接。不能把接口契约说成已经产出过 L3。基线使用 Nemotron-CC 或 CLIMB 评分、percentile 分桶，不加入 Marin teacher/绝对分桶或 Olmix。

### L3 分成正文版和 Qwen tokenized 版

| 表示 | 必须保留 | 额外标签与检查 |
| --- | --- | --- |
| `representation=text` | 完整正文、全部追踪、每路原始分数、桶、细簇与域 | 无训练 `input_ids`；联合 L3 的标准正文父版本。 |
| `representation=tokenized` | 同一批记录、原始定位、hash、语种/类型、每路评分、桶、细簇与域 | 增加整数列表 `input_ids` 和整数 `token_count`；后者等于完整列表长度。正文仍在独立父产物，不能删除。 |

Tokenized metadata 的 `text_parent_artifact_id` 必须指向实际消费且通过当前检查的同级正文产物；全部质量/域及上游证据继承。`tokenizer_id` 为 Qwen 资产身份，`tokenizer_revision` 为固定版本，`tokenizer_assets_sha256` 为资产清单指纹；`add_special_tokens` 和 `append_eod` 为实际布尔开关，开启末尾 EOD 时每条末 token 必须等于声明的 `eod_token_id`。Qwen ID 不能假定 uint16 足够，当前检查 uint32 范围。

分词本身不改变 level；L2 不能直接发布训练 token 表。质量统计前允许临时 Qwen 编码取得长度属性，但不保存训练 `input_ids`。分类器/encoder 内部 tokenizer 仍随 checkpoint 配套，不强行替换其内部词表。Packing、有效 loss token 计数与 Megatron 缓存是后续独立边界。

## L4：专项高质量数据

**输入**：已通过全部 L3 正文检查、实际经过专项实验的冻结 cohort。新生成、改写或筛选出的内容仍应从相应原始/派生路径完成上游门槛，不能把旧文本的报告挪给新正文。

**数据集标签**：继承 L3 全部处理证据；`l3_parent_artifact_id` 是本次受验 L3；`specialized_validation_status=passed`，`specialized_validation_artifact_id` 指向实际消费的 `validation_result` 报告。Metadata 和每条记录的 `data_types` 都至少包含 `synthetic/long_context/reasoning/agentic` 中一种；这些类型在 L0–L3 也可以出现，类型标签本身不授予 L4。

**专项报告**：`validation_kind=specialized_data`；`subject_artifact_ids` 必须覆盖本次冻结 L3，eval SHA 与 L3 一致。报告消费 `validation_protocol_artifact_id` 对应的 sealed 协议，不能用 `draft/not_run/eval_pending/failed` 报告升级。

**协议参数及定义**：`protocol_status` 为 `draft` 或 `sealed`；`seeds` 是预先固定、至少两个不同整数种子；`effective_token_budget` 是每次实际参与 loss 的正整数 token 预算；`base_checkpoint_id/revision` 与 `qwen_tokenizer_id/revision` 固定共同起点和 token 口径。`reports` 表中的 `metric_id` 标识指标，`criterion_role=target_gain/regression_guardrail` 区分目标收益与退化边界，`operator=>=/<=` 定义接受方向，`threshold` 是有限实数界限，`unit` 定义量纲，例如百分点、loss 差值或比例。必须同时预注册目标与退化约束；实际数值等 eval 与实验协议确定后填写，当前不编造默认收益。

结果表 `row_type=check` 记录每个必需 `check_id/status`；`row_type=metric` 记录每个指标×seed 的 `observed` 有限实数与 `unit`。提交器核对必需检查、完整 seed 覆盖、协议/数据/eval 一致性，并重新计算阈值是否通过。它不代替真正的模型训练、指标计算与人工证据审查；正式执行器仍待接，不能用手写数字宣称模型验收通过。

**发布检查**：真实解析通过报告及其协议；专项报告确实对应当前 L3；升级时正文、记录集合、分数、桶、域、来源不变。改变内容或抽取子集先形成新的受验 cohort 并复验，不能复用旧报告升级。L4 tokenized 只能从已通过的 L4 正文派生并继承同一专项证据。

## 方法验证支线与最终发布

新数据和新方法是不同贡献：前者必须完整经过主线 ①②③；后者冻结相同 L0/L1、背景 Pool、eval 和其他政策，分别产出 A/B。方法支线也完整走 dedup、decontam、同一 scorer/percentile/domain 策略，再做相同 Base、预算和 seed 的配对 Proxy/CPT。更换 scorer、聚类或 Data Mix 结构需另开对应组件实验；单独的 CPU contract pass 不授予方法发布资格。

`validation-plan --kind <kind>` 只列验收要求，不执行检查、不创建通过报告。`validation.py::CHECKS` 列出各组件必须验证的项目；`specialized_data` 补充专项类型/来源、任务正确性、分层覆盖、预注册、配对训练、非退化和换 seed。

| 边界 | 已实现的检查/接口 | 仍待完成的运行证据 |
| --- | --- | --- |
| L0/L1 | 原始格式 L0、来源配方和格式 Adapter、定位/hash、Parquet L1、不可变提交和追踪 | 各来源真实语料/默认 CUDA exact 验证；未支持来源和多分片执行见[对照表](MARIN_SOURCE_INVENTORY.md)与[规模说明](SCALING.md)。无需 L0 Parquet 包装。 |
| L2 | 原生 NeMo 去重/去污接线，真实依赖与封存 eval 检查 | Linux/Ray/GPU 集成；正式 eval 物化；生产大簇拆分/分批 |
| L3 正文 | 完整 cohort、政策/映射报告、分数/桶/域一致性检查 | 模型评分、20 域及 join 执行器、对应 Proxy 实验 |
| L3 tokenized | 同级父文本、标签继承、token 数和 EOD 检查 | 固定 Qwen 资产、实际 tokenizer Stage、训练格式往返 |
| L4 | 对应 cohort/protocol/result 的专项升级检查 | 专项实际实验、定量标准及通过报告 |
| Pool/Mix 准入 | 明确关闭手动 `eligible_for_training=true` | CLIMB 训练/评测/Predictor 接线、实际入池决策和训练包发布 |

**旧图**　旧产物不可覆盖或补写 `_SUCCESS`。Normalize 最终结果另以 `processing_role=normalization_order`、`normalization_parent_artifact_id` 标识排序父版本；提交器核对同一完整记录集合和单片 ID 顺序。`normalization_order_status=pending/completed` 区分未完成与已完成排序；只有 completed 才是主线最终 normalize 输出。Exact/fuzzy/decontam 检测后尚未选择的诊断快照使用 `selection_status=pending`；这些中间状态均不能从 `--from-l1` 或参考 Pool 接入。

L0 标签的读取可按文件、行位置连续预取。同一位置的唯一性和来源核对仍逐条执行。L2 的发布检查可复用同一份不可变投影内已经核实的身份顺序，带历史参考、字段不同或包含被排除记录时继续核对相应映射。独立 `audit` 会重新读取文件和标签字节。[逐文件标签与核验](FILE_LABELS.md)

**旧图**　当前 `publication_schema_version=1.3` 独立于层级语义 `2.0`。L0–L2 采用分批/磁盘索引完成全量身份、标签、保留/排除、decision 与 lineage 检查；所有层级还检查每个文件的独立标签。这不是抽样验收。旧 L0 原件仍可只读引用；缺少当前发布检查的旧 L1/L2 不得直接充当固定输入。保留旧版本，显式重跑或完成可审查迁移后发布新产物，不改写旧 manifest。

实现位置：[contracts.py](curator_pretrain/core/contracts.py) 定义状态及引用字段，[artifacts.py](curator_pretrain/core/artifacts.py) 负责提交，[boundaries.py](curator_pretrain/core/boundaries.py) 核对真实依赖与逐条结果，[reports.py](curator_pretrain/core/reports.py) 核对政策/映射/协议/结果，[eval_catalog.py](curator_pretrain/registry/eval_catalog.py) 核对完整 eval 覆盖。所有检查都是输入明确的通用接口，不按数据集文件名增加算法分支。
