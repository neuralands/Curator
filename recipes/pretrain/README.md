# 预训练语料贡献指南

**[首次运行](START_HERE.md) · [Test 与 Product](PIPELINES.md) · [六域开发](DOMAIN_RECIPES.md) · [结构与职责](REPOSITORY_DESIGN.md) · [第七版验收](V7_CHECKLIST.md)**

![L0 到单域报告及全局发布](assets/main-pipeline.svg)

## 开始前：管线、运行条件与执行边界

| 你要解决的问题 | 从哪份模板开始 | 如何判断结果 |
| --- | --- | --- |
| 我的域规则是否误删或漏检 | [Domain Test](configs/pipelines/domain_test.json) | 一个主域下，Domain Exact 覆盖源内和同域跨来源，Domain Fuzzy 独立建图。只给拟处置报告，不接受 Pool、Eval 或发布参数 |
| 跨域代表、历史参考与评测保护是否正确 | [Product](configs/pipelines/product.json) | Global Exact、Global Fuzzy、Global Decontamination 从同一清洗结果并行。默认 `diagnostic`，报告缺口和冲突 |
| 可以交付正式 L2 吗 | 同一 Product 图申请 `release` | 需要完整证书、冻结范围、实物 Eval、逐对核验、无未决问题及审批。L2 不含评分、聚类和训练 token |

**Domain Test 和 Product 均默认使用 DuckDB**（`candidate_backend=duckdb`）。在个人配置顶层写 `"candidate_backend": "cudf"` 可做诊断对照。数据量增大时，cuDF 可能凭并行归约和批量关联获得优势，实际收益取决于显存、传输成本和算子覆盖。 当前 cuDF 对照有单 worker 和批量限制，超窗的关系计算回到 DuckDB。正式 Product 只接收 DuckDB。两种方案均需要 [NeMo GPU 环境](ENVIRONMENT.md)。请先核对[适用窗口和验收方法](SCALING.md)，旧任务按[迁移说明](COMPATIBILITY.md)回放。

<a id="contribution-locations"></a>

## 先找贡献入口：配置和代码改在哪里

| 贡献内容 | 第一个文件 | 要交付的结果 |
| --- | --- | --- |
| [新数据](#data-contributors) | [来源配方](SOURCE_RECIPES.md) 和所选入口模板 | 原件与标签证书引用、有效配置、逐记录审计与范围报告 |
| [同一 L0 的新清洗方法](#路线-b从同一个-l0-贡献清洗方法与候选数据) | [六域参数与接口](DOMAIN_RECIPES.md) | 新旧版本的正文、拒绝、拟删、保护和恢复差异 |
| [组件](#component-contributors) | [组件接口](#component-interfaces)、[执行结构](REPOSITORY_DESIGN.md) | 输入输出、版本、调用位置、边界与实际接线证据 |
| [本域负责人声明](DOMAIN_DECLARATIONS.md) | [本域登记项](configs/labels/domain-owner-approvals.json) 和 Data 交付的 L0 证书 | 固定原件或子集、负责人、用途、两条标签证据及可核验的摘要 |
| [追踪与标签](LAYERS.md) | [逐文件契约](FILE_LABELS.md) | 查到父版本、原位、标签证书和排除理由 |
| [Infra](#infra-contributors) | [执行预算与验收](SCALING.md) | 同语义下的资源和耗时对照、恢复与一致性 |

<a id="data-contributors"></a>

## 第一类贡献：从 L0 开始贡献数据与派生结果

### 路线 A：贡献一个新数据集

#### A1. 准备输入文件与来源说明

从下载端已封存的原件开始，按原格式只读接入。已有证书的输入无需重新封存。L0 可以是 Parquet、JSONL、WARC 或压缩原件。先确认 [Reader 支持范围](parameters/01-normalize.md)。对于已有完整正文的来源，最简单的三列如下。

| 列名 | 类型 | 含义与示例 |
| --- | --- | --- |
| `id` | string | 来源提供的原始身份，如 `doc-001` |
| `body` | string | 原始正文，如“这里是正文。” |
| `url` | string，可空 | 来源附加信息，如原文地址 |

L0 不要求正文列，也不因归档而删除字段或解压原件。normalize 时再用后面的字段映射指定正文与原 ID；原始文件作为 L0 输入快照保留，归一化产生独立的 Parquet L1，正文改写同样另存派生结果。

提交来源时，还需提供获取地址、真实版本依据、许可或使用限制、预期语种、数据类型、文件数量和体量。这些来源说明随贡献报告保存；不要把当前配置未定义的字段直接塞进 `sources`，配置会拒绝未知字段。

项目CLI接收已准备好的原件；CC网络下载继续复用NeMo下载recipe。这里不隐式下载、替换或迁移已有集群原件。

#### A2. 填写配置并在这里决定标签

复制所选模板到个人目录，命名为 `run.json`。保留 `extends=shared-v2`，按下表替换示例值。运行模板、域策略和来源身份分开维护。

| 要填写或检查的字段 | 判定方法 |
| --- | --- |
| `tracking_root` | 个人可写的跟踪根目录，与源码和原件目录分开。不同试验独立保存 |
| `sources[].source_id`、`revision` | 稳定来源键和真实上游版本，不可通过重命名套用其他来源例外 |
| `files`、`input_root` | 实际文件及用于定位相对名的根目录，保持快照内顺序、字节和 SHA-256 |
| `l0_labels` | 引用下载端的 [标签交付物](L0_L2.md)。逐条证书按原位检查，获准的文件继承按文件或映射检查，证书对不上时回下载端修复 |
| `primary_domain` | 由证书继承，每条有效正文恰好一个主域。同文件可以混域。使用 `general`、`math`、`code`、`reasoning`、`agentic`、`long_context`。历史 `web` 在读取时映射为 `general` |
| `processing_domain`、`domain_recipe` | 选择注册的处理域和配方版本。不能替代原始记录主域。Test 另选唯一 `test_domain`，合法域外记录计入 `out_of_scope` |
| `data_types`、`language`、`sublabels` | 内容标签可多选，如 `["math","reasoning"]`，语言按真实来源填写。保留[来源子标签与证据](SUBLABELS.md)。这些字段不决定主域、质量分或语义聚类 |
| `source_recipe`、`text_field`、`id_field` | 完整正文可指定 `body` 与 `id`。题答、会话、工具轨迹和仓库要选对应的来源构造协议 |
| `reader`、`processing_profile` | 只覆盖对应格式解码或来源政策的实际差异，附参数定义和原因。完整说明见[参数指南](PARAMETERS.md) |

**层级由系统按完成情况记录。** L0 保留原件和标签引用。L1 是逻辑出现项清单，正文与标签的正式读写均为 0 字节。L2 是通过全局去重、去污和审核的 Parquet 数据。L3 还需评分与聚类，分别保留正文和 Qwen 分词版；L4 还需专项验收。详见 [L0–L4 标签与链接规则](LAYERS.md)。

#### A3. 选择来源与域规则

- 已有正文直接使用。Math 分列需先构造题答，按来源检查有效性字段；只有声明该规则的来源才检查。Code 按来源确定一条记录代表文件还是仓库。Agentic 保留消息顺序、工具调用和返回关联。遇到未知结构时停止，按[来源适配规范](SOURCE_RECIPES.md)补接线，不能将结构体直接转换成字符串。
- 从对应[域包](DOMAIN_RECIPES.md)继承 Normalize 和规则清洗，记录拒绝与错误。清洗完成后生成最终内容版本，保留全部有效出现项。候选生成不预先删除源内重复。
- Product 还要确认初始或增量比较范围、来源优先级和[实际 Eval 封存](POOL_EVAL.md)。目录清单只描述期望覆盖。缺失材料时只交诊断结果。

**由负责人选择本域数据时**　缺少上游领域声明，可以走[负责人声明](DOMAIN_DECLARATIONS.md)。由 Data 重新签发适用的 L0 标签和证书。Test 和 Product 使用同一准入检查，诊断授权不能用于正式发布。

#### A4. 执行与恢复

从[单域 Test](configs/pipelines/domain_test.json) 或 [全局 Product](configs/pipelines/product.json) 复制个人 `run.json`，在独立的运行目录执行。模板预填的域和输入路径仅作示例。切换域时按[来源与测试域的绑定](DOMAIN_RECIPES.md#domain-binding)核对所有字段。

```sh
curator-pretrain domain-plan --config run.json
curator-pretrain plan --config run.json
curator-pretrain preflight --config run.json
```

前两步核对来源路由、`candidate_backend`、`verifiers`、`branches`、`membership` 和 `operators`。若声明了外部证书或清单，规划时也要能读取。`preflight --static-only` 仍检查输入文件，不能用占位路径通过。普通预检检查 `errors`，Test 和诊断的 `can_start_formal_run=false` 属于预期。

预检通过后，在个人目录为本轮保留独立结果文件。下例的 `result.json` 由 shell 创建，重复执行请换新文件名。按[运行与恢复](AUTOMATION.md)判断能否复用原运行 ID。

```sh
curator-pretrain run --config run.json > result.json
```

<a id="review-results"></a>

#### A5. 检查结果与追溯

先记录退出码、标准错误和返回的 `pipeline_run_id`。产物位于配置的 `tracking_root` 下，按 `completed_artifacts` 中相应引用的 `relative_path` 定位。用 `inspect` 读取清单，沿 `inputs` 查父产物。

| 你在检查什么 | 从哪里开始 | 必须核对 |
| --- | --- | --- |
| [单域 Test](curator_pretrain/orchestration/domain_test/README.md) | `diagnostic` 引用下的 `df-assets/summary.parquet` 和 `preview.parquet` | 按 `rid` 与正文版本检查拟删、代表和待复核，另查域外和排除表。样例不能代替全量核对 |
| [Product 诊断](curator_pretrain/orchestration/product/README.md) | `diagnostic` 引用及父项，检查 `uncovered_scopes` 和 `counts` | 缺失保护范围或未决项须单列。跨域核验检查拟删成员的域及代表是否有效 |
| 正式 Product | `status=completed`、`formal_l2_satisfied=true` 和 `completed_artifacts.l2` | 查发布清单、覆盖、逐文件标签与血缘，再独立核验审批和证据。训练准入另行判定 |

退出码 0 也可能只完成诊断。`trace` 用于标准记录通道，`df-assets` 中的 `rid` 按[报告查询方法](AUTOMATION.md#report-lookup)查。按[文件标签协议](FILE_LABELS.md)核对实体分片、父子关系和证书。强审使用 Python 接口 `ArtifactStore.audit(ref)`。

#### A6. 验证与提交

提交固定输入及标签摘要、策略、处理代码版本、留存与排除计数、代表和直接对证据、异常回放、恢复结果及缺口。Test 输出只作为方法证据。Product 对照应用于全部适用成员；仅在 [Product 发布要求](curator_pretrain/orchestration/product/README.md) 满足时提交 L2。后续训练准入另行决定。

<a id="路线-b从同一个-l1-贡献新的清洗方法与候选数据"></a>

### 路线 B：从同一个 L0 贡献清洗方法与候选数据

1. 冻结同一 L0、来源版本、标签、作用域、后端和资源。复制基线配方，候选只修改一个域规则或核验参数。分别保存输出，不在旧快照追加。
2. 两组先跑同域 Test。逐 ID 比较正文差异、保留、拒绝、直接核验与缺证据例。确定差异来自构造、清洗、候选召回还是核验。
3. 两组再以相同参考和保护政策跑 Product 诊断，核查跨域代表、污染、保护范围、DF 样本和未决项。影响训练语料的变化按后续要求进行等预算配对 Proxy 或短 CPT。
4. 通过后发布新配方、参数定义和验收依据，再按正式入口生成新版本。未过的候选保留诊断，不得与基线混用。

<a id="component-contributors"></a>

## 第二类贡献：新增或替换组件

### C1. 选择扩展位置

| 改动 | 代码入口 | 复查范围 |
| --- | --- | --- |
| 域差异 | [域包与扩展钩子](DOMAIN_RECIPES.md) | 在同一 L0 上核对本域 Test，再用 Product 检查跨域拟删方向 |
| 入口、分支、终点或权限 | [domain_test](curator_pretrain/orchestration/domain_test/) 或 [product](curator_pretrain/orchestration/product/) 的计划与验收 | 保持模式隔离，检查另一入口的计划和拒绝行为 |
| 共用执行与资源 | [streaming](curator_pretrain/streaming/) 和 [infra](curator_pretrain/infra/) | 两种计划都需验证，核对实际算子、回退、输出和恢复 |
| 证书、标签、产物 | [registry](curator_pretrain/registry/) 和 [core](curator_pretrain/core/) | 完整性、原位、父引用及损坏时拒绝，见[标签契约](FILE_LABELS.md) |

域组件只实现 [Normalize、Rule-based Clean、Fuzzy Verification](DOMAIN_RECIPES.md)。新格式或来源结构进入[来源协议](SOURCE_RECIPES.md)。两套入口引用同一底层实现。调度或公共算法修改须注明两种模式怎样接入，不能直接在域包里改候选空间、发布权或评测材料。

### C2. 先定义接口和全部有效参数

每个新组件的使用说明至少定义：输入产物及前置状态、必需列、输出列及单位、正文是否改变、ID 是否改变、排除和错误行为、有效参数、资源需求、模型／tokenizer 版本，以及验证入口。

参数说明采用以下标准：

- 标识参数作用的对象，给出类型、单位或取值域。
- 说明默认值来自参考实现、项目约束还是待验证的实验起点。
- 说明改变该参数影响的是数据语义、近似覆盖率、数值结果还是执行资源。
- 公式出现的每个符号，在上下文定义；不同算法中的同名 `ngram_size` 分别说明特征单位。
- 运行记录保存实际生效值，包括未显式填写但使用了默认值的参数。

例如“`threshold=0.75`”是不完整定义；应说明它是成员 word 3-gram 被代表包含的比例下限，分母属于成员，匹配条件是大于等于 0.75。

### C3. 遵守记录与标签契约

| 记录字段 | 定义及组件行为 |
| --- | --- |
| `trace_record_id` | 永久出现项身份，与上游业务 ID 分离。一对一变换保留；Split/Merge 按明确规则生成新身份并记录父子关系。 |
| `trace_source_snapshot_id` | 最初来源快照身份；下游组件保留，不换成当前输出 artifact。 |
| `trace_source_id` | 来源语义身份；组件不因改写正文而改变来源归属。 |
| `trace_content_hash` | 当前正文 UTF-8 字节的 XXH3-128 内容 hash；正文改变时重新计算。它不替代业务 ID 或文件 SHA-256。 |
| `level` | L0–L4 数据层级，含义与升级约束见路线 A；清洗继续保持 L1，评分/聚类属性中间产物不授予层级。 |
| `level_schema_version` | 当前层级语义版本 `"2.0"`，防止把旧 L3 错当成新 L3；正文组件必须保留。 |
| `trace_source_locator` | 原始文件、行或 Parquet row-group 定位；保留以供回溯。 |
| `source_payload_json` | 原始记录 payload 的保留视图；当前为 Parquet 内的字符串列，名称不表示另存 JSONL 文件。正文改写不覆盖它；上游原始字节由 L0 原件保留，不能用此列替代。 |
| `language`、`data_types` | 来源／记录语种和类型标签；按声明的适用范围保留或通过独立、可追溯组件更新。 |

<a id="component-interfaces"></a>

### C4. 通过贡献接口接入主流程

主线提供 `ComponentSpec` 与 `register_component(spec)`。优先将现有 NeMo `Modify`、`Score`、`Filter` 或已有 Stage 组合成工厂；只有现有组件不能满足算法/追踪契约时才扩展 `ProcessingStage`。

| `ComponentSpec` 参数 | 定义与要求 |
| --- | --- |
| `name` | 组件稳定身份，1–181 个字符，首字符为字母/数字，其后可用字母/数字及 `_ . -`；不随每个输入数据集改变。 |
| `version` | 实现版本，格式与 `name` 相同；同一 slot 中相同名称和版本不可覆盖注册。代码语义改变时发布新版本，参数实验另由配方指纹区分。 |
| `slot` | 接入位置；当前可执行逐来源选择的 `source_prepare`，以及 `cleaner`、`after_clean`、`rules`，其他位置见下表。 |
| `factory` | 模块内的命名 Python 函数，接收一个完整有效参数字典，返回非空的 NeMo `ProcessingStage` 列表；组件计算仍由原生 Pipeline 执行。 |
| `parameter_definitions` | 参数名到说明字符串的映射；每个参数须解释定义、类型/单位或范围、默认依据和调整影响，不能只写一个阈值数字。 |
| `defaults` | 参数默认值字典；键必须已有定义，值必须可表示为有限 JSON 值。定义了但未给默认值的参数，选择组件时必须显式提供。 |
| `validate_parameters` | 可选的命名函数，输入有效参数字典，非法时抛出 ContractError；供 preflight/组件解析使用，不加载模型或启动执行器。内置规则用它校验嵌套参数、阈值范围和适用语种。 |

注册调用只需保留关键步骤，工厂实现放在正式组件源码中：

```python
register_component(ComponentSpec(
    name="my_cleaner", version="1", slot="cleaner", factory=build_stages,
    parameter_definitions=definitions, defaults=defaults))
```

其中 `build_stages(parameters)` 返回已有 NeMo Stage 的组合；`definitions` 和 `defaults` 分别是上表的定义与默认映射。未知参数或缺少必需参数会报错。注册模块放在被源码快照覆盖的 recipe 包中，例如 `curator_pretrain.my_cleaner`；模块顶层只登记组件，模型加载放在 Stage 的 `setup()` 中。

注册后用 `curator-pretrain components --config run.json` 查看选项和定义。把选择写入运行配置的 `extensions` 对象，`modules` 列出配方内可导入的注册模块。`cleaner` 是单个选择，`after_clean` 按顺序改写，`rules` 输出规则判定。来源构造走单独的 `source_recipe`。只有在实际执行路径中调用的组件才算接线，单纯注册不替代内置工作流。

### C5. 接入完整产物追踪

改写正文保留原始定位并更新内容版本。过滤给出拒绝原因和原始证据。拆分或合并明确新旧 ID 与父子边。标签由[统一提交接口](FILE_LABELS.md)处理。为计划、复用和复核记录源码身份、有效参数、输入摘要、核验字段及适用作用域。

### C6. 验证组件，再决定是否发布

先生成对应组件的检查计划，例如：

```bash
python -m curator_pretrain validation-plan --kind adapter
python -m curator_pretrain validation-plan --kind cleaning
python -m curator_pretrain validation-plan --kind quality_classifier
python -m curator_pretrain validation-plan --kind data_mix_structure
```

`--kind` 可选 `tracking`、`adapter`、`cleaning`、`dedup`、`decontamination`、`quality_classifier`、`domain_clustering`、`tokenizer`、`data_mix_structure`、`new_data`、`specialized_data`、`infrastructure`。选择与你的实际行为变化对应的协议；命令本身不是测试执行器。

| 验证步骤 | 要回答的问题 | 交付证据 |
| --- | --- | --- |
| 输入输出边界 | 缺字段、空输入、异常、重复 ID、附加列和标签是否正确处理？ | 可复现的逐条输入输出及失败行为 |
| 算法对照 | 与固定参考实现的结果一致吗？新算法改变了什么？ | golden cases、差异与参数定义 |
| 管线集成 | 多来源、重分片、读写恢复、排除通道及 lineage 是否完整？ | 实际运行与产物引用 |
| 机制质量 | 是否损伤某些语种、格式、长度或来源？ | 分层样例、误删／漏检审计与统计 |
| 模型效果 | 改变训练数据或配方后，固定控制量是否带来目标收益？ | 配对 Proxy/CPT、分项指标和容差判断 |
| 复验与发布 | 换 seed、扩大规模后结论是否稳定？ | 独立运行、最终验收及新版本引用 |

追踪与纯基础设施变更重点验证完整性、恢复、并发和一致性；改变正文、筛选、评分、域划分或采样行为的组件还需模型效果验证。评测集缺失时，依赖它的门槛继续等待；不得把一份待办计划写成通过报告。

Quality classifier 专项要求：固定模型及内部 tokenizer、输入窗口和截断策略；定义原始分数含义与方向；检查缺分、NaN 和并列分数；分来源、语种和类型审计；用同一参考 Pool 拟合并冻结 Qwen-token 加权 percentile；通过配对效果验证后再发布新策略。

Data Mix 专项要求：固定 Pool、20 域映射、Qwen tokenizer、库存与有效 token 预算；检查候选及预测提案的权重和曝光约束；Predictor 在独立 holdout 检查误差与排序；入围配方必须实际训练，再换 seed 复验。CPT 与 from-scratch 分开成组，不能合并拟合。

提交包含实现、接线、参数定义、调用例子、输入输出契约、固定依赖或模型版本、实际验证及未完成门槛。开发测试文件和临时产物按项目约定放在仓库外；正式证据用产物／报告引用交付。

<a id="infra-contributors"></a>

## 第三类贡献：基础设施与性能

先从[仓库设计](REPOSITORY_DESIGN.md#infra-design)确定修改位置。按[资源与验收](SCALING.md)提交相同输入和资源下的耗时、瓶颈、恢复及一致性证据。性能对照要注明每个算子实际落在 DuckDB、cuDF 还是共享 NeMo 组件，报告回退次数。只在同一比较范围内归因。

## 共用参考：组件参数与选择依据

[阶段参数](PARAMETERS.md) · [Reader](parameters/01-normalize.md) · [去重和去污](parameters/02-clean-dedup-decontam.md) · [Marin 差异](MARIN_ALIGNMENT.md) · [Eval 覆盖](EVAL_BENCH.md)

### NeMo Dedup：误删和漏检的反面案例

- A 与 B、B 与 C 命中并不证明 A 与 C 重复。连通分量只提供候选范围。最终按拟删文档所属域，直接比较它与有效代表，字段冲突时否决本对。
- 短文本、模板、重复结构会影响候选/连边，字符窗口不是语义相似度；词序、Unicode 或格式变化也可能漏检。需要冻结样本审计，不因类别而自动豁免。
- 代表优先级、Fuzzy 豁免是明确的来源政策；Fuzzy 豁免继续参加检测且不免除 Exact/Decontam。
- 调整窗口、band、位宽、匹配视图或来源政策须产生新版本；不能混用旧 Marin 签名或缓存。

现行核验分母是拟删方的去重三词片段数。旧 Marin 的候选截断和探针限制只适用于历史路径。

### Marin Decontam：不能把未命中等同于没有污染

CPU/CUDA 维持相同语义。`max_overlap` 是诊断值，污染由因果命中决定；高分可能不删除。DF 用文档唯一性，overlap 保留出现次数；drop 前是否有 n-gram 决定 fallback。完整短记录与长文短段落不对称，具体反例和 GPU 验收见 [专门说明](GPU_DECONTAMINATION.md)。

Marin 的[去污测试](https://github.com/marin-community/marin/blob/e19b29901a8da95c5898d38973448ecf61509fa2/tests/datakit/test_decon.py) 将大小写、标点、长段稀释、改写及词序变化列为严格 xfail 的已知限制。那些测试为隔离现象使用 n=4 或 n=8；**生产基线仍是 n=13，不得从测试参数抄成默认值。** 下表解释机制，不声称每次改一个标点都必然漏检。

| 反面案例 | 原因与可能结果 | 贡献者必须检查 |
| --- | --- | --- |
| eval 与训练只有大小写不同 | 去污哈希大小写敏感，与 dedup 的 casefold 视图不同，可能漏检。 | 注入大小写变体，记录召回；增加 casefold 视图属于新方法，不能自动改基线。 |
| 标点变化破坏全部可用窗口，例如仅有一个 13-word 特征且末词标点改变 | 标点属于 token 内容，特征不同；长文本若仍有其他匹配窗口则未必漏检。 | 测试短记录、答案包装、标点变体；保留完整输入及特征证据。 |
| 短 eval 原文埋在很长的单个双换行段中 | 命中比例被其他 n-gram 稀释到 0.5 以下；整条短记录 exact 兜底不等于任意子串匹配。 | 注入长段包裹与不同分隔格式；长上下文场景单独报告漏检。 |
| 同义改写、翻译或词序置换 | literal n-gram 不保证识别语义等价泄漏。 | 准备语义变体审计；当前通过只能说明已声明 literal 机制，不宣称语义去污完成。 |
| 只提取答案字母、一个数字或纯数字列表 | 不含字母的特征被过滤，过短记录也可能无可用特征。 | 修正 extraction policy，包含完整题干/上下文；每个必需 eval 需自匹配，否则停止建索引，不能静默跳过。 |
| 完整记录恰好只有一个有效特征 | 简化成永远要求“两种命中特征”会漏掉上游专门处理的整条例外。 | 保留完整 pinned 内核；验证短 exact、单特征、普通多特征等各分支。 |
| 通用指令、模板或引用片段与 eval 重合 | literal 共享片段不必然意味着有实际 benchmark 泄漏，可能误删。 | 审查致因 hash 和 eval 记录，区分共享模板与题干；公共 DF 排除在两端一致并留存 drop set，记录因此损失的召回。 |
| 以 Bloom 的 1e-9 声称文档误报率也是 1e-9 | 该值针对单个未收录特征，不是整篇文档、整套 eval 或误删的保证。 | 用实际正例注入、难负例及人工命中审计测量各机制 precision/recall，不能用概率参数代替实验结果。 |

完整 eval 尚未封存时，可以先验证内核机制与上述合成边界；真实覆盖率、误删率、每个 benchmark 的召回和正式 L2 验收全部继续等待。

### 质量评分与 percentile

**用途与调用：** 模型评分与分桶分别留存，正文不因评分直接删除。当前可调用 `quality.py` 的 `fit_percentiles`、`PercentilePolicy` 和 `assign_buckets` 计算内核；模型 Stage 和 CLI 数据路径待接。输入为完成去污的正文及实际 Qwen token 数，输出原始分数、模型与政策版本、桶号和错误表。非法分数、非正 token 数或错误的冻结政策应拒绝；更换评分器须重拟合独立政策，不能沿用另一评分分布的阈值。

| 配置或接口参数 | 定义与选择规则 |
| --- | --- |
| `quality.profile` | 本轮采用的评分策略身份；当前配置为 `nemotron_cc`，可研究的另一条路线为 `climb_fasttext`。先使用适合目标语种／类型且已验证的策略。 |
| `quality.alternative_profile` | 备选评分路线的配置说明，当前为 `climb_fasttext`；不是发生错误后自动切换模型的开关。 |
| `quality.scoring_model_revisions` | 本评分策略各模型的固定版本；影响可复现性和分数分布。真实模型适配时必须填写并校验。 |
| `quality.bucket_method` | 从分数映射到桶的规则身份，当前固定 `percentile`，不采用 Marin 绝对分桶。 |
| `quality.percentiles` | 位于 `(0,100)`、严格递增的百分位切点列表；默认 5、10、…、95，共 19 个切点。 |
| `quality.reference_pool_artifact_id` | 用于估计切点的固定参考数据产物身份；新来源复用已发布切点，不自行重估。 |
| `quality.tokenizer_id` | 用于实际 token 计数的 Qwen tokenizer 身份；示例配置为 `Qwen/Qwen3.5-0.8B-Base`，运行时需核实真实资产。 |
| `quality.tokenizer_revision` | 该 tokenizer 的固定资产版本；不得仅记录一个会变化的模型别名。 |
| `fit_percentiles(scores, qwen_token_counts, percentiles)` | `scores` 为每条记录的有限原始分数；`qwen_token_counts` 为与其逐条对齐的正整数 Qwen token 数；`percentiles` 为切点列表。 |
| `PercentilePolicy.thresholds` | 已拟合并冻结的原始分数阈值，顺序非降；与 `percentiles` 等长。 |
| `PercentilePolicy.reference_artifact_id` | 本策略参考 Pool 的固定产物身份。 |
| `PercentilePolicy.scoring_profile_sha256` | 评分模型、输入视图和融合配置所对应策略内容的 SHA-256；将阈值绑定到明确评分定义。 |
| `PercentilePolicy.tie_policy` | 分数恰好等于切点时的归桶规则，当前固定 `upper`，进入较高侧。 |
| `assign_buckets(scores, policy)` | `scores` 为待分桶分数向量；`policy` 为带固定阈值、参考与版本的 PercentilePolicy，输出整数桶号。 |
| `ensemble_max_buckets(buckets)` | `buckets` 为按同一记录顺序对齐的多路整数桶号；逐条取最大桶号。分数方向、各路阈值和融合定义须先固定。 |

令第 i 条文档分数为 s_i，真实 Qwen token 数为 t_i，且统一定义“分数越高质量越高”。token 加权经验分布为 `F(x)=Σ[t_i·1(s_i≤x)]/Σt_i`；x 为任意分数位置，求和覆盖固定参考 Pool，`1(...)` 为条件成立取 1、否则取 0 的指示函数。百分位 p 的阈值是使 F(x) 至少为 p/100 的最小参考分数。

给定 m 个已排序阈值 θ_1…θ_m，对待分桶原始分数 s，当前 `upper` 规则的桶号为 `B(s)=Σ 1(s≥θ_j)`，j 从 1 到 m，因此桶号范围为 0 到 m。默认 19 个切点产生至多 20 个桶号；并列分数可能产生空桶及不等 token 容量。

这 20 个质量桶号与 20 个语义 domain 是不同维度。当前分桶计算内核已存在，实际模型推理、真实 Qwen 计数与主流程接线仍待完成。

模型适配器还需定义输入窗口，即一次评分覆盖的正文范围；截断长度，即该范围允许进入模型的最大内部 token 数；以及推理 batch size，即一次模型推理合批的样本数量。采用 token 总量限制的后端须另行定义其 token 上限，不能与样本数混用。上述长度使用模型配套 tokenizer，训练库存计数仍用固定 Qwen tokenizer。这些尚不是当前统一配置字段，也没有跨模型的统一最佳值。`PercentilePolicy` 中的 `tokenizer_id`、`tokenizer_revision` 与本节前述计数资产定义一致。

### 20 域与 CLIMB Data Mix

**用途与调用：** 从冻结质量 Pool 构建 20 个可采样域，再按 CLIMB 的四步搜索配比。当前 `mix.py` 提供 `DomainInventory`、`initial_mixtures` 和 `check_weights`；完整域训练/分词/训练评测入口尚未接入。当前内核输出候选权重与计划曝光；未来各逻辑操作分别保存 Parquet 域分配、token 表、候选、评测结果及训练包引用。库存缺失、权重不合法或曝光超限须报错；未实际训练的预测配方不能标为已验收。

| 配置参数 | 定义与选择规则 |
| --- | --- |
| `domains.method` | 域构建算法身份，当前为 Marin spherical K-means 加余弦 average-linkage 合并。 |
| `domains.fine_clusters` | 合并前的细粒度 cluster 数量，默认配置为 5000；它是域构建的实验起点，不是已接通执行器的保证。 |
| `domains.semantic_domains` | 最终可独立采样的语义域数量，项目当前固定为 20。 |
| `domains.embedding_model_revision` | 文档 embedding 模型的固定版本；其内部 tokenizer 与 checkpoint 配套。 |
| `domains.mapping_artifact_id` | 细簇到最终 20 域映射的版本化产物身份；新增数据分配需引用明确版本。 |
| `mix.structure` | 搜索的执行顺序，固定为 mixture sampling、proxy training、evaluation、predictor/selection。 |
| `mix.initialization` | Proxy 模型的初始化方式；当前配置为 `fixed_base_cpt`，即从固定 Base checkpoint 继续训练。 |
| `mix.base_checkpoint` | 实际初始化 checkpoint 的身份或地址，不是未核实的占位名称。 |
| `mix.base_checkpoint_revision` | 初始化模型权重与配置的固定版本。 |
| `mix.effective_token_budget` | 每个可比较 Proxy 实际参与训练 loss 的 token 预算，正整数；尚未确定时保持 `null` 并等待实验配置。 |
| `mix.seed` | 候选采样／实验随机状态的种子，当前配置为 42；具体训练种子也需完整记录。 |
| `mix.maximum_exposure` | 每个域允许的计划等效遍历次数上限，正有限实数，当前起点为 4.0；需审查实际重复曝光。 |

球面 K-means 在 L2 范数归一化向量上形成细簇，余弦距离定义为 `1-(u·v)/(||u||·||v||)`，其中 u、v 为非零 embedding，`·` 表示点积，`|| ||` 表示欧氏范数。average-linkage 使用两组之间成对距离的平均值来决定合并，不等同于 Ward 准则。实际训练子集、迭代次数、初始化和 embedding 窗口需由迁入的执行器显式定义，当前不声称已有项目级最佳值。

`DomainInventory` 的 `domain_ids` 定义固定顺序的 20 个不同域身份；`qwen_tokens` 定义与其逐项对应、均为正整数的实际可用 token 库存；`pool_artifact_id` 在正式采样边界固定 **L3 tokenized Pool**，其 manifest 再指回独立的 L3 正文版；`domain_mapping_artifact_id` 固定域映射；`tokenizer_id` 和 `tokenizer_revision` 固定计数所用 Qwen 资产。当前数学内核不代替对这些实际产物的执行期验证。

`initial_mixtures` 生成初始候选，其函数参数如下。下面的 `count`、`temperature`、`strengths` 是当前库函数参数，不能直接写入第七版运行配置。

| 参数 | 定义、默认值与影响 |
| --- | --- |
| `inventory` | 上述固定 DomainInventory，决定候选坐标顺序、先验与曝光约束。 |
| `budget` | 本轮总有效 token 预算，正整数；与库存使用相同 token 定义。 |
| `count` | 需要返回的不同且可行候选数量，正整数；按可负担的训练数确定，没有统一推荐数量。 |
| `seed` | NumPy 候选随机采样种子，默认 42；相同数据及依赖版本下固定以复现。 |
| `temperature` | token 库存构成先验时的指数 τ，正有限实数，默认 0.5；趋近 0 时先验更接近各域均匀，增大时更偏向库存大的域。 |
| `strengths` | Dirichlet 总浓度 λ 的采样区间 `(λ_min, λ_max)`，默认 `(0.1,5.0)`，满足 `0<λ_min≤λ_max`；较小 λ 更倾向集中配方，较大 λ 更靠近先验。 |
| `maximum_exposure` | 每个域的计划等效遍历上限 E，默认 4.0；候选超过即被拒绝。 |

记第 d 个域库存为 T_d，d 取 1 到 20；先验为 `p_d=T_d^τ/ΣT_j^τ`，其中 j 同样遍历 20 域。λ 在给定区间按对数均匀采样，参数向量为 `α_d=λp_d`，候选权重向量 w 从 Dirichlet(α) 采样。

每个 w_d 是域 d 在训练 token 预算中的份额，要求非负且总和为 1。总预算记为 B，则计划曝光 `e_d=B·w_d/T_d`，要求全部 `e_d≤E`。`check_weights(weights, inventory, budget, maximum_exposure)` 检查这些条件，并返回各域曝光；`weights` 的顺序必须与 `domain_ids` 完全一致。

来源、语言、质量桶、长度档与语义域分开记录。比较某一轴的贡献时冻结其他控制量；实际训练采样和 packing 还需记录实际曝光与 token 来源映射。

当前有库存、约束、初始候选计算与独立Ray trial调度接口（见SCALING）；正式域构建、Parquet token 数据与 Megatron 读取边界的接线、Proxy、Evaluation、Predictor 和训练包发布仍需完成相应项目适配。token 数据的正式版本保存为 Parquet，训练器必需的 `.bin/.idx` 仅作为可重建读取缓存。

## 向另一位贡献者或 Codex 交接

使用下面的任务记录，使接手者先读本指南和指定入口即可开始，不必扫描完整仓库：

| 交接项 | 填写内容 |
| --- | --- |
| 任务 | 新增来源 / 固定 L0 的新清洗方法 / 新组件 / Infra，目标与预期变化 |
| 接入 | 允许修改的源码与 slot；短命令或 Python 入口 |
| 固定输入 | L0 版本、原件及证书摘要。Product 另列参考 Pool 和 Eval 范围 |
| 入口 | `pipeline_mode`、Test 的 `test_domain` 或 Product 的 `evaluation.mode`、请求后端与实际算子及回退 |
| 参数与标签 | 全部有效参数及定义/单位/依据；level、data_types、language 及依据 |
| 输出 | 主结果、排除、错误、逐条决定、lineage 与产物引用 |
| 验证 | `pipeline_run_id`、`status`、`formal_l2_satisfied`、产物引用、未决及覆盖缺口、复核人与回退版本 |
| 等待项 | 尚未到位的 eval、执行器、模型、环境或准入门槛 |
