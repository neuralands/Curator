# 预训练数据与组件贡献指南

> **本分支的 Marin 原生 CPU 对照路线**：见 [运行、参数与速度比较说明](MARIN_CPU.md)。`run-marin` 使用固定 Marin 算子，复用同一标签、sublabel 和 ArtifactStore 验收；正式引用在 `run.json` 的 `project_publication` 中。现有 NeMo `run` 保留，结果一致性通过后再解释耗时。

**第一次使用：[从 L0 开始的操作顺序、默认规则、可选过滤与陷阱](START_HERE.md)。** 下文按数据、组件和基础设施贡献说明接口与交付要求；参数集中在 [PARAMETERS.md](PARAMETERS.md)，逐层标签集中在 [LAYERS.md](LAYERS.md)。

**准备贡献：[先查你的配置和代码应该改在哪里](#contribution-locations)。** 模块分工、已落地目录和兼容入口见 [仓库设计说明](REPOSITORY_DESIGN.md)；目录迁移与实际功能、规模验收分别报告。

**自动运行必读：[跨 run 验证复用、依赖阻塞、状态与 L0 下载接入](AUTOMATION.md)。** 模型默认值已固定并可覆盖，可用 `model-defaults --config ...` 只读查看；这不表示模型或正式 L3 已通过验收。

按你的实际任务选择贡献路线：

- **贡献数据与派生结果**：从 L0 开始接入、重新 normalize、生成清洗候选，或沿后续边界贡献去重去污、评分、聚类和 tokenized 结果；每一步有独立输入、输出和验收。
- **贡献组件**：实现或替换 Adapter、Cleaner、Dedup、Decontamination、Scorer、Clustering、Tokenizer、Data Mix 或追踪组件。
- **贡献基础设施**：改进读写、分片、资源调度、恢复与吞吐；本指南说明通用验收边界，具体设置与扩展缺口见 [SCALING.md](SCALING.md)。

先完成与你的任务对应的路线。**逐步参数定义与默认值集中见 [PARAMETERS.md](PARAMETERS.md)，可执行语义配置集中见 [marin-profiles.json](configs/sources/marin-profiles.json)**；质量和 Mix 的共用参考在本文末尾。需要新增代码时，使用第二类贡献路线的接口与验证规范。

**逐层操作必读：[L0–L4 标签、真实证据和验收边界](LAYERS.md)**。其中逐层区分数据集 metadata 与逐条 Parquet 标签，定义 L3 的 score/bucket/cluster/domain、两种 representation，以及 L4 的专项报告和停止条件。

**任何层级、任何来源：每个文件都有独立标签。** L0–L4 每个原件或 Parquet 分片在 `labels/` 下对应一份标签，镜像相对目录并将末扩展名替换为 `.parquet`，绑定文件 SHA；L1 起保留逐条 ID。正文、tokenized、属性与排除证据均由提交器统一处理。总目录 `file_label_index.parquet` 和 L0 的 `source_labels.parquet` 继续保留。详见[逐文件标签、链接与贡献规则](FILE_LABELS.md)。

**当前 L0–L2 入口**：正文、排除和 decision 保留来源标签，lineage 绑定父 manifest。改来源标签、正文或处理政策都发布新版本。相同请求、分片恢复及来源追加使用[自动化与恢复指南](AUTOMATION.md)，不绕过层级验收。

**大规模处理：[分片、CPU/内存/I/O 参数与当前扩展边界](SCALING.md)**。区分小数据的 bounded 入口与 opt-in partitioned 候选；处理量、读批、原始文件和最终逻辑分区分别配置，实际规模须单独验收。

**运行环境：[Marin 优先的统一 CPU/GPU 锁与镜像指南](ENVIRONMENT.md)**。联合解析 NeMo、recipe 和 pinned dupekit；记录真实镜像/锁/代码身份。构建与运行验收、已发布 digest 分别说明，未发布的候选不作为可选默认环境。

**L0–L2 标准以 [Marin 最终对齐复查](MARIN_ALIGNMENT.md) 为准**：列明固定源码、默认参数、已修正差异、必需/尽力验收及仍未取得的运行证据。不要把“参数已对齐”读成“生产主线已验收”。

**本轮实际执行范围为 L0 → L2。** 先查[来源选择指南](SOURCE_RECIPES.md)与[292 项来源对照表](MARIN_SOURCE_INVENTORY.md)，再选择完整来源配方。Math 的题答、Code 的仓库、Agentic 的消息必须先构造正文，再检查非空、计算内容 ID 和执行源内 exact；标签不等于已经执行了来源配方。后面的 L3/L4、质量与 Data Mix 是独立接口和待验收路线。

本项目以 NVIDIA NeMo Curator 的组件与执行器为基础，Marin 提供去重、去污和聚类标准，CLIMB 提供 Data Mix 结构。`curator_pretrain` 是项目的配方、追踪与必要适配层；默认计算通过 NeMo Stage 编排。独立的 `run-marin` 直接运行原生 CPU 算子，外围复用相同的项目提交与验收接口。

图示为逻辑处理依赖：源内 Exact 可先按同一内容键分组，最终物理 P 片与排序随后落实；当前全局 Exact/MinHash 顺序调用，图中的并行分支不构成并发性能声明。

五项联合改造以同一提交验收：来源 sublabel、[联合环境](ENVIRONMENT.md)、[实际目录与贡献接口](REPOSITORY_DESIGN.md)、[Marin infra 与规模边界](SCALING.md)、下方细化流程图。[联合验收记录](MARIN_ALIGNMENT.md#015-五项联合验收范围候选)分别列出各项证据和缺口。默认 bounded 保留；大输入的 partitioned 工程候选和参数入口见 [阶段①](parameters/01-normalize.md)。构建、CPU、GPU、规模和正式数据准入分别记录，不用旧版报告代替新版执行。

## 开始前：管线、运行条件与执行边界

![四阶段主流程、两次 Exact、L0–L4 与独立方法验证](assets/main-pipeline.svg)

[打开可缩放 SVG](assets/main-pipeline.svg)。图中 **Source-local Exact 在阶段①**，范围是同一来源全部记录；**Global Exact 在阶段②**，范围是候选和固定参考 Pool。Normalize 按内容 ID 分区/排序；Global Exact 在相同 ID 内按来源/normalized 分片/行决定代表。检测属性生成之后仍须关联、筛选，再去污，才能提交 L2。Global Exact 与 MinHash 表达独立逻辑依赖；当前执行顺序、稀疏属性与规模状态以 [SCALING](SCALING.md) 为准。

主流程为：① 接入与归一化 → ② 清洗、跨源去重、去污染 → ③ 质量评分、percentile 分桶与 20 域构建 → ④ Qwen 分词与 CLIMB Data Mix。评分与聚类属性都完成才合成 L3，之后进入配比搜索。

四个流程阶段与五个数据层级是两套概念。阶段②采用固定版本 Marin 规则，同时固定**原数据集参考 Pool 和用户的 Eval Manifest**；只有两项检查都完成，才能得到 L2。

| 数据层级 | 达到该层级的条件 | 未达到的边界 |
| --- | --- | --- |
| **L0 · Raw** | 封存完全原始的数据文件，保留字节、来源与 SHA-256 | 尚未 normalize |
| **L1 · Normalized** | 完成 normalize，具有统一字段、稳定 ID 和来源定位 | 清洗改写或单独去重后仍是 L1，不能提前称为 L2 |
| **L2 · Dedup + Decontam** | 在固定原数据集参考 Pool 下去重，并按固定 eval 去污 | **无质量评分、无聚类结果** |
| **L3 · Scored + Clustered** | 同一 L2 的质量评分和聚类均完成，联合形成带分数与域分配的语料 | 只完成其中一项不发布新的分级语料 |
| **L4 · Specialized high quality** | 原先 L3 所指的高质量 synthetic / long-context / reasoning / agentic 数据，有独立专项验收证据 | 不是高分桶自动升级；仍须满足上游处理条件 |

质量评分与聚类的中间结果保存为 **attributes 产物**，引用同一 L2，不授予 `level`，不把“已评分但未聚类”写成 L2。两项都齐备后才与正文合成 L3。模型、tokenizer、质量桶、域编号和训练准入状态分别记录。

文件提交、方法效果验收和正式训练准入是三个边界。当前版本提交器会核验真实上游产物、完整 cohort、政策/报告内容；`_SUCCESS` 不代表 Proxy 已通过。训练准入执行器尚待接通，任何层级都不能手动设 `eligible_for_training=true`。本轮真实 Linux/NeMo/Xenna 的合成 CPU 集成已通过；完整 eval 封存、GPU 去重、正式 L2 及后续执行器仍待完成，不能将整个流程标为“全部验收”。

**正式训练分词从联合 L3 开始。L3 同时保留未 tokenized 的 `representation=text` 正文版，以及从它派生的 `representation=tokenized` Qwen token 表版。** 两份均用 Parquet，后者指向前者的固定产物 ID，保留同一文档、评分和域，不因分词升级为 L4。为质量 percentile 临时计算 Qwen 长度，只产生未分级的计数属性，不提前发布训练 tokenized 语料。

**L0 保留上游原始格式和字节；L1 起统一使用 Parquet。** L0 可以是 JSONL、WARC、Parquet、压缩包或其他原始文件，逐文件保留名称、字节数、来源版本和 SHA-256，不要求转换或包装为 Parquet。L1–L4 的正文、质量分数、桶号、域分配、token 表、排除记录、错误记录、逐条决定和 lineage 等数据表，均以 `.parquet` 分片保存。配置、manifest、校验清单和提交标记属于运行控制元数据，保留各自格式。

Megatron-LM 训练读取边界可能需要 `.bin/.idx`；正式数据版本仍保存为 Parquet。若训练器要求二进制索引，在该边界按需生成可重建缓存，并记录其 Parquet 输入版本。已接入 [CPU 索引和逐文档溯源校验接口](DOMAIN_INDEX_PROVENANCE.md)；自动 Qwen 分词、缓存生成及训练执行仍待接入。

| 操作 | 当前入口与组件 | 实现及验证边界 |
| --- | --- | --- |
| 封存原始 L0 | `run --until ingest` | 只封存原始文件和来源，不进行 normalize；仍要求已准备好的同一 fork Linux 环境 |
| 接入已下载的 L0 原件 | `import-l0 --config ... --source-id ... --download-plan ... --object-root ...` | 按明确根、固定 plan、实际回执和 SHA 封存零复制引用；支持完整 plan 或显式冻结子集，原件继续保留原格式 |
| 验证复用、恢复与状态 | `--cache-mode verified/refresh/off`、`status`、`cache-explain`、`run-update` | L0–L2 的参数/导入闭包、完整分片回执恢复和来源更新已接线；不能因质量配置变化清空全部上游；无 stale owner 自动抢占 |
| 正式接入 Parquet、归一化 | `run --until normalize`；NeMo `Pipeline`、`FilePartitioningStage`、`BaseFileReader` 扩展及 `ParquetReaderStage` | 已通过真实 Linux/NeMo/Xenna 合成 CPU 接入；覆盖 Code 的源内 exact 例外及独立 QA 契约样例。默认 GPU exact 与真实来源仍待验收 |
| 正式清洗、标记非空、保留/拒绝及合流 | `run --until clean`；NeMo `Modify`、`Score`、`Filter`、`ParquetWriter` | 合成 CPU 多文件/空分片、来源 payload 和清洗前 DF 祖先验证已通过；输出仍为 L1，不作为训练 Pool |
| 声明式启发式过滤 | `extensions.rules=nemo_heuristic_rules@1`；复用 NeMo WordCount/Numbers/NonAlphaNumeric/RepeatedLines/RepeatedParagraphs | 可按语种和类型选择；完整规则分数及失败原因保留，不默认对所有数据启用；Linux/Ray 集成待验证 |
| 运行前检查 | `preflight --config ... --until clean`，跨平台仅检查文件可加 `--static-only` | 不启动任务；检查真实 Parquet、正文列、上限、政策/范围及可发现依赖，不代替运行验收 |
| Marin 规则的跨源去重 | `run --until dedup`；扩展原生 Exact Workflow、Marin kernel 的 MinHash/LSH Stage、原生 cuGraph CC 和 containment 适配 | 必须配置固定参考 Pool；接线已写入，Linux/GPU 集成待验证；未去污仍为 L1 |
| Marin 规则的正式去污 | `run --until decontam`；原生 Reader/Modify/Score/Filter/Writer＋Marin 特征内核 | 必须有交代 379 项、完整覆盖必需范围的 sealed 实际 eval；全量材料尚未封存，保持等待，未运行正式去污 |
| 有界精确标记与模糊去重对照 | `run-reference --until exact/verify` | 只作 CPU/算法参考；`verify` 还需固定 Marin 的 `dupekit` 后端，不等于正式 NeMo Workflow 已接入 |
| 固定 L0 或 L1 产出新派生版本 | `run --from-l0 <id> --until normalize` 或 `--from-l1 <id> --until clean/dedup/decontam` | L0 可重新 normalize；L1 可生成独立清洗候选。两边分别完成 dedup/decontam 才成为 L2-A/L2-B |
| 查看并选择贡献组件 | `components --config ...`；`ComponentSpec` / `register_component` / `extensions` | `source_prepare` 按来源配方接线；`cleaner`、`after_clean`、`rules` 已接线；后续替换 slot 仅登记，等待对应 Workflow |
| 模型评分、域构建、L3 两种表示、训练搜索与入池发布 | 模型/训练适配尚待接入 | 接口、部分内核和提交契约已有；不因配置存在而宣称已执行或验收 |
| 查看验证要求 | `validation-plan --kind ...` | 只生成检查计划，不执行验证、不判定通过 |

本项目包metadata允许Python3.12或3.13；**当前已验收的联合运行环境限定Python3.12**。正式`run`需要Linux，并检查NeMo与本recipe来自同一fork checkout。缺少NeMo时直接报错，不回退到`run-reference`。CPU参考回归和源码接口检查不代表Ray、Xenna或GPU已经运行通过。

0.9.0 的运行证据为24项来源行为对照、8项真实 NeMo/格式集成、5项参数与 Ray 调度检查，均为合成 CPU 样例；另有5项静态配置/文档检查。实际测试代码与本地54个源码/配置文件的 SHA-256 一致。范围和剩余门槛见 [MARIN_ALIGNMENT.md](MARIN_ALIGNMENT.md#090-的实际验证范围)，不能据此给280个来源批量授予验收状态。

默认normalize包含源内exact，使用原生GPU去重，因此按[独立预训练联合锁](environment/pyproject.toml)安装`cuda13`组及同一checkout的NeMo/recipe。Preflight识别本运行组的RAPIDS26.6与Marin基线；不要追加根`deduplication_cuda13`，其通用RAPIDS26.8要求Pandas3，不属于这条路线。Marin dupekit采用已核验的官方native wheel与固定Python绑定，默认无需重编译Rust。依赖继续属于可选功能族，不加入recipe的无条件依赖；CPU组件诊断也不替换正式GPU去重。

新运行按[统一环境指南](ENVIRONMENT.md)选择已验收镜像，或显式准备新隔离环境。不要先同步根 `all` 环境再无约束安装 recipe；它会带入与 Marin 数据栈不相容的推理依赖。NeMo 与 recipe 仍从同一 editable checkout 执行，以便追踪实际实现。环境创建与同步遵守仓库 `AGENTS.md`；临时脚本、数据、缓存和输出均在仓库外。

联合环境显式声明 WARC/HTML 所需原生提取依赖及所选提取器，recipe 的 `raw_readers` 提供 zstandard。ZIP/TAR、gzip/bz2/xz 使用标准库/fsspec。缺少所选格式依赖时仍停止，不回退为其他正文算法。通用 NeMo `text_cpu/text_cuda13` 安装入口保留，但不是本项目受控镜像的依赖基线。

Crater外网下载失败时，在当前命令使用可信国内镜像；自定义wheel只使用[基线](environment/marin-baseline.json)登记的镜像。保持相同包版本、原始SHA和TLS校验，不为解决下载改变锁或替换算法。镜像尚未同步某版本时换镜像；数据/模型仍固定官方revision和内容校验。缓存、环境安装与日志均在仓库外，不改共享实例全局镜像配置。

L0–L2默认使用不含Jupyter的批处理镜像；开发入口可选 `--notebook`。Marin对齐验收以实际处理行为为准，环境入口见[联合环境](ENVIRONMENT.md)。项目 PyArrow 约束仍为 `>=23,<24`；当前联合锁选择23.0.1，不要求所有通用依赖复制Marin workspace。兼容性由同一锁和实际依赖检查确认，不能靠 `--no-deps` 混装解决。`environment-report --check-dependencies` 输出实际版本和构建身份；它不代替 NeMo/GPU 与数据层级验收。

下面所有 `/absolute/path/...` 和 `<...>` 都需要替换为真实路径或运行返回的身份。模板的 `tracking_root` 指向个人空间占位路径；Crater 使用已核实的 `/mnt/shared/user/<用户名>/...`。未经用户明确授权，`/mnt/shared/team/Data` 及其全部别名/后代路径只读，不向其中试写、建目录、同步或修改权限。团队 eval 的约定位置是 `/mnt/shared/team/Data/Curator/eval_bench`；路径约定不构成写授权，具体任务获准的操作也不能扩大到 L0–L4 或其他目录。recipe 的不可变快照以 ArtifactRef 指向个人 `tracking/sources` 或 `tracking/artifacts`；目录名不会自动授予等级。数据、模型、checkpoint 和运行结果均位于源码仓库外。

<a id="contribution-locations"></a>

## 先找贡献入口：配置和代码改在哪里

recipe 已分为 `orchestration/`、`core/`、独立的 `infra/`、`registry/`、`shared/` 和按阶段组织的 `stages/`。**贡献代码放在下表的规范位置；旧导入由 `_compat/` 转发，不能在两处维护同一实现。** Infra 负责工程执行，core 负责契约和验收，orchestration 负责业务 DAG；完整职责、依赖与迁移要求见 [仓库设计说明](REPOSITORY_DESIGN.md)。

| 你的贡献 | 当前配置 / 代码位置 | 接下来读哪里 |
| --- | --- | --- |
| 新数据、复用现有来源配方 | 通常只填写仓库外的运行配置；通用来源配方/绑定维护 [source-recipes.json](configs/sources/source-recipes.json) 与 [marin-profiles.json](configs/sources/marin-profiles.json)。原数据和运行结果不进源码仓库。 | [路线 A](#路线-a贡献一个新数据集)、[来源选择](SOURCE_RECIPES.md) |
| 新正文构造、来源过滤或字段适配 | [source_preparation.py](curator_pretrain/stages/s01_normalize/source_preparation.py) 或新具名组件模块；通过 `source-recipes.json` 绑定来源。格式读取优先复用 [source_readers.py](curator_pretrain/stages/s01_normalize/source_readers.py) 中的 NeMo 接口。 | [来源适配贡献](SOURCE_RECIPES.md#如何贡献或修改来源适配)、[组件接口](#component-interfaces) |
| 新清洗方法、规则或同一 L1 的新清洗结果 | 新组件模块在 recipe 包内，通过 [extensions.py](curator_pretrain/registry/extensions.py) 登记；规则适配见 [rules.py](curator_pretrain/stages/s02_curation/rules.py)。仅调已有参数则提交独立运行配置和结果引用。 | [路线 B](#路线-b从同一个-l1-贡献新的清洗方法与候选数据)、[第二类贡献](#component-contributors) |
| Dedup / Decontam 或 eval 参考适配 | [marin_nemo.py](curator_pretrain/stages/s02_curation/marin_nemo.py)、[dedup.py](curator_pretrain/stages/s02_curation/dedup.py)、[decontamination.py](curator_pretrain/stages/s02_curation/decontamination.py)；参考构造见 [evaluation_references.py](curator_pretrain/stages/s02_curation/evaluation_references.py)。参数维护阶段②配置及定义。 | [C1 接入位置](#c1-选择扩展位置)、[EVAL_BENCH](EVAL_BENCH.md) |
| Scorer、聚类、Tokenizer 或 Data Mix | [quality.py](curator_pretrain/stages/s03_quality_domains/quality.py)、[_vendor/marin_cluster.py](curator_pretrain/_vendor/marin_cluster.py)、[mix.py](curator_pretrain/stages/s04_data_mix/mix.py)、[workflow_mapping.py](curator_pretrain/stages/s04_data_mix/workflow_mapping.py)、[workflow_index.py](curator_pretrain/stages/s04_data_mix/workflow_index.py)及阶段③④配置；还须补实际 NeMo 执行接线。 | [组件接口及预留边界](#component-interfaces)、[设计中的阶段③④](REPOSITORY_DESIGN.md#python-代码分工和现有文件) |
| 标签、产物提交或溯源 | [contracts.py](curator_pretrain/core/contracts.py)、[labels.py](curator_pretrain/core/labels.py)、[file_labels.py](curator_pretrain/core/file_labels.py)、[artifacts.py](curator_pretrain/core/artifacts.py)、[boundaries.py](curator_pretrain/core/boundaries.py)。 | [记录契约](#c3-遵守记录与标签契约)、[LAYERS](LAYERS.md)、[FILE_LABELS](FILE_LABELS.md) |
| Infra：分片、I/O、资源、恢复、独立 Proxy 队列或环境 | 独立 `curator_pretrain/infra/`；维护 `artifact_io.py`、`fragments.py`、`execution_journal.py`、`runtime.py`、`proxy_dispatch.py` 等，完整链接和拆分范围见 [Infra 代码归位表](REPOSITORY_DESIGN.md#infra-design)。镜像与锁文件保留在 [environment/](environment/)。 | [第三类贡献](#infra-contributors)、[SCALING](SCALING.md) |

新能力先查 `nemo_curator/` 原生组件；已有能力用配置或薄适配接入，通用 NeMo 能力的缺口才扩展原生库。每项贡献都要明确配置选择、实际主线调用和验收证据，不能把登记成功当作已经执行。参数文件位置与每个参数的定义统一见 [PARAMETERS](PARAMETERS.md)。

<a id="data-contributors"></a>

大规模 L0 → L2 先读 [分片与吞吐指南](SCALING.md)，运行 `scale-plan` 查看真实 Parquet 布局和当前阻塞点。新增的批读取、单次 select 读入、属性类型缓存和流式 DF 已接线；整来源总量保护、多逻辑分区和 driver join 的限制仍保留，不能只增加 CPU 数或放大上限后直接提交大作业。

## 第一类贡献：从 L0 开始贡献数据与派生结果

这一类贡献覆盖 **L0 起的任何数据操作**。新来源先封存 L0；改 normalize 从相同 L0 分叉；改 Cleaner 从相同 L1 分叉；dedup/decontam 在固定背景 Pool 和 eval 下独立产出；评分/聚类先产生 L2 的未分级属性，再联合为 L3；训练分词从 L3 正文派生另一份 L3 tokenized。若还要新增实现代码，转到第二类组件路线，而不是另写一条绕开主线的执行器。

| 贡献操作 | 固定输入 → 输出 | 当前调用与下一道门槛 |
| --- | --- | --- |
| 接入/封存 | 任意上游原始文件 → 同格式 L0 | `--until ingest` 复制封存；已有下载区可用 `import-l0` 核验并封存固定对象引用；均不解析、解压或改写原件 |
| 修改字段映射或 normalize profile | 同一个 L0 → 独立 L1-A/L1-B | `--from-l0 <id> --until normalize`；对照正文、内容 ID、保留/排除与来源还原 |
| 修改清洗方法 | 同一个 L1 → 独立清洗后 L1-A/L1-B | 路线 B；分别继续同一 dedup/decontam/quality/domain 政策 |
| 跨源去重 | 清洗后 L1＋固定参考 Pool → 去重后 L1 | `--until dedup`；保存 exact/fuzzy 证据，等待 eval 去污 |
| 去污染 | 去重后数据＋完整实际 eval → 未评分/聚类 L2 | `--until decontam`；当前 eval 待物化，不执行 |
| 评分、分桶、域构建 | 固定 L2 → 两种未分级属性 → L3 正文 | 执行器待接；改变 classifier/domain 先走对应组件验证 |
| 训练分词 | 固定 L3 正文 → L3 tokenized Parquet | 资产与表示契约已定义，Qwen Stage 待接；保留原正文版 |
| 构建配方 | 固定 L3 tokenized＋库存 → CLIMB 候选/训练报告 | 训练评测适配待接；预测配方还需实际复训验证 |

每行的语义超参数、单位、默认值和改变的影响均在 [PARAMETERS.md](PARAMETERS.md)；来源差异由具名 profile 控制。已保留的产物不改写，任何操作变化都建立独立派生版本。

### 路线 A：贡献一个新数据集

**代码落点**：使用已有配方通常不改 Python；新增来源配方改 [source-recipes.json](configs/sources/source-recipes.json)，缺少正文构造能力时再按[来源适配贡献](SOURCE_RECIPES.md#如何贡献或修改来源适配)补通用组件。不要为一个来源另写执行器。

#### A1. 准备输入文件与来源说明

新增来源提交上游原始文件，L0不要求Parquet；归一化后的L1起统一Parquet。对已有表格来源，建议提供可映射的字符串正文。其他非空值按 Marin 的文本转换规则处理，详见参数文件。例如，`input.parquet` 可以包含以下字段：

| 列名 | 类型 | 含义与示例 |
| --- | --- | --- |
| `id` | string | 来源提供的原始身份，如 `doc-001` |
| `body` | string | 原始正文，如“这里是正文。” |
| `url` | string，可空 | 来源附加信息，如原文地址 |

L0 不要求正文列，也不因归档而删除字段或解压原件。normalize 时再用后面的字段映射指定正文与原 ID；原始文件作为 L0 输入快照保留，归一化产生独立的 Parquet L1，正文改写同样另存派生结果。

`run --until ingest` 接受上游原始格式，包括 JSONL、WARC、HTML、Parquet 和压缩包；L0 原样封存，不把它们放进 Parquet binary 列。**normalize已接线Parquet、JSONL/NDJSON、JSON对象/数组、HTML/text、WARC/ARC，含gzip/bz2/xz/zstd及ZIP/TAR。** 普通JSONL保留物理行号/字节偏移，Parquet复用NeMo Arrow批读并保留row group/组内行号；HTML和WARC复用原生NeMo提取组件。

压缩/容器输入的定位明确记录decoded_leaf偏移、成员序号、内容校验和Reader政策哈希，发布前按原件重放核验；不能把解码偏移当原压缩字节偏移。未知格式和PDF/OCR仍停在L0，不按JSONL试读。跳过成员、非文本响应与提取失败有独立Parquet证据；损坏流或超预算不发布部分L1。选择与参数见[阶段①](parameters/01-normalize.md)。

历史 Parquet binary 传输/归档产物保留为历史辅助产物；它们不替代本规则中的上游原件。需要从辅助归档恢复原件时，核对还原文件的原始 SHA-256，发布新的 L0 引用。此版本不自动迁移或覆盖既有集群数据。

提交来源时，还需提供获取地址、真实版本依据、许可或使用限制、预期语种、数据类型、文件数量和体量。这些来源说明随贡献报告保存；不要把当前配置未定义的字段直接塞进 `sources`，配置会拒绝未知字段。

项目CLI接收已准备好的原件；CC网络下载继续复用NeMo下载recipe。这里不隐式下载、替换或迁移已有集群原件。

#### A2. 填写配置，并在这里决定标签

将 `recipes/pretrain/configs/main.json` 复制到仓库外的工作配置目录。填写 `tracking_root`，将 `sources` 中的条目替换为你的来源；下面只展示该条目的关键字段，不是完整配置文件：

```json
{
  "source_id": "my_org/my_dataset", "revision": null,
  "files": ["/absolute/path/input.parquet"],
  "text_field": "body", "id_field": "id",
  "language": "zh", "data_types": ["web"], "upstream_level": null,
  "processing_profile": "marin_default"
}
```

| 配置参数 | 定义与填写规则 |
| --- | --- |
| `schema_version` | 运行配置结构版本，当前字符串1.0；profile结构为1.1，层级语义为2.0。不是数据来源版本。 |
| `stage_parameters` | 四阶段文件选择；null使用仓库建议值，按normalize/clean/quality/mix键替换指定文件。[每阶段参数、覆盖顺序和版本规则](PARAMETERS.md#每个阶段从哪个文件开始)。 |
| `sources[].reader / role` | reader选择提取器、解码/成员预算和glob范围；role默认training，evaluation_reference禁止进入训练normalize。[逐项定义](parameters/01-normalize.md)。 |
| `source_recipes / sources[].source_recipe / input_root` | 完整来源配方目录、该来源选择及上游相对路径根。null 按具名来源绑定，未知现成正文用 field_text；题答、消息或仓库按[来源指南](SOURCE_RECIPES.md)选择，不能只改 data_types。 |
| `sublabel_profiles / sources[].sublabel_profile` | 原厂子标签、别名和路径/代码块补标的版本化政策文件及来源选择；默认随 Normalize 提取，详细参数、Nemotron 绑定、unknown 和多标签规则见 [SUBLABELS.md](SUBLABELS.md)。不调用模型。 |
| `execution.backend` | 正式调度所用 NeMo 执行器，取 `xenna` 或 `ray_data`，默认 `xenna`；两者分别调用 `XennaExecutor`、`RayDataExecutor`。 |
| `execution.executor_config` | 传给所选原生执行器的选项对象，默认 `{}`，表示沿用该版本 NeMo 的默认设置；具体键由对应执行器 API 定义，不在此另造参数。实际对象进入运行记录与恢复校验。 |
| `extensions` | 版本化组件选择对象；不填写时使用内置 `marin_whitespace@1`，不附加额外 map。具体入口和参数见[组件接线](#component-interfaces)。 |
| `extensions.rules` | 可选规则组件选择，默认 `null`；内置 `nemo_heuristic_rules@1` 的过滤器、阈值、适用范围和保存证据见 [START_HERE.md](START_HERE.md) 与参数表。默认空白清洗不等于已启用这些规则。 |
| `tracking_root` | 原始快照、派生产物、运行记录与恢复信息的存储根目录。必须在源码仓库外；不能为不同实验临时覆盖已有产物目录。 |
| `sources` | 本次接入的候选来源列表；正式去重另以 `dedup.reference_pool_artifact_id` 固定原数据集 Pool。只列一个新来源不会自动找到历史 Pool。 |
| `source_id` | 来源的稳定语义身份，用于来源归属及政策匹配；建议使用 `组织/数据集`。同一来源换版本时沿用来源身份，在 `revision` 区分版本。不要为获得去重豁免而改名。 |
| `revision` | 来源实际发布版本、快照标识或其他可核实的版本字符串。未知时填 `null`；文件内容另由 SHA-256 固定。 |
| `files` | 该来源的上游原始文件列表；L0 保持原格式和字节。当前不自动展开目录或下载数据；同一物理文件不能重复注册。`ingest` 不读取正文，`normalize` 才按已接线的 Reader 检查格式与字段。 |
| `text_field` | 原始记录中正文列的名称。本例为 `body`；省略时使用 `text`。 |
| `id_field` | 原始记录中来源身份列的名称，通常为 `id`。它保留为来源记录 ID，不替代项目生成的 `trace_record_id`。缺失时来源 ID 可为空。 |
| `language` | 本配置赋给该来源记录的语种字符串，如 `zh`、`en`；未知时 `null`。当前不是自动语言识别开关，也不会自动读取原始 payload 的同名字段。 |
| `data_types` | 内容类型标签列表，可多选。当前配置把它赋给该来源的全部正常记录；需要按记录区分时，应补相应 Adapter，或将可明确区分的来源子集分别配置。 |
| `upstream_level` | 外部来源声称的数据层级，仅作为来源说明保留。它不会决定本地处理后的 `level`。 |
| `limits.max_records` | 总量准入预算（条）。默认 bounded 为5000、允许1–100000；partitioned 建议文件设 null 取消项目总量配额，仍执行单文件、frame、scratch 与全量发布检查。正数约束来源正常/错误总数及合流主结果，超限停止而非抽样。见[阶段①](parameters/01-normalize.md)。 |
| `limits.max_input_bytes` | 物理输入总字节准入预算。bounded 默认67108864字节（64MiB）；partitioned 建议文件设 null，可显式设正数。新来源按原件计算，from-l1 按所选正文片计算；不是解码或 RSS 上限。 |
| `eval_manifest` | 正式评测材料清单的路径；尚未提供时保持 `null`。不得用示例 benchmark 代替。 |
| `processing_profiles / processing_profile` | 前者选择版本化参数文件，后者在来源条目中选择具名策略；默认值、覆盖和 16 个 Marin 来源绑定见 [PARAMETERS.md](PARAMETERS.md)。 |
| `eval_catalog` | 去污覆盖目录，默认随 recipe 发布的 379 项联合清单；不是实际 eval 数据。 |
| `dedup.reference_pool_artifact_id` | 真实、固定的原数据集参考 Pool；`--until dedup/decontam` 必填，不能自动用本次新来源替代。 |

相对路径按配置文件所在目录解析；为跨机器交接减少歧义，优先使用实际绝对路径。

**标签选择规则如下，数据贡献者在填写配置时就应完成判断。**

每一层的必填标签、定义、系统生成字段和缺失时的停止行为见 [LAYERS.md](LAYERS.md)。下面是配置时的概览；L3 的原始评分、桶和域不是来源贡献者预先填写的质量声明，而是对应执行器生成、与政策报告核对的结果。

| 字段或标签 | 定义 | 如何选择 |
| --- | --- | --- |
| `level=L0` | 完全原始的数据快照，尚未 normalize | `--until ingest` 的输出；原始字节保持不变。 |
| `level=L1` | normalize 后的统一记录；允许保存不同清洗候选 | 当前 `normalize`、`clean` 和参考去重结果均停在 L1。 |
| `level=L2` | 按固定原数据集与 eval 完成 dedup、decontam 的数据集，未评分、未聚类 | 两项完成及参考版本证据齐全才可发布；目前完整 eval 尚未封存，不能生成合格 L2。 |
| `level=L3` | 同一 L2 完成 quality scoring 与 clustering 后联合形成的数据集 | 必须同时具有质量分数、域分配及冻结策略引用；当前执行器待接。 |
| `level=L4` | 有专项质量依据的高质量 synthetic、long-context、reasoning 或 agentic 数据 | 对应旧方案的 L3；必须有专项类型、报告和上游处理证据，没有自动升级 CLI。 |
| `level_schema_version` | 项目层级语义版本，当前固定字符串 `"2.0"` | 正文记录和 artifact metadata 都保存；与 `schema_version="1.0"` 的配置/manifest 格式版本不同。 |
| `data_types` | 内容性质，可用值为 `web`、`code`、`math`、`synthetic`、`long_context`、`reasoning`、`agentic`、`other` | 按实际内容选择，可多选；它不是质量排名，也不是 20 域聚类编号。 |
| `sublabels` | 逐记录的原厂子标签及 CPU 规则标签，如 `code_language:python` | L0→L1 自动提取；保留原值与证据，未知为 unknown，多语言可多选。与自然语言、质量分数和二十个语义域分开，L2 不因这些标签升级为 L3。[规则与配置](SUBLABELS.md)。 |
| 质量桶 | 固定评分策略下的 percentile 分桶结果 | 作为 L3 准备属性产生，不能手工以 L0–L4 代替。 |
| `decontamination_status` | 去污染执行状态 | 当前相关产物为 `eval_pending`；没有正式去污证据时不能标记完成。 |
| `eligible_for_training` | 是否具备训练准入条件的显式标记 | 当前正式归一化、清洗及参考去重预览均为 `false`。字段缺失同样不构成准入证据。 |

三个例子：原始网页输入使用 `data_types=["web"]`，先封存 L0、normalize 到 L1，单纯清洗后仍是 L1；代码语料同样需完成指定范围的 dedup、decontam 后才能是 L2；外部高质量合成推理语料可登记 `data_types=["synthetic","reasoning"]` 和真实的 `upstream_level`，本地仍从 L0 开始，不自动变成 L4。

`long_context` 描述长上下文数据类型。本项目尚未统一规定一个长度阈值；贡献报告必须说明本数据采用的 Qwen 有效 token 长度定义、范围及构造方式，不能自行把某个字符数写成全项目标准。

L4 不自动获得模糊去重豁免。L3 的普通网页即使位于高 percentile 桶，也不会自动变成 L4。数据等级不替代方法效果验证或训练入池验收。

旧快照不原地重写。旧版未标 `level_schema_version` 的 L1/L2/L3 不能按这版含义直接解释，也不能直接传给新的 `--from-l1`；应保留旧引用，按明确的新运行从原始快照重新处理。

#### A3. 检查计划，先封存 L0，再归一化到 L1

```bash
python -m curator_pretrain plan --config /absolute/path/main.json
python -m curator_pretrain preflight --config /absolute/path/main.json --until normalize
python -m curator_pretrain run --config /absolute/path/main.json --until ingest
```

`--config` 指定配置文件。`plan` 展示配置与执行边界，不执行数据处理，也不证明所有路径和模型可用。`--until ingest` 只封存原始 L0，输出 `status=stopped_after_ingest` 和原始 artifact 引用。保存命令返回的 `pipeline_run_id`，再继续同一运行：

```bash
python -m curator_pretrain run --config /absolute/path/main.json \
  --until normalize --resume-run-id <pipeline_run_id>
```

`--until normalize` 表示处理到归一化 L1 后停止；也可在新运行直接使用它，管线仍先独立保存 L0。

退出码为 0 只表示命令完成到其声明的边界；是否等待、是否具备训练条件仍读取输出状态。参数或配置错误通常返回 2，应先修正原因再重跑。程序调用 `MainPipeline.run` 必须检查 `target_satisfied`：失败或阻塞时 `artifacts` 仍可能列出可恢复的上游产物，不能仅凭非空列表或行数判断目标成功；CLI 对失败/阻塞目标分别返回 2/3。

命令输出中的 `pipeline_run_id` 是本次逻辑运行身份；`artifacts` 列表引用各来源的归一化 L1；`status` 应为 `stopped_after_normalize`。保存这些实际身份，后续不要靠目录修改时间猜输入版本。

检查输入文件数量、记录数、正文映射、原始 ID、语言和类型。缺失、`None` 或转换后为空白的正文进入 `rejected`；bytes 按 UTF-8 替换非法字节，其他非空值转为字符串。不可编码 Unicode 或解析问题进入 `errors`，均保存完整 Parquet。normalize 已压缩超过 128 字符的空白段、重算 XXH3 内容 ID，并按所选 profile 完成源内 exact；重复记录另存，不静默丢弃。

修改 normalize 时，从同一个封存原件产生独立结果，不需再次下载或读取原始外部路径：

```bash
python -m curator_pretrain run --config /absolute/path/candidate.json \
  --from-l0 <l0_artifact_id> --until normalize
```

`--from-l0` 可重复传入不同来源的 L0；每个来源必须在配置中声明字段映射和 profile，同一运行只接受该来源的一个 raw snapshot。该入口使用 store 内的原始字节，不以新的文件路径替换旧快照。对照不同 normalize 策略时固定 L0、所有下游规则和参考范围。

partitioned worker 中途失败时，已观察前缀另存在 attempt 的 `incomplete/` Parquet 和 `incomplete.json`；这些不是完整产物，没有完成回执，不可当作 L1 或缓存复用。完整源仍由 L0 重放；查看该目录、失败事件和源配置定位问题。磁盘/类型错误若阻止 Parquet 保留，会明确记录或保留内部 spool，不伪造成功。

正文或原始 ID 含不可编码 Unicode 时逐记录隔离；附加字段使用 Parquet 内的可逆转义保留。文件级 Parquet 损坏可能使对应 attempt 失败，应检查失败事件与原始快照，不能把缺分片的结果继续提交。

来源清单变化时，可先保存并比较两次只读计划：

```bash
python -m curator_pretrain plan-update --config /absolute/path/v1.json > /absolute/path/v1.plan.json
python -m curator_pretrain plan-update --config /absolute/path/v2.json \
  --previous-plan /absolute/path/v1.plan.json > /absolute/path/v2.plan.json
```

`plan-update` 重新计算当前文件的 SHA-256，报告 `new`、`unchanged`、`append`、`changed` 或 `removed`，并保持 `execution_status=not_started`。它不创建 artifact store，也不执行处理或批准产物复用。当前记录身份绑定整个来源快照，因此追加分片仍需要重新归一化该来源；`unchanged` 只表示可继续检查已有产物，`removed` 不删除历史文件或产物。两次计划应保存到不同文件。计划 schema 为 **2.0**，同时冻结 Reader、完整来源配方及有效 profile；这些政策改变也会报告 `changed`。旧版 1.0 计划缺少政策信息，需重新生成基线，不自动迁移为“未变更”。

来源级合流与拆分可复用 `workflow_artifacts.merge_documents` 和 `workflow_partition.partition_sources`。前者合流当前 L1，仍需重新执行跨源去重去污；后者将当前未分词语料按 `trace_source_id` 分片，逐列、逐条保留父记录及原层级，不授予新验收。它们复用既有 Parquet 产物提交器，使用磁盘 ID 索引和有界 writer；工程参数见[阶段②文件](configs/stages/02-clean-dedup-decontam.json)及[定义](parameters/02-clean-dedup-decontam.md)。它们不替代主线总量上限或分布式发布验收。

`import-pool` 用于封存外部交接证据。新文件始终封存为 L0，返回 `l0_imported_processing_required`，然后走本项目完整处理链；只有已经通过当前真实 L2 及以上边界的正文引用，才可组成附报告的 **curation Pool 引用**。这种引用不授予正式训练资格。交接和分片清单使用无 `level` 的 `artifact_kind=handoff`，报告及映射表用 Parquet，不在 L1 以上写 `raw/*.json`。详见[交接指南](../../fern/versions/main/pages/curate-text/tutorials/pretrain-pool-import.mdx)。

#### A4. 清洗 → 固定参考 Pool 去重 → 等待完整 eval 去污

在输入、配置、代码及依赖都未改变时，可继续同一次运行：

```bash
python -m curator_pretrain run --config /absolute/path/main.json \
  --until clean --resume-run-id <pipeline_run_id>
```

`--until clean` 执行到原生清洗与合流，尚不执行正式去重；`--resume-run-id` 引用刚才的运行 ID，用于同一逻辑运行的恢复或继续。它不会忽略输入、配置、代码、依赖或执行模式变化。改配方后应开始新运行，不能拿旧 ID 继续冒充同一实验。

新 run 默认先查完整且匹配的缓存，返回原 ArtifactRef；旧结果的 producer 身份不变。主线缺 Pool/Eval 时，下游保持 blocked，独立上游可继续完成；目标未满足不会以退出码 0 报成功。依赖节点、所有权、缓存失效和导入边界见 [AUTOMATION.md](AUTOMATION.md)。

主线依次保存正文改写、非空标记、保留/拒绝与合流结果，**这些输出仍是 L1**。成功到此输出 `status=stopped_after_clean`、`eligible_for_training=false`。基线空白压缩已在 normalize 执行，Cleaner 中重复应用是幂等的；自定义 Cleaner 改写正文后仍重算内容 ID。`run --until exact/verify` 不属于 CLI，正式去重边界是 `dedup`。

先在配置中固定 `dedup.reference_pool_artifact_id`；改变配置后新建运行，可用已有归一化 L1 作为输入：

```bash
python -m curator_pretrain run --config /absolute/path/main.json \
  --from-l1 <normalized_l1_artifact_id> --until dedup
```

此命令仍先执行配置选择的 Cleaner，随后对“候选＋原参考 Pool”统一去重，产生独立的新比较版本；原 Pool 不覆盖。业务 ID 重叠会报错，方法 A/B 的背景 Pool 应排除被测 L1 的旧副本，不能通过把它与自身比较来证明重复。合流记录量计入协调器硬上限。`status=dedup_completed_eval_pending` 仍是 L1，没有质量评分、聚类或训练准入。

去污联合目录已接入：

```bash
python -m curator_pretrain eval-catalog
python -m curator_pretrain eval-template --output /absolute/path/eval/manifest.json
python -m curator_pretrain eval-check --manifest /absolute/path/eval/manifest.json
```

前两条可在 eval 未到位时使用；模板只登记 379 个待补齐目标，不下载、不封存、不自动通过。补齐完整范围、真实版本/split、提取政策、实例、Parquet 校验和、行数及范围核对报告后，才运行最后一条。所有必需目标都要覆盖，不能以 Micro210 子样本代替完整项目要求；纯 best-effort 失败按 Marin 标准显式登记，不能记为覆盖。

实际材料封存后，将 `eval_manifest` 指向该清单，再以 `run --until decontam` 运行完整上游链。**联合目录已接入；完整范围的实际数据物化与封存尚未完成，不能执行正式去污。** 只有两项实际完成后输出 `status=l2_completed_quality_and_clustering_pending`，并发布未评分、未聚类的 L2；这还不是训练入池验收。

如需有界算法审计，单独运行参考入口；它不是上述正式运行的继续：

```bash
python -m curator_pretrain run-reference --config /absolute/path/main.json --until exact
python -m curator_pretrain run-reference --config /absolute/path/main.json --until verify
```

参考入口的 `exact` 包含清洗、合流和精确标记；`verify` 继续执行字符 MinHash、LSH 候选、有界候选聚合、word containment 核验和去重预览。后者会检查原生后端与固定 Marin 的 golden vectors；后端不兼容时停止。参考入口默认新建独立运行，不能拿正式 `run` 的 ID 交叉恢复。

原生安装遵循固定 Marin checkout 的 `lib/dupekit/README.md` 和构建说明，不假设同名公共 PyPI 包就是所需后端。

**新数据接入先使用已有基线参数。** 去重特征、阈值或清洗语义的修改应作为路线 B 的方法实验，避免把“新增来源”和“更换处理方法”同时放进一个无法归因的对照。

跨源检查只覆盖显式候选与固定原参考 Pool；完整范围写入输入依赖。小规模样例可以检查接线，不能冒充全量检查。当前原生去重接线尚待 Linux/GPU 验证；有界协调器也不能通过提高限制冒充生产级全量执行。

#### A5. 检查产物与回溯记录

```bash
python -m curator_pretrain inspect --root /absolute/path/pretrain-data \
  --artifact-id <artifact_id>

python -m curator_pretrain trace --root /absolute/path/pretrain-data \
  --artifact-id <artifact_id> --record-id <trace_record_id>

python -m curator_pretrain compare --root /absolute/path/pretrain-data \
  --left <baseline_artifact_id> --right <candidate_artifact_id>
```

`--root` 是前面配置的 `tracking_root`；`--artifact-id` 指定固定产物；`--record-id` 使用业务记录 ID，而不是 Curator 批次 `task_id`。`compare` 的 `--left`、`--right` 分别指定基线和候选产物，报告主数据中记录的增加、移除与内容变化，不计算模型效果。

检查以下内容：

- `data` 是本次完整主结果；`rejected` 保留完整排除记录；`errors` 保存解析或处理错误。
- `decisions` 能解释逐条保留或排除原因；`lineage` 能追到输入产物与原始来源。
- `attributes` 保留去重等检测属性；正文变更后内容 hash 与正文一致。
- `manifest.json`、`files.jsonl`、`_SUCCESS` 和校验和一致；旧版本未被覆盖。

NeMo 产物的 `execution_mode` 为 `nemo_xenna` 或 `nemo_ray_data`；原生 CPU 对照路线为 `marin_cpu`，两者都须通过实际层级验收。`cpu_reference` 仍只代表有界参考执行。原生清洗与有界 dedup/decontam 已接线，其运行验证和生产范围见开头的状态表；不要把参考 `dedup_preview` 当成正式处理结果，它带 `eval_pending` 和 `eligible_for_training=false`，只用于检测审计。

#### A6. 验证并提交新数据贡献

```bash
python -m curator_pretrain validation-plan --kind new_data
```

`--kind new_data` 选择新增数据的验证协议；输出中的检查项是要求，`not_run` 表示尚未执行，`promotion_allowed=false` 表示没有获得发布准入。

新增数据的完整路线为：①②③完整处理 → 来源、语言、长度、质量及重复度审查 → 固定 Base 与有效 token 预算的加入数据 A/B → 换 seed 复验 → 入池报告 → 新 Pool 快照。

加入实验中，A 是固定原配方；B 可从 80% 原配方加 20% 候选开始。这里的 20% 定义为候选数据在有效训练 token 预算中的份额，只是实验起点，不是当前代码默认值或已验证最优比例；原配方内部相对权重保持固定。

完整 eval 尚未封存时，继续完成不依赖它的接入、溯源和算法检查；正式去污、效果验证及入池验收保持等待。提交时分别列出已经完成的证据和仍待完成的门槛。

贡献交付物包括：来源说明、实际运行配置、代码版本、输入及输出 ArtifactRef、标签依据、处理与排除统计、跨源范围、验证报告位置，以及等待中的步骤。原始数据和运行结果用固定产物引用交付，避免把数据文件放进源码仓库。

### 路线 B：从同一个 L1 贡献新的清洗方法与候选数据

**代码落点**：参数实验只需两份独立工作配置；新实现放在 recipe 包内的具名组件模块，按[组件接口](#component-interfaces)登记并选择 `cleaner` / `after_clean` / `rules`。若改的是来源正文构造，则改阶段①配方并从共同 L0 分叉。

#### B1. 冻结一个共同的 L1 输入

本路线的比较单位是处理方法，而不是新来源：

如果改变的是 L0 的来源过滤、正文构造或 normalize，固定同一 L0，分别用 `--from-l0 <id> --until normalize` 和两个版本的来源配方生成 L1-A/B，再执行相同的下游验收。不能拿已经按旧配方构造的 L1 来检验新的正文构造；[来源指南](SOURCE_RECIPES.md)说明配方和参数如何版本化。

```text
固定 L1 ArtifactRef
  ├─ 旧方法及参数 A → 清洗候选 L1-A
  └─ 新方法及参数 B → 清洗候选 L1-B

两臂各自：相同原数据集范围去重 → 相同 eval 去污 → L2-A / L2-B
  → 相同评分策略和域映射 → L3-A / L3-B → 配对 Proxy/CPT
  → 通过后发布新方法、完整数据版本与报告
```

共同输入必须明确到 `artifact_id` 和 manifest SHA-256。两份文件名称相同或统计接近不等于同一输入。多来源方法实验需要冻结相同的一组 L1 引用，以及同一个外部参考 Pool 和去重范围。

A、B 分别指基线方法和候选方法。清洗候选 L1-A/L1-B、去重去污后的 L2-A/L2-B、评分聚类后的 L3-A/L3-B 分别是独立产物；不能把路线的终点等级提前贴到清洗输出上。

不要复用基线的去重、污染、评分或域分配结论到改写后的候选正文。正文改变后，两边必须分别计算这些结果。

#### B2. 定义你改变了什么

方法说明至少包含：方法身份、实现版本、适用数据类型、输入与输出定义、全部有效参数、预期改善、可能损失，以及如何保留来源关系。

例如可比较“连续空白最多保留 128 个字符”和一个候选上限。参数 `max_whitespace_run_chars` 的定义是单个连续空白段保留的字符数上限，计量单位为 Unicode 字符；它不是空格总数，也不是 token 长度。候选值需要依据分层样例和代码／数学格式保留情况选择，不能仅依据压缩率判定更好。

新语义、新阈值或新实现均保留独立身份。已有 L0–L4 和已发布方法保持原样。

#### B3. 从固定 L1 调用已有方法，生成独立清洗候选

使用 A3 返回的**归一化 L1**，其中已经有统一 `data` 表与追踪列；不能选只有原文件、没有 `data` 表的 ingest 快照。`--from-l1` 指定该产物 ID，可重复传入多个不重叠的 L1；两臂顺序保持一致。运行前校验 manifest、实际 L1 层级、文本类型、业务 ID 唯一性及容量边界。

复制两份工作配置，共用 `tracking_root`，设置 `sources=[]`。A 沿用基线方法；B 在 `extensions.cleaner` 选择已注册的候选方法。以下只是一个可运行的参数变化例子，96 不是推荐值或已验证最优值：

```json
"extensions": {
  "modules": [],
  "cleaner": {"name": "marin_whitespace", "version": "1",
              "parameters": {"max_whitespace_run_chars": 96}},
  "after_clean": []
}
```

组件的 `name` 和 `version` 标识实现；`parameters` 提供本次有效参数，未提供的值从组件默认值补齐。字段定义、注册与配置方法见[组件接口](#component-interfaces)。未显式选择内置 cleaner 参数时兼容 `dedup.max_whitespace_run_chars`；显式组件参数优先，运行记录保存最终值。

先检查已注册组件和有效参数，再分别运行两臂：

```bash
python -m curator_pretrain components --config /absolute/path/candidate.json
python -m curator_pretrain run --config /absolute/path/baseline.json --from-l1 <l1_artifact_id> --until clean
python -m curator_pretrain run --config /absolute/path/candidate.json --from-l1 <l1_artifact_id> --until clean
```

这两次运行**不重新接入原文件**，输入引用及其 manifest SHA-256 进入运行记录，分别产生完整 L1-A、L1-B。`plan` 同样支持 `--from-l1`，用于显示输入模式；实际输入完整性仍在运行前校验。已有源码/配置/依赖/组件定义或输入变化时，不能复用另一臂的 `--resume-run-id`。

自定义方法需要新增代码时，按第二类路线登记工厂，再配置模块和组件身份；不另写遍历语料的正式执行器。主流程负责 NeMo 调度、重算内容 hash、保留 L1 标记、保留/拒绝两路、逐条决定与 lineage。每个 map 保留完整输入 ID 集；需要删除、Split/Merge 或生成新 ID 时，必须扩展对应输出和关系契约，不能直接丢行。

清洗可独立停止；继续 dedup/decontam 时必须满足参考 Pool 和 eval 门槛。尚未完成后续处理时保持 `decontamination_status=eval_pending`、`eligible_for_training=false`。这是方法产物生成接口，不是已实现的训练实验调度或自动验收器。

拆分、合并、多文档重写或生成新样本需要额外定义子记录 ID 和多父 lineage；一对一透传关系不足以描述这些操作。

如果你只提供已经处理好的数据，也需提供共同 L1 引用、方法与版本、参数、逐条来源映射和排除记录。声称为 L2 时还必须提供原数据集参考 Pool 与 Eval Manifest、完整去重去污证据，并确认无评分/聚类结果。当前没有通用外部派生数据导入 CLI；需补验证过的导入 Adapter 后登记。

#### B4. 各自完成 L2，再用相同策略构建 L3

两边冻结相同的原数据集参考 Pool、Marin 规则和 Eval Manifest，各自完成去重去污，分别得到无评分、无聚类的 L2-A/L2-B。然后固定同一质量模型、评分定义、percentile 阈值及 20 域映射；两边分别计算质量和域分配属性，齐备后分别合成 L3。不能分别拟合一套 percentile 后直接比较“高质量桶占比”。

先比较完整性和机制行为：记录覆盖、正文变化、来源和语种分布、Qwen 长度分布、格式损失、重复率、去污命中及分数变化。保留率高、删除率高或平均分高都不足以单独证明新方法更好。

新增源数据走完整①②③；共同 L1 的方法实验复用已冻结的①产物，在②处分支，随后两边都走完②③。它不是另一个串行“Validated Corpus”阶段。

#### B5. 验证并发布新方法和对应数据版本

```bash
python -m curator_pretrain validation-plan --kind cleaning
```

配对 Proxy/CPT 固定同一个 Base checkpoint、背景配方、候选注入份额、Qwen tokenizer、有效 token 预算和评测协议。`seed` 表示随机初始化或采样状态；A/B 在一个配对内使用相同实验控制，随后更换 seed 重复对照。

收益目标、指标方向及可接受退化范围在实验前登记。训练预算使用实际参与 loss 的有效 token，不用字符数、运行时间或名义 batch 数代替。

其中，指标方向说明数值增加还是减少代表改善；收益门槛定义候选相对基线至少改善多少；退化容差定义其他指标允许损失的最大幅度，单位必须与对应指标一致。若用置信区间判定，需同时定义置信水平、配对统计方法和重复实验的汇总方式。正式评测协议尚未确定，当前不提供一组适用于所有任务的数值门槛，也没有自动通过判定器。

完整 eval 尚未封存时，去污和效果验收保持等待；当前可提交机制审计和 L1 清洗候选，但没有合格 L2 或已通过的入池结论。通过完整处理与验收后，发布新方法、各层级的完整数据及验收报告，供后续 Pool 快照选择；既有主线继续使用已发布版本。

本路线交付物：共同 L1 引用、基线及候选方法定义、两套有效参数、实际已生成的 L1/L2/L3 两臂引用、共同后处理策略、逐条与分层差异、验证报告，以及发布决定。

<a id="component-contributors"></a>

## 第二类贡献：新增或替换组件

组件贡献的目标是提供可复用的处理能力。若你的任务交付物是“同一 L1 的新清洗结果”，先按路线 B 定义实验，再在本节完成必要的代码实现与接线。

**代码落点**：先看[贡献入口表](#contribution-locations)，再按下面 C1 选择现有模块；目录职责和依赖见 [REPOSITORY_DESIGN](REPOSITORY_DESIGN.md)。组件实现、注册、配置、实际执行调用、产物追踪和验证都要接通，单独新增文件不算完成集成。

### C1. 选择扩展位置

| 组件类别 | 接入位置与职责 | 主要代码入口 |
| --- | --- | --- |
| Adapter / Reader / Source Prepare | ① 原始格式 L0 → 来源过滤/正文构造 → Parquet L1 | `source_readers.py` 复用 NeMo WARC/HTML/Parquet；`source_preparation.py` 用多输入 `Modify` 调用版本化来源函数，见[来源配方](SOURCE_RECIPES.md)。未知格式/未支持来源停在 L0。 |
| Cleaner / map 扩展 | ② 一对一改写或增加字段；最终保留/拒绝由主流程记录 | `extensions.py` 的 `cleaner` / `after_clean`，已接入 `pipeline.py` |
| Rule Filter | ② 全部正文改写之后生成统计与保留判定，主线统一保存排除记录 | `extensions.rules`、`rules.py`，复用 NeMo DocumentFilter/Score/Modify/Filter，不按数据集文件名分支 |
| Dedup | ② 检测属性、候选与代表核验；最终政策另行执行 | `marin_nemo.py` 复用原生 Workflow/Stage，`dedup.py`＋固定 containment 内核；Linux/GPU 待验收 |
| Decontamination | ② 消费完整实际 Eval Manifest，输出命中证据和污染标记 | `decontamination.py`＋`eval_catalog.py`，经原生 Modify/Score/Filter 接入；实际材料待到位 |
| Quality Scorer / Bucketer | ③ 评分、固定参考阈值和分桶，分别留存 | `quality.py`；模型适配待接 |
| Domain / Tokenizer / Mix | ③ 构建并冻结 20 域；④ Qwen 库存与 CLIMB 搜索 | `mix.py`；域训练和训练评测适配待接 |
| Artifact / Writer | 所有阶段的完整结果、提交与溯源 | `artifacts.py`、`tracking.py`、`fragments.py`、`curator_stages.py` |

通用 Curator 能力优先在 `nemo_curator/stages/...` 查找并复用；项目配方、政策和适配留在 `recipes/pretrain/curator_pretrain`。不要把来源专用例外写成全局默认行为。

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
| `trace_record_id` | 项目业务记录身份。一对一变换保留；Split/Merge 按明确规则生成新身份并记录父子关系。 |
| `trace_source_snapshot_id` | 最初来源快照身份；下游组件保留，不换成当前输出 artifact。 |
| `trace_source_id` | 来源语义身份；组件不因改写正文而改变来源归属。 |
| `trace_content_hash` | 当前正文 UTF-8 字节的 XXH3-128 内容 hash；正文改变时重新计算。它不替代业务 ID 或文件 SHA-256。 |
| `level` | L0–L4 数据层级，含义与升级约束见路线 A；清洗继续保持 L1，评分/聚类属性中间产物不授予层级。 |
| `level_schema_version` | 当前层级语义版本 `"2.0"`，防止把旧 L3 错当成新 L3；正文组件必须保留。 |
| `trace_source_locator` | 原始文件、行或 Parquet row-group 定位；保留以供回溯。 |
| `source_payload_json` | 原始记录 payload 的保留视图；当前为 Parquet 内的字符串列，名称不表示另存 JSONL 文件。正文改写不覆盖它；上游原始字节由 L0 原件保留，不能用此列替代。 |
| `language`、`data_types` | 来源／记录语种和类型标签；按声明的适用范围保留或通过独立、可追溯组件更新。 |

前六项是当前正文保护列，必须保留非空字符串值；`text` 必须是非 null 字符串，空字符串交由非空规则标记并排除。保留其他输入列同样是默认要求；只输出 `id,text,score` 会丢失来源与后续条件，应在接口审查中被发现。

新 Scorer 应输出原始分数、分数方向、模型版本和错误状态，不直接删除记录。Filter 应另外保存完整 `rejected` 与逐条 `decisions`。Split/Merge/packing 应保存全部父记录及字符／token 区间。

合成 L3 的正文表包含每路原始分数、`quality_bucket`、`cluster_id` 与 `domain_id`；原始分数列名由政策的 `score_field` 明确指定，单模型通常为 `quality_score`。多模型分别按冻结政策分桶再融合，不强造混合原始分数。`domain_id` 是固定 20 域映射中的字符串身份，`cluster_id` 是合并前细簇整数，不能混用。正文与属性结果逐条核对，完整字段和定义见 [LAYERS.md](LAYERS.md)。L2 不能带 `quality_score`、`quality_bucket`、`domain_id`、`cluster_id` 或 `embedding` 这些项目评分/聚类结果列；源数据自带的同名内容仍在原始 payload 中保留。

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

数据贡献者在 `extensions` 中选择已发布能力，不需要改主执行器：

```json
"extensions": {
  "modules": ["curator_pretrain.my_cleaner"],
  "cleaner": {"name": "my_cleaner", "version": "1", "parameters": {}},
  "after_clean": []
}
```

这个模块名是待实现组件的例子，先完成并提交注册模块再使用。`extensions.modules` 是显式导入的模块名列表，默认空；模块源码必须在 recipe 目录内。单个选择对象的 `name` / `version` 定位注册项，`parameters` 是参数覆盖字典，默认空；工厂收到默认值与覆盖值合成后的完整参数。组件源码 hash、定义、有效参数和固定 L1 引用进入运行记录与恢复校验。

| 组件接入位置 | 选择形式与当前行为 |
| --- | --- |
| `source_prepare` | 通过逐来源配方的 `transform` 选择，不能配置为全局 `extensions.source_prepare`；执行来源过滤和正文构造，详见 [SOURCE_RECIPES](SOURCE_RECIPES.md)。 |
| `cleaner` | 单个选择对象或 `null`；默认 `marin_whitespace@1`，替换基础清洗 Stage 组合。 |
| `after_clean` | 按执行顺序排列的选择对象列表，默认 `[]`；在基础清洗之后、非空判断与最终保留/拒绝之前逐个执行并独立留存。 |
| `rules` | 单个选择对象或 `null`，默认关闭；在全部正文改写后输出 `trace_rule_decision` 及完整统计，不直接丢行。内置 `nemo_heuristic_rules@1` 定义见参数表；自定义组件须保留相同决定结构。 |
| `dedup`、`decontamination`、`quality` | 单个选择对象或 `null`；允许注册、解析和记录，但对应 Workflow 未接入，当前不调用工厂。quality 不能提前放在清洗 slot 冒充正式评分。 |
| `domains`、`tokenizer`、`data_mix` | 单个选择对象或 `null`；同样是后续阶段的预留接口，必须等待上游和执行器，不会因配置出现而自动执行。 |

`components --config ...` 展示已注册能力、参数定义、默认值、必需参数及当前有效选择，不实例化工厂。`plan` 区分已接线与预留 slot；`run` 的 `pending_extensions` 列出尚未执行的选择。组件模块本身依赖的 NeMo 环境也必须提前准备。`run-reference` 不执行贡献扩展，避免把自定义配置静默忽略或当作原生验证。

内置 Marin dedup/decontam 已有固定 Workflow 接线，但对应的任意替换 slot 仍未开放执行；到达该阶段且配置了尚不能执行的替换组件时，主线会报错，不悄悄运行内置策略。当前来源差异和超参数通过版本化 profile 进入内置 Workflow；要贡献新的全局 Workflow，仍须接通显式 Stage/Workflow 接口及完整验证。

Python 调用同样经过 `MainPipeline(config, input_artifacts=[l1_id]).run(until="clean")`：`config` 是 `load_config` 校验后的配置，`l1_id` 是同一 tracking root 下已封存的归一化 L1 产物 ID，`input_artifacts` 按给定顺序固定输入；省略该参数则接入 `sources`。构造时的可选 `resume_run_id` 对应 CLI 的 `--resume-run-id`，不能用于跨配置或跨输入恢复。

下面是新增 Stage 时仍须遵守的 NeMo 接口；优先复用已有 Stage，不需要再造调度或推理循环。

对于一对一文本组件，使用 `ProcessingStage[DocumentBatch, DocumentBatch]`；需要变更输出任务类型时显式声明。关键接口与步骤如下：

| 接口或步骤 | 需要完成的操作 |
| --- | --- |
| `name` | 声明 Stage 的逻辑名称，实现版本另由方法身份和源码记录固定。 |
| `inputs()` | 声明输入任务属性和必需列，包含正文及需要保留的追踪列。 |
| `outputs()` | 声明输出任务属性与新增或更新的列。 |
| `setup()` | 对有状态组件，在 worker 初始化时加载模型及固定资产；无状态组件可不实现。 |
| `process(batch)` | 处理框架提供的 DocumentBatch，保留输入字段并返回声明的输出任务；`batch` 定义一个框架任务中的数据表。 |
| 资源与参数 | `Resources.cpus` 是 CPU 核份额，默认 1.0；`gpus` 是 GPU 卡份额，默认 0；`gpu_memory_gb` 是单卡显存请求，代码按 `bytes / 1024³` 计量，默认 0，不能与正的 `gpus` 同时指定。资源选项属于 NeMo Stage API，不是任意 `main.json` 字段。 |
| Parquet 出口 | 在逻辑操作出口连接追踪 Writer，完整保存结果与对应 sidecar 表。 |

Linux 环境中，使用简短调用 `pipeline.add_stage(component)` 将实例加入已有 Pipeline：`pipeline` 是已创建的 Curator 管线对象，`component` 是你的 ProcessingStage 实例。框架负责分配 `task_id`，组件不要自行替换。

对已有清洗 slot，注册工厂并加入显式模块和选择即可接入；新执行位置还需同时修改 `config.py` 的白名单/校验、`pipeline.py` 的实际调用、计划状态、追踪出口和本说明。预留 slot 不等于已完成集成，仅增加 JSON 键不会产生已验证的新路径。map 工厂必须一对一保留所有记录；直接返回 `None`、丢行或改 ID 会导致提交失败。

### C5. 接入完整产物追踪

每个逻辑操作通过以下身份区分：`pipeline_run_id` 表示一次主动逻辑运行；`application_id` 表示其中一次逻辑操作；`attempt_id` 表示一次实际执行或失败恢复尝试；`artifact_id` 表示成功发布的不可变结果。它们不能互相替代。

`ArtifactRef` 包含 `artifact_id`、`relative_path` 和 `manifest_sha256`，分别定义结果身份、相对于 tracking root 的位置，以及固定 manifest 的 SHA-256。消费历史结果时传入该固定引用。

主线的逻辑操作顺序是 `new_application → start_attempt → NeMo Pipeline → adopt_fragments → commit`。组件工厂只返回 NeMo Stage，现有主流程负责事务、Writer 与提交，不需要另写语料循环。`new_application` 的 `parameters` 是全部实际生效参数，`inputs` 是全部父 ArtifactRef；提交 metadata 保存模型、政策、tokenizer、eval 等版本与执行状态。`Snapshot.write_rows` 是有界追踪/参考工具，不是贡献组件的正式计算入口。

| 输出通道 | 应保存的内容 | 数据文件格式 |
| --- | --- | --- |
| `data` | 本次完整主结果；空结果也显式物化 | Parquet |
| `attributes` | 分数、标签、重复或污染检测属性 | Parquet |
| `rejected` | 完整排除记录，不只保存数量 | Parquet |
| `errors` | 错误记录、原始字节或可回溯引用及原因 | Parquet |
| `decisions` | 逐条保留／排除／错误决定及 reason code | Parquet |
| `lineage` | 输入产物／记录到输出产物／记录的关系 | Parquet |
| `reports` | 质量政策切点、20 域映射、预注册验收条件、逐 seed 指标与检查结果 | Parquet |

以上每个分片都由 `commit` 自动生成独立标签，例如 `data/part-000000.parquet` 对应 `labels/data/part-000000.parquet`，正文与标签以文件 SHA 和逐条 ID 绑定；新组件的非 payload 标签列一并保留。`file_label_index.parquet` 仅作按文件总目录，不能替代独立标签。组件无需另写标签 Writer；具体字段、空表和验证规则见[逐文件标签契约](FILE_LABELS.md)。

正文快照默认 `artifact_kind="corpus"`。L3 准备阶段使用 `artifact_kind="attributes"`，`attribute_kind="quality"` 或 `"domains"`；主结果在 `attributes` 通道，按 `trace_record_id` 关联 `l2_parent_artifact_id` 对应的冻结 L2。不授予 `level`，不创建伪 L2。`input_level="L2"` 和 `target_level="L3"` 声明准备边界；`processing_state="partial"` 可保存部分属性，`"completed"` 必须覆盖完整 L2。评分属性已完成但聚类尚未完成时，L2 正文仍不升级。属性需实际消费自己的政策/映射产物，详见 [LAYERS.md](LAYERS.md)；当前模型/聚类执行器仍待接入。

提交正文产物时，以下字段定义必要的层级证据；提交校验不替代实际算法运行及其报告：

| metadata 字段 | 定义与层级要求 |
| --- | --- |
| `normalization_status` | normalize 的执行状态；L1 及以上须为 `completed`。 |
| `deduplication_status` | 在声明参考范围中执行去重的状态；L2 及以上须为 `completed`。 |
| `decontamination_status` | 按正式 eval 执行去污的状态；L2 及以上须为 `completed`，不能为 `eval_pending`。 |
| `dedup_reference_pool_artifact_id` | 实际用于跨源去重的冻结原数据集参考 Pool 产物 ID；L2 及以上必填。 |
| `evaluation_manifest_sha256` | 实际消费的封存 Eval Manifest 的 64 位小写十六进制 SHA-256；L2 及以上必填。 |
| `quality_scoring_status`、`clustering_status` | 质量评分与聚类的执行状态；L2 两项必须都是 `not_run`，L3/L4 两项必须都是 `completed`。 |
| `quality_policy_artifact_id` | 冻结质量模型、输入视图及 percentile 策略的产物 ID；L3/L4 必填。 |
| `domain_mapping_artifact_id` | 冻结细簇到 20 域映射的产物 ID；L3/L4 必填。 |
| `representation` | L3 的 `text` 或 `tokenized` 两种表示；省略时按正文解释。分词保持层级，不能把 L2 直接标成 tokenized。 |
| `text_parent_artifact_id` | Tokenized 表唯一的未分词正文父产物 ID，必须作为实际输入依赖；同一 L3 文档、内容 hash、质量和域保持一致。 |
| `tokenizer_id / tokenizer_revision / tokenizer_assets_sha256` | Qwen 训练 tokenizer 身份、固定资产版本和校验清单指纹；tokenized 必填，详细定义见参数文件。 |
| `add_special_tokens / append_eod / eod_token_id` | 分词时实际采用的特殊 token 与文档结束策略；tokenized manifest 固定这些值，开启 EOD 时逐条核对末 token。 |
| `specialized_validation_status` | 专项高质量验收状态；L4 须为 `passed`。 |
| `specialized_validation_artifact_id` | 该专项验收报告的版本化产物 ID；L4 必填，同时 metadata 与每条正文均须有合格的专项 `data_types`。 |

上述引用必须解析为已提交且实际消费的产物；不能只检查字符串已填写。L2 还需 `dedup_evidence_artifact_id/dedup_result_artifact_id/decontamination_evidence_artifact_id`；L3 还需同一 `l2_parent_artifact_id`、完整 `quality_attributes_artifact_id/domain_attributes_artifact_id`；L4 还需实际受验 `l3_parent_artifact_id`。这些字段的逐层检查及政策/验收报告接口详见 [LAYERS.md](LAYERS.md)。

处理指纹同时绑定输入数据内容和输入 manifest SHA-256；即使数据表字节相同，模型、域映射、验收或其他 metadata 改变也不能被当成同一输入契约复用。当前层级语义为 `2.0`、提交检查为 `1.2`；旧产物保留原样，不通过修改旧 manifest 补成新验收。

这些状态不是数据贡献者自行提高标签的快捷方式。未来对应 Workflow 应在真实计算、校验和证据固定后填写；目前尚未接通的执行器继续等待，不通过手工 metadata 宣称完成。

分布式出口使用 `TrackedParquetShardWriter` 委托原生 `ParquetWriter` 写分片及 receipt，由协调器 `adopt_fragments` 后统一提交。`attempt_root` 是当前 attempt 目录，且目录名等于 `attempt_id`；`application_id` 与 `attempt_id` 固定所属逻辑操作和尝试；`input_artifact_id` 指定声明的父产物，合流时可为空并从分区元数据读取；`channel` 指定上述通道，默认 `data`；`representation` 默认 `text`，未来 tokenized 出口声明 `tokenized` 以校验 `input_ids`。Writer 的 `name` 是 NeMo Stage 名称，不替代产物身份。

`expected_task_ids` 定义执行前计划的完整逻辑分区集合；`receipt_paths` 是实际完成分片的收据路径。两者分别作为 `adopt_fragments` 的计划与实际输入，不能用返回结果反推计划。收据的 `task_id` 表示预先计划的逻辑分区，`framework_task_id` 单独记录 NeMo 分配的运行时任务身份；两者不能混用。

当前出口按父产物中的业务 ID 生成一对一 lineage；归一化使用 `source_normalization=true`，另行校验原始来源定位。清洗 map 必须覆盖相同的完整 ID 集，丢行、重复 ID 或新 ID 都不能提交；需要拒绝时按保留/排除两路显式接线。多父与 Split/Merge 需扩展关系契约，不能套用一对一透传。

修改数据或参数时创建新 application 和产物；主动重跑创建新运行。失败保留尝试与部分输出，成功结果不覆盖。共享存储上的实际并发和故障语义须在部署环境验证。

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

面向改进分片、并发读写、资源调度、恢复和执行效率的贡献者。详细设置、已知规模边界与验收方法统一放在[SCALING.md](SCALING.md)；阶段参数的入口见[PARAMETERS.md](PARAMETERS.md#每个阶段从哪个文件开始)。

**独立模块位置：`curator_pretrain/infra/`。** 负责分片、批量 I/O、资源、并发占用、恢复、独立 trial 队列和环境检查。按[Infra 代码归位表](REPOSITORY_DESIGN.md#infra-design)维护实现，工程接口继续接入原有主线。

**代码落点**：Reader/Writer 的工程适配见 `infra/pipeline_io.py` / `infra/native_io.py`，来源解析见 `stages/s01_normalize/source_readers.py`，I/O 参数见 `artifact_io.py`，分片恢复见 `fragments.py` / `fragment_recovery.py`，并发占用见 `execution_journal.py`，执行器兼容见 `runtime.py`，独立 trial 队列见 `proxy_dispatch.py`，环境检查见 `environment.py`。镜像和锁文件保留在 [environment/](environment/)，状态见 [ENVIRONMENT](ENVIRONMENT.md)。运行调参不必修改算法；公共默认或执行行为变更才进入源码，并同步参数定义及 SCALING。

**分工边界**：正文构造/清洗/匹配政策留在业务阶段，DAG 和依赖等待留在 orchestration，产物身份、复用资格与等级验收留在 core。实际执行控制在 `infra/operation_runner.py`，追踪事务在 `orchestration/tracked_run.py`，来源封存操作在 `stages/s01_normalize/ingestion.py`；infra 复用 NeMo Reader/Writer、Resources 和执行器，不再实现一套调度框架。

`validation-plan --kind infrastructure` 给出共用检查计划，按实际改动声明适用范围；它不执行测试，也不签发通过证据。涉及 L2 或模型效果的对照仍需实际冻结的 Pool/eval。

1. 冻结原数据、参考Pool、eval、处理政策及代码，先给出瓶颈测量与可复现基线。
2. 优先复用NeMo的Reader、Pipeline、Resources和Ray执行器，只补缺少的接线；工程调整不得改变正文、去重/去污结果和层级门槛。
3. 验证完整性、故障恢复与实际资源效率，再扩大规模；提交与基线的结果差异、性能范围和未通过边界。涉及Proxy时也验证独立任务的调度与失败隔离。
4. 参数和执行行为变更发布新版本，附证据与回退方式；性能提升不代替算法或训练效果验收。

改变分片/提交时还需验证[每个文件的独立标签链接](FILE_LABELS.md)：完整覆盖、错配拒绝、原件只读、恢复/刷新和 trace，不只检查总目录存在。

本路线不改变数据贡献者的操作步骤。若改动影响正文或选择结果，同时走第二类组件贡献的配对方法验收。

## 共用参考：组件参数与选择依据

以下值来自当前代码及项目配置。**参考默认值不是对全部语种或领域已经验证的最优超参数。** 数据贡献先沿用已发布策略；改变语义参数按路线 B 或组件协议验证。

### 层级设定的维护位置

NeMo 原生 `DocumentBatch`、文本 Reader/Writer 和去重算法没有项目专用的 L0–L4 默认设置。这套语义由以下 recipe 模块负责；不应为改标签而重写 NeMo 算法。

| 文件 | 与层级相关的职责 |
| --- | --- |
| [contracts.py](curator_pretrain/core/contracts.py) | 五级枚举、语义版本、L2/L3/L4 必要状态与证据字段、L4 类型约束。 |
| [tracking.py](curator_pretrain/orchestration/tracked_run.py)、[source_adapter.py](curator_pretrain/stages/s01_normalize/source_adapter.py) | 原始快照标 L0；normalize 写 L1 和语义版本；单纯清洗仍保持 L1。 |
| [pipeline.py](curator_pretrain/orchestration/pipeline.py)、[reference_pipeline.py](curator_pretrain/orchestration/reference_pipeline.py) | 正式/参考入口的停止点与实际产物等级，避免参考去重或清洗提前升级。 |
| [artifacts.py](curator_pretrain/core/artifacts.py) | 提交时校验正文等级与记录一致、状态门槛、L2 无评分聚类列、L3 同时有分数与域、独立属性产物。 |
| [file_labels.py](curator_pretrain/core/file_labels.py) | 所有层级/来源的逐文件 Parquet 标签与总目录；投影已有标签，校验文件 SHA、记录身份与值，不计算模型属性或授予层级。 |
| [boundaries.py](curator_pretrain/core/boundaries.py)、[reports.py](curator_pretrain/core/reports.py) | 实际消费的去重/去污依赖、同一完整 L2 cohort、真实政策/20 域映射、协议/逐 seed 结果与 L4 对应关系；不是只核对报告 ID。 |
| [inputs.py](curator_pretrain/orchestration/inputs.py) | `--from-l1` 校验当前语义的 L1；原始 L0 只能走 `--from-l0` normalize。参考 Pool 可为未评分 L1/L2。 |
| [validation.py](curator_pretrain/core/validation.py)、[cli.py](curator_pretrain/orchestration/cli.py) | 计划中报告层级边界；CLI 区分 ingest/normalize/clean/dedup/decontam，并报告 eval 目录与真实材料状态。 |

### Normalize、清洗、Marin 去重与去污

语义参数统一维护在 [marin-profiles.json](configs/sources/marin-profiles.json)，每一项的定义、单位、默认值、调整影响及出处见 [PARAMETERS.md](PARAMETERS.md)。运行配置不再重复抄录一套去重默认值。内置来源绑定也在该文件，算法代码不含来源名单或路径判断。

| 操作 | 优先复用的 NeMo 能力 | 为 Marin 补齐的差异 |
| --- | --- | --- |
| Normalize | BaseFileReader、ParquetReaderStage、Modify、Score、Exact Workflow、Filter、Writer | 原始定位/统一标签、文本转换、128 字符空白压缩、XXH3 内容 ID、完整 errors/rejected/lineage；源内 exact 跨声明的所有分片 |
| 跨源 exact | 原生 ExactDuplicateIdentification / ExactDeduplicationWorkflow 的读写、shuffle 与分组 | 新增通用 `precomputed_hash_field` 与 `order_fields`，复用项目的 XXH3 和固定代表优先级；旧调用仍默认 MD5 |
| Fuzzy 候选 | 原生 MinHashStage 的 IO/lifecycle、LSHActor/Stage 的 shuffle、BucketsToEdgesStage、ConnectedComponentsStage | 签名和 band 哈希使用 pinned dupekit；NeMo 原生同名参数不保证产生相同签名，不能只改 5/286/26 就宣称相同 |
| 候选核验与保留 | Reader、属性 join、Filter、追踪 Writer | 固定 word 3-gram containment 内核和声明式保留 profile；检测、决定和完整排除分开留存 |
| Benchmark 去污 | Reader、Modify、Score、Filter、Writer、Pipeline | pinned 特征与例外内核、源内/跨源 DF、完整 union manifest 门槛、Bloom 和致因 hash→eval 索引 |

`precomputed_hash_field` 是已有内容哈希列名，默认 `None` 时保持 NeMo 原有 MD5；提供时必须关闭 `normalize_text`。`order_fields` 是组内代表优先级的升序列名列表，默认不指定以兼容旧 API；项目传入唯一的规范顺序 rank，保证代表可复现。参数相同不替代 native 运行验证。

记签名分量数为 k、band 数为 b、每 band 分量数为 r，则 r=k/b。字符 shingle 集合的 Jaccard 相似度为 s 时，理想独立 MinHash 下至少一个 band 碰撞的概率近似 `1-(1-s^r)^b`。这里 s 解释候选概率，不是删除阈值。

成员与代表的 distinct word n-gram 集合记为 U_m、U_r，定向包含率为 `|U_m ∩ U_r| / |U_m|`，Jaccard 为 `|U_m ∩ U_r| / |U_m ∪ U_r|`；核验采用前者的 0.75 阈值。小簇扫描、大簇稀有探针及候选截断顺序均保留 pinned 内核规则。当前遇生产大簇拆分/分批边界直接报错，不静默以另一规则处理。

### Benchmark 去污材料与判定

你提供的联合清单已原样接入；实际文件在 `/mnt/shared/team/Data/Curator/eval_bench` 物化，与 L0–L4 同级。目录、实际数据、去污提取和模型评测 verifier 是不同对象，版本与选择规则见 [EVAL_BENCH.md](EVAL_BENCH.md)。单个数据集已下载不代表整个联合清单已封存。

[联合目录](configs/decontamination-union-catalog.json) 是待物化的覆盖合同，不是 eval 数据。完整清单合并 34 项具名要求、7 类留出集及 Marin 参考，共 379 个目录目标（268 个必需、111 个纯 best-effort）。模板/封存字段的全部定义、路径约束、实际行数与 scope 校验见 [PARAMETERS.md](PARAMETERS.md)。`eval-catalog`、`eval-template` 可先执行；`eval-check` 和 `run --until decontam` 必须等实际材料，不能以目录代替。

去污以 13 个 whitespace words、双换行段、0.5 overlap、普通分支至少 2 个不同特征为基线。短整条记录、单特征及整条 fallback 由完整 pinned 内核处理。污染标记来自致因命中集合，不能仅用 max overlap。公共特征使用文档频率 DF，在一篇文档内计一次，并同时从 overlap 分子、分母中排除。生产参考 Bloom 容量是 50000000 个特征、单特征 FPR 为 1e-9，不能误用辅助函数的 1000000 默认值。

输出保留全部命中正文、逐条决定、公共特征证据和 hash→target/eval ID 的 Parquet 索引；不是只保留每 shard 8 条样例。Eval Manifest 2.2 用 `reference_id` 区分 Marin 的验收模式：LMH 检查必需任务加载、真实非空 leaf 数与行数；AA 等强制套件逐条检查特征和自匹配。不能把 LMH 的“必需加载”误解成全部记录必须 self-match，也不能用 LMH 身份放松其他套件。无特征的 LMH 原记录仍保留。字段及版本迁移见 [Eval 说明](EVAL_BENCH.md)。Bloom 缓存也用 Parquet binary 列保存。Literal 共享片段、误报/漏报与真实注入审计仍属验收内容，Bloom 结果不代替这些检查。

### Marin Dedup：误删和漏检的反面案例

以下提醒用于审查当前基线及设计验证集。表中的 A/B/C 是文档代号，不是评分等级；containment 是成员 distinct word 3-gram 被代表包含的比例。来源例外只通过具名 profile 声明，原始正文与排除证据必须保存。

| 反面案例 | 原因与可能结果 | 贡献者必须检查 |
| --- | --- | --- |
| A 与 B、B 与 C 命中同一个候选连通分量，但 A 与 C 不满足核验 | 候选关系可传递，最终可删除关系不能直接传递；整簇只留一篇会误删。 | 保留 candidate→核验→代表→决定证据；链式样例确认非重复成员仍生存，不用 CC 代替 containment。 |
| 法条、代码或题目共享大量模板，只改一个否定词、数值、答案或调用参数 | 3-gram containment 可能仍超过 0.75，语义关键差异被删；`novel_tokens` 只是诊断，不是自动保护门槛。 | 对 specialized/code/math 分层审计误删。确需保留 fuzzy 时提交 profile 和证据；exact、decontam 继续执行，不能因 L4 自动豁免。 |
| 两篇长文前 500000 字符一致，后文包含不同推理或长上下文 | MinHash 只看截断前缀；核验也最多看每篇前 8388608 字符，独有尾部可能不参与最终判断。 | 原正文虽完整保存，仍可能整篇被排除；长文需专门审计尾部价值，修改视图必须作为新方法验证。 |
| 中文长串没有空白，或有效文本不足 3 个 whitespace words | Marin 对不足 n 个词的非空文本使用整条 casefold 文本作为单一 shingle；近似内容只要有字面变化就可能不相等，不具备通常滑窗的部分重合。 | 保留该短文本 fallback，并做语种/长度分层召回；不要误说成空集合，也不要把 Qwen BPE 数当作 word 数。 |
| 仅改写、同义替换或有限 LSH/posting 候选未覆盖某个相似文档 | MinHash/LSH 是候选召回，稀有探针和候选上限也会漏检；exact 不承担近重复检测。 | 审计漏检及候选召回；不能把“未标记重复”解释成无任何重复。 |
| 候选大簇超过本适配的物化/核验边界 | 上游有采样、拆分与分批流程，当前项目尚未迁完。 | 当前直接停止，不静默抽样后发布“全量已去重”；先完成生产集成再扩大规模。 |

规则依据：[Marin 核验内核](https://github.com/marin-community/marin/blob/e19b29901a8da95c5898d38973448ecf61509fa2/lib/marin/src/marin/processing/classification/deduplication/cluster_verify.py)、[簇处理](https://github.com/marin-community/marin/blob/e19b29901a8da95c5898d38973448ecf61509fa2/lib/marin/src/marin/processing/classification/deduplication/cluster_dedup.py)。这些限制不通过悄悄改变基线参数修复；改进使用新 profile/组件版本并完成验证。

### Marin Decontam：不能把未命中等同于没有污染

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

`initial_mixtures` 生成初始候选，其函数参数如下。下面的 `count`、`temperature`、`strengths` 是当前库函数参数，尚不是 `main.json` 支持的额外字段。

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
| 任务 | 新增来源 / 固定 L1 的新清洗方法 / 新组件，目标与预期变化 |
| 接入 | 允许修改的源码与 slot；短命令或 Python 入口 |
| 固定输入 | ArtifactRef 及 manifest SHA-256、参考 Pool、方法与版本 |
| 参数与标签 | 全部有效参数及定义/单位/依据；level、data_types、language 及依据 |
| 输出 | 主结果、排除、错误、逐条决定、lineage 与产物引用 |
| 验证 | 判定条件、实际执行模式、已完成证据和报告位置 |
| 等待项 | 尚未到位的 eval、执行器、模型、环境或准入门槛 |

接手后先核对输入身份、参数与执行边界。完整 eval 尚未封存时保留等待状态；发布始终产生新的方法、数据或 Pool 版本，并保留旧结果。
