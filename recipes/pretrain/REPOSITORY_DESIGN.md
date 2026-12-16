# 仓库设计与贡献代码位置

> **[第七版双入口](PIPELINES.md)**　[单域 Test](curator_pretrain/orchestration/domain_test/README.md) · [全局 Product](curator_pretrain/orchestration/product/README.md) · [验收](STREAMING_MATRIX.md)

**执行入口**　[Domain Test](curator_pretrain/orchestration/domain_test/) 和 [Product](curator_pretrain/orchestration/product/) 各自维护计划、验收和说明。共用 [入口分派](curator_pretrain/orchestration/plans.py)、[域规则注册](curator_pretrain/registry/domain_hooks.py)、[流式执行](curator_pretrain/streaming/occurrences.py) 和 [直接核验](curator_pretrain/streaming/verification.py)。infra 管资源，core 管契约与缓存，streaming 管共享算子，stages 保留 NeMo 接口。

下文标为「旧图」的内容仅供历史回放。新任务按第七版模板执行。

> registry/l0_annotations.py 管理只读绑定。infra/route_index.py 为域视图登记行组。orchestration/independent_graph.py 管理属性依赖。生产准入仍由发布校验决定。 [接入与验收](L0_L2.md)

[比较清单](curator_pretrain/registry/comparison_pool.py)冻结候选和历史成员。[评测策略](curator_pretrain/registry/domain_eval.py)解析公共与各域清单。[保护组](curator_pretrain/orchestration/protection_groups.py)按实际记录分组，返回各域产物与等待状态。[执行示例](POOL_EVAL.md)。

## 六域完整配方与实际 DAG

`curator_pretrain/domain_recipes/` 是已落地的配置包：`default/l0`、`default/l1`、`default/l2` 定义六个组合步骤，六域 manifest 固定继承；各域分别维护参数、环境、验收和 GUIDE。[_template](curator_pretrain/domain_recipes/_template/DOMAIN_CONTRIBUTOR_TEMPLATE.md) 不可路由。[domain_catalog.py](curator_pretrain/registry/domain_catalog.py) 解析继承/源码身份，[domain_dispatch.py](curator_pretrain/orchestration/domain_dispatch.py) 解析比较政策与有效配置，[pipeline_graph.py](curator_pretrain/orchestration/pipeline_graph.py) 实际调用步骤。`domain_views.py` 输出完整、未改行的派生域视图；这是分类视图，不是把其他域登记为拒绝数据。

**旧图**　L0 → L1 包含域清洗与源内 Exact。[默认流程](curator_pretrain/orchestration/pipeline_graph.py)先选全局 Exact 代表，再做 Fuzzy 和去污。[三分支诊断](curator_pretrain/orchestration/independent_graph.py)分别生成属性，最后由 [independent_selection.py](curator_pretrain/stages/s02_curation/independent_selection.py) 核对代表和保护范围。L3 仍共享 `s03_quality_domains/`；Data Mix 统一命名为 `s03_data_mix/`（保留旧 Python 导入别名）。目录前缀是模块名称，不赋予层级；L4 本轮暂缓。共享算法仍唯一实现，不复制六份 Reader/执行器。参数单一权威位置及支持/验收边界见 [DOMAIN_RECIPES](DOMAIN_RECIPES.md)。

当前新增实现位于 stages/s02_curation/native_dedup.py、native_policy.py、domain_rules/ 和 gpu_decontamination/。NeMo维持执行框架；GPU去污仅补缺少的计算。Substring通过现有registry接入，未选择时不运行。新依赖与验收边界见[环境](ENVIRONMENT.md)、[GPU去污](GPU_DECONTAMINATION.md)。


这页说明预训练 recipe 的目录职责、模块关系，以及不同贡献者应该修改哪里。操作步骤见 [README](README.md#contribution-locations)，参数定义见 [PARAMETERS](PARAMETERS.md)，数据层级与验收见 [LAYERS](LAYERS.md)。

**分层目录已经落地。** `core/`、`infra/`、`orchestration/`、`registry/`、`shared/` 和四阶段 `stages/` 保存唯一实现；来源和标签政策分别位于 `configs/sources/`、`configs/labels/`。旧 Python 导入通过 `_compat/` 转发到同一模块，旧配置路径是兼容符号链接，不另存一套实现。当前可运行范围以 [README 的执行边界](README.md#开始前管线运行条件与执行边界)为准；目录迁移不代表规模或 GPU 验收已经通过。

## 先区分三种职责

| 负责方 | 具体负责什么 | 贡献时怎么做 |
| --- | --- | --- |
| NeMo Curator 原生库 | 读取、正文变换、评分和过滤、Parquet 写出、Stage 执行，以及已有的提取和去重能力 | 先查根目录的 `nemo_curator/`，组合或扩展现有组件。不要在 recipe 重写 Reader、调度器或通用过滤框架。 |
| 固定版本 Marin | 来源实际分支的正文构造、来源例外、normalize、去重核验和去污语义 | 以 `e19b29901a8da95c5898d38973448ecf61509fa2` 为参考，对照实际调用链与有效参数。参数相同不等于行为已经验证一致。 |
| 本项目 recipe | 来源配置、版本化组件选择、稳定 ID、标签、排除证据、产物追踪与层级验收 | 把差异写成配置或薄适配，通过主线执行并保存证据；不按文件名硬编码来源分支。 |

`recipes/pretrain/` 是预训练方案的工作区，`curator_pretrain/` 是它可以导入和执行的 Python 包。两者都属于这个 fork；NeMo 原生计算组件仍在仓库根的 `nemo_curator/` 中。

## 实际目录分别做什么

```text
recipes/pretrain/
├── README.md                   # 按贡献任务组织的操作指南
├── REPOSITORY_DESIGN.md         # 本页：职责、依赖及当前代码位置
├── SCALING.md                   # Infra 参数、规模边界与性能验收
├── environment/                # 已有：运行环境锁和镜像构建声明
├── configs/
│   ├── stages/                 # 各阶段建议参数和默认模型选择
│   ├── sources/                # 来源配方、字段映射和来源例外
│   └── labels/                 # 标签词表、别名和提取政策
└── curator_pretrain/
    ├── orchestration/          # 命令入口、业务 DAG 和运行编排
    ├── core/                   # 字段契约、产物身份、追踪和验收
    ├── infra/                  # 分片、I/O、资源、故障恢复和任务队列
    ├── registry/               # 组件登记、查找与参数检查
    ├── shared/                 # 真正跨阶段共用的小型适配
    ├── _vendor/                # 已有：固定参考版本的必要语义内核
    └── stages/                 # 按业务阶段组织适配与调用
        ├── s01_normalize/      # L0 接入、来源正文构造、域清洗、源内 Exact 与排序 → L1
        ├── s02_curation/       # 跨源去重、去污、代表核验 → 正式 L2 或 L1 诊断
        ├── s03_quality_domains/ # 评分、分桶、聚类和 20 域 → L3 正文
        └── s03_data_mix/       # L3 分词、库存、CLIMB 配比搜索
```

### 配置与说明文件

| 位置 | 用具体例子说明职责 | 当前实际维护位置 |
| --- | --- | --- |
| `README.md` | “我有一份新数据”“我改了清洗方法”“我想优化分片”分别怎样参与 | [贡献指南](README.md)；初次运行另看 [START_HERE](START_HERE.md)。 |
| `configs/stages/` | 比如去重的字符 n-gram 长度、去污 overlap 阈值、Parquet 批大小；定义和影响必须有文档 | [四阶段 JSON](configs/stages/)与 [parameters/](parameters/)。运行配置通过 `stage_parameters` 选择文件。 |
| `configs/sources/` | 比如某来源用 `content` 作正文、用 `sha1_git` 作原 ID，或先把题目和解答拼成正文 | 维护 [source-recipes.json](configs/sources/source-recipes.json) 的完整配方和绑定，以及 [marin-profiles.json](configs/sources/marin-profiles.json) 的处理政策；选择指南见 [SOURCE_RECIPES](SOURCE_RECIPES.md)。 |
| `configs/labels/` | 定义标签允许值、别名怎样转成标准值、哪些提取规则可以使用 | 来源子标签由 [sublabel-profiles.json](configs/labels/sublabel-profiles.json) 与 [sublabels.py](curator_pretrain/stages/s01_normalize/sublabels.py) 配置和提取，接入 Normalize；使用说明见 [SUBLABELS](SUBLABELS.md)。层级、`data_types` 等契约仍由 [contracts.py](curator_pretrain/core/contracts.py)、[config.py](curator_pretrain/orchestration/config.py)、[labels.py](curator_pretrain/core/labels.py) 检查；标签契约与来源提取分开维护。 |

来源配方声明“这一种来源怎样处理”，阶段参数声明“这一类算法怎样工作”，标签声明“如何描述记录”。`data_types=["math"]` 不会自动执行 Numina 的字段过滤；目录名 `L2` 也不构成 L2 验收。

**`configs/labels/` 与运行结果的 `labels/` 不是同一处。** 前者用于维护标签政策；后者在源码仓库外的产物目录中，保存每个实际文件对应的 Parquet 标签与 SHA 绑定。逐文件布局见 [FILE_LABELS](FILE_LABELS.md)。

### Python 代码分工和现有文件

| 目标位置 | 它具体做什么 | 现在从哪里找 |
| --- | --- | --- |
| `orchestration/` | 接收命令；确定业务步骤、依赖和停止点；调用 core 的复用检查及 infra 的执行/恢复能力。计算仍交给 NeMo | [cli.py](curator_pretrain/orchestration/cli.py)、[pipeline.py](curator_pretrain/orchestration/pipeline.py)、[pipeline_graph.py](curator_pretrain/orchestration/pipeline_graph.py)、[dag.py](curator_pretrain/orchestration/dag.py)、[orchestration.py](curator_pretrain/infra/operation_runner.py)、[automation.py](curator_pretrain/orchestration/automation.py)。`pipeline.py` 保留业务编排；阶段操作在各 `stages/*/operations.py`，执行器、任务与 Writer 在 `infra/pipeline_io.py`、`infra/native_io.py`。 |
| `core/` | 规定记录必需字段、产物身份、输入依赖、标签和层级证据；定义提交与复用必须满足的一致性规则 | [contracts.py](curator_pretrain/core/contracts.py)、[artifacts.py](curator_pretrain/core/artifacts.py)、[tracking.py](curator_pretrain/orchestration/tracked_run.py)、[boundaries.py](curator_pretrain/core/boundaries.py)、[file_labels.py](curator_pretrain/core/file_labels.py)、[reuse.py](curator_pretrain/core/reuse.py)、[semantic_identity.py](curator_pretrain/core/semantic_identity.py)。工程存储与锁实现可拆到 infra，语义和验收规则留在 core。 |
| `infra/` | 批量 I/O、分片执行、CPU/GPU 资源控制、并发占用、故障恢复、独立 trial 队列和环境检查；调用现有 NeMo 执行能力 | [artifact_io.py](curator_pretrain/infra/artifact_io.py)、[fragments.py](curator_pretrain/infra/fragments.py)、[fragment_recovery.py](curator_pretrain/infra/fragment_recovery.py)、[execution_journal.py](curator_pretrain/infra/execution_journal.py)、[runtime.py](curator_pretrain/infra/runtime.py)、[proxy_dispatch.py](curator_pretrain/infra/proxy_dispatch.py)、[environment.py](curator_pretrain/infra/environment.py)。Reader/Writer 的通用工程部分另从现有 Stage 中提取，边界见[独立 Infra 设计](#infra-design)。 |
| `registry/` | 保存“组件名＋版本＋接入位置 → 工厂函数、参数定义、默认值”的目录，供配置选择 | 当前为 [extensions.py](curator_pretrain/registry/extensions.py)。这里称作 tool bank；它是组件登记表，不是另一套计算引擎，也不是把算法都复制进来的目录。 |
| `shared/` | 放确实跨阶段使用、且不属于契约、工程执行或某个阶段的小型适配 | 目前包含统一路径 `paths.py` 和 Arrow 物理字段视图 `arrow.py`。I/O、资源与执行器兼容控制明确归 infra；不能因为被多处调用就全部塞进 shared。 |
| `_vendor/` | 保存来源转换和去污的固定参考内核；旧Marin Dedup只供明确的legacy对照，默认去重由NeMo原生执行 | 已有 [marin_sources.py](curator_pretrain/_vendor/marin_sources.py)、[marin_cluster.py](curator_pretrain/_vendor/marin_cluster.py)、[marin_decon.py](curator_pretrain/_vendor/marin_decon.py)。保留来源、版本和许可信息，改变参考行为须显式版本化。 |
| **旧图** `stages/s01_normalize/` | 封存 L0、读取原字段和位置、正文构造、归一化、域清洗、内容哈希和源内 Exact，排序发布 L1 | [rules.py](curator_pretrain/stages/s01_normalize/rules.py)、[source_readers.py](curator_pretrain/stages/s01_normalize/source_readers.py)、[raw_formats.py](curator_pretrain/stages/s01_normalize/raw_formats.py)、[source_preparation.py](curator_pretrain/stages/s01_normalize/source_preparation.py)、[source_recipes.py](curator_pretrain/registry/source_recipes.py)、[source_adapter.py](curator_pretrain/stages/s01_normalize/source_adapter.py)、[l0_import.py](curator_pretrain/stages/s01_normalize/l0_import.py)。 |
| `stages/s02_curation/` | 固定参考 Pool 下跨源 exact/fuzzy；固定 eval 下去污，完整通过后发布 L2 | [marin_nemo.py](curator_pretrain/stages/s02_curation/marin_nemo.py)、[dedup.py](curator_pretrain/stages/s02_curation/dedup.py)、[decontamination.py](curator_pretrain/stages/s02_curation/decontamination.py)、[evaluation_references.py](curator_pretrain/stages/s02_curation/evaluation_references.py)。来源 Stage、清洗 Stage、共享选择 Stage 和通用 I/O 分别归入对应阶段及 infra；`stages/common/native_stages.py` 仅保留旧接口导出。 |
| `stages/s03_quality_domains/` | 从固定 L2 生成评分/分桶和聚类/域属性，再联合为 L3 正文 | 当前相关代码是 [quality.py](curator_pretrain/stages/s03_quality_domains/quality.py)、[model_configuration.py](curator_pretrain/stages/s03_quality_domains/model_configuration.py)、[_vendor/marin_cluster.py](curator_pretrain/_vendor/marin_cluster.py)，以及产物契约；正式模型和域构建执行仍需接入和验收。 |
| `stages/s03_data_mix/` | 从 L3 正文派生 Qwen token 表；按 20 域库存提出权重；定义 Proxy 实验、评测目标、预测和选配方 | [mix.py](curator_pretrain/stages/s03_data_mix/mix.py)、[workflow_mapping.py](curator_pretrain/stages/s03_data_mix/workflow_mapping.py)、[workflow_index.py](curator_pretrain/stages/s03_data_mix/workflow_index.py)。trial 定义属于阶段④，执行队列 [proxy_dispatch.py](curator_pretrain/infra/proxy_dispatch.py) 归 infra。现有库存/溯源及调度基础不等于训练评测已接通；实际后端仍待验收。 |

“薄适配”指只补缺少的语义和字段衔接。例如写一个确定性的题答拼接函数，再由 NeMo `Modify` 调用；不另写遍历全部文件、开 worker、过滤并保存的新框架。`ProcessingStage` 是 NeMo 的一步计算单元，`Pipeline` 把这些单元连接起来。

<a id="infra-design"></a>

### 独立 Infra：范围、代码归位和贡献边界

**`curator_pretrain/infra/` 已是独立模块，与四个业务阶段平级。** 它解决“计算怎样稳定、高效地运行”，不决定“正文怎样构造、哪些记录删除、是否达到 L2”。维护下表中的实际文件；新增能力继续接入同一主线。

| Infra 范围 | 当前代码位置 | 与其他模块的边界 |
| --- | --- | --- |
| 批量读取、写入与分片 | [artifact_io.py](curator_pretrain/infra/artifact_io.py)、[curator_stages.py](curator_pretrain/stages/common/native_stages.py)、[source_readers.py](curator_pretrain/stages/s01_normalize/source_readers.py)、[fragments.py](curator_pretrain/infra/fragments.py) 的工程部分 | 批大小、并发 Writer、分片回执等可归 infra；原始格式的正文提取、来源定位语义与 normalize 仍属于阶段①，域清洗同属阶段①，跨源匹配规则属于阶段②。继续复用 NeMo Reader/Writer。 |
| 资源与执行器接入 | [runtime.py](curator_pretrain/infra/runtime.py)、[scaling.py](curator_pretrain/infra/scaling.py)及现有 NeMo Stage 的资源声明 | infra 适配 NeMo `Resources` 和既有 Ray/Xenna 执行器，不重建集群调度器；业务 DAG 顺序和依赖阻塞由 orchestration 决定。 |
| 并发占用与故障恢复 | [execution_journal.py](curator_pretrain/infra/execution_journal.py)、[fragment_recovery.py](curator_pretrain/infra/fragment_recovery.py)，以及 [orchestration.py](curator_pretrain/infra/operation_runner.py) 的执行控制部分 | 锁、占用、回执恢复和重试机制归 infra；哪些请求允许复用、产物身份及提交是否有效由 core 判断。已有复用模块需按此边界拆分。 |
| 多节点独立 trial 队列 | [proxy_dispatch.py](curator_pretrain/infra/proxy_dispatch.py) | infra 接收冻结的 trial，处理资源、排队、超时和失败隔离；阶段④提供训练/评测适配与实验定义，core 校验报告。单个 trial 可连续 train→evaluate，不等待所有 trial 的训练阶段结束。当前调度基础不代表真实训练评测后端已验收。 |
| 环境身份与镜像接入 | [environment.py](curator_pretrain/infra/environment.py)、[environment/](environment/)，说明见 [ENVIRONMENT](ENVIRONMENT.md) | 镜像构建声明和锁文件留在 recipe 的 environment 目录；运行环境检查属于 infra，身份随产物追踪记录。构建声明、实际镜像 digest 和运行验收分别报告。 |

依赖方向是：业务阶段和 orchestration 调用 infra；infra 通过明确接口使用 core 的身份与契约。core 的字段及等级定义不依赖具体队列或 Ray worker，infra 不通过导入某个来源的专用政策决定数据去留。底层能力缺失时优先扩展 NeMo，recipe 只保留项目所需的薄接线。

Infra 贡献交付瓶颈基线、有效工程参数、性能范围、结果一致性和失败恢复证据；具体检查与规模边界集中在 [SCALING](SCALING.md#infra-贡献路线)。涉及数据布局时还需核对[冻结 DF 布局](#df-为什么要求冻结-normalize-布局)、逐文件标签和产物身份。改变正文、保留集合或 DF 抽样语义时，同时走方法变更验收，不能仅凭吞吐提升发布。

## 数据和模块怎样连接

主体数据路径：

1. **旧图** **L0 → L1（阶段①）** 从上游原件定位记录，按来源构造正文、归一化、域清洗和非空检查，更新内容哈希，再按源内 Exact 政策筛选并排序。每个来源只发布一次正式 L1。
2. **L1 → L2（阶段②）** 默认在固定比较池中去重，再按保护范围去污。正式 L2 保持未评分、未聚类、未分词。[三分支诊断](POOL_EVAL.md#单独生成-exactfuzzy-和去污属性)在域清洗后分支，结果停在 L1。
3. **L2 → L3 正文（阶段③）**：评分与 percentile 分桶、Marin 式聚类并合并到 20 域，分别保存属性，齐备后联合为 L3。单路属性不单独升级数据层级。
4. **L3 正文 → L3 tokenized 与 Mix（阶段④）**：保留正文版，另存 Qwen tokenized Parquet；随后按 CLIMB 的候选采样 → Proxy 训练 → 评测 → Predictor/选择循环。训练需要的 `.bin/.idx` 仅是可重建派生缓存。专项 L4 另有验收，分词不会自动升级。

新清洗方法从同一冻结 L0 分出 A/B 两组，各自产出 L1，固定同一套后处理参数与比较范围。具体流程见[贡献路线 B](README.md#路线-b从同一个-l1-贡献新的清洗方法与候选数据)。

模块依赖应遵守以下规则：

- 命令与编排层解析配置、检查依赖，调用已选组件和阶段；不在命令函数里写来源转换算法。
- Infra 提供执行、I/O、资源和恢复接口；业务 DAG、清洗/匹配政策、层级验收分别由 orchestration、业务阶段和 core 维护。
- 阶段组合 NeMo 能力，使用公共契约、产物提交和追踪接口；需要多个阶段共享逻辑时才提取到公共模块。
- 组件登记层描述“怎样找到组件”，组件工厂返回 NeMo Stage；模型加载放在 Stage 生命周期中，不在导入登记模块时启动。
- 公共契约和提交能力不反向依赖某个来源的专用规则；阶段验收细则通过明确边界接入，避免循环导入。
- `_vendor` 保持可与固定上游对照的语义；来源身份与配方选择放在配置/注册层，不向内核添加文件名判断。

### 这些名词表示什么

| 名词 | 在本项目里的具体含义 |
| --- | --- |
| CLI | 命令行入口，例如 `python -m curator_pretrain run`。负责接收选择和参数。 |
| DAG | 步骤依赖图，例如去污必须等待去重结果和实际 eval；缺 eval 不应阻止独立的上游接入。 |
| Infra | 基础设施代码，负责分片、I/O、资源、故障恢复、任务队列和环境接入；支撑各阶段运行，不直接定义数据处理政策。 |
| 契约（contract） | 输入输出必须满足的规则，例如正文列类型、ID 保留、L2 必须完成的证据。违反时停止，不能只改标签绕过。 |
| Artifact / ArtifactRef | Artifact 是一份固定版本的处理产物；ArtifactRef 用产物 ID、位置和 manifest SHA 固定引用它，不依赖“latest”目录。 |
| manifest | 产物清单，记录文件、校验和、输入、参数和处理身份。不是训练正文。 |
| lineage | 父子来源关系，例如某条 L2 记录来自哪个 L1、哪个 L0 文件和位置。拆分/合并要记录完整父子关系。 |
| cache / reuse | 请求语义、源码与输入身份匹配且产物校验通过时，复用已完成结果；不是找到同名文件就跳过。 |
| registry / tool bank | 可选择组件的登记表，包含版本、接入位置和参数定义；注册成功不代表主线已调用或验收通过。 |
| 来源配方（source recipe） | 一个来源的完整组合：文件范围、字段映射、正文构造、过滤顺序与 normalize 例外。 |

### DF 为什么要求冻结 normalize 布局

DF 是 document frequency，即某个匹配特征出现于多少篇文档；同一文档内重复出现只计一次。这里用于**阶段②去污**：找出语料里普遍存在的公共表达，在污染匹配时屏蔽这些特征，减少模板文字造成的误判。它不删除正文，也不是质量评分。

两条路线均从正式 L1 定位**冻结的归一化 DF 基线**。清洗配方变化时，由 [df_views.py](curator_pretrain/stages/s01_normalize/df_views.py) 从同一 L0 重建基线。当前实现按来源的 normalize 分片顺序、片内行顺序取前缀，不能换成清洗后数据或随机抽样。按标签重新排序、合并或拆分文件，可能改变抽样文档、DF 和公共特征屏蔽集合，因此不能一律当作纯速度优化。

相关现有实现是 [decontamination.py](curator_pretrain/stages/s02_curation/decontamination.py) 的 `normalized_df_inputs`、`common_feature_drop_sets`，主线调用在 [pipeline.py](curator_pretrain/orchestration/pipeline.py)，输入证据检查在 [boundaries.py](curator_pretrain/core/boundaries.py)。参数位于 [阶段② JSON](configs/stages/02-clean-dedup-decontam.json) 的 `parameters.decontamination.common_features`，逐项定义见 [阶段②参数](parameters/02-clean-dedup-decontam.md)。有代码不代表跨布局和生产规模对照已经完成。

因此，按标签重分片应发布**独立视图/导出产物**：保留原 normalize 产物与顺序，记录父 ArtifactRef、新布局版本和记录映射，DF 仍引用原冻结视图。若有意更换 DF 的 normalize 布局，则需新版本及结果对照，不能覆盖旧视图或沿用旧去污证据。这是布局变更的贡献要求，不表示已有通用的按标签导出 CLI。

## 不同贡献者把内容放在哪里

| 贡献任务 | 当前需要改什么 | 接入和验收要求 |
| --- | --- | --- |
| 新数据、复用已有来源配方 | 通常只交付仓库外的运行配置和原始数据引用；有通用价值的新来源绑定才更新 [source-recipes.json](configs/sources/source-recipes.json) / [marin-profiles.json](configs/sources/marin-profiles.json) | 走 [路线 A](README.md#路线-a贡献一个新数据集)，填写真实来源、版本、字段和标签，不提交原始数据、路径私有配置、缓存或运行结果。 |
| 新正文构造/来源过滤 | [source_preparation.py](curator_pretrain/stages/s01_normalize/source_preparation.py) 或 recipe 包内新具名组件模块；配方在 [source-recipes.json](configs/sources/source-recipes.json)，模式校验在 [source_recipes.py](curator_pretrain/registry/source_recipes.py) | 优先复用多输入 NeMo `Modify`；选择 `source_prepare` 组件，由逐来源配方绑定，不能全局覆盖所有来源。按 [SOURCE_RECIPES](SOURCE_RECIPES.md#如何贡献或修改来源适配)逐条对照参考分支。 |
| 新 Cleaner、清洗规则或方法实验 | recipe 包内新组件模块，通过 [extensions.py](curator_pretrain/registry/extensions.py) 登记；规则适配见 [rules.py](curator_pretrain/stages/s01_normalize/rules.py) | [路线 B](README.md#路线-b从同一个-l1-贡献新的清洗方法与候选数据)定义 A/B；[组件接口](README.md#component-interfaces)接入 `cleaner` / `after_clean` / `rules`。保留全部记录，由主线留存排除决定。 |
| Dedup / Decontam 改进 | [marin_nemo.py](curator_pretrain/stages/s02_curation/marin_nemo.py)、[dedup.py](curator_pretrain/stages/s02_curation/dedup.py)、[decontamination.py](curator_pretrain/stages/s02_curation/decontamination.py)，必要时补 [curator_stages.py](curator_pretrain/stages/common/native_stages.py)；参数改阶段②文件并补定义 | 内置工作流已有接线；任意替换组件的同名 slot 目前仅可登记，须补实际主线调用和证据，不能只改注册表。保持固定 Pool/eval、DF 布局与来源例外。 |
| Eval 材料/去污参考适配 | [eval_catalog.py](curator_pretrain/registry/eval_catalog.py)、[evaluation_references.py](curator_pretrain/stages/s02_curation/evaluation_references.py)及 [联合目录](configs/decontamination-union-catalog.json) | 交付原件与 SHA、独立参考 Parquet、固定 split/版本和覆盖证据，见 [EVAL_BENCH](EVAL_BENCH.md)。参考表禁止进入训练采样池。 |
| 评分、聚类、tokenizer 或 Mix | 阶段③相关 `quality.py` / 聚类内核；阶段④相关 `mix.py` / `workflow_mapping.py` / `workflow_index.py`；默认资产和参数见阶段③④配置 | 当前相应可替换 slot 为预留接口。实现者还须补 NeMo 调用、结果提交和层级边界；真实模型/训练评测另行验证，不将这些计算塞进 Cleaner。 |
| 标签、追踪与层级契约 | [contracts.py](curator_pretrain/core/contracts.py)、[labels.py](curator_pretrain/core/labels.py)、[file_labels.py](curator_pretrain/core/file_labels.py)、[artifacts.py](curator_pretrain/core/artifacts.py)、[boundaries.py](curator_pretrain/core/boundaries.py) | 同步 [LAYERS](LAYERS.md) / [FILE_LABELS](FILE_LABELS.md)；验证正文、属性、排除记录和逐文件 SHA 链接，不能只让一张标签表通过。 |
| Infra：Reader、分片、并发 I/O、恢复、资源、队列与环境 | 维护独立 `curator_pretrain/infra/`；按[Infra 代码归位表](#infra-design)选择对应模块，镜像/锁文件维护 [environment/](environment/) | 通用要求见 [Infra 贡献路线](README.md#infra-contributors)，详细设置和规模证据放 [SCALING](SCALING.md)。声明性能变化是否影响顺序、DF、产物身份；同时验证并发完整性、恢复及结果一致性。 |

当前注册表可执行的扩展位置是 `source_prepare`（逐来源配方选择）、`cleaner`、`after_clean`、`rules`。`dedup`、`decontamination`、`quality`、`domains`、`tokenizer`、`data_mix` 可以登记和描述，但任意替换工厂尚未接入正式执行。内置 dedup/decontam 接线与这个替换能力是两回事。用 `components --config ...` 查看实际选择，再核对 `plan` / `run` 的执行和等待状态。

每类代码贡献都应同时提供：输入输出契约、有效参数定义、选择配置、**实际调用位置**、产物/排除/错误/lineage、验证证据和仍未完成的边界。只写类、只登记组件、只让配置能加载，都不算已并入主线。完整验证步骤沿用 [README 组件验证](README.md#c6-验证组件再决定是否发布)，临时验证文件与结果放在源码仓库外。

## 目录迁移与兼容规则

目录迁移同时更新了以下接口；后续重构继续遵循这些规则：

1. 按职责迁移代码，更新包发现、CLI、导入和配置中的组件模块路径；核对旧模块入口的兼容策略，不能留下另一套同名实现。
2. 更新主线调用和组件注册；来源例外仍配置化。按[Infra 边界](#infra-design)拆分混合模块，保留 core 的身份/验收和 orchestration 的业务 DAG；shared 不承接所有工程代码。
3. 更新源码快照、导入闭包和复用指纹采集。当前源码身份会保守地捕获模块变化；移动文件也可能使缓存失效，应创建新 run，不伪装成原 run 的恢复。
4. 核对 L0 原字节、L1 起 Parquet、稳定 ID、排除证据、逐文件标签、DF 输入顺序和各层验收。目录移动不能改变这些语义。
5. 同步本页的“当前实际维护位置”、README 和参数链接，并报告迁移与实际验证范围。未经真实 NeMo/规模验证的能力继续标明边界。

贡献者使用上表的规范路径。单次运行配置和数据产物继续放在仓库外；不要为了符合目标树提前新建尚无加载接口的配置目录或复制整套实现。
