# 六 Domain L0–L2 配方与维护约定

> **[第七版双入口](PIPELINES.md)**　[单域 Test](curator_pretrain/orchestration/domain_test/README.md) · [全局 Product](curator_pretrain/orchestration/product/README.md) · [验收](STREAMING_MATRIX.md)

**只维护三处**　选择 [六域之一](curator_pretrain/domain_recipes/)，在 `<domain>_parameters.json` 写差异和逐项定义。需要代码时同目录的 `rules.py` 声明非空字符串 VERSION，可分别提供 normalize、clean、verify。由[同一注册表](curator_pretrain/registry/domain_hooks.py)冻结源码和政策，两个入口共用。归一化和清洗接收 text 与原字段的副本，返回 text、keep、reason、evidence。核验接收拟删成员、代表的准许字段和方向覆盖率，返回动作、原因、证据。动作限定 decline、protect、propose_drop、review。禁止从域配方修改公共 MinHash。提交时给出真重复、应保护和信息不足各一例，注明候选是否命中。

下文标为「旧图」的内容仅供历史回放。新任务按第七版模板执行。

> 来源协议决定样本构造。下载端逐记录主域决定执行配方。两类身份均需保留。 [接入与验收](L0_L2.md)

**旧图**　实际入口是 `curator-pretrain domain-plan --config /个人路径/run.json`，只读输出继承后的完整步骤、有效政策、逐项参数来源、环境/源码身份与比较范围。执行仍使用 `run` 的既有 `--until` / `--from-l0` / `--from-l1`。没有新增调度器或六套框架。

## 六个路由与三种不同身份

| processing_domain | 维护包及使用说明 | 默认实现状态 |
| --- | --- | --- |
| general | [GENERAL_GUIDE](curator_pretrain/domain_recipes/general/GENERAL_GUIDE.md) | 继承 Default，已接线；真实来源逐项验收 |
| math | [MATH_GUIDE](curator_pretrain/domain_recipes/math/MATH_GUIDE.md) | 同上；题答/公式由来源适配定义 |
| code | [CODE_GUIDE](curator_pretrain/domain_recipes/code/CODE_GUIDE.md) | 同上；保留文件/仓库边界 |
| agentic | [AGENTIC_GUIDE](curator_pretrain/domain_recipes/agentic/AGENTIC_GUIDE.md) | 同上；明确消息与工具协议 |
| reasoning | [REASONING_GUIDE](curator_pretrain/domain_recipes/reasoning/REASONING_GUIDE.md) | 同上；不新增统一正确性门槛 |
| long_context | [LONG_CONTEXT_GUIDE](curator_pretrain/domain_recipes/long_context/LONG_CONTEXT_GUIDE.md) | 同上；完整记录、有界处理、不截断 |

已验收的 L0 v2 标签按记录的 `primary_domain` 选路线。同一来源可含多个域。Reasoning 和 Long Context 互为独立域，每条记录只选择一个，`data_types` 保留所有内容类型。L3 的 20 个语义域另由聚类产生。旧版来源绑定仅供历史复核。证书、分母与恢复见[分域流程](POOL_EVAL.md)。

## Default 的真实阶段接口

[Default 包](curator_pretrain/domain_recipes/default/DEFAULT_GUIDE.md) 将 L0、L1、L2 分开。算法唯一实现仍在 `stages/` 与 `nemo_curator/`；包内阶段文件只组合共享操作。

| 步骤键 | 文件 | 实际调用 |
| --- | --- | --- |
| ingest | [default_l0_ingestion.py](curator_pretrain/domain_recipes/default/l0/default_l0_ingestion.py) | 既有封存事务或主 DAG 直接复用冻结 L0 |
| normalize | [default_l1_normalization.py](curator_pretrain/domain_recipes/default/l1/default_l1_normalization.py) | NeMo Reader、来源正文构造、Modify/Score 与 Writer |
| source_exact | [default_l1_source_exact.py](curator_pretrain/domain_recipes/default/l1/default_l1_source_exact.py) | 在整个逻辑来源上原生 GPU MD5 Exact；仍属于 L1 |
| **旧图** 正文清洗 | [L1 组合](curator_pretrain/stages/s01_normalize/cleaning.py) | 来源构造后运行 cleaner、after_clean、rules，再做源内 Exact |
| dedup | [default_l2_deduplication.py](curator_pretrain/domain_recipes/default/l2/default_l2_deduplication.py) | NeMo MinHash / LSH / CC 共用。第七版按拟删除记录的域核验，形成直接证据 |
| decontam | [default_l2_decontamination.py](curator_pretrain/domain_recipes/default/l2/default_l2_decontamination.py) | 显式 CPU/CUDA 后端、完整 Eval、归一化 DF 与实际选择 |

每域的 `<domain>_recipe.json` 固定父 `default@1`，只在 `steps` 中声明要替换的步骤。每个替换使用具名 `entrypoint`（包内 `模块:函数`）和 `version`；签名沿用对应 Default。返回值必须是共享发布器生成的 `ArtifactRef`。步骤覆盖在 DAG 中真实执行，并检查文件源码 SHA；不是仅登记扩展 slot。需要逐记录 Stage 时继续使用 [组件注册器](curator_pretrain/registry/extensions.py)，不要重造 Reader、过滤/调度或 ArtifactStore。

## 参数、优先级与单一权威内容

L1 的权威内容是 [default_l1_normalize_parameters.json](curator_pretrain/domain_recipes/default/l1/default_l1_normalize_parameters.json)，L2 是 [default_l2_parameters.json](curator_pretrain/domain_recipes/default/l2/default_l2_parameters.json)。旧 `configs/stages/01-normalize.json`、`02-clean-dedup-decontam.json` 是兼容符号链接，不是第二份默认值。各步骤的 `_parameters.json` 标出所在 section。完整定义见 [PARAMETERS](PARAMETERS.md) 与 [去重去污参数](parameters/02-clean-dedup-decontam.md)。

覆盖顺序：冻结阶段默认 → Domain `<domain>_parameters.json` 的 `overrides` → 来源 processing profile / source recipe / 允许的 `sources[].domain_overrides` → 允许的顶层 `domain_overrides.<domain>`。来源适配仍是独立的来源身份，不能用 domain 标签代替来源处理规则。每个配方差异都必须在 `definitions` 给出定义、单位/取值范围、默认依据与影响；未知键拒绝。运行计划记录最终政策和各参数来源。

来源覆盖只允许 Normalize、来源 Fuzzy 保留开关、Reader、组件选择与工程执行设置；改变整套 Dedup/Decontam 使用 Domain 版本或显式运行方法覆盖。去污后端不支持的政策明确失败，不回退 CPU。`max_ready_nodes` 是协调层同时就绪任务数；单 worker CPU/GPU、批字节与 feature 上限分别在环境资源及 GPU 参数中定义，不能混为并发倍数。Domain 资源不提高全域 `limits`；大规模处理还需在顶层明确选择 partitioned 与总准入配额。

## 全局共同依赖与独立方法

**旧图**　默认 `exact_first` 在冻结候选和历史 Pool 间做全局 Exact 筛选，再按指定范围运行 Fuzzy。[三分支诊断](POOL_EVAL.md#单独生成-exactfuzzy-和去污属性) 在每域的来源 L1 上独立计算 Fuzzy，保留全局 Exact 与全候选去污属性供合流。源内 Exact 不缩成每个文件/worker 的局部操作；来源例外仅跳过指定源内 Exact 或保留 fuzzy，不豁免共同 Exact 与去污。

`domain_routing.fuzzy_scope` 为 `pool`（默认）或 `domain`：前者是共享比较任务，要求去重算法、签名、Substring 和去重执行环境兼容；已分别执行的域清洗规则可以不同；只运行一次共享计算，再派生完整域视图。后者为每域跨来源 Fuzzy，保留共同 Global Exact，但**不声称跨域 Fuzzy 已执行**。不兼容池、混合拓扑或隐式互相删除代表会在规划阶段被拒绝。代表顺序为显式 `dedup.source_priority`，其余来源按名字；再按冻结 shard/row/trace ID。该列表是优先保留的来源 ID，默认空列表。

公共必选清单与各域专项并集决定记录的保护范围。跨域代表可能需要多个域。完整冻结的规范化来源基线提供 DF。各域可独立完成或等待。[材料维护和缓存](POOL_EVAL.md)

## 环境与贡献验收

每域有 `environment/<domain>_runtime.json`、`<domain>_requirements.in`、`validation/<domain>_acceptance.json`。当前六域无额外依赖，统一使用 [基础锁](environment/uv.lock)，默认无 Jupyter。运行记录固定基础锁、增量依赖、步骤/内核与实际安装身份。

新增依赖必须与共享基础一起解析成实际锁，再指定 `resolved_lock`，不能只先装基础、随后无约束 pip。冲突环境应拆成独立运行和镜像，通过相同 Parquet/ArtifactRef 接口衔接。环境声明不等于镜像构建成功；真实依赖/设备检查是验收内容。资源项只接受当前已接线的 `execution` 与 `decontamination_gpu`，定义沿用 [SCALING](SCALING.md) 和阶段参数。

维护者从 [_template](curator_pretrain/domain_recipes/_template/DOMAIN_CONTRIBUTOR_TEMPLATE.md) 开始，先确认 NeMo/共享组件是否可复用。提交配方差异、参数定义、环境、正文/排除对照、层级/逐文件标签/父子关系证据；改算法增加误删漏检，改 GPU/环境增加真实集成，方法效果按需要做 Proxy/CPT。数据与临时测试在仓库外。`verified_sources` 只能填有真实来源证据的条目，不能因继承 Default 自动填“全部通过”。

L2 发布含义仍是固定范围 dedup＋decontam 完成，未评分、未聚类、未分词；六域 L2 交给统一 L3。L3 评分/percentile、聚类20域与 Qwen 两种表示维持共用接口；L4 本轮暂缓，不私设各域 L3/L4 路线。
