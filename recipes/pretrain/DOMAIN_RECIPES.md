# 六 Domain L0–L2 配方与维护约定

实际入口是 `curator-pretrain domain-plan --config /个人路径/run.json`，只读输出继承后的完整步骤、有效政策、逐项参数来源、环境/源码身份与比较范围。执行仍使用 `run` 的既有 `--until` / `--from-l0` / `--from-l1`。没有新增调度器或六套框架。

## 六个路由与三种不同身份

| processing_domain | 维护包及使用说明 | 默认实现状态 |
| --- | --- | --- |
| web | [WEB_GUIDE](curator_pretrain/domain_recipes/web/WEB_GUIDE.md) | 继承 Default，已接线；真实来源逐项验收 |
| math | [MATH_GUIDE](curator_pretrain/domain_recipes/math/MATH_GUIDE.md) | 同上；题答/公式由来源适配定义 |
| code | [CODE_GUIDE](curator_pretrain/domain_recipes/code/CODE_GUIDE.md) | 同上；保留文件/仓库边界 |
| agentic | [AGENTIC_GUIDE](curator_pretrain/domain_recipes/agentic/AGENTIC_GUIDE.md) | 同上；明确消息与工具协议 |
| reasoning | [REASONING_GUIDE](curator_pretrain/domain_recipes/reasoning/REASONING_GUIDE.md) | 同上；不新增统一正确性门槛 |
| long_context | [LONG_CONTEXT_GUIDE](curator_pretrain/domain_recipes/long_context/LONG_CONTEXT_GUIDE.md) | 同上；完整记录、有界处理、不截断 |

`data_types` 是可多选内容标签；`processing_domain` 是唯一的 L0–L2 处理路线；L3 的 `domain_id` 是后续 20 个语义域。三者不可混用。`default` 为基础模板，`_template` 为贡献脚手架，均不可路由。

运行配置在来源项填写 `processing_domain` 和 `domain_recipe={"name":"math","version":"1"}`。若只有一个已知内容类型可确定路线，兼容入口据此选择；多标签有多个候选、未知类型、模板和错误版本均停止，要求明确选择。当前样本单位是一整个逻辑来源；逐记录路由和未定义组合尚不支持，不能用文件名或隐藏优先级分流。

新封存 L0 可记录路线；已有封存 L0 直接复用，不覆盖原件、原标签。后补分配在派生路线属性与冻结运行计划中保存。固定 L1 或原参考 Pool 中未列入候选的来源，在 `domain_routing.reference_sources` 显式映射 source ID 到上述域；缺少映射会失败。不能默认把未知来源当 Web。`--from-l1` 的清洗输入需为具名来源视图；混合 Pool 先通过现有来源分区接口得到完整来源视图，不在清洗入口暗自猜测归属。

## Default 的真实阶段接口

[Default 包](curator_pretrain/domain_recipes/default/DEFAULT_GUIDE.md) 将 L0、L1、L2 分开。算法唯一实现仍在 `stages/` 与 `nemo_curator/`；包内阶段文件只组合共享操作。

| 步骤键 | 文件 | 实际调用 |
| --- | --- | --- |
| ingest | [default_l0_ingestion.py](curator_pretrain/domain_recipes/default/l0/default_l0_ingestion.py) | 既有封存事务或主 DAG 直接复用冻结 L0 |
| normalize | [default_l1_normalization.py](curator_pretrain/domain_recipes/default/l1/default_l1_normalization.py) | NeMo Reader、来源正文构造、Modify/Score 与 Writer |
| source_exact | [default_l1_source_exact.py](curator_pretrain/domain_recipes/default/l1/default_l1_source_exact.py) | 在整个逻辑来源上原生 GPU MD5 Exact；仍属于 L1 |
| clean | [default_l2_cleaning.py](curator_pretrain/domain_recipes/default/l2/default_l2_cleaning.py) | 已有 cleaner / after_clean / rules 及追踪筛选 |
| dedup | [default_l2_deduplication.py](curator_pretrain/domain_recipes/default/l2/default_l2_deduplication.py) | 原生 MinHash / LSH / CC / keep-one；保留真实决定 |
| decontam | [default_l2_decontamination.py](curator_pretrain/domain_recipes/default/l2/default_l2_decontamination.py) | 显式 CPU/CUDA 后端、完整 Eval、归一化 DF 与实际选择 |

每域的 `<domain>_recipe.json` 固定父 `default@1`，只在 `steps` 中声明要替换的步骤。每个替换使用具名 `entrypoint`（包内 `模块:函数`）和 `version`；签名沿用对应 Default。返回值必须是共享发布器生成的 `ArtifactRef`。步骤覆盖在 DAG 中真实执行，并检查文件源码 SHA；不是仅登记扩展 slot。需要逐记录 Stage 时继续使用 [组件注册器](curator_pretrain/registry/extensions.py)，不要重造 Reader、过滤/调度或 ArtifactStore。

## 参数、优先级与单一权威内容

L1 的权威内容是 [default_l1_normalize_parameters.json](curator_pretrain/domain_recipes/default/l1/default_l1_normalize_parameters.json)，L2 是 [default_l2_parameters.json](curator_pretrain/domain_recipes/default/l2/default_l2_parameters.json)。旧 `configs/stages/01-normalize.json`、`02-clean-dedup-decontam.json` 是兼容符号链接，不是第二份默认值。各步骤的 `_parameters.json` 标出所在 section。完整定义见 [PARAMETERS](PARAMETERS.md) 与 [去重去污参数](parameters/02-clean-dedup-decontam.md)。

覆盖顺序：冻结阶段默认 → Domain `<domain>_parameters.json` 的 `overrides` → 来源 processing profile / source recipe / 允许的 `sources[].domain_overrides` → 允许的顶层 `domain_overrides.<domain>`。来源适配仍是独立的来源身份，不能用 domain 标签代替来源处理规则。每个配方差异都必须在 `definitions` 给出定义、单位/取值范围、默认依据与影响；未知键拒绝。运行计划记录最终政策和各参数来源。

来源覆盖只允许 Normalize、来源 Fuzzy 保留开关、Reader、组件选择与工程执行设置；改变整套 Dedup/Decontam 使用 Domain 版本或显式运行方法覆盖。去污后端不支持的政策明确失败，不回退 CPU。`max_ready_nodes` 是协调层同时就绪任务数；单 worker CPU/GPU、批字节与 feature 上限分别在环境资源及 GPU 参数中定义，不能混为并发倍数。Domain 资源不提高全域 `limits`；大规模处理还需在顶层明确选择 partitioned 与总准入配额。

## 全局共同依赖与独立方法

整个冻结候选＋原参考 Pool 先进行一次跨六域 Global Exact 和实际选择，再按显式范围进行 Fuzzy。源内 Exact 不缩成每个文件/worker 的局部操作；来源例外仅跳过指定源内 Exact 或保留 fuzzy，不豁免共同 Exact 与去污。

`domain_routing.fuzzy_scope` 为 `pool`（默认）或 `domain`：前者是共享比较任务，要求去重算法、签名、Substring、去污与执行环境兼容；已分别执行的域清洗规则可以不同；只运行一次共享计算，再派生完整域视图。后者为每域跨来源 Fuzzy，保留共同 Global Exact，但**不声称跨域 Fuzzy 已执行**。不兼容池、混合拓扑或隐式互相删除代表会在规划阶段被拒绝。代表顺序为显式 `dedup.source_priority`，其余来源按名字；再按冻结 shard/row/trace ID。该列表是优先保留的来源 ID，默认空列表。

所有域保护相同完整 sealed Eval。不得仅匹配“本域 benchmark”。DF 从完整冻结 Normalize 祖先取样，先固定排序文件及前缀行，再跳过 falsy 文本；不以清洗/去重后的记录替代。Domain 分流不缩小 DF 准备范围。当前各域任务独立构建各自 Bloom/DF 资产，尚不跨任务共享；以后复用必须同时匹配 Eval、特征、来源快照、布局和政策身份。具体去污反例见 [GPU_DECONTAMINATION](GPU_DECONTAMINATION.md)。

## 环境与贡献验收

每域有 `environment/<domain>_runtime.json`、`<domain>_requirements.in`、`validation/<domain>_acceptance.json`。当前六域无额外依赖，统一使用 [基础锁](environment/uv.lock)，默认无 Jupyter。运行记录固定基础锁、增量依赖、步骤/内核与实际安装身份。

新增依赖必须与共享基础一起解析成实际锁，再指定 `resolved_lock`，不能只先装基础、随后无约束 pip。冲突环境应拆成独立运行和镜像，通过相同 Parquet/ArtifactRef 接口衔接。环境声明不等于镜像构建成功；真实依赖/设备检查是验收内容。资源项只接受当前已接线的 `execution` 与 `decontamination_gpu`，定义沿用 [SCALING](SCALING.md) 和阶段参数。

维护者从 [_template](curator_pretrain/domain_recipes/_template/DOMAIN_CONTRIBUTOR_TEMPLATE.md) 开始，先确认 NeMo/共享组件是否可复用。提交配方差异、参数定义、环境、正文/排除对照、层级/逐文件标签/父子关系证据；改算法增加误删漏检，改 GPU/环境增加真实集成，方法效果按需要做 Proxy/CPT。数据与临时测试在仓库外。`verified_sources` 只能填有真实来源证据的条目，不能因继承 Default 自动填“全部通过”。

L2 发布含义仍是固定范围 dedup＋decontam 完成，未评分、未聚类、未分词；六域 L2 交给统一 L3。L3 评分/percentile、聚类20域与 Qwen 两种表示维持共用接口；L4 本轮暂缓，不私设各域 L3/L4 路线。
