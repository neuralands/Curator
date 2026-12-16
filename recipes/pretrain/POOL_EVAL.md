# 从封存 L0 到分域 L2

> **[第七版双入口](PIPELINES.md)**　[单域 Test](curator_pretrain/orchestration/domain_test/README.md) · [全局 Product](curator_pretrain/orchestration/product/README.md) · [验收](STREAMING_MATRIX.md)

**授权范围**　Test 只读选定 L0，不建 Pool，不加载 Eval。Product 冻结候选与已有参考，跨域一次 Exact 和一次 Fuzzy。全局去污按公共及各适用专项独立验收，不能用一域阴性代替联合保护。旧参考只能在能还原原 DF 贡献时复用，参考不重复发布。

下文标为「旧图」的内容仅供历史回放。新任务按第七版模板执行。

数据贡献者先运行 `curator-pretrain domain-plan --config run.json`。核对来源、L0 标签版本、每条路线的清洗配方、比较成员和各域预期 Eval。计划里的 `declared_files_for` 表示文件已登记。读取并校验实际材料用 `eval-check`。

## General 域的 Eval 封存

新清单使用 `domain="general"`，在 `evaluation.domain_manifests.general` 填写版本化相对路径。[General 配方](curator_pretrain/domain_recipes/general/general_eval.json) 保留原有评测目标及草案状态。修改标签后，[联合目录](configs/decontamination-union-catalog.json) 的文件摘要也会改变。使用新版目录的所有域都要重新核对目录和目标摘要并封存。已有快照保留原始凭证，不可仅修改文件名或摘要跳过校验。

## 从 L0 确定路线

**旧图**　已有 L0 使用 `run --config run.json --from-l0 <id> --until normalize`。每个原件保留上游字节、SHA-256、单独标签文件及其总目录。v2 输入在来源配置的 `l0_labels` 中填写 `annotation_root`、`policy_sha256`、`declaration_profile_sha256`、`label_revision` 和 `certificates`。每个证书给出相对路径 `path` 和 SHA-256，分别绑定原件的来源、revision、快照、相对名、字节数和摘要。执行时按原记录定位查询实际标签。旧 v1 来源声明仅供历史复核，不能进入当前主线。

| 已验收的原始记录 | 处理与追溯 |
| --- | --- |
| `primary_domain=["math"]`，同时有多个 `data_types` | 用 Math 配方。辅助类型和元数据随原记录标签保留。 |
| **旧图** 同一文件的部分记录为 Code，其他为 General | 使用各行自己的标签。来源构造、源内去重和 DF 仍按逻辑来源组织。 |
| 主域超过一个或主域未知 | 停在输入验证并报告位置，由下载端修订。跨域 Exact 的保护范围按不同记录合并。 |
| 空域或无法关联证书 | 查看原定位、证书版本及缺口。正文需要审定。元数据的 `not_applicable` 在证据中登记。 |

正文构造与 Domain 清洗都在 L0 → L1。单来源比较最终正文，按来源政策执行 Exact，按内容 ID 排序后发布一个正式 L1。比较清洗方法时，从同一个 L0 分别产生 L1-A 和 L1-B，保留两套排除和逐文件 lineage。分片大小、任务并发和来源身份各自独立。

## 冻结训练语料的比较范围

| 参数 | 含义、取值和影响 |
| --- | --- |
| `dedup.pool_mode` | 首次选 `initial`，比较本次至少一个候选 L1。增量选 `incremental`，另外加载已提交的历史 L1/L2。旧配置仅在已有历史 ID 时推断增量。 |
| `dedup.reference_pool_artifact_id` 或 `reference_pool_members` | 增量的单个历史 ID 或有序历史快照 ID 列表。首次留空。同一父版本的多个域视图先核对并归并，重复 ID、候选自引用、来源版本冲突须修复。 |
| `dedup.source_priority` | 有序来源 ID，越靠前越优先保留。空列表采用冻结的来源、分片、行及稳定 ID 顺序。增量运行可能选出新代表。 |
| `domain_routing.fuzzy_scope` | `pool` 在本次兼容域间比较，`domain` 在每域比较。Global Exact 始终覆盖冻结的候选及历史成员。来源级 Fuzzy 保留继续接受 Exact 和去污。 |
| `domain_routing.exact_protection` | 默认 `pending_review`。代表继承其他域的保护要求时等待专项政策决定。显式选择 `union` 后按全部成员的域并集匹配。生产采用前须审定；诊断可比较两种策略。 |

**旧图**　比较清单记录每个成员的角色、顺序、完整 ArtifactRef、来源/版本、行数、配方和去重参数，绑定 Global Exact 的真实输入。正文可在各域独立保存。已发布的历史版本保留原引用。

## 各域怎样封存 Eval

1. 从[联合总目录](configs/decontamination-union-catalog.json)查目标 ID 和要求的范围。项目维护[公共清单](configs/eval/common_eval.json)。六个域维护各自的 `domain_recipes/<domain>/<domain>_eval.json`。每个域的预期目标是公共与专项的并集。`targets` 给出默认项，`additions` 为增补，`removals` 给出移除专项默认项的逐项理由。公共目标必须保留。公共或专项改版都要登记新版本、状态和审核。
2. 在个人可写目录执行 `curator-pretrain eval-template --config run.json --domain math --output /个人目录/math.json`。每份 Manifest 2.3 绑定域、catalog、Common 和专项政策的摘要。提供真实 revision、split、提取字段、稳定 eval ID、行数与 Parquet 文件 SHA。范围证明的 `material_sha256` 是该目标全部文件条目依次按 `reference_id, sha256, path` 排序后由 `core.contracts.digest` 计算的摘要。受保护的材料目录独立于训练分片。正式材料和原件的约定见 [EVAL_BENCH](EVAL_BENCH.md)。
3. 运行配置的 `evaluation.asset_root` 是材料根，`domain_manifests` 以域名映射到根下固定版本的相对路径。执行 `curator-pretrain eval-check --config run.json --domain math`。除声明外还核对真实表、内容、范围凭证和固定 Marin 的参考要求。公共或多个域引用同一规范目标时复用相同的表与 ID。相互冲突的声明报告冲突。
4. `evaluation.mode=diagnostic` 可用已登记的部分 Parquet，报告期望、实载、缺口与命中证据，保留 L1。`release` 需要已审定的分配、封存的全部生效材料和真实的去重、去污、筛选证据。旧清单 2.2 以其冻结的完整联合范围重放。

随仓库提供的分配是草案。Common 暂列 C3、GSM8K、HellaSwag、MBPP+；Micro210 的十题仅覆盖 MBPP+ 的一个参考。现有目录共 379 项，44 项有建议归属，335 项长尾仍待审定。用 `domain-plan` 获取当前版本的逐项明细。外部目录包含[实际评测材料和提取规定](EVAL_BENCH.md)，开发和验收写入个人目录。

## 单独生成 Exact、Fuzzy 和去污属性

**旧图**　默认 `exact_first` 从各来源已排序的正式 L1 开始，先按冻结的比较池筛选全局 Exact 代表，再做 Fuzzy 筛选和分组去污。要评估先做筛选带来的差异，请从同一份封存 L0 启动三分支诊断。在已有运行配置中逐项修改以下字段，保留原有来源、历史成员和各域 Eval 清单。

| 字段 | 默认模板 | 三分支对照 |
| --- | --- | --- |
| **旧图** `domain_routing.decision_order` | `exact_first` | `independent` 分别计算三类属性，最后合流 |
| `domain_routing.fuzzy_scope` | `pool` | `domain` 每个域消费自己的来源 L1 和历史成员 |
| `evaluation.mode` | `release` | `diagnostic` 只生成诊断结果 |

三分支要求 NeMo 原生去重。去污设备单独在[阶段②参数](parameters/02-clean-dedup-decontam.md)中选择，GPU 实验用 `decontamination.backend=cuda`。跨域保护默认保持 `pending_review`。配置 `union` 做对照也不会授予发布权限。

```bash
curator-pretrain plan --config run.json --from-l0 "$L0_ID"
curator-pretrain preflight --config run.json --from-l0 "$L0_ID" --until decontam --static-only
curator-pretrain run --config run.json --from-l0 "$L0_ID" --until decontam
```

先将 `L0_ID` 设为已封存来源的 ID。直接读取原件时，三条命令都省略 `--from-l0 "$L0_ID"`。只运行到 `normalize` 会停在逐来源 L1，运行到 `dedup` 会生成两类去重属性。复用已有 L1 时，能参与比较的只有该快照保留的记录，无法重建源内筛选前的全部候选。

**核对三分支运行结果**　计划中应看到 `independent_attributes`。完整运行检查 `independent.exact`、`fuzzy.<domain>`、`mark.<domain>` 的节点状态，以及 `completed_artifacts` 中的 `build.attributes`。即使 `target_satisfied=true`，诊断结果仍为 L1，`formal_l2_satisfied=false`。


```mermaid
flowchart TD
    raw["L0 · 冻结原件与逐文件标签"] --> clean["按域构造并清洗正文"]
    clean --> key["NeMo 共享 MD5 · 绑定最终正文哈希"]
    key --> exact["Global Exact · 全候选与历史池"]
    key --> local["各来源 Source Exact · 按来源配方筛选"]
    local --> l1["按冻结逻辑分片及顺序发布各来源的 L1"]
    l1 --> fuzzy["Domain Fuzzy · 各域消费自己的 L1"]
    clean --> mark["按域对清洗后的全部候选做去污标记"]
    l1 --> df["冻结的 DF 基线 · 配方变化时从相同 L0 重建"]
    df --> mark
    seal["按域封存的 Eval"] --> mark
    exact --> unite["核对跨域保护范围 · 按政策匹配域并集"]
    seal --> unite
    mark --> join["按稳定记录 ID 和内容哈希汇合"]
    unite --> join
    exact --> join
    fuzzy --> join
    join --> out["L1 诊断分片、排除原因、代表、逐文件标签与血缘"]
```

**旧图**　全局 Exact 和源内 Exact 共用最终正文的 MD5。域内 Fuzzy 不等全局 Exact 筛选。去污等待 `prepared.merge` 提供候选和历史正文，也等待 `merge` 定位正式 L1 的冻结 DF 基线。跨域保护可能触发额外的联合匹配。

来源内禁用 Exact 的配方沿用其保留策略。跨域 Exact 代表携带组内保护域，默认 `exact_protection=pending_review`。受影响域缺材料、跨分支代表失效或多路线结论不同，查看决定表的 `trace_decision_status`、`trace_decision_reasons` 和 `trace_resolved_representative`。正式 L2 继续使用已批准的链路和全部封存材料。图中箭头表示数据依赖。同一驱动内的原生分布式调用共用 Ray 会话锁，各阶段可使用已分配的多张卡。双卡同阶段与不同阶段的对照方法见[规模验收](SCALING.md#单卡与双卡怎样验收)。

## 看懂独立发布和恢复

先检查运行结果的 `domain_results`、`protection_groups`、`nodes`，再核对每个视图的 Manifest、逐文件标签、`decisions`、`rejected` 和 `lineage`。一个域的材料缺失时，已完成的无依赖域仍返回可复核的引用。跨域 Exact 代表按记录需要的全部域匹配；依赖域未就绪时保留其等待状态。只有所有目标都完成才能将整次发布报告为完成。

**旧图**　固定源和分片布局后，DF 使用规范化参考视图。改变 Domain 正文清洗时，DF 另取同一 L0、源内 Exact 和固定排序下的基线视图。变更某域专项材料时，复用可验证的 L1 和比较证据，重新计算依赖该域的保护组。变更公共材料时重验全部依赖域。重新发布产生新引用，正式 L2 保持无评分、无聚类、未做训练分词。
