# Product 的比较范围与评测保护

> **[第七版双入口](PIPELINES.md)**　[单域 Test](curator_pretrain/orchestration/domain_test/README.md) · [全局 Product](curator_pretrain/orchestration/product/README.md) · [验收](STREAMING_MATRIX.md)

**授权范围**　Test 只读选定 L0，不建 Pool，不加载 Eval。Product 冻结候选与已有参考，跨域一次 Exact 和一次 Fuzzy。全局去污按公共及各适用专项独立验收，不能用一域阴性代替联合保护。旧参考只能在能还原原 DF 贡献时复用，参考不重复发布。

## General 域的 Eval 封存

新清单使用 `domain="general"`，在 `evaluation.domain_manifests.general` 填写版本化相对路径。[General 配方](curator_pretrain/domain_recipes/general/general_eval.json) 保留原有评测目标及草案状态。修改标签后，[联合目录](configs/decontamination-union-catalog.json) 的文件摘要也会改变。使用新版目录的所有域都要重新核对目录和目标摘要并封存。已有快照保留原始凭证，不可仅修改文件名或摘要跳过校验。

## 从 L0 确定路线

[下载端 L0](L0_L2.md) 只读接入。同文件不同记录可分域。每个有效出现项只有一个主域，未知或多主域交下载端修正。保留多个内容标签。Test 排除其他合法域，Product 在共同的全局空间比较。本轮执行均从清洗后的全部有效出现项开始，源内重复也在其中。

## 冻结训练语料的比较范围

| 参数 | 含义、取值和影响 |
| --- | --- |
| `dedup.pool_mode` | `initial` 使用本轮候选。Product 增量使用 `incremental` 并提供获准的历史引用，参考数据不作为本轮新候选 |
| `dedup.reference_pool_artifact_id` 或 `reference_pool_members` | 增量的单个历史 ID 或有序历史快照 ID 列表。首次留空。同一父版本的多个域视图先核对并归并，重复 ID、候选自引用、来源版本冲突须修复。 |
| `dedup.source_priority` | 有序来源 ID，越靠前越优先保留。空列表采用冻结的来源、分片、行及稳定 ID 顺序。增量运行可能选出新代表。 |
| `domain_routing.fuzzy_scope` | Product 固定 `global`，Test 固定 `domain`。两者均为 `decision_order=independent` |
| `domain_routing.exact_protection` | 默认 `pending_review`。代表继承其他域的保护要求时等待专项政策决定。显式选择 `union` 后按全部成员的域并集匹配。生产采用前须审定；诊断可比较两种策略。 |

## 各域怎样封存 Eval

1. 从[联合总目录](configs/decontamination-union-catalog.json)查目标 ID 和要求的范围。项目维护[公共清单](configs/eval/common_eval.json)。六个域维护各自的 `domain_recipes/<domain>/<domain>_eval.json`。每个域的预期目标是公共与专项的并集。`targets` 给出默认项，`additions` 为增补，`removals` 给出移除专项默认项的逐项理由。公共目标必须保留。公共或专项改版都要登记新版本、状态和审核。
2. 在个人可写目录执行 `curator-pretrain eval-template --config run.json --domain math --output /个人目录/math.json`。每份 Manifest 2.3 绑定域、catalog、Common 和专项政策的摘要。提供真实 revision、split、提取字段、稳定 eval ID、行数与 Parquet 文件 SHA。范围证明的 `material_sha256` 是该目标全部文件条目依次按 `reference_id, sha256, path` 排序后由 `core.contracts.digest` 计算的摘要。受保护的材料目录独立于训练分片。正式材料和原件的约定见 [EVAL_BENCH](EVAL_BENCH.md)。
3. 运行配置的 `evaluation.asset_root` 是材料根，`domain_manifests` 以域名映射到根下固定版本的相对路径。执行 `curator-pretrain eval-check --config run.json --domain math`。除声明外还核对真实表、内容、范围凭证和固定 Marin 的参考要求。公共或多个域引用同一规范目标时复用相同的表与 ID。相互冲突的声明报告冲突。
4. `evaluation.mode=diagnostic` 可用已登记的部分 Parquet，报告期望、实载、缺口与命中证据，保留逻辑出现项和证据。`release` 需要已审定的分配、封存的全部生效材料和真实的去重、去污、筛选证据。旧清单 2.2 以其冻结的完整联合范围重放。

随仓库提供的分配是草案。Common 暂列 C3、GSM8K、HellaSwag、MBPP+；Micro210 的十题仅覆盖 MBPP+ 的一个参考。现有目录共 379 项，44 项有建议归属，335 项长尾仍待审定。用 `domain-plan` 获取当前版本的逐项明细。外部目录包含[实际评测材料和提取规定](EVAL_BENCH.md)，开发和验收写入个人目录。

## 单独生成 Exact、Fuzzy 和去污属性

```mermaid
flowchart TD
  A["L0 · 证书、来源与定位"] --> B["来源构造、域 Normalize 和规则清洗"]
  B --> C["逻辑 L1 · 全部有效出现项"]
  C --> E["Global Exact"]
  C --> F["Global Fuzzy · 统一候选空间"]
  C --> M["Global Decontamination · Mark"]
  A --> D["D0 规范化基线"]
  D --> DF["来源 DF 和全局 DF"]
  C -. "D1 / D2 替代抽样视图" .-> DF
  S["按域封存的 Eval"] --> I["Index 与 Bloom"]
  I --> M
  DF --> M
  E --> J["按永久 ID 合流并检查代表、直接对与保护覆盖"]
  F --> J
  M --> J
  J --> R["诊断或待复核报告"]
  J -->|"仅完整 release 审核通过"| L["L2 Parquet 与逐文件标签"]
```

候选不使用另一条分支预先删除后的子集。普通 Mark 不依赖 Exact 的删除结果。跨域完全重复需要继承额外保护时，核查适用范围和补充命中。代表失效须重选并直接核验，禁止直接沿连通关系删除。DF 的来源抽样只影响公共特征估计，不改变主线参与集合。历史成员必须能够证明其对应基线，禁止直接从历史 L2 反推 DF。

## 看懂独立发布和恢复

来源或域的局部计算完成仅能提交相应证据。全局结果仍取决于比较范围完整、适用材料、成员核验、无未决项及[正式审批](curator_pretrain/orchestration/product/README.md)。`domain-plan` 用于读声明，`eval-check` 另验实际数据，`plan` 给出政策指纹。按[自动运行](AUTOMATION.md)恢复原任务。
