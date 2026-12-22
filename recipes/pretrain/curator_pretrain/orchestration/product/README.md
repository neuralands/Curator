# 全局 Product

**L0 准入**　两个入口都接受[经登记的负责人声明](../../../DOMAIN_DECLARATIONS.md)，同样核对原件、标签与依赖。含限诊断声明的来源只能进入诊断，不能用于正式 L2 发布。

复制[生产模板](../../../configs/pipelines/product.json)，按[共同接入步骤](../../../PIPELINES.md)填写来源与已封存的评测材料。`pipeline_mode=product` 固定三路全局处理，不设 test_domain。默认终点 `decontam`。默认 D0 保留原 DF 定义。D1 和 D2 需分别验收。

**Domain Test 和 Product 均默认使用 DuckDB**（`candidate_backend=duckdb`）。在个人配置顶层写 `"candidate_backend": "cudf"` 可做诊断对照。数据量增大时，cuDF 可能凭并行归约和批量关联获得优势，实际收益取决于显存、传输成本和算子覆盖。 先看[窗口、回退与验收](../../../SCALING.md)。用 `plan` 和 `domain-plan` 检查实际后端和 `verifiers`。

`curator-pretrain run --config product.json` 启动全局 Exact、全局 Fuzzy 和去污。诊断也执行同一生产图。按结果的父引用查 `exact.parquet`、`components.parquet`、`pair-evidence.parquet`、`mark.parquet`、`final-pair-evidence.parquet`、`decisions.parquet`、`pending.parquet`。最后一份完全重复正文不能只按代表的域放弃其他域的保护。

按[结果与追溯](../../../README.md#review-results)区分三种输出。

- 常规诊断从 `completed_artifacts.diagnostic` 找 `df-assets/summary.parquet`，沿父引用查各分支。未决记录可能使结果处于 `pending`。
- 运行中保护范围缺失时，若已生成缺口报告，查 `uncovered_scopes`、`df-assets/uncovered-scopes.parquet` 和 `pending.parquet`。缺少判定不能记成零命中。输入校验提前失败时可能没有报告。
- 正式完成须核对 `status=completed`、`formal_l2_satisfied=true` 和 `completed_artifacts.l2`。用 `inspect` 检查引用，并按[运行指南](../../../AUTOMATION.md)复审产物。单个分片提交成功或诊断返回 0 都不足以发布。

先运行 `curator-pretrain plan --config product.json`。正式模式 `evaluation.mode=release` 仅接受 `duckdb`。变更后端后须按新策略重新审批。将 `release_approval` 指向相对配置文件的 JSON，内含相同 `policy_sha256` 及 `membership`、`cross_domain_protection`、`df_view`、`verification` 四个审定项。每项需 `approved=true`、真实 `approved_by` 和复现实证的 `evidence_sha256`。这是审定记录的结构和指纹检查，人工还需核验签署人及对应实证。部分材料、诊断标签、缺失审定或待复核结论不能授权发布。

## Product 核验列缓存

用 `CURATOR_PRODUCT_PROJECTIONS=1 curator-pretrain run --config product.json` 启用。默认关闭，仅限新启动的 Product 诊断且 `automation.cache_mode=off`。列缓存与正文共用一次运行的 `memory_bytes`，列上限由四分之一调整为一半。正文按内容块读取，核验字段覆盖所有域的保护字段和可选比较字段。

初次核验与合流复核可复用同一列缓存。历史来源、启用了 substring 的初次核验保留完整读取。淘汰后按原路径恢复，字段过大或解析失败时交回原核验器处理。观察 `product_projection_cache` 事件及 `verification_projection_hits`、`verification_projection_misses`、`verification_projection_fallbacks`，对比代表、成对证据、最终决定、回读量与峰值内存。
