# 全局 Product

复制[生产模板](../../../configs/pipelines/product.json)，按[共同接入步骤](../../../PIPELINES.md)填写来源与已封存的评测材料。`pipeline_mode=product` 固定三路全局处理，不设 test_domain。默认终点 `decontam`。默认 D0 保留原 DF 定义。D1 和 D2 需分别验收。

`curator-pretrain run --config product.json` 启动全局 Exact、全局 Fuzzy 和去污。诊断也执行同一生产图。按结果的父引用查 `exact.parquet`、`components.parquet`、`pair-evidence.parquet`、`mark.parquet`、`final-pair-evidence.parquet`、`decisions.parquet`、`pending.parquet`。最后一份完全重复正文不能只按代表的域放弃其他域的保护。

先运行 `curator-pretrain plan --config product.json`。正式模式 `evaluation.mode=release` 仅接受 native 路线。将 `release_approval` 指向相对配置文件的 JSON，内含相同 `policy_sha256` 及 `membership`、`cross_domain_protection`、`df_view`、`verification` 四个审定项。每项需 `approved=true`、真实 `approved_by` 和复现实证的 `evidence_sha256`。这是审定记录的结构和指纹检查，人工还需核验签署人及对应实证。部分材料、诊断标签、缺失审定或待复核结论不能授权发布。
