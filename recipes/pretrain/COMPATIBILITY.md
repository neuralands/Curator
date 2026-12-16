# 旧版任务回放与迁移

[当前执行图](PIPELINES.md) · [第七版模板](configs/pipelines/) · [当前参数](PARAMETERS.md)

| 历史入口 | 历史含义 | 迁移注意事项 |
| --- | --- | --- |
| [main.json](configs/main.json) | 分步 ingest、normalize、clean，支持物理 L1 与相应的逐文件标签 | 物理 L1 可能已经删掉源内重复。新图从带证书的 L0 重新生成全部出现项 |
| [main-streaming.json](configs/main-streaming.json) | logical-l1-v1，Source Exact、排序、分域 Fuzzy | 此前的代表、DF、验证和性能收据只说明原合同 |
| 显式选用旧第三种候选后端的 v2 任务 | 旧版的 `candidate_backend=native` | 在原提交回放。新运行移除该设置或选择 `duckdb`。`cudf` 仅供对照 |

NeMo 原生 Stage、`native_io.py`、原生依赖和执行能力标记仍服务于算法及兼容任务。不要在 `execution.backend` 中填写 DuckDB 或 cuDF。

## 迁移顺序

1. 固定旧代码、配置、输入清单、标签、政策及产物。使用当时的入口和环境复核历史收据。旧命令的 `--until clean` 和 `--from-l1` 不适用于新版双入口。
2. 新建个人输出目录，选择 Test 或 Product。核对已登记的原件、主域和来源配方。不要移动原文件、修改标签或将旧清单改名复用。
3. 比较 `plan` 与 `domain-plan` 中的版本、核验参数、算子及后端。先做固定输入的逐 ID 诊断，再复核保护、重放与验收。新政策需重新审批。

## 历史资料

[分步运行手册](https://github.com/neuralands/Curator/blob/88d4a48faa9dcdb04b2386ff2b5c4ffe6c14793c/recipes/pretrain/AUTOMATION.md) · [旧参数参考](https://github.com/neuralands/Curator/blob/88d4a48faa9dcdb04b2386ff2b5c4ffe6c14793c/recipes/pretrain/PARAMETERS.md) · [原贡献手册](https://github.com/neuralands/Curator/blob/88d4a48faa9dcdb04b2386ff2b5c4ffe6c14793c/recipes/pretrain/README.md) · [旧版扩展参数与基准](https://github.com/neuralands/Curator/blob/88d4a48faa9dcdb04b2386ff2b5c4ffe6c14793c/recipes/pretrain/SCALING.md) · [第六版交接](STREAMING_HANDOFF.md) · [历史复查](STREAMING_REVIEW.md) · [历史验收矩阵](STREAMING_MATRIX.md)
