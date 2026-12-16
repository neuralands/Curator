# 单域 Test

复制[单域模板](../../../configs/pipelines/domain_test.json)，按[共同接入步骤](../../../PIPELINES.md)填来源。选择 `pipeline_mode=test`、一个 `test_domain`，例如 `math`。不接收 Eval、历史 Pool、DF 视图、物理 L1 或批准文件。默认终点为 `dedup`。

`curator-pretrain run --config test.json` 启动共享 Reader、域前处理、Domain Exact 和 Domain Fuzzy。只在当前域归约，源内和域内跨来源重复均有成员映射。其他合法域单独计数。空域不得以另一域的数据补足。

查看结果引用下的 `df-assets/summary.parquet`、`preview.parquet`、`out_of_scope.parquet`、`excluded.parquet` 和 `samples.parquet`。样例按永久 ID 取前 16 条，每条最多 256 个字符。核验父项保存 `pair-evidence.parquet`。检查标签、正文版本、主排除和冲突。报告不可作为 Product 上游。
