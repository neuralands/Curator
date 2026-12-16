# 第七版运行、恢复和审计

[准备输入](L0_L2.md) · [选择图](PIPELINES.md) · [历史配置迁移](COMPATIBILITY.md)

## 已下载原件显式接入不再次复制

直接引用已经封存的 L0，保持原始字节、相对文件名、SHA-256、版本和证书。将 `tracking_root` 设在个人空间。若证书缺失或失效，交下载端处理。不要把原件拷进跟踪目录充当新来源。

## 所有权与参数

从 [Test](configs/pipelines/domain_test.json) 或 [Product](configs/pipelines/product.json) 复制一份个人 `run.json`，按[接入清单](L0_L2.md)填写。前者只跑单域 dedup，后者固定全局 decontam，默认诊断。

**Domain Test 和 Product 均默认使用 DuckDB**（`candidate_backend=duckdb`）。在个人配置顶层写 `"candidate_backend": "cudf"` 可做诊断对照。数据量增大时，cuDF 可能凭并行归约和批量关联获得优势，实际收益取决于显存、传输成本和算子覆盖。 先查[生效条件](SCALING.md)。

```sh
curator-pretrain domain-plan --config run.json
curator-pretrain plan --config run.json
curator-pretrain preflight --config run.json
curator-pretrain run --config run.json
```

`preflight --static-only` 跳过运行环境检查，仍校验已声明的输入。只想看模板时执行前两条计划命令。普通预检与 `run` 对两种后端都检查 DuckDB 和 threadpoolctl 依赖，并报告 `candidate_backend`。保留实际 run ID 和配置。任务中止后先查状态。只有代码、策略、后端、证书、输入与作用域均未变化时才恢复原运行。

```sh
curator-pretrain status --root "$ROOT" --run-id "$RUN_ID"
curator-pretrain run --config run.json --resume-run-id "$RUN_ID"
```

<a id="report-lookup"></a>

## 从报告找到一条记录

`run` 向标准输出打印 JSON。在个人目录用重定向或作业日志保留每次输出和退出码。`ROOT` 对应 `tracking_root`，`RUN_ID` 对应 `pipeline_run_id`。`status` 查询运行事件和分区尝试。判定是否发布请看[本次 run 的返回值](README.md#review-results)。

1. 从 `completed_artifacts.diagnostic` 或 `completed_artifacts.l2` 取 `artifact_id` 和 `relative_path`。先用 `inspect` 检查清单。路径以 `ROOT` 为基准，父项按清单中的 `inputs` 定位。
2. Test 在诊断产物的 `df-assets/preview.parquet` 按 `rid` 查 `version`、`exact_rep`、`fuzzy_rep` 和 `proposal`。没有该行时，查同目录的 `excluded.parquet` 和 `out_of_scope.parquet`。跨版本比较先对齐 `rid`，确认 `version` 一致后再直接比较该正文的判定。
3. Product 从[诊断或发布产物](curator_pretrain/orchestration/product/README.md)沿父引用查对应表。按各表实际列名核对成员、代表、逐对核验和命中证据。缺少保护范围时先查 `uncovered_scopes`。
4. `trace` 在标准的 `data`、`rejected`、`errors`、`attributes`、`decisions` 通道查 `trace_record_id`，再沿 `lineage.output_record_id` 回溯。它不扫描 `df-assets`。报告中的 `rid` 对应永久记录键，临时计算编号不能替代它。见[查询实现](curator_pretrain/core/queries.py)。

## 从产物反查原件

`ROOT` 是该次运行的跟踪根目录。用已提交的产物 ID 和记录 ID 查询，勿把临时计算 ID 当作永久记录键。

```sh
curator-pretrain inspect --root "$ROOT" --artifact-id "$ARTIFACT_ID"
curator-pretrain trace --root "$ROOT" --artifact-id "$ARTIFACT_ID" --record-id "$RECORD_ID"
```

强制独立审计是 Python 调用 [ArtifactStore.audit(ref)](curator_pretrain/core/artifacts.py)。检查父清单、文件摘要、标签定位、保留与排除、未决项、保护范围和正式审批。逻辑 L1 无独立正文或标签文件，沿[文件证据](FILE_LABELS.md)追踪。Test 报告与 Product 诊断不可升级为正式 L2。
