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

`preflight --static-only` 只检查静态条件。普通预检与 `run` 对两种后端都检查 DuckDB 和 threadpoolctl 依赖，并报告 `candidate_backend`。保留实际 run ID 和配置。任务中止后先查状态。只有代码、策略、后端、证书、输入与作用域均未变化时才恢复原运行。

```sh
curator-pretrain status --root "$ROOT" --run-id "$RUN_ID"
curator-pretrain run --config run.json --resume-run-id "$RUN_ID"
```

## 从产物反查原件

`ROOT` 是该次运行的跟踪根目录。用已提交的产物 ID 和记录 ID 查询，勿把临时计算 ID 当作永久记录键。

```sh
curator-pretrain inspect --root "$ROOT" --artifact-id "$ARTIFACT_ID"
curator-pretrain trace --root "$ROOT" --artifact-id "$ARTIFACT_ID" --record-id "$RECORD_ID"
```

强制独立审计是 Python 调用 [ArtifactStore.audit(ref)](curator_pretrain/core/artifacts.py)。检查父清单、文件摘要、标签定位、保留与排除、未决项、保护范围和正式审批。逻辑 L1 无独立正文或标签文件，沿[文件证据](FILE_LABELS.md)追踪。Test 报告与 Product 诊断不可升级为正式 L2。
