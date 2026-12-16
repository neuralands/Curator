# 仓库设计与贡献代码位置

[双入口操作](PIPELINES.md) · [按任务查贡献位置](README.md#contribution-locations) · [后端与资源](SCALING.md) · [第七版验收](V7_CHECKLIST.md)

## 实际目录分别做什么

以下路径相对 `recipes/pretrain/`。只列与配方、执行和发布有关的部分。

```text
configs/
├── pipelines/          domain_test.json、product.json 共用 shared-v2.json
├── stages/             Normalize、Dedup/Decontam、评分聚类、训练分词与配比
├── execution/          流式资源与批量参数
├── sources/            来源配置材料
├── labels/             标签协议
└── eval/               公共评测范围
curator_pretrain/
├── orchestration/
│   ├── domain_test/    单域计划、报告与验收
│   └── product/        全局计划、发布申请与验收
├── domain_recipes/     default、_template 和六个域包
├── streaming/          共享出现项、去重、去污、关联与发布执行
├── stages/
│   ├── s01_normalize/  读取、来源适配和归一化
│   ├── s02_curation/   去重、去污与 GPU 内核
│   ├── s03_quality_domains/
│   └── s03_data_mix/
├── core/               契约、产物、标签、发布政策与候选后端
├── registry/           来源、域、核验器、Pool 与评测政策
├── infra/              执行器、文件 I/O、资源和队列
├── shared/             共享工具与路径
├── resources/          安装包使用的配置和环境资源
├── _compat/            历史接口适配
└── _vendor/            有来源声明的外部实现
```

### 配置与说明文件

- [入口模板](configs/pipelines/) 按第一层设置继承 [shared-v2](configs/pipelines/shared-v2.json)，绑定分片 Normalize 与 CUDA 阶段参数。[执行预算](configs/execution/streaming.json) 由共享模板覆盖为 `logical-l1-v2`。
- [来源配方](configs/source-recipes.json) 定义样本单位和上游字段。[域包](DOMAIN_RECIPES.md) 维护六域差异。[Pool 与 Eval](POOL_EVAL.md) 管理参考及保护范围。两类身份分开追踪。
- **Domain Test 和 Product 均默认使用 DuckDB**（`candidate_backend=duckdb`）。在个人配置顶层写 `"candidate_backend": "cudf"` 可做诊断对照。数据量增大时，cuDF 可能凭并行归约和批量关联获得优势，实际收益取决于显存、传输成本和算子覆盖。 适用条件见 [SCALING](SCALING.md)。后端选择不改变作用域。历史执行图放在[迁移指南](COMPATIBILITY.md)。

### Python 代码分工和现有文件

| 修改点 | 首先读哪里 | 依赖规则 |
| --- | --- | --- |
| 命令、配置、调度 | [cli](curator_pretrain/orchestration/cli.py)、[config](curator_pretrain/orchestration/config.py)、[plans](curator_pretrain/orchestration/plans.py) | 配置解析先于组图。`plan` 和 `domain-plan` 共用 [selected_verifiers](curator_pretrain/registry/domain_hooks.py) |
| 单域 Test | [plan](curator_pretrain/orchestration/domain_test/plan.py)、[acceptance](curator_pretrain/orchestration/domain_test/acceptance.py) | 仅单域 Exact 与 Fuzzy，无生产依赖或发布权 |
| 全局 Product | [plan](curator_pretrain/orchestration/product/plan.py)、[acceptance](curator_pretrain/orchestration/product/acceptance.py) | 调度全局 Exact、全局 Fuzzy 和去污，读取审核材料 |
| 共享执行 | [graph](curator_pretrain/streaming/graph.py)、[occurrences](curator_pretrain/streaming/occurrences.py)、[source](curator_pretrain/streaming/source.py) | 两个计划共用底层，禁止互相导入，禁止共享层反向导入具体计划 |
| 去重和直接核验 | [rank](curator_pretrain/streaming/rank.py)、[fuzzy](curator_pretrain/streaming/fuzzy.py)、[verification](curator_pretrain/streaming/verification.py) | 独立候选空间，按拟删方核验 |
| 后端选择 | [契约](curator_pretrain/core/candidate_backend.py)、[分流](curator_pretrain/streaming/candidates.py) | 编号、映射、DF 和合流共用选择器，保留 NeMo 算子 |
| 保护与合流 | [evaluation](curator_pretrain/streaming/evaluation.py)、[join](curator_pretrain/streaming/join.py) | 保护范围与代表变更显式留证，缺口待复核 |
| 发布和重审 | [release_policy](curator_pretrain/core/release_policy.py)、[publication](curator_pretrain/streaming/publication.py) | 同一政策检查用于 Product 准入、发布和重开。重审还校验父依赖、覆盖与记录 |
| 追踪 | [artifacts](curator_pretrain/core/artifacts.py)、[file_labels](curator_pretrain/core/file_labels.py)、[material](curator_pretrain/streaming/material.py) | 逻辑 L1 只持引用，物理分片和已提交证据接受完整性检查 |

<a id="infra-design"></a>

### 独立 Infra · 范围与贡献边界

资源实现、NeMo 执行器适配和通用写出放在 [infra](curator_pretrain/infra/)。流式算子及依赖、回压和按区归约放在 [streaming](curator_pretrain/streaming/)。`core` 维护跨计划都必须满足的完整性约束。只有计划与命令决定允许执行的分支。详见 [Infra 验收](SCALING.md#infra-贡献路线)。

## 数据和模块怎样连接

一个原始文档可有多个相同正文的出现项。以原位和永久 ID 保持可追溯性，以内容版本检测正文变化，以短整型编号供本次计算使用。清洗后生成逻辑 L1，保留全部有效出现项。Test 在单域生成报告，Product 按全局成员表合流，发布资格由冻结政策与实证决定。

### DF 为什么要求冻结 Normalize 布局

D0 使用独立规范化抽样基线。改变逻辑分片、文件顺序或者来源内抽样筛选可能改变前缀、公共特征和污染判定。重新分片须比较样本 ID、分母、特征、Mark 与最终决定，单看文件数或吞吐不足以证明一致性。

## 目录迁移与兼容规则

`s03_quality_domains` 与 `s03_data_mix` 保持后续职责。第七版入口不自动执行训练分词或配比。历史 Source Exact、物理排序和旧运行模板仅用于复现旧任务。修改公共模块时同步核对包资源、命令输出及 [兼容边界](COMPATIBILITY.md)。
