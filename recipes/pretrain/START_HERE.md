# 从 L0 开始：先读这一页

> **[第七版双入口](PIPELINES.md)**　[单域 Test](curator_pretrain/orchestration/domain_test/README.md) · [全局 Product](curator_pretrain/orchestration/product/README.md) · [验收](V7_CHECKLIST.md)

**只有负责人提供的子集依据时**　先按[声明和登记流程](DOMAIN_DECLARATIONS.md)固定范围并取得 Data 签发的证书。两个入口都不直接读取申请书来改域。

**第一次使用**　复制 [Test 模板](configs/pipelines/domain_test.json)，填写来源、revision、原件根目录、文件和 L0 证书，选择唯一 test_domain。先执行 `curator-pretrain plan --config run.json`，再用相同配置执行 `preflight` 和 `run`。需要跨域比较时改用独立的 [Product 模板](configs/pipelines/product.json)。两套配置不要共用恢复目录。

新入口直接使用配置决定终点。Test 不提供 Eval，Product 诊断也保留正式图的保护检查。复制模板后先核对 [L0 文件与标签](FILE_LABELS.md)。

**Domain Test 和 Product 均默认使用 DuckDB**（`candidate_backend=duckdb`）。在个人配置顶层写 `"candidate_backend": "cudf"` 可做诊断对照。数据量增大时，cuDF 可能凭并行归约和批量关联获得优势，实际收益取决于显存、传输成本和算子覆盖。 请先了解[资源限制](SCALING.md)。

准备修改配置或代码时，先查 [贡献入口与现有文件](README.md#contribution-locations)；已落地的目录职责与维护位置见 [仓库设计说明](REPOSITORY_DESIGN.md)。数据、组件和 Infra 贡献各有路线，登记组件不等于主线已经执行。

| 你要贡献什么 | 从哪里开始 |
| --- | --- |
| 新数据、来源映射或清洗结果 | [数据贡献路线](README.md#data-contributors)，先选来源配方；需要新算法时再进入组件路线。 |
| 新正文构造、Cleaner 或其他处理组件 | [组件贡献路线](README.md#component-contributors)，明确注册、配置、主线调用和验收。 |
| 分片、I/O、资源、恢复、任务队列或环境 | [Infra 贡献路线](README.md#infra-contributors)与 [SCALING](SCALING.md)。代码位于独立 `curator_pretrain/infra/`，按[现有代码归位表](REPOSITORY_DESIGN.md#infra-design)修改；镜像/锁文件仍在 `environment/`。 |

Infra 支撑各阶段的工程执行；业务步骤由 orchestration 编排，字段、产物和层级验收由 core 管理。性能改动也要核对结果一致性、恢复、标签链接和 DF 抽样，不能只交付吞吐数字。

## 先判断输入是否在当前支持范围

新任务使用已获准的 L0 证书。文件级继承只适用于已证明同质的文件。混域文件按获准的映射或记录证据处理。证书必须精确覆盖原件，保留相对路径、版本、大小和 SHA-256。每条有效记录只有一个主域。没有证书或标签冲突时先让下载端修正，不能从目录名推断。详见[标签与拒绝](FILE_LABELS.md)。

L0 保留原件。按[Reader 契约](parameters/01-normalize.md)和[来源配方](SOURCE_RECIPES.md)核对格式、字段与记录边界。先构造正文，再按域做归一化和规则清洗。不要把列表直接转成字符串。清洗后的逻辑 L1 保留全部有效出现，仅提交窄索引和血缘，正式 L1 正文和标签读写应为零。原件读取、临时溢写和恢复重读另计。

## 用已有环境执行五步

1. 核对[统一环境](ENVIRONMENT.md)、NeMo、Ray 和 CUDA，选择可用的 GPU。服务端运行目录和临时文件都放个人空间。
2. 复制一个模板，填写[来源与证书](L0_L2.md)。选择单域 Test 时只设一个 `test_domain`，不填 Eval。Product 先选诊断，填写真实参考列表和 Eval 范围。两套模板都固定 `logical-l1-v2`。
3. 在安装好本仓库入口的环境执行以下命令，检查计划、证书与预算。模板只用于查看计划。`preflight --static-only` 不启动 Ray，仍需要真实输入。先查 `errors`，Test 和诊断预检的 `can_start_formal_run=false` 属于预期。

```sh
curator-pretrain domain-plan --config run.json
curator-pretrain plan --config run.json
curator-pretrain preflight --config run.json
```

4. 预检通过后执行 `curator-pretrain run --config run.json`。Test 自动停在域内报告，Product 运行至去污合流。不要传旧图的物理 L1 参数。
5. 检查拒绝和域外记录、父清单、逐对证据、实际保护范围与未决数量。按[结果入口表](README.md#review-results)查诊断或正式产物。退出码 0 也可能是诊断完成。正式 L2 另查 `formal_l2_satisfied` 和 `completed_artifacts.l2`。仅在输入、代码、执行计划、证书与配置均未改变时使用原运行 ID 恢复。新方案另用独立目录。

## 调整处理规则

域开发者先看[三处接口与验证](DOMAIN_RECIPES.md)。在冻结的 L0 上一次只改一项，重跑 Test 对照正文、排除原因、候选、逐对证据和标签。进入 Product 前核对跨域保护、Eval 覆盖及审批。基础设施修改另见[性能和故障验收](SCALING.md)。旧配置请按[迁移说明](COMPATIBILITY.md)处理。
