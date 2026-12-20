# MATH L0–L2 配方

**处理域声明**　负责人可为本域选定原件或子集，按[声明流程](../../../DOMAIN_DECLARATIONS.md)登记证据并交 Data 重签。修改配方不改变 L0 主域。

## 第七版域贡献入口

[单域 Test](../../orchestration/domain_test/README.md) · [Product](../../orchestration/product/README.md) · [共享接口](../../../DOMAIN_RECIPES.md)

1. **Normalize 和清洗**　检查题答分列、短题、公式和 LaTeX 边界。Numina 的有效性字段仅对登记来源启用。作用域选 `test_domain=math`。先按同一 L0 复核正文和标签，再看域内 Exact 和 Fuzzy。
2. **核验**　[参数](math_parameters.json) 中 `verification.compare_if_present` 默认比较 `problem`、`question`、`solution`、`answer`。两侧都缺失时此项不适用，单侧缺失须复核，值不同则拒绝本对。若业务必须有该证据，配置 `protect_fields`，同时补充定义。纯正文无法保证识别语义差异。
3. **正反例**　相同题解，与 tan(60°) 和 tan(93°)、同题不同解。保留原 problem、solution 字段。分别记录召回、拟删方向、保留理由和证据缺失。到 Product 验证加入其他域时的变化。

## 接入和验收

1. 修改 [math_parameters.json](math_parameters.json) 的 `overrides.verification`，在 `definitions` 解释每项变化。确需代码时在此目录增加 `rules.py` 和非空字符串 `VERSION`，按需实现 [normalize、clean、verify](../../../DOMAIN_RECIPES.md)。来源结构由[来源协议](../../../SOURCE_RECIPES.md)决定。
2. 从[单域模板](../../../configs/pipelines/domain_test.json)按[来源与测试域绑定](../../../DOMAIN_RECIPES.md#domain-binding)填写已签发 L0、读取配方与 `test_domain=math`。核对 `domain-plan` 的继承、`plan` 的分支与两者 `verifiers.math`。Test 只生成域内拟处置，源内重复也参与域内 Exact 与独立 Fuzzy。
3. 冻结输入，比较正文、拒绝、域外计数、逐对判定、标签和恢复。按[本域验收要求](validation/math_acceptance.json)提交证据。Product 另核对全局重复、拟删域方向和 Eval 保护。域贡献不要求维护全局环境锁或替换入口编排。

**Domain Test 和 Product 均默认使用 DuckDB**（`candidate_backend=duckdb`）。在个人配置顶层写 `"candidate_backend": "cudf"` 可做诊断对照。数据量增大时，cuDF 可能凭并行归约和批量关联获得优势，实际收益取决于显存、传输成本和算子覆盖。 参见[资源与回退](../../../SCALING.md)。
