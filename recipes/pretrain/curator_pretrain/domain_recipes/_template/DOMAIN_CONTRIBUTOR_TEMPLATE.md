# 域规则变更说明模板

**处理域声明**　负责人可为本域选定原件或子集，按[声明流程](../../../DOMAIN_DECLARATIONS.md)登记证据并交 Data 重签。修改配方不改变 L0 主域。

**适用范围**　填写现有域、来源快照、单一主域证据、预期行为和失效边界。先检查[域包](../../../DOMAIN_RECIPES.md)。注册新域属于平台变更，复制 [schema 样例](domain_recipe_template.json) 不会自动注册。

| 本次改哪里 | 请填写 |
| --- | --- |
| Normalize | 仅列与来源构造和共享变换的差异、前后正文和追溯证据 |
| Rule-based Clean | 适用条件、拒绝原因、计数及误删反例 |
| Fuzzy Verification | 拟删方向、字段存在性、阈值、直接比较证据与保护例 |

只填受影响的项。附上以下复核信息，未运行的场景写明原因。

- 输入与范围。给出 L0 快照、证书摘要、`processing_domain`、配方版本和 `test_domain`，注明是否混域。
- 可复现证据。列出基线与候选的代码版本、`pipeline_run_id`、`verifiers` 差异和报告引用，附有代表性的 `rid`、版本和判定原因。敏感正文放在获准的个人目录。
- 放行边界。区分 [Test 报告、Product 诊断与正式发布](../../../README.md#review-results)，列出未决和未覆盖范围。说明如何回到上一个配方版本。

注明参数名、单位、范围、继承值、覆盖值和影响。需要函数时记录 `rules.py` 的 `VERSION` 和源码摘要。按相同 L0 提交 Test 对照、缺失字段和恢复证据，再给出 Product 跨域复查范围。说明仍未验证的项目。

**Domain Test 和 Product 均默认使用 DuckDB**（`candidate_backend=duckdb`）。在个人配置顶层写 `"candidate_backend": "cudf"` 可做诊断对照。数据量增大时，cuDF 可能凭并行归约和批量关联获得优势，实际收益取决于显存、传输成本和算子覆盖。 提交性能主张前附[同口径对照](../../../SCALING.md)。
