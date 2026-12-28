# 六 Domain L0–L2 配方与维护约定

> **[第七版双入口](PIPELINES.md)**　[单域 Test](curator_pretrain/orchestration/domain_test/README.md) · [全局 Product](curator_pretrain/orchestration/product/README.md) · [验收](V7_CHECKLIST.md)

**本域数据范围**　域负责人可为本域提交[处理域声明](DOMAIN_DECLARATIONS.md)。范围可以是单一原件、闭集映射中的一个值或指定记录。Data 按声明修订标签并签发证书。配方不能在运行时自行改域。

**算法只维护三处**　选择 [六域之一](curator_pretrain/domain_recipes/)，在 `<domain>_parameters.json` 写差异和逐项定义。需要代码时同目录的 `rules.py` 声明非空字符串 VERSION，可分别提供 normalize、clean、verify。由[同一注册表](curator_pretrain/registry/domain_hooks.py)冻结源码和政策，两个入口共用。归一化和清洗接收 text 与原字段的副本，返回 text、keep、reason、evidence。核验接收拟删成员、代表的准许字段和方向覆盖率，返回动作、原因、证据。动作限定 decline、protect、propose_drop、review。禁止从域配方修改公共 MinHash。提交时给出真重复、应保护和信息不足各一例，注明候选是否命中。

## 六个路由与三种不同身份

| processing_domain | 维护包及使用说明 | 默认实现状态 |
| --- | --- | --- |
| general | [GENERAL_GUIDE](curator_pretrain/domain_recipes/general/GENERAL_GUIDE.md) | 继承 Default，已接线；真实来源逐项验收 |
| math | [MATH_GUIDE](curator_pretrain/domain_recipes/math/MATH_GUIDE.md) | 同上；题答/公式由来源适配定义 |
| code | [CODE_GUIDE](curator_pretrain/domain_recipes/code/CODE_GUIDE.md) | 同上；保留文件/仓库边界 |
| agentic | [AGENTIC_GUIDE](curator_pretrain/domain_recipes/agentic/AGENTIC_GUIDE.md) | 同上；明确消息与工具协议 |
| reasoning | [REASONING_GUIDE](curator_pretrain/domain_recipes/reasoning/REASONING_GUIDE.md) | 同上；不新增统一正确性门槛 |
| long_context | [LONG_CONTEXT_GUIDE](curator_pretrain/domain_recipes/long_context/LONG_CONTEXT_GUIDE.md) | 同上；完整记录、有界处理、不截断 |

`primary_domain` 来自下载端的逐条标签或获准的文件继承。`processing_domain` 绑定处理包。`data_types`、`sublabels` 保留多个内容标签。有效正文只有一个主域，旧 `web` 读作 `general`。同一文件可包含多个主域。来源身份决定上游字段、样本边界和[正文构造协议](SOURCE_RECIPES.md)，不因选择某个域而改名。

<a id="domain-binding"></a>

## 从模板切换到自己的域

[单域模板](configs/pipelines/domain_test.json) 预填 `math`，[Product 模板](configs/pipelines/product.json) 的来源示例使用 `general`。两者的 `files` 都是占位路径。复制到个人目录后，先替换来源身份、文件、证书和内容标签，按以下顺序检查。

1. **输入**　下载端签发的每个有效记录只允许一个 `primary_domain`。`data_types` 可有多个值，按真实内容填写。保留 `sublabels` 及依据。不要通过修改标签来匹配模板。
2. **读取**　每个来源的 `processing_domain` 和 `domain_recipe.name` 必须一致，配方用已登记的 `domain_recipe.version`，当前模板填字符串 `"1"`。有证书路由集合时，读取域必须在集合内。混域文件保留逐条路由，读取域不会重标整份文件。见[绑定检查](curator_pretrain/registry/domain_catalog.py)。
3. **范围**　Test 在顶层单独设置 `test_domain`。例如只测 Code 的单域输入时，三个域字段均为 `code`。混域输入允许读取域不同，其他合法域进入 `out_of_scope`。Product 删除 `test_domain`，逐域核对核验器和保护范围。
4. **结果**　按[检查结果与追溯](README.md#review-results)核对拟删、未决和域外计数。按[变更模板](curator_pretrain/domain_recipes/_template/DOMAIN_CONTRIBUTOR_TEMPLATE.md)交付证据。

## 只提交本域的差异

1. **Normalize**。由来源配方先构造题答、仓库或会话。需要额外规范化时实现 `normalize(text, payload)`。保留来源 ID、原字段和标签引用。
2. **Rule-based Clean**。通过 Normalize 的记录进入共享变换，仍保留的记录再进入 `clean(text, payload)`。两种函数都返回恰含 `text`、布尔 `keep`、非空 `reason`、可序列化 `evidence` 的字典。拒绝时上报证据，不能在读取时静默丢弃。
3. **Fuzzy Verification**。默认值从 [Default](curator_pretrain/domain_recipes/default/default_parameters.json) 继承。本域参数文件的 `overrides.verification` 只覆盖以下四项。每个变更都在 `definitions` 中写明定义、取值、默认来源和影响。

| 字段 | 含义与边界 |
| --- | --- |
| `minimum_containment` | 拟删正文的词三元组被代表覆盖的最低比例，数值范围 `(0, 1]`，默认 0.75。提高阈值会减少可提议删除的直接对 |
| `context_fields` | 只传给版本化 `verify` 的原始顶层字段，不做自动相等比较。缺省为空，不得与比较字段或 `text`/`domain` 重叠。适用于 SEC `metadata_filer`、`metadata_period` 和非对称截断标记 `is_truncated` 等 |
| `protect_fields` | 必须比较的原始字段名列表。缺值进入复核，值不同否决本对 |
| `compare_if_present` | 有条件比较的字段名列表。两边都缺时跳过，单边缺失需复核，值不同则否决 |

`protect_fields`、`compare_if_present` 和 `context_fields` 使用不以 `_` 开头的非空字段名，列表内去重，三者之间不能有交集。将可选字段升级为必需时，同时从可选列表移除。见[参数校验](curator_pretrain/registry/domain_hooks.py)。

只有通过基础覆盖与字段约束的直接对才交给 `verify(member, representative, coverage)`。前两项仅含允许比较的字段及显式 `context_fields`，返回 `(action, reason, evidence)`。拒绝当前代表 `decline`、保护成员 `protect`、拟删 `propose_drop`、待复核 `review`。跨域按拟删成员的主域核验。不得把连通分量当作直接删除授权。来源保留政策仍生效。

## 对照和提交

复制[单域模板](configs/pipelines/domain_test.json)，配置真实 L0 和所选域。先运行 `curator-pretrain domain-plan --config run.json` 查看继承和作用域，再用 `curator-pretrain plan --config run.json` 检查分支及算子身份。两份报告的 `verifiers` 都须显示同一组实际核验参数、版本和摘要。Test 只显示目标域，Product 显示全部已解析政策。

Test 的 Domain Exact 同时比较源内和同域跨源重复。Domain Fuzzy 从全部清洗后有效出现项独立生成。Product 改成全局 Exact、全局 Fuzzy 和全局去污，保持相同域接口。旧配方元数据中的 `steps`、`fuzzy_scope` 用于继承与兼容，v2 的作用域由入口固定，不能通过域包改成另一套图。

**Domain Test 和 Product 均默认使用 DuckDB**（`candidate_backend=duckdb`）。在个人配置顶层写 `"candidate_backend": "cudf"` 可做诊断对照。数据量增大时，cuDF 可能凭并行归约和批量关联获得优势，实际收益取决于显存、传输成本和算子覆盖。 先查[适用窗口](SCALING.md)。提交同一 L0 的基线和候选、逐 ID 差异、域外与拒绝计数、真重复、保护例、缺证据例及恢复结果。通过 Test 后再做 Product 全局诊断。普通域贡献不修改环境锁、Eval 或全局选项。新增来源协议、GPU 算子或共享资源策略请走[组件或 Infra 路线](README.md#component-contributors)。
