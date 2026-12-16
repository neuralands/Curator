# LONG_CONTEXT L0–L2 配方

## 第七版域贡献入口

[单域 Test](../../orchestration/domain_test/README.md) · [Product](../../orchestration/product/README.md) · [共享接口](../../../DOMAIN_RECIPES.md)

1. **Normalize 和清洗**　保留页序、文档边界和章节连续性，分列页眉误删与单条长度超限。作用域选 `test_domain=long_context`。先按同一 L0 复核正文和标签，再看域内 Exact 和 Fuzzy。
2. **核验**　[参数](long_context_parameters.json) 中 `verification.compare_if_present` 默认比较 `report_period`、`revision`、`language`、`document_id`。两侧都缺失时此项不适用，单侧缺失须复核，值不同则拒绝本对。若业务必须有该证据，配置 `protect_fields`，同时补充定义。纯正文无法保证识别语义差异。
3. **正反例**　同一版本的文档重复与同模板不同财报期、修订版和语言版本。分别记录召回、拟删方向、保留理由和证据缺失。到 Product 验证加入其他域时的变化。

若需新增函数，在本目录放置带 VERSION 的 `rules.py`，按需实现 normalize、clean、verify。域策略只裁定候选对，不能直接删除。以下旧配方中的源内筛选及域内建图仅用于历史入口。

> 从已签发的 L0 记录读取唯一主域，辅助标签可多选。使用分片参数时按实际配方、输入版本与保护范围核对结果。 [接入与验收](../../../L0_L2.md)

版本 `1`。保持完整记录；字节/特征预算超限应明确失败，不截断正文，不提前做 Qwen 分词。

- 配方：[long_context_recipe.json](long_context_recipe.json)。步骤完全继承 Default 时无需复制 Python 文件；覆盖步骤需具名版本化入口。
- 参数：[long_context_parameters.json](long_context_parameters.json)，只写差异及其定义。完整值、逐项来源和实际组件由 `curator-pretrain domain-plan --config …` 展示。
- 环境：[runtime](environment/long_context_runtime.json) 与 [增量依赖](environment/long_context_requirements.in)。当前无额外依赖，共用基础锁。新增依赖必须联合解析并登记最终锁，不能只追加 pip 安装。
- 验收：[声明](validation/long_context_acceptance.json)。继承并接线不等于真实来源已经验收；`verified_sources` 只能登记有证据的来源。

已验收 v2 记录的 `primary_domain` 包含 `long_context` 时按此域路线处理。清洗从封存 L0 开始，在源内 Exact 及排序前执行。维护[本域 Eval 默认项与调整理由](long_context_eval.json)，核对公共继承和跨域保护，再独立封存。[配置与验收](../../../POOL_EVAL.md)。

更改字段映射要对照正文和排除集合；更改算法/阈值增加误删漏检和集成证据；更改 GPU/环境需真实设备验证。L2 仅指指定范围去重去污完成，未评分、未聚类、未分词。详见 [Domain 贡献约定](../../../DOMAIN_RECIPES.md) 与 [层级](../../../LAYERS.md)。
