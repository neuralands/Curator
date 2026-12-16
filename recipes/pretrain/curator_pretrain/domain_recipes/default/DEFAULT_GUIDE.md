# DEFAULT L0–L2 配方

## 第七版域贡献入口

[单域 Test](../../orchestration/domain_test/README.md) · [Product](../../orchestration/product/README.md) · [共享接口](../../../DOMAIN_RECIPES.md)

Default 提供共同参数。域负责人维护正文 Normalize、规则清洗和 Fuzzy 核验三处。域内不得覆盖 MinHash，规则变更附真重复、应保护、证据缺失各一例。Test 报告与 Product 诊断分开提交。

若需新增函数，在本目录放置带 VERSION 的 `rules.py`，按需实现 normalize、clean、verify。域策略只裁定候选对，不能直接删除。以下旧配方中的源内筛选及域内建图仅用于历史入口。

> 从已签发的 L0 记录读取唯一主域，辅助标签可多选。使用分片参数时按实际配方、输入版本与保护范围核对结果。 [接入与验收](../../../L0_L2.md)

版本 `1`。基础模板不是第七个路由；共享算法只在 stages/ 与 NeMo 内实现。

- 配方：[default_recipe.json](default_recipe.json)。步骤完全继承 Default 时无需复制 Python 文件；覆盖步骤需具名版本化入口。
- 参数：[default_parameters.json](default_parameters.json)，只写差异及其定义。完整值、逐项来源和实际组件由 `curator-pretrain domain-plan --config …` 展示。
- 环境：[runtime](environment/default_runtime.json) 与 [增量依赖](environment/default_requirements.in)。当前无额外依赖，共用基础锁。新增依赖必须联合解析并登记最终锁，不能只追加 pip 安装。
- 验收：[声明](validation/default_acceptance.json)。继承并接线不等于真实来源已经验收；`verified_sources` 只能登记有证据的来源。

Default 提供所有域共享的 L0/L1/L2 接口。实际路线绑定已验收的记录标签；每个域继承公共保护清单并维护本域专项。[分域贡献和验收](../../../POOL_EVAL.md)。

更改字段映射要对照正文和排除集合；更改算法/阈值增加误删漏检和集成证据；更改 GPU/环境需真实设备验证。L2 仅指指定范围去重去污完成，未评分、未聚类、未分词。详见 [Domain 贡献约定](../../../DOMAIN_RECIPES.md) 与 [层级](../../../LAYERS.md)。
