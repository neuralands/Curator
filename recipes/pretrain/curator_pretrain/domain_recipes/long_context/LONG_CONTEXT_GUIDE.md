# LONG_CONTEXT L0–L2 配方

> 从已签发的 L0 记录读取唯一主域，辅助标签可多选。使用分片参数时按实际配方、输入版本与保护范围核对结果。 [接入与验收](../../../L0_L2.md)

版本 `1`。保持完整记录；字节/特征预算超限应明确失败，不截断正文，不提前做 Qwen 分词。

- 配方：[long_context_recipe.json](long_context_recipe.json)。步骤完全继承 Default 时无需复制 Python 文件；覆盖步骤需具名版本化入口。
- 参数：[long_context_parameters.json](long_context_parameters.json)，只写差异及其定义。完整值、逐项来源和实际组件由 `curator-pretrain domain-plan --config …` 展示。
- 环境：[runtime](environment/long_context_runtime.json) 与 [增量依赖](environment/long_context_requirements.in)。当前无额外依赖，共用基础锁。新增依赖必须联合解析并登记最终锁，不能只追加 pip 安装。
- 验收：[声明](validation/long_context_acceptance.json)。继承并接线不等于真实来源已经验收；`verified_sources` 只能登记有证据的来源。

已验收 v2 记录的 `primary_domain` 包含 `long_context` 时按此域路线处理。清洗从封存 L0 开始，在源内 Exact 及排序前执行。维护[本域 Eval 默认项与调整理由](long_context_eval.json)，核对公共继承和跨域保护，再独立封存。[配置与验收](../../../POOL_EVAL.md)。

更改字段映射要对照正文和排除集合；更改算法/阈值增加误删漏检和集成证据；更改 GPU/环境需真实设备验证。L2 仅指指定范围去重去污完成，未评分、未聚类、未分词。详见 [Domain 贡献约定](../../../DOMAIN_RECIPES.md) 与 [层级](../../../LAYERS.md)。
