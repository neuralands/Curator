# Domain 配方维护模板

## 第七版域贡献入口

[单域 Test](../../orchestration/domain_test/README.md) · [Product](../../orchestration/product/README.md) · [共享接口](../../../DOMAIN_RECIPES.md)

Default 提供共同参数。域负责人维护正文 Normalize、规则清洗和 Fuzzy 核验三处。域内不得覆盖 MinHash，规则变更附真重复、应保护、证据缺失各一例。Test 报告与 Product 诊断分开提交。

若需新增函数，在本目录放置带 VERSION 的 `rules.py`，按需实现 normalize、clean、verify。域策略只裁定候选对，不能直接删除。以下旧配方中的源内筛选及域内建图仅用于历史入口。

此目录不是可路由配方。仅六个稳定 domain 可登记；先复制结构到对应 domain，固定父版本，保留未覆盖步骤的继承。

逐项填写：来源结构与适配、六个步骤的覆盖/继承、参数定义与来源、Fuzzy 比较范围、环境最终锁、资源、验收证据和未支持边界。更改 `steps` 的入口必须位于本配方包并经实际 DAG 调用；不要复制框架。详见 [DOMAIN_RECIPES](../../../DOMAIN_RECIPES.md)。
