# Default · 域包的公共基线

[配方元数据](default_recipe.json) 和 [默认参数](default_parameters.json) 供六域继承。普通域改动只在目标包覆盖 [三个接口](../../../DOMAIN_RECIPES.md)。平台维护者修改 Default 时，须在六域对照继承值、标签、核验证据与跨域行为。

| 位置 | 职责 |
| --- | --- |
| [L0](l0/) | 输入协议和已授权的标签继承，原件只读 |
| [L1](l1/) | 来源构造、域归一化和清洗。v2 保留每个有效出现项的逻辑清单 |
| [L2](l2/) | 比较与保护规则。Test 只出报告，Product 完成全局合流和审核才可发布 |

v2 执行图以[双入口](../../../PIPELINES.md)为准。环境由平台统一维护。

**Domain Test 和 Product 均默认使用 DuckDB**（`candidate_backend=duckdb`）。在个人配置顶层写 `"candidate_backend": "cudf"` 可做诊断对照。数据量增大时，cuDF 可能凭并行归约和批量关联获得优势，实际收益取决于显存、传输成本和算子覆盖。 运行时选择由 [shared-v2](../../../configs/pipelines/shared-v2.json) 统一提供，不写入域包。详见[适用范围](../../../SCALING.md)。
