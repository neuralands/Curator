# 第七版 · 从下载端 L0 到单域报告或全局 L2

[配置 Test](configs/pipelines/domain_test.json) · [配置 Product](configs/pipelines/product.json) · [参数](PARAMETERS.md) · [逐文件证据](FILE_LABELS.md) · [检查清单](V7_CHECKLIST.md) · [高清图](assets/main-pipeline.png) · [打印版](assets/main-pipeline.pdf)

![选域、共用前处理、两路测试和三路生产](assets/main-pipeline.svg)

## 检查安装与代码版本

从安装包运行 `curator-pretrain plan --config <配置文件>` 可以在提交作业前查看解析后的两路或三路、组件路径、版本和参数指纹。安装包的 JSON 位于 `curator_pretrain/resources/configs/`，组件 Python 源码位于 `curator_pretrain/`。贡献模块必须在受追踪的源码范围内。

带审计的实际运行使用完整的 Curator Git 工作树，按[环境说明](ENVIRONMENT.md)配置源码路径。保存计划和执行证据时对照同一修订的指纹。阶段配置按阶段名和冻结的 SHA-256 绑定，安装路径改变不影响这一部分。组件所在文件变更、旧版含绝对路径的审批指纹均需重新导出并复核，不能沿用旧审批。

## 先选问题

| 我想知道什么 | 选哪个入口 | 我能交付什么 |
| --- | --- | --- |
| 一个域里怎样构造正文、哪些规则误删、相同输入产生几组重复 | [Domain Test](curator_pretrain/orchestration/domain_test/README.md) | 域外计数、拒绝、正文摘录、域内 Exact 与 Fuzzy 拟处置、逐对证据 |
| 新增另一域或历史参考怎样影响代表，哪些样本命中 Eval | [Product 诊断](curator_pretrain/orchestration/product/README.md) | 全局比较和覆盖证据。保护范围不完整时报告 pending |
| 发布正式去重、去污染的语料 | 同一 Product 图，显式申请 release | 全部审核通过后才有 L2。此处没有质量分、语义域或训练 token |

两个模板通过 `extends=shared-v2` 使用仓库自带的[共享配置](configs/pipelines/shared-v2.json)。只需复制所选入口。对象按第一层键覆盖，列表和标量整体替换。例 `"streaming": {"prefetch_depth": 1}` 保留契约版本。

### 选择候选后端

**Domain Test 和 Product 均默认使用 DuckDB**（`candidate_backend=duckdb`）。在个人配置顶层写 `"candidate_backend": "cudf"` 可做诊断对照。数据量增大时，cuDF 可能凭并行归约和批量关联获得优势，实际收益取决于显存、传输成本和算子覆盖。 当前只有 DuckDB 可进入 Product 正式审批。两者都复用 NeMo 和 CUDA，执行器仍由 `execution.backend` 选择。实际分流与回退请查[资源与性能](SCALING.md)。

旧配置如显式选择 `native` 会报错。请在新配置副本里删除该字段以使用默认值，或改为 `duckdb`。重新导出计划，核对后端、输入范围、`verifiers` 与 `operators`，重新申请必要的审批。不要复用旧运行目录。

### 贡献新数据

1. 保留原格式和原字节。由下载端交付来源、revision、原始根目录、文件列表、快照、相对文件名、长度、SHA-256 和每文件的标签引用。只读使用这些材料，已登记的 L0 可按原快照引用。不要为调试覆写上游证书。
2. 复制上述一种模板到个人目录。填写 `tracking_root`、每项 `source_id`、`revision`、`input_root`、`files`、`l0_labels`、`processing_domain`、`domain_recipe` 和适用的 `source_recipe`。来源键必须真实且唯一。先查[正文配方](SOURCE_RECIPES.md)，结构不支持时停在接入阶段。跟踪目录不能放在源码目录或原始数据目录。
3. 有[负责人声明](DOMAIN_DECLARATIONS.md)的文件或子集，Test 与 Product 都核对登记、范围、原件和两条标签证据。按[上游标签协议](L0_L2.md)检查证书的路径、摘要、政策和到期时间。记录证书按原位绑定。文件继承要求证书明确许可，映射型须覆盖实际选择值。已声明的逐条证书失配即阻断。有效正文的 `primary_domain` 仅一个，`web` 兼容映射为 `general`。同文件可混域。业务 ID、出现项 ID、上游标签 ID、内容指纹独立保留。
4. Test 只选一个 `test_domain`。其他合法主域计入 `out_of_scope`，不进入任一候选集。无效标签不能用域外抵消。Product 固定获准来源和参考快照，逐域填写 `evaluation.domain_manifests`。禁止用评测正文充当训练来源。
5. 从仓库根目录使用[已安装的统一环境](ENVIRONMENT.md)，先看计划和预检，再启动。下列命令中的文件是填完的个人配置。计划只解析策略，不能证明文件、设备和材料已验收。

```bash
curator-pretrain plan --config run.json
curator-pretrain preflight --config run.json
curator-pretrain run --config run.json
```

6. 记录 run ID。只在输入、配方、证书、模式和图版本均相同时使用 `--resume-run-id`。主运行目录下查看 `runs/<run_id>/streaming/*/observations/*/`。按结果中的 `diagnostic` 或 `l2` 引用进入 `artifacts/<artifact_id>/`，由 manifest 的 inputs 回溯父项。失败先查 events 和未完成节点。不能凭目录存在判成功。

## 选择与删除的边界

- **共用前处理**。按原位解析单主域和来源结构，构造正文，执行域 Normalize、规则清洗。最后检查非空并重算内容指纹，保留原始定位、原始字段、改写依据和排除原因。每个来源一份逻辑 L1 父清单，包含全部有效出现项。旧文件名 `clean-survivors.parquet` 在 v2 是窄列成员表，`clean-selection.parquet` 的成员均选中。正文缓存、溢写与重放单列计量。
- **Exact**。对同一范围全部最终正文按 MD5 分组，跨批、跨文件和来源归约，独立内容指纹冲突时报错。代表顺序为来源优先级、来源键、原文件顺序、行组、原行和永久 ID。优先级越靠前越优先。可从成员表按快照派生源内重复关系。旧 `dedup_mode=none` 不能豁免此处的 Exact。
- **Fuzzy**。对全部有效正文独立做 NeMo MinHash、LSH、边合并和 CC。Test 单域建一次图，Product 全局建一次图。未先过滤 Exact 拟删项。顺序按来源优先级、来源、逻辑分片、逻辑位置和永久 ID。CC 仅划定候选集合。每个成员 x 对已保留的代表 r 做直接比较，分母用 x 的去重三词片段数。低于阈值可以继续找下一个 r。多个代表可并存。保护、证据不足和组件超预算均不能授权删除。
- **去污**。只有 Product 有此分支。索引、Bloom、单来源 DF 和全局 DF 独立提交。普通 Mark 覆盖所有适用出现项，包含未入 DF 样本和已拟删项。联合范围还依赖 Exact 的保护组。缺某个来源不能以零代替。旧 DF 的内部源内筛选只决定取样。
- **合流**。在永久 ID、内容版本、主域和适用保护范围上核对覆盖。代表被去污或 Exact 排除后，在合格成员间重新直接核验，不沿相似链传递删除。Exact 组的最后一个副本受保守保护。联合政策未获准、批准证据不足、父引用断裂均阻断正式发布。参考只参与比较。对一对一输入，按互斥主结论核算域外、保留、排除、错误和未决，其他原因另存。

## 贡献清洗方法或组件

来源结构由[来源适配](SOURCE_RECIPES.md)处理。域贡献者仅维护 [Normalize、规则清洗和核验](DOMAIN_RECIPES.md)。修改同一来源的清洗规则时从同一 L0 派生两个独立版本，比较正文、保留集、排除集和 ID，再进入相同范围的 Product 诊断。不得从旧 L1 幸存集合推断新增方法的召回。方法验收与训练准入分开。

共享工作由 [注册与调度代码](REPOSITORY_DESIGN.md)维护。仅调整阈值时，先证明输入、签名和边未变，再比较整簇核验和最终合流。改变域范围、来源集合、分片或 DF 口径时，先解释结果变化，再做同工作量计时。

## 升级、对照和回退

| 配置 | 执行契约 | 允许用途 |
| --- | --- | --- |
| `configs/pipelines/domain_test.json` | logical-l1-v2，Test | 单域诊断，无 Eval 或发布入口 |
| `configs/pipelines/product.json` | logical-l1-v2，Product | 默认 diagnostic。正式发布需要独立证据 |
| [main-streaming.json](configs/main-streaming.json) | logical-l1-v1 | 第六版历史回放，保留源内筛选和逐域 Fuzzy |
| [main.json](configs/main.json) | 物理 L1 兼容图 | 旧任务或物理基准，不能给 v2 续跑 |

保留历史快照及其代码版本。升级时只迁移实际来源、已经批准且仍适用的政策和资源配置。详见[兼容性与回放](COMPATIBILITY.md)。
