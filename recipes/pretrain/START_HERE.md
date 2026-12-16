# 从 L0 开始：先读这一页

> **[第七版双入口](PIPELINES.md)**　[单域 Test](curator_pretrain/orchestration/domain_test/README.md) · [全局 Product](curator_pretrain/orchestration/product/README.md) · [验收](STREAMING_MATRIX.md)

**第一次使用**　复制 [Test 模板](configs/pipelines/domain_test.json)，填写来源、revision、原件根目录、文件和 L0 证书，选择唯一 test_domain。先执行 `curator-pretrain plan --config run.json`，再用相同配置执行 `preflight` 和 `run`。需要跨域比较时改用独立的 [Product 模板](configs/pipelines/product.json)。两套配置不要共用恢复目录。

新入口直接使用配置决定终点。Test 不提供 Eval，Product 诊断也保留正式图的保护检查。复制模板后先核对 [L0 文件与标签](FILE_LABELS.md)。

下文标为「旧图」的内容仅供历史回放。新任务按第七版模板执行。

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
3. 在安装好本仓库入口的环境执行以下命令，检查计划、证书与预算。静态检查可另加 `--static-only`，它不启动 Ray。

```sh
curator-pretrain plan --config run.json
curator-pretrain preflight --config run.json
```

4. 预检通过后执行 `curator-pretrain run --config run.json`。Test 自动停在域内报告，Product 运行至去污合流。不要传旧图的物理 L1 参数。
5. 检查拒绝和域外记录、父清单、逐对证据、实际保护范围与未决数量。核对 `eligible_for_training` 和 `formal_l2_satisfied`。仅在输入、代码、执行计划、证书与配置均未改变时使用原运行 ID 恢复。新方案另用独立目录。

## 如何增加 rule-based 过滤

在 `extensions` 中加入以下短配置片段；它不是完整运行配置，也不是已经通过 Proxy 验证的通用配方：

```json
"rules": {"name": "nemo_heuristic_rules", "version": "1", "parameters": {
  "filters": [
    {"name": "word_count", "parameters": {"min_words": 50, "max_words": 100000, "lang": "en"},
     "apply_to": {"languages": ["en"], "data_types": ["general"]}},
    {"name": "repeated_lines", "parameters": {"max_repeated_line_fraction": 0.7},
     "apply_to": {"data_types": ["general"]}}
  ]}}
```

执行顺序是 **Cleaner → 全部 after_clean 改写 → 原生规则评分 → 每条适用规则判定 → 主线统一保留/排除**。任何适用规则失败即排除，但保留全部规则分数与失败原因，不在工厂里直接丢行。未适用的规则标为 skipped；没有任何适用规则时只通过非空检查，不能称为通过了那些未执行的规则。重新清洗会清除旧的规则信号，再计算当前规则。

每条规则可用 `id` 声明唯一身份，省略时使用 `name`；同类规则用于不同语种时必须填不同 `id`。`parameters` 只能使用[参数表](PARAMETERS.md#可选-rule-based-过滤原生-nemo-规则)列出的键；默认值会记录在有效配置中。`apply_to.languages` 与 `apply_to.data_types` 两个条件同时满足才应用；每个列表内部为任一匹配，未写某一条件表示不限制。多类型记录只要有一项匹配即适用，不能把 `general+math` 当成“只含 general”。语种未知时不匹配显式语种范围。

逐条 `trace_rule_score_<i>` 保存第 i 条原生规则统计，`trace_rule_pass_<i>` 保存该规则阈值判断；**最终是否适用**以 `trace_rule_decision` 为准，其中保存 `keep/reason_code/failed_rules/skipped_rules/evaluated_rules`。i 从 0 开始对应本轮 `filters` 顺序。这些是清洗统计，不是 L3 quality score，不授予 L3。完整阈值、规则身份和适用范围保存于本轮配置、操作参数及 `rule_policy`。

## 最容易踩的坑

| 陷阱 | 必须遵循的规则 |
| --- | --- |
| 看到 `clean` 就以为做了全部过滤 | 默认只有空白/非空处理；用 `components` 和 `preflight.effective_rule_filters` 确认实际选择。额外启发式来自 NeMo，不冒称 Marin 默认。 |
| 把 `max_repeated_line_fraction=0.7` 当成“允许 70% 重复” | 原生函数实际要求 **唯一非空行数/全部非空行数 ≥ 0.7**；段落规则同样是最低唯一占比。高阈值更严格。不要只看变量名猜方向。 |
| 英文字符规则用于中文 | `NonAlphaNumericFilter` 使用 ASCII 正则，且把换行与 `?!,.` 也算入允许字符；配置要求显式限制 `languages=["en"]`。中文不能照抄。 |
| 词数当作 Qwen token 数 | NeMo 词数：`en` 等语种按空白切分；`zh` 用 Jieba、`ja` 用 MeCab，需对应依赖。固定 splitter 和语种，不提前物化训练 token 表。 |
| 长度、数字、重复率把 code/math/long_context/agentic 删掉 | 不存在一套对任何内容都安全的通用阈值；配置语种/类型范围，分层审查误删，再按新方法路线验证。数字比例尤其不能全局照搬。 |
| 新文件 schema 漂移或附加字段异构 | 每片正文列都要存在。嵌套/异构元数据不能表示为统一 Arrow 类型时用版本化 `marin_bare` 或合适 Adapter，不能用 try/except 静默丢列；L0 和 payload 仍保留。 |
| 输入自带 `trace_*` 或 quality/domain 标签 | 原始值留在 payload；项目生成可信追踪字段，不继承源数据自报的规则通过/等级。 |
| 空输出算成功就当数据可用 | 真正空输入和实验 Cleaner 的空结果保留追踪；非空原始来源在 normalize 中全部缺正文/空白时按 Marin 报错，不发布 L1。原生 Score 已保留空批的输出字段，空分片不能因缺规则列而中断。 |
| 规则清洗后直接叫 L2/L3 | L2 必须按固定原 Pool 去重且按固定实际 eval 去污，且无 quality/domain；L3 才联合 score/20 域。看[逐层标签与验收](LAYERS.md)。 |
| 不命中 dedup/decontam 就认为绝无重复/污染 | 有概率召回、前缀、大小写、标点、长段稀释等限制；读[去重反面案例](README.md#nemo-dedup误删和漏检的反面案例)和[去污反面案例](README.md#marin-decontam不能把未命中等同于没有污染)。 |

## 交付和验证边界

数据贡献交付来源依据、完整配置、代码版本、输入/输出 ArtifactRef、逐层标签、全部排除/错误/决定及分层审查结果。新 Cleaner、规则阈值或适用范围的变化走[清洗方法 A/B 路线](README.md#路线-b从同一个-l1-贡献新的清洗方法与候选数据)；新增实现代码再看[组件接口](README.md#component-contributors)。算法/契约检查、Linux NeMo 集成、误删/漏检审计、配对 Proxy/CPT 和换 seed 是不同证据，不能互相替代。

[最终 Marin 对齐复查](MARIN_ALIGNMENT.md) 列出 L0–L2 的逐项证据。统一环境已通过实际CPU主线和单卡原生GPU工作流，具体版本、样例范围和正常退出证据见[环境验收](ENVIRONMENT.md#当前验收状态)，不能扩大为生产L2通过。**生产规模、完整eval封存、L3模型/聚类/tokenizer执行器与CLIMB训练评测尚未完成**。DF抽样已改为Marin分片/行前缀规则，但跨布局样本对照和生产大簇流程仍待完整验证；详见[参数对齐复查](PARAMETERS.md#对齐复查结论与明确差异)。因此当前不能承诺“任意格式、任意规模、任意内容的L0均已端到端验收”。
