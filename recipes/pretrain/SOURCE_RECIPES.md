# 来源配方：从 L0 构造正文，再进入 L1

> **[第七版双入口](PIPELINES.md)**　[单域 Test](curator_pretrain/orchestration/domain_test/README.md) · [全局 Product](curator_pretrain/orchestration/product/README.md) · [验收](STREAMING_MATRIX.md)

**先选来源契约**　源特有的字段检查、题答构造、仓库排序和消息渲染在来源层完成。通用域规则只读原始字段并处理派生正文。Test 先按上游主域圈定参选集合，两个入口都以最终正文重新建立内容指纹。无需再增加 Source Exact 过滤节点。

下文标为「旧图」的内容仅供历史回放。新任务按第七版模板执行。

> 新增适配器负责正文与来源有效性。已验收的标签随原记录继承，适配器无权修改主域。 [接入与验收](L0_L2.md)

来源适配先决定如何构造正文；[Domain 配方](DOMAIN_RECIPES.md) 决定整条 L0–L2 方法。`data_types` 不是已执行某条来源/Domain 政策的证明；六域继承 Default，不改变现有来源例外的绑定范围。

本轮执行范围是 **L0 → L2**，参考 Marin `e19b29901a8da95c5898d38973448ecf61509fa2` 的注册表实际调用分支。不下载示例数据，不把源码示例自动并入 Pool。来源标签采用项目规则；来源转换保留固定参考，公共 Dedup 使用 NeMo 原生、Decontam 保持固定 Marin 语义，新增适配明确记为项目扩展。

**旧图**　**操作顺序：L0原件 → 原字段与位置 → 来源过滤/正文构造 → Marin normalize/内容ID/源内exact → 后续清洗 → 跨源Dedup → Eval去污 → L2。** 构造正文发生在正文非空检查和源内exact之前。相同题目、不同解法先分别形成完整正文，不能先按题目合并。

先查[逐来源对照表](MARIN_SOURCE_INVENTORY.md)和[可加载配方](configs/sources/source-recipes.json)。表覆盖注册表全部292个来源，逐项给出实际factory/分支、参数位置、NeMo复用与缺口。**已配置、已接线、合成样本验证、真实语料/GPU验收是不同状态。** 配方文件中的wired只表示执行接线；不授予训练准入。

## 贡献者如何选择

| 输入 | 选择与需要填写的内容 |
| --- | --- |
| Marin已支持的具名来源 | 填真实source_id、revision、files、标签；有目录范围的配方再填input_root。source_recipe=null按绑定选择完整配方，字段映射和normalize组合自动带入。不要保留与配方冲突的旧text_field/id_field。 |
| 新来源已有完整text | 默认field_text；只在字段不同的时候填写text_field/id_field。math/code/agentic标签本身不增加过滤器。 |
| 新来源只有question/solution | 显式选择tagged_qa，或在仓库外复制catalog并发布修改字段/角色的新配方。它不要求Numina的有效性字段，也不自称该来源已经对应Marin注册项。 |
| NuminaMath-1.5原始结构 | 绑定numina_math_transcript；要求problem/solution非空字符串，problem_is_valid和solution_is_valid都等于字符串Yes；按实际transcript分支构造并保留其辅助字段。不是重新证明数学正确性。 |
| NuminaMath-TIR原始messages | 绑定numina_tir_transcript，检查角色和非空content并顺序渲染，保留正文中的代码/output。此分支不解析Python工具调用，也不要求每条assistant包含执行块；这些属于另一个chat分支。 |
| **旧图** Nemotron Code v1/v2 content | 自动组合content、sha1_git、bare=true、dedup_mode=none。只关闭源内exact，跨源exact和去污继续执行。 |
| Stack v3仓库记录 | 绑定stack_repository；保留一仓库一文档，文件按(file_path,content_id)去重、目录块DFS排序，再拼Repository/File标题。不能直接str(files)，也不拆成独立文件样本。 |
| 已支持的Agentic轨迹 | 按实际来源绑定terminal、SWE-ZERO、OpenHands、CoderForge、AgentTrove或Penfever配方。各自采用原分支的角色/工具/结果规则，不能按agentic大类互换。 |
| 登记但unsupported的来源 | 可以封存L0；normalize会停止。先补相应的通用能力和配方，并取得验证证据，不能改名或改后缀绕过。跨记录拼页/拆分/合并须扩展父子关系契约。 |

**旧图**　最短配置步骤：复制main.json到仓库外 → 填来源与原文件 → 选source_recipe/input_root → `components --config ...`检查展开的source_recipes → `preflight --config ... --until normalize` → `run --config ... --until normalize`。后续固定原Pool再运行dedup，完整实际eval封存后才运行decontam。命令、标签与检查入口见[主贡献指南](README.md)。

例如Numina原文件为`/personal/numina/data/train-00000.parquet`时，input_root填写`/personal/numina`；配方匹配的是`data/train-*.parquet`。input_root不是输出目录，不能把不相干文件改名成该模式来宣称来源正确。原件的实际来源、revision与SHA仍须交付。

## 参数分别由谁维护

| 参数 | 定义、默认来源及调整影响 |
| --- | --- |
| `source_recipes` | 运行配置中的catalog路径；null使用仓库建议catalog。自定义时复制到仓库外再改。JSON、SHA-256与展开配方封存进run；恢复要求相同内容。 |
| `sources[].source_recipe` | 配方名；null按source_bindings查找，未知来源使用field_text。借用其他来源身份获取fuzzy豁免不符合来源契约。 |
| `version / status / description` | 配方版本、wired/unsupported接线状态和目的说明。wired不是验收通过；语义变化新版本，历史输出不覆盖。 |
| `fields.text_field / id_field` | 构造后供normalize读取的正文与原ID列；正文列非空名称，原ID可缺失。具名配方同时固定这些映射及normalize覆盖，冲突配置直接拒绝。 |
| `normalize.bare / drop_fields / dedup_mode` | 覆盖公共阶段①建议值的来源例外；含义见[Normalize参数](parameters/01-normalize.md)。完整有效profile由阶段文件、processing_profile和来源配方共同展开，不能只查看一个开关。 |
| `transform.name / version / parameters` | 具名版本化source_prepare组件及全部有效参数；内置marin_source_preparation@1用method选择纯记录函数、options定义其输入/输出语义。函数源码也进入快照。 |
| `input_scope / marin_branch` | 固定来源、revision、子集和实际调用链的说明，供贡献者与审阅者核实；不会触发下载，也不能证明实际原件来自该地址。 |
| `file_selection.include / exclude` | 大小写敏感glob列表；只接受匹配include且不匹配exclude的声明输入。不匹配时整次停止，不悄悄忽略文件。glob中的星号可跨目录，必须按给定upstream布局理解。 |
| `file_selection.root_required / sources[].input_root` | 是否必须保留相对上游根目录，以及该根目录的绝对路径。封存清单保存relative_name；后续从固定L0执行也按封存名称验证，不能靠当前外部路径重新推断。 |

第七版使用 NeMo 原生 24 字符、20×13 签名与域核验，Exact 为 MD5；去污保留 Marin 13-word/overlap0.5 及完整例外。有效参数从[阶段②](configs/stages/02-clean-dedup-decontam-cuda.json)加载，来源构造不会强制恢复旧 Marin 公共去重算法。L0→L2不做Qwen训练分词。

## 记录函数的参数和语义

| method及options | 定义与固定参考行为 |
| --- | --- |
| `identity.text_field` | 要使用的现成正文列。标量按Marin转换；list/dict不能自动冒充已渲染对话/仓库，须选择适配。 |
| `tagged_fields.fields / roles` | 逐项对应的字段名和输出角色标签，非空等长字符串列表；示例question/solution→user/assistant。每段strip并用双换行连接，缺字段/非字符串/空白排除；这是明确选用的通用项目适配，不附加Numina有效性规则。 |
| `numina_qa.question_field / solution_field` | 原始题目与解答字段；固定Numina为problem/solution。两者均strip，按user/assistant标签渲染。 |
| `numina_qa.validity_fields` | 原字段到要求值的映射，默认两个字段严格等于Yes；在非空检查之后执行。不适用于没有这些上游字段的新Math来源。 |
| `numina_tir.messages_field / roles` | 原消息列表字段及允许角色列表；默认messages、assistant/system/tool/user。content必须非空字符串，保留消息顺序，不使用chat分支的工具转换条件。 |
| `role_transcript.messages_field / parse_json` | 取消息列表的字段，以及是否接受该字段中的JSON字符串；如CoderForge为messages/true、Terminal为conversations/false。 |
| `role_transcript.tool_calls` | 是否采用含工具调用的渲染器；CoderForge为true，Terminal/SWE-ZERO/OpenHands为false。工具参数字典保持原顺序，非法JSON参数保留原字符串。不能额外补call-ID修复或SFT工具定义。 |
| `role_transcript.outcome / outcome_field` | none、reward或resolved；读取指定字段生成来源约定前缀。CoderForge reward缺失为unknown，≥1成功、否则失败；OpenHands resolved缺失不加标签，≥1成功、否则失败。不默认删除失败轨迹。 |
| `role_transcript.drop_empty_after_json` | 是否在JSON解析后再次检查空列表；CoderForge为true，OpenHands保持其原分支行为。不是统一对所有来源增加条件。 |
| `role_transcript.empty_reason / penfever.empty_reason` | 原分支空消息排除计数器的名称，作为 Parquet reason_code；Penfever 包含 cohort/task_source。不通过来源文件名分支猜测原因。其他函数保留固定原计数器名，结构异常另记 error 并阻止发布。 |
| `agenttrove.provenance_fields` | 按model、model_provider、original_teacher三个字段检查teacher身份。 |
| `allowed_teacher_markers / excluded_teacher_markers` | 小写子串列表；任何字段含gpt-oss则保留，否则出现gpt/openai/claude/anthropic/gemini排除。当前transcript分支不使用chat-only任务来源黑名单，不运行terminus/opencode修复。 |
| `agenttrove.source / penfever.source / 其他source` | 构造后输出的上游source身份字符串，影响来源辅助字段，不是训练采样权重或自动下载指令。各来源取原函数中的固定值。 |
| `penfever.teacher / task_source` | 每个注册仓库的固定teacher和task来源；142个来源逐项配置，不按文件名猜测。result优先于verifier_output：数值≥1成功、否则失败；非数值result为unverified。没有result时才看verifier文本；无判据不加标签。 |
| `stack_repository.source` | 上游来源身份；目录排序、Repository/File标题和serialization_format按固定函数定义，不新增可随意修改的文件排序选项。file_metadata保留每个唯一文件除content外的字段。 |
| `common_corpus.language / open_types` | 默认严格等于English，且open_type属于Open Science/Open Government/Open Culture；先语言后开放类型判断。原ID为identifier，normalize删除__index_level_0__和curator。 |
| `parallel_text.separator` | FineTranslations双语拼接间隔，默认双换行；按id（缺失时按原文）的XXH3-128奇偶确定英文/原文顺序；仅单边存在也保留，两边均无则排除。 |
| `synthetic_solution.score_tags` | 上游分数阈值与文字标签的降序表：0.8/0.5/0.2/0.0；≥1为correct，缺失为unscored。这是原始正文构造，不是新训练评分器，也不是L2正确性门槛。 |
| `institutional_book.separator` | 页面拼接间隔，默认双换行；优先text_by_page_gen，再选text_by_page_src，过滤空页面后拼接。 |
| `superior_reasoning / gpt_oss_rollouts / molmo_caption / svg_document` | 分别采用原来源的think去标记、独立thinking段、时间戳帧描述、SVG提示模板。除了source等显式options，不引入统一长度、数字比例或数学正确性筛选。 |

来源函数返回一条完整记录或明确的排除原因；损坏结构保存errors并阻止发布L1。JSON Lines跳过物理空白行，保留有效记录的原物理行号；坏JSON/非法UTF-8不是可以悄悄丢掉的记录。JSON数组/整文件JSON是显式reader.json_mode=document的项目输入适配；Marin默认lines也适用于.json.gz。原始payload与派生正文分别保存，不能用str(messages)代替渲染。

## 如何贡献或修改来源适配

1. 找到source registry实际factory及其调用分支，固定源码提交；列清字段、过滤顺序、正文、元数据、文件范围及normalize组合。不要把同文件chat函数当默认。
2. 优先复用Reader/BaseFileReader、NeMo多输入Modify、Score/Filter、ParquetWriter和已有提取组件。此处只是原记录到PreparedSourceRecord的薄函数及提交适配，不重建读取、调度或过滤框架。
3. 新纯转换可注册source_prepare的ComponentSpec：具名factory返回NeMo Stage列表，参数均有定义；在extensions.modules显式导入跟踪目录内的注册模块。来源catalog引用该组件。全局extensions.source_prepare被拒绝，避免抹掉逐来源政策。
4. 输入列trace_raw_payload、trace_raw_issue、trace_raw_locator保留原记录与位置；输出trace_source_prepared为PreparedSourceRecord(original,payload,issue)。Reader 冻结原始 cohort 的数量、顺序、定位、payload 和解析状态，Finalizer 重新核验；不能删行、重排、替换 original 或清除原解析错误。来源政策拒绝时给RecordIssue原因，主线保留完整证据。拆分/合并需先实现关系契约，不能伪装一对一。
5. **旧图** 同一冻结输入与Marin实际分支逐条比较正文、保留/排除和辅助字段，再跑实际NeMo Reader→Modify→Finalize→Score→Writer及追踪。Code还验证bare/源内exact例外；Math覆盖同题多解、短式/公式；Agentic覆盖多轮、tool参数与结果前缀。异常、空输入、未知字段和错误配置必须有明确结果。
6. 另取得默认CUDA exact/fuzzy、固定Pool/eval去污和必要规模证据。效果变化涉及的方法继续做配对Proxy/CPT；缺eval时等待。不额外把逐题证明、编译或任务回放设为所有L2的门槛。

`inspect`查看完整配方、有效profile、Reader政策、文件SHA及输入依赖；`trace`按业务ID回到L0位置。rejected/errors/decisions/lineage均为Parquet。单纯出现_SUCCESS不等于已完成真实语料或训练准入验收。
