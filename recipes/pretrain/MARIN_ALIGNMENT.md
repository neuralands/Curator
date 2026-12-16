# 当前方法对照与验收边界

> **[第七版双入口](PIPELINES.md)**　[单域 Test](curator_pretrain/orchestration/domain_test/README.md) · [全局 Product](curator_pretrain/orchestration/product/README.md) · [验收](STREAMING_MATRIX.md)

**功能边界**　来源构造、方向核验和去污染语义参考 Marin e19b2990。Exact 由 NeMo MD5 归约。公共候选使用 24 字符、260 维、20 bands。Marin 的 5 字符、286 维配置只用于历史对照。六域在拟删除方选择核验政策，连通本身不授权删除。

下文标为「旧图」的内容仅供历史回放。新任务按第七版模板执行。

> 记录主域与标签证书为项目输入契约。源内与跨源 Exact 共用 MD5 的独立属性路径仅供诊断。 [接入与验收](L0_L2.md)

**旧图**　Domain 正文改写与规则先于源内 Exact。全局比较范围和公共/各域 Eval 是项目政策；Marin 的特征、Bloom、DF 与因果命中须在同一材料上逐记录对照。[Pool 与分域验收](POOL_EVAL.md)。

本轮采用 NeMo 原生执行/去重，Marin 作为来源处理和等价去污参考；不再要求公共 Dedup 签名或环境与 Marin 位级相同。[六域设计](DOMAIN_RECIPES.md)、[GPU 去污](GPU_DECONTAMINATION.md)、[当前环境](ENVIRONMENT.md) 是当前入口。

| 环节 | 当前主线 | 与 Marin 的边界 |
| --- | --- | --- |
| L0/L1 来源构造 | 复用 NeMo Reader、多输入 Modify、Score、Writer；来源适配由版本化配方指定 | 保留来源专用字段/过滤/正文与例外；不因域标签统一套数学或代码门槛 |
| **旧图** L1 源内 Exact | 原生 GPU MD5、完整源内范围、明确代表顺序 | 不强制 XXH3 充当原生去重键；XXH3 仍是现有来源内容追踪身份 |
| 全局 Exact/Fuzzy | 独立计算 MD5 和原生 24 字符、20×13 签名，seed 42。全局 CC 产生候选 | 按拟删除方的域核验直接三词片段覆盖率、保护字段和 16 个来源例外。单域 Test 只选本域，不读取其他域的代表 |
| GPU Decontam | 自定义薄 CUDA Stage/内核 + 原生 NeMo IO/聚合；CPU oracle 显式保留 | 固定 e19b2990 的特征、Bloom、DF、短文/fallback/因果命中语义；H100合成组件及NeMo集成已通过，真实来源/生产L2及规模另验 |
| 六域配方 | 已有解析、继承、路由、DAG、环境和追踪接口 | 继承/接线不证明每个真实来源已验证；逐源证据独立登记 |
| 标签/发布 | 项目逐文件标签、完整保留/排除/lineage、层级门槛 | 项目要求，不冒充 Marin 原生数据格式 |

2026-12-13，代码 `a443940` 在真实 H100 上通过8项主测试和62项补充检查，覆盖 NVRTC/cuDF、原生去重、默认及边界DF和NeMo去污Stage；[运行记录与限制](GPU_DECONTAMINATION.md#gpu-acceptance-20261213)。主机 C++ 向量对照保留为辅助证据。完整 L0→L2 CLI、生产L2、TB吞吐和新锁镜像仍等待独立证据。下面保留旧发布记录，所有“通过”仅适用于各自版本/测试范围。

<details>
<summary>历史版本记录（不代表当前默认政策或验收）</summary>

# L0–L2：Marin 最终对齐复查

参考固定为 Marin **`e19b29901a8da95c5898d38973448ecf61509fa2`**，复查日期 2026-12-03。该提交是目前项目已经迁入并可核对的基准；不自动追随上游 main。L0–L4 等级、业务追踪 ID、完整排除记录，以及 L0 原始格式/L1 起 Parquet 的存储边界采用项目约定；L0–L2 的正文处理、匹配和判定采用此版本 Marin。参数定义见 [PARAMETERS.md](PARAMETERS.md)，层级边界见 [LAYERS.md](LAYERS.md)。

0.**旧图** 9.0 将来源过滤与正文构造接在非空检查、内容 ID 和源内 exact 之前；Reader 增加 WARC/HTML、压缩与容器输入，仍复用 NeMo 提取/读写组件。完整来源配方与当前缺口见[292 项来源对照](MARIN_SOURCE_INVENTORY.md)，操作见[来源指南](SOURCE_RECIPES.md)。四阶段参数从[实际配置文件](configs/stages)加载，不再仅写在文档中。L1 起的数据表仍统一 Parquet；旧 binary Parquet 包装不能自动视为上游原件。

**结论：默认处理政策已按固定源码校正，0.15 的目录、标签、partitioned 接线和真实 Linux/NeMo/Xenna 合成 CPU 联合回归已有下述证据。默认 GPU 去重、代表性真实来源、目标规模与完整 L2 端到端对照仍未通过，不能宣称整条生产流程已经验收。** 下表区分源码/契约核对与真实运行证据。

## 0.15 五项联合验收范围（候选）

本版同时包含 sublabel、联合 CPU/CUDA 环境、实际目录迁移、Marin infra 接线及两次 Exact 的矢量流程图。旧模块兼容入口转发到唯一实现，不复制处理逻辑。公共语义、来源绑定和16个 fuzzy 例外沿用固定版本；新增 msgspec 0.20.0 对齐 Marin 的分区键编码。实现提交 `6ce0b4364f36d63af6570e01d3cdc9d8bf254a47` 的 [Linux 联合回归](https://github.com/neuralands/Curator/actions/runs/47200705386)通过；本地95项 CPU 契约、8项预检/完整读取检查与687个链接通过。

新 partitioned 路线的文件任务、frame、外部排序、磁盘 occurrence/DF 索引和逐片属性关联见 [SCALING](SCALING.md)。Marin 的稀疏属性与本版 dense occurrence 过渡明确区分；全局 Exact/MinHash 是逻辑独立分支，当前顺序调用不宣称已获得并行加速。有界版 bounded 保留。**整体仍未完成五项全部验收：真实 GPU、目标规模和镜像发布尚缺证据；正式 Pool/Eval 与训练准入另设门槛。** 历史报告不替代新版执行。

### Sublabel 验收

**旧图**　原字段、路径、代码块、unknown、多标签、政策身份和嵌套证据的 CPU 契约通过。6ce0b43 的真实 Linux NeMo Normalize/Clean 验证 Code 来源配方、P=2/空片、逐文件标签与跨 run 复用；显式断言目标完成，拒绝把上游产物当成失败目标的输出。该输入是合成样例，源内 exact 按所选 Marin Code 来源政策关闭。真实来源及规模另验，不能把 `language=en` 当成编程语言。

### 统一环境验收

2026-12-05，Marin优先的统一源码环境在Crater通过实际验收：Pandas2.2.2、Ray2.55.1、RAPIDS26.6和Marin自定义Resiliparse0.17.2；实际212包的依赖与基线检查无错误。代码`c46818af6a0970eafaef4686acf88de05ff341b1`的CPU主流程和最终GPU MinHash/LSH/RAFT/连通分量流程均正常退出0，另有原生Exact两种内存模式及Marin内核向量证据。NeMo执行能力、Marin特征语义和生产数据准入分别验证，详见[环境说明](ENVIRONMENT.md#当前验收状态)。

本轮没有发布完整镜像digest，也没有完成真实Pool/Eval下的生产L2或TB规模验收。下述214/284包与Pandas差异属于历史候选，不能作为新锁证据。前文“五项”中完整GPU/规模/镜像的总体缺口仍按各自范围保留；本次新增的是明确范围内的环境互通证据。

6ce0b43 的 CPU214/GPU284 实际安装包均通过干净构建及依赖检查；两组的固定 Marin Python/native wheel SHA 相同。CPU 实际执行原生 Reader/Stage/Writer、Xenna worker/异常回传和主线。CI 为两组配置相同的公共 CPU 用例并记录语义摘要，用于比较 Pandas 差异下的输出。真实 GPU、宿主驱动及 registry 发布尚未通过；CI archive/image ID 不是发布 digest。[环境身份](ENVIRONMENT.md)。

### 仓库设计与目录迁移验收

实际迁入 core/infra/orchestration/registry/shared/stages，更新配置、CLI、工厂模块名、链接和语义闭包。旧模块入口转发同一实现，orchestration 包重导出旧 OperationRunner；来源/标签旧配置路径是符号链接。新旧导入、Linux 主线、目标状态、标签、缓存和通道恢复已回归。目录迁移通过不代表 L3 模型或大规模执行通过。[维护位置与兼容规则](REPOSITORY_DESIGN.md)。

### Marin Infra 对齐验收

固定上游题答/轨迹函数、5000个分区路由、MinHash 默认值、16个 fuzzy 例外、Unicode 空白及磁盘 DF 的本地对照通过。真实 NeMo 回归通过固定 P=2/空片、标签/cohort/顺序、nullable 文件输入、空属性证据、错序 join 拒绝、完整通道恢复、实际外部归并与配额拒绝。真实压缩读取中途失败保留前缀 Parquet，无完成 receipt、无 L1 发布；预检采样上限不截断正式数据。Native GPU、生产大簇、分布式排序、共享盘故障与 TB 规模仍待证据；dense occurrence 是当前过渡，未伪称 Marin 稀疏物理格式。[逐项执行边界](SCALING.md)。

### Pipeline 图验收

矢量 SVG 已渲染复查：两次 Exact、两种顺序、source/shard/ID、检测属性与删除、独立方法分支、L2 无评分/聚类/token、L3 两种表示、CLIMB 四步均显式标明。图展示逻辑依赖，当前全局检测顺序执行；源内按键 exact 可在最终物理布局前完成。图不授予运行、规模或训练资格。[主图](assets/main-pipeline.svg)。

## 0.13 所有层级的逐文件标签（2026-12-03）

新产物的每个原件和 Parquet 分片都有独立标签，由统一提交器生成；总目录与 L0 总表继续保留。发布检查升级为1.3，层级语义仍为2.0。Marin 的来源转换、normalize、来源例外、去重/去污算法与参数均未改动；这部分是项目标签/追踪契约，不能作为新增 Marin 算法验收结论。[字段、贡献接口和历史版本规则](FILE_LABELS.md)。

现有 Linux CPU/PyArrow 23.0.1 环境完成25项检查：L1–L4及L3两种表示的逐文件投影、空分片、缺失/额外/调换/篡改后的语义拒绝、路径边界、原字节L0与只读对象引用、真实L0/L1提交与trace、验证复用/刷新、无层级报告、旧总表产物只读兼容。L2/L3/L4使用隔离的标签投影样例，不发布生产层级；本次没有运行GPU、模型或新增NeMo执行器验收。临时验证文件与输入在仓库外，保留源码SHA和JSON结果后清理。

## 0.12 自动化、标签与运行兼容边界（2026-12-02）

与组织基线 `3f31aa5` 比较，本轮保持 Marin 的 normalize 语义值、来源构造/绑定、16个 fuzzy 保留来源、去重/去污内核及阈值、Eval 范围不变。NeMo Reader、Modify、Score、Filter、Parquet Writer 与现有执行器继续承担计算。新增或修正的项目能力为：

- 下载端标签由原件 SHA、版本、记录定位和证书共同绑定。派生层验收还要核对父 manifest 和逐文件证据。
- L0–L2 使用精确磁盘身份索引验收全量 cohort、基础标签、locator 和 lineage；缺失、重复、错父版本或静默丢行拒绝提交，不用抽样替代。
- `semantic-v2` 分开完整审计和步骤复用身份。已知 L0–L2 家族消费实际参数、顺序父引用与可证明的本地导入闭包；动态组件保守扩展整个实现命名空间，无法证明时回退。修改质量配置不再无理由重算未消费它的上游；修改共享实现仍可安全失效。
- 运行前固定逻辑task及通道集合，跨attempt恢复完整合法fragment，并保存原receipt的 `adopted_from` 链；损坏/缺片的任务重算，未知/歧义回执拒绝。
- `run-update` 执行已冻结的来源更新计划。不变来源可验证复用；追加/修改/删除创建新snapshot，重新生成trace ID并重算实际下游，不能拼接旧L1身份。
- 补齐原生 `regex/tqdm` 直接依赖、真实backend导入预检、Ray/Xenna State API可用性与40000行上限检查。Parquet增加逐行/累计展开预算和安全读批；这些属于工程保护，不是Marin质量过滤。

0.11 已完成的15项Linux契约检查保留为历史证据，包括缓存损坏/冲突、共享盘争抢、发布后恢复和L0引用；它们不能替代本轮真实NeMo执行。0.11 的 `regex` 缺失已修复。默认模型配置仍不等于真实模型推理。

0.12在现有Linux环境、独占2 CPU/0 GPU Ray head执行 **28项检查，全部通过**；Python 3.12.16、Ray 2.60.1、Xenna 0.2.0、PyArrow 23.0.1、regex 2024.11.6、tqdm 4.67.1。62个实际recipe Python文件SHA与交付源码逐项一致：

| 范围 | 实际证据 |
| --- | --- |
| 真实NeMo CPU，16项 | Math多字段来源构造、同题多解、原件/逐条标签、保留与排除溯源、独立run复用、仅换质量profile仍复用上游、提交前故障后完整fragment恢复、不变/追加来源更新、缺Pool/Eval不发L2，以及错标签/Reader/fuzzy标志/ID/lineage/decision父版本与等级的拒绝。 |
| **旧图** 数据与内核契约，4项 | 实际Parquet的单行/累计/字典展开预算；每边100万ID的磁盘全量关联；CPU参考Math源内exact、混合排除表、原件标签篡改和仅改metadata伪造L2的拒绝；去污自匹配、公共特征移除及短/数字/大小写反例。 |
| 分片故障契约，8项 | 无复用指纹时的完整恢复、必需通道缺失、payload/receipt损坏、相同重复回执、未知task、跨attempt结果冲突、refresh不采用其他application的fragment。 |

**旧图**　NeMo主线Math合成样例显式使用`marin_no_local_exact`实验profile；默认GPU exact未被这项检查替代。CPU参考的源内exact单独验证。上述测试没有物化正式Eval、没有发布生产L2，也未训练或推理模型。脚本、输入、缓存及产物均在源码仓库外，最终仅保留JSON证据；不能把这些合成/有界结果写成真实来源、GPU或TB规模已验收。

**旧图**　没有多机fencing/死owner自动接管或L3分布式属性join；GPU默认源内exact、全局去重和大簇调度、真实完整L2及TB规模仍需各自验收。RawObjectRef仍复核实际SHA并记录校验I/O；下载pin和方法pin分别保存。接口、参数和恢复规则见[AUTOMATION](AUTOMATION.md)。

## 逐项对照

| 环节 | Marin 标准与当前默认值 | 复查结果及实现边界 |
| --- | --- | --- |
| L0 原件 | 来源版本、文件清单及原始字节保留；L0 是项目标签 | 原格式逐字节封存并保留 SHA-256；L1 起数据表统一 Parquet。已接线格式见阶段①，未知格式只封存；所需依赖和工程预算不能通过丢尾部绕过。 |
| 来源预处理 | 注册 factory 实际调用的 transcript/text 分支，不套同文件的 chat 分支 | NeMo 多输入 Modify 执行版本化薄函数。题答、工具轨迹、仓库排序、来源过滤和字段组合逐项配置；280 项接线、12 项明确尚未支持，不把接线数量当真实语料验证数量。 |
| 正文转换 | bytes 用 UTF-8 replacement 解码，其他值用 `str`；缺失/空白过滤 | 与 `normalize.py::_text_from_value/has_text` 对照。不得把非字符串统一当坏数据；结构化来源仍需正确的来源预处理。 |
| 空白与内容 ID | Unicode 空白段最多保留原来的 128 字符，变化后重算 XXH3-128 | 与 `_make_whitespace_compactor/generate_id` 对照；`id/trace_content_hash` 绑定实际保存正文。NeMo `Modify/Score` 执行。 |
| 全部无正文 | 非空来源全部因正文缺失/空白被过滤时失败 | 已修正原先允许提交空 L1 的差异。L0 和失败 attempt 的 rejected/errors 继续保留；真正零行输入不套用这一失败条件。 |
| **旧图** Normalize 源内 exact | 默认 `exact`；`none` 是显式来源例外 | 复用 NeMo Exact Workflow 的预计算 XXH3 接口。默认不启用额外词数、数字或重复率过滤。 |
| Normalize 分片与顺序 | `target_partition_bytes=268435456`；`num_shards=max(1, floor(原始文件总字节数/target_partition_bytes))`；片内按 ID 排序 | bounded 支持单片；partitioned 已接线 msgpack/XXH3 路由、外部排序和 P 片写出（含空片），发布校验路由/片数/排序/行位及完整 cohort。当前每来源一个排序 worker，非分布式 shuffle sort；新版实际执行/规模证据单独登记。 |
| **旧图** 跨源 exact | 来源名、normalized shard/row 优先 | 各 normalized 片按内容 ID、trace ID 排序，原生 Exact Workflow 消费固定排名；不再把原始文件行序误用于全局 exact。源内 exact 仍按原始出现顺序。完全重复的源内排序平局由项目 trace ID 确定；真实分布式上游同值平局与来源辅助字段仍需对照，不能声称多分片代表完全等价。 |
| MinHash/LSH | 字符 5-gram、286 分量、26 band、seed 42；CleanText 前截前 500000 字符，`null` 关闭该签名前缀上限 | 复用 NeMo 生命周期/分组与 pinned dupekit 内核，不能直接用 NeMo 默认哈希冒充 Marin。运行时检查 MinHash/LSH golden vectors，并比较 native 与 Python XXH3 64/128-bit 适配。 |
| Fuzzy 最终核验 | word 3-gram containment ≥0.75；小簇界256、稀有探针32、posting512、候选32 | 候选搜索与保留逻辑对照上游函数体；仅 XXH3 API 和异常字符串写法有薄适配。字符、词和 Qwen token 单位不互换。 |
| 文档/簇工作界 | 每文档核验前缀8388608字符；每批268435456字符；大簇拆分界100000文档 | 参数与上游一致。超出已迁入执行范围时停止，不静默换阈值、抽样或发布“全量已去重”。生产大簇拆分/分批尚未完整迁入。 |
| 来源例外 | Marin 的16个具名来源允许保留 fuzzy 标记；exact/decontam 继续执行 | 保存在版本化 profile 绑定中，不在算法里写文件名分支。`bare/drop_fields/dedup_mode` 仍是具名来源配置；不能把这些开关当成已实现全部来源家族的提取/拼页/对话转换。 |
| 去污判定 | word n=13、stride=0、双换行分段、overlap≥0.5、普通分支至少2个不同特征；短整条 exact 最少3词 | 特征、短记录/单特征例外与最终致因匹配集合对照 pinned 函数体；不新增大小写归一化或语义匹配。 |
| Bloom | capacity=50000000，单特征目标 FPR=1e-9 | 与 reference recipe 对照；不是文档级误删保证。缓存、命中索引、原件及决定都保留。 |
| 公共特征 DF | 源内前5000行、比例0.005、min DF5；跨源每源前1000000行、min DF50、至少3源 | 从实际输入 DAG 解析冻结的、清洗前 normalized 视图，保持其 shard/row 前缀，不能用 Cleaner/去重后的并集代替；各源每文档只计一次。检测产物直接消费并登记这些引用，L2 提交再次核验。缺少视图或同一来源出现冲突版本则停止。 |
| Eval 验收 | required 必须完整；best-effort 允许实际加载失败并明确记录 | 已移除“379项都必须下载成功”的额外门槛。仍完整登记379项目录；结合项目明确的完整要求，当前为268必需、111纯 best-effort。必需项不可用 Micro210 代替；TruthfulQA 的纯 Marin 必需部分保留其固定10题范围。 |
| Eval 的两类验收 | LMH 必需任务加载成功、正确 leaf 数且非空；AA 等强制套件逐记录产生特征并自匹配 | 按 `_validate_best_effort_eval_manifest/required_task_failures` 与 `_validate_required_eval_manifest` 分开。2.2 文件用 `reference_id` 绑定模式；不能把 LMH 必需加载升级成逐条 self-match，也不能借 LMH 标记放松其他套件。 |

## 0.7.1 的 Reader 与吞吐复核

raw Parquet 改用 NeMo Reader 的 Arrow 批接口，按固定 Zephyr `iter_parquet_row_groups` 保留物理列；不再经过会丢弃 Pandas 索引列的 `pd.concat(ignore_index=True)`。普通列与旧 Reader 对照，索引列场景以 pinned Marin 为准。旧 L1 不覆盖，从冻结 L0 建新版本。项目 Arrow 交接去掉易失效的 Pandas dtype/index 解释元数据，保留物理列和其他 metadata，避免列表标签及空批次回转失败。读批、线程数和有界 footer 队列是工程参数，不能改变逻辑分区、DF 取样或匹配参数；详见 [SCALING.md](SCALING.md)。

0.7.1 的增量验证包括 14 项 CPU 对照，以及真实 Linux 下 Reader、AttributeJoin、Filter、Modify、Writer 的混合保留、全保留、全排除、空输入交接；Pandas 列表元数据问题已复现并修正。另已通过真实 NeMo/Xenna 的 2 CPU、0 GPU 三阶段管线，验证三个文件分片（含空分片）的追踪 ID、完整三 channel、内容校验和数量守恒。这些证据仍不能替代 GPU 去重、多节点扩展或真实 L2 全流程验收。

## 0.9.0 的实际验证范围

2026-12-01 在专属2 CPU、8 GiB、0 GPU 的 Linux 任务中，复用已有 NeMo 环境并执行当前 fork，结果如下。临时脚本、输入和输出均位于源码仓库外；这不是下载或验收真实训练数据。

| 检查 | 结果与边界 |
| --- | --- |
| 固定 Marin 来源分支对照 | 24/24；直接使用未替换的上游转换函数作 oracle，核对正文、判定、辅助字段、292项注册绑定、142项 Penfever 配置及实际 NeMo 多输入 Modify。 |
| 格式与真实 NeMo 主线 | 8/8；四种压缩流、JSON、ZIP/TAR、实际 WARC/HTML 组件、受保护 eval Parquet、来源 cohort 契约，以及真实 Xenna 多文件/空分片、Code 局部 exact 例外、QA 同题多解和损坏输入不发布 L1。 |
| 参数、DF 与独立调度 | 5/5；参数文件实际改变 Reader 结果、Marin 公共特征 DF、真实 Ray slot 失败隔离、资源排队超时和报告写入失败停止。调度测试未训练模型、未使用 GPU。 |
| 配置与文档静态检查 | 5/5；公共默认值及16个例外未漂移、JSON/Python语法、来源状态/配方定位、文档链接。Ruff lint与76个文件的格式检查通过。 |

**旧图**　运行结束核对了54个实际源码/配置文件的 SHA-256，与本地代码一致。主线 CPU 样例明确使用来源政策允许关闭源内 exact 的 Code 配方；QA 另用显式契约样例配置。它们不能替代默认 GPU exact、真实 Math/Code/Agentic 全量来源、完整 eval 或正式 L2 证据，也不构成 TB 规模吞吐结论。测试过程中发现的 Ray socket 路径长度陷阱见 [SCALING.md](SCALING.md#依赖兼容性)。

## 哪些仍然不能标“完成”

0.7.2 的准备数据审计发现旧入口将 target 的 `required` 直接用于逐记录 self-match，误把两种 Marin gate 合并。现按参考来源区分，LMH 的 leaf 数与行数从实际 Parquet 汇总；强制套件仍检查固定记录数和逐条 self-match。Eval Manifest 升至 2.2，旧冻结 manifest 不覆盖。此修正不改变 n-gram、DF、Bloom 或去重参数。

新增 16 项 CPU 契约回归通过，包括完整合成 manifest 的首次/冻结复查、leaf/记录数、来源身份、best-effort 和旧 schema 拒绝；合成样例不是正式评测材料。另对 294 个已准备参考文件的 1,677,251 条真实记录做了诊断：22,170 条非自匹配记录均来自 LMH，已取得的强制套件没有这类失败。该诊断不代表完整 union 已封存，仍缺的来源和项目范围继续等待。

基线提交 `cfe4313` 的源码方法、真实 Parquet 与提交契约本地回归为 **98/98 通过**；它们不包含真实 Ray/Xenna/GPU 运行。临时测试脚本、数据和环境缓存放在源码仓库外，按项目约定清理，不作为正式评测材料提交。

- 本轮实际 NeMo CPU 主线已运行，依赖通过原站/国内镜像按固定版本与 SHA 获取；此前 RAPIDS 26.8 环境准备未完成，尚无 GPU 主线通过记录。没有降级依赖或用参考 CPU 引擎替代正式 GPU 验收。
- 正式 Eval Manifest 仍未封存。最初的 HumanEval/GSM8K 准备记录与后续下载批次分开保存；最新状态以已验证的批次清单为准，不能把原始资产、部分物化或传输完成当作完整必需范围通过。详见 [EVAL_BENCH.md](EVAL_BENCH.md)。
- partitioned 已接线多片 normalize 和文件属性关联，但真实 GPU、生产大簇物化/拆分/分批、对照表中尚未支持的12项来源及共享盘规模/故障验证仍有工作。有界版 bounded 总量保护保留；partitioned 的 null 总量配额不取消 Reader、frame、scratch 或层级验收。
- L3评分/20域/tokenizer执行器、CLIMB训练评测与训练准入是独立待完成部分，不以本次 L0–L2 参数复查替代。

## 结束前必须复查的使用规则

1. `marin_default@2` 和有效 profile 保留上述基线；用 `components/preflight` 确认实际选择，不只看配置文件名。
2. NeMo 启发式过滤、额外 Cleaner 或新的适用范围默认关闭。启用后属于新方法实验，走同一 L0/L1 的 A/B 路线；不自动升级为 Marin 基线或训练可用数据。
3. 固定原 Pool、实际 eval、分片清单、样本 ID、DF/drop set、处理参数与代码/依赖。重分片或换政策要新版本，不复用旧实验结果。
4. 只完成 normalize/clean/dedup 保持 L1；实际完成固定范围的 dedup＋decontam 后才是无评分/无聚类的 L2。层级标签采用项目定义，不从 Marin 术语推断升级。
5. 先通过来源/算法/契约检查，再取得真实 Linux/Ray/GPU 集成和误删漏检证据。缺少任何证据继续明确标 pending，不补写通过标记。

核对源码：[Normalize](https://github.com/marin-community/marin/blob/e19b29901a8da95c5898d38973448ecf61509fa2/lib/marin/src/marin/datakit/normalize.py)、[Reference Pipeline](https://github.com/marin-community/marin/blob/e19b29901a8da95c5898d38973448ecf61509fa2/experiments/datakit/reference_pipeline.py)、[Global Exact](https://github.com/marin-community/marin/blob/e19b29901a8da95c5898d38973448ecf61509fa2/experiments/datakit/global_exact_dedup.py)、[核验内核](https://github.com/marin-community/marin/blob/e19b29901a8da95c5898d38973448ecf61509fa2/lib/marin/src/marin/processing/classification/deduplication/cluster_dedup.py)、[Decontam](https://github.com/marin-community/marin/blob/e19b29901a8da95c5898d38973448ecf61509fa2/lib/marin/src/marin/datakit/decon.py)、[DF Defaults](https://github.com/marin-community/marin/blob/e19b29901a8da95c5898d38973448ecf61509fa2/experiments/datakit/decontam/config.py)。

## NeMo 与 Marin 的实现并集

**旧图**　全局 exact 与 fuzzy 对相同正文采用同一个来源/normalized 平局顺序。尤其 Code 关闭源内 exact 时，若两路各留一个不同代表，最后将删除标记取 OR 会把整组删空；此处是必要的代表存活修正，不是新增质量规则。

| 工作 | 保留的 NeMo 执行能力 | 必要的 Marin / 项目差异 |
| --- | --- | --- |
| 读取与提取 | BaseFileReader、ParquetReaderStage.iter_file_batches、CommonCrawlWarcIterator、所选原生 HTML extractor | 解码/容器定位、来源输入范围、严格 JSON 错误证据；原件不改写。原生 HTML 算法是显式选择，不能冒充某来源的 Marin 正文提取。 |
| 来源正文 | Modify 多输入字段、Pipeline | 仅补题答/角色/工具/仓库/来源判定纯函数；按完整来源配方选择。NeMo Math/arXiv 提取器已存在，但不能自动加入 LLM cleanup 或额外质量过滤作为 Marin L0–L2 默认。 |
| Normalize / 筛选 | Modify、Score、Filter、ParquetWriter | 稳定业务 ID、内容 XXH3、完整 rejected/errors/decisions/lineage、单分片排序与来源政策追踪；不重建过滤框架。 |
| Exact / Fuzzy | Exact Workflow、MinHashStage、LSHStage/Actor、BucketsToEdges、ConnectedComponents 与属性 join | 原生预计算哈希/顺序接口复用；dupekit CleanText/MinHash/LSH 内核和 Marin containment 判定不可由不同默认算法替换。 |
| Decontam / eval | Reader、ProcessingStage、Score/Modify、Writer、Pipeline | Marin 特征/DF/drop/Bloom 判定，独立保护的 Parquet 参考表、来源覆盖和证据验收；raw eval 保留原始字节，参考表永不进入训练池。 |
| 执行 / 提交 | NeMo 既有后端和 Ray 资源调度 | 项目不可变提交、文件校验与来源 DAG；不新增分布式执行引擎。大规模 join/重分片接线仍待完成。 |

上游自带的质量/cluster 字段仅保存在原始 payload 或来源辅助字段，不提升为本项目 L3。L2 不新增数学正确性、代码编译或 agent 回放门槛；Qwen 训练 tokenization 从联合 L3 开始。

</details>
