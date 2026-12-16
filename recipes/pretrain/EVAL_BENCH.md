# Eval 目录、实际材料与 verifier

> **[第七版双入口](PIPELINES.md)**　[单域 Test](curator_pretrain/orchestration/domain_test/README.md) · [全局 Product](curator_pretrain/orchestration/product/README.md) · [验收](STREAMING_MATRIX.md)

**接入范围**　Test 无需评测资源。Product 必须区分目录、已物化保护正文、partial 和 sealed。原件保留原格式，参考表用 Parquet，独立于训练池。按域绑定后逐项检查版本、split、逻辑记录和校验和。partial 仅支持获准诊断。

下文标为「旧图」的内容仅供历史回放。新任务按第七版模板执行。

新运行使用[域级 Manifest 2.3 的封存步骤](POOL_EVAL.md#各域怎样封存-eval)。公共与专项按规范 ID 合并，域负责人提供文件及覆盖报告，验收读取实际 Parquet。总目录的原件与准备好的参考表可由各域共同引用。

域清单继承公共必选项。单路线消费本域的公共及专项集合，跨域代表按实际成员合并保护。共享资产需匹配 Eval、特征、固定 DF 来源和代码身份。

CPU/CUDA去污使用相同保护范围与reference验证政策，不因后端变化缩减清单。GPU索引仍保留每个(hash,eval_id)，required self-match不能用全体eval的并集替代逐记录自己的特征。Eval、覆盖报告和Bloom/DF作为reference资产封存，不进入训练采样池。实现与反例见[GPU去污](GPU_DECONTAMINATION.md)。


团队实际路径为 **`/mnt/shared/team/Data/Curator/eval_bench`**，与现有 L0–L4 同级；它在源码仓库外。[联合目录](configs/decontamination-union-catalog.json) 保留用户提供 JSON 的全部目标及 scope，按最新要求恢复 Marin 必需/尽力验收，固定 34 项具名要求、7 类留出集及 Marin 参考，共 379 个目录目标（268 个必需、111 个纯 best-effort）。目录是保护范围声明，不能替代实际评测记录。

## 四个对象分别负责什么

| 对象 | 用途及边界 |
| --- | --- |
| 联合目录 | 声明必须保护哪些 benchmark、版本/变体和范围；不能删减要求、用 Micro210 少量题代替全量；纯 best-effort 项可按 Marin 记录实际加载失败，不能丢失目录项或记作已覆盖。 |
| 实际 eval 数据 | 原始下载文件保留上游格式、字节、来源版本和 SHA-256；提取后的完整记录按固定 revision、split、任务/长度/seed 保存为 Parquet。只有公开可取得的部分能直接下载，自建留出集必须拿到实际文件。 |
| 去污提取规则 | 从题干、选项、上下文、代码等形成真实匹配文本，固定 `extraction_policy_version`，保留原记录和 eval ID。不能只索引答案字母或数字，也不运行模型答案 verifier。 |
| 模型评测 verifier | 将模型输出解析并计算正确性、loss、F1 或 pass@k；与具体 benchmark 和 prompt 协议配套，必须固定代码、配置和依赖版本。不能用单一“通用正确率函数”代替所有任务。 |

`eval_bench/catalog.json` 保存目录快照；`materialization-inventory.parquet` 记录各目标的实际下载/范围/verifier 状态；每个 benchmark/revision 下保存 `records.parquet`、原始字节归档、manifest 以及 verifier 来源。下载成功先标 `downloaded_unsealed`，不生成通过验收的假记录。

以下为 2026-11-30 最初取得的两项完整公开 test 文件与官方 verifier 的固定实例，不是实时下载数量统计；镜像字节均与固定提交的官方 Git blob 哈希核对，并保存 SHA-256。当前材料清单仍是 `union_unsealed`，不能代替全量封存；后续进度以各版本批次的 manifest、实际校验和范围状态为准。

| 已下载材料 | 固定 revision | 行数与 verifier |
| --- | --- | --- |
| HumanEval | `b9453e8f1865df0a0057a1383767caa400acfbcf` | 164 条；原版 `human_eval/execution.py`，不是 HumanEval+ 增强测试。 |
| GSM8K 英文 test | `3101c7d5072418e28b9008a6636bde82a006892c` | 1319 条；原版 `grade_school_math/dataset.py::is_correct`。 |

这两项仅示范 379 个目标的材料登记；提取范围审查、完整覆盖报告、评测 prompt/超时/依赖协议以及其余材料仍未全部验收。下载器不执行模型生成的代码，也不授予模型评测通过状态。

## 下载批次与范围检查

扩展下载按 `runs/<transport_sha256>/` 保存不可变批次；`transport_sha256` 是完整传输包的 SHA-256，标识该批字节，不是已经 sealed 的 Eval Manifest。挂载别名可以不同，清单中的消费路径使用相对路径，目录必须核对为同一授权团队存储。

- `source-inventory-256.parquet` 与 `source-assets/` 保存固定来源和原始资产；可能包含 Harness 初始化所需的 train/few-shot 辅助 split，**不能把全部 raw source-assets 自动加入去污索引**。
- `lmh-manifest-256.json`、`records/` 与 `materialized-inventory-256.parquet` 记录 pinned Marin/Harness 真正选择的 split、记录数、提取版本和叶任务；这仍不自动满足项目明确要求的其他版本/完整范围。
- `supplements-manifest.json` 与 `supplements/` 逐项区分完整来源、Micro210 子集和失败；不得把同一目标的多个引用相加当作完整覆盖。
- `verifier-selection.parquet` 保存实际 metric/原版 TaskSpec 的来源及协议等待状态；冻结 verifier 代码不等于已经运行模型评测。

256 指下载 I/O worker 上限，不是 CPU 进程数。传输、SHA-256 和行数校验完成后仍保持 `union_unsealed`；受限来源、自建 holdout、任务/长度/seed 或完整范围缺失时，继续保存具体等待原因。只有后面的封存流程和 `eval-check` 通过，才能用于 L2 去污。

**参考任务缓存不能只用 `union_target_id` 作为键。** 同一个 union target 可合并多个独立 LMH reference，例如不同 MATH 学科、MGSM 语种或 BBH 变体。缓存须包含 `reference_id`、固定 harness/提取器、运行依赖和来源指纹；复用时核对 reference、任务名、实际 leaf 与文件 SHA。否则同一文件可能被重复报告成多个成功任务，即使合计行数看起来正常。旧批次若出现这种冲突，保留原件并标为覆盖证据待替换，逐 reference 重建，不能以传输校验通过代替语义覆盖。

多个 reference 合流时，记录 ID 也须按 reference 隔离并保留原始 ID，不能仅用 leaf/split/行号。共享底层题目的引用仍分别记录各自覆盖范围；不要把重复引用相加当成新增独立题目。

## Verifier 的选择与必须记录的参数

| 任务类型 | 选择依据 | 必须冻结的定义与陷阱 |
| --- | --- | --- |
| HumanEval / MBPP+ / BigCodeBench / LiveCodeBench | 各自官方或明确对应的执行测试工具；MBPP+ 需对应增强测试，不以基础 MBPP 或少量样本代替 | 数据/测试集版本、基础或增强报告口径、依赖、超时（秒）、隔离方式、采样次数与 pass@k 的 k。准备数据时不执行模型生成代码。 |
| GSM8K | 官方 `dataset.py::is_correct` 可作为原版基线 | 原版抽取 `####` 后数字并删除逗号；模型 prompt/output 也要支持此格式。换成“最后一个数字”、boxed 或数学等价判断是不同协议，不能悄悄切换。 |
| MATH / MATH-500 / MGSM / OlympiadBench / TheoremQA 等数学任务 | 采用各任务指定的答案提取、规范化和等价判定 | 版本、语言、符号/集合/单位处理、数值容差及单位、超时；只有明确需要时才使用符号等价工具。MATH-500 与全量 MATH 核对底层题目，不以一个代替另一个范围。 |
| MMLU 系列 / C-Eval / CMMLU / GPQA 等选择题 | 采用固定 harness task 和该版本的 choice/target 映射 | label 顺序、选项排列、抽取函数、few-shot 与 prompt；若为 log-likelihood 评分则冻结归一化方式，不能与生成答案准确率混用。 |
| TriviaQA / 阅读与多跳 QA / LongBench / HELMET | 各 benchmark 的官方答案别名、EM/F1 或任务指标 | 答案别名、分词与标点规则、语言、上下文构造、长度及任务版本；不能统一成字符串相等。 |
| RULER / NoLiMa 等合成检索任务 | 与官方生成器及对应任务 scorer 配套 | 固定 generator revision、任务、有效长度定义、seed、实例清单；文件未生成之前不能把“已有 benchmark 名称”当作已保护实际测试样本。 |
| 七类自建 holdout / LongPPL 等 loss 评测 | 实际冻结的留出文件与训练器的 loss 定义 | 原件身份、去重关系、Qwen tokenizer 资产、loss mask、上下文/后缀切分、byte/token 分母；目录名或一个指标名称不是评测语料。 |

所有模型评测还需冻结共同 Base checkpoint、有效 loss token 预算、seed、prompt、verifier 配置与报告指标。`validation_protocol` 中的阈值具有明确方向、单位和受验数据引用；实际训练/评测执行器尚未接通，不能因为有 verifier 名称或手填数字就宣称模型验收通过。

## 旧版 2.2 全集封存和重放

1. 下载或提交每项真实材料，固定 revision、split 和记录 ID；记录许可证/访问条件，不编造自建或受限数据。
2. 核对每项用户指定的完整范围，生成 Parquet，并检查重复 ID、行数、提取字段和自匹配。保留完整原件及提取版本。
3. 登记并冻结用于模型评测的 verifier 与 prompt 协议；与去污提取分别审查。代码任务仅在对应隔离执行边界运行。
4. 对完整 379 项建立 scope details、预期记录数、coverage report 与 SHA-256，物化 `eval-template` 生成的 manifest。379 项都须显式交代；268 个必需目标完整覆盖，111 个纯 best-effort 完成下载或保存实际失败证据后，才可 sealed 并通过 `eval-check`。
5. 将实际 sealed manifest 路径填入工作配置的 `eval_manifest`；主线再执行去污并提交 L2。部分下载、下载目录、catalog 或未封存 manifest 都不能绕过此门槛。

Eval Manifest 使用 `schema_version=2.2`。每项的 `requirement` 为 `required/best_effort`；完成材料用 `coverage=complete`、正数 `expected_records` 与 `scope_reviewed` 报告。只有纯 best-effort 可使用 `coverage=unavailable_best_effort`、`expected_records=0`、真实 `failure_reason` 和同状态的失败报告；`pending`、必需项失败、无证据跳过均不通过。`required_scope` 由目录自动推导，不得收窄。TruthfulQA 的 Marin 必需部分是 Micro210 固定 10 题，完整 LMH 子任务仍按 best-effort 另行交代；项目明确要求完整的任务继续保护完整范围。

**必需加载与逐条 self-match 是两种门槛。** 每个文件绑定一个 `reference_id`：固定目录中的 `lmh:...` 使用 Marin LMH gate，检查必需任务实际加载、正确 leaf 数和每个 leaf 非空；它不要求每条 LMH 文本都产生特征。AA、Uncheatable、固定补充套件及新增 `project:<target_id>` 必需套件使用逐记录特征/self-match gate，并核对上游固定记录数。一个 union target 可以包含不同模式的文件，模式由参考身份推导，贡献者不能手填布尔值绕过。

LMH 文件还需填真实的 `leaf_task_field` 和固定 `task_loader_commit`，定义见 [参数表](PARAMETERS.md#eval-联合清单与材料封存)。每条原始记录都保留；无特征的 LMH 行是索引诊断，不能冒充加载失败，也不能通过删行凑出“全通过”。必需参考项缺文件、空 leaf、错误 leaf 数、强制套件缺记录仍拒绝封存。2.1 升级需要重新登记来源并发布新 manifest；冻结后的 L2 复查使用相同 gate。

公开任务仍需解决用户明确指定的变体和版本；七类自建 holdout 的位置、RULER/NoLiMa 的 seed/实例以及受限数据访问未齐时保留具体 pending 状态，不随机挑选实例填满目录。

参考：[HumanEval 官方](https://github.com/openai/human-eval)、[EvalPlus](https://github.com/evalplus/evalplus)、[GSM8K 官方数据与格式](https://github.com/openai/grade-school-math)、[GSM8K 原版 verifier](https://github.com/openai/grade-school-math/blob/3101c7d5072418e28b9008a6636bde82a006892c/grade_school_math/dataset.py)。这些来源用于选择对应协议，不意味着其他 benchmark 的 verifier 已全部冻结。
