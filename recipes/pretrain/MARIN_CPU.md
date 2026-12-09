# Marin 原生 CPU：L0 → L2 对照路线

本分支提供独立的 `run-marin`，用于和当前 NeMo 主线比较。算法源码固定为
[`e19b29901a8da95c5898d38973448ecf61509fa2`](https://github.com/marin-community/marin/tree/e19b29901a8da95c5898d38973448ecf61509fa2)。
不调用 NeMo 的去重 Workflow，不以 `run-reference` 的小数据内存算法代替分布式算法。
现有 `run`、发布校验、来源例外和 L1/L2 定义继续保留。CPU 路线通过同一个
`ArtifactStore` 提交 L0、L1、去重证据和 L2，复用全量标签、cohort、lineage 和
封存 eval 校验。算法的原生输出与项目正式产物分别保留，实际引用写入 `run.json`。

## 实际执行什么

| 顺序 | 执行内容 | 使用的实现 |
| --- | --- | --- |
| L0 | 复制并校验原始字节、来源版本和逐文件标签 | 共用项目 SHA-256、标签和来源配置；单独计时 |
| 来源准备 | 字段映射、Math 题答、仓库或轨迹正文构造，保留完整排除记录 | 项目已有的固定 Marin 来源转换移植；使用相同来源 profile，不按文件名分支 |
| L1 | 正文、ID、空白、源内 Exact、排序和分片 | 原生 `marin.datakit.normalize.normalize_to_parquet` |
| Global Exact | 跨来源精确重复标记 | 原生 `experiments.datakit.global_exact_dedup.global_exact_deduplicate` |
| MinHash / LSH | 特征、桶、候选组与连通分量 | 原生 `compute_minhash_attrs`、`compute_fuzzy_dups_attrs`、Zephyr Hash-to-Min |
| 大簇核验 | 行步长抽样、过大簇拆分、正文物化与 containment | 原生 `plan_large_clusters`、`materialize_cluster_text`、`verify_cluster_text` |
| Decontam | Eval 特征和 Bloom、来源/全局 DF 常见特征排除、逐文档标记 | 原生 `build_eval_bloom`、`build_all_source_drop_sets`、`decon_to_parquet` |
| L2 | 按 Exact、核验后的 Fuzzy、Decontam 属性实际删除 | 原生 `consolidate`；旁路写完整决定和被排除正文 |

源内 Exact 是 L0→L1 内部步骤；Global Exact 是后续跨来源步骤。来源配置关闭源内
Exact，不会免除 Global Exact 或 Decontam。16 个 fuzzy 保留来源仍参加检测和核验，
只在最终选择时保留 fuzzy 标记记录。

正文、ID、代表选择、空白处理及大小簇算法均不由新 Python 内存算法重写。来源转换
继续复用项目已经迁入并配置的 Marin 方法，**不是重新运行上游下载任务**；不会下载
NuminaMath 等示例语料。Zephyr 支持的格式由上游 Reader 读取。上游 Reader 不支持的 WARC/HTML 等封装
先保留 L0，明确停止；须接入该来源原生 Marin 的下载/提取转换后再 Normalize，
不自动用 NeMo 提取器替代，不声称已经覆盖这些额外原始格式。来源准备开销单独计时。

## 环境与运行

这是可选环境，不修改现有 NeMo `uv.lock`。需要 Linux x86_64、Python 3.12；
不需要 CUDA、RAPIDS、PyTorch、Ray、Jupyter。原生 Marin 的 artifact 指纹模块会
导入 CPU JAX，因此 CPU JAX 包仍在可选依赖中，不用于训练或 GPU 运算。

1. 将固定 Marin checkout 保存在源码仓库外，例如个人共享盘 `marin-e19b2990/`。
   `git clone https://github.com/marin-community/marin.git` 后 checkout 上述完整提交。
   也可使用该提交的完整源码归档。执行前校验 `source-lock.json` 中的源码树 SHA-256；
   不接受不同版本代码冒充固定提交。
2. 在选定的 CPU Python 环境安装
   [`environment/marin-cpu.txt`](environment/marin-cpu.txt)，再以 editable 方式安装本 recipe。
   依赖输入定义见 [`environment/marin-cpu.in`](environment/marin-cpu.in)。Marin 的
   Python 包直接从上述已校验 checkout 加载；不安装带训练/RL 全套依赖的 `marin-core`。
3. 使用和主线相同的来源配置。额外 `modules/source_prepare/cleaner/after_clean/rules/dedup/decontamination`
   extension slot 不能带入此基线；未支持的选择明确报错。来源差异通过同一份
   versioned source recipe/profile 表达，不静默忽略所选组件。

关键安装步骤：

```sh
uv --no-config pip install --python /path/to/python -r recipes/pretrain/environment/marin-cpu.txt
uv --no-config pip install --python /path/to/python -e recipes/pretrain
```

`--no-config` 在这条独立路线中是必需的：NeMo 根项目的 UV overrides 会把
`huggingface-hub` 强制改为 `<1`，覆盖 Marin Rigging 所需的 `>=1.21.0`，即使输入
清单写了更高版本也会发生。CPU 清单固定为上游使用的 `1.21.0`，不继承该覆盖。
重新生成锁时同样使用 `uv --no-config pip compile`，并核对 `.txt` 满足 `.in`。

关键执行步骤：

```sh
curator-pretrain run-marin --config /personal/main.json --marin-root /personal/marin-e19b2990 --output /personal/bench/marin-01 --until decontam
```

独立 CPU 环境也可用 `python -m curator_pretrain.marin_baseline`，参数相同；这个入口
不会导入 NeMo 执行层。输出必须是源码仓库外的新目录，每次运行都实际计算，不复用
上一次的步骤结果。失败结果和日志保留，修复后换新输出目录。

`tracking_root` 必须是源码仓库外的个人持久化目录，用于正式快照、状态和检查点；
`--output` 则保存本次原生算子输出、原生旁表和计时报告。两者都不能指向团队数据
目录或其别名。正式产物按 `execution_mode=marin_cpu` 记录，不冒用 NeMo 执行身份。

到 `dedup/decontam` 时，配置 `dedup.reference_pool_artifact_id` 指向真实旧 Pool。
第一次从完整来源集合建池时，显式添加 `--initial-pool`：它将本次**全部已列明来源**
的合格 L1 并集封存为初始参考 Pool。此参数和旧 Pool 引用互斥；不填写二者时停止，
不会把一次增量来源自动当成历史数据全集。已有 Pool 时无需这个参数。

边界选择：`normalize` 完成 L1；`dedup` 只完成去重，仍是 L1；`decontam` 才能完成
L2。L2 无新评分、无聚类、无 Qwen 训练分词。没有实际封存的 eval union 时，在算法执行前明确失败，不能生成“已去污 L2”。不会以少量模拟题替代正式 eval。

默认使用上游 Fray `LocalClient`，Zephyr worker 在一个进程内以线程运行，这是上游
本地模式。Iris 任务中由上游 `current_client()` 自动选择分布式客户端。**Crater
多节点作业不会自动变成 Iris 集群**；多节点速度测试还需实际 Iris/Fray 部署和独立
验收，不能把本地模式结果称为全量分布式集群吞吐。

## 参数在哪里、表示什么

语义参数继续读主配置所选择的
[`01-normalize.json`](configs/stages/01-normalize.json)、
[`02-clean-dedup-decontam.json`](configs/stages/02-clean-dedup-decontam.json) 和
[`marin-profiles.json`](configs/sources/marin-profiles.json)。各来源的字段、正文构造、
`bare`、`drop_fields`、源内 `dedup_mode` 由
[`source-recipes.json`](configs/sources/source-recipes.json) 决定。没有额外的文件名分支。

| 参数 | 定义与固定基线 |
| --- | --- |
| `target_partition_bytes` | 根据实际传给 Normalize 的输入文件字节数计算 `max(1, floor(bytes / target))` 个分片；默认 256 MiB。源转换写出新 Parquet 后，以新输入字节计数，不能假称与原始压缩包分片数相同 |
| `max_whitespace_run_chars` | 连续空白超过此字符数时截短，默认 128；保留空白顺序并重新计算内容 ID |
| `ngram_size / num_perms / num_bands / seed` | MinHash 字符 5-gram、286 个签名分量、26 个 band、seed 42；每 band 11 个分量，正文特征上限 `text_cap_chars=500000` 字符 |
| containment | 最终核验按空白词 3-gram、成员覆盖比例至少 0.75；小簇精确扫描上限 256，索引 probe 32、优先 posting 上限 512、候选上限 32 |
| 大簇 | 原生计数 stride 256，默认 100000 成员触发拆分；MinHash 拆分 5-gram、16 subdivisions、每输出 shard 8 groups。正文物化前缀上限 64 Mi 字符；核验前缀 8 Mi 字符，批簇上限 256 Mi 字符。完整原文保留在 L1，不用核验前缀覆盖原文 |
| Decontam | 13 个空白词构成特征，stride 0 表示逐位置；段落分隔为双换行，overlap ≥0.5，通常至少两个命中特征；完整短记录的特征例外、纯数字/无字母特征过滤直接使用上游实现 |
| DF | 每来源最多 5000 文档，来源阈值至少 5 且比例 0.005；全局最多 1000000，至少 50 文档和 3 个来源。按原生归一化分片/行序抽样；不是删除训练库中的所有常见短语 |
| Bloom | 默认容量估计 50000000 个特征，误报率 `1e-9`；容量影响内存和误报，不能拿它替代完整 eval |

工程参数单独在 [`configs/marin-cpu.json`](configs/marin-cpu.json)：

- `max_workers=4`：每个原生步骤的 worker 上限，不是机器数。
- `worker_cpu=2`、`worker_ram="8g"`、`worker_disk="16g"`：原生 ResourceConfig 的每 worker 资源声明；本地线程模式不等于操作系统硬隔离，应在作业层限制总资源。
- `cc_max_iterations=10`：Hash-to-Min 最多迭代次数。原生在未收敛时只警告；这里记录警告并阻止声明完整 L2，保留原生候选产物供排查，不修改其计算结果。
- `cluster_text_output_shards=8192`：与原生默认一致的簇正文输出分区数量；`verify_reduce_shards=1024` 是核验标记 reduce 分区上限。
- `batch_rows=1024`：项目追踪表的流式读写批行数，不是去重阈值。

可通过 `--settings /personal/cpu-settings.json` 选择同结构的版本化工程配置。小样例可
显式减少输出分区以降低启动开销；必须在报告中保留该值，不把改参数后的耗时与
另一套设置混称为相同实验。来源语义变更仍按贡献规范提 PR、对照验证。

## 文件、标签与原始来源

L0 原件通过共用 ingest 事务封存一次，原生 Reader 直接消费该快照的原件，不再复制
第二份 L0。L1/L2 和排除/决定/lineage 都是 Parquet。每个数据文件各有一个标签侧文件，
另有 `file_label_index.parquet`；正式产物和原生旁表复用同一个标签写入器。

来源转换后复用主线的流式 Normalize 标签适配器和 `Sublabeler`：记录
`trace_record_id/source_snapshot/locator/content_hash`、来源和 profile，以及子标签、
子标签证据和政策指纹。这里不新增评分，也不改写原生 ID 或正文。原始记录与原生行
按内容和完整原生记录签名逐个关联，包含重复次数；缺行或多重集合不一致均停止。
完全相同的原生行对应多个原始 occurrence 时，以 `trace_record_id` 选项目追踪代表，
其他原始行仍保留在排除和决策中。此规则补充原生输出没有保留的记录身份；不推断
原生排序内部无法区分的物理来源。Parquet 补出的可选 null 字段不改变签名匹配。
原始 Parquet 定位保留 row-group 内的行号，JSONL 保留物理行号和 byte offset。

项目连接索引使用磁盘 SQLite 和有界 Arrow frame；不将全库文档放入 Python 列表。
沿用 `execution.batch_decoded_bytes`（默认 64 MiB，每 frame 的逻辑 Arrow 字节预算）、
`execution.spill_quota_bytes`（默认 64 GiB，每来源 Arrow 暂存预算）和
`artifact_io.sqlite_cache_kib`（SQLite 页缓存 KiB）。SQLite 索引还需额外磁盘空间；
这些是工程预算，不能把增加预算视为已验证几十 TB 吞吐。

原生目录保持原生布局；标签不写入 `outputs/main` 或 `inputs`，避免被上游 glob
当成训练正文再次读取。`prepared/<source>/lineage` 保留每个原始记录的来源定位、
完整 payload、内容 ID、来源排除原因；L1 源内重复在原生 `outputs/dups`，L2
完整排除正文和所有决定在 `evidence`。去污标记包含 `matched_hashes`，可连接
`eval_hash_index.parquet` 追到受保护 eval 记录。
原生标记继续保存 uint64；正式项目表沿用主线的 `matched_hashes_uint64` 十进制字符串
列表，避免大于有符号 int64 上限的哈希在 Arrow 推断时溢出，不改变任何哈希值。

正式去重证据保留 exact 代表的项目记录 ID、fuzzy 的 cluster、原生代表内容 ID 与
source tag、关联后的项目代表 ID、containment/Jaccard、novel-token 与比较次数。
正例缺少代表或核验依据时拒绝发布。完整参数、原生 producer 收据及文件校验记录
进入正式 manifest/report；`trace` 可沿共同 lineage 回到原件与逐文件标签。

去重前在 `dedup-inputs/` 建立同一文件系统上的硬链接视图：按来源名称的字典序加
优先级前缀，保持 Parquet 字节、分片名与行序不变，DF 继续读取原始 L1。这样 Global
Exact 按来源名选代表，与 Fuzzy 按来源路径选代表保持一致；直接使用随机哈希路径
可能让两条路径各自删除另一份，合流后丢掉全部副本。视图不会修改原文件，所需
硬链接必须受当前个人文件系统支持；不链接团队原件，只链接本次已物化的个人产物。

原生 Fuzzy 核验只写正例标记，有些零命中分片没有物理文件；原生 `consolidate`
仍要求每个正文分片都有对应属性文件。`fuzzy-selection-inputs/` 因此保留原始标记，
为零命中片补同一原生 Schema 的空 Parquet。补齐前必须核对所有现存标记行数与
成功 producer 的 `markers` 计数一致；丢失正例、未完成生产者和缺失去污属性仍应
失败，不能用空表掩盖。`keep_if_missing` 只处理文件内缺行，不能放宽文件完整性。

关闭源内 Exact 的来源还需审计同一分片内的重复 ID：这个固定版本的 Global Exact
按 occurrence 选代表，但最终属性只按 ID 关联；同片重复可能导致同 ID 的记录一起
被筛掉。这是继承的原生限制，本对照分支不会悄悄改写其结果。特别是 `dedup_mode=none`
的来源，不能只凭“全局 Exact 已执行”就断言每组必定留下一个。发布适配会跨来源核对
每个 exact 内容组仍有代表；发现整组被原生属性删除时，保留原生结果并拒绝正式发布，
不静默更改固定算法或将其包装为合格 L2。

若配置已有 `reference_pool_artifact_id`，先严格验证该快照，再用 Zephyr 按真实
来源和原归一化分区导出排序的原生输入；参考源保留 fuzzy 政策。DF 回到原始已认证
L1 布局，不用过滤后的参考文字冒充采样输入。候选与参考重叠同一 `source_id` 时
明确拒绝，须先冻结无歧义的对照范围，不能靠改来源名字借用例外。

原生算法结果保留 `baseline-manifest.json` 和上游 `.artifact.json`，旁表中以
`subject_level` 表示操作对象，不授予项目数据等级。正式产物使用共用事务生成的
`manifest.json/_SUCCESS` 和实际 `ArtifactRef`；报告中的
`project_publication.artifacts.L0/L1` 按来源列出引用，`dedup_evidence/dedup_result`
列出去重标记和选择结果，`L2` 是正式去污选择后的并集。

复用发布后的 L2 时，将 `L2.artifact_id` 填入下一次配置的
`dedup.reference_pool_artifact_id`，并使用同一个 `tracking_root`。NeMo 和 CPU 路线
都通过已有固定输入检查读取该引用；未选择完的诊断快照不能作参考池。已有 L1
也可按相同规则作原参考 Pool，不要求为了首次去重预先拥有 L2。

正式 L1 对应原生分片，含空片；记录实际送入 Normalize 的文件 SHA、字节数和
`marin-native-source-layout-v1` 布局。来源构造改变输入文件大小时，分片数按该真实
输入计算，不冒称原始压缩字节。原生 equal-ID 文档的项目追踪按业务 ID 排序；同一
内容的正文不变。后续 DF 始终消费原始、清洗前的已认证 Normalize 视图。

正式 L2 先发布完整 dedup 标记和选择结果，再把原生去污属性关联到该精确保留集合。
发布器冻结实际 eval Parquet 和 coverage 报告，调用既有验收器核对同一 dedup 输入、
eval 版本、完整保留/排除/决定及 lineage。全流程成功才返回正式 L2 引用；它仍无
评分、无聚类、未分词，并保持 `eligible_for_training=false`。模型效果验收属于后续流程。

## 怎样比较速度

现有 NeMo 路线也有一个计时包装入口；不替换它的算法、参考 Pool 或发布校验：

`run-nemo` 仍须在匹配本 fork 的 NeMo 环境中执行；独立 Marin CPU 依赖不包含
NeMo 执行器或 RAPIDS。`compare` 只读取报告和 Parquet，可以在 CPU 环境运行。

```sh
python -m curator_pretrain.marin_baseline.benchmark run-nemo --config /personal/main.json --output /personal/bench/nemo-01 --until decontam
python -m curator_pretrain.marin_baseline.benchmark compare --marin-report /personal/bench/marin-01/run.json --nemo-report /personal/bench/nemo-01/run.json --output /personal/bench/compare-01
```

两边使用相同的 L0 原件、来源配置、固定参考 Pool、eval manifest、处理参数和层级
边界。无 eval 时可先比较 `--until normalize`，或实际跑完去重后比较 dedup-only；
不能把一次只完成 L1 和另一次完成 L2 的时间相除。

`run.json` 记录输入 SHA、源码身份、有效配置、依赖版本、主机、逐步骤 wall time。
这里顺序提交各阶段，阶段内部由原生 Zephyr 并行；不把单机本地模式的耗时称为
Marin 生产集群的调度表现。NeMo 专用的 `execution/limits/automation` 设置不用于
原生路线的行数截断或 worker 调度；后者由单独的 `marin-cpu.json` 控制。
原生 `algorithm` 时间包含上游算法自己的读写；项目封存、来源准备、标签、证据另列。
NeMo operation 时间包含其既有追踪/校验，报告不冒称这些是纯 kernel 时间。

比较器用磁盘 SQLite 核对保留的 `(source_id, id, text)` 多重集合，连重复次数也比较；
边界、原始清单、参考池、eval 或结果不一致时不给 speedup。这个检查不替代逐候选
召回/误删原因审计。操作系统文件缓存未自动清除：交替执行 A/B、至少重复三次并
记录冷/热条件，再看中位数；不要把第一次导入/JIT 当成稳定吞吐。多节点、几十 TB
规模与真实业务数据需要另外实测，不能从小样例外推。

对 L2 比较还须有相同的 `df_source_layouts` 证据：每个原始归一化来源的物理分片数
和记录数。来源构造后分片数不同会改变 DF 前缀抽样，即使共同参数和最终记录碰巧
相同，也不能据此宣称是同一去污工作负载。缺失或不同的布局证据会阻止速度比输出。

## 验收范围

| 检查 | 当前证据与边界 |
| --- | --- |
| 原生 Linux CPU | 既有算子版本已实际执行 Normalize、Global Exact、MinHash、Hash-to-Min、簇规划/正文物化/核验及 `consolidate`；本轮正式发布连接的 Linux 联调仍待授权，不以旧报告覆盖新代码 |
| 共用发布连接 | 本地真实 ArtifactStore 的 L0/L1/dedup、多片和空片、sublabel、原件定位、完整 lineage、Fuzzy 代表和高位 uint64 哈希保存回归通过；篡改标签/分片、未选中 Pool、空历史来源身份冲突、Exact 整组无代表均拒绝 |
| 来源转换 | Numina 题答与固定源码的 transcript 函数逐项对照；同题不同解法保留，Code 的 `bare` 和字段映射生效。这不是所有注册来源已验证的声明 |
| 选择接线 | 使用来源名与哈希顺序相反的跨源重复样例，验证只保留一个代表；零 Fuzzy 标记片补齐文件契约，正例证据缺失仍拒绝 |
| 去污算子 | 合成受保护参考验证 Bloom、来源/全局 DF、命中 hash、实际排除；真实 eval 缺少绑定时在 L0 处理前拒绝完成 L2 |
| L1 排序发布 | 两种 NeMo 排序 producer 清除旧 selection 父引用，保留真实排序父链；真实 ArtifactStore 的 bounded、单片、多片/空片发布回归通过，篡改和旧父引用仍拒绝 |
| 尚未覆盖 | 本轮原生算子＋共用发布的 Linux 联调、原生大簇溢出规模、多节点 Iris/Fray、真实业务速度对比；NeMo 执行器及原 UltraData Math 作业的本轮复跑。正式 L2 需要绑定已物化封存的 eval union，合成样例不替代它 |

临时输入、测试脚本、缓存和报告均保留在源码仓库外；运行报告记录实际源码身份、
原始文件 SHA-256、参数、输出路径与验收范围。未执行的范围不能因参数相同而标为通过。
