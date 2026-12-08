# Marin 原生 CPU：L0 → L2 对照路线

本分支提供独立的 `run-marin`，用于和当前 NeMo 主线比较。算法源码固定为
[`e19b29901a8da95c5898d38973448ecf61509fa2`](https://github.com/marin-community/marin/tree/e19b29901a8da95c5898d38973448ecf61509fa2)。
不调用 NeMo 的去重 Workflow，不以 `run-reference` 的小数据内存算法代替分布式算法。
现有 `run`、发布校验、来源例外和 L1/L2 定义继续保留。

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
3. 使用和主线相同的来源配置。`extensions.cleaner`、`after_clean`、额外 `rules` 不能
   带入此基线；它们不是固定 Marin L0–L2 的默认清洗规则。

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

L0 保存原始格式与字节，L1/L2 和排除/决定/lineage 都是 Parquet。每个数据文件各有
一个标签侧文件，另有 `file_label_index.parquet`；标签绑定目标 SHA-256 和行数，
包含层级、来源版本、data_types、language、父产物和 lineage 入口。

原生目录保持原生布局；标签不写入 `outputs/main` 或 `inputs`，避免被上游 glob
当成训练正文再次读取。`prepared/<source>/lineage` 保留每个原始记录的来源定位、
完整 payload、内容 ID、来源排除原因；L1 源内重复在原生 `outputs/dups`，L2
完整排除正文和所有决定在 `evidence`。去污标记包含 `matched_hashes`，可连接
`eval_hash_index.parquet` 追到受保护 eval 记录。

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
的来源，不能只凭“全局 Exact 已执行”就断言每组必定留下一个；应核对真实保留集合。

若配置已有 `reference_pool_artifact_id`，先严格验证该快照，再用 Zephyr 按真实
来源和原归一化分区导出排序的原生输入；参考源保留 fuzzy 政策。DF 回到原始已认证
L1 布局，不用过滤后的参考文字冒充采样输入。候选与参考重叠同一 `source_id` 时
明确拒绝，须先冻结无歧义的对照范围，不能靠改来源名字借用例外。

原生算法结果使用自己的 `baseline-manifest.json` 和上游 `.artifact.json`，**不伪造
现有 ArtifactStore 的正式入池凭据**。它们是完整算法对照产物；如要并入主采样池，
仍须经项目 import/验收接口。未执行正式模型验收不等于训练准入。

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

## 验收范围

| 检查 | 当前证据与边界 |
| --- | --- |
| 原生 Linux CPU | 小样本实际执行 Normalize、Global Exact、MinHash、Hash-to-Min、簇规划/正文物化/核验及 `consolidate`；未导入 NeMo、Ray、Torch 或 cuDF，使用 CPU JAX |
| 来源转换 | Numina 题答与固定源码的 transcript 函数逐项对照；同题不同解法保留，Code 的 `bare` 和字段映射生效。这不是所有注册来源已验证的声明 |
| 选择接线 | 使用来源名与哈希顺序相反的跨源重复样例，验证只保留一个代表；零 Fuzzy 标记片补齐文件契约，正例证据缺失仍拒绝 |
| 去污算子 | 合成受保护参考验证 Bloom、来源/全局 DF、命中 hash、实际排除；真实 eval 缺少绑定时在 L0 处理前拒绝完成 L2 |
| L1 排序发布 | 两种 NeMo 排序 producer 清除旧 selection 父引用，保留真实排序父链；真实 ArtifactStore 的 bounded、单片、多片/空片发布回归通过，篡改和旧父引用仍拒绝 |
| 尚未覆盖 | 原生大簇溢出规模、多节点 Iris/Fray、真实业务速度对比；NeMo 执行器及原 UltraData Math 作业的本轮复跑。正式 L2 需要绑定已物化封存的 eval union，合成样例不替代它 |

临时输入、测试脚本、缓存和报告均保留在源码仓库外；运行报告记录实际源码身份、
原始文件 SHA-256、参数、输出路径与验收范围。未执行的范围不能因参数相同而标为通过。
