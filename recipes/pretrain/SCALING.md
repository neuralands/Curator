# L0 → L2 的分片、资源与吞吐

先运行 `python -m curator_pretrain scale-plan --config /absolute/path/main.json`，再运行对应停止点的 `preflight`。前者统计所有原文件的物理字节数；Parquet 额外只读 footer，报告编码未压缩体积、行数和 row group。非 Parquet 不解码，其记录数、解码体积和 row group 指标为 `null`，不能当作零；JSONL 的记录预算由后续 `preflight` 有界扫描。格式适配阻塞项适用于 normalize 及之后，不阻止原格式 L0 封存。规划不启动作业，不授予复用或入池资格。

产物依赖、跨 run 缓存、单 coordinator 所有权、有限重试、完整分片恢复及已下载 L0 的零复制接入见 [AUTOMATION.md](AUTOMATION.md)。默认 `automation.max_ready_nodes=1`，与 NeMo worker 并发分开；提高并发仍需对应执行器/共享存储验收。零复制保留 SHA 复核 I/O，并未解除本页的逻辑分区、大簇和数据量限制。

`--footer-workers` 是并发文件元数据读取线程数，整数 1–32，默认 4。共享盘先从少量并发开始，按元数据延迟调整。待处理 future 最多为 `2 × footer_workers`，不会一次提交所有文件。`--file-details` 是每来源按路径排序保留的文件明细数，范围 0–1000，默认 32；明细省略不影响完整物理字节数或已知 Parquet 指标的汇总。原配置的文件清单仍驻留内存，规划器不替代外部输入 manifest。

**当前主线仍是有总量保护的集成路线。** 默认 `max_records=5000`、硬上限 100000、`max_input_bytes=67108864`；Marin 需要多个 normalized 分区时仍停止。不是把这些上限调大，就已经获得分布式去重、全局排序和验收 join。不要对大语料逐文件运行独立 dedup 后拼接成 L2。

## 三种粒度分别控制什么

| 粒度 | 定义、用途与当前实现 |
| --- | --- |
| Marin 逻辑分区 | 同一来源的 normalize 输出布局。固定版本按原始文件总体积计算 `max(1, total_bytes // target_partition_bytes)`，其中默认 `target_partition_bytes=268435456` 字节；按内容 ID 分组、排序并执行来源内 exact。它影响后续 DF 的 shard/row 前缀采样，不能为了多占 CPU 改变。 |
| 执行任务 | 当前用 NeMo `FilePartitioningStage(files_per_partition=1)` 为每个完整文件建立任务，按实际文件大小 `task_weight` 从大到小提交，大小相同按路径稳定排序。发布仍按预声明 partition ID 验收和排序，原 locator/DF 布局不由完成先后决定。压缩文件大小只是工作量近似；Xenna/Ray Data 不会因此自动采用 RAFT 的加权批分配。文件少于可用 worker 时，多申请 CPU 不会自动拆任务。 |
| 读批与 row group | Parquet row group 是文件内编码单元；读批是迭代器每次交付的行数。NeMo `ParquetReaderStage.iter_file_batches` 支持按原始 row-group 索引逐批读。它减少瞬时副本，**不会**生成独立调度任务、改变原始 locator 或移除整来源的总量上限。 |

L0 是不可变原件。若确需重写文件布局，创建派生版本并保存原文件、row group、row index 的映射，不覆盖已有 L0。已有 L1 的 normalized shard/row 顺序也不能任意重排；Marin 的 common-feature DF 使用冻结布局下的每来源前缀，而不是随机抽样或按内容哈希选样。

Parquet footer 的 `total_uncompressed_size` 是列编码未压缩字节数，不是 Python 对象、Arrow buffers 或 worker 的真实 RSS。高压缩率、长正文、嵌套列、超大单行和单个超大 row group 都要单独检查。每批 1024 行不能保证每批小于某个字节数。

## 已接入的优化

- normalize 的 Parquet 分支通过原生 NeMo Reader 的 Arrow 批接口消费文件，复用同一个已打开的 footer；不再先创建整文件 Pandas、整文件 Arrow 和整文件 Python list。未压缩 JSONL/NDJSON 分支逐物理行读取，保留原文件字节偏移。L0–L2 发布、fragment 采纳与来源合流使用临时磁盘身份索引，逐批验证完整记录集合、基础标签、决定和 lineage；locator 按原文件与 Reader 政策重放一次，不在 driver 保留全部记录 ID/偏移。该索引是单 coordinator 的可丢弃 scratch，不是共享 WAL 或 lease 数据库。最终规范化排序和 GPU 去重适配仍有总量边界。
- 一次 select 只读取输入一次，复用原生 `Filter`、`Modify`、`ParquetWriter` 产生保留、排除及决定记录。三个 channel 继续分别验收；任一缺失、重复或数量不守恒都拒绝发布。
- 原生 `Score` 在正文变换后计算 XXH3，再用 `Modify` 复制到身份字段；源 Adapter 仍会建立初始内容 ID，这不是整条路线只计算一次 hash。后续若去掉重复计算，须保持中间追踪/错误契约，不能换成其他哈希。
- 属性 join 在 worker 初始化时推断每列 Arrow 类型，在处理每批时只检查和提取本批 ID。避免每批重新扫描全量属性、重建全量 key set。
- MinHash 输入的字符前缀与 LSH 的 band 十进制键改用 Arrow 原生内核，减少逐文档 Python 字符串和 uint64 列表副本。前缀仍在 CleanText 之前，band 编号、完整 uint64 十进制值和原 cuDF index 保持不变；没有替换 dupekit 哈希、签名、候选与 containment 算法。
- 去污 common-feature 统计消费按原 shard/row 顺序的迭代器，不再把所有正文按来源另存一份。局部/全局 DF、空文档的采样位置、阈值、证据输出顺序保持一致。计数器、采样证据和 Bloom 仍有内存成本。
- 流式追踪读取在开始和结束重新校验产物。完整性校验、排除记录、失败 attempt 及父子关系均保留；不靠关闭这些检查换吞吐。
- 采纳 worker receipt 时，同一父产物的 manifest/原文件定位表在本次采纳前后校验，避免每个 fragment 再完整读取同一份 L0。校验清单逐行流式消费；压缩/容器 locator 按原文件与 Reader 政策分组重放，不逐条重复解压。
- WARC 复用原生 iterator 的流式记录读取；plain text 不初始化 HTML 依赖。压缩输入实行累计解码预算、单记录预算和容器成员预算，超预算整次失败，不截断或发布部分 L1。Parquet 同时检查 footer 编码体积、逐行追踪 payload 体积和累计展开体积；字典编码的重复长正文也受累计预算约束。行批仍不是 RSS 上限，详见[阶段①参数](parameters/01-normalize.md)。
- 重试前对照预声明 task 集与分片计划，只采纳全部必需 channel 均有合法 receipt 的分片；缺失或损坏的任务重算。原 receipt 保留，新采纳证明记录 `adopted_from`。`status` 显示 planned/adopted/pending，不从已成功分片倒推期望总数。
- 完整 SHA 复核继续执行；运行结果和结束事件输出 `verification_io` 的成功校验调用数、SHA payload 字节数与耗时。它是校验层读量，不包含内核解码/OS 缓存或设备实际读盘量，不能拿它当端到端吞吐。

新增工程参数：

| 参数 | 定义、单位、默认值与影响 |
| --- | --- |
| `execution.parquet_batch_rows` | normalize 原始 Parquet 请求的最大批行数；正整数，默认 **1024 行**。实际批上限还取 `max(1, floor(reader.max_decoded_bytes / reader.max_record_bytes))`，默认最多 **32 行**；预算校验仍逐行执行。增大只在预算允许时减少交接，不能作为 RSS 承诺。 |
| `execution.arrow_use_threads` | 正式主线文件 Reader 是否启用 Arrow 文件解码线程；布尔值，默认 **false**。外层已经并行处理文件时，关闭可避免每个 worker 再展开多核解码；单 worker 的吞吐是否改善须实测。不是全局线程池大小，也不控制 GPU/Rust 内核。 |
| `--file-details` | `scale-plan` 每来源保留的文件明细条数；0–1000，默认 **32**。按路径取前缀，超出时标记截断；全量统计与最大文件/row group 不因明细上限而截断。 |
| `--footer-workers` | `scale-plan` 的并发 footer 读取数；1–32，默认 **4**。仅影响只读规划，不改变正式 recipe。 |

这几个参数不改变 Marin 的算法默认值；进入运行配置或规划报告。改变配置建立新 run，恢复既有 run 时必须使用原配置和代码。

## Normalize 的兼容性修正

0.7.1 的 raw Parquet normalize 按固定 Marin/Zephyr Reader 读取全部物理列，包括 Pandas 元数据标成索引的列。旧路径经过 `pd.concat(ignore_index=True)` 会丢掉这些索引列；这不是应当保留的 Marin 规则。新批读与 pinned `iter_parquet_row_groups` 的实际记录值对照，普通列同时与旧 Reader 对照。`bare/drop_fields` 等 profile 仍决定后续字段映射；原始 L0 不改写。

项目 Stage 与 Parquet 写出的交接还会移除 schema 中的 `pandas` 解释元数据，保留全部物理字段、值与其他 schema metadata。Pandas 2.2 的 `list<...>[pyarrow]` 等 dtype 元数据不能可靠地再次解析；只换读批仍会让 `data_types`、嵌套属性或空批次在后续转换时报错。该适配限定在项目 Stage，不改变 NeMo `DocumentBatch` 的全局接口。

这属于明确的兼容性修正，不能写成所有输入都与旧版本相同。若既有 L1 经旧路径丢失索引列，从同一冻结 L0 用新代码创建新 L1；旧产物保持原件，不把旧结果改标新版本。之后仍按完整的 dedup/decontam、L3 和训练验收边界推进。

## CPU 与 GPU 的执行边界

CPU 承担接入、Parquet 解码、规则处理和 DF 等工作。当前主线复用 NeMo GPU exact/fuzzy 组件；只要来源 profile 的 `normalize.dedup_mode=exact`，即使停止在 normalize/clean，也需要 CUDA exact 环境，`preflight` 会检查。CPU 核数不能替代 GPU 显存、shuffle 或 connected-components 的资源。不能为了让 CPU 检查通过而把来源改成 `marin_no_local_exact`；该 profile 是版本化处理策略，只在来源政策允许时使用。

Arrow 前缀与 band 键只减少 CPU 中间对象；dupekit、主机到 GPU 传输、GPU shuffle 和最终核验仍需分别测量。一个 CPU 算子的加速比不是 GPU 或整条管线的加速比。

## 多核调度与存储

[逐文件标签](FILE_LABELS.md)由提交器按 `artifact_io.parquet_batch_rows` 流式投影非 payload 列，不汇集全来源逐条标签到内存。每个目标文件增加一个 Parquet 标签文件，总目录只按文件登记；因此小分片会加倍这部分文件数和元数据操作，须同时测量 NFS 元数据延迟、标签写出/全量校验耗时和文件句柄。标签跟随物理分片发布，不能为减少小文件改回一份全局逐条标签表。任意大单行仍可能超过批内存预算，当前实现不是几十 TB 吞吐验收结论。

设可分配 CPU 为 `C`，可供本阶段使用的内存为 `M`；单 worker 所需 CPU 为 `c`，实测峰值内存含安全余量为 `m`；共享盘允许的有效并发为 `I`，本阶段可独立执行的任务数为 `N`。worker 数 `W` 应满足 `W ≤ min(floor(C/c), floor(M/m), I, N)`。内存量必须用同一单位；不要用机器总内存替代任务的 cgroup 限额。固定 Marin normalize 的资源参考为 **2 CPU / 32g RAM / 10g disk 每 worker**；当前 NeMo 的 Stage 资源声明并不会自动继承这份 Zephyr 配置。

- Xenna 的 `cpu_allocation_percentage` 是供 pipeline 使用的 CPU 比例，原生默认 **0.95**；`execution_mode` 选择 `streaming/batch`，默认 **streaming**；`autoscale_interval_s` 是 streaming 自动调整资源的间隔，默认 **180 秒**。Stage 用 `num_workers()` 固定总 worker 数，或用 `num_workers_per_node()` 声明每节点数量，二者互斥，默认均为 `None`、由后端分配。当前 NeMo 没有接线 `executor_config.max_workers_per_stage`，项目配置会拒绝这个键，不能把它当并发上限。不要把 Xenna 的键复制进 Ray Data 配置后假设生效。
- Ray Data 的 worker 池由 Stage 的 `num_workers()`、`num_workers_per_node()`、`ray_stage_spec()` 和 `Resources` 控制；当前项目不接受一个通用的“256 workers”键来代替这些接口。NeMo 的 `Resources.cpus` 是调度请求，不是对 Python/Rust/BLAS 子线程的硬限制。
- 在启动进程前按实际内核控制 `OMP_NUM_THREADS`、`MKL_NUM_THREADS`、`OPENBLAS_NUM_THREADS`、`RAYON_NUM_THREADS`；这些分别控制对应 OpenMP、MKL、OpenBLAS、Rayon 线程池，未设置时沿用各库默认。先测每进程单线程，再评估内层并行，避免外层 worker 数乘以内层线程数。
- 监测 cgroup 的 `anon`、`file`、`inactive_file`、OOM 事件及 swap，而不只看 `memory.current`；文件缓存占满 cgroup 不能直接解释为同等数量的不可回收进程内存。
- 共享盘小文件和大量 stat/open/close 可能先于带宽饱和。合并写出的工程优化必须保留 logical shard、文档 locator、所有决定和确定性顺序；不能合并后悄悄改变 DF 采样。限制同时打开的 writer；不让所有 worker 同时扫描整个文件目录。
- 默认数据、代码、缓存、日志、临时文件和恢复状态位于个人 `/mnt/shared/user/<用户名>/`。只有本任务实测存在高频反复热读，才选择具体热读对象放到个人 fastshared，记录依据、原件 SHA 和缓存路径；不默认把所有产物迁过去。
- 团队目录只在当前任务明确授权的具体路径和产物范围内写入；`/mnt/shared/team/Data/Curator/eval_bench` 是位置约定，不是向该目录或 L0–L4 写入的自动授权。

## 依赖兼容性

对齐 Marin 的方法和超参数，不等于复制其整套 Python 环境。例如 Marin 的 eval 环境固定 Pandas 2.2.2，而 NeMo 使用的 Ray Data 2.57 及以上要求 Pandas ≥ 2.2.3；强行合并会导致依赖解析冲突。执行环境以当前 NeMo 的依赖约束和锁文件解析，外部 eval 提取器使用单独环境并记录版本。不要通过忽略依赖检查混装；CPU 测试也不能替代 cuDF、dupekit 和 GPU 生命周期验证。

根依赖显式声明原生文本工具所需的 `regex` 和 Pipeline 所需的 `tqdm`。预检不仅判断包可发现，还导入实际选用的执行后端；缺依赖在处理之前报错，不等 worker 运行后才发现。

Xenna 监控依赖 Ray State API，需要 `ray[default]` 及可用的 dashboard 服务。直接 `ray.init(include_dashboard=False)` 会让 State API 查询失败；NeMo `RayClient.include_dashboard` 只控制 Prometheus/Grafana 发现，dashboard 由原生启动函数建立。固定 Xenna 0.2.0 查询最多 40000 行，而 Ray 默认 API 上限可能仅 10000。`execution.ray_state_api_limit` 为正整数且至少 **40000**，默认 **40000 行**；主线在创建自有 head 前设置 `RAY_MAX_LIMIT_FROM_API_SERVER`、`RAY_MAX_LIMIT_FROM_DATA_SOURCE`，然后用无匹配 actor 的只读查询验证 State API。显式环境值低于配置则拒绝。连接现有集群时，必须由其 owner 在服务启动前设置同等上限；本项目不会重启共享集群。这个兼容设置不改变 Marin 的文本或筛选规则。

Ray 的 session/socket 路径还受 Linux Unix socket 路径长度上限约束；很长的个人产物路径可能使 dashboard 启动失败。`RAY_TMPDIR` 是 Ray 默认临时目录的父路径，显式 `temp_dir` 是本次 head 的临时根；二者应使用本任务独占的短路径。必要时把仅运行期间使用的 socket 放在节点本地短目录，运行日志与检查证据归档回个人 shared，退出时只清理本任务的服务与临时目录。正文、快照、模型与恢复状态仍按持久化目录规则保存。

## 完成大规模 L0 → L2 前仍需接通

| 环节 | 所需工作与保持的验收边界 |
| --- | --- |
| normalize 多逻辑分区 | 用 NeMo/Ray 的 shuffle、外部排序组合固定 Marin 的内容 ID 分组、排序及代表策略；与 pinned Marin 输出、分区布局和后续 DF 样本对照。不能逐文件独立 exact。 |
| 全局 exact / fuzzy | 把文档及排名映射保持在分片表中，复用 NeMo 的 exact、MinHash/LSH、shuffle、CC 和移除能力；Marin 的哈希内核与 containment 核验不换。当前 driver 仍持有完整有界文档/属性列表。 |
| 极大重复簇 | 按 Marin 上限和候选规则处理，保存 fallback、截断与未决记录；不因 worker 变多就改候选上限、代表顺序或把超限簇当 singleton。 |
| 全局验收与 join | L0–L2 的原始 cohort、保留/排除、基础标签、locator 与 lineage 已逐批配合磁盘索引执行精确唯一键/反连接验收；仍需真实大规模测量。L3 属性合成和 GPU workflow 的 driver 中间表未因此变成分布式 join，不能用抽样校验或局部去重代替。 |
| 公共 eval 索引 | 冻结相同 eval、提取版本、DF 策略和 Bloom；按阶段/worker 复用只读索引。并行索引构建要保留逐输入完成证据、self-match 和全局 feature 合并。 |
| 文件与索引 I/O | 已整合批量列校验、来源更新规划、按来源分片和磁盘身份索引；source view 继承真实父记录与验收，交接清单不授予层级。工程参数在阶段② `artifact_io`。正文拆分为一次全量读批，前后仍保留父产物完整性检查；发布层仍有有界 cohort，尚未达到 TB 级分布式验收。 |

完成上述接线并做 Linux/Ray/实际数据验证以前，不能把当前 smoke/reference 结果写成“TB 级 L0 → L2 已验证”。

## 性能验收与 Marin 复核

对于上述明确修正以外的纯性能调整，固定同一 L0、原始参考 Pool、真实 eval manifest、Marin commit、profile、MinHash/LSH seed、代表顺序及 DF 样本。比较 worker 数、读批、文件布局或内核实现时，保留/排除 ID 集、原因、正文内容哈希和去污命中必须一致。配置或逻辑分区变化须记录新版本；参数一致还需要检查实际行为一致。

每阶段记录耗时、输入/输出字节与记录数、吞吐、p50/p95/p99 任务时长、最大 RSS、OOM、读写带宽、元数据操作、spill 字节、打开文件数、重试和尾任务。吞吐明确用 documents/s 或输入字节/s；测试数据、缓存冷热状态、资源和测量范围一并记录。单算子的改善不能当作整条 pipeline 的加速比。

先跑边界样本与失败注入，再跑单节点 1/2/4/8 worker，看到 I/O、内存或尾任务限制后再扩节点。关闭验收、降低去污范围、改变 MinHash 参数、随机替换 DF 样本或丢弃失败分片，都不是性能优化。

0.12 的Linux CPU索引检查为左右各100万身份写入两组、精确关联、重复拒绝和单行hash漂移检测；页缓存显式设为1024 KiB，临时数据库约40.87 MiB，整项7.324秒，进程历史峰值RSS增量0 KiB。后者表示未超过该进程已有峰值，不是“零内存”或端到端RSS上限。该检查只测校验索引；真实NeMo有界管线与故障恢复另有16项检查，仍没有TB、多节点或GPU吞吐结论。

## Infra 贡献路线

README 的贡献 infra 入口指向本页；提交时明确改的是文件规划/Reader 批次、NeMo Stage 资源、join/索引、不可变提交，还是下述实验队列。先保存同一冻结输入的基线，再改一个瓶颈；交付代码、完整参数、资源/吞吐/RSS/尾延迟、失败恢复证据，以及正文、保留/排除集合、原因和 DF 样本的前后差异。真实语义差异走方法验收，不能混在“纯性能”结论中。

`validation-plan --kind infrastructure` 只列工程检查。L0–L2 的工程实测与差异报告在仓库外提交，并引用实际输入/输出与配置指纹；当前 `validation_protocol/validation_result` 的通过签发仍针对有固定 eval 的 L3/L4 模型方法实验，工程报告的自动签发尚未接线。纯 CPU 参数/分片验证无需虚构 Base checkpoint 或 token budget，也不授予数据升级或训练资格。

格式和来源支持是两个独立轴：能解开 JSONL 压缩包不等于已经完成来源转换。批量增加 worker 前，先检查单个来源是否需要多个 Marin 逻辑分片、最长单行/解码体积、并发 writer、spill 与全局验收的峰值内存。当前多分片/分布式 join 尚未接通，不能靠放大记录预算或逐文件独立发布绕过。

## 独立 Proxy 队列接口

L3/训练执行不属于本轮 L0–L2 验收。`proxy_dispatch.dispatch_trials` 仅提供已有 Ray 集群上的薄调度 API：每个 slot 领取一个 trial，在同一 slot 内连续执行 train→evaluate，结果持久化后再取下一项；不用等待全体训练结束。Ray 负责跨节点资源放置，不额外复制一套集群调度器。

0.9.0 已在真实 Ray 的 CPU 合成任务验证独立完成/失败、无资源时排队超时，以及报告落盘失败时停止且不关闭共享集群。没有运行实际训练、多节点或 GPU；完整验证范围见 [MARIN_ALIGNMENT.md](MARIN_ALIGNMENT.md#090-的实际验证范围)。

`trial_id` 是冻结候选的唯一字符串，`execute(trial)` 是训练/评测 Adapter，`on_result(report)` 必须先通过产物接口保存 Parquet 报告；回调失败立即停止派发。完整资源/超时建议值在[阶段④ JSON](configs/stages/04-tokenize-mix.json)，定义见[阶段④参数](parameters/04-tokenize-mix.md)。`workers` 是同时预约的 slot 数；`gpus_per_worker=1` 预约整卡，0 仅供 CPU 验证；`queue_timeout_s` 从 slot 提交资源预约起计，`trial_timeout_s` 从实际开始该 trial 起计，不是全项目阶段截止时间。

Actor 失败/超时单独记录，有限重建空闲 slot，不自动把失败 trial 换 seed 重跑。重启 coordinator 前由调用者读取已持久化报告并选择未完成的冻结 trial；此 API 不提供调度 journal 或跨进程自动恢复。只销毁本次创建的 actor，不关闭共享 Ray 集群。

真实 Megatron/评测命令尚未接入此 API。外部进程必须有独立进程组、终止/检查点监督和孤儿进程清理证据后才能接入；仅杀 Ray actor 不是外部 GPU 进程已经释放的证明。验收需覆盖快慢 trial 独立完成、排队超时、进程失败、持久化失败和 coordinator 恢复，再做真实单卡/多节点验证。CPU callback 检查不能代替训练调度验收。
