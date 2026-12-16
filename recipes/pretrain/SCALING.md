# NeMo 原生 L0–L2：资源、分片与规模验收

> **[第七版双入口](PIPELINES.md)**　[单域 Test](curator_pretrain/orchestration/domain_test/README.md) · [全局 Product](curator_pretrain/orchestration/product/README.md) · [验收](STREAMING_MATRIX.md)

**当前预算仍生效**　按行数、构造后 UTF-8 字节、单条峰值、行组、边和特征展开限流。保留有界缓存、按需溢写与重放。单卡 h02 和 c02 可选，详见[候选实现](curator_pretrain/streaming/candidates.py)。多卡或超出候选窗口回原生路径，须核对 fallback 事件。未做 40 TB 外推。

下文标为「旧图」的内容仅供历史回放。新任务按第七版模板执行。

> 主模板启用分片、受限预取和阶段级资源排队。分片版和兼容版必须分开计时。一次运行中分别核对分支等待、计算、写入与审计。 [接入与验收](L0_L2.md)

当前以原生 NeMo 执行器、GPU MD5/MinHash/LSH/CC 为主；CPU 负责读取/来源构造/规则、追踪、紧凑 ID 索引及提交。Fuzzy 不再搬到 CPU 做 Marin 签名/containment。GPU 直读冻结 Parquet 的 text＋业务ID，关联紧凑数字ID后直接运行原生算子；不把整篇正文装进 SQLite JSON 再重写签名输入。

## 容量上限怎样选择

运行 `curator-pretrain scale-plan --config run.json --profile-rows-per-file -1`。0 仅读 Parquet 页脚，正整数表示每文件前 N 行，−1 为已支持格式的全量扫描。查看每个来源原始单条字节、直接映射正文字节与字符数、物理文件和 row group 的分位数与最大值。前缀样本不能证明长尾上限。题答、代码仓库和轨迹还要在构造正文后测 L1 的 UTF-8 长度。

`--corpus-bytes` 指目标原始字节，默认 40 万亿。单条记录需同时满足 Reader 的 `max_record_bytes` 与工作批预算，整文件解码上限由 `max_decoded_bytes` 控制。行过大时单独审核来源预算，保留文档和特征边界。原文件大、单条小时优先拆 row group。预留运行时和队列后，填写 `--host-bytes`、同时读的 `--workers` 和实测峰值/解码字节倍数 `--host-peak-factor`。GPU 侧使用 `--device-free-bytes`（扣除常驻 Bloom、DF 和其他流后）与 `--device-peak-factor`。缺实测倍数时容量保持未知。

`raw_task_bytes` 控制同一原件相邻 row group 合批预算。`compact_work_bytes` 是小 CPU 任务复用本地 NeMo Stage 生命周期的阈值。两者单位为字节。改变实际工作窗口后核对稳定记录 ID、逻辑来源、分片布局和 DF 顺序。提高 `batch_bytes`、`feature_chunk_rows` 或并发时同时测单卡峰值显存、共享盘吞吐、等待时间及完整决定摘要。

实验参数 `execution.compact_gpu_work_bytes` 的单位是同一批输入分片的物理字节，默认 `0`。设正值时，小于或等于阈值且显式声明支持的共享 MD5 变换可使用 Ray GPU worker，内部执行相同的 NeMo Stage 和逐文件提交。每个 worker 请求一张完整 GPU，一张卡独自完成每个分片。开启前用同一原件比较 MD5、代表、标签、边界和整链耗时。去污的 UTF-8 与显存预算另行设置。

## 粒度与预算

**旧图**　逻辑来源、原始文件、读取批、GPU任务、Normalize布局分区和产物分片是不同粒度。源内 Exact 覆盖完整来源，Global Exact 覆盖冻结候选＋参考的全部域，重分片不能缩成文件内比较。Normalize 最终按内容ID/trace排序；DF 固定该布局的文件顺序与前缀行。

`execution.data_mode=bounded` 保留明确总记录/字节上限；`partitioned` 允许显式取消总准入配额，但不取消每批/每记录/磁盘配额。`parquet_batch_rows` 是每读批行数；`batch_decoded_bytes` 是解码/投影批预算；`partition_shard_rows` 是跟踪表目标行数。Native输入额外按投影 Parquet footer 估算分任务，实际 GPU 内存投影超预算明确失败，估算不构成显存保证；长记录必须单独核验，不截断。

`sort_buffer_bytes`、`sort_merge_fan_in` 和 `spill_quota_bytes` 分别限定外部排序内存、归并同时打开流数和 scratch磁盘字节。GPU去污的 `batch_bytes`、`feature_chunk_rows`、`max_batch_features`、`max_evidence_hashes` 分别限制文本批、特征处理块、全批特征数和因果证据行数；不是删除阈值。定义与默认来源见 [阶段②参数](parameters/02-clean-dedup-decontam.md)。

`execution.native_shuffle_pool_bytes` 设定每个 NeMo shuffle worker 的 RMM 初始池字节数。`0` 保留 NeMo 的自动估算，正整数按 256 字节对齐。多个作业共享 GPU 时要为其他 Actor 和 CUDA 上下文预留显存。LSH、代表选择、分布式 Exact 和两次去污 DF 聚合使用同一设置。自动预算在共享卡上碰到 CUDA 初始显存分配失败时，会以 512 MiB 重试一次，显式预算保持原值。RMM 分配仍可增长，整体显存峰值需另测。

## 六域协调与调度

**旧图**　六域共用 DAG、Ray/Xenna 和任务恢复。`automation.max_ready_nodes` 控制协调器同时执行的就绪节点数，分片版为 3，有界版为 1。每个 worker 请求的资源由原生 Stage 或 Workflow 指定。`exact_first` 使用全局 Exact 的选择结果。实验政策 `independent` 在 Domain 清洗后分别求全局 Exact、源内 Exact 后的域内 Fuzzy、以及独立去污属性。域内 Fuzzy 的输入是正式 L1，三路属性在最终决定时汇合。调度时仍受原生工作流与显存资源约束。跨域代表、保护范围、热键、大连通分量、spill 与卡间通信分别验收。

DF 采样绑定完整的 Normalize 祖先、原有逻辑分片顺序和各片前缀。重分片后需重新比较样本与判定。`automation.gpu_eval_material` 在有界版为 separate，分片版为 same_run。实验值 `same_run` 允许同次运行中使用相同实际 Eval 文件、参考验证政策、去污政策、读取批行数和有序 DF 来源的保护组复用已核验的 Bloom 与 DF 资产。每个域仍须提供自身封存授权，独立提交标签、决定和验收证据。多域共享一张卡时按现有资源调度排队。

## 数据与恢复

数据、缓存、日志、scratch与报告默认个人shared；fastshared只放有高频热读依据的具体任务数据。team/Data默认只读。每文件写临时片段、完整通道回执与哈希，正式发布仍校验业务ID、来源定位、保留/排除决定及lineage；GPU内部ID不能替代trace ID。已封存L0通过固定引用复用。

共享盘上的SQLite是单生产者的磁盘索引，非worker共享数据库；CPU协调成本和共享盘读写仍可能是瓶颈。当前不能承诺几十T已达到最佳吞吐。记录各阶段 wall time、输入/输出字节和行数、GPU忙时、峰值显存/RSS、shuffle/spill、索引/哈希I/O，先用真实分布小规模到多节点递增，再比较优化结果的完整选择集合和来源关系。

## 单卡与双卡怎样验收

固定同一份 L0、来源优先级、逻辑分片、DF 样本和 Eval 摘要。先在同一双卡节点交替执行单卡与双卡，再单列两个作业同时运行的表现。记录卡号、每卡实际处理的行数和 UTF-8 字节、最后完成时间差、CPU 配额及同节点其他负载。分别计驻留 GPU 算子、构建 DF、从 L0 到提交的墙钟和分配 GPU·小时。驱动核秒和设备流时间各自单列。

小样本先核对逐 ID 决定、父引用和逐文件标签。测吞吐时按来源划分开发集与独立留出集，在每个规模同时记录原文件数、物理字节、构造后长度分布和可分给各卡的逻辑任务数。使用同一快照交错重复，分别记录冷启动、主入口墙钟及等待。单次配对只支持该批观察值。在双卡开发机仅启用一张卡的测试中，平台仍为整台作业保留两张卡。

独立诊断图中的 Fuzzy 与去污可分别就绪。当前原生执行器在每次分布式调用返回时断开该进程的 Ray，会话锁会串行化同一驱动的这些调用。一个阶段仍可分配两张卡。判断是否值得独立驱动或动态领取时，需对照串行、固定分卡和有界动态分配，逐 ID 核对签名或 DF、保留与排除、代表、标签及血缘。

长期运行若出现 GPU 空闲与 CPU 压力同时升高，按对应作业和 Ray 会话对照活动 actor、进程存活、线程数、结束原因及队列等待。另用隔离的短作业检查正常结束、空分支和故障恢复。Build 合流只读取判定所需的路线以及排序和身份键，原生 ID 映射保持 `(file,row)` 唯一。扩大数据规模前同时测映射临时空间、最大分区和相同父产物的实测读取量。

## Infra 贡献与验收

贡献者提交可复现瓶颈、工程参数、改前后同输入的等价结果、内存/磁盘上界、失败/恢复与完整分片证据。至少覆盖空文件/空属性、大文档、热键、重复ID、预算耗尽、worker故障、漏片/错序/篡改、并发提交与共享盘故障。原生实际GPU/NeMo、完整L2、TB吞吐和新锁镜像分别验收；静态或主机向量通过不能替代。

## 独立 Proxy 队列接口

L3/CLIMB后续仍复用 `infra/proxy_dispatch.py`：trial独立资源、排队与状态；空闲单卡队列不因整个阶段批次未结束而人为阻塞。真实训练/评测后端与多节点恢复另验，本轮不扩展L4。主README仅链接入口，调度细节集中在这里。

<details>
<summary>历史版本记录（不代表当前默认政策或验收）</summary>

# L0 → L2 的分片、资源与吞吐

先运行 `python -m curator_pretrain scale-plan --config /absolute/path/main.json`，再运行对应停止点的 `preflight`。前者统计所有原文件的物理字节数；Parquet 额外只读 footer，报告编码未压缩体积、行数和 row group。非 Parquet 不解码，其记录数、解码体积和 row group 指标为 `null`，不能当作零；JSONL 的记录预算由后续 `preflight` 有界扫描。格式适配阻塞项适用于 normalize 及之后，不阻止原格式 L0 封存。规划不启动作业，不授予复用或入池资格。

产物依赖、跨 run 缓存、单 coordinator 所有权、有限重试、完整分片恢复及已下载 L0 的零复制接入见 [AUTOMATION.md](AUTOMATION.md)。默认 `automation.max_ready_nodes=1`，与 NeMo worker 并发分开；提高并发仍需对应执行器/共享存储验收。零复制保留 SHA 复核 I/O，并未解除本页的逻辑分区、大簇和数据量限制。

`--footer-workers` 是并发文件元数据读取线程数，整数 1–32，默认 4。共享盘先从少量并发开始，按元数据延迟调整。待处理 future 最多为 `2 × footer_workers`，不会一次提交所有文件。`--file-details` 是每来源按路径排序保留的文件明细数，范围 0–1000，默认 32；明细省略不影响完整物理字节数或已知 Parquet 指标的汇总。原配置的文件清单仍驻留内存，规划器不替代外部输入 manifest。

**默认仍是有总量保护的 `bounded` 路线；`partitioned` 是已接线、待真实 GPU/规模验收的工程路线。** 在 `stage_parameters.normalize` 选择 [01-normalize-partitioned.json](configs/stages/01-normalize-partitioned.json)，一起选择 frame、原 row-group 任务、磁盘索引、固定逻辑分区和文件关联。该文件取消项目总量配额，普通 Parquet/JSONL 按批读取，保留单记录预算。参数定义和失败行为见[阶段①参数](parameters/01-normalize.md)。不能只增大 bounded 上限，就称为可扩展；也不能逐文件独立 dedup 后拼成 L2。

## 三种粒度分别控制什么

| 粒度 | 定义、用途与当前实现 |
| --- | --- |
| **旧图** Marin 逻辑分区 | 同一来源的 normalize 输出布局。固定版本按原始文件总体积计算 `max(1, total_bytes // target_partition_bytes)`，其中默认 `target_partition_bytes=268435456` 字节；按内容 ID 分组、排序并执行来源内 exact。它影响后续 DF 的 shard/row 前缀采样，不能为了多占 CPU 改变。 |
| 执行任务 | bounded 按完整文件；partitioned 将原始 Parquet row group 交给 NeMo 子任务，保留原 file/group/row locator。压缩或容器输入仍按完整原件顺序消费，不为每批反复解压。按工作量从大到小提交，输出按预声明顺序采纳；任务完成先后不决定 DF 布局。 |
| 读批与 frame | 原生 `ParquetReaderStage.iter_file_batches` 控制行批，frame 另查解码字节预算。worker 内部串联既有 Modify/Score/Filter 等组件；一个任务所有 frame 成功并写齐必需 channel 后才有完整 receipt。frame 不单独进入 NeMo 调度器。 |


L0 是不可变原件。若确需重写文件布局，创建派生版本并保存原文件、row group、row index 的映射，不覆盖已有 L0。已有 L1 的 normalized shard/row 顺序也不能任意重排；Marin 的 common-feature DF 使用冻结布局下的每来源前缀，而不是随机抽样或按内容哈希选样。

Parquet footer 的 `total_uncompressed_size` 是列编码未压缩字节数，不是 Python 对象、Arrow buffers 或 worker 的真实 RSS。高压缩率、长正文、嵌套列、超大单行和单个超大 row group 都要单独检查。每批 1024 行不能保证每批小于某个字节数。

## 当前接线、NeMo 复用与 Marin 差异

| 环节 | 原生复用与项目补充 | 当前边界 |
| --- | --- | --- |
| **旧图** 来源接入/正文构造 | NeMo Reader、Modify 多输入、Score、Filter、Writer；具名来源函数和 profile 定义 Marin 分支。原字段定位先于转换，正文构造先于非空/内容 ID/源内 exact。 | 不支持的来源继续列在[来源对照](MARIN_SOURCE_INVENTORY.md)；仅支持一个开关不等于完整来源政策通过。 |
| 分区与排序 | NeMo 文件任务、原生 Arrow reader/writer；缺少的稳定 iterator 由外部 run/多轮 merge 薄层提供。P 和 router 逐字对照固定 Marin 的 `shard_keys`。正文与原始 JSON 使用 Arrow `large_string`。 | 当前每来源一个排序 worker，支持多 P；merge 依据实际最大行宽和同时打开的 run 数控制读批，避免把整个 row group 当单行宽度退化为逐行读取。未实现分布式 shuffle sort；不能把有界内存实现当作 TB 吞吐结论。原生内存中排序与新外部排序是两条明确路线。 |
| Exact | 原生 `ExactDeduplicationWorkflow` 的预计算 XXH3/排名接口。partitioned 仅传键和排名；occurrence → 来源/正文分片的映射留在 attempt 的磁盘索引。 | 两次 Exact 范围不同；全局优先级是来源、normalized shard/row。源内 trace tie 是项目确定性补充，上游同 ID tie 未承诺全环境一致。 |
| Fuzzy | 复用原生 NeMo MinHash/LSH 生命周期、shuffle 与 connected components，实际特征内核为 pinned dupekit；按完整簇调用 Marin containment。 | 超出已支持簇上限仍失败，不当 singleton；原生 shuffle/显存配置仍由 NeMo 管理，GPU/大簇需实测。 |
| 属性关联 | 属性按每个输入正文文件写 Parquet，manifest 绑定正文路径、SHA 和行数；worker 仅打开本片属性，按 trace ID/行位逐批关联。空正文片也需完成证据。 | **Marin 为稀疏 `{id, dup_doc=true}`；本版为 dense occurrence 属性过渡**，多保存负例和原因。它与标签文件分开。尚未宣称实现 upstream 稀疏物理格式。 |
| DF/去污 | 固定清洗前 normalized shard/row 前缀，空文档占位置。partitioned 使用磁盘计数器、逐源 drop 文件；只读 Bloom 复用。eval 特征由 NeMo reader/writer 流式写出。 | Bloom、单文档特征和当前来源 drop set 仍驻留内存；需要真实长文档/多源和正式 Eval 证据。不能用已清洗/去重正文重抽 DF。 |
| 追踪/恢复 | 同一提交器、磁盘身份索引、完整 channel、SHA、逐文件标签及 lineage。先固定全部任务，再分窗口提交；缺 channel、重复/错 task、篡改顺序均拒绝。lineage 逐批写成 channel 级 Parquet，避免每个小批都创建文件。 | 文件清单/任务计划仍在 coordinator；不能声称无限文件数。完整 SHA 前后复查保留，会产生可测量的重复 I/O。worker 中途失败将已观察前缀另存 attempt 的 `incomplete/` Parquet 与失败说明，不签发完成 receipt；全量数据仍回到 L0 重放，不能将前缀当完整 L1 或缓存命中。保留失败若遇磁盘/类型错误，内部 IPC spool 继续保存并明确标记，仍不发布。 |

NeMo 已有读取、执行、过滤、写出和去重分组框架，没有另造一套。项目只补固定语义差异、外部有序 iterator、有限 frame 桥接及产物契约。frame 容器转发内层 CPU `setup_on_node/setup/teardown`，CPU 请求取顺序组件最大值；GPU 组件必须独立预约原生 Stage。worker 数/runtime_env 等部署设置应配置在外层 Stage，不能假设内层设置自动合并。

[阶段①文件](configs/stages/01-normalize-partitioned.json)保存 data_mode、frame/sort 字节、merge fan-in、scratch 预算与任务窗口；逐项定义、范围、默认及影响见[参数页](parameters/01-normalize.md)。这不修改 Marin 256MiB 逻辑分区、128 空白、MinHash/containment 或 DF 阈值。压缩及容器输入仍按原件执行累计解码预算；普通 Parquet 的 row-group 任务仍需完整重放 locator 并通过发布校验。partitioned 的正文/证据验收批数再受 frame 字节与已声明 max_record_bytes 推导的行批约束；提高单原件总解码预算不会顺带放大验证批。压缩 Parquet 为读取 footer 始终使用可寻址磁盘暂存，不在无缓存路径时回退到整文件 BytesIO。

`scale-plan` 报告所选 data_mode、原件体积、原 row-group 数、逻辑 P 和工程设置；它不启动作业或授予规模资格。`verification_io` 分列实际哈希字节、跨操作复用字节及强制复核次数。评估性能时，用相同输入、资源和准入条件计时到最后一次清单提交；缓存命中率与端到端加速分别报告。任务 scratch 不等于全运行磁盘配额，原生 GPU shuffle 临时文件仍须单独预算。不要关闭 SHA、排除表或逐文件标签换取速度。

## Normalize 的兼容性修正

0.7.1 的 raw Parquet normalize 按固定 Marin/Zephyr Reader 读取全部物理列，包括 Pandas 元数据标成索引的列。旧路径经过 `pd.concat(ignore_index=True)` 会丢掉这些索引列；这不是应当保留的 Marin 规则。新批读与 pinned `iter_parquet_row_groups` 的实际记录值对照，普通列同时与旧 Reader 对照。`bare/drop_fields` 等 profile 仍决定后续字段映射；原始 L0 不改写。

项目 Stage 与 Parquet 写出的交接还会移除 schema 中的 `pandas` 解释元数据，保留全部物理字段、值与其他 schema metadata。Pandas 2.2 的 `list<...>[pyarrow]` 等 dtype 元数据不能可靠地再次解析；只换读批仍会让 `data_types`、嵌套属性或空批次在后续转换时报错。该适配限定在项目 Stage，不改变 NeMo `DocumentBatch` 的全局接口。

这属于明确的兼容性修正，不能写成所有输入都与旧版本相同。若既有 L1 经旧路径丢失索引列，从同一冻结 L0 用新代码创建新 L1；旧产物保持原件，不把旧结果改标新版本。之后仍按完整的 dedup/decontam、L3 和训练验收边界推进。

## CPU 与 GPU 的执行边界

CPU 承担接入、Parquet 解码、规则处理和 DF 等工作。当前主线复用 NeMo GPU exact/fuzzy 组件；只要来源 profile 的 `normalize.dedup_mode=exact`，即使停止在 normalize/clean，也需要 CUDA exact 环境，`preflight` 会检查。CPU 核数不能替代 GPU 显存、shuffle 或 connected-components 的资源。不能为了让 CPU 检查通过而把来源改成 `marin_no_local_exact`；该 profile 是版本化处理策略，只在来源政策允许时使用。

Arrow 前缀与 band 键只减少 CPU 中间对象；dupekit、主机到 GPU 传输、GPU shuffle 和最终核验仍需分别测量。一个 CPU 算子的加速比不是 GPU 或整条管线的加速比。

## 多核调度与存储

预检不应先串行解压整份 TB 来源。阶段① `execution.preflight_sample_records_per_file` 默认128条，限制迭代原件的前缀探测；触及上限后明确 `rows_exact=false`，剩余文件/记录的检查延迟到正式 Reader。Parquet footer 的已知行数与探测下界分开解释。该参数只控制预检开销，不允许截断正式数据、跳过其验证或提前发布 L1。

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

L0–L2以固定Marin处理行为为准，运行库按NeMo接口和实测兼容性选择；当前联合锁保留已验收的Pandas2.2.2、Ray2.55.1和RAPIDS26.6。通用库不再逐项复制Marin workspace；具体语义依赖、兼容范围与GPU绑定差异见[联合环境](ENVIRONMENT.md)及其实际基线文件；不要同步根 `all` 推理环境后无约束追加安装。依赖解析、NeMo worker、原生去重和设备/ABI 分别验收，不以 CPU 检查替代 GPU。

根依赖显式声明原生文本工具所需的 `regex` 和 Pipeline 所需的 `tqdm`。预检不仅判断包可发现，还导入实际选用的执行后端；缺依赖在处理之前报错，不等 worker 运行后才发现。

Xenna 监控依赖 Ray State API，需要 `ray[default]` 及可用的 dashboard 服务。直接 `ray.init(include_dashboard=False)` 会让 State API 查询失败；NeMo `RayClient.include_dashboard` 只控制 Prometheus/Grafana 发现，dashboard 由原生启动函数建立。固定 Xenna 0.2.0 查询最多 40000 行，而 Ray 默认 API 上限可能仅 10000。`execution.ray_state_api_limit` 为正整数且至少 **40000**，默认 **40000 行**；主线在创建自有 head 前设置 `RAY_MAX_LIMIT_FROM_API_SERVER`、`RAY_MAX_LIMIT_FROM_DATA_SOURCE`，然后用无匹配 actor 的只读查询验证 State API。显式环境值低于配置则拒绝。连接现有集群时，必须由其 owner 在服务启动前设置同等上限；本项目不会重启共享集群。这个兼容设置不改变 Marin 的文本或筛选规则。

Ray 的 session/socket 路径还受 Linux Unix socket 路径长度上限约束；很长的个人产物路径可能使 dashboard 启动失败。`RAY_TMPDIR` 是 Ray 默认临时目录的父路径，显式 `temp_dir` 是本次 head 的临时根；二者应使用本任务独占的短路径。必要时把仅运行期间使用的 socket 放在节点本地短目录，运行日志与检查证据归档回个人 shared，退出时只清理本任务的服务与临时目录。正文、快照、模型与恢复状态仍按持久化目录规则保存。

## 生产规模验收仍需什么

新 partitioned 路线已接线，验收不能只看能 import 或配置可加载。需在同一最终源码上完成：实际 Linux NeMo 来源构造/读写/错误通道；真实 GPU Exact/MinHash/LSH/CC/containment/选择；多 P、空片与恢复；与固定 Marin 的保留/删除集合、代表、正文和 DF 样本对照；代表性真实来源及共享盘规模/故障测试。

记录各阶段 wall time、输入/输出/校验 I/O、shuffle 和 spill 字节、峰值 RSS/显存、临时磁盘、共享盘元数据延迟、task/writer 数和失败重算量。当前单来源排序/磁盘索引、dense 属性、完整 SHA 与原生 GPU 参数可能成为下一步瓶颈。未取得对应证据前，不写“TB 级 L0 → L2 已验证”；缺正式 Pool/Eval 继续停在 L1。

## 性能验收与 Marin 复核

对于上述明确修正以外的纯性能调整，固定同一 L0、原始参考 Pool、真实 eval manifest、Marin commit、profile、MinHash/LSH seed、代表顺序及 DF 样本。比较 worker 数、读批、文件布局或内核实现时，保留/排除 ID 集、原因、正文内容哈希和去污命中必须一致。配置或逻辑分区变化须记录新版本；参数一致还需要检查实际行为一致。

每阶段记录耗时、输入/输出字节与记录数、吞吐、p50/p95/p99 任务时长、最大 RSS、OOM、读写带宽、元数据操作、spill 字节、打开文件数、重试和尾任务。吞吐明确用 documents/s 或输入字节/s；测试数据、缓存冷热状态、资源和测量范围一并记录。单算子的改善不能当作整条 pipeline 的加速比。

先跑边界样本与失败注入，再跑单节点 1/2/4/8 worker，看到 I/O、内存或尾任务限制后再扩节点。关闭验收、降低去污范围、改变 MinHash 参数、随机替换 DF 样本或丢弃失败分片，都不是性能优化。

0.12 的Linux CPU索引检查为左右各100万身份写入两组、精确关联、重复拒绝和单行hash漂移检测；页缓存显式设为1024 KiB，临时数据库约40.87 MiB，整项7.324秒，进程历史峰值RSS增量0 KiB。后者表示未超过该进程已有峰值，不是“零内存”或端到端RSS上限。该检查只测校验索引；真实NeMo有界管线与故障恢复另有16项检查，仍没有TB、多节点或GPU吞吐结论。

## Infra 贡献路线

README 的贡献 infra 入口指向本页；提交时明确改的是文件规划/Reader 批次、NeMo Stage 资源、join/索引、不可变提交，还是下述实验队列。先保存同一冻结输入的基线，再改一个瓶颈；交付代码、完整参数、资源/吞吐/RSS/尾延迟、失败恢复证据，以及正文、保留/排除集合、原因和 DF 样本的前后差异。真实语义差异走方法验收，不能混在“纯性能”结论中。

`validation-plan --kind infrastructure` 只列工程检查。L0–L2 的工程实测与差异报告在仓库外提交，并引用实际输入/输出与配置指纹；当前 `validation_protocol/validation_result` 的通过签发仍针对有固定 eval 的 L3/L4 模型方法实验，工程报告的自动签发尚未接线。纯 CPU 参数/分片验证无需虚构 Base checkpoint 或 token budget，也不授予数据升级或训练资格。

格式和来源支持是两个独立轴：能解开 JSONL 压缩包不等于已经完成来源转换。批量增加 worker 前，先检查单个来源是否需要多个 Marin 逻辑分片、最长单行/解码体积、并发 writer、spill 与全局验收的峰值内存。partitioned 已接通多片和文件关联；分布式排序及目标规模尚未验收，不能靠放大记录预算或逐文件独立发布绕过。

## 独立 Proxy 队列接口

L3/训练执行不属于本轮 L0–L2 验收。`proxy_dispatch.dispatch_trials` 仅提供已有 Ray 集群上的薄调度 API：每个 slot 领取一个 trial，在同一 slot 内连续执行 train→evaluate，结果持久化后再取下一项；不用等待全体训练结束。Ray 负责跨节点资源放置，不额外复制一套集群调度器。

0.9.0 已在真实 Ray 的 CPU 合成任务验证独立完成/失败、无资源时排队超时，以及报告落盘失败时停止且不关闭共享集群。没有运行实际训练、多节点或 GPU；完整验证范围见 [MARIN_ALIGNMENT.md](MARIN_ALIGNMENT.md#090-的实际验证范围)。

`trial_id` 是冻结候选的唯一字符串，`execute(trial)` 是训练/评测 Adapter，`on_result(report)` 必须先通过产物接口保存 Parquet 报告；回调失败立即停止派发。完整资源/超时建议值在[阶段④ JSON](configs/stages/04-tokenize-mix.json)，定义见[阶段④参数](parameters/04-tokenize-mix.md)。`workers` 是同时预约的 slot 数；`gpus_per_worker=1` 预约整卡，0 仅供 CPU 验证；`queue_timeout_s` 从 slot 提交资源预约起计，`trial_timeout_s` 从实际开始该 trial 起计，不是全项目阶段截止时间。

Actor 失败/超时单独记录，有限重建空闲 slot，不自动把失败 trial 换 seed 重跑。重启 coordinator 前由调用者读取已持久化报告并选择未完成的冻结 trial；此 API 不提供调度 journal 或跨进程自动恢复。只销毁本次创建的 actor，不关闭共享 Ray 集群。

真实 Megatron/评测命令尚未接入此 API。外部进程必须有独立进程组、终止/检查点监督和孤儿进程清理证据后才能接入；仅杀 Ray actor 不是外部 GPU 进程已经释放的证明。验收需覆盖快慢 trial 独立完成、排队超时、进程失败、持久化失败和 coordinator 恢复，再做真实单卡/多节点验证。CPU callback 检查不能代替训练调度验收。

</details>

## 单卡的小来源合批

使用主模板时，只有 compact_gpu_safe 的原生变换可合并派发，目前是共享 MD5。按 Stage 类型、内部组件类型、CPU 申请及字节上限分组。每批最多 8 个请求，累计输入不超过 compact_gpu_work_bytes，等候伙伴最多 3 ms。前两项限制在途对象与输入体积，短超时确保单个来源和尾批也能推进。计时不包括后续排队。在 native_compact_group 事件核对实际请求数和收集时间。

各请求各自执行 Stage、写入分片并独立提交。合并的是任务派发，不能据此宣称多个来源只用了一次 CUDA kernel。CPU 解码、文件写出和设备资源分别排队。CPU 侧大流水线采用独立子进程，驱动连接与 Actor 组由调用方按运行范围管理。实际吞吐和并发度以同一输入的 trace 为准。
