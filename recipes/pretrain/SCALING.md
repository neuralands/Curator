# L0 → L2 执行、资源与性能验收

[运行入口](PIPELINES.md) · [语义参数](PARAMETERS.md) · [执行参数源](configs/execution/streaming.json) · [验收表](V7_CHECKLIST.md)

## 怎样选择 DuckDB 或 cuDF

**Domain Test 和 Product 均默认使用 DuckDB**（`candidate_backend=duckdb`）。在个人配置顶层写 `"candidate_backend": "cudf"` 可做诊断对照。数据量增大时，cuDF 可能凭并行归约和批量关联获得优势，实际收益取决于显存、传输成本和算子覆盖。 目前没有足够的规模压力数据确定切换点，不按总容量自动切换。Product 正式发布只接受 DuckDB。

| 情况 | 当前行为 | 开发者应记录什么 |
| --- | --- | --- |
| 两套默认入口 | DuckDB 处理窄键编号、代表映射、DF 归约和合流等关系运算。符合条件的窄键可交 Ray 分区 | CPU 核秒、峰值 RSS、扫描、溢写和结果校验耗时 |
| 显式 cuDF 对照 | 对部分编号、映射、DF 和合流投票使用 GPU，保留 SQL 校验与其他共享步骤 | 每个实际派发算子、主机和显卡传输、显存、等待及回退 |
| 窗口外 | [选择器](curator_pretrain/streaming/candidates.py) 仅在 1 个 GPU worker 且算子输入为 1–10,000 行时启用常规候选。两个 DF 归约检查分别上限 1,000,000 行。超出对应窗口走 DuckDB，公共常驻 LSH 超窗走 NeMo Stage | 查询 `candidate_fallback` 的 backend、rows、limit、gpu_workers 和 fallback。分区路径可在进入选择器前完成 |
| 请求过大 | 单次候选请求的 Arrow 表超过 30 MiB 会报错，响应另有限额 | 不要把请求失败计作自动回退。调整前先按记录长度、特征数和编码后字节数评估 |

窗口针对每次算子输入，不能用全库文档数推断实际走了哪条路径。若大批量关联成为瓶颈，先在可容纳的批次里比较 cuDF，再独立研究扩大窗口。若反复在主机和显卡间搬运、热键膨胀或多卡回退抵消收益，继续使用 DuckDB。诊断结果不改变默认值。

## CPU 与 GPU 的执行边界

| 工作 | 执行位置和关键代码 |
| --- | --- |
| 读取、证书、来源构造、域处理 | [Source](curator_pretrain/streaming/source.py)、[域接口](curator_pretrain/registry/domain_hooks.py)。记录解码和清洗的 CPU 开销 |
| Exact | [GPU 批处理](curator_pretrain/streaming/device.py) 产生 MD5，[代表映射](curator_pretrain/streaming/rank.py) 复用 NeMo Exact 并独立检查版本冲突和代表顺序。内容版本指纹另存 |
| Fuzzy | [MinHash、LSH、边和连通分量](curator_pretrain/streaming/fuzzy.py) 使用 NeMo。两种后端共享常驻 LSH 快路径。随后 [CPU 直接核验](curator_pretrain/streaming/verification.py) 取回正文，按拟删成员的词三元组计算覆盖 |
| 去污 | [Product 去污](curator_pretrain/streaming/evaluation.py) 复用 CUDA 特征与 Mark，来源和全局 DF 归约单独量时。D0 抽样不删主线记录 |
| 合流与发布 | [join](curator_pretrain/streaming/join.py) 关联覆盖及候选并复核代表。[publication](curator_pretrain/streaming/publication.py) 校验签署、父引用、逻辑 L1 和实际 L2 文件 |

## 多核调度与存储

单卡 Product 诊断时，可以用 `CURATOR_P0_CPU_BUDGET=1 curator-pretrain run --config product.json --cache-mode off` 给流式 Worker 预留一个 Ray CPU。默认关闭。仅在新运行、`automation.cache_mode=off`、一个 GPU Worker 且原生 LSH 产生了分区时生效。常驻建边、恢复运行和正式发布走原路径。

[建边调度](curator_pretrain/streaming/fuzzy.py)先取 Ray CPU 总数和 `streaming.ray_cpus` 的较小值，再扣除流式槽位。当前可用 CPU 已扣除正在运行的 Actor，单独用于限制并发，避免二次扣减。12 核节点上配置 5 核、1 个流式槽时，单核建边 Actor 最多 4 个。可用量短暂为零时只申请 1 个并由原生执行器等待。总预算放不下 1 个时记录 `p0_edge_fallback` 并保留原有资源检查。`p0_edge_budget` 记录总量、预算、空闲快照和请求上限，实际数量以执行器日志为准。对照时同时核对边数、连通分量编号、代表和成对证据。

[共享配置](configs/pipelines/shared-v2.json) 覆盖基础执行文件的契约为 `logical-l1-v2`。以下是基础预算，单位为行、批、worker 数或字节换算值。改动写到个人 `streaming` 对象中。实际分配按环境和解析结果核对。

| 旋钮与基线 | 作用与调节 |
| --- | --- |
| `ray_cpus=5`、`gpu_workers=1` | Ray CPU 资源数须大于 GPU worker 数。增加 GPU 前先确认 CPU 供给和可用显存 |
| `reader_workers=1`、`transform_workers=2`、`writer_workers=1`、`commit_workers=1`、`reducer_workers=2` | 调整各队列服务能力，分别观察读等待、清洗、写出、提交和归约，避免把存储饱和误判为算力不足 |
| `prefetch_depth=2`、`ready_batches=2`、`ready_bytes=128 MiB`、`host_budget_bytes=4 GiB` | 限制预取和就绪数据。按解码后字节、最大单条、p99 长度和并发峰值估算，长记录不得静默截断 |
| `max_rows=8192`、`max_requests=8`、`coalesce_ms=3` | 限制行数、可合并请求和等待毫秒。小来源合批仍保留独立原位、路由和恢复边界 |
| `md5_bytes=32 MiB`、`minhash_bytes=16 MiB` | 两种工作批的字节预算。增长后复核显存高低水位 `gpu_high=0.8` 和 `gpu_low=0.6` |
| `writer_bytes=128 MiB`、`writer_target_bytes=256 MiB` | 写队列预算和目标文件大小。物理切片调整后复核逻辑顺序、DF 样本与父引用 |
| `memory_bytes=512 MiB`、`spill_bytes=4 GiB`、`free_reserve_bytes=1 GiB` | 主机缓存、溢写和剩余容量保护。真实临时写、回读、重放单独计量 |
| `reducer_memory_bytes=512 MiB`、`reducer_spill_bytes=8 GiB`、`join_partition_rows=250000`、`join_max_partitions=1024` | 归约内存、临时盘、每分区目标行数和分区上限。按最大分区及倾斜情况检查 |

普通 Product 的 `preflight` 和 `run` 会输出 `product_reducer_budget`。DuckDB 内存和临时盘额度按连接配置，驱动侧按 `reducer_workers` 个连接核算。临时盘检查使用 tracking 根目录下的 `runs` 所在文件系统，并计入 `free_reserve_bytes`。静态预检核对配置预算，完整预检同时检查当前节点的容器内存限额和可用盘空间。Ray 分区任务使用同样的单连接上限，报告中的驱动预算不代表整个集群的总用量。

### Global Fuzzy 的多核核验

`CURATOR_P0_FUZZY_POOL=1 curator-pretrain run --config product.json --cache-mode off` 对独立候选簇并行调用[原核验器](curator_pretrain/streaming/verification.py)。默认关闭。仅对全局 DuckDB 候选、新启动的 Product 诊断、开启审计且 `automation.cache_mode=off` 的首次核验生效。合流后的复核仍走原路径。

[调度器](curator_pretrain/infra/fuzzy_pool.py)只在本次初次核验中复用正文块。冻结读者按 Arrow 缓冲区计量，常规 Product 读者只缓存核验所需的四个标量字段，按实际对象大小计入预算。超出预算或字段不可计量时，只复用当前解码块。按记录位置核对 ID 和正文版本，串行回退也复用同一读者。各簇内部仍按 `numeric_id` 顺序处理，主进程按提交顺序归并，核对每个任务两份临时文件的归属、行数和内容摘要，校验合并后的行数与记录覆盖。

仅在单卡、单 GPU Worker 的诊断中启用。进程上限取 CPU、剩余主机内存、文件数、在途请求和就绪批次的最小值，最多 6 个。默认 5 CPU 和 4 GiB 主机预算不足以启动两个核验进程。在有相应配额的节点，可在个人配置的 `streaming` 下设置 `ray_cpus=12`、`host_budget_bytes=8589934592`、`ready_batches=5`，其他预算沿用模板，用 `--cache-mode off` 启动。该示例在标准窗口下可容纳 4 个核验进程，仍受容器和实际批次约束。

查看 `p0_fuzzy_fallback` 的 `reason` 和资源限制，区分不适用、资源不足、已有核验池或超大簇。通过 `p0_fuzzy_pool` 的 `actual_workers`、`recovered_blocks`、`peak_cache_bytes`、`decision_rows` 和 `pair_rows` 核对实际工作量。对照时核对原始簇编号、逐条代表、保护与复核标记、成对证据及标签。冻结回放与原始输入读者的读取成本需分别测量。

## 依赖兼容性

两图依赖 [streaming extra](pyproject.toml) 的 DuckDB 与 threadpoolctl。GPU 路线还需要适配的 NeMo、Ray、RAPIDS 和 CUDA。先按[环境说明](ENVIRONMENT.md)检查运行环境。将关系运算切换到 CPU 不会免除 GPU 要求。

## 单卡与双卡怎样验收

保持输入摘要、版本、预算、逻辑顺序、D0 样本、评测保护和规则相同。分别记录冷启动、稳态、实际工作卡数、并发与资源时长。先逐 ID 比正文、代表、直接对、拒绝、Mark、pending、标签、血缘和恢复，再对比端到端墙钟与成本。并行阶段耗时不可直接相加。报告读写、校验、排队、GPU kernel 及传输。确定每个算子实际执行路径后才可归因。未覆盖压力规模时保留两种选择，不能据小样本推断 TB 级吞吐。

## Infra 贡献路线

贡献者提交可复现瓶颈、工程参数、改前后同输入的等价结果、内存/磁盘上界、失败/恢复与完整分片证据。至少覆盖空文件/空属性、大文档、热键、重复ID、预算耗尽、worker故障、漏片/错序/篡改、并发提交与共享盘故障。原生实际GPU/NeMo、完整L2、TB吞吐和新锁镜像分别验收；静态或主机向量通过不能替代。

## 独立 Proxy 队列接口

L3/CLIMB后续仍复用 `infra/proxy_dispatch.py`：trial独立资源、排队与状态；空闲单卡队列不因整个阶段批次未结束而人为阻塞。真实训练/评测后端与多节点恢复另验，本轮不扩展L4。主README仅链接入口，调度细节集中在这里。

### 完整 Product 和私有 L2 的单节点诊断

在 [Linux GPU 环境](ENVIRONMENT.md)中，用已获准的 Product 配置运行：

```bash
python -m curator_pretrain.infra.product_diagnostic \
  --config /path/to/product.json \
  --work-dir /local-scratch/product-run \
  --l2-output /shared/private/product-l2
```

入口要求空闲单 GPU 节点、`evaluation.mode=diagnostic`、`automation.cache_mode=off` 和 `streaming.gpu_workers=1`。工作目录与私有 L2 目录都必须是新目录，放在源码树外。显式选择此入口才启用整套候选。生产发布仍由标准 Product 入口及其准入条件负责。

诊断启动器在独立子进程内设置实验开关和文件权限。普通 Product 与 Domain Test 继续使用原有发布器。工作目录下的 `progress.jsonl` 记录三路里程碑、正文回放及导出边界，`gpu.csv` 每 200 毫秒采样一次，`result.json` 的 `product_s` 从构造 MainPipeline 计到私有 L2 提交和 Product 返回。外部 L0 镜像复制、准备环境和跨轮逐 ID 比对单列。此导出不能作为训练发布凭据。

### 普通 Product 的分波进料和资源预检

普通流式 Product 可在配置顶层增加以下字段，调用方式仍为 `curator-pretrain run`。以下示例按任务权重分三波。三波共用一个 Product 和一套全局归约。

```json
{
  "product_execution": {
    "parallel_feed": true,
    "waves": 3,
    "body_cache_bytes": 120259084288,
    "native_batches": true,
    "sql_threads": 4,
    "check_workers": 3,
    "local_join": true,
    "fuzzy_pool": true
  }
}
```

| 选项 | 未配置时的普通入口 | 启用时的范围 |
| --- | --- | --- |
| `parallel_feed` | 原读取器 | 新任务并行读取 Parquet，沿用原逐行清洗和分帧，按各来源原顺序提交。恢复任务、混合格式或空来源走原读取器 |
| `waves` | 1 | 按记录数和 Parquet 未压缩字节量共同估算任务权重。也可保持 1 并指定 `wave_rows` 或 `wave_bytes`，先达到的目标触发下一波。任务本身不再拆分，单任务可能超过目标 |
| `body_cache_bytes` | 0 | 为所有来源共用的本地临时缓存设置压缩后字节上限。按来源、块、视图和摘要校验。缺块按需重放，损坏的块拒用。写盘和回读量通过 `shared_body_bytes` 和 `shared_body_read_bytes` 统计 |
| `native_batches` | 关 | 用 PyArrow 列投影复用 ID、版本和域，按原 JSON 字节口径复用定位信息长度 |
| `sql_threads`、`check_workers` | 1、1 | 仅限制请求并发的连接和校验池。正常路径按阶段和本机配额降档 |
| `local_join` | 关 | 小分区使用 DuckDB 临时表，超过 `join_partition_rows` 走 Parquet |
| `fuzzy_pool` | 关 | 仅在支持的全局诊断模式启用多进程核验，历史 Reader 仍保留完整比较。正式入口保留原核验 |

每波结束前等本波键、C1、MinHash 及任务检查点完成。全局代表、跨来源候选、全局 DF、去污决策和合流仍覆盖所有获准来源。每个 Product 只在驱动节点建立一组进料进程和一份缓存，增加 GPU 不会按卡复制。多节点吞吐、逻辑 L2 的历史消费和 L3 成对发布需单独验收。

预检查看 `product_reducer_budget` 及 `product_schedule`。每个 DuckDB 连接分别保留 `reducer_memory_bytes` 和 `reducer_spill_bytes`，总量按 `reducer_workers` 计算。预检会考虑 CPU、文件句柄、解码批量、主存和临时盘，报告实际申请值与降档原因。运行时还会核对 Ray 实际 CPU。进料结束才释放进料进程预算，写入阶段另算，每个并行 Writer 按 `writer_bytes + 4 × 768 MiB` 预留。小配额可退回单路写入。基础窗口或 DuckDB 最低预算不足时拒绝启动。在多卡扩大规模前，先核对真实分支事件、回放、临时盘和容器内存峰值。
