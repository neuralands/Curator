# Marin 等价 GPU 去污：实现、接入和验收

本模块属于 L1→L2 的去污步骤。**NeMo 原生 Dedup 与 Marin 等价 Decontam 是两项不同政策。** Exact 使用原生 MD5；Fuzzy 使用原生 GPU MinHash/LSH/CC。去污固定参考 Marin `e19b29901a8da95c5898d38973448ecf61509fa2`，不因此改变特征或阈值。

当前状态：GPU 模块和主线接线已实现，默认 `backend=cpu` 保留现有路线。相同 CUDA 源码的主机 C++ 对照已覆盖哈希、Bloom 探针、Unicode 特征及判定构造案例；这不是 NVRTC、真实 GPU、cuDF、NeMo 集成或生产 L2 验收。取得后续证据之前，不把 CUDA 后端标为生产已验收。

## 入口和复用边界

在[阶段②配置](configs/stages/02-clean-dedup-decontam.json)选择 `decontamination.backend`：`cpu` 使用现有 CPU oracle；`cuda` 使用新后端。参数定义集中在[阶段②参数](parameters/02-clean-dedup-decontam.md)，不要复制第二套默认值。首版 CUDA 支持 word 13-gram、stride=0、精确双换行分段；未支持的模式报错，不静默改参数或回落 CPU。

实现位置是 [gpu_decontamination](curator_pretrain/stages/s02_curation/gpu_decontamination)。Reader、Writer、Pipeline、ProcessingStage、Resources、Executor 和任务仍来自 NeMo。DF 汇总调用原生 `GroupByAggregation`/GPU Shuffle；项目只补采样政策、特征、BLAKE2b、Bloom、判定和追踪接线。没有复制 Zephyr、另建执行器或引入 Marin/JAX/TPU 全环境。

| 模块 | 职责 |
| --- | --- |
| `contracts.py` | 后端支持范围和工程预算校验 |
| `features.py`、`compute.cu` | GPU token/段落位置与分块特征，不重复物化 13-word 字符串 |
| `helpers.cuh` | digest_size=8 的 BLAKE2b 和 Marin Bloom LCG |
| `bloom.py` | 既有 payload 加载、GPU 查询和原子 OR 建表 |
| `df.py` | 冻结前缀、每文档一票、原生分组、局部/跨源阈值及证据 |
| `mark.py` | 出现次数 overlap、不同命中数、例外和因果证据 |
| `stages.py` | GPU 常驻对象与 Arrow/Parquet 边界；接回原有筛选 |

`Modify`/`Score` 内部会转 Pandas，不能插在 GPU 算法中间。`DocumentBatch` 的公开类型仍是 Arrow/Pandas；cuDF 留在 GPU worker 内部。CPU 可以负责文件读取、来源元数据、样本规划、资产校验和写出；CUDA 选择不意味着所有工作都在设备上。

## 数据流和资产

主体顺序不变：去重 → 可选 Substring → 去污标记 → 实际筛选 → L2。只生成污染属性仍是 L1。

两条准备依赖独立于训练正文：

- 封存 Eval → protected-text Parquet → `(hash, eval_id)` 索引 → Bloom。
- 完整冻结的归一化来源视图 + 同一 Bloom → 固定样本计划 → DF → 来源局部 drop ∪ 全局 drop。

DF 读取清洗/去重之前的归一化视图。按冻结文件顺序和片内行顺序取前缀，再并行分配任务；不是随机采样，不按 GPU 完成顺序截取。先按原始行位置截取，再跳过 falsy 文本，不补取后面的行；空白字符串仍计入非空文档分母。只 mark 一个来源不能缩小共享准备范围。改变布局时必须证明样本成员相同，否则更新身份并重建 DF。

`eval-index/` 保留实际参考表、覆盖证据、索引和 Bloom；`df-assets/` 保留 sample plan、分母、计数、阈值和 drop 文件。它们随正式产物校验保存，不只存在 scratch。每个 Parquet 有独立标签和总索引，角色为 reference，不赋予 L1/L2 训练正文资格，不加入 `data/` 枚举。

文档输出继续使用原 `trace_record_id`、来源、版本和 lineage。`trace_decon_result` 含 `contaminated`、`max_overlap`、排序去重的十进制无符号哈希字符串。完整保留/排除记录和原因仍由项目 selection/Writer 写出。

## 必须保留的语义和反例

- 保留大小写和标点；按 Python Unicode 空白切词，以 ASCII 空格拼特征。没有额外 casefold、标点清除或 Qwen tokenization。
- eval 索引是完整记录特征，不把长 eval 中每个短段落独立索引。mark 的短段落辅助分支仍保留。
- 普通污染条件同时要求 overlap 和不同命中数；完整单特征记录、drop 后单 n-gram、record fallback 是独立例外。
- DF 按文档唯一哈希计数；overlap 按特征出现次数计数。不能共用一次去重后的出现表。
- fallback 根据 drop 前是否产生合格 n-gram 决定；全部被 drop 不等于原来没有 n-gram。
- **`max_overlap=1` 不一定污染。** 长文一个短段落命中可以有诊断分数 1，但没有因果证据；`alpha` 重复 30 次也不能因一个不同哈希而触发普通门槛。
- 纯数字片段没有相同的字母特征；大小写、标点变化、改写、词序变化和长段落稀释属于继承的漏检边界。提升召回须另立政策版本。

Bloom 必须兼容 Marin 的小端 k 头、原位数组长度及 128 位 LCG。特征哈希是 BLAKE2b **digest_size=8 后大端解释**，不是完整摘要截断。相同位数组要包括假阳性在内逐位一致；不能用精确 set 或 eval 二次确认来消除这些假阳性后仍声称等价。

## Eval 与层级验收

保留项目联合清单及完整范围，不缩减成 Marin 示例。required/best-effort 与 self-match 是不同维度：固定 LMH reference 使用加载/leaf 门槛；规定套件使用逐记录特征/self-match。具体政策由 reference 身份推导，不能由贡献者手填布尔值绕过。原件、参考表和覆盖校验见 [EVAL_BENCH](EVAL_BENCH.md)。

缺真实材料或覆盖证据可以继续合成组件实验，但不发布真实 L2。L2 仍无质量评分、无聚类、未训练分词，也不表示数学正确性或代码执行已经验证。

## 验证与性能

依次交付 V1 特征/哈希、V2 Bloom、V3 DF、V4 判定、V5 真实 NeMo 集成、V6 性能/规模证据。逐条比较特征、样本成员、分母、drop、因果哈希与污染布尔值，不只比较总删除数。

性能分别报告当前 CPU、合理批量 CPU、仅 GPU Bloom 的混合路线、完整 GPU 扫描；索引和 DF 准备另计。包含首次/复用、传输、初始化、Shuffle、证据写出和峰值显存。建议 256 MiB 调优、1 GiB 重复，必要时 4 GiB 复核；不把这些结果当作几十 TB 验收。

Bloom 每 worker 常驻，多个 actor 副本分别计显存。文本和特征预算触界报错，不截断记录。长记录保持完整窗口/段落/fallback 状态。原生 Shuffle 构造会覆盖专用输出目录且不支持完整 checkpoint；使用独立 attempt 路径及项目已有恢复机制。失败不能发布部分 L2。

临时测试、编译缓存和报告在仓库外、个人 shared 下。仅实际热读需求才用 fastshared；team/Data 不因运行本组件而获得写授权。安装后需从 wheel 验证 CUDA 资源包含和 NVRTC 编译，不能只验源码目录。版权见 [NOTICE](NOTICE.md)。
