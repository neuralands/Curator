# Marin 等价 GPU 去污：实现、接入和验收

> **[第七版双入口](PIPELINES.md)**　[单域 Test](curator_pretrain/orchestration/domain_test/README.md) · [全局 Product](curator_pretrain/orchestration/product/README.md) · [验收](STREAMING_MATRIX.md)

**仅 Product 调用**　普通 Mark 只等适用 Index、Bloom、Source DF、Global DF 与清洗正文。联合保护需 Exact 确定成员范围。同特征每文档至多一次。D0 为原独立视图，D1 从清洗后抽样并独立算键，D2 只在口径相同且键已经就绪时借用。每来源局部取最多 5000 篇，阈值 max(5, floor(0.005 × 实际篇数))。全局每来源最多贡献 1000000 篇，至少 50 篇且 3 个来源。局部公共特征仍按政策贡献全局计数。Mark 不受 DF 入样或重复标记限制。

**C1 初筛与最终 Mark**　逻辑 L1 v2 的 C1 只记录正文是否能产生匹配特征，直接从清洗结果读取。它不读取可能恰好就绪的 Bloom，因而同一份输入重跑不会因调度而改变初筛证据。C1 为真不等于污染。正式匹配由 Mark 在对应的 Eval、Bloom 和 DF 就绪后完成，联合范围必须重算。旧 C1 缓存不能用于 v2 恢复。

下文标为「旧图」的内容仅供历史回放。新任务按第七版模板执行。

> 独立诊断对完整候选执行 Mark，DF 样本来自排序基线。分开核对 GPU DF 与 Mark。读写在内的阶段耗时不可当作内核时间。 [接入与验收](L0_L2.md)

本模块属于 L1→L2 的去污步骤。**NeMo 原生 Dedup 与 Marin 等价 Decontam 是两项不同政策。** Exact 使用原生 MD5；Fuzzy 使用原生 GPU MinHash/LSH/CC。去污固定参考 Marin `e19b29901a8da95c5898d38973448ecf61509fa2`，不因此改变特征或阈值。

当前状态：GPU 模块和主线接线已实现，默认 `backend=cpu` 保留现有路线。代码 `a443940` 已通过真实 H100/NVRTC/cuDF/NeMo 合成集成验收，具体范围见下方记录；生产 L2、完整 CLI 和规模仍需独立证据。主机 C++ 对照继续作为辅助检查。

<a id="gpu-acceptance-20261213"></a>

## 2026-12-13 合成 GPU 验收

[修复 PR #14](https://github.com/neuralands/Curator/pull/14) 的代码提交 `a443940331d477209cc88eedc20f3c9cd8738363`，在 Crater 作业 `sg-yibo-xu-261213-4f886` 正常退出，8项主测试和62项补充检查全部通过。实际设备为单张 NVIDIA H100 80GB HBM3；复用管理员镜像 `harbor.harbor-system.svc.cluster.local/user-crater-admin/curator-pretrain-l012-eef7e0d:cuda13-eef7e0d`，NeMo 和 recipe 的导入路径核对到同一冻结 checkout，没有安装新依赖。

| 检查 | 实际范围 |
| --- | --- |
| CUDA 特征与判定 | 185条文档在两种Arrow布局共370次输入、每种布局3586个特征、555次因果判定、185条逐记录self-match；包括 Unicode、切片、跨块与空输入 |
| Bloom 兼容 | 与 native dupekit 的序列化字节和1028个探针一致；另验证默认5000万容量、假阳性率 `1e-9` 的 Bloom及超过有符号32位范围的位索引 |
| DF 与 NeMo 执行 | 默认语义阈值下3来源/87条记录；抽样边界配置下3来源/33条记录；每组运行7个真实 Stage及两次原生 GPU shuffle，对比分母、drop集和最终判定 |
| 原生去重与追踪 | 4条合成记录实际运行 MD5、GPU MinHash/LSH/CC和keep-one；验证范围读取、来源代表优先级、Fuzzy保留例外及稳定记录ID |
| 补充边界 | 62项检查覆盖0.5阈值、重复命中、短文/fallback、DF删除、Bloom假阳性、48组随机部分命中以及真实Stage的保留/排除与kernel身份 |

实际运行版本包括 Python3.12.16、CuPy14.2.0、RAPIDS26.6.0、Ray2.55.1及PyArrow23.0.1。此结果只证明该已安装环境中的受测代码，不证明新锁的RAPIDS26.8镜像已构建或安装通过。完整报告、测试和缓存位于仓库外的个人持久化目录。

验收中修复了 NVRTC 不需要的主机头文件依赖、NeMo 必填 `dataset_name`/框架管理的 `task_id` 契约，以及 cuDF 范围读取的 `nrows` 参数；未改变去污算法或政策阈值。GPU 路线未回落到 CPU 计算。

这不是完整生产 L0→L2 CLI、真实 Eval 联合清单、所有来源、TB规模、多节点或安装后wheel执行的验收；不授予任何生产数据L2资格。默认后端仍由配置显式选择，真实性能对比另测。

## 入口和复用边界

**旧图**　默认 `exact_first` 对去重筛选后的记录执行去污。[三分支诊断](POOL_EVAL.md#单独生成-exactfuzzy-和去污属性) 对清洗后的全部候选生成标记，单独定位冻结 DF 基线。两条路线的标记输入量可能不同，比较 GPU 实现时须固定同一策略、候选、DF 与 Eval。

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

输入按实际记录的保护域结合 Common 与专项清单。一条跨域记录使用完整依赖域的参考并集；固定全来源基线为 DF 提供同一批抽样位置。[分域验收](POOL_EVAL.md)。

保留项目联合清单及完整范围，不缩减成 Marin 示例。required/best-effort 与 self-match 是不同维度：固定 LMH reference 使用加载/leaf 门槛；规定套件使用逐记录特征/self-match。具体政策由 reference 身份推导，不能由贡献者手填布尔值绕过。原件、参考表和覆盖校验见 [EVAL_BENCH](EVAL_BENCH.md)。

缺真实材料或覆盖证据可以继续合成组件实验，但不发布真实 L2。L2 仍无质量评分、无聚类、未训练分词，也不表示数学正确性或代码执行已经验证。

## 验证与性能

依次交付 V1 特征/哈希、V2 Bloom、V3 DF、V4 判定、V5 真实 NeMo 集成、V6 性能/规模证据。逐条比较特征、样本成员、分母、drop、因果哈希与污染布尔值，不只比较总删除数。

性能分别报告当前 CPU、合理批量 CPU、仅 GPU Bloom 的混合路线、完整 GPU 扫描；索引和 DF 准备另计。包含首次/复用、传输、初始化、Shuffle、证据写出和峰值显存。建议 256 MiB 调优、1 GiB 重复，必要时 4 GiB 复核；不把这些结果当作几十 TB 验收。

Bloom 每 worker 常驻，多个 actor 副本分别计显存。文本和特征预算触界报错，不截断记录。长记录保持完整窗口/段落/fallback 状态。原生 Shuffle 构造会覆盖专用输出目录且不支持完整 checkpoint；使用独立 attempt 路径及项目已有恢复机制。失败不能发布部分 L2。

临时测试、编译缓存和报告在仓库外、个人 shared 下。仅实际热读需求才用 fastshared；team/Data 不因运行本组件而获得写授权。安装后需从 wheel 验证 CUDA 资源包含和 NVRTC 编译，不能只验源码目录。版权见 [NOTICE](NOTICE.md)。

### DF 和 Mark 的实验开关

`decontamination.gpu.df_reduction` 控制每个完整文档内相同哈希如何合并。`linear` 顺序归并各块，`tree` 成对归并，各层只留一个部分结果。两者均在文档内去重后才计入来源或全局 DF。`decontamination.gpu.mark_reduction` 控制应用每条记录的来源 drop 集后怎样统计。`source` 逐来源聚合，`mixed` 按记录位置还原各来源的保留掩码，再将整块一起聚合。Mark 保留每次特征出现。默认使用 `linear` 和 `source`，实验显式选取候选，沿用同一索引、DF 样本和设备预算。在真实 NeMo Stage 与完整提交上分别对照后，才能把局部收益计入整条管线。

`mark_reduction=bloom_first` 是低命中率候选。第一遍在 GPU 上查 Bloom，记录整篇正文是否有任一原始命中。全篇无命中的记录可直接给出零分。其余记录将全部特征重新交给原有的来源 DF、段落分母、fallback 和因果哈希计算。高命中率时额外遍历会产生开销。自检按记录有独立索引，沿用逐记录的成员判断。三个模式均须返回相同的逐 ID 分数和证据。
