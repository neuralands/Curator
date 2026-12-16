# 自动复用、依赖节点与 L0 下载接入

> **[第七版双入口](PIPELINES.md)**　[单域 Test](curator_pretrain/orchestration/domain_test/README.md) · [全局 Product](curator_pretrain/orchestration/product/README.md) · [验收](STREAMING_MATRIX.md)

**恢复与缓存**　v2 直接用 run 和同配置的 resume。Test 与 Product 不交换报告或恢复目录。变更规则需更新版本和证据。候选键与核验键分离，正文、候选范围、分片、DF 口径变化必须检查下游失效。诊断暂停不计入速度排名。旧 run-update 只用于经验证的旧流程。

下文标为「旧图」的内容仅供历史回放。新任务按第七版模板执行。

> 下载材料按证书与原件绑定。恢复须匹配单主域、版本、上游证书与输入签名。主模板和有界版的协调参数不同。 [接入与验收](L0_L2.md)

**旧图**　`run --until clean` 合流已完成清洗的正式 L1。新清洗方法从同一 L0 启动。部分完成的运行在 `domain_results` 返回各域发布引用和等待节点。[比较范围及分域恢复](POOL_EVAL.md)

Domain 继承链、步骤源码、有效参数/逐项来源、环境增量及最终锁进入执行身份。域任务使用不可变的有效配置，不修改并行节点的配置。L2 政策变更不改写已有 L0；显式 `--from-l0` 继续核验并复用原资产。共享实现变更仍可能保守失效，不能声称所有变化都能细粒度复用。

新原生Dedup和CPU/CUDA去污的代码、后端、参数及参考资产分别进入身份。CUDA源码/Unicode表随代码封存；CPU向量不能授予GPU缓存已验证资格。DF复用需相同冻结来源视图、样本成员、Bloom和drop政策；仅改变mark子集不缩小准备范围。参考资产随正式去污产物保存，不以scratch存在代替验收。


本页描述 L0–L2 产物编排、分片恢复和标签验收。语料计算仍使用原有 NeMo Stage、Pipeline 和执行器，发布仍使用 `Snapshot.commit`。L3 模型评分、域构建和训练属于独立工作包。

自动行为覆盖 `TrackedRun` 的 `run/run-reference/import-l0` 入口；直接调用低层 ArtifactStore 或独立 workflow 辅助 API 的调用者仍须负责协调，不能据此推断所有低层发布器都已获得自动锁或分片恢复能力。

## 运行与恢复

普通 `run` 与 `run-reference` 默认 `--cache-mode verified`。第二次独立运行先核对请求身份和既有产物；命中时直接返回原 ArtifactRef，在新 run 中登记 `reused`，保留原 run/application/attempt。不会复制正文、重写旧 manifest 或制造新的产物 ID。

```bash
python -m curator_pretrain run --config /absolute/path/run.json --until clean --cache-mode verified
python -m curator_pretrain status --root /absolute/path/tracking --run-id <run_id>
python -m curator_pretrain cache-explain --root /absolute/path/tracking --run-id <run_id> --node-id <node_id>
```

`status` 中 `node_…` 是一次有指纹的产物操作；`graph_…` 是主线的依赖节点。`cache-explain` 选择前者，重新检查该操作的候选产物，报告命中、缺失、损坏或冲突。它和 `status` 不创建 tracking 产物目录、领取任务、修复缓存索引或下载模型；不存在的 root/run/node 报错。完整验收可使用退出即删除的临时磁盘索引，不向原产物写入。

`--resume-run-id` 仍要求同一代码、依赖、有效配置和执行模式，不能拿跨运行缓存放松恢复要求。改变配置创建新 run，再逐步骤查缓存。`refresh` 忽略自动命中，建立新 application/产物并比较相同请求的结果；与既有结果不一致时报告冲突，不覆盖旧结果。`off` 不查询或登记跨运行缓存，仍保留发布、来源和层级检查。显式 resume 可恢复其原 application。

## 身份和验收边界

当前指纹 schema 为 `semantic-v2`。L0–L2 已登记的操作分别固定实际参数、有序输入 ArtifactRef/manifest/内容摘要、Python 导入闭包、运行库版本、执行方式和发布契约。Reader、来源构造、profile、参考 Pool、Eval、分片和顺序随实际消费步骤绑定；默认值先展开。完整 Git/config/runtime 快照另外保留，用于审计和严格 resume。

闭包采用保守的整模块依赖集合；动态组件加载包含本地 recipe Python，原生动态加载包含本地 NeMo Python。代码变动可能使更大的集合失效，但文档或仅质量配置变动不再自动清空 L0–L2。未登记操作/无法证明闭包时回退完整审计身份；无法追溯生产函数时禁用自动缓存。旧 `conservative-v1` 索引保留，不原地修改为新协议。

**旧图**　`plan-update` 只读比较文件范围；`run-update --config CONFIG --previous-plan PLAN --until clean` 则创建新 run，冻结当前清单，经同一 DAG 和 verified reuse 执行。实际 ingest 再核对计划中的文件字节/SHA；发生漂移报错。相同来源可以复用已验证的完整步骤；append/修改/删除改变来源 snapshot 时，重做完整来源的 ID、合流和下游判断，不拼接旧 L1，也不删除旧产物。该命令不启动下载。

每次命中都执行实际 `ArtifactStore.verify`、生产 application 绑定和当前层级发布检查。partial 属性不能满足完整步骤缓存。坏候选保留并记录原因；输入仍合法时才可建立新产物重算。产物已发布、索引未登记时，使用封存的请求记录找到并验证原产物，再补登记；索引不能先于发布。运行期间配置、已记录源码或依赖漂移会阻止发布。

**旧图**　每个来源从封存 L0 读取原件，依次完成来源转换、Normalize 与 Domain Cleaning、源内 Exact、筛选和排序，只发布一次正式 L1。`--until clean` 合流各来源已完成的 L1。下游按冻结的比较池、去重范围和分域 Eval 生产属性与决定。`exact_first` 和 `independent` 的依赖关系及准入范围见[比较池与分域 Eval](POOL_EVAL.md)。下游缺少 Pool/Eval 时，记录 `missing_input/eval_unsealed`，保留已完成的独立上游产物；依赖它的节点保持 blocked。失败不会转成成功，目标只有全部依赖完成才满足。JSON 的 `target_satisfied=false` 时，CLI 失败退出码为 2、阻塞为 3。单独 `preflight --until decontam` 仍检查整个目标；正式 run 会先预检可独立执行的上游，再在相应节点检查下游门槛。

L0–L4、L2 无评分/聚类、同一完整 L2 的 L3 联合属性以及训练准入规则均保持不变。没有实际封存 Eval 时不发布正式 L2。

## 所有权与参数

工程默认值实际位于 [阶段①文件](configs/stages/01-normalize.json) 的 `automation`。它们与 NeMo worker 的 CPU/GPU、线程和 batch 参数分开。

| 参数 | 定义、单位、默认及调整影响 |
| --- | --- |
| `input_verification` | 主模板 run，有界版 operation。同一操作反复读取直接父产物可复用清单。`call` 用于逐次重验，`run` 另允许同一协调器跨操作复用封存文件哈希。完整审计与时间戳精度规则见[参数说明](PARAMETERS.md#输入完整性检查)。 |
| `reuse_df_driver` | 布尔值，有界版 false，分片版 true。启用时一次 GPU DF 构建里的抽样、聚合与阈值处理共用一个独占的 Actor Pool 驱动连接。各 Stage 自己归还执行资源。异常会终止这次连接的复用。Xenna 与其他原生调用仍按原会话锁执行。 |
| `parallel_domain_views` | 布尔值，有界版 false，分片版 true。在独立属性路径设为 `true` 时，可提前构建各域视图并完成其提交校验。需要 Ray 的读取或写入、Fuzzy 和去污仍遵循原生会话锁；对照两种设置需核对每域父引用、代表和去污决定。 |
| `cache_mode` | `verified/refresh/off`，默认 verified；决定是否查验复用、强制新算或关闭跨 run 缓存，不改变层级验收。CLI 显式值覆盖配置。 |
| `claim_wait_timeout_s` | 等待另一 owner 释放的最长时间，秒，有限实数 ≥0，默认 30；0 表示立即报告忙碌，超时不代表 owner 已死亡。 |
| `poll_interval_s` | 等待所有权/依赖完成的查询间隔，秒，正有限实数，默认 0.5；减小会增加共享盘和控制面请求。 |
| `heartbeat_interval_s` | owner 心跳间隔，秒，正有限实数，默认 10；心跳写入失败会失去本次发布资格，心跳超时不触发抢占。 |
| `max_attempts` | 每个逻辑操作本次调用最多的尝试次数，整数 1–64，默认 1；只有明确暂时性的 EAGAIN/ETIMEDOUT/ECONNRESET/ENETUNREACH 会退避重试。校验、schema、算法错误不自动修补重跑。 |
| `retry_initial_s / retry_max_s` | 首次重试等待和指数退避上限，秒，正有限实数，默认 1/30；后者必须 ≥ 前者。每次重试创建独立 attempt。 |
| max_ready_nodes | 就绪节点并发上限。有界版为 1，分片版为 3。资源不足时仍需等待，不能由此推断实际并发。 |

所有权通过同一 tracking root 内的原子独占文件创建取得，记录 owner token、run、PID、host 与心跳。取得后再次查缓存；发布前同时检查节点 owner、协调器 owner、取消状态与源码身份。同一 run 只允许一个 coordinator。没有使用 `flock` 或 SQLite/WAL 充当多机锁。

**本版本没有失效 owner 自动接管和分布式 fencing 后端。** 不因心跳过期自动删 claim。死进程遗留的 claim 会阻塞未完成计算；先由操作者核实进程/作业确已停止并审查隔离输出，再按运维流程处理该确切 claim，不能批量清理 `claims/`。已完整发布的结果可以验证复用。NFS 的实际原子语义、异常断网、延迟 writer 和多机恢复仍需对应存储上的专项证据，单机测试不能代替。

旧阶段① version 1 文件缺少 `automation` 时继承当前默认控制，并把继承文件的路径/SHA/章节写入 run；不改写旧配置。改变控制也需要新配置，严格 resume 不忽略这些差异。

## 已下载原件：显式接入，不再次复制

主入口 --until ingest 验证并登记上游原件和证书，个人目录只存引用清单。以下 import-l0 段落仅用于历史复核。

```bash
python -m curator_pretrain import-l0 --config /absolute/path/run.json --source-id <source_id> --download-plan /authorized/raw-root/metadata/l0-transfer/plans/<plan_id>.json --object-root /authorized/raw-root --scope complete
```

贡献者填写同一来源的固定 revision 和实际 `files`，登记来源配方。正文转换尚不支持的来源也可封存L0，保持 `normalization_status=not_started`；到normalize处明确停止，不能用原件接入替代正文适配验收。`--object-root` 是本次明确允许只读引用的原件根；`tracking_root` 是另一个已授权的输出目录。命令只读取下载区，不创建团队目录、不更改原件权限、不启动下载。不能把路径约定当成写授权。

`complete` 要求配置恰好覆盖整个下载 plan，源 manifest/_SUCCESS 与 Parquet 回执完整一致。`frozen_subset` 显式选择范围较小但完整的文件集，逐文件读取 `metadata/l0-transfer/files/<file_id>.json` 完成回执，允许其余 plan 文件仍未下载；它只声称该子集完整。两种模式都验证实际文件大小/SHA、来源和 revision、plan/file ID、配置选择及来源 file-selection 政策。缺字段、错误 scope、未完成回执和 `.part` 拒绝。旧下载 `_SUCCESS` 本身不能当作 Curator 产物。

引用模式同样执行 `limits.max_input_bytes`（默认64MiB的原件物理字节预算），在读取全部SHA之前检查。导入大原件时显式审查并增加该预算；零复制不能静默绕过容量保护，也不解除后续normalize/dedup的记录和分区上限。

新 L0 使用 artifact manifest schema 2.0，保存 `raw_object_roots/raw_objects`、Parquet 引用表和精简的 plan/file→source snapshot 证据。原始下载 pin 与当前 Marin 方法 pin 分别记录，不推断它们相等或自动重下载。来源配方和真实来源的行为验收仍独立进行，导入成功不把 292 个来源统一标为已验证。

旧复制 L0 的 schema 1.0 继续可读。verifier、NeMo 来源 Reader、CPU 参考 Reader、preflight 与 locator replay 通过同一解析函数读取新旧原件；拒绝越界、软链接和漂移。原件须持续保留在固定位置。外部文件没有不可变存储保证，因此每次完整性检查仍读取 SHA，零复制不等于零 I/O。现有 L1/dedup 的记录总量和逻辑分片上限保持生效，不能直接据此启动全库 L0→L2。

## 分片恢复与完整验收

每次调用 NeMo 前，`partition-plan.json` 固定完整 task 集、各 task 的父引用/文件/分区 metadata、步骤指纹和必需通道。normalize 要求 data/errors/rejected/decisions；selection 要求 data/rejected/decisions；普通 map 要求 data。lineage 由本次 coordinator 从已验证回执生成。

重试或严格 resume 只采纳与当前计划完全一致的旧 attempt。verified 模式还可恢复同一请求未发布 application 的完整分片；refresh/off 不使用别的 application 的检查点，仍可恢复本次 application 的有限重试。已发布 application 的旧 fragments 不作为强制新算的捷径。payload SHA、行数、父版本、task/channel 和 producer 均核对；缺通道或坏 payload 的 task 重跑，同一 attempt 的重复或未知身份拒绝，不同 attempt 的完整结果不一致时也拒绝。采纳生成当前 attempt 的新回执，`adopted_from` 内保存旧回执内容、SHA 和 producer 身份；旧回执不改写。只有完整 cohort 和所有必需通道通过后才发布。`status.partition_attempts` 给出每次 planned/adopted/pending 数量。

所有层级和来源的派生产物，每个 Parquet 分片都另写一份独立标签，镜像到 `labels/`，绑定文件 SHA 和所属 artifact；`file_label_index.parquet` 仅作总目录。历史封存模式同时保留 `source_labels.parquet`，原件不插字段；引用模式不在外部原件目录写标签。L1/L2 正文和排除表保留逐条来源标签；decision 绑定其输入层级、父 artifact 和 manifest SHA；lineage 绑定实际输入/输出和输出通道。`trace` 同时返回逐文件标签路径，并可回到 L0 原文件及 locator。缺标签、错配文件、错父版本、重复 ID、漏行或静默改标签均拒绝。[协议、刷新与历史版本](FILE_LABELS.md)。

默认使用本次运行的封存文件校验记录跨操作复用 SHA-256。提交前仍完整校验直接父产物，重新启动会重新验算。可在配置中选择逐次检查，详见[校验范围与计数](PARAMETERS.md)。

L0–L2 的身份/覆盖/selection/source-view 验收改为分批读取和一次性磁盘索引，不在 driver 保留全量 ID/dict。`artifact_io.sqlite_cache_kib` 控制单协调器校验缓存；索引是可丢弃 scratch，不是分布式锁。SHA 校验没有跳过，run 的 `verification_io` 报告成功校验调用、payload 字节数和累计耗时。此计量不等于整个作业的磁盘读盘量。

## 独立运行边界

交接项在当前范围内的对应关系如下；源码接线、实际CPU检查、GPU/规模验收分别记录：

| 交接项 | L0–L2实现与边界 |
| --- | --- |
| G1/G2 缓存与身份 | verified跨run引用、完整审计与步骤身份分开；未知闭包保守回退，不降低resume要求。 |
| G3/G4 DAG与所有权 | 依赖节点、blocked/failed/cancelled、单coordinator claim、心跳、发布前复核、发布后索引恢复；没有死owner自动抢占。 |
| G5 原件桥接 | 原格式copy或RawObjectRef、下载回执/方法pin分开核验，文件标签与实际SHA绑定。 |
| G6 分片恢复 | 完整固定计划、所有必需通道、SHA/父引用、跨attempt新采纳证明；refresh不偷用旧成功计算。 |
| G7 标签与关联 | L0文件标签，L1/L2逐条标签和父manifest，完整cohort/决定/lineage的磁盘索引验收；L3属性join不在此范围。 |
| G10 来源更新 | `plan-update`只读、`run-update`安全执行；只复用完全相同的完整步骤，snapshot变化重建全来源ID及实际后代。没有“直接追加旧L1”。 |

L3 属性生产/分区 join、真实评分/token 计数/embedding/20 域、联合 L3 和训练属于独立工作包。默认模型见[阶段③](parameters/03-quality-domains.md)和[阶段④](parameters/04-tokenize-mix.md)。当前主线容量与多逻辑分区限制见[SCALING](SCALING.md)；磁盘校验和分片恢复不能替代 GPU 去重、真实封存 Eval、TB 规模或多机存储验收，也不授予训练准入。
