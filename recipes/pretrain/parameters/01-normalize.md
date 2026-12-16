# 阶段①：L0 → L1

> **[第七版双入口](../PIPELINES.md)**　[单域 Test](../curator_pretrain/orchestration/domain_test/README.md) · [全局 Product](../curator_pretrain/orchestration/product/README.md) · [验收](../STREAMING_MATRIX.md)

**L1 终点**　保留来源过滤、最终内容哈希、标签定位、规则决定和稳定逻辑位置。配置中的 dedup_mode 只影响历史或指定 DF 样本选择。全局候选与单域候选均保留源内重复。逻辑分片会影响 DF 前缀和顺序，改动后应比较成员和分母。

下文标为「旧图」的内容仅供历史回放。新任务按第七版模板执行。

**旧图**　> [第六版参数与作用域](../STREAMING_HANDOFF.md)　新图读取候选时同时构建清洗前 DF 视图。运行级并发与缓存参数独立。


> 主模板使用分片参数，主域由下载端证书唯一确定。请先检查模式和发布边界。 [接入与验收](../L0_L2.md)

**旧图**　Domain 的 `extensions.cleaner`、`after_clean`、`rules` 在最终内容哈希和源内 Exact 之前执行。逐记录标签和单主域规则见[Pool/Eval](../POOL_EVAL.md)。

**旧图**　权威默认文件位于 [Default L1](../curator_pretrain/domain_recipes/default/l1/default_l1_normalize_parameters.json)，旧阶段路径为兼容链接。源内 Exact 使用 NeMo GPU MD5；保存正文的 `id/trace_content_hash` 仍为既有 XXH3 内容身份，两者职责不同。已有封存 L0 可跳过复制。Domain覆盖顺序与逐项来源见 [DOMAIN_RECIPES](../DOMAIN_RECIPES.md)。

建议值由 [01-normalize.json](../configs/stages/01-normalize.json) 实际加载；主模板显式选择 [01-normalize-partitioned.json](../configs/stages/01-normalize-partitioned.json)，在 `stage_parameters.normalize` 指向所选文件；来源差异写在 `sources[].reader`、字段映射与版本化 normalize profile 中。更改先建新配置/版本，不覆盖原件或恢复中的 run。WARC/HTML 的依赖来自 NeMo `text_cpu`；zstd 流使用 recipe 的 `raw_readers` 可选依赖，安装方式见[环境说明](../README.md)。

同文件的 `automation` 是工程协调器配置；各键的定义、秒/次数/并发单位、建议值和失败行为见 [AUTOMATION.md](../AUTOMATION.md#所有权与参数)。它不修改下表的 Marin 处理语义。

来源子标签的独立建议文件为 [sublabel-profiles.json](../configs/labels/sublabel-profiles.json)，选择、字段、词表、别名、路径及代码块规则的每个参数见 [SUBLABELS.md](../SUBLABELS.md)。历史参考链路可从原始 payload 提取，当前主入口按证书继承；仅是项目标签扩展，不改变 Marin 正文、去重、去污政策。未确定标签保留 unknown，不丢弃数据。

| 参数 | 定义、建议值与调整规则 |
| --- | --- |
| `normalize.text_conversion` | 固定 `utf8_replace_else_str`：bytes 用 UTF-8 replacement 解码，其他非空值用 str；缺失/纯空白正文排除。 |
| `normalize.max_whitespace_run_chars` | 最长连续 Unicode 空白段，默认128字符，保留原段前128字符，随后重算内容 XXH3-128。这是 Marin 值；上游的无损说明针对 Llama，不能推断对 Qwen 无损。 |
| `normalize.target_partition_bytes` | 按来源原文件总字节数规划逻辑分片的除数，默认268435456字节；分片数 `max(1, floor(total_bytes/target))`。`bounded` 路线只允许一片；`partitioned` 路线已接入固定 msgpack/XXH3 路由和外部排序，写出全部逻辑片（含空片），真实 GPU 和规模另验。不能调大此值规避分区或 DF 语义。 |
| **旧图** `normalize.dedup_mode` | 来源内 exact，默认`exact`；`none`仅用于登记的来源例外，跨源 exact 仍执行。 |
| `normalize.bare / drop_fields` | 默认false/空列表。bare只保留规范正文、ID与原ID；drop_fields列出从规范视图移除的辅助字段。L0与追踪 payload 继续保留原记录。 |
| `reader.version` | 原始记录读取和定位政策的版本。默认字符串 `2`，按单行展开字节预算确定 Parquet 读批。读取历史政策可显式选择 `1`。另将阶段 JSON 顶层的 `version` 记入运行配置，两项分别追踪。 |
| `reader.json_mode` | 默认`lines`，包括`.json/.json.gz`在内都按逐行 JSON 读取，与 Marin 的默认 Reader 一致；物理空白行跳过但保留真实行号。整文件对象/数组必须显式设为`document`，这是项目格式扩展，受单文件解码预算约束。坏 JSON、非法 UTF-8 不发布部分 L1。 |
| `reader.html_extractor` | 原生 NeMo 提取算法：默认`resiliparse`，可选`justext`、`trafilatura`。选择改变即改变正文，需新版本及提取样本验收，不能称为同一 Marin 正文。 |
| `reader.html_extractor_kwargs` | 传给所选原生构造器的具名参数。默认`required_stopword_density=0.32`（保留段落的停用词占比下限）、`main_content=true`（主内容启发式）、`alt_texts=false`（不保留图片替代文字）。密度非分词长度；NeMo 对不以空格分词的语种有独立处理。切换算法时不继承另一算法的 kwargs。 |
| `reader.max_record_bytes` | 默认8388608（8MiB）。约束单个 JSONL 行、HTML/text 文档、解码 HTTP 内容；Parquet 按该记录的 ASCII JSON 追踪载荷字节计费，包含辅助字段和转义，属于保守容量界。超限整次失败，不截断或按低质量丢行。 |
| `reader.max_decoded_bytes` | 默认268435456（256MiB）的输入流解码/展开预算。partitioned 的普通 Parquet/JSONL 只执行单记录和读批限制；其他 Reader 路径继续执行累计解码预算。Parquet 解码批仍以此值和单记录预算计算最大行数。 |
| `reader.max_archive_members` | 每个ZIP/TAR最多枚举的成员数，默认4096，目录也占序号；超过则失败。 |
| `reader.archive_members` | 默认`["*"]`，按大小写敏感 glob 选择成员。显式未选中成员记录 reject；链接、异常路径和选中的未知/嵌套容器记录 error，阻止部分 L1 发布。不解包到文件系统，成员序号区分同名成员。 |
| `execution.parquet_batch_rows` | Arrow请求批大小，默认1024行。原始Parquet实际批数还取`min(请求行数, max(1, max_decoded_bytes // max_record_bytes))`；partitioned 再以 `batch_decoded_bytes` 约束来源 frame，再受 frame 字节约束，默认 `min(1024,256MiB/8MiB,64MiB/8MiB)=8` 行；不是逻辑分片数。 |
| `execution.arrow_use_threads` | 默认false，是否启用每个Parquet Reader内部的解码线程；外层并发较多时避免过度抢核。 |
| `execution.ray_state_api_limit` | State API允许的最大请求行数，默认40000、整数且至少40000，与固定Xenna 0.2.0的请求量一致。新建head前设置两个Ray上限；显式较低环境值拒绝。现有集群需由owner在启动前设置，主线只读检查，不重启服务。 |
| `execution.data_mode` | `bounded` 或 `partitioned`，主模板为 partitioned，兼容版为 bounded。前者保留有界参考交接；后者选择原 row-group 任务、frame、磁盘索引及文件关联。使用完整的 [partitioned 建议文件](../configs/stages/01-normalize-partitioned.json)，不是只放宽旧路线总量上限。 |
| `execution.batch_decoded_bytes` | 正整数，默认67108864字节（64MiB），约束 frame 的 Arrow 数据或 raw envelope 序列化量。超大单记录、超批失败，不截断。它不是进程 RSS 或 Parquet page 解码的硬上限。 |
| `execution.sort_buffer_bytes` | 正整数，默认67108864字节；外部排序 run 的累计 Arrow 缓冲及流式写出目标缓冲。合并、排序、转换仍会有额外副本；不足时降低行批或调整已预约内存。 |
| `execution.sort_merge_fan_in` | 整数2–128，默认16；单次 merge 同时打开的 run 数。增大会减少 merge 轮次，同时增加文件句柄和解码缓冲。 |
| `execution.spill_quota_bytes` | 正整数，默认68719476736字节（64GiB）；单任务 IPC spool、外部排序临时文件或单个磁盘计数索引的预算。各自检查，非整个运行/所有原生 shuffle 的总磁盘配额；仍须监测文件系统容量。超限失败，不发布部分结果。 |
| `execution.task_window` | 整数1–4096，默认64；每次向 NeMo 提交的逻辑任务窗口。完整恢复计划先封存；窗口不改变任务身份、输出顺序和全部必需通道。不是 worker 总数。 |
| `execution.preflight_sample_records_per_file` | 正整数，默认128条；JSONL、压缩/容器等迭代原件在 preflight 中每文件最多探测的记录数。属于项目工程预算，非 Marin 删除阈值。触及上限后记录数只作为下界，后续文件可延迟正文检查；普通 Parquet 仍读取 footer。条数不是严格字节/耗时上限，空行、成员头和解码页仍受原件 Reader 预算控制。调大增加预检 I/O，不能以预检代替正式 Reader 对全部记录的预算、格式和来源契约校验。 |
| `limits.max_records / max_input_bytes` | 正整数总量准入预算（条/字节）。bounded 默认5000条/67108864字节、记录最多100000。partitioned 建议文件为 `null`（不设项目总量配额，内部计数仍受有符号64位范围限制），也可显式设正数。单原文件 Reader 预算仍独立执行；null 不表示内存/磁盘无限，也不是规模验收结论。 |

`text_field/id_field` 是源字段映射，`language/data_types/role` 是来源标签，定义见[贡献指南 A2](../README.md#a2-填写配置并在这里决定标签)。HTML/WARC提取后的正文写入 text_field；原件始终保持L0，提取结果才进入normalize。普通Parquet保留物理row group/行号，普通JSONL保留物理行号/字节偏移；压缩/容器记录使用明确的 decoded_leaf offset、成员序号、内容校验与Reader政策哈希，不能把解码偏移当作压缩文件字节偏移。

JusText和Trafilatura的额外参数采用[原生构造器](../../../nemo_curator/stages/text/download/html_extractors)定义；新增参数必须在贡献组件的参数定义中说明单位、范围、默认来源与影响。[来源配方](../SOURCE_RECIPES.md)列明已接线的题答、消息和仓库构造；它们不是对任意结构的自动推断。PDF/OCR及未知格式可封存L0，不能通过改后缀制造L1。

验证重放同样使用受控批数；压缩 Parquet 需要 footer 随机访问，使用磁盘暂存，不以整文件内存承接大原件。partitioned 的正式正文/证据读批取 artifact_io 的行上限与 frame/最大声明记录预算的较小值；默认至多8行，实际 RSS 仍包含解码页和中间副本。

**旧图**　验收时复核原件 SHA-256、来源配方生成的正文、空白和内容 ID，按稳定定位逐条核对保留、排除和错误。源内 Exact 已在 Linux/H100 的实际分区运行中执行。贡献新配方时还需核对该来源的重复代表、正式 L1 顺序和逐文件标签，将运行及验收收据随配置版本提交。缺片时保留失败证据。[规模限制与验收](../SCALING.md)

CPU执行也需要完整的NeMo运行依赖。`regex`与`tqdm`已列为原生依赖；preflight会实际导入所选backend。Xenna需要Ray dashboard的State API，主线通过原生`RayClient`启动或连接服务并检查API；外接Ray也必须提供该API与上述请求上限。这不是要求贡献者手动打开网页。

有界版的校验范围是 `automation.input_verification=operation`。配置、完整复核边界和 I/O 计数见[公共参数](../PARAMETERS.md)。

### 源内 Exact 之后怎样发布 L1

**旧图**　`execution.source_local_selection` 选择有源内 Exact 的分区执行方式。两种取值使用同一份重复标记、代表规则、逻辑分区、排序键和 L1 验收器。

| 取值 | 写出的产物 | 排除、判定与标签到哪里查 |
| --- | --- | --- |
| `separate`（默认） | Local Select 写出保留正文，再由 Ordering 写出正式 L1 | 从正式 L1 的 `normalization_parent_artifact_id` 找到 Local Select，其 `rejected/`、`decisions/` 和逐文件标签记录本次筛选 |
| **旧图** `fused`（对照选项） | 从 Source Exact 标记做一次有界排序，在同一操作中写出正式 L1、排除和逐条判定 | 正式 L1 的 `rejected/` 和 `decisions/` 可直接读取。其 `selection_parent_artifact_id` 引用 Exact 标记，标签和血缘随同一份 manifest 提交 |

**旧图**　选择前先在相同冻结标记上核对保留行的**实际顺序和全文**、排除和决策的 ID／原因、直接父引用及标签，再比较提交墙钟和读写量。分片内的排除记录顺序随布局变化，按稳定记录 ID 查询。源内 Exact 关闭时，正文直接排序。小规模 bounded 模式沿用分开的执行方式。

`execution.compact_gpu_work_bytes` 是可走小型 GPU 任务路径的单批物理输入字节上限，默认 `0`。当前候选只对声明支持的共享 MD5 阶段生效，沿用 NeMo cuDF 哈希、原件定位与正文校验。正值的有效范围、显存实测与单卡/多卡比较见[并发设置](../SCALING.md)。

对于使用 `parquet-row-offset-v1` 的逐文件 L0 标签索引，顺序访问时一次向封存索引核对同一标签行组中后续至多 256 个 ID 的位置。位置按证书隔离，每个标签仍核对原件、记录 ID 和政策版本。随机定位和旧版压缩索引可以逐 ID 读取。
