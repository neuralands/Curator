# 自动复用、依赖节点与 L0 下载接入

本页描述已接线的 L0–L2 产物编排。语料计算仍使用原有 NeMo Stage、Pipeline 和执行器，发布仍使用 `Snapshot.commit`。L3 模型评分、域构建、分片恢复和训练没有因为增加编排而自动完成。

自动行为覆盖 `TrackedRun` 的 `run/run-reference/import-l0` 入口；直接调用低层 ArtifactStore 或独立 workflow 辅助 API 的调用者仍须负责协调，不能据此推断所有低层发布器都已获得自动锁或分片恢复能力。

## 运行与恢复

普通 `run` 与 `run-reference` 默认 `--cache-mode verified`。第二次独立运行先核对请求身份和既有产物；命中时直接返回原 ArtifactRef，在新 run 中登记 `reused`，保留原 run/application/attempt。不会复制正文、重写旧 manifest 或制造新的产物 ID。

```bash
python -m curator_pretrain run --config /absolute/path/run.json --until clean --cache-mode verified
python -m curator_pretrain status --root /absolute/path/tracking --run-id <run_id>
python -m curator_pretrain cache-explain --root /absolute/path/tracking --run-id <run_id> --node-id <node_id>
```

`status` 中 `node_…` 是一次有指纹的产物操作；`graph_…` 是主线的依赖节点。`cache-explain` 选择前者，重新检查该操作的候选产物，报告命中、缺失、损坏或冲突。它和 `status` 不创建目录、领取任务、修复索引或下载模型；不存在的 root/run/node 报错。

`--resume-run-id` 仍要求同一代码、依赖、有效配置和执行模式，不能拿跨运行缓存放松恢复要求。改变配置创建新 run，再逐步骤查缓存。`refresh` 忽略自动命中，建立新 application/产物并比较相同请求的结果；与既有结果不一致时报告冲突，不覆盖旧结果。`off` 不查询或登记跨运行缓存，仍保留发布、来源和层级检查。显式 resume 可恢复其原 application。

## 身份和验收边界

当前指纹 schema 为 `conservative-v1`：包含操作、全部有效配置（排除下面的协调器控制）、有序输入 ArtifactRef/manifest/内容摘要、完整代码与已记录依赖、实际执行模式和生产函数身份。默认值先展开。来源范围、Eval、参考 Pool、profile、来源顺序、分片和模型配置不能省略。无法追溯到本次源码快照的动态生产函数禁用缓存。

**当前仍采用保守的完整依赖闭包。** 即使只改质量模型，也可能使上游 cache miss；逐步骤源码/资产闭包尚未实现。不能把这个版本称为“只重算受影响分支”。`plan-update` 仍是只读来源变化诊断，不执行增量拼接；追加文件会改变来源 snapshot 和旧记录的 trace ID。

每次命中都执行实际 `ArtifactStore.verify`、生产 application 绑定和当前层级发布检查。partial 属性不能满足完整步骤缓存。坏候选保留并记录原因；输入仍合法时才可建立新产物重算。产物已发布、索引未登记时，使用封存的请求记录找到并验证原产物，再补登记；索引不能先于发布。运行期间配置、已记录源码或依赖漂移会阻止发布。

主线显式声明来源的 ingest → normalize → clean，再合流到参考 Pool、dedup 和 Eval/decontam。下游缺少 Pool/Eval 时，记录 `missing_input/eval_unsealed`，保留已完成的独立上游产物；依赖它的节点保持 blocked。失败不会转成成功，目标只有全部依赖完成才满足。JSON 的 `target_satisfied=false` 时，CLI 失败退出码为 2、阻塞为 3。单独 `preflight --until decontam` 仍检查整个目标；正式 run 会先预检可独立执行的上游，再在相应节点检查下游门槛。

L0–L4、L2 无评分/聚类、同一完整 L2 的 L3 联合属性以及训练准入规则均保持不变。没有实际封存 Eval 时不发布正式 L2。

## 所有权与参数

工程默认值实际位于 [阶段①文件](configs/stages/01-normalize.json) 的 `automation`。它们与 NeMo worker 的 CPU/GPU、线程和 batch 参数分开。

| 参数 | 定义、单位、默认及调整影响 |
| --- | --- |
| `cache_mode` | `verified/refresh/off`，默认 verified；决定是否查验复用、强制新算或关闭跨 run 缓存，不改变层级验收。CLI 显式值覆盖配置。 |
| `claim_wait_timeout_s` | 等待另一 owner 释放的最长时间，秒，有限实数 ≥0，默认 30；0 表示立即报告忙碌，超时不代表 owner 已死亡。 |
| `poll_interval_s` | 等待所有权/依赖完成的查询间隔，秒，正有限实数，默认 0.5；减小会增加共享盘和控制面请求。 |
| `heartbeat_interval_s` | owner 心跳间隔，秒，正有限实数，默认 10；心跳写入失败会失去本次发布资格，心跳超时不触发抢占。 |
| `max_attempts` | 每个逻辑操作本次调用最多的尝试次数，整数 1–64，默认 1；只有明确暂时性的 EAGAIN/ETIMEDOUT/ECONNRESET/ENETUNREACH 会退避重试。校验、schema、算法错误不自动修补重跑。 |
| `retry_initial_s / retry_max_s` | 首次重试等待和指数退避上限，秒，正有限实数，默认 1/30；后者必须 ≥ 前者。每次重试创建独立 attempt。 |
| `max_ready_nodes` | 同一 coordinator 同时调用的就绪节点数，整数 1–64，默认 1；不是 NeMo worker 数或 GPU 数。提高后仍受 NeMo Resources 约束，需独立后端与共享盘并发验收。 |

所有权通过同一 tracking root 内的原子独占文件创建取得，记录 owner token、run、PID、host 与心跳。取得后再次查缓存；发布前同时检查节点 owner、协调器 owner、取消状态与源码身份。同一 run 只允许一个 coordinator。没有使用 `flock` 或 SQLite/WAL 充当多机锁。

**本版本没有失效 owner 自动接管和分布式 fencing 后端。** 不因心跳过期自动删 claim。死进程遗留的 claim 会阻塞未完成计算；先由操作者核实进程/作业确已停止并审查隔离输出，再按运维流程处理该确切 claim，不能批量清理 `claims/`。已完整发布的结果可以验证复用。NFS 的实际原子语义、异常断网、延迟 writer 和多机恢复仍需对应存储上的专项证据，单机测试不能代替。

旧阶段① version 1 文件缺少 `automation` 时继承当前默认控制，并把继承文件的路径/SHA/章节写入 run；不改写旧配置。改变控制也需要新配置，严格 resume 不忽略这些差异。

## 已下载原件：显式接入，不再次复制

普通 `run --until ingest` 保留原有复制模式。已有下载原件可用 `import-l0` 封存 `raw-object-v1` 引用，原文件继续保持上游格式与字节；引用表是控制信息，不是把原件包装成 Parquet binary，也不授予 L1。

```bash
python -m curator_pretrain import-l0 --config /absolute/path/run.json --source-id <source_id> --download-plan /authorized/raw-root/metadata/l0-transfer/plans/<plan_id>.json --object-root /authorized/raw-root --scope complete
```

贡献者填写同一来源的固定 revision 和实际 `files`，登记来源配方。正文转换尚不支持的来源也可封存L0，保持 `normalization_status=not_started`；到normalize处明确停止，不能用原件接入替代正文适配验收。`--object-root` 是本次明确允许只读引用的原件根；`tracking_root` 是另一个已授权的输出目录。命令只读取下载区，不创建团队目录、不更改原件权限、不启动下载。不能把路径约定当成写授权。

`complete` 要求配置恰好覆盖整个下载 plan，源 manifest/_SUCCESS 与 Parquet 回执完整一致。`frozen_subset` 显式选择范围较小但完整的文件集，逐文件读取 `metadata/l0-transfer/files/<file_id>.json` 完成回执，允许其余 plan 文件仍未下载；它只声称该子集完整。两种模式都验证实际文件大小/SHA、来源和 revision、plan/file ID、配置选择及来源 file-selection 政策。缺字段、错误 scope、未完成回执和 `.part` 拒绝。旧下载 `_SUCCESS` 本身不能当作 Curator 产物。

引用模式同样执行 `limits.max_input_bytes`（默认64MiB的原件物理字节预算），在读取全部SHA之前检查。导入大原件时显式审查并增加该预算；零复制不能静默绕过容量保护，也不解除后续normalize/dedup的记录和分区上限。

新 L0 使用 artifact manifest schema 2.0，保存 `raw_object_roots/raw_objects`、Parquet 引用表和精简的 plan/file→source snapshot 证据。原始下载 pin 与当前 Marin 方法 pin 分别记录，不推断它们相等或自动重下载。来源配方和真实来源的行为验收仍独立进行，导入成功不把 292 个来源统一标为已验证。

旧复制 L0 的 schema 1.0 继续可读。verifier、NeMo 来源 Reader、CPU 参考 Reader、preflight 与 locator replay 通过同一解析函数读取新旧原件；拒绝越界、软链接和漂移。原件须持续保留在固定位置。外部文件没有不可变存储保证，因此每次完整性检查仍读取 SHA，零复制不等于零 I/O。现有 L1/dedup 的记录总量和逻辑分片上限保持生效，不能直接据此启动全库 L0→L2。

## 后续工作包

跨 attempt fragment 采纳、完整分区属性契约、移除全量 driver join、真实评分/token 计数/embedding/20 域工作流、联合 L3 和安全增量执行仍需独立交付和验收。默认模型见[阶段③](parameters/03-quality-domains.md)和[阶段④](parameters/04-tokenize-mix.md)：固定仓库 revision 只是配置身份，真实资产哈希、模型运行、政策效果与 TB 规模证据分别核对。
