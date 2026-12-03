# L0–L2 统一运行环境：Marin 优先的依赖与镜像

**CPU 和 GPU 使用同一份联合锁、固定源码及发布批次。** 依赖入口是 [environment/pyproject.toml](environment/pyproject.toml)，完整结果在 [environment/uv.lock](environment/uv.lock)。`cpu` 与 `cuda13` 两个互斥运行组明确保存实际差异；不能靠覆盖包的上限，把两组拼成一个不兼容环境。

两个目标均已通过 Linux CI 的干净构建、原生 wheel 构建与实际安装依赖检查；CPU 另通过原生 Reader/Pipeline/worker 验证。**构建、CPU 执行、真实 GPU 算子和发布是分别验收的边界。** 没有发布 digest 的候选不能当作已可选的团队环境。L3 模型、embedding、Data Mix 和训练环境不属于本轮已支持范围。

| 目标 | 用途 | 发布状态 |
| --- | --- | --- |
| CPU / `cpu` | L0、CPU Reader/来源构造、规则处理、追踪、适用的去污内核与参考计算 | 当前候选安装214包，依赖、原生 JSONL/Parquet、Xenna worker/异常回传和下述主线回归通过；真实来源和发布另验 |
| GPU / `cuda13` | 上述能力及 NeMo 原生源内 exact、跨源 exact/fuzzy、图连通分量 | 当前候选安装284包，干净构建和依赖检查已有证据；真实 GPU 算子、驱动/ABI 与发布仍待验收 |

已验证的构建源码为 `3ab067e6fb774d471ee57a23ab9a5589fd2260e9`，联合锁 SHA-256 为 `aaf09f306df8e1b5cef80e6b5475e18f103887ebbfb50bf94f90f04773cf9dd5`。[完整 CI](https://github.com/neuralands/Curator/actions/runs/47156279970)含 CPU/GPU 两份紧凑报告与独立镜像归档；该批次归档保留至2026-12-10，报告保留至2026-12-17。两种目标构建的 pinned Marin Python/native wheel 字节 SHA 完全一致。CI 产物是候选交付，不是已经发布的 registry 引用；正式发布后另登记 digest、真实 GPU 验收及适用范围。

当前 **0.15 候选**增加 Marin 分区键所需 `msgspec=0.20.0` 并更新 recipe；联合锁共286项解析条目，SHA-256 为 `238de8f78096ea6a16d05a0dda26a58c3c1867fcb556e58bb4b4085194b58964`。解析条目数不是每个运行组实际安装数。fsspec 直接依赖声明已补齐，已选包版本不变。源码 `6ce0b4364f36d63af6570e01d3cdc9d8bf254a47` 的 [完整 CI](https://github.com/neuralands/Curator/actions/runs/47200705386)通过两组干净构建/依赖检查，以及真实 NeMo CPU 主线：P=2/空片、Normalize/Clean 目标状态、子标签/逐文件标签、跨 run 复用、文件属性关联及错序拒绝、完整通道恢复、外部 merge/spill 配额和读取中途失败的前缀保留。该批 CPU214/GPU284 包，原生 wheel SHA 相同；合成样例不授予正式 L2。

CI 对 `cpu/cuda13` 两组执行相同公共 CPU 路线，输出 `common_semantics_sha256`；汇总时核对正文、内容 ID、来源业务 ID、语言、类型和子标签的摘要一致，并检查 Clean 后仍一致。它验证两组必要 Pandas 差异下的公共路径，**不执行 GPU 算子**。最终记录应引用实际报告的源码和运行组，不能因名称是 cuda13 就标成 GPU 已验收。

历史 [447f164 CI](https://github.com/neuralands/Curator/actions/runs/47186022475)的构建、Normalize/P=2/空片、标签及复用证据继续保留；**其中 Clean 的通过标记无效**：旧断言只检查返回行数，未检查 `target_satisfied`，误用了失败后保留的上游产物。6ce0b43 已修复流式任务 ID 并通过目标状态检查；历史标记不能作为 Clean 验收。真实 GPU 未获资源、私有发布凭据接口返回 HTTP 500，二者均未验收，不登记虚构 digest。

## 哪些版本跟随 Marin，哪些确实不能同装

算法固定 Marin `e19b29901a8da95c5898d38973448ecf61509fa2`；保留其 NumPy 2.3.5、PyArrow 23.0.1、datasets 5.0.1、fsspec 2026.6.0、GPU Numba 0.63.1、CPU Torch 2.13.0、setuptools 84.1.0、transformers 5.12.1 等实际数据栈版本。NeMo、recipe 和原生内核一起解析。锁不继承通用推理镜像的约束 override；不安装整个 Marin 的训练/eval workspace，也不把它们的可选依赖当作 L0–L2 的必需条件。

| 实际约束 | 本环境处理 | 必须验证的边界 |
| --- | --- | --- |
| datasets 5.0.1 要求 fsspec ≤2026.6.0；旧 s3fs 2025.12.0 固定 fsspec 2025.12.0 | 按 Marin 选 fsspec 2026.6.0，配 s3fs 2026.6.0，其原始范围为 ≥2026.6.0、<2026.6.1 | 安装依赖检查；S3 远端凭据/I/O 另验，不能用本地 Parquet 冒充 S3 验收 |
| RAPIDS 26.8 要求 Numba <0.65，vLLM 0.22 要求 0.65 | GPU 使用 Marin Numba 0.63.1；本轮不选择 vLLM | 实际 JIT、GPU exact/fuzzy；不能忽略上限 |
| Torch 2.11 要求 setuptools <82；Marin 使用 setuptools 84.1.0 | 采用 Marin CPU Torch 2.13.0，其原始要求为 setuptools ≥77.0.3，保留 84.1.0 | CPU Torch 导入和所用 NeMo 路径；这不是 Torch CUDA 推理环境 |
| Marin 锁中 Pandas 2.2.2；Ray Data 2.60.1 要求 ≥2.2.3 | CPU 使用最小兼容补丁 2.2.3；Ray/Xenna 使用已运行过项目 CPU 验证的 2.60.1/0.2.0 | 与固定 Marin 的正文、字段、保留/排除和 Parquet 读写对照；2.2.2 不能强制同装 |
| 当前 NeMo shuffler 必需的 cudf-streaming 只有26.8系列；配套 cuDF 要求 Pandas ≥3.0、<3.0.4a0 | GPU 组明确用 Pandas 3.0.3；CPU/GPU 的交接仍是同一 Parquet/ArtifactRef 契约 | 共同操作输出对照、真实 shuffle/去重/溯源；不盲降 RAPIDS 或改写 NeMo shuffle 框架 |
| NeMo 通用安装把 Torch 指向 cu130 | 该独立环境用官方 CPU wheel 的 URL＋SHA，`no-sources-package=["torch"]` 仅关闭该包的继承源路由 | 保持原始版本要求；这不是 dependency override。其他功能族的源配置不变 |

GPU 的 CUDA 用户态集合固定 `cuda-toolkit=13.3.1`，RAPIDS 仍使用该 checkout 的 `deduplication_cuda13`。Torch 保持 CPU 版：当前 GPU 去重由 cuDF/MPF/cuGraph 执行，避免引入另一套 Torch CUDA 库。宿主驱动不能由镜像安装；需要在真实设备上核验，不能把成功解析当作驱动/ABI 验收。

## 构建与原生内核身份

[image-spec.json](environment/image-spec.json) 固定 Linux amd64、Python 3.12.16、Python/Rust/uv 三个基础镜像的官方 digest、Rust 1.94.0 和 uv 0.13.0。Debian 系统包从 `20261203T000000Z` 的冻结快照安装。`cargo_build_jobs=2` 是 Rust 编译并发任务数；`source_date_epoch=946684800` 只规范化包归档时间戳，不代表数据或代码创建时间，也不改变处理语义。

先用标准库准备原生源码，再生成或检查锁：

```bash
python recipes/pretrain/environment/prepare_native.py
NO_VCS_VERSION=1 uv lock --project recipes/pretrain/environment --check
```

准备器仅在 checkout 外的 `../curator-pretrain-native/marin` 新目录工作；目录存在时拒绝覆盖。固定源码归档 SHA 在 [native-source.json](environment/native-source.json)。为满足该提交声明的 native nightly floor，调用 Marin 自带 release helper，把 Python/Rust 的构建版本统一标为 `0.1.14.dev44059082845`，同步 Cargo.lock 的根包版本，并将 native pyproject 的动态版本冻结为相同静态值，保证 `uv lock --check` 可复核。仅四个打包文件的版本声明改变，算法源码及 Cargo 依赖版本不变。`source-identity.json` 保存全部来源与变更前后 SHA，不用同名公共包替代 pinned kernel。

[Dockerfile](environment/Dockerfile) 先按锁装构建工具，再按同一锁安装 NeMo editable checkout、recipe 和原生依赖。随后生成原生 wheel 并记录 SHA；仅将这对已解析、同版本的本地产物重新安装为实际运行二进制，`--no-deps` 不用于解决版本冲突。最终必须通过 `uv pip check` 和既有 native hash/CleanText/MinHash/band 对照。镜像不包含模型权重、语料或处理输出。

运行组选择：默认 `uv sync --project recipes/pretrain/environment` 为 CPU；GPU 使用 `--no-default-groups --group cuda13`。镜像另选固定 `build/notebook` 组，用于原生构建与 Crater Jupyter 入口，不选择 `all` 或全部开发/测试组。`NO_VCS_VERSION=1` 让发行包版本稳定；真实 Git commit、工作区差异和源码 SHA 仍单独记录，不隐藏实现身份。

无本地 Docker 时可由 Crater 构建。先把改动推送到目标仓库，使用完整40位 commit 渲染：

```bash
python recipes/pretrain/environment/render_dockerfile.py --revision <commit> --profile cpu --output /absolute/output/cpu.Dockerfile
crater image build dockerfile --file /absolute/output/cpu.Dockerfile --name <new-image-name> --tag <candidate-tag> --archs linux/amd64
```

`--profile` 是 cpu/cuda13 的运行组；`--revision` 固定实际源码；`--output` 必须是仓库外的新文件；name/tag 是本次新候选身份，不能覆盖正在使用的标签。渲染后的 Dockerfile 无需本地构建上下文，按固定 commit 获取代码。常规 Docker 可用 `docker build --platform linux/amd64 - < /absolute/output/cpu.Dockerfile`。

[Pretrain runtime image](../../.github/workflows/pretrain-runtime.yml) 在相关 PR 上分别构建 CPU/GPU 镜像，也可手动选择运行组。紧凑的 `pretrain-runtime-<profile>-<run>` 报告保留14天，含日志、安装包、原生 wheel、系统清单及 image ID；通过构建后的候选 Docker archive 与 SHA 单独保存为 `pretrain-image-<profile>-<run>`，保留7天，需在过期前移入已授权的持久化镜像仓库。archive SHA、CI image ID 与 registry 发布 digest 是不同身份。两种运行组都运行公共 JSONL/Parquet Reader、Modify/Score/Filter/Writer、Xenna worker 与异常回传及合成主线；cuda13 组内的 CPU 用例和无设备依赖检查不替代真实 GPU 去重。Crater 原生构建失败且无法读取日志时，保留失败记录，再用独立构建入口取得可检查的错误；不要重复申请相同失败任务。

## 贡献者在 Crater 怎样使用

Harbor 用于存放和分发镜像，**不是 CLI 申请 GPU 或执行测试的前提**。尚未私有发布时，可在已授权的现有基础镜像中，从固定源码准备原生构建工具与联合锁环境，再以实际安装报告、源码 SHA 和设备结果验收；这是派生验证环境，不能标成已发布的团队镜像。CLI 卡资源与 image registry 发布分别检查，当前平台会把1卡请求扩大到12 CPU/224Gi，不能只看提交参数。

1. 从已验收发布记录选择正确的 CPU/GPU 镜像并固定 digest。不能用 `latest` 代替发布身份；未有 GPU 验收的候选不作为默认主线环境。
2. 数据、缓存、日志和 tracking root 挂到已确认的个人持久化路径。`team/Data` 及别名仍遵守只读/明确授权规则，不因选择镜像自动获得写权限。
3. 使用镜像内 `/opt/Curator`，先执行 `python -m curator_pretrain environment-report --check-dependencies`，再对真实配置执行 `preflight --config ... --until <stop>`，随后运行主线。
4. CPU 镜像在默认 normalize 源内 exact、跨源 dedup 等需要 GPU 的位置应明确停止。不能为了消除报错而改来源 profile、阈值或例外。
5. 开发时挂载 NeMo 和 recipe 的同一 checkout，记录为派生环境。改变锁、依赖或实现后重新验证，不沿用原发布镜像的验收声明；旧运行继续使用原 digest。

`environment-report` 给出实际 Python/安装包、联合锁 SHA、构建 manifest 和匹配状态；`--check-dependencies` 执行当前解释器的 `uv pip check`，失败返回非零。`capture_code` 自动把这份环境身份写入运行/产物审计，复用身份也包含它。`CURATOR_IMAGE_REFERENCE` 可声明本次选择的镜像，但标为 `caller_declaration`；镜像内部无法凭自己取得最终 registry digest，未知保持 null/unknown。真正的发布 digest 与运行 pod 的 imageID 必须另由平台记录核对，不能把环境变量伪装成已验证值。

## 环境改动如何验收与发布

新依赖通过 PR 修改环境声明和锁；来源/算法规则继续遵循 [Marin 对照](MARIN_ALIGNMENT.md)。依次交付干净构建、原始 metadata 依赖检查、真实 Reader/来源构造与 NeMo Pipeline、Ray worker/异常回传、Marin 内核对照和逐文件标签/lineage 证据。GPU 另做 actual exact、LSH、connected components、containment 与输出选择；CPU import 不替代 GPU 执行。

所有报告固定源码、基础镜像/成品 digest、锁 SHA、Python/原生包、架构、输入身份和真实结果；GPU 加驱动和设备。共同操作用同一冻结样例比较 CPU/GPU 输出。临时脚本、样例和缓存放仓库外，保留紧凑报告后清理。隔离合成去污不授予生产 L2；完整 Pool/Eval 门槛和 L0–L4 定义不变。

候选只在实际验收后登记为团队默认环境，保留旧 digest 复现与回退。构建失败、GPU/资源等待或 registry 尚未可写时保留明确状态，不发布一个看似可用的地址，也不重启现有其他作业。
