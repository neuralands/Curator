# L0–L2 统一运行环境：Marin 优先

**Marin 的固定源码、处理语义和数据依赖优先，NeMo 适配这些版本。** 不通过忽略包上限或强制安装来声称兼容。当前范围为 L0–L2；训练、vLLM、音视频推理和整个 Marin workspace 的可选环境不加入这一数据运行组。

依赖入口是 [environment/pyproject.toml](environment/pyproject.toml)，解析结果是 [environment/uv.lock](environment/uv.lock)，逐项 Marin 基线与明确偏差是 [marin-baseline.json](environment/marin-baseline.json)。参考提交固定 `e19b29901a8da95c5898d38973448ecf61509fa2`。默认`cuda13`是完整L0–L2运行组，同时执行CPU阶段和GPU去重；`cpu`只供无卡组件检查，两者使用同一联合锁和公共数据栈。

## 当前验收状态

**2026-12-05：统一源码环境已安装并通过实际 Crater CPU/GPU 验收；完整镜像尚未构建发布。** 验收代码固定为 `c46818af6a0970eafaef4686acf88de05ff341b1`，预训练联合锁 SHA-256 为 `fe6b58519babb0e1bda6326dd99fd33a706690e9544d3499f5e89710d2852800`。272项锁解析条目中，本次 `build+cuda13` 实际安装212包；两者不是同一个计数。

测试使用个人隔离 virtualenv、Linux x86_64、Python3.12.3、H100和宿主驱动590.48.01；CUDA driver API为13.1，实际用户态runtime为13.2。基础镜像原有Python包不进入该环境。专属作业 `sg-yibo-xu-261205-71599` 的依赖报告、CPU主线和最终GPU流程均返回0，测试后自然退出。

| 实际检查 | 结果及范围 |
| --- | --- |
| 安装、版本和来源 | `uv pip check` 检查212包通过；Marin基线、冻结锁、自定义wheel及18个真实安装文件SHA检查通过，无错误 |
| Marin native 内核 | 实际XXH3-64/128、Unicode CleanText、MinHash和26-band LSH固定向量通过；不修改固定Marin源码 |
| NeMo CPU worker | 实际JSONL/Parquet Reader、Modify、Score、Filter、Parquet Writer、独立Ray worker和异常回传通过 |
| CPU主流程 | 在同一运行环境完成Normalize/Clean、P=2与空片、sublabel/逐文件标签、复用、属性join及错序拒绝、完整fragment恢复、外部归并与配额、失败前缀证据；322.03秒，退出0 |
| GPU Exact | 原生Exact两种async/pool内存模式均通过输出断言；预计算XXH3键、代表优先级及Parquet输出符合样例预期 |
| GPU Fuzzy执行链 | 实际MinHash、LSH、MPF/RMM、RAFT、cuGraph连通分量和重复记录识别通过；最终独立流程127.70秒，退出0，Ray关闭正常 |

CPU主流程沿用Marin Code来源的源内exact例外。GPU Fuzzy样例验证运行库与原生执行器互通，**不证明NeMo原生MinHash与Marin签名字节相同**；正式Marin路线仍使用既有Marin特征适配。小样例覆盖内存接口，不等于强制显存溢出压力测试。完整参考Pool/Eval、生产L2、真实来源覆盖、TB/多节点规模及L3另验。

报告与原始日志保留在个人运行目录 `/mnt/shared/user/yibo.xu/curator-marin-runtime-20261204/`，汇总文件为 `exclusive-final-acceptance.json`。镜像Dockerfile固定Python3.12.16，其干净构建与发布仍须另验；本次Python3.12.3源码环境通过不替代镜像digest。构建#17及其日志40301、GitHub Actions禁用是历史发布限制，本次验收通过专属CLI作业完成。

| 目标 | 执行范围 | 额外验收 |
| --- | --- | --- |
| `cpu` | L0、Reader、来源转换、规则处理、标签、追踪和适用的去污内核 | 实际 NeMo Reader/Modify/Score/Filter/Writer、Xenna/Ray worker 与异常回传 |
| `cuda13` | 上述能力，加 NeMo 源内 exact、跨源 exact/fuzzy、shuffle 和连通分量 | 实际 GPU 读写、分区、spilling、exact、LSH/图计算、containment 与输出选择 |

**构建、CPU 执行、真实 GPU 算子和 registry 发布分别验收。** 旧 `0.15` 候选的 CPU214/GPU284 安装和公共 CPU 回归属于历史证据；其 Pandas 2.2.3/3.0.3、Ray 2.60.1 和 PyPI Resiliparse 2.1.0 不符合本轮更严格的基线，不作为新环境的通过声明。历史运行见 [Marin 对齐记录](MARIN_ALIGNMENT.md)。

## 版本选择与冲突处理

| 共有依赖或边界 | 本轮处理与定义 |
| --- | --- |
| Pandas | CPU/GPU 均固定 Marin `2.2.2`；不再分别使用 2.2.3 和 3.0.3 |
| NumPy / PyArrow | 固定 `2.3.5 / 23.0.1`；Arrow 物理列和 large_string 契约不变 |
| datasets / fsspec / s3fs | 固定 `5.0.1 / 2026.6.0 / 2026.6.0`；S3 认证及远端 I/O 另外验收 |
| regex / xxhash / msgspec | 固定 Marin `2026.1.14 / 3.6.0 / 0.20.0`；避免匹配和路由库静默漂移 |
| Resiliparse | 固定 Marin 自定义索引的 `0.17.2` wheel，使用 HTTPS URL 和 SHA-256；同名 PyPI 包不能替代 |
| Ray Data | NeMo 最低版本放宽至 `2.55.1`，运行组明确固定该版本，其原始 metadata 允许 Pandas 2.2.2；实际 backend 必须重新验证 |
| Xenna State API | 主线为 Xenna 自建 Ray 时启用 dashboard 的 StateHead API；Ray2.55在关闭dashboard时只加载UsageStatsHead。已有外部集群仍由其所有者配置，主线只验证，不修改外部集群 |
| Ray 生命周期 | 仅关闭自己创建的head；先用`ray.shutdown()`断开driver，再停止其GCS，避免算子成功后driver以非零退出。借用的外部head不停止 |
| RAPIDS | 预训练 GPU 组选择 `26.6.*`；26.8 要求 Pandas 3。NeMo 薄兼容层调用26.6已有 MPF partition/spill/RMM 接口，保留26.8原路径，不重写 GPU shuffle 算法 |
| cuGraph 二进制来源 | `libcugraph-cu13` 和 `pylibcugraph-cu13` 显式绑定 NVIDIA 官方索引，锁定26.6.0实际wheel及SHA。PyPI同版本的sdist是下载占位包，不能当作实际算子；基线检查拒绝退回该占位包 |
| Hydra / OmegaConf / ANTLR | `1.4.0.dev1 / 2.4.0.dev4 / 4.11.0`；按真实依赖范围求交，避免旧 Hydra 强制 ANTLR4.9 |
| Numba / CUDA toolkit | 固定 Marin `0.63.1 / 13.2.1`；GPU 用户态库按同一锁安装，宿主驱动单独检查 |
| Torch / transformers | 保留 Marin CPU Torch `2.13.0` 官方 wheel＋SHA 和 transformers `5.12.1`；GPU 去重依靠 RAPIDS，不额外引入 Torch CUDA 推理栈 |
| Click 的明确偏差 | Marin 锁为8.3.1，其配置允许≥8.3.1；huggingface-hub1.21要求≥8.4。按两个原始范围的交集解析，记录在基线的 `marin_permitted_updates`，不覆盖包 metadata |
| CUDA Python 绑定的范围 | `cuda-core>=0.5.1,<1.0`、`cuda-bindings>=13.0.1,<13.3` 供 NeMo/RAPIDS26.6使用。Marin L0–L2没有这两项直接要求；它们不同于完整 workspace 的推理/训练锁值，记录于 `nemo_extension_compatibility`。不宣称本镜像可运行该 workspace 的全部 GPU 推理功能 |

基线中的 `shared_versions` 是两套依赖交集中的固定版本；只约束实际被选中的包，不为满足清单而安装未使用的 notebook/eval 模块。其他明确兼容范围同样写入锁，结果可复现。`marin_baseline_report` 同时检查锁、已安装版本与自定义 wheel 的 URL/SHA；`environment-report` 和正式预检均消费该政策。未声明的新偏差必须提交 PR，并带安装和运行证据。

## 源码准备和安装

默认安装直接复用[逐文件核验的官方 native wheel](environment/native-wheel.json)及仓库内未改写的 Marin Python 绑定，不需要每位使用者重新编译 Rust。在检出的Curator根目录执行下列命令，使用一个新的个人运行目录。使用独立的预训练环境；不要先同步根 `all` 再追加安装，它会引入其他功能族的推理约束。

```bash
export CURATOR_RUNTIME_ROOT="/mnt/shared/user/<用户名>/curator-runtime"
export UV_PROJECT_ENVIRONMENT="$CURATOR_RUNTIME_ROOT/venv"
export UV_CACHE_DIR="$CURATOR_RUNTIME_ROOT/uv-cache"
NO_VCS_VERSION=1 uv lock --project recipes/pretrain/environment --check
NO_VCS_VERSION=1 uv sync --project recipes/pretrain/environment --frozen --no-default-groups --only-group build
NO_VCS_VERSION=1 uv sync --project recipes/pretrain/environment --frozen --no-default-groups --group build --group cuda13 --no-build-isolation
```

Python wrapper 来自固定 Marin `lib/dupekit`，保留原始0.1.2及全部字节，校验列在[Marin基线](environment/marin-baseline.json)。Native固定0.1.14.dev44059082845的官方wheel及SHA。官方sdist的7个Rust文件、版本标记后的Cargo.toml和Cargo.lock与固定源码逐字节一致；[native-wheel.json](environment/native-wheel.json)记录对照与PyPI官方发布记录。安装后还必须运行既有native golden vectors和实际算子验证，不把源码对照当运行通过。

网络受限时，临时下载可以使用基线中明确列出的 `mirror_urls`；版本、文件名和原始SHA-256必须保持一致，记录实际URL及校验结果。正式锁继续保留官方来源；任意下载地址、其他构建或缺少基线整包SHA均不通过。安装器是否记录PEP610归档哈希按下一段单独验证。

部分uv安装会把PEP610的`archive_info`留空。此时必须逐项核对基线`installed_files`列出的真实安装文件SHA，而不是放行空字段；这些文件指纹从整包SHA已验证的官方wheel生成，包括二进制、包代码和发布元数据，排除安装器生成的RECORD。

仅重建原生内核时，才运行 `python recipes/pretrain/environment/prepare_native.py`，它只写checkout外新建的`../curator-pretrain-native/marin`，不覆盖旧目录，并核对归档SHA。Rust1.94.0与`native_rebuild`工具组仅用于这一显式维护路线。

`NO_VCS_VERSION=1` 仅固定发行包 metadata，Git commit 和源码 SHA 仍单独追踪。上例安装统一 L0–L2 GPU 运行组；CPU 组件也使用同一份数据依赖。仅做 CPU 检查时把第二条安装命令的 `--group cuda13` 换成 `--group cpu`。`build` 是构建工具组，`notebook` 是可选 Jupyter 入口。组名不是硬件验收标记。不要改变来源 profile 或去重参数来绕开 GPU 缺失。

## 镜像构建与平台发布

[Dockerfile](environment/Dockerfile) 使用一个固定 Python 基础镜像，按 SHA 获取 uv wheel，默认复用已经核验的 Marin native wheel，避免构建必须另外拉取 GHCR uv/Rust 基础镜像。工具版本、归档 SHA 和冻结 Debian 快照见 [image-spec.json](environment/image-spec.json)。`cargo_build_jobs=2` 是 Rust 编译并发数；`source_date_epoch=946684800` 用于规范化归档时间，不代表数据或代码创建时间。

```bash
python recipes/pretrain/environment/render_dockerfile.py --revision <40位commit> --profile cuda13 --output /absolute/output/l012.Dockerfile
crater image build dockerfile --file /absolute/output/l012.Dockerfile --name <image-name> --tag <new-tag> --archs linux/amd64
```

`revision` 固定源码；`profile` 选择运行组；输出文件和临时报告放仓库外。Crater 的 Dockerfile 构建应在非 Default 项目提交，平台负责向管理员管理的 Harbor 入库，**用户无需创建 Harbor 或申请管理员凭据**。CLI 申请 GPU 与发布镜像是独立操作。

Crater 新建的网页 Dockerfile 构建由平台自动提供 GitHub HTTPS 代理；CLI 的 Dockerfile 提交也已在构建 #49 实测通过。保留原始 `https://github.com/...` 地址，在每个需要下载的构建阶段保留不带默认值的 `ARG https_proxy`；无需填写代理地址、密码或重写 GitHub URL。失败后使用新标签重提，不能将旧失败记录当成新构建。镜像构建不需要先申请一张 GPU；运行 CUDA 验收时再申请单卡作业。

Crater 推荐加 `--crater-mirror --tuna-mirrors` 生成平台构建文件。`crater_mirror` 使用平台支持的 `python:3.12-slim` 基础镜像入口，实际 Python 与 Debian 系列仍需检查；`tuna_mirrors` 选择清华下载入口。`domestic_mirrors` 是另一个可选的阿里云入口；两种镜像选项不能同时开启。GitHub 仍使用原始 HTTPS 地址，由平台提供访问通道。

阿里云不可用时使用上述清华入口，无需额外启用手动代理。它从 Marin 官方 GitHub 的 `gh-pages/wheels` 读取同一个 Resiliparse wheel；canonical 锁中的版本和 SHA-256 保持不变。该分支会移动，实际下载必须通过已冻结的文件 SHA，不能仅凭版本号替换为 PyPI 的同名包。NVIDIA、PyTorch 等专用来源继续使用其锁定地址。

Marin wheel 的允许下载地址登记在 [marin-baseline.json](environment/marin-baseline.json) 的 `sources.*.mirror_urls`，必须与 transport 配置同步。这里的 URL 仅表示批准的下载位置；校验器还检查归档 SHA（安装器保留时）以及固定的安装文件 SHA。新增地址不改变 canonical URL、包版本或原有文件哈希。2026-12-05 的实际构建已完成270包安装并通过 `uv pip check`；完整镜像仍需通过这些产物身份检查、打包及运行验收。

若 APT 日志显示连接 IPv6 地址时 `Network is unreachable`，可加 `--apt-force-ipv4`。该布尔选项默认关闭；开启后只对两个构建阶段的 APT 下载设置 `Acquire::ForceIPv4=true`，不修改宿主机 DNS、代理例外或 IPv6 配置，也不取消 TLS 与仓库签名校验。DNS 仍需提供可达的 IPv4 地址。

源码获取只 fetch 指定的完整提交，`depth=1` 表示不下载其祖先历史；使用 HTTP/1.1 并最多尝试两次，以减少代理连接的中断影响。成功后验证实际 Git HEAD 等于请求 SHA；TLS 和提交校验继续执行。两次仍失败时停止本次构建，不在失败目录发布镜像。

大型仓库可以把源码获取单独构建成缓存镜像，再按发布后的 digest 继续安装。实际构建 #49 使用原始 GitHub URL、`--filter=blob:none` 和 sparse checkout：前者按需获取文件内容，后者只展开 `nemo_curator/`、`recipes/pretrain/` 以及 Git cone 模式保留的根目录文件；文档和测试目录未装入该缓存。`depth=1` 只取目标分支尖端的提交；因此从 `main` 拉取后仍须断言实际 HEAD 等于请求的完整40位 SHA，不能用移动的分支名代替版本。该次源码拉取约11秒，实际 Git tree 和 canonical 锁 SHA 也已核对。源码缓存只解决传输，不代表依赖安装或运行验收完成；应用需要其他目录时须显式加入 sparse 路径并重新验收。

若构建端的 GitHub 通路不稳定，可使用[本地源码快照工具](environment/source_snapshot.py)，从已存在的 Git checkout 导出提交，并给 renderer 加 `--local-source`。该布尔选项默认关闭；开启后从真实 Docker 构建上下文读取源码与可选 wheel 缓存，取消构建中的 GitHub fetch。它**要求 Docker CLI 或支持完整上下文的构建器**；Crater 网页和当前 CLI 的 Dockerfile 编辑接口只接收 Dockerfile，不能单独粘贴含 `COPY` 的文件并假设本地文件已上传。

```bash
python recipes/pretrain/environment/source_snapshot.py record --repository . --revision <40位commit> --output /absolute/new-context
python recipes/pretrain/environment/render_dockerfile.py --revision <同一commit> --profile cuda13 --local-source --tuna-mirrors --apt-force-ipv4 --prefetch-binary-wheels --output /absolute/new-context/Dockerfile
docker build --platform linux/amd64 --tag <private-image:new-tag> /absolute/new-context
```

`repository` 是现有 Git 仓库；`revision` 是已提交代码的完整40位 Git SHA，未提交改动不进入镜像；`output` 必须是 checkout 外尚不存在的新目录。工具不访问 GitHub、不下载训练数据，生成 `source.tar.gz`、`source-provenance.json`、还原工具及空 `wheelhouse/`；已有冻结 wheel 可复制到该目录，安装仍逐文件核对锁中的 SHA。

快照中的 `source_commit` 固定真实 commit 对象，`source_tree` 固定 Git 跟踪文件的正文、路径及模式，`git_commit_object_base64` 保存真实 commit 对象的原始字节；还原时验证三者属于同一提交。`archive_sha256` 是完整压缩归档的 SHA-256，`archive_bytes` 是其字节数。压缩归档上限2GiB、解包内容上限4GiB，每个 Git 操作最多180秒；超限或不匹配都停止。还原必须保留符号链接，尤其是 `configs/` 中的来源配置链接；把链接展开成普通文件会改变 Git tree。还原目录必须为空，且最终 checkout 必须干净；只修改 HEAD 字符串不构成源码身份验证。归档只表示浅 checkout，未携带祖先历史。

本地快照解决源码获取，不等于依赖完全离线，也不代替运行验收。运行镜像仍必须包含自己的 `/opt/Curator`、`/opt/venv` 和 build manifest。2026-12-05 已实际发布无 Aliyun 的工具链、固定 NVIDIA wheel 缓存和绑定 `75ec17b5eb3c6d182aaa7e7d4583402d0a5a4a60` 的源码缓存；源码通过平台代理拉取，已无需本地上下文。完整环境正在独立构建，不能把这些缓存镜像称为最终验收结果。

若 PyTorch 或 NVIDIA 大 wheel 的单流下载缓慢或因 TLS 中断反复重下，可加 `--prefetch-binary-wheels`；该布尔选项默认关闭。`cpu` 安装预取 canonical 锁中的唯一 PyTorch 直接 wheel；`cuda13` 另从 `marin-baseline.json` 的 `nemo_binary_wheels` 取两个 NVIDIA 二进制。它复用同一个 Range 下载器，核对原始 URL、完整 SHA 和真实分片响应，再临时将这些下载地址映射到本地文件，继续执行 `uv sync --frozen`。PyTorch 的版本、URL 和 SHA 直接从冻结锁读取，不另设一份版本参数；URL 中的 `%2B` 解码为缓存文件名中的 `+`。包版本、索引身份和原始哈希不变，安装结束恢复 canonical 文件。预取缓存位于构建缓存目录，不复制进运行镜像；下载证据写入 `transport.json`。已有合法缓存继续复用，缺少或歧义的 PyTorch wheel 定义会停止预取。

分片参数统一位于 [image-spec.json](environment/image-spec.json) 的 `artifact_range_download`：`chunk_bytes=2097152` 是每片的最大字节数；`max_workers=16` 是单个文件的并发请求上限；`attempts_per_chunk=3` 是每片包含首次请求的总尝试次数；`timeout_seconds=40` 是单次请求的套接字超时秒数；`retry_delay_seconds=1` 是递增重试等待的基础秒数；`max_artifact_bytes=2147483648` 是服务端声明总大小的字节上限。各值必须为正整数。调整它们影响下载吞吐和资源，不改变整包哈希验收。服务端必须精确返回206及对应 `Content-Range`；缺片、长度变化或整包 SHA 不符都停止安装。

已有冻结 wheel 时，可设置构建进程的 `CURATOR_BUILD_WHEELHOUSE` 为该只读缓存目录，默认不设置。安装器只复用文件名及完整 SHA 同时匹配 canonical 锁的 wheel；缺失文件继续走所选下载通路，已存在但哈希不符则停止，不因存在源码包缓存就切换为源码编译。Marin 两个受保护的直接 wheel 只有复制到 `mirror_urls` 批准的容器内 `source-wheels` 路径后才允许离线安装；运行检查同时核对该归档的完整 SHA 和18个受保护文件 SHA，不能依赖容器外的源文件或符号链接。

uv0.13 的本地 wheel 锁使用 `source.path` 表示归档的绝对路径、`wheels[].filename` 表示归档文件名；远程 `source.url`／`wheels[].url` 不能直接填入 `file://`。安装器临时转换这两个字段及对应的依赖位置，保留全部包版本和归档 SHA；每个包只允许选择一个已校验的本地 wheel。canonical 锁与项目配置在成功或失败后恢复，原始下载来源、实际位置和哈希写入 `transport.json`。虚拟环境应使用 copy 模式放在容器自己的 `/opt/venv`，源码保持 `/opt/Curator`，共享盘只提供构建输入及验证日志。

如果 Dockerfile 构建被平台中止，也可使用 CLI 支持的自定义作业快照：先准备含系统工具、冻结 uv 和指定源码的 bootstrap 镜像，在专属作业中安装完整环境，写 build manifest，并执行 CPU／GPU 验收；通过后运行 `crater job snapshot <作业名>`。待快照制作成功再停止原作业，并从新镜像验证自包含路径。bootstrap 镜像不表示完整环境已完成，挂载盘中的 virtualenv 或 editable 源码不会自动随快照保存。

仅设置 `PIP_INDEX_URL` 不会替换 `uv.lock` 中已冻结的文件地址。固定的 uv0.13.0 尚不支持新版 proxy-index；[install_runtime.py](environment/install_runtime.py) 因此在安装期间映射 PyPI 下载 URL，并为已校验的本地 wheel 使用上述 uv 格式，保持版本与 SHA-256 不变，结束或失败时恢复 canonical lock 和项目配置。先安装 build 组，再安装运行组和可选 notebook 组；不绕过源码包的构建依赖。`transport.json` 记录 canonical／实际下载锁的 SHA、URL 映射、已完成命令和恢复状态。原生 wheel 另按官方 SHA 核对，下载来源写入独立记录。

国内 Debian 模式使用所选同一 suite 的在线镜像，不能将其宣称为 `image-spec.json` 中的日期快照。实际系统包清单进入构建产物，最终可复现引用以发布后的镜像 digest 为准；Marin 基线和 Python 联合锁不因下载源改变。

`--crater-egress-proxy` 保留为旧平台的显式兼容选项，不是当前 Crater 构建的必需参数。仅在管理员确认该次构建需要此设置时启用：它将 `http_proxy`／`https_proxy` 构建 ARG 的默认值写为 `http://127.0.0.1:17892`，不写入运行镜像 ENV。当前正常路线使用平台注入值，不固定代理地址；普通 Docker／集群作业不应开启此兼容选项。APT 更新任一源失败即停止，避免使用旧索引继续安装并掩盖 DNS 错误。

实际是否经过代理还取决于平台的 `NO_PROXY`；探针应使用与安装相同的路由和 TLS 校验。2026-12-05 的构建探针已验证清华／中科大／官方 Debian 和 PyPI 通路可达，但网络探针成功不等于完整镜像已安装、发布或完成运行验收。新的下载通路仍须完成实际安装、依赖检查及镜像运行验证。

若平台不能读取默认官方基础镜像，可用 `--python-image <平台可读的镜像@sha256:...>`，并用 `--debian-suite bookworm|trixie` 指定该镜像的真实 Debian 系列。覆盖必须固定 digest；构建会检查 Python3.12.16、amd64 和操作系统系列，并记录实际声明的 base。不能把 bookworm 的系统源配置混装到 trixie。镜像成品 digest 由平台返回，镜像内的声明不是发布证据。

构建顺序是：固定系统工具 → 校验冻结的绑定源码和官方native wheel → 联合锁安装 → `uv pip check` → Marin 基线和内核检查 → 写 build manifest。镜像不包含语料、模型权重或处理结果。构建失败时读取实际日志；无日志权限应保留阻塞原因，不重复提交相同失败任务。

## 贡献者运行规则

1. 选择已验收的 CPU/GPU 发布记录并固定 digest；候选或 `latest` 不替代发布身份。
2. 数据、代码、缓存、日志和 tracking root 默认写个人 `/mnt/shared/user/<用户名>/`。团队目录及别名遵守只读/明确授权规则，选择镜像不会增加写权限。
3. 使用镜像内同一 checkout 的 NeMo 和 recipe，先执行 `python -m curator_pretrain environment-report --check-dependencies`，再执行真实配置的 `preflight` 和主线。
4. 挂载修改后的源码或更换锁即为派生环境，需重新验收；保留旧 digest 供复现和回退。
5. Crater 运行容器可能为非 root，不能假设能 `apt-get`。新增系统依赖写入 Dockerfile，通过平台构建；不要修改其他作业的运行环境。

`environment-report` 保存安装包、联合锁 SHA、Marin 基线 SHA、构建 manifest 和匹配结果；错误返回非零。`capture_code` 将环境身份加入运行和复用身份。`CURATOR_IMAGE_REFERENCE` 仅是调用者声明，真正 digest 和 pod 的 imageID 由平台另行核对。

## 修改后的验收

PR 应交付依赖解析、干净 Linux 安装、`uv pip check`、基线偏差拒绝、真实 NeMo Pipeline/Ray worker、固定 Marin 内核对照、逐文件标签和 lineage 回归。GPU 另验证实际 MPF/RMM/spill、exact/LSH/connected-components 与输出；共享 CPU 路线在两个运行组比较相同的语义摘要。实际设备、驱动、源码、锁和输入身份全部记录。

临时验证文件和缓存留在源码仓库外。公共 CPU 通过不替代 GPU，通过合成去污不授予生产 L2，L0–L4 和 Pool/Eval 边界不变。当前范围以外的功能族另设环境与验收，不能据本运行组的通过状态宣称整个 NeMo/Marin 的所有可选功能均兼容。

## 不等待新镜像，直接在 Crater 验证

本次已验收的个人环境使用基础镜像 `harbor.harbor-system.svc.cluster.local/base/pytorchmegatron:ngc25.09-mcore0.19.0-fa2-fla0.5.1-ssh-dev`。在Crater选择该镜像：只查CPU组件可申请CPU开发机，默认源内exact及GPU工作流申请1卡任务。它与下面的个人virtualenv共同组成当前可用环境，不能把该基础镜像单独称为统一镜像。

当前账号在上述同一基础镜像中可按以下短步骤使用已验收环境；其他贡献者按前文冻结锁安装到自己的目录：

```bash
export CURATOR_RUNTIME_ROOT="/mnt/shared/user/yibo.xu/curator-marin-runtime-20261204"
export PATH="$CURATOR_RUNTIME_ROOT/tools/bin:$CURATOR_RUNTIME_ROOT/venv-l012/bin:$PATH"
export PYTHONNOUSERSITE=1
python -m curator_pretrain environment-report --check-dependencies
```

运行前清除来自其他环境的`PYTHONPATH/PYTHONHOME`，不要继承其他任务的`RAY_ADDRESS`。确认报告无错误后，继续[首次使用指南](START_HERE.md)的配置、preflight与run步骤。个人源码位于该运行目录的`Curator-source`，当前报告固定上述验收提交；更换代码或基础镜像后需重新核验。

先使用已能启动的 Python3.12/PyTorch 开发镜像，具备 gcc/g++、Git；不要选择只有 Python 的 slim 镜像来编译 native 内核。UV0.13.0为运行环境管理工具；默认安装无需Rust。只在个人 shared 新建源码、缓存、环境和报告目录，设置 `UV_PROJECT_ENVIRONMENT` 与 `UV_CACHE_DIR` 指向这些目录，不改现有下载或训练环境。然后按上面的顺序先装 build 组、再安装完整运行组。

实际验收依次为：`environment-report --check-dependencies` 检查已安装版本及来源 → NeMo CPU Reader/Modify/Score/Filter/Parquet Writer 和 Ray/Xenna worker → 一卡原生 Exact、MPF/RMM 分区及 fuzzy 所用 GPU 组件。公共 CPU 用例复用 [现有 workflow](../../.github/workflows/pretrain-runtime.yml)；中间验证脚本和样例只写仓库外。单纯 `import` 或安装成功不能代替实际算子执行。

每次安装记录源码、锁 SHA、Python、设备和驱动；错误报告保留到个人持久化目录。通过后再固化镜像，不以镜像构建编号作为前置条件。**开发机快照不会自动包含共享盘中的 virtualenv 或 editable checkout。** 若采用“保存开发机镜像”，应先将已验证依赖和非 editable 的 NeMo/recipe wheel 安装到平台会保存的容器环境或明确支持的 user-site，重新验证后再保存。共享盘继续只放代码、数据和运行产物；不能把自己个人路径上的 editable 链接分享给团队当作完整环境。
