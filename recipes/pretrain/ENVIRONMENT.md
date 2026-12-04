# L0–L2 统一运行环境：Marin 优先

**Marin 的固定源码、处理语义和数据依赖优先，NeMo 适配这些版本。** 不通过忽略包上限或强制安装来声称兼容。当前范围为 L0–L2；训练、vLLM、音视频推理和整个 Marin workspace 的可选环境不加入这一数据运行组。

依赖入口是 [environment/pyproject.toml](environment/pyproject.toml)，解析结果是 [environment/uv.lock](environment/uv.lock)，逐项 Marin 基线与明确偏差是 [marin-baseline.json](environment/marin-baseline.json)。参考提交固定 `e19b29901a8da95c5898d38973448ecf61509fa2`。默认`cuda13`是完整L0–L2运行组，同时执行CPU阶段和GPU去重；`cpu`只供无卡组件检查，两者使用同一联合锁和公共数据栈。

## 当前验收状态

本轮新锁已经真实解析；锁文件基线检查及版本／wheel 身份偏差拒绝已通过。新的 Linux 安装、NeMo worker、GPU kernel 和完整镜像发布仍需逐项验收，不能继承旧环境的通过状态。

2026-12-04的平台证据：当前单卡开发镜像提供 Python3.12.3、H100 和驱动590.48.01，个人共享空间内按冻结锁独立安装；基础镜像的旧 Python 包不进入该环境。安装和实际算子验收在当前作业完成，不以构建#17为前置条件。#17失败且日志接口40301、GitHub Actions禁用属于镜像发布通道的历史限制，不能作为依赖兼容性通过的证据。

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

网络受限时，临时下载可以使用基线中明确列出的 `mirror_urls`；版本、文件名和原始SHA-256必须保持一致，记录实际URL及校验结果。正式锁继续保留官方来源，环境检查仅接受已声明镜像与相同哈希；任意下载地址、其他构建或缺失哈希均不通过。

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

先使用已能启动的 Python3.12/PyTorch 开发镜像，具备 gcc/g++、Git；不要选择只有 Python 的 slim 镜像来编译 native 内核。UV0.13.0为运行环境管理工具；默认安装无需Rust。只在个人 shared 新建源码、缓存、环境和报告目录，设置 `UV_PROJECT_ENVIRONMENT` 与 `UV_CACHE_DIR` 指向这些目录，不改现有下载或训练环境。然后按上面的顺序先装 build 组、再安装完整运行组。

实际验收依次为：`environment-report --check-dependencies` 检查已安装版本及来源 → NeMo CPU Reader/Modify/Score/Filter/Parquet Writer 和 Ray/Xenna worker → 一卡原生 Exact、MPF/RMM 分区及 fuzzy 所用 GPU 组件。公共 CPU 用例复用 [现有 workflow](../../.github/workflows/pretrain-runtime.yml)；中间验证脚本和样例只写仓库外。单纯 `import` 或安装成功不能代替实际算子执行。

每次安装记录源码、锁 SHA、Python、设备和驱动；错误报告保留到个人持久化目录。通过后再固化镜像，不以镜像构建编号作为前置条件。**开发机快照不会自动包含共享盘中的 virtualenv 或 editable checkout。** 若采用“保存开发机镜像”，应先将已验证依赖和非 editable 的 NeMo/recipe wheel 安装到平台会保存的容器环境或明确支持的 user-site，重新验证后再保存。共享盘继续只放代码、数据和运行产物；不能把自己个人路径上的 editable 链接分享给团队当作完整环境。
