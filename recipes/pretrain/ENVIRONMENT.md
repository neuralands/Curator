# L0–L2 统一运行环境：NeMo 原生优先

> **[第七版双入口](PIPELINES.md)**　[单域 Test](curator_pretrain/orchestration/domain_test/README.md) · [全局 Product](curator_pretrain/orchestration/product/README.md) · [验收](STREAMING_MATRIX.md)

**Domain Test 和 Product 均默认使用 DuckDB**（`candidate_backend=duckdb`）。在个人配置顶层写 `"candidate_backend": "cudf"` 可做诊断对照。数据量增大时，cuDF 可能凭并行归约和批量关联获得优势，实际收益取决于显存、传输成本和算子覆盖。 两种入口均要安装 [streaming extra](pyproject.toml)，需要 DuckDB 和 threadpoolctl。`execution.backend`、NeMo 的 Stage 以及 CUDA 依赖仍保留。请核对[回退条件](SCALING.md)。

> 主入口需要同一环境中的 NeMo、Ray、Arrow 与 GPU 依赖。启动前固定可见 GPU。既有环境收据只对应当时版本，本候选还需单卡复核。 [接入与验收](L0_L2.md)

## Domain 环境入口

六个 [Domain 包](DOMAIN_RECIPES.md) 各有 runtime/requirements/acceptance 入口，目前无额外依赖。基础锁共同解析；新增增量必须登记联合锁并检查实际安装版本。资源声明通过现有执行器和 GPU 设置接线；环境互斥时分开作业，不在一个 worker 热切换依赖。

当前依赖入口是 [environment/pyproject.toml](environment/pyproject.toml)，发布锁为 [uv.lock](environment/uv.lock)。NeMo 提供执行和原生去重；Marin 固定去污行为，不要求复制 Marin 工作区环境。

## 当前验收状态

本次新锁已完成解析。代码 `a443940` 已在现有管理员镜像、H100/RAPIDS26.6 上通过8项主测试和62项补充检查，包含真实 NeMo GPU 去重、DF聚合与去污；详见 [运行身份和范围](GPU_DECONTAMINATION.md#gpu-acceptance-20261213)。本次未安装新依赖，不能将该镜像标为新锁的已验收镜像；新锁安装、镜像构建与完整生产L2仍分别验收。CUDA 主机 C++ 对照只是辅助证据。

锁解析选择 Python 3.12 系列、PyArrow 23.0.1、Pandas 3.0.3、Torch 2.11.0+cpu、Transformers 4.57.6；RAPIDS 沿用当前 NeMo 声明的 26.8 系列。其余精确包版本和 SHA 以锁及实际安装报告为准，不手工维护第二张完整版本表。解析成功、安装成功、算子通过、完整流程通过、镜像发布是不同状态。

历史 2026-12-05 的 Python3.12/Pandas2.2.2/RAPIDS26.6 验收只覆盖当时的旧代码和锁；原记录见 [历史对照](MARIN_ALIGNMENT.md)。它不证明本次新代码或新锁已经通过。

## 版本选择与冲突处理

| 部分 | 规则 |
| --- | --- |
| 共同基础 | CPU/GPU 使用相同来源的 NeMo、recipe、Ray/Xenna、Arrow 和数据栈；暂保留 Linux amd64/Python3.12 支持范围 |
| 原生 GPU 去重 | 从 NeMo 的 `deduplication_cuda13` 能力族解析，不再另锁一套 RAPIDS26.6 并拒绝原生 extra |
| Torch | 使用官方 CPU wheel 满足 NeMo 基础依赖；本轮 GPU 运算由 RAPIDS/CuPy 实现，不需要额外的 Torch CUDA 训练栈 |
| CPU oracle | `cpu_reference` 组保留 dupekit wrapper/native；CPU 去污和旧对照需要它，CUDA 计算不强制依赖整套 dupekit |
| HTML | 使用 NeMo 支持的公共 Resiliparse 等提取器；版本变更按来源正文对照验证，不再全局强制 Marin 专用 wheel |
| 编译 | CUDA 后端通过 CuPy/NVRTC 编译随包附带的 CUDA 资源；记录源码、Unicode 表、编译选项、运行库及实际设备证据 |
| Jupyter | 本运行环境已移除；使用批任务或现有开发机，不将 notebook 依赖混入默认锁 |
| L3/训练 | 真实分类、embedding、Qwen 分词、CLIMB proxy 与训练依赖另验，不进入本轮最小 L0–L2 执行要求 |

不使用 `--no-deps` 掩盖冲突。NeMo 原生能力、CPU oracle 和选定的 CUDA 后端分别检查；历史 `marin-baseline.json` 保留供旧环境追溯，不再是所有运行的全局依赖门槛。

## 源码准备和安装

在自己的 Linux checkout 使用同一 fork 的 NeMo 和 recipe。环境、缓存和日志放在个人 shared 下，已有合适环境优先复用；不要追加根 `all`、vLLM、音视频或训练功能族。

先用 `uv lock --project recipes/pretrain/environment --check` 检查锁是否新鲜。CPU 能力选择 `cpu` 组；完整去重需要 `cuda13`。统一镜像默认同时保留 `cpu_reference`，以支持默认 CPU 去污和对照。

关键安装步骤是：先装 build 组，再按冻结锁装所选组，最后执行 `uv pip check` 和 `python -m curator_pretrain environment-report --check-dependencies`。安装器 `python install_runtime.py --profile cuda13` 会处理相同步骤、镜像传输和记录。不要在源码仓库内创建测试环境或缓存。

只有 CPU 环境时可做模板解析、政策检查和 DuckDB 窄表对照。单域 Test 仍依赖 GPU Exact 和 Fuzzy，Product 还要运行 CUDA 去污。CPU 对照收据不授予发布权限。

## 镜像构建与平台发布

[Dockerfile](environment/Dockerfile) 使用固定代码 revision 和冻结锁构建；[render_dockerfile.py](environment/render_dockerfile.py) 生成 Crater 网页可粘贴的版本。网页只接收 Dockerfile，不会自动上传本地文件；源码通过标准 GitHub HTTPS 获取。按平台指南在非 Default 项目构建，换新标签，读取实际日志。

优先使用平台支持的 GitHub 通道；外网失败时选择已有国内镜像传输方式，保持发行文件 SHA-256 不变。下载源和算法政策是两件事，不能为了镜像可访问而替换未验证实现。

构建 manifest 保存实际版本、代码/锁身份、基础镜像和可选 CPU oracle 信息。只有平台发布成功并记录真实镜像引用/digest，才能称为可选择、可分享的完整镜像。Harbor 由平台管理，不需要创建私人 registry。

## 贡献者运行规则

- 修改依赖入口后重新解析锁，再检查 CPU 和 GPU 所选组；不手改 uv.lock 的版本或哈希。
- 根据本次步骤预检，GPU 去重不因未装 dupekit 而被误拒；CPU 去污缺 oracle 仍明确失败。
- `decontamination.backend=cpu/cuda` 是显式选择；CUDA 不支持的模式不回退 CPU。
- 原件保持 L0 字节；逻辑 L1 继承标签，实体表使用 Parquet；临时缓存/报告在仓库外。team/Data 默认只读。
- 自定义 domain 组件需要声明额外依赖，不能给所有数据入口无条件加入重量级包。

## 修改后的验收

验证安装与真实包要求、原生 Exact/MinHash/LSH/CC、CPU oracle、CUDA 特征/Bloom/DF/判定、实际 NeMo Reader/Executor/Writer、失败恢复、逐文件标签和完整排除证据。另从安装后的 wheel 验证 CUDA 文件存在且 NVRTC 可编译。验证层次见 [GPU 去污说明](GPU_DECONTAMINATION.md)。

## 不等待新镜像，直接在 Crater 验证

使用专属最小可行单 GPU 作业和个人持久化目录，核实当前镜像、设备、依赖与资源；可先用现有镜像做组件检查，再验证新锁。已有下载作业和共享实例不用于争抢资源或整体停止。短任务完成后保存报告并释放本任务资源。组件测试不能替代完整实际 Pool/Eval 下的 L2 验收。
