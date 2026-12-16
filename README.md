<div align="center">

> **预训练贡献入口：[六 Domain 配方与运行](recipes/pretrain/DOMAIN_RECIPES.md) · [数据／方法／组件／Infra 指南](recipes/pretrain/README.md) · [CPU/GPU 环境](recipes/pretrain/ENVIRONMENT.md)。**

  <a href="https://github.com/NVIDIA-NeMo/Curator/blob/main/LICENSE">![https://pypi.org/project/nemo-curator](https://img.shields.io/github/license/NVIDIA-NeMo/Curator)</a>
  <a href="https://codecov.io/github/NVIDIA-NeMo/Curator">![codecov](https://codecov.io/github/NVIDIA-NeMo/Curator/graph/badge.svg)</a>
  <a href="https://pypi.org/project/nemo-curator/">![https://pypi.org/project/nemo-curator/](https://img.shields.io/pypi/pyversions/nemo-curator.svg)</a>
  <a href="https://github.com/NVIDIA-NeMo/Curator/graphs/contributors">![NVIDIA-NeMo/Curator](https://img.shields.io/github/contributors/NVIDIA-NeMo/Curator)</a>
  <a href="https://github.com/NVIDIA-NeMo/Curator/releases">![https://github.com/NVIDIA-NeMo/Curator/releases](https://img.shields.io/github/release/NVIDIA-NeMo/Curator)</a>
  <a href="https://pypi.org/project/nemo-curator/">![https://github.com/Naereen/badges/](https://badgen.net/badge/open%20source/❤/blue?icon=github)</a>

</div>

# NVIDIA NeMo Curator

**[预训练 L0 → L2 快速接入](recipes/pretrain/L0_L2.md)** · [执行图](recipes/pretrain/assets/main-pipeline.svg) · [逐文件追踪](recipes/pretrain/FILE_LABELS.md)

下载端交付原件和标签证书，流式入口支持获批的文件级继承或逐记录证书。Curator 从每条正文的唯一主域选择清洗配方。正式发布和三分支诊断的结果分别管理。

## 🚀 预训练数据贡献入口 · Pretraining Pipeline

基于 **NeMo Curator + Marin + CLIMB** 的四阶段主流程：**接入与域清洗 → 跨源去重与去污 → 质量评分与域构建 → Data Mix**。

## L0 → L2 第七版 · 按任务选择入口

| 目标 | 入口 | 输出 |
| --- | --- | --- |
| 检查一个域的清洗和去重 | [Domain Test](recipes/pretrain/curator_pretrain/orchestration/domain_test/README.md) | 两路域内诊断，不加载 Eval |
| 验证跨域去重和去污，或申请发布 | [Product](recipes/pretrain/curator_pretrain/orchestration/product/README.md) | 全局 Exact、全局 Fuzzy 和去污并行，完整验收后才发布 L2 |

**[主流程与操作步骤](recipes/pretrain/PIPELINES.md)** · [高清图](recipes/pretrain/assets/main-pipeline.png) · [贡献者指南](recipes/pretrain/README.md) · [第七版验收判据](recipes/pretrain/V7_CHECKLIST.md)

逻辑 L1 保留每条有效出现项。Fuzzy 按拟删除文档所属域直接核验。保留 DuckDB 和 cuDF 两套实验路径。第六版配置仅用于历史回放。

### 👉 第一次贡献 L0：[先看操作、规则与陷阱这一页 →](recipes/pretrain/START_HERE.md)

默认清洗是 Marin 空白处理和非空选择；长度、重复率、字符/数字比例等 NeMo 规则需要显式配置。先运行 `preflight` 核对真实文件、字段、容量、有效政策和环境要求，再运行主线。当前入口有格式与规模边界，完整要求见上面的快速指南。

| 我想做什么 | 从这里开始 |
| --- | --- |
| **从 L0 开始贡献数据与派生结果**：接入、normalize、清洗、去重去污和后续操作 | [进入「数据与派生结果」贡献路线 →](recipes/pretrain/README.md#data-contributors) |
| **新增或替换组件**，接入主流程并完成验证 | [进入「组件」贡献路线 →](recipes/pretrain/README.md#component-contributors) |
| **改进基础设施**：分片、吞吐、调度、恢复和完整性 | [进入「基础设施」贡献路线 →](recipes/pretrain/SCALING.md) |

**[查看主流程图、运行范围与完整贡献指南 →](recipes/pretrain/README.md)**

**[每一步的参数定义与默认值 →](recipes/pretrain/PARAMETERS.md)** · [版本化 Marin profile →](recipes/pretrain/configs/sources/marin-profiles.json) · [Eval 联合目录（待物化）→](recipes/pretrain/configs/decontamination-union-catalog.json)

**[自动复用、依赖状态与下载 L0 零复制接入 →](recipes/pretrain/AUTOMATION.md)** · [默认模型与 Qwen tokenizer →](recipes/pretrain/parameters/03-quality-domains.md)

**[L0–L4：每层标签怎么填、何时验收、缺什么就停在哪里 →](recipes/pretrain/LAYERS.md)**

每个原件或正式分片都独立链接一份 Parquet 标签，文件以 SHA 绑定、记录以稳定 ID 关联、版本以 lineage 追溯；[各层怎样链接及保留哪些标签 →](recipes/pretrain/LAYERS.md#每个文件怎样链接自己的标签)。

**[统一环境与镜像：NeMo原生依赖、CPU对照与CUDA去污 →](recipes/pretrain/ENVIRONMENT.md)**。新锁已解析，真实GPU/完整L2和镜像发布分别验收；默认不安装Jupyter。

数据层级：**L0 原始 → L1 归一化 → L2 按原数据集与 eval 去重去污（无评分、无聚类）→ L3 评分＋聚类 → L4 专项高质量数据**。层级与四个流程阶段分别记录。

**存储边界：L0 保留上游原始格式和字节（JSONL、WARC、Parquet、压缩包等），附来源、版本和 SHA-256；L1 起的正文及派生数据表统一使用 Parquet。** 封存原件与归一化是两个独立步骤，格式支持范围见[首次贡献指南](recipes/pretrain/START_HERE.md)。

**L3 保留正文与 Qwen tokenized 两份 Parquet 产物**；训练分词在评分和聚类完成后进行，tokenized 版固定引用原正文版本。

> **当前边界：** 正式入口使用 NeMo Stage 编排；CPU、GPU、规模与层级准入的逐项证据见 [联合验收记录](recipes/pretrain/MARIN_ALIGNMENT.md#015-五项联合验收范围候选)。未取得实际 GPU、完整 Pool/Eval 或模型证据的步骤继续等待。

**NeMo Curator helps ML engineers and data teams build repeatable, GPU-accelerated pipelines that load, filter, deduplicate, and transform large text, image, video, and audio datasets for AI training.** Run the same pipeline on a laptop or across a multi-node Ray cluster.

> *Part of the [NVIDIA NeMo](https://www.nvidia.com/en-us/ai-data-science/products/nemo/) software suite for managing the AI agent lifecycle.*

## What's Hot

Review the latest NeMo Curator capabilities:

| Feature | What it unlocks | Read this |
|---------|-----------------|-----------|
| **Curator on Slurm** | Run multi-node Ray pipelines on HPC clusters — text, image, video, and audio workloads at scale | [Slurm Deployment Guide](https://docs.nvidia.com/nemo/curator/latest/admin/deployment/slurm-multi-node-ray) |
| **Audio Curation** | Build ALM and speech datasets with composite quality filtering, audio tagging, and speaker diarization | [Audio Guide](https://docs.nvidia.com/nemo/curator/latest/curate-audio) |
| **Inference Server** | Spin up an OpenAI-compatible LLM endpoint inside your pipeline for SDG, classification, and synthetic data workflows | [Inference Server](https://docs.nvidia.com/nemo/curator/latest/curate-text/synthetic/inference-server) |

> Want something featured here? Open an issue or ping `@nemo-curator-leads`.

## Updates

- **2026-04** — NeMo Curator 26.04: Cosmos-Xenna 0.2.0 upgrade, simplified `Resources` API, Ray runtime upgrade. See the [release notes](https://docs.nvidia.com/nemo/curator/latest/about/release-notes).
- **2026-02** — NeMo Curator 26.02: Ray-based pipeline architecture for all modalities — text, image, video, and audio.

---

## What You Can Build

| Modality | Common Operations | Guide |
|----------|-------------------|-------|
| **Text** | Deduplication, classification, quality filtering, language detection | [Text Guide](https://docs.nvidia.com/nemo/curator/latest/get-started/text) |
| **Image** | Aesthetic filtering, NSFW detection, embedding generation, deduplication | [Image Guide](https://docs.nvidia.com/nemo/curator/latest/get-started/image) |
| **Video** | Scene detection, clip extraction, motion filtering, deduplication | [Video Guide](https://docs.nvidia.com/nemo/curator/latest/get-started/video) |
| **Audio** | ASR transcription, quality assessment, WER filtering | [Audio Guide](https://docs.nvidia.com/nemo/curator/latest/get-started/audio) |

### Use NeMo Curator when…

- You need **repeatable curation pipelines** — not one-off notebooks or ad-hoc scripts.
- You need **GPU and distributed execution** for data-heavy stages (dedupe, classification, embedding, inference).
- You need **modality-aware building blocks** for text, image, video, or audio.
- You want **recipes that map to NVIDIA training workflows** like Nemotron and Nemotron-CC.

---

## Quick Start

Three paths, depending on what you're trying to do. Each path is self-contained.

NeMo Curator uses [`uv`](https://docs.astral.sh/uv/) for installation. Install it once:

```bash
curl -LsSf https://astral.sh/uv/install.sh | sh
```

<a id="path-a-cpu-smoke-test-no-gpu-required" />
### Path A — CPU Basic Verification

Verify your environment and run a small text pipeline without a GPU.

```bash
uv venv && source .venv/bin/activate
uv pip install "nemo-curator[text_cpu]"
python -c "import nemo_curator; print(nemo_curator.__version__)"
```

<a id="path-b-gpu-text-pipeline-cuda-12-supported-linux" />
### Path B — GPU Text Pipeline for CUDA 13 on Linux

The bundled quickstart starts Ray, downloads a Hugging Face model, and runs a sentiment classification pipeline on GPU.

**Prerequisites:** CUDA 13 toolkit, NVIDIA driver supporting CUDA 13, Linux x86_64, ~16 GB GPU memory, network access to Hugging Face.

```bash
uv venv && source .venv/bin/activate
curl -O https://raw.githubusercontent.com/NVIDIA-NeMo/Curator/main/requirements/text_cuda13-overrides.txt
uv pip install \
  --override text_cuda13-overrides.txt \
  --torch-backend cu130 \
  --extra-index-url https://wheels.vllm.ai/0.22.0/cu130 \
  "nemo-curator[text_cuda13]"
python tutorials/quickstart.py
```

Standard `pip install` is not supported for `text_cuda13` because vLLM and
RAPIDS declare incompatible Numba requirements. The supported `uv pip install`
command above applies Curator's tested override. Any `uv pip install` command
that includes `text_cuda13`, including `nemo-curator[all]`, needs the override
file. From a source checkout, `uv sync --extra text_cuda13` and `uv sync
--extra all` apply the project override automatically.

<a id="path-c-build-a-docker-image" />
### Path C — Build an Image (Recommended for Audio/Video)

For audio and video workflows that use FFmpeg, a locally built image packages the system dependency for every worker. The repository Dockerfile remains maintained; add the appropriate FFmpeg build using the [Container Environments reference](https://docs.nvidia.com/nemo/curator/main/reference/infra/container-environments). Starting with 26.09, NVIDIA no longer publishes new NeMo Curator container images on NGC. Existing images remain downloadable. GitHub source and releases continue. Refer to the [Installation Guide](https://docs.nvidia.com/nemo/curator/latest/get-started/installation) for setup instructions.

**Full setup for all paths:** [Installation Guide](https://docs.nvidia.com/nemo/curator/latest/get-started/installation) • [Tutorials](tutorials/)

---

## Why NeMo Curator

### Proven at scale: Nemotron

NeMo Curator powers the data pipelines behind [NVIDIA Nemotron](https://developer.nvidia.com/nemotron) models. The [Nemotron-4 pre-training dataset](https://arxiv.org/abs/2402.16819) was curated using NeMo Curator's text pipeline across 8+ trillion tokens of multilingual web data — quality filtering, deduplication, and domain classification at scale.

The [Nemotron-CC curation pipeline](https://github.com/NVIDIA-NeMo/Nemotron/tree/main/src/nemotron/recipes/data/curation/nemotron-cc) uses NeMo Curator end-to-end — from Common Crawl extraction through language ID, exact/fuzzy/substring deduplication, ensemble quality classification, and LLM-based synthetic data generation — to reproduce the [Nemotron-CC datasets](https://huggingface.co/datasets/nvidia/Nemotron-CC-v2). The SDG stage is available as an [in-repo tutorial](tutorials/synthetic/nemotron_cc/).

### Benchmark results

NeMo Curator leverages NVIDIA RAPIDS™ (cuDF, cuML, cuGraph) with Ray to scale across multi-node, multi-GPU environments. Numbers below are from the throughput study published in the [scaling docs](https://docs.nvidia.com/nemo/curator/latest/about/concepts/scaling/throughput); see the source for full methodology, software versions, and baselines.

| Metric | Workload | Hardware | Baseline | NeMo Curator |
|--------|----------|---------|----------|--------------|
| Fuzzy dedupe speedup | RedPajama v2 subset | 3× H100 80 GB nodes | CPU-based alternative | 10.7 h → 0.65 h (**~16×**) |
| Total cost of ownership | RedPajama v2 subset | 3× H100 80 GB nodes | CPU-based alternative | $315 → $190 (**~40% lower**) |
| GPU scaling (1→4 nodes) | RedPajama v2 subset | 1, 2, 4 × H100 80 GB nodes | Single-node run | 2.05 h → 1.01 h → 0.50 h |

> Token counts and exact subset sizes vary across published panels; treat per-panel labels in the source as authoritative.

### Quality improvements

In ablation studies using a 357M-parameter GPT model trained on curated Common Crawl data, NeMo Curator's pipeline stages — text cleaning, deduplication, and quality filtering — produced progressive improvements in zero-shot downstream task accuracy.

<p align="center">
  <img src="https://raw.githubusercontent.com/NVIDIA-NeMo/Curator/main/fern/assets/images/ablation.png" alt="Model accuracy improvements across curation pipeline stages" width="700"/>
</p>

---

## How It Works

NeMo Curator pipelines are composed of **stages**, each handling a discrete curation task (load, filter, dedupe, classify, transform, write). Stages stream **tasks** through the pipeline and are executed by a pluggable **executor**.

- **Stages** declare their own resource requirements (CPU cores, GPU memory, replicas).
- **Pipelines** chain stages; the executor auto-scales replicas per stage to match throughput across the chain.
- **Streaming execution** overlaps CPU and GPU work so all stages run concurrently — typical pipelines keep GPU workers >99% busy after warm-up.
- **Executors** run the pipeline: the [XennaExecutor](https://docs.nvidia.com/nemo/curator/latest/api/reference/api-reference/executors/xenna-executor) (Cosmos-Xenna) is the production default, with experimental Ray-based backends also available — same pipeline definition, different runtime.
- **Modality plug-ins** (text, image, video, audio) provide ready-made stages on top of the same core abstractions.

See the [scaling concepts](https://docs.nvidia.com/nemo/curator/latest/about/concepts/scaling) for an end-to-end walkthrough.

<p align="center">
  <img src="https://raw.githubusercontent.com/NVIDIA-NeMo/Curator/main/fern/assets/images/architecture-diagram.png" alt="NeMo Curator architecture diagram showing modular pipeline stages" width="700"/>
</p>

---

## Recipes and Tutorials

| Recipe | What it does |
|--------|--------------|
| [Nemotron-CC end-to-end](https://github.com/NVIDIA-NeMo/Nemotron/tree/main/src/nemotron/recipes/data/curation/nemotron-cc) | Reproduces the Nemotron-CC dataset from Common Crawl |
| [Nemotron-CC SDG](tutorials/synthetic/nemotron_cc/) | Synthetic data generation stage as an in-repo tutorial |
| [Text tutorials](tutorials/text/) | Loading, filtering, dedupe, classification |
| [Image tutorials](tutorials/image/) | WebDataset loading, CLIP embeddings, aesthetic/NSFW filtering |
| [Video tutorials](tutorials/video/) | Scene detection, clipping, motion filtering, dedupe |
| [Audio tutorials](tutorials/audio/) | ASR transcription, WER filtering, multimodal handoff |

---

## Installation and Deployment

| Resource | Link |
|----------|------|
| Installation guide (CPU, GPU, Docker, source) | [docs.nvidia.com/nemo/curator/latest/get-started/installation](https://docs.nvidia.com/nemo/curator/latest/get-started/installation) |
| Container environments | [Build and configure a container image](https://docs.nvidia.com/nemo/curator/main/reference/infra/container-environments) |
| Infrastructure (Slurm, Kubernetes, multi-node) | [Infrastructure docs](https://docs.nvidia.com/nemo/curator/latest/reference/infra) |
| API reference | [API docs](https://docs.nvidia.com/nemo/curator/latest/api/reference/api-reference) |
| Concepts | [Concepts](https://docs.nvidia.com/nemo/curator/latest/about/concepts) |

Supported Python and dependency versions are defined in [`pyproject.toml`](pyproject.toml); the Python versions are also shown on the PyPI badge above. The README does not duplicate them to avoid drift.

---

## Roadmap

Shipped changes are documented in the [release notes](https://docs.nvidia.com/nemo/curator/latest/about/release-notes). Planned work and feature direction are tracked in [GitHub Issues](https://github.com/NVIDIA-NeMo/Curator/issues) and [Discussions](https://github.com/NVIDIA-NeMo/Curator/discussions).

---

## Getting Help

Pick the channel that matches your need — these are community channels staffed on a best-effort basis; there is no SLA.

| You want to… | Channel | Typical response |
|--------------|---------|------------------|
| Ask a usage question, share a recipe, get design feedback | [GitHub Discussions](https://github.com/NVIDIA-NeMo/Curator/discussions) | A few business days |
| Report a reproducible bug or regression | [GitHub Issues](https://github.com/NVIDIA-NeMo/Curator/issues) — use the bug template | A few business days for triage |
| Request a feature or new modality capability | [GitHub Issues](https://github.com/NVIDIA-NeMo/Curator/issues) — use the feature-request template | Triaged into a milestone when accepted |
| Read the docs | [docs.nvidia.com/nemo/curator/latest](https://docs.nvidia.com/nemo/curator/latest) | — |

Please do not use Issues for "how do I…" questions — they belong in Discussions so they remain searchable for other users.

---

## Contributing

Contributions are welcome — bug fixes, docs, tutorials, new stages, and tests. **See [CONTRIBUTING.md](CONTRIBUTING.md)** for the full guide, including how to pick a good first issue, set up your environment, and open a signed-off PR. All participants are expected to follow our [Code of Conduct](CODE_OF_CONDUCT.md).

## License

NeMo Curator is released under the **Apache License 2.0**. See [LICENSE](LICENSE) for the full text.

## Citation

If you use NeMo Curator in your research, please cite:

```bibtex
@misc{nemo_curator,
  title = {NeMo Curator: GPU-Accelerated Data Curation for Training AI Models},
  author = {NVIDIA},
  year = {2024},
  url = {https://github.com/NVIDIA-NeMo/Curator}
}
```

For the data curation pipeline behind Nemotron models, please also cite:

```bibtex
@article{parmar2024nemotron4,
  title = {Nemotron-4 15B Technical Report},
  author = {Parmar, Jupinder and Satheesh, Shrimai and others},
  journal = {arXiv preprint arXiv:2402.16819},
  year = {2024}
}
```
