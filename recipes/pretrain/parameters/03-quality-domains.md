# 阶段③：L2 → 联合L3

建议值与待填写项在 [03-quality-domains.json](../configs/stages/03-quality-domains.json)。本阶段执行器尚待接入；配置可冻结和检查，不代表已执行。每个新数据集必须经过本阶段；新clean结果也使用同一冻结策略。

| 参数 | 定义与建议规则 |
| --- | --- |
| `quality.profile / alternative_profile` | 主评分路线与对照路线，默认nemotron_cc / climb_fasttext。采用其原生评分思想和兼容模型，不引入Marin绝对质量分桶。 |
| `bucket_method / percentiles` | 固定percentile；默认5、10…95，共19个切点形成20桶。这是参考Pool内Qwen-token加权分位数，不是每个新来源分别取相同比例，也不等于分数阈值5/10等。切点定义和相等分数处理见[质量策略](../README.md#质量评分与-percentile)。 |
| `reference_pool_artifact_id` | 拟合分位阈值的不可变参考Pool；默认null，执行前必须固定，新增数据用已冻结阈值分桶。 |
| `scoring_model_revisions` | 有效评分模型身份映射，加载时由所选 `scorer_profiles[profile]` 展开为 `name → {model_id,revision}`；阶段文件中的 null 表示自动推导。若显式填写必须与选择一致。原始分数按各自政策先分桶，再 max 融合，不能跨模型直接比较。 |
| `scorer_profiles` | 版本化模型组合；默认 Nemotron-CC 的 Nemotron 教育、Mixtral 教育、DCLM 三个评分器，另备 CLIMB quality fastText。只改 `profile=climb_fasttext` 即选择对应模型，失败时不自动切换路线。替换组合整体发布新配置与质量政策。 |
| `scorer_profiles[].name / component / model_id / revision` | 分别是本组合内唯一的信号名、预期原生组件/薄适配器、Hub 仓库和完整40位固定提交；组件描述不等于已有主线工厂。拒绝浮动 main。实际模型权重/文件SHA须在执行器中核实，不能从 revision 推测模型已下载。 |
| `filename / score_direction` | fastText 权重文件相对模型仓库的名称；分数方向是 `higher_is_better/lower_is_better`，当前默认均为前者。不同方向需在拟合政策时一致处理。CLIMB 的 quality 离散标签为 -1…5，DCLM 为高质量标签概率，教育模型为0…5回归分数。 |
| `max_seq_length` | 两个教育分类器的最大模型内部 token 长度，默认512；截断的是评分输入视图，不删改正文。它不是 Qwen 计数窗口。 |
| `model_inference_batch_size / autocast` | 每批模型样本数，默认256个文档；是否使用混合精度，默认true。二者为待接适配器的明确建议，改变批次/数值方式须验证结果兼容，不能仅当无影响的速度开关。 |
| `quality.tokenizer_id / tokenizer_revision` | 分位数权重的默认 Qwen 计数资产为 `Qwen/Qwen3.5-0.8B-Base@dc7cdfe2ee4154fa7e30f5b51ca41bfa40174e68`，须与阶段④同步。不是评分模型内部tokenizer，也不发布L2训练token表。 |
| `domains.method` | Marin spherical K-means → cosine average-linkage；固定方法名marin_spherical_kmeans_cosine_average_linkage，不用Ward替代。 |
| `fine_clusters / semantic_domains` | 合并前细簇默认5000，最终固定20个语义域；20是项目要求，非Marin默认域数。训练样本量、迭代次数和初始化待执行适配器明确定义并验证，不能虚构已生效参数。 |
| `embedding_model_id / embedding_model_revision` | 默认 `Qwen/Qwen3-Embedding-0.6B@97b0c614be4d77ee51c0cef4e5f07c00f9eb65b3`；采用 Qwen encoder 是项目模型选择，只复用 Marin 聚类方法，不宣称沿用其 Luxical encoder。模型真实运行和20域映射尚待验收。 |
| `embedding_tokenizer_id / embedding_tokenizer_revision` | 默认与上述 encoder 相同的仓库/revision，使用其配套 tokenizer；与训练用 Qwen3.5 资产分开。替换 encoder 必须重新核对配套 tokenization、池化、窗口和归一化。官方默认池化为 last-token，输出维度1024；实际适配器仍须冻结执行参数。 |
| `mapping_artifact_id` | 已发布细簇→20域映射的真实固定产物，保持null直到真实构建。新数据消费冻结映射，不能每个来源自己重新聚类。 |

默认 revision 已于2026-12-02从官方资产核实，完整值写在[配置文件](../configs/stages/03-quality-domains.json)，不自动随 Hub main 更新。Nemotron 两个教育模型来自 NVIDIA：[Nemotron](https://huggingface.co/nvidia/nemocurator-fineweb-nemotron-4-edu-classifier)、[Mixtral](https://huggingface.co/nvidia/nemocurator-fineweb-mixtral-edu-classifier)；DCLM 权重为 [fasttext-oh-eli5](https://huggingface.co/mlfoundations/fasttext-oh-eli5) 的 `openhermes_reddit_eli5_vs_rw_v2_bigram_200k_train.bin`；CLIMB 使用[NVIDIA 模型](https://huggingface.co/nvidia/nemotron-climb-fasttext-classifiers)的 `best_model_quality.bin`。这组面向 General 域的网页评分器对其他语种/Math/Code/Agentic 的适用性仍需分层与 Proxy 验证，不因默认选中就授予适用结论。

复用 NeMo `FastTextQualityFilter` 时用 `Score` 调用 `score_document`，不执行其 `keep_document` 中的 Pareto 随机筛选；后者是另一套保留政策，不能混入本阶段的“先完整评分再分桶”。分类器必须使用其权重配套 tokenizer，不能换成 Qwen token IDs；统一 Qwen 约束用于项目长度计数、库存和正式训练分词。

查看有效选择用 `python -m curator_pretrain model-defaults --config /absolute/path/run.json`，不会下载权重、创建run或推断训练准入。Marin细簇训练的参考 `n_iter=20`（迭代次数）、`n_redo=3`（独立初始化次数）、`seed=42` 和 `n_threads=32`（FAISS/BLAS固定线程数）应由后续执行器接线并冻结；目前未将这些未消费开关伪装成已生效的JSON超参数。改线程可能改变浮点归约，不能默认视为语义无关。

CI的高熵检测会把JSON中的公开commit串识别为疑似秘密。上述已核实的模型revision按精确文件/哈希登记在仓库既有secrets baseline；更新模型时先核实官方版本，再仅登记对应公开值，不能整份配置跳过扫描或关闭规则。

质量与聚类中间结果是引用同一L2的未分级attributes；二者齐全后合并L3正文，补齐domain_id、quality_score、quality_bucket及政策版本。纯评分或纯聚类不修改L2。Proxy/CPT必须比较评分路线、桶选择和域结构的实际效果；无完整eval时停止效果验收。[层级标签](../LAYERS.md)。
