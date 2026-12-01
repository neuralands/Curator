# 阶段③：L2 → 联合L3

建议值与待填写项在 [03-quality-domains.json](../configs/stages/03-quality-domains.json)。本阶段执行器尚待接入；配置可冻结和检查，不代表已执行。每个新数据集必须经过本阶段；新clean结果也使用同一冻结策略。

| 参数 | 定义与建议规则 |
| --- | --- |
| `quality.profile / alternative_profile` | 主评分路线与对照路线，默认nemotron_cc / climb_fasttext。采用其原生评分思想和兼容模型，不引入Marin绝对质量分桶。 |
| `bucket_method / percentiles` | 固定percentile；默认5、10…95，共19个切点形成20桶。这是参考Pool内Qwen-token加权分位数，不是每个新来源分别取相同比例，也不等于分数阈值5/10等。切点定义和相等分数处理见[质量策略](../README.md#质量评分与-percentile)。 |
| `reference_pool_artifact_id` | 拟合分位阈值的不可变参考Pool；默认null，执行前必须固定，新增数据用已冻结阈值分桶。 |
| `scoring_model_revisions` | 评分模型、预处理与输出语义的固定版本映射；默认null，必须由模型适配器补齐。不同评分器的原始分数不能直接合并排序。 |
| `quality.tokenizer_id / tokenizer_revision` | 计算分位数权重的Qwen计数资产；示例ID为Qwen/Qwen3.5-0.8B-Base，revision待核实填写。不是评分模型的内部tokenizer，也不产生提前训练的L2 token表。 |
| `domains.method` | Marin spherical K-means → cosine average-linkage；固定方法名marin_spherical_kmeans_cosine_average_linkage，不用Ward替代。 |
| `fine_clusters / semantic_domains` | 合并前细簇默认5000，最终固定20个语义域；20是项目要求，非Marin默认域数。训练样本量、迭代次数和初始化待执行适配器明确定义并验证，不能虚构已生效参数。 |
| `embedding_model_revision / mapping_artifact_id` | 固定encoder资产与细簇到20域映射；默认null。新增数据使用冻结版本分域，改图谱重新发布Pool。模型内部tokenizer与checkpoint匹配。 |

质量与聚类中间结果是引用同一L2的未分级attributes；二者齐全后合并L3正文，补齐domain_id、quality_score、quality_bucket及政策版本。纯评分或纯聚类不修改L2。Proxy/CPT必须比较评分路线、桶选择和域结构的实际效果；无完整eval时停止效果验收。[层级标签](../LAYERS.md)。
