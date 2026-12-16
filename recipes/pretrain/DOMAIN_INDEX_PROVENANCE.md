# 域与索引的逐文档溯源接口

> **[第七版双入口](PIPELINES.md)**　[单域 Test](curator_pretrain/orchestration/domain_test/README.md) · [全局 Product](curator_pretrain/orchestration/product/README.md) · [验收](STREAMING_MATRIX.md)

**身份边界**　按永久 trace_record_id 与正文版本关联。trace_l0_record_id 是上游身份，trace_source_record_id 是原业务号。分区前缀分配的 int64 仅在绑定范围内有效。逻辑 L1 仍保留重复成员。正式 L2 是未评分、未聚类、未分词的 Parquet。

下文标为「旧图」的内容仅供历史回放。新任务按第七版模板执行。

本说明的domain/评分/tokenized属于L3及以后。L0–L2原生Dedup/GPU去污不提前生成这些属性，去污DF也不等于语义domain或quality。


这两个接口接收外部执行器的结果，复用 `Snapshot` 校验与提交，不运行聚类、Qwen 分词或训练。映射产物是无 `level` 的 `artifact_kind=handoff`；不能靠映射把 L2 升为 L3，也不授予训练资格。

| 边界 | 输入与关键调用 | 封存结果 |
| --- | --- | --- |
| 域分配 | `publish_domain_map(metadata, snapshot, pool_ref)`；直接消费经过当前 L2 及以上边界的冻结 curation Pool；Adapter 临时交付 `raw/assignments/*.parquet`，每行含字符串 `trace_record_id`、`domain_id` | 关联实际来源、快照、revision 与正文 artifact ID，写入 `attributes/*.parquet`；原 assignment 也封存为属性表。临时 `raw/` 在提交前移除。 |
| 训练缓存关联 | `publish_index_map(metadata, snapshot, domains_ref)`；直接消费同一 Pool、分配映射、**联合 L3 正文和从它派生的 Qwen L3 token 表**，以及外部缓存 | 验证二进制索引、顺序清单及实际 token 内容，输出含文档位置与来源的 Parquet 属性表和 Parquet 控制表。 |

域映射的 `pool_artifact_id` 是直接输入 Pool 的产物 ID。`domain_ids` 为最终 **20 个不同、非空字符串域身份**；省略时从完整分配推导。`pruned_documents` 是该 Pool 中未保留的实际文档数，默认 0；有裁剪必须准确填写。重复、未知或多次分配的文档均拒绝。`expected_domains` 可省略或设 20。主线的细簇到最终域政策仍使用独立 `domain_mapping` 报告，不由该表替代。

索引映射需填写以下绑定：

| 字段 | 定义与规则 |
| --- | --- |
| `pool_artifact_id` | 与域分配相同、作为直接输入的冻结 Pool ID。 |
| `document_domain_map_artifact_id` | 上一步逐文档分配 handoff 的 ID；区别于主线 `domain_mapping_artifact_id`（细簇到 20 域的政策报告）。 |
| `text_parent_artifact_id` | 已通过联合评分、聚类验收的 L3 正文，必须作为直接输入。 |
| `tokenized_parent_artifact_id` | 上述正文派生的 Qwen L3 token 表，必须作为直接输入；tokenizer、revision 和域政策不能被索引 metadata 覆盖。 |
| `cache_root` | 已存在的绝对外部缓存目录，不得位于正式 `artifacts/`、`sources/` 或 attempt 内；正式数据仍为 Parquet。 |
| `domains` | 每域一项，含 `domain_id`、`prefix`、`token_count`；域名和前缀不得重复，最终覆盖全部保留文档。 |
| `prefix` | 相对缓存根的规范路径，不带扩展名；禁止绝对路径、`..` 或符号链接逃逸。 |
| `token_count` | 该域缓存总 token 数，正整数；不是训练实际曝光量。 |

每个前缀同时提供 `.bin`、`.idx`、`.documents.parquet`。最后一项按最终索引顺序保存 `trace_record_id`。CPU 读取器 `read_domain_index(prefix, expected_tokens)` 使用 NeMo writer 的 MMIDIDX v1 约定，支持 uint16、int32，核查 sequence 长度、字节指针、文档边界与库存。一个文档可有多个 sequence 或零长度；`document_index` 从 0 开始，`token_start` 和 `token_count` 定义域内半开区间。

接口将缓存 token IDs 与冻结 L3 token 表逐文档比较，拒绝大小相同而内容不同的缓存；同时验证来源、快照、版本、域归属、完整覆盖及前后 SHA-256。这不验证训练器实际消费或模型效果。批次、磁盘缓存和 sequence 扫描块大小见[阶段②参数](parameters/02-clean-dedup-decontam.md#artifact-io-工程参数)。L3、训练的真实集成仍需独立证据。
