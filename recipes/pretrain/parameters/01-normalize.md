# 阶段①：L0 → L1

建议值由 [01-normalize.json](../configs/stages/01-normalize.json) 实际加载；来源差异写在 `sources[].reader`、字段映射与版本化 normalize profile 中。更改先建新配置/版本，不覆盖原件或恢复中的 run。WARC/HTML 的依赖来自 NeMo `text_cpu`；zstd 流使用 recipe 的 `raw_readers` 可选依赖，安装方式见[环境说明](../README.md)。

同文件的 `automation` 是工程协调器配置；各键的定义、秒/次数/并发单位、建议值和失败行为见 [AUTOMATION.md](../AUTOMATION.md#所有权与参数)。它不修改下表的 Marin 处理语义。

| 参数 | 定义、建议值与调整规则 |
| --- | --- |
| `normalize.text_conversion` | 固定 `utf8_replace_else_str`：bytes 用 UTF-8 replacement 解码，其他非空值用 str；缺失/纯空白正文排除。 |
| `normalize.max_whitespace_run_chars` | 最长连续 Unicode 空白段，默认128字符，保留原段前128字符，随后重算内容 XXH3-128。这是 Marin 值；上游的无损说明针对 Llama，不能推断对 Qwen 无损。 |
| `normalize.target_partition_bytes` | 按来源原文件总字节数规划逻辑分片的除数，默认268435456字节；分片数 `max(1, floor(total_bytes/target))`。当前多片执行尚待接线，需多片会停止；不能调大此值绕过规模验收。 |
| `normalize.dedup_mode` | 来源内 exact，默认`exact`；`none`仅用于登记的来源例外，跨源 exact 仍执行。 |
| `normalize.bare / drop_fields` | 默认false/空列表。bare只保留规范正文、ID与原ID；drop_fields列出从规范视图移除的辅助字段。L0与追踪 payload 继续保留原记录。 |
| `reader.version` | Reader/定位政策版本，当前字符串`1`；规则改变发布新版本。 |
| `reader.json_mode` | 默认`lines`，包括`.json/.json.gz`在内都按逐行 JSON 读取，与 Marin 的默认 Reader 一致；物理空白行跳过但保留真实行号。整文件对象/数组必须显式设为`document`，这是项目格式扩展，受单文件解码预算约束。坏 JSON、非法 UTF-8 不发布部分 L1。 |
| `reader.html_extractor` | 原生 NeMo 提取算法：默认`resiliparse`，可选`justext`、`trafilatura`。选择改变即改变正文，需新版本及提取样本验收，不能称为同一 Marin 正文。 |
| `reader.html_extractor_kwargs` | 传给所选原生构造器的具名参数。默认`required_stopword_density=0.32`（保留段落的停用词占比下限）、`main_content=true`（主内容启发式）、`alt_texts=false`（不保留图片替代文字）。密度非分词长度；NeMo 对不以空格分词的语种有独立处理。切换算法时不继承另一算法的 kwargs。 |
| `reader.max_record_bytes` | 单个 JSONL 行、HTML/text 文档或解码后 HTTP 内容的字节上限，默认8388608（8MiB）。超限整次失败，不截断正文。JSON数组以文件为单位受下面的总解码限额约束；Parquet的行/RSS边界见SCALING。 |
| `reader.max_decoded_bytes` | 每个输入流累计读取的解码字节预算，默认268435456（256MiB）。TAR外层头部/跳过成员及选中成员流都计费，嵌套解码可重复计费；HTTP payload另检查同一上限。这是保守工程预算，不是精确未压缩文件大小或质量阈值。 |
| `reader.max_archive_members` | 每个ZIP/TAR最多枚举的成员数，默认4096，目录也占序号；超过则失败。 |
| `reader.archive_members` | 默认`["*"]`，按大小写敏感 glob 选择成员。显式未选中成员记录 reject；链接、异常路径和选中的未知/嵌套容器记录 error，阻止部分 L1 发布。不解包到文件系统，成员序号区分同名成员。 |
| `execution.parquet_batch_rows` | Arrow每批最多交付的行数，默认1024；增大会增内存，不是字节保证或调度分片数。 |
| `execution.arrow_use_threads` | 默认false，是否启用每个Parquet Reader内部的解码线程；外层并发较多时避免过度抢核。 |
| `limits.max_records / max_input_bytes` | 当前有界协调器的记录数/原文件字节预算，默认5000条/67108864字节（64MiB）；记录上限最多100000。超限停止，不能丢尾部或以增加worker解除。 |

`text_field/id_field` 是源字段映射，`language/data_types/role` 是来源标签，定义见[贡献指南 A2](../README.md#a2-填写配置并在这里决定标签)。HTML/WARC提取后的正文写入 text_field；原件始终保持L0，提取结果才进入normalize。普通Parquet保留物理row group/行号，普通JSONL保留物理行号/字节偏移；压缩/容器记录使用明确的 decoded_leaf offset、成员序号、内容校验与Reader政策哈希，不能把解码偏移当作压缩文件字节偏移。

JusText和Trafilatura的额外参数采用[原生构造器](../../../nemo_curator/stages/text/download/html_extractors)定义；新增参数必须在贡献组件的参数定义中说明单位、范围、默认来源与影响。[来源配方](../SOURCE_RECIPES.md)列明已接线的题答、消息和仓库构造；它们不是对任意结构的自动推断。PDF/OCR及未知格式可封存L0，不能通过改后缀制造L1。

验收：原件SHA不变、正文转换/空白/内容ID与固定Marin一致、全部保留/排除/错误有定位、错误或缺片不发布。正式默认源内exact还需Linux/CUDA集成。[规模限制与验收](../SCALING.md)。
