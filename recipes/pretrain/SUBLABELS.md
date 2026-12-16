# 来源子标签：原厂元数据与 CPU 规则

> **[第七版双入口](PIPELINES.md)**　[单域 Test](curator_pretrain/orchestration/domain_test/README.md) · [全局 Product](curator_pretrain/orchestration/product/README.md) · [验收](STREAMING_MATRIX.md)

**继承已有标签**　上游已交付的 sublabels 与证据随出现项传播。不得因选择 Test 或改后端再次补标。多值子标签与唯一 primary_domain 分开。历史 web 兼容为 general，保留原来源键。下文补标方法仅用于授权的上游或旧输入流程。

下文标为「旧图」的内容仅供历史回放。新任务按第七版模板执行。

内容子标签仍可多选。`processing_domain` 只决定一个已验证的处理路线，不由某个子标签或路径隐藏决定；歧义要显式选择。六域配方不更改原厂标签、unknown 或来源证据的含义。[Domain 路由](DOMAIN_RECIPES.md)。

本次原生Dedup和GPU去污不改变sublabel定义；属性随稳定记录ID和逐文件标签传递。算法内部整数ID不能替代业务/来源ID，筛选后保留完整排除证据。


主线按原始记录身份读取下载端已验收的标签及证据。禁止用路径、文件名或代码块重推主域。标签问题交下载端修订。下文的提取规则只供历史复核。

## 历史参考链路的标签配置

建议值集中在 [sublabel-profiles.json](configs/labels/sublabel-profiles.json)。运行配置的 `sublabel_profiles` 可指定一份复制到仓库外的政策文件；省略/null 使用仓库默认文件。`sources[].sublabel_profile` 可选择具名 profile，例如 `"sublabel_profile": "code_metadata_and_rules"`。无需修改算法或按文件名增加数据集分支。

选择顺序：显式 source profile → `recipe_bindings` 绑定 → 含 `data_types=code` 的来源使用 `code_profile` → 其余使用 `default_profile`。这些选择仅影响子标签，不能借此获得 fuzzy 保留例外或训练准入。

| 默认 profile | 适用与行为 |
| --- | --- |
| `upstream_metadata` | 提取 `label/labels.*`、`category` 和 `metadata` 下相应字段，以及 `metadata.quality`。自然语言不映射为编程语言。 |
| `code_metadata_and_rules` | 读取明确命名的编程语言字段；缺失时检查原记录的相对文件路径，再检查正文的具名 Markdown 代码块。也保留原厂 label/category。 |
| `nemotron_code_file` | 绑定现有 `nemotron_content` 来源配方；将原始 `language` 解释为代码文件语言。来源字段在 `bare/drop_fields` 前提取，原厂 Python 不会被配置中的自然语言 en 覆盖。 |
| `nemotron_code_seed` | 绑定现有 Code-v2 QA、Review、Student Teacher、Rewriting 配方；其 `language` 保存为 `seed_code_language`。生成正文的 `code_language` 仅按代码块补标，未识别则 unknown。 |
| `nemotron_code_transpilation` | `language` 为输出编程语言，`seed_language` 为原始编程语言，两者分别保存。 |
| `disabled` | 显式关闭子标签提取，仍写入空标签与所选政策身份。 |

Nemotron 各 split 的字段含义见 [NVIDIA 官方说明](https://huggingface.co/datasets/nvidia/Nemotron-Pretraining-Code-v2/blob/main/README.md)。这些绑定已写入代码；实际下载 revision 的字段覆盖率与准确性仍需样本审计，不能仅凭 dataset card 授予来源验证状态。

新来源按其真实字段复制/修改 profile。比如 Math 的学科列可配置一个新 axis，`name=math_topic`、`fields=["metadata.subject"]`；已有完整正文不需要改写。标签列表显式使用 `labels.*`；嵌套字段使用 `metadata.subject`；仓库内多文件路径可使用 `files.*.path`。`*` 仅遍历列表，不扫描任意对象键。字段值须是字符串，列表须指定 `.*`；缺失、空值和不支持的类型不推测标签，原值仍在原始 payload 中。

## 每个参数的定义与影响

| 参数 | 定义、默认与修改规则 |
| --- | --- |
| `schema_version` | 注册表结构版本，当前 `1.0`；不是 L0–L4 版本。 |
| `version / profiles.<name>.version` | 整份政策及具名 profile 的版本字符串，默认 `1`；修改字段、词表、别名或规则时增加对应版本。实际完整内容和 SHA 也进入运行记录。 |
| `default_profile / code_profile` | 默认选择的 profile 名称，分别为 `upstream_metadata`、`code_metadata_and_rules`；仅 code 标签允许选择代码规则默认值。 |
| `recipe_bindings` | 来源配方名到子标签 profile 的精确映射；不根据存储文件名或数据集名称子串判断。 |
| `profiles.<name>.axes` | 有序标签维度列表；空列表表示关闭。每个维度单独判断缺失，不把 seed、编程语言、来源类别混成一个类别。 |
| `axes[].name` | 标签维度的唯一名字，小写字母开头，只允许小写字母、数字和下划线。结果形式为 `name:value`，如 `code_language:python`。 |
| `axes[].vocabulary` | 具名封闭词表；`code_language` 使用仓库枚举。null 表示开放词表：去首尾空白、casefold、合并内部空白并转为下划线。开放词表仍保留原值证据。 |
| `axes[].fields` | 从**原始记录**读取的字段路径列表，默认取值见各 profile；同一优先级的有效结果全部保留，无首字段强行覆盖。未知枚举记录为 `upstream_unmapped`，再尝试规则。 |
| `axes[].path_fields` | 原始记录中代码文件路径的字段列表，默认含 rel_path/file_path/path；只有原厂字段未产生有效标签时使用。结果取扩展名，`extensions` 配置决定映射。不会拿 Parquet 分片文件名或父目录猜编程语言。 |
| `axes[].code_fences` | 是否识别具名 Markdown 代码块，布尔值；代码规则 profile 为 true，其余 false。只在字段及路径都未识别时扫描已有正文，不新增一次磁盘正文读取。支持反引号、波浪线围栏及 `{.python}` 形式；忽略围栏内嵌套的伪标签。不是完整 Markdown 或代码语法解析器。 |
| `axes[].scope` | 原厂字段的含义范围，取 record/file/seed；分别为整条记录、来源代码文件、生成种子。路径证据固定 file，代码块证据固定 record，unknown 沿用声明范围。 |
| `vocabularies.<name>.values` | 标准值列表，必须含 unknown；默认代码词表包含 Python、C、C++、Java 等。增加新语言先补词表与别名，再审计该来源。 |
| `vocabularies.<name>.aliases` | 原厂名称到标准值的映射，如 py/python3→python、C++→cpp。匹配时 casefold 并合并空白；冲突别名与重名标准值被拒绝。 |
| `extensions` | 扩展名到标准代码语言的映射；先匹配精确大小写，再尝试小写，因此 `.C` 为 cpp、`.c` 为 c。默认不使用有明显歧义的 `.h`、`.m`、`.ipynb` 推断语言。扩展名属于启发式证据，不保证内容正确。 |

固定回退为 **原厂字段 → 路径 → 代码块 → unknown**；规则只补缺失维度。已获得有效原厂标签时不扫描正文。有效同级证据命中多个语言时保留多标签；不会拆开原始仓库、消息或正文，也不生成副本。无标签不影响 L1/L2 的保留决定。

## 输出、关联与大规模读取

| 列 | 定义 |
| --- | --- |
| `sublabels` | 排序去重的字符串列表，例如 `["code_language:java", "code_language:python"]`；未确定的维度保存 `name:unknown`。 |
| `sublabel_evidence` | Parquet 的 list-of-struct，字段为 axis/value/raw_value_json/method/field/scope，依次记录维度、标准值、原值的 JSON 字符串、判断方法、字段路径和作用范围。方法为 upstream/upstream_unmapped/path/code_fence/unknown；原值仅是证据字符串，数据表仍为 Parquet。 |
| `sublabel_schema_version` | 固定 `source-sublabels-v1`，定义标签列协议。 |
| `trace_sublabel_profile / trace_sublabel_policy_sha256` | 实际消费的 profile 名称和完整政策 SHA；字段映射、别名、规则和版本一同参与指纹。 |

标签沿用 `trace_record_id`、L0 原始定位和 lineage；原始 payload 完整保留。NeMo 主线与 CPU reference 共享同一薄标签函数，继续复用已有 Reader、来源构造、Normalize 和 Writer，不新增读取/调度框架。标签同时进入 data/rejected/errors/decisions，并由[逐文件标签接口](FILE_LABELS.md)投影到对应 Parquet 旁表。后续 map、dedup、decontam 的标签保留检查使用现有发布契约。

已有 L1/L2 不自动回填或改写标签；需要应用新政策时，从固定 L0 重新 Normalize 并发布新派生版本。直接从历史 L1 继续 clean 不会补跑本阶段。

按标签选训练数据时先读取标签旁表与固定记录 ID；跨来源逻辑合并保持原始产物引用。多标签视图可能重叠，不能直接相加当作互斥库存，也不能为每个标签重复复制并计入训练。需要物化或分词子池时另建版本；此功能不实现额外训练采样器，不改变跨来源去重范围或 Marin 的 DF 分片顺序。

## 修改与验收

先静态检查配置、别名冲突、字段路径及来源配方绑定；随后在可用运行环境审计同一冻结样本上的原始标签、标准值、unknown/多标签比例和规则误标。NeMo 集成还需检查 bare/drop_fields、排除记录、混合来源及空分片的 Parquet schema、文件旁表与后续保留关系。吞吐验收对比开启前后的 CPU、RSS 与读写量，避免把标签计算另做成全量正文扫描。

**旧图**　已完成静态检查、本地 CPU 行为/Parquet 往返与逐文件旁表校验；6ce0b43 的 [Linux CI](https://github.com/neuralands/Curator/actions/runs/47200705386)通过真实 NeMo Normalize/Clean、P=2 含空分片、逐文件标签及跨 run 复用。回归明确断言 `target_satisfied` 后再检查标签保留，不把失败目标的上游产物当结果。该输入是合成 Code 配方样例，源内 exact 按该来源政策关闭；真实来源、GPU 与规模验收继续单独记录。标签提取本身不调用质量模型，也不据此宣称来源已通过 Proxy/CPT 或训练准入。
