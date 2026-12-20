# Domain 负责人如何声明 L0 的处理域

Domain Test 与 Product 使用同一个 L0 准入检查。六域负责人可以为本域选定的原件或明确子集提交 `domain_owner_declaration`。声明说明这批数据为什么交给该域处理。它不证明每条正文都达到某一长度、质量或任务正确率。

**按角色分工**

1. **负责人**在个人目录保存依据和声明 JSON。写清为什么选这个范围、用于诊断还是可申请正式评审。修改范围、依据或用途时生成一份新声明。
2. **负责人提交本域的登记变更**。在[登记表](configs/labels/domain-owner-approvals.json)中，将声明文件的 SHA-256 加入 `domains.<domain>.<owner_id>` 数组。评审时核对真实负责人、原件清单、依据和用途。将审核记录与登记变更一起保留。只有经过审核并部署的登记表能授权。表内空对象表示该域暂无登记。
3. **Data** 核对登记后，保留上游原件和历史证据，按新修订生成标签、依赖及证书。向使用人交付可读取的 `annotation_root` 和 `l0_labels` 消费配置。
4. **使用人**把消费配置放在 `sources[].l0_labels`。按[首次运行步骤](START_HERE.md)先执行 `plan` 和 `preflight`。换到 Product 时沿用相同的来源、修订和证书。配置里的 `processing_domain` 不能替代声明。

## 声明与范围

每份声明绑定一个原件。下面是字段示意，尖括号必须换成真实值。`raw_identity` 请从原件清单完整复制六个字段，不能直接填字符串。

```json
{
  "schema_version": "domain-owner-declaration-v1",
  "owner_id": "<已核实的负责人账号>",
  "domain": "long_context",
  "scope": "file",
  "statement": "<选择依据、范围和使用目的>",
  "approved_at": "<带时区的实际批准时间>",
  "diagnostic_only": true,
  "raw_identity": {
    "trace_source_id": "<来源>", "trace_source_revision": "<版本>",
    "trace_source_snapshot_id": "<快照>", "relative_name": "<原件相对路径>",
    "raw_sha256": "<原件摘要>", "raw_bytes": 123
  },
  "evidence": {"path": "evidence/basis.md", "sha256": "<依据摘要>"}
}
```

`domain` 取 `general`、`math`、`code`、`agentic`、`reasoning`、`long_context` 之一。`approved_at` 使用带时区的 ISO 8601 时间，不能晚于核验时间。证书必须仍然有效。`raw_bytes` 是原件字节数，示例数字只展示类型。所有摘要均为对应文件**原始字节**的 64 位小写十六进制 SHA-256，改动换行也要更新摘要。

| `scope` | 适用情况 | 加在声明顶层的字段 |
| --- | --- | --- |
| `file` | 整份原件的有效正文都属于同一处理域。可使用整文件继承，也可使用完整逐记录证书 | 无 |
| `mapped` | 获准的文件继承中，一个原始字段值选中的正文 | `selector` 和 `value` 两个字符串，必须匹配证书的字段名和 `value_map` 中的键 |
| `records` | 完整逐记录证书中的指定子集 | `record_ids` 为非空、无重复的 `trace_record_id` 数组。使用原位生成的完整摘要，不能填业务 ID 或行号 |

映射和记录子集可各自有多份声明，范围不可重叠。整文件声明独占该原件。混域文件按实际原位或选择值授权。`no_body` 保留无正文规则。若既有上游域声明冲突，先交回 Data 复核。

## Data 怎样交付

- 依据、声明和证书放入同一可访问的 `annotation_root`。证书新增非空数组 `domain_owner_declarations`，每项仅含 `path` 与 `sha256`，指向声明 JSON。声明的 `evidence` 指向依据原件。两级路径都相对根目录，禁止绝对路径、`..` 和越界链接。
- 每个受影响的有效标签填 `primary_domain=[domain]`、`domain_status="declared"`，`data_types` 包含该域。保留原始类型、语言、子标签和相关依据。`main_evidence` 中以下两行各出现一次。五个字段按下表填写。

| `target` | `method` | `scope` | `locator` | `sha256` |
| --- | --- | --- | --- | --- |
| `data_type:<domain>` | `domain_owner_declaration` | 声明范围 | 声明相对路径 | 声明摘要 |
| `primary_domain:<domain>` | `domain_owner_declaration` | 声明范围 | 同一声明相对路径 | 同一声明摘要 |

- 文件继承继续要求 `allow_file_inheritance=true` 和 `file-inheritance-v1`。整文件证据放在唯一的文件标签行。映射证据仅放在 `value_map[value].main_evidence`，与文件证据追加合并，不会传给其他选择值。
- 逐记录证书在每个适用记录上保存两条证据，`records` 子集不向文件汇总行附加该声明。保留完整 publication、校验报告、标签、字段审计和索引链。覆盖扫描和按原位实际取标都核对声明。不得用文件继承绕过已损坏的逐记录证书。
- 没有新声明时省略新增字段。保留原有 `upstream_declaration`。旧版文件继承对 `reasoning`、`long_context` 仍需对应的 `reviewed`。有授权的负责人声明可以独立满足该要求，冲突的 `reviewed` 或缺失的声明依赖均须停下复核。

## 发布、撤销与排查

`diagnostic_only=true` 的声明要求证书也显式为 `true`，整个来源随之限于诊断。Test 永远只输出建议。Product 正式发布仍需完整 Eval、审批及独立审计。`false` 只允许进入后续审查。

审查时沿 `trace_l0_file_receipt` 或 `trace_l0_certificate_sha256` 找到证书，沿 `trace_l0_labels_json` 中的 `main_evidence` 找到声明，再核对依据摘要。标签沿用[逐文件契约](FILE_LABELS.md)。登记表随代码版本分发。撤销时移除对应摘要，部署新版本，重启使用旧缓存的执行器并重新规划。历史版本留作追溯，不会自动热更新。

**常见阻塞**　只给姓名、目录名或 Markdown，无法确定授权。只有 `ready_for_l1=true`，无法证明目录中的依赖齐全。缺少证据时，先补齐同一快照下的交付物再重试。两个入口都通过[同一证书读取器](curator_pretrain/registry/l0_annotations.py)调用[声明校验](curator_pretrain/registry/domain_declarations.py)及[继承校验](curator_pretrain/registry/file_inheritance.py)。
