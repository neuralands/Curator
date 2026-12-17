# 每个文件都有独立标签：L0–L4 通用契约

> **[第七版双入口](PIPELINES.md)**　[单域 Test](curator_pretrain/orchestration/domain_test/README.md) · [全局 Product](curator_pretrain/orchestration/product/README.md) · [验收](V7_CHECKLIST.md)

**实际文件和逻辑出现项分别追踪**　原件指向下载端同快照标签。L1 无正式正文文件或标签副本，沿逻辑清单的来源、块、原位、label_pin 和永久 ID 回查。Test 报告及 Product 的属性、排除、证据和正式 L2 文件均随 manifest 审计。诊断标签不能用于正式发布。

六域路由字段随正文、属性、决定和排除的逐文件标签投影保存；`processing_domain` 不替代 L3 `domain_id`。旧 L0 不重写，新增路由在派生表和运行计划中链接原父版本。Eval/DF 资产独立标为参考材料，不进入训练池。

镜像目录适用于发布的实体文件。L0 由下载端交付逐记录证书或批准的文件继承。L1 只登记逻辑来源、块、原位、永久 ID 与 `label_pin`，沿引用读取原标签。核对正文和标签四项正式读写计数都为零。证据表、临时读写、重放分别计量。

## 文件怎样对应

例如正文 `data/part-000000.parquet` 对应 `labels/data/part-000000.parquet`；排除表 `rejected/part-000000.parquet` 对应 `labels/rejected/part-000000.parquet`。`labels/` 镜像原文件的相对目录，因此不同通道、不同分片不会共享一个标签文件。

| 产物 | 独立标签包含什么 | 连接方式 |
| --- | --- | --- |
| L0 逐文件原件 | 文件元数据、记录标签或批准的继承映射 | 核对原件和证书 SHA-256、快照及原位 |
| 逻辑 L1 | 直接继承原标签，清洗证据单列 | 无独立正文或标签分片，按逻辑引用追溯 |
| L2 每个正文分片 | 同文件的逐条 ID、来源、层级、内容哈希、定位及其他非正文列 | 标签行数、顺序和列值与目标分片逐项一致；跨文件/版本关联使用稳定记录 ID 与 lineage。L2 不因此增加评分或域。 |
| L3 未分词正文分片 | 上述标签，加实际产生的 score、bucket、domain 及其政策版本列 | 绑定该正文文件 SHA；只投影已有结果，不计算评分或聚类，也不绕过联合 L3 的验收。 |
| L3 tokenized 分片 | 同一文档的 ID、来源、评分/域、token 数等非 payload 列 | 单独绑定 tokenized Parquet 的 SHA，不沿用正文文件的标签；保留正文父版本和分词关系。 |
| L4 每个分片 | 本文件实际具备的来源、层级和专项标签 | 同样独立生成；高分或有标签文件都不能替代专项验收。 |
| attributes、decisions、lineage、rejected、errors、reports | 各表自身的非 payload 列；仅有 payload 的控制报告使用一行文件标签 | 无分级属性/报告仍无 `level`；例如 L2 产物中的 L1 排除记录继续标 L1，不被所属产物的层级覆盖。 |

下载端 L0 使用原件相对名和 SHA 核验标签及证书。若采用[本域负责人声明](DOMAIN_DECLARATIONS.md)，逐文件证书另以 `domain_owner_declarations` 指向声明文件。每个覆盖标签的 `main_evidence` 分别为类型和主域保存同一引用。主入口只在个人跟踪区登记 raw_objects.parquet 引用和版本。历史 source_labels.parquet 仅用于核对旧文件目录。

## 独立文件中有哪些绑定信息

每份标签 Parquet 的 schema metadata 键 `curator_pretrain.core.file_labels` 保存 JSON 上下文，可用 `pyarrow.parquet.read_schema(path).metadata` 查看，不依赖总表才能读到绑定：

| 字段 | 定义 |
| --- | --- |
| `schema_version` | 标签协议版本，当前 `file-labels-v1`。 |
| `artifact_id / artifact_kind / artifact_level` | 本标签所属产物 ID、类型和层级。`artifact_level` 是所属产物层级；行中的 `level` 是该记录自己的标签，两者不可互相替换。 |
| `representation` | 所属数据表示，L0 为 raw，其余按产物的 text/tokenized 记录。 |
| `target_path / target_sha256 / target_bytes / target_rows` | 绑定文件的 artifact 相对键、原字节 SHA-256、字节数和行数；未解析的 L0 行数为 null。改正文、改标签或重分片均须发布新版本。 |
| `storage / raw_object` | 产物内文件或固定 L0 对象引用；后者保留其实际对象定位。 |
| `mode` | records 表示逐行投影；file 表示单行文件标签。空的记录表保留空标签表和字段定义，不伪造记录。 |

记录标签默认保留目标表全部非 payload 列，因此新组件产生的自定义标签也能自动进入对应文件。固定排除 `text`、`input_ids`、`embedding`、`source_payload_json`、`payload_json`，避免复制完整正文、token、向量或原始 payload。标签里保留目标文件身份和记录 ID；这些 payload 继续从目标文件读取。新增大型 payload 列时，须评审其存储契约，不能假设任意新列都会自动被排除。

[来源子标签](SUBLABELS.md)的 `sublabels`、结构化证据、schema 与政策身份列也由同一接口逐文件投影。它们从 Normalize 起绑定出现项，在 L2 实体分片中投影；原厂质量名称只保存为 upstream_quality 等来源标签，不替代本项目 quality_score/quality_bucket。L0 原始文件不因补标而被改写。

文件名由目标路径最后一个扩展名替换为 `.parquet`；超出文件系统单个名称的 255 UTF-8 字节限制时，改用目标键的 SHA-256 名称，由总目录保留原键映射。

## 总目录、校验与追踪

`file_label_index.parquet` 每个目标文件一行，记录 `target_path/target_sha256/target_bytes/target_rows`、storage、`labels_path/labels_sha256/labels_rows` 和 mode。它不是全数据集的逐条标签大表。所有标签文件和总目录都进入同一 `files.jsonl`、manifest 与原子提交。

`python -m curator_pretrain inspect --root <tracking_root> --artifact-id <artifact_id>` 检查实际文件 SHA、标签上下文、完整文件覆盖、逐行 ID/值/顺序以及额外或缺失标签。即使重新生成外层文件清单，错误投影或调换文件标签仍不通过。

`trace` 的每个节点返回 `file_labels`，包含命中数据文件与独立标签路径；回到 L0 时 `raw_origin.source_file_label` 指向单独原文件的标签，`source_label_table` 保留旧总表路径。不要仅用相同行号连接不同文件；行顺序只用于同一 SHA 绑定文件内部校验。

## 贡献、参数与版本规则

- 数据贡献者仍填写来源、版本、language、data_types 等规定字段；逐文件标签由提交器生成，不接受手工填一个高层级来升级。
- 组件贡献者通过现有 `Snapshot.write_rows` / `import_parquet` 保存结果及逐条标签/lineage。提交器统一投影；不要绕过接口直接发布散落在目录中的文件，也不要自行把所有来源合成一个标签表。
- Infra 贡献者变更分片、写批或提交路径时，验证每个分片一份标签、空表、重复/缺失/错配拒绝、引用原件只读、恢复/刷新及 trace 链接。仍须遵循[扩展与验收](README.md#component-interfaces)和[吞吐边界](SCALING.md)。

唯一复用的工程旋钮是 `artifact_io.parquet_batch_rows`：每次标签投影/写入的最大行数，正整数，默认 **1024**；定义和配置位置见[阶段②参数](parameters/02-clean-dedup-decontam.md#artifact-io-工程参数)。它控制批量，不保证超大单行的字节/RSS，也不改变 Marin 的语义参数。校验按固定 1024 行读批，对完整文件执行，不抽样。

该契约覆盖所有层级的存储接口，不代表尚未完成的 L3/L4 模型或训练流程已经通过验收。

### 核对逐文件标签与实测读量

`run` 将结果 JSON 打印到标准输出，文件名由[调用方保存时指定](README.md#review-results)。其中 `verification_io.file_label_validations` 统计成功的完整标签投影检查次数，`file_label_reuses` 统计同一进程再次认证文件后复用投影结果的次数。一次检查可以覆盖许多分片。`forced_audits` 和 `sha256_payload_bytes` 分别统计强制核验次数和实际参与哈希的字节，可用于区分读盘成本和投影成本。

重新打开产物和在发布边界执行 Python 接口 `ArtifactStore.audit(ref)` 时，存储器检查 manifest、提交标记、清单、正文和标签的原始相对路径。指向相同字节的符号链接也会使检查失败。封存 L0 引用的上游原件按各自的原件证书核对。一个标签文件的物理行组最多容纳 1,024 行，合并小读批时待合并缓冲的预算为 4 MiB。单条宽记录可直接写出，原标签与正文的行对应关系保持一致。

共享盘若只提供整秒 ctime，同一秒内原地等长改写可能拥有完全相同的 inode、大小和时间戳。该文件的跨操作校验会重新读取字节。GPU 去重的临时 ID 映射每次从已核对 SHA 的同一份字节解码。正式发布和独立审计继续核验原件、分片及逐文件标签。
