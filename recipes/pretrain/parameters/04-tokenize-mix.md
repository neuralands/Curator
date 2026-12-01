# 阶段④：L3分词与CLIMB Data Mix

建议配置在 [04-tokenize-mix.json](../configs/stages/04-tokenize-mix.json)。阶段顺序为Mixture Sampling → Proxy Training → Evaluation → Predictor/Selection；不接Olmix。调度接口不替代尚未接通的训练/评测/入池执行器。

| 参数 | 定义、默认与调整规则 |
| --- | --- |
| `tokenization.input_level` | 固定L3；联合评分/域已完成后才发布正式tokenized语料。 |
| `tokenizer_id / tokenizer_revision / tokenizer_assets_sha256` | 固定同一Qwen tokenizer的身份、版本与资产校验；示例ID为Qwen/Qwen3.5-0.8B-Base，其余默认null待实际核实。 |
| `add_special_tokens / append_eod / eod_token_id` | 是否自动添加模型特殊token（默认false）、是否文档末追加EOD（默认true）及实际EOD ID（默认null待资产核实）；必须明确计入库存和有效token预算的口径。 |
| `truncate` | 默认false，不截断正式正文token；packing/sequence sampling是loader边界，不在这里静默截长文。 |
| `mix.structure / initialization` | 固定上述四步；默认fixed_base_cpt，从相同固定Base出发比较配比。from-scratch须另开实验组，不能共拟合。 |
| `base_checkpoint / base_checkpoint_revision` | 实际Base权重/配置及不可变版本；默认null，未确定时不能提交训练。 |
| `effective_token_budget` | 每个可比trial实际参与loss的token预算，正整数；默认null等待实验定义。不是文件字节、文档数或仅计划步数。 |
| `seed / maximum_exposure` | 候选种子默认42；每域计划等效遍历上限默认4，定义为预算×域权重/真实Qwen库存，超出拒绝。 |
| `scheduling.workers` | 同时持有的独立trial资源槽数，默认1；正整数，不等于节点数或允许超卖GPU数。 |
| `cpus_per_worker / gpus_per_worker` | 每槽Ray逻辑资源，默认1CPU/1整GPU；GPU为0仅用于CPU调度验证，不支持分数GPU共享。CPU声明不是进程内线程限制。 |
| `queue_timeout_s / trial_timeout_s` | 分别是资源槽从提交到ready的等待期限（默认1800秒），和单trial从领取到训练及评测完成的期限（默认86400秒）；超时记失败证据，不伪造分数。 |
| `poll_interval_s` | ray.wait检查间隔上限，默认1秒，正有限实数；缩小增加控制面查询。 |
| `max_worker_restarts` | 每槽故障/超时后的最大重建次数，默认1；非负整数；不自动重跑失败trial或更改seed。 |

初始候选库函数的`count/temperature/strengths`等定义及公式见[CLIMB参数](../README.md#20-域与-climb-data-mix)。当前它们是库函数参数，不在JSON中放无执行器消费的占位开关。Predictor必须记录训练数据/指标定义、独立holdout误差与排序；其模型超参数随实际接入组件登记。

L3保留text与tokenized两套Parquet版本，后者指回前者，保留相同业务ID、域和评分。Megatron需要的bin/idx仅在读取边界生成可重建缓存。入围权重必须真实训练、统一评测、换seed复验；未通过不发布训练包。[独立调度与infra验收](../SCALING.md)。
