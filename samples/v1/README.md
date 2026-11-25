# PodWeave v1 运行存量

这些文件由产品在 ECS Linux Docker 实际运行六个节点代理、写入 HTTP v1 API 和读取 WATCH 后生成。保存的四个状态切片可以独立打开。每个快照目录包含其原始 `checkpoint.v1.json` 与 `transactions.v1.ndjson`。checkpoint 已覆盖全部提交时 WAL 为空。

| 快照 | 可复查结果 |
| --- | --- |
| `parked` | Cordon 前的 6 个驻留，重叠 PDB 中至少一条预算阻塞高优先级 Pod，未写驱逐 |
| `active-nomination` | WAL 恢复活跃抢占、两个原始 victim 和两条重叠预算解释，victim 尚占资源 |
| `partial-drain` | b-1 已 cordon，一份驱逐终止、一份等待确认，仍占一个 slot |
| `final` | b-1 排空完成，所有四份终止收据、最终绑定和可重放操作顺序 |

`bindings.v1.json`、`evictions.v1.json` 与 `eviction-proofs.v1.json` 取自 API。 `inventory-evidence.v1.json` 归集同一水位的库存、预算、队列和容量。 `events.v1.json` 是连续读取的 watch 事件。 `report.v1.json` 包含关键阶段观察。 `*.inspect.v1.json` 是命令行从对应快照读回的摘要。

```sh
./bin/podweave inspect -state samples/v1/snapshots/active-nomination
```
