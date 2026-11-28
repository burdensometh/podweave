# PodWeave

PodWeave 是 Kubernetes 风格的多可用区 Pod 调度器。控制器为具体 Pod UID 分配 Node UID 和 CPU、内存、槽位。它按可用区硬散布副本，在 PDB 约束下进行抢占和排空，并通过实际 HTTP 节点代理验证就绪和终止。假 API、调度器、持久账本和本地工作负载代理可以在一台 Linux 主机或独立容器中运行。

## 启动

需要 Go 1.23 和 Linux。只使用标准库。

```sh
mkdir -p bin
go build -trimpath -o bin/podweave ./cmd/podweave
bin/podweave serve -config config/podweave.v1.json
```

默认监听数值 loopback 地址 `127.0.0.1:8090`，一个状态目录由一个进程持有写锁。配置可指定事件保留、调谐周期、命名空间尝试时隙、尝试租期与退避上限。节点代理只启动随项目提供的本地工作负载。绑定、Ready 和实际终止各有独立观测，控制器依据代理确认推进状态。

节点可在登记时通过 `healthLeaseMillis` 配置健康租期。配置了租期的节点，其代理在每次轮询时向 `POST /v1/agents/health` 上报节点级心跳（携带 Node UID），持续续租。租期到期后该 Node UID 不接受新的绑定：原驻留 Pod 继续占用资源且不被驱逐，但其 Ready 不再计入 PDB，规划接口把该节点标记为 `NodeLeaseExpired`。代理恢复心跳后按当前节点身份与既有 cordon/排空状态重新评估——仍在 cordon 的节点依旧不可新绑。续租沿用最近一次心跳确定的到期时间，该时间随状态持久化，控制器重开后沿用同一租期判定。未配置 `healthLeaseMillis` 的旧节点不发送心跳，继续按现有 Ready 规则工作，对其调用健康接口会返回冲突。

登记 Node，另开进程运行相应代理，再提交 Pod。

```sh
curl -sS -X PUT -H 'Content-Type: application/json' http://127.0.0.1:8090/v1/nodes -d '{
  "apiVersion":"podweave.io/v1","operation":"add-node-one",
  "object":{"uid":"node-one","name":"node-one","zone":"zone-a","resourceVersion":0,"ready":true,
  "allocatable":{"cpuMillis":4000,"memoryBytes":1073741824,"slots":8}}
}'
bin/podweave agent -node node-one
curl -sS -X PUT -H 'Content-Type: application/json' http://127.0.0.1:8090/v1/pods -d '{
  "apiVersion":"podweave.io/v1","operation":"submit-pod-one",
  "object":{"uid":"pod-one","name":"pod-one","namespace":"demo","resourceVersion":0,"priority":10,
  "requests":{"cpuMillis":250,"memoryBytes":67108864,"slots":1}}
}'
curl -sS http://127.0.0.1:8090/v1/bindings
```

首次写入用版本 0，更新带该对象最近观察到的资源版本。每次成功的变更分配一个全局版本。使用相同操作 ID 重送同一请求可查回原结果，重用 ID 传不同内容返回 409。事件游标在保留段外时返回 410，客户端重新 LIST 并越过同一水位继续观察。

## 调度与恢复

- `queue.Admit` 保存提交序。领取按优先级、提交序号和 Pod UID，命名空间限制同时有效的尝试数。过期、队列轮转和 Pod 版本变化会使旧尝试失效。PARKED 条目保存原因、失败次数和下一次重试时间。
- `topology.Rank` 从同一库存水位筛选 Ready、可调度和标签/taint 合规的节点。可放域即使暂时资源不足也参与域计数。按 zone 计算同命名空间匹配 selector 的现存绑定，用拟放域放入后的数量减去放入前最低域计数。选择低倾斜、剩余资源向量较小及 UID 排序靠前的节点。筛选结果可从规划 API 复算。
- `binding.TryBind` 和 `CommitNominated` 在事务内再次检查尝试身份、库存水位、真实容量和 Node cordon。绑定与队列完成同时提交。Ready 使用绑定版本及准备状态水位；终止使用原绑定及驱逐身份，旧 UID 的报告无法改变同名新节点。
- 健康租期是节点 UID 上的独立活性信号。`NodeRecord.HealthLeaseExpired(now)` 仅对配置了 `healthLeaseMillis` 的节点生效：无心跳或最近心跳超过租期即到期。`EligibleAt` 把到期节点与未就绪/cordon 同等对待而拒绝新绑定，PDB 的 Ready 计数经 `HealthyAt` 排除到期节点；驻留绑定与容量占用保持不变。节点写操作保留服务端维护的 `lastHealthAt`，心跳只更新该时间戳，不改 Ready、cordon 或退休状态。
- `disruption.Nominate` 在无法直绑时按相对优先级选择 victim 前缀，在真实占用上模拟释放并重算散布。每个重叠 PDB 以 Ready 驻留减此前保留和本次拟驱逐，PDB 拒绝不会产生部分驱逐。容量随着确认终止逐维进入请求方预留，尚未退出的绑定继续占用。取消计划只撤回尚未派发的驱逐。
- `disruption.AdvanceDrain` 在 cordon 后为当前驻留递进申请驱逐，重复使用 PDB 规则和代理确认。节点准备排空时的调度计划失效。仍有驻留期间公开阻塞或等待状态；最后一个驻留终止才完成。
- `state.Commit` 将跨表变化写到 `transactions.v1.ndjson` 同一个带前序摘要的事务帧并 fsync。 `Checkpoint` 先原子更新 `checkpoint.v1.json` 并同步目录，再裁剪 WAL。 `Replay` 读取检查点和活动尾部，校验记录摘要、操作序列、增量转换、资源和收据不变量。离线 `inspect` 应对已停止的实例或复制出的快照运行。

生产状态采用单领导进程和本地文件。为了让并发结果清楚，规划使用全局水位围栏，事务验证在写锁内完成。全量重列和部分热路径仍保留易核对的基线实现。

## HTTP 入口

| 接口 | 结果 |
| --- | --- |
| `GET /healthz`、`GET /v1/inventory` | 当前水位、Node/Pod/PDB 库存 |
| `PUT /v1/nodes`、`POST /v1/nodes/retire` | Node 当前状态和代际退休 |
| `PUT /v1/pods`、`PUT /v1/pdbs` | Pod 入队和 PDB 写入 |
| `GET /v1/queue`、`GET /v1/pdbs` | 排序的队列、各命名空间时隙、预算人口与在途扣减 |
| `GET /v1/plan/{pod}` | 从同一水位生成的放置和可能的抢占说明 |
| `GET /v1/bindings`、`GET /v1/capacity/{node}` | 实际绑定和节点的容量三分量 |
| `GET /v1/nominations`、`POST /v1/nominations/cancel` | 预留及取消 |
| `POST /v1/drains`、`GET /v1/drains/{node}` | 带预期 Node 版本的 cordon 及排空进度 |
| `GET /v1/evictions`、`GET /v1/evictions/{id}` | 驱逐收据及可复算 PDB 和终态证据 |
| `GET /v1/nodes/{node}/work`、`POST /v1/agents/dispatch`、`POST /v1/agents/health`、`POST /v1/agents/report` | 节点绑定、待执行驱逐、节点健康心跳和代理回执 |
| `GET /v1/events?after=N&limit=M`、`GET /v1/watch?after=N` | 保留事件分页或可重连 NDJSON 流 |
| `GET /v1/operations/{id}`、`POST /v1/checkpoint` | 操作查回与状态检查点 |

`podweave observe` 将库存 LIST 与长连接 WATCH 组合。断开或游标过期时重新 LIST，流输出分别保留触发事件和 relist 标记。退役对象仍保留旧 UID 的历史。

## 演示和原生验证

```sh
sh scripts/demo.sh ./bin/podweave var/run-01
bin/podweave inspect -state var/run-01/snapshots/active-nomination
go test -count=1 ./...
CGO_ENABLED=1 go test -race -count=1 ./...
go test -run '^$' -bench 'Benchmark(WakeParked|TopologyDomains|VictimPrefix)$' -benchmem ./queue ./topology ./disruption
```

演示需要一个新的输出目录。脚本启动三个可用区共六个逻辑节点代理，各自启动受控的真实子进程。普通 Pod 分散到三个区。装满节点后，可解除的重叠 PDB 先拦截高优 Pod，然后产生抢占预留。演示在预留生效后和排空部分完成时重开控制器，代理继续从同一个 HTTP 地址接收工作。最终写出绑定、驱逐收据、预算证明、容量账、WATCH 事件和四个可独立重放的持久状态。

原生故障验证使用手动时钟、提交前后钩子、放置 barrier、可替换的 WATCH 来源和受控工作代理。基准分别覆盖一万个 parked 条目、五千节点/五万驻留的域计算，以及两百个候选节点的 victim 前缀扫描。[真实 v1 运行快照](samples/v1/README.md)
