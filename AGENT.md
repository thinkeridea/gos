# AGENT.md — gos goroutine 池

本文件为人机协作的架构与流程约定；实现以本仓库 Go 代码为准。

## 模块与目录

| 路径 | 职责 |
|------|------|
| [`pool/`](pool/) | 对外 API：`Pool`、`Config`、`SubmitCtx`、`SubmitMust`、`Shutdown`、`Metrics` |
| [`internal/queue/`](internal/queue/) | 分片队列抽象：`Chan` 实现、`LockFree` 环（MPMC 有界环） |
| [`internal/scale/`](internal/scale/) | 目标 worker 数：EWMA、滞回、`DesiredWorkers` |
| [`internal/metrics/`](internal/metrics/) | 原子计数与 `Snapshot` |

## 并发与不变量

- **提交路径**：只做入队或拒绝；不执行业务 `fn`（除已开始的任务由业务自行处理 context）。
- **Worker 路径**：出队 →（对 `SubmitCtx`）执行前检查 `ctx` → 执行 `fn` → 更新指标。
- **关闭 `Shutdown`**：
  - 进入 `closing` 后拒绝新提交（`ErrClosed`）。
  - **已在队列中的任务仍会执行**；`SubmitMust` 在关闭过程中已接受的同样执行。
  - `Shutdown(ctx)`：等待队列排空且运行中任务结束，或 `ctx` 取消（返回 `ctx.Err()`）。

## 任务语义

1. **`SubmitCtx(ctx, fn)`**（可取消）  
   - 入队前若 `ctx` 已取消：不入队，计 `TasksCancelled`。  
   - 出队后执行前若 `ctx` 已取消：不执行 `fn`，计 `TasksCancelled`。  
   - 已开始执行的 `fn` 须自行观察 `ctx`（Go 惯例）。

2. **`SubmitMust(ctx, fn)`**（阻塞必达）  
   - 在池未关闭时：**必须**将任务送入队列并最终执行；不因「队列满」而静默丢弃（通过阻塞或内部反压直到可入队）。  
   - `ctx` 仅约束**调用方等待入队/完成**的上限；**不**作为任务逻辑取消语义（与 `SubmitCtx` 区分）。  
   - 关闭后新调用返回 `ErrClosed`。

## 队列策略

- **多分片**：`shard = (原子递增序号) % ShardCount`，降低单通道锁竞争。
- **`Chan` 实现**：每分片一带缓冲 `chan`，实现简单、与调度器协作好。
- **`LockFree` 实现**：每分片一有界 MPMC 环（cell sequence 算法），`Push` 满时返回 `false` 由上层重试/换片。
- **取舍**：`chan` 公平性、阻塞与 GC 友好；无锁环减少 mutex/调度开销，需注意容量与伪共享（分片即缓解）。

## 预测扩缩与空闲回收

- **禁止**唯一策略为「无空闲 worker 才来任务才新建」。
- **目标 worker 数**（见 `internal/scale`）：  
  `desired = clamp(α * ewmaDepth + β * ewmaArrival / max(1, ewmaComplete), min, max)`，再经滞回与当前值比较后调整。
- **空闲回收**：worker 在取任务阻塞超过 `IdleTimeout` 且 `currentWorkers > MinWorkers` 时退出；与 `desired` 协同，避免抖动。

## 指标（`metrics.Snapshot`）

| 字段 | 含义 |
|------|------|
| `WorkersCurrent` | 当前 worker goroutine 数 |
| `TasksRunning` | 正在执行的任务数 |
| `TasksQueued` | 各分片队列中等待执行的任务数 |
| `SubmitsBlocked` | 因反压阻塞在提交的累计次数（`AddUint64`） |
| `TasksCompleted` | 已执行完成 |
| `TasksCancelled` | 未执行即取消（`SubmitCtx`） |
| `TasksRejected` | 关闭后拒绝的提交 |
| `ThroughputEMA` | 完成速率 EWMA（任务/秒，近似） |

## 测试与质量

- 必跑：`go test ./...`、`go test -race ./pool/... ./internal/...`
- 基准：`go test -bench=. -benchmem ./pool/...`

## Git 阶段标签

每完成一阶段：

```bash
git add -A
git commit -m "phase(Pn): 简述"
git tag <tag>
```

建议标签见仓库发布说明；回滚：`git checkout <tag>`。禁止对共享 `main` 做 force-push。

## 风险说明

「管理几十万 goroutine」指**峰值可配置**与生命周期受控；长期常驻极大量 worker 会显著消耗内存与调度资源。生产应设合理 `MaxWorkers` 并监控指标。
