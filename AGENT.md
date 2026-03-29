# AGENT.md — gos

本仓库为**单包根目录**模块 `github.com/thinkeridea/gos`，包名 **`gos`**：goroutine 池与统计。

## 对外 API

| 符号 | 说明 |
|------|------|
| `New(...Option) (*Pool, error)` | 函数选项创建池 |
| `(*Pool) Submit(fn func()) error` | 阻塞入队，池未关闭时不丢弃 |
| `(*Pool) SubmitContext(ctx, fn) error` | 可取消：入队前/执行前 ctx 取消则跳过 `fn` |
| `(*Pool) Shutdown(ctx) error` | 拒新任务，排空已入队任务，等待 worker 退出 |
| `(*Pool) Stats() Stats` | 原子统计快照 |
| `WithMaxWorkers` / `WithShardCount` / `WithPerShardCapacity` | 选项 |

## 并发与关闭

- 关闭后新 `Submit` / `SubmitContext` 返回 `ErrClosed` 并计入 `Stats.TasksRejected`。
- 已在队列中的任务仍会执行；`Shutdown` 在 worker 排空后结束（或调用方 `ctx` 超时返回 `ctx.Err()`）。

## Stats 字段

`WorkersCurrent`、`TasksRunning`、`TasksQueued`、`SubmitsBlocked`、`TasksCompleted`、`TasksCancelled`、`TasksRejected`、`ThroughputEMA`（完成速率 EWMA，近似任务/秒）。

## 测试

```bash
go test ./...
go test -race ./...
```

## Git

阶段提交与标签约定可按项目需要执行；禁止对共享分支 force-push。
