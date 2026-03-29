package gos

import "runtime"

type options struct {
	maxWorkers  int
	shardCount  int
	perShardCap int
}

func defaultOptions() options {
	return options{
		maxWorkers:  runtime.NumCPU(),
		shardCount:  1,
		perShardCap: 1024,
	}
}

// Option 使用函数选项配置池。
type Option func(*options)

// WithMaxWorkers 设置 worker goroutine 上限（至少为 1）。
func WithMaxWorkers(n int) Option {
	return func(o *options) {
		o.maxWorkers = n
	}
}

// WithShardCount 设置任务队列分片数（至少为 1），用于降低单通道竞争。
func WithShardCount(n int) Option {
	return func(o *options) {
		o.shardCount = n
	}
}

// WithPerShardCapacity 设置每个分片队列缓冲容量（至少为 1）。
func WithPerShardCapacity(n int) Option {
	return func(o *options) {
		o.perShardCap = n
	}
}
