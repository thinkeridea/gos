package pool

import "time"

// Config 池配置（随阶段扩展字段）。
type Config struct {
	MinWorkers    int
	MaxWorkers    int
	ShardCount    int
	PerShardCap   int
	IdleTimeout   time.Duration
	ScaleInterval time.Duration
	UseLockFree   bool
}
