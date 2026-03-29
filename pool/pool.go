package pool

import "context"

// Pool 占位：后续阶段实现。
type Pool struct{}

// New 创建池（P0 骨架，返回非 nil 占位）。
func New(cfg Config) (*Pool, error) {
	_ = cfg
	return &Pool{}, nil
}

// Shutdown 占位。
func (p *Pool) Shutdown(ctx context.Context) error {
	_ = p
	_ = ctx
	return nil
}
