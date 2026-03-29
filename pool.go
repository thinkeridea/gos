package gos

import (
	"context"
	"sync"
	"sync/atomic"
	"time"
)

type task struct {
	useCtx   bool
	ctx      context.Context
	fn       func()
	done     chan struct{}
	doneOnce sync.Once
}

func (t *task) signalDone() {
	if t.done == nil {
		return
	}
	t.doneOnce.Do(func() { close(t.done) })
}

// Pool 是带分片队列的 goroutine 池。
type Pool struct {
	ctx    context.Context
	cancel context.CancelFunc

	shards []chan *task

	st poolStats

	closing atomic.Bool
	wg      sync.WaitGroup

	submitRot atomic.Uint64
}

// New 使用函数选项创建池并启动 worker。
func New(opts ...Option) (*Pool, error) {
	o := defaultOptions()
	for _, opt := range opts {
		opt(&o)
	}
	if o.maxWorkers < 1 {
		o.maxWorkers = 1
	}
	if o.shardCount < 1 {
		o.shardCount = 1
	}
	if o.perShardCap < 1 {
		o.perShardCap = 1024
	}

	pctx, cancel := context.WithCancel(context.Background())
	p := &Pool{
		ctx:    pctx,
		cancel: cancel,
	}
	p.shards = make([]chan *task, o.shardCount)
	for i := range p.shards {
		p.shards[i] = make(chan *task, o.perShardCap)
	}

	p.st.setWorkers(uint64(o.maxWorkers))
	for i := 0; i < o.maxWorkers; i++ {
		p.wg.Add(1)
		go p.worker(i)
	}
	return p, nil
}

func (p *Pool) worker(id int) {
	defer p.wg.Done()
	for {
		select {
		case <-p.ctx.Done():
			p.drainAllShards()
			return
		default:
		}

		t, ok := p.popOne(id)
		if !ok {
			return
		}
		if t == nil {
			continue
		}
		p.runTask(t)
	}
}

func (p *Pool) popOne(workerID int) (*task, bool) {
	if t, ok := p.tryPopAny(workerID); ok {
		return t, true
	}
	primary := workerID % len(p.shards)
	ch := p.shards[primary]
	select {
	case t := <-ch:
		if t == nil {
			return nil, true
		}
		p.st.addQueued(-1)
		return t, true
	case <-p.ctx.Done():
		return nil, false
	}
}

func (p *Pool) tryPopAny(workerID int) (*task, bool) {
	s := len(p.shards)
	for k := 0; k < s; k++ {
		j := (workerID + k) % s
		select {
		case t := <-p.shards[j]:
			if t == nil {
				return nil, true
			}
			p.st.addQueued(-1)
			return t, true
		default:
		}
	}
	return nil, false
}

func (p *Pool) drainAllShards() {
	for {
		var ran bool
		for _, ch := range p.shards {
			select {
			case t := <-ch:
				if t != nil {
					p.st.addQueued(-1)
					p.runTask(t)
					ran = true
				}
			default:
			}
		}
		if !ran {
			return
		}
	}
}

func (p *Pool) runTask(t *task) {
	if t.useCtx && t.ctx != nil {
		select {
		case <-t.ctx.Done():
			p.st.incCancelled()
			t.signalDone()
			return
		default:
		}
	}
	p.st.addRunning(1)
	start := time.Now()
	defer func() {
		p.st.addRunning(-1)
		p.st.observeCompletion(0.2, time.Since(start).Seconds())
		t.signalDone()
	}()
	t.fn()
}

// Submit 提交任务：在池未关闭时阻塞直到入队成功，不丢弃任务。
func (p *Pool) Submit(fn func()) error {
	return p.enqueue(context.Background(), &task{useCtx: false, fn: fn}, true)
}

// SubmitContext 提交可取消任务：入队前或执行前若 ctx 取消则不再执行 fn。
func (p *Pool) SubmitContext(ctx context.Context, fn func()) error {
	if p.closing.Load() {
		p.st.incRejected()
		return ErrClosed
	}
	if ctx != nil {
		select {
		case <-ctx.Done():
			p.st.incCancelled()
			return ctx.Err()
		default:
		}
	}
	return p.enqueue(ctx, &task{useCtx: true, ctx: ctx, fn: fn}, false)
}

func (p *Pool) enqueue(ctx context.Context, t *task, must bool) error {
	idx := int(p.submitRot.Add(1)-1) % len(p.shards)
	ch := p.shards[idx]
	p.st.addQueued(1)

	if must {
		for {
			if p.closing.Load() {
				p.st.addQueued(-1)
				p.st.incRejected()
				return ErrClosed
			}
			select {
			case ch <- t:
				return nil
			case <-p.ctx.Done():
				p.st.addQueued(-1)
				p.st.incRejected()
				return ErrClosed
			default:
				p.st.incSubmitsBlocked()
				select {
				case ch <- t:
					return nil
				case <-p.ctx.Done():
					p.st.addQueued(-1)
					p.st.incRejected()
					return ErrClosed
				}
			}
		}
	}

	select {
	case <-ctx.Done():
		p.st.addQueued(-1)
		p.st.incCancelled()
		return ctx.Err()
	case <-p.ctx.Done():
		p.st.addQueued(-1)
		p.st.incRejected()
		return ErrClosed
	case ch <- t:
		return nil
	}
}

// Stats 返回当前统计快照。
func (p *Pool) Stats() Stats {
	return p.st.snapshot()
}

// Shutdown 停止接受新任务，worker 排空队列后退出；等待结束或 ctx 取消。
func (p *Pool) Shutdown(ctx context.Context) error {
	p.closing.Store(true)
	p.cancel()
	done := make(chan struct{})
	go func() {
		p.wg.Wait()
		close(done)
	}()
	select {
	case <-done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}
