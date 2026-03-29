package gos

import (
	"context"
	"sync/atomic"
	"testing"
	"time"
)

func TestSubmitShutdown(t *testing.T) {
	p, err := New(WithMaxWorkers(4), WithPerShardCapacity(128))
	if err != nil {
		t.Fatal(err)
	}
	var n atomic.Int32
	for i := 0; i < 100; i++ {
		if err := p.Submit(func() { n.Add(1) }); err != nil {
			t.Fatal(err)
		}
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := p.Shutdown(ctx); err != nil {
		t.Fatal(err)
	}
	if n.Load() != 100 {
		t.Fatalf("want 100 runs got %d", n.Load())
	}
}

func TestSubmitContextCancelBeforeEnqueue(t *testing.T) {
	p, err := New(WithMaxWorkers(2), WithPerShardCapacity(8))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = p.Shutdown(context.Background()) }()

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := p.SubmitContext(ctx, func() { t.Fatal("should not run") }); err == nil {
		t.Fatal("want error")
	}
	s := p.Stats()
	if s.TasksCancelled == 0 {
		t.Fatal("expected cancelled stat")
	}
}

func TestShutdownRejectsNew(t *testing.T) {
	p, err := New(WithMaxWorkers(2))
	if err != nil {
		t.Fatal(err)
	}
	_ = p.Shutdown(context.Background())
	if err := p.Submit(func() {}); err != ErrClosed {
		t.Fatalf("want ErrClosed got %v", err)
	}
}

func TestShardedSubmit(t *testing.T) {
	p, err := New(WithMaxWorkers(8), WithShardCount(4), WithPerShardCapacity(64))
	if err != nil {
		t.Fatal(err)
	}
	var n atomic.Int32
	for i := 0; i < 40; i++ {
		if err := p.Submit(func() { n.Add(1) }); err != nil {
			t.Fatal(err)
		}
	}
	if err := p.Shutdown(context.Background()); err != nil {
		t.Fatal(err)
	}
	if n.Load() != 40 {
		t.Fatalf("want 40 got %d", n.Load())
	}
}
