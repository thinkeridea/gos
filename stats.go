package gos

import (
	"math"
	"sync/atomic"
)

// Stats 为池的运行时统计快照（非原子整体，各字段为读取时刻的近似值）。
type Stats struct {
	WorkersCurrent uint64
	TasksRunning   uint64
	TasksQueued    uint64
	SubmitsBlocked uint64
	TasksCompleted uint64
	TasksCancelled uint64
	TasksRejected  uint64
	ThroughputEMA  float64
}

type poolStats struct {
	workersCurrent atomic.Uint64
	tasksRunning   atomic.Uint64
	tasksQueued    atomic.Uint64
	submitsBlocked atomic.Uint64
	tasksCompleted atomic.Uint64
	tasksCancelled atomic.Uint64
	tasksRejected  atomic.Uint64
	throughputEMA  atomic.Uint64
}

func (s *poolStats) snapshot() Stats {
	return Stats{
		WorkersCurrent: s.workersCurrent.Load(),
		TasksRunning:   s.tasksRunning.Load(),
		TasksQueued:    s.tasksQueued.Load(),
		SubmitsBlocked: s.submitsBlocked.Load(),
		TasksCompleted: s.tasksCompleted.Load(),
		TasksCancelled: s.tasksCancelled.Load(),
		TasksRejected:  s.tasksRejected.Load(),
		ThroughputEMA:  math.Float64frombits(s.throughputEMA.Load()),
	}
}

func (s *poolStats) addWorkers(delta int64) {
	if delta >= 0 {
		s.workersCurrent.Add(uint64(delta))
		return
	}
	d := uint64(-delta)
	for {
		cur := s.workersCurrent.Load()
		nv := uint64(0)
		if cur >= d {
			nv = cur - d
		}
		if s.workersCurrent.CompareAndSwap(cur, nv) {
			return
		}
	}
}

func (s *poolStats) setWorkers(v uint64) { s.workersCurrent.Store(v) }

func (s *poolStats) addRunning(delta int64) {
	if delta >= 0 {
		s.tasksRunning.Add(uint64(delta))
		return
	}
	d := uint64(-delta)
	for {
		cur := s.tasksRunning.Load()
		nv := uint64(0)
		if cur >= d {
			nv = cur - d
		}
		if s.tasksRunning.CompareAndSwap(cur, nv) {
			return
		}
	}
}

func (s *poolStats) addQueued(delta int64) {
	if delta >= 0 {
		s.tasksQueued.Add(uint64(delta))
		return
	}
	d := uint64(-delta)
	for {
		cur := s.tasksQueued.Load()
		nv := uint64(0)
		if cur >= d {
			nv = cur - d
		}
		if s.tasksQueued.CompareAndSwap(cur, nv) {
			return
		}
	}
}

func (s *poolStats) incSubmitsBlocked() { s.submitsBlocked.Add(1) }

func (s *poolStats) incCompleted() { s.tasksCompleted.Add(1) }

func (s *poolStats) observeCompletion(alpha, dtSec float64) {
	s.incCompleted()
	if dtSec <= 0 || alpha <= 0 {
		return
	}
	instant := 1.0 / dtSec
	for {
		old := math.Float64frombits(s.throughputEMA.Load())
		next := old*(1-alpha) + instant*alpha
		if s.throughputEMA.CompareAndSwap(math.Float64bits(old), math.Float64bits(next)) {
			return
		}
	}
}

func (s *poolStats) incCancelled() { s.tasksCancelled.Add(1) }
func (s *poolStats) incRejected()  { s.tasksRejected.Add(1) }
