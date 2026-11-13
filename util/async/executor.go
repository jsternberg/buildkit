package async

import (
	"sync"
	"sync/atomic"
)

type Executor struct {
	mu       *sync.Cond
	ready    map[future]struct{}
	inflight atomic.Int32
	signaled bool
	done     chan struct{}
}

func newExecutor() *Executor {
	return &Executor{
		mu:    sync.NewCond(&sync.Mutex{}),
		ready: make(map[future]struct{}),
		done:  make(chan struct{}),
	}
}

func (e *Executor) Start() {
	go func() {
		defer close(e.done)

		e.mu.L.Lock()
		defer e.mu.L.Unlock()

		for {
			for f := range e.ready {
				delete(e.ready, f)

				wake := func() { e.unpark(f) }
				if f.Poll(wake) {
					e.inflight.Add(-1)
				}
			}

			if e.signaled && e.inflight.Load() == 0 {
				return
			}
			e.mu.Wait()
		}
	}()
}

func Spawn[V any](e *Executor, fut Future[V]) {
	f := wrapFuture(fut)
	e.inflight.Add(1)
	e.unpark(f)
}

func (e *Executor) Wait() <-chan struct{} {
	e.mu.L.Lock()
	e.signaled = true
	e.mu.Signal()
	e.mu.L.Unlock()
	return e.done
}

func (e *Executor) unpark(f future) {
	e.mu.L.Lock()
	defer e.mu.L.Unlock()

	e.ready[f] = struct{}{}
	e.mu.Signal()
}

type futureWrapper[V any] struct {
	fut Future[V]
}

func wrapFuture[V any](fut Future[V]) future {
	return &futureWrapper[V]{fut: fut}
}

func (f *futureWrapper[V]) Poll(wake func()) bool {
	_, ok := f.fut.Poll(wake)
	return ok
}
