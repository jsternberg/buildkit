package async

import (
	"context"
	"errors"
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

func NewExecutor() *Executor {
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

type valueOrError[V any] struct {
	value V
	err   error
}

type Result[V any] struct {
	ch <-chan valueOrError[V]
}

func (r *Result[V]) Wait(ctx context.Context) (v V, _ error) {
	select {
	case <-ctx.Done():
		return v, ctx.Err()
	case v := <-r.ch:
		return v.value, v.err
	}
}

func Spawn[V any](e *Executor, fut Future[V]) Result[V] {
	ch := make(chan valueOrError[V], 1)
	res := Func(func(ctx Context) valueOrError[V] {
		v, ok := Await(ctx, fut)
		if !ok {
			return valueOrError[V]{err: errors.New("no value returned")}
		}
		return valueOrError[V]{value: v}
	})

	f := wrapFuture(res)
	e.inflight.Add(1)
	e.unpark(f)
	return Result[V]{ch: ch}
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
