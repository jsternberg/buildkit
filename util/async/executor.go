package async

import (
	"context"
	"sync"
	"sync/atomic"

	"github.com/containerd/log"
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
			log.G(context.TODO()).Infof("executor loop, ready=%d, inflight=%d", len(e.ready), e.inflight.Load())
			for f := range e.ready {
				delete(e.ready, f)

				log.G(context.TODO()).Infof("woken up, future=%v", f)
				wake := func() { e.unpark(f) }
				if f.Poll(wake) {
					e.inflight.Add(-1)
				}
			}

			if e.signaled && e.inflight.Load() == 0 {
				return
			}
			log.G(context.TODO()).Infof("executor waiting, inflight=%d", e.inflight.Load())
			e.mu.Wait()
		}
	}()
}

type valueOrError[V any] struct {
	value V
	err   error
}

type Result[V any] struct {
	wait *func() (V, error)
}

// Wait will block the current goroutine until the result is available.
// This may be called multiple times with the same result.
//
// This method does not handle async cancellation. To do that, pass the context
// to the async future itself. Attempting to cancel an async function from the
// outside is too hard and inconsistent to be reliable.
func (r Result[V]) Wait() (V, error) {
	return (*r.wait)()
}

func Spawn[V any](e *Executor, fut Future[V]) Result[V] {
	ch := make(chan valueOrError[V], 1)
	res := Func(func(ctx Context) struct{} {
		// This may seem a bit strange as it may seem like it would just be
		// better to return the value directly, but since this is a top level
		// future that is passed to the executor, the only one waiting on the
		// value is the executor itself and it discards the return value.
		//
		// In order to break the awaited value out of the executor loop,
		// we use a channel to send the value to the Result.
		v, err := Await(ctx, fut)
		ch <- valueOrError[V]{value: v, err: err}
		return struct{}{}
	})

	f := wrapFuture(res)
	e.inflight.Add(1)
	e.unpark(f)

	wait := sync.OnceValues(func() (V, error) {
		v := <-ch
		return v.value, v.err
	})
	return Result[V]{wait: &wait}
}

func (e *Executor) Shutdown(ctx context.Context) error {
	e.mu.L.Lock()
	e.signaled = true
	e.mu.Signal()
	e.mu.L.Unlock()

	select {
	case <-e.done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (e *Executor) unpark(f future) {
	log.G(context.TODO()).Infof("unpark future=%v", f)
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
	_, _, ok := f.fut.Poll(wake)
	return ok
}
