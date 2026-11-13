package async

import (
	"iter"
	"sync"
	"sync/atomic"
)

type Future[V any] interface {
	Poll(wake func()) (V, bool)
}

type Context struct {
	state *state
}

func Await[V any](ctx Context, fut Future[V]) (v V, _ bool) {
	f := wrapFuture(fut)
	if !ctx.state.yield(f) {
		return v, false
	}
	return fut.Poll(nil)
}

type state struct {
	yield func(future) bool
	wake  func()
}

func Func[V any](f func(Context) V) Future[V] {
	fut := &futureFunc[V]{}
	handle := func(yield func(future) bool) {
		ctx := Context{
			state: &state{yield: yield},
		}
		fut.value = f(ctx)
	}
	fut.next, fut.stop = iter.Pull(handle)
	return fut
}

type future interface {
	Poll(wake func()) bool
}

type futureFunc[V any] struct {
	next  func() (future, bool)
	stop  func()
	it    future
	value V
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

func (f *futureFunc[V]) Poll(wake func()) (v V, _ bool) {
	for {
		if f.it == nil {
			it, ok := f.next()
			if !ok {
				return f.value, true
			}
			f.it = it
		}

		if !f.it.Poll(wake) {
			// Not ready to advance the iterator yet.
			return v, false
		}

		// Iterator has advanced.
		f.it = nil
	}
}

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

// type channelTask[V any] struct {
// 	v    V
// 	done bool
// 	wake func()
// 	mu   sync.Mutex
// }
//
// func (t *channelTask[T]) Poll(wake func()) (T, bool) {
// 	t.mu.Lock()
// 	defer t.mu.Unlock()
//
// 	if !t.done && wake != nil {
// 		t.wake = wake
// 	}
// 	return t.v, t.done
// }
//
// func channel[V any]() (Future[V], func(V)) {
// 	t := &channelTask[V]{}
// 	return t, func(value V) {
// 		t.mu.Lock()
// 		defer t.mu.Unlock()
//
// 		t.v = value
// 		t.done = true
// 		if t.wake != nil {
// 			t.wake()
// 		}
// 	}
// }
