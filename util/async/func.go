package async

import "iter"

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
