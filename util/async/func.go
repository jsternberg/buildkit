package async

import (
	"errors"
	"iter"
)

type Context struct {
	state *state
}

func Await[V any](ctx Context, fut Future[V]) (v V, _ error) {
	f := wrapFuture(fut)
	if !ctx.state.yield(f) {
		return v, errors.New("aborted")
	}
	v, err, ok := fut.Poll(nil)
	if !ok {
		err = errors.New("aborted")
	}
	return v, err
}

type state struct {
	yield func(future) bool
	wake  func()
}

func Func[V any](f func(Context) V) Future[V] {
	return FallibleFunc(func(ctx Context) (V, error) {
		return f(ctx), nil
	})
}

func FallibleFunc[V any](f func(Context) (V, error)) Future[V] {
	fut := &futureFunc[V]{}
	handle := func(yield func(future) bool) {
		ctx := Context{
			state: &state{yield: yield},
		}
		fut.value, fut.err = f(ctx)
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
	err   error
}

func (f *futureFunc[V]) Poll(wake func()) (v V, _ error, _ bool) {
	for {
		if f.it == nil {
			it, ok := f.next()
			if !ok {
				return f.value, f.err, true
			}
			f.it = it
		}

		if !f.it.Poll(wake) {
			// Not ready to advance the iterator yet.
			return v, nil, false
		}

		// Iterator has advanced.
		f.it = nil
	}
}
