package async

import (
	"sync"
)

type channelTask[V any] struct {
	v     V
	done  bool
	cause error
	wake  func()
	mu    sync.Mutex
}

func (t *channelTask[V]) Poll(wake func()) (V, error, bool) {
	t.mu.Lock()
	defer t.mu.Unlock()

	if !t.done && wake != nil {
		t.wake = wake
	}
	return t.v, t.cause, t.done
}

func Channel[V any]() (recv Future[V], send func(V), cancel func(error)) {
	t := &channelTask[V]{}
	send = func(value V) {
		t.complete(value, nil)
	}
	cancel = func(cause error) {
		var value V
		t.complete(value, cause)
	}
	return t, send, cancel
}

func (t *channelTask[V]) complete(value V, cause error) {
	t.mu.Lock()
	defer t.mu.Unlock()

	t.v = value
	t.cause = cause
	t.done = true
	if t.wake != nil {
		t.wake()
	}
}
