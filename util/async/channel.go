package async

import "sync"

type channelTask[V any] struct {
	v    V
	done bool
	wake func()
	mu   sync.Mutex
}

func (t *channelTask[T]) Poll(wake func()) (T, bool) {
	t.mu.Lock()
	defer t.mu.Unlock()

	if !t.done && wake != nil {
		t.wake = wake
	}
	return t.v, t.done
}

func Channel[V any]() (recv Future[V], send func(V)) {
	t := &channelTask[V]{}
	return t, func(value V) {
		t.mu.Lock()
		defer t.mu.Unlock()

		t.v = value
		t.done = true
		if t.wake != nil {
			t.wake()
		}
	}
}
