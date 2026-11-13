package async

import (
	"fmt"
	"sync"
	"testing"
	"time"
)

func TestAsyncUsage(t *testing.T) {
	executor := newExecutor()
	executor.Start()

	Spawn(executor, AsyncTask(0))
	Spawn(executor, AsyncTask(time.Second))
	<-executor.Wait()
}

func sleep(d time.Duration) Future[time.Time] {
	task := &channelTask[time.Time]{}
	time.AfterFunc(d, func() {
		task.mu.Lock()
		defer task.mu.Unlock()

		task.v = time.Now()
		task.done = true
		if task.wake != nil {
			task.wake()
		}
	})
	return task
}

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

// when running an async task
// need to signal to the executor that we're waiting
// need a way to signal to the executor that we're ready to run again
// async task will be a sequence
// each time that it needs to pause, will return something?

func AsyncTask(block time.Duration) Future[int] {
	return Func(func(ctx Context) int {
		fmt.Println("first part")
		if _, ok := Await(ctx, sleep(time.Second)); !ok {
			return 0
		}
		fmt.Println("second part")
		time.Sleep(block)
		fmt.Println("third part")
		return 0
	})
}
