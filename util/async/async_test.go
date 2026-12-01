package async

import (
	"fmt"
	"testing"
	"time"
)

func TestAsyncUsage(t *testing.T) {
	executor := NewExecutor()
	executor.Start()

	Spawn(executor, AsyncTask(0))
	Spawn(executor, AsyncTask(time.Second))
	<-executor.Wait()
}

// when running an async task
// need to signal to the executor that we're waiting
// need a way to signal to the executor that we're ready to run again
// async task will be a sequence
// each time that it needs to pause, will return something?

func AsyncTask(block time.Duration) Future[int] {
	return Func(func(ctx Context) int {
		fmt.Println("first part")
		if _, ok := Await(ctx, Sleep(time.Second)); !ok {
			return 0
		}
		fmt.Println("second part")
		time.Sleep(block)
		fmt.Println("third part")
		return 0
	})
}
