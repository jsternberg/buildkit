package async

import (
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
)

func TestAsyncUsage(t *testing.T) {
	executor := NewExecutor()
	executor.Start()

	res1 := Spawn(executor, AsyncTask(0))
	res2 := Spawn(executor, AsyncTask(time.Second))

	_, err := res1.Wait()
	assert.NoError(t, err)

	_, err = res2.Wait()
	assert.NoError(t, err)

	err = executor.Shutdown(t.Context())
	assert.NoError(t, err)
}

// when running an async task
// need to signal to the executor that we're waiting
// need a way to signal to the executor that we're ready to run again
// async task will be a sequence
// each time that it needs to pause, will return something?

func AsyncTask(block time.Duration) Future[int] {
	return Func(func(ctx Context) int {
		fmt.Println("first part")
		if _, err := Await(ctx, Sleep(time.Second)); err != nil {
			return 1
		}
		fmt.Println("second part")
		time.Sleep(block)
		fmt.Println("third part")
		return 0
	})
}
