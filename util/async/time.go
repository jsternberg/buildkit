package async

import "time"

func Sleep(d time.Duration) Future[time.Time] {
	recv, send, _ := Channel[time.Time]()
	time.AfterFunc(d, func() {
		send(time.Now())
	})
	return recv
}
