package async

type Future[V any] interface {
	Poll(wake func()) (V, error, bool)
}
