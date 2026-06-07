package queue
import "errors"

var ErrQueueFull = errors.New("queue is full")
var ErrQueueClosed = errors.New("queue is closed")
