package queue

import (
	"errors"
	"sync"
	"time"
	"log"
)

type Queue struct {
	mu sync.Mutex
	ch chan string
	inFlight map[string]struct{}
}

func NewQueue(size int) *Queue {
	return &Queue{
		ch: make(chan string, size),
		inFlight: make(map[string]struct{}),
	}
}

func (q *Queue) Enqueue(id string) error {
	q.mu.Lock()

	if q.checkInFlight(id){
		q.mu.Unlock()
		return errors.New("job already exists in queue")
	}

	q.markInFlight(id)

	q.mu.Unlock()

	select{
	case q.ch <- id:
		return nil
	case <-time.After(100 * time.Millisecond):
		err := q.RemoveFromInFlight(id)
		if err != nil {
			log.Printf("failed to remove job from in-flight: %v", err)
		}
		return ErrQueueFull
	}
}

func (q *Queue) Dequeue() <-chan string {
	return q.ch
}

func (q *Queue) markInFlight(id string){
	q.inFlight[id] = struct{}{}
}

func (q *Queue) checkInFlight(id string) bool{
	if _, exist := q.inFlight[id]; !exist{
		return false
	}

	return true
}

func (q *Queue) RemoveFromInFlight(id string) error{
	q.mu.Lock()
    defer q.mu.Unlock()
	if !q.checkInFlight(id){
		return errors.New("job does not exist in queue")
	}

	delete(q.inFlight, id)
	return nil
}
