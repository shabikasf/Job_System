package worker

import (
	"context"
	"job_system/internal/job"
	"job_system/internal/queue"
	"log"
	"math/rand/v2"
	"time"
)

type Worker struct{
	id int
	store job.Store
	queue *queue.Queue
	sem chan struct{}
	ratelimiter *RateLimiter
}

func NewWorker(id int, store job.Store, queue *queue.Queue, sem chan struct{}, ratelimiter *RateLimiter) *Worker{
	return &Worker{
		id: id,
		store: store,
		queue: queue,
		sem: sem,
		ratelimiter: ratelimiter,
	}
}

func (w *Worker) Start(ctx context.Context){

	for{
		select{
		case <-ctx.Done():
			log.Printf("[worker %d] is shutting down\n", w.id)
			return
		case jobID, ok := <-w.queue.Dequeue():
			if !ok {
				log.Printf("[worker %d] received closed queue\n", w.id)
				return
			}
			w.execute(ctx, jobID)
		}
	}
}

func (w *Worker) execute(ctx context.Context, jobID string){
	defer func() {
		if r := recover(); r != nil{
			log.Printf("[worker %d] panicked while executing [job id = %s], err: %v\n", w.id, jobID, r)
			w.failJob(jobID, ctx)
		}
	}()

	select{
	case w.sem <- struct{}{}:
	case <-ctx.Done():
		log.Printf("[worker %d] is shutting down\n", w.id)
		return
	}
	
	defer func() {	<- w.sem }()

	if err := w.ratelimiter.Take(ctx); err != nil{
		log.Println(err)
		return
	}

	w.process(ctx, jobID)
}

func (w *Worker) process(ctx context.Context, id string){
	log.Printf("[worker %d] picked [job id = %s]", w.id, id)

	err := w.store.UpdateState(ctx, id, job.StateProcessing)

	if err != nil{
		log.Printf("[worker %d] failed to update the state: %v", w.id, err)
		
		if updateErr := w.store.UpdateState(ctx, id, job.StateFailed); updateErr != nil{
			log.Printf("[worker %d] [job id = %s] failed to update the state to failed: %v", w.id, id, updateErr)
		}
		return
	}

	timer := time.NewTimer(2 * time.Second)
	defer timer.Stop()

	select{
		case <- timer.C:
		case <- ctx.Done():
			log.Printf("[worker %d] context cancelled while processing [job id = %s]", w.id, id)
			return
	}

	if rand.IntN(10) < 3{
		w.failJob(id, ctx)
		return
	}

	err = w.store.UpdateState(ctx, id, job.StateSuccess)

	if err != nil {
		w.failJob(id, ctx)
		return
	}

	err = w.queue.RemoveFromInFlight(id)

	if err != nil {
		log.Printf("failed to remove job from in-flight: %v", err)
		return
	}

}

func (w *Worker) scheduleRetry(ctx context.Context, id string){
	log.Printf("[worker %d] is retrying [job id = %s]", w.id, id)
	j, err := w.store.Get(ctx, id)

	if err != nil{
		log.Printf("[worker %d] error fetching [job id = %s] err: %v", w.id, id, err)
		return
	}

	if j.State != job.StateFailed{
		log.Printf("[worker %d] [job id = %s] is not in failed state, current state: %s", w.id, id, j.State)
		return
	}

	if j.Attempts >= j.MaxRetries{
		log.Printf("[worker %d] max retry for [job id = %s] is reached", w.id, id)
		
		if err := w.store.UpdateState(ctx, id, job.StateExhausted); err != nil{
			log.Printf("[worker %d] [job id = %s] is not in failed state, current state: %s", w.id, id, j.State)
		}
		return
	}

	err = w.store.UpdateAttempts(ctx, id)

	if err != nil{
		log.Printf("[worker %d] error while updating the [job id = %s] attempts: %v", w.id, id, err)
		return
	}

	err = w.store.UpdateState(ctx, id, job.StateQueued)

	if err != nil{
		log.Printf("[worker %d] error while updating the [job id = %s] state to queued: %v", w.id, id, err)
		return
	}
	

	timer := time.NewTimer(time.Duration(1<< j.Attempts) * time.Second)
	defer timer.Stop()
	
	select{
	case <- timer.C:
	case <- ctx.Done():
		return
	}
	
	
	for attempts := 1; attempts <= 3; attempts++{

		log.Printf("[worker %d] retry attempt %d for [job id = %s]", w.id, attempts, id)
		
		select{
		case <-time.After(100 * time.Millisecond):
		case <-ctx.Done():
			return
		}

		err := w.queue.Enqueue(id)

		switch err{
		case nil:
			log.Printf("[worker %d] [job id = %s] is re-enqueued into the queue for retry", w.id, id)
			return
		case queue.ErrQueueFull:
			log.Printf("[worker %d] error re-enqueueing [job id = %s], err: %v", w.id, id, err)
		default:
			log.Printf("[worker %d] unexpected system error: %v", w.id, err)
		}
	}
	
	
}

func (w *Worker) failJob(id string, ctx context.Context) {
	if err := w.store.UpdateState(ctx, id, job.StateFailed); err != nil{
		log.Printf("[worker %d]failed to update the [job id = %s] state to failed: %v", w.id, id, err)
		return
	}

	err := w.queue.RemoveFromInFlight(id)

	if err != nil {
		log.Printf("[worker %d] failed to remove [job id = %s] from in-flight: %v", w.id, id, err)
		return
	}

	go w.scheduleRetry(ctx, id)
}
