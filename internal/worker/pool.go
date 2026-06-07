package worker

import (
	"context"
	"sync"

	"job_system/internal/job"
	"job_system/internal/queue"
)

type Pool struct{
	workers []*Worker
	ratelimiter *RateLimiter
	wg sync.WaitGroup
}

func NewPool(n, semLimit, jobPerSecond, capacity int, store job.Store, queue *queue.Queue) *Pool{
	workers := make([]*Worker, n)
	sem := make(chan struct{}, semLimit)
	ratelimiter := NewRateLimiter(jobPerSecond, capacity)

	for i := 0; i < n; i++{
		workers[i] = NewWorker(i+1, store, queue, sem, ratelimiter)
	}

	return &Pool{workers: workers, ratelimiter: ratelimiter}
}

func (p *Pool) Start(ctx context.Context){
	
	p.ratelimiter.ReFillBucket(ctx)

	for _, worker := range p.workers{
		p.wg.Add(1)

		go func(w *Worker){
			defer p.wg.Done()
			w.Start(ctx)
		}(worker)
	}
}

func (p *Pool) Wait(){
	p.wg.Wait()
}
