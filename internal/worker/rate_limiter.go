package worker

import (
	"context"
	"time"
	"log"
	"fmt"
)


type RateLimiter struct{
	jobPerSecond int 
	capacity int
	tokens chan struct{}
}

func NewRateLimiter(jobPerSecond, capacity int) *RateLimiter{
	return &RateLimiter{
		jobPerSecond: jobPerSecond,
		capacity: capacity,
		tokens: make(chan struct{}, capacity),
	}
}

func (r *RateLimiter) ReFillBucket(ctx context.Context) {
	
	for i := 1; i <= r.capacity; i++{
		r.tokens <- struct{}{}
	}

	ticker := time.NewTicker((time.Second / time.Duration(r.jobPerSecond)))

	go func ()  {
		defer ticker.Stop()
		for{
			select{
			case <- ticker.C:
				select{
				case r.tokens <- struct{}{}:
				default:
				}
			case <- ctx.Done():
				log.Printf("bucket refilling stopped.\n")
				return
			}
		}
	}()

}

func (r *RateLimiter) Take(ctx context.Context) error {
	select{
	case <- r.tokens:
		return nil
	case <- ctx.Done():
		return fmt.Errorf("error occurred while emptying bucket: %v", ctx.Err())
	}
}