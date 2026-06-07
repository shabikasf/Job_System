package limiter

import(
	"context"
	"time"
	"github.com/redis/go-redis/v9"
	"log"
)

type RateLimiter struct{
	bucket chan struct{}
}

type RedisRateLimiter struct {
    rdb *redis.Client
}

func NewRedisRateLimiter(rdb *redis.Client) *RedisRateLimiter{
	return &RedisRateLimiter{
		rdb: rdb,
	}
}

func (r *RedisRateLimiter) Allow(ctx context.Context) bool {
    count, err := r.rdb.Incr(ctx, "requests").Result()

	log.Println("request count: ", count)
    
    if err != nil {
		log.Println(err)
        return false
    }

    if count == 1 {
        r.rdb.Expire(ctx, "requests", 60 * time.Second)
    }

    return count <= 10
}
