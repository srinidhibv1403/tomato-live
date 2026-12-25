package platform

import (
	"fmt"
	"time"

	"github.com/redis/go-redis/v9"
)

// OpenRedis does not wait for Redis: connections are made when first needed.
func OpenRedis(url string, poolSize int) (*redis.Client, error) {
	opt, err := redis.ParseURL(url)
	if err != nil {
		return nil, fmt.Errorf("parse REDIS_URL: %w", err)
	}
	opt.PoolSize = poolSize
	opt.DialTimeout = 5 * time.Second
	// Obey the caller's deadline, so that an unreachable Redis cannot hold a
	// request. The client itself retries network errors up to three times, with
	// exponential backoff and jitter (8 to 512 ms).
	opt.ContextTimeoutEnabled = true
	return redis.NewClient(opt), nil
}
