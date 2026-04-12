package cache

import (
	"context"
	"log/slog"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
	"github.com/redis/go-redis/v9"
	"golang.org/x/sync/singleflight"
)

var cacheRequests = promauto.NewCounterVec(prometheus.CounterOpts{
	Name: "orderflow_cache_requests_total",
	Help: "Cache lookups by result (hit or miss).",
}, []string{"result"})

type Cache struct {
	rdb   *redis.Client
	ttl   time.Duration
	group singleflight.Group
}

func New(rdb *redis.Client, ttl time.Duration) *Cache {
	return &Cache{rdb: rdb, ttl: ttl}
}

func OrderKey(id string) string {
	return "order:" + id
}

// GetOrSet returns the cached value for key, or calls load on a miss and caches
// the result. singleflight collapses concurrent misses for the same key into one
// load, so a cold key never stampedes the database.
func (c *Cache) GetOrSet(ctx context.Context, key string, load func(context.Context) ([]byte, error)) ([]byte, error) {
	if b, err := c.rdb.Get(ctx, key).Bytes(); err == nil {
		cacheRequests.WithLabelValues("hit").Inc()
		return b, nil
	} else if err != redis.Nil {
		slog.Warn("cache read failed, falling back to load", "key", key, "err", err)
	}

	v, err, _ := c.group.Do(key, func() (any, error) {
		if b, err := c.rdb.Get(ctx, key).Bytes(); err == nil {
			cacheRequests.WithLabelValues("hit").Inc()
			return b, nil
		}
		cacheRequests.WithLabelValues("miss").Inc()
		b, err := load(ctx)
		if err != nil {
			return nil, err
		}
		if err := c.rdb.Set(ctx, key, b, c.ttl).Err(); err != nil {
			slog.Warn("cache write failed", "key", key, "err", err)
		}
		return b, nil
	})
	if err != nil {
		return nil, err
	}
	return v.([]byte), nil
}

func (c *Cache) Invalidate(ctx context.Context, key string) error {
	return c.rdb.Del(ctx, key).Err()
}
