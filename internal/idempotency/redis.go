package idempotency

import (
	"context"
	"time"

	"github.com/redis/go-redis/v9"
)

type Store struct {
	rdb *redis.Client
	ttl time.Duration
}

func NewStore(rdb *redis.Client, ttl time.Duration) *Store {
	return &Store{rdb: rdb, ttl: ttl}
}

// TryClaim returns true the first time an eventID is seen. false means the event
// was already handled and can be skipped.
func (s *Store) TryClaim(ctx context.Context, eventID string) (bool, error) {
	return s.rdb.SetNX(ctx, "idemp:"+eventID, 1, s.ttl).Result()
}

// Release drops a claim so an event that failed before commit can be retried.
func (s *Store) Release(ctx context.Context, eventID string) error {
	return s.rdb.Del(ctx, "idemp:"+eventID).Err()
}
