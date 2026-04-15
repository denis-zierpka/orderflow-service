//go:build integration

package idempotency

import (
	"context"
	"log"
	"os"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/redis/go-redis/v9"
	tcredis "github.com/testcontainers/testcontainers-go/modules/redis"
)

var testRedis *redis.Client

func TestMain(m *testing.M) {
	ctx := context.Background()

	rc, err := tcredis.Run(ctx, "redis:7")
	if err != nil {
		log.Fatalf("start redis: %v", err)
	}
	url, err := rc.ConnectionString(ctx)
	if err != nil {
		log.Fatalf("conn string: %v", err)
	}
	opt, err := redis.ParseURL(url)
	if err != nil {
		log.Fatalf("parse url: %v", err)
	}
	testRedis = redis.NewClient(opt)

	code := m.Run()

	testRedis.Close()
	rc.Terminate(ctx)
	os.Exit(code)
}

func TestTryClaim(t *testing.T) {
	s := NewStore(testRedis, time.Hour)
	ctx := context.Background()
	id := uuid.NewString()

	claimed, err := s.TryClaim(ctx, id)
	if err != nil || !claimed {
		t.Fatalf("first claim: claimed=%v err=%v, want true", claimed, err)
	}

	claimed, err = s.TryClaim(ctx, id)
	if err != nil || claimed {
		t.Fatalf("second claim: claimed=%v err=%v, want false", claimed, err)
	}

	if err := s.Release(ctx, id); err != nil {
		t.Fatalf("release: %v", err)
	}

	claimed, err = s.TryClaim(ctx, id)
	if err != nil || !claimed {
		t.Fatalf("claim after release: claimed=%v err=%v, want true", claimed, err)
	}
}
