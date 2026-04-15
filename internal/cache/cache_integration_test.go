//go:build integration

package cache

import (
	"context"
	"log"
	"os"
	"sync"
	"sync/atomic"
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

func TestGetOrSetCollapsesConcurrentMisses(t *testing.T) {
	c := New(testRedis, time.Minute)
	key := "sf:" + uuid.NewString()

	var loads int64
	load := func(ctx context.Context) ([]byte, error) {
		atomic.AddInt64(&loads, 1)
		time.Sleep(50 * time.Millisecond)
		return []byte("value"), nil
	}

	const n = 100
	var wg sync.WaitGroup
	start := make(chan struct{})
	wg.Add(n)
	for i := 0; i < n; i++ {
		go func() {
			defer wg.Done()
			<-start
			b, err := c.GetOrSet(context.Background(), key, load)
			if err != nil {
				t.Errorf("GetOrSet: %v", err)
				return
			}
			if string(b) != "value" {
				t.Errorf("got %q, want value", b)
			}
		}()
	}
	close(start)
	wg.Wait()

	if got := atomic.LoadInt64(&loads); got != 1 {
		t.Fatalf("loader called %d times, want 1 (stampede not collapsed)", got)
	}
}
