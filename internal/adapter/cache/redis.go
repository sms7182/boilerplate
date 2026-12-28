// Package cache is the Redis adapter.
package cache

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync/atomic"
	"time"

	"github.com/redis/go-redis/v9"

	"zion/internal/config"
)

var errOtherRedis = errors.New("redis restarted or failed over")

// Redis holds two clients. data serves requests and refuses to talk to any
// Redis process other than the one that was filled. admin has no such check;
// it is used for health checks and refills.
type Redis struct {
	data   *redis.Client
	admin  *redis.Client
	expect atomic.Value // string
	prefix string
}

// NewRedis does not connect yet: Zion must start while Redis is down.
func NewRedis(cfg config.RedisConfig) *Redis {
	r := &Redis{prefix: cfg.KeyPrefix}
	r.expect.Store("")
	opts := redis.Options{
		Addr:         cfg.Addr,
		Password:     cfg.Password,
		DB:           cfg.DB,
		DialTimeout:  500 * time.Millisecond,
		ReadTimeout:  500 * time.Millisecond,
		WriteTimeout: 500 * time.Millisecond,
		PoolTimeout:  time.Second,
		MaxRetries:   -1, // the caller retries with the same request id
	}
	admin := opts
	admin.ReadTimeout, admin.WriteTimeout, admin.PoolSize = 5*time.Second, 5*time.Second, 4
	r.admin = redis.NewClient(&admin)

	opts.OnConnect = func(ctx context.Context, cn *redis.Conn) error {
		want := r.expect.Load().(string)
		if want == "" {
			return nil
		}
		info, err := cn.Info(ctx, "server").Result()
		if err != nil {
			return err
		}
		if runID(info) != want {
			return errOtherRedis
		}
		return nil
	}
	r.data = redis.NewClient(&opts)
	return r
}

// Ping is used by the health check.
func (r *Redis) Ping(ctx context.Context) error { return r.admin.Ping(ctx).Err() }

// RunID returns the id Redis picks at every start.
func (r *Redis) RunID(ctx context.Context) (string, error) {
	info, err := r.admin.Info(ctx, "server").Result()
	if err != nil {
		return "", err
	}
	id := runID(info)
	if id == "" {
		return "", fmt.Errorf("redis INFO has no run_id")
	}
	return id, nil
}

// Expect sets the only Redis process the data client may connect to.
func (r *Redis) Expect(id string) { r.expect.Store(id) }

func (r *Redis) Close() error { return errors.Join(r.data.Close(), r.admin.Close()) }

func runID(info string) string {
	for _, line := range strings.Split(info, "\n") {
		if v, ok := strings.CutPrefix(line, "run_id:"); ok {
			return strings.TrimSpace(v)
		}
	}
	return ""
}
