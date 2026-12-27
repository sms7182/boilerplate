// Package e2e runs Zion against the real MySQL, Redis and Kafka from
// docker-compose ("make infra"). Without them the tests are skipped.
package e2e

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"sync"
	"testing"
	"time"

	_ "github.com/go-sql-driver/mysql"
	"github.com/google/uuid"
	"github.com/redis/go-redis/v9"
	"go.uber.org/zap"

	"zion/internal/adapter/messaging"
	"zion/internal/app"
	"zion/internal/config"
	"zion/internal/domain"
	"zion/internal/health"
	"zion/internal/usecase"
)

func env(key, def string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return def
}

var (
	mysqlAddr = env("E2E_MYSQL", "127.0.0.1:3307")
	redisAddr = env("E2E_REDIS", "127.0.0.1:6379")
	kafkaAddr = env("E2E_KAFKA", "localhost:9092")
)

// proxy forwards TCP and can be cut, which looks like a crashed server.
type proxy struct {
	addr, target string
	mu           sync.Mutex
	down         bool
	conns        map[net.Conn]struct{}
}

func newProxy(t *testing.T, target string) *proxy {
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	p := &proxy{addr: l.Addr().String(), target: target, conns: map[net.Conn]struct{}{}}
	t.Cleanup(func() { _ = l.Close(); p.cut() })
	go func() {
		for {
			c, err := l.Accept()
			if err != nil {
				return
			}
			go p.serve(c)
		}
	}()
	return p
}

func (p *proxy) serve(in net.Conn) {
	defer in.Close()
	out, err := net.DialTimeout("tcp", p.target, 2*time.Second)
	if err != nil {
		return
	}
	defer out.Close()
	p.mu.Lock()
	if p.down {
		p.mu.Unlock()
		return
	}
	p.conns[in], p.conns[out] = struct{}{}, struct{}{}
	p.mu.Unlock()
	defer func() {
		p.mu.Lock()
		delete(p.conns, in)
		delete(p.conns, out)
		p.mu.Unlock()
	}()
	done := make(chan struct{}, 2)
	go func() { _, _ = io.Copy(out, in); done <- struct{}{} }()
	go func() { _, _ = io.Copy(in, out); done <- struct{}{} }()
	<-done
}

func (p *proxy) cut() {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.down = true
	for c := range p.conns {
		_ = c.Close()
	}
}

func (p *proxy) restore() {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.down = false
}

var logLevel, _ = zap.ParseAtomicLevel(env("E2E_LOG", "info"))

var timing = usecase.ModeTiming{
	Interval: 100 * time.Millisecond, CallTimeout: 300 * time.Millisecond, MaxAge: 600 * time.Millisecond,
	Grace: 800 * time.Millisecond, FailAfter: 3, StableAfter: 5, SwitchLimit: time.Minute,
}

type cluster struct {
	t            *testing.T
	copies       []*app.App
	db           *sql.DB // direct, not through the proxy
	rdb          *redis.Client
	mysql, redis *proxy
	cfg          config.Config
}

// start runs n copies of Zion with their own database, topic and Redis keys.
func start(t *testing.T, n int, useRedis bool) *cluster {
	t.Helper()
	for _, a := range []string{mysqlAddr, redisAddr, kafkaAddr} {
		c, err := net.DialTimeout("tcp", a, time.Second)
		if err != nil {
			t.Skipf("%s is not reachable, run make infra", a)
		}
		_ = c.Close()
	}
	name := "zion_e2e_" + uuid.NewString()[:8]
	root, err := sql.Open("mysql", fmt.Sprintf("root:root@tcp(%s)/", mysqlAddr))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := root.Exec("CREATE DATABASE " + name); err != nil {
		t.Fatal(err)
	}
	c := &cluster{t: t, mysql: newProxy(t, mysqlAddr), redis: newProxy(t, redisAddr), rdb: redis.NewClient(&redis.Options{Addr: redisAddr})}
	c.db, _ = sql.Open("mysql", fmt.Sprintf("root:root@tcp(%s)/%s", mysqlAddr, name))
	c.db.SetMaxOpenConns(3)

	host, port, _ := net.SplitHostPort(c.mysql.addr)
	c.cfg = config.Config{
		MySQL: config.MySQLConfig{Host: host, Port: port, User: "root", Password: "root", Name: name,
			MaxOpenConns: 15, MaxIdleConns: 15, ConnMaxLifetime: time.Minute, AutoMigrate: true},
		Redis: config.RedisConfig{Enabled: useRedis, Addr: c.redis.addr, KeyPrefix: name},
		Kafka: config.KafkaConfig{Enabled: true, ConsumerEnabled: true, Brokers: []string{kafkaAddr}, ClientID: name,
			ConsumerGroup: name, TopicPartitions: 3, TopicReplication: 1, CapacityTopic: name},
		Limits: config.LimitConfig{DBMaxConcurrent: 10, DBMaxWait: 500 * time.Millisecond},
	}

	log := zap.NewNop()
	if testing.Verbose() {
		log, _ = zap.NewDevelopment(zap.IncreaseLevel(logLevel), zap.AddStacktrace(zap.FatalLevel))
		log = log.Named(t.Name())
	}
	ctx, cancel := context.WithCancel(context.Background())
	var wg sync.WaitGroup
	c.copies = make([]*app.App, n)
	errs := make([]error, n)
	var starting sync.WaitGroup
	for i := range n { // at the same time, like a real rollout
		starting.Add(1)
		go func() {
			defer starting.Done()
			cfg := c.cfg
			c.copies[i], errs[i] = app.New(ctx, &cfg, timing, health.NewRegistry(time.Second), log)
		}()
	}
	starting.Wait()
	if err := errors.Join(errs...); err != nil {
		t.Fatal(err)
	}
	for _, a := range c.copies {
		wg.Add(1)
		go func() { defer wg.Done(); a.Run(ctx) }()
	}
	t.Cleanup(func() {
		cancel()
		wg.Wait()
		for _, a := range c.copies {
			_ = a.Close()
		}
		it := c.rdb.Scan(context.Background(), 0, name+":*", 1000).Iterator()
		for it.Next(context.Background()) {
			c.rdb.Unlink(context.Background(), it.Val())
		}
		_, _ = root.Exec("DROP DATABASE " + name)
		_, _, _ = c.db.Close(), root.Close(), c.rdb.Close()
	})
	if useRedis {
		c.waitMode(domain.ModeRedis)
	} else {
		c.waitMode(domain.ModeDatabase)
	}
	return c
}

func (c *cluster) eventually(what string, limit time.Duration, ok func() bool) {
	c.t.Helper()
	for end := time.Now().Add(limit); time.Now().Before(end); time.Sleep(20 * time.Millisecond) {
		if ok() {
			return
		}
	}
	c.t.Fatalf("timed out waiting for: %s", what)
}

func (c *cluster) waitMode(m domain.Mode) {
	c.t.Helper()
	c.eventually("mode "+string(m), 40*time.Second, func() bool {
		for _, a := range c.copies {
			if a.Modes.Current().Mode != m {
				return false
			}
		}
		return true
	})
}

func (c *cluster) create(total uint32) uint64 {
	c.t.Helper()
	x, err := c.copies[0].Capacity.Create(context.Background(), total)
	if err != nil {
		c.t.Fatal(err)
	}
	return x.ID
}

func (c *cluster) svc(i int) *usecase.CapacityService { return c.copies[i%len(c.copies)].Capacity }

// reserve repeats "try again" answers, like a caller should.
func (c *cluster) reserve(i int, id uint64, req string) error {
	for end := time.Now().Add(40 * time.Second); ; time.Sleep(20 * time.Millisecond) {
		err := c.svc(i).Reserve(context.Background(), id, req)
		if !errors.Is(err, domain.ErrTryAgain) && !errors.Is(err, domain.ErrBusy) || time.Now().After(end) {
			return err
		}
	}
}

func (c *cluster) number(query string, args ...any) (n int) {
	c.t.Helper()
	if err := c.db.QueryRow(query, args...).Scan(&n); err != nil {
		c.t.Fatal(err)
	}
	return n
}

// settled waits until MySQL, its transactions and Redis all show want.
func (c *cluster) settled(id uint64, want int) {
	c.t.Helper()
	var row, sum int
	var fast string
	defer func() {
		if c.t.Failed() {
			c.t.Logf("want %d, capacities row %d, transactions %d, redis %q", want, row, sum, fast)
		}
	}()
	c.eventually("reserved places to agree", 20*time.Second, func() bool {
		row = c.number("SELECT reserved_capacity FROM capacities WHERE id = ?", id)
		sum = c.number("SELECT COALESCE(SUM(IF(type='reserve',1,-1)),0) FROM capacity_transactions WHERE capacity_id = ?", id)
		ok := row == want && sum == want
		if st := c.copies[0].Modes.Current(); st.Mode == domain.ModeRedis {
			fast, _ = c.rdb.HGet(context.Background(), fmt.Sprintf("%s:%d:cap:%d", c.cfg.Redis.KeyPrefix, st.Epoch, id), "reserved").Result()
			ok = ok && fast == fmt.Sprint(want)
		}
		return ok
	})
}

func (c *cluster) published() (n int64) {
	c.t.Helper()
	var end map[int]int64
	c.eventually("the topic to be visible", 10*time.Second, func() (ok bool) {
		var err error
		end, err = messaging.NewPosition(c.cfg.Kafka).End(context.Background())
		return err == nil
	})
	for _, v := range end {
		n += v
	}
	return n
}

// atOnce starts n calls at the same moment and counts the answers.
func atOnce(n int, fn func(i int) error) map[error]int {
	var mu sync.Mutex
	var wg sync.WaitGroup
	out, gate := map[error]int{}, make(chan struct{})
	for i := range n {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-gate
			err := fn(i)
			for _, known := range []error{domain.ErrCapacityFull, domain.ErrBusy, domain.ErrTryAgain} {
				if errors.Is(err, known) {
					err = known
				}
			}
			mu.Lock()
			out[err]++
			mu.Unlock()
		}()
	}
	close(gate)
	wg.Wait()
	return out
}
