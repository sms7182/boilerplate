package e2e

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"go.uber.org/zap"

	"zion/internal/adapter/cache"
	"zion/internal/adapter/database"
	"zion/internal/adapter/messaging"
	"zion/internal/domain"
	"zion/internal/usecase"
)

var bg = context.Background()

// bothPaths runs a test with Redis deciding and with MySQL deciding.
func bothPaths(t *testing.T, copies int, fn func(t *testing.T, c *cluster)) {
	for name, useRedis := range map[string]bool{"redis": true, "database": false} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			fn(t, start(t, copies, useRedis))
		})
	}
}

func wantErr(t *testing.T, what string, got, want error) {
	t.Helper()
	if !errors.Is(got, want) {
		t.Fatalf("%s: got %v, want %v", what, got, want)
	}
}

func TestThousandRequestsNeverOversell(t *testing.T) {
	t.Parallel()
	bothPaths(t, 2, func(t *testing.T, c *cluster) {
		id := c.create(300)
		begin := time.Now()
		got := atOnce(1000, func(i int) error { return c.reserve(i, id, fmt.Sprintf("r-%d", i)) })
		t.Logf("1000 requests answered in %s: %v", time.Since(begin), got)
		if got[nil] != 300 || got[domain.ErrCapacityFull] != 700 {
			t.Fatalf("want 300 reserved and 700 full, got %v", got)
		}
		c.settled(id, 300)
	})
}

func TestHundredWithSameRequestID(t *testing.T) {
	t.Parallel()
	bothPaths(t, 2, func(t *testing.T, c *cluster) {
		id := c.create(1) // one place: a duplicate must not be told "full"
		if got := atOnce(100, func(i int) error { return c.svc(i).Reserve(bg, id, "same") }); got[nil] != 100 {
			t.Fatalf("want 100 times reserved, got %v", got)
		}
		c.settled(id, 1)
		if n := c.number("SELECT COUNT(*) FROM capacity_transactions"); n != 1 {
			t.Fatalf("%d transactions, want 1", n)
		}
		if c.cfg.Redis.Enabled {
			if n := c.published(); n != 1 {
				t.Fatalf("%d events, want 1", n)
			}
		}

		if got := atOnce(100, func(i int) error { return c.svc(i).Cancel(bg, id, "same") }); got[nil] != 100 {
			t.Fatalf("want 100 times cancelled, got %v", got)
		}
		c.settled(id, 0)
	})
}

func TestAnswers(t *testing.T) {
	t.Parallel()
	bothPaths(t, 1, func(t *testing.T, c *cluster) {
		s, id, other := c.svc(0), c.create(2), c.create(5)
		wantErr(t, "reserve a", s.Reserve(bg, id, "a"), nil)
		wantErr(t, "reserve A is another id", s.Reserve(bg, id, "A"), nil)
		wantErr(t, "no place left", s.Reserve(bg, id, "b"), domain.ErrCapacityFull)
		wantErr(t, "repeat while full", s.Reserve(bg, id, "a"), nil)
		wantErr(t, "id of another capacity", s.Reserve(bg, other, "a"), domain.ErrRequestIDUsed)
		wantErr(t, "cancel on another capacity", s.Cancel(bg, other, "a"), domain.ErrReservationNotFound)
		wantErr(t, "cancel unknown", s.Cancel(bg, id, "zzz"), domain.ErrReservationNotFound)
		wantErr(t, "cancel", s.Cancel(bg, id, "a"), nil)
		wantErr(t, "cancel again", s.Cancel(bg, id, "a"), nil)
		wantErr(t, "reserve a cancelled id", s.Reserve(bg, id, "a"), domain.ErrAlreadyCancelled)
		wantErr(t, "full is not remembered", s.Reserve(bg, id, "b"), nil)
		wantErr(t, "unknown capacity", s.Reserve(bg, 999999, "c"), domain.ErrCapacityNotFound)
		wantErr(t, "bad request id", s.Reserve(bg, id, "a b"), domain.ErrInvalidRequestID)

		_, err := s.SetTotal(bg, id, 3)
		wantErr(t, "raise the total", err, nil)
		wantErr(t, "reserve the new place", s.Reserve(bg, id, "d"), nil)
		_, err = s.SetTotal(bg, id, 1)
		wantErr(t, "lower below reserved", err, nil)
		wantErr(t, "nothing free", s.Reserve(bg, id, "e"), domain.ErrCapacityFull)
		_, err = s.SetTotal(bg, 999999, 1)
		wantErr(t, "total of unknown capacity", err, domain.ErrCapacityNotFound)
		c.settled(id, 3)
	})
}

// load reserves with new request ids until stop is closed. Every caller
// repeats until it has a real answer, so confirmed must match MySQL exactly.
func load(c *cluster, id uint64, stop chan struct{}) (confirmed *sync.Map, count *atomic.Int64, wait func()) {
	confirmed, count = &sync.Map{}, &atomic.Int64{}
	var wg sync.WaitGroup
	for w := range 30 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; ; i++ {
				select {
				case <-stop:
					return
				case <-time.After(5 * time.Millisecond):
				}
				req := fmt.Sprintf("w%d-%d", w, i)
				err := c.reserve(w, id, req)
				if err == nil {
					confirmed.Store(req, true)
					count.Add(1)
				} else if !errors.Is(err, domain.ErrCapacityFull) {
					c.t.Errorf("%s: %v", req, err)
				}
			}
		}()
	}
	return confirmed, count, wg.Wait
}

func TestRedisStopsAndComesBackUnderLoad(t *testing.T) {
	t.Parallel()
	c := start(t, 2, true)
	id, small := c.create(1_000_000), c.create(50)
	stop := make(chan struct{})
	confirmed, count, wait := load(c, id, stop)

	// A small capacity fills up exactly while the switch happens.
	var smallYes atomic.Int64
	var smallWG sync.WaitGroup
	for i := range 200 {
		smallWG.Add(1)
		go func() {
			defer smallWG.Done()
			time.Sleep(time.Duration(i) * 10 * time.Millisecond)
			if c.reserve(i, small, fmt.Sprintf("s-%d", i)) == nil {
				smallYes.Add(1)
			}
		}()
	}

	time.Sleep(700 * time.Millisecond)
	cutAt := time.Now()
	c.redis.cut()
	c.waitMode(domain.ModeDatabase)
	t.Logf("MySQL decided %s after Redis stopped (test timing)", time.Since(cutAt))
	before := count.Load()
	time.Sleep(time.Second)
	if count.Load() == before {
		t.Error("nothing was reserved while Redis was down")
	}
	c.redis.restore()
	c.waitMode(domain.ModeRedis)
	time.Sleep(500 * time.Millisecond)
	close(stop)
	wait()
	smallWG.Wait()

	if smallYes.Load() != 50 {
		t.Errorf("small capacity: %d confirmed, want 50", smallYes.Load())
	}
	c.settled(small, 50)
	c.settled(id, int(count.Load()))

	// Ids from before the switch are still recognised.
	n := 0
	confirmed.Range(func(k, _ any) bool {
		wantErr(t, "repeat after the switch", c.svc(n).Reserve(bg, id, k.(string)), nil)
		n++
		return n < 200
	})
	c.settled(id, int(count.Load()))
}

func TestRedisLosesItsData(t *testing.T) {
	t.Parallel()
	c := start(t, 1, true)
	id := c.create(2)
	wantErr(t, "reserve", c.reserve(0, id, "a"), nil)
	epoch := c.copies[0].Modes.Current().Epoch
	keys, _ := c.rdb.Keys(bg, c.cfg.Redis.KeyPrefix+":*").Result()
	c.rdb.Del(bg, keys...)

	wantErr(t, "repeat", c.reserve(0, id, "a"), nil)
	wantErr(t, "last place", c.reserve(0, id, "b"), nil)
	wantErr(t, "full", c.reserve(0, id, "c"), domain.ErrCapacityFull)
	c.waitMode(domain.ModeRedis)
	if c.copies[0].Modes.Current().Epoch == epoch {
		t.Fatal("Redis was not refilled")
	}
	wantErr(t, "still full", c.reserve(0, id, "c"), domain.ErrCapacityFull)
	c.settled(id, 2)
}

func TestDatabaseStopsWhileEventsArrive(t *testing.T) {
	t.Parallel()
	c := start(t, 2, true)
	id := c.create(1000)
	wantErr(t, "first", c.reserve(0, id, "first"), nil) // loads the capacity into Redis
	c.mysql.cut()
	got := atOnce(200, func(i int) error { return c.reserve(i, id, fmt.Sprintf("r-%d", i)) })
	if got[nil] != 200 {
		t.Fatalf("reservations stopped with MySQL: %v", got)
	}
	time.Sleep(2 * time.Second) // longer than the 3 tries of the old consumer
	c.mysql.restore()
	c.settled(id, 201)
}

// flaky fails a publish while broken is set.
type flaky struct {
	usecase.Publisher
	broken atomic.Bool
}

func (f *flaky) PublishCapacityEvent(ctx context.Context, e domain.CapacityEvent) error {
	if f.broken.Load() {
		return errors.New("kafka is down")
	}
	return f.Publisher.PublishCapacityEvent(ctx, e)
}

func TestKafkaRefusesTheEvent(t *testing.T) {
	t.Parallel()
	c := start(t, 1, true)
	id := c.create(5)
	rdb, producer := cache.NewRedis(c.cfg.Redis), messaging.NewProducer(c.cfg.Kafka, zap.NewNop())
	defer rdb.Close()
	defer producer.Close()
	pub := &flaky{Publisher: producer}
	s := usecase.NewCapacityService(database.NewCapacityRepository(c.copies[0].DB), rdb, pub, c.copies[0].Modes,
		usecase.Limits{MaxConcurrent: 5, MaxWait: time.Second}, zap.NewNop())

	pub.broken.Store(true)
	wantErr(t, "reserve", s.Reserve(bg, id, "a"), domain.ErrTryAgain)
	wantErr(t, "reserve", s.Reserve(bg, id, "b"), domain.ErrTryAgain)
	pub.broken.Store(false)

	begin := time.Now()
	if got := atOnce(100, func(int) error { return s.Reserve(bg, id, "a") }); got[nil] != 100 {
		t.Fatalf("repeat after the failure: %v", got)
	}
	if d := time.Since(begin); d > time.Second {
		t.Fatalf("the repeat waited %s for a lease nobody uses", d)
	}
	// b was never confirmed. Its cancel must still leave the sum right.
	wantErr(t, "cancel b", s.Cancel(bg, id, "b"), nil)
	c.settled(id, 1)
}

func TestLateEventsAreDropped(t *testing.T) {
	t.Parallel()
	c := start(t, 1, false)
	id := c.create(5)
	st := c.copies[0].Modes.Current()
	dropped, err := database.NewCapacityRepository(c.copies[0].DB).Apply(bg, []domain.CapacityEvent{
		{Type: domain.Reserve, CapacityID: id, RequestID: "late", Epoch: st.Epoch},
	})
	if err != nil || dropped != 1 {
		t.Fatalf("dropped %d, err %v", dropped, err)
	}
	c.settled(id, 0)
}
