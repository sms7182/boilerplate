// Package app connects the layers: MySQL, Redis, Kafka and the capacity
// service. The HTTP and gRPC servers are added in cmd/api.
package app

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"go.uber.org/zap"
	"gorm.io/gorm"

	"zion/internal/adapter/cache"
	"zion/internal/adapter/database"
	"zion/internal/adapter/messaging"
	"zion/internal/config"
	"zion/internal/health"
	"zion/internal/usecase"
)

type App struct {
	DB       *gorm.DB
	Capacity *usecase.CapacityService
	Modes    *usecase.ModeKeeper

	cfg      *config.Config
	log      *zap.Logger
	redis    *cache.Redis
	producer *messaging.Producer
	events   messaging.BatchHandler // nil when this copy does not consume
}

// New only needs MySQL. Redis and Kafka may be down; Zion picks them up later.
func New(ctx context.Context, cfg *config.Config, timing usecase.ModeTiming, checks *health.Registry, log *zap.Logger) (*App, error) {
	db, err := database.NewMySQL(ctx, cfg.MySQL, log)
	if err != nil {
		return nil, err
	}
	a := &App{DB: db, cfg: cfg, log: log}

	if cfg.MySQL.AutoMigrate {
		if err := database.Migrate(ctx, db); err != nil {
			return nil, errors.Join(fmt.Errorf("auto migrate: %w", err), a.Close())
		}
	}
	state := database.NewStateRepository(db)
	if err := state.Init(ctx); err != nil {
		return nil, errors.Join(fmt.Errorf("init service state: %w", err), a.Close())
	}
	sqlDB, err := db.DB()
	if err != nil {
		return nil, err
	}
	checks.Register("mysql", sqlDB.PingContext)

	repo := database.NewCapacityRepository(db)

	// Interfaces stay nil when a dependency is disabled.
	var fast usecase.FastStore
	if cfg.Redis.Enabled {
		a.redis = cache.NewRedis(cfg.Redis)
		fast = a.redis
		// Optional: MySQL takes over when Redis is down, so stay ready.
		checks.RegisterOptional("redis", a.redis.Ping)
	}
	var pub usecase.Publisher
	var events usecase.EventLog = noEvents{}
	if cfg.Kafka.Enabled {
		a.producer = messaging.NewProducer(cfg.Kafka, log)
		pub, events = a.producer, messaging.NewPosition(cfg.Kafka)
		if cfg.Kafka.ConsumerEnabled {
			a.events = messaging.NewCapacityEventHandler(repo, log)
		}
		checks.RegisterOptional("kafka", func(ctx context.Context) error { return messaging.Ping(ctx, cfg.Kafka.Brokers) })
	}

	a.Modes = usecase.NewModeKeeper(state, repo, fast, events, timing, log)
	a.Capacity = usecase.NewCapacityService(repo, fast, pub, a.Modes,
		usecase.Limits{MaxConcurrent: cfg.Limits.DBMaxConcurrent, MaxWait: cfg.Limits.DBMaxWait}, log)
	return a, nil
}

// Run blocks until ctx is cancelled.
func (a *App) Run(ctx context.Context) {
	var wg sync.WaitGroup
	wg.Add(1)
	go func() { defer wg.Done(); a.Modes.Run(ctx) }()
	if a.cfg.Kafka.Enabled {
		wg.Add(1)
		go func() {
			defer wg.Done()
			a.ensureTopic(ctx)
			if a.events == nil || ctx.Err() != nil {
				return
			}
			// Created only now: a reader joins its group right away, and a
			// group that joins before the topic exists can get stuck without
			// partitions.
			consumer := messaging.NewConsumer(a.cfg.Kafka, a.cfg.Kafka.CapacityTopic, a.events, a.log)
			consumer.Run(ctx)
			if err := consumer.Close(); err != nil {
				a.log.Warn("close consumer", zap.Error(err))
			}
		}()
	}
	wg.Wait()
}

func (a *App) ensureTopic(ctx context.Context) {
	for {
		callCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
		err := messaging.EnsureTopics(callCtx, a.cfg.Kafka, a.cfg.Kafka.CapacityTopic)
		cancel()
		if err == nil || ctx.Err() != nil {
			return
		}
		a.log.Warn("kafka topic not ready, trying again", zap.Error(err))
		select {
		case <-ctx.Done():
			return
		case <-time.After(2 * time.Second):
		}
	}
}

// Close releases the connections. Call it after Run has returned.
func (a *App) Close() error {
	var errs []error
	if a.producer != nil {
		errs = append(errs, a.producer.Close())
	}
	if a.redis != nil {
		errs = append(errs, a.redis.Close())
	}
	return errors.Join(append(errs, database.Close(a.DB))...)
}

// noEvents is used without Kafka: nothing can be waiting there.
type noEvents struct{}

func (noEvents) End(context.Context) (map[int]int64, error) {
	return nil, errors.New("kafka is disabled, so waiting events can't be checked")
}
func (noEvents) Reached(context.Context, map[int]int64) (bool, error) { return false, nil }
