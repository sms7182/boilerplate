package main

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"

	"go.uber.org/zap"
	"google.golang.org/grpc"

	"github.com/your-org/go-boilerplate/internal/adapter/cache"
	"github.com/your-org/go-boilerplate/internal/adapter/database"
	"github.com/your-org/go-boilerplate/internal/adapter/grpcapi"
	"github.com/your-org/go-boilerplate/internal/adapter/httpapi"
	"github.com/your-org/go-boilerplate/internal/adapter/messaging"
	"github.com/your-org/go-boilerplate/internal/config"
	"github.com/your-org/go-boilerplate/internal/domain"
	"github.com/your-org/go-boilerplate/internal/health"
	"github.com/your-org/go-boilerplate/internal/logger"
	"github.com/your-org/go-boilerplate/internal/metrics"
	"github.com/your-org/go-boilerplate/internal/usecase"
)

func main() {
	if err := run(); err != nil {
		fmt.Fprintf(os.Stderr, "fatal: %v\n", err)
		os.Exit(1)
	}
}

func run() error {
	// ---------------------------------------------------------------- config
	cfg, err := config.Load()
	if err != nil {
		return fmt.Errorf("load config: %w", err)
	}

	// ---------------------------------------------------------------- logger (stdout + Elasticsearch)
	log, flushLogs := logger.New(cfg.App, cfg.Elastic)
	defer flushLogs()

	log.Info("starting",
		zap.Bool("grpc_enabled", cfg.GRPC.Enabled),
		zap.Bool("redis_enabled", cfg.Redis.Enabled),
		zap.Bool("kafka_enabled", cfg.Kafka.Enabled),
		zap.Bool("kafka_consumer_enabled", cfg.Kafka.Enabled && cfg.Kafka.ConsumerEnabled),
		zap.Bool("elastic_enabled", cfg.Elastic.Enabled))

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	healthChecks := health.NewRegistry(2 * time.Second)

	// ---------------------------------------------------------------- MySQL (always on)
	db, err := database.NewMySQL(ctx, cfg.MySQL, log)
	if err != nil {
		return err
	}
	defer database.Close(db)

	sqlDB, err := db.DB()
	if err != nil {
		return err
	}
	metrics.RegisterDBStats(sqlDB, "mysql")
	healthChecks.Register("mysql", sqlDB.PingContext)

	if cfg.MySQL.AutoMigrate {
		if err := db.AutoMigrate(&domain.User{}); err != nil {
			return fmt.Errorf("auto migrate: %w", err)
		}
	}

	// Options for the user module. Redis/Kafka only get added when enabled.
	var userOpts []usecase.UserOption

	// ---------------------------------------------------------------- Redis (optional: REDIS_ENABLED)
	if cfg.Redis.Enabled {
		rdb, err := cache.NewRedis(cfg.Redis)
		if err != nil {
			return err
		}
		defer rdb.Close()

		healthChecks.Register("redis", rdb.Ping)
		userOpts = append(userOpts, usecase.WithUserCache(rdb, 5*time.Minute))
		log.Info("redis connected", zap.String("addr", cfg.Redis.Addr))
	} else {
		log.Info("redis disabled")
	}

	// ---------------------------------------------------------------- Kafka (optional: KAFKA_ENABLED / KAFKA_CONSUMER_ENABLED)
	var consumers []*messaging.Consumer

	if cfg.Kafka.Enabled {
		if err := messaging.EnsureTopics(ctx, cfg.Kafka, cfg.Kafka.UserEventsTopic); err != nil {
			log.Warn("ensure kafka topics failed (will rely on auto-create)", zap.Error(err))
		}

		producer := messaging.NewProducer(cfg.Kafka, log)
		defer producer.Close()

		brokers := cfg.Kafka.Brokers
		healthChecks.Register("kafka", func(ctx context.Context) error {
			return messaging.Ping(ctx, brokers)
		})
		userOpts = append(userOpts, usecase.WithUserPublisher(producer, cfg.Kafka.UserEventsTopic))

		if cfg.Kafka.ConsumerEnabled {
			// Add more consumers here: one per topic/handler.
			consumers = append(consumers,
				messaging.NewConsumer(cfg.Kafka, cfg.Kafka.UserEventsTopic, messaging.NewUserEventHandler(log), log),
			)
		}
		log.Info("kafka enabled", zap.Strings("brokers", brokers))
	} else {
		log.Info("kafka disabled")
	}

	// ---------------------------------------------------------------- modules
	userSvc := usecase.NewUserService(database.NewUserRepository(db), log, userOpts...)

	router := httpapi.NewRouter(httpapi.Deps{
		Log:        log,
		Health:     healthChecks,
		Production: cfg.App.IsProduction(),
		Modules: []httpapi.RouteRegistrar{
			httpapi.NewUserHandler(userSvc),
		},
	})

	srv := &http.Server{
		Addr:              ":" + cfg.App.Port,
		Handler:           router,
		ReadHeaderTimeout: 10 * time.Second,
		ReadTimeout:       30 * time.Second,
		WriteTimeout:      30 * time.Second,
		IdleTimeout:       120 * time.Second,
	}

	// ---------------------------------------------------------------- gRPC (optional: GRPC_ENABLED)
	// Same services as the HTTP modules above, for service-to-service calls.
	var (
		grpcSrv *grpc.Server
		grpcLis net.Listener
	)
	if cfg.GRPC.Enabled {
		grpcLis, err = net.Listen("tcp", ":"+cfg.GRPC.Port)
		if err != nil {
			return fmt.Errorf("grpc listen: %w", err)
		}
		grpcSrv = grpcapi.New(grpcapi.Deps{
			Log:        log,
			Health:     healthChecks,
			Reflection: cfg.GRPC.Reflection,
			Modules: []grpcapi.ServiceRegistrar{
				grpcapi.NewUserHandler(userSvc),
			},
		})
	} else {
		log.Info("grpc disabled")
	}

	// ---------------------------------------------------------------- start
	var wg sync.WaitGroup
	for _, c := range consumers {
		wg.Add(1)
		go func(c *messaging.Consumer) {
			defer wg.Done()
			c.Run(ctx)
		}(c)
	}

	go healthChecks.StartBackground(ctx, 15*time.Second)

	serverErr := make(chan error, 2)
	go func() {
		log.Info("http server listening", zap.String("addr", srv.Addr))
		if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			serverErr <- fmt.Errorf("http server: %w", err)
		}
	}()
	if grpcSrv != nil {
		go func() {
			log.Info("grpc server listening", zap.String("addr", grpcLis.Addr().String()))
			if err := grpcSrv.Serve(grpcLis); err != nil {
				serverErr <- fmt.Errorf("grpc server: %w", err)
			}
		}()
	}

	// ---------------------------------------------------------------- graceful shutdown
	var runErr error
	select {
	case <-ctx.Done():
		log.Info("shutdown signal received")
	case runErr = <-serverErr:
		log.Error("server failed", zap.Error(runErr))
	}
	stop() // cancels ctx -> consumers & background health loop stop

	shutdownCtx, cancel := context.WithTimeout(context.Background(), cfg.App.ShutdownTimeout)
	defer cancel()
	// Drain both servers at the same time so they share the timeout.
	if grpcSrv != nil {
		wg.Add(1)
		go func() {
			defer wg.Done()
			stopGRPC(shutdownCtx, grpcSrv)
		}()
	}
	if err := srv.Shutdown(shutdownCtx); err != nil {
		log.Error("http server shutdown", zap.Error(err))
	}

	wg.Wait()
	for _, c := range consumers {
		if err := c.Close(); err != nil {
			log.Warn("close consumer", zap.Error(err))
		}
	}

	log.Info("shutdown complete")
	return runErr // deferred: close producer, redis, mysql, flush logs
}

// stopGRPC waits for running calls to finish, and cuts them off when ctx ends.
func stopGRPC(ctx context.Context, s *grpc.Server) {
	done := make(chan struct{})
	go func() {
		s.GracefulStop()
		close(done)
	}()
	select {
	case <-done:
	case <-ctx.Done():
		s.Stop()
		<-done
	}
}
