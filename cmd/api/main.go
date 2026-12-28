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

	"zion/internal/adapter/grpcapi"
	"zion/internal/adapter/httpapi"
	"zion/internal/app"
	"zion/internal/config"
	"zion/internal/health"
	"zion/internal/logger"
	"zion/internal/metrics"
	"zion/internal/usecase"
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

	// ---------------------------------------------------------------- MySQL, Redis, Kafka, capacity service
	zion, err := app.New(ctx, cfg, usecase.DefaultModeTiming(), healthChecks, log)
	if err != nil {
		return err
	}
	defer zion.Close()

	sqlDB, err := zion.DB.DB()
	if err != nil {
		return err
	}
	metrics.RegisterDBStats(sqlDB, "mysql")

	router := httpapi.NewRouter(httpapi.Deps{
		Log:        log,
		Health:     healthChecks,
		Production: cfg.App.IsProduction(),
		Modules: []httpapi.RouteRegistrar{
			httpapi.NewCapacityHandler(zion.Capacity),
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
				grpcapi.NewCapacityHandler(zion.Capacity),
			},
		})
	} else {
		log.Info("grpc disabled")
	}

	// ---------------------------------------------------------------- start
	// The mode keeper and the consumer outlive the servers, so requests that
	// are still running at shutdown can finish.
	var wg, workers sync.WaitGroup
	workCtx, stopWork := context.WithCancel(context.Background())
	defer stopWork()
	workers.Add(1)
	go func() {
		defer workers.Done()
		zion.Run(workCtx)
	}()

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
	stop() // a second Ctrl+C ends the process immediately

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
	stopWork()
	workers.Wait()

	log.Info("shutdown complete")
	return runErr // deferred: close kafka, redis, mysql, flush logs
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
