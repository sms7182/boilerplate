// Package metrics defines the Prometheus metrics exposed on /metrics.
// Go runtime and process metrics are registered automatically by client_golang.
package metrics

import (
	"database/sql"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"
	"github.com/prometheus/client_golang/prometheus/promauto"
)

var (
	HTTPRequestsTotal = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "http_requests_total",
		Help: "Total HTTP requests by method, route and status code.",
	}, []string{"method", "route", "status"})

	HTTPRequestDuration = promauto.NewHistogramVec(prometheus.HistogramOpts{
		Name:    "http_request_duration_seconds",
		Help:    "HTTP request latency by method and route.",
		Buckets: []float64{.005, .01, .025, .05, .1, .25, .5, 1, 2.5, 5, 10},
	}, []string{"method", "route"})

	HTTPRequestsInFlight = promauto.NewGauge(prometheus.GaugeOpts{
		Name: "http_requests_in_flight",
		Help: "HTTP requests currently being served.",
	})

	GRPCRequestsTotal = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "grpc_requests_total",
		Help: "Total gRPC requests by full method and status code.",
	}, []string{"method", "code"})

	GRPCRequestDuration = promauto.NewHistogramVec(prometheus.HistogramOpts{
		Name:    "grpc_request_duration_seconds",
		Help:    "gRPC request latency by full method.",
		Buckets: []float64{.005, .01, .025, .05, .1, .25, .5, 1, 2.5, 5, 10},
	}, []string{"method"})

	GRPCRequestsInFlight = promauto.NewGauge(prometheus.GaugeOpts{
		Name: "grpc_requests_in_flight",
		Help: "gRPC requests currently being served.",
	})

	KafkaMessagesProduced = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "kafka_messages_produced_total",
		Help: "Kafka messages produced by topic and status (ok|error).",
	}, []string{"topic", "status"})

	KafkaMessagesConsumed = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "kafka_messages_consumed_total",
		Help: "Kafka messages consumed by topic and status (ok|error).",
	}, []string{"topic", "status"})

	KafkaHandleDuration = promauto.NewHistogramVec(prometheus.HistogramOpts{
		Name:    "kafka_message_handle_duration_seconds",
		Help:    "Time spent handling one consumed Kafka message.",
		Buckets: prometheus.DefBuckets,
	}, []string{"topic"})

	DependencyUp = promauto.NewGaugeVec(prometheus.GaugeOpts{
		Name: "dependency_up",
		Help: "1 if the dependency health check passes, 0 otherwise.",
	}, []string{"name"})
)

// RegisterDBStats exposes sql.DB pool stats (go_sql_* metrics).
func RegisterDBStats(db *sql.DB, name string) {
	prometheus.MustRegister(collectors.NewDBStatsCollector(db, name))
}

var (
	CapacityRequests = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "capacity_requests_total",
		Help: "Reserve and cancel requests by type, mode and result (repeats merged into one).",
	}, []string{"type", "mode", "result"})

	CapacityMode = promauto.NewGaugeVec(prometheus.GaugeOpts{
		Name: "capacity_mode",
		Help: "1 for the mode Zion is in: redis, draining, database or refilling.",
	}, []string{"mode"})
)
