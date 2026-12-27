// Package health runs dependency checks (MySQL, Redis, Kafka, ...). The HTTP
// and gRPC adapters expose them as liveness / readiness endpoints. Only dependencies that were
// actually enabled in main.go get registered.
package health

import (
	"context"
	"maps"
	"sort"
	"sync"
	"time"

	"zion/internal/metrics"
)

type CheckFunc func(ctx context.Context) error

type Result struct {
	Status    string `json:"status"` // up | down
	LatencyMS int64  `json:"latency_ms"`
	Error     string `json:"error,omitempty"`
}

type Report struct {
	Status string            `json:"status"`
	Checks map[string]Result `json:"checks"`
}

type Registry struct {
	mu       sync.RWMutex
	checks   map[string]CheckFunc
	optional map[string]bool
	timeout  time.Duration
}

func NewRegistry(timeout time.Duration) *Registry {
	return &Registry{checks: map[string]CheckFunc{}, optional: map[string]bool{}, timeout: timeout}
}

func (r *Registry) Register(name string, fn CheckFunc) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.checks[name] = fn
}

// RegisterOptional adds a check that is reported but never makes the app
// unready, because it keeps working without this dependency.
func (r *Registry) RegisterOptional(name string, fn CheckFunc) {
	r.Register(name, fn)
	r.mu.Lock()
	defer r.mu.Unlock()
	r.optional[name] = true
}

func (r *Registry) Names() []string {
	r.mu.RLock()
	defer r.mu.RUnlock()
	names := make([]string, 0, len(r.checks))
	for n := range r.checks {
		names = append(names, n)
	}
	sort.Strings(names)
	return names
}

// Run executes all checks concurrently, each with its own timeout,
// and updates the dependency_up gauge.
func (r *Registry) Run(ctx context.Context) Report {
	r.mu.RLock()
	checks, optional := maps.Clone(r.checks), maps.Clone(r.optional)
	r.mu.RUnlock()

	report := Report{Status: "up", Checks: make(map[string]Result, len(checks))}
	var mu sync.Mutex
	var wg sync.WaitGroup

	for name, fn := range checks {
		wg.Add(1)
		go func(name string, fn CheckFunc) {
			defer wg.Done()
			cctx, cancel := context.WithTimeout(ctx, r.timeout)
			defer cancel()

			start := time.Now()
			err := fn(cctx)
			res := Result{Status: "up", LatencyMS: time.Since(start).Milliseconds()}
			up := 1.0
			if err != nil {
				res.Status, res.Error, up = "down", err.Error(), 0
			}
			metrics.DependencyUp.WithLabelValues(name).Set(up)

			mu.Lock()
			report.Checks[name] = res
			if err != nil && !optional[name] {
				report.Status = "down"
			}
			mu.Unlock()
		}(name, fn)
	}
	wg.Wait()
	return report
}

// StartBackground refreshes the dependency_up gauge periodically so
// Grafana shows dependency state even if nobody hits /health/ready.
func (r *Registry) StartBackground(ctx context.Context, interval time.Duration) {
	t := time.NewTicker(interval)
	defer t.Stop()
	r.Run(ctx)
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			r.Run(ctx)
		}
	}
}
