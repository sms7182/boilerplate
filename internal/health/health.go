// Package health runs dependency checks (MySQL, Redis, Kafka, ...) and
// exposes liveness / readiness endpoints. Only dependencies that were
// actually enabled in main.go get registered.
package health

import (
	"context"
	"net/http"
	"sort"
	"sync"
	"time"

	"github.com/gin-gonic/gin"

	"github.com/your-org/go-boilerplate/internal/metrics"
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
	mu      sync.RWMutex
	checks  map[string]CheckFunc
	timeout time.Duration
}

func NewRegistry(timeout time.Duration) *Registry {
	return &Registry{checks: map[string]CheckFunc{}, timeout: timeout}
}

func (r *Registry) Register(name string, fn CheckFunc) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.checks[name] = fn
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
	checks := make(map[string]CheckFunc, len(r.checks))
	for k, v := range r.checks {
		checks[k] = v
	}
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
			if err != nil {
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

// LiveHandler: the process is up (no dependency checks).
func (r *Registry) LiveHandler(c *gin.Context) {
	c.JSON(http.StatusOK, gin.H{"status": "up"})
}

// ReadyHandler: 200 if every registered dependency is healthy, else 503.
func (r *Registry) ReadyHandler(c *gin.Context) {
	report := r.Run(c.Request.Context())
	code := http.StatusOK
	if report.Status != "up" {
		code = http.StatusServiceUnavailable
	}
	c.JSON(code, report)
}
