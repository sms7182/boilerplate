// Package httpapi is the HTTP (gin) adapter: router and handlers.
package httpapi

import (
	"github.com/gin-gonic/gin"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"go.uber.org/zap"

	"github.com/your-org/go-boilerplate/internal/adapter/httpapi/middleware"
	"github.com/your-org/go-boilerplate/internal/health"
)

// RouteRegistrar is implemented by each feature module's handler.
type RouteRegistrar interface {
	RegisterRoutes(rg *gin.RouterGroup)
}

type Deps struct {
	Log        *zap.Logger
	Health     *health.Registry
	Production bool
	Modules    []RouteRegistrar
}

func NewRouter(d Deps) *gin.Engine {
	if d.Production {
		gin.SetMode(gin.ReleaseMode)
	}

	r := gin.New()
	// Order matters: Recovery is innermost so Metrics/Logger see the 500.
	r.Use(
		middleware.RequestID(),
		middleware.Metrics(),
		middleware.Logger(d.Log),
		middleware.Recovery(d.Log),
	)

	r.GET("/health/live", liveHandler)
	r.GET("/health/ready", readyHandler(d.Health))
	r.GET("/metrics", gin.WrapH(promhttp.Handler()))

	v1 := r.Group("/api/v1")
	for _, m := range d.Modules {
		m.RegisterRoutes(v1)
	}
	return r
}
