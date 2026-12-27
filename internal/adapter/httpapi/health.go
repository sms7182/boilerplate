package httpapi

import (
	"net/http"

	"github.com/gin-gonic/gin"

	"github.com/your-org/go-boilerplate/internal/health"
)

// liveHandler: the process is up (no dependency checks).
func liveHandler(c *gin.Context) {
	c.JSON(http.StatusOK, gin.H{"status": "up"})
}

// readyHandler: 200 if every registered dependency is healthy, else 503.
func readyHandler(checks *health.Registry) gin.HandlerFunc {
	return func(c *gin.Context) {
		report := checks.Run(c.Request.Context())
		code := http.StatusOK
		if report.Status != "up" {
			code = http.StatusServiceUnavailable
		}
		c.JSON(code, report)
	}
}
