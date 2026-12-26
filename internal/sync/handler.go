package sync

import (
	"context"
	"net/http"

	"github.com/gin-gonic/gin"
)

type Runner interface {
	SyncEntities(ctx context.Context, entity string) (int, error)
}

type Request struct {
	Entity string `json:"entity" binding:"required"`
}

type Response struct {
	Success bool   `json:"success"`
	Count   int    `json:"count"`
	Error   string `json:"error,omitempty"`
}

type Handler struct {
	runner Runner
}

func NewHandler(runner Runner) *Handler {
	return &Handler{
		runner: runner,
	}
}

func (h *Handler) RegisterRoutes(rg *gin.RouterGroup) {
	g := rg.Group("/readModel")
	g.POST("/sync", h.sync)
}

func (h *Handler) sync(c *gin.Context) {
	var req Request
	if err := c.ShouldBindJSON(&req); err != nil {
		c.JSON(http.StatusBadRequest, Response{
			Success: false,
			Error:   err.Error(),
		})
		return
	}
	count, err := h.runner.SyncEntities(c.Request.Context(), req.Entity)
	if err != nil {
		c.JSON(http.StatusInternalServerError, Response{
			Success: false,
			Error:   err.Error(),
		})
		return
	}

	c.JSON(http.StatusOK, Response{
		Success: true,
		Count:   count,
	})

}
