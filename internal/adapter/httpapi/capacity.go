package httpapi

import (
	"errors"
	"net/http"
	"strconv"

	"github.com/gin-gonic/gin"

	"zion/internal/domain"
	"zion/internal/usecase"
)

type CapacityHandler struct {
	svc *usecase.CapacityService
}

func NewCapacityHandler(svc *usecase.CapacityService) *CapacityHandler {
	return &CapacityHandler{svc: svc}
}

func (h *CapacityHandler) RegisterRoutes(rg *gin.RouterGroup) {
	g := rg.Group("/capacities")
	g.POST("", h.create)
	g.GET("/:id", h.get)
	g.PATCH("/:id", h.update)
	g.POST("/:id/reserve", h.reserve)
	g.POST("/:id/cancel", h.cancel)
}

// A pointer, so a missing total is an error and 0 is allowed.
type totalRequest struct {
	TotalCapacity *uint32 `json:"total_capacity" binding:"required"`
}

type reservationRequest struct {
	RequestID string `json:"request_id" binding:"required"`
}

type reservationResponse struct {
	CapacityID uint64 `json:"capacity_id"`
	RequestID  string `json:"request_id"`
	Status     string `json:"status"` // reserved | cancelled
}

func (h *CapacityHandler) create(c *gin.Context) {
	var req totalRequest
	if !bind(c, &req) {
		return
	}
	out, err := h.svc.Create(c.Request.Context(), *req.TotalCapacity)
	respond(c, http.StatusCreated, out, err)
}

func (h *CapacityHandler) get(c *gin.Context) {
	id, ok := pathID(c)
	if !ok {
		return
	}
	out, err := h.svc.Get(c.Request.Context(), id)
	respond(c, http.StatusOK, out, err)
}

func (h *CapacityHandler) update(c *gin.Context) {
	id, ok := pathID(c)
	if !ok {
		return
	}
	var req totalRequest
	if !bind(c, &req) {
		return
	}
	out, err := h.svc.SetTotal(c.Request.Context(), id, *req.TotalCapacity)
	respond(c, http.StatusOK, out, err)
}

func (h *CapacityHandler) reserve(c *gin.Context) {
	id, ok := pathID(c)
	if !ok {
		return
	}
	var req reservationRequest
	if !bind(c, &req) {
		return
	}
	err := h.svc.Reserve(c.Request.Context(), id, req.RequestID)
	respond(c, http.StatusOK, reservationResponse{id, req.RequestID, "reserved"}, err)
}

func (h *CapacityHandler) cancel(c *gin.Context) {
	id, ok := pathID(c)
	if !ok {
		return
	}
	var req reservationRequest
	if !bind(c, &req) {
		return
	}
	err := h.svc.Cancel(c.Request.Context(), id, req.RequestID)
	respond(c, http.StatusOK, reservationResponse{id, req.RequestID, "cancelled"}, err)
}

func bind(c *gin.Context, req any) bool {
	if err := c.ShouldBindJSON(req); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
		return false
	}
	return true
}

func pathID(c *gin.Context) (uint64, bool) {
	id, err := strconv.ParseUint(c.Param("id"), 10, 63)
	if err != nil || id == 0 {
		c.JSON(http.StatusBadRequest, gin.H{"error": "invalid id"})
		return 0, false
	}
	return id, true
}

// answers maps domain errors to a status and a short code clients can check.
var answers = []struct {
	err    error
	status int
	code   string
}{
	{domain.ErrInvalidRequestID, http.StatusBadRequest, "invalid_request_id"},
	{domain.ErrCapacityNotFound, http.StatusNotFound, "capacity_not_found"},
	{domain.ErrReservationNotFound, http.StatusNotFound, "reservation_not_found"},
	{domain.ErrCapacityFull, http.StatusConflict, "full"},
	{domain.ErrAlreadyCancelled, http.StatusConflict, "already_cancelled"},
	{domain.ErrRequestIDUsed, http.StatusConflict, "request_id_used"},
	{domain.ErrBusy, http.StatusTooManyRequests, "try_again"},
	{domain.ErrTryAgain, http.StatusServiceUnavailable, "try_again"},
}

func respond(c *gin.Context, okStatus int, body any, err error) {
	if err == nil {
		c.JSON(okStatus, body)
		return
	}
	for _, a := range answers {
		if !errors.Is(err, a.err) {
			continue
		}
		if a.code == "try_again" {
			c.Header("Retry-After", "1")
			_ = c.Error(err) // the cause, for the access log only
		}
		c.JSON(a.status, gin.H{"error": a.err.Error(), "code": a.code})
		return
	}
	_ = c.Error(err)
	c.JSON(http.StatusInternalServerError, gin.H{"error": "internal server error"})
}
