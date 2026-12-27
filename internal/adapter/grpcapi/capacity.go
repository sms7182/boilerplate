package grpcapi

import (
	"context"
	"errors"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	capacityv1 "zion/api/gen/capacity/v1"
	"zion/internal/domain"
	"zion/internal/usecase"
)

// CapacityHandler exposes the same service as httpapi.CapacityHandler.
type CapacityHandler struct {
	capacityv1.UnimplementedCapacityServiceServer
	svc *usecase.CapacityService
}

func NewCapacityHandler(svc *usecase.CapacityService) *CapacityHandler {
	return &CapacityHandler{svc: svc}
}

func (h *CapacityHandler) RegisterGRPC(s grpc.ServiceRegistrar) {
	capacityv1.RegisterCapacityServiceServer(s, h)
}

func (h *CapacityHandler) CreateCapacity(ctx context.Context, in *capacityv1.CreateCapacityRequest) (*capacityv1.CreateCapacityResponse, error) {
	c, err := h.svc.Create(ctx, in.GetTotalCapacity())
	if err != nil {
		return nil, grpcError(err)
	}
	return &capacityv1.CreateCapacityResponse{Capacity: toProto(c)}, nil
}

func (h *CapacityHandler) GetCapacity(ctx context.Context, in *capacityv1.GetCapacityRequest) (*capacityv1.GetCapacityResponse, error) {
	c, err := h.svc.Get(ctx, in.GetId())
	if err != nil {
		return nil, grpcError(err)
	}
	return &capacityv1.GetCapacityResponse{Capacity: toProto(c)}, nil
}

func (h *CapacityHandler) UpdateCapacity(ctx context.Context, in *capacityv1.UpdateCapacityRequest) (*capacityv1.UpdateCapacityResponse, error) {
	c, err := h.svc.SetTotal(ctx, in.GetId(), in.GetTotalCapacity())
	if err != nil {
		return nil, grpcError(err)
	}
	return &capacityv1.UpdateCapacityResponse{Capacity: toProto(c)}, nil
}

func (h *CapacityHandler) ReserveCapacity(ctx context.Context, in *capacityv1.ReserveCapacityRequest) (*capacityv1.ReserveCapacityResponse, error) {
	if err := h.svc.Reserve(ctx, in.GetCapacityId(), in.GetRequestId()); err != nil {
		return nil, grpcError(err)
	}
	return &capacityv1.ReserveCapacityResponse{}, nil
}

func (h *CapacityHandler) CancelReservation(ctx context.Context, in *capacityv1.CancelReservationRequest) (*capacityv1.CancelReservationResponse, error) {
	if err := h.svc.Cancel(ctx, in.GetCapacityId(), in.GetRequestId()); err != nil {
		return nil, grpcError(err)
	}
	return &capacityv1.CancelReservationResponse{}, nil
}

var grpcCodes = []struct {
	err  error
	code codes.Code
}{
	{domain.ErrInvalidRequestID, codes.InvalidArgument},
	{domain.ErrCapacityNotFound, codes.NotFound},
	{domain.ErrReservationNotFound, codes.NotFound},
	{domain.ErrCapacityFull, codes.FailedPrecondition},
	{domain.ErrAlreadyCancelled, codes.FailedPrecondition},
	{domain.ErrRequestIDUsed, codes.AlreadyExists},
	{domain.ErrBusy, codes.ResourceExhausted},
	{domain.ErrTryAgain, codes.Unavailable},
}

// grpcError maps domain errors to status codes. Anything else is returned
// as is; the interceptor logs it and answers INTERNAL without the details.
func grpcError(err error) error {
	for _, m := range grpcCodes {
		if errors.Is(err, m.err) {
			return status.Error(m.code, m.err.Error())
		}
	}
	return err
}

func toProto(c *domain.Capacity) *capacityv1.Capacity {
	return &capacityv1.Capacity{Id: c.ID, TotalCapacity: c.TotalCapacity, ReservedCapacity: c.ReservedCapacity}
}
