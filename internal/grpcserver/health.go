package grpcserver

import (
	"context"

	"google.golang.org/grpc/codes"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/status"

	"github.com/your-org/go-boilerplate/internal/health"
)

// ReadyService is the health-check service name that also checks dependencies.
const ReadyService = "ready"

// healthServer implements the standard grpc.health.v1 protocol:
//
//	service ""      -> liveness, like GET /health/live
//	service "ready" -> dependency checks, like GET /health/ready
type healthServer struct {
	healthpb.UnimplementedHealthServer
	registry *health.Registry
}

func (h *healthServer) Check(ctx context.Context, req *healthpb.HealthCheckRequest) (*healthpb.HealthCheckResponse, error) {
	st := healthpb.HealthCheckResponse_SERVING
	switch req.GetService() {
	case "":
	case ReadyService:
		if h.registry.Run(ctx).Status != "up" {
			st = healthpb.HealthCheckResponse_NOT_SERVING
		}
	default:
		return nil, status.Error(codes.NotFound, "unknown service")
	}
	return &healthpb.HealthCheckResponse{Status: st}, nil
}
