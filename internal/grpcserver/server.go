// Package grpcserver builds the gRPC server and wires services. It is the
// gRPC counterpart of package server (HTTP/gin).
package grpcserver

import (
	"go.uber.org/zap"
	"google.golang.org/grpc"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/reflection"

	"github.com/your-org/go-boilerplate/internal/health"
)

// ServiceRegistrar is implemented by each feature module's gRPC handler.
type ServiceRegistrar interface {
	RegisterGRPC(s grpc.ServiceRegistrar)
}

type Deps struct {
	Log        *zap.Logger
	Health     *health.Registry
	Reflection bool // lets grpcurl/Postman discover services without .proto files
	Modules    []ServiceRegistrar
}

func New(d Deps) *grpc.Server {
	i := interceptor{log: d.Log.Named("grpc")}
	s := grpc.NewServer(
		grpc.ChainUnaryInterceptor(i.unary),
		grpc.ChainStreamInterceptor(i.stream),
	)

	healthpb.RegisterHealthServer(s, &healthServer{registry: d.Health})
	if d.Reflection {
		reflection.Register(s)
	}
	for _, m := range d.Modules {
		m.RegisterGRPC(s)
	}
	return s
}
