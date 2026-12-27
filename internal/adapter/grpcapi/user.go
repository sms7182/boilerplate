package grpcapi

import (
	"context"
	"errors"

	"github.com/gin-gonic/gin/binding"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/timestamppb"

	userv1 "github.com/your-org/go-boilerplate/api/gen/user/v1"
	"github.com/your-org/go-boilerplate/internal/domain"
	"github.com/your-org/go-boilerplate/internal/usecase"
)

// UserHandler exposes the same UserService as httpapi.UserHandler.
type UserHandler struct {
	userv1.UnimplementedUserServiceServer
	svc *usecase.UserService
}

func NewUserHandler(svc *usecase.UserService) *UserHandler { return &UserHandler{svc: svc} }

func (h *UserHandler) RegisterGRPC(s grpc.ServiceRegistrar) {
	userv1.RegisterUserServiceServer(s, h)
}

func (h *UserHandler) CreateUser(ctx context.Context, in *userv1.CreateUserRequest) (*userv1.CreateUserResponse, error) {
	req := usecase.CreateUserRequest{Name: in.GetName(), Email: in.GetEmail()}
	// Same `binding` tags that ShouldBindJSON checks for HTTP.
	if err := binding.Validator.ValidateStruct(&req); err != nil {
		return nil, status.Error(codes.InvalidArgument, err.Error())
	}
	u, err := h.svc.Create(ctx, req)
	if err != nil {
		return nil, grpcError(err)
	}
	return &userv1.CreateUserResponse{User: toProto(u)}, nil
}

func (h *UserHandler) GetUser(ctx context.Context, in *userv1.GetUserRequest) (*userv1.GetUserResponse, error) {
	u, err := h.svc.Get(ctx, uint(in.GetId()))
	if err != nil {
		return nil, grpcError(err)
	}
	return &userv1.GetUserResponse{User: toProto(u)}, nil
}

func (h *UserHandler) ListUsers(ctx context.Context, in *userv1.ListUsersRequest) (*userv1.ListUsersResponse, error) {
	limit := int(in.GetLimit())
	if limit == 0 { // proto3 can't tell 0 from unset
		limit = usecase.DefaultLimit
	}
	res, err := h.svc.List(ctx, limit, int(in.GetOffset()))
	if err != nil {
		return nil, grpcError(err)
	}

	users := make([]*userv1.User, len(res.Items))
	for i := range res.Items {
		users[i] = toProto(&res.Items[i])
	}
	return &userv1.ListUsersResponse{
		Users:  users,
		Total:  res.Total,
		Limit:  int32(res.Limit),
		Offset: int32(res.Offset),
	}, nil
}

// grpcError maps domain errors to status codes. Anything else is returned
// as is; the interceptor logs it and answers INTERNAL without the details.
func grpcError(err error) error {
	switch {
	case errors.Is(err, domain.ErrUserNotFound):
		return status.Error(codes.NotFound, err.Error())
	case errors.Is(err, domain.ErrEmailTaken):
		return status.Error(codes.AlreadyExists, err.Error())
	default:
		return err
	}
}

func toProto(u *domain.User) *userv1.User {
	return &userv1.User{
		Id:        uint64(u.ID),
		Name:      u.Name,
		Email:     u.Email,
		CreatedAt: timestamppb.New(u.CreatedAt),
		UpdatedAt: timestamppb.New(u.UpdatedAt),
	}
}
