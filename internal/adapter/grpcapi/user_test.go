package grpcapi_test

import (
	"context"
	"errors"
	"net"
	"strings"
	"testing"
	"time"

	"go.uber.org/zap"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"

	userv1 "github.com/your-org/go-boilerplate/api/gen/user/v1"
	"github.com/your-org/go-boilerplate/internal/adapter/grpcapi"
	"github.com/your-org/go-boilerplate/internal/domain"
	"github.com/your-org/go-boilerplate/internal/health"
	"github.com/your-org/go-boilerplate/internal/usecase"
)

type fakeRepo struct {
	users     []domain.User
	lastLimit int
}

func (r *fakeRepo) Create(_ context.Context, u *domain.User) error {
	for _, x := range r.users {
		if x.Email == u.Email {
			return domain.ErrEmailTaken
		}
	}
	u.ID, u.CreatedAt = uint(len(r.users)+1), time.Now()
	r.users = append(r.users, *u)
	return nil
}

func (r *fakeRepo) GetByID(_ context.Context, id uint) (*domain.User, error) {
	switch {
	case id == 500:
		return nil, errors.New("secret db detail")
	case id == 501:
		panic("boom")
	case id == 0 || int(id) > len(r.users):
		return nil, domain.ErrUserNotFound
	}
	return &r.users[id-1], nil
}

func (r *fakeRepo) List(_ context.Context, limit, _ int) ([]domain.User, int64, error) {
	r.lastLimit = limit
	return r.users, int64(len(r.users)), nil
}

// dial starts the real server (interceptors included) on an in-memory listener.
func dial(t *testing.T, repo usecase.UserRepository, checks *health.Registry) *grpc.ClientConn {
	t.Helper()
	log := zap.NewNop()
	srv := grpcapi.New(grpcapi.Deps{
		Log:     log,
		Health:  checks,
		Modules: []grpcapi.ServiceRegistrar{grpcapi.NewUserHandler(usecase.NewUserService(repo, log))},
	})
	lis := bufconn.Listen(1 << 20)
	go func() { _ = srv.Serve(lis) }()
	t.Cleanup(srv.Stop)

	conn, err := grpc.NewClient("passthrough:///bufnet",
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) { return lis.DialContext(ctx) }),
		grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	return conn
}

func wantCode(t *testing.T, err error, want codes.Code) {
	t.Helper()
	if got := status.Code(err); got != want {
		t.Fatalf("code = %s, want %s (err: %v)", got, want, err)
	}
}

func TestGRPCUsers(t *testing.T) {
	repo := &fakeRepo{}
	c := userv1.NewUserServiceClient(dial(t, repo, health.NewRegistry(time.Second)))
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	ada := &userv1.CreateUserRequest{Name: "Ada", Email: "ada@example.com"}
	created, err := c.CreateUser(ctx, ada)
	wantCode(t, err, codes.OK)

	got, err := c.GetUser(ctx, &userv1.GetUserRequest{Id: created.GetUser().GetId()})
	wantCode(t, err, codes.OK)
	if got.GetUser().GetEmail() != "ada@example.com" || !got.GetUser().GetCreatedAt().IsValid() {
		t.Fatalf("unexpected user: %v", got)
	}

	_, err = c.CreateUser(ctx, ada)
	wantCode(t, err, codes.AlreadyExists)
	_, err = c.CreateUser(ctx, &userv1.CreateUserRequest{Name: "A", Email: "nope"})
	wantCode(t, err, codes.InvalidArgument)
	_, err = c.GetUser(ctx, &userv1.GetUserRequest{Id: 99})
	wantCode(t, err, codes.NotFound)

	for in, want := range map[int32]int{0: 20, 5: 5, 1000: 100, -1: 1} {
		res, err := c.ListUsers(ctx, &userv1.ListUsersRequest{Limit: in})
		wantCode(t, err, codes.OK)
		if repo.lastLimit != want || int(res.GetLimit()) != want || len(res.GetUsers()) != 1 {
			t.Fatalf("limit %d: repo got %d, response %v", in, repo.lastLimit, res)
		}
	}
}

func TestGRPCInterceptor(t *testing.T) {
	c := userv1.NewUserServiceClient(dial(t, &fakeRepo{}, health.NewRegistry(time.Second)))
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	// Internal errors and panics become INTERNAL without leaking details.
	for _, id := range []uint64{500, 501} {
		_, err := c.GetUser(ctx, &userv1.GetUserRequest{Id: id})
		wantCode(t, err, codes.Internal)
		if strings.Contains(err.Error(), "secret") || strings.Contains(err.Error(), "boom") {
			t.Fatalf("internal detail leaked: %v", err)
		}
	}

	var header metadata.MD
	_, err := c.ListUsers(metadata.AppendToOutgoingContext(ctx, grpcapi.RequestIDKey, "abc"),
		&userv1.ListUsersRequest{}, grpc.Header(&header))
	wantCode(t, err, codes.OK)
	if v := header.Get(grpcapi.RequestIDKey); len(v) != 1 || v[0] != "abc" {
		t.Fatalf("request id not echoed: %v", v)
	}
}

func TestGRPCHealth(t *testing.T) {
	checks := health.NewRegistry(time.Second)
	checks.Register("broken", func(context.Context) error { return errors.New("down") })
	c := healthpb.NewHealthClient(dial(t, &fakeRepo{}, checks))
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	for service, want := range map[string]healthpb.HealthCheckResponse_ServingStatus{
		"":                   healthpb.HealthCheckResponse_SERVING,
		grpcapi.ReadyService: healthpb.HealthCheckResponse_NOT_SERVING,
	} {
		res, err := c.Check(ctx, &healthpb.HealthCheckRequest{Service: service})
		wantCode(t, err, codes.OK)
		if res.GetStatus() != want {
			t.Fatalf("service %q: %s, want %s", service, res.GetStatus(), want)
		}
	}
	_, err := c.Check(ctx, &healthpb.HealthCheckRequest{Service: "nope"})
	wantCode(t, err, codes.NotFound)
}
