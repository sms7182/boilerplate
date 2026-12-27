// Package usecase holds the application logic. It depends only on domain and
// on the small interfaces below, which the adapters implement.
package usecase

import (
	"context"
	"encoding/json"
	"fmt"
	"strconv"
	"time"

	"go.uber.org/zap"

	"github.com/your-org/go-boilerplate/internal/domain"
)

const (
	DefaultLimit = 20
	MaxLimit     = 100
)

// CreateUserRequest is validated by the HTTP and gRPC handlers using these tags.
type CreateUserRequest struct {
	Name  string `json:"name" binding:"required,min=2,max=100"`
	Email string `json:"email" binding:"required,email,max=255"`
}

type ListUsersResponse struct {
	Items  []domain.User `json:"items"`
	Total  int64         `json:"total"`
	Limit  int           `json:"limit"`
	Offset int           `json:"offset"`
}

type UserRepository interface {
	Create(ctx context.Context, u *domain.User) error
	GetByID(ctx context.Context, id uint) (*domain.User, error)
	List(ctx context.Context, limit, offset int) ([]domain.User, int64, error)
}

// Cache and Publisher are small interfaces so the service doesn't depend on
// Redis/Kafka directly. When Redis or Kafka is disabled in main.go, the
// option is simply not passed and the field stays nil.
type Cache interface {
	Get(ctx context.Context, key string) (string, bool, error)
	Set(ctx context.Context, key string, value any, ttl time.Duration) error
}

type Publisher interface {
	PublishJSON(ctx context.Context, topic, key string, v any) error
}

type UserService struct {
	repo     UserRepository
	log      *zap.Logger
	cache    Cache
	cacheTTL time.Duration
	pub      Publisher
	topic    string
}

type UserOption func(*UserService)

func WithUserCache(c Cache, ttl time.Duration) UserOption {
	return func(s *UserService) { s.cache, s.cacheTTL = c, ttl }
}

func WithUserPublisher(p Publisher, topic string) UserOption {
	return func(s *UserService) { s.pub, s.topic = p, topic }
}

func NewUserService(repo UserRepository, log *zap.Logger, opts ...UserOption) *UserService {
	s := &UserService{repo: repo, log: log.Named("user.service")}
	for _, o := range opts {
		o(s)
	}
	return s
}

func (s *UserService) Create(ctx context.Context, req CreateUserRequest) (*domain.User, error) {
	u := &domain.User{Name: req.Name, Email: req.Email}
	if err := s.repo.Create(ctx, u); err != nil {
		return nil, err
	}

	if s.pub != nil {
		evt := domain.UserEvent{Type: domain.EventUserCreated, User: *u, OccurredAt: time.Now().UTC()}
		// Don't fail the request if the event can't be published; it's logged
		// and counted in kafka_messages_produced_total{status="error"}.
		// Use an outbox table if you need guaranteed delivery.
		_ = s.pub.PublishJSON(ctx, s.topic, strconv.FormatUint(uint64(u.ID), 10), evt)
	}
	return u, nil
}

func (s *UserService) Get(ctx context.Context, id uint) (*domain.User, error) {
	key := fmt.Sprintf("user:%d", id)

	if s.cache != nil {
		if v, ok, err := s.cache.Get(ctx, key); err != nil {
			s.log.Warn("cache get failed", zap.String("key", key), zap.Error(err))
		} else if ok {
			var u domain.User
			if err := json.Unmarshal([]byte(v), &u); err == nil {
				return &u, nil
			}
		}
	}

	u, err := s.repo.GetByID(ctx, id)
	if err != nil {
		return nil, err
	}

	if s.cache != nil {
		if b, err := json.Marshal(u); err == nil {
			if err := s.cache.Set(ctx, key, b, s.cacheTTL); err != nil {
				s.log.Warn("cache set failed", zap.String("key", key), zap.Error(err))
			}
		}
	}
	return u, nil
}

// List clamps limit and offset, so HTTP and gRPC follow the same paging rules.
func (s *UserService) List(ctx context.Context, limit, offset int) (*ListUsersResponse, error) {
	limit, offset = min(max(limit, 1), MaxLimit), max(offset, 0)
	users, total, err := s.repo.List(ctx, limit, offset)
	if err != nil {
		return nil, err
	}
	return &ListUsersResponse{Items: users, Total: total, Limit: limit, Offset: offset}, nil
}
