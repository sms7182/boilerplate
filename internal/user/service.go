package user

import (
	"context"
	"encoding/json"
	"fmt"
	"strconv"
	"time"

	"go.uber.org/zap"
)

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

type Service struct {
	repo     Repository
	log      *zap.Logger
	cache    Cache
	cacheTTL time.Duration
	pub      Publisher
	topic    string
}

type Option func(*Service)

func WithCache(c Cache, ttl time.Duration) Option {
	return func(s *Service) { s.cache, s.cacheTTL = c, ttl }
}

func WithPublisher(p Publisher, topic string) Option {
	return func(s *Service) { s.pub, s.topic = p, topic }
}

func NewService(repo Repository, log *zap.Logger, opts ...Option) *Service {
	s := &Service{repo: repo, log: log.Named("user.service")}
	for _, o := range opts {
		o(s)
	}
	return s
}

func (s *Service) Create(ctx context.Context, req CreateUserRequest) (*User, error) {
	u := &User{Name: req.Name, Email: req.Email}
	if err := s.repo.Create(ctx, u); err != nil {
		return nil, err
	}

	if s.pub != nil {
		evt := Event{Type: EventUserCreated, User: *u, OccurredAt: time.Now().UTC()}
		// Don't fail the request if the event can't be published; it's logged
		// and counted in kafka_messages_produced_total{status="error"}.
		// Use an outbox table if you need guaranteed delivery.
		_ = s.pub.PublishJSON(ctx, s.topic, strconv.FormatUint(uint64(u.ID), 10), evt)
	}
	return u, nil
}

func (s *Service) Get(ctx context.Context, id uint) (*User, error) {
	key := fmt.Sprintf("user:%d", id)

	if s.cache != nil {
		if v, ok, err := s.cache.Get(ctx, key); err != nil {
			s.log.Warn("cache get failed", zap.String("key", key), zap.Error(err))
		} else if ok {
			var u User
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

func (s *Service) List(ctx context.Context, limit, offset int) (*ListResponse, error) {
	users, total, err := s.repo.List(ctx, limit, offset)
	if err != nil {
		return nil, err
	}
	return &ListResponse{Items: users, Total: total, Limit: limit, Offset: offset}, nil
}
