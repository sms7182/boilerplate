package health

import (
	"context"
	"errors"
	"testing"
	"time"
)

func TestRegistryRun(t *testing.T) {
	r := NewRegistry(time.Second)
	r.Register("ok", func(context.Context) error { return nil })

	if got := r.Run(context.Background()); got.Status != "up" {
		t.Fatalf("expected up, got %s", got.Status)
	}

	r.Register("broken", func(context.Context) error { return errors.New("boom") })
	got := r.Run(context.Background())
	if got.Status != "down" {
		t.Fatalf("expected down, got %s", got.Status)
	}
	if got.Checks["broken"].Error != "boom" || got.Checks["ok"].Status != "up" {
		t.Fatalf("unexpected report: %+v", got)
	}
}

func TestRegistryTimeout(t *testing.T) {
	r := NewRegistry(50 * time.Millisecond)
	r.Register("slow", func(ctx context.Context) error {
		<-ctx.Done()
		return ctx.Err()
	})
	if got := r.Run(context.Background()); got.Checks["slow"].Status != "down" {
		t.Fatalf("expected slow check to time out, got %+v", got)
	}
}

func TestOptionalCheckKeepsTheAppReady(t *testing.T) {
	r := NewRegistry(time.Second)
	r.Register("mysql", func(context.Context) error { return nil })
	r.RegisterOptional("redis", func(context.Context) error { return errors.New("down") })
	got := r.Run(context.Background())
	if got.Status != "up" || got.Checks["redis"].Status != "down" {
		t.Fatalf("got %+v", got)
	}
}
