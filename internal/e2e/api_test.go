package e2e

import (
	"context"
	"encoding/json"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"go.uber.org/zap"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"

	capacityv1 "zion/api/gen/capacity/v1"
	"zion/internal/adapter/grpcapi"
	"zion/internal/adapter/httpapi"
	"zion/internal/health"
)

func TestHTTPAndGRPC(t *testing.T) {
	t.Parallel()
	c := start(t, 1, false)
	h := httpapi.NewRouter(httpapi.Deps{Log: zap.NewNop(), Health: health.NewRegistry(time.Second),
		Modules: []httpapi.RouteRegistrar{httpapi.NewCapacityHandler(c.svc(0))}})

	call := func(method, path, body string, want int) map[string]any {
		t.Helper()
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, httptest.NewRequest(method, "/api/v1/capacities"+path, strings.NewReader(body)))
		var out map[string]any
		_ = json.Unmarshal(rec.Body.Bytes(), &out)
		if rec.Code != want {
			t.Fatalf("%s %s %s: %d %s, want %d", method, path, body, rec.Code, rec.Body, want)
		}
		return out
	}
	out := call("POST", "", `{"total_capacity":1}`, http.StatusCreated)
	if len(out) != 3 || out["total_capacity"] != 1.0 || out["reserved_capacity"] != 0.0 {
		t.Fatalf("a capacity has only id, total and reserved: %v", out)
	}
	id := uint64(out["id"].(float64))
	at := fmt.Sprintf("/%d", id)
	call("POST", "", `{}`, http.StatusBadRequest)
	call("POST", "", `{"total_capacity":-1}`, http.StatusBadRequest)
	call("POST", at+"/reserve", `{"request_id":"h1"}`, http.StatusOK)
	call("POST", at+"/reserve", `{"request_id":"h1"}`, http.StatusOK)
	if out := call("POST", at+"/reserve", `{"request_id":"h2"}`, http.StatusConflict); out["code"] != "full" {
		t.Fatalf("code %v, want full", out["code"])
	}
	call("POST", at+"/reserve", `{}`, http.StatusBadRequest)
	call("POST", at+"/reserve", `{"request_id":"a b"}`, http.StatusBadRequest)
	call("POST", "/999/reserve", `{"request_id":"h3"}`, http.StatusNotFound)
	call("GET", "/abc", "", http.StatusBadRequest)
	call("PATCH", at, `{"total_capacity":2}`, http.StatusOK)

	// The same reservations over gRPC.
	lis := bufconn.Listen(1 << 20)
	srv := grpcapi.New(grpcapi.Deps{Log: zap.NewNop(), Health: health.NewRegistry(time.Second),
		Modules: []grpcapi.ServiceRegistrar{grpcapi.NewCapacityHandler(c.svc(0))}})
	go func() { _ = srv.Serve(lis) }()
	t.Cleanup(srv.Stop)
	conn, err := grpc.NewClient("passthrough:///buf", grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) { return lis.DialContext(ctx) }))
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	g := capacityv1.NewCapacityServiceClient(conn)
	reserve := func(id uint64, req string, want codes.Code) {
		t.Helper()
		_, err := g.ReserveCapacity(bg, &capacityv1.ReserveCapacityRequest{CapacityId: id, RequestId: req})
		if status.Code(err) != want {
			t.Fatalf("grpc reserve %s: %v, want %s", req, err, want)
		}
	}
	reserve(id, "h1", codes.OK) // known from HTTP
	reserve(id, "g1", codes.OK)
	reserve(id, "g2", codes.FailedPrecondition)
	reserve(999, "g3", codes.NotFound)
	reserve(id, "", codes.InvalidArgument)
	if _, err := g.CancelReservation(bg, &capacityv1.CancelReservationRequest{CapacityId: id, RequestId: "g1"}); err != nil {
		t.Fatal(err)
	}

	call("POST", at+"/cancel", `{"request_id":"h1"}`, http.StatusOK)
	if out := call("GET", at, "", http.StatusOK); out["reserved_capacity"] != 0.0 {
		t.Fatalf("after cancel: %v", out)
	}

	c.mysql.cut()
	out = call("POST", at+"/reserve", `{"request_id":"h9"}`, http.StatusServiceUnavailable)
	if out["code"] != "try_again" || strings.Contains(fmt.Sprint(out), "sql") {
		t.Fatalf("answer without MySQL: %v", out)
	}
}
