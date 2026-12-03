package api

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/jatin711-debug/cronos_db_golang/internal/auth"
	"github.com/jatin711-debug/cronos_db_golang/pkg/types"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestTopicRateLimiter_MixedBatchAndKeyIsolation(t *testing.T) {
	rl := NewTopicRateLimiter(1, 2) // burst 2 per (subject, topic)
	defer rl.Stop()

	interceptor := rl.UnaryInterceptor()
	noop := func(ctx context.Context, req interface{}) (interface{}, error) {
		return "ok", nil
	}

	ctx := auth.WithClaims(context.Background(), auth.ClaimsWithSubject("svc-a"))

	// Exhaust topic-b (capacity 2).
	for i := 0; i < 2; i++ {
		_, err := interceptor(ctx, &types.PublishRequest{
			Event: &types.Event{Topic: "topic-b"},
		}, &grpc.UnaryServerInfo{}, noop)
		if err != nil {
			t.Fatalf("unexpected error filling topic-b (%d): %v", i, err)
		}
	}

	// Mixed batch: Events[0] is topic-a (has tokens), Events[1] is topic-b (exhausted).
	// Must reject and must NOT burn topic-a's tokens.
	_, err := interceptor(ctx, &types.PublishBatchRequest{
		Events: []*types.Event{
			{Topic: "topic-a"},
			{Topic: "topic-b"},
		},
	}, &grpc.UnaryServerInfo{}, noop)
	if status.Code(err) != codes.ResourceExhausted {
		t.Fatalf("expected ResourceExhausted for mixed batch containing exhausted topic-b, got %v", err)
	}

	// topic-a must still have its full burst of 2 tokens (refunded on partial rejection).
	for i := 0; i < 2; i++ {
		_, err := interceptor(ctx, &types.PublishRequest{
			Event: &types.Event{Topic: "topic-a"},
		}, &grpc.UnaryServerInfo{}, noop)
		if err != nil {
			t.Fatalf("expected topic-a token %d to remain available after refunded mixed batch: %v", i, err)
		}
	}

	// Delimiter collision check: ("a:b", "c") vs ("a", "b:c") must use separate buckets.
	ctx1 := auth.WithClaims(context.Background(), auth.ClaimsWithSubject("a:b"))
	ctx2 := auth.WithClaims(context.Background(), auth.ClaimsWithSubject("a"))
	for i := 0; i < 2; i++ {
		if _, err := interceptor(ctx1, &types.PublishRequest{Event: &types.Event{Topic: "c"}}, &grpc.UnaryServerInfo{}, noop); err != nil {
			t.Fatalf("ctx1 publish %d failed: %v", i, err)
		}
	}
	if _, err := interceptor(ctx2, &types.PublishRequest{Event: &types.Event{Topic: "b:c"}}, &grpc.UnaryServerInfo{}, noop); err != nil {
		t.Fatalf("expected distinct bucket for (a, b:c) vs (a:b, c), got %v", err)
	}
}

func TestWebHandler_SecurityHeadersAndRetentionValidation(t *testing.T) {
	admin := NewAdminServiceHandler(nil, nil, nil, "node-1", t.TempDir(), nil, nil)
	wh := NewWebHandler(admin, nil)
	mux := http.NewServeMux()
	wh.Register(mux)

	t.Run("sets security headers on admin API and UI", func(t *testing.T) {
		for _, path := range []string{"/api/admin/topology", "/ui/"} {
			req := httptest.NewRequest(http.MethodGet, path, nil)
			rec := httptest.NewRecorder()
			mux.ServeHTTP(rec, req)

			if got := rec.Header().Get("X-Content-Type-Options"); got != "nosniff" {
				t.Errorf("%s: X-Content-Type-Options = %q, want nosniff", path, got)
			}
			if got := rec.Header().Get("X-Frame-Options"); got != "DENY" {
				t.Errorf("%s: X-Frame-Options = %q, want DENY", path, got)
			}
			if got := rec.Header().Get("Referrer-Policy"); got != "no-referrer" {
				t.Errorf("%s: Referrer-Policy = %q, want no-referrer", path, got)
			}
			if got := rec.Header().Get("Content-Security-Policy"); got == "" {
				t.Errorf("%s: expected non-empty Content-Security-Policy", path)
			}
		}
	})

	t.Run("rejects invalid retention query parameters", func(t *testing.T) {
		for _, query := range []string{"max_age_hours=24h", "max_age_hours=-1", "max_size_bytes=abc", "max_size_bytes=-5"} {
			req := httptest.NewRequest(http.MethodPost, "/api/admin/retention/run?"+query, nil)
			rec := httptest.NewRecorder()
			mux.ServeHTTP(rec, req)
			if rec.Code != http.StatusBadRequest {
				t.Errorf("query %q: status = %d, want 400 (body=%s)", query, rec.Code, rec.Body.String())
			}
		}
	})
}
