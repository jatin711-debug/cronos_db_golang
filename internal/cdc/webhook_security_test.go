package cdc

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"
)

func TestWebhookSink_KeepAliveAndSecurity(t *testing.T) {
	t.Run("reuses TCP connection across writes", func(t *testing.T) {
		var addrs []string
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			addrs = append(addrs, r.RemoteAddr)
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(`{"status":"ok"}`))
		}))
		defer srv.Close()

		sink := NewWebhookSink(srv.URL)
		defer sink.Close()

		for i := 0; i < 3; i++ {
			if err := sink.Write(context.Background(), &ChangeEvent{Op: "append", Topic: "orders"}); err != nil {
				t.Fatalf("write %d failed: %v", i, err)
			}
		}
		if len(addrs) != 3 {
			t.Fatalf("expected 3 requests, got %d", len(addrs))
		}
		if addrs[0] != addrs[1] || addrs[1] != addrs[2] {
			t.Fatalf("expected HTTP keep-alive connection reuse, got distinct remote addrs %v", addrs)
		}
	})

	t.Run("does not follow redirects", func(t *testing.T) {
		targetHit := false
		target := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			targetHit = true
			w.WriteHeader(http.StatusOK)
		}))
		defer target.Close()

		redirector := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			http.Redirect(w, r, target.URL, http.StatusTemporaryRedirect)
		}))
		defer redirector.Close()

		sink := NewWebhookSink(redirector.URL)
		defer sink.Close()

		if err := sink.Write(context.Background(), &ChangeEvent{Op: "append", Topic: "orders"}); err == nil {
			t.Fatal("expected redirect response to fail")
		}
		if targetHit {
			t.Fatal("webhook sink followed redirect to secondary host")
		}
	})

	t.Run("rejects unsupported URL schemes", func(t *testing.T) {
		sink := NewWebhookSink("file:///etc/passwd")
		if err := sink.Write(context.Background(), &ChangeEvent{Op: "append"}); err == nil {
			t.Fatal("expected error for non-http(s) URL scheme")
		}
	})

	t.Run("signs payload with HMAC-SHA256 when secret is set", func(t *testing.T) {
		secret := []byte("super-secret-key")
		var gotSig string
		var gotBody []byte
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			gotSig = r.Header.Get("X-Cronos-Signature")
			gotBody, _ = io.ReadAll(r.Body)
			w.WriteHeader(http.StatusAccepted)
		}))
		defer srv.Close()

		sink := NewWebhookSink(srv.URL)
		sink.SetHMACSecret(secret)
		defer sink.Close()

		if err := sink.Write(context.Background(), &ChangeEvent{Op: "append", Topic: "payments"}); err != nil {
			t.Fatalf("Write failed: %v", err)
		}
		mac := hmac.New(sha256.New, secret)
		mac.Write(gotBody)
		want := "sha256=" + hex.EncodeToString(mac.Sum(nil))
		if gotSig != want {
			t.Fatalf("signature mismatch: got %q, want %q", gotSig, want)
		}
	})
}
