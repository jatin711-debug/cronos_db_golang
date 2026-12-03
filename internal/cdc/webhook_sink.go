package cdc

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"
)

const (
	// maxWebhookResponseDrain bounds how much response body we discard to
	// enable HTTP keep-alive connection reuse without letting a misbehaving
	// server force unbounded reads.
	maxWebhookResponseDrain = 4096
)

// WebhookSink sends CDC events as JSON POSTs to an HTTP endpoint.
type WebhookSink struct {
	url        string
	hmacSecret []byte
	httpClient *http.Client
}

// NewWebhookSink creates a webhook CDC sink with a 10s HTTP client timeout.
// Redirects are disabled so payloads are never silently forwarded to another
// host, and response bodies are drained up to a small cap so HTTP keep-alive
// connections are reused.
func NewWebhookSink(targetURL string) *WebhookSink {
	return &WebhookSink{
		url: targetURL,
		httpClient: &http.Client{
			Timeout: 10 * time.Second,
			CheckRedirect: func(*http.Request, []*http.Request) error {
				return http.ErrUseLastResponse
			},
		},
	}
}

// SetHMACSecret configures an optional HMAC-SHA256 signing key. When non-empty,
// each webhook POST carries an X-Cronos-Signature header of the form
// "sha256=<hex>" computed over the JSON request body.
func (w *WebhookSink) SetHMACSecret(secret []byte) {
	if len(secret) == 0 {
		w.hmacSecret = nil
		return
	}
	w.hmacSecret = append([]byte(nil), secret...)
}

// Name implements Sink.
func (w *WebhookSink) Name() string { return "webhook" }

// Write POSTs the change event as application/json to the configured URL.
// Only HTTP 2xx responses are accepted; redirects and non-2xx responses return errors.
func (w *WebhookSink) Write(ctx context.Context, event *ChangeEvent) error {
	parsed, err := url.Parse(w.url)
	if err != nil || (parsed.Scheme != "http" && parsed.Scheme != "https") || strings.TrimSpace(parsed.Host) == "" {
		return fmt.Errorf("invalid webhook URL scheme or host: %q", w.url)
	}

	data, err := json.Marshal(event)
	if err != nil {
		return err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, w.url, bytes.NewReader(data))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	if len(w.hmacSecret) > 0 {
		mac := hmac.New(sha256.New, w.hmacSecret)
		mac.Write(data)
		req.Header.Set("X-Cronos-Signature", "sha256="+hex.EncodeToString(mac.Sum(nil)))
	}

	resp, err := w.httpClient.Do(req)
	if err != nil {
		return err
	}
	// Drain a bounded prefix before closing so net/http can reuse the
	// underlying TCP/TLS connection across events.
	_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, maxWebhookResponseDrain))
	_ = resp.Body.Close()

	if resp.StatusCode < http.StatusOK || resp.StatusCode >= http.StatusMultipleChoices {
		return fmt.Errorf("webhook returned %d", resp.StatusCode)
	}
	return nil
}

// Close implements Sink and releases idle keep-alive connections.
func (w *WebhookSink) Close() error {
	if w.httpClient != nil {
		w.httpClient.CloseIdleConnections()
	}
	return nil
}
