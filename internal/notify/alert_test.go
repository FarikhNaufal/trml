package notify

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"
)

func TestNotifier_NoOpWhenURLsEmpty(t *testing.T) {
	n := New("", "")
	if err := n.PingHeartbeat(context.Background(), "ok"); err != nil {
		t.Fatalf("expected nil error for empty heartbeat URL, got %v", err)
	}
	if err := n.Alert(context.Background(), "k", "critical", "title", "msg"); err != nil {
		t.Fatalf("expected nil error for empty webhook URL, got %v", err)
	}
}

func TestNotifier_HeartbeatPing(t *testing.T) {
	var hits atomic.Int32
	var gotMethod, gotBody string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		gotMethod = r.Method
		b, _ := io.ReadAll(r.Body)
		gotBody = string(b)
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()

	n := New("", srv.URL)
	if err := n.PingHeartbeat(context.Background(), "cycle=ok"); err != nil {
		t.Fatalf("PingHeartbeat failed: %v", err)
	}
	if hits.Load() != 1 || gotMethod != http.MethodPost || gotBody != "cycle=ok" {
		t.Fatalf("unexpected ping request: hits=%d method=%s body=%q", hits.Load(), gotMethod, gotBody)
	}

	if err := n.PingHeartbeat(context.Background(), ""); err != nil {
		t.Fatalf("PingHeartbeat GET failed: %v", err)
	}
	if hits.Load() != 2 || gotMethod != http.MethodGet {
		t.Fatalf("expected GET ping on empty detail, hits=%d method=%s", hits.Load(), gotMethod)
	}
}

func TestNotifier_AlertWebhookJSONAndRateLimit(t *testing.T) {
	var hits atomic.Int32
	var last AlertPayload
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		if err := json.NewDecoder(r.Body).Decode(&last); err != nil {
			t.Errorf("decode payload: %v", err)
		}
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()

	now := time.Date(2026, 12, 24, 10, 0, 0, 0, time.UTC)
	n := New(srv.URL, "")
	n.MinAlertInterval = 5 * time.Minute
	n.NowFn = func() time.Time { return now }

	if err := n.Alert(context.Background(), "cycle_stalled", "critical", "Cycle stalled", "missed 3 retries"); err != nil {
		t.Fatalf("first Alert failed: %v", err)
	}
	if hits.Load() != 1 {
		t.Fatalf("expected 1 webhook call, got %d", hits.Load())
	}
	if last.Service != "trml" || last.Severity != "CRITICAL" || last.Key != "cycle_stalled" || last.Title != "Cycle stalled" || last.Message != "missed 3 retries" {
		t.Fatalf("unexpected alert payload: %+v", last)
	}

	// Same key within 5 minutes is suppressed.
	now = now.Add(2 * time.Minute)
	if err := n.Alert(context.Background(), "cycle_stalled", "critical", "Cycle stalled", "again"); err != nil {
		t.Fatalf("suppressed Alert returned err: %v", err)
	}
	if hits.Load() != 1 {
		t.Fatalf("expected duplicate alert suppressed, got %d hits", hits.Load())
	}

	// Different key fires immediately.
	if err := n.Alert(context.Background(), "breaker_hit", "warning", "Breaker", "daily tripped"); err != nil {
		t.Fatalf("different key Alert failed: %v", err)
	}
	if hits.Load() != 2 {
		t.Fatalf("expected 2 webhook calls for distinct key, got %d", hits.Load())
	}

	// Original key fires again after interval elapses.
	now = now.Add(4 * time.Minute)
	if err := n.Alert(context.Background(), "cycle_stalled", "critical", "Cycle stalled", "still stalled"); err != nil {
		t.Fatalf("post-cooldown Alert failed: %v", err)
	}
	if hits.Load() != 3 {
		t.Fatalf("expected 3 webhook calls after cooldown, got %d", hits.Load())
	}
}
