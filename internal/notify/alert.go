package notify

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"net/http"
	"strings"
	"sync"
	"time"
)

const defaultMinAlertInterval = 5 * time.Minute

// Notifier sends best-effort, non-blocking external heartbeat pings and rate-limited JSON alerts.
type Notifier struct {
	AlertWebhookURL  string
	HeartbeatPingURL string
	Client           *http.Client
	MinAlertInterval time.Duration
	NowFn            func() time.Time

	mu        sync.Mutex
	lastSent  map[string]time.Time
}

// AlertPayload is a compact JSON body compatible with generic webhooks and alert relays.
type AlertPayload struct {
	Service   string `json:"service"`
	Severity  string `json:"severity"`
	Key       string `json:"key"`
	Title     string `json:"title"`
	Message   string `json:"message"`
	Timestamp string `json:"timestamp"`
}

// New constructs a Notifier with a 5s HTTP timeout and 5m per-key deduplication.
func New(alertWebhookURL, heartbeatPingURL string) *Notifier {
	return &Notifier{
		AlertWebhookURL:  strings.TrimSpace(alertWebhookURL),
		HeartbeatPingURL: strings.TrimSpace(heartbeatPingURL),
		Client:           &http.Client{Timeout: 5 * time.Second},
		MinAlertInterval: defaultMinAlertInterval,
		NowFn:            func() time.Time { return time.Now().UTC() },
		lastSent:         make(map[string]time.Time),
	}
}

func (n *Notifier) now() time.Time {
	if n != nil && n.NowFn != nil {
		return n.NowFn().UTC()
	}
	return time.Now().UTC()
}

func (n *Notifier) httpClient() *http.Client {
	if n != nil && n.Client != nil {
		return n.Client
	}
	return &http.Client{Timeout: 5 * time.Second}
}

// PingHeartbeat pings the configured external dead-man's-switch URL (best-effort).
func (n *Notifier) PingHeartbeat(ctx context.Context, detail string) error {
	if n == nil || strings.TrimSpace(n.HeartbeatPingURL) == "" {
		return nil
	}
	reqCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()

	var req *http.Request
	var err error
	if strings.TrimSpace(detail) != "" {
		req, err = http.NewRequestWithContext(reqCtx, http.MethodPost, n.HeartbeatPingURL, strings.NewReader(detail))
		if err == nil {
			req.Header.Set("Content-Type", "text/plain; charset=utf-8")
		}
	} else {
		req, err = http.NewRequestWithContext(reqCtx, http.MethodGet, n.HeartbeatPingURL, nil)
	}
	if err != nil {
		slog.Warn("notify: failed to build heartbeat ping request", "err", err)
		return err
	}
	resp, err := n.httpClient().Do(req)
	if err != nil {
		slog.Warn("notify: heartbeat ping failed", "err", err)
		return err
	}
	_ = resp.Body.Close()
	if resp.StatusCode >= 300 {
		err = fmt.Errorf("notify: heartbeat ping returned HTTP %d", resp.StatusCode)
		slog.Warn("notify: heartbeat ping rejected", "status", resp.StatusCode)
		return err
	}
	return nil
}

// Alert sends a rate-limited webhook JSON alert for actionable incidents (best-effort).
func (n *Notifier) Alert(ctx context.Context, key, severity, title, body string) error {
	if n == nil || strings.TrimSpace(n.AlertWebhookURL) == "" {
		return nil
	}
	dedupKey := strings.TrimSpace(key)
	if dedupKey == "" {
		dedupKey = strings.TrimSpace(title)
	}
	minInterval := n.MinAlertInterval
	if minInterval <= 0 {
		minInterval = defaultMinAlertInterval
	}

	now := n.now()
	n.mu.Lock()
	if n.lastSent == nil {
		n.lastSent = make(map[string]time.Time)
	}
	if prev, ok := n.lastSent[dedupKey]; ok && now.Sub(prev) < minInterval {
		n.mu.Unlock()
		return nil
	}
	n.lastSent[dedupKey] = now
	n.mu.Unlock()

	payload := AlertPayload{
		Service:   "trml",
		Severity:  strings.ToUpper(strings.TrimSpace(severity)),
		Key:       dedupKey,
		Title:     title,
		Message:   body,
		Timestamp: now.Format(time.RFC3339),
	}
	raw, err := json.Marshal(payload)
	if err != nil {
		slog.Warn("notify: failed to marshal alert payload", "key", dedupKey, "err", err)
		return err
	}

	reqCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()

	req, err := http.NewRequestWithContext(reqCtx, http.MethodPost, n.AlertWebhookURL, bytes.NewReader(raw))
	if err != nil {
		slog.Warn("notify: failed to build alert request", "key", dedupKey, "err", err)
		return err
	}
	req.Header.Set("Content-Type", "application/json")

	resp, err := n.httpClient().Do(req)
	if err != nil {
		slog.Warn("notify: alert webhook failed", "key", dedupKey, "err", err)
		return err
	}
	_ = resp.Body.Close()
	if resp.StatusCode >= 300 {
		err = fmt.Errorf("notify: alert webhook returned HTTP %d", resp.StatusCode)
		slog.Warn("notify: alert webhook rejected", "key", dedupKey, "status", resp.StatusCode)
		return err
	}
	return nil
}
