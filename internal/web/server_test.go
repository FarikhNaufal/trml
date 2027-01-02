package web

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"math"
	"net/http"
	"net/http/httptest"
	"net/url"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/shopspring/decimal"
	"trml/internal/broker"
	"trml/internal/model"
	"trml/internal/storage"
)

type mockBroker struct {
	positions []broker.ActivePositionDTO
}

func (m *mockBroker) SubmitLimitEntry(intent model.OrderIntent) (bool, error) { return true, nil }
func (m *mockBroker) OnRealtimeTick(symbol string, bestBid, bestAsk, markPrice, tradePrice, tradeQty float64, isBuyerMaker bool, now time.Time) {
}
func (m *mockBroker) GetEffectiveTotalEquityUSDT() decimal.Decimal {
	return decimal.NewFromFloat(1234.56)
}
func (m *mockBroker) GetAvailableBalanceUSDT() decimal.Decimal    { return decimal.NewFromFloat(987.65) }
func (m *mockBroker) GetDailyTotalDrawdownPct() float64           { return -0.015 }
func (m *mockBroker) GetWeeklyTotalDrawdownPct() float64          { return -0.025 }
func (m *mockBroker) GetDrawdownFromPeakPct() float64             { return 0.0 }
func (m *mockBroker) IsCircuitBreakerTripped() bool               { return false }
func (m *mockBroker) GetActiveSlotCount() int                     { return 1 }
func (m *mockBroker) HasActiveOrderOrPosition(symbol string) bool { return symbol == "BTCUSDT" }
func (m *mockBroker) GetMonitoredSymbols() []string               { return []string{"BTCUSDT"} }
func (m *mockBroker) CheckTimeouts(now time.Time)                 {}
func (m *mockBroker) GetActivePositions() []broker.ActivePositionDTO {
	if len(m.positions) > 0 {
		return m.positions
	}
	return []broker.ActivePositionDTO{
		{
			Symbol:           "BTCUSDT",
			Side:             "LONG",
			StrategyID:       "SLV2_CTA4H_L_100M",
			Qty:              "0.05",
			EntryPrice:       65000,
			MarkPrice:        65500,
			SLPrice:          64000,
			TPPrice:          67000,
			UnrealizedPnL:    25.0,
			UnrealizedROEPct: 3.84,
			OpenTimeUTC:      time.Now().UTC().Format(time.RFC3339),
			DurationSec:      300,
			IsBreakEven:      true,
		},
	}
}

func setupTestDB(t *testing.T) (*sql.DB, func()) {
	db, err := sql.Open("sqlite", ":memory:")
	if err != nil {
		t.Fatalf("failed to open in-memory db: %v", err)
	}

	createSchema := `
	CREATE TABLE trade_ledger (
		client_order_id TEXT PRIMARY KEY,
		symbol TEXT NOT NULL,
		side TEXT NOT NULL,
		strategy_id TEXT NOT NULL DEFAULT 'UNKNOWN',
		qty TEXT NOT NULL,
		entry_price TEXT NOT NULL,
		exit_price TEXT NOT NULL,
		sl_price_initial TEXT NOT NULL,
		tp_price_initial TEXT NOT NULL,
		net_pnl_usdt TEXT NOT NULL,
		exit_reason TEXT NOT NULL,
		opened_at_utc TEXT NOT NULL,
		closed_at_utc TEXT NOT NULL,
		mae_pct REAL NOT NULL DEFAULT 0.0,
		mfe_pct REAL NOT NULL DEFAULT 0.0,
		signal_audit_id INTEGER NOT NULL DEFAULT 0,
		ai_autopsy TEXT NOT NULL DEFAULT '',
		config_hash TEXT NOT NULL DEFAULT '',
		created_at_utc TEXT NOT NULL
	);

	CREATE TABLE signal_audit_log (
		id INTEGER PRIMARY KEY AUTOINCREMENT,
		candle_open_time_utc TEXT NOT NULL,
		symbol TEXT NOT NULL,
		side TEXT NOT NULL,
		strategy_id TEXT NOT NULL DEFAULT 'UNKNOWN',
		close_price REAL NOT NULL,
		ema200 REAL NOT NULL,
		session_vwap REAL NOT NULL,
		atr14 REAL NOT NULL,
		bar_delta_zscore REAL NOT NULL,
		oi_delta_pct REAL NOT NULL,
		funding_rate REAL NOT NULL,
		spread_pct REAL NOT NULL,
		rvol REAL NOT NULL,
		impulse_atr_mult REAL NOT NULL,
		decision TEXT NOT NULL,
		reject_reason_code TEXT NOT NULL,
		reject_sub_reason TEXT NOT NULL,
		created_at_utc TEXT NOT NULL
	);
	`

	if _, err := db.Exec(createSchema); err != nil {
		t.Fatalf("failed to exec schema: %v", err)
	}

	now := time.Now().UTC()
	tOpen := now.Add(-10 * time.Minute).Format(time.RFC3339Nano)
	tClose := now.Format(time.RFC3339Nano)

	// Seed 2 trades
	_, err = db.Exec(`
		INSERT INTO trade_ledger (client_order_id, symbol, side, qty, entry_price, exit_price, sl_price_initial, tp_price_initial, net_pnl_usdt, exit_reason, opened_at_utc, closed_at_utc, mae_pct, mfe_pct, signal_audit_id, created_at_utc)
		VALUES 
		('ORD_1', 'ETHUSDT', 'LONG', '1.5', '3000', '3050', '2950', '3050', '75.0', 'TAKE_PROFIT', ?, ?, 0.2, 1.8, 101, ?),
		('ORD_2', 'SOLUSDT', 'SHORT', '10', '150', '153', '153', '140', '-30.0', 'STOP_LOSS', ?, ?, 2.1, 0.4, 102, ?);
	`, tOpen, tClose, tClose, tOpen, tClose, tClose)
	if err != nil {
		t.Fatalf("failed to seed trades: %v", err)
	}

	// Seed 2 signals
	_, err = db.Exec(`
		INSERT INTO signal_audit_log (candle_open_time_utc, symbol, side, close_price, ema200, session_vwap, atr14, bar_delta_zscore, oi_delta_pct, funding_rate, spread_pct, rvol, impulse_atr_mult, decision, reject_reason_code, reject_sub_reason, created_at_utc)
		VALUES
		(?, 'ETHUSDT', 'LONG', 3000, 2900, 2980, 25, 2.3, 0.02, 0.0001, 0.0002, 2.5, 1.2, 'APPROVED', '', '', ?),
		(?, 'BTCUSDT', 'SHORT', 65000, 66000, 65200, 300, -0.8, -0.01, 0.0001, 0.0001, 1.2, 0.7, 'REJECTED', 'GATE_DELTA_ZSCORE', 'Delta Z-Score -0.8 < 1.5', ?);
	`, tOpen, tClose, tOpen, tClose)
	if err != nil {
		t.Fatalf("failed to seed signals: %v", err)
	}

	return db, func() {
		_ = db.Close()
	}
}

func TestServerEndpoints(t *testing.T) {
	db, cleanup := setupTestDB(t)
	defer cleanup()

	reader := &WebReader{db: db}
	b := &mockBroker{}

	server, err := NewServer(ServerConfig{
		Port:              "8080",
		Env:               "DRY-RUN",
		MaxSlots:          3,
		MaxDailyDrawdown:  -0.03,
		MaxWeeklyDrawdown: -0.10,
		Reader:            reader,
		Broker:            b,
		GetScannerCoinsFn: func() []ScannerCoinDTO {
			return []ScannerCoinDTO{
				{
					Symbol:      "SOLUSDT",
					Pod:         "SLV2",
					Pods:        []string{"SLV2"},
					Strategies:  []string{"SLV2_CTA4H_L_100M"},
					Timeframe:   "4h",
					MarkPrice:   150,
					MetricLabel: "24H",
					MetricValue: "$180M",
				},
			}
		},
		IsCircuitBreaker: func() bool { return false },
	})
	if err != nil {
		t.Fatalf("failed to create server: %v", err)
	}

	// 1. Test Static Index.html
	req := httptest.NewRequest("GET", "/", nil)
	rec := httptest.NewRecorder()
	server.httpServer.Handler.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Errorf("expected 200 for /, got %d", rec.Code)
	}
	if !contains(rec.Body.String(), "TRML_DESK") {
		t.Errorf("index.html missing TRML_DESK brand header")
	}
	if !contains(rec.Body.String(), "val-weekly-dd") {
		t.Errorf("index.html missing val-weekly-dd gauge")
	}
	lowerHTML := strings.ToLower(rec.Body.String())
	if strings.Contains(lowerHTML, "v2.1") || strings.Contains(lowerHTML, "qmax") || strings.Contains(lowerHTML, "basecoat") {
		t.Errorf("index.html should not contain legacy v2.1, qmax, or basecoat references")
	}

	// 2. Test Static CSS
	req = httptest.NewRequest("GET", "/style.css", nil)
	rec = httptest.NewRecorder()
	server.httpServer.Handler.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Errorf("expected 200 for /style.css, got %d", rec.Code)
	}

	// 3. Test Static JS
	req = httptest.NewRequest("GET", "/app.js", nil)
	rec = httptest.NewRecorder()
	server.httpServer.Handler.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Errorf("expected 200 for /app.js, got %d", rec.Code)
	}

	// 4. Test Health Endpoint
	req = httptest.NewRequest("GET", "/health", nil)
	rec = httptest.NewRecorder()
	server.httpServer.Handler.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Errorf("expected 200 for /health, got %d", rec.Code)
	}

	// 5. Test Summary Endpoint
	req = httptest.NewRequest("GET", "/api/summary", nil)
	rec = httptest.NewRecorder()
	server.httpServer.Handler.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Errorf("expected 200 for /api/summary, got %d", rec.Code)
	}
	var sumResp map[string]any
	if err := json.Unmarshal(rec.Body.Bytes(), &sumResp); err != nil {
		t.Fatalf("failed to parse summary json: %v", err)
	}
	if sumResp["env"] != "DRY-RUN" {
		t.Errorf("expected env DRY-RUN, got %v", sumResp["env"])
	}
	if sumResp["equity"] != 1234.56 {
		t.Errorf("expected equity 1234.56, got %v", sumResp["equity"])
	}
	if sumResp["weekly_drawdown_pct"] != -0.025 || sumResp["max_weekly_drawdown_pct"] != -0.10 {
		t.Errorf("expected weekly_drawdown_pct=-0.025 max_weekly_drawdown_pct=-0.10, got dd=%v max=%v",
			sumResp["weekly_drawdown_pct"], sumResp["max_weekly_drawdown_pct"])
	}

	// 6. Test Trades Endpoint
	req = httptest.NewRequest("GET", "/api/trades?page=1&limit=10", nil)
	rec = httptest.NewRecorder()
	server.httpServer.Handler.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Errorf("expected 200 for /api/trades, got %d", rec.Code)
	}
	var tradesResp map[string]any
	if err := json.Unmarshal(rec.Body.Bytes(), &tradesResp); err != nil {
		t.Fatalf("failed to parse trades json: %v", err)
	}
	if tradesResp["total"].(float64) != 2 {
		t.Errorf("expected 2 trades, got %v", tradesResp["total"])
	}
	tradesList, ok := tradesResp["trades"].([]any)
	if !ok || len(tradesList) != 2 {
		t.Fatalf("expected 2 trade items, got %v", tradesList)
	}
	firstTrade := tradesList[0].(map[string]any)
	if firstTrade["roe_pct"] == nil || firstTrade["price_change_pct"] == nil {
		t.Errorf("expected roe_pct and price_change_pct to be present, got %v", firstTrade)
	}
	if firstTrade["strategy_id"] != "UNKNOWN" {
		t.Errorf("expected strategy_id UNKNOWN, got %v", firstTrade["strategy_id"])
	}

	// 7. Test Signals Endpoint
	req = httptest.NewRequest("GET", "/api/signals?page=1&limit=10", nil)
	rec = httptest.NewRecorder()
	server.httpServer.Handler.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Errorf("expected 200 for /api/signals, got %d", rec.Code)
	}
	var signalsResp map[string]any
	if err := json.Unmarshal(rec.Body.Bytes(), &signalsResp); err != nil {
		t.Fatalf("failed to parse signals json: %v", err)
	}
	if signalsResp["total"].(float64) != 2 {
		t.Errorf("expected 2 signals, got %v", signalsResp["total"])
	}
	signalsList, ok := signalsResp["signals"].([]any)
	if !ok || len(signalsList) != 2 {
		t.Fatalf("expected 2 signal items, got %v", signalsList)
	}
	firstSig := signalsList[0].(map[string]any)
	if firstSig["strategy_id"] != "UNKNOWN" {
		t.Errorf("expected signal strategy_id UNKNOWN, got %v", firstSig["strategy_id"])
	}

	// 7b. Test Signals Filter by APPROVED
	req = httptest.NewRequest("GET", "/api/signals?page=1&limit=10&decision=APPROVED", nil)
	rec = httptest.NewRecorder()
	server.httpServer.Handler.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Errorf("expected 200 for /api/signals?decision=APPROVED, got %d", rec.Code)
	}
	var appResp map[string]any
	_ = json.Unmarshal(rec.Body.Bytes(), &appResp)
	if appResp["total"].(float64) != 1 {
		t.Errorf("expected 1 approved signal, got %v", appResp["total"])
	}

	// 7c. Test Signals Filter by REJECTED
	req = httptest.NewRequest("GET", "/api/signals?page=1&limit=10&decision=REJECTED", nil)
	rec = httptest.NewRecorder()
	server.httpServer.Handler.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Errorf("expected 200 for /api/signals?decision=REJECTED, got %d", rec.Code)
	}
	var rejResp map[string]any
	_ = json.Unmarshal(rec.Body.Bytes(), &rejResp)
	if rejResp["total"].(float64) != 1 {
		t.Errorf("expected 1 rejected signal, got %v", rejResp["total"])
	}

	// 8. Test Scanner Endpoint
	req = httptest.NewRequest("GET", "/api/scanner", nil)

	rec = httptest.NewRecorder()
	server.httpServer.Handler.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Errorf("expected 200 for /api/scanner, got %d", rec.Code)
	}
}

func contains(s, substr string) bool {
	return len(s) >= len(substr) && (s == substr || len(substr) == 0 || (len(s) > 0 && stringContains(s, substr)))
}

func stringContains(s, substr string) bool {
	for i := 0; i+len(substr) <= len(s); i++ {
		if s[i:i+len(substr)] == substr {
			return true
		}
	}
	return false
}

func TestAuthAndAIEndpoints(t *testing.T) {
	db, cleanup := setupTestDB(t)
	defer cleanup()

	// Insert test trade
	_, err := db.Exec(`
		INSERT INTO trade_ledger (
			client_order_id, symbol, side, qty, entry_price, exit_price, sl_price_initial, tp_price_initial,
			net_pnl_usdt, exit_reason, opened_at_utc, closed_at_utc, mae_pct, mfe_pct, signal_audit_id, ai_autopsy, created_at_utc
		) VALUES (
			'TRML_TEST_123', 'BTCUSDT', 'LONG', '0.05', '65000', '67000', '64000', '67000',
			'100.0', 'TAKE_PROFIT', '2026-10-25T10:00:00Z', '2026-10-25T10:30:00Z', 0.5, 3.2, 1, 'Cached autopsy text from DB', '2026-10-25T10:30:00Z'
		);
	`)
	if err != nil {
		t.Fatalf("failed to insert test trade: %v", err)
	}

	reader := &WebReader{db: db, leverage: 8.0}
	server, err := NewServer(ServerConfig{
		Port:         ":2020",
		Env:          "DRY-RUN",
		MaxSlots:     3,
		Reader:       reader,
		Broker:       &mockBroker{},
		DashboardPIN: "123456",
	})
	if err != nil {
		t.Fatalf("failed to create server: %v", err)
	}

	// 1. Check Auth Status (unprotected)
	req := httptest.NewRequest("GET", "/api/auth/status", nil)
	rec := httptest.NewRecorder()
	server.httpServer.Handler.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Errorf("expected 200 for /api/auth/status, got %d", rec.Code)
	}
	var authStatus map[string]any
	_ = json.Unmarshal(rec.Body.Bytes(), &authStatus)
	if authStatus["pin_required"] != true {
		t.Errorf("expected pin_required = true, got %v", authStatus["pin_required"])
	}

	// 2. Access summary without PIN -> should get 401
	req = httptest.NewRequest("GET", "/api/summary", nil)
	rec = httptest.NewRecorder()
	server.httpServer.Handler.ServeHTTP(rec, req)
	if rec.Code != http.StatusUnauthorized {
		t.Errorf("expected 401 for /api/summary without PIN, got %d", rec.Code)
	}

	// 3. Verify PIN with wrong PIN -> should get 401
	verifyBody := `{"pin":"999999"}`
	req = httptest.NewRequest("POST", "/api/auth/verify", strings.NewReader(verifyBody))
	req.Header.Set("Content-Type", "application/json")
	rec = httptest.NewRecorder()
	server.httpServer.Handler.ServeHTTP(rec, req)
	if rec.Code != http.StatusUnauthorized {
		t.Errorf("expected 401 for wrong PIN, got %d", rec.Code)
	}

	// 4. Verify PIN with correct PIN -> should get 200
	verifyBody = `{"pin":"123456"}`
	req = httptest.NewRequest("POST", "/api/auth/verify", strings.NewReader(verifyBody))
	req.Header.Set("Content-Type", "application/json")
	rec = httptest.NewRecorder()
	server.httpServer.Handler.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Errorf("expected 200 for correct PIN, got %d", rec.Code)
	}

	// 5. Access summary with valid PIN header -> should get 200
	req = httptest.NewRequest("GET", "/api/summary", nil)
	req.Header.Set("X-TRML-PIN", "123456")
	rec = httptest.NewRecorder()
	server.httpServer.Handler.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Errorf("expected 200 with X-TRML-PIN header, got %d", rec.Code)
	}

	// 6. Test PIN lockout after 5 consecutive failed attempts
	testIP := "192.168.1.200:54321"
	for i := 0; i < 4; i++ {
		req = httptest.NewRequest("POST", "/api/auth/verify", strings.NewReader(`{"pin":"000000"}`))
		req.Header.Set("Content-Type", "application/json")
		req.RemoteAddr = testIP
		rec = httptest.NewRecorder()
		server.httpServer.Handler.ServeHTTP(rec, req)
		if rec.Code != http.StatusUnauthorized {
			t.Fatalf("expected 401 for attempt %d, got %d", i+1, rec.Code)
		}
	}
	// 5th attempt -> triggers block (HTTP 429)
	req = httptest.NewRequest("POST", "/api/auth/verify", strings.NewReader(`{"pin":"000000"}`))
	req.Header.Set("Content-Type", "application/json")
	req.RemoteAddr = testIP
	rec = httptest.NewRecorder()
	server.httpServer.Handler.ServeHTTP(rec, req)
	if rec.Code != http.StatusTooManyRequests {
		t.Fatalf("expected 429 on 5th failed attempt, got %d", rec.Code)
	}

	// 6th attempt while blocked (even with correct PIN) -> must reject immediately with HTTP 429
	req = httptest.NewRequest("POST", "/api/auth/verify", strings.NewReader(`{"pin":"123456"}`))
	req.Header.Set("Content-Type", "application/json")
	req.RemoteAddr = testIP
	rec = httptest.NewRecorder()
	server.httpServer.Handler.ServeHTTP(rec, req)
	if rec.Code != http.StatusTooManyRequests {
		t.Fatalf("expected 429 while blocked even with correct PIN, got %d", rec.Code)
	}
}

func TestGetOverallStats_Categorization(t *testing.T) {
	db, cleanup := setupTestDB(t)
	defer cleanup()

	ctx := context.Background()

	// Clear table
	_, _ = db.Exec("DELETE FROM trade_ledger;")

	// Setup 1: Full Win (TP1 + Trailing Stop)
	_, err := db.ExecContext(ctx, `
		INSERT INTO trade_ledger (client_order_id, symbol, side, qty, entry_price, exit_price, sl_price_initial, tp_price_initial, net_pnl_usdt, exit_reason, opened_at_utc, closed_at_utc, signal_audit_id, created_at_utc)
		VALUES 
		('ORDER_1_TP1', 'BTCUSDT', 'LONG', '1', '100', '102', '98', '104', '0.50', 'PARTIAL_TAKE_PROFIT', '2026-11-03 10:00:00', '2026-11-03 10:05:00', 101, '2026-11-03 10:05:00'),
		('ORDER_1', 'BTCUSDT', 'LONG', '1', '100', '103', '98', '104', '1.00', 'TRAILING_STOP', '2026-11-03 10:00:00', '2026-11-03 10:10:00', 101, '2026-11-03 10:10:00');
	`)
	if err != nil {
		t.Fatalf("failed insert setup 1: %v", err)
	}

	// Setup 2: Partial Win (TP1 hit + Runner BE scratch)
	_, err = db.ExecContext(ctx, `
		INSERT INTO trade_ledger (client_order_id, symbol, side, qty, entry_price, exit_price, sl_price_initial, tp_price_initial, net_pnl_usdt, exit_reason, opened_at_utc, closed_at_utc, signal_audit_id, created_at_utc)
		VALUES 
		('ORDER_2_TP1', 'ETHUSDT', 'LONG', '1', '100', '102', '98', '104', '0.40', 'PARTIAL_TAKE_PROFIT', '2026-11-03 11:00:00', '2026-11-03 11:05:00', 102, '2026-11-03 11:05:00'),
		('ORDER_2', 'ETHUSDT', 'LONG', '1', '100', '100', '98', '104', '-0.00005', 'BREAK_EVEN', '2026-11-03 11:00:00', '2026-11-03 11:15:00', 102, '2026-11-03 11:15:00');
	`)
	if err != nil {
		t.Fatalf("failed insert setup 2: %v", err)
	}

	// Setup 3: Pure Break-Even (Rem Dini Tier 1 without reaching TP1)
	_, err = db.ExecContext(ctx, `
		INSERT INTO trade_ledger (client_order_id, symbol, side, qty, entry_price, exit_price, sl_price_initial, tp_price_initial, net_pnl_usdt, exit_reason, opened_at_utc, closed_at_utc, signal_audit_id, created_at_utc)
		VALUES 
		('ORDER_3', 'SOLUSDT', 'LONG', '1', '100', '100', '98', '104', '-0.00004', 'BREAK_EVEN', '2026-11-03 12:00:00', '2026-11-03 12:10:00', 103, '2026-11-03 12:10:00');
	`)
	if err != nil {
		t.Fatalf("failed insert setup 3: %v", err)
	}

	// Setup 4: Full Loss (Stop Loss)
	_, err = db.ExecContext(ctx, `
		INSERT INTO trade_ledger (client_order_id, symbol, side, qty, entry_price, exit_price, sl_price_initial, tp_price_initial, net_pnl_usdt, exit_reason, opened_at_utc, closed_at_utc, signal_audit_id, created_at_utc)
		VALUES 
		('ORDER_4', 'XRPUSDT', 'LONG', '1', '100', '98', '98', '104', '-1.80', 'STOP_LOSS', '2026-11-03 13:00:00', '2026-11-03 13:05:00', 104, '2026-11-03 13:05:00');
	`)
	if err != nil {
		t.Fatalf("failed insert setup 4: %v", err)
	}

	reader := &WebReader{db: db, leverage: 8.0}
	stats, err := reader.GetOverallStats(ctx)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	if stats.TotalTrades != 4 {
		t.Errorf("expected 4 total trades, got %d", stats.TotalTrades)
	}
	if stats.WinsCount != 2 {
		t.Errorf("expected 2 total wins (1 full + 1 partial), got %d", stats.WinsCount)
	}
	if stats.FullWinsCount != 1 {
		t.Errorf("expected 1 full win, got %d", stats.FullWinsCount)
	}
	if stats.PartialWinsCount != 1 {
		t.Errorf("expected 1 partial win, got %d", stats.PartialWinsCount)
	}
	if stats.BreakEvenCount != 1 {
		t.Errorf("expected 1 pure break even, got %d", stats.BreakEvenCount)
	}
	if stats.LossesCount != 1 {
		t.Errorf("expected 1 loss, got %d", stats.LossesCount)
	}

	// Win Rate checks:
	// All-inclusive WR: 2 / 4 = 50.0%
	if math.Abs(stats.WinRatePct-50.0) > 0.01 {
		t.Errorf("expected all-inclusive WR 50.0%%, got %f", stats.WinRatePct)
	}
	// Pure trading Adjusted WR: 2 / (2 + 1) = 66.67%
	if math.Abs(stats.AdjustedWinRatePct-66.666) > 0.1 {
		t.Errorf("expected adjusted WR ~66.7%%, got %f", stats.AdjustedWinRatePct)
	}

	// Realized RR: Full Win (+$1.50) / Loss ($1.80) = 0.833
	if math.Abs(stats.RealizedRR-0.833) > 0.05 {
		t.Errorf("expected RealizedRR ~0.83, got %f", stats.RealizedRR)
	}

	// Blended RR: (1.50 + 0.40)/2 / 1.80 = 0.95 / 1.80 = 0.527
	if math.Abs(stats.BlendedRR-0.527) > 0.05 {
		t.Errorf("expected BlendedRR ~0.53, got %f", stats.BlendedRR)
	}
}

func TestGetOverallStats_AlgoTP1AndFallbackGrouping(t *testing.T) {
	db, cleanup := setupTestDB(t)
	defer cleanup()

	ctx := context.Background()

	// Clear table
	_, _ = db.Exec("DELETE FROM trade_ledger;")

	// Setup 1: Legacy live order with ALGO_TP1_ and ALGO_LIVE_ without signal_audit_id
	_, err := db.ExecContext(ctx, `
		INSERT INTO trade_ledger (client_order_id, symbol, side, qty, entry_price, exit_price, sl_price_initial, tp_price_initial, net_pnl_usdt, exit_reason, opened_at_utc, closed_at_utc, signal_audit_id, created_at_utc)
		VALUES
		('ALGO_TP1_BTC_123', 'BTCUSDT', 'LONG', '1', '100', '102', '98', '104', '0.50', 'PARTIAL_TAKE_PROFIT', '2026-11-03 10:00:00', '2026-11-03 10:05:00', 0, '2026-11-03 10:05:00'),
		('ALGO_LIVE_BTC_123', 'BTCUSDT', 'LONG', '1', '100', '103', '98', '104', '1.00', 'TRAILING_STOP', '2026-11-03 10:00:00', '2026-11-03 10:10:00', 0, '2026-11-03 10:10:00');
	`)
	if err != nil {
		t.Fatalf("failed insert setup 1: %v", err)
	}

	// Setup 2: Standard deterministic order with %_TP1 without signal_audit_id
	_, err = db.ExecContext(ctx, `
		INSERT INTO trade_ledger (client_order_id, symbol, side, qty, entry_price, exit_price, sl_price_initial, tp_price_initial, net_pnl_usdt, exit_reason, opened_at_utc, closed_at_utc, signal_audit_id, created_at_utc)
		VALUES
		('BOT_ETH_LONG_999_TP1', 'ETHUSDT', 'LONG', '1', '100', '102', '98', '104', '0.40', 'PARTIAL_TAKE_PROFIT', '2026-11-03 11:00:00', '2026-11-03 11:05:00', 0, '2026-11-03 11:05:00'),
		('BOT_ETH_LONG_999', 'ETHUSDT', 'LONG', '1', '100', '100', '98', '104', '-0.00005', 'BREAK_EVEN', '2026-11-03 11:00:00', '2026-11-03 11:15:00', 0, '2026-11-03 11:15:00');
	`)
	if err != nil {
		t.Fatalf("failed insert setup 2: %v", err)
	}

	reader := &WebReader{db: db, leverage: 8.0}
	stats, err := reader.GetOverallStats(ctx)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	// 4 ledger rows should map to exactly 2 trades
	if stats.TotalTrades != 2 {
		t.Errorf("expected 2 grouped trades, got %d", stats.TotalTrades)
	}
	if stats.WinsCount != 2 {
		t.Errorf("expected 2 wins, got %d", stats.WinsCount)
	}
	if stats.FullWinsCount != 1 {
		t.Errorf("expected 1 full win, got %d", stats.FullWinsCount)
	}
	if stats.PartialWinsCount != 1 {
		t.Errorf("expected 1 partial win, got %d", stats.PartialWinsCount)
	}
}

func TestStrategyStatsAndFiltering(t *testing.T) {
	db, cleanup := setupTestDB(t)
	defer cleanup()

	ctx := context.Background()
	_, _ = db.Exec("DELETE FROM trade_ledger;")
	_, _ = db.Exec("DELETE FROM signal_audit_log;")

	_, err := db.ExecContext(ctx, `
		INSERT INTO trade_ledger (client_order_id, symbol, side, strategy_id, qty, entry_price, exit_price, sl_price_initial, tp_price_initial, net_pnl_usdt, exit_reason, opened_at_utc, closed_at_utc, signal_audit_id, created_at_utc)
		VALUES
		('ORD_SLV2_1', 'BTCUSDT', 'LONG', 'SLV2_CTA4H_L_100M', '1', '100', '103', '98', '104', '3.0', 'TAKE_PROFIT', '2026-11-04 10:00:00', '2026-11-04 10:10:00', 201, '2026-11-04 10:10:00'),
		('ORD_SLV3_1', 'SOLUSDT', 'SHORT', 'SLV3_TREND2H_S', '2', '200', '195', '202', '192', '10.0', 'TRAILING_STOP', '2026-11-04 11:00:00', '2026-11-04 11:15:00', 202, '2026-11-04 11:15:00'),
		('ORD_SLV3_2', 'ETHUSDT', 'SHORT', 'SLV3_TREND2H_S', '1', '3000', '3005', '3005', '2980', '-5.0', 'STOP_LOSS', '2026-11-04 12:00:00', '2026-11-04 12:05:00', 203, '2026-11-04 12:05:00');
	`)
	if err != nil {
		t.Fatalf("failed seed trades: %v", err)
	}

	_, err = db.ExecContext(ctx, `
		INSERT INTO signal_audit_log (candle_open_time_utc, symbol, side, strategy_id, close_price, ema200, session_vwap, atr14, bar_delta_zscore, oi_delta_pct, funding_rate, spread_pct, rvol, impulse_atr_mult, decision, reject_reason_code, reject_sub_reason, created_at_utc)
		VALUES
		('2026-11-04T10:00:00Z', 'BTCUSDT', 'LONG', 'SLV2_CTA4H_L_100M', 100, 99, 100, 1, 0.35, 0.0, 0.0001, 0.01, 150.0, 1.0, 'APPROVE', 'SIGNAL_APPROVED', '', '2026-11-04T10:00:00Z'),
		('2026-11-04T11:00:00Z', 'SOLUSDT', 'SHORT', 'SLV3_TREND2H_S', 200, 205, 201, 2, 0.40, 0.0, 0.0001, 0.01, 50.0, 0.8, 'APPROVE', 'SIGNAL_APPROVED', 'SLV3_TREND2H_S', '2026-11-04T11:00:00Z'),
		('2026-11-04T12:00:00Z', 'PUMPUSDT', 'SHORT', 'SLV5_PULLBACK1H_S', 0.002472, 0.0026, 0.0025, 0.0001, 0.30, 0.0, 0.0001, 0.02, 80.0, 0.9, 'APPROVE', 'SIGNAL_APPROVED', 'SLV5_PULLBACK1H_S', '2026-11-04T12:00:00Z');
	`)
	if err != nil {
		t.Fatalf("failed seed signals: %v", err)
	}

	reader := &WebReader{db: db, leverage: 8.0}
	server, err := NewServer(ServerConfig{
		Port:   "8080",
		Env:    "DRY-RUN",
		Reader: reader,
		Broker: &mockBroker{},
	})
	if err != nil {
		t.Fatalf("failed create server: %v", err)
	}

	// 1. Verify summary contains strategy_stats for both strategies
	req := httptest.NewRequest("GET", "/api/summary", nil)
	rec := httptest.NewRecorder()
	server.httpServer.Handler.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200 /api/summary, got %d", rec.Code)
	}
	var sumResp struct {
		StrategyStats []StrategyStatsItem `json:"strategy_stats"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &sumResp); err != nil {
		t.Fatalf("unmarshal summary: %v", err)
	}
	if len(sumResp.StrategyStats) != 2 {
		t.Fatalf("expected 2 strategy_stats entries, got %+v", sumResp.StrategyStats)
	}
	var slv3Stat StrategyStatsItem
	for _, st := range sumResp.StrategyStats {
		if st.StrategyID == "SLV3_TREND2H_S" {
			slv3Stat = st
			break
		}
	}
	if slv3Stat.StrategyID != "SLV3_TREND2H_S" || slv3Stat.TotalTrades != 2 || math.Abs(slv3Stat.TotalNetPnLUSDT-5.0) > 0.01 || math.Abs(slv3Stat.ProfitFactor-2.0) > 0.01 {
		t.Fatalf("unexpected SLV3 strategy stats: %+v", slv3Stat)
	}

	// 2. Verify /api/trades?strategy=SLV3_TREND2H_S filters cleanly
	req = httptest.NewRequest("GET", "/api/trades?page=1&limit=10&strategy=SLV3_TREND2H_S", nil)
	rec = httptest.NewRecorder()
	server.httpServer.Handler.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200 /api/trades filter, got %d", rec.Code)
	}
	var trResp struct {
		Total  int         `json:"total"`
		Trades []TradeItem `json:"trades"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &trResp); err != nil {
		t.Fatalf("unmarshal trades: %v", err)
	}
	if trResp.Total != 2 || len(trResp.Trades) != 2 || trResp.Trades[0].StrategyID != "SLV3_TREND2H_S" {
		t.Fatalf("unexpected filtered trades: %+v", trResp)
	}

	// 2b. Verify status=TAKE_PROFIT includes TRAILING_STOP (ORD_SLV3_1) as well as TAKE_PROFIT (ORD_SLV2_1)
	req = httptest.NewRequest("GET", "/api/trades?page=1&limit=10&status=TAKE_PROFIT", nil)
	rec = httptest.NewRecorder()
	server.httpServer.Handler.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200 /api/trades?status=TAKE_PROFIT, got %d", rec.Code)
	}
	var tpFilterResp struct {
		Total int `json:"total"`
	}
	_ = json.Unmarshal(rec.Body.Bytes(), &tpFilterResp)
	if tpFilterResp.Total != 2 {
		t.Fatalf("expected status=TAKE_PROFIT to include TRAILING_STOP and TAKE_PROFIT (2 rows), got %d", tpFilterResp.Total)
	}

	// 3. Verify /api/signals?strategy=SLV3_TREND2H_S filters cleanly
	req = httptest.NewRequest("GET", "/api/signals?page=1&limit=10&strategy=SLV3_TREND2H_S", nil)
	rec = httptest.NewRecorder()
	server.httpServer.Handler.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200 /api/signals filter, got %d", rec.Code)
	}
	var sgResp struct {
		Total   int          `json:"total"`
		Signals []SignalItem `json:"signals"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &sgResp); err != nil {
		t.Fatalf("unmarshal signals: %v", err)
	}
	if sgResp.Total != 1 || len(sgResp.Signals) != 1 || sgResp.Signals[0].StrategyID != "SLV3_TREND2H_S" {
		t.Fatalf("unexpected filtered signals: %+v", sgResp)
	}

	// 4. Verify /api/signals?decision=APPROVE&strategy=SLV5_PULLBACK1H_S returns SLV5 signals (not hidden by allowlist)
	req = httptest.NewRequest("GET", "/api/signals?page=1&limit=25&decision=APPROVE&strategy=SLV5_PULLBACK1H_S", nil)
	rec = httptest.NewRecorder()
	server.httpServer.Handler.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200 /api/signals SLV5 filter, got %d", rec.Code)
	}
	var sg5Resp struct {
		Total   int          `json:"total"`
		Signals []SignalItem `json:"signals"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &sg5Resp); err != nil {
		t.Fatalf("unmarshal SLV5 signals: %v", err)
	}
	if sg5Resp.Total != 1 || len(sg5Resp.Signals) != 1 || sg5Resp.Signals[0].Symbol != "PUMPUSDT" || sg5Resp.Signals[0].StrategyID != "SLV5_PULLBACK1H_S" {
		t.Fatalf("expected 1 SLV5 signal for PUMPUSDT, got %+v", sg5Resp)
	}
}

func TestSecurity_SpoofedProxyHeadersDoNotBypassPINLockout(t *testing.T) {
	db, cleanup := setupTestDB(t)
	defer cleanup()

	reader := &WebReader{db: db, leverage: 8.0}
	server, err := NewServer(ServerConfig{
		Port:         ":2020",
		Env:          "DRY-RUN",
		Reader:       reader,
		Broker:       &mockBroker{},
		DashboardPIN: "123456",
	})
	if err != nil {
		t.Fatalf("failed create server: %v", err)
	}

	attackerAddr := "203.0.113.50:41234"
	for i := 0; i < 4; i++ {
		req := httptest.NewRequest("POST", "/api/auth/verify", strings.NewReader(`{"pin":"000000"}`))
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("CF-Connecting-IP", "1.1.1."+string(rune('1'+i)))
		req.Header.Set("X-Forwarded-For", "9.9.9."+string(rune('1'+i)))
		req.RemoteAddr = attackerAddr
		rec := httptest.NewRecorder()
		server.httpServer.Handler.ServeHTTP(rec, req)
		if rec.Code != http.StatusUnauthorized {
			t.Fatalf("attempt %d expected 401, got %d", i+1, rec.Code)
		}
	}

	// 5th attempt with a fresh spoofed header must STILL trip lockout (429) for attackerAddr
	req := httptest.NewRequest("POST", "/api/auth/verify", strings.NewReader(`{"pin":"000000"}`))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("CF-Connecting-IP", "8.8.8.8")
	req.RemoteAddr = attackerAddr
	rec := httptest.NewRecorder()
	server.httpServer.Handler.ServeHTTP(rec, req)
	if rec.Code != http.StatusTooManyRequests {
		t.Fatalf("expected 429 lockout even with rotated spoofed proxy header, got %d", rec.Code)
	}

	// ?pin= query parameter must NOT be accepted for authentication
	req = httptest.NewRequest("GET", "/api/summary?pin=123456", nil)
	req.RemoteAddr = "203.0.113.99:1111"
	rec = httptest.NewRecorder()
	server.httpServer.Handler.ServeHTTP(rec, req)
	if rec.Code != http.StatusUnauthorized {
		t.Fatalf("expected 401 when passing PIN via query param, got %d", rec.Code)
	}

	// Oversized verify body must return 400
	huge := `{"pin":"` + strings.Repeat("1", 8192) + `"}`
	req = httptest.NewRequest("POST", "/api/auth/verify", strings.NewReader(huge))
	req.Header.Set("Content-Type", "application/json")
	req.RemoteAddr = "203.0.113.98:1111"
	rec = httptest.NewRecorder()
	server.httpServer.Handler.ServeHTTP(rec, req)
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("expected 400 for oversized verify payload, got %d", rec.Code)
	}

	// Valid PIN via header resets failed count on clean IP
	cleanAddr := "203.0.113.77:2222"
	for i := 0; i < 3; i++ {
		rFail := httptest.NewRequest("GET", "/api/summary", nil)
		rFail.Header.Set("X-TRML-PIN", "000000")
		rFail.RemoteAddr = cleanAddr
		recFail := httptest.NewRecorder()
		server.httpServer.Handler.ServeHTTP(recFail, rFail)
	}
	rOK := httptest.NewRequest("GET", "/api/summary", nil)
	rOK.Header.Set("X-TRML-PIN", "123456")
	rOK.RemoteAddr = cleanAddr
	recOK := httptest.NewRecorder()
	server.httpServer.Handler.ServeHTTP(recOK, rOK)
	if recOK.Code != http.StatusOK {
		t.Fatalf("expected 200 with valid header PIN, got %d", recOK.Code)
	}
	for i := 0; i < 4; i++ {
		rFail := httptest.NewRequest("POST", "/api/auth/verify", strings.NewReader(`{"pin":"000000"}`))
		rFail.Header.Set("Content-Type", "application/json")
		rFail.RemoteAddr = cleanAddr
		recFail := httptest.NewRecorder()
		server.httpServer.Handler.ServeHTTP(recFail, rFail)
		if recFail.Code != http.StatusUnauthorized {
			t.Fatalf("expected failed count reset after valid auth (attempt %d got %d)", i+1, recFail.Code)
		}
	}
}

func TestWebReader_ModeIsolation(t *testing.T) {
	db, err := sql.Open("sqlite", ":memory:")
	if err != nil {
		t.Fatalf("open db: %v", err)
	}
	defer func() { _ = db.Close() }()

	_, err = db.Exec(`
		CREATE TABLE trade_ledger (
			client_order_id TEXT PRIMARY KEY,
			mode TEXT NOT NULL DEFAULT '',
			symbol TEXT NOT NULL,
			side TEXT NOT NULL,
			strategy_id TEXT NOT NULL DEFAULT 'UNKNOWN',
			qty TEXT NOT NULL,
			entry_price TEXT NOT NULL,
			exit_price TEXT NOT NULL,
			sl_price_initial TEXT NOT NULL,
			tp_price_initial TEXT NOT NULL,
			net_pnl_usdt TEXT NOT NULL,
			exit_reason TEXT NOT NULL,
			opened_at_utc TEXT NOT NULL,
			closed_at_utc TEXT NOT NULL,
			mae_pct REAL NOT NULL DEFAULT 0.0,
			mfe_pct REAL NOT NULL DEFAULT 0.0,
			signal_audit_id INTEGER NOT NULL DEFAULT 0,
			ai_autopsy TEXT NOT NULL DEFAULT '',
			config_hash TEXT NOT NULL DEFAULT ''
		);
		INSERT INTO trade_ledger (client_order_id, mode, symbol, side, qty, entry_price, exit_price, sl_price_initial, tp_price_initial, net_pnl_usdt, exit_reason, opened_at_utc, closed_at_utc, signal_audit_id)
		VALUES
		('DRY_1', 'DRY_RUN', 'BTCUSDT', 'LONG', '1', '100', '105', '95', '105', '50.0', 'TAKE_PROFIT', '2026-11-01T10:00:00.000000000Z', '2026-11-01T10:15:00.000000000Z', 101),
		('LIVE_1', 'LIVE', 'ETHUSDT', 'SHORT', '2', '200', '190', '210', '190', '20.0', 'TAKE_PROFIT', '2026-11-01T11:00:00.000000000Z', '2026-11-01T11:20:00.000000000Z', 102);
	`)
	if err != nil {
		t.Fatalf("seed db: %v", err)
	}

	ctx := context.Background()
	liveReader := &WebReader{db: db, leverage: 8.0, mode: "LIVE"}

	stats, err := liveReader.GetOverallStats(ctx)
	if err != nil {
		t.Fatalf("GetOverallStats(LIVE): %v", err)
	}
	if stats.TotalTrades != 1 || math.Abs(stats.TotalNetPnLUSDT-20.0) > 1e-6 {
		t.Fatalf("expected only LIVE trade ($20), got %+v", stats)
	}

	trades, total, err := liveReader.GetTradesPaginated(ctx, 1, 10, "ALL")
	if err != nil || total != 1 || len(trades) != 1 || trades[0].ClientOrderID != "LIVE_1" {
		t.Fatalf("expected only LIVE_1 in paginated trades, got total=%d trades=%+v err=%v", total, trades, err)
	}

	dryReader := &WebReader{db: db, leverage: 8.0, mode: "DRY_RUN"}
	dryStats, err := dryReader.GetOverallStats(ctx)
	if err != nil || dryStats.TotalTrades != 1 || math.Abs(dryStats.TotalNetPnLUSDT-50.0) > 1e-6 {
		t.Fatalf("expected only DRY_RUN trade ($50), got %+v err=%v", dryStats, err)
	}
}

func TestServer_NilReaderAndClampedPage(t *testing.T) {
	// 1. Nil Reader does not panic on /api/summary, /api/trades, /api/signals
	srvNil, err := NewServer(ServerConfig{
		Port:   "8080",
		Env:    "DRY-RUN",
		Broker: &mockBroker{},
	})
	if err != nil {
		t.Fatalf("NewServer nil reader: %v", err)
	}
	rec := httptest.NewRecorder()
	srvNil.httpServer.Handler.ServeHTTP(rec, httptest.NewRequest("GET", "/api/summary", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200 /api/summary with nil Reader, got %d", rec.Code)
	}

	rec = httptest.NewRecorder()
	srvNil.httpServer.Handler.ServeHTTP(rec, httptest.NewRequest("GET", "/api/trades", nil))
	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("expected 503 /api/trades with nil Reader, got %d", rec.Code)
	}

	// 2. Clamped page=-2 -> page=1
	db, cleanup := setupTestDB(t)
	defer cleanup()
	srv, err := NewServer(ServerConfig{
		Port:   "8080",
		Env:    "DRY-RUN",
		Reader: &WebReader{db: db, leverage: 8.0},
		Broker: &mockBroker{},
	})
	if err != nil {
		t.Fatalf("NewServer: %v", err)
	}
	recPage := httptest.NewRecorder()
	srv.httpServer.Handler.ServeHTTP(recPage, httptest.NewRequest("GET", "/api/trades?page=-2&limit=5", nil))
	var pageResp map[string]any
	_ = json.Unmarshal(recPage.Body.Bytes(), &pageResp)
	if pageResp["page"] != float64(1) {
		t.Fatalf("expected clamped page=1 for ?page=-2, got %v", pageResp["page"])
	}
}

func TestServer_SummaryTelemetryAndImmutableVendorAssets(t *testing.T) {
	srv, err := NewServer(ServerConfig{
		Port:   "8080",
		Env:    "DRY-RUN",
		Broker: &mockBroker{},
		GetTelemetryFn: func() *TelemetryDTO {
			return &TelemetryDTO{
				MacroRegime:           "BULL",
				MacroER:               0.42,
				MacroReturn24hPct:     2.85,
				StoplossGuardPaused:   true,
				StoplossGuardUntilUTC: "2026-11-26T04:00:00Z",
				Timeframe:             "15m",
				ScannerInterval:       "15m",
				AllowedSide:           "BOTH",
				SLV2Enabled:           true,
				SLV2Count:             45,
				SLV3Enabled:           true,
				SLV3Count:             120,
			}
		},
	})
	if err != nil {
		t.Fatalf("NewServer: %v", err)
	}

	// 1. /api/summary exposes telemetry without touching storage
	rec := httptest.NewRecorder()
	srv.httpServer.Handler.ServeHTTP(rec, httptest.NewRequest("GET", "/api/summary", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200 /api/summary, got %d", rec.Code)
	}
	var sum map[string]any
	if err := json.Unmarshal(rec.Body.Bytes(), &sum); err != nil {
		t.Fatalf("decode summary: %v", err)
	}
	telem, ok := sum["telemetry"].(map[string]any)
	if !ok {
		t.Fatalf("expected telemetry object in summary, got %#v", sum["telemetry"])
	}
	if telem["macro_regime"] != "BULL" || telem["stoploss_guard_paused"] != true || telem["timeframe"] != "15m" {
		t.Fatalf("unexpected telemetry payload: %#v", telem)
	}

	// 2. Embedded /vendor/ WebTUI assets load cleanly with immutable cache header
	for _, asset := range []string{
		"/vendor/webtui-full.css",
		"/vendor/webtui-theme-catppuccin.css",
		"/vendor/webtui-theme-nord.css",
		"/vendor/webtui-theme-gruvbox.css",
	} {
		recAsset := httptest.NewRecorder()
		srv.httpServer.Handler.ServeHTTP(recAsset, httptest.NewRequest("GET", asset, nil))
		if recAsset.Code != http.StatusOK || recAsset.Body.Len() == 0 {
			t.Fatalf("expected non-empty 200 for %s, got %d (%d bytes)", asset, recAsset.Code, recAsset.Body.Len())
		}
		if cc := recAsset.Header().Get("Cache-Control"); !strings.Contains(cc, "immutable") {
			t.Fatalf("expected immutable Cache-Control for %s, got %q", asset, cc)
		}
	}

	// Legacy Basecoat asset must be completely removed
	recOld := httptest.NewRecorder()
	srv.httpServer.Handler.ServeHTTP(recOld, httptest.NewRequest("GET", "/vendor/basecoat-mira.cdn.min.css", nil))
	if recOld.Code != http.StatusNotFound {
		t.Fatalf("expected 404 for removed legacy Basecoat asset, got %d", recOld.Code)
	}

	// 3. Root HTML preserves no-store Cache-Control and clean static assets omit legacy branding
	recHTML := httptest.NewRecorder()
	srv.httpServer.Handler.ServeHTTP(recHTML, httptest.NewRequest("GET", "/", nil))
	if recHTML.Code != http.StatusOK {
		t.Fatalf("expected 200 /, got %d", recHTML.Code)
	}
	if cc := recHTML.Header().Get("Cache-Control"); !strings.Contains(cc, "no-store") {
		t.Fatalf("expected no-store Cache-Control for /, got %q", cc)
	}
	for _, assetPath := range []string{"/style.css", "/app.js", "/manifest.json"} {
		recStatic := httptest.NewRecorder()
		srv.httpServer.Handler.ServeHTTP(recStatic, httptest.NewRequest("GET", assetPath, nil))
		if recStatic.Code != http.StatusOK || recStatic.Body.Len() == 0 {
			t.Fatalf("expected 200 for %s, got %d", assetPath, recStatic.Code)
		}
		lowerBody := strings.ToLower(recStatic.Body.String())
		if strings.Contains(lowerBody, "v2.1") || strings.Contains(lowerBody, "qmax") || strings.Contains(lowerBody, "basecoat") {
			t.Fatalf("static asset %s contains forbidden legacy text (v2.1/qmax/basecoat)", assetPath)
		}
	}

	// Verify mobile clipping fixes, persistent PIN localStorage, and MajorPod watchlist badges in served assets
	recCSS := httptest.NewRecorder()
	srv.httpServer.Handler.ServeHTTP(recCSS, httptest.NewRequest("GET", "/style.css", nil))
	cssStr := recCSS.Body.String()
	if !strings.Contains(cssStr, "grid-template-columns: minmax(0, 1fr)") || !strings.Contains(cssStr, "@media (max-width: 640px)") || !strings.Contains(cssStr, ".gauge-card + .gauge-card") {
		t.Fatalf("expected responsive mobile grid and unified gauge constraints in /style.css")
	}

	recJS := httptest.NewRecorder()
	srv.httpServer.Handler.ServeHTTP(recJS, httptest.NewRequest("GET", "/app.js", nil))
	jsStr := recJS.Body.String()
	if !strings.Contains(jsStr, "localStorage.getItem('trml_pin')") || !strings.Contains(jsStr, "localStorage.setItem('trml_pin', pin)") {
		t.Fatalf("expected persistent localStorage PIN storage in /app.js")
	}
	if !strings.Contains(jsStr, "SLV2_CTA4H_L_100M") || !strings.Contains(jsStr, "SLV3_TREND2H_S") || !strings.Contains(jsStr, "SLV4_CARRY4H_L") || !strings.Contains(jsStr, "-SLEEVE)") {
		t.Fatalf("expected D1_DUO + SLV4 sleeve definitions and -SLEEVE pill formatting in /app.js")
	}
	if !strings.Contains(jsStr, "TRAIL") || !strings.Contains(jsStr, "[TRAIL+]") || !strings.Contains(jsStr, "sl-trl-hint") {
		t.Fatalf("expected TRAIL/[TRAIL+]/sl-trl-hint SL indicators in /app.js")
	}
	if !strings.Contains(jsStr, "STRATEGY_META") || !strings.Contains(jsStr, "macro-pods-list") || !strings.Contains(jsStr, "tag-pod-cta") || !strings.Contains(jsStr, "renderStrategyTag") || !strings.Contains(jsStr, "E36") || !strings.Contains(jsStr, "renderDrawdownGauge") || !strings.Contains(jsStr, "pos-pnl-pos") || !strings.Contains(jsStr, "pos-tick-up") {
		t.Fatalf("expected normalized STRATEGY_META, macro-pods-list, strategy tags, normalized E36 formatting, drawdown gauges, and position PnL pulse in /app.js")
	}
	if !strings.Contains(recHTML.Body.String(), "data-scan-pod") {
		t.Fatalf("expected pod filter controls (data-scan-pod) in /")
	}
	if !strings.Contains(recHTML.Body.String(), "slot-seg-meter") || !strings.Contains(recHTML.Body.String(), "perf-gauges-grid") {
		t.Fatalf("expected redesigned Account & Performance slot-seg-meter and perf-gauges-grid in /")
	}
}

func TestWebReader_GetEquityCurveAndServerDiagnostics(t *testing.T) {
	db, err := storage.OpenDB(":memory:")
	if err != nil {
		t.Fatalf("OpenDB: %v", err)
	}
	defer func() { _ = db.Close() }()
	repo := storage.NewRepository(db)

	ctx := context.Background()
	t0 := time.Date(2026, 11, 20, 10, 0, 0, 0, time.UTC)
	_ = repo.LogTradeForMode(ctx, "DRY_RUN", "DRY_1", "SOLUSDT", "SHORT", decimal.NewFromInt(1), decimal.NewFromInt(100), decimal.NewFromInt(95), decimal.NewFromInt(102), decimal.NewFromInt(94), decimal.NewFromFloat(5.0), "TAKE_PROFIT", t0, t0.Add(15*time.Minute), 0.5, 5.0, 1, "SLV3_TREND2H_S")
	_ = repo.LogTradeForMode(ctx, "DRY_RUN", "DRY_2", "ETHUSDT", "LONG", decimal.NewFromInt(1), decimal.NewFromInt(200), decimal.NewFromInt(198), decimal.NewFromInt(195), decimal.NewFromInt(210), decimal.NewFromFloat(-2.0), "STOP_LOSS", t0.Add(20*time.Minute), t0.Add(35*time.Minute), 1.0, 0.2, 2, "SLV2_CTA4H_L_100M")
	// Separate LIVE mode row must NOT leak into DRY_RUN equity curve
	_ = repo.LogTradeForMode(ctx, "LIVE", "LIVE_1", "BTCUSDT", "LONG", decimal.NewFromInt(1), decimal.NewFromInt(50000), decimal.NewFromInt(51000), decimal.NewFromInt(49000), decimal.NewFromInt(52000), decimal.NewFromFloat(1000.0), "TAKE_PROFIT", t0, t0.Add(10*time.Minute), 0.1, 2.0, 3, "SLV2_CTA4H_L_100M")

	reader := &WebReader{db: db.RawConn(), leverage: 8.0, mode: "DRY_RUN"}
	curve, err := reader.GetEquityCurve(ctx, 103.0, 120)
	if err != nil {
		t.Fatalf("GetEquityCurve failed: %v", err)
	}
	if len(curve) != 3 {
		t.Fatalf("expected 3 curve points (baseline + 2 DRY_RUN trades), got %d: %+v", len(curve), curve)
	}
	if curve[0].TradeCount != 0 || math.Abs(curve[0].Equity-100.0) > 1e-6 || math.Abs(curve[1].Equity-105.0) > 1e-6 || math.Abs(curve[2].Equity-103.0) > 1e-6 {
		t.Fatalf("unexpected equity curve progression: %+v", curve)
	}

	srv, err := NewServer(ServerConfig{
		Port:   "0",
		Env:    "DRY-RUN",
		Reader: reader,
		GetScanDiagnosticsFn: func() *ScanDiagnosticsDTO {
			return &ScanDiagnosticsDTO{
				TotalPerpUSDT:  280,
				AgeRejected:    25,
				VolRejected:    120,
				SpreadRejected: 5,
				SLV2Eligible:   42,
				SLV3Eligible:   110,
				SelectedCount:  110,
				ScannedAtUTC:   "2026-11-26T18:42:34Z",
			}
		},
	})
	if err != nil {
		t.Fatalf("NewServer: %v", err)
	}

	recSum := httptest.NewRecorder()
	srv.httpServer.Handler.ServeHTTP(recSum, httptest.NewRequest("GET", "/api/summary", nil))
	if recSum.Code != http.StatusOK {
		t.Fatalf("expected 200 /api/summary, got %d", recSum.Code)
	}
	var sumPayload map[string]any
	if err := json.Unmarshal(recSum.Body.Bytes(), &sumPayload); err != nil {
		t.Fatalf("decode /api/summary: %v", err)
	}
	if _, hasCurve := sumPayload["equity_curve"]; !hasCurve {
		t.Fatalf("expected equity_curve in /api/summary")
	}
	if _, hasRealized := sumPayload["realized_equity"]; !hasRealized {
		t.Fatalf("expected realized_equity in /api/summary")
	}
	if _, hasAudit := sumPayload["audit_summary"]; !hasAudit {
		t.Fatalf("expected audit_summary in /api/summary")
	}

	recScan := httptest.NewRecorder()
	srv.httpServer.Handler.ServeHTTP(recScan, httptest.NewRequest("GET", "/api/scanner", nil))
	if recScan.Code != http.StatusOK {
		t.Fatalf("expected 200 /api/scanner, got %d", recScan.Code)
	}
	var scanPayload map[string]any
	if err := json.Unmarshal(recScan.Body.Bytes(), &scanPayload); err != nil {
		t.Fatalf("decode /api/scanner: %v", err)
	}
	diag, ok := scanPayload["diagnostics"].(map[string]any)
	if !ok || int(diag["total_perp_usdt"].(float64)) != 280 || int(diag["age_rejected"].(float64)) != 25 || int(diag["slv2_eligible"].(float64)) != 42 {
		t.Fatalf("unexpected diagnostics in /api/scanner: %#v", scanPayload["diagnostics"])
	}
}

func TestWebSummaryRealizedEquityAndLedgerWinFilter(t *testing.T) {
	db, err := storage.OpenDB(":memory:")
	if err != nil {
		t.Fatalf("OpenDB: %v", err)
	}
	defer func() { _ = db.Close() }()
	repo := storage.NewRepository(db)

	ctx := context.Background()
	t0 := time.Date(2026, 11, 29, 1, 0, 0, 0, time.UTC)
	_ = repo.LogTradeForMode(ctx, "DRY_RUN", "WIN_1", "SOLUSDT", "SHORT", decimal.NewFromInt(1), decimal.NewFromInt(100), decimal.NewFromInt(95), decimal.NewFromInt(102), decimal.NewFromInt(94), decimal.NewFromFloat(5.0), "TRAILING_STOP", t0, t0.Add(15*time.Minute), 0.2, 5.0, 1, "SLV3_TREND2H_S")
	// Legacy/losing TRAILING_STOP row must NOT appear under WIN filter, but SHOULD appear under SL filter
	_ = repo.LogTradeForMode(ctx, "DRY_RUN", "LOSS_TRAIL_1", "XRPUSDT", "LONG", decimal.NewFromInt(10), decimal.NewFromInt(1), decimal.NewFromFloat(0.95), decimal.NewFromFloat(0.90), decimal.Zero, decimal.NewFromFloat(-1.5), "TRAILING_STOP", t0.Add(20*time.Minute), t0.Add(40*time.Minute), 1.5, 0.1, 2, "SLV2_CTA4H_L_100M")

	reader := &WebReader{db: db.RawConn(), leverage: 8.0, mode: "DRY_RUN"}
	winTrades, winTotal, err := reader.GetTradesPaginated(ctx, 1, 10, "WIN")
	if err != nil || winTotal != 1 || len(winTrades) != 1 || winTrades[0].ClientOrderID != "WIN_1" {
		t.Fatalf("expected WIN filter to exclude losing TRAILING_STOP, got total=%d rows=%+v err=%v", winTotal, winTrades, err)
	}
	slTrades, slTotal, err := reader.GetTradesPaginated(ctx, 1, 10, "SL")
	if err != nil || slTotal != 1 || len(slTrades) != 1 || slTrades[0].ClientOrderID != "LOSS_TRAIL_1" {
		t.Fatalf("expected SL filter to include losing TRAILING_STOP, got total=%d rows=%+v err=%v", slTotal, slTrades, err)
	}

	// Open position unrealized PnL must NOT distort equity_curve baseline
	dry := broker.NewDryRunBroker(decimal.NewFromFloat(103.5), broker.DryRunConfig{
		MaxSlots:        3,
		AccountLeverage: 8.0,
		EntryOrderType:  "MARKET",
		TakerFeeRate:    0.0,
		SlippageRate:    0.0,
	})
	defer dry.Close()
	okOpen, errOpen := dry.SubmitLimitEntry(model.OrderIntent{
		ClientOrderID: "OPEN_1",
		Symbol:        "BLESSUSDT",
		StrategyID:    "SLV3_TREND2H_S",
		Side:          model.SideShort,
		Qty:           decimal.NewFromInt(1),
		LimitPrice:    decimal.NewFromInt(100),
		SLPrice:       decimal.NewFromInt(102),
		ATRAtEntry:    decimal.NewFromInt(2),
		CreatedAt:     t0.Add(time.Hour),
	})
	if !okOpen || errOpen != nil {
		t.Fatalf("SubmitLimitEntry: %v", errOpen)
	}
	dry.OnRealtimeTick("BLESSUSDT", 90.0, 90.1, 90.0, 90.0, 1.0, false, t0.Add(65*time.Minute))

	srv, err := NewServer(ServerConfig{
		Port:   "0",
		Env:    "DRY-RUN",
		Broker: dry,
		Reader: reader,
	})
	if err != nil {
		t.Fatalf("NewServer: %v", err)
	}
	rec := httptest.NewRecorder()
	srv.httpServer.Handler.ServeHTTP(rec, httptest.NewRequest("GET", "/api/summary", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200 /api/summary, got %d", rec.Code)
	}
	var payload map[string]any
	if err := json.Unmarshal(rec.Body.Bytes(), &payload); err != nil {
		t.Fatalf("decode /api/summary: %v", err)
	}
	if math.Abs(payload["realized_equity"].(float64)-103.5) > 1e-6 {
		t.Fatalf("expected realized_equity=103.5 unaffected by +10 unrealized PnL, got %v", payload["realized_equity"])
	}
	if math.Abs(payload["equity"].(float64)-113.5) > 1e-6 {
		t.Fatalf("expected effective equity=113.5, got %v", payload["equity"])
	}
	curveList, okC := payload["equity_curve"].([]any)
	if !okC || len(curveList) != 3 {
		t.Fatalf("expected 3 equity_curve points, got %+v", payload["equity_curve"])
	}
	pt0 := curveList[0].(map[string]any)
	if math.Abs(pt0["equity"].(float64)-100.0) > 1e-6 {
		t.Fatalf("expected closed-trade baseline equity=100.0 (unaffected by open unrealized PnL), got %v", pt0["equity"])
	}
}

func TestWeb_SignalAllowlist_OutcomeFilters_Tier3Trailing_AndDynamicRateLimit(t *testing.T) {
	db, err := storage.OpenDB(":memory:")
	if err != nil {
		t.Fatalf("OpenDB: %v", err)
	}
	defer func() { _ = db.Close() }()
	repo := storage.NewRepository(db)
	ctx := context.Background()
	t0 := time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC)

	// 1. Signal allowlist & EXECUTED parity: active SLV2/SLV3 included, legacy excluded
	_, _ = repo.LogSignalAudit(ctx, t0, "ETHUSDT", "LONG", 2500, 2400, 2450, 50, 0.30, 0, 0.0001, 0.02, 200, 8.2, 2500, 2350, 0, "EXECUTED", "SIGNAL_APPROVED", "", "SLV2_CTA4H_L_100M")
	_, _ = repo.LogSignalAudit(ctx, t0, "SOLUSDT", "SHORT", 150, 160, 155, 3, 0.28, 0, -0.0001, 0.03, 80, 7.5, 150, 158, 0, "REJECT", "SLV3_LOW_ER20", "", "SLV3_TREND2H_S")
	_, _ = repo.LogSignalAudit(ctx, t0, "DOGEUSDT", "LONG", 0.2, 0.19, 0.195, 0.01, 0.20, 0, 0.0, 0.05, 50, 1.0, 0.2, 0.19, 0.22, "REJECT", "LEGACY_FILTER", "", "OLD_LEGACY_V1")

	reader := &WebReader{db: db.RawConn(), leverage: 8.0, mode: "DRY_RUN"}
	sigs, totalSigs, err := reader.GetSignalsPaginated(ctx, 1, 20, "ALL", "ALL")
	if err != nil || totalSigs != 2 || len(sigs) != 2 {
		t.Fatalf("expected only 2 allowlisted signals (legacy excluded), got total=%d len=%d err=%v", totalSigs, len(sigs), err)
	}
	sigSum, err := reader.GetSignalAuditSummary(ctx)
	if err != nil || sigSum.TotalEvaluated != 2 || sigSum.TotalApproved != 1 || sigSum.TotalRejected != 1 {
		t.Fatalf("expected signal summary eval=2 appr=1 rej=1, got %+v err=%v", sigSum, err)
	}

	// 2. TIME_STOP_MAX_HOLDING & OFFLINE_CLOSED filtered by PnL sign
	_ = repo.LogTradeForMode(ctx, "DRY_RUN", "TS_WIN", "ETHUSDT", "LONG", decimal.NewFromInt(1), decimal.NewFromInt(2000), decimal.NewFromInt(2100), decimal.NewFromInt(1900), decimal.Zero, decimal.NewFromFloat(100), "TIME_STOP_MAX_HOLDING", t0, t0.Add(time.Hour), 0.5, 5.0, 1, "SLV2_CTA4H_L_100M")
	_ = repo.LogTradeForMode(ctx, "DRY_RUN", "OFF_LOSS", "SOLUSDT", "SHORT", decimal.NewFromInt(1), decimal.NewFromInt(150), decimal.NewFromInt(155), decimal.NewFromInt(160), decimal.Zero, decimal.NewFromFloat(-5), "OFFLINE_CLOSED", t0, t0.Add(time.Hour), 3.3, 0.1, 2, "SLV3_TREND2H_S")

	wins, winTot, err := reader.GetTradesPaginated(ctx, 1, 10, "WIN")
	if err != nil || winTot != 1 || wins[0].ClientOrderID != "TS_WIN" {
		t.Fatalf("expected WIN filter to capture positive TIME_STOP_MAX_HOLDING, got tot=%d rows=%+v err=%v", winTot, wins, err)
	}
	losses, lossTot, err := reader.GetTradesPaginated(ctx, 1, 10, "LOSS")
	if err != nil || lossTot != 1 || losses[0].ClientOrderID != "OFF_LOSS" {
		t.Fatalf("expected LOSS filter to capture negative OFFLINE_CLOSED, got tot=%d rows=%+v err=%v", lossTot, losses, err)
	}

	// 3. handleAIPositionHealth uses ProtectionTier >= 3 + btc_4h_regime; handleAIExecutiveSummary includes strategy_stats;
	// dynamic rate limiter reports configured RPM.
	srv, err := NewServer(ServerConfig{
		Port:     "0",
		Env:      "DRY-RUN",
		MaxSlots: 6,
		Reader:   reader,
		Broker:   &mockBroker{},
		GetTelemetryFn: func() *TelemetryDTO {
			return &TelemetryDTO{MacroRegime: "BULL", SLV2Enabled: true, SLV3Enabled: true}
		},
	})
	if err != nil {
		t.Fatalf("NewServer: %v", err)
	}

	// Verify static UI contains updated cache version v32 without /index.html precache, plus S5A & SLV5/SLV6/SLV7 UI wiring
	swRec := httptest.NewRecorder()
	srv.httpServer.Handler.ServeHTTP(swRec, httptest.NewRequest("GET", "/sw.js", nil))
	if swRec.Code != http.StatusOK || !strings.Contains(swRec.Body.String(), "trml-webtui-v32") || strings.Contains(swRec.Body.String(), "'/index.html'") {
		t.Fatalf("unexpected sw.js response: code=%d body=%s", swRec.Code, swRec.Body.String())
	}
	indexRec := httptest.NewRecorder()
	srv.httpServer.Handler.ServeHTTP(indexRec, httptest.NewRequest("GET", "/", nil))
	if indexRec.Code != http.StatusOK ||
		!strings.Contains(indexRec.Body.String(), `data-scan-pod="SLV6"`) ||
		!strings.Contains(indexRec.Body.String(), `data-scan-pod="SLV7"`) ||
		!strings.Contains(indexRec.Body.String(), `value="SLV6_H8TREND_L"`) ||
		!strings.Contains(indexRec.Body.String(), `value="SLV7_IDIO8H_S"`) ||
		!strings.Contains(indexRec.Body.String(), `/app.js?v=32`) ||
		!strings.Contains(indexRec.Body.String(), `/style.css?v=32`) {
		t.Fatalf("expected SLV6/SLV7 filter, strategy option, and v32 cache busting in index.html, code=%d", indexRec.Code)
	}
	appRec := httptest.NewRecorder()
	srv.httpServer.Handler.ServeHTTP(appRec, httptest.NewRequest("GET", "/app.js", nil))
	appJS := appRec.Body.String()
	if appRec.Code != http.StatusOK ||
		!strings.Contains(appJS, "SLV5_PULLBACK1H_S") ||
		!strings.Contains(appJS, "SLV6_H8TREND_L") ||
		!strings.Contains(appJS, "SLV7_IDIO8H_S") ||
		!strings.Contains(appJS, "slv6_eligible") ||
		!strings.Contains(appJS, "slv7_eligible") ||
		!strings.Contains(appJS, "H8_DONCH10_EXIT") ||
		!strings.Contains(appJS, "H8_EMA50_EXIT") ||
		!strings.Contains(appJS, "IDIO8H_RATIO_DONCH10_EXIT") ||
		!strings.Contains(appJS, "IDIO8H_RATIO_EMA50_EXIT") ||
		!strings.Contains(appJS, "IDIO8H_USD_EMA50_EXIT") ||
		!strings.Contains(appJS, "seg-bo") ||
		!strings.Contains(appJS, "isDecisionApproved") ||
		!strings.Contains(appJS, "EMA50 (1H)") ||
		!strings.Contains(appJS, "ER20 (8H) / SCORE") ||
		!strings.Contains(appJS, "ER20 (8H R) / SCORE") {
		t.Fatalf("expected SLV5/SLV6/SLV7 metadata, diagnostics, H8/IDIO8H exit tags, seg-bo, EXECUTED decision helper, and EMA50/ER20 labels in app.js, code=%d", appRec.Code)
	}
}

func TestWebReader_ModeSignalIsolation_OutcomeAndFilterEdgeCases(t *testing.T) {
	db, err := storage.OpenDB(":memory:")
	if err != nil {
		t.Fatalf("OpenDB: %v", err)
	}
	defer func() { _ = db.Close() }()
	repo := storage.NewRepository(db)
	ctx := context.Background()
	t0 := time.Date(2026, 12, 4, 21, 0, 0, 0, time.UTC)

	// 1. Seed legacy (''), DRY_RUN, and LIVE signals
	_, _ = repo.LogSignalAudit(ctx, t0.Add(-time.Hour), "ETHUSDT", "LONG", 2500, 2400, 2450, 50, 0.3, 0, 0.0001, 0.02, 200, 8.2, 2500, 2400, 0, "APPROVE", "SIGNAL_APPROVED", "", "SLV2_CTA4H_L_100M")
	_, _ = repo.LogSignalAuditForMode(ctx, "DRY_RUN", t0, "PUMPUSDT", "SHORT", 0.00247, 0.0028, 0.00255, 0.0001, 0.3, 0, 0.0001, 0.03, 50, 0.9, 0.00247, 0.002615, 0, "APPROVE", "SIGNAL_APPROVED", "", "SLV5_PULLBACK1H_S")
	_, _ = repo.LogSignalAuditForMode(ctx, "LIVE", t0, "BTCUSDT", "LONG", 90000, 85000, 88000, 1000, 0.4, 0, 0.0001, 0.01, 1000, 9.5, 90000, 87000, 0, "REJECT", "SPREAD_EXCEEDED", "", "SLV2_CTA4H_L_100M")

	liveReader := &WebReader{db: db.RawConn(), leverage: 8.0, mode: "LIVE"}
	liveSigs, liveTot, err := liveReader.GetSignalsPaginated(ctx, 1, 20, "all", "all")
	if err != nil || liveTot != 1 || len(liveSigs) != 1 || liveSigs[0].Symbol != "BTCUSDT" {
		t.Fatalf("expected LIVE reader to see ONLY LIVE signals with lowercase 'all', got tot=%d sigs=%+v err=%v", liveTot, liveSigs, err)
	}
	liveSum, err := liveReader.GetSignalAuditSummary(ctx)
	if err != nil || liveSum.TotalEvaluated != 1 || liveSum.TotalRejected != 1 || liveSum.TotalApproved != 0 {
		t.Fatalf("expected LIVE signal summary strictly isolated, got %+v err=%v", liveSum, err)
	}

	dryReader := &WebReader{db: db.RawConn(), leverage: 8.0, mode: "DRY_RUN"}
	drySigs, dryTot, err := dryReader.GetSignalsPaginated(ctx, 1, 20, "APPROVE", "ALL", "SLV5_PULLBACK1H_S")
	if err != nil || dryTot != 1 || len(drySigs) != 1 || drySigs[0].Symbol != "PUMPUSDT" {
		t.Fatalf("expected DRY_RUN reader to see PUMPUSDT SLV5 signal, got tot=%d sigs=%+v err=%v", dryTot, drySigs, err)
	}
	drySum, err := dryReader.GetSignalAuditSummary(ctx)
	if err != nil || drySum.TotalEvaluated != 2 || drySum.TotalApproved != 2 || drySum.TotalRejected != 0 {
		t.Fatalf("expected DRY_RUN summary to include legacy+DRY_RUN and exclude LIVE, got %+v err=%v", drySum, err)
	}

	// 2. Small losses (-$0.03) on TRAILING_STOP / MANUAL_CLOSE must count as LOSS (not Break-Even), while real BREAK_EVEN stays BE.
	_ = repo.LogTradeForMode(ctx, "DRY_RUN", "SLV5_SMALL_LOSS", "PUMPUSDT", "SHORT", decimal.NewFromInt(100), decimal.NewFromFloat(0.0025), decimal.NewFromFloat(0.0025003), decimal.NewFromFloat(0.0026), decimal.Zero, decimal.NewFromFloat(-0.03), "TRAILING_STOP", t0, t0.Add(time.Hour), 0.1, 0.2, 1, "SLV5_PULLBACK1H_S")
	_ = repo.LogTradeForMode(ctx, "DRY_RUN", "MANUAL_LOSS", "ADAUSDT", "LONG", decimal.NewFromInt(10), decimal.NewFromFloat(0.5), decimal.NewFromFloat(0.49), decimal.NewFromFloat(0.48), decimal.Zero, decimal.NewFromFloat(-0.10), "MANUAL_CLOSE", t0, t0.Add(time.Hour), 2.0, 0.0, 2, "SLV2_CTA4H_L_100M")
	_ = repo.LogTradeForMode(ctx, "DRY_RUN", "EMERG_WIN", "SOLUSDT", "SHORT", decimal.NewFromInt(1), decimal.NewFromFloat(100), decimal.NewFromFloat(99), decimal.NewFromFloat(105), decimal.Zero, decimal.NewFromFloat(0.90), "EMERGENCY_CLOSE_SL_PLACEMENT_FAIL", t0, t0.Add(30*time.Minute), 0.1, 1.0, 3, "SLV3_TREND2H_S")
	_ = repo.LogTradeForMode(ctx, "DRY_RUN", "REAL_BE", "XRPUSDT", "LONG", decimal.NewFromInt(10), decimal.NewFromFloat(1.0), decimal.NewFromFloat(1.0), decimal.NewFromFloat(0.95), decimal.Zero, decimal.NewFromFloat(-0.02), "BREAK_EVEN", t0, t0.Add(time.Hour), 0.1, 0.8, 4, "SLV2_CTA4H_L_100M")
	// Profitable STOP_LOSS setup (e.g., negative funding carry exceeded SL hit) + tiny profit TP1+SL + STALE_LOSS_EXIT
	_ = repo.LogTradeForMode(ctx, "DRY_RUN", "SLV4_CARRY_SL_PROFIT", "DOGEUSDT", "LONG", decimal.NewFromInt(100), decimal.NewFromFloat(0.10), decimal.NewFromFloat(0.098), decimal.NewFromFloat(0.098), decimal.Zero, decimal.NewFromFloat(1.25), "STOP_LOSS", t0, t0.Add(4*time.Hour), 2.0, 1.0, 5, "SLV4_CARRY4H_L")
	_ = repo.LogTradeForMode(ctx, "DRY_RUN", "TINY_TP1_PART1", "LINKUSDT", "LONG", decimal.NewFromInt(1), decimal.NewFromFloat(10), decimal.NewFromFloat(10.5), decimal.NewFromFloat(9.5), decimal.Zero, decimal.NewFromFloat(0.25), "PARTIAL_TAKE_PROFIT", t0, t0.Add(time.Hour), 0.2, 2.0, 6, "SLV2_CTA4H_L_100M")
	_ = repo.LogTradeForMode(ctx, "DRY_RUN", "TINY_TP1_SL", "LINKUSDT", "LONG", decimal.NewFromInt(1), decimal.NewFromFloat(10), decimal.NewFromFloat(9.75), decimal.NewFromFloat(9.5), decimal.Zero, decimal.NewFromFloat(-0.247), "STOP_LOSS", t0, t0.Add(2*time.Hour), 1.5, 2.0, 6, "SLV2_CTA4H_L_100M")
	_ = repo.LogTradeForMode(ctx, "DRY_RUN", "STALE_LOSS_ROW", "AVAXUSDT", "SHORT", decimal.NewFromInt(1), decimal.NewFromFloat(20), decimal.NewFromFloat(20.5), decimal.NewFromFloat(21), decimal.Zero, decimal.NewFromFloat(-0.50), "STALE_LOSS_EXIT", t0, t0.Add(2*time.Hour), 2.5, 0.1, 7, "SLV5_PULLBACK1H_S")

	stats, err := dryReader.GetOverallStats(ctx)
	if err != nil {
		t.Fatalf("GetOverallStats failed: %v", err)
	}
	if stats.WinsCount != 3 || stats.LossesCount != 3 || stats.BreakEvenCount != 1 {
		t.Fatalf("expected 3W (incl. carry+tiny TP1)/3L/1B, got %+v", stats)
	}
	wins, winTot, _ := dryReader.GetTradesPaginated(ctx, 1, 10, "win")
	if winTot != 2 {
		t.Fatalf("expected status=win to return EMERG_WIN + TINY_TP1_PART1 (2 rows), got tot=%d rows=%+v", winTot, wins)
	}
	losses, lossTot, _ := dryReader.GetTradesPaginated(ctx, 1, 10, "loss")
	if lossTot != 5 {
		t.Fatalf("expected status=loss to include STALE_LOSS_EXIT + STOP_LOSS rows (5 rows), got tot=%d rows=%+v", lossTot, losses)
	}
	allTrades, allTot, _ := dryReader.GetTradesPaginated(ctx, 1, 10, "all")
	if allTot != 8 || len(allTrades) != 8 {
		t.Fatalf("expected lowercase status=all to return all 8 trades, got tot=%d", allTot)
	}
}

func TestSecurity_DockerBridgeProxyHeadersAndValidPINNotLockedOut(t *testing.T) {
	db, cleanup := setupTestDB(t)
	defer cleanup()

	reader := &WebReader{db: db, leverage: 8.0}
	server, err := NewServer(ServerConfig{
		Port:              ":2020",
		Env:               "DRY-RUN",
		Reader:            reader,
		Broker:            &mockBroker{},
		DashboardPIN:      "123456",
		TrustProxyHeaders: true,
	})
	if err != nil {
		t.Fatalf("failed create server: %v", err)
	}

	// 1. Docker bridge proxy peer (172.18.0.1) forwards real client IP; 5 bad guesses lock out attacker only
	bridgePeer := "172.18.0.1:44444"
	for i := 0; i < 5; i++ {
		req := httptest.NewRequest("POST", "/api/auth/verify", strings.NewReader(`{"pin":"000000"}`))
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("CF-Connecting-IP", "198.51.100.10")
		req.RemoteAddr = bridgePeer
		rec := httptest.NewRecorder()
		server.httpServer.Handler.ServeHTTP(rec, req)
		expectedCode := http.StatusUnauthorized
		if i == 4 {
			expectedCode = http.StatusTooManyRequests
		}
		if rec.Code != expectedCode {
			t.Fatalf("attempt %d expected %d, got %d", i+1, expectedCode, rec.Code)
		}
	}

	// Different real client behind the same Docker bridge proxy is NOT locked out
	otherClient := httptest.NewRequest("POST", "/api/auth/verify", strings.NewReader(`{"pin":"123456"}`))
	otherClient.Header.Set("Content-Type", "application/json")
	otherClient.Header.Set("CF-Connecting-IP", "198.51.100.20")
	otherClient.RemoteAddr = bridgePeer
	recOther := httptest.NewRecorder()
	server.httpServer.Handler.ServeHTTP(recOther, otherClient)
	if recOther.Code != http.StatusOK {
		t.Fatalf("expected distinct proxied client 200 OK, got %d", recOther.Code)
	}

	// 2. Public peer spoofing CF-Connecting-IP STILL cannot bypass lockout even when TrustProxyHeaders=true
	publicAttacker := "203.0.113.55:51000"
	for i := 0; i < 5; i++ {
		req := httptest.NewRequest("POST", "/api/auth/verify", strings.NewReader(`{"pin":"000000"}`))
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("CF-Connecting-IP", fmt.Sprintf("198.51.100.%d", 100+i))
		req.RemoteAddr = publicAttacker
		rec := httptest.NewRecorder()
		server.httpServer.Handler.ServeHTTP(rec, req)
		if i == 4 && rec.Code != http.StatusTooManyRequests {
			t.Fatalf("expected 429 on public peer spoofing headers, got %d", rec.Code)
		}
	}

	// 3. Locked out attacker IP 198.51.100.10 MUST remain blocked (429) even if valid PIN is sent during lockout,
	// while another unlocked IP (198.51.100.11) with valid PIN still succeeds (200).
	reqLock := httptest.NewRequest("POST", "/api/auth/verify", strings.NewReader(`{"pin":"000000"}`))
	reqLock.Header.Set("Content-Type", "application/json")
	reqLock.Header.Set("CF-Connecting-IP", "198.51.100.10")
	reqLock.RemoteAddr = bridgePeer
	recLock := httptest.NewRecorder()
	server.httpServer.Handler.ServeHTTP(recLock, reqLock)
	if recLock.Code != http.StatusTooManyRequests {
		t.Fatalf("expected locked out attacker IP to stay 429, got %d", recLock.Code)
	}

	reqWrongHeader := httptest.NewRequest("GET", "/api/summary", nil)
	reqWrongHeader.Header.Set("X-TRML-PIN", "999999")
	reqWrongHeader.Header.Set("CF-Connecting-IP", "198.51.100.10")
	reqWrongHeader.RemoteAddr = bridgePeer
	recWrong := httptest.NewRecorder()
	server.httpServer.Handler.ServeHTTP(recWrong, reqWrongHeader)
	if recWrong.Code != http.StatusTooManyRequests {
		t.Fatalf("expected wrong header PIN on locked IP to get 429, got %d", recWrong.Code)
	}

	reqValidOnLockedIP := httptest.NewRequest("GET", "/api/summary", nil)
	reqValidOnLockedIP.Header.Set("X-TRML-PIN", "123456")
	reqValidOnLockedIP.Header.Set("CF-Connecting-IP", "198.51.100.10")
	reqValidOnLockedIP.RemoteAddr = bridgePeer
	recLockedValid := httptest.NewRecorder()
	server.httpServer.Handler.ServeHTTP(recLockedValid, reqValidOnLockedIP)
	if recLockedValid.Code != http.StatusTooManyRequests {
		t.Fatalf("expected valid header PIN on locked IP to still get 429 during lockout, got %d", recLockedValid.Code)
	}

	reqValidOwner := httptest.NewRequest("GET", "/api/summary", nil)
	reqValidOwner.Header.Set("X-TRML-PIN", "123456")
	reqValidOwner.Header.Set("CF-Connecting-IP", "198.51.100.11")
	reqValidOwner.RemoteAddr = bridgePeer
	recOwner := httptest.NewRecorder()
	server.httpServer.Handler.ServeHTTP(recOwner, reqValidOwner)
	if recOwner.Code != http.StatusOK {
		t.Fatalf("expected valid owner PIN on unlocked IP to succeed (200), got %d", recOwner.Code)
	}
}

func TestWebServer_HealthCheckDegraded503(t *testing.T) {
	var healthy atomic.Bool
	healthy.Store(true)
	srv, err := NewServer(ServerConfig{
		Port: "0",
		HealthCheckFn: func() (bool, string) {
			if !healthy.Load() {
				return false, "cycle_stalled"
			}
			return true, ""
		},
	})
	if err != nil {
		t.Fatalf("NewServer failed: %v", err)
	}

	reqOK := httptest.NewRequest("GET", "/health", nil)
	recOK := httptest.NewRecorder()
	srv.httpServer.Handler.ServeHTTP(recOK, reqOK)
	if recOK.Code != http.StatusOK {
		t.Fatalf("expected /health 200 when healthy, got %d", recOK.Code)
	}

	healthy.Store(false)
	reqFail := httptest.NewRequest("GET", "/health", nil)
	recFail := httptest.NewRecorder()
	srv.httpServer.Handler.ServeHTTP(recFail, reqFail)
	if recFail.Code != http.StatusServiceUnavailable {
		t.Fatalf("expected /health 503 when degraded, got %d", recFail.Code)
	}
	if !strings.Contains(recFail.Body.String(), "cycle_stalled") {
		t.Fatalf("expected detail cycle_stalled in /health 503 body, got %s", recFail.Body.String())
	}
}

func TestWebReader_SLV6H8ExitFiltersAndActivePodExecMetaJSON(t *testing.T) {
	db, err := storage.OpenDB(":memory:")
	if err != nil {
		t.Fatalf("OpenDB: %v", err)
	}
	defer func() { _ = db.Close() }()
	repo := storage.NewRepository(db)
	ctx := context.Background()
	t0 := time.Date(2026, 12, 10, 0, 0, 0, 0, time.UTC)

	_ = repo.LogTradeForMode(ctx, "DRY_RUN", "SLV6_WIN_1", "AVAXUSDT", "LONG", decimal.NewFromInt(2), decimal.NewFromInt(20), decimal.NewFromInt(24), decimal.NewFromInt(18), decimal.Zero, decimal.NewFromFloat(8.0), "H8_DONCH10_EXIT", t0, t0.Add(24*time.Hour), 0.5, 22.0, 1, "SLV6_H8TREND_L")
	_ = repo.LogTradeForMode(ctx, "DRY_RUN", "SLV6_LOSS_1", "DOTUSDT", "LONG", decimal.NewFromInt(4), decimal.NewFromInt(10), decimal.NewFromFloat(9.5), decimal.NewFromInt(9), decimal.Zero, decimal.NewFromFloat(-2.0), "H8_EMA50_EXIT", t0.Add(time.Hour), t0.Add(16*time.Hour), 5.0, 1.0, 2, "SLV6_H8TREND_L")
	_ = repo.LogTradeForMode(ctx, "DRY_RUN", "SLV7_WIN_1", "DOGEUSDT", "SHORT", decimal.NewFromInt(10), decimal.NewFromInt(10), decimal.NewFromInt(8), decimal.NewFromInt(11), decimal.Zero, decimal.NewFromFloat(18.0), "IDIO8H_RATIO_DONCH10_EXIT", t0.Add(2*time.Hour), t0.Add(26*time.Hour), 1.0, 20.0, 3, "SLV7_IDIO8H_S")
	_ = repo.LogTradeForMode(ctx, "DRY_RUN", "SLV7_LOSS_1", "LINKUSDT", "SHORT", decimal.NewFromInt(2), decimal.NewFromInt(10), decimal.NewFromInt(11), decimal.NewFromInt(11), decimal.Zero, decimal.NewFromFloat(-2.0), "IDIO8H_USD_EMA50_EXIT", t0.Add(3*time.Hour), t0.Add(19*time.Hour), 10.0, 2.0, 4, "SLV7_IDIO8H_S")

	reader := &WebReader{db: db.RawConn(), leverage: 5.0, mode: "DRY_RUN"}
	wins, winTot, err := reader.GetTradesPaginated(ctx, 1, 10, "WIN")
	if err != nil || winTot != 2 || wins[0].ClientOrderID != "SLV7_WIN_1" || wins[1].ClientOrderID != "SLV6_WIN_1" {
		t.Fatalf("expected WIN filter to capture positive H8/IDIO8H exits, got tot=%d rows=%+v err=%v", winTot, wins, err)
	}
	losses, lossTot, err := reader.GetTradesPaginated(ctx, 1, 10, "LOSS")
	if err != nil || lossTot != 2 || losses[0].ClientOrderID != "SLV7_LOSS_1" || losses[1].ClientOrderID != "SLV6_LOSS_1" {
		t.Fatalf("expected LOSS filter to capture negative H8/IDIO8H exits, got tot=%d rows=%+v err=%v", lossTot, losses, err)
	}
	stats, err := reader.GetOverallStats(ctx)
	if err != nil || stats.TotalTrades != 4 || stats.WinsCount != 2 || stats.LossesCount != 2 {
		t.Fatalf("expected 4 trades (2W/2L) for SLV6/SLV7 exits, got %+v err=%v", stats, err)
	}

	srv, err := NewServer(ServerConfig{
		Port:   "0",
		Env:    "DRY-RUN",
		Broker: &mockBroker{},
		GetTelemetryFn: func() *TelemetryDTO {
			return &TelemetryDTO{
				SLV2Enabled: true,
				SLV3Enabled: true,
				SLV6Enabled: true,
				ActivePods: []ActivePodDTO{
					{
						ID:             "SLV2",
						Label:          "SLV2 CTA 4H LONG",
						Timeframe:      "4h",
						Side:           "LONG",
						Strategies:     []string{"SLV2_CTA4H_L_100M"},
						MaxSlots:       6,
						UsedSlots:      1,
						Universe:       35,
						EntryOrderType: "LIMIT",
						LimitTTL:       "4h",
						RiskPct:        1.0,
					},
					{
						ID:             "SLV6",
						Label:          "SLV6 TREND 8H LONG",
						Timeframe:      "8h",
						Side:           "LONG",
						Strategies:     []string{"SLV6_H8TREND_L"},
						MaxSlots:       2,
						UsedSlots:      0,
						Universe:       20,
						EntryOrderType: "MARKET",
						RiskPct:        0.5,
					},
				},
			}
		},
	})
	if err != nil {
		t.Fatalf("NewServer: %v", err)
	}
	rec := httptest.NewRecorder()
	srv.httpServer.Handler.ServeHTTP(rec, httptest.NewRequest("GET", "/api/summary", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200 /api/summary, got %d", rec.Code)
	}
	var sum struct {
		Telemetry TelemetryDTO `json:"telemetry"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &sum); err != nil {
		t.Fatalf("decode /api/summary: %v", err)
	}
	if len(sum.Telemetry.ActivePods) != 2 {
		t.Fatalf("expected 2 active pods, got %+v", sum.Telemetry.ActivePods)
	}
	if sum.Telemetry.ActivePods[0].EntryOrderType != "LIMIT" || sum.Telemetry.ActivePods[0].LimitTTL != "4h" || sum.Telemetry.ActivePods[0].RiskPct != 1.0 {
		t.Fatalf("unexpected SLV2 pod metadata: %+v", sum.Telemetry.ActivePods[0])
	}
	if sum.Telemetry.ActivePods[1].EntryOrderType != "MARKET" || sum.Telemetry.ActivePods[1].LimitTTL != "" || sum.Telemetry.ActivePods[1].RiskPct != 0.5 {
		t.Fatalf("unexpected SLV6 pod metadata: %+v", sum.Telemetry.ActivePods[1])
	}
}

func TestWebReader_Batch3ReadOnlyURIAndActorExitReasonFilters(t *testing.T) {
	ctx := context.Background()
	dbFile := t.TempDir() + "/ro_test.db"
	db, err := storage.OpenDB(dbFile)
	if err != nil {
		t.Fatalf("OpenDB: %v", err)
	}
	repo := storage.NewRepository(db)
	now := time.Now().UTC()
	seed := []struct {
		id     string
		reason string
		pnl    string
	}{
		{"E_FB_LOSS", "SL_IMMEDIATE_TRIGGER_FALLBACK", "-2.50"},
		{"E_3X_LOSS", "SL_PLACEMENT_FAILED_3X", "-3.00"},
		{"E_ORPH_WIN", "ORPHAN_CLOSE_POLICY", "4.00"},
		{"E_CLOSED_WIN", "CLOSED", "1.25"},
	}
	for i, s := range seed {
		pnl, _ := decimal.NewFromString(s.pnl)
		if err := repo.LogTradeRecord(ctx, storage.TradeLedgerRecord{
			Mode: "LIVE", ClientOrderID: s.id, Symbol: "SOLUSDT", Side: "LONG", StrategyID: "SLV2_CTA4H_L_100M",
			Qty: decimal.NewFromInt(1), EntryPrice: decimal.NewFromInt(100), ExitPrice: decimal.NewFromInt(101),
			SLPrice: decimal.NewFromInt(95), NetPnL: pnl, ExitReason: s.reason,
			OpenedAt: now.Add(-time.Duration(i+2) * time.Hour), ClosedAt: now.Add(-time.Duration(i+1) * time.Hour),
		}); err != nil {
			t.Fatalf("LogTradeRecord(%s): %v", s.id, err)
		}
	}
	_ = db.Close()

	reader, err := OpenReadOnlyReader(dbFile, 8.0, "LIVE")
	if err != nil {
		t.Fatalf("OpenReadOnlyReader: %v", err)
	}
	defer func() { _ = reader.Close() }()

	// Writes MUST fail on read-only file: URI connection.
	if _, err := reader.db.ExecContext(ctx, `DELETE FROM trade_ledger`); err == nil {
		t.Fatalf("expected OpenReadOnlyReader to reject write query with file:...?mode=ro")
	}

	wins, winTotal, err := reader.GetTradesPaginated(ctx, 1, 20, "TAKE_PROFIT")
	if err != nil || winTotal != 2 || len(wins) != 2 {
		t.Fatalf("expected 2 winning actor-reason trades, got total=%d len=%d err=%v", winTotal, len(wins), err)
	}
	losses, lossTotal, err := reader.GetTradesPaginated(ctx, 1, 20, "STOP_LOSS")
	if err != nil || lossTotal != 2 || len(losses) != 2 {
		t.Fatalf("expected 2 losing actor-reason trades, got total=%d len=%d err=%v", lossTotal, len(losses), err)
	}
}

func TestBatch4_ReadOnlyURISpecialCharsAndNullSignalFunding(t *testing.T) {
	ctx := context.Background()
	specialDir := t.TempDir() + "/trml#prod%20dir"
	dbFile := specialDir + "/test.db"
	db, err := storage.OpenDB(dbFile)
	if err != nil {
		t.Fatalf("OpenDB(%s): %v", dbFile, err)
	}
	_ = db.Close()
	rawConn, err := sql.Open("sqlite", dbFile)
	if err != nil {
		t.Fatalf("open raw db: %v", err)
	}
	_, err = rawConn.ExecContext(ctx, `
		DROP TABLE signal_audit_log;
		CREATE TABLE signal_audit_log (
			id INTEGER PRIMARY KEY AUTOINCREMENT,
			mode TEXT NOT NULL DEFAULT '',
			candle_open_time_utc TEXT NOT NULL,
			symbol TEXT NOT NULL,
			side TEXT NOT NULL,
			strategy_id TEXT NOT NULL DEFAULT 'UNKNOWN',
			close_price REAL NOT NULL,
			ema200 REAL NOT NULL,
			session_vwap REAL NOT NULL,
			atr14 REAL NOT NULL,
			bar_delta_zscore REAL NOT NULL,
			oi_delta_pct REAL NOT NULL,
			funding_rate REAL,
			spread_pct REAL,
			rvol REAL NOT NULL,
			impulse_atr_mult REAL NOT NULL,
			limit_price REAL NOT NULL DEFAULT 0.0,
			sl_price REAL NOT NULL DEFAULT 0.0,
			tp_price REAL NOT NULL DEFAULT 0.0,
			decision TEXT NOT NULL,
			reject_reason_code TEXT NOT NULL,
			reject_sub_reason TEXT NOT NULL,
			created_at_utc TEXT NOT NULL
		);
		INSERT INTO signal_audit_log (
			mode, candle_open_time_utc, symbol, side, strategy_id, close_price, ema200, session_vwap,
			atr14, bar_delta_zscore, oi_delta_pct, funding_rate, spread_pct, rvol, impulse_atr_mult,
			limit_price, sl_price, tp_price, decision, reject_reason_code, reject_sub_reason, created_at_utc
		) VALUES (
			'LIVE', '2026-12-01T00:00:00Z', 'SOLUSDT', 'LONG', 'SLV2_CTA4H_L_100M', 100, 99, 100,
			1, 0, 0, NULL, NULL, 0, 0,
			0, 0, 0, 'REJECT', 'STALE_FUNDING_FEED', '', '2026-12-01T00:00:01Z'
		);
	`)
	_ = rawConn.Close()
	if err != nil {
		t.Fatalf("seed NULL funding_rate row: %v", err)
	}

	// 1. Plain path with '#' and '%' opens read-only and rejects writes.
	r1, err := OpenReadOnlyReader(dbFile, 8.0, "LIVE")
	if err != nil {
		t.Fatalf("OpenReadOnlyReader(special path): %v", err)
	}
	defer func() { _ = r1.Close() }()
	if _, err := r1.db.ExecContext(ctx, `DELETE FROM signal_audit_log`); err == nil {
		t.Fatalf("expected special-char DB path to stay read-only")
	}
	sigs, total, err := r1.GetSignalsPaginated(ctx, 1, 10, "", "", "")
	if err != nil || total != 1 || len(sigs) != 1 || sigs[0].FundingRate != 0 {
		t.Fatalf("expected NULL funding_rate to scan as 0, got total=%d len=%d sigs=%+v err=%v", total, len(sigs), sigs, err)
	}

	// 2. Existing file: URI with ?mode=rw is forcibly downgraded to mode=ro.
	rwURI := (&url.URL{Scheme: "file", Path: filepath.ToSlash(dbFile), RawQuery: "mode=rw"}).String()
	r2, err := OpenReadOnlyReader(rwURI, 8.0, "LIVE")
	if err != nil {
		t.Fatalf("OpenReadOnlyReader(%s): %v", rwURI, err)
	}
	defer func() { _ = r2.Close() }()
	if _, tot2, qErr := r2.GetSignalsPaginated(ctx, 1, 10, "", "", ""); qErr != nil || tot2 != 1 {
		t.Fatalf("expected SELECT on downgraded rw URI to return 1 row, got tot=%d err=%v", tot2, qErr)
	}
	if _, wErr := r2.db.ExecContext(ctx, `DELETE FROM signal_audit_log`); wErr == nil {
		t.Fatalf("expected file:...?mode=rw downgraded to read-only")
	}

	// 3. writeJSON on NaN returns HTTP 500 with valid JSON error instead of truncated HTTP 200.
	rec := httptest.NewRecorder()
	writeJSON(rec, http.StatusOK, map[string]float64{"funding_rate": math.NaN()})
	if rec.Code != http.StatusInternalServerError {
		t.Fatalf("expected HTTP 500 for NaN JSON payload, got %d body=%q", rec.Code, rec.Body.String())
	}
	var errResp map[string]string
	if err := json.Unmarshal(rec.Body.Bytes(), &errResp); err != nil || errResp["error"] == "" {
		t.Fatalf("expected valid JSON error body, got %q err=%v", rec.Body.String(), err)
	}
}

func TestOpenReadOnlyReader_RelativePaths(t *testing.T) {
	ctx := context.Background()
	tmpDir := t.TempDir()
	t.Chdir(tmpDir)

	now := time.Now().UTC()
	seedDB := func(relPath string) {
		t.Helper()
		db, err := storage.OpenDB(relPath)
		if err != nil {
			t.Fatalf("OpenDB(%s): %v", relPath, err)
		}
		repo := storage.NewRepository(db)
		if err := repo.LogTradeRecord(ctx, storage.TradeLedgerRecord{
			ClientOrderID: "rel-1",
			Mode:          "DRY_RUN",
			Symbol:        "SOLUSDT",
			Side:          "LONG",
			StrategyID:    "SLV2_CTA4H_L_100M",
			Qty:           decimal.NewFromInt(1),
			EntryPrice:    decimal.NewFromInt(100),
			ExitPrice:     decimal.NewFromInt(105),
			SLPrice:       decimal.NewFromInt(95),
			NetPnL:        decimal.NewFromInt(5),
			ExitReason:    "TAKE_PROFIT",
			OpenedAt:      now.Add(-2 * time.Hour),
			ClosedAt:      now.Add(-1 * time.Hour),
		}); err != nil {
			_ = db.Close()
			t.Fatalf("LogTradeRecord(%s): %v", relPath, err)
		}
		_ = db.Close()
	}

	seedDB("./data/trml.db")
	seedDB("./trml#rel%20dir/test.db")

	cases := []struct {
		name string
		path string
	}{
		{name: "dot_slash_relative", path: "./data/trml.db"},
		{name: "plain_relative", path: "data/trml.db"},
		{name: "relative_special_chars", path: "./trml#rel%20dir/test.db"},
		{name: "relative_file_uri_rw", path: "file:./data/trml.db?mode=rw"},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			reader, err := OpenReadOnlyReader(tc.path, 8.0, "DRY_RUN")
			if err != nil {
				t.Fatalf("OpenReadOnlyReader(%q): %v", tc.path, err)
			}
			defer func() { _ = reader.Close() }()

			stats, err := reader.GetOverallStats(ctx)
			if err != nil || stats.TotalTrades != 1 {
				t.Fatalf("GetOverallStats(%q): stats=%+v err=%v", tc.path, stats, err)
			}
			curve, err := reader.GetEquityCurve(ctx, 205.0, 50)
			if err != nil || len(curve) != 2 {
				t.Fatalf("GetEquityCurve(%q): len=%d err=%v", tc.path, len(curve), err)
			}
			if _, err := reader.db.ExecContext(ctx, `DELETE FROM trade_ledger`); err == nil {
				t.Fatalf("expected OpenReadOnlyReader(%q) to reject write query", tc.path)
			}
		})
	}
}
