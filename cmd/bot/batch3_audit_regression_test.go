package main

import (
	"context"
	"database/sql"
	"encoding/json"
	"math"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"trml/internal/broker"
	"trml/internal/config"
	"trml/internal/exchange"
	"trml/internal/model"
	"trml/internal/strategy"
)

func TestBatch3_FormatCompactDuration(t *testing.T) {
	cases := map[time.Duration]string{
		0:                            "",
		10 * time.Second:             "10s",
		30 * time.Second:             "30s",
		90 * time.Second:             "1m30s",
		2 * time.Hour:                "2h",
		4*time.Hour + 30*time.Minute: "4h30m",
		504 * time.Hour:              "504h",
		time.Hour + 2*time.Minute + 3*time.Second: "1h2m3s",
	}
	for d, want := range cases {
		if got := formatCompactDuration(d); got != want {
			t.Errorf("formatCompactDuration(%v) = %q, want %q", d, got, want)
		}
	}
}

func TestBatch3_BuildDuoSnapshotNaNFundingFailsClosed(t *testing.T) {
	eng := &BotEngine{}
	now := time.Date(2026, 12, 1, 8, 0, 0, 0, time.UTC)
	qw := duoQuoteWindow{
		bookMap:          map[string]model.BookQuote{"SOLUSDT": {BestBid: 99.9, BestAsk: 100.1}},
		premMap:          map[string]exchange.PremiumIndexQuote{"SOLUSDT": {MarkPrice: 100.0, LastFundingRate: math.NaN()}},
		bookFetchedAt:    now,
		fundingFetchedAt: now,
	}
	snap := eng.buildDuoSymbolSnapshot("SOLUSDT", now, 0, map[string]model.ExchangeFilter{}, qw, strategy.StrategyIDSLV7Idio8hShort)
	if !math.IsNaN(snap.FundingRate) {
		t.Fatalf("expected NaN FundingRate, got %v", snap.FundingRate)
	}
	if !snap.FundingUpdatedAt.IsZero() {
		t.Fatalf("expected zero FundingUpdatedAt so funding-gated sleeves fail closed, got %v", snap.FundingUpdatedAt)
	}
	if snap.MarkPriceUpdatedAt.IsZero() {
		t.Fatalf("expected MarkPriceUpdatedAt preserved when MarkPrice > 0")
	}
}

func TestBatch3_RefreshDuoQuotesMonotonicTimestamps(t *testing.T) {
	eng := &BotEngine{}
	tNew := time.Date(2026, 12, 1, 8, 0, 10, 0, time.UTC)
	tOld := tNew.Add(-5 * time.Second)
	qw := duoQuoteWindow{
		bookMap:          map[string]model.BookQuote{"SOLUSDT": {BestBid: 100.0, BestAsk: 100.1}},
		premMap:          map[string]exchange.PremiumIndexQuote{"SOLUSDT": {MarkPrice: 100.05, LastFundingRate: 0.0001}},
		bookFetchedAt:    tNew,
		fundingFetchedAt: tNew,
	}
	staleRefresh := func(context.Context) (map[string]model.BookQuote, map[string]exchange.PremiumIndexQuote, time.Time, time.Time) {
		return map[string]model.BookQuote{"SOLUSDT": {BestBid: 90.0, BestAsk: 90.1}},
			map[string]exchange.PremiumIndexQuote{"SOLUSDT": {MarkPrice: 90.05, LastFundingRate: 0.0002}},
			tOld, tOld
	}
	eng.refreshDuoQuotes(context.Background(), map[string]model.ExchangeFilter{}, map[string]float64{}, &qw, staleRefresh)
	if !qw.bookFetchedAt.Equal(tNew) || qw.bookMap["SOLUSDT"].BestBid != 100.0 {
		t.Fatalf("expected stale book refresh ignored, got at=%v bid=%v", qw.bookFetchedAt, qw.bookMap["SOLUSDT"].BestBid)
	}
	if !qw.fundingFetchedAt.Equal(tNew) || qw.premMap["SOLUSDT"].MarkPrice != 100.05 {
		t.Fatalf("expected stale prem refresh ignored, got at=%v mark=%v", qw.fundingFetchedAt, qw.premMap["SOLUSDT"].MarkPrice)
	}
}

func TestBatch3_LivePass2NewlyApprovedSymbolGetsVerified(t *testing.T) {
	eng, db, barEnd, filters, volMap, bookMap, premMap, fetchFn := makeSLV2TestEngine(t, 2000.0)
	defer func() { _ = db.Close() }()

	// Route live verification REST calls to a mock server that returns valid One-Way/margin/leverage/positionRisk responses.
	var verifiedSOL atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/fapi/v1/positionSide/dual":
			_, _ = w.Write([]byte(`{"dualSidePosition":false}`))
		case "/fapi/v1/marginType":
			_, _ = w.Write([]byte(`{"code":200,"msg":"success"}`))
		case "/fapi/v1/leverage":
			_ = r.ParseForm()
			sym := r.FormValue("symbol")
			if sym == "" {
				sym = r.URL.Query().Get("symbol")
			}
			if sym == "SOLUSDT" {
				verifiedSOL.Add(1)
			}
			_ = json.NewEncoder(w).Encode(map[string]any{"leverage": 8, "symbol": sym})
		case "/fapi/v2/positionRisk":
			_, _ = w.Write([]byte(`[{"symbol":"ETHUSDT","marginType":"isolated","leverage":"8"},{"symbol":"SOLUSDT","marginType":"isolated","leverage":"8"}]`))
		default:
			_, _ = w.Write([]byte(`{}`))
		}
	}))
	defer srv.Close()

	eng.cfg.DryRun = false
	eng.cfg.Env = config.EnvTestnet
	eng.client = exchange.NewClient(srv.URL, "KEY", "SEC")
	eng.verifiedSymbols = make(map[string]time.Time)

	// makeSLV2TestEngine seeds ETHUSDT (approved in pass 1) and BTCUSDT.
	// Add SOLUSDT with tight initial BBO so it enters scanRes & kline fetch, then:
	// - refresh #1 widens SOLUSDT spread (rejected in pass 1 by SPREAD_EXCEEDED),
	// - refresh #2 tightens SOLUSDT spread (newly approved in pass 2, MUST be verified before evalSubmitMu!).
	filters["SOLUSDT"] = filters["ETHUSDT"]
	volMap["SOLUSDT"] = volMap["ETHUSDT"]
	premMap["SOLUSDT"] = premMap["ETHUSDT"]
	origSOL := bookMap["ETHUSDT"]
	bookMap["SOLUSDT"] = origSOL
	fetchWithSOL := func(sym, interval string, limit int) []model.Candle {
		if sym == "SOLUSDT" {
			return fetchFn("ETHUSDT", interval, limit)
		}
		return fetchFn(sym, interval, limit)
	}

	var refreshCalls atomic.Int32
	refreshFn := func(context.Context) (map[string]model.BookQuote, map[string]exchange.PremiumIndexQuote, time.Time, time.Time) {
		now := eng.exchangeNow()
		if refreshCalls.Add(1) == 1 {
			wide := make(map[string]model.BookQuote, len(bookMap))
			for k, v := range bookMap {
				wide[k] = v
			}
			wide["SOLUSDT"] = model.BookQuote{BestBid: origSOL.BestBid, BestAsk: origSOL.BestBid * 1.02}
			return wide, premMap, now, now
		}
		return bookMap, premMap, now, now
	}
	eng.broker = &stubLiveSubmitBroker{ExecutionBroker: eng.broker}
	eng.evaluateDuoBarWithData(context.Background(), barEnd, filters, volMap, bookMap, premMap, fetchWithSOL, refreshFn)

	if verifiedSOL.Load() == 0 {
		t.Fatalf("expected newly approved pass-2 symbol SOLUSDT to be verified via exchange setup instead of rejected as LIVE_SYMBOL_SETUP_FAILED")
	}
	var solReason string
	_ = db.RawConn().QueryRow(`SELECT reject_reason_code FROM signal_audit_log WHERE symbol = 'SOLUSDT' ORDER BY id DESC LIMIT 1`).Scan(&solReason)
	if solReason == "LIVE_SYMBOL_SETUP_FAILED" {
		t.Fatalf("SOLUSDT should NOT fail with LIVE_SYMBOL_SETUP_FAILED after pass-2 verification")
	}
}

type stubLiveSubmitBroker struct {
	broker.ExecutionBroker
}

func (s *stubLiveSubmitBroker) SubmitLimitEntry(intent model.OrderIntent) (bool, error) {
	return true, nil
}

func TestBatch4_NaNFundingSanitizedInScannerAndSignalAudit(t *testing.T) {
	eng, db, barEnd, filters, volMap, bookMap, premMap, _ := makeSLV2TestEngine(t, 2000.0)
	defer func() { _ = db.Close() }()

	premMap["ETHUSDT"] = exchange.PremiumIndexQuote{MarkPrice: 110.0, LastFundingRate: math.NaN()}
	eng.applyUniverseScan(filters, volMap, bookMap, premMap, barEnd)

	coins := eng.getScannerCoins()
	if _, err := json.Marshal(coins); err != nil {
		t.Fatalf("expected scanner DTO JSON marshaling to succeed despite NaN premiumIndex funding, got %v", err)
	}

	id, err := eng.repo.LogSignalAuditForMode(
		context.Background(), "DRY_RUN", barEnd, "ETHUSDT", "LONG",
		110, 100, 105, 1, 0, 0, math.NaN(), math.Inf(1), 0, 0,
		0, 0, 0, "REJECT", "STALE_FUNDING_FEED", "", "SLV2_CTA4H_L_100M",
	)
	if err != nil {
		t.Fatalf("LogSignalAuditForMode: %v", err)
	}
	var gotFunding, gotSpread sql.NullFloat64
	if err := db.RawConn().QueryRow(`SELECT funding_rate, spread_pct FROM signal_audit_log WHERE id = ?`, id).Scan(&gotFunding, &gotSpread); err != nil {
		t.Fatalf("query signal_audit_log: %v", err)
	}
	if !gotFunding.Valid || gotFunding.Float64 != 0 || !gotSpread.Valid || gotSpread.Float64 != 0 {
		t.Fatalf("expected finite 0 (not NULL) in signal_audit_log, got funding=%+v spread=%+v", gotFunding, gotSpread)
	}
}
