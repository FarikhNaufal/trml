package data

import (
	"context"
	"database/sql"
	"fmt"
	"math"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"sync/atomic"
	"testing"
	"time"
)

func TestBacktestHTTPClient_429RetryAnd418IPBanBreaker(t *testing.T) {
	var hits atomic.Int32
	banUntilMs := time.Now().UTC().Add(5 * time.Minute).UnixMilli()

	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		n := hits.Add(1)
		if r.URL.Path == "/retry429" {
			if n == 1 {
				w.Header().Set("Retry-After", "1")
				w.WriteHeader(http.StatusTooManyRequests)
				return
			}
			_, _ = w.Write([]byte(`ok`))
			return
		}
		if r.URL.Path == "/ban418" {
			w.WriteHeader(418)
			_, _ = w.Write([]byte(fmt.Sprintf(`{"code":-1003,"msg":"banned until %d"}`, banUntilMs)))
			return
		}
		http.NotFound(w, r)
	}))
	defer ts.Close()

	// 1. Vision 404 returns without retry
	client := NewBacktestHTTPClient(BacktestHTTPConfig{AllowRESTFallback: false, MaxRetries: 2})
	_, status, err := client.GetVision(context.Background(), ts.URL+"/missing")
	if err != nil || status != 404 {
		t.Fatalf("expected clean 404 without error, got status=%d err=%v", status, err)
	}

	// 2. REST blocked when AllowRESTFallback=false
	if _, _, err := client.GetREST(context.Background(), ts.URL+"/retry429", 10, false); err == nil {
		t.Fatalf("expected REST blocked when AllowRESTFallback=false")
	}

	// 3. HTTP 429 retries and succeeds
	client.SetAllowRESTFallback(true)
	body, status, err := client.GetREST(context.Background(), ts.URL+"/retry429", 10, false)
	if err != nil || status != 200 || string(body) != "ok" {
		t.Fatalf("expected 429 retry success, got status=%d err=%v body=%q", status, err, string(body))
	}

	// 4. HTTP 418 trips breaker fail-closed; subsequent call does not hit server
	beforeHits := hits.Load()
	_, status418, err418 := client.GetREST(context.Background(), ts.URL+"/ban418", 10, false)
	if err418 == nil || status418 != 418 {
		t.Fatalf("expected 418 error, got status=%d err=%v", status418, err418)
	}
	if banned, _ := client.IsIPBanned(); !banned {
		t.Fatalf("expected client IP ban flag set")
	}
	_, _, errBlocked := client.GetREST(context.Background(), ts.URL+"/retry429", 10, false)
	if errBlocked == nil {
		t.Fatalf("expected fail-closed rejection after IP ban")
	}
	if hits.Load() != beforeHits+1 {
		t.Fatalf("expected zero network hits after 418 breaker tripped, hits went from %d to %d", beforeHits, hits.Load())
	}
}

func TestCache_AtomicWriteBinaryCRCAndLegacyImport(t *testing.T) {
	tmpDir := t.TempDir()
	legacyDir := filepath.Join(tmpDir, "cache")
	dirs := ResolveBacktestDirs(legacyDir)

	// 1. Legacy finished month CSV + ongoing month CSV
	solDir := filepath.Join(legacyDir, "SOLUSDT", "5m")
	if err := os.MkdirAll(solDir, 0755); err != nil {
		t.Fatal(err)
	}
	refNow := time.Date(2026, 11, 18, 12, 0, 0, 0, time.UTC)
	tOct := time.Date(2026, 10, 15, 10, 0, 0, 0, time.UTC)
	csvOct := fmt.Sprintf(
		"open_time,open,high,low,close,volume,close_time,quote_volume,count,taker_buy_volume,taker_buy_quote_volume,ignore\n"+
			"%d,150.0,152.0,149.0,151.0,100.0,%d,15050.0,10,60.0,9030.0,0\n"+
			"%d,150.0,148.0,149.0,151.0,100.0,%d,15050.0,10,60.0,9030.0,0\n",
		tOct.UnixMilli(), tOct.Add(5*time.Minute-time.Millisecond).UnixMilli(),
		tOct.Add(5*time.Minute).UnixMilli(), tOct.Add(10*time.Minute-time.Millisecond).UnixMilli(), // invalid high < close -> filtered out
	)
	if err := WriteFileAtomic(filepath.Join(solDir, "SOLUSDT-5m-2026-10.csv"), []byte(csvOct), 0644); err != nil {
		t.Fatal(err)
	}
	// Ongoing month (2026-11) should be skipped during permanent .bin import
	tNov := time.Date(2026, 11, 18, 12, 5, 0, 0, time.UTC) // unclosed relative to refNow!
	csvNov := fmt.Sprintf("%d,151,152,150,151.5,50,%d,7500,5,25,3750,0\n",
		tNov.UnixMilli(), tNov.Add(5*time.Minute).UnixMilli())
	if err := WriteFileAtomic(filepath.Join(solDir, "SOLUSDT-5m-2026-11.csv"), []byte(csvNov), 0644); err != nil {
		t.Fatal(err)
	}

	store, err := OpenBacktestStore(dirs.DBPath)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = store.Close() }()

	stats, err := ImportLegacyCSVCache(context.Background(), dirs, store, refNow)
	if err != nil {
		t.Fatalf("ImportLegacyCSVCache failed: %v", err)
	}
	if stats.KlineFiles != 1 || stats.KlineBars != 1 || stats.SkippedPartial != 1 {
		t.Fatalf("unexpected import stats: %+v", stats)
	}

	binPath := filepath.Join(dirs.StoreDir, "SOLUSDT", "5m", "2026-10.bin")
	bars, err := ReadCompactBarsBin(binPath, "SOLUSDT")
	if err != nil || len(bars) != 1 || math.Abs(bars[0].BarDeltaUSDT-(2*9030.0-15050.0)) > 1e-6 {
		t.Fatalf("unexpected binary read result: len=%d err=%v bars=%+v", len(bars), err, bars)
	}

	// Corrupt byte triggers CRC mismatch error
	rawBin, _ := os.ReadFile(binPath)
	rawBin[len(rawBin)-1] ^= 0xFF
	_ = os.WriteFile(binPath, rawBin, 0644)
	if _, err := ReadCompactBarsBin(binPath, "SOLUSDT"); err == nil {
		t.Fatalf("expected CRC mismatch error on corrupted .bin")
	}
}

func TestUniverse_S3PaginationBlocklistTradFiAndInferDelisted(t *testing.T) {
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		token := r.URL.Query().Get("continuation-token")
		w.Header().Set("Content-Type", "application/xml")
		if token == "" {
			_, _ = w.Write([]byte(`<?xml version="1.0" encoding="UTF-8"?>
<ListBucketResult>
  <IsTruncated>true</IsTruncated>
  <NextContinuationToken>page2</NextContinuationToken>
  <CommonPrefixes><Prefix>data/futures/um/monthly/klines/AAPLUSDT/</Prefix></CommonPrefixes>
  <CommonPrefixes><Prefix>data/futures/um/monthly/klines/BTCUSDT/</Prefix></CommonPrefixes>
</ListBucketResult>`))
			return
		}
		_, _ = w.Write([]byte(`<?xml version="1.0" encoding="UTF-8"?>
<ListBucketResult>
  <IsTruncated>false</IsTruncated>
  <CommonPrefixes><Prefix>data/futures/um/monthly/klines/DELISTEDOLDUSDT/</Prefix></CommonPrefixes>
</ListBucketResult>`))
	}))
	defer ts.Close()

	client := NewBacktestHTTPClient(BacktestHTTPConfig{})
	s3Syms, err := DiscoverS3HistoricalSymbols(context.Background(), client, ts.URL)
	if err != nil {
		t.Fatalf("DiscoverS3HistoricalSymbols failed: %v", err)
	}
	if len(s3Syms) != 3 || !slices.Contains(s3Syms, "DELISTEDOLDUSDT") {
		t.Fatalf("expected 3 paginated symbols including DELISTEDOLDUSDT, got %v", s3Syms)
	}

	exchJSON := []byte(`{
		"symbols": [
			{"symbol":"BTCUSDT","contractType":"PERPETUAL","status":"TRADING","filters":[{"filterType":"PRICE_FILTER","tickSize":"0.1"},{"filterType":"LOT_SIZE","stepSize":"0.001","minQty":"0.001"}]},
			{"symbol":"AAPLUSDT","contractType":"TRADIFI_PERPETUAL","status":"TRADING","filters":[{"filterType":"PRICE_FILTER","tickSize":"0.01"},{"filterType":"LOT_SIZE","stepSize":"0.01","minQty":"0.01"}]}
		]
	}`)
	cat, err := ParseExchangeInfoCatalog(exchJSON)
	if err != nil {
		t.Fatal(err)
	}

	tmpDir := t.TempDir()
	store, err := OpenBacktestStore(filepath.Join(tmpDir, "backtest.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = store.Close() }()

	res := ReconcileHistoricalUniverse(context.Background(), s3Syms, cat, nil, store)
	if slices.Contains(res.Symbols, "AAPLUSDT") {
		t.Fatalf("expected AAPLUSDT blocklisted, got %v", res.Symbols)
	}
	if !slices.Contains(res.Symbols, "DELISTEDOLDUSDT") || res.DelistedCount != 1 || res.BlocklistedTradFi != 1 {
		t.Fatalf("expected DELISTEDOLDUSDT retained as delisted crypto, res=%+v", res)
	}

	inferred := InferFilterFromCandles([]HistoricalCandle{
		{Open: 1.2345, High: 1.2500, Low: 1.2100, Close: 1.2300, Volume: 123.45},
	})
	if inferred.TickSize.String() != "0.0001" || inferred.StepSize.String() != "0.01" {
		t.Fatalf("unexpected inferred filter precision: %+v", inferred)
	}
}

func TestFunding_NoPreHistoryLookaheadAndHalfOpenBoundary(t *testing.T) {
	fm := NewFundingManager(t.TempDir())
	t8 := time.Date(2026, 10, 1, 8, 0, 0, 0, time.UTC)
	fm.SetRatesForTesting("ETHUSDT", []HistoricalFundingRate{
		{FundingTime: t8, FundingRate: -0.0099, IntervalHours: 8},
	})

	// Before first sample: must NOT peek at -0.0099, returns 0.0001 baseline
	if r := fm.GetFundingRate("ETHUSDT", t8.Add(-1*time.Hour)); r != 0.0001 {
		t.Fatalf("expected 0.0001 baseline before history start, got %v", r)
	}

	// Adjacent bar ending exactly at 08:00:00.000 UTC must NOT trigger settlement twice
	_, settledPrev := fm.CheckSettlement("ETHUSDT", t8.Add(-5*time.Minute), t8)
	rateCur, settledCur := fm.CheckSettlement("ETHUSDT", t8, t8.Add(5*time.Minute))
	if settledPrev {
		t.Fatalf("expected previous bar [07:55, 08:00) NOT to double-settle 08:00 event")
	}
	if !settledCur || rateCur != -0.0099 {
		t.Fatalf("expected [08:00, 08:05) to settle -0.0099, got settled=%v rate=%v", settledCur, rateCur)
	}
}

func TestBacktestStore_SaveAndListRuns(t *testing.T) {
	dbPath := filepath.Join(t.TempDir(), "backtest.db")
	store, err := OpenBacktestStore(dbPath)
	if err != nil {
		t.Fatalf("OpenBacktestStore failed: %v", err)
	}
	defer func() { _ = store.Close() }()

	ctx := context.Background()
	run := BacktestRunRecord{
		RunID:         "run-20261118-test1",
		CommitHash:    "abc1234",
		Mode:          "run",
		FromUTC:       "2026-10-01",
		ToUTC:         "2026-10-31",
		ExecTF:        "15m",
		OIMode:        "none",
		UniverseMode:  "pit",
		TotalTrades:   12,
		WinRatePct:    58.33,
		NetPnLUSDT:    42.5,
		ProfitFactor:  1.45,
		MTMMaxDDPct:   4.2,
		ExpectancyUSD: 3.54,
	}
	trades := []StoredRunTrade{
		{Symbol: "BTCUSDT", Side: "LONG", EntryTimeMs: 1000, ExitTimeMs: 2000, EntryPrice: 50000, ExitPrice: 50500, Qty: 0.1, NetPnLUSDT: 42.5, FeeUSDT: 1.0, ExitReason: "TAKE_PROFIT"},
	}
	curve := []StoredEquityPoint{
		{TimeMs: 1000, RealizedEquity: 1000, EffectiveEquity: 1005, UsedMargin: 50, OpenPositions: 1},
		{TimeMs: 2000, RealizedEquity: 1042.5, EffectiveEquity: 1042.5, UsedMargin: 0, OpenPositions: 0},
	}
	folds := []WalkForwardFoldRecord{
		{FoldIndex: 0, IsFromUTC: "2026-09-01", IsToUTC: "2026-10-15", OOSFromUTC: "2026-10-16", OOSToUTC: "2026-10-31", ISExpectancy: 4.0, OOSExpectancy: 3.5, DegradationPct: 12.5, Verdict: "PASS"},
	}

	if err := store.SaveBacktestRun(ctx, run, trades, curve, folds); err != nil {
		t.Fatalf("SaveBacktestRun failed: %v", err)
	}
	got, err := store.ListRecentRuns(ctx, 5)
	if err != nil {
		t.Fatalf("ListRecentRuns failed: %v", err)
	}
	if len(got) != 1 || got[0].RunID != run.RunID || got[0].MTMMaxDDPct != 4.2 {
		t.Fatalf("unexpected persisted runs: %+v", got)
	}
}

func TestExchangeCatalog_StatusAndPhantomTailValidation(t *testing.T) {
	exchJSON := []byte(`{
		"symbols": [
			{"symbol":"BTCUSDT","contractType":"PERPETUAL","status":"TRADING","onboardDate":1569888000000,"filters":[{"filterType":"PRICE_FILTER","tickSize":"0.1"},{"filterType":"LOT_SIZE","stepSize":"0.001"}]},
			{"symbol":"OMGUSDT","contractType":"PERPETUAL","status":"SETTLING","onboardDate":1580000000000,"filters":[{"filterType":"PRICE_FILTER","tickSize":"0.0001"},{"filterType":"LOT_SIZE","stepSize":"0.1"}]},
			{"symbol":"NEWUSDT","contractType":"PERPETUAL","status":"PENDING_TRADING","onboardDate":1796000000000,"filters":[{"filterType":"PRICE_FILTER","tickSize":"0.001"},{"filterType":"LOT_SIZE","stepSize":"1"}]},
			{"symbol":"TSLAUSDT","contractType":"TRADIFI_PERPETUAL","status":"TRADING","filters":[{"filterType":"PRICE_FILTER","tickSize":"0.01"},{"filterType":"LOT_SIZE","stepSize":"0.01"}]}
		]
	}`)
	cat, err := ParseExchangeInfoCatalog(exchJSON)
	if err != nil {
		t.Fatalf("ParseExchangeInfoCatalog failed: %v", err)
	}
	if !cat.IsTrading("BTCUSDT") || cat.IsTrading("OMGUSDT") || cat.IsTrading("NEWUSDT") {
		t.Fatalf("unexpected IsTrading states: BTC=%v OMG=%v NEW=%v", cat.IsTrading("BTCUSDT"), cat.IsTrading("OMGUSDT"), cat.IsTrading("NEWUSDT"))
	}
	if _, ok := cat.ActiveFilters["OMGUSDT"]; ok {
		t.Fatalf("SETTLING symbol OMGUSDT must NOT be classified in ActiveFilters")
	}
	if f, ok := cat.FilterFor("OMGUSDT"); !ok || f.TickSize.String() != "0.0001" {
		t.Fatalf("expected SETTLING filter preserved in DelistedFilters via FilterFor, got ok=%v f=%+v", ok, f)
	}
	if !cat.Blocklisted["TSLAUSDT"] {
		t.Fatalf("expected TRADIFI_PERPETUAL blocklisted")
	}

	res := ReconcileHistoricalUniverse(context.Background(), []string{"BTCUSDT", "OMGUSDT", "S3VANISHEDUSDT", "TSLAUSDT"}, cat, nil, nil)
	if res.ActiveCryptoCount != 1 || res.DelistedCount != 2 || res.BlocklistedTradFi != 1 {
		t.Fatalf("unexpected universe counts (want 1 active, 2 delisted, 1 blocklisted), got %+v", res)
	}

	// TrimSettlingPhantomTail: keep active bars before permanent 0-vol delist tail
	baseT := time.Date(2024, 6, 1, 0, 0, 0, 0, time.UTC)
	var bars []HistoricalCandle
	for i := 0; i < 10; i++ {
		vol := 100.0
		var cnt int64 = 10
		if i == 2 { // mid-life 1-bar outage kept
			vol = 0
			cnt = 0
		}
		if i >= 5 { // post-delist flat zero-volume tail (5 bars >= 4)
			vol = 0
			cnt = 0
		}
		ot := baseT.Add(time.Duration(i) * 15 * time.Minute)
		bars = append(bars, HistoricalCandle{
			Symbol: "OMGUSDT", OpenTime: ot, CloseTime: ot.Add(15*time.Minute - time.Millisecond),
			Open: 0.3, High: 0.31, Low: 0.29, Close: 0.3, Volume: vol, TradeCount: cnt,
		})
	}
	trimmed := TrimSettlingPhantomTail(bars, 4)
	if len(trimmed) != 5 {
		t.Fatalf("expected 5 active bars before phantom tail, got %d", len(trimmed))
	}

	// ValidateCandleMap: catch 1 missing 15m bar gap cleanly
	gapped := []HistoricalCandle{bars[0], bars[1], bars[3], bars[4]}
	summary := ValidateCandleMap(map[string][]HistoricalCandle{"BTCUSDT": gapped}, 15*time.Minute)
	if summary.SymbolsWithGaps != 1 || summary.TotalGaps != 1 || summary.TotalGapMissingBars != 1 {
		t.Fatalf("unexpected gap summary: %+v", summary)
	}
}

func TestBacktestStore_MigrationsAndExperimentLedger(t *testing.T) {
	dbPath := filepath.Join(t.TempDir(), "legacy.db")
	// Simulate an older pre-P1 SQLite database without P1 columns.
	rawDB, err := sql.Open("sqlite", dbPath)
	if err != nil {
		t.Fatalf("sql.Open failed: %v", err)
	}
	legacyDDL := `
	CREATE TABLE backtest_runs (
		run_id TEXT PRIMARY KEY,
		commit_hash TEXT NOT NULL,
		mode TEXT NOT NULL,
		from_utc TEXT NOT NULL,
		to_utc TEXT NOT NULL,
		exec_tf TEXT NOT NULL,
		oi_mode TEXT NOT NULL,
		universe_mode TEXT NOT NULL,
		total_trades INTEGER NOT NULL,
		win_rate_pct REAL NOT NULL,
		net_pnl_usdt REAL NOT NULL,
		profit_factor REAL NOT NULL,
		mtm_max_dd_pct REAL NOT NULL,
		expectancy_usdt REAL NOT NULL,
		oi_coverage_pct REAL NOT NULL DEFAULT 0.0,
		config_json TEXT NOT NULL DEFAULT '',
		created_at_utc TEXT NOT NULL
	);
	CREATE TABLE run_trades (
		id INTEGER PRIMARY KEY AUTOINCREMENT,
		run_id TEXT NOT NULL,
		symbol TEXT NOT NULL,
		side TEXT NOT NULL,
		entry_time_ms INTEGER NOT NULL,
		exit_time_ms INTEGER NOT NULL,
		entry_price REAL NOT NULL,
		exit_price REAL NOT NULL,
		qty REAL NOT NULL,
		net_pnl_usdt REAL NOT NULL,
		fee_usdt REAL NOT NULL,
		funding_usdt REAL NOT NULL,
		exit_reason TEXT NOT NULL
	);`
	if _, err := rawDB.Exec(legacyDDL); err != nil {
		t.Fatalf("legacy DDL exec failed: %v", err)
	}
	_ = rawDB.Close()

	store, err := OpenBacktestStore(dbPath)
	if err != nil {
		t.Fatalf("OpenBacktestStore migration failed: %v", err)
	}
	defer func() { _ = store.Close() }()

	ctx := context.Background()
	err = store.SaveBacktestRun(ctx, BacktestRunRecord{
		RunID:           "run-p1-1",
		CommitHash:      "abc999",
		Mode:            "run",
		FromUTC:         "2026-01-01",
		ToUTC:           "2026-06-30",
		ExecTF:          "15m",
		OIMode:          "none",
		UniverseMode:    "pit",
		TotalTrades:     1,
		WinRatePct:      100,
		NetPnLUSDT:      10,
		ProfitFactor:    2.0,
		NetProfitFactor: 1.8,
		MTMMaxDDPct:     1.5,
		ExpectancyUSD:   10,
		ConfigHash:      "cfg_aaa",
		DataHash:        "data_111",
		GitDirty:        true,
		DSRTrialsN:      5,
	}, []StoredRunTrade{{
		Symbol: "SOLUSDT", Side: "LONG", EntryTimeMs: 1000, ExitTimeMs: 2000,
		EntryPrice: 100, ExitPrice: 110, Qty: 1, NetPnLUSDT: 10, FeeUSDT: 0.2,
		ExitReason: "TRAILING_STOP", TradeKey: "SOLUSDT|LONG|DUO_SLV3|2026-01-01T00:00:00Z",
		StrategyID: "DUO_SLV3", SLPrice: 95, RiskUSDT: 5, RMultiple: 2.0, Regime: "BTC_BULL",
	}}, []StoredEquityPoint{
		{TimeMs: 1000, RealizedEquity: 200, EffectiveEquity: 200, UsedMargin: 0, OpenPositions: 0},
		{TimeMs: 1000, RealizedEquity: 205, EffectiveEquity: 205, UsedMargin: 10, OpenPositions: 1},
	}, nil)
	if err != nil {
		t.Fatalf("SaveBacktestRun after migration failed: %v", err)
	}

	runs, err := store.ListRecentRuns(ctx, 5)
	if err != nil || len(runs) != 1 || runs[0].ConfigHash != "cfg_aaa" || !runs[0].GitDirty || runs[0].DSRTrialsN != 5 {
		t.Fatalf("unexpected migrated runs: %+v err=%v", runs, err)
	}

	if err := store.RecordExperimentTrial(ctx, ExperimentLedgerEntry{
		RunID: "run-p1-1", TrialSignature: "sig_1", CommitHash: "abc999", GitDirty: true,
		ConfigHash: "cfg_aaa", DataHash: "data_111", FromUTC: "2026-01-01", ToUTC: "2026-06-30",
		TotalTrades: 100, NetProfitFactor: 1.35, Sharpe: 1.4, DSRProbPct: 45.2, Note: "e0 baseline",
	}); err != nil {
		t.Fatalf("RecordExperimentTrial failed: %v", err)
	}
	// Duplicate config hash with different window increases TotalRows & DistinctSignatures, but keeps DistinctConfigs=1.
	if err := store.RecordExperimentTrial(ctx, ExperimentLedgerEntry{
		RunID: "run-p1-2", TrialSignature: "sig_2", CommitHash: "abc999",
		ConfigHash: "cfg_aaa", DataHash: "data_111", FromUTC: "2025-01-01", ToUTC: "2025-12-31",
		TotalTrades: 200, NetProfitFactor: 1.30, Sharpe: 1.5, DSRProbPct: 40.0,
	}); err != nil {
		t.Fatalf("RecordExperimentTrial 2 failed: %v", err)
	}
	// New config hash raises DistinctConfigs=2.
	if err := store.RecordExperimentTrial(ctx, ExperimentLedgerEntry{
		RunID: "run-p1-3", TrialSignature: "sig_3", CommitHash: "abc999",
		ConfigHash: "cfg_bbb", DataHash: "data_111", FromUTC: "2025-01-01", ToUTC: "2025-12-31",
		TotalTrades: 210, NetProfitFactor: 1.42, Sharpe: 1.7, DSRProbPct: 55.0,
	}); err != nil {
		t.Fatalf("RecordExperimentTrial 3 failed: %v", err)
	}

	counts, err := store.CountExperimentTrials(ctx)
	if err != nil {
		t.Fatalf("CountExperimentTrials failed: %v", err)
	}
	if counts.DistinctConfigs != 2 || counts.DistinctSignatures != 3 || counts.TotalRows != 3 {
		t.Fatalf("unexpected ledger counts (want 2/3/3): %+v", counts)
	}
	entries, err := store.ListExperimentTrials(ctx, 10)
	if err != nil || len(entries) != 3 || entries[0].RunID != "run-p1-3" {
		t.Fatalf("unexpected ledger list: %+v err=%v", entries, err)
	}
}


