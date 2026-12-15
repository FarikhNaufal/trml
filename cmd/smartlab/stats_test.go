package main

import (
	"math"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/shopspring/decimal"
	"trml/internal/analytics"
	"trml/internal/backtest/data"
	"trml/internal/backtest/metrics"
	"trml/internal/backtest/simbroker"
	"trml/internal/model"
	"trml/internal/strategy"
)

func TestComputeSliceNormalizedDD95_NormalizesResettingSlices(t *testing.T) {
	t22 := time.Date(2022, 6, 1, 0, 0, 0, 0, time.UTC)
	t23 := time.Date(2023, 6, 1, 0, 0, 0, 0, time.UTC)

	// Slice 1 ($200 -> $400): +100% gain
	s1 := []simbroker.SimTradeRecord{
		{ID: "1", Symbol: "BTCUSDT", EntryTime: t22, ExitTime: t22.Add(4 * time.Hour), NetPnL: decimal.NewFromFloat(200.0)},
	}
	// Slice 2 (reset to $200 -> -$40 loss): true -20% loss relative to Slice 2 equity (not -10% relative to $400).
	s2 := []simbroker.SimTradeRecord{
		{ID: "2", Symbol: "ETHUSDT", EntryTime: t23, ExitTime: t23.Add(4 * time.Hour), NetPnL: decimal.NewFromFloat(-40.0)},
	}

	dd95 := ComputeSliceNormalizedDD95([][]simbroker.SimTradeRecord{s1, s2}, 200.0, 200, 1, 42)
	// Across sparse spanDays (~366 days), bootstrapping 1-day blocks hits -20% multiple times -> P95 maxDD >= 36% and strictly > 20%.
	if dd95 < 20.0 {
		t.Fatalf("expected normalized DD95 to capture true >=20%% slice loss magnitude, got %.4f", dd95)
	}
}

func TestComputeDailyMTMBootstrapDD95_DeterministicAndBounded(t *testing.T) {
	// 10-day series with a -10% streak -> compounding two -10% days = -19% DD
	rets := []float64{0.01, -0.10, -0.10, 0.02, 0.01, 0.01, -0.05, 0.02, 0.01, 0.01}
	a := ComputeDailyMTMBootstrapDD95(rets, 1000, 3, 42)
	b := ComputeDailyMTMBootstrapDD95(rets, 1000, 3, 42)
	if math.Abs(a-b) > 1e-12 {
		t.Fatalf("expected deterministic output for identical seed, got %v vs %v", a, b)
	}
	if a <= 15.0 || a > 60.0 {
		t.Fatalf("expected realistic DD95 in (15%%, 60%%], got %.2f%%", a)
	}
}

func TestComputePairedBlockBootstrap(t *testing.T) {
	dates := []string{"2026-01-01", "2026-01-02", "2026-01-03", "2026-01-04", "2026-01-05", "2026-01-06"}
	ctrl := map[string]float64{}
	candPos := map[string]float64{}
	for _, d := range dates {
		ctrl[d] = 0.0010
		candPos[d] = 0.0020 // strictly +10 bps every day
	}

	posRes := ComputePairedBlockBootstrap(dates, candPos, ctrl, 2, 1000, 42)
	if math.Abs(posRes.MeanDiffBps-10.0) > 1e-9 || posRes.PctLeZero != 0.0 {
		t.Fatalf("expected +10 bps diff and 0%% <= 0, got %+v", posRes)
	}

	sameRes := ComputePairedBlockBootstrap(dates, ctrl, ctrl, 2, 1000, 42)
	if math.Abs(sameRes.MeanDiffBps) > 1e-9 || sameRes.PctLeZero != 100.0 {
		t.Fatalf("expected 0 bps diff and 100%% <= 0, got %+v", sameRes)
	}
}

func TestExtractMinNotionalBySleeve(t *testing.T) {
	det := map[string]int64{
		"SIZING_OR_SL_GUARD_FAILED:SLV2:MIN_NOTIONAL":                  8,
		"SIZING_OR_SL_GUARD_FAILED:SLV3:MARGIN_CAP_BELOW_MIN_NOTIONAL": 2,
		"SIZING_OR_SL_GUARD_FAILED:SLV6:MIN_NOTIONAL":                  25,
		"SIZING_OR_SL_GUARD_FAILED:SLV6:MARGIN_CAP_BELOW_MIN_NOTIONAL": 7,
		"SIZING_OR_SL_GUARD_FAILED:SLV6:SL_DISTANCE_CAP_EXCEEDED":      99,
	}
	got := ExtractMinNotionalBySleeve(det)
	if got.Total != 42 || got.SLV2 != 8 || got.SLV3 != 2 || got.SLV6 != 32 ||
		got.BelowMinNotional != 33 || got.MarginCapMinNotional != 9 {
		t.Fatalf("unexpected ExtractMinNotionalBySleeve breakdown: %+v", got)
	}
}

func TestComputePostFillSLRiskAudit(t *testing.T) {
	t0 := time.Date(2026, 4, 1, 0, 0, 0, 0, time.UTC)
	// Trade 1 (SLV6, TAKER): Entry 100, SL 89 -> 11.0% SL distance (>8% & >10%). Qty=0.2 -> price risk=2.2, fees=100*0.2*0.0005 + 89*0.2*0.0005 = 0.0189 -> risk=2.2189 (1.109% of 200)
	// Trade 2 (SLV2, MAKER): Entry 100, SL 95 -> 5.0% SL distance. Qty=0.4
	sl := []simbroker.SimTradeRecord{
		{
			Symbol: "SOLUSDT", StrategyID: "SLV6_H8TREND_L",
			EntryTime: t0, ExitTime: t0.Add(time.Hour),
			EntryPrice: decimal.NewFromFloat(100), SLPrice: decimal.NewFromFloat(89),
			InitialQty: decimal.NewFromFloat(0.2), NetPnL: decimal.NewFromFloat(1.0),
			EntryWasMaker: false,
		},
		{
			Symbol: "ETHUSDT", StrategyID: "SLV2_CTA4H_L_100M",
			EntryTime: t0.Add(2 * time.Hour), ExitTime: t0.Add(3 * time.Hour),
			EntryPrice: decimal.NewFromFloat(100), SLPrice: decimal.NewFromFloat(95),
			InitialQty: decimal.NewFromFloat(0.4), NetPnL: decimal.NewFromFloat(2.0),
			EntryWasMaker: true,
		},
	}
	rows := ComputePostFillSLRiskAudit([][]simbroker.SimTradeRecord{sl}, 200.0, 0.0002, 0.0005)
	bySlv := map[string]SLRiskAuditRow{}
	for _, r := range rows {
		bySlv[r.Sleeve] = r
	}
	r6, ok := bySlv["SLV6"]
	if !ok || r6.Trades != 1 || r6.SLAbove8Pct != 1 || r6.SLAbove10Pct != 1 || math.Abs(r6.MaxSLDistPct-11.0) > 1e-6 {
		t.Fatalf("unexpected SLV6 SL risk audit row: %+v", r6)
	}
	if math.Abs(r6.AvgActualRiskUSDT-2.2189) > 1e-4 || math.Abs(r6.AvgActualRiskPctEq-(2.2189/200.0*100.0)) > 1e-3 {
		t.Fatalf("unexpected SLV6 actual dollar risk calculation: %+v", r6)
	}
	if r2 := bySlv["SLV2"]; r2.SLAbove8Pct != 0 || math.Abs(r2.MaxSLDistPct-5.0) > 1e-6 {
		t.Fatalf("unexpected SLV2 SL risk audit row: %+v", r2)
	}
}

func TestComputePostFillSLRiskAudit_CausalEntryTimeEquity(t *testing.T) {
	t0 := time.Date(2026, 4, 1, 0, 0, 0, 0, time.UTC)
	// Audit 4.1 exact repro:
	// Pos A opens at t0 with eq=$200 and risk=$2.00 (1.0000%) -> closes AFTER Pos B at t3.
	// Pos B opens at t1 and closes BEFORE Pos A at t2 with +$20 profit.
	// Pos A riskPctEq MUST be 1.0000% (2/200), never 0.90909% (2/220).
	sl := []simbroker.SimTradeRecord{
		{
			Symbol: "BTCUSDT", StrategyID: "SLV2_CTA4H_L_100M",
			EntryTime: t0, ExitTime: t0.Add(3 * time.Hour),
			EntryPrice: decimal.NewFromFloat(100), SLPrice: decimal.NewFromFloat(90),
			InitialQty: decimal.NewFromFloat(0.2), NetPnL: decimal.NewFromFloat(5.0),
		},
		{
			Symbol: "ETHUSDT", StrategyID: "SLV3_TREND2H_S_V1",
			EntryTime: t0.Add(time.Hour), ExitTime: t0.Add(2 * time.Hour),
			EntryPrice: decimal.NewFromFloat(100), SLPrice: decimal.NewFromFloat(110),
			InitialQty: decimal.NewFromFloat(0.2), NetPnL: decimal.NewFromFloat(20.0),
		},
	}
	rows := ComputePostFillSLRiskAudit([][]simbroker.SimTradeRecord{sl}, 200.0, 0, 0)
	for _, r := range rows {
		if r.Sleeve == "SLV2" {
			if math.Abs(r.AvgActualRiskPctEq-1.0) > 1e-6 {
				t.Fatalf("expected causal entry-time SLV2 risk=1.0000%%, got %.5f%%", r.AvgActualRiskPctEq)
			}
			return
		}
	}
	t.Fatalf("missing SLV2 row")
}

func TestMergeReports_WeightsMarkoutsByValidCounts(t *testing.T) {
	// Audit 4.2 repro: Group A has 100 fills (only 1 valid markout=+100bps);
	// Group B has 1 fill (1 valid markout=-100bps). Weighted avg must be 0.00 bps.
	o1 := sliceOutcome{
		Report: analytics.Report{
			MarkoutSummary: []analytics.TradeMarkoutSummary{{
				StrategyID: "SLV2", Count: 100,
				Markout24hCount: 1, AvgMarkout24hBps: 100.0,
				SlippageCount: 1, AvgSlippageVsSignalBps: 10.0,
			}},
		},
	}
	o2 := sliceOutcome{
		Report: analytics.Report{
			MarkoutSummary: []analytics.TradeMarkoutSummary{{
				StrategyID: "SLV2", Count: 1,
				Markout24hCount: 1, AvgMarkout24hBps: -100.0,
				SlippageCount: 1, AvgSlippageVsSignalBps: -10.0,
			}},
		},
	}
	merged := mergeReports([]sliceOutcome{o1, o2})
	if len(merged.MarkoutSummary) != 1 {
		t.Fatalf("expected 1 merged summary row, got %d", len(merged.MarkoutSummary))
	}
	got := merged.MarkoutSummary[0]
	if got.Markout24hCount != 2 || math.Abs(got.AvgMarkout24hBps) > 1e-9 {
		t.Fatalf("expected Markout24hCount=2 and AvgMarkout24hBps=0.0, got count=%d avg=%.4f", got.Markout24hCount, got.AvgMarkout24hBps)
	}
	if got.SlippageCount != 2 || math.Abs(got.AvgSlippageVsSignalBps) > 1e-9 {
		t.Fatalf("expected SlippageCount=2 and AvgSlippageVsSignalBps=0.0, got count=%d avg=%.4f", got.SlippageCount, got.AvgSlippageVsSignalBps)
	}
}

func TestPoolOutcomes_ContinuousCalendarYears(t *testing.T) {
	// Single continuous slice spanning 2022-2026: 4 positive years, 1 negative year, best year 2025 (+145).
	o := sliceOutcome{
		VariantID: "S5A",
		Year:      2022,
		Stress:    1.75,
		Trades: []metrics.AggregatedTrade{
			{Sleeve: "SLV2", ExitTime: time.Date(2022, 6, 1, 0, 0, 0, 0, time.UTC), NetPnL: 60},
			{Sleeve: "SLV3", ExitTime: time.Date(2023, 6, 1, 0, 0, 0, 0, time.UTC), NetPnL: -40},
			{Sleeve: "SLV2", ExitTime: time.Date(2024, 6, 1, 0, 0, 0, 0, time.UTC), NetPnL: 130},
			{Sleeve: "SLV6", ExitTime: time.Date(2025, 6, 1, 0, 0, 0, 0, time.UTC), NetPnL: 145},
			{Sleeve: "SLV3", ExitTime: time.Date(2026, 6, 1, 0, 0, 0, 0, time.UTC), NetPnL: 55},
		},
		Summary: metrics.BacktestSummary{TotalNetPnL: 350},
		DayReturns: map[string]float64{
			"2022-06-01": 0.05,
			"2023-06-01": -0.05,
			"2024-06-01": 0.10,
			"2025-06-01": 0.12,
			"2026-06-01": 0.04,
		},
	}
	ps := poolOutcomes("S5A", 1.75, []sliceOutcome{o}, 200.0, 449)
	if ps.TotalYears != 5 || ps.PositiveYears != 4 {
		t.Fatalf("expected 4/5 positive calendar years in continuous mode, got %d/%d", ps.PositiveYears, ps.TotalYears)
	}
	if math.Abs(ps.ExBestYearNet-205.0) > 1e-6 {
		t.Fatalf("expected ExBestYearNet=205.0 (350-145), got %.4f", ps.ExBestYearNet)
	}
}

func TestValidateSandboxDataDir_RejectsParentAndLeafSymlinks(t *testing.T) {
	base := t.TempDir()
	realCache := filepath.Join(base, "real_sandbox", "cache")
	if err := os.MkdirAll(realCache, 0o755); err != nil {
		t.Fatal(err)
	}
	if got, err := validateSandboxDataDir(filepath.Join(base, "real_sandbox")); err != nil || got != realCache {
		t.Fatalf("expected clean sandbox allowed, got cache=%q err=%v", got, err)
	}

	// Symlinked parent directory resolving inside a data/backtest tree.
	targetBacktest := filepath.Join(base, "repo", "data", "backtest")
	if err := os.MkdirAll(filepath.Join(targetBacktest, "cache"), 0o755); err != nil {
		t.Fatal(err)
	}
	linkParent := filepath.Join(base, "aliased_sandbox")
	if err := os.Symlink(targetBacktest, linkParent); err != nil {
		t.Skipf("symlinks unsupported: %v", err)
	}
	if _, err := validateSandboxDataDir(linkParent); err == nil || !strings.Contains(err.Error(), "data/backtest") {
		t.Fatalf("expected parent symlink pointing into data/backtest rejected, got %v", err)
	}

	// Symlinked cache directory leaf.
	leafDir := filepath.Join(base, "leaf_sandbox")
	if err := os.MkdirAll(leafDir, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(realCache, filepath.Join(leafDir, "cache")); err != nil {
		t.Fatal(err)
	}
	if _, err := validateSandboxDataDir(leafDir); err == nil || !strings.Contains(err.Error(), "symlinked cache") {
		t.Fatalf("expected symlinked cache dir rejected, got %v", err)
	}
}

func TestApplyFrozenVariant_EnforcesAllSleevesAndClearsDDThrottle(t *testing.T) {
	cfg := strategy.EvaluatorConfig{
		DDThrottleThresholdPct:      0.10,
		DDThrottleRiskMult:          0.75,
		DDThrottleTier2ThresholdPct: 0.18,
		DDThrottleTier2RiskMult:     0.55,
	}
	cfg.SLV4.Enabled = true
	cfg.SLV5.Enabled = true

	ctrl := frozenVariants()[0] // CORE_SLV6 has zero DD throttle
	if err := applyFrozenVariant(&cfg, ctrl); err != nil {
		t.Fatalf("applyFrozenVariant(CORE_SLV6): %v", err)
	}
	if !cfg.SLV2.Enabled || !cfg.SLV3.Enabled || cfg.SLV4.Enabled || cfg.SLV5.Enabled || !cfg.SLV6.Enabled {
		t.Fatalf("unexpected sleeve enable states: 2=%v 3=%v 4=%v 5=%v 6=%v",
			cfg.SLV2.Enabled, cfg.SLV3.Enabled, cfg.SLV4.Enabled, cfg.SLV5.Enabled, cfg.SLV6.Enabled)
	}
	if cfg.SLV2.EntryOrderType != "MARKET" || cfg.SLV3.EntryOrderType != "LIMIT" || cfg.SLV3.LimitTTL != 4*time.Hour || cfg.SLV6.EntryOrderType != "MARKET" {
		t.Fatalf("unexpected order types/TTLs: slv2=%s/%v slv3=%s/%v slv6=%s",
			cfg.SLV2.EntryOrderType, cfg.SLV2.LimitTTL, cfg.SLV3.EntryOrderType, cfg.SLV3.LimitTTL, cfg.SLV6.EntryOrderType)
	}
	if cfg.DDThrottleThresholdPct != 0 || cfg.DDThrottleRiskMult != 0 || cfg.DDThrottleTier2ThresholdPct != 0 || cfg.DDThrottleTier2RiskMult != 0 {
		t.Fatalf("expected CORE_SLV6 to zero out inherited DD throttle fields, got %+v", cfg)
	}

	bad := ctrl
	bad.SLV3LimitTTL = "not-a-duration"
	if err := applyFrozenVariant(&cfg, bad); err == nil {
		t.Fatalf("expected invalid SLV3LimitTTL to return error")
	}
}

func TestValidateSandboxDataDir_RejectsHardlinkToSourceDB(t *testing.T) {
	base := t.TempDir()
	origWD, err := os.Getwd()
	if err != nil {
		t.Fatal(err)
	}
	if err := os.Chdir(base); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.Chdir(origWD) })

	// (a) Source repo data/backtest/backtest.db hardlinked into sandbox/backtest.db.
	srcDir := filepath.Join(base, "data", "backtest")
	if err := os.MkdirAll(filepath.Join(srcDir, "cache"), 0o755); err != nil {
		t.Fatal(err)
	}
	srcDB := filepath.Join(srcDir, "backtest.db")
	if err := os.WriteFile(srcDB, nil, 0o644); err != nil {
		t.Fatal(err)
	}
	sandboxA := filepath.Join(base, "sandboxA")
	if err := os.MkdirAll(filepath.Join(sandboxA, "cache"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.Link(srcDB, filepath.Join(sandboxA, "backtest.db")); err != nil {
		t.Skipf("hardlinks unsupported: %v", err)
	}
	if _, err := validateSandboxDataDir(sandboxA); err == nil {
		t.Fatalf("expected hardlink to data/backtest/backtest.db rejected")
	}
	if info, err := os.Stat(srcDB); err != nil || info.Size() != 0 {
		t.Fatalf("expected source DB untouched (size=0), got size=%d err=%v", info.Size(), err)
	}

	// (b) Arbitrary external hardlink rejected via link count > 1, while independent copy passes.
	origDB := filepath.Join(base, "outside", "orig.db")
	if err := os.MkdirAll(filepath.Dir(origDB), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(origDB, []byte("sqlite-placeholder"), 0o644); err != nil {
		t.Fatal(err)
	}
	sandboxB := filepath.Join(base, "sandboxB")
	if err := os.MkdirAll(filepath.Join(sandboxB, "cache"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.Link(origDB, filepath.Join(sandboxB, "backtest.db")); err != nil {
		t.Fatal(err)
	}
	if _, err := validateSandboxDataDir(sandboxB); err == nil || !strings.Contains(err.Error(), "hardlinked") {
		t.Fatalf("expected arbitrary hardlinked backtest.db rejected via nlink > 1, got %v", err)
	}

	sandboxCopy := filepath.Join(base, "sandboxCopy")
	if err := os.MkdirAll(filepath.Join(sandboxCopy, "cache"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(sandboxCopy, "backtest.db"), []byte("independent"), 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := validateSandboxDataDir(sandboxCopy); err != nil {
		t.Fatalf("expected independent CoW/file copy accepted, got %v", err)
	}
}

func TestComputePostFillSLRiskAudit_UsesFillTimeSizingEquityWithFloatingLoss(t *testing.T) {
	t0 := time.Date(2026, 4, 1, 0, 0, 0, 0, time.UTC)

	// (a) Direct unit check: $200 initial equity with -$20 floating loss -> EntrySizingEquityUSDT=$180; $2 risk -> 1.111111%.
	sl := []simbroker.SimTradeRecord{{
		Symbol: "ETHUSDT", StrategyID: strategy.StrategyIDSLV2CTA4hLong,
		EntryTime: t0, ExitTime: t0.Add(time.Hour),
		EntryPrice: decimal.NewFromFloat(100), SLPrice: decimal.NewFromFloat(90),
		InitialQty: decimal.NewFromFloat(0.2), NetPnL: decimal.NewFromFloat(-2.0),
		EntrySizingEquityUSDT: decimal.NewFromFloat(180.0),
	}}
	rows := ComputePostFillSLRiskAudit([][]simbroker.SimTradeRecord{sl}, 200.0, 0, 0)
	for _, r := range rows {
		if r.Sleeve == "SLV2" {
			want := (2.0 / 180.0) * 100.0
			if math.Abs(r.AvgActualRiskPctEq-want) > 1e-4 {
				t.Fatalf("expected fill-time sizing equity risk=%.6f%%, got %.6f%%", want, r.AvgActualRiskPctEq)
			}
		}
	}

	// (b) End-to-end SimBroker check: open BTCUSDT with -$20 unrealized loss, then fill ETHUSDT.
	sb := simbroker.NewSimBroker(simbroker.SimBrokerConfig{
		InitialEquityUSDT:     decimal.NewFromFloat(200),
		AccountLeverage:       5.0,
		MaxSlots:              3,
		MaxDailyDrawdownPct:   -0.50,
		EquityModeCompounding: true,
	})
	sb.SetExchangeFilter("BTCUSDT", model.ExchangeFilter{TickSize: decimal.NewFromFloat(0.1), StepSize: decimal.NewFromFloat(0.1)})
	sb.SetExchangeFilter("ETHUSDT", model.ExchangeFilter{TickSize: decimal.NewFromFloat(0.1), StepSize: decimal.NewFromFloat(0.1)})

	ok, err := sb.SubmitLimitEntry(model.OrderIntent{
		ClientOrderID:  "BTC_POS1",
		Symbol:         "BTCUSDT",
		Side:           model.SideLong,
		StrategyID:     strategy.StrategyIDSLV6H8TrendLong,
		EntryOrderType: "MARKET",
		Qty:            decimal.NewFromFloat(1.0),
		SLPrice:        decimal.NewFromFloat(75.0),
		CreatedAt:      t0,
	})
	if !ok || err != nil {
		t.Fatalf("SubmitLimitEntry BTCUSDT failed: ok=%v err=%v", ok, err)
	}
	sb.ProcessCandle(data.HistoricalCandle{
		OpenTime: t0, CloseTime: t0.Add(15*time.Minute - time.Millisecond),
		Symbol: "BTCUSDT", Open: 100, High: 100, Low: 79, Close: 80, // filled at 100, close at 80 -> -$20 floating loss
	}, 1)

	t1 := t0.Add(15 * time.Minute)
	ok, err = sb.SubmitLimitEntry(model.OrderIntent{
		ClientOrderID:  "ETH_POS2",
		Symbol:         "ETHUSDT",
		Side:           model.SideLong,
		StrategyID:     strategy.StrategyIDSLV2CTA4hLong,
		EntryOrderType: "MARKET",
		Qty:            decimal.NewFromFloat(0.2),
		SLPrice:        decimal.NewFromFloat(90.0),
		CreatedAt:      t1,
	})
	if !ok || err != nil {
		t.Fatalf("SubmitLimitEntry ETHUSDT failed: ok=%v err=%v", ok, err)
	}
	sb.ProcessCandle(data.HistoricalCandle{
		OpenTime: t1, CloseTime: t1.Add(15*time.Minute - time.Millisecond),
		Symbol: "ETHUSDT", Open: 100, High: 101, Low: 99, Close: 100, // filled at 100 while BTC has -$20 floating loss
	}, 2)

	t2 := t1.Add(15 * time.Minute)
	sb.ProcessCandle(data.HistoricalCandle{
		OpenTime: t2, CloseTime: t2.Add(15*time.Minute - time.Millisecond),
		Symbol: "ETHUSDT", Open: 99, High: 99, Low: 89, Close: 89,
	}, 3)
	sb.ProcessCandle(data.HistoricalCandle{
		OpenTime: t2, CloseTime: t2.Add(15*time.Minute - time.Millisecond),
		Symbol: "BTCUSDT", Open: 80, High: 80, Low: 74, Close: 74,
	}, 3)

	var ethRec *simbroker.SimTradeRecord
	for i := range sb.ClosedTrades {
		if sb.ClosedTrades[i].Symbol == "ETHUSDT" {
			ethRec = &sb.ClosedTrades[i]
			break
		}
	}
	if ethRec == nil {
		t.Fatalf("expected ETHUSDT closed trade in SimBroker history, got %+v", sb.ClosedTrades)
	}
	sizingEqF, _ := ethRec.EntrySizingEquityUSDT.Float64()
	if sizingEqF >= 185.0 || sizingEqF <= 175.0 {
		t.Fatalf("expected fill-time sizing equity near 180 (including -$20 floating loss), got %.5f", sizingEqF)
	}
	rows2 := ComputePostFillSLRiskAudit([][]simbroker.SimTradeRecord{sb.ClosedTrades}, 200.0, 0, 0)
	for _, r := range rows2 {
		if r.Sleeve == "SLV2" {
			want := (r.AvgActualRiskUSDT / sizingEqF) * 100.0
			if math.Abs(r.AvgActualRiskPctEq-want) > 1e-4 {
				t.Fatalf("expected integrated SLV2 risk=%.6f%% (vs fill-time sizing equity %.5f), got %.6f%%", want, sizingEqF, r.AvgActualRiskPctEq)
			}
			return
		}
	}
	t.Fatalf("missing SLV2 row in integrated audit output")
}

func TestExportModeArtifacts_IncludesEntrySizingEquityColumn(t *testing.T) {
	outDir := t.TempDir()
	now := time.Date(2025, 3, 1, 0, 0, 0, 0, time.UTC)
	variants := []variantSpec{{ID: "S5A_TEST"}}
	outcomes := []sliceOutcome{{
		Label:     "2025",
		Year:      2025,
		VariantID: "S5A_TEST",
		Stress:    1.75,
		Summary:   metrics.BacktestSummary{TotalNetPnL: 10.0},
		RawTrades: []simbroker.SimTradeRecord{{
			Symbol:                "SOLUSDT",
			Side:                  model.SideLong,
			StrategyID:            strategy.StrategyIDSLV2CTA4hLong,
			SignalTime:            now,
			EntryTime:             now,
			ExitTime:              now.Add(4 * time.Hour),
			EntryPrice:            decimal.NewFromInt(100),
			ExitPrice:             decimal.NewFromInt(105),
			SLPrice:               decimal.NewFromInt(95),
			InitialQty:            decimal.NewFromFloat(0.4),
			NetPnL:                decimal.NewFromFloat(1.95),
			FeeTotal:              decimal.NewFromFloat(0.05),
			FundingTotal:          decimal.Zero,
			EntryWasMaker:         true,
			ExitReason:            "TRAILING_STOP",
			EntrySizingEquityUSDT: decimal.NewFromFloat(187.65),
		}},
		DayReturns: map[string]float64{"2025-03-01": 0.01},
	}}

	if _, err := exportModeArtifacts(outDir, "annual", variants, outcomes, []float64{1.75}, 200.0, 449, 0.0002, 0.0005); err != nil {
		t.Fatalf("exportModeArtifacts: %v", err)
	}
	raw, err := os.ReadFile(filepath.Join(outDir, "annual_trades_175x.csv"))
	if err != nil {
		t.Fatalf("ReadFile(annual_trades_175x.csv): %v", err)
	}
	csvText := string(raw)
	if !strings.Contains(csvText, ",entry_sizing_equity_usdt\n") || !strings.Contains(csvText, ",187.6500\n") {
		t.Fatalf("expected entry_sizing_equity_usdt header and 187.6500 row in trades CSV, got:\n%s", csvText)
	}
}
