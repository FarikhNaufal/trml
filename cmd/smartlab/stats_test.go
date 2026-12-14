package main

import (
	"math"
	"testing"
	"time"

	"github.com/shopspring/decimal"
	"trml/internal/backtest/simbroker"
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
