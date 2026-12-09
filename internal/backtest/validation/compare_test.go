package validation

import (
	"math"
	"strings"
	"testing"
	"time"

	"trml/internal/backtest/metrics"
)

func TestRunDailyBlockBootstrapMonteCarlo_PreservesSameDayLossCluster(t *testing.T) {
	t0 := time.Date(2026, 2, 1, 0, 0, 0, 0, time.UTC)
	var trades []metrics.AggregatedTrade

	// Day 0 has 3 simultaneous correlated losing exits (-15 USDT each = -45 USDT = 45% equity shock).
	for i := 0; i < 3; i++ {
		trades = append(trades, metrics.AggregatedTrade{
			SetupID:  "CLUSTER",
			Symbol:   "SOLUSDT",
			ExitTime: t0.Add(time.Duration(i+1) * time.Hour),
			NetPnL:   -15.0,
		})
	}
	// Days 1..25 have steady small +3 USDT wins once per day.
	for d := 1; d <= 25; d++ {
		trades = append(trades, metrics.AggregatedTrade{
			SetupID:  "WIN",
			Symbol:   "ETHUSDT",
			ExitTime: t0.Add(time.Duration(d)*24*time.Hour + 2*time.Hour),
			NetPnL:   3.0,
		})
	}

	bb1 := RunDailyBlockBootstrapMonteCarlo(trades, 100.0, 1000, 5, 42, false)
	bb2 := RunDailyBlockBootstrapMonteCarlo(trades, 100.0, 1000, 5, 42, false)
	iid := RunMonteCarlo(ExtractPnlsFromTrades(trades), 100.0, 1000, 42)

	if bb1.Method != "DAILY_BLOCK_BOOTSTRAP_ADDITIVE" || bb1.BlockDays != 5 {
		t.Fatalf("unexpected block bootstrap metadata: %+v", bb1)
	}
	if bb1 != bb2 {
		t.Fatalf("expected deterministic daily block bootstrap, got %+v vs %+v", bb1, bb2)
	}
	// Because the 3x -15 losses on day 0 are locked inside the same calendar day block and can cluster,
	// block-bootstrap P95 DD must capture heavy clustered drawdown (>= iid P95 DD).
	if bb1.P95MaxDDPct < 44.9 || bb1.P95MaxDDPct < iid.P95MaxDDPct-1e-6 {
		t.Fatalf("expected block bootstrap P95 DD (%.2f%%) >= 45%% cluster shock and >= IID (%.2f%%)",
			bb1.P95MaxDDPct, iid.P95MaxDDPct)
	}
}

func ExtractPnlsFromTrades(trades []metrics.AggregatedTrade) []float64 {
	out := make([]float64, len(trades))
	for i, tr := range trades {
		out[i] = tr.NetPnL
	}
	return out
}

func TestCompareBacktestRuns_DecompositionMBBAndManifestDiff(t *testing.T) {
	t0 := time.Date(2026, 3, 1, 0, 0, 0, 0, time.UTC)
	sig1 := t0.Add(4 * time.Hour)
	sig2 := t0.Add(28 * time.Hour)
	sig3 := t0.Add(52 * time.Hour)

	tradesA := []CompareTrade{
		{
			TradeKey: "SOLUSDT|LONG|DUO_SLV3|2026-03-01T04:00:00Z", Symbol: "SOLUSDT", Side: "LONG",
			StrategyID: "DUO_SLV3", Sleeve: "SLV3", Regime: metrics.RegimeBTCBull,
			SignalTime: sig1, EntryTime: sig1.Add(15 * time.Minute), ExitTime: sig1.Add(2 * time.Hour),
			RMultiple: -1.0, ExitReason: "STOP_LOSS",
		},
		{
			TradeKey: "ETHUSDT|SHORT|DUO_SLV2|2026-03-02T04:00:00Z", Symbol: "ETHUSDT", Side: "SHORT",
			StrategyID: "DUO_SLV2", Sleeve: "SLV2", Regime: metrics.RegimeBTCChopVol,
			SignalTime: sig2, EntryTime: sig2.Add(15 * time.Minute), ExitTime: sig2.Add(3 * time.Hour),
			RMultiple: -2.0, ExitReason: "STOP_LOSS",
		},
		// Extra same-day loss in A triggers CB-R <= -3.0R on 2026-03-02
		{
			TradeKey: "DOGEUSDT|SHORT|DUO_SLV2|2026-03-02T08:00:00Z", Symbol: "DOGEUSDT", Side: "SHORT",
			StrategyID: "DUO_SLV2", Sleeve: "SLV2", Regime: metrics.RegimeBTCChopVol,
			SignalTime: sig2.Add(4 * time.Hour), EntryTime: sig2.Add(5 * time.Hour), ExitTime: sig2.Add(8 * time.Hour),
			RMultiple: -1.5, ExitReason: "STOP_LOSS",
		},
	}

	tradesB := []CompareTrade{
		// Common key improved from -1.0R to +1.5R
		{
			TradeKey: "SOLUSDT|LONG|DUO_SLV3|2026-03-01T04:00:00Z", Symbol: "SOLUSDT", Side: "LONG",
			StrategyID: "DUO_SLV3", Sleeve: "SLV3", Regime: metrics.RegimeBTCBull,
			SignalTime: sig1, EntryTime: sig1.Add(15 * time.Minute), ExitTime: sig1.Add(2 * time.Hour),
			RMultiple: +1.5, ExitReason: "TRAILING_STOP",
		},
		// Removed ETHUSDT & DOGEUSDT; Added AVAXUSDT in SLV3
		{
			TradeKey: "AVAXUSDT|LONG|DUO_SLV3|2026-03-03T04:00:00Z", Symbol: "AVAXUSDT", Side: "LONG",
			StrategyID: "DUO_SLV3", Sleeve: "SLV3", Regime: metrics.RegimeBTCBull,
			SignalTime: sig3, EntryTime: sig3.Add(15 * time.Minute), ExitTime: sig3.Add(4 * time.Hour),
			RMultiple: +2.0, ExitReason: "TRAILING_STOP",
		},
	}

	res := CompareBacktestRuns(CompareConfig{
		LabelA:  "E0",
		LabelB:  "T1",
		TradesA: tradesA,
		TradesB: tradesB,
		ManifestA: map[string]any{
			"config": map[string]any{"sl_cap": 0.08, "leverage": 5},
		},
		ManifestB: map[string]any{
			"config": map[string]any{"sl_cap": 0.10, "leverage": 5},
		},
		BlockDays:           2,
		BootstrapIterations: 1000,
		Seed:                42,
	})

	if res.Overall.CommonCount != 1 || res.Overall.AddedCount != 1 || res.Overall.RemovedCount != 2 {
		t.Fatalf("unexpected pairing counts: %+v", res.Overall)
	}
	if math.Abs(res.Overall.CommonDeltaR-2.5) > 1e-9 || math.Abs(res.Overall.AddedR-2.0) > 1e-9 || math.Abs(res.Overall.RemovedR-(-3.5)) > 1e-9 {
		t.Fatalf("unexpected R decomposition: %+v", res.Overall)
	}
	if math.Abs(res.Overall.DeltaR-8.0) > 1e-9 {
		t.Fatalf("expected DeltaR +8.0R (-4.5R -> +3.5R), got %+v", res.Overall)
	}
	if res.ClusterTail.BadDaysA != 1 || res.ClusterTail.BadDaysB != 0 {
		t.Fatalf("expected BadDaysA=1 (2026-03-02 = -3.5R) and BadDaysB=0, got %+v", res.ClusterTail)
	}
	if len(res.ConfigDiffs) != 1 || res.ConfigDiffs[0].Key != "config.sl_cap" {
		t.Fatalf("unexpected manifest diffs: %+v", res.ConfigDiffs)
	}
	if res.PairedMBB.Iterations != 1000 || math.Abs(res.PairedMBB.ObservedDeltaR-8.0) > 1e-9 {
		t.Fatalf("unexpected paired MBB: %+v", res.PairedMBB)
	}

	md := FormatCompareMarkdown(res)
	if !strings.Contains(md, "Paired Daily-R Moving-Block Bootstrap") || !strings.Contains(md, "config.sl_cap") {
		t.Fatalf("formatted markdown missing expected sections:\n%s", md)
	}
}
