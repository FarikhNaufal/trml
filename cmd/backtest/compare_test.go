package main

import (
	"path/filepath"
	"testing"
	"time"

	"trml/internal/backtest/metrics"
	"trml/internal/backtest/report"
	"trml/internal/backtest/validation"
)

func TestLoadCompareInput_DirectoryAndCSVAndManifestDiff(t *testing.T) {
	dir := t.TempDir()
	dirA := filepath.Join(dir, "runA")
	dirB := filepath.Join(dir, "runB")
	t0 := time.Date(2026, 2, 1, 8, 0, 0, 0, time.UTC)

	trA := []metrics.AggregatedTrade{{
		SetupID: "A1", TradeKey: "SOLUSDT|LONG|DUO_SLV3|2026-02-01T08:00:00Z",
		Symbol: "SOLUSDT", Side: "LONG", StrategyID: "DUO_SLV3", Sleeve: "SLV3", Regime: metrics.RegimeBTCBull,
		SignalTime: t0, EntryTime: t0.Add(15 * time.Minute), ExitTime: t0.Add(2 * time.Hour),
		RMultiple: -1.0, NetPnL: -5.0, ExitReasons: []string{"STOP_LOSS"},
	}}
	trB := []metrics.AggregatedTrade{{
		SetupID: "B1", TradeKey: "SOLUSDT|LONG|DUO_SLV3|2026-02-01T08:00:00Z",
		Symbol: "SOLUSDT", Side: "LONG", StrategyID: "DUO_SLV3", Sleeve: "SLV3", Regime: metrics.RegimeBTCBull,
		SignalTime: t0, EntryTime: t0.Add(15 * time.Minute), ExitTime: t0.Add(2 * time.Hour),
		RMultiple: +2.0, NetPnL: +10.0, ExitReasons: []string{"TRAILING_STOP"},
	}}

	if err := report.WriteSetupsCSV(filepath.Join(dirA, "setups.csv"), trA); err != nil {
		t.Fatal(err)
	}
	if err := report.WriteManifestJSON(filepath.Join(dirA, "manifest.json"), report.RunManifest{
		RunID: "A", ConfigHash: "cfgA", TradingConfig: map[string]any{"sl_cap": 0.08},
	}); err != nil {
		t.Fatal(err)
	}
	if err := report.WriteSetupsCSV(filepath.Join(dirB, "setups.csv"), trB); err != nil {
		t.Fatal(err)
	}
	if err := report.WriteManifestJSON(filepath.Join(dirB, "manifest.json"), report.RunManifest{
		RunID: "B", ConfigHash: "cfgB", TradingConfig: map[string]any{"sl_cap": 0.10},
	}); err != nil {
		t.Fatal(err)
	}

	gotA, manA, lblA, err := loadCompareInput(dirA)
	if err != nil {
		t.Fatalf("loadCompareInput(dirA) failed: %v", err)
	}
	gotB, manB, lblB, err := loadCompareInput(filepath.Join(dirB, "setups.csv"))
	if err != nil {
		t.Fatalf("loadCompareInput(setups.csv) failed: %v", err)
	}
	cmp := validation.CompareBacktestRuns(validation.CompareConfig{
		LabelA: lblA, LabelB: lblB, TradesA: gotA, TradesB: gotB,
		ManifestA: manA, ManifestB: manB, BlockDays: 2, BootstrapIterations: 500, Seed: 42,
	})
	if cmp.Overall.CommonCount != 1 || cmp.Overall.DeltaR != 3.0 {
		t.Fatalf("unexpected directory/CSV compare overall: %+v", cmp.Overall)
	}
	if len(cmp.ConfigDiffs) == 0 {
		t.Fatalf("expected manifest config diffs between runA and runB")
	}
}
