package validation

import (
	"math"
	"testing"
	"time"

	"github.com/shopspring/decimal"
	"trml/internal/backtest/simbroker"
)

func TestComputeDailyMTMBootstrapDD95Deterministic(t *testing.T) {
	rets := []float64{-0.02, 0.01, -0.03, 0.015, -0.01, 0.02, -0.025, 0.005}
	got1 := ComputeDailyMTMBootstrapDD95(rets, 500, 3, 42)
	got2 := ComputeDailyMTMBootstrapDD95(rets, 500, 3, 42)
	if got1 <= 0 || got1 > 100 {
		t.Fatalf("unexpected DD95 value: %f", got1)
	}
	if math.Abs(got1-got2) > 1e-12 {
		t.Fatalf("expected deterministic output, got %f vs %f", got1, got2)
	}
	if ComputeDailyMTMBootstrapDD95(nil, 500, 3, 42) != 0 {
		t.Fatalf("expected 0 for empty returns")
	}
}

func TestComputeSliceNormalizedDD95ResetsPerSlice(t *testing.T) {
	// Year 1 triples capital (200 -> 600). Year 2 resets to 200 and loses 20 (-10% of 200, NOT -3.3% of 600).
	y1 := []simbroker.SimTradeRecord{
		{ID: "1", Symbol: "BTCUSDT", ExitTime: time.Date(2024, 6, 1, 0, 0, 0, 0, time.UTC), NetPnL: decimal.NewFromInt(400)},
	}
	y2 := []simbroker.SimTradeRecord{
		{ID: "2", Symbol: "BTCUSDT", ExitTime: time.Date(2025, 6, 1, 0, 0, 0, 0, time.UTC), NetPnL: decimal.NewFromInt(-20)},
	}
	ddReset := ComputeSliceNormalizedDD95([][]simbroker.SimTradeRecord{y1, y2}, 200, 500, 1, 42)
	if ddReset < 9.9 {
		t.Fatalf("expected slice-normalized DD95 to reflect resetting 10%% loss per slice, got %f", ddReset)
	}
}

func TestComputePairedBlockBootstrap(t *testing.T) {
	dates := []string{"2026-01-01", "2026-01-02", "2026-01-03", "2026-01-04", "2026-01-05"}
	cand := map[string]float64{"2026-01-01": 0.01, "2026-01-02": 0.02, "2026-01-03": 0.005, "2026-01-04": 0.01, "2026-01-05": 0.015}
	ctrl := map[string]float64{"2026-01-01": 0.005, "2026-01-02": 0.01, "2026-01-03": 0.002, "2026-01-04": 0.005, "2026-01-05": 0.01}

	res := ComputePairedBlockBootstrap(dates, cand, ctrl, 2, 1000, 42)
	if res.NumDays != 5 || res.MeanDiffBps <= 0 || res.PctLeZero != 0 {
		t.Fatalf("expected strictly positive paired diff, got %+v", res)
	}
	if res.CI95LoBps > res.MeanDiffBps || res.CI95HiBps < res.MeanDiffBps {
		t.Fatalf("expected mean within 95%% CI, got %+v", res)
	}
}
