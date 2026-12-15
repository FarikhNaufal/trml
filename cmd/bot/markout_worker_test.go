package main

import (
	"context"
	"math"
	"testing"
	"time"

	"github.com/shopspring/decimal"
	"trml/internal/model"
	"trml/internal/storage"
)

func TestResolvePendingOrderMarkouts_CausalHorizonsAndDeduplication(t *testing.T) {
	db, err := storage.OpenDB(":memory:")
	if err != nil {
		t.Fatalf("OpenDB failed: %v", err)
	}
	defer func() { _ = db.Close() }()

	repo := storage.NewRepository(db)
	ctx := context.Background()
	subAt := time.Date(2026, 12, 10, 8, 0, 0, 0, time.UTC)

	// Two orders on the same symbol (1 LONG filled, 1 LONG expired) -> must trigger only 1 fetch per sweep
	orders := []model.ExecutionOrderLifecycle{
		{
			ClientOrderID:  "ORD_LONG_FILLED",
			Mode:           "DRY_RUN",
			Symbol:         "ETHUSDT",
			Side:           "LONG",
			StrategyID:     "SLV2_CTA4H_L_100M",
			OrderType:      "LIMIT",
			SignalPrice:    decimal.NewFromFloat(100.0),
			LimitPrice:     decimal.NewFromFloat(99.5),
			TargetQty:      decimal.NewFromFloat(1.0),
			FilledQty:      decimal.NewFromFloat(1.0),
			AvgFillPrice:   decimal.NewFromFloat(99.5),
			Status:         "FILLED",
			TerminalReason: "FILLED",
			SubmittedAt:    subAt,
		},
		{
			ClientOrderID:  "ORD_LONG_EXPIRED",
			Mode:           "DRY_RUN",
			Symbol:         "ETHUSDT",
			Side:           "LONG",
			StrategyID:     "SLV2_CTA4H_L_100M",
			OrderType:      "LIMIT",
			SignalPrice:    decimal.NewFromFloat(100.0),
			LimitPrice:     decimal.NewFromFloat(99.5),
			TargetQty:      decimal.NewFromFloat(1.0),
			FilledQty:      decimal.Zero,
			Status:         "EXPIRED",
			TerminalReason: "TIMEOUT",
			SubmittedAt:    subAt,
		},
	}
	for _, ord := range orders {
		if err := repo.UpsertExecutionOrderLifecycle(ctx, ord); err != nil {
			t.Fatalf("upsert failed: %v", err)
		}
	}

	// Build closed 1h klines ending at subAt+24h (CloseTime uses Binance xx:59:59.999Z)
	buildKlines := func(numHours int) []model.Candle {
		out := make([]model.Candle, 0, numHours)
		for i := 0; i < numHours; i++ {
			op := subAt.Add(time.Duration(i) * time.Hour)
			cl := op.Add(time.Hour).Add(-time.Millisecond)
			px := 100.0 + float64(i+1)*0.5 // +50 bps/hour: 1h=+50, 4h=+200, 24h=+1200 bps
			out = append(out, model.Candle{
				OpenTime:  op,
				CloseTime: cl,
				Close:     px,
			})
		}
		return out
	}

	fetchCalls := 0
	// Pass 1 at subAt + 4h10m: must resolve 1h (+50 bps) & 4h (+200 bps), ignore still-forming 5h bar, leave 24h NULL.
	barsPass1 := buildKlines(5) // includes bar 4 ending at subAt+4:59:59.999Z (unclosed at 4h10m!)
	n1 := resolvePendingOrderMarkouts(ctx, repo, func(ctx context.Context, symbol, interval string, limit int) ([]model.Candle, error) {
		fetchCalls++
		return barsPass1, nil
	}, "DRY_RUN", subAt.Add(4*time.Hour+10*time.Minute), 50)
	if fetchCalls != 1 {
		t.Fatalf("expected deduplicated 1 fetch call for 2 ETHUSDT orders, got %d", fetchCalls)
	}
	if n1 != 2 {
		t.Fatalf("expected 2 orders updated in pass 1, got %d", n1)
	}

	got1, err := repo.GetExecutionOrderLifecycles(ctx, "DRY_RUN", subAt.Add(-time.Hour), subAt.Add(time.Hour))
	if err != nil || len(got1) != 2 {
		t.Fatalf("GetExecutionOrderLifecycles pass 1 failed: len=%d err=%v", len(got1), err)
	}
	for _, g := range got1 {
		if g.Markout1hBps == nil || math.Abs(*g.Markout1hBps-50.0) > 1e-6 {
			t.Fatalf("%s expected 1h markout 50 bps, got %v", g.ClientOrderID, g.Markout1hBps)
		}
		if g.Markout4hBps == nil || math.Abs(*g.Markout4hBps-200.0) > 1e-6 {
			t.Fatalf("%s expected 4h markout 200 bps, got %v", g.ClientOrderID, g.Markout4hBps)
		}
		if g.Markout24hBps != nil {
			t.Fatalf("%s expected 24h markout still nil at 4h10m, got %v", g.ClientOrderID, *g.Markout24hBps)
		}
	}

	// Pass 2 at subAt + 24h30m: resolves 24h (+1200 bps) without touching existing 1h/4h.
	barsPass2 := buildKlines(25)
	n2 := resolvePendingOrderMarkouts(ctx, repo, func(ctx context.Context, symbol, interval string, limit int) ([]model.Candle, error) {
		return barsPass2, nil
	}, "DRY_RUN", subAt.Add(24*time.Hour+30*time.Minute), 50)
	if n2 != 2 {
		t.Fatalf("expected 2 orders updated in pass 2, got %d", n2)
	}

	got2, err := repo.GetExecutionOrderLifecycles(ctx, "DRY_RUN", subAt.Add(-time.Hour), subAt.Add(time.Hour))
	if err != nil || len(got2) != 2 {
		t.Fatalf("GetExecutionOrderLifecycles pass 2 failed: len=%d err=%v", len(got2), err)
	}
	for _, g := range got2 {
		if g.Markout24hBps == nil || math.Abs(*g.Markout24hBps-1200.0) > 1e-6 {
			t.Fatalf("%s expected 24h markout 1200 bps, got %v", g.ClientOrderID, g.Markout24hBps)
		}
	}
}
