package posactor

import (
	"context"
	"testing"
	"time"

	"github.com/shopspring/decimal"
	"trml/internal/model"
)

func TestSLV7Short_ActorMonotonicTrailAndClose(t *testing.T) {
	now := time.Date(2026, 6, 10, 16, 0, 0, 0, time.UTC)
	actor, faulty := newTestFaultyActor(t, 1000, now, true)
	actor.cfg.GetExchangeFilterFn = func(symbol string) (model.ExchangeFilter, bool) {
		return model.ExchangeFilter{
			TickSize:    decimal.NewFromFloat(0.01),
			StepSize:    decimal.NewFromFloat(0.1),
			MinQty:      decimal.NewFromFloat(0.1),
			MinNotional: decimal.NewFromFloat(5.0),
		}, true
	}

	// Open a SHORT SLV7_IDIO8H_S position
	ok, err := actor.SubmitEntry(model.OrderIntent{
		ClientOrderID:  "SLV7_ACT_1",
		Symbol:         "DOGEUSDT",
		Side:           model.SideShort,
		StrategyID:     "SLV7_IDIO8H_S",
		EntryOrderType: "MARKET",
		Qty:            decimal.NewFromInt(10),
		LimitPrice:     decimal.NewFromFloat(10.0),
		SLPrice:        decimal.NewFromFloat(10.8),
		CreatedAt:      now,
	})
	if !ok || err != nil {
		t.Fatalf("SubmitEntry failed: ok=%v err=%v", ok, err)
	}
	actor.WaitIdle()

	// Reject mismatched strategy
	if actor.UpdateStrategyTrailingSL("DOGEUSDT", "SLV6_H8TREND_L", decimal.NewFromFloat(9.5), decimal.NewFromFloat(8.5)) {
		t.Fatalf("expected strategy mismatch to reject trailing SL update")
	}
	// Reject widening upward
	if actor.UpdateStrategyTrailingSL("DOGEUSDT", "SLV7_IDIO8H_S", decimal.NewFromFloat(11.0), decimal.NewFromFloat(8.5)) {
		t.Fatalf("expected looser short SL to be rejected")
	}
	// Advance mark price to 8.50 so downward short trailing SL 9.50 does not cross LastMarkPrice.
	actor.OnRealtimeTick("DOGEUSDT", 0, 0, 8.50, 0, 0, false, now.Add(time.Second))
	actor.WaitIdle()

	// Tighten downward cleanly
	if !actor.UpdateStrategyTrailingSL("DOGEUSDT", "SLV7_IDIO8H_S", decimal.NewFromFloat(9.50), decimal.NewFromFloat(8.50)) {
		t.Fatalf("expected valid downward short trailing SL update")
	}
	positions := actor.GetActivePositions()
	if len(positions) != 1 || positions[0].SLPrice > 9.51 {
		t.Fatalf("expected SL tightened <= 9.51, got %+v", positions)
	}

	// Close with structural reason
	if !actor.ClosePositionByStrategy("DOGEUSDT", "SLV7_IDIO8H_S", "IDIO8H_RATIO_EMA50_EXIT", decimal.NewFromFloat(8.50), now) {
		t.Fatalf("expected ClosePositionByStrategy to succeed")
	}
	if len(actor.GetActivePositions()) != 0 {
		t.Fatalf("expected position flat after ClosePositionByStrategy, got %+v", actor.GetActivePositions())
	}
	faulty.mu.Lock()
	closes := len(faulty.marketCloses)
	faulty.mu.Unlock()
	if closes == 0 {
		t.Fatalf("expected MarketClose dispatched on adapter")
	}

	// Verify -2021 immediate trigger on SHORT trailing stop triggers guarded fallback close
	actor2, faulty2 := newTestFaultyActor(t, 1000, now, true)
	actor2.cfg.GetExchangeFilterFn = actor.cfg.GetExchangeFilterFn
	ok2, err2 := actor2.SubmitEntry(model.OrderIntent{
		ClientOrderID:  "SLV7_ACT_2",
		Symbol:         "LINKUSDT",
		Side:           model.SideShort,
		StrategyID:     "SLV7_IDIO8H_S",
		EntryOrderType: "MARKET",
		Qty:            decimal.NewFromInt(10),
		LimitPrice:     decimal.NewFromFloat(10.0),
		SLPrice:        decimal.NewFromFloat(10.8),
		CreatedAt:      now,
	})
	if !ok2 || err2 != nil {
		t.Fatalf("SubmitEntry 2 failed: ok=%v err=%v", ok2, err2)
	}
	actor2.WaitIdle()
	// Advance mark price to 9.40 so candidate SL 9.50 is valid before in-flight spike to 9.60.
	actor2.OnRealtimeTick("LINKUSDT", 0, 0, 9.40, 0, 0, false, now.Add(time.Second))
	actor2.WaitIdle()
	faulty2.mu.Lock()
	faulty2.onPlaceStop = func(ctx context.Context, req StopOrderRequest) (bool, StopOrderResult, error) {
		actor2.callSync(func(st *actorState) {
			if p := st.sym("LINKUSDT").Position; p != nil {
				p.LastMarkPrice = decimal.NewFromFloat(9.60)
			}
		})
		return true, StopOrderResult{ImmediateTrigger: true}, context.DeadlineExceeded
	}
	faulty2.mu.Unlock()
	// Candidate SL 9.50 is valid at currentPrice 9.40, then mark spikes to 9.60 in-flight -> immediate trigger must close!
	actor2.UpdateStrategyTrailingSL("LINKUSDT", "SLV7_IDIO8H_S", decimal.NewFromFloat(9.50), decimal.NewFromFloat(9.40))
	if len(actor2.GetActivePositions()) != 0 {
		t.Fatalf("expected immediate trigger -2021 fallback to close SHORT position")
	}
}
