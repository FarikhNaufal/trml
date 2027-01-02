package posactor

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/shopspring/decimal"
	"trml/internal/broker/protection"
	"trml/internal/model"
)

// FaultyExchangeAdapter wraps SimExchangeAdapter with programmable fault injection for adversarial testing.
type FaultyExchangeAdapter struct {
	*SimExchangeAdapter
	mu              sync.Mutex
	onPlaceEntry    func(ctx context.Context, intent model.OrderIntent) (bool, PlaceEntryResult, error)
	onCancelOrder   func(ctx context.Context, symbol string, eid int64, cid string) (bool, OrderQueryResult, error)
	onQueryOrder    func(ctx context.Context, symbol string, eid int64, cid string) (bool, OrderQueryResult, error)
	onPlaceStop     func(ctx context.Context, req StopOrderRequest) (bool, StopOrderResult, error)
	onMarketClose   func(ctx context.Context, req MarketCloseRequest) (bool, MarketCloseResult, error)
	onFetchClosed   func(ctx context.Context, req ClosedTradeLookupRequest) (*ClosedTradeFillSummary, error)
	isSimOverride   *bool
	placedStopReqs  []StopOrderRequest
	canceledStopIDs []int64
	marketCloses    []MarketCloseRequest
}

func (f *FaultyExchangeAdapter) IsSimulated() bool {
	if f.isSimOverride != nil {
		return *f.isSimOverride
	}
	return f.SimExchangeAdapter.IsSimulated()
}

func (f *FaultyExchangeAdapter) PlaceEntryOrder(ctx context.Context, intent model.OrderIntent) (PlaceEntryResult, error) {
	f.mu.Lock()
	hook := f.onPlaceEntry
	f.mu.Unlock()
	if hook != nil {
		if handled, res, err := hook(ctx, intent); handled {
			return res, err
		}
	}
	return f.SimExchangeAdapter.PlaceEntryOrder(ctx, intent)
}

func (f *FaultyExchangeAdapter) CancelOrder(ctx context.Context, symbol string, eid int64, cid string) (OrderQueryResult, error) {
	f.mu.Lock()
	hook := f.onCancelOrder
	f.mu.Unlock()
	if hook != nil {
		if handled, res, err := hook(ctx, symbol, eid, cid); handled {
			return res, err
		}
	}
	return f.SimExchangeAdapter.CancelOrder(ctx, symbol, eid, cid)
}

func (f *FaultyExchangeAdapter) QueryOrder(ctx context.Context, symbol string, eid int64, cid string) (OrderQueryResult, error) {
	f.mu.Lock()
	hook := f.onQueryOrder
	f.mu.Unlock()
	if hook != nil {
		if handled, res, err := hook(ctx, symbol, eid, cid); handled {
			return res, err
		}
	}
	return f.SimExchangeAdapter.QueryOrder(ctx, symbol, eid, cid)
}

func (f *FaultyExchangeAdapter) PlaceStopOrder(ctx context.Context, req StopOrderRequest) (StopOrderResult, error) {
	f.mu.Lock()
	f.placedStopReqs = append(f.placedStopReqs, req)
	hook := f.onPlaceStop
	f.mu.Unlock()
	if hook != nil {
		if handled, res, err := hook(ctx, req); handled {
			return res, err
		}
	}
	return f.SimExchangeAdapter.PlaceStopOrder(ctx, req)
}

func (f *FaultyExchangeAdapter) CancelStopOrder(ctx context.Context, symbol string, algoID int64, clientAlgoID string) error {
	f.mu.Lock()
	f.canceledStopIDs = append(f.canceledStopIDs, algoID)
	f.mu.Unlock()
	return f.SimExchangeAdapter.CancelStopOrder(ctx, symbol, algoID, clientAlgoID)
}

func (f *FaultyExchangeAdapter) MarketClose(ctx context.Context, req MarketCloseRequest) (MarketCloseResult, error) {
	f.mu.Lock()
	f.marketCloses = append(f.marketCloses, req)
	hook := f.onMarketClose
	f.mu.Unlock()
	if hook != nil {
		if handled, res, err := hook(ctx, req); handled {
			return res, err
		}
	}
	return f.SimExchangeAdapter.MarketClose(ctx, req)
}

func (f *FaultyExchangeAdapter) FetchClosedTradePnL(ctx context.Context, req ClosedTradeLookupRequest) (*ClosedTradeFillSummary, error) {
	f.mu.Lock()
	hook := f.onFetchClosed
	f.mu.Unlock()
	if hook != nil {
		return hook(ctx, req)
	}
	return f.SimExchangeAdapter.FetchClosedTradePnL(ctx, req)
}

func newTestFaultyActor(t *testing.T, equity float64, now time.Time, syncIO bool) (*Actor, *FaultyExchangeAdapter) {
	t.Helper()
	sim := NewSimExchangeAdapter(SimExchangeConfig{
		InitialBalance: decimal.NewFromFloat(equity),
		Leverage:       5,
		MakerFeeRate:   0.0002,
		TakerFeeRate:   0.0005,
		SlippageRate:   0.0005,
	})
	sim.SetNowFn(func() time.Time { return now })
	faulty := &FaultyExchangeAdapter{SimExchangeAdapter: sim}
	actor := NewActor(Config{
		Mode:                "DRY_RUN",
		MaxSlots:            6,
		AccountLeverage:     5,
		InitialEquity:       decimal.NewFromFloat(equity),
		MaxPeakDrawdownPct:  -0.25,
		MaxDailyDrawdownPct: -0.05,
		HardCaps:            protection.DefaultHardRiskCaps(),
		MakerFeeRate:        0.0002,
		TakerFeeRate:        0.0005,
		SlippageRate:        0.0005,
		LimitOrderTimeout:   4 * time.Hour,
		NowFn:               func() time.Time { return now },
		SyncIO:              syncIO,
	}, faulty, nil)
	t.Cleanup(func() { actor.Close() })
	return actor, faulty
}

// 1. P0-01: Stale repair response arriving after newer trailing ACK never rolls back SL.
func TestAdversarial_P001_StaleRepairAfterNewerTrailACKNeverRollsBackSL(t *testing.T) {
	now := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)
	actor, faulty := newTestFaultyActor(t, 1000, now, false)

	entered := make(chan struct{})
	release := make(chan struct{})
	var firstOnce sync.Once
	faulty.onPlaceStop = func(ctx context.Context, req StopOrderRequest) (bool, StopOrderResult, error) {
		isFirst := false
		firstOnce.Do(func() { isFirst = true })
		if isFirst {
			close(entered)
			<-release
			return true, StopOrderResult{AlgoID: 111, ClientAlgoID: req.ClientAlgoID}, nil
		}
		return false, StopOrderResult{}, nil
	}

	ok, err := actor.SubmitEntry(model.OrderIntent{
		ClientOrderID:  "BOT_P001_1",
		Symbol:         "SOLUSDT",
		Side:           model.SideLong,
		StrategyID:     "SLV6_H8TREND_L",
		EntryOrderType: "MARKET",
		Qty:            decimal.NewFromInt(1),
		LimitPrice:     decimal.NewFromInt(100),
		SLPrice:        decimal.NewFromInt(95),
		CreatedAt:      now,
	})
	if !ok || err != nil {
		t.Fatalf("submit failed: ok=%v err=%v", ok, err)
	}
	<-entered

	// Trailing while initial stop is InFlight MUST be serialized (rejected cleanly, never racing!).
	if actor.UpdateStrategyTrailingSL("SOLUSDT", "SLV6_H8TREND_L", decimal.NewFromInt(101), decimal.NewFromInt(105)) {
		t.Fatal("trailing must not race with an in-flight stop operation")
	}

	close(release)
	actor.WaitIdle()

	// Advance mark price to 105 so profit-side trailing SL 101 does not cross LastMarkPrice.
	actor.OnRealtimeTick("SOLUSDT", 0, 0, 105, 0, 0, false, now.Add(time.Second))
	actor.WaitIdle()

	// Now position is Protected at 95 -> trail cleanly to 101.
	if !actor.UpdateStrategyTrailingSL("SOLUSDT", "SLV6_H8TREND_L", decimal.NewFromInt(101), decimal.NewFromInt(105)) {
		t.Fatal("expected trailing SL to succeed once initial stop confirmed")
	}
	actor.WaitIdle()

	snap := actor.InspectSymbol("SOLUSDT")
	if !snap.StopPrice.Equal(decimal.NewFromInt(101)) || snap.State != PosStateProtected {
		t.Fatalf("expected SL=101 Protected, got %+v", snap)
	}

	// Simulate stale out-of-order response from old PlanSeq/Generation arriving late.
	actor.onStopOpComplete("SOLUSDT", snap.Generation, 1, StopOrderRequest{
		Symbol:    "SOLUSDT",
		ExitSide:  model.SideShort,
		Qty:       decimal.NewFromInt(1),
		StopPrice: decimal.NewFromInt(90),
	}, 0, "", StopOrderResult{AlgoID: 999, ClientAlgoID: "stale_90"}, nil, false, "STALE_REPAIR", false)
	actor.WaitIdle()

	after := actor.InspectSymbol("SOLUSDT")
	if !after.StopPrice.Equal(decimal.NewFromInt(101)) {
		t.Fatalf("stale repair rolled back SL! want 101 got %s", after.StopPrice)
	}
	faulty.mu.Lock()
	canceled := faulty.canceledStopIDs
	faulty.mu.Unlock()
	foundCancel := false
	for _, id := range canceled {
		if id == 999 {
			foundCancel = true
		}
	}
	if !foundCancel {
		t.Fatalf("expected stale orphan stop 999 to be canceled, got canceled=%v", canceled)
	}
}

// 2. P0-02: Structural exit retained across 3 timeouts and retried durably on 4th attempt.
func TestAdversarial_P002_StructuralExitRetriedDurablyAfterThreeTimeouts(t *testing.T) {
	now := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)
	actor, faulty := newTestFaultyActor(t, 1000, now, true)

	ok, err := actor.SubmitEntry(model.OrderIntent{
		ClientOrderID:  "BOT_P002_1",
		Symbol:         "SOLUSDT",
		Side:           model.SideLong,
		StrategyID:     "SLV6_H8TREND_L",
		EntryOrderType: "MARKET",
		Qty:            decimal.NewFromInt(1),
		LimitPrice:     decimal.NewFromInt(100),
		SLPrice:        decimal.NewFromInt(95),
		CreatedAt:      now,
	})
	if !ok || err != nil {
		t.Fatalf("submit failed: %v", err)
	}

	attempts := 0
	faulty.onMarketClose = func(ctx context.Context, req MarketCloseRequest) (bool, MarketCloseResult, error) {
		attempts++
		if attempts <= 3 {
			return true, MarketCloseResult{Uncertain: true}, errors.New("timeout")
		}
		return false, MarketCloseResult{}, nil
	}

	actor.ClosePositionByStrategy("SOLUSDT", "SLV6_H8TREND_L", "H8_EMA50_EXIT", decimal.NewFromInt(102), now)
	for i := 1; i <= 3; i++ {
		now = now.Add(35 * time.Second)
		actor.CheckTimeouts(now)
	}
	actor.WaitIdle()

	snap := actor.InspectSymbol("SOLUSDT")
	if snap.HasPosition {
		t.Fatalf("expected position closed on 4th durable retry, still open: %+v", snap)
	}
	if attempts != 4 {
		t.Fatalf("expected 4 close attempts, got %d", attempts)
	}
}

// 3. P0.1: Stale LONG exit never closes a flipped SHORT position.
func TestAdversarial_P01_StaleLongExitNeverClosesFlippedShort(t *testing.T) {
	now := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)
	actor, faulty := newTestFaultyActor(t, 1000, now, true)

	_, err := actor.SubmitEntry(model.OrderIntent{
		ClientOrderID:  "BOT_FLIP_L",
		Symbol:         "SOLUSDT",
		Side:           model.SideLong,
		StrategyID:     "SLV6_H8TREND_L",
		EntryOrderType: "MARKET",
		Qty:            decimal.NewFromInt(1),
		LimitPrice:     decimal.NewFromInt(100),
		SLPrice:        decimal.NewFromInt(95),
		CreatedAt:      now,
	})
	if err != nil {
		t.Fatalf("submit failed: %v", err)
	}

	// Simulate exchange flip to SHORT without flat frame.
	actor.OnAccountSnapshot(AccountSnapshot{
		WalletBalance: decimal.NewFromInt(1000),
		Positions: map[string]ExchangePosition{
			"SOLUSDT": {Symbol: "SOLUSDT", Side: model.SideShort, Qty: decimal.NewFromInt(1), EntryPrice: decimal.NewFromInt(105)},
		},
		EventTime:      now,
		IsFullSnapshot: true,
	})
	// Late LONG exit frame arrives (wrong exit side for SHORT: SELL is opposite of LONG, not SHORT).
	actor.OnOrderUpdate(model.OrderTradeUpdateEvent{
		ClientOrderID:   "stale_long_exit",
		ExchangeOrderID: 7777,
		Symbol:          "SOLUSDT",
		OrderSide:       model.SideShort, // SELL would close LONG, NOT SHORT!
		Status:          model.StatusFilled,
		CumFilledQty:    decimal.NewFromInt(1),
		AvgPrice:        decimal.NewFromInt(105),
	})
	actor.WaitIdle()

	snap := actor.InspectSymbol("SOLUSDT")
	if !snap.HasPosition || snap.Side != model.SideShort || snap.State != PosStateProtected {
		t.Fatalf("stale LONG exit must NOT close or unprotect new SHORT: %+v", snap)
	}
	faulty.mu.Lock()
	closes := len(faulty.marketCloses)
	faulty.mu.Unlock()
	if closes != 0 {
		t.Fatalf("expected 0 market closes for stale exit, got %d", closes)
	}
}

// 4. P0.1: Duplicate exit frame never deletes remaining position or cancels live SL.
func TestAdversarial_P01_DuplicateExitFrameNeverDeletesPositionOrCancelsSL(t *testing.T) {
	now := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)
	actor, faulty := newTestFaultyActor(t, 1000, now, true)

	_, err := actor.SubmitEntry(model.OrderIntent{
		ClientOrderID:  "BOT_DUP_1",
		Symbol:         "SOLUSDT",
		Side:           model.SideLong,
		StrategyID:     "SLV2_CTA_4H_L",
		EntryOrderType: "MARKET",
		Qty:            decimal.NewFromInt(2),
		LimitPrice:     decimal.NewFromInt(100),
		SLPrice:        decimal.NewFromInt(95),
		CreatedAt:      now,
	})
	if err != nil {
		t.Fatalf("submit failed: %v", err)
	}
	before := actor.InspectSymbol("SOLUSDT")

	dupEvt := model.OrderTradeUpdateEvent{
		ClientOrderID:   "partial_exit_1",
		ExchangeOrderID: 8888,
		Symbol:          "SOLUSDT",
		OrderSide:       model.SideShort,
		Status:          model.StatusFilled,
		CumFilledQty:    decimal.NewFromInt(1), // close 1 of 2
		AvgPrice:        decimal.NewFromInt(102),
	}
	actor.OnOrderUpdate(dupEvt)
	actor.OnOrderUpdate(dupEvt) // Duplicate replay!
	actor.WaitIdle()

	after := actor.InspectSymbol("SOLUSDT")
	if !after.HasPosition || !after.Qty.Equal(decimal.NewFromInt(1)) || !after.StopConfirmed || after.StopAlgoID != before.StopAlgoID {
		t.Fatalf("duplicate exit frame corrupted position/SL: before=%+v after=%+v", before, after)
	}
	faulty.mu.Lock()
	canceled := faulty.canceledStopIDs
	faulty.mu.Unlock()
	for _, id := range canceled {
		if id == before.StopAlgoID {
			t.Fatalf("live SL %d must NOT be canceled on duplicate partial exit", before.StopAlgoID)
		}
	}
}

// 5. P0.2: Cancel -2011 (with NEW query) and placement HTTP 503 retain tracking safely.
func TestAdversarial_P02_CancelMinus2011AndHTTP503NeverDropOrderTracking(t *testing.T) {
	now := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)
	actor, faulty := newTestFaultyActor(t, 1000, now, true)

	// Placement returns HTTP 503 (uncertain).
	faulty.onPlaceEntry = func(ctx context.Context, intent model.OrderIntent) (bool, PlaceEntryResult, error) {
		return true, PlaceEntryResult{Uncertain: true}, errors.New("HTTP 503 Service Unavailable")
	}
	ok, err := actor.SubmitEntry(model.OrderIntent{
		ClientOrderID:  "BOT_503_1",
		Symbol:         "ETHUSDT",
		Side:           model.SideLong,
		StrategyID:     "SLV2_CTA_4H_L",
		EntryOrderType: "LIMIT",
		Qty:            decimal.NewFromFloat(0.1),
		LimitPrice:     decimal.NewFromInt(2000),
		SLPrice:        decimal.NewFromInt(1920),
		CreatedAt:      now,
	})
	if ok || err == nil {
		t.Fatalf("expected uncertain error on 503")
	}
	snap := actor.InspectSymbol("ETHUSDT")
	if !snap.HasEntryOrder || snap.OrderState != OrderStateUnknown {
		t.Fatalf("order must stay tracked as UNKNOWN after 503, got %+v", snap)
	}

	// Query confirms order is NEW -> transitions to ACTIVE; then expired cancel sees NEW -> STILL retained!
	faulty.onQueryOrder = func(ctx context.Context, symbol string, eid int64, cid string) (bool, OrderQueryResult, error) {
		return true, OrderQueryResult{
			Found:           true,
			ExchangeOrderID: 4242,
			ClientOrderID:   cid,
			Side:            model.SideLong,
			Status:          model.StatusNew,
			OrigQty:         decimal.NewFromFloat(0.1),
		}, nil
	}
	actor.CheckTimeouts(now.Add(10 * time.Second))
	snap = actor.InspectSymbol("ETHUSDT")
	if snap.OrderState != OrderStateActive {
		t.Fatalf("expected UNKNOWN -> ACTIVE after query confirmation, got %+v", snap)
	}

	faulty.onCancelOrder = func(ctx context.Context, symbol string, eid int64, cid string) (bool, OrderQueryResult, error) {
		return true, OrderQueryResult{
			Found:           true,
			ExchangeOrderID: 4242,
			ClientOrderID:   cid,
			Side:            model.SideLong,
			Status:          model.StatusNew, // simulated -2011 resolved to NEW!
			OrigQty:         decimal.NewFromFloat(0.1),
		}, nil
	}
	actor.CheckTimeouts(now.Add(5 * time.Hour))
	snap = actor.InspectSymbol("ETHUSDT")
	if !snap.HasEntryOrder || snap.OrderState != OrderStateActive {
		t.Fatalf("cancel race returning NEW must retain ACTIVE tracking, got %+v", snap)
	}
}

// 6. P1-01: -2021 immediate trigger on trailing SL triggers guarded MarketClose.
func TestAdversarial_P101_ImmediateTriggerMinus2021TriggersGuardedClose(t *testing.T) {
	now := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)
	actor, faulty := newTestFaultyActor(t, 1000, now, true)

	_, err := actor.SubmitEntry(model.OrderIntent{
		ClientOrderID:  "BOT_2021_1",
		Symbol:         "SOLUSDT",
		Side:           model.SideLong,
		StrategyID:     "SLV6_H8TREND_L",
		EntryOrderType: "MARKET",
		Qty:            decimal.NewFromInt(1),
		LimitPrice:     decimal.NewFromInt(100),
		SLPrice:        decimal.NewFromInt(95),
		CreatedAt:      now,
	})
	if err != nil {
		t.Fatalf("submit failed: %v", err)
	}

	// Advance mark price to 102 so candidate trailing SL 101 is initially valid before in-flight drop to 100.
	actor.OnRealtimeTick("SOLUSDT", 0, 0, 102, 0, 0, false, now.Add(time.Second))
	actor.WaitIdle()

	faulty.onPlaceStop = func(ctx context.Context, req StopOrderRequest) (bool, StopOrderResult, error) {
		actor.callSync(func(st *actorState) {
			if p := st.sym("SOLUSDT").Position; p != nil {
				p.LastMarkPrice = decimal.NewFromInt(100)
			}
		})
		return true, StopOrderResult{ImmediateTrigger: true, ClientAlgoID: req.ClientAlgoID}, errors.New("APIError code=-2021: Order would immediately trigger")
	}

	// Candidate trailing SL 101 is valid at currentPrice 102, then mark drops to 100 in-flight -> -2021 triggers emergency MarketClose!
	actor.UpdateStrategyTrailingSL("SOLUSDT", "SLV6_H8TREND_L", decimal.NewFromInt(101), decimal.NewFromInt(102))
	actor.WaitIdle()

	snap := actor.InspectSymbol("SOLUSDT")
	if snap.HasPosition {
		t.Fatalf("expected immediate trigger -2021 fallback to close position, got %+v", snap)
	}
	faulty.mu.Lock()
	closes := len(faulty.marketCloses)
	faulty.mu.Unlock()
	if closes == 0 {
		t.Fatal("expected emergency MarketClose after -2021 breach")
	}
}

// 7. A2: Second partial fill upgrades stop qty without loosening trailed SL.
func TestAdversarial_A2_SecondPartialFillNeverLoosensTrailedSL(t *testing.T) {
	now := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)
	actor, _ := newTestFaultyActor(t, 1000, now, true)

	_, err := actor.SubmitEntry(model.OrderIntent{
		ClientOrderID:  "BOT_A2_1",
		Symbol:         "SOLUSDT",
		Side:           model.SideLong,
		StrategyID:     "SLV2_CTA_4H_L",
		EntryOrderType: "LIMIT",
		Qty:            decimal.NewFromInt(2),
		LimitPrice:     decimal.NewFromInt(100),
		SLPrice:        decimal.NewFromInt(96),
		CreatedAt:      now,
	})
	if err != nil {
		t.Fatalf("submit failed: %v", err)
	}

	// Partial fill 1 (1.0 of 2.0) -> SL armed at 96.
	actor.OnOrderUpdate(model.OrderTradeUpdateEvent{
		ClientOrderID: "BOT_A2_1", Symbol: "SOLUSDT", OrderSide: model.SideLong,
		Status: model.StatusPartiallyFilled, CumFilledQty: decimal.NewFromInt(1), AvgPrice: decimal.NewFromInt(100),
	})
	// Trail SL tighter to 98.
	if !actor.UpdateStrategyTrailingSL("SOLUSDT", "SLV2_CTA_4H_L", decimal.NewFromInt(98), decimal.NewFromInt(102)) {
		t.Fatal("expected trail to 98 to succeed")
	}
	// Partial fill 2 (total 2.0) -> MUST upgrade qty to 2 AND keep SL at 98 (NOT revert to 96!).
	actor.OnOrderUpdate(model.OrderTradeUpdateEvent{
		ClientOrderID: "BOT_A2_1", Symbol: "SOLUSDT", OrderSide: model.SideLong,
		Status: model.StatusFilled, CumFilledQty: decimal.NewFromInt(2), AvgPrice: decimal.NewFromInt(100),
	})
	actor.WaitIdle()

	snap := actor.InspectSymbol("SOLUSDT")
	if !snap.ProtectedQty.Equal(decimal.NewFromInt(2)) {
		t.Fatalf("expected stop qty=2, got %s", snap.ProtectedQty)
	}
	if !snap.StopPrice.Equal(decimal.NewFromInt(98)) {
		t.Fatalf("A2 VIOLATION: second partial fill loosened SL! want 98 got %s", snap.StopPrice)
	}
}

// 8. A3: MARKET response missing avgPrice/executedQty recovered via immediate QueryOrder.
func TestAdversarial_A3_MarketEmptyAvgPriceAndQtyRecoveredViaQueryOrder(t *testing.T) {
	now := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)
	actor, faulty := newTestFaultyActor(t, 1000, now, true)

	faulty.onPlaceEntry = func(ctx context.Context, intent model.OrderIntent) (bool, PlaceEntryResult, error) {
		return true, PlaceEntryResult{
			ExchangeOrderID:    5555,
			Status:             model.StatusFilled,
			MissingFillDetails: true, // empty avgPrice/executedQty
		}, nil
	}
	faulty.onQueryOrder = func(ctx context.Context, symbol string, eid int64, cid string) (bool, OrderQueryResult, error) {
		return true, OrderQueryResult{
			Found:           true,
			ExchangeOrderID: 5555,
			ClientOrderID:   cid,
			Side:            model.SideLong,
			Status:          model.StatusFilled,
			OrigQty:         decimal.NewFromInt(1),
			ExecutedQty:     decimal.NewFromInt(1),
			AvgPrice:        decimal.NewFromInt(101),
		}, nil
	}

	ok, err := actor.SubmitEntry(model.OrderIntent{
		ClientOrderID:  "BOT_A3_1",
		Symbol:         "SOLUSDT",
		Side:           model.SideLong,
		StrategyID:     "SLV6_H8TREND_L",
		EntryOrderType: "MARKET",
		Qty:            decimal.NewFromInt(1),
		LimitPrice:     decimal.NewFromInt(100),
		SLPrice:        decimal.NewFromInt(95),
		CreatedAt:      now,
	})
	if !ok || err != nil {
		t.Fatalf("expected A3 recovery to succeed: ok=%v err=%v", ok, err)
	}
	actor.WaitIdle()

	snap := actor.InspectSymbol("SOLUSDT")
	if !snap.HasPosition || snap.State != PosStateProtected || !snap.StopPrice.Equal(decimal.NewFromInt(95)) || !snap.EntryPrice.Equal(decimal.NewFromInt(101)) {
		t.Fatalf("expected Protected position with recovered entry=101 and SL=95, got %+v", snap)
	}
}

// 9. A4: MARKET -2013 enters UNKNOWN and retains planned SL & strategyID when fill appears.
func TestAdversarial_A4_MarketMinus2013EntersUnknownAndPreservesPlannedSL(t *testing.T) {
	now := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)
	actor, faulty := newTestFaultyActor(t, 1000, now, true)

	faulty.onPlaceEntry = func(ctx context.Context, intent model.OrderIntent) (bool, PlaceEntryResult, error) {
		return true, PlaceEntryResult{Uncertain: true}, errors.New("APIError code=-2013: Order does not exist")
	}
	ok, err := actor.SubmitEntry(model.OrderIntent{
		ClientOrderID:  "BOT_A4_1",
		Symbol:         "SOLUSDT",
		Side:           model.SideLong,
		StrategyID:     "SLV6_H8TREND_L",
		EntryOrderType: "MARKET",
		Qty:            decimal.NewFromInt(1),
		LimitPrice:     decimal.NewFromInt(100),
		SLPrice:        decimal.NewFromInt(93),
		CreatedAt:      now,
	})
	if ok || err == nil {
		t.Fatalf("expected uncertain error on MARKET -2013")
	}
	if actor.InspectSymbol("SOLUSDT").OrderState != OrderStateUnknown {
		t.Fatalf("MARKET -2013 must stay UNKNOWN, got %+v", actor.InspectSymbol("SOLUSDT"))
	}

	// Next query discovers order actually filled!
	faulty.onQueryOrder = func(ctx context.Context, symbol string, eid int64, cid string) (bool, OrderQueryResult, error) {
		return true, OrderQueryResult{
			Found:           true,
			ExchangeOrderID: 6666,
			ClientOrderID:   cid,
			Side:            model.SideLong,
			Status:          model.StatusFilled,
			OrigQty:         decimal.NewFromInt(1),
			ExecutedQty:     decimal.NewFromInt(1),
			AvgPrice:        decimal.NewFromInt(100),
		}, nil
	}
	actor.CheckTimeouts(now.Add(6 * time.Second))
	actor.WaitIdle()

	snap := actor.InspectSymbol("SOLUSDT")
	if snap.StrategyID != "SLV6_H8TREND_L" || !snap.StopPrice.Equal(decimal.NewFromInt(93)) || snap.State != PosStateProtected {
		t.Fatalf("A4 VIOLATION: lost strategy/planned SL after -2013 recovery: %+v", snap)
	}
}

// 10. A8: Uncertain stop placement reuses ClientAlgoID and adopts existing stop without duplicates.
func TestAdversarial_A8_UncertainStopPlacementReusesClientAlgoIDAndAvoidsDuplicates(t *testing.T) {
	now := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)
	actor, faulty := newTestFaultyActor(t, 1000, now, true)

	first := true
	faulty.onPlaceStop = func(ctx context.Context, req StopOrderRequest) (bool, StopOrderResult, error) {
		if first {
			first = false
			// Actually succeeds on exchange, but client receives timeout!
			_, _ = faulty.SimExchangeAdapter.PlaceStopOrder(ctx, req)
			return true, StopOrderResult{Uncertain: true, ClientAlgoID: req.ClientAlgoID}, errors.New("HTTP 503 timeout")
		}
		return false, StopOrderResult{}, nil
	}

	_, err := actor.SubmitEntry(model.OrderIntent{
		ClientOrderID:  "BOT_A8_1",
		Symbol:         "SOLUSDT",
		Side:           model.SideLong,
		StrategyID:     "SLV6_H8TREND_L",
		EntryOrderType: "MARKET",
		Qty:            decimal.NewFromInt(1),
		LimitPrice:     decimal.NewFromInt(100),
		SLPrice:        decimal.NewFromInt(95),
		CreatedAt:      now,
	})
	if err != nil {
		t.Fatalf("submit failed: %v", err)
	}
	if actor.InspectSymbol("SOLUSDT").State != PosStateOpenUnprotected {
		t.Fatalf("expected OpenUnprotected after uncertain stop timeout")
	}

	// Watchdog repair checks FetchOpenStops and adopts the existing stop (0 duplicates!).
	actor.CheckTimeouts(now.Add(5 * time.Second))
	actor.WaitIdle()

	snap := actor.InspectSymbol("SOLUSDT")
	if snap.State != PosStateProtected || !snap.StopConfirmed {
		t.Fatalf("expected repaired stop adopted, got %+v", snap)
	}
	stops := faulty.SnapshotState().OpenStops
	if len(stops) != 1 {
		t.Fatalf("A8 VIOLATION: expected exactly 1 stop on exchange, got %d: %+v", len(stops), stops)
	}
}

// 11. B9: Live closed trade PnL includes signed funding income.
func TestAdversarial_B9_ClosedTradeIncludesFundingIncome(t *testing.T) {
	now := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)
	actor, faulty := newTestFaultyActor(t, 1000, now, true)
	isSimFalse := false
	faulty.isSimOverride = &isSimFalse

	var closed ClosedTradeEvent
	var closedMu sync.Mutex
	actor.cfg.OnTradeClosedFn = func(rec ClosedTradeEvent) {
		closedMu.Lock()
		closed = rec
		closedMu.Unlock()
	}

	faulty.onFetchClosed = func(ctx context.Context, req ClosedTradeLookupRequest) (*ClosedTradeFillSummary, error) {
		return &ClosedTradeFillSummary{
			ExitPrice:  decimal.NewFromInt(105),
			NetPnL:     decimal.NewFromFloat(4.25), // +5.00 gross - 0.15 fees - 0.60 funding
			FundingPnL: decimal.NewFromFloat(-0.60),
			ClosedAt:   now,
		}, nil
	}

	actor.OnAccountSnapshot(AccountSnapshot{WalletBalance: decimal.NewFromInt(1000), EventTime: now, IsFullSnapshot: true})
	_, err := actor.SubmitEntry(model.OrderIntent{
		ClientOrderID:  "BOT_B9_1",
		Symbol:         "SOLUSDT",
		Side:           model.SideLong,
		StrategyID:     "SLV6_H8TREND_L",
		EntryOrderType: "MARKET",
		Qty:            decimal.NewFromInt(1),
		LimitPrice:     decimal.NewFromInt(100),
		SLPrice:        decimal.NewFromInt(95),
		CreatedAt:      now,
	})
	if err != nil {
		t.Fatalf("submit failed: %v", err)
	}
	actor.ClosePositionByStrategy("SOLUSDT", "SLV6_H8TREND_L", "H8_EMA50_EXIT", decimal.NewFromInt(105), now)
	actor.WaitIdle()

	closedMu.Lock()
	got := closed
	closedMu.Unlock()
	if !got.NetPnL.Equal(decimal.NewFromFloat(4.25)) {
		t.Fatalf("B9 expected enriched NetPnL=4.25 (incl. funding), got %s", got.NetPnL)
	}
}

// 12. Full-inbox Close() + concurrent WaitIdle() + dispatchIO() must never deadlock or panic.
func TestAdversarial_CloseFullInboxAndConcurrentWaitIdle(t *testing.T) {
	now := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)
	actor, _ := newTestFaultyActor(t, 1000, now, false)

	done := make(chan struct{})
	var wg sync.WaitGroup
	// Flood inbox & dispatchIO concurrently.
	for i := 0; i < 6; i++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for j := 0; j < 600; j++ {
				actor.enqueue(func(_ *actorState) {})
				actor.dispatchIO(func() { time.Sleep(50 * time.Microsecond) })
			}
		}(i)
	}
	wg.Add(1)
	go func() {
		defer wg.Done()
		for j := 0; j < 200; j++ {
			actor.WaitIdle()
		}
	}()
	go func() {
		time.Sleep(15 * time.Millisecond)
		actor.Close()
		close(done)
	}()

	select {
	case <-done:
	case <-time.After(3 * time.Second):
		t.Fatal("Close() deadlocked under full inbox + concurrent WaitIdle/dispatchIO")
	}
	wg.Wait()
}

// 13. resolveUnknownOrder cleans up LIMIT immediately on -2013 and MARKET after bounded 3 checks & >=20s.
func TestAdversarial_ResolveUnknownOrder_2013(t *testing.T) {
	now := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)
	sim := NewSimExchangeAdapter(SimExchangeConfig{InitialBalance: decimal.NewFromInt(1000), Leverage: 5})
	sim.SetNowFn(func() time.Time { return now })
	faulty := &FaultyExchangeAdapter{SimExchangeAdapter: sim}
	faulty.onPlaceEntry = func(ctx context.Context, intent model.OrderIntent) (bool, PlaceEntryResult, error) {
		return true, PlaceEntryResult{Uncertain: true}, errors.New("HTTP 503")
	}
	faulty.onQueryOrder = func(ctx context.Context, symbol string, eid int64, cid string) (bool, OrderQueryResult, error) {
		return true, OrderQueryResult{Found: false, Uncertain: false}, errors.New("APIError code=-2013: Order does not exist")
	}
	actor := NewActor(Config{
		Mode: "LIVE", MaxSlots: 6, AccountLeverage: 5, InitialEquity: decimal.NewFromInt(1000),
		NowFn: func() time.Time { return now }, SyncIO: true,
	}, faulty, nil)
	defer actor.Close()
	actor.OnAccountSnapshot(AccountSnapshot{WalletBalance: decimal.NewFromInt(1000), EventTime: now, IsFullSnapshot: true})

	// LIMIT -2013 cleans up on first query.
	_, _ = actor.SubmitEntry(model.OrderIntent{
		ClientOrderID: "BOT_U_LIM", Symbol: "SOLUSDT", Side: model.SideLong, EntryOrderType: "LIMIT",
		Qty: decimal.NewFromInt(1), LimitPrice: decimal.NewFromInt(100), SLPrice: decimal.NewFromInt(95), CreatedAt: now,
	})
	now = now.Add(6 * time.Second)
	actor.CheckTimeouts(now)
	actor.WaitIdle()
	if actor.InspectSymbol("SOLUSDT").HasEntryOrder {
		t.Fatal("expected LIMIT UNKNOWN order cleared on definite -2013")
	}

	// MARKET -2013 stays UNKNOWN for <3 retries or <20s, then clears at check #3 (>=20s).
	start := now
	_, _ = actor.SubmitEntry(model.OrderIntent{
		ClientOrderID: "BOT_U_MKT", Symbol: "ETHUSDT", Side: model.SideLong, EntryOrderType: "MARKET",
		Qty: decimal.NewFromFloat(0.1), LimitPrice: decimal.NewFromInt(2000), SLPrice: decimal.NewFromInt(1900), CreatedAt: start,
	})
	now = start.Add(6 * time.Second)
	actor.CheckTimeouts(now)
	now = start.Add(12 * time.Second)
	actor.CheckTimeouts(now)
	if !actor.InspectSymbol("ETHUSDT").HasEntryOrder {
		t.Fatal("expected MARKET UNKNOWN retained before 3 checks / 20s")
	}
	now = start.Add(25 * time.Second)
	actor.CheckTimeouts(now)
	actor.WaitIdle()
	if actor.InspectSymbol("ETHUSDT").HasEntryOrder {
		t.Fatal("expected MARKET UNKNOWN cleared after 3rd -2013 check >=20s")
	}
}

// 14. SubmitEntry WS-beats-HTTP fast fill returns (true, nil).
func TestAdversarial_SubmitEntry_WSBeatsHTTP(t *testing.T) {
	now := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)
	actor, faulty := newTestFaultyActor(t, 1000, now, false)
	faulty.onPlaceEntry = func(ctx context.Context, intent model.OrderIntent) (bool, PlaceEntryResult, error) {
		actor.OnOrderUpdate(model.OrderTradeUpdateEvent{
			ClientOrderID: intent.ClientOrderID, ExchangeOrderID: 901, Symbol: intent.Symbol,
			OrderSide: intent.Side, Status: model.StatusFilled, CumFilledQty: intent.Qty, AvgPrice: intent.LimitPrice,
		})
		return true, PlaceEntryResult{ExchangeOrderID: 901, Status: model.StatusNew}, nil
	}
	ok, err := actor.SubmitEntry(model.OrderIntent{
		ClientOrderID: "BOT_FAST_WS", Symbol: "SOLUSDT", Side: model.SideLong, StrategyID: "SLV2_CTA_4H_L",
		EntryOrderType: "LIMIT", Qty: decimal.NewFromInt(1), LimitPrice: decimal.NewFromInt(100), SLPrice: decimal.NewFromInt(95), CreatedAt: now,
	})
	actor.WaitIdle()
	if !ok || err != nil {
		t.Fatalf("expected (true, nil) when WS FILLED beats HTTP return, got ok=%v err=%v", ok, err)
	}
	if !actor.InspectSymbol("SOLUSDT").HasPosition {
		t.Fatal("expected active position from fast WS fill")
	}
}

// 15. Partial WS ACCOUNT_UPDATE delta + vanished position recovery + 3x SL failure alert/emergency close.
func TestAdversarial_AccountDeltaVanishedAndSL3xFail(t *testing.T) {
	now := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)
	var incMu sync.Mutex
	var incidents []string
	var closed []ClosedTradeEvent

	sim := NewSimExchangeAdapter(SimExchangeConfig{InitialBalance: decimal.NewFromInt(1000), Leverage: 5})
	sim.SetNowFn(func() time.Time { return now })
	faulty := &FaultyExchangeAdapter{SimExchangeAdapter: sim}
	isSimFalse := false
	faulty.isSimOverride = &isSimFalse
	var slCalls int
	faulty.onPlaceStop = func(ctx context.Context, req StopOrderRequest) (bool, StopOrderResult, error) {
		slCalls++
		return true, StopOrderResult{ClientAlgoID: req.ClientAlgoID}, errors.New("exchange SL reject")
	}

	actor := NewActor(Config{
		Mode: "LIVE", MaxSlots: 6, AccountLeverage: 5, InitialEquity: decimal.NewFromInt(1000),
		NowFn: func() time.Time { return now }, SyncIO: true,
		OnProtectionIncidentFn: func(sym, reason string) {
			incMu.Lock()
			incidents = append(incidents, sym+":"+reason)
			incMu.Unlock()
		},
		OnTradeClosedFn: func(rec ClosedTradeEvent) {
			incMu.Lock()
			closed = append(closed, rec)
			incMu.Unlock()
		},
	}, faulty, nil)
	defer actor.Close()
	actor.OnAccountSnapshot(AccountSnapshot{WalletBalance: decimal.NewFromInt(1000), EventTime: now, IsFullSnapshot: true})

	// Open position via MARKET; SL attempt #1 fails.
	_, _ = actor.SubmitEntry(model.OrderIntent{
		ClientOrderID: "BOT_SL3", Symbol: "SOLUSDT", Side: model.SideLong, StrategyID: "SLV6_H8TREND_L",
		EntryOrderType: "MARKET", Qty: decimal.NewFromInt(1), LimitPrice: decimal.NewFromInt(100), SLPrice: decimal.NewFromInt(95), CreatedAt: now,
	})
	// Retry #2 after 3s backoff, Retry #3 after 6s backoff -> triggers incident + SL_PLACEMENT_FAILED_3X close!
	now = now.Add(3 * time.Second)
	actor.CheckTimeouts(now)
	now = now.Add(6 * time.Second)
	actor.CheckTimeouts(now)
	actor.WaitIdle()

	incMu.Lock()
	incLen := len(incidents)
	var lastReason string
	if len(closed) > 0 {
		lastReason = closed[len(closed)-1].ExitReason
	}
	incMu.Unlock()
	if incLen == 0 || lastReason != "SL_PLACEMENT_FAILED_3X" {
		t.Fatalf("expected incident + SL_PLACEMENT_FAILED_3X close after 3 SL fails, incidents=%d reason=%q slCalls=%d", incLen, lastReason, slCalls)
	}

	// Open second position with working SL, test empty-ID OnAlgoStopUpdate ignored & TRIGGERED resets protection.
	faulty.onPlaceStop = nil
	_, _ = actor.SubmitEntry(model.OrderIntent{
		ClientOrderID: "BOT_ALGO_ID", Symbol: "ETHUSDT", Side: model.SideLong, StrategyID: "SLV6_H8TREND_L",
		EntryOrderType: "MARKET", Qty: decimal.NewFromFloat(0.1), LimitPrice: decimal.NewFromInt(2000), SLPrice: decimal.NewFromInt(1900), CreatedAt: now,
	})
	actor.WaitIdle()
	actor.OnAlgoStopUpdate(model.AlgoOrderUpdateEvent{Symbol: "ETHUSDT", AlgoStatus: "CANCELED"})
	if !actor.InspectSymbol("ETHUSDT").StopConfirmed {
		t.Fatal("empty-ID ALGO_UPDATE must be ignored")
	}
	actor.OnAlgoStopUpdate(model.AlgoOrderUpdateEvent{Symbol: "ETHUSDT", AlgoID: actor.InspectSymbol("ETHUSDT").StopAlgoID, AlgoStatus: "TRIGGERED"})
	if actor.InspectSymbol("ETHUSDT").StopConfirmed {
		t.Fatal("TRIGGERED ALGO_UPDATE on open position must clear StopConfirmed")
	}

	// Partial WS ACCOUNT_UPDATE delta updates uPnL without double-counting; full empty snapshot recovers vanished position.
	actor.OnAccountSnapshot(AccountSnapshot{
		WalletBalance: decimal.NewFromInt(1000), ExchangeEventTime: now.Add(10 * time.Second), EventTime: now.Add(10 * time.Second),
		IsFullSnapshot: false,
		Positions: map[string]ExchangePosition{
			"ethusdt": {Symbol: "ethusdt", Side: model.SideLong, Qty: decimal.NewFromFloat(0.1), EntryPrice: decimal.NewFromInt(2000), UnrealizedPnL: decimal.NewFromInt(5)},
		},
	})
	if !actor.GetEffectiveTotalEquityUSDT().Equal(decimal.NewFromInt(1005)) {
		t.Fatalf("expected equity=1005 from partial WS delta, got %s", actor.GetEffectiveTotalEquityUSDT())
	}
	// Stale WS frame older than ExchangeEventTime must be discarded.
	actor.OnAccountSnapshot(AccountSnapshot{
		WalletBalance: decimal.NewFromInt(1000), ExchangeEventTime: now.Add(5 * time.Second), EventTime: now.Add(5 * time.Second),
		IsFullSnapshot: false,
		Positions: map[string]ExchangePosition{
			"ETHUSDT": {Symbol: "ETHUSDT", Side: model.SideLong, Qty: decimal.NewFromFloat(0.1), EntryPrice: decimal.NewFromInt(2000), UnrealizedPnL: decimal.NewFromInt(-50)},
		},
	})
	if !actor.GetEffectiveTotalEquityUSDT().Equal(decimal.NewFromInt(1005)) {
		t.Fatalf("stale WS frame must be ignored, got equity=%s", actor.GetEffectiveTotalEquityUSDT())
	}
	// Simulate external close on exchange -> full empty snapshot triggers ConfirmPositionZero recovery.
	sim.SeedInitialPosition(ExchangePosition{Symbol: "ETHUSDT", Qty: decimal.Zero}, now)
	actor.OnAccountSnapshot(AccountSnapshot{WalletBalance: decimal.NewFromInt(1000), EventTime: now.Add(20 * time.Second), IsFullSnapshot: true, Positions: map[string]ExchangePosition{}})
	actor.WaitIdle()
	if actor.InspectSymbol("ETHUSDT").HasPosition {
		t.Fatal("expected vanished position recovered after ConfirmPositionZero=true")
	}
}

// 16. GTX pre-repeg & -5022 retry must NOT burn dailyOrdersCount on definite reject; breaker cancels pending LIMIT.
func TestAdversarial_GTXRepegDailyCountAndBreakerCancel(t *testing.T) {
	now := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)
	sim := NewSimExchangeAdapter(SimExchangeConfig{InitialBalance: decimal.NewFromInt(1000), Leverage: 5})
	sim.SetNowFn(func() time.Time { return now })
	faulty := &FaultyExchangeAdapter{SimExchangeAdapter: sim}

	attempts := 0
	faulty.onPlaceEntry = func(ctx context.Context, intent model.OrderIntent) (bool, PlaceEntryResult, error) {
		attempts++
		if attempts == 1 {
			return true, PlaceEntryResult{}, errors.New("APIError code=-5022: Order would immediately match and take")
		}
		return false, PlaceEntryResult{}, nil
	}
	actor := NewActor(Config{
		Mode: "DRY_RUN", MaxSlots: 6, AccountLeverage: 5, InitialEquity: decimal.NewFromInt(1000),
		MaxDailyDrawdownPct: -0.05, MaxEntryRepegAttempts: 2, MaxEntryRepegDriftPct: 0.01,
		NowFn: func() time.Time { return now }, SyncIO: true,
		GetBestQuoteFn: func(sym string) (float64, float64, bool) { return 99.9, 100.0, true },
		GetExchangeFilterFn: func(sym string) (model.ExchangeFilter, bool) {
			return model.ExchangeFilter{TickSize: decimal.NewFromFloat(0.1), StepSize: decimal.NewFromFloat(0.1), MinNotional: decimal.NewFromInt(5)}, true
		},
	}, faulty, nil)
	defer actor.Close()

	// Entry repegs on -5022 and succeeds on attempt #2 with dailyOrdersCount == 1 (NOT 2!).
	ok, err := actor.SubmitEntry(model.OrderIntent{
		ClientOrderID: "BOT_REPEG_1", Symbol: "SOLUSDT", Side: model.SideLong, StrategyID: "SLV2_CTA_4H_L",
		EntryOrderType: "LIMIT", Qty: decimal.NewFromInt(1), LimitPrice: decimal.NewFromFloat(99.9), SLPrice: decimal.NewFromInt(95), CreatedAt: now,
	})
	if !ok || err != nil || attempts != 2 {
		t.Fatalf("expected -5022 repeg retry to succeed on attempt 2, got ok=%v err=%v attempts=%d", ok, err, attempts)
	}
	if actor.GetRiskStateSnapshot().DailyOrdersCount != 1 {
		t.Fatalf("expected dailyOrdersCount=1 after repeg success, got %d", actor.GetRiskStateSnapshot().DailyOrdersCount)
	}

	// Definite rejection must NOT burn dailyOrdersCount.
	faulty.onPlaceEntry = func(ctx context.Context, intent model.OrderIntent) (bool, PlaceEntryResult, error) {
		return true, PlaceEntryResult{}, errors.New("APIError code=-2019: Margin is insufficient")
	}
	ok, err = actor.SubmitEntry(model.OrderIntent{
		ClientOrderID: "BOT_REJ_2", Symbol: "ETHUSDT", Side: model.SideLong, StrategyID: "SLV2_CTA_4H_L",
		EntryOrderType: "LIMIT", Qty: decimal.NewFromFloat(0.1), LimitPrice: decimal.NewFromInt(1900), SLPrice: decimal.NewFromInt(1800), CreatedAt: now,
	})
	if ok || err == nil || actor.GetRiskStateSnapshot().DailyOrdersCount != 1 {
		t.Fatalf("definite reject must not burn dailyOrdersCount, got ok=%v count=%d", ok, actor.GetRiskStateSnapshot().DailyOrdersCount)
	}

	// Breaker trip cancels resting pending LIMIT order via CheckTimeouts.
	actor.SetPeakState(decimal.NewFromInt(2000), false)
	actor.CheckTimeouts(now.Add(5 * time.Second))
	actor.WaitIdle()
	if actor.HasActiveOrderOrPosition("SOLUSDT") {
		t.Fatal("expected resting LIMIT order canceled when breaker tripped")
	}
}
