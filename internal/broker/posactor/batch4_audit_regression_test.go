package posactor

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/shopspring/decimal"
	"trml/internal/exchange"
	"trml/internal/model"
)

type failingRepegStore struct {
	StateStore
	mu          sync.Mutex
	saveCalls   int
	deletedCIDs []string
}

func (f *failingRepegStore) SaveEntryIntentSync(ctx context.Context, intent model.OrderIntent) error {
	f.mu.Lock()
	f.saveCalls++
	n := f.saveCalls
	f.mu.Unlock()
	if n == 2 {
		return errors.New("sqlite disk full")
	}
	return f.StateStore.SaveEntryIntentSync(ctx, intent)
}

func (f *failingRepegStore) DeleteEntryIntent(ctx context.Context, clientOrderID string) error {
	f.mu.Lock()
	f.deletedCIDs = append(f.deletedCIDs, clientOrderID)
	f.mu.Unlock()
	return f.StateStore.DeleteEntryIntent(ctx, clientOrderID)
}

func TestBatch4_P0_1_RepegDBPersistFailureFreesSlotAndDeletesOldCID(t *testing.T) {
	now := time.Date(2026, 9, 1, 12, 0, 0, 0, time.UTC)
	_, baseStore := openTestSQLiteStore(t)
	store := &failingRepegStore{StateStore: baseStore}

	sim := NewSimExchangeAdapter(SimExchangeConfig{InitialBalance: decimal.NewFromInt(1000), Leverage: 5})
	faulty := &FaultyExchangeAdapter{SimExchangeAdapter: sim}
	faulty.onPlaceEntry = func(ctx context.Context, intent model.OrderIntent) (bool, PlaceEntryResult, error) {
		return true, PlaceEntryResult{Uncertain: false}, &exchange.APIError{HTTPStatusCode: 400, Code: -5022, Msg: "Post Only order would immediately match"}
	}
	actor := NewActor(Config{
		Mode:                  "LIVE",
		MaxSlots:              6,
		AccountLeverage:       5,
		InitialEquity:         decimal.NewFromInt(1000),
		MaxEntryRepegAttempts: 2,
		MaxEntryRepegDriftPct: 0.01,
		GetBestQuoteFn:        func(string) (float64, float64, bool) { return 99.9, 100.0, true },
		GetExchangeFilterFn: func(string) (model.ExchangeFilter, bool) {
			return model.ExchangeFilter{TickSize: decimal.NewFromFloat(0.01), StepSize: decimal.NewFromFloat(0.1), MinNotional: decimal.NewFromInt(5)}, true
		},
		NowFn:  func() time.Time { return now },
		SyncIO: true,
	}, faulty, store)
	defer actor.Close()
	actor.OnAccountSnapshot(AccountSnapshot{
		WalletBalance: decimal.NewFromInt(1000), AvailableBalance: decimal.NewFromInt(1000),
		EventTime: now, IsFullSnapshot: true,
	})

	ok, err := actor.SubmitEntry(model.OrderIntent{
		ClientOrderID: "B4_REPEG_OLD", Symbol: "SOLUSDT", Side: model.SideLong, StrategyID: "SLV2_CTA4H_L_100M",
		EntryOrderType: "LIMIT", Qty: decimal.NewFromInt(1), LimitPrice: decimal.NewFromInt(100), SLPrice: decimal.NewFromInt(95),
		LimitTTL: 4 * time.Hour, CreatedAt: now,
	})
	if ok || err == nil {
		t.Fatalf("expected repeg DB persist failure to reject cleanly with error, got ok=%v err=%v", ok, err)
	}
	actor.flushDB()
	if snap := actor.InspectSymbol("SOLUSDT"); snap.State != PosStateIdle || snap.HasEntryOrder {
		t.Fatalf("expected slot freed to IDLE with no stuck EntryOrder, got %+v", snap)
	}
	if slots := actor.GetActiveSlotCount(); slots != 0 {
		t.Fatalf("expected 0 active slots after failed repeg persist, got %d", slots)
	}
	intents, loadErr := baseStore.LoadEntryIntents(context.Background())
	if loadErr != nil || len(intents) != 0 {
		t.Fatalf("expected oldCID deleted from SQLite intents, got len=%d err=%v", len(intents), loadErr)
	}
}

func TestBatch4_P1_1_CancelExpiredEntryNotFoundTransitionsUnknownAndUnblocks(t *testing.T) {
	now := time.Date(2026, 9, 2, 12, 0, 0, 0, time.UTC)
	sim := NewSimExchangeAdapter(SimExchangeConfig{InitialBalance: decimal.NewFromInt(1000), Leverage: 5})
	faulty := &FaultyExchangeAdapter{SimExchangeAdapter: sim}
	actor := NewActor(Config{
		Mode: "LIVE", MaxSlots: 6, AccountLeverage: 5, InitialEquity: decimal.NewFromInt(1000),
		LimitOrderTimeout: time.Hour, NowFn: func() time.Time { return now }, SyncIO: true,
	}, faulty, nil)
	defer actor.Close()
	actor.OnAccountSnapshot(AccountSnapshot{
		WalletBalance: decimal.NewFromInt(1000), AvailableBalance: decimal.NewFromInt(1000),
		EventTime: now, IsFullSnapshot: true,
	})

	_, err := actor.SubmitEntry(model.OrderIntent{
		ClientOrderID: "B4_CXL_NF", Symbol: "ETHUSDT", Side: model.SideLong, StrategyID: "SLV2_CTA4H_L_100M",
		EntryOrderType: "LIMIT", Qty: decimal.NewFromInt(1), LimitPrice: decimal.NewFromInt(100), SLPrice: decimal.NewFromInt(95),
		LimitTTL: time.Hour, CreatedAt: now,
	})
	if err != nil {
		t.Fatalf("SubmitEntry failed: %v", err)
	}
	actor.WaitIdle()

	// Cancel returns definitive not-found (-2011 -> -2013), QueryOrder also confirms not-found.
	faulty.onCancelOrder = func(ctx context.Context, symbol string, eid int64, cid string) (bool, OrderQueryResult, error) {
		return true, OrderQueryResult{Found: false, Uncertain: false}, nil
	}
	faulty.onQueryOrder = func(ctx context.Context, symbol string, eid int64, cid string) (bool, OrderQueryResult, error) {
		return true, OrderQueryResult{Found: false, Uncertain: false}, nil
	}

	// First CheckTimeouts after TTL triggers CancelOrder -> must transition to OrderStateUnknown with CancelRequested=false.
	actor.CheckTimeouts(now.Add(2 * time.Hour))
	actor.WaitIdle()
	var stateAfterCancel OrderState
	var cancelReq bool
	actor.callSync(func(st *actorState) {
		o := st.sym("ETHUSDT").EntryOrder
		if o != nil {
			stateAfterCancel = o.State
			cancelReq = o.CancelRequested
		}
	})
	if stateAfterCancel != OrderStateUnknown || cancelReq {
		t.Fatalf("expected OrderStateUnknown & CancelRequested=false after cancel not-found, got state=%s cancelReq=%v", stateAfterCancel, cancelReq)
	}

	// Second CheckTimeouts runs resolveUnknownOrder and frees the slot cleanly.
	actor.CheckTimeouts(now.Add(2*time.Hour + 10*time.Second))
	actor.WaitIdle()
	if slots := actor.GetActiveSlotCount(); slots != 0 {
		t.Fatalf("expected 0 active slots after resolveUnknownOrder, got %d", slots)
	}
}

func TestBatch4_P1_3_LateMultiFillOrderUpdateUsesMakerRateAcrossCumQty(t *testing.T) {
	now := time.Date(2026, 9, 3, 12, 0, 0, 0, time.UTC)
	actor, _ := newTestFaultyActor(t, 1000, now, true)
	actor.cfg.MakerFeeRate = 0.0002
	actor.cfg.TakerFeeRate = 0.0005

	_, err := actor.SubmitEntry(model.OrderIntent{
		ClientOrderID: "B4_MF_1", Symbol: "SOLUSDT", Side: model.SideLong, StrategyID: "SLV2_CTA4H_L_100M",
		EntryOrderType: "LIMIT", Qty: decimal.NewFromInt(1), LimitPrice: decimal.NewFromInt(100), SLPrice: decimal.NewFromInt(95),
		LimitTTL: time.Hour, CreatedAt: now,
	})
	if err != nil {
		t.Fatalf("SubmitEntry failed: %v", err)
	}
	actor.WaitIdle()

	// ACCOUNT_UPDATE jumps ahead with qty=1.0 -> closes EntryOrder with taker estimate ($0.05).
	actor.OnAccountSnapshot(AccountSnapshot{
		WalletBalance: decimal.NewFromInt(1000), AvailableBalance: decimal.NewFromInt(900),
		Positions:      map[string]ExchangePosition{"SOLUSDT": {Symbol: "SOLUSDT", Side: model.SideLong, Qty: decimal.NewFromInt(1), EntryPrice: decimal.NewFromInt(100)}},
		EventTime:      now.Add(time.Second),
		IsFullSnapshot: false,
	})
	actor.WaitIdle()

	// Late ORDER_TRADE_UPDATE for partial chunk #2 (LastFilledQty=0.5 < CumFilledQty=1.0, per-trade Commission=0.01).
	actor.OnOrderUpdate(model.OrderTradeUpdateEvent{
		ClientOrderID:     "B4_MF_1",
		Symbol:            "SOLUSDT",
		Status:            model.StatusFilled,
		CumFilledQty:      decimal.NewFromInt(1),
		LastFilledQty:     decimal.NewFromFloat(0.5),
		AvgPrice:          decimal.NewFromInt(100),
		Commission:        decimal.NewFromFloat(0.01),
		CommissionAsset:   "USDT",
		IsMaker:           true,
		HasFillMeta:       true,
		ExchangeEventTime: now.Add(2 * time.Second),
	})
	actor.WaitIdle()

	var entryFee decimal.Decimal
	var wasMaker bool
	actor.callSync(func(st *actorState) {
		p := st.sym("SOLUSDT").Position
		entryFee = p.EntryFee
		wasMaker = p.EntryWasMaker
	})
	wantFee := decimal.RequireFromString("0.02") // 1.0 * 100 * 0.0002 (NOT single-chunk 0.01!)
	if !entryFee.Equal(wantFee) || !wasMaker {
		t.Fatalf("expected multi-fill EntryFee=%s wasMaker=true, got fee=%s maker=%v", wantFee, entryFee, wasMaker)
	}
}

func TestBatch4_P1_4_PendingTierNotPromotedWhileLooserStopInFlight(t *testing.T) {
	now := time.Date(2026, 9, 4, 12, 0, 0, 0, time.UTC)
	sim := NewSimExchangeAdapter(SimExchangeConfig{InitialBalance: decimal.NewFromInt(1000), Leverage: 5})
	faulty := &FaultyExchangeAdapter{SimExchangeAdapter: sim}
	actor := NewActor(Config{
		Mode: "LIVE", MaxSlots: 6, AccountLeverage: 5, InitialEquity: decimal.NewFromInt(1000),
		TrailingEnabled: true, TrailingActivateATR: 1.0, TrailingDistanceATR: 2.0,
		NowFn: func() time.Time { return now }, SyncIO: false,
	}, faulty, nil)
	defer actor.Close()
	actor.OnAccountSnapshot(AccountSnapshot{
		WalletBalance: decimal.NewFromInt(1000), AvailableBalance: decimal.NewFromInt(1000),
		EventTime: now, IsFullSnapshot: true,
	})

	inFlight := make(chan struct{})
	release := make(chan struct{})
	var stopCalls atomic.Int32
	faulty.onPlaceStop = func(ctx context.Context, req StopOrderRequest) (bool, StopOrderResult, error) {
		n := stopCalls.Add(1)
		switch n {
		case 1:
			close(inFlight)
			<-release
			return true, StopOrderResult{AlgoID: 1001, ClientAlgoID: req.ClientAlgoID}, nil // Tier 0 SL=95 confirms
		case 2:
			// Follow-up BE/trailing stop fails transiently -> tier MUST stay 0 and TargetTier MUST reset to 0!
			return true, StopOrderResult{ClientAlgoID: req.ClientAlgoID}, errors.New("HTTP 503")
		default:
			// Stage 2: later losing-side stop (SL=96 < entry 100) confirms -> must NOT inherit stale TargetTier!
			return true, StopOrderResult{AlgoID: 1002, ClientAlgoID: req.ClientAlgoID}, nil
		}
	}

	_, err := actor.SubmitEntry(model.OrderIntent{
		ClientOrderID: "B4_TIER_1", Symbol: "SOLUSDT", Side: model.SideLong, StrategyID: "SLV2_CTA4H_L_100M",
		EntryOrderType: "MARKET", Qty: decimal.NewFromInt(1), LimitPrice: decimal.NewFromInt(100), SLPrice: decimal.NewFromInt(95),
		ATRAtEntry: decimal.NewFromInt(2), CreatedAt: now,
	})
	if err != nil {
		t.Fatalf("SubmitEntry failed: %v", err)
	}
	<-inFlight

	// Tick triggers tier upgrade while Tier 0 SL=95 is still InFlight.
	actor.OnRealtimeTick("SOLUSDT", 0, 0, 106, 0, 0, false, now.Add(time.Second))
	var inFlightTarget, inFlightPend int
	actor.callSync(func(st *actorState) {
		sp := st.sym("SOLUSDT").StopPlan
		inFlightTarget = sp.TargetTier
		inFlightPend = sp.PendingTargetTier
	})
	if inFlightTarget != 0 || inFlightPend < 1 {
		t.Fatalf("expected TargetTier=0 PendingTargetTier>=1 while Tier0 in flight, got target=%d pend=%d", inFlightTarget, inFlightPend)
	}

	close(release)
	actor.WaitIdle()
	var gotTier, gotTargetTier int
	var gotSL decimal.Decimal
	actor.callSync(func(st *actorState) {
		s := st.sym("SOLUSDT")
		gotTier = s.Position.ProtectionTier
		gotSL = s.Position.CurrentSLPrice
		gotTargetTier = s.StopPlan.TargetTier
	})
	if gotTier != 0 || gotTargetTier != 0 {
		t.Fatalf("expected ProtectionTier=0 and TargetTier=0 after follow-up stop failed (SL=%s), got tier=%d target=%d", gotSL, gotTier, gotTargetTier)
	}

	// Stage 2: confirm a non-BE losing stop (SL=96 < entry 100) and verify stale TargetTier does NOT promote ProtectionTier.
	actor.UpdateLiquidationSafetySL("SOLUSDT", decimal.NewFromInt(96))
	actor.WaitIdle()
	actor.callSync(func(st *actorState) {
		s := st.sym("SOLUSDT")
		gotTier = s.Position.ProtectionTier
		gotSL = s.Position.CurrentSLPrice
	})
	if gotTier != 0 || !gotSL.Equal(decimal.NewFromInt(96)) {
		t.Fatalf("expected ProtectionTier=0 and SL=96 after losing-side stop confirmation, got tier=%d sl=%s", gotTier, gotSL)
	}
}

func TestBatch4_P1_WalletBalanceNotRegressedByOlderAccountUpdate(t *testing.T) {
	now := time.Date(2026, 9, 5, 12, 0, 0, 0, time.UTC)
	actor, _ := newTestFaultyActor(t, 1000, now, true)

	// ACCOUNT_UPDATE #1 at E=1900 sets wallet=1000.
	actor.OnAccountSnapshot(AccountSnapshot{
		WalletBalance: decimal.NewFromInt(1000), AvailableBalance: decimal.NewFromInt(1000),
		EventTime: now, ExchangeEventTime: now.Add(1900 * time.Millisecond), IsFullSnapshot: false,
	})
	// ORDER_TRADE_UPDATE at E=2000 advances lastWSOrderTime.
	actor.OnOrderUpdate(model.OrderTradeUpdateEvent{
		ClientOrderID: "B4_ORD_2000", Symbol: "SOLUSDT", Status: model.StatusPartiallyFilled,
		CumFilledQty: decimal.NewFromFloat(0.5), ExchangeEventTime: now.Add(2000 * time.Millisecond),
	})
	// Delayed ACCOUNT_UPDATE #2 at E=1999 carries stale wallet=950 -> MUST NOT regress walletBalance!
	actor.OnAccountSnapshot(AccountSnapshot{
		WalletBalance: decimal.NewFromInt(950), AvailableBalance: decimal.NewFromInt(950),
		EventTime: now.Add(1999 * time.Millisecond), ExchangeEventTime: now.Add(1999 * time.Millisecond), IsFullSnapshot: false,
	})
	if rs := actor.GetRiskStateSnapshot(); !rs.WalletBalance.Equal(decimal.NewFromInt(1000)) {
		t.Fatalf("expected stale E=1999 ACCOUNT_UPDATE not to regress wallet from 1000, got %s", rs.WalletBalance)
	}
}
