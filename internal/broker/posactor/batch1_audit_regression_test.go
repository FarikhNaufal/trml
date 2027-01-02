package posactor

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/shopspring/decimal"
	"trml/internal/model"
)

type batch1Adapter struct {
	*FaultyExchangeAdapter
	mu              sync.Mutex
	onFetchAccount  func(ctx context.Context) (bool, AccountSnapshot, error)
	canceledOrders  []string
	cancelStopCalls []int64
}

func (b *batch1Adapter) FetchAccountSnapshot(ctx context.Context) (AccountSnapshot, error) {
	b.mu.Lock()
	hook := b.onFetchAccount
	b.mu.Unlock()
	if hook != nil {
		if handled, snap, err := hook(ctx); handled {
			return snap, err
		}
	}
	return b.FaultyExchangeAdapter.FetchAccountSnapshot(ctx)
}

func (b *batch1Adapter) CancelOrder(ctx context.Context, symbol string, eid int64, cid string) (OrderQueryResult, error) {
	b.mu.Lock()
	b.canceledOrders = append(b.canceledOrders, cid)
	b.mu.Unlock()
	return b.FaultyExchangeAdapter.CancelOrder(ctx, symbol, eid, cid)
}

func (b *batch1Adapter) CancelStopOrder(ctx context.Context, symbol string, algoID int64, clientAlgoID string) error {
	b.mu.Lock()
	b.cancelStopCalls = append(b.cancelStopCalls, algoID)
	b.mu.Unlock()
	return b.FaultyExchangeAdapter.CancelStopOrder(ctx, symbol, algoID, clientAlgoID)
}

func TestBatch1_P0_1_BreakersTripWhenEffectiveEquityNegative(t *testing.T) {
	now := time.Date(2026, 7, 1, 12, 0, 0, 0, time.UTC)
	sim := NewSimExchangeAdapter(SimExchangeConfig{InitialBalance: decimal.NewFromInt(200), Leverage: 5})
	actor := NewActor(Config{
		Mode:                 "LIVE",
		MaxSlots:             6,
		AccountLeverage:      5,
		InitialEquity:        decimal.NewFromInt(200),
		MaxDailyDrawdownPct:  -0.03,
		MaxWeeklyDrawdownPct: -0.10,
		MaxPeakDrawdownPct:   -0.25,
		NowFn:                func() time.Time { return now },
		SyncIO:               true,
	}, sim, nil)
	defer actor.Close()

	// Extreme gap drives effective equity negative (200 + (-250) = -50).
	actor.OnAccountSnapshot(AccountSnapshot{
		WalletBalance:     decimal.NewFromInt(200),
		AvailableBalance:  decimal.Zero,
		UnrealizedPnL:     decimal.NewFromInt(-250),
		EventTime:         now,
		ExchangeEventTime: now,
		IsFullSnapshot:    true,
	})
	rs := actor.GetRiskStateSnapshot()
	if !rs.DailyBreakerTripped || !rs.WeeklyBreakerTripped || !rs.PeakBreakerTripped {
		t.Fatalf("expected all 3 breakers tripped when effEq < 0, got daily=%v weekly=%v peak=%v",
			rs.DailyBreakerTripped, rs.WeeklyBreakerTripped, rs.PeakBreakerTripped)
	}
	if dd := actor.GetDrawdownFromPeakPct(); dd != 1.0 {
		t.Fatalf("expected clamped peak drawdown 1.0 when effEq < 0, got %f", dd)
	}
}

func TestBatch1_P0_2_TrailingStopFailuresDoNotEmergencyCloseProtectedPosition(t *testing.T) {
	now := time.Date(2026, 7, 2, 12, 0, 0, 0, time.UTC)
	actor, faulty := newTestFaultyActor(t, 1000, now, true)

	ok, err := actor.SubmitEntry(model.OrderIntent{
		ClientOrderID:  "BOT_B1_P02",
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
		t.Fatalf("SubmitEntry failed: ok=%v err=%v", ok, err)
	}
	actor.WaitIdle()
	origStopID := actor.InspectSymbol("SOLUSDT").StopAlgoID
	if origStopID == 0 {
		t.Fatal("expected initial confirmed stop")
	}

	// 4 consecutive transient RPC failures on trailing SL updates MUST NOT close the protected position.
	faulty.mu.Lock()
	faulty.onPlaceStop = func(ctx context.Context, req StopOrderRequest) (bool, StopOrderResult, error) {
		return true, StopOrderResult{ClientAlgoID: req.ClientAlgoID, Uncertain: false}, errors.New("HTTP 503 service unavailable")
	}
	faulty.mu.Unlock()
	for i := 1; i <= 4; i++ {
		actor.UpdateStrategyTrailingSL("SOLUSDT", "SLV6_H8TREND_L", decimal.NewFromInt(int64(95+i)), decimal.NewFromInt(105))
		actor.WaitIdle()
	}

	snap := actor.InspectSymbol("SOLUSDT")
	if !snap.HasPosition || snap.State != PosStateProtected || snap.StopAlgoID != origStopID || !snap.StopConfirmed {
		t.Fatalf("protected position must survive trailing stop RPC errors, got %+v", snap)
	}
	var retryCount int
	actor.callSync(func(st *actorState) {
		if sp := st.sym("SOLUSDT").StopPlan; sp != nil {
			retryCount = sp.RetryCount
		}
	})
	if retryCount != 0 {
		t.Fatalf("trailing failures on confirmed stop must not increment RetryCount, got %d", retryCount)
	}
	faulty.mu.Lock()
	closes := len(faulty.marketCloses)
	faulty.mu.Unlock()
	if closes != 0 {
		t.Fatalf("expected 0 market closes on trailing stop failures, got %d", closes)
	}
}

func TestBatch1_P0_3_RefreshAccountBeforeBootReconcileDoesNotCorruptOrClosePositions(t *testing.T) {
	now := time.Date(2026, 7, 3, 12, 0, 0, 0, time.UTC)
	for _, policy := range []string{"PROTECT_ONLY", "CLOSE_IMMEDIATELY"} {
		t.Run(policy, func(t *testing.T) {
			_, store := openTestSQLiteStore(t)
			orig := PersistedPosition{
				Symbol:         "SOLUSDT",
				ClientOrderID:  "BOT_ORIG_P03",
				Side:           model.SideLong,
				StrategyID:     "SLV6_H8TREND_L",
				Qty:            decimal.NewFromInt(2),
				InitialQty:     decimal.NewFromInt(2),
				EntryPrice:     decimal.NewFromInt(100),
				InitialSLPrice: decimal.NewFromInt(94),
				SLPrice:        decimal.NewFromInt(94),
				ATRAtEntry:     decimal.NewFromInt(3),
				OpenTime:       now.Add(-2 * time.Hour),
			}
			if err := store.SavePosition(context.Background(), orig); err != nil {
				t.Fatalf("SavePosition failed: %v", err)
			}

			sim := NewSimExchangeAdapter(SimExchangeConfig{InitialBalance: decimal.NewFromInt(1000), Leverage: 5})
			sim.SeedInitialPosition(ExchangePosition{
				Symbol: "SOLUSDT", Side: model.SideLong, Qty: decimal.NewFromInt(2), EntryPrice: decimal.NewFromInt(100),
			}, orig.OpenTime)
			faulty := &FaultyExchangeAdapter{SimExchangeAdapter: sim}
			adp := &batch1Adapter{FaultyExchangeAdapter: faulty}
			adp.onFetchAccount = func(ctx context.Context) (bool, AccountSnapshot, error) {
				return true, AccountSnapshot{}, errors.New("boot transient 503")
			}

			actor := newBootActor(Config{
				Mode:                 "LIVE",
				OrphanPolicy:         policy,
				InitialEquity:        decimal.NewFromInt(1000),
				RequireBootReconcile: true,
				NowFn:                func() time.Time { return now },
			}, adp, store)
			defer actor.Close()

			if err := actor.BootReconcile(context.Background()); err == nil {
				t.Fatal("expected BootReconcile failure")
			}

			// Now exchange recovers before BootReconcile is re-run; RefreshAccount and WS snapshot MUST be ignored.
			adp.mu.Lock()
			adp.onFetchAccount = nil
			adp.mu.Unlock()
			_ = actor.RefreshAccount(context.Background())
			actor.OnAccountSnapshot(AccountSnapshot{
				WalletBalance:     decimal.NewFromInt(1000),
				AvailableBalance:  decimal.NewFromInt(960),
				EventTime:         now,
				ExchangeEventTime: now,
				IsFullSnapshot:    false,
				Positions: map[string]ExchangePosition{
					"SOLUSDT": {Symbol: "SOLUSDT", Side: model.SideLong, Qty: decimal.NewFromInt(2), EntryPrice: decimal.NewFromInt(100)},
				},
			})
			actor.WaitIdle()

			faulty.mu.Lock()
			closes := len(faulty.marketCloses)
			stops := len(faulty.placedStopReqs)
			faulty.mu.Unlock()
			if closes != 0 || stops != 0 {
				t.Fatalf("pre-boot snapshot must not close or duplicate-stop positions: closes=%d stops=%d", closes, stops)
			}
			rows, err := store.LoadPositions(context.Background())
			if err != nil || len(rows) != 1 {
				t.Fatalf("expected original SQLite row intact, got len=%d err=%v", len(rows), err)
			}
			if rows[0].StrategyID != "SLV6_H8TREND_L" || !rows[0].InitialSLPrice.Equal(decimal.NewFromInt(94)) || !rows[0].ATRAtEntry.Equal(decimal.NewFromInt(3)) {
				t.Fatalf("SQLite metadata corrupted before BootReconcile: %+v", rows[0])
			}
		})
	}
}

func TestBatch1_P0_4_BootReconcileEntryDriftDoesNotCancelAdoptedStop(t *testing.T) {
	now := time.Date(2026, 7, 4, 12, 0, 0, 0, time.UTC)

	t.Run("FullQtyAdoptedStopNotCancelledOnDrift", func(t *testing.T) {
		_, store := openTestSQLiteStore(t)
		_ = store.SavePosition(context.Background(), PersistedPosition{
			Symbol: "SOLUSDT", ClientOrderID: "OLD_CID", Side: model.SideLong, StrategyID: "SLV6_H8TREND_L",
			Qty: decimal.NewFromInt(2), InitialQty: decimal.NewFromInt(2), EntryPrice: decimal.NewFromInt(100),
			SLPrice: decimal.NewFromInt(94), SLOrderID: 9001, SLClientAlgoID: "ALGO_SL_9001", OpenTime: now,
		})
		sim := NewSimExchangeAdapter(SimExchangeConfig{InitialBalance: decimal.NewFromInt(1000), Leverage: 5})
		// Entry drifted >0.1% (100 -> 101) on same side; seeded stop 99.50 is tighter than 1.5% fallback (99.485) so it MUST be adopted without cancelling.
		sim.SeedInitialPosition(ExchangePosition{Symbol: "SOLUSDT", Side: model.SideLong, Qty: decimal.NewFromInt(2), EntryPrice: decimal.NewFromInt(101)}, now)
		sim.SeedOpenStop(OpenStopInfo{Symbol: "SOLUSDT", Side: model.SideShort, AlgoID: 9001, ClientAlgoID: "ALGO_SL_9001", OrderType: "STOP_MARKET", Qty: decimal.NewFromInt(2), TriggerPrice: decimal.NewFromFloat(99.50)})
		adp := &batch1Adapter{FaultyExchangeAdapter: &FaultyExchangeAdapter{SimExchangeAdapter: sim}}

		actor := newBootActor(Config{
			Mode: "LIVE", InitialEquity: decimal.NewFromInt(1000), RequireBootReconcile: true, NowFn: func() time.Time { return now },
		}, adp, store)
		defer actor.Close()
		if err := actor.BootReconcile(context.Background()); err != nil {
			t.Fatalf("BootReconcile failed: %v", err)
		}
		snap := actor.InspectSymbol("SOLUSDT")
		if !snap.StopConfirmed || snap.StopAlgoID != 9001 {
			t.Fatalf("expected stop 9001 adopted, got %+v", snap)
		}
		adp.mu.Lock()
		cancels := append([]int64(nil), adp.cancelStopCalls...)
		adp.mu.Unlock()
		for _, id := range cancels {
			if id == 9001 {
				t.Fatalf("BootReconcile cancelled adopted active stop 9001 on entry drift!")
			}
		}
	})

	t.Run("UnderQtyStoredStopCancelledOnlyAfterRepair", func(t *testing.T) {
		_, store := openTestSQLiteStore(t)
		_ = store.SavePosition(context.Background(), PersistedPosition{
			Symbol: "ETHUSDT", ClientOrderID: "OLD_ETH", Side: model.SideLong, StrategyID: "SLV6_H8TREND_L",
			Qty: decimal.NewFromInt(1), InitialQty: decimal.NewFromInt(1), EntryPrice: decimal.NewFromInt(2000),
			SLPrice: decimal.NewFromInt(1900), SLOrderID: 9002, SLClientAlgoID: "ALGO_SL_9002", OpenTime: now,
		})
		sim := NewSimExchangeAdapter(SimExchangeConfig{InitialBalance: decimal.NewFromInt(1000), Leverage: 5})
		sim.SeedInitialPosition(ExchangePosition{Symbol: "ETHUSDT", Side: model.SideLong, Qty: decimal.NewFromInt(2), EntryPrice: decimal.NewFromInt(2010)}, now)
		sim.SeedOpenStop(OpenStopInfo{Symbol: "ETHUSDT", Side: model.SideShort, AlgoID: 9002, ClientAlgoID: "ALGO_SL_9002", OrderType: "STOP_MARKET", Qty: decimal.NewFromInt(1), TriggerPrice: decimal.NewFromInt(1900)})
		faulty := &FaultyExchangeAdapter{SimExchangeAdapter: sim}
		adp := &batch1Adapter{FaultyExchangeAdapter: faulty}

		var order []string
		faulty.onPlaceStop = func(ctx context.Context, req StopOrderRequest) (bool, StopOrderResult, error) {
			adp.mu.Lock()
			order = append(order, "PLACE")
			adp.mu.Unlock()
			return false, StopOrderResult{}, nil
		}
		actor := newBootActor(Config{
			Mode: "LIVE", InitialEquity: decimal.NewFromInt(1000), RequireBootReconcile: true, NowFn: func() time.Time { return now },
		}, adp, store)
		defer actor.Close()
		if err := actor.BootReconcile(context.Background()); err != nil {
			t.Fatalf("BootReconcile failed: %v", err)
		}
		adp.mu.Lock()
		cancels := append([]int64(nil), adp.cancelStopCalls...)
		placed := append([]string(nil), order...)
		adp.mu.Unlock()
		if len(placed) == 0 || len(cancels) != 1 || cancels[0] != 9002 {
			t.Fatalf("expected place-new-before-cancel-old for 9002, placed=%v cancels=%v", placed, cancels)
		}
		snap := actor.InspectSymbol("ETHUSDT")
		if !snap.StopConfirmed || snap.StopAlgoID == 9002 || !snap.ProtectedQty.Equal(decimal.NewFromInt(2)) {
			t.Fatalf("expected new full-qty stop protecting ETHUSDT, got %+v", snap)
		}
	})
}

func TestBatch1_P0_5_PartialFillPositionCloseCancelsRestingEntryRemainder(t *testing.T) {
	now := time.Date(2026, 7, 5, 12, 0, 0, 0, time.UTC)
	_, store := openTestSQLiteStore(t)
	sim := NewSimExchangeAdapter(SimExchangeConfig{InitialBalance: decimal.NewFromInt(2000), Leverage: 5})
	faulty := &FaultyExchangeAdapter{SimExchangeAdapter: sim}
	adp := &batch1Adapter{FaultyExchangeAdapter: faulty}
	actor := NewActor(Config{
		Mode: "LIVE", MaxSlots: 6, AccountLeverage: 5, InitialEquity: decimal.NewFromInt(2000),
		NowFn: func() time.Time { return now }, SyncIO: true,
	}, adp, store)
	defer actor.Close()
	actor.OnAccountSnapshot(AccountSnapshot{WalletBalance: decimal.NewFromInt(2000), AvailableBalance: decimal.NewFromInt(2000), EventTime: now, IsFullSnapshot: true})

	ok, err := actor.SubmitEntry(model.OrderIntent{
		ClientOrderID:  "BOT_B1_P05",
		Symbol:         "SOLUSDT",
		Side:           model.SideLong,
		StrategyID:     "SLV2_CTA_4H_L",
		EntryOrderType: "LIMIT",
		Qty:            decimal.NewFromInt(10),
		LimitPrice:     decimal.NewFromInt(100),
		SLPrice:        decimal.NewFromInt(95),
		CreatedAt:      now,
	})
	if !ok || err != nil {
		t.Fatalf("SubmitEntry failed: ok=%v err=%v", ok, err)
	}
	// Partial fill 4 of 10 on the simulated exchange, leaving 6 resting on exchange.
	evts := sim.OnTick("SOLUSDT", 0, 0, 100, 99.9, 4, true, now.Add(30*time.Second))
	for _, oe := range evts.OrderUpdates {
		actor.OnOrderUpdate(oe)
	}
	actor.WaitIdle()
	// Close the 4-unit position while 6 units remain resting.
	if !actor.ClosePositionByStrategy("SOLUSDT", "SLV2_CTA_4H_L", "TIME_STOP", decimal.NewFromInt(101), now.Add(time.Minute)) {
		t.Fatal("expected ClosePositionByStrategy to succeed")
	}
	actor.WaitIdle()

	adp.mu.Lock()
	canceled := append([]string(nil), adp.canceledOrders...)
	adp.mu.Unlock()
	foundCancel := false
	for _, cid := range canceled {
		if cid == "BOT_B1_P05" {
			foundCancel = true
		}
	}
	if !foundCancel {
		t.Fatalf("expected resting partial entry remainder BOT_B1_P05 to be cancelled, got %v", canceled)
	}
	openOrders, _ := sim.FetchOpenOrders(context.Background(), "SOLUSDT")
	if len(openOrders) != 0 {
		t.Fatalf("expected 0 resting open orders on adapter, got %+v", openOrders)
	}
	intents, _ := store.LoadEntryIntents(context.Background())
	if len(intents) != 0 {
		t.Fatalf("expected entry intent deleted after remainder cancel, got %+v", intents)
	}
}

func TestBatch1_P0_6_AccountUpdatePaZeroDoesNotDoubleCountPnLIntoBreakersOrPeak(t *testing.T) {
	now := time.Date(2026, 7, 6, 12, 0, 0, 0, time.UTC)

	t.Run("LossNotDoubleCountedIntoBreaker", func(t *testing.T) {
		sim := NewSimExchangeAdapter(SimExchangeConfig{InitialBalance: decimal.NewFromInt(1000), Leverage: 5})
		actor := NewActor(Config{
			Mode: "LIVE", MaxSlots: 6, AccountLeverage: 5, InitialEquity: decimal.NewFromInt(1000),
			MaxDailyDrawdownPct: -0.10, NowFn: func() time.Time { return now }, SyncIO: true,
		}, sim, nil)
		defer actor.Close()
		actor.OnAccountSnapshot(AccountSnapshot{WalletBalance: decimal.NewFromInt(1000), AvailableBalance: decimal.NewFromInt(1000), EventTime: now, IsFullSnapshot: true})
		_, _ = actor.SubmitEntry(model.OrderIntent{
			ClientOrderID: "BOT_P06_L", Symbol: "SOLUSDT", Side: model.SideLong, StrategyID: "SLV6_H8TREND_L",
			EntryOrderType: "MARKET", Qty: decimal.NewFromInt(1), LimitPrice: decimal.NewFromInt(100), SLPrice: decimal.NewFromInt(90), CreatedAt: now,
		})
		actor.WaitIdle()
		actor.callSync(func(st *actorState) {
			st.sym("SOLUSDT").Position.UnrealizedPnL = decimal.NewFromInt(-80)
		})

		// WS ACCOUNT_UPDATE arrives with pa=0 and wallet=920 BEFORE ORDER_TRADE_UPDATE.
		actor.OnAccountSnapshot(AccountSnapshot{
			WalletBalance: decimal.NewFromInt(920), EventTime: now.Add(time.Second), ExchangeEventTime: now.Add(time.Second),
			Positions: map[string]ExchangePosition{"SOLUSDT": {Symbol: "SOLUSDT", Side: model.SideLong, Qty: decimal.Zero, UnrealizedPnL: decimal.Zero}},
		})
		if eff := actor.GetEffectiveTotalEquityUSDT(); !eff.Equal(decimal.NewFromInt(920)) {
			t.Fatalf("expected effEq=920 without double-counting uPnL, got %s", eff)
		}
		if actor.GetRiskStateSnapshot().DailyBreakerTripped {
			t.Fatal("daily breaker (-10%%) must NOT trip on -8%% loss")
		}
	})

	t.Run("WinNotDoubleCountedIntoPeakEquity", func(t *testing.T) {
		sim := NewSimExchangeAdapter(SimExchangeConfig{InitialBalance: decimal.NewFromInt(1000), Leverage: 5})
		actor := NewActor(Config{
			Mode: "LIVE", MaxSlots: 6, AccountLeverage: 5, InitialEquity: decimal.NewFromInt(1000),
			NowFn: func() time.Time { return now }, SyncIO: true,
		}, sim, nil)
		defer actor.Close()
		actor.OnAccountSnapshot(AccountSnapshot{WalletBalance: decimal.NewFromInt(1000), AvailableBalance: decimal.NewFromInt(1000), EventTime: now, IsFullSnapshot: true})
		_, _ = actor.SubmitEntry(model.OrderIntent{
			ClientOrderID: "BOT_P06_W", Symbol: "ETHUSDT", Side: model.SideLong, StrategyID: "SLV6_H8TREND_L",
			EntryOrderType: "MARKET", Qty: decimal.NewFromInt(1), LimitPrice: decimal.NewFromInt(100), SLPrice: decimal.NewFromInt(90), CreatedAt: now,
		})
		actor.WaitIdle()
		actor.callSync(func(st *actorState) {
			st.sym("ETHUSDT").Position.UnrealizedPnL = decimal.NewFromInt(80)
		})

		actor.OnAccountSnapshot(AccountSnapshot{
			WalletBalance: decimal.NewFromInt(1080), EventTime: now.Add(time.Second), ExchangeEventTime: now.Add(time.Second),
			Positions: map[string]ExchangePosition{"ETHUSDT": {Symbol: "ETHUSDT", Side: model.SideLong, Qty: decimal.Zero, UnrealizedPnL: decimal.Zero}},
		})
		if peak := actor.GetRiskStateSnapshot().PeakEquity; !peak.Equal(decimal.NewFromInt(1080)) {
			t.Fatalf("expected peakEquity=1080 without double-counting win, got %s", peak)
		}
	})
}

func TestBatch1_P0_7_StaleRefreshAccountAndLaggingWSDoNotResurrectOrCorrupt(t *testing.T) {
	now := time.Date(2026, 7, 7, 12, 0, 0, 0, time.UTC)

	t.Run("StaleRESTCannotResurrectClosedOrShrinkQty", func(t *testing.T) {
		sim := NewSimExchangeAdapter(SimExchangeConfig{InitialBalance: decimal.NewFromInt(1000), Leverage: 5})
		faulty := &FaultyExchangeAdapter{SimExchangeAdapter: sim}
		adp := &batch1Adapter{FaultyExchangeAdapter: faulty}
		actor := NewActor(Config{
			Mode: "LIVE", MaxSlots: 6, AccountLeverage: 5, InitialEquity: decimal.NewFromInt(1000),
			NowFn: func() time.Time { return now }, SyncIO: true,
		}, adp, nil)
		defer actor.Close()
		actor.OnAccountSnapshot(AccountSnapshot{WalletBalance: decimal.NewFromInt(1000), AvailableBalance: decimal.NewFromInt(1000), EventTime: now, IsFullSnapshot: true})

		// Open SOLUSDT (closed during REST) and ETHUSDT (partial fill 1->2 during REST).
		_, _ = actor.SubmitEntry(model.OrderIntent{
			ClientOrderID: "BOT_P07_SOL", Symbol: "SOLUSDT", Side: model.SideLong, StrategyID: "SLV6_H8TREND_L",
			EntryOrderType: "MARKET", Qty: decimal.NewFromInt(1), LimitPrice: decimal.NewFromInt(100), SLPrice: decimal.NewFromInt(95), CreatedAt: now,
		})
		_, _ = actor.SubmitEntry(model.OrderIntent{
			ClientOrderID: "BOT_P07_ETH", Symbol: "ETHUSDT", Side: model.SideLong, StrategyID: "SLV2_CTA_4H_L",
			EntryOrderType: "LIMIT", Qty: decimal.NewFromInt(2), LimitPrice: decimal.NewFromInt(100), SLPrice: decimal.NewFromInt(95), CreatedAt: now,
		})
		actor.OnOrderUpdate(model.OrderTradeUpdateEvent{
			ClientOrderID: "BOT_P07_ETH", Symbol: "ETHUSDT", OrderSide: model.SideLong,
			Status: model.StatusPartiallyFilled, CumFilledQty: decimal.NewFromInt(1), AvgPrice: decimal.NewFromInt(100),
		})
		actor.WaitIdle()

		inFlight := make(chan struct{})
		release := make(chan struct{})
		adp.onFetchAccount = func(ctx context.Context) (bool, AccountSnapshot, error) {
			close(inFlight)
			<-release
			return true, AccountSnapshot{
				WalletBalance:    decimal.NewFromInt(1000),
				AvailableBalance: decimal.NewFromInt(950),
				EventTime:        now,
				IsFullSnapshot:   true,
				Positions: map[string]ExchangePosition{
					"SOLUSDT": {Symbol: "SOLUSDT", Side: model.SideLong, Qty: decimal.NewFromInt(1), EntryPrice: decimal.NewFromInt(100)},
					"ETHUSDT": {Symbol: "ETHUSDT", Side: model.SideLong, Qty: decimal.NewFromInt(1), EntryPrice: decimal.NewFromInt(100)},
				},
			}, nil
		}

		errCh := make(chan error, 1)
		go func() { errCh <- actor.RefreshAccount(context.Background()) }()
		<-inFlight

		// Close SOLUSDT, open a resting LIMIT on SOLUSDT, and fill ETHUSDT qty 1 -> 2 while REST is blocked.
		actor.ClosePositionByStrategy("SOLUSDT", "SLV6_H8TREND_L", "EXIT", decimal.NewFromInt(101), now.Add(time.Second))
		actor.WaitIdle()
		_, _ = actor.SubmitEntry(model.OrderIntent{
			ClientOrderID: "BOT_P07_SOL_NEW", Symbol: "SOLUSDT", Side: model.SideLong, StrategyID: "SLV2_CTA_4H_L",
			EntryOrderType: "LIMIT", Qty: decimal.NewFromInt(1), LimitPrice: decimal.NewFromInt(99), SLPrice: decimal.NewFromInt(95), CreatedAt: now.Add(2 * time.Second),
		})
		actor.OnOrderUpdate(model.OrderTradeUpdateEvent{
			ClientOrderID: "BOT_P07_ETH", Symbol: "ETHUSDT", OrderSide: model.SideLong,
			Status: model.StatusFilled, CumFilledQty: decimal.NewFromInt(2), AvgPrice: decimal.NewFromInt(100),
		})
		actor.WaitIdle()

		close(release)
		if err := <-errCh; err != nil {
			t.Fatalf("RefreshAccount failed: %v", err)
		}

		solSnap := actor.InspectSymbol("SOLUSDT")
		if solSnap.HasPosition || !solSnap.HasEntryOrder {
			t.Fatalf("stale REST must not resurrect closed SOLUSDT or falsely fill new LIMIT, got %+v", solSnap)
		}
		ethSnap := actor.InspectSymbol("ETHUSDT")
		if !ethSnap.Qty.Equal(decimal.NewFromInt(2)) {
			t.Fatalf("stale REST must not shrink ETHUSDT qty from 2 to 1, got %s", ethSnap.Qty)
		}
	})

	t.Run("LaggingWSAccountUpdateAfterNewerOrderUpdateIgnored", func(t *testing.T) {
		sim := NewSimExchangeAdapter(SimExchangeConfig{InitialBalance: decimal.NewFromInt(1000), Leverage: 5})
		actor := NewActor(Config{
			Mode: "LIVE", MaxSlots: 6, AccountLeverage: 5, InitialEquity: decimal.NewFromInt(1000),
			NowFn: func() time.Time { return now }, SyncIO: true,
		}, sim, nil)
		defer actor.Close()
		actor.OnAccountSnapshot(AccountSnapshot{WalletBalance: decimal.NewFromInt(1000), AvailableBalance: decimal.NewFromInt(1000), EventTime: now, IsFullSnapshot: true})

		_, _ = actor.SubmitEntry(model.OrderIntent{
			ClientOrderID: "BOT_P07_WS", Symbol: "SOLUSDT", Side: model.SideLong, StrategyID: "SLV6_H8TREND_L",
			EntryOrderType: "MARKET", Qty: decimal.NewFromInt(1), LimitPrice: decimal.NewFromInt(100), SLPrice: decimal.NewFromInt(95), CreatedAt: now,
		})
		actor.WaitIdle()

		// Close via WS ORDER_TRADE_UPDATE at exchange T=100s.
		actor.OnOrderUpdate(model.OrderTradeUpdateEvent{
			ClientOrderID: "EXIT_100", ExchangeOrderID: 55, Symbol: "SOLUSDT", OrderSide: model.SideShort,
			Status: model.StatusFilled, CumFilledQty: decimal.NewFromInt(1), AvgPrice: decimal.NewFromInt(101),
			ExchangeEventTime: now.Add(100 * time.Second),
		})
		actor.WaitIdle()

		// Lagging WS ACCOUNT_UPDATE with ExchangeEventTime=95s (local EventTime=101s) must NOT resurrect position.
		actor.OnAccountSnapshot(AccountSnapshot{
			WalletBalance:     decimal.NewFromInt(1000),
			EventTime:         now.Add(101 * time.Second),
			ExchangeEventTime: now.Add(95 * time.Second),
			IsFullSnapshot:    false,
			Positions: map[string]ExchangePosition{
				"SOLUSDT": {Symbol: "SOLUSDT", Side: model.SideLong, Qty: decimal.NewFromInt(1), EntryPrice: decimal.NewFromInt(100)},
			},
		})
		if actor.InspectSymbol("SOLUSDT").HasPosition {
			t.Fatal("lagging WS ACCOUNT_UPDATE must not resurrect closed position")
		}
	})
}

func TestBatch1_P1_1_UpdateStrategyTrailingSLParityCrossingQuantizeAndTier3(t *testing.T) {
	now := time.Date(2026, 7, 8, 12, 0, 0, 0, time.UTC)
	actor, faulty := newTestFaultyActor(t, 1000, now, true)
	actor.cfg.GetExchangeFilterFn = func(symbol string) (model.ExchangeFilter, bool) {
		return model.ExchangeFilter{TickSize: decimal.NewFromFloat(0.01), StepSize: decimal.NewFromFloat(0.1), MinQty: decimal.NewFromFloat(0.1)}, true
	}

	_, err := actor.SubmitEntry(model.OrderIntent{
		ClientOrderID: "BOT_B1_P11_L", Symbol: "SOLUSDT", Side: model.SideLong, StrategyID: "SLV6_H8TREND_L",
		EntryOrderType: "MARKET", Qty: decimal.NewFromInt(1), LimitPrice: decimal.NewFromInt(100), SLPrice: decimal.NewFromInt(95), CreatedAt: now,
	})
	if err != nil {
		t.Fatalf("submit failed: %v", err)
	}
	actor.WaitIdle()
	faulty.mu.Lock()
	initialStops := len(faulty.placedStopReqs)
	faulty.mu.Unlock()

	var markBefore decimal.Decimal
	actor.callSync(func(st *actorState) { markBefore = st.sym("SOLUSDT").Position.LastMarkPrice })

	// Pre-crossed LONG candidate must reject locally without touching exchange or LastMarkPrice.
	if actor.UpdateStrategyTrailingSL("SOLUSDT", "SLV6_H8TREND_L", decimal.NewFromInt(101), decimal.NewFromInt(100)) {
		t.Fatal("expected crossed LONG trailing SL to reject")
	}
	var lastMark decimal.Decimal
	actor.callSync(func(st *actorState) { lastMark = st.sym("SOLUSDT").Position.LastMarkPrice })
	if !lastMark.Equal(markBefore) {
		t.Fatalf("LastMarkPrice must not change on rejected trail: before=%s after=%s", markBefore, lastMark)
	}

	// Valid loss-side trailing SL (97 < entry 100): ProtectionTier stays 0, IsBreakEven stays false.
	if !actor.UpdateStrategyTrailingSL("SOLUSDT", "SLV6_H8TREND_L", decimal.NewFromFloat(97.00), decimal.NewFromInt(102)) {
		t.Fatal("expected valid loss-side trailing SL update")
	}
	views := actor.GetActivePositions()
	if len(views) != 1 || views[0].ProtectionTier != 0 || views[0].IsBreakEven {
		t.Fatalf("loss-side SLV6 trail must keep tier=0 & IsBreakEven=false, got %+v", views)
	}

	// Sub-tick candidate rounding back to 97.00 must reject with 0 extra PlaceStopOrder calls.
	faulty.mu.Lock()
	beforeSubTick := len(faulty.placedStopReqs)
	faulty.mu.Unlock()
	if actor.UpdateStrategyTrailingSL("SOLUSDT", "SLV6_H8TREND_L", decimal.NewFromFloat(97.004), decimal.NewFromInt(102)) {
		t.Fatal("expected sub-tick candidate rounding back to 97.00 to reject")
	}
	faulty.mu.Lock()
	afterSubTick := len(faulty.placedStopReqs)
	faulty.mu.Unlock()
	if afterSubTick != beforeSubTick {
		t.Fatalf("sub-tick candidate must not call PlaceStopOrder: before=%d after=%d", beforeSubTick, afterSubTick)
	}

	// Advance mark price to 105 so profit-side trailing SL 101 does not cross LastMarkPrice.
	actor.OnRealtimeTick("SOLUSDT", 0, 0, 105, 0, 0, false, now.Add(time.Second))
	actor.WaitIdle()

	// Valid profit-side trailing SL (101 >= entry 100): ProtectionTier=3 & IsBreakEven=true ([TRAIL+]).
	if !actor.UpdateStrategyTrailingSL("SOLUSDT", "SLV6_H8TREND_L", decimal.NewFromInt(101), decimal.NewFromInt(105)) {
		t.Fatal("expected valid profit-side trailing SL update")
	}
	views = actor.GetActivePositions()
	if len(views) != 1 || views[0].ProtectionTier != 3 || !views[0].IsBreakEven {
		t.Fatalf("profit-side SLV6 trail must set tier=3 & IsBreakEven=true, got %+v", views)
	}
	if initialStops == 0 {
		t.Fatal("expected initial stop recorded")
	}

	// Pre-crossed SHORT candidate must also reject locally.
	_, err = actor.SubmitEntry(model.OrderIntent{
		ClientOrderID: "BOT_B1_P11_S", Symbol: "DOGEUSDT", Side: model.SideShort, StrategyID: "SLV7_IDIO8H_S",
		EntryOrderType: "MARKET", Qty: decimal.NewFromInt(10), LimitPrice: decimal.NewFromInt(10), SLPrice: decimal.NewFromFloat(10.8), CreatedAt: now,
	})
	if err != nil {
		t.Fatalf("short submit failed: %v", err)
	}
	actor.WaitIdle()
	if actor.UpdateStrategyTrailingSL("DOGEUSDT", "SLV7_IDIO8H_S", decimal.NewFromFloat(9.50), decimal.NewFromFloat(9.60)) {
		t.Fatal("expected crossed SHORT trailing SL to reject")
	}
}
