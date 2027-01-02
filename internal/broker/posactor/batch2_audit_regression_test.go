package posactor

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/shopspring/decimal"
	"trml/internal/exchange"
	"trml/internal/model"
	"trml/internal/storage"
)

type batch2Adapter struct {
	*batch1Adapter
	mu              sync.Mutex
	onFetchStops    func(ctx context.Context) (bool, []OpenStopInfo, error)
	onFetchClosedPn func(ctx context.Context, req ClosedTradeLookupRequest) (bool, *ClosedTradeFillSummary, error)
}

func (b *batch2Adapter) FetchOpenStops(ctx context.Context, symbol string) ([]OpenStopInfo, error) {
	b.mu.Lock()
	hook := b.onFetchStops
	b.mu.Unlock()
	if hook != nil {
		if handled, res, err := hook(ctx); handled {
			return res, err
		}
	}
	return b.batch1Adapter.FetchOpenStops(ctx, symbol)
}

func (b *batch2Adapter) FetchClosedTradePnL(ctx context.Context, req ClosedTradeLookupRequest) (*ClosedTradeFillSummary, error) {
	b.mu.Lock()
	hook := b.onFetchClosedPn
	b.mu.Unlock()
	if hook != nil {
		if handled, res, err := hook(ctx, req); handled {
			return res, err
		}
	}
	return b.batch1Adapter.FetchClosedTradePnL(ctx, req)
}

func TestBatch2_P1_2_DryRunRestartEquityAndPureRealizedEquity(t *testing.T) {
	now := time.Date(2026, 8, 1, 0, 0, 0, 0, time.UTC)
	db, _ := openTestSQLiteStore(t)
	store := NewSQLiteStateStore(storage.NewRepository(db), "DRY_RUN", true)
	// Start wallet = $1000.00
	// Open LONG qty=10 @ 100.00 with 0.05% taker fee => entryFee = $0.50 => wallet = $999.50, PureRealized = $1000.00
	// Funding tick at +8h (rate=0.001, mark=100) => cashflow = -$1.00 => wallet = $998.50, PureRealized = $1000.00
	// Restart from DB using PureRealized = $1000.00 + SeedInitialPositionFull => wallet MUST stay $998.50
	// Close LONG qty=10 @ 101.00 (no slip) with 0.05% taker fee => gross=+$10.00, exitFee=$0.505, netPnL=+$7.995
	// Final wallet == PureRealized == $1007.995
	sim := NewSimExchangeAdapter(SimExchangeConfig{
		InitialBalance: decimal.NewFromInt(1000), Leverage: 5, MakerFeeRate: 0.0002, TakerFeeRate: 0.0005, SlippageRate: 0,
	})
	sim.SetNowFn(func() time.Time { return now })
	actor := newBootActor(Config{
		Mode: "DRY_RUN", InitialEquity: decimal.NewFromInt(1000), MakerFeeRate: 0.0002, TakerFeeRate: 0.0005,
		NowFn: func() time.Time { return now },
	}, sim, store)
	if err := actor.BootReconcile(context.Background()); err != nil {
		t.Fatalf("initial BootReconcile failed: %v", err)
	}
	ok, err := actor.SubmitEntry(model.OrderIntent{
		ClientOrderID: "DRY_P12_1", Symbol: "SOLUSDT", Side: model.SideLong, StrategyID: "SLV6_H8TREND_L",
		EntryOrderType: "MARKET", Qty: decimal.NewFromInt(10), LimitPrice: decimal.NewFromInt(100), SLPrice: decimal.NewFromInt(98), CreatedAt: now,
	})
	if !ok || err != nil {
		t.Fatalf("submit failed: ok=%v err=%v", ok, err)
	}
	actor.WaitIdle()
	actor.ApplyFundingTick("SOLUSDT", 100, 0.001, now.Add(8*time.Hour))
	actor.WaitIdle()

	pureBefore := actor.GetPureRealizedEquityClosedTradesUSDT()
	rsBefore := actor.GetRiskStateSnapshot()
	if !rsBefore.WalletBalance.Equal(decimal.RequireFromString("998.5")) {
		t.Fatalf("wallet before restart = %s, want 998.5", rsBefore.WalletBalance)
	}
	if !pureBefore.Equal(decimal.NewFromInt(1000)) {
		t.Fatalf("PureRealizedEquity before restart = %s, want 1000", pureBefore)
	}
	actor.Close()

	// Simulated restart seeding SimExchangeAdapter with persisted PureRealizedEquity ($1000) + open position.
	saved, err := store.LoadPositions(context.Background())
	if err != nil || len(saved) != 1 {
		t.Fatalf("LoadPositions failed: len=%d err=%v", len(saved), err)
	}
	sim2 := NewSimExchangeAdapter(SimExchangeConfig{
		InitialBalance: pureBefore, Leverage: 5, MakerFeeRate: 0.0002, TakerFeeRate: 0.0005, SlippageRate: 0,
	})
	sim2.SetNowFn(func() time.Time { return now.Add(9 * time.Hour) })
	sp := saved[0]
	sim2.SeedInitialPositionFull(ExchangePosition{
		Symbol: sp.Symbol, Side: sp.Side, Qty: sp.Qty, EntryPrice: sp.EntryPrice,
	}, sp.OpenTime, sp.EntryFee, sp.FundingPaid, sp.LastMarkPrice, sp.LastFundingEpoch)
	actor2 := newBootActor(Config{
		Mode: "DRY_RUN", InitialEquity: pureBefore, MakerFeeRate: 0.0002, TakerFeeRate: 0.0005,
		RequireBootReconcile: true, NowFn: func() time.Time { return now.Add(9 * time.Hour) },
	}, sim2, store)
	defer actor2.Close()
	if err := actor2.BootReconcile(context.Background()); err != nil {
		t.Fatalf("BootReconcile failed: %v", err)
	}
	if w := actor2.GetRiskStateSnapshot().WalletBalance; !w.Equal(decimal.RequireFromString("998.5")) {
		t.Fatalf("wallet after restart = %s, want 998.5 (entryFee+funding must stay deducted)", w)
	}
	if p := actor2.GetPureRealizedEquityClosedTradesUSDT(); !p.Equal(decimal.NewFromInt(1000)) {
		t.Fatalf("PureRealizedEquity after restart = %s, want 1000", p)
	}

	var closedNet decimal.Decimal
	actor2.cfg.OnTradeClosedFn = func(rec ClosedTradeEvent) { closedNet = rec.NetPnL }
	actor2.ClosePositionByStrategy("SOLUSDT", "SLV6_H8TREND_L", "EXIT", decimal.NewFromInt(101), now.Add(9*time.Hour))
	actor2.WaitIdle()
	wantFinal := decimal.RequireFromString("1007.995")
	if !closedNet.Equal(decimal.RequireFromString("7.995")) {
		t.Fatalf("closed NetPnL = %s, want 7.995", closedNet)
	}
	if w := actor2.GetRiskStateSnapshot().WalletBalance; !w.Equal(wantFinal) {
		t.Fatalf("final wallet = %s, want %s", w, wantFinal)
	}
	if p := actor2.GetPureRealizedEquityClosedTradesUSDT(); !p.Equal(wantFinal) {
		t.Fatalf("final PureRealizedEquity = %s, want %s", p, wantFinal)
	}
}

func TestBatch2_P1_3_AggTradeDoesNotMutateMarkPricePeakOrTrailing(t *testing.T) {
	now := time.Date(2026, 8, 2, 12, 0, 0, 0, time.UTC)
	sim := NewSimExchangeAdapter(SimExchangeConfig{InitialBalance: decimal.NewFromInt(1000), Leverage: 5})
	actor := NewActor(Config{
		Mode: "DRY_RUN", MaxSlots: 6, AccountLeverage: 5, InitialEquity: decimal.NewFromInt(1000),
		TrailingEnabled: true, ChandelierTrailing: true, TrailingDistanceATR: 2.0,
		NowFn: func() time.Time { return now }, SyncIO: true,
	}, sim, nil)
	defer actor.Close()

	_, _ = actor.SubmitEntry(model.OrderIntent{
		ClientOrderID: "DRY_P13", Symbol: "SOLUSDT", Side: model.SideLong, StrategyID: "SLV2_CTA_4H_L",
		EntryOrderType: "MARKET", Qty: decimal.NewFromInt(1), LimitPrice: decimal.NewFromInt(100), SLPrice: decimal.NewFromInt(95),
		ATRAtEntry: decimal.NewFromInt(2), CreatedAt: now,
	})
	actor.WaitIdle()
	var markBefore, peakBefore, slBefore decimal.Decimal
	var markAtBefore time.Time
	actor.callSync(func(st *actorState) {
		p := st.sym("SOLUSDT").Position
		markBefore, peakBefore, slBefore, markAtBefore = p.LastMarkPrice, p.PeakPrice, p.CurrentSLPrice, p.MarkUpdatedAt
	})

	// Send noisy @aggTrade (markPrice=0, tradePrice=120).
	actor.OnRealtimeTick("SOLUSDT", 0, 0, 0, 120, 5, false, now.Add(30*time.Second))
	actor.WaitIdle()

	actor.callSync(func(st *actorState) {
		p := st.sym("SOLUSDT").Position
		if !p.LastMarkPrice.Equal(markBefore) || !p.PeakPrice.Equal(peakBefore) || !p.CurrentSLPrice.Equal(slBefore) || !p.MarkUpdatedAt.Equal(markAtBefore) {
			t.Fatalf("aggTrade must not mutate mark/peak/SL/MarkUpdatedAt: before=(%s,%s,%s,%v) after=(%s,%s,%s,%v)",
				markBefore, peakBefore, slBefore, markAtBefore, p.LastMarkPrice, p.PeakPrice, p.CurrentSLPrice, p.MarkUpdatedAt)
		}
	})
}

func TestBatch2_P1_4_HTTP500AmbiguousPostEntersUnknownNotRejected(t *testing.T) {
	now := time.Date(2026, 8, 3, 12, 0, 0, 0, time.UTC)
	actor, faulty := newTestFaultyActor(t, 1000, now, true)
	errHTTP500 := errors.New("exchange: ambiguous POST /fapi/v1/order HTTP 500 (retry aborted to prevent duplicate order): internal error")
	if !exchange.IsUncertainOrderError(errHTTP500) {
		t.Fatal("HTTP 500 ambiguous POST error must be classified uncertain")
	}
	faulty.onPlaceEntry = func(ctx context.Context, intent model.OrderIntent) (bool, PlaceEntryResult, error) {
		return true, PlaceEntryResult{Uncertain: exchange.IsUncertainOrderError(errHTTP500)}, errHTTP500
	}
	_, _ = actor.SubmitEntry(model.OrderIntent{
		ClientOrderID: "LIVE_P14", Symbol: "SOLUSDT", Side: model.SideLong, StrategyID: "SLV6_H8TREND_L",
		EntryOrderType: "MARKET", Qty: decimal.NewFromInt(1), LimitPrice: decimal.NewFromInt(100), SLPrice: decimal.NewFromInt(95), CreatedAt: now,
	})
	snap := actor.InspectSymbol("SOLUSDT")
	if !snap.HasEntryOrder || snap.OrderState != OrderStateUnknown {
		t.Fatalf("ambiguous HTTP 500 must retain OrderStateUnknown, got %+v", snap)
	}
}

func TestBatch2_P1_5_VerifyProtectionsFencingAndTriggerPriceTighten(t *testing.T) {
	now := time.Date(2026, 8, 4, 12, 0, 0, 0, time.UTC)

	t.Run("StaleFetchOpenStopsDoesNotWipeNewStop", func(t *testing.T) {
		sim := NewSimExchangeAdapter(SimExchangeConfig{InitialBalance: decimal.NewFromInt(1000), Leverage: 5})
		faulty := &FaultyExchangeAdapter{SimExchangeAdapter: sim}
		adp := &batch2Adapter{batch1Adapter: &batch1Adapter{FaultyExchangeAdapter: faulty}}
		actor := NewActor(Config{
			Mode: "LIVE", MaxSlots: 6, AccountLeverage: 5, InitialEquity: decimal.NewFromInt(1000),
			NowFn: func() time.Time { return now }, SyncIO: true,
		}, adp, nil)
		defer actor.Close()
		actor.OnAccountSnapshot(AccountSnapshot{WalletBalance: decimal.NewFromInt(1000), AvailableBalance: decimal.NewFromInt(1000), EventTime: now, IsFullSnapshot: true})

		_, _ = actor.SubmitEntry(model.OrderIntent{
			ClientOrderID: "P15_1", Symbol: "SOLUSDT", Side: model.SideLong, StrategyID: "SLV6_H8TREND_L",
			EntryOrderType: "MARKET", Qty: decimal.NewFromInt(1), LimitPrice: decimal.NewFromInt(100), SLPrice: decimal.NewFromInt(95), CreatedAt: now,
		})
		actor.WaitIdle()
		inFlight := make(chan struct{})
		release := make(chan struct{})
		adp.onFetchStops = func(ctx context.Context) (bool, []OpenStopInfo, error) {
			close(inFlight)
			<-release
			return true, nil, nil // stale empty stops response
		}
		done := make(chan struct{})
		go func() {
			actor.VerifyProtections(context.Background())
			close(done)
		}()
		<-inFlight

		// Trail SL while FetchOpenStops is in flight (changes PlanSeq).
		actor.OnRealtimeTick("SOLUSDT", 0, 0, 102, 0, 0, false, now.Add(time.Second))
		actor.UpdateStrategyTrailingSL("SOLUSDT", "SLV6_H8TREND_L", decimal.NewFromInt(97), decimal.NewFromInt(102))
		actor.WaitIdle()
		newStopID := actor.InspectSymbol("SOLUSDT").StopAlgoID
		faulty.mu.Lock()
		stopsBefore := len(faulty.placedStopReqs)
		faulty.mu.Unlock()

		close(release)
		<-done
		actor.WaitIdle()
		if snap := actor.InspectSymbol("SOLUSDT"); !snap.StopConfirmed || snap.StopAlgoID != newStopID {
			t.Fatalf("stale VerifyProtections wiped newly confirmed stop: want %d got %+v", newStopID, snap)
		}
		faulty.mu.Lock()
		stopsAfter := len(faulty.placedStopReqs)
		faulty.mu.Unlock()
		if stopsAfter != stopsBefore {
			t.Fatalf("stale VerifyProtections placed duplicate stop: before=%d after=%d", stopsBefore, stopsAfter)
		}
	})

	t.Run("LooserExchangeStopTightenedWithoutZeroingAlgoID", func(t *testing.T) {
		sim := NewSimExchangeAdapter(SimExchangeConfig{InitialBalance: decimal.NewFromInt(1000), Leverage: 5})
		faulty := &FaultyExchangeAdapter{SimExchangeAdapter: sim}
		adp := &batch2Adapter{batch1Adapter: &batch1Adapter{FaultyExchangeAdapter: faulty}}
		actor := NewActor(Config{
			Mode: "LIVE", MaxSlots: 6, AccountLeverage: 5, InitialEquity: decimal.NewFromInt(1000),
			NowFn: func() time.Time { return now }, SyncIO: true,
		}, adp, nil)
		defer actor.Close()
		actor.OnAccountSnapshot(AccountSnapshot{WalletBalance: decimal.NewFromInt(1000), AvailableBalance: decimal.NewFromInt(1000), EventTime: now, IsFullSnapshot: true})
		_, _ = actor.SubmitEntry(model.OrderIntent{
			ClientOrderID: "P15_2", Symbol: "ETHUSDT", Side: model.SideLong, StrategyID: "SLV6_H8TREND_L",
			EntryOrderType: "MARKET", Qty: decimal.NewFromInt(1), LimitPrice: decimal.NewFromInt(100), SLPrice: decimal.NewFromInt(96), CreatedAt: now,
		})
		actor.WaitIdle()
		adp.onFetchStops = func(ctx context.Context) (bool, []OpenStopInfo, error) {
			return true, []OpenStopInfo{{
				Symbol: "ETHUSDT", Side: model.SideShort, OrderType: "STOP_MARKET", AlgoID: 7777,
				ClientAlgoID: "ALGO_SL_LOOSE", Qty: decimal.NewFromInt(1), TriggerPrice: decimal.NewFromInt(90),
			}}, nil
		}
		actor.VerifyProtections(context.Background())
		actor.WaitIdle()

		snap := actor.InspectSymbol("ETHUSDT")
		if !snap.StopConfirmed || !snap.StopPrice.Equal(decimal.NewFromInt(96)) {
			t.Fatalf("expected looser stop tightened to 96, got %+v", snap)
		}
		adp.mu.Lock()
		cancels := append([]int64(nil), adp.cancelStopCalls...)
		adp.mu.Unlock()
		found := false
		for _, id := range cancels {
			if id == 7777 {
				found = true
			}
		}
		if !found {
			t.Fatalf("expected old looser stop 7777 cancelled after replacement, got cancels=%v", cancels)
		}
	})
}

func TestBatch2_P1_6_LiquidationSafetyRoundingNoOptimisticOverwriteAnd2021(t *testing.T) {
	now := time.Date(2026, 8, 5, 12, 0, 0, 0, time.UTC)
	actor, faulty := newTestFaultyActor(t, 1000, now, true)
	actor.cfg.GetExchangeFilterFn = func(symbol string) (model.ExchangeFilter, bool) {
		return model.ExchangeFilter{TickSize: decimal.NewFromFloat(0.01), StepSize: decimal.NewFromFloat(0.1)}, true
	}
	_, _ = actor.SubmitEntry(model.OrderIntent{
		ClientOrderID: "P16_L", Symbol: "SOLUSDT", Side: model.SideLong, StrategyID: "SLV6_H8TREND_L",
		EntryOrderType: "MARKET", Qty: decimal.NewFromInt(1), LimitPrice: decimal.NewFromInt(100), SLPrice: decimal.NewFromInt(90), CreatedAt: now,
	})
	actor.WaitIdle()

	// Transient failure MUST NOT overwrite CurrentSLPrice optimistically.
	faulty.onPlaceStop = func(ctx context.Context, req StopOrderRequest) (bool, StopOrderResult, error) {
		if !req.StopPrice.Equal(decimal.RequireFromString("95.13")) {
			t.Errorf("LONG liq safety SL must round UP away from liqPrice: want 95.13 got %s", req.StopPrice)
		}
		return true, StopOrderResult{ClientAlgoID: req.ClientAlgoID}, errors.New("HTTP 503")
	}
	actor.UpdateLiquidationSafetySL("SOLUSDT", decimal.RequireFromString("95.121"))
	actor.WaitIdle()
	var curSL decimal.Decimal
	actor.callSync(func(st *actorState) { curSL = st.sym("SOLUSDT").Position.CurrentSLPrice })
	if !curSL.Equal(decimal.NewFromInt(90)) {
		t.Fatalf("failed UpdateLiquidationSafetySL must not overwrite CurrentSLPrice optimistically, got %s", curSL)
	}

	// -2021 on LIQUIDATION_SAFETY_GUARD must trigger emergency fallback close.
	faulty.onPlaceStop = func(ctx context.Context, req StopOrderRequest) (bool, StopOrderResult, error) {
		return true, StopOrderResult{ClientAlgoID: req.ClientAlgoID, ImmediateTrigger: true}, errors.New("code=-2021 immediately trigger")
	}
	actor.UpdateLiquidationSafetySL("SOLUSDT", decimal.RequireFromString("95.121"))
	actor.WaitIdle()
	if actor.InspectSymbol("SOLUSDT").HasPosition {
		t.Fatal("expected -2021 on LIQUIDATION_SAFETY_GUARD to trigger emergency close")
	}
}

func TestBatch2_P1_7_SubmitEntry5022RetryNewClientIDNudgeAndDisabledReject(t *testing.T) {
	now := time.Date(2026, 8, 6, 12, 0, 0, 0, time.UTC)

	t.Run("DisabledRepegRejectsCrossingLocally", func(t *testing.T) {
		actor, _ := newTestFaultyActor(t, 1000, now, true)
		actor.cfg.MaxEntryRepegAttempts = -1
		actor.cfg.GetBestQuoteFn = func(symbol string) (float64, float64, bool) { return 99.9, 100.0, true }
		ok, err := actor.SubmitEntry(model.OrderIntent{
			ClientOrderID: "P17_CROSS", Symbol: "SOLUSDT", Side: model.SideLong, StrategyID: "SLV2_CTA_4H_L",
			EntryOrderType: "LIMIT", Qty: decimal.NewFromInt(1), LimitPrice: decimal.NewFromInt(100), SLPrice: decimal.NewFromInt(95), CreatedAt: now,
		})
		if ok || err == nil || actor.InspectSymbol("SOLUSDT").HasEntryOrder {
			t.Fatalf("disabled repeg must reject crossing LIMIT before reserving slot: ok=%v err=%v", ok, err)
		}
	})

	t.Run("5022RetryNudgesAndMintsNewClientID", func(t *testing.T) {
		_, store := openTestSQLiteStore(t)
		sim := NewSimExchangeAdapter(SimExchangeConfig{InitialBalance: decimal.NewFromInt(1000), Leverage: 5})
		faulty := &FaultyExchangeAdapter{SimExchangeAdapter: sim}
		actor := newBootActor(Config{
			Mode: "LIVE", InitialEquity: decimal.NewFromInt(1000), MaxEntryRepegAttempts: 3, MaxEntryRepegDriftPct: 0.01,
			NowFn: func() time.Time { return now },
			GetBestQuoteFn: func(symbol string) (float64, float64, bool) {
				return 100.00, 100.01, true
			},
			GetExchangeFilterFn: func(symbol string) (model.ExchangeFilter, bool) {
				return model.ExchangeFilter{TickSize: decimal.NewFromFloat(0.01), MinNotional: decimal.NewFromFloat(5)}, true
			},
		}, faulty, store)
		defer actor.Close()
		if err := actor.BootReconcile(context.Background()); err != nil {
			t.Fatalf("BootReconcile failed: %v", err)
		}
		var seenCIDs []string
		var seenLimits []decimal.Decimal
		faulty.onPlaceEntry = func(ctx context.Context, intent model.OrderIntent) (bool, PlaceEntryResult, error) {
			seenCIDs = append(seenCIDs, intent.ClientOrderID)
			seenLimits = append(seenLimits, intent.LimitPrice)
			if len(seenCIDs) == 1 {
				return true, PlaceEntryResult{}, errors.New("APIError code=-5022: Post Only order rejected")
			}
			return false, PlaceEntryResult{}, nil
		}
		ok, err := actor.SubmitEntry(model.OrderIntent{
			ClientOrderID: "P17_ORIG", Symbol: "SOLUSDT", Side: model.SideLong, StrategyID: "SLV2_CTA_4H_L",
			EntryOrderType: "LIMIT", Qty: decimal.NewFromInt(1), LimitPrice: decimal.NewFromInt(100), SLPrice: decimal.NewFromInt(95), CreatedAt: now,
		})
		actor.WaitIdle()
		if !ok || err != nil {
			t.Fatalf("expected -5022 retry to succeed, ok=%v err=%v", ok, err)
		}
		if len(seenCIDs) != 2 || seenCIDs[0] == seenCIDs[1] {
			t.Fatalf("expected fresh ClientOrderID on -5022 retry, got %v", seenCIDs)
		}
		if !seenLimits[1].Equal(decimal.RequireFromString("99.99")) {
			t.Fatalf("expected 1-tick outward nudge to 99.99, got %v", seenLimits)
		}
		intents, _ := store.LoadEntryIntents(context.Background())
		if len(intents) != 1 || intents[0].ClientOrderID != seenCIDs[1] {
			t.Fatalf("expected only new intent persisted, got %+v", intents)
		}
	})
}

func TestBatch2_P1_8_ResolveUnknownOrder2013DoesNotWipePartialFillPosition(t *testing.T) {
	now := time.Date(2026, 8, 7, 12, 0, 0, 0, time.UTC)
	actor, faulty := newTestFaultyActor(t, 1000, now, false)
	faulty.onPlaceEntry = func(ctx context.Context, intent model.OrderIntent) (bool, PlaceEntryResult, error) {
		return true, PlaceEntryResult{Uncertain: true}, errors.New("HTTP 503")
	}
	_, _ = actor.SubmitEntry(model.OrderIntent{
		ClientOrderID: "P18_UNK", Symbol: "SOLUSDT", Side: model.SideLong, StrategyID: "SLV2_CTA_4H_L",
		EntryOrderType: "LIMIT", Qty: decimal.NewFromInt(2), LimitPrice: decimal.NewFromInt(100), SLPrice: decimal.NewFromInt(95), CreatedAt: now,
	})
	actor.WaitIdle()
	inFlight := make(chan struct{})
	release := make(chan struct{})
	faulty.onQueryOrder = func(ctx context.Context, symbol string, eid int64, cid string) (bool, OrderQueryResult, error) {
		close(inFlight)
		<-release
		return true, OrderQueryResult{Found: false, Uncertain: false, ClientOrderID: cid}, errors.New("-2013")
	}
	actor.resolveUnknownOrder("SOLUSDT", actor.InspectSymbol("SOLUSDT").Generation, "P18_UNK", 0)
	<-inFlight
	// While QueryOrder is in flight, WS delivers PARTIALLY_FILLED opening live position.
	actor.OnOrderUpdate(model.OrderTradeUpdateEvent{
		ClientOrderID: "P18_UNK", Symbol: "SOLUSDT", OrderSide: model.SideLong,
		Status: model.StatusPartiallyFilled, CumFilledQty: decimal.NewFromInt(1), AvgPrice: decimal.NewFromInt(100),
	})
	close(release)
	actor.WaitIdle()
	if snap := actor.InspectSymbol("SOLUSDT"); !snap.HasPosition || !snap.Qty.Equal(decimal.NewFromInt(1)) {
		t.Fatalf("stale -2013 wiped live partially filled position: %+v", snap)
	}
}

func TestBatch2_P1_9_DelayedDeletePositionDoesNotDeleteReopenedPosition(t *testing.T) {
	now := time.Date(2026, 8, 8, 12, 0, 0, 0, time.UTC)

	t.Run("LiveDelayedDeleteDoesNotDeleteReopened", func(t *testing.T) {
		_, store := openTestSQLiteStore(t)
		sim := NewSimExchangeAdapter(SimExchangeConfig{InitialBalance: decimal.NewFromInt(1000), Leverage: 5})
		faulty := &FaultyExchangeAdapter{SimExchangeAdapter: sim}
		isLive := false
		faulty.isSimOverride = &isLive
		adp := &batch2Adapter{batch1Adapter: &batch1Adapter{FaultyExchangeAdapter: faulty}}
		actor := NewActor(Config{
			Mode: "LIVE", MaxSlots: 6, AccountLeverage: 5, InitialEquity: decimal.NewFromInt(1000),
			NowFn: func() time.Time { return now }, SyncIO: false,
		}, adp, store)
		defer actor.Close()
		actor.OnAccountSnapshot(AccountSnapshot{
			WalletBalance: decimal.NewFromInt(1000), AvailableBalance: decimal.NewFromInt(1000),
			EventTime: now, IsFullSnapshot: true,
		})

		_, _ = actor.SubmitEntry(model.OrderIntent{
			ClientOrderID: "P19_1", Symbol: "SOLUSDT", Side: model.SideLong, StrategyID: "SLV6_H8TREND_L",
			EntryOrderType: "MARKET", Qty: decimal.NewFromInt(1), LimitPrice: decimal.NewFromInt(100), SLPrice: decimal.NewFromInt(95), CreatedAt: now,
		})
		actor.WaitIdle()

		inFlight := make(chan struct{})
		release := make(chan struct{})
		adp.onFetchClosedPn = func(ctx context.Context, req ClosedTradeLookupRequest) (bool, *ClosedTradeFillSummary, error) {
			if req.ClientOrderID == "P19_1" {
				close(inFlight)
				<-release
			}
			return true, nil, nil
		}
		go actor.ClosePositionByStrategy("SOLUSDT", "SLV6_H8TREND_L", "EXIT", decimal.NewFromInt(101), now.Add(time.Second))
		<-inFlight

		// Open Position #2 on SOLUSDT while Position #1's FetchClosedTradePnL is blocked.
		_, err := actor.SubmitEntry(model.OrderIntent{
			ClientOrderID: "P19_2", Symbol: "SOLUSDT", Side: model.SideLong, StrategyID: "SLV6_H8TREND_L",
			EntryOrderType: "MARKET", Qty: decimal.NewFromInt(1), LimitPrice: decimal.NewFromInt(102), SLPrice: decimal.NewFromInt(97), CreatedAt: now.Add(2 * time.Second),
		})
		if err != nil {
			t.Fatalf("second submit failed: %v", err)
		}
		actor.flushDB()
		close(release)
		actor.WaitIdle()

		rows, err := store.LoadPositions(context.Background())
		if err != nil || len(rows) != 1 || rows[0].ClientOrderID != "P19_2" {
			t.Fatalf("delayed DeletePosition deleted reopened position P19_2! rows=%+v err=%v", rows, err)
		}
	})

	t.Run("DryRunCloseTxDoesNotDeleteReopenedCID", func(t *testing.T) {
		db, _ := openTestSQLiteStore(t)
		repo := storage.NewRepository(db)
		ctx := context.Background()

		// Persist reopened Position #2 (CID_2) on SOLUSDT.
		if err := repo.SaveDryRunPosition(ctx, storage.StoredDryRunPosition{
			Symbol: "SOLUSDT", ClientOrderID: "CID_2", Side: "LONG", StrategyID: "SLV6_H8TREND_L",
			Qty: decimal.NewFromInt(1), InitialQty: decimal.NewFromInt(1),
			EntryPrice: decimal.NewFromInt(102), CurrentSLPrice: decimal.NewFromInt(97),
			InitialSLPrice: decimal.NewFromInt(97), OpenedAt: now.Add(time.Minute),
		}); err != nil {
			t.Fatalf("SaveDryRunPosition failed: %v", err)
		}

		// Commit delayed close tx for earlier Position #1 (CID_1) on the same symbol.
		if err := repo.RecordDryRunTradeCloseTx(ctx, storage.DryRunTradeCloseParams{
			ClientOrderID: "CID_1", Symbol: "SOLUSDT", Side: "LONG", StrategyID: "SLV6_H8TREND_L",
			Qty: decimal.NewFromInt(1), EntryPrice: decimal.NewFromInt(100), ExitPrice: decimal.NewFromInt(101),
			SLPrice: decimal.NewFromInt(95), NetPnL: decimal.NewFromInt(1), ExitReason: "EXIT",
			OpenedAt: now, ClosedAt: now.Add(time.Second),
		}); err != nil {
			t.Fatalf("RecordDryRunTradeCloseTx failed: %v", err)
		}

		rows, err := repo.GetAllDryRunPositions(ctx)
		if err != nil || len(rows) != 1 || rows[0].ClientOrderID != "CID_2" {
			t.Fatalf("RecordDryRunTradeCloseTx(CID_1) must not delete reopened CID_2 on SOLUSDT, got rows=%+v err=%v", rows, err)
		}
	})
}

func TestBatch2_P1_10_AccountingAndParityFixes(t *testing.T) {
	now := time.Date(2026, 8, 9, 12, 0, 0, 0, time.UTC)

	t.Run("4hFundingEpochRestartSettlesCleanly", func(t *testing.T) {
		sim := NewSimExchangeAdapter(SimExchangeConfig{
			InitialBalance: decimal.NewFromInt(1000), Leverage: 5,
			GetFundingHoursFn: func(string) float64 { return 4 },
		})
		actor := NewActor(Config{
			Mode: "DRY_RUN", MaxSlots: 6, AccountLeverage: 5, InitialEquity: decimal.NewFromInt(1000),
			GetFundingHoursFn: func(string) float64 { return 4 },
			NowFn:             func() time.Time { return now }, SyncIO: true,
		}, sim, nil)
		defer actor.Close()
		_, _ = actor.SubmitEntry(model.OrderIntent{
			ClientOrderID: "P110_F4H", Symbol: "SOLUSDT", Side: model.SideLong, StrategyID: "SLV6_H8TREND_L",
			EntryOrderType: "MARKET", Qty: decimal.NewFromInt(1), LimitPrice: decimal.NewFromInt(100), SLPrice: decimal.NewFromInt(95), CreatedAt: now,
		})
		actor.WaitIdle()
		var ep int64
		actor.callSync(func(st *actorState) { ep = st.sym("SOLUSDT").Position.LastFundingEpoch })
		wantEp := now.UTC().Unix() / (4 * 3600)
		if ep != wantEp {
			t.Fatalf("LastFundingEpoch = %d, want 4h epoch %d", ep, wantEp)
		}
	})

	t.Run("ManualCloseAndSupersededStopAndTriggeredGrace", func(t *testing.T) {
		actor, _ := newTestFaultyActor(t, 1000, now, true)
		var lastReason string
		actor.cfg.OnTradeClosedFn = func(rec ClosedTradeEvent) { lastReason = rec.ExitReason }
		_, _ = actor.SubmitEntry(model.OrderIntent{
			ClientOrderID: "P110_MAN", Symbol: "SOLUSDT", Side: model.SideLong, StrategyID: "SLV6_H8TREND_L",
			EntryOrderType: "MARKET", Qty: decimal.NewFromInt(1), LimitPrice: decimal.NewFromInt(100), SLPrice: decimal.NewFromInt(95), CreatedAt: now,
		})
		actor.WaitIdle()
		// Manual close on exchange (unknown CID).
		actor.OnOrderUpdate(model.OrderTradeUpdateEvent{
			ClientOrderID: "manual_web_close_1", ExchangeOrderID: 999, Symbol: "SOLUSDT", OrderSide: model.SideShort,
			Status: model.StatusFilled, CumFilledQty: decimal.NewFromInt(1), AvgPrice: decimal.NewFromInt(98),
		})
		actor.WaitIdle()
		if lastReason != "MANUAL_CLOSE" {
			t.Fatalf("manual close reason = %q, want MANUAL_CLOSE", lastReason)
		}

		// Superseded profit-side SL race fill after ALGO_UPDATE(TRIGGERED) grace window.
		_, _ = actor.SubmitEntry(model.OrderIntent{
			ClientOrderID: "P110_TRG", Symbol: "ETHUSDT", Side: model.SideLong, StrategyID: "SLV6_H8TREND_L",
			EntryOrderType: "MARKET", Qty: decimal.NewFromInt(1), LimitPrice: decimal.NewFromInt(100), SLPrice: decimal.NewFromInt(95), CreatedAt: now,
		})
		actor.WaitIdle()
		actor.OnRealtimeTick("ETHUSDT", 0, 0, 105, 0, 0, false, now.Add(time.Second))
		actor.UpdateStrategyTrailingSL("ETHUSDT", "SLV6_H8TREND_L", decimal.NewFromInt(101), decimal.NewFromInt(105))
		actor.WaitIdle()
		stopID := actor.InspectSymbol("ETHUSDT").StopAlgoID
		stopCID := actor.InspectSymbol("ETHUSDT").StopClientID
		actor.OnAlgoStopUpdate(model.AlgoOrderUpdateEvent{Symbol: "ETHUSDT", AlgoID: stopID, ClientAlgoID: stopCID, AlgoStatus: "TRIGGERED"})
		actor.CheckTimeouts(now.Add(2 * time.Second))
		actor.WaitIdle()
		if actor.InspectSymbol("ETHUSDT").StopConfirmed {
			t.Fatal("WATCHDOG_REPAIR must hold during 10s ALGO_UPDATE(TRIGGERED) grace window")
		}
		actor.OnOrderUpdate(model.OrderTradeUpdateEvent{
			ClientOrderID: stopCID, ExchangeOrderID: stopID, Symbol: "ETHUSDT", OrderSide: model.SideShort,
			Status: model.StatusFilled, CumFilledQty: decimal.NewFromInt(1), AvgPrice: decimal.NewFromInt(101),
		})
		actor.WaitIdle()
		if lastReason != "TRAILING_STOP" {
			t.Fatalf("triggered profit-side SL reason = %q, want TRAILING_STOP", lastReason)
		}
	})

	t.Run("AvailableBalancePartialFillAndLiveMarkEquityAndTrailActivateZero", func(t *testing.T) {
		sim := NewSimExchangeAdapter(SimExchangeConfig{InitialBalance: decimal.NewFromInt(1000), Leverage: 5})
		actor := NewActor(Config{
			Mode: "DRY_RUN", MaxSlots: 6, AccountLeverage: 5, InitialEquity: decimal.NewFromInt(1000),
			TrailingEnabled: true, ChandelierTrailing: true, TrailingActivateATR: 2.0,
			NowFn: func() time.Time { return now }, SyncIO: true,
		}, sim, nil)
		defer actor.Close()
		_, _ = actor.SubmitEntry(model.OrderIntent{
			ClientOrderID: "P110_PART", Symbol: "SOLUSDT", Side: model.SideLong, StrategyID: "SLV2_CTA_4H_L",
			EntryOrderType: "LIMIT", Qty: decimal.NewFromInt(5), LimitPrice: decimal.NewFromInt(100), SLPrice: decimal.NewFromInt(95),
			ATRAtEntry: decimal.NewFromInt(2), CreatedAt: now,
		})
		evts := sim.OnTick("SOLUSDT", 0, 0, 100, 99.9, 2, true, now.Add(time.Second))
		for _, oe := range evts.OrderUpdates {
			actor.OnOrderUpdate(oe)
		}
		actor.WaitIdle()
		// Used margin = (2*100 + 3*100)/5 = 100 -> avail = ~900 (minus maker entry fee 0.04)
		avail := actor.GetAvailableBalanceUSDT()
		if avail.GreaterThan(decimal.NewFromInt(901)) {
			t.Fatalf("DRY_RUN available balance must deduct both filled position & resting remainder, got %s", avail)
		}
		if views := actor.GetActivePositions(); len(views) != 1 || views[0].TrailActivatePrice != 0 {
			t.Fatalf("Chandelier mode must report TrailActivatePrice=0, got %+v", views)
		}
	})

	t.Run("LiveMarketLateWSCommissionAndNonUSDFallback", func(t *testing.T) {
		sim := NewSimExchangeAdapter(SimExchangeConfig{InitialBalance: decimal.NewFromInt(1000), Leverage: 5})
		faulty := &FaultyExchangeAdapter{SimExchangeAdapter: sim}
		isLive := false
		faulty.isSimOverride = &isLive
		actor := NewActor(Config{
			Mode: "LIVE", MaxSlots: 6, AccountLeverage: 5, InitialEquity: decimal.NewFromInt(1000),
			MakerFeeRate: 0.0002, TakerFeeRate: 0.0005,
			NowFn: func() time.Time { return now }, SyncIO: true,
		}, faulty, nil)
		defer actor.Close()
		actor.OnAccountSnapshot(AccountSnapshot{
			WalletBalance: decimal.NewFromInt(1000), AvailableBalance: decimal.NewFromInt(1000),
			EventTime: now, IsFullSnapshot: true,
		})

		// Subtest A: REST returns Fee=0; late WS delivers authoritative USDT commission.
		_, err := actor.SubmitEntry(model.OrderIntent{
			ClientOrderID: "P110_MKT_USDT", Symbol: "SOLUSDT", Side: model.SideLong, StrategyID: "SLV6_H8TREND_L",
			EntryOrderType: "MARKET", Qty: decimal.NewFromInt(2), LimitPrice: decimal.NewFromInt(100), SLPrice: decimal.NewFromInt(95), CreatedAt: now,
		})
		if err != nil {
			t.Fatalf("submit USDT market failed: %v", err)
		}
		actor.WaitIdle()
		actor.OnOrderUpdate(model.OrderTradeUpdateEvent{
			ClientOrderID: "P110_MKT_USDT", Symbol: "SOLUSDT", OrderSide: model.SideLong,
			Status: model.StatusFilled, CumFilledQty: decimal.NewFromInt(2), AvgPrice: decimal.NewFromInt(100),
			Commission: decimal.RequireFromString("0.12"), CommissionAsset: "USDT", HasFillMeta: true, IsMaker: false,
		})
		var feeUSDT decimal.Decimal
		actor.callSync(func(st *actorState) { feeUSDT = st.sym("SOLUSDT").Position.EntryFee })
		if !feeUSDT.Equal(decimal.RequireFromString("0.12")) {
			t.Fatalf("late WS USDT commission should update EntryFee to 0.12, got %s", feeUSDT)
		}

		// Subtest B: late WS delivers non-USD BNB fee -> fallback to notional * takerRate (2 * 100 * 0.0005 = 0.10).
		_, err = actor.SubmitEntry(model.OrderIntent{
			ClientOrderID: "P110_MKT_BNB", Symbol: "ETHUSDT", Side: model.SideLong, StrategyID: "SLV6_H8TREND_L",
			EntryOrderType: "MARKET", Qty: decimal.NewFromInt(2), LimitPrice: decimal.NewFromInt(100), SLPrice: decimal.NewFromInt(95), CreatedAt: now,
		})
		if err != nil {
			t.Fatalf("submit BNB market failed: %v", err)
		}
		actor.WaitIdle()
		actor.OnOrderUpdate(model.OrderTradeUpdateEvent{
			ClientOrderID: "P110_MKT_BNB", Symbol: "ETHUSDT", OrderSide: model.SideLong,
			Status: model.StatusFilled, CumFilledQty: decimal.NewFromInt(2), AvgPrice: decimal.NewFromInt(100),
			Commission: decimal.RequireFromString("0.001"), CommissionAsset: "BNB", HasFillMeta: true, IsMaker: false,
		})
		var feeBNB decimal.Decimal
		actor.callSync(func(st *actorState) { feeBNB = st.sym("ETHUSDT").Position.EntryFee })
		if !feeBNB.Equal(decimal.RequireFromString("0.1")) {
			t.Fatalf("non-USD BNB fee must fall back to notional*takerRate=0.1, got %s", feeBNB)
		}
	})

	t.Run("LiveActiveOrderMarginAndRealtimeMarkBreaker", func(t *testing.T) {
		sim := NewSimExchangeAdapter(SimExchangeConfig{InitialBalance: decimal.NewFromInt(1000), Leverage: 5})
		faulty := &FaultyExchangeAdapter{SimExchangeAdapter: sim}
		isLive := false
		faulty.isSimOverride = &isLive
		actor := NewActor(Config{
			Mode: "LIVE", MaxSlots: 6, AccountLeverage: 5, InitialEquity: decimal.NewFromInt(1000),
			MaxDailyDrawdownPct: -0.05,
			NowFn:               func() time.Time { return now }, SyncIO: true,
		}, faulty, nil)
		defer actor.Close()
		actor.OnAccountSnapshot(AccountSnapshot{
			WalletBalance: decimal.NewFromInt(1000), AvailableBalance: decimal.NewFromInt(1000),
			EventTime: now, IsFullSnapshot: true,
		})

		// Newly Active LIMIT order (not yet in Binance snapshot): margin = 5 * 100 / 5 = 100 deducted from 1000 -> 900.
		_, err := actor.SubmitEntry(model.OrderIntent{
			ClientOrderID: "P110_ACT_LMT", Symbol: "SOLUSDT", Side: model.SideLong, StrategyID: "SLV2_CTA_4H_L",
			EntryOrderType: "LIMIT", Qty: decimal.NewFromInt(5), LimitPrice: decimal.NewFromInt(100), SLPrice: decimal.NewFromInt(95), CreatedAt: now,
		})
		if err != nil {
			t.Fatalf("submit limit failed: %v", err)
		}
		if avail := actor.GetAvailableBalanceUSDT(); !avail.Equal(decimal.NewFromInt(900)) {
			t.Fatalf("LIVE unconfirmed Active order margin must be deducted (want 900), got %s", avail)
		}

		// Once full snapshot reflects Binance's already-deducted 900, it must NOT double-deduct to 800.
		actor.OnAccountSnapshot(AccountSnapshot{
			WalletBalance: decimal.NewFromInt(1000), AvailableBalance: decimal.NewFromInt(900),
			EventTime: now.Add(time.Second), IsFullSnapshot: true,
		})
		if avail := actor.GetAvailableBalanceUSDT(); !avail.Equal(decimal.NewFromInt(900)) {
			t.Fatalf("LIVE full snapshot confirmed order must not double-deduct margin (want 900), got %s", avail)
		}

		// LIVE OnRealtimeTick updates effectiveEquity() and trips -5% daily breaker immediately.
		// Use a fresh actor so the resting LIMIT's heat from the margin test above doesn't occupy the 3% dir cap.
		sim2 := NewSimExchangeAdapter(SimExchangeConfig{InitialBalance: decimal.NewFromInt(1000), Leverage: 5})
		faulty2 := &FaultyExchangeAdapter{SimExchangeAdapter: sim2}
		faulty2.isSimOverride = &isLive
		actor2 := NewActor(Config{
			Mode: "LIVE", MaxSlots: 6, AccountLeverage: 5, InitialEquity: decimal.NewFromInt(1000),
			MaxDailyDrawdownPct: -0.05,
			NowFn:               func() time.Time { return now }, SyncIO: true,
		}, faulty2, nil)
		defer actor2.Close()
		actor2.OnAccountSnapshot(AccountSnapshot{
			WalletBalance: decimal.NewFromInt(1000), AvailableBalance: decimal.NewFromInt(1000),
			EventTime: now, IsFullSnapshot: true,
		})
		_, err = actor2.SubmitEntry(model.OrderIntent{
			ClientOrderID: "P110_LIVE_MK", Symbol: "ETHUSDT", Side: model.SideLong, StrategyID: "SLV6_H8TREND_L",
			EntryOrderType: "MARKET", Qty: decimal.NewFromInt(10), LimitPrice: decimal.NewFromInt(100), SLPrice: decimal.NewFromInt(99), CreatedAt: now,
		})
		if err != nil {
			t.Fatalf("submit market failed: %v", err)
		}
		actor2.WaitIdle()
		actor2.OnRealtimeTick("ETHUSDT", 0, 0, 94, 0, 0, false, now.Add(2*time.Second))
		actor2.WaitIdle()
		// uPnL = (94 - 100.05) * 10 = -60.5 => effEq <= 940 (-6% <= -5%) -> daily breaker MUST trip.
		if eff := actor2.GetEffectiveTotalEquityUSDT(); !eff.LessThan(decimal.NewFromInt(950)) {
			t.Fatalf("LIVE OnRealtimeTick must update effectiveEquity immediately, got %s", eff)
		}
		if !actor2.GetRiskStateSnapshot().DailyBreakerTripped {
			t.Fatal("LIVE OnRealtimeTick adverse mark move must trip -5%% daily breaker immediately")
		}
	})
}
