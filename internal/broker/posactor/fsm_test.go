package posactor

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/shopspring/decimal"
	"trml/internal/broker/protection"
	"trml/internal/model"
	"trml/internal/storage"
)

type stubFailingIntentStore struct {
	saveErr error
	saved   []model.OrderIntent
}

func (s *stubFailingIntentStore) SaveEntryIntentSync(_ context.Context, intent model.OrderIntent) error {
	if s.saveErr != nil {
		return s.saveErr
	}
	s.saved = append(s.saved, intent)
	return nil
}
func (s *stubFailingIntentStore) DeleteEntryIntent(context.Context, string) error { return nil }
func (s *stubFailingIntentStore) LoadEntryIntents(context.Context) ([]storage.StoredLiveEntryIntent, error) {
	return nil, nil
}
func (s *stubFailingIntentStore) SavePosition(context.Context, PersistedPosition) error { return nil }
func (s *stubFailingIntentStore) DeletePosition(context.Context, string) error          { return nil }
func (s *stubFailingIntentStore) LoadPositions(context.Context) ([]PersistedPosition, error) {
	return nil, nil
}
func (s *stubFailingIntentStore) RecordTradeClose(context.Context, ClosedTradeEvent, RiskStateSnapshot) error {
	return nil
}
func (s *stubFailingIntentStore) SaveDailyOrderCount(context.Context, int64, int) error { return nil }
func (s *stubFailingIntentStore) SavePeakState(context.Context, decimal.Decimal, bool) error {
	return nil
}
func (s *stubFailingIntentStore) SaveDailyState(context.Context, int64, decimal.Decimal, decimal.Decimal, bool) error {
	return nil
}
func (s *stubFailingIntentStore) SaveWeeklyState(context.Context, int64, decimal.Decimal, decimal.Decimal, bool) error {
	return nil
}
func (s *stubFailingIntentStore) RecordSlippage(context.Context, model.ExecutionSlippageRecord) error {
	return nil
}
func (s *stubFailingIntentStore) UpsertOrderLifecycle(context.Context, model.ExecutionOrderLifecycle) error {
	return nil
}

func TestFSMTransitions(t *testing.T) {
	// Legal order edges.
	for _, tc := range [][2]OrderState{
		{OrderStateIntentSaved, OrderStateSubmitted},
		{OrderStateSubmitted, OrderStateUnknown},
		{OrderStateUnknown, OrderStateFilled},
		{OrderStateActive, OrderStatePartiallyFilled},
		{OrderStatePartiallyFilled, OrderStateFilled},
		{OrderStateActive, OrderStateCanceled},
	} {
		if !CanTransitionOrder(tc[0], tc[1]) {
			t.Fatalf("expected legal order transition %s -> %s", tc[0], tc[1])
		}
	}
	// Terminal states cannot transition.
	for _, term := range []OrderState{OrderStateFilled, OrderStateCanceled, OrderStateExpired, OrderStateRejected} {
		if CanTransitionOrder(term, OrderStateActive) || CanTransitionOrder(term, OrderStateUnknown) {
			t.Fatalf("expected terminal state %s to reject outgoing edges", term)
		}
	}
	// Legal & illegal position edges.
	if !CanTransitionPosition(PosStateIdle, PosStateSubmitting) ||
		!CanTransitionPosition(PosStateSubmitting, PosStateOpenUnprotected) ||
		!CanTransitionPosition(PosStateOpenUnprotected, PosStateProtected) ||
		!CanTransitionPosition(PosStateProtected, PosStateClosing) ||
		!CanTransitionPosition(PosStateClosing, PosStateClosed) ||
		!CanTransitionPosition(PosStateClosed, PosStateIdle) {
		t.Fatal("expected canonical position lifecycle transitions to be legal")
	}
	if CanTransitionPosition(PosStateIdle, PosStateClosing) || CanTransitionPosition(PosStateClosed, PosStateProtected) {
		t.Fatal("expected illegal position transitions to be rejected")
	}
}

func TestTightenStopPriceMonotonic(t *testing.T) {
	// LONG: only moves UP.
	sl, changed := TightenStopPrice(model.SideLong, decimal.NewFromInt(95), decimal.NewFromInt(98))
	if !changed || !sl.Equal(decimal.NewFromInt(98)) {
		t.Fatalf("LONG tighten failed: sl=%s changed=%v", sl, changed)
	}
	sl, changed = TightenStopPrice(model.SideLong, decimal.NewFromInt(98), decimal.NewFromInt(96))
	if changed || !sl.Equal(decimal.NewFromInt(98)) {
		t.Fatalf("LONG must never loosen: sl=%s changed=%v", sl, changed)
	}
	// SHORT: only moves DOWN.
	sl, changed = TightenStopPrice(model.SideShort, decimal.NewFromInt(105), decimal.NewFromInt(102))
	if !changed || !sl.Equal(decimal.NewFromInt(102)) {
		t.Fatalf("SHORT tighten failed: sl=%s changed=%v", sl, changed)
	}
	sl, changed = TightenStopPrice(model.SideShort, decimal.NewFromInt(102), decimal.NewFromInt(104))
	if changed || !sl.Equal(decimal.NewFromInt(102)) {
		t.Fatalf("SHORT must never loosen: sl=%s changed=%v", sl, changed)
	}
	// Reject zero/negative.
	sl, changed = TightenStopPrice(model.SideLong, decimal.NewFromInt(95), decimal.Zero)
	if changed || !sl.Equal(decimal.NewFromInt(95)) {
		t.Fatalf("zero candidate SL must be rejected: sl=%s changed=%v", sl, changed)
	}
}

func TestRule1_IntentSaveFailureAbortsBeforeExchangeSend(t *testing.T) {
	sim := NewSimExchangeAdapter(SimExchangeConfig{InitialBalance: decimal.NewFromInt(500), Leverage: 5})
	store := &stubFailingIntentStore{saveErr: errors.New("disk full")}
	now := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)
	actor := NewActor(Config{
		Mode:          "DRY_RUN",
		MaxSlots:      6,
		InitialEquity: decimal.NewFromInt(500),
		HardCaps:      protection.DefaultHardRiskCaps(),
		NowFn:         func() time.Time { return now },
		SyncIO:        true,
	}, sim, store)
	defer actor.Close()

	ok, err := actor.SubmitEntry(model.OrderIntent{
		ClientOrderID:  "BOT_SOL_L_1",
		Symbol:         "SOLUSDT",
		Side:           model.SideLong,
		StrategyID:     "SLV2_CTA_4H_L",
		EntryOrderType: "LIMIT",
		Qty:            decimal.NewFromInt(1),
		LimitPrice:     decimal.NewFromInt(100),
		SLPrice:        decimal.NewFromInt(95),
		CreatedAt:      now,
	})
	if ok || err == nil {
		t.Fatalf("expected abort when SaveEntryIntentSync fails, got ok=%v err=%v", ok, err)
	}
	snap := sim.SnapshotState()
	if len(snap.OpenOrders) != 0 || len(snap.Positions) != 0 {
		t.Fatalf("exchange must NEVER receive order when intent save fails: %+v", snap)
	}
	if actor.InspectSymbol("SOLUSDT").State != PosStateIdle {
		t.Fatalf("symbol must return to IDLE after aborted intent save")
	}
}

func TestStage4_HardCapsAndUnconditionalPeakBreaker(t *testing.T) {
	now := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)
	sim := NewSimExchangeAdapter(SimExchangeConfig{InitialBalance: decimal.NewFromInt(200), Leverage: 5, MakerFeeRate: 0.0002, TakerFeeRate: 0.0005, SlippageRate: 0.0005})
	actor := NewActor(Config{
		Mode:                 "DRY_RUN",
		MaxSlots:             6,
		InitialEquity:        decimal.NewFromInt(200),
		MaxDailyDrawdownPct:  -0.03,
		MaxWeeklyDrawdownPct: -0.06,
		MaxPeakDrawdownPct:   -0.25,
		HardCaps:             protection.DefaultHardRiskCaps(),
		MakerFeeRate:         0.0002,
		TakerFeeRate:         0.0005,
		SlippageRate:         0.0005,
		NowFn:                func() time.Time { return now },
		SyncIO:               true,
	}, sim, nil)
	defer actor.Close()

	// Exceeds 1.5x single order notional on $200 ($300 max).
	ok, err := actor.SubmitEntry(model.OrderIntent{
		ClientOrderID:  "BOT_BIG_L_1",
		Symbol:         "SOLUSDT",
		Side:           model.SideLong,
		StrategyID:     "SLV2_CTA_4H_L",
		EntryOrderType: "LIMIT",
		Qty:            decimal.NewFromInt(4),
		LimitPrice:     decimal.NewFromInt(100),
		SLPrice:        decimal.NewFromInt(99),
		CreatedAt:      now,
	})
	var capErr *protection.EntryHardCapError
	if ok || !errors.As(err, &capErr) || capErr.Code != "MAX_ORDER_NOTIONAL_CAP" {
		t.Fatalf("expected MAX_ORDER_NOTIONAL_CAP, got ok=%v err=%v", ok, err)
	}

	// Unconditional 3-breaker check: trip daily breaker first, then drop equity to -26% from peak.
	actor.RestoreDailyWeeklyState(now.Unix()/86400, decimal.NewFromInt(200), true, utcWeekStartEpochDay(now), decimal.NewFromInt(200), false)
	actor.OnAccountSnapshot(AccountSnapshot{
		WalletBalance:    decimal.NewFromInt(148), // -26% from $200 peak
		AvailableBalance: decimal.NewFromInt(148),
		EventTime:        now,
		IsFullSnapshot:   true,
	})
	rs := actor.GetRiskStateSnapshot()
	if !rs.DailyBreakerTripped || !rs.PeakBreakerTripped {
		t.Fatalf("expected daily breaker NOT to short-circuit peak DD kill-switch: %+v", rs)
	}
}
