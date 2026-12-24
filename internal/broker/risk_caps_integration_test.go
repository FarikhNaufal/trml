package broker

import (
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/shopspring/decimal"
	"trml/internal/broker/protection"
	"trml/internal/model"
)

func TestDryRunBroker_HardCaps_HeatNotionalDailyOrders(t *testing.T) {
	now := time.Date(2026, 12, 24, 10, 0, 0, 0, time.UTC)
	mkIntent := func(id, sym string, side model.Side, qty, price, sl float64, ts time.Time) model.OrderIntent {
		return model.OrderIntent{
			ClientOrderID:  id,
			Symbol:         sym,
			Side:           side,
			Qty:            decimal.NewFromFloat(qty),
			LimitPrice:     decimal.NewFromFloat(price),
			SLPrice:        decimal.NewFromFloat(sl),
			ATRAtEntry:     decimal.NewFromFloat(5),
			EntryOrderType: "LIMIT",
			CreatedAt:      ts,
		}
	}

	// 1. Heat caps (3% dir / 4% total) on $200 equity with zero fees for exact boundary checks.
	d := NewDryRunBroker(decimal.NewFromInt(200), DryRunConfig{
		MaxSlots:            6,
		MaxDailyDrawdownPct: -0.03,
		AccountLeverage:     5.0,
		EntryOrderType:      "LIMIT",
		LimitOrderTimeout:   4 * time.Hour,
	})
	defer d.Close()

	// 3 x 1% LONG ($2 risk each) = 3% -> ALL allowed (pending orders counted in heat).
	for i := 1; i <= 3; i++ {
		sym := fmt.Sprintf("L%dUSDT", i)
		ok, err := d.SubmitLimitEntry(mkIntent(fmt.Sprintf("L%d", i), sym, model.SideLong, 0.2, 100, 90, now))
		if !ok || err != nil {
			t.Fatalf("expected LONG #%d allowed, got ok=%v err=%v", i, ok, err)
		}
	}
	// 4th LONG -> 4% dir > 3% cap -> rejected with PORTFOLIO_HEAT_DIR_CAP.
	if ok, err := d.SubmitLimitEntry(mkIntent("L4", "L4USDT", model.SideLong, 0.2, 100, 90, now)); ok || err == nil {
		t.Fatalf("expected 4th LONG rejected by directional heat cap")
	} else {
		var capErr *protection.EntryHardCapError
		if !errors.As(err, &capErr) || capErr.Code != "PORTFOLIO_HEAT_DIR_CAP" {
			t.Fatalf("expected PORTFOLIO_HEAT_DIR_CAP, got %v", err)
		}
	}
	// 1st SHORT (1%) -> 4% total -> allowed.
	if ok, err := d.SubmitLimitEntry(mkIntent("S1", "S1USDT", model.SideShort, 0.2, 100, 110, now)); !ok || err != nil {
		t.Fatalf("expected 1st SHORT allowed (4%% total), got ok=%v err=%v", ok, err)
	}
	// 2nd SHORT (1%) -> 5% total > 4% cap -> rejected with PORTFOLIO_HEAT_TOTAL_CAP.
	if ok, err := d.SubmitLimitEntry(mkIntent("S2", "S2USDT", model.SideShort, 0.2, 100, 110, now)); ok || err == nil {
		t.Fatalf("expected 2nd SHORT rejected by total heat cap")
	} else {
		var capErr *protection.EntryHardCapError
		if !errors.As(err, &capErr) || capErr.Code != "PORTFOLIO_HEAT_TOTAL_CAP" {
			t.Fatalf("expected PORTFOLIO_HEAT_TOTAL_CAP, got %v", err)
		}
	}

	// Trailing an open LONG SL above entry frees directional & total heat!
	d.Mu.Lock()
	delete(d.PendingOrders, "L1USDT")
	d.OpenPositions["L1USDT"] = &VirtualOpenPosition{
		ClientOrderID:  "L1",
		Symbol:         "L1USDT",
		Side:           model.SideLong,
		Qty:            decimal.NewFromFloat(0.2),
		InitialQty:     decimal.NewFromFloat(0.2),
		EntryPrice:     decimal.NewFromInt(100),
		CurrentSLPrice: decimal.NewFromInt(105), // trailed profitable -> 0 heat
		InitialSLPrice: decimal.NewFromInt(90),
		LastMarkPrice:  decimal.NewFromInt(106),
		OpenTime:       now,
	}
	d.Mu.Unlock()
	if ok, err := d.SubmitLimitEntry(mkIntent("L5", "L5USDT", model.SideLong, 0.2, 100, 90, now)); !ok || err != nil {
		t.Fatalf("expected LONG allowed after trailed SL freed heat, got ok=%v err=%v", ok, err)
	}

	// 2. Single-order notional (1.5x) & gross notional (4.0x) caps.
	d2 := NewDryRunBroker(decimal.NewFromInt(200), DryRunConfig{
		MaxSlots:        6,
		AccountLeverage: 5.0,
		EntryOrderType:  "LIMIT",
	})
	defer d2.Close()

	// $302 > 1.5 * $200 = $300 -> rejected MAX_ORDER_NOTIONAL_CAP.
	if ok, err := d2.SubmitLimitEntry(mkIntent("BIG", "BIGUSDT", model.SideLong, 3.02, 100, 99.5, now)); ok || err == nil {
		t.Fatalf("expected oversized single order rejected")
	} else {
		var capErr *protection.EntryHardCapError
		if !errors.As(err, &capErr) || capErr.Code != "MAX_ORDER_NOTIONAL_CAP" {
			t.Fatalf("expected MAX_ORDER_NOTIONAL_CAP, got %v", err)
		}
	}
	// Seed 2 open + 1 pending totaling $700 (3.5x), with trailed SL / tight SL so heat stays 0.
	d2.Mu.Lock()
	d2.OpenPositions["AUSDT"] = &VirtualOpenPosition{Symbol: "AUSDT", Side: model.SideLong, Qty: decimal.NewFromInt(4), EntryPrice: decimal.NewFromInt(100), CurrentSLPrice: decimal.NewFromInt(101), LastMarkPrice: decimal.NewFromInt(101)}
	d2.PendingOrders["BUSDT"] = &VirtualPendingOrder{Intent: mkIntent("PB", "BUSDT", model.SideShort, 3, 100, 100, now)}
	d2.Mu.Unlock()
	// Incoming $120 (0.6x) -> gross $820 (4.1x) > 4.0x -> rejected MAX_GROSS_NOTIONAL_CAP.
	if ok, err := d2.SubmitLimitEntry(mkIntent("G1", "G1USDT", model.SideLong, 1.2, 100, 100, now)); ok || err == nil {
		t.Fatalf("expected gross notional overflow rejected")
	} else {
		var capErr *protection.EntryHardCapError
		if !errors.As(err, &capErr) || capErr.Code != "MAX_GROSS_NOTIONAL_CAP" {
			t.Fatalf("expected MAX_GROSS_NOTIONAL_CAP, got %v", err)
		}
	}

	// 3. Daily orders cap (15/day -> 16th rejected; next UTC day resets cleanly).
	d3 := NewDryRunBroker(decimal.NewFromInt(200), DryRunConfig{
		MaxSlots:        6,
		AccountLeverage: 5.0,
		EntryOrderType:  "LIMIT",
	})
	defer d3.Close()
	for i := 1; i <= 15; i++ {
		sym := fmt.Sprintf("D%dUSDT", i)
		ok, err := d3.SubmitLimitEntry(mkIntent(fmt.Sprintf("D%d", i), sym, model.SideLong, 0.1, 100, 99, now))
		if !ok || err != nil {
			t.Fatalf("expected order #%d allowed, got ok=%v err=%v", i, ok, err)
		}
		d3.Mu.Lock()
		delete(d3.PendingOrders, sym)
		d3.Mu.Unlock()
	}
	if ok, err := d3.SubmitLimitEntry(mkIntent("D16", "D16USDT", model.SideLong, 0.1, 100, 99, now)); ok || err == nil {
		t.Fatalf("expected 16th order on same UTC day rejected")
	} else {
		var capErr *protection.EntryHardCapError
		if !errors.As(err, &capErr) || capErr.Code != "MAX_DAILY_ORDERS_CAP" {
			t.Fatalf("expected MAX_DAILY_ORDERS_CAP, got %v", err)
		}
	}
	nextDay := now.Add(24 * time.Hour)
	if ok, err := d3.SubmitLimitEntry(mkIntent("D17", "D17USDT", model.SideLong, 0.1, 100, 99, nextDay)); !ok || err != nil {
		t.Fatalf("expected order allowed on next UTC day, got ok=%v err=%v", ok, err)
	}
}

func TestDryRunBroker_PeakDrawdownKillSwitch_NoShortCircuitAndCancelsPending(t *testing.T) {
	now := time.Date(2026, 12, 24, 12, 0, 0, 0, time.UTC)
	d := NewDryRunBroker(decimal.NewFromInt(200), DryRunConfig{
		MaxSlots:            6,
		MaxDailyDrawdownPct: -0.03,
		MaxPeakDrawdownPct:  0, // must clamp to immutable -0.25
		AccountLeverage:     5.0,
		EntryOrderType:      "LIMIT",
	})
	defer d.Close()

	var trippedNotified bool
	d.OnPeakStateChangedFn = func(peak decimal.Decimal, tripped bool) {
		if tripped {
			trippedNotified = true
		}
	}

	// Place pending order and pre-trip daily circuit breaker FIRST (tests short-circuit fix!).
	ok, err := d.SubmitLimitEntry(model.OrderIntent{
		ClientOrderID:  "PEND_1",
		Symbol:         "SOLUSDT",
		Side:           model.SideLong,
		Qty:            decimal.NewFromFloat(0.2),
		LimitPrice:     decimal.NewFromInt(100),
		SLPrice:        decimal.NewFromInt(90),
		EntryOrderType: "LIMIT",
		CreatedAt:      now,
	})
	if !ok || err != nil {
		t.Fatalf("submit pending failed: %v", err)
	}
	d.Mu.Lock()
	d.CircuitBreakerTripped = true                 // daily breaker ALREADY tripped!
	d.RealizedEquityUSDT = decimal.NewFromInt(148) // -26% from $200 peak
	d.Mu.Unlock()

	if !d.IsCircuitBreakerTripped() {
		t.Fatalf("expected circuit breaker tripped")
	}
	d.Mu.Lock()
	peakTripped := d.PeakBreakerTripped
	d.Mu.Unlock()
	if !peakTripped {
		t.Fatalf("expected PeakBreakerTripped latched even when daily breaker was ALREADY tripped (no short-circuit)")
	}

	d.CheckTimeouts(now.Add(time.Second))
	d.Mu.Lock()
	remPending := len(d.PendingOrders)
	d.Mu.Unlock()
	if remPending != 0 {
		t.Fatalf("expected pending orders canceled on peak kill-switch, got %d", remPending)
	}

	// Bounce equity back to $200 and move to next day -> PeakBreakerTripped MUST stay latched!
	d.Mu.Lock()
	d.RealizedEquityUSDT = decimal.NewFromInt(200)
	d.SessionStartEquity = decimal.NewFromInt(200)
	d.CircuitBreakerTripped = false
	d.Mu.Unlock()

	if ok, err := d.SubmitLimitEntry(model.OrderIntent{
		ClientOrderID:  "AFTER_BOUNCE",
		Symbol:         "ETHUSDT",
		Side:           model.SideLong,
		Qty:            decimal.NewFromFloat(0.1),
		LimitPrice:     decimal.NewFromInt(100),
		SLPrice:        decimal.NewFromInt(95),
		EntryOrderType: "LIMIT",
		CreatedAt:      now.Add(48 * time.Hour),
	}); ok || err == nil {
		t.Fatalf("expected entry still blocked after equity recovery because peak kill-switch is latched")
	}
	d.Close()
	if !trippedNotified {
		t.Fatalf("expected OnPeakStateChangedFn invoked with breakerTripped=true")
	}
}

func TestLiveBroker_HardCaps_HeatNotionalDailyOrdersAndPeakNoShortCircuit(t *testing.T) {
	now := time.Now().UTC()
	b := NewBinanceLiveBroker(LiveBrokerConfig{
		MaxSlots:            6,
		MaxDailyDrawdownPct: -0.03,
		MaxPeakDrawdownPct:  -0.50, // must clamp to immutable -0.25
		AccountLeverage:     5.0,
		MaxAccountStaleness: 60 * time.Second,
		EntryOrderType:      "LIMIT",
	})
	defer b.Close()

	if b.Cfg.MaxPeakDrawdownPct != protection.HardCeilingMaxPeakDrawdownPct {
		t.Fatalf("expected MaxPeakDrawdownPct clamped to -0.25, got %v", b.Cfg.MaxPeakDrawdownPct)
	}

	b.HandleAccountUpdate(decimal.NewFromInt(200), decimal.Zero, decimal.NewFromInt(200), nil, now)

	mkIntent := func(id, sym string, side model.Side, qty, price, sl float64, ts time.Time) model.OrderIntent {
		return model.OrderIntent{
			ClientOrderID:  id,
			Symbol:         sym,
			Side:           side,
			Qty:            decimal.NewFromFloat(qty),
			LimitPrice:     decimal.NewFromFloat(price),
			SLPrice:        decimal.NewFromFloat(sl),
			ATRAtEntry:     decimal.NewFromFloat(5),
			EntryOrderType: "LIMIT",
			CreatedAt:      ts,
		}
	}

	// 3 x 1% LONG allowed, 4th rejected by PORTFOLIO_HEAT_DIR_CAP.
	for i := 1; i <= 3; i++ {
		if ok, err := b.ReserveEntryIntent(mkIntent(fmt.Sprintf("LL%d", i), fmt.Sprintf("LL%dUSDT", i), model.SideLong, 0.2, 100, 90, now)); !ok || err != nil {
			t.Fatalf("expected live LONG #%d allowed, got ok=%v err=%v", i, ok, err)
		}
	}
	if ok, err := b.ReserveEntryIntent(mkIntent("LL4", "LL4USDT", model.SideLong, 0.2, 100, 90, now)); ok || err == nil {
		t.Fatalf("expected live 4th LONG rejected")
	} else {
		var capErr *protection.EntryHardCapError
		if !errors.As(err, &capErr) || capErr.Code != "PORTFOLIO_HEAT_DIR_CAP" {
			t.Fatalf("expected PORTFOLIO_HEAT_DIR_CAP, got %v", err)
		}
	}
	// 1st SHORT allowed (4%), 2nd SHORT rejected (5% -> PORTFOLIO_HEAT_TOTAL_CAP).
	if ok, err := b.ReserveEntryIntent(mkIntent("LS1", "LS1USDT", model.SideShort, 0.2, 100, 110, now)); !ok || err != nil {
		t.Fatalf("expected live 1st SHORT allowed, got ok=%v err=%v", ok, err)
	}
	if ok, err := b.ReserveEntryIntent(mkIntent("LS2", "LS2USDT", model.SideShort, 0.2, 100, 110, now)); ok || err == nil {
		t.Fatalf("expected live 2nd SHORT rejected")
	} else {
		var capErr *protection.EntryHardCapError
		if !errors.As(err, &capErr) || capErr.Code != "PORTFOLIO_HEAT_TOTAL_CAP" {
			t.Fatalf("expected PORTFOLIO_HEAT_TOTAL_CAP, got %v", err)
		}
	}

	// Single-order notional cap (>1.5x).
	if ok, err := b.ReserveEntryIntent(mkIntent("LBIG", "LBIGUSDT", model.SideShort, 3.1, 100, 100, now)); ok || err == nil {
		t.Fatalf("expected live oversized single order rejected")
	} else {
		var capErr *protection.EntryHardCapError
		if !errors.As(err, &capErr) || capErr.Code != "MAX_ORDER_NOTIONAL_CAP" {
			t.Fatalf("expected MAX_ORDER_NOTIONAL_CAP, got %v", err)
		}
	}

	// Daily order count cap: hydrate 15 -> 16th rejected; next UTC day resets cleanly.
	b.Mu.Lock()
	b.OrdersByClient = make(map[string]*model.LiveOrderRecord)
	b.PositionClientOrderIDs = make(map[string]string)
	b.ReservedEntryMargins = make(map[string]decimal.Decimal)
	b.Mu.Unlock()
	b.SetDailyOrderCount(now.UTC().Unix()/86400, 15)
	if ok, err := b.ReserveEntryIntent(mkIntent("LD16", "LD16USDT", model.SideLong, 0.1, 100, 99, now)); ok || err == nil {
		t.Fatalf("expected live 16th daily order rejected")
	} else {
		var capErr *protection.EntryHardCapError
		if !errors.As(err, &capErr) || capErr.Code != "MAX_DAILY_ORDERS_CAP" {
			t.Fatalf("expected MAX_DAILY_ORDERS_CAP, got %v", err)
		}
	}
	b.HandleAccountUpdate(decimal.NewFromInt(200), decimal.Zero, decimal.NewFromInt(200), nil, now)
	if ok, err := b.ReserveEntryIntent(mkIntent("LD17", "LD17USDT", model.SideLong, 0.1, 100, 99, now.Add(24*time.Hour))); !ok || err != nil {
		t.Fatalf("expected live order allowed next UTC day, got ok=%v err=%v", ok, err)
	}

	// Peak DD kill-switch MUST latch even when daily breaker is already tripped!
	b.Mu.Lock()
	b.CircuitBreakerTripped = true
	b.WalletBalanceUSDT = decimal.NewFromInt(149) // -25.5% from $200 peak
	b.Mu.Unlock()
	_ = b.IsCircuitBreakerTripped()
	b.Mu.Lock()
	peakHit := b.PeakBreakerTripped
	b.Mu.Unlock()
	if !peakHit {
		t.Fatalf("expected live PeakBreakerTripped latched even with daily breaker already tripped")
	}
}
