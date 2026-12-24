package posactor

import (
	"context"
	"errors"
	"fmt"
	"math/rand"
	"sync"
	"testing"
	"time"

	"github.com/shopspring/decimal"
	"trml/internal/broker/protection"
	"trml/internal/model"
)

// TestRandomizedEventOrderInvariants runs 100 deterministic PRNG seeds permuting entries,
// partial/full fills, duplicate frames, mark moves, trailing updates, exits, and transient 503s.
// Verifies ALL 6 Stage 5 safety invariants after every step and after convergence ticks.
func TestRandomizedEventOrderInvariants(t *testing.T) {
	syms := []string{"SOLUSDT", "ETHUSDT", "XRPUSDT"}
	baseTime := time.Date(2026, 6, 1, 0, 0, 0, 0, time.UTC)

	for seed := int64(1); seed <= 100; seed++ {
		rng := rand.New(rand.NewSource(seed))
		sim := NewSimExchangeAdapter(SimExchangeConfig{
			InitialBalance: decimal.NewFromInt(1000),
			Leverage:       5,
			MakerFeeRate:   0.0002,
			TakerFeeRate:   0.0005,
			SlippageRate:   0.0005,
		})
		now := baseTime
		sim.SetNowFn(func() time.Time { return now })
		faulty := &FaultyExchangeAdapter{SimExchangeAdapter: sim}

		var mu sync.Mutex
		faultRate := 0.25
		faulty.onPlaceStop = func(ctx context.Context, req StopOrderRequest) (bool, StopOrderResult, error) {
			mu.Lock()
			r := rng.Float64()
			mu.Unlock()
			if r < faultRate {
				return true, StopOrderResult{Uncertain: true, ClientAlgoID: req.ClientAlgoID}, errors.New("HTTP 503 stop")
			}
			return false, StopOrderResult{}, nil
		}
		faulty.onMarketClose = func(ctx context.Context, req MarketCloseRequest) (bool, MarketCloseResult, error) {
			mu.Lock()
			r := rng.Float64()
			mu.Unlock()
			if r < 0.20 {
				return true, MarketCloseResult{Uncertain: true}, errors.New("timeout close")
			}
			return false, MarketCloseResult{}, nil
		}

		actor := NewActor(Config{
			Mode:                 "DRY_RUN",
			MaxSlots:             3,
			AccountLeverage:      5,
			InitialEquity:        decimal.NewFromInt(1000),
			MaxDailyDrawdownPct:  -0.05,
			MaxWeeklyDrawdownPct: -0.10,
			MaxPeakDrawdownPct:   -0.25,
			HardCaps:             protection.DefaultHardRiskCaps(),
			MakerFeeRate:         0.0002,
			TakerFeeRate:         0.0005,
			SlippageRate:         0.0005,
			LimitOrderTimeout:    4 * time.Hour,
			TrailingEnabled:      true,
			ChandelierTrailing:   true,
			TrailingDistanceATR:  2.5,
			NowFn:                func() time.Time { return now },
			SyncIO:               true,
		}, faulty, nil)

		bestSLByGen := make(map[string]decimal.Decimal)
		lastSideByGen := make(map[string]model.Side)
		seenCID := make(map[string]bool)
		orderCounter := 0

		checkStepInvariants := func() {
			rs := actor.GetRiskStateSnapshot()
			if rs.DailyOrdersCount > protection.HardCeilingMaxOrdersPerDay {
				t.Fatalf("seed=%d daily order cap exceeded: %d", seed, rs.DailyOrdersCount)
			}
			for _, sym := range syms {
				snap := actor.InspectSymbol(sym)
				if !snap.HasPosition {
					continue
				}
				key := fmt.Sprintf("%s:%d", sym, snap.Generation)
				if prevSide, ok := lastSideByGen[key]; ok && prevSide != snap.Side {
					t.Fatalf("seed=%d side flipped within same generation %s: %s -> %s", seed, key, prevSide, snap.Side)
				}
				lastSideByGen[key] = snap.Side
				if snap.StopConfirmed && snap.StopPrice.GreaterThan(decimal.Zero) {
					if prevSL, ok := bestSLByGen[key]; ok {
						if snap.Side == model.SideLong && snap.StopPrice.LessThan(prevSL) {
							t.Fatalf("seed=%d LONG SL loosened in %s: %s -> %s", seed, key, prevSL, snap.StopPrice)
						}
						if snap.Side == model.SideShort && snap.StopPrice.GreaterThan(prevSL) {
							t.Fatalf("seed=%d SHORT SL loosened in %s: %s -> %s", seed, key, prevSL, snap.StopPrice)
						}
					}
					bestSLByGen[key] = snap.StopPrice
				}
			}
		}

		for step := 0; step < 65; step++ {
			now = now.Add(time.Duration(1+rng.Intn(5)) * time.Minute)
			sym := syms[rng.Intn(len(syms))]
			action := rng.Intn(7)
			switch action {
			case 0, 1: // Submit entry (LONG/SHORT, LIMIT/MARKET).
				orderCounter++
				cid := fmt.Sprintf("BOT_%d_%d", seed, orderCounter)
				side := model.SideLong
				sl := decimal.NewFromInt(96)
				if rng.Intn(2) == 1 {
					side = model.SideShort
					sl = decimal.NewFromInt(104)
				}
				ordType := "MARKET"
				if rng.Intn(2) == 1 {
					ordType = "LIMIT"
				}
				breakerBefore := actor.IsCircuitBreakerTripped()
				ok, _ := actor.SubmitEntry(model.OrderIntent{
					ClientOrderID:  cid,
					Symbol:         sym,
					Side:           side,
					StrategyID:     "SLV2_CTA_4H_L",
					EntryOrderType: ordType,
					Qty:            decimal.NewFromInt(1),
					LimitPrice:     decimal.NewFromInt(100),
					SLPrice:        sl,
					ATRAtEntry:     decimal.NewFromInt(2),
					CreatedAt:      now,
				})
				if breakerBefore && ok {
					t.Fatalf("seed=%d step=%d entry accepted while breaker tripped!", seed, step)
				}
				if ok {
					if seenCID[cid] {
						t.Fatalf("seed=%d duplicate entry CID %s", seed, cid)
					}
					seenCID[cid] = true
				}
			case 2: // Duplicate/partial fill tick.
				snap := actor.InspectSymbol(sym)
				if snap.HasEntryOrder {
					actor.OnOrderUpdate(model.OrderTradeUpdateEvent{
						ClientOrderID: snap.OrderCID,
						Symbol:        sym,
						OrderSide:     model.SideLong,
						Status:        model.StatusPartiallyFilled,
						CumFilledQty:  decimal.NewFromFloat(0.5),
						AvgPrice:      decimal.NewFromInt(100),
					})
				}
			case 3: // Mark tick.
				price := 97.0 + rng.Float64()*8.0
				actor.OnRealtimeTick(sym, price-0.05, price+0.05, price, price, 10, rng.Intn(2) == 0, now)
			case 4: // Trailing SL attempt.
				snap := actor.InspectSymbol(sym)
				if snap.HasPosition {
					cand := decimal.NewFromFloat(98 + rng.Float64()*3)
					if snap.Side == model.SideShort {
						cand = decimal.NewFromFloat(99 + rng.Float64()*3)
					}
					actor.UpdateStrategyTrailingSL(sym, "", cand, decimal.NewFromInt(101))
				}
			case 5: // Exit attempt.
				actor.ClosePositionByStrategy(sym, "", "RANDOM_EXIT", decimal.NewFromInt(101), now)
			case 6: // Watchdog tick.
				actor.CheckTimeouts(now)
			}
			checkStepInvariants()
		}

		// Disable faults and run convergence watchdog ticks: every open position MUST end up Protected!
		mu.Lock()
		faultRate = 0.0
		mu.Unlock()
		for i := 0; i < 6; i++ {
			now = now.Add(35 * time.Second)
			actor.CheckTimeouts(now)
			actor.WaitIdle()
		}
		for _, sym := range syms {
			snap := actor.InspectSymbol(sym)
			if snap.HasPosition && snap.State != PosStateClosing && (!snap.StopConfirmed || snap.ProtectedQty.LessThan(snap.Qty)) {
				t.Fatalf("seed=%d invariant violated: open position %s left unprotected after convergence: %+v", seed, sym, snap)
			}
		}
		actor.Close()
	}
}

// TestRandomizedInvariants_50Seeds_AsyncIO exercises 50 seeds with SyncIO=false (real async I/O concurrency)
// under -race, verifying zero deadlocks, zero races, monotonic confirmed stops, and full convergence.
func TestRandomizedInvariants_50Seeds_AsyncIO(t *testing.T) {
	syms := []string{"SOLUSDT", "ETHUSDT"}
	baseTime := time.Date(2026, 6, 1, 0, 0, 0, 0, time.UTC)

	for seed := int64(1); seed <= 50; seed++ {
		rng := rand.New(rand.NewSource(1000 + seed))
		var clockMu sync.Mutex
		now := baseTime
		getNow := func() time.Time {
			clockMu.Lock()
			defer clockMu.Unlock()
			return now
		}

		sim := NewSimExchangeAdapter(SimExchangeConfig{
			InitialBalance: decimal.NewFromInt(1000),
			Leverage:       5,
			MakerFeeRate:   0.0002,
			TakerFeeRate:   0.0005,
			SlippageRate:   0.0005,
		})
		sim.SetNowFn(getNow)
		faulty := &FaultyExchangeAdapter{SimExchangeAdapter: sim}
		var rngMu sync.Mutex
		faultRng := rand.New(rand.NewSource(2000 + seed))
		faultRate := 0.2
		faulty.onPlaceStop = func(ctx context.Context, req StopOrderRequest) (bool, StopOrderResult, error) {
			rngMu.Lock()
			r := faultRng.Float64()
			fr := faultRate
			rngMu.Unlock()
			if r < fr {
				return true, StopOrderResult{Uncertain: true, ClientAlgoID: req.ClientAlgoID}, errors.New("HTTP 503 stop")
			}
			return false, StopOrderResult{}, nil
		}

		actor := NewActor(Config{
			Mode: "DRY_RUN", MaxSlots: 2, AccountLeverage: 5, InitialEquity: decimal.NewFromInt(1000),
			MaxDailyDrawdownPct: -0.05, MaxWeeklyDrawdownPct: -0.10, MaxPeakDrawdownPct: -0.25,
			HardCaps: protection.DefaultHardRiskCaps(), MakerFeeRate: 0.0002, TakerFeeRate: 0.0005, SlippageRate: 0.0005,
			LimitOrderTimeout: 4 * time.Hour, TrailingEnabled: true, ChandelierTrailing: true, TrailingDistanceATR: 2.5,
			NowFn: getNow, SyncIO: false,
		}, faulty, nil)

		bestSLByGen := make(map[string]decimal.Decimal)
		for step := 0; step < 30; step++ {
			clockMu.Lock()
			now = now.Add(2 * time.Minute)
			cur := now
			clockMu.Unlock()
			sym := syms[rng.Intn(len(syms))]
			switch rng.Intn(5) {
			case 0:
				actor.SubmitEntry(model.OrderIntent{
					ClientOrderID: fmt.Sprintf("ASY_%d_%d", seed, step), Symbol: sym, Side: model.SideLong,
					StrategyID: "SLV2_CTA_4H_L", EntryOrderType: "MARKET", Qty: decimal.NewFromInt(1),
					LimitPrice: decimal.NewFromInt(100), SLPrice: decimal.NewFromInt(96), ATRAtEntry: decimal.NewFromInt(2), CreatedAt: cur,
				})
			case 1:
				p := 97.0 + rng.Float64()*8.0
				actor.OnRealtimeTick(sym, p-0.05, p+0.05, p, p, 5, true, cur)
			case 2:
				actor.UpdateStrategyTrailingSL(sym, "", decimal.NewFromFloat(97+rng.Float64()*4), decimal.NewFromInt(101))
			case 3:
				actor.ClosePositionByStrategy(sym, "", "ASYNC_EXIT", decimal.NewFromInt(101), cur)
			case 4:
				actor.CheckTimeouts(cur)
			}
			for _, s := range syms {
				snap := actor.InspectSymbol(s)
				if snap.HasPosition && snap.StopConfirmed && snap.StopPrice.GreaterThan(decimal.Zero) {
					key := fmt.Sprintf("%s:%d", s, snap.Generation)
					if prev, ok := bestSLByGen[key]; ok && snap.Side == model.SideLong && snap.StopPrice.LessThan(prev) {
						t.Fatalf("async seed=%d LONG SL loosened in %s: %s -> %s", seed, key, prev, snap.StopPrice)
					}
					bestSLByGen[key] = snap.StopPrice
				}
			}
		}

		rngMu.Lock()
		faultRate = 0.0
		rngMu.Unlock()
		for i := 0; i < 6; i++ {
			clockMu.Lock()
			now = now.Add(35 * time.Second)
			cur := now
			clockMu.Unlock()
			actor.CheckTimeouts(cur)
			actor.WaitIdle()
		}
		for _, sym := range syms {
			snap := actor.InspectSymbol(sym)
			if snap.HasPosition && snap.State != PosStateClosing && (!snap.StopConfirmed || snap.ProtectedQty.LessThan(snap.Qty)) {
				t.Fatalf("async seed=%d open position %s unprotected after convergence: %+v", seed, sym, snap)
			}
		}
		actor.Close()
	}
}
