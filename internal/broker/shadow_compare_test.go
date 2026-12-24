package broker

import (
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/shopspring/decimal"
	"trml/internal/broker/posactor"
	"trml/internal/broker/protection"
	"trml/internal/model"
)

type shadowOutcome struct {
	trades []TradeClosedRecord
	mu     sync.Mutex
}

func (o *shadowOutcome) record(rec TradeClosedRecord) {
	o.mu.Lock()
	o.trades = append(o.trades, rec)
	o.mu.Unlock()
}

func (o *shadowOutcome) snapshot() []TradeClosedRecord {
	o.mu.Lock()
	defer o.mu.Unlock()
	out := make([]TradeClosedRecord, len(o.trades))
	copy(out, o.trades)
	return out
}

// TestShadowCompare_LegacyDryRunVsActorBroker replays an identical 7-scenario stream through
// BOTH legacy DryRunBroker and Stage 5 ActorBroker + SimExchangeAdapter and asserts matching
// trades, sides, strategies, exit reasons, hard-cap rejections, and peak DD breaker state.
func TestShadowCompare_LegacyDryRunVsActorBroker(t *testing.T) {
	initEq := decimal.NewFromInt(1000)
	now := time.Date(2026, 6, 1, 0, 0, 0, 0, time.UTC)

	exitProfiles := map[string]protection.StrategyExitProfile{
		"SLV2_CTA_4H_L": {
			HasOverride:         true,
			TrailingEnabled:     true,
			ChandelierTrailing:  true,
			TrailingDistanceATR: 2.0,
			MaxHoldingDuration:  168 * time.Hour,
		},
		"SLV3_TREND_2H_S": {
			HasOverride:         true,
			TrailingEnabled:     true,
			ChandelierTrailing:  true,
			TrailingDistanceATR: 2.0,
			MaxHoldingDuration:  144 * time.Hour,
		},
		"SLV6_H8TREND_L": {
			HasOverride:        true,
			TrailingEnabled:    false,
			MaxHoldingDuration: 504 * time.Hour,
		},
	}

	legacyOut := &shadowOutcome{}
	legacy := NewDryRunBroker(initEq, DryRunConfig{
		MaxSlots:             6,
		AccountLeverage:      5,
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
		TrailingDistanceATR:  2.0,
		StrategyExitProfiles: exitProfiles,
	})
	legacy.OnTradeClosedFn = legacyOut.record
	defer legacy.Close()

	actorOut := &shadowOutcome{}
	sim := posactor.NewSimExchangeAdapter(posactor.SimExchangeConfig{
		InitialBalance: initEq,
		Leverage:       5,
		MakerFeeRate:   0.0002,
		TakerFeeRate:   0.0005,
		SlippageRate:   0.0005,
	})
	sim.SetNowFn(func() time.Time { return now })
	act := posactor.NewActor(posactor.Config{
		Mode:                 "DRY_RUN",
		MaxSlots:             6,
		AccountLeverage:      5,
		InitialEquity:        initEq,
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
		TrailingDistanceATR:  2.0,
		StrategyExitProfiles: exitProfiles,
		NowFn:                func() time.Time { return now },
		SyncIO:               true,
		OnTradeClosedFn: func(rec posactor.ClosedTradeEvent) {
			actorOut.record(TradeClosedRecord{
				ClientOrderID: rec.ClientOrderID,
				Symbol:        rec.Symbol,
				Side:          rec.Side,
				StrategyID:    rec.StrategyID,
				Qty:           rec.Qty,
				EntryPrice:    rec.EntryPrice,
				ExitPrice:     rec.ExitPrice,
				SLPrice:       rec.SLPrice,
				TPPrice:       rec.TPPrice,
				NetPnL:        rec.NetPnL,
				ExitReason:    rec.ExitReason,
				OpenedAt:      rec.OpenedAt,
				ClosedAt:      rec.ClosedAt,
			})
		},
	}, sim, nil)
	actorBroker := NewActorBroker(act, sim, nil)
	defer actorBroker.Close()

	// Scenario 1: SLV2 LIMIT GTX entry fill + Chandelier trailing stop exit.
	s1 := model.OrderIntent{
		ClientOrderID: "SH_SLV2_1", Symbol: "SOLUSDT", Side: model.SideLong, StrategyID: "SLV2_CTA_4H_L",
		EntryOrderType: "LIMIT", Qty: decimal.NewFromInt(2), LimitPrice: decimal.NewFromInt(100),
		SLPrice: decimal.NewFromInt(95), ATRAtEntry: decimal.NewFromInt(2), LimitTTL: 4 * time.Hour, CreatedAt: now,
	}
	legacy.SubmitLimitEntry(s1)
	actorBroker.SubmitLimitEntry(s1)
	legacy.OnRealtimeTick("SOLUSDT", 99.9, 100.1, 100, 99.9, 5, true, now.Add(time.Minute))
	actorBroker.OnRealtimeTick("SOLUSDT", 99.9, 100.1, 100, 99.9, 5, true, now.Add(time.Minute))
	// Rally to 108 -> trail SL to 104, then pull back to 103.5 -> trailing stop exit.
	legacy.OnRealtimeTick("SOLUSDT", 107.9, 108.1, 108, 108, 1, false, now.Add(10*time.Minute))
	actorBroker.OnRealtimeTick("SOLUSDT", 107.9, 108.1, 108, 108, 1, false, now.Add(10*time.Minute))
	legacy.OnRealtimeTick("SOLUSDT", 103.4, 103.6, 103.5, 103.5, 1, true, now.Add(15*time.Minute))
	actorBroker.OnRealtimeTick("SOLUSDT", 103.4, 103.6, 103.5, 103.5, 1, true, now.Add(15*time.Minute))

	// Scenario 2: SLV3 LIMIT GTX partial fill (40%) + second fill (60%) + funding + stop exit.
	now = now.Add(30 * time.Minute)
	s2 := model.OrderIntent{
		ClientOrderID: "SH_SLV3_2", Symbol: "ETHUSDT", Side: model.SideShort, StrategyID: "SLV3_TREND_2H_S",
		EntryOrderType: "LIMIT", Qty: decimal.NewFromFloat(0.2), LimitPrice: decimal.NewFromInt(2000),
		SLPrice: decimal.NewFromInt(2100), ATRAtEntry: decimal.NewFromInt(40), LimitTTL: 4 * time.Hour, CreatedAt: now,
	}
	legacy.SubmitLimitEntry(s2)
	actorBroker.SubmitLimitEntry(s2)
	legacy.OnRealtimeTick("ETHUSDT", 1999, 2001, 2000, 2000.5, 0.08, false, now.Add(time.Minute))
	actorBroker.OnRealtimeTick("ETHUSDT", 1999, 2001, 2000, 2000.5, 0.08, false, now.Add(time.Minute))
	legacy.OnRealtimeTick("ETHUSDT", 1999, 2001, 2000, 2000.5, 0.12, false, now.Add(2*time.Minute))
	actorBroker.OnRealtimeTick("ETHUSDT", 1999, 2001, 2000, 2000.5, 0.12, false, now.Add(2*time.Minute))
	// 8h funding boundary tick (SHORT receives positive funding).
	fundTime := time.Date(2026, 6, 1, 8, 0, 1, 0, time.UTC)
	legacy.ApplyFundingTick("ETHUSDT", 1980, 0.0005, fundTime)
	actorBroker.ApplyFundingTick("ETHUSDT", 1980, 0.0005, fundTime)
	// Trigger stop loss at 2105.
	legacy.OnRealtimeTick("ETHUSDT", 2104, 2106, 2105, 2105, 1, false, fundTime.Add(time.Minute))
	actorBroker.OnRealtimeTick("ETHUSDT", 2104, 2106, 2105, 2105, 1, false, fundTime.Add(time.Minute))

	// Scenario 3: SLV6 MARKET entry + 8h strategy trailing SL + H8_EMA50_EXIT.
	now = fundTime.Add(10 * time.Minute)
	s3 := model.OrderIntent{
		ClientOrderID: "SH_SLV6_3", Symbol: "AVAXUSDT", Side: model.SideLong, StrategyID: "SLV6_H8TREND_L",
		EntryOrderType: "MARKET", Qty: decimal.NewFromInt(2), LimitPrice: decimal.NewFromInt(30),
		SLPrice: decimal.NewFromInt(27), ATRAtEntry: decimal.NewFromFloat(1.5), CreatedAt: now,
	}
	legacy.SubmitLimitEntry(s3)
	actorBroker.SubmitLimitEntry(s3)
	legacy.UpdateStrategyTrailingSL("AVAXUSDT", "SLV6_H8TREND_L", decimal.NewFromInt(29), decimal.NewFromInt(33))
	actorBroker.UpdateStrategyTrailingSL("AVAXUSDT", "SLV6_H8TREND_L", decimal.NewFromInt(29), decimal.NewFromInt(33))
	legacy.ClosePositionByStrategy("AVAXUSDT", "SLV6_H8TREND_L", "H8_EMA50_EXIT", decimal.NewFromInt(34), now.Add(time.Hour))
	actorBroker.ClosePositionByStrategy("AVAXUSDT", "SLV6_H8TREND_L", "H8_EMA50_EXIT", decimal.NewFromInt(34), now.Add(time.Hour))

	// Scenario 4: LIMIT TTL expiration (never filled).
	now = now.Add(2 * time.Hour)
	s4 := model.OrderIntent{
		ClientOrderID: "SH_EXP_4", Symbol: "XRPUSDT", Side: model.SideLong, StrategyID: "SLV2_CTA_4H_L",
		EntryOrderType: "LIMIT", Qty: decimal.NewFromInt(10), LimitPrice: decimal.NewFromFloat(1.0),
		SLPrice: decimal.NewFromFloat(0.95), LimitTTL: 1 * time.Hour, CreatedAt: now,
	}
	legacy.SubmitLimitEntry(s4)
	actorBroker.SubmitLimitEntry(s4)
	legacy.CheckTimeouts(now.Add(2 * time.Hour))
	actorBroker.CheckTimeouts(now.Add(2 * time.Hour))

	// Scenario 5: Stage 4 hard cap rejection (single-order notional > 1.5x equity = $1500).
	big := model.OrderIntent{
		ClientOrderID: "SH_CAP_5", Symbol: "LINKUSDT", Side: model.SideLong, StrategyID: "SLV2_CTA_4H_L",
		EntryOrderType: "LIMIT", Qty: decimal.NewFromInt(200), LimitPrice: decimal.NewFromInt(10),
		SLPrice: decimal.NewFromFloat(9.9), CreatedAt: now,
	}
	_, lCapErr := legacy.SubmitLimitEntry(big)
	_, aCapErr := actorBroker.SubmitLimitEntry(big)
	var lHard, aHard *protection.EntryHardCapError
	if !errors.As(lCapErr, &lHard) || !errors.As(aCapErr, &aHard) || lHard.Code != aHard.Code {
		t.Fatalf("hard cap mismatch: legacy=%v actor=%v", lCapErr, aCapErr)
	}

	// Scenario 6: -25% peak drawdown kill-switch parity.
	legacy.SetPeakState(decimal.NewFromInt(2000), false)
	actorBroker.SetPeakState(decimal.NewFromInt(2000), false)
	lTrip := legacy.IsCircuitBreakerTripped()
	aTrip := actorBroker.IsCircuitBreakerTripped()
	if !lTrip || !aTrip {
		t.Fatalf("expected BOTH brokers to latch peak DD kill-switch: legacy=%v actor=%v", lTrip, aTrip)
	}

	act.WaitIdle()
	lTrades := legacyOut.snapshot()
	aTrades := actorOut.snapshot()
	t.Logf("Shadow Compare: legacy=%d trades (eq=%s), actor=%d trades (eq=%s)",
		len(lTrades), legacy.GetEffectiveTotalEquityUSDT().StringFixed(2),
		len(aTrades), actorBroker.GetEffectiveTotalEquityUSDT().StringFixed(2))
	if len(lTrades) != len(aTrades) || len(lTrades) != 3 {
		t.Fatalf("trade count mismatch: legacy=%d actor=%d (want 3)", len(lTrades), len(aTrades))
	}
	for i := range lTrades {
		lt, at := lTrades[i], aTrades[i]
		t.Logf("  [%d] %s %s %s: legacy(pnl=%s reason=%s) vs actor(pnl=%s reason=%s)",
			i, lt.Symbol, lt.Side, lt.StrategyID,
			lt.NetPnL.StringFixed(4), lt.ExitReason,
			at.NetPnL.StringFixed(4), at.ExitReason)
		if lt.Symbol != at.Symbol || lt.Side != at.Side || lt.StrategyID != at.StrategyID {
			t.Fatalf("trade[%d] identity mismatch: legacy=%+v actor=%+v", i, lt, at)
		}
		if lt.ExitReason != at.ExitReason {
			t.Fatalf("trade[%d] ExitReason mismatch: legacy=%q actor=%q", i, lt.ExitReason, at.ExitReason)
		}
		if lt.NetPnL.Sub(at.NetPnL).Abs().GreaterThan(decimal.NewFromFloat(0.05)) {
			t.Fatalf("trade[%d] NetPnL diverged beyond $0.05 tolerance: legacy=%s actor=%s", i, lt.NetPnL, at.NetPnL)
		}
	}
	if legacy.HasActiveOrderOrPosition("XRPUSDT") || actorBroker.HasActiveOrderOrPosition("XRPUSDT") {
		t.Fatal("expired LIMIT order should be cleared on both brokers")
	}

	// Scenario 7: Breaker trip cancels pending LIMIT order on BOTH brokers.
	legacy.Mu.Lock()
	legacy.PeakEffectiveEquityUSDT = decimal.Zero
	legacy.PeakBreakerTripped = false
	legacy.Mu.Unlock()
	actorBroker.ResetPeakState()
	s7 := model.OrderIntent{
		ClientOrderID: "SH_BRK_7", Symbol: "DOGEUSDT", Side: model.SideLong, StrategyID: "SLV2_CTA_4H_L",
		EntryOrderType: "LIMIT", Qty: decimal.NewFromInt(100), LimitPrice: decimal.NewFromFloat(0.10),
		SLPrice: decimal.NewFromFloat(0.095), LimitTTL: 4 * time.Hour, CreatedAt: now,
	}
	legacy.SubmitLimitEntry(s7)
	actorBroker.SubmitLimitEntry(s7)
	legacy.SetPeakState(decimal.NewFromInt(5000), false)
	actorBroker.SetPeakState(decimal.NewFromInt(5000), false)
	legacy.CheckTimeouts(now.Add(5 * time.Second))
	actorBroker.CheckTimeouts(now.Add(5 * time.Second))
	act.WaitIdle()
	if legacy.HasActiveOrderOrPosition("DOGEUSDT") || actorBroker.HasActiveOrderOrPosition("DOGEUSDT") {
		t.Fatal("pending LIMIT order should be canceled on breaker trip on both brokers")
	}
}
