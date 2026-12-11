package strategy

import (
	"testing"
	"time"

	"github.com/shopspring/decimal"
	"trml/internal/model"
)

func TestBuildSafeDecimalOrderIntent(t *testing.T) {
	snap := model.MarketSnapshot{
		Symbol: "SOLUSDT",
		Filter: model.ExchangeFilter{
			TickSize:    decimal.NewFromFloat(0.01),
			StepSize:    decimal.NewFromFloat(0.1),
			MinQty:      decimal.NewFromFloat(0.1),
			MinNotional: decimal.NewFromFloat(5.0),
		},
		Now: time.Now().UTC(),
	}

	cfg := SizingConfig{
		RiskPerTradePct:       decimal.NewFromFloat(0.01),
		MaxSlotMarginFraction: decimal.NewFromFloat(0.30),
		AccountLeverage:       5.0,
		SLMultiplier:          1.5,
		TPMultiplier:          3.0,
		MakerFeeRate:          decimal.NewFromFloat(0.0002),
		TakerFeeRate:          decimal.NewFromFloat(0.0005),
		SlippageRate:          decimal.NewFromFloat(0.0002),
	}

	equity := decimal.NewFromFloat(1000.0)
	avail := decimal.NewFromFloat(1000.0)
	rawEntry := 150.0
	atr14 := 3.0

	intent, ok := BuildSafeDecimalOrderIntent(snap, equity, avail, model.SideLong, rawEntry, atr14, cfg)
	if !ok {
		t.Fatalf("expected successful order intent creation")
	}

	if intent.Side != model.SideLong {
		t.Errorf("expected SideLong, got %s", intent.Side)
	}
	if !intent.LimitPrice.Equal(decimal.NewFromFloat(150.00)) {
		t.Errorf("expected 150.00, got %s", intent.LimitPrice)
	}
	// SL = 150 - (1.5 * 3) = 145.50
	if !intent.SLPrice.Equal(decimal.NewFromFloat(145.50)) {
		t.Errorf("expected SL 145.50, got %s", intent.SLPrice)
	}
	// TP = 150 + (3.0 * 3) = 159.00
	if !intent.TPPrice.Equal(decimal.NewFromFloat(159.00)) {
		t.Errorf("expected TP 159.00, got %s", intent.TPPrice)
	}
	if intent.Qty.LessThanOrEqual(decimal.Zero) {
		t.Errorf("expected positive Qty, got %s", intent.Qty)
	}
}

func TestBuildSafeDecimalOrderIntent_StopDistanceFloorAndMaxGuard(t *testing.T) {
	now := time.Now().UTC()
	snap := model.MarketSnapshot{
		Symbol:  "LOWVOLUSDT",
		BestBid: 100.0,
		BestAsk: 100.0,
		Filter: model.ExchangeFilter{
			TickSize:    decimal.NewFromFloat(0.01),
			StepSize:    decimal.NewFromFloat(0.001),
			MinQty:      decimal.NewFromFloat(0.001),
			MinNotional: decimal.NewFromFloat(5.0),
		},
		Now: now,
	}

	cfg := SizingConfig{
		RiskPerTradePct:                decimal.NewFromFloat(0.01), // $10 on $1000 equity
		MaxSlotMarginFraction:          decimal.NewFromFloat(0.50),
		AccountLeverage:                5.0,
		SLMultiplier:                   2.8,
		TPMultiplier:                   0, // Chandelier pure trailing (no fixed TP)
		DisableTakeProfit:              true,
		MinSLDistancePct:               decimal.NewFromFloat(0.020), // Floor 2.0%
		MaxSLDistancePct:               0.08,                        // Guard SL <= 8%
		MakerFeeRate:                   decimal.NewFromFloat(0.0002),
		TakerFeeRate:                   decimal.NewFromFloat(0.0005),
		SlippageRate:                   decimal.NewFromFloat(0.0003),
		AvailableBalanceBufferFraction: decimal.NewFromFloat(0.90),
	}

	equity := decimal.NewFromFloat(1000.0)
	available := decimal.NewFromFloat(1000.0)
	atr14 := 0.35 // 2.8 * 0.35 = 0.98% < 2.0% floor

	intent, ok := BuildSafeDecimalOrderIntent(snap, equity, available, model.SideLong, 100.0, atr14, cfg)
	if !ok {
		t.Fatalf("expected order intent to be built successfully")
	}

	expectedSL := decimal.NewFromFloat(98.00)
	if !intent.SLPrice.Equal(expectedSL) {
		t.Errorf("expected SLPrice %s with 2.0%% floor, got %s", expectedSL, intent.SLPrice)
	}
	if !intent.TPPrice.IsZero() {
		t.Errorf("expected TPPrice=0 when TPMultiplier=0, got %s", intent.TPPrice)
	}
	// Effective ATR = 2.00 / 2.8 (~0.7142857)
	effATRF := intent.ATRAtEntry.InexactFloat64()
	if effATRF <= 0.71 || effATRF >= 0.72 {
		t.Errorf("expected effective ATRAtEntry ~0.7143, got %.6f", effATRF)
	}
	expectedMaxQty := decimal.NewFromFloat(5.2)
	if intent.Qty.GreaterThan(expectedMaxQty) {
		t.Errorf("expected Qty scaled down by floor, got %s", intent.Qty)
	}

	// Huge ATR (> 8% SL distance) must be rejected by MaxSLDistancePct=0.08 guard.
	if _, okTooWide, reasonTooWide := BuildSafeDecimalOrderIntentWithReason(snap, equity, available, model.SideLong, 100.0, 3.2, cfg); okTooWide || reasonTooWide != "SL_DISTANCE_CAP_EXCEEDED" {
		t.Fatalf("expected SL_DISTANCE_CAP_EXCEEDED when SL distance (%.2f%%) exceeds 8%% guard, got ok=%v reason=%s", 2.8*3.2, okTooWide, reasonTooWide)
	}

	// Raising MaxSLDistancePct=0.14 with AccountLeverage=8 must hit LEVERAGE_SAFE_SL_GUARD (0.80/8 = 10%).
	wideCapCfg := cfg
	wideCapCfg.MaxSLDistancePct = 0.14
	wideCapCfg.AccountLeverage = 8.0
	if _, okLev, reasonLev := BuildSafeDecimalOrderIntentWithReason(snap, equity, available, model.SideLong, 100.0, 4.0, wideCapCfg); okLev || reasonLev != "LEVERAGE_SAFE_SL_GUARD" {
		t.Fatalf("expected LEVERAGE_SAFE_SL_GUARD at 11.2%% SL & 8x lev, got ok=%v reason=%s", okLev, reasonLev)
	}

	// Low equity + high MinNotional must report MIN_NOTIONAL clearly.
	highMinSnap := snap
	highMinSnap.Filter.MinNotional = decimal.NewFromFloat(50.0)
	if _, okMin, reasonMin := BuildSafeDecimalOrderIntentWithReason(highMinSnap, decimal.NewFromFloat(200.0), decimal.NewFromFloat(200.0), model.SideLong, 100.0, 3.0, wideCapCfg); okMin || reasonMin != "MIN_NOTIONAL" {
		t.Fatalf("expected MIN_NOTIONAL for $2 risk & $50 min notional at 8.4%% SL, got ok=%v reason=%s", okMin, reasonMin)
	}
}

func TestBuildSafeDecimalOrderIntent_MarketVsLimitFriction(t *testing.T) {
	snap := model.MarketSnapshot{
		Symbol:  "BTCUSDT",
		BestBid: 100.0,
		BestAsk: 100.0,
		Filter: model.ExchangeFilter{
			TickSize:    decimal.NewFromFloat(0.01),
			StepSize:    decimal.NewFromFloat(0.001),
			MinQty:      decimal.NewFromFloat(0.001),
			MinNotional: decimal.NewFromFloat(5.0),
		},
	}
	equity := decimal.NewFromFloat(1000.0)
	available := decimal.NewFromFloat(1000.0)
	atr14 := 2.0

	cfgLimit := SizingConfig{
		RiskPerTradePct:                decimal.NewFromFloat(0.01),
		MaxSlotMarginFraction:          decimal.NewFromFloat(0.50),
		AccountLeverage:                5.0,
		SLMultiplier:                   1.5,
		TPMultiplier:                   2.25,
		MakerFeeRate:                   decimal.NewFromFloat(0.0002),
		TakerFeeRate:                   decimal.NewFromFloat(0.0005),
		SlippageRate:                   decimal.NewFromFloat(0.0002),
		AvailableBalanceBufferFraction: decimal.NewFromFloat(0.90),
		EntryOrderType:                 "LIMIT",
	}

	cfgMarket := cfgLimit
	cfgMarket.EntryOrderType = "MARKET"

	intentLimit, okLimit := BuildSafeDecimalOrderIntent(snap, equity, available, model.SideLong, 100.0, atr14, cfgLimit)
	if !okLimit {
		t.Fatalf("expected limit intent to succeed")
	}

	intentMarket, okMarket := BuildSafeDecimalOrderIntent(snap, equity, available, model.SideLong, 100.0, atr14, cfgMarket)
	if !okMarket {
		t.Fatalf("expected market intent to succeed")
	}

	if intentMarket.Qty.GreaterThan(intentLimit.Qty) {
		t.Errorf("market qty %s should be <= limit qty %s due to higher taker+slippage friction", intentMarket.Qty, intentLimit.Qty)
	}
}

func TestEstimateDuoPreSizingSL(t *testing.T) {
	cfg := EvaluatorConfig{
		SLV4: DuoSleeveConfig{
			Enabled:          true,
			EntryOrderType:   "MARKET",
			SLATRMultiplier:  2.8,
			MinSLDistancePct: decimal.NewFromFloat(0.02),
			MaxSLDistancePct: 0.08,
		},
	}
	snap := model.MarketSnapshot{
		Symbol:  "ALLOUSDT",
		BestBid: 0.999,
		BestAsk: 1.000,
		Filter: model.ExchangeFilter{
			TickSize: decimal.NewFromFloat(0.0001),
		},
	}
	// ATR = 0.0393 * 2.8 = 0.11004 -> ~11.0% SL distance vs 8% cap.
	cand := DuoCandidate{
		Symbol:     "ALLOUSDT",
		Side:       model.SideLong,
		StrategyID: StrategyIDSLV4Carry4hLong,
		ATR14:      0.0393,
		Close:      1.000,
		Score:      14.5,
		Approved:   true,
	}
	rawEntry, slPx, slDistPct, maxSLPct, ok := EstimateDuoPreSizingSL(cand, snap, cfg)
	if !ok {
		t.Fatalf("expected EstimateDuoPreSizingSL ok")
	}
	if rawEntry != 1.0 || maxSLPct != 0.08 {
		t.Fatalf("expected rawEntry=1.0 and maxSLPct=0.08, got entry=%v maxSL=%v", rawEntry, maxSLPct)
	}
	if slPx >= 0.90 || slDistPct < 0.109 || slDistPct > 0.111 {
		t.Fatalf("expected ~11.0%% SL distance (~0.89 SL), got slPx=%.4f slDistPct=%.4f", slPx, slDistPct)
	}
}
