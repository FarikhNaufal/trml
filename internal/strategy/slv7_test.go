package strategy

import (
	"math"
	"testing"
	"time"

	"github.com/shopspring/decimal"
	"trml/internal/config"
	"trml/internal/model"
)

func makeSLV7EvalConfig() EvaluatorConfig {
	cfg := makeSLV6EvalConfig()
	cfg.MaxSlots = 8
	cfg.MaxDirectionalSlots = 6
	cfg.SLV6.ReserveCoreSlots = 2
	cfg.SLV7 = config.DuoSleeveConfig{
		Enabled:             true,
		TopN:                80,
		MinVolume24hUSDT:    25_000_000,
		MaxMinNotionalUSDT:  10.0,
		MinER20:             0.25,
		EMAFast:             20,
		EMASlow:             50,
		EMATrend:            200,
		SLATRMultiplier:     2.0,
		MinSLDistancePct:    decimal.NewFromFloat(0.025),
		MaxSLDistancePct:    0.10,
		TrailingEnabled:     false,
		ChandelierTrailing:  false,
		TrailingDistanceATR: 3.0,
		MaxHoldingDuration:  504 * time.Hour,
		CooldownMinutes:     1440,
		EntryOrderType:      "MARKET",
		MaxLongFundingRate:  0.99,
		MinShortFundingRate: -0.0005,
		HighLookback:        20,
		ExitLookback:        10,
		RiskScale:           0.50,
		MaxOwnSlots:         2,
		ReserveCoreSlots:    2,
	}
	return cfg
}

func TestSLV7_EntrySignalGuardsAndSizing(t *testing.T) {
	cfg := makeSLV7EvalConfig()
	evalClose := time.Date(2026, 6, 10, 16, 0, 0, 0, time.UTC)
	altBars := make8hTrendBars(evalClose, 60, 120.0, -0.8, 12_000_000)
	btcBars := make8hTrendBars(evalClose, 60, 50000.0, 200.0, 500_000_000)
	// Strong breakdown on final bar so ratio & USD close break sharply below prior 20-bar low and EMA20.
	altBars[len(altBars)-1].Close -= 4.0
	altBars[len(altBars)-1].Low = altBars[len(altBars)-1].Close - 0.5
	btcByOpen := IndexCandlesByOpen(btcBars)

	snap := makeReadySnap("DOGEUSDT", evalClose, altBars[len(altBars)-1].Close)
	snap.FundingRate = 0.0001
	snap.Filter = model.ExchangeFilter{
		TickSize:    decimal.NewFromFloat(0.01),
		StepSize:    decimal.NewFromFloat(0.1),
		MinQty:      decimal.NewFromFloat(0.1),
		MinNotional: decimal.NewFromFloat(5.0),
	}
	listing := evalClose.Add(-365 * 24 * time.Hour)

	// 1. Happy path approval + $200 sizing
	cand := EvaluateSleeve(StrategyIDSLV7Idio8hShort, SleeveEvalInput{
		Snapshot:     snap,
		Candles8h:    altBars,
		BTC8hCandles: btcBars,
		BTC8hByOpen:  btcByOpen,
		ListingTime:  listing,
	}, cfg)
	if !cand.Approved || cand.Reason != "SIGNAL_APPROVED" || cand.Side != model.SideShort || cand.Score <= 0 {
		t.Fatalf("expected SLV7 approval, got %+v", cand)
	}
	intent, okIntent, reason, sub := BuildDuoOrderIntentDetailed(cand, snap, decimal.NewFromFloat(200.0), decimal.NewFromFloat(200.0), cfg)
	if !okIntent || reason != "SIGNAL_APPROVED" || intent.EntryOrderType != "MARKET" || intent.Side != model.SideShort {
		t.Fatalf("expected $200 SLV7 sizing approval, got ok=%v reason=%s sub=%s intent=%+v", okIntent, reason, sub, intent)
	}
	slDist, _ := intent.SLPrice.Sub(intent.LimitPrice).Div(intent.LimitPrice).Float64()
	if slDist < 0.024 || slDist > 0.101 {
		t.Fatalf("expected SL distance within [2.5%%, 10%%], got %.4f", slDist)
	}

	// 2. Disabled sleeve fails closed
	cfgOff := cfg
	cfgOff.SLV7.Enabled = false
	if c := EvaluateSLV7Idio8hShortCandidate(snap, altBars, btcBars, btcByOpen, listing, false, false, cfgOff); c.Approved || c.Reason != "SLV7_DISABLED" {
		t.Fatalf("expected SLV7_DISABLED, got %+v", c)
	}

	// 3. MinNotional > $10 rejected
	ethSnap := snap
	ethSnap.Symbol = "ETHUSDT"
	ethSnap.Filter.MinNotional = decimal.NewFromFloat(20.0)
	if c := EvaluateSLV7Idio8hShortCandidate(ethSnap, altBars, btcBars, btcByOpen, listing, false, false, cfg); c.Approved || c.Reason != "SLV7_MIN_NOTIONAL_EXCEEDED" {
		t.Fatalf("expected SLV7_MIN_NOTIONAL_EXCEEDED, got %+v", c)
	}

	// 4. Negative funding below -0.0005 rejected (avoids crowded short squeeze)
	crowdSnap := snap
	crowdSnap.FundingRate = -0.0008
	if c := EvaluateSLV7Idio8hShortCandidate(crowdSnap, altBars, btcBars, btcByOpen, listing, false, false, cfg); c.Approved || c.Reason != "SLV7_SHORT_FUNDING_TOO_NEG" {
		t.Fatalf("expected SLV7_SHORT_FUNDING_TOO_NEG, got %+v", c)
	}

	// 5. Missing/unaligned BTC 8h bars rejected
	if c := EvaluateSLV7Idio8hShortCandidate(snap, altBars, nil, nil, listing, false, false, cfg); c.Approved || c.Reason != "SLV7_BTC_8H_UNAVAILABLE" {
		t.Fatalf("expected SLV7_BTC_8H_UNAVAILABLE, got %+v", c)
	}
	if c := EvaluateSLV7Idio8hShortCandidate(snap, altBars, btcBars[:len(btcBars)-1], IndexCandlesByOpen(btcBars[:len(btcBars)-1]), listing, false, false, cfg); c.Approved || c.Reason != "SLV7_UNALIGNED_BTC_8H_BAR" {
		t.Fatalf("expected SLV7_UNALIGNED_BTC_8H_BAR, got %+v", c)
	}

	// 6. USD confirmation required (ALT weak vs BTC only because BTC surged while ALT rose in USD)
	usdUpAlt := make8hTrendBars(evalClose, 60, 100.0, 0.2, 12_000_000)
	btcRocket := make8hTrendBars(evalClose, 60, 50000.0, 2000.0, 500_000_000)
	usdUpAlt[len(usdUpAlt)-1].Close += 0.5
	usdUpSnap := makeReadySnap("SOLUSDT", evalClose, usdUpAlt[len(usdUpAlt)-1].Close)
	usdUpSnap.FundingRate = 0.0001
	usdUpSnap.Filter = snap.Filter
	if c := EvaluateSLV7Idio8hShortCandidate(usdUpSnap, usdUpAlt, btcRocket, IndexCandlesByOpen(btcRocket), listing, false, false, cfg); c.Approved || c.Reason != "SLV7_NO_USD_EMA20_CONFIRM" {
		t.Fatalf("expected SLV7_NO_USD_EMA20_CONFIRM, got %+v", c)
	}
}

func TestSLV7_BarManagementExitsAndMonotonicShortTrail(t *testing.T) {
	cfg := makeSLV7EvalConfig()
	evalClose := time.Date(2026, 6, 10, 16, 0, 0, 0, time.UTC)
	expectedOpen := evalClose.Add(-8 * time.Hour)
	altBars := make8hTrendBars(evalClose, 60, 120.0, -0.8, 12_000_000)
	btcBars := make8hTrendBars(evalClose, 60, 50000.0, 200.0, 500_000_000)
	btcByOpen := IndexCandlesByOpen(btcBars)

	// 1. Non-SHORT side ignored
	if d := EvaluateSLV7BarManagement(model.SideLong, 100, altBars, btcBars, btcByOpen, expectedOpen, cfg.SLV7); d.Action != SLV7ActionNone {
		t.Fatalf("expected None for LONG side, got %+v", d)
	}

	// 2. Monotonic downward trailing SL when downtrend continues
	curSL := 100.0
	dTrail := EvaluateSLV7BarManagement(model.SideShort, curSL, altBars, btcBars, btcByOpen, expectedOpen, cfg.SLV7)
	if dTrail.Action != SLV7ActionTrailSL || dTrail.CandidateSL >= curSL || dTrail.CandidateSL <= altBars[len(altBars)-1].Close {
		t.Fatalf("expected tighter downward trail SL, got %+v (lastClose=%.2f)", dTrail, altBars[len(altBars)-1].Close)
	}
	// If current SL is already tighter (lower), must NOT widen upward
	if dNoWiden := EvaluateSLV7BarManagement(model.SideShort, dTrail.CandidateSL-1.0, altBars, btcBars, btcByOpen, expectedOpen, cfg.SLV7); dNoWiden.Action != SLV7ActionNone {
		t.Fatalf("expected no widening of tighter short SL, got %+v", dNoWiden)
	}

	// 3. Ratio Donch10 high break triggers IDIO8H_RATIO_DONCH10_EXIT
	altDonch := append([]model.Candle(nil), altBars...)
	// Raise ratio above previous 10 bars without breaking EMA50_ratio or EMA50_USD
	altDonch[len(altDonch)-1].Close += 12.0
	dExit1 := EvaluateSLV7BarManagement(model.SideShort, 100.0, altDonch, btcBars, btcByOpen, expectedOpen, cfg.SLV7)
	if dExit1.Action != SLV7ActionExit || dExit1.ExitReason != "IDIO8H_RATIO_DONCH10_EXIT" {
		t.Fatalf("expected IDIO8H_RATIO_DONCH10_EXIT, got %+v", dExit1)
	}

	// 4. Priority tier ordering: CORE (0) < SLV6 (1) < SLV7 (2)
	c2 := DuoCandidate{Symbol: "BTCUSDT", StrategyID: StrategyIDSLV2CTA4hLong, Score: 0.1}
	c6 := DuoCandidate{Symbol: "ETHUSDT", StrategyID: StrategyIDSLV6H8TrendLong, Score: 9.0}
	c7 := DuoCandidate{Symbol: "AAVEUSDT", StrategyID: StrategyIDSLV7Idio8hShort, Score: 99.0}
	if CompareDuoCandidates(c2, c7) >= 0 || CompareDuoCandidates(c6, c7) >= 0 {
		t.Fatalf("expected CORE < SLV6 < SLV7 priority ordering")
	}

	// 5. Ratio candle alignment skips missing benchmark timestamps cleanly
	aligned := BuildAlignedRatioCandles(altBars, btcBars[:len(btcBars)-2])
	if len(aligned) != len(altBars)-2 {
		t.Fatalf("expected %d aligned ratio bars, got %d", len(altBars)-2, len(aligned))
	}
	wantClose := altBars[0].Close / btcBars[0].Close
	if math.Abs(aligned[0].Close-wantClose) > 1e-12 {
		t.Fatalf("ratio close mismatch: got %.12f want %.12f", aligned[0].Close, wantClose)
	}
}
