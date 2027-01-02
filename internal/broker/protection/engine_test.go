package protection

import (
	"testing"
	"time"

	"github.com/shopspring/decimal"
	"trml/internal/model"
)

func TestEvaluatePositionProtection_Long(t *testing.T) {
	cfg := ProtectionConfig{
		Tier1BEEnabled:           true,
		Tier1BETriggerLongATR:    0.70,
		Tier1BETriggerShortATR:   0.90,
		Tier2ProfitLockEnabled:   true,
		Tier2ProfitLockATR:       1.80,
		Tier2ProfitLockOffsetATR: 0.90,
		TrailingEnabled:          true,
		TrailingActivateATR:      1.50,
		TrailingDistanceATR:      0.35,
		PartialTPEnabled:         true,
		MinBreakEvenOffsetPct:    0.0010,
		TakerFeeRate:             decimal.NewFromFloat(0.0005),
		SlippageRate:             decimal.NewFromFloat(0.0002),
	}

	entryPrice := decimal.NewFromFloat(100.0)
	initialSL := decimal.NewFromFloat(98.0)
	atr := decimal.NewFromFloat(2.0)
	tickSize := decimal.NewFromFloat(0.01)

	// 1. Harga belum mencapai trigger apa pun (MFE < 0.70 ATR = 101.4)
	pos := PositionSnapshot{
		Symbol:         "TESTUSDT",
		Side:           model.SideLong,
		EntryPrice:     entryPrice,
		CurrentSLPrice: initialSL,
		InitialSLPrice: initialSL,
		PeakPrice:      decimal.NewFromFloat(100.5),
		ATRAtEntry:     atr,
		ProtectionTier: Tier0InitialSL,
		IsTP1Hit:       false,
		TickSize:       tickSize,
	}

	dec := EvaluatePositionProtection(pos, decimal.NewFromFloat(100.5), cfg)
	if dec.ShouldUpdate {
		t.Fatalf("expected no update below Tier 1, got %+v", dec)
	}

	// 2. Harga mencapai Tier 1 Early BE (+0.70 ATR = 101.4)
	dec = EvaluatePositionProtection(pos, decimal.NewFromFloat(101.5), cfg)
	if !dec.ShouldUpdate || dec.NewTier != Tier1BreakEven {
		t.Fatalf("expected Tier 1 BE, got %+v", dec)
	}
	if !dec.NewSLPrice.GreaterThan(entryPrice) {
		t.Fatalf("expected SL > entryPrice for BE, got %s", dec.NewSLPrice)
	}

	// Terapkan Tier 1
	pos.CurrentSLPrice = dec.NewSLPrice
	pos.ProtectionTier = dec.NewTier

	// 3. Harga mencapai Tier 2 Profit Lock (+1.80 ATR = 103.6)
	dec = EvaluatePositionProtection(pos, decimal.NewFromFloat(103.7), cfg)
	if !dec.ShouldUpdate || dec.NewTier != Tier2ProfitLock {
		t.Fatalf("expected Tier 2 Profit Lock, got %+v", dec)
	}
	expectedT2SL := entryPrice.Add(atr.Mul(decimal.NewFromFloat(0.90))) // 100 + 1.8 = 101.8
	if !dec.NewSLPrice.Equal(expectedT2SL) {
		t.Fatalf("expected T2 SL %s, got %s", expectedT2SL, dec.NewSLPrice)
	}

	// Terapkan Tier 2
	pos.CurrentSLPrice = dec.NewSLPrice
	pos.ProtectionTier = dec.NewTier

	// 4. Trailing Stop Runner (hanya aktif setelah TP1 Hit)
	pos.PeakPrice = decimal.NewFromFloat(104.0) // 104 - 100 = 4.0 >= 1.50 ATR (3.0)
	pos.IsTP1Hit = false
	dec = EvaluatePositionProtection(pos, decimal.NewFromFloat(103.8), cfg)
	if dec.ShouldUpdate && dec.NewTier == Tier3TrailingRatchet {
		t.Fatalf("trailing should NOT trigger before TP1 hit when PartialTPEnabled")
	}

	pos.IsTP1Hit = true
	dec = EvaluatePositionProtection(pos, decimal.NewFromFloat(103.8), cfg)
	if !dec.ShouldUpdate || dec.NewTier != Tier3TrailingRatchet {
		t.Fatalf("expected Tier 3 Trailing Ratchet, got %+v", dec)
	}
	// Target SL = Peak(104.0) - TrailDist(0.35 * 2.0 = 0.7) = 103.3
	expectedTrailSL := decimal.NewFromFloat(103.3)
	if !dec.NewSLPrice.Equal(expectedTrailSL) {
		t.Fatalf("expected Trailing SL %s, got %s", expectedTrailSL, dec.NewSLPrice)
	}

	// Terapkan Tier 3
	pos.CurrentSLPrice = dec.NewSLPrice
	pos.ProtectionTier = dec.NewTier

	// 5. Ratchet Guard: Harga turun (Peak tetap 104, current turun ke 102), SL tidak boleh mundur!
	dec = EvaluatePositionProtection(pos, decimal.NewFromFloat(102.0), cfg)
	if dec.ShouldUpdate {
		t.Fatalf("ratchet guard violated: SL attempted to update downwards: %+v", dec)
	}
}

func TestEvaluatePositionProtection_Short(t *testing.T) {
	cfg := ProtectionConfig{
		Tier1BEEnabled:           true,
		Tier1BETriggerLongATR:    0.70,
		Tier1BETriggerShortATR:   0.90,
		Tier2ProfitLockEnabled:   true,
		Tier2ProfitLockATR:       1.80,
		Tier2ProfitLockOffsetATR: 0.90,
		TrailingEnabled:          true,
		TrailingActivateATR:      1.50,
		TrailingDistanceATR:      0.35,
		PartialTPEnabled:         true,
		MinBreakEvenOffsetPct:    0.0010,
		TakerFeeRate:             decimal.NewFromFloat(0.0005),
		SlippageRate:             decimal.NewFromFloat(0.0002),
	}

	entryPrice := decimal.NewFromFloat(100.0)
	initialSL := decimal.NewFromFloat(102.0)
	atr := decimal.NewFromFloat(2.0)
	tickSize := decimal.NewFromFloat(0.01)

	// 1. Initial State Short
	pos := PositionSnapshot{
		Symbol:         "TESTUSDT",
		Side:           model.SideShort,
		EntryPrice:     entryPrice,
		CurrentSLPrice: initialSL,
		InitialSLPrice: initialSL,
		PeakPrice:      decimal.NewFromFloat(99.5),
		ATRAtEntry:     atr,
		ProtectionTier: Tier0InitialSL,
		IsTP1Hit:       false,
		TickSize:       tickSize,
	}

	dec := EvaluatePositionProtection(pos, decimal.NewFromFloat(99.5), cfg)
	if dec.ShouldUpdate {
		t.Fatalf("expected no update below Tier 1, got %+v", dec)
	}

	// 2. Short Tier 1 Early BE (+0.90 ATR = 98.2)
	dec = EvaluatePositionProtection(pos, decimal.NewFromFloat(98.1), cfg)
	if !dec.ShouldUpdate || dec.NewTier != Tier1BreakEven {
		t.Fatalf("expected Short Tier 1 BE, got %+v", dec)
	}
	if !dec.NewSLPrice.LessThan(entryPrice) {
		t.Fatalf("expected Short SL < entryPrice for BE, got %s", dec.NewSLPrice)
	}

	// Terapkan Tier 1
	pos.CurrentSLPrice = dec.NewSLPrice
	pos.ProtectionTier = dec.NewTier

	// 3. Short Tier 2 Profit Lock (+1.80 ATR = 96.4)
	dec = EvaluatePositionProtection(pos, decimal.NewFromFloat(96.3), cfg)
	if !dec.ShouldUpdate || dec.NewTier != Tier2ProfitLock {
		t.Fatalf("expected Short Tier 2 Profit Lock, got %+v", dec)
	}
	expectedT2SL := entryPrice.Sub(atr.Mul(decimal.NewFromFloat(0.90))) // 100 - 1.8 = 98.2
	if !dec.NewSLPrice.Equal(expectedT2SL) {
		t.Fatalf("expected Short T2 SL %s, got %s", expectedT2SL, dec.NewSLPrice)
	}

	// Terapkan Tier 2
	pos.CurrentSLPrice = dec.NewSLPrice
	pos.ProtectionTier = dec.NewTier

	// 4. Short Trailing Stop Runner (Peak = 95.0, distance = 5.0 >= 3.0)
	pos.PeakPrice = decimal.NewFromFloat(95.0)
	pos.IsTP1Hit = true
	dec = EvaluatePositionProtection(pos, decimal.NewFromFloat(95.5), cfg)
	if !dec.ShouldUpdate || dec.NewTier != Tier3TrailingRatchet {
		t.Fatalf("expected Short Trailing Ratchet, got %+v", dec)
	}
	// Target SL = Peak(95.0) + TrailDist(0.7) = 95.7
	expectedTrailSL := decimal.NewFromFloat(95.7)
	if !dec.NewSLPrice.Equal(expectedTrailSL) {
		t.Fatalf("expected Short Trailing SL %s, got %s", expectedTrailSL, dec.NewSLPrice)
	}

	// 5. Short Ratchet Guard: Harga naik balik ke 98.0, SL tidak boleh mundur!
	pos.CurrentSLPrice = dec.NewSLPrice
	dec = EvaluatePositionProtection(pos, decimal.NewFromFloat(98.0), cfg)
	if dec.ShouldUpdate {
		t.Fatalf("ratchet guard violated: Short SL attempted to update upwards: %+v", dec)
	}
}

func TestCalculateBreakEvenSL(t *testing.T) {
	cfg := ProtectionConfig{
		MinBreakEvenOffsetPct: 0.0010,
		TakerFeeRate:          decimal.NewFromFloat(0.0005),
		SlippageRate:          decimal.NewFromFloat(0.0002),
		RunnerBECushionATR:    0.0,
	}

	longPos := PositionSnapshot{
		Side:           model.SideLong,
		EntryPrice:     decimal.NewFromFloat(100.0),
		CurrentSLPrice: decimal.NewFromFloat(98.0),
		TickSize:       decimal.NewFromFloat(0.01),
	}
	longBE := CalculateBreakEvenSL(longPos, cfg)
	if !longBE.GreaterThan(longPos.EntryPrice) {
		t.Fatalf("expected Long BE > 100.0, got %s", longBE)
	}

	shortPos := PositionSnapshot{
		Side:           model.SideShort,
		EntryPrice:     decimal.NewFromFloat(100.0),
		CurrentSLPrice: decimal.NewFromFloat(102.0),
		TickSize:       decimal.NewFromFloat(0.01),
	}
	shortBE := CalculateBreakEvenSL(shortPos, cfg)
	if !shortBE.LessThan(shortPos.EntryPrice) {
		t.Fatalf("expected Short BE < 100.0, got %s", shortBE)
	}
}

func TestShouldTriggerStaleLossExit(t *testing.T) {
	t0 := time.Date(2026, 11, 1, 0, 0, 0, 0, time.UTC)
	entry := decimal.NewFromFloat(100.0)
	staleDur := 6 * time.Hour

	if ShouldTriggerStaleLossExit(model.SideLong, entry, decimal.NewFromFloat(98.0), t0, t0.Add(5*time.Hour+59*time.Minute), staleDur) {
		t.Fatalf("expected false before staleDur elapsed")
	}
	if !ShouldTriggerStaleLossExit(model.SideLong, entry, decimal.NewFromFloat(99.5), t0, t0.Add(6*time.Hour), staleDur) {
		t.Fatalf("expected true for underwater LONG at staleDur")
	}
	if ShouldTriggerStaleLossExit(model.SideLong, entry, entry, t0, t0.Add(6*time.Hour), staleDur) {
		t.Fatalf("expected false at exact breakeven for LONG")
	}
	if ShouldTriggerStaleLossExit(model.SideLong, entry, decimal.NewFromFloat(101.0), t0, t0.Add(7*time.Hour), staleDur) {
		t.Fatalf("expected false for profitable LONG")
	}
	if !ShouldTriggerStaleLossExit(model.SideShort, entry, decimal.NewFromFloat(100.5), t0, t0.Add(6*time.Hour), staleDur) {
		t.Fatalf("expected true for underwater SHORT at staleDur")
	}
	if ShouldTriggerStaleLossExit(model.SideShort, entry, decimal.NewFromFloat(99.0), t0, t0.Add(6*time.Hour), staleDur) {
		t.Fatalf("expected false for profitable SHORT")
	}
	if ShouldTriggerStaleLossExit(model.SideShort, entry, decimal.NewFromFloat(105.0), t0, t0.Add(6*time.Hour), 0) {
		t.Fatalf("expected false when staleDur <= 0")
	}
}

func TestUpdatePeakAndDrawdownPct(t *testing.T) {
	peak, dd := UpdatePeakAndDrawdownPct(decimal.NewFromFloat(100.0), decimal.NewFromFloat(125.0))
	if !peak.Equal(decimal.NewFromFloat(125.0)) || dd != 0.0 {
		t.Fatalf("expected new peak 125 and dd=0, got peak=%s dd=%f", peak, dd)
	}
	peak, dd = UpdatePeakAndDrawdownPct(peak, decimal.NewFromFloat(100.0))
	if !peak.Equal(decimal.NewFromFloat(125.0)) || dd < 0.1999 || dd > 0.2001 {
		t.Fatalf("expected peak 125 and dd=0.20, got peak=%s dd=%f", peak, dd)
	}
	peak, dd = UpdatePeakAndDrawdownPct(decimal.Zero, decimal.Zero)
	if !peak.IsZero() || dd != 0.0 {
		t.Fatalf("expected dd=0 when zero equity, got peak=%s dd=%f", peak, dd)
	}
}

func TestResolveStrategyExitProfiles(t *testing.T) {
	baseProt := ProtectionConfig{
		Tier1BEEnabled:         true,
		Tier2ProfitLockEnabled: true,
		TrailingEnabled:        true,
		TrailingActivateATR:    2.0,
		TrailingDistanceATR:    1.0,
		PartialTPEnabled:       true,
	}
	profiles := map[string]StrategyExitProfile{
		"SLV2_CTA4H_L_100M": {
			HasOverride:            true,
			PartialTPEnabled:       false,
			Tier1BEEnabled:         false,
			Tier2ProfitLockEnabled: false,
			TrailingEnabled:        true,
			TrailingActivateATR:    2.5,
			TrailingDistanceATR:    1.2,
			StaleLossExitDuration:  0,
			MaxHoldingDuration:     48 * time.Hour,
		},
	}

	// Base strategy retains defaults untouched
	gotBase := ResolveProtectionConfig(baseProt, profiles, "DEFAULT_BASE")
	if !gotBase.PartialTPEnabled || !gotBase.Tier1BEEnabled || gotBase.TrailingActivateATR != 2.0 {
		t.Fatalf("expected base protection untouched, got %+v", gotBase)
	}
	if d := ResolveMaxHoldingDuration(18*time.Hour, profiles, "DEFAULT_BASE"); d != 18*time.Hour {
		t.Fatalf("expected base max holding 18h, got %v", d)
	}
	if s := ResolveStaleLossExitDuration(6*time.Hour, profiles, "DEFAULT_BASE"); s != 6*time.Hour {
		t.Fatalf("expected base stale loss 6h, got %v", s)
	}

	// Duo sleeve strategy overrides cleanly, including explicit 0s stale loss
	gotDuo := ResolveProtectionConfig(baseProt, profiles, "SLV2_CTA4H_L_100M")
	if gotDuo.PartialTPEnabled || gotDuo.Tier1BEEnabled || gotDuo.Tier2ProfitLockEnabled || !gotDuo.TrailingEnabled {
		t.Fatalf("unexpected Duo protection override flags: %+v", gotDuo)
	}
	if gotDuo.TrailingActivateATR != 2.5 || gotDuo.TrailingDistanceATR != 1.2 {
		t.Fatalf("unexpected Duo trailing params: %+v", gotDuo)
	}
	if d := ResolveMaxHoldingDuration(18*time.Hour, profiles, "SLV2_CTA4H_L_100M"); d != 48*time.Hour {
		t.Fatalf("expected Duo max holding 48h, got %v", d)
	}
	if s := ResolveStaleLossExitDuration(6*time.Hour, profiles, "SLV2_CTA4H_L_100M"); s != 0 {
		t.Fatalf("expected Duo stale loss 0, got %v", s)
	}
}

func TestEvaluatePositionProtection_ChandelierTrailing(t *testing.T) {
	baseCfg := ProtectionConfig{
		TrailingEnabled:     true,
		ChandelierTrailing:  false,
		TrailingActivateATR: 0.0, // legacy non-chandelier fallback -> 1.50 ATR
		TrailingDistanceATR: 3.0,
		PartialTPEnabled:    false,
	}
	shortPos := PositionSnapshot{
		Symbol:         "SOLUSDT",
		Side:           model.SideShort,
		EntryPrice:     decimal.NewFromFloat(100.0),
		CurrentSLPrice: decimal.NewFromFloat(106.0), // 3.0 * ATR (ATR=2.0)
		InitialSLPrice: decimal.NewFromFloat(106.0),
		PeakPrice:      decimal.NewFromFloat(98.0), // +1.0 ATR MFE (below 1.50 activation)
		ATRAtEntry:     decimal.NewFromFloat(2.0),
		TickSize:       decimal.NewFromFloat(0.01),
	}

	// Non-chandelier mode still respects 1.50 ATR activation fallback
	decLegacy := EvaluatePositionProtection(shortPos, decimal.NewFromFloat(98.5), baseCfg)
	if decLegacy.ShouldUpdate {
		t.Fatalf("expected non-chandelier with TrailingActivateATR=0 to wait until 1.5 ATR, got %+v", decLegacy)
	}

	// Chandelier mode ratchets immediately from peak (98.0 + 3*2.0 = 104.0 < 106.0)
	chandCfg := baseCfg
	chandCfg.ChandelierTrailing = true
	decChand := EvaluatePositionProtection(shortPos, decimal.NewFromFloat(98.5), chandCfg)
	if !decChand.ShouldUpdate || decChand.NewTier != Tier3TrailingRatchet || !decChand.NewSLPrice.Equal(decimal.NewFromFloat(104.0)) {
		t.Fatalf("expected immediate SHORT Chandelier ratchet to 104.0, got %+v", decChand)
	}

	// LONG symmetry check: Peak 102.0 - 3*2.0 = 96.0 > 94.0
	longPos := PositionSnapshot{
		Symbol:         "BTCUSDT",
		Side:           model.SideLong,
		EntryPrice:     decimal.NewFromFloat(100.0),
		CurrentSLPrice: decimal.NewFromFloat(94.0),
		InitialSLPrice: decimal.NewFromFloat(94.0),
		PeakPrice:      decimal.NewFromFloat(102.0),
		ATRAtEntry:     decimal.NewFromFloat(2.0),
		TickSize:       decimal.NewFromFloat(0.01),
	}
	decLong := EvaluatePositionProtection(longPos, decimal.NewFromFloat(101.5), chandCfg)
	if !decLong.ShouldUpdate || decLong.NewTier != Tier3TrailingRatchet || !decLong.NewSLPrice.Equal(decimal.NewFromFloat(96.0)) {
		t.Fatalf("expected immediate LONG Chandelier ratchet to 96.0, got %+v", decLong)
	}
}

func TestIsStopLossInsideLiquidation(t *testing.T) {
	safeL, bufL := IsStopLossInsideLiquidation(model.SideLong, decimal.NewFromFloat(95.0), decimal.NewFromFloat(89.0))
	if !safeL || bufL <= 0.05 {
		t.Fatalf("expected safe LONG SL above liqPrice, got safe=%v buf=%.4f", safeL, bufL)
	}
	unsafeL, bufUnsafeL := IsStopLossInsideLiquidation(model.SideLong, decimal.NewFromFloat(88.0), decimal.NewFromFloat(90.0))
	if unsafeL || bufUnsafeL >= 0 {
		t.Fatalf("expected unsafe LONG SL below liqPrice, got safe=%v buf=%.4f", unsafeL, bufUnsafeL)
	}
	safeS, bufS := IsStopLossInsideLiquidation(model.SideShort, decimal.NewFromFloat(105.0), decimal.NewFromFloat(112.0))
	if !safeS || bufS <= 0.05 {
		t.Fatalf("expected safe SHORT SL below liqPrice, got safe=%v buf=%.4f", safeS, bufS)
	}
	unsafeS, _ := IsStopLossInsideLiquidation(model.SideShort, decimal.NewFromFloat(115.0), decimal.NewFromFloat(112.0))
	if unsafeS {
		t.Fatalf("expected unsafe SHORT SL above liqPrice")
	}
}

func TestShouldTriggerMaxHoldingExit(t *testing.T) {
	openAt := time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC)
	maxHold := 96 * time.Hour

	if ShouldTriggerMaxHoldingExit(time.Time{}, openAt.Add(100*time.Hour), maxHold) {
		t.Fatalf("zero openTime must never trigger max holding exit")
	}
	if ShouldTriggerMaxHoldingExit(openAt, openAt.Add(100*time.Hour), 0) {
		t.Fatalf("zero maxHoldDur must never trigger max holding exit")
	}
	if ShouldTriggerMaxHoldingExit(openAt, openAt.Add(maxHold), maxHold) {
		t.Fatalf("exact boundary == maxHoldDur should not trigger (requires strictly >)")
	}
	if !ShouldTriggerMaxHoldingExit(openAt, openAt.Add(maxHold+time.Second), maxHold) {
		t.Fatalf("expected elapsed > maxHoldDur to trigger max holding exit")
	}
}

func TestResolveStrategyExitProfiles_CaseInsensitive(t *testing.T) {
	baseProt := ProtectionConfig{
		Tier1BEEnabled:         true,
		Tier2ProfitLockEnabled: true,
		PartialTPEnabled:       true,
		TrailingEnabled:        false,
		TrailingActivateATR:    1.5,
		TrailingDistanceATR:    0.5,
	}
	profiles := map[string]StrategyExitProfile{
		"SLV5_PULLBACK1H_S": {
			HasOverride:            true,
			PartialTPEnabled:       false,
			Tier1BEEnabled:         false,
			Tier2ProfitLockEnabled: false,
			TrailingEnabled:        true,
			ChandelierTrailing:     true,
			TrailingActivateATR:    0.0,
			TrailingDistanceATR:    2.6,
			StaleLossExitDuration:  12 * time.Hour,
			MaxHoldingDuration:     48 * time.Hour,
		},
		"Mixed_Custom_Key": {
			HasOverride:           true,
			TrailingEnabled:       true,
			TrailingDistanceATR:   3.1,
			StaleLossExitDuration: 0,
			MaxHoldingDuration:    72 * time.Hour,
		},
	}

	for _, id := range []string{"SLV5_PULLBACK1H_S", "slv5_pullback1h_s", "  Slv5_Pullback1h_S  "} {
		gotProt := ResolveProtectionConfig(baseProt, profiles, id)
		if !gotProt.TrailingEnabled || !gotProt.ChandelierTrailing || gotProt.TrailingDistanceATR != 2.6 || gotProt.PartialTPEnabled {
			t.Fatalf("ResolveProtectionConfig(%q) mismatch: %+v", id, gotProt)
		}
		if d := ResolveMaxHoldingDuration(168*time.Hour, profiles, id); d != 48*time.Hour {
			t.Fatalf("ResolveMaxHoldingDuration(%q) = %v, want 48h", id, d)
		}
		if s := ResolveStaleLossExitDuration(6*time.Hour, profiles, id); s != 12*time.Hour {
			t.Fatalf("ResolveStaleLossExitDuration(%q) = %v, want 12h", id, s)
		}
	}

	if d := ResolveMaxHoldingDuration(168*time.Hour, profiles, "mixed_custom_key"); d != 72*time.Hour {
		t.Fatalf("expected mixed-case key fallback match 72h, got %v", d)
	}
	if s := ResolveStaleLossExitDuration(6*time.Hour, profiles, "MIXED_CUSTOM_KEY"); s != 0 {
		t.Fatalf("expected mixed-case key stale loss 0s, got %v", s)
	}
	if d := ResolveMaxHoldingDuration(168*time.Hour, profiles, "   "); d != 168*time.Hour {
		t.Fatalf("expected blank strategy ID to fall back to base 168h, got %v", d)
	}
}

func TestIsSLAndPositionAtBreakEven(t *testing.T) {
	dec := decimal.NewFromFloat
	cases := []struct {
		name     string
		side     model.Side
		tier     ProtectionTier
		entry    float64
		sl       float64
		wantSLBE bool
		wantPos  bool
	}{
		{"long_t0_loss", model.SideLong, Tier0InitialSL, 100, 96, false, false},
		{"long_t0_eq", model.SideLong, Tier0InitialSL, 100, 100, true, true},
		{"long_t0_profit", model.SideLong, Tier0InitialSL, 100, 102, true, true},
		{"long_t1_cushion", model.SideLong, Tier1BreakEven, 100, 99.8, false, true},
		{"long_t2_lock", model.SideLong, Tier2ProfitLock, 100, 99.9, false, true},
		{"long_t3_loss_side", model.SideLong, Tier3TrailingRatchet, 100, 96, false, false},
		{"long_t3_profit_side", model.SideLong, Tier3TrailingRatchet, 100, 102, true, true},
		{"short_t0_loss", model.SideShort, Tier0InitialSL, 0.2334, 0.2481, false, false},
		{"short_t0_eq", model.SideShort, Tier0InitialSL, 4.901, 4.901, true, true},
		{"short_t0_profit", model.SideShort, Tier0InitialSL, 4.901, 4.787, true, true},
		{"short_t1_cushion", model.SideShort, Tier1BreakEven, 100, 100.2, false, true},
		{"short_t2_lock", model.SideShort, Tier2ProfitLock, 100, 100.1, false, true},
		{"short_t3_loss_side_tia", model.SideShort, Tier3TrailingRatchet, 0.2334, 0.2481, false, false},
		{"short_t3_profit_side_inj", model.SideShort, Tier3TrailingRatchet, 4.901, 4.787, true, true},
		{"zero_entry", model.SideLong, Tier3TrailingRatchet, 0, 100, false, false},
		{"zero_sl", model.SideShort, Tier3TrailingRatchet, 100, 0, false, false},
		{"invalid_neg_sl", model.SideShort, Tier3TrailingRatchet, 100, -1, false, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := IsSLAtOrBeyondBreakEven(tc.side, dec(tc.entry), dec(tc.sl)); got != tc.wantSLBE {
				t.Fatalf("IsSLAtOrBeyondBreakEven() = %v, want %v", got, tc.wantSLBE)
			}
			if got := IsPositionAtBreakEven(tc.side, tc.tier, dec(tc.entry), dec(tc.sl)); got != tc.wantPos {
				t.Fatalf("IsPositionAtBreakEven() = %v, want %v", got, tc.wantPos)
			}
		})
	}
}

func TestEvaluatePeriodDrawdownBreach(t *testing.T) {
	dec := decimal.NewFromFloat
	if breached, dd := EvaluatePeriodDrawdownBreach(false, dec(200), dec(-5), -0.03); !breached || dd >= -1.0 {
		t.Fatalf("expected negative equity to breach daily limit, got breached=%v dd=%f", breached, dd)
	}
	if breached, dd := EvaluatePeriodDrawdownBreach(false, dec(200), dec(-1), -0.10); !breached || dd >= -1.0 {
		t.Fatalf("expected negative equity to breach weekly limit, got breached=%v dd=%f", breached, dd)
	}
	if breached, _ := EvaluatePeriodDrawdownBreach(false, dec(200), dec(-5), 0); breached {
		t.Fatalf("non-negative maxDD must disable guard")
	}
	if breached, _ := EvaluatePeriodDrawdownBreach(true, dec(200), dec(210), -0.03); !breached {
		t.Fatalf("alreadyTripped must remain breached")
	}
	if breached, dd := EvaluatePeriodDrawdownBreach(false, dec(200), dec(194), -0.03); !breached || dd > -0.0299 || dd < -0.0301 {
		t.Fatalf("expected exact -3%% breach, got breached=%v dd=%f", breached, dd)
	}
}

func TestQuantizeAndCheckMonotonicSL(t *testing.T) {
	dec := decimal.NewFromFloat
	tick := dec(0.01)

	// LONG tightening succeeds, sub-tick rounds back to currentSL and rejects.
	q, ok := QuantizeAndCheckMonotonicSL(model.SideLong, dec(95), dec(96.129), dec(100), dec(100), tick)
	if !ok || !q.Equal(dec(96.12)) {
		t.Fatalf("expected LONG quantized 96.12, got q=%s ok=%v", q, ok)
	}
	if _, ok := QuantizeAndCheckMonotonicSL(model.SideLong, dec(100.00), dec(100.004), dec(105), dec(105), tick); ok {
		t.Fatalf("expected sub-tick LONG rounding back to currentSL to reject")
	}
	if _, ok := QuantizeAndCheckMonotonicSL(model.SideLong, dec(95), dec(100.00), dec(100.00), dec(102), tick); ok {
		t.Fatalf("expected LONG crossing currentPrice to reject")
	}
	if _, ok := QuantizeAndCheckMonotonicSL(model.SideLong, dec(95), dec(100.50), dec(102), dec(100.40), tick); ok {
		t.Fatalf("expected LONG crossing markPrice to reject")
	}

	// SHORT tightening rounds UP (away from favorable direction) and rejects crossing.
	qS, okS := QuantizeAndCheckMonotonicSL(model.SideShort, dec(105), dec(103.121), dec(100), dec(100), tick)
	if !okS || !qS.Equal(dec(103.13)) {
		t.Fatalf("expected SHORT quantized 103.13, got q=%s ok=%v", qS, okS)
	}
	if _, ok := QuantizeAndCheckMonotonicSL(model.SideShort, dec(100.00), dec(99.996), dec(95), dec(95), tick); ok {
		t.Fatalf("expected sub-tick SHORT rounding back to currentSL to reject")
	}
	if _, ok := QuantizeAndCheckMonotonicSL(model.SideShort, dec(105), dec(99.99), dec(100), dec(98), tick); ok {
		t.Fatalf("expected SHORT crossing currentPrice to reject")
	}
	if _, ok := QuantizeAndCheckMonotonicSL(model.SideShort, dec(105), dec(99.50), dec(98), dec(99.60), tick); ok {
		t.Fatalf("expected SHORT crossing markPrice to reject")
	}
}

func TestBatch2SSOTHelpers(t *testing.T) {
	dec := decimal.NewFromFloat

	// StopLossExitReason
	if got := StopLossExitReason(Tier3TrailingRatchet, model.SideLong, dec(100), dec(97)); got != "STOP_LOSS" {
		t.Fatalf("loss-side Tier3 LONG = %q, want STOP_LOSS", got)
	}
	if got := StopLossExitReason(Tier3TrailingRatchet, model.SideLong, dec(100), dec(101)); got != "TRAILING_STOP" {
		t.Fatalf("profit-side Tier3 LONG = %q, want TRAILING_STOP", got)
	}
	if got := StopLossExitReason(Tier2ProfitLock, model.SideShort, dec(100), dec(99)); got != "PROFIT_LOCK" {
		t.Fatalf("Tier2 = %q, want PROFIT_LOCK", got)
	}
	if got := StopLossExitReason(Tier1BreakEven, model.SideShort, dec(100), dec(100)); got != "BREAK_EVEN" {
		t.Fatalf("Tier1 = %q, want BREAK_EVEN", got)
	}

	// ComputeTrailActivatePrice
	if got := ComputeTrailActivatePrice(model.SideLong, dec(100), dec(2), ProtectionConfig{TrailingEnabled: false, TrailingActivateATR: 2}); got != 0 {
		t.Fatalf("disabled trailing must return 0, got %f", got)
	}
	if got := ComputeTrailActivatePrice(model.SideLong, dec(100), dec(2), ProtectionConfig{TrailingEnabled: true, ChandelierTrailing: true, TrailingActivateATR: 2}); got != 0 {
		t.Fatalf("chandelier trailing must return 0, got %f", got)
	}
	if got := ComputeTrailActivatePrice(model.SideLong, dec(100), dec(2), ProtectionConfig{TrailingEnabled: true, TrailingActivateATR: 1.5}); got != 103 {
		t.Fatalf("LONG trail activate = %f, want 103", got)
	}
	if got := ComputeTrailActivatePrice(model.SideShort, dec(5), dec(10), ProtectionConfig{TrailingEnabled: true, TrailingActivateATR: 1.5}); got != 0 {
		t.Fatalf("negative SHORT trail activate must clamp to 0, got %f", got)
	}

	// IsUSDCommissionAsset
	for _, a := range []string{"", "USDT", "usdc", "FDUSD", "BFUSD", "BUSD"} {
		if !IsUSDCommissionAsset(a) {
			t.Fatalf("expected %q to be USD commission asset", a)
		}
	}
	if IsUSDCommissionAsset("BNB") {
		t.Fatal("BNB must not be treated as USD commission asset")
	}

	// FundingIntervalSec
	if got := FundingIntervalSec(4); got != 14400 {
		t.Fatalf("4h = %d, want 14400", got)
	}
	if got := FundingIntervalSec(0); got != 28800 {
		t.Fatalf("0h default = %d, want 28800", got)
	}
	if got := FundingIntervalSec(0.5); got != 28800 {
		t.Fatalf("sub-1h must fallback to 28800, got %d", got)
	}

	// NormalizeEntryOrderType
	if got := NormalizeEntryOrderType(" market ", "LIMIT"); got != "MARKET" {
		t.Fatalf("got %q, want MARKET", got)
	}
	if got := NormalizeEntryOrderType("", "market"); got != "MARKET" {
		t.Fatalf("got %q, want MARKET", got)
	}
	if got := NormalizeEntryOrderType("", ""); got != "LIMIT" {
		t.Fatalf("got %q, want LIMIT", got)
	}

	// RepegLimitEntryAfterReject nudges 1 tick outward when BBO equals rejected limit.
	intent := model.OrderIntent{
		Symbol: "SOLUSDT", Side: model.SideLong, LimitPrice: dec(100.00), SLPrice: dec(95.00), Qty: dec(1),
	}
	flt := model.ExchangeFilter{TickSize: dec(0.01), MinNotional: dec(5)}
	upd, ok, reason := RepegLimitEntryAfterReject(intent, dec(100.00), 100.00, 100.01, flt, 0.005)
	if !ok || !upd.LimitPrice.Equal(dec(99.99)) {
		t.Fatalf("expected LONG 1-tick outward nudge to 99.99, got limit=%s ok=%v reason=%s", upd.LimitPrice, ok, reason)
	}
}
