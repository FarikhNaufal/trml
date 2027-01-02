package protection

import (
	"math"
	"strings"
	"time"

	"github.com/shopspring/decimal"
	"trml/internal/model"
)

// ProtectionTier mengidentifikasi tingkat perlindungan posisi aktif secara hierarkis.
type ProtectionTier int

const (
	// Tier0InitialSL: Stop Loss awal berbasis ATR tanpa modifikasi.
	Tier0InitialSL ProtectionTier = 0
	// Tier1BreakEven: Rem Dini / Early BE Shield atau perpindahan SL ke BE pasca TP1.
	Tier1BreakEven ProtectionTier = 1
	// Tier2ProfitLock: Penguncian laba runner saat MFE mencapai threshold tertentu (misal +1.80x ATR).
	Tier2ProfitLock ProtectionTier = 2
	// Tier3TrailingRatchet: Trailing Stop dinamis yang mengunci profit seiring puncak harga baru (peak price).
	Tier3TrailingRatchet ProtectionTier = 3
)

// ProtectionConfig memuat seluruh parameter ambang batas perlindungan posisi.
type ProtectionConfig struct {
	Tier1BEEnabled           bool
	Tier1BETriggerLongATR    float64
	Tier1BETriggerShortATR   float64
	Tier2ProfitLockEnabled   bool
	Tier2ProfitLockATR       float64
	Tier2ProfitLockOffsetATR float64
	TrailingEnabled          bool
	ChandelierTrailing       bool
	TrailingActivateATR      float64
	TrailingDistanceATR      float64
	PartialTPEnabled         bool
	MinBreakEvenOffsetPct    float64
	RunnerBECushionATR       float64
	TakerFeeRate             decimal.Decimal
	SlippageRate             decimal.Decimal
}

// StrategyExitProfile overrides exit & protection rules for a specific StrategyID (e.g., D1_DUO_PURE sleeves)
// without affecting fallback protection configuration.
type StrategyExitProfile struct {
	HasOverride            bool
	PartialTPEnabled       bool
	Tier1BEEnabled         bool
	Tier2ProfitLockEnabled bool
	TrailingEnabled        bool
	ChandelierTrailing     bool
	TrailingActivateATR    float64
	TrailingDistanceATR    float64
	StaleLossExitDuration  time.Duration
	MaxHoldingDuration     time.Duration
}

// ResolveProtectionConfig returns the effective ProtectionConfig for strategyID, preserving base untouched when no override exists.
func lookupStrategyExitProfile(profiles map[string]StrategyExitProfile, strategyID string) (StrategyExitProfile, bool) {
	if len(profiles) == 0 {
		return StrategyExitProfile{}, false
	}
	if prof, ok := profiles[strategyID]; ok {
		return prof, true
	}
	trimmed := strings.TrimSpace(strategyID)
	if trimmed == "" {
		return StrategyExitProfile{}, false
	}
	if prof, ok := profiles[trimmed]; ok {
		return prof, true
	}
	upper := strings.ToUpper(trimmed)
	if prof, ok := profiles[upper]; ok {
		return prof, true
	}
	for k, prof := range profiles {
		if strings.EqualFold(strings.TrimSpace(k), trimmed) {
			return prof, true
		}
	}
	return StrategyExitProfile{}, false
}

// ResolveProtectionConfig mengembalikan ProtectionConfig efektif untuk strategyID tertentu,
// menerapkan override spesifik strategi jika tersedia di profiles.
func ResolveProtectionConfig(base ProtectionConfig, profiles map[string]StrategyExitProfile, strategyID string) ProtectionConfig {
	prof, ok := lookupStrategyExitProfile(profiles, strategyID)
	if !ok || !prof.HasOverride {
		return base
	}
	out := base
	out.PartialTPEnabled = prof.PartialTPEnabled
	out.Tier1BEEnabled = prof.Tier1BEEnabled
	out.Tier2ProfitLockEnabled = prof.Tier2ProfitLockEnabled
	out.TrailingEnabled = prof.TrailingEnabled
	out.ChandelierTrailing = prof.ChandelierTrailing
	out.TrailingActivateATR = prof.TrailingActivateATR
	out.TrailingDistanceATR = prof.TrailingDistanceATR
	return out
}

// ResolveMaxHoldingDuration returns the effective MaxHoldingDuration for strategyID.
func ResolveMaxHoldingDuration(base time.Duration, profiles map[string]StrategyExitProfile, strategyID string) time.Duration {
	prof, ok := lookupStrategyExitProfile(profiles, strategyID)
	if !ok || !prof.HasOverride {
		return base
	}
	if prof.MaxHoldingDuration > 0 {
		return prof.MaxHoldingDuration
	}
	return base
}

// ResolveStaleLossExitDuration returns the effective StaleLossExitDuration for strategyID (honoring explicit 0s when HasOverride is true).
func ResolveStaleLossExitDuration(base time.Duration, profiles map[string]StrategyExitProfile, strategyID string) time.Duration {
	prof, ok := lookupStrategyExitProfile(profiles, strategyID)
	if !ok || !prof.HasOverride {
		return base
	}
	if prof.StaleLossExitDuration <= 0 {
		return 0
	}
	return prof.StaleLossExitDuration
}

// PositionSnapshot adalah representasi netral dari posisi terbuka yang dievaluasi.
type PositionSnapshot struct {
	Symbol         string
	Side           model.Side
	EntryPrice     decimal.Decimal
	CurrentSLPrice decimal.Decimal
	InitialSLPrice decimal.Decimal
	PeakPrice      decimal.Decimal
	ATRAtEntry     decimal.Decimal
	ProtectionTier ProtectionTier
	IsTP1Hit       bool
	TickSize       decimal.Decimal
}

// ProtectionDecision memuat hasil keputusan evaluasi perlindungan.
type ProtectionDecision struct {
	NewSLPrice    decimal.Decimal
	NewTier       ProtectionTier
	ShouldUpdate  bool
	TriggerReason string
}

// EvaluatePositionProtection adalah Single Source of Truth (SSOT) untuk penyesuaian Stop Loss dinamis,
// Break-Even, Runner Profit Lock, dan Trailing Stop. Fungsi ini bersifat pure mathematical state engine
// dan dipakai secara seragam oleh SimBroker (Backtest), DryRunBroker, dan BinanceLiveBroker.
func EvaluatePositionProtection(pos PositionSnapshot, currentPrice decimal.Decimal, cfg ProtectionConfig) ProtectionDecision {
	if pos.ATRAtEntry.LessThanOrEqual(decimal.Zero) || pos.EntryPrice.LessThanOrEqual(decimal.Zero) {
		return ProtectionDecision{ShouldUpdate: false}
	}

	// 1. Fallback default parameter jika bernilai non-positif
	t1LongTrigger := cfg.Tier1BETriggerLongATR
	if t1LongTrigger <= 0 {
		t1LongTrigger = 0.70
	}
	t1ShortTrigger := cfg.Tier1BETriggerShortATR
	if t1ShortTrigger <= 0 {
		t1ShortTrigger = 0.90
	}
	t2Trigger := cfg.Tier2ProfitLockATR
	if t2Trigger <= 0 {
		t2Trigger = 1.80
	}
	t2Offset := cfg.Tier2ProfitLockOffsetATR
	if t2Offset <= 0 {
		t2Offset = 0.90
	}
	trailActivate := cfg.TrailingActivateATR
	if trailActivate <= 0 {
		trailActivate = 1.50
	}
	trailDist := cfg.TrailingDistanceATR
	if trailDist <= 0 {
		trailDist = 0.35
	}

	// Offset rate untuk Break-Even (menutup round-trip fee + slippage)
	minOffset := decimal.NewFromFloat(math.Max(cfg.MinBreakEvenOffsetPct, 0.0010))
	feeOffset := cfg.TakerFeeRate.Mul(decimal.NewFromInt(2)).Add(cfg.SlippageRate)
	beOffsetRate := decimal.Max(minOffset, feeOffset)

	isShort := pos.Side == model.SideShort
	roundUpForQuantize := isShort

	// 2. Evaluasi Arah LONG
	if pos.Side == model.SideLong {
		trailActivateDist := pos.ATRAtEntry.Mul(decimal.NewFromFloat(trailActivate))
		trailDistAmt := pos.ATRAtEntry.Mul(decimal.NewFromFloat(trailDist))
		t2TriggerDist := pos.ATRAtEntry.Mul(decimal.NewFromFloat(t2Trigger))
		t2OffsetDist := pos.ATRAtEntry.Mul(decimal.NewFromFloat(t2Offset))
		t1TriggerDist := pos.ATRAtEntry.Mul(decimal.NewFromFloat(t1LongTrigger))

		// Tier 3: Trailing Stop Ratchet untuk Runner (atau Chandelier langsung dari peak saat ChandelierTrailing=true)
		canTrail := cfg.TrailingEnabled && (cfg.ChandelierTrailing || pos.PeakPrice.Sub(pos.EntryPrice).GreaterThanOrEqual(trailActivateDist))
		if cfg.PartialTPEnabled {
			canTrail = canTrail && pos.IsTP1Hit
		}
		if canTrail {
			rawSL := pos.PeakPrice.Sub(trailDistAmt)
			targetSL := quantizePriceSafely(rawSL, pos.TickSize, roundUpForQuantize)
			// Ratchet Guard: SL Long wajib lebih tinggi dari SL saat ini
			if targetSL.GreaterThan(pos.CurrentSLPrice) {
				return ProtectionDecision{
					NewSLPrice:    targetSL,
					NewTier:       Tier3TrailingRatchet,
					ShouldUpdate:  true,
					TriggerReason: "TRAILING_STOP",
				}
			}
		}

		// Tier 2: Runner Profit Lock (+1.80x ATR MFE -> Kunci SL ke Entry + 0.90x ATR)
		if cfg.Tier2ProfitLockEnabled && pos.ProtectionTier < Tier2ProfitLock && currentPrice.Sub(pos.EntryPrice).GreaterThanOrEqual(t2TriggerDist) {
			rawSL := pos.EntryPrice.Add(t2OffsetDist)
			targetSL := quantizePriceSafely(rawSL, pos.TickSize, roundUpForQuantize)
			if targetSL.GreaterThan(pos.CurrentSLPrice) {
				return ProtectionDecision{
					NewSLPrice:    targetSL,
					NewTier:       Tier2ProfitLock,
					ShouldUpdate:  true,
					TriggerReason: "TIER2_PROFIT_LOCK",
				}
			}
		}

		// Tier 1: Rem Dini / Early BE Shield (+0.70x ATR MFE -> Pindahkan SL ke Entry + Fee Buffer)
		if cfg.Tier1BEEnabled && pos.ProtectionTier < Tier1BreakEven && currentPrice.Sub(pos.EntryPrice).GreaterThanOrEqual(t1TriggerDist) {
			rawSL := pos.EntryPrice.Mul(decimal.NewFromInt(1).Add(beOffsetRate))
			targetSL := quantizePriceSafely(rawSL, pos.TickSize, roundUpForQuantize)
			if targetSL.GreaterThan(pos.CurrentSLPrice) {
				return ProtectionDecision{
					NewSLPrice:    targetSL,
					NewTier:       Tier1BreakEven,
					ShouldUpdate:  true,
					TriggerReason: "TIER1_EARLY_BE",
				}
			}
		}

		return ProtectionDecision{ShouldUpdate: false}
	}

	// 3. Evaluasi Arah SHORT
	trailActivateDist := pos.ATRAtEntry.Mul(decimal.NewFromFloat(trailActivate))
	trailDistAmt := pos.ATRAtEntry.Mul(decimal.NewFromFloat(trailDist))
	t2TriggerDist := pos.ATRAtEntry.Mul(decimal.NewFromFloat(t2Trigger))
	t2OffsetDist := pos.ATRAtEntry.Mul(decimal.NewFromFloat(t2Offset))
	t1TriggerDist := pos.ATRAtEntry.Mul(decimal.NewFromFloat(t1ShortTrigger))

	// Tier 3: Trailing Stop Ratchet untuk Runner (atau Chandelier langsung dari peak saat ChandelierTrailing=true)
	canTrail := cfg.TrailingEnabled && (cfg.ChandelierTrailing || pos.EntryPrice.Sub(pos.PeakPrice).GreaterThanOrEqual(trailActivateDist))
	if cfg.PartialTPEnabled {
		canTrail = canTrail && pos.IsTP1Hit
	}
	if canTrail {
		rawSL := pos.PeakPrice.Add(trailDistAmt)
		targetSL := quantizePriceSafely(rawSL, pos.TickSize, roundUpForQuantize)
		// Ratchet Guard: SL Short wajib lebih rendah dari SL saat ini
		if targetSL.LessThan(pos.CurrentSLPrice) {
			return ProtectionDecision{
				NewSLPrice:    targetSL,
				NewTier:       Tier3TrailingRatchet,
				ShouldUpdate:  true,
				TriggerReason: "TRAILING_STOP",
			}
		}
	}

	// Tier 2: Runner Profit Lock (+1.80x ATR MFE -> Kunci SL ke Entry - 0.90x ATR)
	if cfg.Tier2ProfitLockEnabled && pos.ProtectionTier < Tier2ProfitLock && pos.EntryPrice.Sub(currentPrice).GreaterThanOrEqual(t2TriggerDist) {
		rawSL := pos.EntryPrice.Sub(t2OffsetDist)
		targetSL := quantizePriceSafely(rawSL, pos.TickSize, roundUpForQuantize)
		if targetSL.LessThan(pos.CurrentSLPrice) {
			return ProtectionDecision{
				NewSLPrice:    targetSL,
				NewTier:       Tier2ProfitLock,
				ShouldUpdate:  true,
				TriggerReason: "TIER2_PROFIT_LOCK",
			}
		}
	}

	// Tier 1: Rem Dini / Early BE Shield (+0.90x ATR MFE -> Pindahkan SL ke Entry - Fee Buffer)
	if cfg.Tier1BEEnabled && pos.ProtectionTier < Tier1BreakEven && pos.EntryPrice.Sub(currentPrice).GreaterThanOrEqual(t1TriggerDist) {
		rawSL := pos.EntryPrice.Mul(decimal.NewFromInt(1).Sub(beOffsetRate))
		targetSL := quantizePriceSafely(rawSL, pos.TickSize, roundUpForQuantize)
		if targetSL.LessThan(pos.CurrentSLPrice) {
			return ProtectionDecision{
				NewSLPrice:    targetSL,
				NewTier:       Tier1BreakEven,
				ShouldUpdate:  true,
				TriggerReason: "TIER1_EARLY_BE",
			}
		}
	}

	return ProtectionDecision{ShouldUpdate: false}
}

// CalculateBreakEvenSL menghitung harga SL Break-Even saat TP1 tersentuh, lengkap dengan buffer fee / cushion.
func CalculateBreakEvenSL(pos PositionSnapshot, cfg ProtectionConfig) decimal.Decimal {
	minOffset := decimal.NewFromFloat(math.Max(cfg.MinBreakEvenOffsetPct, 0.0010))
	feeOffset := cfg.TakerFeeRate.Mul(decimal.NewFromInt(2)).Add(cfg.SlippageRate)
	beOffsetRate := decimal.Max(minOffset, feeOffset)

	isShort := pos.Side == model.SideShort
	roundUpForQuantize := isShort

	var rawSL decimal.Decimal
	if cfg.RunnerBECushionATR > 0 && pos.ATRAtEntry.GreaterThan(decimal.Zero) {
		cushion := pos.ATRAtEntry.Mul(decimal.NewFromFloat(cfg.RunnerBECushionATR))
		if pos.Side == model.SideLong {
			rawSL = pos.EntryPrice.Sub(cushion)
			if pos.InitialSLPrice.GreaterThan(decimal.Zero) && rawSL.LessThan(pos.InitialSLPrice) {
				rawSL = pos.InitialSLPrice
			}
		} else {
			rawSL = pos.EntryPrice.Add(cushion)
			if pos.InitialSLPrice.GreaterThan(decimal.Zero) && rawSL.GreaterThan(pos.InitialSLPrice) {
				rawSL = pos.InitialSLPrice
			}
		}
	} else {
		if pos.Side == model.SideLong {
			rawSL = pos.EntryPrice.Mul(decimal.NewFromInt(1).Add(beOffsetRate))
		} else {
			rawSL = pos.EntryPrice.Mul(decimal.NewFromInt(1).Sub(beOffsetRate))
		}
	}

	// Defensive Ratchet Guard: Pastikan beSL tidak pernah melompat mundur dibandingkan SL aktif saat ini
	if pos.CurrentSLPrice.GreaterThan(decimal.Zero) {
		if pos.Side == model.SideLong && rawSL.LessThan(pos.CurrentSLPrice) {
			rawSL = pos.CurrentSLPrice
		} else if pos.Side == model.SideShort && rawSL.GreaterThan(pos.CurrentSLPrice) {
			rawSL = pos.CurrentSLPrice
		}
	}

	return quantizePriceSafely(rawSL, pos.TickSize, roundUpForQuantize)
}

func quantizePriceSafely(price, tickSize decimal.Decimal, roundUp bool) decimal.Decimal {
	if tickSize.GreaterThan(decimal.Zero) {
		if qSL, err := model.QuantizePrice(price, tickSize, roundUp); err == nil {
			return qSL
		}
	}
	return price
}

// ShouldTriggerStaleLossExit evaluates whether an open position has been held for at least staleDur
// while still underwater relative to EntryPrice (SSOT across SimBroker, DryRunBroker, BinanceLiveBroker).
func ShouldTriggerStaleLossExit(
	side model.Side,
	entryPrice, currentPrice decimal.Decimal,
	openTime, now time.Time,
	staleDur time.Duration,
) bool {
	if staleDur <= 0 || openTime.IsZero() || now.Sub(openTime) < staleDur {
		return false
	}
	if entryPrice.LessThanOrEqual(decimal.Zero) || currentPrice.LessThanOrEqual(decimal.Zero) {
		return false
	}
	switch side {
	case model.SideLong:
		return currentPrice.LessThan(entryPrice)
	case model.SideShort:
		return currentPrice.GreaterThan(entryPrice)
	default:
		return false
	}
}

// ShouldTriggerMaxHoldingExit evaluates whether an open position has exceeded maxHoldDur
// (SSOT across SimBroker, DryRunBroker, BinanceLiveBroker).
func ShouldTriggerMaxHoldingExit(openTime, now time.Time, maxHoldDur time.Duration) bool {
	if maxHoldDur <= 0 || openTime.IsZero() {
		return false
	}
	return now.Sub(openTime) > maxHoldDur
}

// UpdatePeakAndDrawdownPct updates a running equity HWM and returns the updated peak and
// non-negative drawdown fraction in [0, 1] (SSOT across SimBroker, DryRunBroker, BinanceLiveBroker).
func UpdatePeakAndDrawdownPct(peakEquity, effectiveEquity decimal.Decimal) (decimal.Decimal, float64) {
	newPeak := peakEquity
	if effectiveEquity.GreaterThan(newPeak) {
		newPeak = effectiveEquity
	}
	if newPeak.LessThanOrEqual(decimal.Zero) || effectiveEquity.GreaterThanOrEqual(newPeak) {
		return newPeak, 0.0
	}
	ddF, _ := newPeak.Sub(effectiveEquity).Div(newPeak).Float64()
	if ddF < 0 {
		ddF = 0.0
	} else if ddF > 1.0 {
		ddF = 1.0
	}
	return newPeak, ddF
}

// UTCWeekStartEpochDay returns the Monday 00:00 UTC epoch day index for the ISO week containing t.
func UTCWeekStartEpochDay(t time.Time) int64 {
	u := t.UTC()
	epochDay := u.Unix() / 86400
	offsetFromMonday := int64((int(u.Weekday()) + 6) % 7)
	return epochDay - offsetFromMonday
}

// EvaluateWeeklyDrawdownBreach checks whether effective equity has breached the negative weekly drawdown limit
// (e.g. -0.06 = -6%). A non-negative maxWeeklyDD disables the weekly loss guard cleanly.
func EvaluateWeeklyDrawdownBreach(
	alreadyTripped bool,
	weekStartEquity, effectiveEquity decimal.Decimal,
	maxWeeklyDD float64,
) (breached bool, ddFrac float64) {
	if maxWeeklyDD >= 0 {
		return false, 0.0
	}
	if weekStartEquity.GreaterThan(decimal.Zero) {
		ddFrac, _ = effectiveEquity.Sub(weekStartEquity).Div(weekStartEquity).Float64()
	}
	if alreadyTripped {
		return true, ddFrac
	}
	if weekStartEquity.LessThanOrEqual(decimal.Zero) {
		return false, 0.0
	}
	return ddFrac <= maxWeeklyDD, ddFrac
}

// IsStopLossInsideLiquidation checks whether the protective SL price triggers strictly before the exchange liquidation price.
// Returns (true, 0) when liqPrice <= 0 or slPrice <= 0; otherwise returns positive bufferPct if safe or negative/zero if unsafe.
func IsStopLossInsideLiquidation(side model.Side, slPrice, liqPrice decimal.Decimal) (safe bool, bufferPct float64) {
	if liqPrice.LessThanOrEqual(decimal.Zero) || slPrice.LessThanOrEqual(decimal.Zero) {
		return true, 0.0
	}
	switch side {
	case model.SideLong:
		bufDec := slPrice.Sub(liqPrice).Div(slPrice)
		bufferPct, _ = bufDec.Float64()
		return slPrice.GreaterThan(liqPrice), bufferPct
	case model.SideShort:
		bufDec := liqPrice.Sub(slPrice).Div(slPrice)
		bufferPct, _ = bufDec.Float64()
		return slPrice.LessThan(liqPrice), bufferPct
	default:
		return true, 0.0
	}
}

// IsSLAtOrBeyondBreakEven reports whether slPrice has reached or crossed entryPrice in favor of the position.
func IsSLAtOrBeyondBreakEven(side model.Side, entryPrice, slPrice decimal.Decimal) bool {
	if entryPrice.LessThanOrEqual(decimal.Zero) || slPrice.LessThanOrEqual(decimal.Zero) {
		return false
	}
	if side == model.SideLong {
		return slPrice.GreaterThanOrEqual(entryPrice)
	}
	return slPrice.LessThanOrEqual(entryPrice)
}

// IsPositionAtBreakEven reports whether the position's protection is at or beyond break-even:
// true for explicit BE/Profit-Lock tiers (Tier1/Tier2) or when current SL has reached/crossed entryPrice.
// Notably, Tier3TrailingRatchet while SL is still on the loss side of entry returns false ([TRAIL] amber, not [TRAIL+] green).
func IsPositionAtBreakEven(side model.Side, tier ProtectionTier, entryPrice, slPrice decimal.Decimal) bool {
	if tier == Tier1BreakEven || tier == Tier2ProfitLock {
		return true
	}
	return IsSLAtOrBeyondBreakEven(side, entryPrice, slPrice)
}
