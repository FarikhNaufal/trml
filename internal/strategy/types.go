package strategy

import (
	"math"
	"strings"
	"time"

	"trml/internal/config"
)

const (
	// StrategyIDSLV2CTA4hLong identifies Sleeve 1: 4h Long CTA Trend Following on $100M+ liquid pairs.
	StrategyIDSLV2CTA4hLong = "SLV2_CTA4H_L_100M"
	// StrategyIDSLV3Trend2hShort identifies Sleeve 2: 2h Short Trend Following on $25M+ liquid pairs.
	StrategyIDSLV3Trend2hShort = "SLV3_TREND2H_S"
	// StrategyIDSLV6H8TrendLong identifies Companion Sleeve: 8h Long Slow-Trend Breakout Companion.
	StrategyIDSLV6H8TrendLong = "SLV6_H8TREND_L"
	// StrategyIDSLV7Idio8hShort identifies Companion Sleeve: 8h Short Idiosyncratic ALT/BTC Breakdown Companion.
	StrategyIDSLV7Idio8hShort = "SLV7_IDIO8H_S"
	// StrategyIDUnknown is used when historical/orphan records lack a recorded strategy identifier.
	StrategyIDUnknown = "UNKNOWN"
)

// IsSLV2Strategy reports whether id belongs to Sleeve 1 (4h Long).
func IsSLV2Strategy(id string) bool {
	return strings.ToUpper(strings.TrimSpace(id)) == StrategyIDSLV2CTA4hLong
}

// IsSLV3Strategy reports whether id belongs to Sleeve 2 (2h Short).
func IsSLV3Strategy(id string) bool {
	return strings.ToUpper(strings.TrimSpace(id)) == StrategyIDSLV3Trend2hShort
}

// IsSLV6Strategy reports whether id belongs to Companion Sleeve (8h Long Slow-Trend Breakout).
func IsSLV6Strategy(id string) bool {
	return strings.ToUpper(strings.TrimSpace(id)) == StrategyIDSLV6H8TrendLong
}

// IsSLV7Strategy reports whether id belongs to Companion Sleeve (8h Short Idiosyncratic ALT/BTC Breakdown).
func IsSLV7Strategy(id string) bool {
	return strings.ToUpper(strings.TrimSpace(id)) == StrategyIDSLV7Idio8hShort
}

// IsBaseDuoStrategy reports whether id belongs to core always-on sleeves (SLV2, SLV3).
func IsBaseDuoStrategy(id string) bool {
	spec, ok := LookupSleeveSpec(id)
	return ok && !spec.IsCompanion
}

// IsDuoStrategy reports whether id belongs to any active D1_DUO sleeve.
func IsDuoStrategy(id string) bool {
	_, ok := LookupSleeveSpec(id)
	return ok
}

// NormalizeStrategyID canonicalizes empty strategy identifiers without attributing to deleted legacy strategies.
func NormalizeStrategyID(id string) string {
	trimmed := strings.TrimSpace(id)
	if trimmed == "" {
		return StrategyIDUnknown
	}
	return trimmed
}

// DuoSleeveConfig aliases config.DuoSleeveConfig as the single source of truth for sleeve parameters.
type DuoSleeveConfig = config.DuoSleeveConfig

// StoplossGuardConfig aliases config.StoplossGuardConfig as the single source of truth for StoplossGuard parameters.
type StoplossGuardConfig = config.StoplossGuardConfig

// EvaluatorConfig holds the minimal D1_DUO_PURE evaluation, freshness, sizing, and protection settings.
type EvaluatorConfig struct {
	CandleDuration              time.Duration
	MaxBookStaleness            time.Duration
	MaxMarkStaleness            time.Duration
	MaxDataStaleness            time.Duration
	MaxSpreadPct                float64
	MaxSlots                    int
	MaxDirectionalSlots         int
	MaxEntriesPerCycle          int
	MaxDailyDrawdownPct         float64
	MaxWeeklyDrawdownPct        float64
	DDThrottleThresholdPct      float64
	DDThrottleRiskMult          float64
	DDThrottleTier2ThresholdPct float64
	DDThrottleTier2RiskMult     float64
	MaxEffectiveRiskPerTradePct float64
	MinListingAgeDays           int
	SLV2                        DuoSleeveConfig
	SLV3                        DuoSleeveConfig
	SLV6                        DuoSleeveConfig
	SLV7                        DuoSleeveConfig
	StoplossGuard               StoplossGuardConfig
	Sizing                      SizingConfig
}

// FromAppConfig converts config.Config into a lean D1_DUO_PURE EvaluatorConfig.
func FromAppConfig(cfg config.Config) EvaluatorConfig {
	return EvaluatorConfig{
		CandleDuration:              cfg.CandleDuration,
		MaxBookStaleness:            cfg.MaxBookStaleness,
		MaxMarkStaleness:            cfg.MaxMarkStaleness,
		MaxDataStaleness:            cfg.MaxDataStaleness,
		MaxSpreadPct:                cfg.MaxSpreadPct,
		MaxSlots:                    cfg.MaxSlots,
		MaxDirectionalSlots:         cfg.MaxDirectionalSlots,
		MaxEntriesPerCycle:          cfg.MaxEntriesPerCycle,
		MaxDailyDrawdownPct:         cfg.MaxDailyDrawdown,
		MaxWeeklyDrawdownPct:        cfg.MaxWeeklyDrawdown,
		DDThrottleThresholdPct:      cfg.DDThrottleThresholdPct,
		DDThrottleRiskMult:          cfg.DDThrottleRiskMult,
		DDThrottleTier2ThresholdPct: cfg.DDThrottleTier2ThresholdPct,
		DDThrottleTier2RiskMult:     cfg.DDThrottleTier2RiskMult,
		MaxEffectiveRiskPerTradePct: cfg.MaxEffectiveRiskPerTradePct,
		MinListingAgeDays:           cfg.Duo.MinListingAgeDays,
		SLV2:                        cfg.Duo.SLV2,
		SLV3:                        cfg.Duo.SLV3,
		SLV6:                        cfg.Duo.SLV6,
		SLV7:                        cfg.Duo.SLV7,
		StoplossGuard:               cfg.Duo.StoplossGuard,
		Sizing: SizingConfig{
			RiskPerTradePct:                cfg.RiskPerTradePct,
			MaxSlotMarginFraction:          cfg.MaxSlotMarginFrac,
			AccountLeverage:                cfg.Leverage,
			SLMultiplier:                   cfg.SLATRMultiplier,
			TPMultiplier:                   cfg.TPATRMultiplier,
			MinSLDistancePct:               cfg.MinSLDistancePct,
			MaxSLDistancePct:               cfg.MaxSLDistancePct,
			MakerFeeRate:                   cfg.MakerFeeRate,
			TakerFeeRate:                   cfg.TakerFeeRate,
			SlippageRate:                   cfg.SlippageRate,
			AvailableBalanceBufferFraction: cfg.MaxMarginAvailFrac,
			EntryOrderType:                 cfg.EntryOrderType,
			DisableTakeProfit:              cfg.TPATRMultiplier <= 0,
		},
	}
}

func isFiniteFloat(v float64) bool {
	return !math.IsNaN(v) && !math.IsInf(v, 0)
}

func isFinitePositive(v float64) bool {
	return isFiniteFloat(v) && v > 0
}
