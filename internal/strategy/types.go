package strategy

import (
	"math"
	"strings"
	"time"

	"github.com/shopspring/decimal"
	"trml/internal/config"
)

const (
	// StrategyIDSLV2CTA4hLong identifies Sleeve 1: 4h Long CTA Trend Following on $100M+ liquid pairs.
	StrategyIDSLV2CTA4hLong = "SLV2_CTA4H_L_100M"
	// StrategyIDSLV3Trend2hShort identifies Sleeve 2: 2h Short Trend Following on $25M+ liquid pairs.
	StrategyIDSLV3Trend2hShort = "SLV3_TREND2H_S"
	// StrategyIDSLV4Carry4hLong identifies Sleeve 3: 4h Long Negative-Carry Short-Squeeze Breakout.
	StrategyIDSLV4Carry4hLong = "SLV4_CARRY4H_L"
	// StrategyIDSLV5Pullback1hShort identifies Sleeve 4: 1h Short Mature-Downtrend EMA20 Pullback Standby.
	StrategyIDSLV5Pullback1hShort = "SLV5_PULLBACK1H_S"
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

// IsSLV4Strategy reports whether id belongs to Sleeve 3 (4h Carry Long).
func IsSLV4Strategy(id string) bool {
	return strings.ToUpper(strings.TrimSpace(id)) == StrategyIDSLV4Carry4hLong
}

// IsSLV5Strategy reports whether id belongs to Sleeve 4 (1h Pullback Short Standby).
func IsSLV5Strategy(id string) bool {
	return strings.ToUpper(strings.TrimSpace(id)) == StrategyIDSLV5Pullback1hShort
}

// IsBaseDuoStrategy reports whether id belongs to core always-on sleeves (SLV2, SLV3, SLV4).
func IsBaseDuoStrategy(id string) bool {
	return IsSLV2Strategy(id) || IsSLV3Strategy(id) || IsSLV4Strategy(id)
}

// IsDuoStrategy reports whether id belongs to any active D1_DUO / SLV4 / SLV5 sleeve.
func IsDuoStrategy(id string) bool {
	return IsBaseDuoStrategy(id) || IsSLV5Strategy(id)
}

// NormalizeStrategyID canonicalizes empty strategy identifiers without attributing to deleted legacy strategies.
func NormalizeStrategyID(id string) string {
	trimmed := strings.TrimSpace(id)
	if trimmed == "" {
		return StrategyIDUnknown
	}
	return trimmed
}

// DuoSleeveConfig defines parameters for one directional sleeve of D1_DUO_PURE.
type DuoSleeveConfig struct {
	Enabled             bool
	TopN                int
	MinVolume24hUSDT    float64
	MinER20             float64
	EMAFast             int
	EMASlow             int
	EMATrend            int
	BlockBTC4hBear      bool
	SLATRMultiplier     float64
	MinSLDistancePct    decimal.Decimal
	MaxSLDistancePct    float64
	TrailingEnabled     bool
	ChandelierTrailing  bool
	TrailingActivateATR float64
	TrailingDistanceATR float64
	MaxHoldingDuration  time.Duration
	LimitTTL            time.Duration
	CooldownMinutes     int
	ReentryExtremeBars  int
	EntryOrderType      string
	MaxLongFundingRate  float64
	MinShortFundingRate float64
	HighLookback        int
	MinRVOL20           float64
	RiskScale           float64
	StandbyMaxBaseSlots int
	StandbyMinIdle      time.Duration
	StandbyMaxOwnSlots  int
	MaxOwnSlots         int
}

// StoplossGuardConfig mirrors Freqtrade StoplossGuard rolling lock parameters.
type StoplossGuardConfig struct {
	TradeLimit   int
	Lookback     time.Duration
	StopDuration time.Duration
}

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
	SLV4                        DuoSleeveConfig
	SLV5                        DuoSleeveConfig
	StoplossGuard               StoplossGuardConfig
	Sizing                      SizingConfig
}

// FromAppConfig converts config.Config into a lean D1_DUO_PURE EvaluatorConfig.
func FromAppConfig(cfg config.Config) EvaluatorConfig {
	mapSleeve := func(s config.DuoSleeveConfig) DuoSleeveConfig {
		return DuoSleeveConfig{
			Enabled:             s.Enabled,
			TopN:                s.TopN,
			MinVolume24hUSDT:    s.MinVolume24hUSDT,
			MinER20:             s.MinER20,
			EMAFast:             s.EMAFast,
			EMASlow:             s.EMASlow,
			EMATrend:            s.EMATrend,
			BlockBTC4hBear:      s.BlockBTC4hBear,
			SLATRMultiplier:     s.SLATRMultiplier,
			MinSLDistancePct:    s.MinSLDistancePct,
			MaxSLDistancePct:    s.MaxSLDistancePct,
			TrailingEnabled:     s.TrailingEnabled,
			ChandelierTrailing:  s.ChandelierTrailing,
			TrailingActivateATR: s.TrailingActivateATR,
			TrailingDistanceATR: s.TrailingDistanceATR,
			MaxHoldingDuration:  s.MaxHoldingDuration,
			LimitTTL:            s.LimitTTL,
			CooldownMinutes:     s.CooldownMinutes,
			ReentryExtremeBars:  s.ReentryExtremeBars,
			EntryOrderType:      s.EntryOrderType,
			MaxLongFundingRate:  s.MaxLongFundingRate,
			MinShortFundingRate: s.MinShortFundingRate,
			HighLookback:        s.HighLookback,
			MinRVOL20:           s.MinRVOL20,
			RiskScale:           s.RiskScale,
			StandbyMaxBaseSlots: s.StandbyMaxBaseSlots,
			StandbyMinIdle:      s.StandbyMinIdle,
			StandbyMaxOwnSlots:  s.StandbyMaxOwnSlots,
			MaxOwnSlots:         s.MaxOwnSlots,
		}
	}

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
		SLV2:                        mapSleeve(cfg.Duo.SLV2),
		SLV3:                        mapSleeve(cfg.Duo.SLV3),
		SLV4:                        mapSleeve(cfg.Duo.SLV4),
		SLV5:                        mapSleeve(cfg.Duo.SLV5),
		StoplossGuard: StoplossGuardConfig{
			TradeLimit:   cfg.Duo.StoplossGuard.TradeLimit,
			Lookback:     cfg.Duo.StoplossGuard.Lookback,
			StopDuration: cfg.Duo.StoplossGuard.StopDuration,
		},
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
