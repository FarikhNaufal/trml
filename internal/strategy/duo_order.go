package strategy

import (
	"strings"

	"github.com/shopspring/decimal"
	"trml/internal/broker/protection"
	"trml/internal/config"
	"trml/internal/model"
)

// BuildDuoOrderIntent constructs a friction-aware OrderIntent enforcing sleeve entry mode (Market for SLV2/SLV4,
// Limit@Close for SLV3), SL floor, MaxSLDistancePct <= 8%, and Chandelier effective ATR.
func BuildDuoOrderIntent(
	cand DuoCandidate,
	snap model.MarketSnapshot,
	effectiveEquity, availBal decimal.Decimal,
	cfg EvaluatorConfig,
) (model.OrderIntent, bool, string) {
	intent, ok, reason, _ := BuildDuoOrderIntentDetailed(cand, snap, effectiveEquity, availBal, cfg)
	return intent, ok, reason
}

// resolveDuoOrderSizingParams resolves sleeve sizing configuration, entry type, initial raw entry price,
// SL ATR multiplier, and max SL distance cap for a registered DuoCandidate strategy ID.
// Unknown or empty strategy IDs fail closed (ok=false) rather than silently inheriting another sleeve's sizing rules.
func resolveDuoOrderSizingParams(cand DuoCandidate, snap model.MarketSnapshot, cfg EvaluatorConfig) (slv DuoSleeveConfig, entryType string, rawEntry, slMult, maxSL float64, ok bool) {
	spec, found := LookupSleeveSpec(cand.StrategyID)
	if !found {
		return DuoSleeveConfig{}, "", 0, 0, 0, false
	}
	slv = spec.Config(cfg)
	defaultEntryType := "LIMIT"
	if spec.DefaultEntryOrderType != "" {
		defaultEntryType = spec.DefaultEntryOrderType
	}

	entryType = strings.ToUpper(strings.TrimSpace(slv.EntryOrderType))
	if entryType == "" {
		entryType = defaultEntryType
	}

	if entryType == "MARKET" {
		if cand.Side == model.SideLong {
			rawEntry = snap.BestAsk
		} else {
			rawEntry = snap.BestBid
		}
	} else {
		rawEntry = cand.Close
		// Anchor LIMIT entries passively on the maker side of BBO when live/sim quotes exist so GTX never immediately crosses.
		if cand.Side == model.SideLong {
			if isFinitePositive(snap.BestBid) && (!isFinitePositive(rawEntry) || snap.BestBid < rawEntry) {
				rawEntry = snap.BestBid
			}
		} else {
			if isFinitePositive(snap.BestAsk) && (!isFinitePositive(rawEntry) || snap.BestAsk > rawEntry) {
				rawEntry = snap.BestAsk
			}
		}
	}

	slMult = slv.SLATRMultiplier
	if cand.SLATRMultiplierOverride > 0 {
		slMult = cand.SLATRMultiplierOverride
	}
	if slMult <= 0 {
		slMult = 2.8
	}
	maxSL = slv.MaxSLDistancePct
	if maxSL <= 0 {
		maxSL = 0.08
	}
	return slv, entryType, rawEntry, slMult, maxSL, true
}

// EstimateDuoPreSizingSL computes pre-sizing entry, quantized SL price, relative SL distance fraction,
// and configured max SL cap for audit diagnostics when sizing or SL guards reject a signal candidate.
func EstimateDuoPreSizingSL(cand DuoCandidate, snap model.MarketSnapshot, cfg EvaluatorConfig) (rawEntry, slPrice, slDistPct, maxSLPct float64, ok bool) {
	if !isFinitePositive(cand.ATR14) {
		return 0, 0, 0, 0, false
	}
	slv, _, rawEntryVal, slMult, maxSL, okParams := resolveDuoOrderSizingParams(cand, snap, cfg)
	if !okParams || !isFinitePositive(rawEntryVal) || !isFinitePositive(slMult) {
		return 0, 0, 0, 0, false
	}

	entryDec := decimal.NewFromFloat(rawEntryVal)
	if qEntry, err := model.QuantizePrice(entryDec, snap.Filter.TickSize, cand.Side == model.SideShort); err == nil && qEntry.GreaterThan(decimal.Zero) {
		entryDec = qEntry
	}

	slDist := decimal.NewFromFloat(cand.ATR14).Mul(decimal.NewFromFloat(slMult))
	if slv.MinSLDistancePct.GreaterThan(decimal.Zero) {
		minSLDist := entryDec.Mul(slv.MinSLDistancePct)
		if slDist.LessThan(minSLDist) {
			slDist = minSLDist
		}
	}

	var slTarget decimal.Decimal
	if cand.Side == model.SideLong {
		slTarget = entryDec.Sub(slDist)
	} else {
		slTarget = entryDec.Add(slDist)
	}
	slDec := slTarget
	if qSL, err := model.QuantizePrice(slTarget, snap.Filter.TickSize, cand.Side == model.SideShort); err == nil && qSL.GreaterThan(decimal.Zero) {
		slDec = qSL
	}

	entryF, _ := entryDec.Float64()
	slF, _ := slDec.Float64()
	if !isFinitePositive(entryF) || slDec.LessThanOrEqual(decimal.Zero) {
		return 0, 0, 0, 0, false
	}
	distF, _ := entryDec.Sub(slDec).Abs().Div(entryDec).Float64()
	if !isFinitePositive(distF) {
		return 0, 0, 0, 0, false
	}
	return entryF, slF, distF, maxSL, true
}

// BuildDuoOrderIntentDetailed also returns the granular sub-reason when sizing or SL guards reject an order intent.
func BuildDuoOrderIntentDetailed(
	cand DuoCandidate,
	snap model.MarketSnapshot,
	effectiveEquity, availBal decimal.Decimal,
	cfg EvaluatorConfig,
) (model.OrderIntent, bool, string, string) {
	if !cand.Approved {
		return model.OrderIntent{}, false, cand.Reason, cand.SubReason
	}

	slv, entryType, rawEntry, slMult, maxSL, okParams := resolveDuoOrderSizingParams(cand, snap, cfg)
	if !okParams {
		return model.OrderIntent{}, false, "UNKNOWN_STRATEGY_ID", NormalizeStrategyID(cand.StrategyID)
	}

	riskPct := applyPortfolioDDThrottleAndCap(cfg.Sizing.RiskPerTradePct, snap, cfg)
	if slv.RiskScale > 0 && slv.RiskScale != 1.0 {
		riskPct = riskPct.Mul(decimal.NewFromFloat(slv.RiskScale))
		if isFinitePositive(cfg.MaxEffectiveRiskPerTradePct) {
			maxEff := decimal.NewFromFloat(cfg.MaxEffectiveRiskPerTradePct)
			if riskPct.GreaterThan(maxEff) {
				riskPct = maxEff
			}
		}
	}

	sizingCfg := SizingConfig{
		RiskPerTradePct:                riskPct,
		MaxSlotMarginFraction:          cfg.Sizing.MaxSlotMarginFraction,
		AvailableBalanceBufferFraction: cfg.Sizing.AvailableBalanceBufferFraction,
		AccountLeverage:                cfg.Sizing.AccountLeverage,
		SLMultiplier:                   slMult,
		TPMultiplier:                   0,
		MinSLDistancePct:               slv.MinSLDistancePct,
		MaxSLDistancePct:               maxSL,
		MakerFeeRate:                   cfg.Sizing.MakerFeeRate,
		TakerFeeRate:                   cfg.Sizing.TakerFeeRate,
		SlippageRate:                   cfg.Sizing.SlippageRate,
		EntryOrderType:                 entryType,
		DisableTakeProfit:              true,
	}

	intent, ok, sizingSubReason := BuildSafeDecimalOrderIntentWithReason(snap, effectiveEquity, availBal, cand.Side, rawEntry, cand.ATR14, sizingCfg)
	if !ok {
		return model.OrderIntent{}, false, "SIZING_OR_SL_GUARD_FAILED", sizingSubReason
	}
	intent.StrategyID = NormalizeStrategyID(cand.StrategyID)
	intent.EntryOrderType = entryType
	intent.SubReason = cand.SubReason
	fr := cand.FundingRate
	if fr == 0 {
		fr = snap.FundingRate
	}
	intent.EntryFundingRate = fr
	if entryType == "LIMIT" && slv.LimitTTL > 0 {
		intent.LimitTTL = slv.LimitTTL
	}
	return intent, true, "SIGNAL_APPROVED", cand.SubReason
}

// BuildDuoExitProfiles constructs per-sleeve Chandelier exit profiles for ALL registered sleeves regardless of Enabled,
// so pausing new entries on a sleeve preserves Chandelier protection and MaxHoldingDuration on existing open positions across restarts.
func BuildDuoExitProfiles(cfg *config.Config) map[string]protection.StrategyExitProfile {
	if cfg == nil {
		return nil
	}
	makeProfile := func(s config.DuoSleeveConfig) protection.StrategyExitProfile {
		return protection.StrategyExitProfile{
			HasOverride:            true,
			PartialTPEnabled:       false,
			Tier1BEEnabled:         false,
			Tier2ProfitLockEnabled: false,
			TrailingEnabled:        s.TrailingEnabled,
			ChandelierTrailing:     s.ChandelierTrailing,
			TrailingActivateATR:    s.TrailingActivateATR,
			TrailingDistanceATR:    s.TrailingDistanceATR,
			StaleLossExitDuration:  0,
			MaxHoldingDuration:     s.MaxHoldingDuration,
		}
	}
	specs := AllSleeveSpecs()
	profiles := make(map[string]protection.StrategyExitProfile, len(specs))
	for _, spec := range specs {
		profiles[spec.ID] = makeProfile(spec.AppConfig(cfg))
	}
	return profiles
}
