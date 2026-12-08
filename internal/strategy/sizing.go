package strategy

import (
	"strings"

	"github.com/shopspring/decimal"
	"trml/internal/model"
)

// SizingConfig configures friction-aware R-based position sizing, leverage liquidation guards,
// and hard SL distance caps.
type SizingConfig struct {
	RiskPerTradePct                decimal.Decimal
	MaxSlotMarginFraction          decimal.Decimal
	AccountLeverage                float64
	SLMultiplier                   float64
	TPMultiplier                   float64
	MinSLDistancePct               decimal.Decimal
	MaxSLDistancePct               float64
	MakerFeeRate                   decimal.Decimal
	TakerFeeRate                   decimal.Decimal
	SlippageRate                   decimal.Decimal
	AvailableBalanceBufferFraction decimal.Decimal
	EntryOrderType                 string
	DisableTakeProfit              bool
}

// BuildSafeDecimalOrderIntent computes exact, quantized order size accounting for maker/taker fees,
// slippage, slot margin cap, leverage liquidation guard, and MaxSLDistancePct cap.
func BuildSafeDecimalOrderIntent(
	snap model.MarketSnapshot,
	effectiveEquity, availableBalance decimal.Decimal,
	side model.Side,
	rawEntry float64,
	atr14 float64,
	cfg SizingConfig,
) (model.OrderIntent, bool) {
	intent, ok, _ := BuildSafeDecimalOrderIntentWithReason(snap, effectiveEquity, availableBalance, side, rawEntry, atr14, cfg)
	return intent, ok
}

// BuildSafeDecimalOrderIntentWithReason computes exact, quantized order size and returns a granular
// sub-reason code whenever sizing or SL safety guards reject the order intent.
func BuildSafeDecimalOrderIntentWithReason(
	snap model.MarketSnapshot,
	effectiveEquity, availableBalance decimal.Decimal,
	side model.Side,
	rawEntry float64,
	atr14 float64,
	cfg SizingConfig,
) (model.OrderIntent, bool, string) {
	if effectiveEquity.LessThanOrEqual(decimal.Zero) || availableBalance.LessThanOrEqual(decimal.Zero) ||
		cfg.RiskPerTradePct.LessThanOrEqual(decimal.Zero) || cfg.MaxSlotMarginFraction.LessThanOrEqual(decimal.Zero) {
		return model.OrderIntent{}, false, "INVALID_ACCOUNT_STATE"
	}

	slMult := cfg.SLMultiplier
	if !isFinitePositive(rawEntry) || !isFinitePositive(atr14) || !isFinitePositive(slMult) ||
		(!cfg.DisableTakeProfit && !isFinitePositive(cfg.TPMultiplier)) || !isFinitePositive(cfg.AccountLeverage) {
		return model.OrderIntent{}, false, "INVALID_PRICE_OR_ATR"
	}

	entryPrice, err := model.QuantizePrice(decimal.NewFromFloat(rawEntry), snap.Filter.TickSize, side == model.SideShort)
	if err != nil {
		return model.OrderIntent{}, false, "PRICE_QUANTIZE_FAILED"
	}

	atrDec := decimal.NewFromFloat(atr14)
	slDist := atrDec.Mul(decimal.NewFromFloat(slMult))

	if cfg.MinSLDistancePct.GreaterThan(decimal.Zero) {
		minSLDist := entryPrice.Mul(cfg.MinSLDistancePct)
		if slDist.LessThan(minSLDist) {
			slDist = minSLDist
		}
	}

	var tpDist decimal.Decimal
	if !cfg.DisableTakeProfit {
		tpDist = atrDec.Mul(decimal.NewFromFloat(cfg.TPMultiplier))
		if slMult > 0 && cfg.TPMultiplier > 0 {
			minTPDist := slDist.Mul(decimal.NewFromFloat(cfg.TPMultiplier / slMult))
			if tpDist.LessThan(minTPDist) {
				tpDist = minTPDist
			}
		}
	}

	var slPrice, tpPrice decimal.Decimal
	if side == model.SideLong {
		slPrice, err = model.QuantizePrice(entryPrice.Sub(slDist), snap.Filter.TickSize, false)
		if err != nil {
			return model.OrderIntent{}, false, "SL_QUANTIZE_FAILED"
		}
		if !cfg.DisableTakeProfit {
			tpPrice, err = model.QuantizePrice(entryPrice.Add(tpDist), snap.Filter.TickSize, true)
			if err != nil {
				return model.OrderIntent{}, false, "TP_QUANTIZE_FAILED"
			}
		}
	} else {
		slPrice, err = model.QuantizePrice(entryPrice.Add(slDist), snap.Filter.TickSize, true)
		if err != nil {
			return model.OrderIntent{}, false, "SL_QUANTIZE_FAILED"
		}
		if !cfg.DisableTakeProfit {
			tpPrice, err = model.QuantizePrice(entryPrice.Sub(tpDist), snap.Filter.TickSize, false)
			if err != nil {
				return model.OrderIntent{}, false, "TP_QUANTIZE_FAILED"
			}
		}
	}

	if side == model.SideLong {
		if slPrice.GreaterThanOrEqual(entryPrice) {
			return model.OrderIntent{}, false, "SL_CROSSES_ENTRY"
		}
		if !cfg.DisableTakeProfit && tpPrice.LessThanOrEqual(entryPrice) {
			return model.OrderIntent{}, false, "TP_CROSSES_ENTRY"
		}
	} else {
		if slPrice.LessThanOrEqual(entryPrice) {
			return model.OrderIntent{}, false, "SL_CROSSES_ENTRY"
		}
		if !cfg.DisableTakeProfit && tpPrice.GreaterThanOrEqual(entryPrice) {
			return model.OrderIntent{}, false, "TP_CROSSES_ENTRY"
		}
	}

	actualSLDist := entryPrice.Sub(slPrice).Abs()
	slFrac := actualSLDist.Div(entryPrice)

	// Hard portfolio SL distance guard (e.g. SL <= 8% for D1_DUO_PURE).
	if cfg.MaxSLDistancePct > 0 && slFrac.GreaterThan(decimal.NewFromFloat(cfg.MaxSLDistancePct)) {
		return model.OrderIntent{}, false, "SL_DISTANCE_CAP_EXCEEDED"
	}

	// Liquidation distance safety guard: SL distance must never exceed 80% of 1/Leverage.
	maxSafeSLPct := decimal.NewFromFloat(0.80 / cfg.AccountLeverage)
	if slFrac.GreaterThan(maxSafeSLPct) {
		return model.OrderIntent{}, false, "LEVERAGE_SAFE_SL_GUARD"
	}

	// Effective ATR preserves floor-adjusted SL distance so Chandelier (2.8 * effATR) stays aligned.
	effATR := atrDec
	floorATR := actualSLDist.Div(decimal.NewFromFloat(slMult))
	if floorATR.GreaterThan(effATR) {
		effATR = floorATR
	}

	isMarket := strings.EqualFold(cfg.EntryOrderType, "MARKET")
	var totalFrictionRate decimal.Decimal
	if isMarket {
		totalFrictionRate = cfg.TakerFeeRate.Mul(decimal.NewFromInt(2)).Add(cfg.SlippageRate.Mul(decimal.NewFromInt(2)))
	} else {
		totalFrictionRate = cfg.MakerFeeRate.Add(cfg.TakerFeeRate).Add(cfg.SlippageRate)
	}
	frictionPerUnit := entryPrice.Mul(totalFrictionRate)
	effectiveLossPerUnit := actualSLDist.Add(frictionPerUnit)
	if effectiveLossPerUnit.LessThanOrEqual(decimal.Zero) {
		return model.OrderIntent{}, false, "EFFECTIVE_LOSS_NON_POSITIVE"
	}

	riskCapitalUSDT := effectiveEquity.Mul(cfg.RiskPerTradePct)
	qtyByRisk := riskCapitalUSDT.Div(effectiveLossPerUnit)

	maxMarginByEquity := effectiveEquity.Mul(cfg.MaxSlotMarginFraction)
	bufferFrac := cfg.AvailableBalanceBufferFraction
	if bufferFrac.LessThanOrEqual(decimal.Zero) {
		bufferFrac = decimal.NewFromFloat(0.90)
	}
	maxMarginByAvail := availableBalance.Mul(bufferFrac)
	allowedMargin := decimal.Min(maxMarginByEquity, maxMarginByAvail)
	maxNotional := allowedMargin.Mul(decimal.NewFromFloat(cfg.AccountLeverage))
	qtyByMargin := maxNotional.Div(entryPrice)

	marginBound := qtyByMargin.LessThan(qtyByRisk)
	rawQty := decimal.Min(qtyByRisk, qtyByMargin)
	if effMaxQty := snap.Filter.EffectiveMaxQty(isMarket); effMaxQty.GreaterThan(decimal.Zero) && rawQty.GreaterThan(effMaxQty) {
		rawQty = effMaxQty
	}
	effStep := snap.Filter.EffectiveStepSize(isMarket)
	finalQty, err := model.QuantizeQtyFloor(rawQty, effStep)
	if err != nil {
		return model.OrderIntent{}, false, "QTY_QUANTIZE_FAILED"
	}

	effMinQty := snap.Filter.EffectiveMinQty(isMarket)
	notional := finalQty.Mul(entryPrice)
	if finalQty.LessThan(effMinQty) {
		if marginBound {
			return model.OrderIntent{}, false, "MARGIN_CAP_BELOW_MIN_QTY"
		}
		return model.OrderIntent{}, false, "MIN_QTY"
	}
	if notional.LessThan(snap.Filter.MinNotional) {
		if marginBound {
			return model.OrderIntent{}, false, "MARGIN_CAP_BELOW_MIN_NOTIONAL"
		}
		return model.OrderIntent{}, false, "MIN_NOTIONAL"
	}

	return model.OrderIntent{
		ClientOrderID: model.GenerateDeterministicClientOrderID(snap.Symbol, side, snap.Now),
		Symbol:        snap.Symbol,
		Side:          side,
		Qty:           finalQty,
		LimitPrice:    entryPrice,
		SLPrice:       slPrice,
		TPPrice:       tpPrice,
		ATRAtEntry:    effATR,
		CreatedAt:     snap.Now,
	}, true, "OK"
}
