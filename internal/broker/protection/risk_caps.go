package protection

import (
	"fmt"
	"math"
	"strings"

	"github.com/shopspring/decimal"
	"trml/internal/model"
)

// Immutable code ceilings for Stage 4 single-door risk controls.
// Environment/config values may only tighten these limits, never loosen or disable them.
const (
	HardCeilingDirectionalHeatPct      = 0.03  // 3.0% equity per direction (LONG or SHORT)
	HardCeilingTotalHeatPct            = 0.04  // 4.0% equity across all open + pending orders
	HardCeilingGrossNotionalEquityMult = 4.0   // 4.0x effective equity total gross notional (open + pending + incoming)
	HardCeilingSingleOrderNotionalMult = 1.5   // 1.5x effective equity max notional per single entry order
	HardCeilingMaxOrdersPerDay         = 15    // 15 new entry orders per UTC day
	HardCeilingMaxPeakDrawdownPct      = -0.25 // -25% peak drawdown latches kill-switch
	DefaultMissingSLRiskFrac           = 0.10  // fail-closed 10% risk assumption if an open position lacks a valid SL
)

// HardRiskCaps configures single-door portfolio heat, notional, and daily order count caps.
// Zero, negative, non-finite, or over-ceiling values are clamped strictly to the immutable code ceilings.
type HardRiskCaps struct {
	MaxDirectionalHeatPct      float64
	MaxTotalHeatPct            float64
	MaxGrossNotionalMult       float64
	MaxSingleOrderNotionalMult float64
	MaxOrdersPerDay            int
}

// DefaultHardRiskCaps returns the immutable hard risk ceilings.
func DefaultHardRiskCaps() HardRiskCaps {
	return HardRiskCaps{
		MaxDirectionalHeatPct:      HardCeilingDirectionalHeatPct,
		MaxTotalHeatPct:            HardCeilingTotalHeatPct,
		MaxGrossNotionalMult:       HardCeilingGrossNotionalEquityMult,
		MaxSingleOrderNotionalMult: HardCeilingSingleOrderNotionalMult,
		MaxOrdersPerDay:            HardCeilingMaxOrdersPerDay,
	}
}

// NormalizeHardRiskCaps clamps every field to its immutable code ceiling and preserves internal consistency.
func NormalizeHardRiskCaps(in HardRiskCaps) HardRiskCaps {
	out := in
	if math.IsNaN(out.MaxDirectionalHeatPct) || math.IsInf(out.MaxDirectionalHeatPct, 0) ||
		out.MaxDirectionalHeatPct <= 0 || out.MaxDirectionalHeatPct > HardCeilingDirectionalHeatPct {
		out.MaxDirectionalHeatPct = HardCeilingDirectionalHeatPct
	}
	if math.IsNaN(out.MaxTotalHeatPct) || math.IsInf(out.MaxTotalHeatPct, 0) ||
		out.MaxTotalHeatPct <= 0 || out.MaxTotalHeatPct > HardCeilingTotalHeatPct {
		out.MaxTotalHeatPct = HardCeilingTotalHeatPct
	}
	if out.MaxDirectionalHeatPct > out.MaxTotalHeatPct {
		out.MaxDirectionalHeatPct = out.MaxTotalHeatPct
	}
	if math.IsNaN(out.MaxGrossNotionalMult) || math.IsInf(out.MaxGrossNotionalMult, 0) ||
		out.MaxGrossNotionalMult <= 0 || out.MaxGrossNotionalMult > HardCeilingGrossNotionalEquityMult {
		out.MaxGrossNotionalMult = HardCeilingGrossNotionalEquityMult
	}
	if math.IsNaN(out.MaxSingleOrderNotionalMult) || math.IsInf(out.MaxSingleOrderNotionalMult, 0) ||
		out.MaxSingleOrderNotionalMult <= 0 || out.MaxSingleOrderNotionalMult > HardCeilingSingleOrderNotionalMult {
		out.MaxSingleOrderNotionalMult = HardCeilingSingleOrderNotionalMult
	}
	if out.MaxSingleOrderNotionalMult > out.MaxGrossNotionalMult {
		out.MaxSingleOrderNotionalMult = out.MaxGrossNotionalMult
	}
	if out.MaxOrdersPerDay <= 0 || out.MaxOrdersPerDay > HardCeilingMaxOrdersPerDay {
		out.MaxOrdersPerDay = HardCeilingMaxOrdersPerDay
	}
	return out
}

// NormalizePeakDrawdownLimit enforces the immutable -25% peak drawdown kill-switch ceiling.
// Tighter limits (e.g. -0.15) are preserved; disabled (0), positive, non-finite, or looser limits clamp to -0.25.
func NormalizePeakDrawdownLimit(in float64) float64 {
	if math.IsNaN(in) || math.IsInf(in, 0) || in >= 0 || in < HardCeilingMaxPeakDrawdownPct {
		return HardCeilingMaxPeakDrawdownPct
	}
	return in
}

// PositionExposure captures an open position or unfilled pending entry order for heat & notional checks.
type PositionExposure struct {
	Side           model.Side
	Qty            decimal.Decimal
	EntryPrice     decimal.Decimal
	SLPrice        decimal.Decimal
	IsOpen         bool
	EntryOrderType string
}

// ExposureSnapshot holds the consistent equity bases, fee/slippage assumptions, existing exposures,
// and daily order counter evaluated at the single-door broker entry guard.
type ExposureSnapshot struct {
	HeatEquityUSDT       decimal.Decimal
	NotionalEquityUSDT   decimal.Decimal
	MakerFeeRate         decimal.Decimal
	TakerFeeRate         decimal.Decimal
	SlippageRate         decimal.Decimal
	Existing             []PositionExposure
	DailyOrdersSubmitted int
}

// EntryHardCapDecision reports the outcome and projected risk metrics of EvaluateEntryHardCaps.
type EntryHardCapDecision struct {
	Allowed                    bool
	ReasonCode                 string
	Detail                     string
	ProjectedDirHeatPct        float64
	ProjectedTotalHeatPct      float64
	ProjectedGrossNotionalMult float64
	IntentNotionalMult         float64
}

// EntryHardCapError carries a structured rejection reason code from the single-door broker hard caps.
type EntryHardCapError struct {
	Code   string
	Detail string
}

func (e *EntryHardCapError) Error() string {
	if e == nil {
		return ""
	}
	if e.Detail == "" {
		return e.Code
	}
	return fmt.Sprintf("%s: %s", e.Code, e.Detail)
}

func nonNegDecimal(d decimal.Decimal) decimal.Decimal {
	if d.IsNegative() {
		return decimal.Zero
	}
	return d
}

// NormalizeEntryOrderType returns uppercased intentType if non-empty, else defaultType, else "LIMIT".
func NormalizeEntryOrderType(intentType, defaultType string) string {
	if t := strings.TrimSpace(intentType); t != "" {
		return strings.ToUpper(t)
	}
	if d := strings.TrimSpace(defaultType); d != "" {
		return strings.ToUpper(d)
	}
	return "LIMIT"
}

// EstimatePositionRiskUSDT computes planned capital risk to stop-loss (in USDT) including friction.
// Open positions include exit friction only and credit trailed stops above/below entry without
// double-counting unrealized loss. Pending/incoming orders include full round-trip friction matching sizing.go.
func EstimatePositionRiskUSDT(exp PositionExposure, makerFee, takerFee, slippage decimal.Decimal) decimal.Decimal {
	if exp.Qty.LessThanOrEqual(decimal.Zero) || exp.EntryPrice.LessThanOrEqual(decimal.Zero) {
		return decimal.Zero
	}
	mFee := nonNegDecimal(makerFee)
	tFee := nonNegDecimal(takerFee)
	slip := nonNegDecimal(slippage)
	defaultMissingSL := decimal.NewFromFloat(DefaultMissingSLRiskFrac)

	if exp.IsOpen {
		exitFeeRate := tFee.Add(slip)
		if exp.SLPrice.LessThanOrEqual(decimal.Zero) {
			adverseDist := exp.EntryPrice.Mul(defaultMissingSL)
			exitFriction := exp.EntryPrice.Mul(exp.Qty).Mul(exitFeeRate)
			return adverseDist.Mul(exp.Qty).Add(exitFriction)
		}
		var stopDelta decimal.Decimal
		if exp.Side == model.SideShort {
			stopDelta = exp.EntryPrice.Sub(exp.SLPrice)
		} else {
			stopDelta = exp.SLPrice.Sub(exp.EntryPrice)
		}
		exitFriction := exp.SLPrice.Mul(exp.Qty).Mul(exitFeeRate)
		netStopLoss := exitFriction.Sub(stopDelta.Mul(exp.Qty))
		if netStopLoss.LessThanOrEqual(decimal.Zero) {
			return decimal.Zero
		}
		return netStopLoss
	}

	var totalFriction decimal.Decimal
	if strings.EqualFold(strings.TrimSpace(exp.EntryOrderType), "MARKET") {
		totalFriction = tFee.Mul(decimal.NewFromInt(2)).Add(slip.Mul(decimal.NewFromInt(2)))
	} else {
		totalFriction = mFee.Add(tFee).Add(slip)
	}

	var adverseDist decimal.Decimal
	if exp.SLPrice.LessThanOrEqual(decimal.Zero) {
		adverseDist = exp.EntryPrice.Mul(defaultMissingSL)
	} else if exp.Side == model.SideShort {
		adverseDist = nonNegDecimal(exp.SLPrice.Sub(exp.EntryPrice))
	} else {
		adverseDist = nonNegDecimal(exp.EntryPrice.Sub(exp.SLPrice))
	}
	return adverseDist.Add(exp.EntryPrice.Mul(totalFriction)).Mul(exp.Qty)
}

// EvaluateEntryHardCaps enforces daily orders, single-order notional, gross notional, directional heat,
// and total portfolio heat caps strictly before any entry order is reserved or submitted.
func EvaluateEntryHardCaps(intent model.OrderIntent, snap ExposureSnapshot, caps HardRiskCaps) EntryHardCapDecision {
	eff := NormalizeHardRiskCaps(caps)

	if snap.HeatEquityUSDT.LessThanOrEqual(decimal.Zero) || snap.NotionalEquityUSDT.LessThanOrEqual(decimal.Zero) {
		return EntryHardCapDecision{
			Allowed:    false,
			ReasonCode: "ACCOUNT_EQUITY_DEPLETED",
			Detail:     fmt.Sprintf("HEAT_EQ_%s_NOTIONAL_EQ_%s", snap.HeatEquityUSDT.StringFixed(2), snap.NotionalEquityUSDT.StringFixed(2)),
		}
	}

	if snap.DailyOrdersSubmitted >= eff.MaxOrdersPerDay {
		return EntryHardCapDecision{
			Allowed:    false,
			ReasonCode: "MAX_DAILY_ORDERS_CAP",
			Detail:     fmt.Sprintf("ORDERS_%d_MAX_%d", snap.DailyOrdersSubmitted, eff.MaxOrdersPerDay),
		}
	}

	intentNotional := nonNegDecimal(intent.Qty.Mul(intent.LimitPrice))
	intentNotionalMult, _ := intentNotional.Div(snap.NotionalEquityUSDT).Float64()
	maxSingleNotional := snap.NotionalEquityUSDT.Mul(decimal.NewFromFloat(eff.MaxSingleOrderNotionalMult))
	if intentNotional.GreaterThan(maxSingleNotional) {
		return EntryHardCapDecision{
			Allowed:            false,
			ReasonCode:         "MAX_ORDER_NOTIONAL_CAP",
			Detail:             fmt.Sprintf("ORDER_NOTIONAL_%.2fX_MAX_%.2fX", intentNotionalMult, eff.MaxSingleOrderNotionalMult),
			IntentNotionalMult: intentNotionalMult,
		}
	}

	existingNotional := decimal.Zero
	existingTotalRisk := decimal.Zero
	existingDirRisk := decimal.Zero
	for _, exp := range snap.Existing {
		if exp.Qty.LessThanOrEqual(decimal.Zero) || exp.EntryPrice.LessThanOrEqual(decimal.Zero) {
			continue
		}
		existingNotional = existingNotional.Add(exp.EntryPrice.Mul(exp.Qty))
		r := EstimatePositionRiskUSDT(exp, snap.MakerFeeRate, snap.TakerFeeRate, snap.SlippageRate)
		existingTotalRisk = existingTotalRisk.Add(r)
		if exp.Side == intent.Side {
			existingDirRisk = existingDirRisk.Add(r)
		}
	}

	projGrossNotional := existingNotional.Add(intentNotional)
	projGrossMult, _ := projGrossNotional.Div(snap.NotionalEquityUSDT).Float64()
	maxGrossNotional := snap.NotionalEquityUSDT.Mul(decimal.NewFromFloat(eff.MaxGrossNotionalMult))
	if projGrossNotional.GreaterThan(maxGrossNotional) {
		return EntryHardCapDecision{
			Allowed:                    false,
			ReasonCode:                 "MAX_GROSS_NOTIONAL_CAP",
			Detail:                     fmt.Sprintf("GROSS_%.2fX_MAX_%.2fX", projGrossMult, eff.MaxGrossNotionalMult),
			ProjectedGrossNotionalMult: projGrossMult,
			IntentNotionalMult:         intentNotionalMult,
		}
	}

	intentRisk := EstimatePositionRiskUSDT(PositionExposure{
		Side:           intent.Side,
		Qty:            intent.Qty,
		EntryPrice:     intent.LimitPrice,
		SLPrice:        intent.SLPrice,
		IsOpen:         false,
		EntryOrderType: intent.EntryOrderType,
	}, snap.MakerFeeRate, snap.TakerFeeRate, snap.SlippageRate)

	projDirRisk := existingDirRisk.Add(intentRisk)
	projTotalRisk := existingTotalRisk.Add(intentRisk)
	projDirPct, _ := projDirRisk.Div(snap.HeatEquityUSDT).Float64()
	projTotPct, _ := projTotalRisk.Div(snap.HeatEquityUSDT).Float64()

	dirHeatCapUSDT := snap.HeatEquityUSDT.Mul(decimal.NewFromFloat(eff.MaxDirectionalHeatPct))
	if projDirRisk.GreaterThan(dirHeatCapUSDT) {
		return EntryHardCapDecision{
			Allowed:                    false,
			ReasonCode:                 "PORTFOLIO_HEAT_DIR_CAP",
			Detail:                     fmt.Sprintf("%s_HEAT_%.2f%%_MAX_%.2f%%", intent.Side, projDirPct*100, eff.MaxDirectionalHeatPct*100),
			ProjectedDirHeatPct:        projDirPct,
			ProjectedTotalHeatPct:      projTotPct,
			ProjectedGrossNotionalMult: projGrossMult,
			IntentNotionalMult:         intentNotionalMult,
		}
	}

	totalHeatCapUSDT := snap.HeatEquityUSDT.Mul(decimal.NewFromFloat(eff.MaxTotalHeatPct))
	if projTotalRisk.GreaterThan(totalHeatCapUSDT) {
		return EntryHardCapDecision{
			Allowed:                    false,
			ReasonCode:                 "PORTFOLIO_HEAT_TOTAL_CAP",
			Detail:                     fmt.Sprintf("TOTAL_HEAT_%.2f%%_MAX_%.2f%%", projTotPct*100, eff.MaxTotalHeatPct*100),
			ProjectedDirHeatPct:        projDirPct,
			ProjectedTotalHeatPct:      projTotPct,
			ProjectedGrossNotionalMult: projGrossMult,
			IntentNotionalMult:         intentNotionalMult,
		}
	}

	return EntryHardCapDecision{
		Allowed:                    true,
		ProjectedDirHeatPct:        projDirPct,
		ProjectedTotalHeatPct:      projTotPct,
		ProjectedGrossNotionalMult: projGrossMult,
		IntentNotionalMult:         intentNotionalMult,
	}
}
