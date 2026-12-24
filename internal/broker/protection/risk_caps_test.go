package protection

import (
	"math"
	"testing"

	"github.com/shopspring/decimal"
	"trml/internal/model"
)

func TestNormalizeHardRiskCapsAndPeakDD_EnforcesImmutableCeilings(t *testing.T) {
	// Zero, negative, NaN, Inf, and over-ceiling values MUST clamp strictly to immutable ceilings.
	loosened := NormalizeHardRiskCaps(HardRiskCaps{
		MaxDirectionalHeatPct:      0.10,
		MaxTotalHeatPct:            0.20,
		MaxGrossNotionalMult:       10.0,
		MaxSingleOrderNotionalMult: 5.0,
		MaxOrdersPerDay:            100,
	})
	wantDef := DefaultHardRiskCaps()
	if loosened != wantDef {
		t.Fatalf("expected loosened caps clamped to %+v, got %+v", wantDef, loosened)
	}

	disabled := NormalizeHardRiskCaps(HardRiskCaps{
		MaxDirectionalHeatPct:      math.NaN(),
		MaxTotalHeatPct:            -0.01,
		MaxGrossNotionalMult:       math.Inf(1),
		MaxSingleOrderNotionalMult: 0,
		MaxOrdersPerDay:            0,
	})
	if disabled != wantDef {
		t.Fatalf("expected disabled/non-finite caps clamped to %+v, got %+v", wantDef, disabled)
	}

	// Strictly tighter values MUST be preserved, with internal consistency enforced.
	tight := NormalizeHardRiskCaps(HardRiskCaps{
		MaxDirectionalHeatPct:      0.025,
		MaxTotalHeatPct:            0.02, // tighter than directional -> directional clamps to 0.02
		MaxGrossNotionalMult:       1.0,
		MaxSingleOrderNotionalMult: 1.2, // looser than gross -> clamps to 1.0
		MaxOrdersPerDay:            8,
	})
	if tight.MaxDirectionalHeatPct != 0.02 || tight.MaxTotalHeatPct != 0.02 ||
		tight.MaxGrossNotionalMult != 1.0 || tight.MaxSingleOrderNotionalMult != 1.0 ||
		tight.MaxOrdersPerDay != 8 {
		t.Fatalf("unexpected tightened caps normalization: %+v", tight)
	}

	for _, tc := range []struct {
		in   float64
		want float64
	}{
		{0, HardCeilingMaxPeakDrawdownPct},
		{0.10, HardCeilingMaxPeakDrawdownPct},
		{-0.50, HardCeilingMaxPeakDrawdownPct},
		{math.NaN(), HardCeilingMaxPeakDrawdownPct},
		{math.Inf(-1), HardCeilingMaxPeakDrawdownPct},
		{-0.25, -0.25},
		{-0.15, -0.15},
	} {
		if got := NormalizePeakDrawdownLimit(tc.in); got != tc.want {
			t.Errorf("NormalizePeakDrawdownLimit(%v) = %v, want %v", tc.in, got, tc.want)
		}
	}
}

func TestEvaluateEntryHardCaps_HeatDirectionalAndTotalBoundaries(t *testing.T) {
	eq := decimal.NewFromInt(200)
	// $2 risk on $200 = 1.0% heat with zero fees for clean exact boundary check.
	onePctLong := func(sym string) PositionExposure {
		return PositionExposure{
			Side:       model.SideLong,
			Qty:        decimal.NewFromFloat(0.2), // notional $20
			EntryPrice: decimal.NewFromInt(100),
			SLPrice:    decimal.NewFromInt(90), // $10 * 0.2 = $2 (1%)
			IsOpen:     true,
		}
	}
	onePctShort := func() PositionExposure {
		return PositionExposure{
			Side:       model.SideShort,
			Qty:        decimal.NewFromFloat(0.2),
			EntryPrice: decimal.NewFromInt(100),
			SLPrice:    decimal.NewFromInt(110),
			IsOpen:     true,
		}
	}

	incomingLong := model.OrderIntent{
		Symbol:         "SOLUSDT",
		Side:           model.SideLong,
		Qty:            decimal.NewFromFloat(0.2),
		LimitPrice:     decimal.NewFromInt(100),
		SLPrice:        decimal.NewFromInt(90),
		EntryOrderType: "LIMIT",
	}
	incomingShort := model.OrderIntent{
		Symbol:         "ADAUSDT",
		Side:           model.SideShort,
		Qty:            decimal.NewFromFloat(0.2),
		LimitPrice:     decimal.NewFromInt(100),
		SLPrice:        decimal.NewFromInt(110),
		EntryOrderType: "LIMIT",
	}

	// 2 open + 0 pending LONG (2%) + 1 incoming LONG (1%) = 3% -> ALLOWED.
	dec := EvaluateEntryHardCaps(incomingLong, ExposureSnapshot{
		HeatEquityUSDT:     eq,
		NotionalEquityUSDT: eq,
		Existing:           []PositionExposure{onePctLong("A"), onePctLong("B")},
	}, DefaultHardRiskCaps())
	if !dec.Allowed {
		t.Fatalf("expected 3%% directional heat allowed, got rejected: %+v", dec)
	}

	// 2 open + 1 pending LONG (3%) + 1 incoming LONG (1%) = 4% -> REJECTED by directional cap.
	pendingLong := onePctLong("C")
	pendingLong.IsOpen = false
	dec = EvaluateEntryHardCaps(incomingLong, ExposureSnapshot{
		HeatEquityUSDT:     eq,
		NotionalEquityUSDT: eq,
		Existing:           []PositionExposure{onePctLong("A"), onePctLong("B"), pendingLong},
	}, DefaultHardRiskCaps())
	if dec.Allowed || dec.ReasonCode != "PORTFOLIO_HEAT_DIR_CAP" {
		t.Fatalf("expected PORTFOLIO_HEAT_DIR_CAP, got %+v", dec)
	}

	// Same 3% LONG + 1 incoming SHORT (1%) = 4% total -> ALLOWED.
	dec = EvaluateEntryHardCaps(incomingShort, ExposureSnapshot{
		HeatEquityUSDT:     eq,
		NotionalEquityUSDT: eq,
		Existing:           []PositionExposure{onePctLong("A"), onePctLong("B"), pendingLong},
	}, DefaultHardRiskCaps())
	if !dec.Allowed {
		t.Fatalf("expected 3%% LONG + 1%% SHORT (4%% total) allowed, got %+v", dec)
	}

	// 3% LONG + 1% SHORT open (4% total) + 1 incoming SHORT (1%) = 5% total -> REJECTED by total cap.
	dec = EvaluateEntryHardCaps(incomingShort, ExposureSnapshot{
		HeatEquityUSDT:     eq,
		NotionalEquityUSDT: eq,
		Existing:           []PositionExposure{onePctLong("A"), onePctLong("B"), pendingLong, onePctShort()},
	}, DefaultHardRiskCaps())
	if dec.Allowed || dec.ReasonCode != "PORTFOLIO_HEAT_TOTAL_CAP" {
		t.Fatalf("expected PORTFOLIO_HEAT_TOTAL_CAP, got %+v", dec)
	}
}

func TestEstimatePositionRiskUSDT_TrailedSLAndMissingSL(t *testing.T) {
	maker := decimal.NewFromFloat(0.0002)
	taker := decimal.NewFromFloat(0.0005)
	slip := decimal.NewFromFloat(0.0002)

	// Trailed LONG SL well above entry locks profit exceeding exit friction -> 0 heat.
	trailedLong := PositionExposure{
		Side:       model.SideLong,
		Qty:        decimal.NewFromInt(1),
		EntryPrice: decimal.NewFromInt(100),
		SLPrice:    decimal.NewFromInt(105),
		IsOpen:     true,
	}
	if r := EstimatePositionRiskUSDT(trailedLong, maker, taker, slip); !r.IsZero() {
		t.Fatalf("expected 0 heat for trailed profitable SL, got %s", r)
	}

	// Open position missing SL MUST fail-closed to DefaultMissingSLRiskFrac + exit friction.
	missingSL := PositionExposure{
		Side:       model.SideLong,
		Qty:        decimal.NewFromInt(1),
		EntryPrice: decimal.NewFromInt(100),
		SLPrice:    decimal.Zero,
		IsOpen:     true,
	}
	want := decimal.NewFromFloat(10.07) // 100*0.10 + 100*(0.0005+0.0002)
	if r := EstimatePositionRiskUSDT(missingSL, maker, taker, slip); !r.Equal(want) {
		t.Fatalf("expected missing-SL fail-closed risk %s, got %s", want, r)
	}

	// Incoming MARKET order carries full round-trip taker+slippage friction (2*(taker+slip)).
	mkt := PositionExposure{
		Side:           model.SideLong,
		Qty:            decimal.NewFromInt(1),
		EntryPrice:     decimal.NewFromInt(100),
		SLPrice:        decimal.NewFromInt(95),
		IsOpen:         false,
		EntryOrderType: "MARKET",
	}
	wantMkt := decimal.NewFromFloat(5.14) // 5 + 100*(2*0.0005 + 2*0.0002)
	if r := EstimatePositionRiskUSDT(mkt, maker, taker, slip); !r.Equal(wantMkt) {
		t.Fatalf("expected MARKET entry risk %s, got %s", wantMkt, r)
	}

	// Incoming LIMIT order carries maker + taker + slippage friction.
	lmt := mkt
	lmt.EntryOrderType = "LIMIT"
	wantLmt := decimal.NewFromFloat(5.09) // 5 + 100*(0.0002 + 0.0005 + 0.0002)
	if r := EstimatePositionRiskUSDT(lmt, maker, taker, slip); !r.Equal(wantLmt) {
		t.Fatalf("expected LIMIT entry risk %s, got %s", wantLmt, r)
	}
}

func TestEvaluateEntryHardCaps_NotionalDailyOrdersAndDepletedEquity(t *testing.T) {
	eq := decimal.NewFromInt(200)
	baseIntent := model.OrderIntent{
		Symbol:         "ETHUSDT",
		Side:           model.SideLong,
		Qty:            decimal.NewFromInt(1), // notional $100 (0.5x equity)
		LimitPrice:     decimal.NewFromInt(100),
		SLPrice:        decimal.NewFromInt(99), // $1 (0.5% risk)
		EntryOrderType: "LIMIT",
	}

	// Depleted equity -> fail closed.
	dec := EvaluateEntryHardCaps(baseIntent, ExposureSnapshot{
		HeatEquityUSDT:     decimal.Zero,
		NotionalEquityUSDT: eq,
	}, DefaultHardRiskCaps())
	if dec.Allowed || dec.ReasonCode != "ACCOUNT_EQUITY_DEPLETED" {
		t.Fatalf("expected ACCOUNT_EQUITY_DEPLETED, got %+v", dec)
	}

	// Daily order cap: 14 allowed, 15 rejected (16th order).
	dec = EvaluateEntryHardCaps(baseIntent, ExposureSnapshot{
		HeatEquityUSDT:       eq,
		NotionalEquityUSDT:   eq,
		DailyOrdersSubmitted: 14,
	}, DefaultHardRiskCaps())
	if !dec.Allowed {
		t.Fatalf("expected 15th order allowed, got %+v", dec)
	}
	dec = EvaluateEntryHardCaps(baseIntent, ExposureSnapshot{
		HeatEquityUSDT:       eq,
		NotionalEquityUSDT:   eq,
		DailyOrdersSubmitted: 15,
	}, DefaultHardRiskCaps())
	if dec.Allowed || dec.ReasonCode != "MAX_DAILY_ORDERS_CAP" {
		t.Fatalf("expected MAX_DAILY_ORDERS_CAP, got %+v", dec)
	}

	// Single-order notional cap: > 1.5x ($300) rejected.
	bigIntent := baseIntent
	bigIntent.Qty = decimal.NewFromFloat(3.01) // $301 > $300
	dec = EvaluateEntryHardCaps(bigIntent, ExposureSnapshot{
		HeatEquityUSDT:     eq,
		NotionalEquityUSDT: eq,
	}, DefaultHardRiskCaps())
	if dec.Allowed || dec.ReasonCode != "MAX_ORDER_NOTIONAL_CAP" {
		t.Fatalf("expected MAX_ORDER_NOTIONAL_CAP, got %+v", dec)
	}

	// Gross notional cap including pending orders: 3.5x existing + 0.6x incoming = 4.1x > 4.0x rejected.
	existingOpen := PositionExposure{
		Side:       model.SideLong,
		Qty:        decimal.NewFromInt(4), // $400 (2x)
		EntryPrice: decimal.NewFromInt(100),
		SLPrice:    decimal.NewFromInt(101), // trailed safe -> 0 heat
		IsOpen:     true,
	}
	existingPending := PositionExposure{
		Side:       model.SideShort,
		Qty:        decimal.NewFromInt(3), // $300 (1.5x)
		EntryPrice: decimal.NewFromInt(100),
		SLPrice:    decimal.NewFromInt(100), // 0 heat
		IsOpen:     false,
	}
	incomingGross := baseIntent
	incomingGross.Qty = decimal.NewFromFloat(1.2) // $120 (0.6x) -> total $820 (4.1x)
	dec = EvaluateEntryHardCaps(incomingGross, ExposureSnapshot{
		HeatEquityUSDT:     eq,
		NotionalEquityUSDT: eq,
		Existing:           []PositionExposure{existingOpen, existingPending},
	}, DefaultHardRiskCaps())
	if dec.Allowed || dec.ReasonCode != "MAX_GROSS_NOTIONAL_CAP" {
		t.Fatalf("expected MAX_GROSS_NOTIONAL_CAP, got %+v", dec)
	}
}
