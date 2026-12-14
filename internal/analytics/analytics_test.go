package analytics

import (
	"math"
	"testing"
	"time"

	"github.com/shopspring/decimal"
	"trml/internal/backtest/data"
	"trml/internal/backtest/simbroker"
	"trml/internal/model"
)

func TestCollector_MarkoutsShadowSizingAndEfficiency(t *testing.T) {
	t0 := time.Date(2026, 6, 1, 0, 0, 0, 0, time.UTC)
	// Build 120 15m candles (30 hours) of SOLUSDT: flat at 100 until t0, then +1% at +1h (101), +2% at +4h (102), +5% at +24h (105).
	bars := make([]data.HistoricalCandle, 120)
	for i := range bars {
		op := t0.Add(time.Duration(i) * 15 * time.Minute)
		px := 100.0
		switch {
		case i >= 95:
			px = 105.0 // 24h
		case i >= 15:
			px = 102.0 // 4h
		case i >= 3:
			px = 101.0 // 1h
		default:
			px = 100.5 // 15m (i=0)
		}
		bars[i] = data.HistoricalCandle{
			Symbol:    "SOLUSDT",
			OpenTime:  op,
			CloseTime: op.Add(15*time.Minute - time.Millisecond),
			Open:      100.0,
			High:      px + 0.5,
			Low:       99.5,
			Close:     px,
		}
	}
	// Pre-t0 signal candle
	sigBar := data.HistoricalCandle{
		Symbol:    "SOLUSDT",
		OpenTime:  t0.Add(-15 * time.Minute),
		CloseTime: t0.Add(-time.Millisecond),
		Open:      100.0, High: 100.5, Low: 99.5, Close: 100.0,
	}
	bars = append([]data.HistoricalCandle{sigBar}, bars...)
	candleMap := map[string][]data.HistoricalCandle{"SOLUSDT": bars}

	col := NewCollector()
	// 1. Short trade entered at 99.8 vs signal close 100.0 -> worse by +20 bps; market rises afterward so SHORT markouts are negative!
	trades := []simbroker.SimTradeRecord{
		{
			Symbol:        "SOLUSDT",
			Side:          model.SideShort,
			StrategyID:    "SLV3_TREND2H_S",
			SignalTime:    t0,
			EntryTime:     t0,
			ExitTime:      t0.Add(2 * time.Hour),
			EntryPrice:    decimal.NewFromFloat(99.8),
			SLPrice:       decimal.NewFromFloat(103.8),
			InitialQty:    decimal.NewFromFloat(0.5),
			Qty:           decimal.NewFromFloat(0.5),
			NetPnL:        decimal.NewFromFloat(-2.0),
			EntryWasMaker: false,
		},
	}

	// 2. Rejected LONG candidate at t0 (signalClose=100) blocked by PORTFOLIO with ShadowSizingOK=true -> LONG markouts +100 bps (1h), +200 bps (4h), +500 bps (24h)
	col.RecordDecision(DecisionEvent{
		BarCloseUTC:    t0,
		Symbol:         "SOLUSDT",
		Side:           model.SideLong,
		StrategyID:     "SLV2_CTA4H_L_100M",
		Stage:          "PORTFOLIO",
		Reason:         "MAX_SLOTS_REACHED",
		SignalClose:    100.0,
		EstSLDistPct:   0.05,
		ShadowSizingOK: true,
	})
	// 3. Rejected LONG candidate at SIZING SL_DISTANCE_CAP_EXCEEDED (9.0%)
	col.RecordDecision(DecisionEvent{
		BarCloseUTC:  t0,
		Symbol:       "SOLUSDT",
		Side:         model.SideLong,
		StrategyID:   "SLV2_CTA4H_L_100M",
		Stage:        "SIZING",
		Reason:       "SIZING_OR_SL_GUARD_FAILED",
		SubReason:    "SL_DISTANCE_CAP_EXCEEDED|SL_DIST_9.00%",
		SignalClose:  100.0,
		EstSLDistPct: 0.09,
	})

	col.RecordCycleCompetition(t0, 3, 2)
	col.RecordCycleCompetition(t0.Add(time.Hour), 1, 2)
	col.RecordBarState(t0, 15*time.Minute, 200.0, 6, 6, 40.0)
	col.RecordBarState(t0.Add(15*time.Minute), 15*time.Minute, 200.0, 0, 6, 0.0)

	rep := col.Finalize(trades, candleMap)
	if len(rep.TradeMarkouts) != 1 {
		t.Fatalf("expected 1 trade markout, got %d", len(rep.TradeMarkouts))
	}
	tm := rep.TradeMarkouts[0]
	if math.Abs(tm.SlippageVsSignalBps-20.0) > 1e-6 {
		t.Fatalf("expected +20.0 bps adverse short slippage (sold 99.8 vs signal 100.0), got %.4f", tm.SlippageVsSignalBps)
	}
	// Short markout 1h: (99.8 - 101.0) / 99.8 * 10000 = -120.2405 bps
	if !tm.HasMarkout1h || math.Abs(tm.Markout1hBps-(-120.24048)) > 0.05 {
		t.Fatalf("unexpected short 1h markout: %+v", tm)
	}
	if len(rep.SLCapBands) != 1 || rep.SLCapBands[0].Band != "08-10%" || math.Abs(rep.SLCapBands[0].AvgMarkout24hBps-500.0) > 1e-6 {
		t.Fatalf("unexpected SLCapBands: %+v", rep.SLCapBands)
	}
	if rep.Efficiency.TotalBars != 2 || math.Abs(rep.Efficiency.PctTimeEmpty-50.0) > 1e-6 || math.Abs(rep.Efficiency.PctTimeSlotsFull-50.0) > 1e-6 {
		t.Fatalf("unexpected efficiency empty/full pct: %+v", rep.Efficiency)
	}
	if math.Abs(rep.Efficiency.CompetitionCyclesPct-50.0) > 1e-6 || math.Abs(rep.Efficiency.AvgMarginUtilPct-10.0) > 1e-6 {
		t.Fatalf("unexpected competition/margin efficiency: %+v", rep.Efficiency)
	}
}
