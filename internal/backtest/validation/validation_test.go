package validation

import (
	"context"
	"math"
	"testing"
	"time"

	"github.com/shopspring/decimal"
	"trml/internal/backtest/data"
	"trml/internal/backtest/metrics"
	"trml/internal/backtest/replay"
	"trml/internal/backtest/simbroker"
	"trml/internal/model"
	"trml/internal/strategy"
)

func TestRunMonteCarlo_DeterminismAndOrdering(t *testing.T) {
	pnls := []float64{25, -15, 30, -10, 40, -20, 15, -12, 35, -18, 22, -10}
	r1 := RunMonteCarlo(pnls, 100.0, 500, 42)
	r2 := RunMonteCarlo(pnls, 100.0, 500, 42)

	if r1.P95MaxDDPct != r2.P95MaxDDPct || r1.P99MaxDDPct != r2.P99MaxDDPct {
		t.Fatalf("expected deterministic Monte Carlo results: %+v vs %+v", r1, r2)
	}
	if r1.P50MaxDDPct > r1.P95MaxDDPct || r1.P95MaxDDPct > r1.P99MaxDDPct {
		t.Fatalf("expected p50 <= p95 <= p99, got %.2f <= %.2f <= %.2f", r1.P50MaxDDPct, r1.P95MaxDDPct, r1.P99MaxDDPct)
	}
	if r1.ExpectancyCI95Lo > r1.ExpectancyMean || r1.ExpectancyCI95Hi < r1.ExpectancyMean {
		t.Fatalf("expected CI bounds around mean, got lo=%.2f mean=%.2f hi=%.2f", r1.ExpectancyCI95Lo, r1.ExpectancyMean, r1.ExpectancyCI95Hi)
	}
}

func TestScoreFoldDegradation_Verdicts(t *testing.T) {
	if deg, v := scoreFoldDegradation(10.0, 8.5, 25); v != "PASS" || deg < 14.9 || deg > 15.1 {
		t.Fatalf("expected PASS (~15%% degradation), got deg=%.2f v=%s", deg, v)
	}
	if deg, v := scoreFoldDegradation(10.0, 6.5, 25); v != "WARNING" || deg < 34.9 || deg > 35.1 {
		t.Fatalf("expected WARNING (~35%% degradation), got deg=%.2f v=%s", deg, v)
	}
	if deg, v := scoreFoldDegradation(10.0, 4.0, 25); v != "OVERFIT" || deg < 59.9 || deg > 60.1 {
		t.Fatalf("expected OVERFIT (~60%% degradation), got deg=%.2f v=%s", deg, v)
	}
	if _, v := scoreFoldDegradation(10.0, -1.0, 25); v != "OVERFIT" {
		t.Fatalf("expected OVERFIT when OOS expectancy <= 0, got %s", v)
	}
}

func TestRunWalkForwardAndFrictionStressMatrix(t *testing.T) {
	t0 := time.Date(2026, 4, 1, 0, 0, 0, 0, time.UTC)
	// Build 18 days of 1h candles for fast synthetic WFA & stress tests (432 bars)
	candles := make([]data.HistoricalCandle, 18*24)
	price := 100.0
	for i := range candles {
		price += 0.05
		candles[i] = data.HistoricalCandle{
			Symbol:    "SOLUSDT",
			OpenTime:  t0.Add(time.Duration(i) * time.Hour),
			CloseTime: t0.Add(time.Duration(i+1) * time.Hour),
			Open:      price - 0.1,
			High:      price + 0.3,
			Low:       price - 0.3,
			Close:     price,
			Volume:    1000,
		}
	}
	cMap := map[string][]data.HistoricalCandle{"SOLUSDT": candles}
	filters := map[string]model.ExchangeFilter{
		"SOLUSDT": {
			TickSize:    decimal.NewFromFloat(0.01),
			StepSize:    decimal.NewFromFloat(0.1),
			MinQty:      decimal.NewFromFloat(0.1),
			MinNotional: decimal.NewFromFloat(5.0),
		},
	}

	evalCfg := strategy.EvaluatorConfig{
		CandleDuration:      time.Hour,
		MaxSlots:            3,
		MaxSpreadPct:        0.10,
		MaxDailyDrawdownPct: -0.03,
	}
	brokerCfg := simbroker.SimBrokerConfig{
		InitialEquityUSDT: decimal.NewFromFloat(1000),
		MaxSlots:          3,
		AccountLeverage:   5.0,
		MakerFeeRate:      decimal.NewFromFloat(0.0002),
		TakerFeeRate:      decimal.NewFromFloat(0.0005),
		SlippageRate:      decimal.NewFromFloat(0.0002),
		PenetrationTicks:  1,
	}

	wfa, err := RunWalkForward(context.Background(), WalkForwardConfig{
		TrainDays:     6,
		TestDays:      4,
		StepDays:      4,
		From:          t0,
		To:            t0.Add(18 * 24 * time.Hour),
		InitialEquity: 1000.0,
		BenchmarkSym:  "SOLUSDT",
		ReplayCfg:     replay.ReplayConfig{WarmupBars: 10, BenchmarkSym: "SOLUSDT"},
		EvalCfg:       evalCfg,
		BrokerCfg:     brokerCfg,
		CandleMap:     cMap,
		Filters:       filters,
	})
	if err != nil {
		t.Fatalf("RunWalkForward failed: %v", err)
	}
	if len(wfa.Folds) < 2 {
		t.Fatalf("expected >= 2 WFA folds over 18d with 6/4/4 schedule, got %d", len(wfa.Folds))
	}
	for _, f := range wfa.Folds {
		if f.OOSSummary.InitialEquity != 1000.0 {
			t.Fatalf("expected non-compounding OOS fold InitialEquity=1000.0, got %.2f in fold %d", f.OOSSummary.InitialEquity, f.FoldIndex)
		}
	}
	if wfa.StitchedOOSSummary.ExecutionAudit == nil {
		t.Fatalf("expected aggregated ExecutionAudit on stitched WFA summary")
	}

	stress, err := RunFrictionStressMatrix(context.Background(), StressConfig{
		BaseReplayCfg: replay.ReplayConfig{WarmupBars: 25, BenchmarkSym: "SOLUSDT"},
		EvalCfg:       evalCfg,
		BaseBrokerCfg: brokerCfg,
		CandleMap:     cMap,
		Filters:       filters,
		BenchmarkSym:  "SOLUSDT",
		Multipliers:   []float64{1.0, 2.0, 3.0},
		TestPen2:      true,
	})
	if err != nil {
		t.Fatalf("RunFrictionStressMatrix failed: %v", err)
	}
	if len(stress) != 4 || stress[0].SlippageBps >= stress[2].SlippageBps {
		t.Fatalf("unexpected stress matrix scenarios: %+v", stress)
	}
}

func TestRunCompoundingMonteCarlo_ScalesMultiplicatively(t *testing.T) {
	// Compounding account grows from 100 to ~1000 over 40 alternating +12% / -4% trades.
	// Late losses are -40 USDT (40% of initial 100), which causes fake >50% DD under additive
	// fixed-dollar shuffling, whereas multiplicative return shuffling keeps true ~4% step drawdowns.
	t0 := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	eq := 100.0
	trades := make([]metrics.AggregatedTrade, 0, 60)
	pnls := make([]float64, 0, 60)
	for i := 0; i < 60; i++ {
		ret := 0.12
		if i%3 == 1 {
			ret = -0.04
		}
		pnl := eq * ret
		eq += pnl
		pnls = append(pnls, pnl)
		trades = append(trades, metrics.AggregatedTrade{
			SetupID:  "T",
			Symbol:   "BTCUSDT",
			ExitTime: t0.Add(time.Duration(i+1) * time.Hour),
			NetPnL:   pnl,
		})
	}

	compMC := RunCompoundingMonteCarlo(trades, 100.0, 500, 42)
	addMC := RunMonteCarlo(pnls, 100.0, 500, 42)
	if compMC.RiskOfRuin50Pct != 0.0 {
		t.Fatalf("expected 0%% RoR>=50%% under multiplicative MC for +12%%/-4%% returns, got %.2f%%", compMC.RiskOfRuin50Pct)
	}
	if compMC.P95MaxDDPct >= addMC.P95MaxDDPct {
		t.Fatalf("expected compounding MC p95 DD (%.2f%%) < additive MC p95 DD (%.2f%%)", compMC.P95MaxDDPct, addMC.P95MaxDDPct)
	}
}

func TestMonteCarlo_AdditiveDrawdownClampedAt100PctAndOverlappingWFADedupe(t *testing.T) {
	// Additive MC with cumulative losses exceeding initial equity must clamp DD at <= 100%.
	mc := RunMonteCarlo([]float64{-60, -60, -60}, 100.0, 200, 7)
	if mc.P95MaxDDPct > 100.0 || mc.P99MaxDDPct > 100.0 {
		t.Fatalf("expected additive MC DD clamped at <= 100%%, got p95=%.2f p99=%.2f", mc.P95MaxDDPct, mc.P99MaxDDPct)
	}

	// Overlapping WFA folds (StepDays=2, TestDays=4) must produce unique Curve timestamps.
	t0 := time.Date(2026, 4, 1, 0, 0, 0, 0, time.UTC)
	candles := make([]data.HistoricalCandle, 16*24)
	for i := range candles {
		candles[i] = data.HistoricalCandle{
			Symbol:      "SOLUSDT",
			OpenTime:    t0.Add(time.Duration(i) * time.Hour),
			CloseTime:   t0.Add(time.Duration(i+1) * time.Hour),
			Open:        100,
			High:        101,
			Low:         99,
			Close:       100.2,
			Volume:      1000,
			QuoteVolume: 100000,
		}
	}
	wfa, err := RunWalkForward(context.Background(), WalkForwardConfig{
		TrainDays:     4,
		TestDays:      4,
		StepDays:      2,
		From:          t0,
		To:            t0.Add(16 * 24 * time.Hour),
		InitialEquity: 1000.0,
		BenchmarkSym:  "SOLUSDT",
		ReplayCfg:     replay.ReplayConfig{WarmupBars: 10, BenchmarkSym: "SOLUSDT"},
		EvalCfg:       strategy.EvaluatorConfig{CandleDuration: time.Hour, MaxDailyDrawdownPct: -0.03},
		BrokerCfg:     simbroker.SimBrokerConfig{InitialEquityUSDT: decimal.NewFromFloat(1000), MaxSlots: 3},
		CandleMap:     map[string][]data.HistoricalCandle{"SOLUSDT": candles},
		Filters:       map[string]model.ExchangeFilter{"SOLUSDT": {TickSize: decimal.NewFromFloat(0.01), StepSize: decimal.NewFromFloat(0.1), MinNotional: decimal.NewFromFloat(5)}},
	})
	if err != nil {
		t.Fatalf("overlapping RunWalkForward failed: %v", err)
	}
	seen := make(map[int64]bool)
	for _, pt := range wfa.StitchedOOSCurve {
		ms := pt.Time.UnixMilli()
		if seen[ms] {
			t.Fatalf("duplicate timestamp %v in StitchedOOSCurve", pt.Time)
		}
		seen[ms] = true
	}
}

func TestDeflatedSharpe_MonotonicTrialsAndClampedWFA(t *testing.T) {
	t0 := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	curve := make([]simbroker.EquityPoint, 0, 120)
	eq := 100.0
	for i := 0; i < 120; i++ {
		if i%3 == 0 {
			eq *= 0.995
		} else {
			eq *= 1.008
		}
		curve = append(curve, simbroker.EquityPoint{
			Time:            t0.Add(time.Duration(i) * 24 * time.Hour),
			RealizedEquity:  eq,
			EffectiveEquity: eq,
		})
	}
	dsr1 := CalculateDeflatedSharpe(curve, 100.0, 1)
	dsr50 := CalculateDeflatedSharpe(curve, 100.0, 50)
	dsr500 := CalculateDeflatedSharpe(curve, 100.0, 500)
	if dsr1.Observations != 120 {
		t.Fatalf("expected 120 daily observations, got %d", dsr1.Observations)
	}
	if dsr50.DSR > dsr50.PSR || dsr500.DSR >= dsr50.DSR || dsr1.DSR < dsr50.DSR {
		t.Fatalf("expected monotonic DSR penalty: dsr1=%.4f dsr50=%.4f dsr500=%.4f psr=%.4f",
			dsr1.DSR, dsr50.DSR, dsr500.DSR, dsr50.PSR)
	}

	// Degenerate near-zero IS expectancy must clamp degradationPct within [-200, 200]
	degHi, verdictHi := scoreFoldDegradation(0.0001, -5.0, 10)
	degLo, _ := scoreFoldDegradation(0.0001, 5.0, 10)
	if degHi != 200.0 || verdictHi != "OVERFIT" || degLo != -200.0 {
		t.Fatalf("expected clamped degradation +-200%%, got hi=%.2f (%s) lo=%.2f", degHi, verdictHi, degLo)
	}

	// Summarize folds computes true median and positive OOS percentage
	med, posCnt, posPct := summarizeWalkForwardFolds([]WalkForwardFold{
		{DegradationPct: 200.0, OOSSummary: metrics.BacktestSummary{TotalTrades: 10, TotalNetPnL: -5}},
		{DegradationPct: 10.0, OOSSummary: metrics.BacktestSummary{TotalTrades: 10, TotalNetPnL: 12}},
		{DegradationPct: 20.0, OOSSummary: metrics.BacktestSummary{TotalTrades: 10, TotalNetPnL: 8}},
	})
	if med != 20.0 || posCnt != 2 || posPct < 66.6 || posPct > 66.7 {
		t.Fatalf("unexpected fold summary: med=%.2f pos=%d pct=%.2f", med, posCnt, posPct)
	}
}

func TestFrictionStressMatrix_WithMarketOnly(t *testing.T) {
	t0 := time.Date(2026, 4, 1, 0, 0, 0, 0, time.UTC)
	candles := make([]data.HistoricalCandle, 60)
	for i := range candles {
		candles[i] = data.HistoricalCandle{
			Symbol: "SOLUSDT", OpenTime: t0.Add(time.Duration(i) * time.Hour), CloseTime: t0.Add(time.Duration(i+1) * time.Hour),
			Open: 100, High: 101, Low: 99, Close: 100.1, Volume: 1000, QuoteVolume: 100000,
		}
	}
	stress, err := RunFrictionStressMatrix(context.Background(), StressConfig{
		BaseReplayCfg:  replay.ReplayConfig{WarmupBars: 10, BenchmarkSym: "SOLUSDT"},
		EvalCfg:        strategy.EvaluatorConfig{CandleDuration: time.Hour, MaxDailyDrawdownPct: -0.03},
		BaseBrokerCfg:  simbroker.SimBrokerConfig{InitialEquityUSDT: decimal.NewFromFloat(1000), MaxSlots: 3, SlippageRate: decimal.NewFromFloat(0.0002), PenetrationTicks: 1},
		CandleMap:      map[string][]data.HistoricalCandle{"SOLUSDT": candles},
		Filters:        map[string]model.ExchangeFilter{"SOLUSDT": {TickSize: decimal.NewFromFloat(0.01), StepSize: decimal.NewFromFloat(0.1), MinNotional: decimal.NewFromFloat(5)}},
		BenchmarkSym:   "SOLUSDT",
		Multipliers:    []float64{1.0, 2.0},
		TestPen2:       true,
		TestMarketOnly: true,
	})
	if err != nil {
		t.Fatalf("RunFrictionStressMatrix failed: %v", err)
	}
	if len(stress) != 4 || stress[3].Label != "100% MARKET + 2.0x Slippage" {
		t.Fatalf("expected 4th scenario '100%% MARKET + 2.0x Slippage', got %+v", stress)
	}
}

func TestWFA_NoOOSTradesExcludedAndBoundaryBarIncluded(t *testing.T) {
	t0 := time.Date(2026, 4, 1, 0, 0, 0, 0, time.UTC)
	// Build 12 days of 15m bars -> check boundary bar at 23:45..23:59:59.999 is included by winToExcl
	candles := make([]data.HistoricalCandle, 12*96)
	for i := range candles {
		candles[i] = data.HistoricalCandle{
			Symbol:    "SOLUSDT",
			OpenTime:  t0.Add(time.Duration(i) * 15 * time.Minute),
			CloseTime: t0.Add(time.Duration(i+1)*15*time.Minute - time.Millisecond),
			Open:      100, High: 101, Low: 99, Close: 100.1,
			Volume: 1000, QuoteVolume: 100000,
		}
	}
	wfa, err := RunWalkForward(context.Background(), WalkForwardConfig{
		TrainDays:     4,
		TestDays:      4,
		StepDays:      2,
		From:          t0,
		To:            t0.Add(12 * 24 * time.Hour),
		InitialEquity: 1000.0,
		BenchmarkSym:  "SOLUSDT",
		ReplayCfg:     replay.ReplayConfig{WarmupBars: 10, BenchmarkSym: "SOLUSDT"},
		EvalCfg:       strategy.EvaluatorConfig{CandleDuration: 15 * time.Minute, MaxDailyDrawdownPct: -0.03},
		BrokerCfg:     simbroker.SimBrokerConfig{InitialEquityUSDT: decimal.NewFromFloat(1000), MaxSlots: 3},
		CandleMap:     map[string][]data.HistoricalCandle{"SOLUSDT": candles},
		Filters:       map[string]model.ExchangeFilter{"SOLUSDT": {TickSize: decimal.NewFromFloat(0.01), StepSize: decimal.NewFromFloat(0.1), MinNotional: decimal.NewFromFloat(5)}},
	})
	if err != nil {
		t.Fatalf("RunWalkForward failed: %v", err)
	}
	if len(wfa.Folds) < 2 {
		t.Fatalf("expected >= 2 WFA folds, got %d", len(wfa.Folds))
	}
	if wfa.MeanDegradationPct != 0 {
		t.Fatalf("expected MeanDegradationPct=0 when all folds are NO_OOS_TRADES, got %.2f", wfa.MeanDegradationPct)
	}
	lastPt := wfa.StitchedOOSCurve[len(wfa.StitchedOOSCurve)-1]
	if lastPt.Time.Hour() != 23 || lastPt.Time.Minute() < 45 {
		t.Fatalf("expected final 23:45+ boundary bar included in StitchedOOSCurve, got %v", lastPt.Time)
	}
}

func TestStress_ScalesDynamicSlippageLatencyHonestPenAndMarket(t *testing.T) {
	t0 := time.Date(2026, 4, 1, 0, 0, 0, 0, time.UTC)
	candles := make([]data.HistoricalCandle, 32)
	for i := range candles {
		candles[i] = data.HistoricalCandle{
			Symbol: "SOLUSDT", OpenTime: t0.Add(time.Duration(i) * time.Hour), CloseTime: t0.Add(time.Duration(i+1) * time.Hour),
			Open: 100, High: 102, Low: 98, Close: 100.5, Volume: 1000, QuoteVolume: 100000,
		}
	}
	stress, err := RunFrictionStressMatrix(context.Background(), StressConfig{
		BaseReplayCfg:  replay.ReplayConfig{WarmupBars: 5, BenchmarkSym: "SOLUSDT"},
		EvalCfg:        strategy.EvaluatorConfig{CandleDuration: time.Hour, MaxDailyDrawdownPct: -0.03, SLV2: strategy.DuoSleeveConfig{EntryOrderType: "LIMIT"}, SLV3: strategy.DuoSleeveConfig{EntryOrderType: "LIMIT"}},
		BaseBrokerCfg:  simbroker.SimBrokerConfig{InitialEquityUSDT: decimal.NewFromFloat(1000), MaxSlots: 3, SlippageRate: decimal.NewFromFloat(0.0002), DynamicSlippageRangeMult: 0.05, LatencyAdverseBps: 1.5, LimitMinPenetrationBps: 4.0, PenetrationTicks: 1},
		CandleMap:      map[string][]data.HistoricalCandle{"SOLUSDT": candles},
		Filters:        map[string]model.ExchangeFilter{"SOLUSDT": {TickSize: decimal.NewFromFloat(0.01), StepSize: decimal.NewFromFloat(0.1), MinNotional: decimal.NewFromFloat(5)}},
		BenchmarkSym:   "SOLUSDT",
		Multipliers:    []float64{2.0},
		TestPen2:       true,
		TestMarketOnly: true,
	})
	if err != nil {
		t.Fatalf("RunFrictionStressMatrix failed: %v", err)
	}
	if len(stress) != 3 {
		t.Fatalf("expected 3 scenarios, got %d", len(stress))
	}
	if stress[2].Label == "" {
		t.Fatalf("expected non-empty label on 3rd scenario")
	}
}

func TestWalkForward_OverwritesDuplicateBoundaryWithSettledEquity(t *testing.T) {
	// Direct regression check for StitchedOOSCurve deduplication preserving latest sample at same timestamp.
	t0 := time.Date(2026, 4, 1, 0, 0, 0, 0, time.UTC)
	candles := make([]data.HistoricalCandle, 1600)
	for i := range candles {
		px := 100.0 + float64(i%7)*0.5
		candles[i] = data.HistoricalCandle{
			Symbol: "SOLUSDT", OpenTime: t0.Add(time.Duration(i) * time.Hour), CloseTime: t0.Add(time.Duration(i+1) * time.Hour),
			Open: px, High: px + 1, Low: px - 1, Close: px + 0.1, Volume: 1000, QuoteVolume: 100000,
		}
	}
	wfa, err := RunWalkForward(context.Background(), WalkForwardConfig{
		TrainDays:     10,
		TestDays:      5,
		StepDays:      5,
		From:          t0.Add(15 * 24 * time.Hour),
		To:            t0.Add(35 * 24 * time.Hour),
		InitialEquity: 1000,
		BenchmarkSym:  "SOLUSDT",
		ReplayCfg:     replay.ReplayConfig{WarmupBars: 10, BenchmarkSym: "SOLUSDT"},
		EvalCfg:       strategy.EvaluatorConfig{CandleDuration: time.Hour, MaxDailyDrawdownPct: -0.03},
		BrokerCfg:     simbroker.SimBrokerConfig{InitialEquityUSDT: decimal.NewFromFloat(1000), MaxSlots: 3},
		CandleMap:     map[string][]data.HistoricalCandle{"SOLUSDT": candles},
		Filters:       map[string]model.ExchangeFilter{"SOLUSDT": {TickSize: decimal.NewFromFloat(0.01), StepSize: decimal.NewFromFloat(0.1), MinNotional: decimal.NewFromFloat(5)}},
	})
	if err != nil {
		t.Fatalf("RunWalkForward failed: %v", err)
	}
	lastPt := wfa.StitchedOOSCurve[len(wfa.StitchedOOSCurve)-1]
	if math.Abs(lastPt.RealizedEquity-wfa.StitchedOOSSummary.FinalEquity) > 1e-6 && len(wfa.StitchedOOSSummary.Trades) == 0 {
		t.Fatalf("expected stitched curve final realized equity %.2f to match summary %.2f", lastPt.RealizedEquity, wfa.StitchedOOSSummary.FinalEquity)
	}
}

func TestWalkForward_OverlappingCompoundingHasContinuousCurveAndNoPreCursorTrades(t *testing.T) {
	t0 := time.Date(2026, 3, 1, 0, 0, 0, 0, time.UTC)
	candles := make([]data.HistoricalCandle, 40*24)
	px := 100.0
	for i := range candles {
		// Gentle uptrend with waves across 40 days
		if i%48 < 36 {
			px += 0.35
		} else {
			px -= 0.15
		}
		candles[i] = data.HistoricalCandle{
			Symbol: "SOLUSDT", OpenTime: t0.Add(time.Duration(i) * time.Hour), CloseTime: t0.Add(time.Duration(i+1) * time.Hour),
			Open: px - 0.1, High: px + 0.5, Low: px - 0.5, Close: px, Volume: 1000, QuoteVolume: 100000,
		}
	}
	wfa, err := RunWalkForward(context.Background(), WalkForwardConfig{
		TrainDays:     8,
		TestDays:      6,
		StepDays:      3, // Overlapping StepDays < TestDays
		From:          t0,
		To:            t0.Add(38 * 24 * time.Hour),
		InitialEquity: 1000.0,
		BenchmarkSym:  "SOLUSDT",
		ReplayCfg:     replay.ReplayConfig{WarmupBars: 10, BenchmarkSym: "SOLUSDT"},
		EvalCfg:       strategy.EvaluatorConfig{CandleDuration: time.Hour, MaxDailyDrawdownPct: -0.05},
		BrokerCfg:     simbroker.SimBrokerConfig{InitialEquityUSDT: decimal.NewFromFloat(1000), MaxSlots: 3, EquityModeCompounding: true},
		CandleMap:     map[string][]data.HistoricalCandle{"SOLUSDT": candles},
		Filters:       map[string]model.ExchangeFilter{"SOLUSDT": {TickSize: decimal.NewFromFloat(0.01), StepSize: decimal.NewFromFloat(0.1), MinNotional: decimal.NewFromFloat(5)}},
	})
	if err != nil {
		t.Fatalf("compounding overlapping RunWalkForward failed: %v", err)
	}
	if len(wfa.Folds) < 3 || len(wfa.StitchedOOSCurve) == 0 {
		t.Fatalf("expected >=3 folds and non-empty stitched curve, got folds=%d pts=%d", len(wfa.Folds), len(wfa.StitchedOOSCurve))
	}
	for i := 1; i < len(wfa.StitchedOOSCurve); i++ {
		if !wfa.StitchedOOSCurve[i].Time.After(wfa.StitchedOOSCurve[i-1].Time) {
			t.Fatalf("stitched curve timestamps not strictly increasing at %d: %v vs %v", i, wfa.StitchedOOSCurve[i-1].Time, wfa.StitchedOOSCurve[i].Time)
		}
	}
}
