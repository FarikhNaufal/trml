package validation

import (
	"context"
	"fmt"
	"math"
	"runtime"
	"sort"
	"time"

	"github.com/shopspring/decimal"
	"trml/internal/backtest/data"
	"trml/internal/backtest/metrics"
	"trml/internal/backtest/replay"
	"trml/internal/backtest/simbroker"
	"trml/internal/model"
	"trml/internal/strategy"
)

// WalkForwardConfig configures rolling In-Sample / Out-of-Sample window validation.
type WalkForwardConfig struct {
	TrainDays     int
	TestDays      int
	StepDays      int
	From          time.Time
	To            time.Time
	InitialEquity float64
	BenchmarkSym  string
	ReplayCfg     replay.ReplayConfig
	EvalCfg       strategy.EvaluatorConfig
	BrokerCfg     simbroker.SimBrokerConfig
	CandleMap     map[string][]data.HistoricalCandle
	Filters       map[string]model.ExchangeFilter
}

// WalkForwardFold stores one rolling IS + OOS fold comparison and verdict.
type WalkForwardFold struct {
	FoldIndex      int                     `json:"fold_index"`
	ISFrom         time.Time               `json:"is_from"`
	ISTo           time.Time               `json:"is_to"`
	OOSFrom        time.Time               `json:"oos_from"`
	OOSTo          time.Time               `json:"oos_to"`
	ISSummary      metrics.BacktestSummary `json:"is_summary"`
	OOSSummary     metrics.BacktestSummary `json:"oos_summary"`
	DegradationPct float64                 `json:"degradation_pct"`
	Verdict        string                  `json:"verdict"`
}

// WalkForwardReport aggregates stitched Out-of-Sample performance across all rolling folds.
type WalkForwardReport struct {
	Folds                []WalkForwardFold       `json:"folds"`
	StitchedOOSSummary   metrics.BacktestSummary `json:"stitched_oos_summary"`
	StitchedOOSCurve     []simbroker.EquityPoint `json:"stitched_oos_curve,omitempty"`
	MeanDegradationPct   float64                 `json:"mean_degradation_pct"`
	MedianDegradationPct float64                 `json:"median_degradation_pct"`
	PositiveOOSFolds     int                     `json:"positive_oos_folds"`
	PositiveOOSFoldPct   float64                 `json:"positive_oos_fold_pct"`
	OverallVerdict       string                  `json:"overall_verdict"`
}

// RunWalkForward executes rolling IS/OOS validation folds over windowed chunks to prevent look-ahead
// and release per-fold buffers deterministically after each window.
func RunWalkForward(ctx context.Context, cfg WalkForwardConfig) (WalkForwardReport, error) {
	if cfg.TrainDays <= 0 {
		cfg.TrainDays = 45
	}
	if cfg.TestDays <= 0 {
		cfg.TestDays = 15
	}
	if cfg.StepDays <= 0 {
		cfg.StepDays = cfg.TestDays
	}
	if cfg.BenchmarkSym == "" {
		cfg.BenchmarkSym = "BTCUSDT"
	}
	initEq := cfg.InitialEquity
	if initEq <= 0 {
		initEq, _ = cfg.BrokerCfg.InitialEquityUSDT.Float64()
		if initEq <= 0 {
			initEq = 125.0
		}
	}

	barDur := cfg.EvalCfg.CandleDuration
	if barDur <= 0 {
		barDur = 15 * time.Minute
	}
	warmupBars := cfg.ReplayCfg.WarmupBars
	if warmupBars <= 0 {
		warmupBars = 200
	}
	warmupLead := time.Duration(warmupBars) * barDur
	if cfg.EvalCfg.SLV2.Enabled || cfg.EvalCfg.SLV3.Enabled || cfg.EvalCfg.SLV4.Enabled || cfg.EvalCfg.SLV5.Enabled || cfg.EvalCfg.SLV6.Enabled {
		duoLead := time.Duration(strategy.SLV2HistoryCap) * 4 * time.Hour
		if warmupLead < duoLead {
			warmupLead = duoLead
		}
	}

	var (
		folds             []WalkForwardFold
		stitchedTrades    []simbroker.SimTradeRecord
		stitchedCurve     []simbroker.EquityPoint
		seenCurveIdx      = make(map[int64]int)
		seenTradeKeys     = make(map[string]bool)
		stitchedCursor    time.Time
		runningOOSCapital = initEq
		aggAudit          metrics.ExecutionAudit
		hasAggAudit       bool
		sumDegrad         float64
		scoredFolds       int
		foldIdx           int
	)
	compounding := cfg.BrokerCfg.EquityModeCompounding

	cursor := cfg.From
	trainDur := time.Duration(cfg.TrainDays) * 24 * time.Hour
	testDur := time.Duration(cfg.TestDays) * 24 * time.Hour
	stepDur := time.Duration(cfg.StepDays) * 24 * time.Hour

	for {
		select {
		case <-ctx.Done():
			return WalkForwardReport{}, ctx.Err()
		default:
		}

		isFrom := cursor
		isTo := isFrom.Add(trainDur).Add(-time.Second)
		oosFrom := isFrom.Add(trainDur)
		oosTo := oosFrom.Add(testDur).Add(-time.Second)
		if oosTo.After(cfg.To) {
			break
		}

		isSum, _, _, err := runWindowedSlice(ctx, cfg, isFrom, isTo, warmupLead, warmupBars, initEq)
		if err != nil {
			return WalkForwardReport{}, fmt.Errorf("fold %d IS failed: %w", foldIdx, err)
		}
		var oosSum metrics.BacktestSummary
		var oosTrades []simbroker.SimTradeRecord
		var oosCurve []simbroker.EquityPoint
		foldStartEq := initEq
		if compounding {
			foldStartEq = runningOOSCapital
		}
		if compounding && runningOOSCapital <= 0 {
			oosSum = metrics.BacktestSummary{InitialEquity: 0, FinalEquity: 0, SampleWarning: true}
		} else {
			oosSum, oosTrades, oosCurve, err = runWindowedSlice(ctx, cfg, oosFrom, oosTo, warmupLead, warmupBars, foldStartEq)
			if err != nil {
				return WalkForwardReport{}, fmt.Errorf("fold %d OOS failed: %w", foldIdx, err)
			}
		}

		degrad, verdict := scoreFoldDegradation(isSum.ExpectancyUSDT, oosSum.ExpectancyUSDT, oosSum.TotalTrades)
		if verdict != "NO_OOS_TRADES" {
			sumDegrad += degrad
			scoredFolds++
		}
		folds = append(folds, WalkForwardFold{
			FoldIndex:      foldIdx,
			ISFrom:         isFrom,
			ISTo:           isTo,
			OOSFrom:        oosFrom,
			OOSTo:          oosTo,
			ISSummary:      isSum,
			OOSSummary:     oosSum,
			DegradationPct: degrad,
			Verdict:        verdict,
		})

		oosToExcl := oosTo.Add(time.Second)
		prevCursor := stitchedCursor
		isOverlapFold := !prevCursor.IsZero() && prevCursor.After(oosFrom)
		for _, tr := range oosTrades {
			if isOverlapFold && tr.EntryTime.Before(prevCursor) {
				continue
			}
			tKey := fmt.Sprintf("%s|%s|%d", tr.Symbol, tr.Side, tr.EntryTime.UnixMilli())
			if seenTradeKeys[tKey] {
				continue
			}
			seenTradeKeys[tKey] = true
			stitchedTrades = append(stitchedTrades, tr)
		}

		curveOffset := 0.0
		curveScale := 1.0
		if len(stitchedCurve) > 0 {
			stitchedLastEq := stitchedCurve[len(stitchedCurve)-1].RealizedEquity
			foldAnchorEq := foldStartEq
			if isOverlapFold {
				for _, pt := range oosCurve {
					if !pt.Time.After(prevCursor) {
						foldAnchorEq = pt.RealizedEquity
					}
				}
			}
			if !compounding {
				curveOffset = stitchedLastEq - foldAnchorEq
			} else if foldAnchorEq > 0 {
				curveScale = stitchedLastEq / foldAnchorEq
			}
		}

		for _, pt := range oosCurve {
			if !pt.Time.Before(oosFrom) && pt.Time.Before(oosToExcl) {
				if !prevCursor.IsZero() && !pt.Time.After(prevCursor) {
					continue
				}
				tsMs := pt.Time.UnixMilli()
				shifted := pt
				if !compounding {
					shifted.RealizedEquity += curveOffset
					shifted.EffectiveEquity += curveOffset
				} else {
					shifted.RealizedEquity *= curveScale
					shifted.EffectiveEquity *= curveScale
				}
				if prevIdx, exists := seenCurveIdx[tsMs]; exists {
					// Preserve the latest sample at identical timestamp (e.g., post WINDOW_END_SETTLE point).
					stitchedCurve[prevIdx] = shifted
					continue
				}
				seenCurveIdx[tsMs] = len(stitchedCurve)
				stitchedCurve = append(stitchedCurve, shifted)
			}
		}
		if oosToExcl.After(stitchedCursor) {
			stitchedCursor = oosToExcl
		}
		if compounding {
			if len(stitchedCurve) > 0 {
				if lastStitched := stitchedCurve[len(stitchedCurve)-1].RealizedEquity; lastStitched > 0 {
					runningOOSCapital = lastStitched
				} else {
					runningOOSCapital = 0
				}
			} else if oosSum.FinalEquity > 0 {
				runningOOSCapital = oosSum.FinalEquity
			} else {
				runningOOSCapital = 0
			}
		}
		if ea := oosSum.ExecutionAudit; ea != nil {
			hasAggAudit = true
			aggAudit.Submitted += ea.Submitted
			aggAudit.Filled += ea.Filled
			aggAudit.MarketFilled += ea.MarketFilled
			aggAudit.TimedOut += ea.TimedOut
			aggAudit.LimitVolRejected += ea.LimitVolRejected
			aggAudit.Repegged += ea.Repegged
			aggAudit.RepegAborted += ea.RepegAborted
			aggAudit.UnsplittableTP1 += ea.UnsplittableTP1
			aggAudit.SLFirstConflicts += ea.SLFirstConflicts
			aggAudit.DelistSettled += ea.DelistSettled
			aggAudit.FundingSettlements += ea.FundingSettlements
			aggAudit.LiquidatedCount += ea.LiquidatedCount
			aggAudit.SubBarExecCount += ea.SubBarExecCount
			aggAudit.DelistForceClosed += ea.DelistForceClosed
			aggAudit.DataGapHoldBars += ea.DataGapHoldBars
		}

		runtime.GC()
		foldIdx++
		cursor = cursor.Add(stepDur)
	}

	if len(folds) == 0 {
		return WalkForwardReport{}, fmt.Errorf(
			"date range %s..%s too short for TrainDays=%d + TestDays=%d",
			cfg.From.Format("2006-01-02"), cfg.To.Format("2006-01-02"), cfg.TrainDays, cfg.TestDays,
		)
	}

	var finalAudit *metrics.ExecutionAudit
	if hasAggAudit {
		finalAudit = &aggAudit
	}

	sort.Slice(stitchedCurve, func(i, j int) bool {
		return stitchedCurve[i].Time.Before(stitchedCurve[j].Time)
	})
	stitchedSummary := metrics.CalculateMetricsV2(
		stitchedTrades, stitchedCurve, initEq, cfg.CandleMap[cfg.BenchmarkSym], finalAudit,
	)
	meanDegrad := 0.0
	if scoredFolds > 0 {
		meanDegrad = sumDegrad / float64(scoredFolds)
	}
	medianDegrad, posFolds, posFoldPct := summarizeWalkForwardFolds(folds)
	overallVerdict := classifyOverallWFA(folds, stitchedSummary, medianDegrad)

	return WalkForwardReport{
		Folds:                folds,
		StitchedOOSSummary:   stitchedSummary,
		StitchedOOSCurve:     stitchedCurve,
		MeanDegradationPct:   meanDegrad,
		MedianDegradationPct: medianDegrad,
		PositiveOOSFolds:     posFolds,
		PositiveOOSFoldPct:   posFoldPct,
		OverallVerdict:       overallVerdict,
	}, nil
}

func runWindowedSlice(
	ctx context.Context,
	cfg WalkForwardConfig,
	winFrom, winTo time.Time,
	warmupLead time.Duration,
	warmupBars int,
	equity float64,
) (metrics.BacktestSummary, []simbroker.SimTradeRecord, []simbroker.EquityPoint, error) {
	sliceStart := winFrom.Add(-warmupLead)
	winToExcl := winTo.Add(time.Second)
	winSliceTo := winToExcl.Add(-time.Millisecond)
	winCandles := sliceCandlesWindow(cfg.CandleMap, sliceStart, winSliceTo)
	if len(winCandles) == 0 {
		return metrics.BacktestSummary{InitialEquity: equity, FinalEquity: equity, SampleWarning: true}, nil, nil, nil
	}

	winExec := sliceCandlesWindow(cfg.ReplayCfg.ExecCandleMap, sliceStart, winSliceTo)

	rCfg := cfg.ReplayCfg
	rCfg.WarmupBars = countWarmupBars(winCandles, winFrom, warmupBars)
	rCfg.ExecCandleMap = winExec
	rCfg.SettleOpenPositionsAtEnd = true

	bCfg := cfg.BrokerCfg
	bCfg.InitialEquityUSDT = decimal.NewFromFloat(equity)

	sim := simbroker.NewSimBroker(bCfg)
	eng := replay.NewReplayEngine(rCfg, cfg.EvalCfg, sim, winCandles, cfg.Filters)
	if err := eng.Run(ctx); err != nil {
		return metrics.BacktestSummary{}, nil, nil, err
	}

	// Only attribute trades and equity curve samples inside [winFrom..winToExcl) (exclude warm-up leakage).
	var filteredTrades []simbroker.SimTradeRecord
	for _, tr := range sim.ClosedTrades {
		if !tr.EntryTime.Before(winFrom) && tr.EntryTime.Before(winToExcl) {
			filteredTrades = append(filteredTrades, tr)
		}
	}
	var filteredCurve []simbroker.EquityPoint
	for _, pt := range sim.EquityCurve {
		if !pt.Time.Before(winFrom) && pt.Time.Before(winToExcl) {
			filteredCurve = append(filteredCurve, pt)
		}
	}

	execAudit := &metrics.ExecutionAudit{
		SimExecutionStats: sim.Stats,
		SubBarExecCount:   eng.Stats.SubBarExecCount,
		DelistForceClosed: eng.Stats.DelistForceClosed,
	}
	summary := metrics.CalculateMetricsV2(
		filteredTrades, filteredCurve, equity, winCandles[cfg.BenchmarkSym], execAudit,
	)
	return summary, filteredTrades, filteredCurve, nil
}

func sliceCandlesWindow(src map[string][]data.HistoricalCandle, from, to time.Time) map[string][]data.HistoricalCandle {
	if len(src) == 0 {
		return nil
	}
	out := make(map[string][]data.HistoricalCandle, len(src))
	for sym, bars := range src {
		var sliced []data.HistoricalCandle
		for _, c := range bars {
			if c.CloseTime.Before(from) || c.OpenTime.After(to) {
				continue
			}
			sliced = append(sliced, c)
		}
		if len(sliced) > 0 {
			out[sym] = sliced
		}
	}
	return out
}

func countWarmupBars(winCandles map[string][]data.HistoricalCandle, winFrom time.Time, fallbackWarmup int) int {
	timelineWarm := make(map[int64]struct{})
	for _, bars := range winCandles {
		for _, c := range bars {
			if c.CloseTime.Before(winFrom) {
				timelineWarm[c.CloseTime.UnixMilli()] = struct{}{}
			}
		}
	}
	if len(timelineWarm) > 0 {
		return len(timelineWarm)
	}
	return fallbackWarmup
}

func scoreFoldDegradation(isExp, oosExp float64, oosTrades int) (degradPct float64, verdict string) {
	if oosTrades == 0 {
		return 0, "NO_OOS_TRADES"
	}
	if isExp <= 0 {
		if oosExp > 0 {
			return 0, "WARNING"
		}
		return 100.0, "OVERFIT"
	}
	degradPct = (1.0 - (oosExp / isExp)) * 100.0
	if math.IsNaN(degradPct) || math.IsInf(degradPct, 0) {
		degradPct = 100.0
	}
	if degradPct > 200.0 {
		degradPct = 200.0
	} else if degradPct < -200.0 {
		degradPct = -200.0
	}
	switch {
	case oosExp <= 0 || degradPct > 40.0:
		return degradPct, "OVERFIT"
	case degradPct > 25.0 || oosTrades < 5:
		return degradPct, "WARNING"
	default:
		return degradPct, "PASS"
	}
}

func summarizeWalkForwardFolds(folds []WalkForwardFold) (medianDegrad float64, posFolds int, posFoldPct float64) {
	if len(folds) == 0 {
		return 0, 0, 0
	}
	activeDegrads := make([]float64, 0, len(folds))
	allDegrads := make([]float64, 0, len(folds))
	for _, f := range folds {
		allDegrads = append(allDegrads, f.DegradationPct)
		if f.OOSSummary.TotalTrades > 0 {
			activeDegrads = append(activeDegrads, f.DegradationPct)
		}
		if f.OOSSummary.TotalNetPnL > 0 {
			posFolds++
		}
	}
	src := activeDegrads
	if len(src) == 0 {
		src = allDegrads
	}
	sort.Float64s(src)
	mid := len(src) / 2
	if len(src)%2 == 0 {
		medianDegrad = (src[mid-1] + src[mid]) / 2.0
	} else {
		medianDegrad = src[mid]
	}
	posFoldPct = (float64(posFolds) / float64(len(folds))) * 100.0
	return medianDegrad, posFolds, posFoldPct
}

func classifyOverallWFA(folds []WalkForwardFold, stitched metrics.BacktestSummary, meanDegrad float64) string {
	overfitCount := 0
	for _, f := range folds {
		if f.Verdict == "OVERFIT" {
			overfitCount++
		}
	}
	if stitched.ExpectancyUSDT <= 0 || overfitCount > len(folds)/2 || meanDegrad > 40.0 {
		return "OVERFIT"
	}
	if overfitCount > 0 || meanDegrad > 25.0 || stitched.TotalTrades < 20 {
		return "WARNING"
	}
	return "PASS"
}
