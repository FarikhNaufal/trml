package validation

import (
	"context"
	"fmt"
	"math"
	"runtime"
	"sort"
	"strconv"
	"strings"
	"sync"

	"trml/internal/backtest/data"
	"trml/internal/backtest/metrics"
	"trml/internal/backtest/replay"
	"trml/internal/backtest/simbroker"
	"trml/internal/model"
	"trml/internal/strategy"
)

// PlateauConfig configures automatic neighbor parameter sensitivity evaluation.
type PlateauConfig struct {
	BaseReplayCfg replay.ReplayConfig
	EvalCfg       strategy.EvaluatorConfig
	BaseBrokerCfg simbroker.SimBrokerConfig
	CandleMap     map[string][]data.HistoricalCandle
	Filters       map[string]model.ExchangeFilter
	BenchmarkSym  string
	DeltaPct      float64
	SleeveFilter  string
	Workers       int
}

// PlateauPoint stores performance metrics for one perturbed parameter neighbor.
type PlateauPoint struct {
	Sleeve         string  `json:"sleeve"`
	Param          string  `json:"param"`
	Direction      string  `json:"direction"`
	BaseValue      string  `json:"base_value"`
	TestValue      string  `json:"test_value"`
	NetPnL         float64 `json:"net_pnl"`
	Sharpe         float64 `json:"sharpe"`
	ProfitFactor   float64 `json:"profit_factor"`
	MTMMaxDDPct    float64 `json:"mtm_max_dd_pct"`
	TotalTrades    int     `json:"total_trades"`
	NetPnLRatio    float64 `json:"net_pnl_ratio"`
	SharpeRatioRel float64 `json:"sharpe_ratio_rel"`
	Positive       bool    `json:"positive"`
	Fragile        bool    `json:"fragile"`
}

// PlateauReport summarizes whether baseline performance sits on a flat parameter plateau or an isolated spike.
type PlateauReport struct {
	Baseline             metrics.BacktestSummary `json:"baseline"`
	DeltaPct             float64                 `json:"delta_pct"`
	SleeveFilter         string                  `json:"sleeve_filter"`
	Neighbors            []PlateauPoint          `json:"neighbors"`
	PlateauScorePct      float64                 `json:"plateau_score_pct"`
	PositiveNeighborPct  float64                 `json:"positive_neighbor_pct"`
	WorstNeighborNetPnL  float64                 `json:"worst_neighbor_net_pnl"`
	MedianNeighborSharpe float64                 `json:"median_neighbor_sharpe"`
	FragileParams        []string                `json:"fragile_params,omitempty"`
	Verdict              string                  `json:"verdict"`
}

type plateauSpec struct {
	sleeve    string
	param     string
	direction string
	baseVal   string
	testVal   string
	evalCfg   strategy.EvaluatorConfig
	brokerCfg simbroker.SimBrokerConfig
}

func scaleIntParam(base int, deltaFrac float64, dir int, minVal int) int {
	scaled := int(math.Round(float64(base) * (1.0 + float64(dir)*deltaFrac)))
	if scaled == base {
		scaled = base + dir
	}
	if scaled < minVal {
		scaled = minVal
	}
	return scaled
}

func scaleFloatParam(base float64, deltaFrac float64, dir int, minVal float64) float64 {
	scaled := base * (1.0 + float64(dir)*deltaFrac)
	if scaled < minVal {
		scaled = minVal
	}
	return scaled
}

func buildPlateauNeighbors(
	baseEval strategy.EvaluatorConfig,
	baseBroker simbroker.SimBrokerConfig,
	deltaPct float64,
	sleeveFilter string,
) []plateauSpec {
	deltaFrac := deltaPct / 100.0
	filter := strings.ToUpper(strings.TrimSpace(sleeveFilter))
	if filter == "" {
		filter = "ALL"
	}

	wantSleeve := func(tag string, enabled bool) bool {
		if !enabled {
			return false
		}
		return filter == "ALL" || filter == tag
	}

	var specs []plateauSpec
	dirs := []int{-1, 1}
	dirLabel := func(d int) string {
		if d < 0 {
			return fmt.Sprintf("-%.0f%%", deltaPct)
		}
		return fmt.Sprintf("+%.0f%%", deltaPct)
	}

	addEMAPairSleeve := func(
		tag, stratID string,
		slv strategy.DuoSleeveConfig,
		assign func(*strategy.EvaluatorConfig, strategy.DuoSleeveConfig),
	) {
		if !wantSleeve(tag, slv.Enabled) {
			return
		}
		if slv.EMAFast > 0 {
			for _, d := range dirs {
				tv := scaleIntParam(slv.EMAFast, deltaFrac, d, 2)
				if tv == slv.EMAFast || (slv.EMASlow > 0 && tv >= slv.EMASlow) {
					continue
				}
				eCfg := baseEval
				ns := slv
				ns.EMAFast = tv
				assign(&eCfg, ns)
				bCfg := baseBroker
				bCfg.StrategyExitProfiles = cloneExitProfiles(baseBroker.StrategyExitProfiles)
				specs = append(specs, plateauSpec{
					sleeve: tag, param: "EMAFast", direction: dirLabel(d),
					baseVal: strconv.Itoa(slv.EMAFast), testVal: strconv.Itoa(tv), evalCfg: eCfg, brokerCfg: bCfg,
				})
			}
		}
		if slv.EMASlow > 0 {
			for _, d := range dirs {
				tv := scaleIntParam(slv.EMASlow, deltaFrac, d, max(3, slv.EMAFast+1))
				if tv == slv.EMASlow || tv <= slv.EMAFast {
					continue
				}
				eCfg := baseEval
				ns := slv
				ns.EMASlow = tv
				assign(&eCfg, ns)
				bCfg := baseBroker
				bCfg.StrategyExitProfiles = cloneExitProfiles(baseBroker.StrategyExitProfiles)
				specs = append(specs, plateauSpec{
					sleeve: tag, param: "EMASlow", direction: dirLabel(d),
					baseVal: strconv.Itoa(slv.EMASlow), testVal: strconv.Itoa(tv), evalCfg: eCfg, brokerCfg: bCfg,
				})
			}
		}
		specs = appendCommonSleeveNeighbors(specs, tag, stratID, slv, baseEval, baseBroker, deltaPct, deltaFrac, dirs, dirLabel, assign)
	}

	addBreakoutSleeve := func(
		tag, stratID string,
		slv strategy.DuoSleeveConfig,
		assign func(*strategy.EvaluatorConfig, strategy.DuoSleeveConfig),
	) {
		if !wantSleeve(tag, slv.Enabled) {
			return
		}
		if slv.HighLookback > 0 {
			for _, d := range dirs {
				tv := scaleIntParam(slv.HighLookback, deltaFrac, d, 3)
				if tv == slv.HighLookback {
					continue
				}
				eCfg := baseEval
				ns := slv
				ns.HighLookback = tv
				assign(&eCfg, ns)
				bCfg := baseBroker
				bCfg.StrategyExitProfiles = cloneExitProfiles(baseBroker.StrategyExitProfiles)
				specs = append(specs, plateauSpec{
					sleeve: tag, param: "HighLookback", direction: dirLabel(d),
					baseVal: strconv.Itoa(slv.HighLookback), testVal: strconv.Itoa(tv), evalCfg: eCfg, brokerCfg: bCfg,
				})
			}
		}
		if slv.EMATrend > 0 {
			for _, d := range dirs {
				tv := scaleIntParam(slv.EMATrend, deltaFrac, d, 5)
				if tv == slv.EMATrend {
					continue
				}
				eCfg := baseEval
				ns := slv
				ns.EMATrend = tv
				assign(&eCfg, ns)
				bCfg := baseBroker
				bCfg.StrategyExitProfiles = cloneExitProfiles(baseBroker.StrategyExitProfiles)
				specs = append(specs, plateauSpec{
					sleeve: tag, param: "EMATrend", direction: dirLabel(d),
					baseVal: strconv.Itoa(slv.EMATrend), testVal: strconv.Itoa(tv), evalCfg: eCfg, brokerCfg: bCfg,
				})
			}
		}
		specs = appendCommonSleeveNeighbors(specs, tag, stratID, slv, baseEval, baseBroker, deltaPct, deltaFrac, dirs, dirLabel, assign)
	}

	addEMAPairSleeve("SLV2", strategy.StrategyIDSLV2CTA4hLong, baseEval.SLV2, func(ec *strategy.EvaluatorConfig, ns strategy.DuoSleeveConfig) {
		ec.SLV2 = ns
	})
	addEMAPairSleeve("SLV3", strategy.StrategyIDSLV3Trend2hShort, baseEval.SLV3, func(ec *strategy.EvaluatorConfig, ns strategy.DuoSleeveConfig) {
		ec.SLV3 = ns
	})
	addBreakoutSleeve("SLV6", strategy.StrategyIDSLV6H8TrendLong, baseEval.SLV6, func(ec *strategy.EvaluatorConfig, ns strategy.DuoSleeveConfig) {
		ec.SLV6 = ns
	})
	addBreakoutSleeve("SLV7", strategy.StrategyIDSLV7Idio8hShort, baseEval.SLV7, func(ec *strategy.EvaluatorConfig, ns strategy.DuoSleeveConfig) {
		ec.SLV7 = ns
	})

	return specs
}

func appendCommonSleeveNeighbors(
	specs []plateauSpec,
	tag, stratID string,
	slv strategy.DuoSleeveConfig,
	baseEval strategy.EvaluatorConfig,
	baseBroker simbroker.SimBrokerConfig,
	_ float64,
	deltaFrac float64,
	dirs []int,
	dirLabel func(int) string,
	assign func(*strategy.EvaluatorConfig, strategy.DuoSleeveConfig),
) []plateauSpec {
	if slv.MinER20 > 0 {
		for _, d := range dirs {
			tv := scaleFloatParam(slv.MinER20, deltaFrac, d, 0.01)
			if tv == slv.MinER20 {
				continue
			}
			eCfg := baseEval
			ns := slv
			ns.MinER20 = tv
			assign(&eCfg, ns)
			bCfg := baseBroker
			bCfg.StrategyExitProfiles = cloneExitProfiles(baseBroker.StrategyExitProfiles)
			specs = append(specs, plateauSpec{
				sleeve: tag, param: "MinER20", direction: dirLabel(d),
				baseVal: fmt.Sprintf("%.4f", slv.MinER20), testVal: fmt.Sprintf("%.4f", tv), evalCfg: eCfg, brokerCfg: bCfg,
			})
		}
	}
	if slv.SLATRMultiplier > 0 {
		for _, d := range dirs {
			tv := scaleFloatParam(slv.SLATRMultiplier, deltaFrac, d, 0.5)
			if tv == slv.SLATRMultiplier {
				continue
			}
			eCfg := baseEval
			ns := slv
			ns.SLATRMultiplier = tv
			assign(&eCfg, ns)
			bCfg := baseBroker
			bCfg.StrategyExitProfiles = cloneExitProfiles(baseBroker.StrategyExitProfiles)
			specs = append(specs, plateauSpec{
				sleeve: tag, param: "SLATRMultiplier", direction: dirLabel(d),
				baseVal: fmt.Sprintf("%.3f", slv.SLATRMultiplier), testVal: fmt.Sprintf("%.3f", tv), evalCfg: eCfg, brokerCfg: bCfg,
			})
		}
	}
	if slv.TrailingDistanceATR > 0 {
		for _, d := range dirs {
			tv := scaleFloatParam(slv.TrailingDistanceATR, deltaFrac, d, 0.2)
			if tv == slv.TrailingDistanceATR {
				continue
			}
			eCfg := baseEval
			ns := slv
			ns.TrailingDistanceATR = tv
			assign(&eCfg, ns)
			bCfg := baseBroker
			bCfg.StrategyExitProfiles = cloneExitProfiles(baseBroker.StrategyExitProfiles)
			if bCfg.StrategyExitProfiles != nil {
				if prof, ok := bCfg.StrategyExitProfiles[stratID]; ok {
					prof.TrailingDistanceATR = tv
					bCfg.StrategyExitProfiles[stratID] = prof
				}
			}
			specs = append(specs, plateauSpec{
				sleeve: tag, param: "TrailingDistanceATR", direction: dirLabel(d),
				baseVal: fmt.Sprintf("%.3f", slv.TrailingDistanceATR), testVal: fmt.Sprintf("%.3f", tv), evalCfg: eCfg, brokerCfg: bCfg,
			})
		}
	}
	return specs
}

// RunPlateauAnalysis perturbs each enabled sleeve's key parameters by ±DeltaPct
// and scores whether the baseline sits on a robust parameter plateau.
func RunPlateauAnalysis(ctx context.Context, cfg PlateauConfig) (PlateauReport, error) {
	if cfg.DeltaPct <= 0 {
		cfg.DeltaPct = 20.0
	}
	if cfg.SleeveFilter == "" {
		cfg.SleeveFilter = "all"
	}
	if cfg.Workers <= 0 {
		cfg.Workers = min(8, runtime.NumCPU())
		if cfg.Workers < 1 {
			cfg.Workers = 1
		}
	}
	bench := cfg.BenchmarkSym
	if bench == "" {
		bench = "BTCUSDT"
	}

	baseReplayCfg := cfg.BaseReplayCfg
	if len(baseReplayCfg.PrecomputedTimeline) == 0 {
		baseReplayCfg.PrecomputedTimeline = replay.BuildTimeline(cfg.CandleMap)
	}

	baseline, err := runSingleReplaySummary(ctx, baseReplayCfg, cfg.EvalCfg, cfg.BaseBrokerCfg, cfg.CandleMap, cfg.Filters, bench)
	if err != nil {
		return PlateauReport{}, fmt.Errorf("plateau baseline failed: %w", err)
	}

	specs := buildPlateauNeighbors(cfg.EvalCfg, cfg.BaseBrokerCfg, cfg.DeltaPct, cfg.SleeveFilter)
	rep := PlateauReport{
		Baseline:     baseline,
		DeltaPct:     cfg.DeltaPct,
		SleeveFilter: cfg.SleeveFilter,
		Neighbors:    make([]PlateauPoint, len(specs)),
	}
	if len(specs) == 0 {
		rep.Verdict = classifyPlateauVerdict(baseline.TotalNetPnL, 0, 0)
		return rep, nil
	}

	runCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	jobs := make(chan int, len(specs))
	for i := range specs {
		jobs <- i
	}
	close(jobs)

	var (
		wg       sync.WaitGroup
		errMu    sync.Mutex
		firstErr error
	)
	workers := min(cfg.Workers, len(specs))
	if workers < 1 {
		workers = 1
	}

	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for idx := range jobs {
				if runCtx.Err() != nil {
					return
				}
				sp := specs[idx]
				sum, runErr := runSingleReplaySummary(runCtx, baseReplayCfg, sp.evalCfg, sp.brokerCfg, cfg.CandleMap, cfg.Filters, bench)
				if runErr != nil {
					errMu.Lock()
					if firstErr == nil {
						firstErr = fmt.Errorf("plateau neighbor %s.%s %s failed: %w", sp.sleeve, sp.param, sp.direction, runErr)
						cancel()
					}
					errMu.Unlock()
					return
				}
				pnlRatio := 0.0
				if baseline.TotalNetPnL != 0 {
					pnlRatio = sum.TotalNetPnL / math.Abs(baseline.TotalNetPnL)
				}
				srRatio := 0.0
				if baseline.SharpeRatio > 0 {
					srRatio = sum.SharpeRatio / baseline.SharpeRatio
				}
				positive := sum.TotalNetPnL > 0
				fragile := sum.TotalNetPnL <= 0 || (baseline.SharpeRatio > 0 && sum.SharpeRatio < 0.60*baseline.SharpeRatio)

				rep.Neighbors[idx] = PlateauPoint{
					Sleeve:         sp.sleeve,
					Param:          sp.param,
					Direction:      sp.direction,
					BaseValue:      sp.baseVal,
					TestValue:      sp.testVal,
					NetPnL:         sum.TotalNetPnL,
					Sharpe:         sum.SharpeRatio,
					ProfitFactor:   sum.ProfitFactor,
					MTMMaxDDPct:    sum.MTMMaxDrawdownPct,
					TotalTrades:    sum.TotalTrades,
					NetPnLRatio:    pnlRatio,
					SharpeRatioRel: srRatio,
					Positive:       positive,
					Fragile:        fragile,
				}
			}
		}()
	}
	wg.Wait()

	if firstErr != nil {
		return PlateauReport{}, firstErr
	}
	if ctx.Err() != nil {
		return PlateauReport{}, ctx.Err()
	}

	sharpes := make([]float64, len(rep.Neighbors))
	var posCount, plateauOK int
	fragileSet := make(map[string]bool)
	worstPnL := rep.Neighbors[0].NetPnL

	for i, nb := range rep.Neighbors {
		sharpes[i] = nb.Sharpe
		if nb.NetPnL < worstPnL {
			worstPnL = nb.NetPnL
		}
		if nb.Positive {
			posCount++
		}
		if nb.NetPnL > 0 && nb.ProfitFactor >= 1.0 && (baseline.SharpeRatio <= 0 || nb.Sharpe >= 0.50*baseline.SharpeRatio) {
			plateauOK++
		}
		if nb.Fragile {
			fragileSet[nb.Sleeve+"."+nb.Param] = true
		}
	}
	sort.Float64s(sharpes)

	n := float64(len(rep.Neighbors))
	rep.PlateauScorePct = (float64(plateauOK) / n) * 100.0
	rep.PositiveNeighborPct = (float64(posCount) / n) * 100.0
	rep.WorstNeighborNetPnL = worstPnL
	rep.MedianNeighborSharpe = percentileSorted(sharpes, 0.50)
	for k := range fragileSet {
		rep.FragileParams = append(rep.FragileParams, k)
	}
	sort.Strings(rep.FragileParams)
	rep.Verdict = classifyPlateauVerdict(baseline.TotalNetPnL, rep.PlateauScorePct, rep.PositiveNeighborPct)
	return rep, nil
}

func classifyPlateauVerdict(baseNetPnL, plateauScorePct, posNeighborPct float64) string {
	if baseNetPnL <= 0 {
		return "BASELINE_NEGATIVE"
	}
	if plateauScorePct >= 75.0 && posNeighborPct >= 85.0 {
		return "PLATEAU"
	}
	if posNeighborPct >= 60.0 {
		return "NARROW_RIDGE"
	}
	return "SPIKE_OVERFIT"
}
