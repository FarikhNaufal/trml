package validation

import (
	"context"
	"fmt"
	"math/rand"
	"runtime"
	"sort"
	"sync"

	"trml/internal/backtest/data"
	"trml/internal/backtest/metrics"
	"trml/internal/backtest/replay"
	"trml/internal/backtest/simbroker"
	"trml/internal/broker/protection"
	"trml/internal/model"
	"trml/internal/strategy"
)

// TortureConfig configures adversarial OHLCV perturbation and execution jitter testing.
type TortureConfig struct {
	BaseReplayCfg   replay.ReplayConfig
	EvalCfg         strategy.EvaluatorConfig
	BaseBrokerCfg   simbroker.SimBrokerConfig
	CandleMap       map[string][]data.HistoricalCandle
	Filters         map[string]model.ExchangeFilter
	BenchmarkSym    string
	Iterations      int
	Seed            int64
	Workers         int
	PriceJitterBps  float64
	BarDropProb     float64
	ExtraLatencyBps float64
	TestDelayBar2   bool
}

// TortureConfigSummary records the exact perturbation settings used for a TortureReport.
type TortureConfigSummary struct {
	Iterations      int     `json:"iterations"`
	Seed            int64   `json:"seed"`
	PriceJitterBps  float64 `json:"price_jitter_bps"`
	BarDropProb     float64 `json:"bar_drop_prob"`
	ExtraLatencyBps float64 `json:"extra_latency_bps"`
	TestDelayBar2   bool    `json:"test_delay_bar_2"`
}

// TortureRunResult stores metrics from one perturbed simulation run.
type TortureRunResult struct {
	Seed            int64   `json:"seed"`
	ExtraLatencyBps float64 `json:"extra_latency_bps"`
	DroppedBars     int     `json:"dropped_bars"`
	NetPnL          float64 `json:"net_pnl"`
	Sharpe          float64 `json:"sharpe"`
	ProfitFactor    float64 `json:"profit_factor"`
	MTMMaxDDPct     float64 `json:"mtm_max_dd_pct"`
	TotalTrades     int     `json:"total_trades"`
}

// TortureReport summarizes adversarial robustness relative to an unperturbed baseline.
type TortureReport struct {
	Baseline           metrics.BacktestSummary  `json:"baseline"`
	DelayBar2Summary   *metrics.BacktestSummary `json:"delay_bar_2_summary,omitempty"`
	Config             TortureConfigSummary     `json:"config"`
	Runs               []TortureRunResult       `json:"runs"`
	MedianNetPnL       float64                  `json:"median_net_pnl"`
	P10NetPnL          float64                  `json:"p10_net_pnl"`
	P25NetPnL          float64                  `json:"p25_net_pnl"`
	WorstNetPnL        float64                  `json:"worst_net_pnl"`
	MeanNetPnL         float64                  `json:"mean_net_pnl"`
	MedianSharpe       float64                  `json:"median_sharpe"`
	P10Sharpe          float64                  `json:"p10_sharpe"`
	WorstSharpe        float64                  `json:"worst_sharpe"`
	MedianProfitFactor float64                  `json:"median_profit_factor"`
	WorstMTMMaxDDPct   float64                  `json:"worst_mtm_max_dd_pct"`
	SurvivalRatePct    float64                  `json:"survival_rate_pct"`
	SharpeRetentionPct float64                  `json:"sharpe_retention_pct"`
	Verdict            string                   `json:"verdict"`
}

func cloneExitProfiles(src map[string]protection.StrategyExitProfile) map[string]protection.StrategyExitProfile {
	if src == nil {
		return nil
	}
	dst := make(map[string]protection.StrategyExitProfile, len(src))
	for k, v := range src {
		dst[k] = v
	}
	return dst
}

func clampFloat(v, lo, hi float64) float64 {
	if v < lo {
		return lo
	}
	if v > hi {
		return hi
	}
	return v
}

// PerturbCandleMap returns a deterministically jittered deep copy of src with bounded OHLCV noise
// and optional random bar drops on non-benchmark symbols. Never mutates src.
// Uses replay.SymbolPerturbSeed + replay.PerturbCandleWithRNG so materialized and streaming perturbation match 100%.
func PerturbCandleMap(
	src map[string][]data.HistoricalCandle,
	benchmarkSym string,
	priceJitterBps float64,
	barDropProb float64,
	seed int64,
) (map[string][]data.HistoricalCandle, int) {
	if benchmarkSym == "" {
		benchmarkSym = "BTCUSDT"
	}
	if priceJitterBps < 0 {
		priceJitterBps = 0
	}
	barDropProb = clampFloat(barDropProb, 0.0, 0.5)

	syms := make([]string, 0, len(src))
	for sym := range src {
		syms = append(syms, sym)
	}
	sort.Strings(syms)

	sigma := priceJitterBps / 10000.0
	out := make(map[string][]data.HistoricalCandle, len(src))
	dropped := 0

	for _, sym := range syms {
		rng := rand.New(rand.NewSource(replay.SymbolPerturbSeed(seed, sym)))
		bars := src[sym]
		dst := make([]data.HistoricalCandle, 0, len(bars))
		canDrop := barDropProb > 0 && sym != benchmarkSym

		for _, c := range bars {
			if canDrop && rng.Float64() < barDropProb {
				dropped++
				continue
			}
			if sigma > 0 {
				c = replay.PerturbCandleWithRNG(c, rng, sigma)
			}
			dst = append(dst, c)
		}
		out[sym] = dst
	}

	return out, dropped
}

func runSingleReplaySummaryWithStats(
	ctx context.Context,
	replayCfg replay.ReplayConfig,
	evalCfg strategy.EvaluatorConfig,
	brokerCfg simbroker.SimBrokerConfig,
	candleMap map[string][]data.HistoricalCandle,
	filters map[string]model.ExchangeFilter,
	benchmarkSym string,
) (metrics.BacktestSummary, replay.ReplayStats, error) {
	bCfg := brokerCfg
	bCfg.StrategyExitProfiles = cloneExitProfiles(brokerCfg.StrategyExitProfiles)

	initEq, _ := bCfg.InitialEquityUSDT.Float64()
	sim := simbroker.NewSimBroker(bCfg)
	eng := replay.NewReplayEngine(replayCfg, evalCfg, sim, candleMap, filters)
	if err := eng.Run(ctx); err != nil {
		return metrics.BacktestSummary{}, replay.ReplayStats{}, err
	}
	execAudit := &metrics.ExecutionAudit{
		SimExecutionStats: sim.Stats,
		SubBarExecCount:   eng.Stats.SubBarExecCount,
		DelistForceClosed: eng.Stats.DelistForceClosed,
		DataGapHoldBars:   eng.Stats.DataGapHoldBars,
		TickExecBars:      eng.Stats.TickExecBars,
		TickFallbackBars:  eng.Stats.TickFallbackBars,
	}
	sum := metrics.CalculateMetricsV2(
		sim.ClosedTrades, sim.EquityCurve, initEq,
		candleMap[benchmarkSym], execAudit,
	)
	return sum, eng.Stats, nil
}

func runSingleReplaySummary(
	ctx context.Context,
	replayCfg replay.ReplayConfig,
	evalCfg strategy.EvaluatorConfig,
	brokerCfg simbroker.SimBrokerConfig,
	candleMap map[string][]data.HistoricalCandle,
	filters map[string]model.ExchangeFilter,
	benchmarkSym string,
) (metrics.BacktestSummary, error) {
	sum, _, err := runSingleReplaySummaryWithStats(ctx, replayCfg, evalCfg, brokerCfg, candleMap, filters, benchmarkSym)
	return sum, err
}

// RunTortureTest executes an unperturbed baseline, an optional delayed-entry check,
// and a bounded-worker suite of adversarially perturbed OHLCV + latency simulations.
func RunTortureTest(ctx context.Context, cfg TortureConfig) (TortureReport, error) {
	if cfg.Iterations <= 0 {
		cfg.Iterations = 20
	}
	if cfg.Seed == 0 {
		cfg.Seed = 42
	}
	if cfg.Workers <= 0 {
		cfg.Workers = min(8, runtime.NumCPU())
		if cfg.Workers < 1 {
			cfg.Workers = 1
		}
	}
	if cfg.PriceJitterBps < 0 {
		cfg.PriceJitterBps = 0
	}
	if cfg.ExtraLatencyBps < 0 {
		cfg.ExtraLatencyBps = 0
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
		return TortureReport{}, fmt.Errorf("torture baseline failed: %w", err)
	}

	rep := TortureReport{
		Baseline: baseline,
		Config: TortureConfigSummary{
			Iterations:      cfg.Iterations,
			Seed:            cfg.Seed,
			PriceJitterBps:  cfg.PriceJitterBps,
			BarDropProb:     cfg.BarDropProb,
			ExtraLatencyBps: cfg.ExtraLatencyBps,
			TestDelayBar2:   cfg.TestDelayBar2,
		},
		Runs: make([]TortureRunResult, cfg.Iterations),
	}

	if cfg.TestDelayBar2 {
		delayBrokerCfg := cfg.BaseBrokerCfg
		delayBrokerCfg.SignalDelayBars = max(2, cfg.BaseBrokerCfg.SignalDelayBars+1)
		delaySum, err := runSingleReplaySummary(ctx, baseReplayCfg, cfg.EvalCfg, delayBrokerCfg, cfg.CandleMap, cfg.Filters, bench)
		if err != nil {
			return TortureReport{}, fmt.Errorf("torture delay-bar-2 failed: %w", err)
		}
		rep.DelayBar2Summary = &delaySum
	}

	runCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	jobs := make(chan int, cfg.Iterations)
	for i := 0; i < cfg.Iterations; i++ {
		jobs <- i
	}
	close(jobs)

	var (
		wg       sync.WaitGroup
		errMu    sync.Mutex
		firstErr error
	)
	workers := min(cfg.Workers, cfg.Iterations)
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
				iterSeed := cfg.Seed + int64(idx+1)*7919
				latRNG := rand.New(rand.NewSource(iterSeed ^ 0x5f3759df))
				extraLat := latRNG.Float64() * 2.0 * cfg.ExtraLatencyBps

				// Zero-copy streaming perturbation over shared read-only CandleMap.
				rCfg := baseReplayCfg
				rCfg.Perturb = &replay.CandlePerturbConfig{
					Seed:           iterSeed,
					PriceJitterBps: cfg.PriceJitterBps,
					BarDropProb:    cfg.BarDropProb,
					BenchmarkSym:   bench,
				}
				bCfg := cfg.BaseBrokerCfg
				bCfg.LatencyAdverseBps += extraLat
				sum, rStats, runErr := runSingleReplaySummaryWithStats(runCtx, rCfg, cfg.EvalCfg, bCfg, cfg.CandleMap, cfg.Filters, bench)
				dropped := int(rStats.DroppedBars)
				if runErr != nil {
					errMu.Lock()
					if firstErr == nil {
						firstErr = fmt.Errorf("torture iter %d (seed=%d) failed: %w", idx, iterSeed, runErr)
						cancel()
					}
					errMu.Unlock()
					return
				}
				rep.Runs[idx] = TortureRunResult{
					Seed:            iterSeed,
					ExtraLatencyBps: extraLat,
					DroppedBars:     dropped,
					NetPnL:          sum.TotalNetPnL,
					Sharpe:          sum.SharpeRatio,
					ProfitFactor:    sum.ProfitFactor,
					MTMMaxDDPct:     sum.MTMMaxDrawdownPct,
					TotalTrades:     sum.TotalTrades,
				}
			}
		}()
	}
	wg.Wait()

	if firstErr != nil {
		return TortureReport{}, firstErr
	}
	if ctx.Err() != nil {
		return TortureReport{}, ctx.Err()
	}

	pnls := make([]float64, len(rep.Runs))
	sharpes := make([]float64, len(rep.Runs))
	pfs := make([]float64, len(rep.Runs))
	var sumPnL, worstDD float64
	survived := 0
	for i, r := range rep.Runs {
		pnls[i] = r.NetPnL
		sharpes[i] = r.Sharpe
		pfs[i] = r.ProfitFactor
		sumPnL += r.NetPnL
		if r.MTMMaxDDPct > worstDD {
			worstDD = r.MTMMaxDDPct
		}
		if r.NetPnL > 0 && r.ProfitFactor > 1.0 {
			survived++
		}
	}
	sort.Float64s(pnls)
	sort.Float64s(sharpes)
	sort.Float64s(pfs)

	n := len(rep.Runs)
	rep.MeanNetPnL = sumPnL / float64(n)
	rep.MedianNetPnL = percentileSorted(pnls, 0.50)
	rep.P25NetPnL = percentileSorted(pnls, 0.25)
	rep.P10NetPnL = percentileSorted(pnls, 0.10)
	rep.WorstNetPnL = pnls[0]
	rep.MedianSharpe = percentileSorted(sharpes, 0.50)
	rep.P10Sharpe = percentileSorted(sharpes, 0.10)
	rep.WorstSharpe = sharpes[0]
	rep.MedianProfitFactor = percentileSorted(pfs, 0.50)
	rep.WorstMTMMaxDDPct = worstDD
	rep.SurvivalRatePct = (float64(survived) / float64(n)) * 100.0
	if baseline.SharpeRatio > 0 {
		rep.SharpeRetentionPct = (rep.MedianSharpe / baseline.SharpeRatio) * 100.0
	}
	rep.Verdict = classifyTortureVerdict(baseline.TotalNetPnL, baseline.SharpeRatio, rep.SurvivalRatePct, rep.MedianSharpe, rep.P10NetPnL)
	return rep, nil
}

func classifyTortureVerdict(baseNetPnL, baseSharpe, survivalRatePct, medianSharpe, p10NetPnL float64) string {
	if baseNetPnL <= 0 {
		return "BASELINE_NEGATIVE"
	}
	sharpeOK := baseSharpe <= 0 || medianSharpe >= 0.65*baseSharpe
	if survivalRatePct >= 80.0 && sharpeOK && p10NetPnL > 0 {
		return "ROBUST"
	}
	if survivalRatePct >= 50.0 {
		return "FRAGILE"
	}
	return "COLLAPSED"
}
