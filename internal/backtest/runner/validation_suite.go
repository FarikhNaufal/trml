package runner

import (
	"context"
	"encoding/csv"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"time"

	"trml/internal/backtest/data"
	"trml/internal/backtest/replay"
	"trml/internal/backtest/simbroker"
	"trml/internal/backtest/validation"
)

// TortureOptions configures adversarial OHLCV perturbation and execution jitter testing.
type TortureOptions struct {
	CommonOptions
	Iterations      int
	Seed            int64
	Workers         int
	PriceJitterBps  float64
	BarDropProb     float64
	ExtraLatencyBps float64
	TestDelayBar2   bool
}

// PlateauOptions configures automatic neighbor parameter plateau scoring.
type PlateauOptions struct {
	CommonOptions
	DeltaPct     float64
	SleeveFilter string
	Workers      int
}

// CPCVOptions configures single-strategy or multi-candidate purged-embargoed CPCV + Hansen SPA testing.
type CPCVOptions struct {
	CommonOptions
	Groups        int
	TestGroups    int
	PurgeDays     int
	EmbargoDays   int
	SPAIterations int
	SPABlockDays  float64
	Seed          int64
	CandidateCSVs []string
	BenchmarkCSV  string
}

func extractDailyMTMReturns(curve []simbroker.EquityPoint, initialEquity float64) ([]string, []float64) {
	if len(curve) == 0 || initialEquity <= 0 {
		return nil, nil
	}
	dailyEq := make(map[string]float64)
	var dates []string
	for _, pt := range curve {
		eq := pt.EffectiveEquity
		if eq < 0 {
			eq = 0
		}
		day := pt.Time.UTC().Format("2006-01-02")
		if _, seen := dailyEq[day]; !seen {
			dates = append(dates, day)
		}
		dailyEq[day] = eq
	}
	sort.Strings(dates)
	if len(dates) < 2 {
		return nil, nil
	}
	rets := make([]float64, 0, len(dates))
	prev := initialEquity
	for _, d := range dates {
		cur := dailyEq[d]
		if prev > 0 {
			rets = append(rets, (cur-prev)/prev)
		} else {
			rets = append(rets, 0)
		}
		prev = cur
	}
	return dates, rets
}

func writeValidationJSON(path string, v any) error {
	if strings.TrimSpace(path) == "" {
		return nil
	}
	if err := os.MkdirAll(filepath.Dir(path), 0755); err != nil {
		return err
	}
	raw, err := json.MarshalIndent(v, "", "  ")
	if err != nil {
		return err
	}
	return data.WriteFileAtomic(path, raw, 0644)
}

func writeValidationMD(path string, md string) error {
	if strings.TrimSpace(path) == "" {
		return nil
	}
	if err := os.MkdirAll(filepath.Dir(path), 0755); err != nil {
		return err
	}
	return data.WriteFileAtomic(path, []byte(md), 0644)
}

// ExecuteTorture runs the adversarial OHLCV perturbation & execution jitter suite and renders Markdown.
func ExecuteTorture(ctx context.Context, ds *LoadedDataset, opts TortureOptions) (*validation.TortureReport, string, error) {
	if ds == nil {
		return nil, "", fmt.Errorf("nil dataset")
	}
	if err := CheckHoldoutGuard(opts.From, opts.To, opts.UnlockHoldout); err != nil {
		return nil, "", err
	}
	if _, vErr := CheckHoldoutVaults(ctx, ds.Store, opts.From, opts.To, opts.UnlockVault); vErr != nil {
		return nil, "", vErr
	}
	runOpts := RunOptions{CommonOptions: opts.CommonOptions}
	evalCfg, brokerCfg, replayCfg := BuildEngineConfigs(ds, runOpts)
	bench := ds.getBenchmarkSym(opts.BenchmarkSym)

	rep, err := validation.RunTortureTest(ctx, validation.TortureConfig{
		BaseReplayCfg:   replayCfg,
		EvalCfg:         evalCfg,
		BaseBrokerCfg:   brokerCfg,
		CandleMap:       ds.CandleMap,
		Filters:         ds.Filters,
		BenchmarkSym:    bench,
		Iterations:      opts.Iterations,
		Seed:            opts.Seed,
		Workers:         opts.Workers,
		PriceJitterBps:  opts.PriceJitterBps,
		BarDropProb:     opts.BarDropProb,
		ExtraLatencyBps: opts.ExtraLatencyBps,
		TestDelayBar2:   opts.TestDelayBar2,
	})
	if err != nil {
		return nil, "", err
	}

	if opts.SaveToDB && ds.Store != nil {
		cfgMap := SanitizedTradingConfig(ds.AppCfg, ds.Interval, ds.ExecTF, opts.UniverseMode, "none",
			opts.HonestMode, opts.ForceMarket, brokerCfg.EquityModeCompounding, opts.Unconstrained,
			brokerCfg.SLGapFillEnabled, replayCfg.DeductPendingMargin, opts.WarmupBars, ds.InitialEquity)
		cfgHash, _ := HashConfigSnapshot(cfgMap)
		dataHash := ComputeDatasetHash(ds)
		commitHash, gitDirty := DetectGitProvenance(opts.CommitHash)
		fromUTC := opts.From.UTC().Format("2006-01-02")
		toUTC := opts.To.UTC().Format("2006-01-02")
		runID := generateRunID("torture", opts.Deterministic, cfgHash, dataHash)
		sig := ComputeTrialSignature(cfgHash, dataHash, fromUTC, toUTC, "torture", ds.ExecTF)
		_ = ds.Store.RecordExperimentTrial(ctx, data.ExperimentLedgerEntry{
			RunID:           runID,
			TrialSignature:  sig,
			CommitHash:      commitHash,
			GitDirty:        gitDirty,
			ConfigHash:      cfgHash,
			DataHash:        dataHash,
			FromUTC:         fromUTC,
			ToUTC:           toUTC,
			HoldoutUnlocked: opts.UnlockHoldout,
			TotalTrades:     rep.Baseline.TotalTrades,
			NetProfitFactor: rep.Baseline.NetProfitFactor,
			Sharpe:          rep.Baseline.SharpeRatio,
			Note:            strings.TrimSpace(fmt.Sprintf("%s torture=%s surv=%.1f%%", opts.TrialNote, rep.Verdict, rep.SurvivalRatePct)),
		})
	}

	md := formatTortureMarkdown(rep, opts.From, opts.To)
	if err := writeValidationMD(opts.OutMarkdown, md); err != nil {
		return &rep, md, err
	}
	if err := writeValidationJSON(opts.OutJSON, rep); err != nil {
		return &rep, md, err
	}
	return &rep, md, nil
}

func formatTortureMarkdown(rep validation.TortureReport, from, to time.Time) string {
	var sb strings.Builder
	fmt.Fprintf(&sb, "## TRML Backtest Torture Suite (%s..%s)\n\n", from.UTC().Format("2006-01-02"), to.UTC().Format("2006-01-02"))
	fmt.Fprintf(&sb, "- **Verdict:** `%s` | **Survival Rate:** `%.1f%%` | **Sharpe Retention:** `%.1f%%`\n",
		rep.Verdict, rep.SurvivalRatePct, rep.SharpeRetentionPct)
	fmt.Fprintf(&sb, "- **Perturbation:** `%d` runs, jitter=`±%.1f bps`, barDrop=`%.2f%%`, extraLatency=`0..%.1f bps`, seed=`%d`\n\n",
		rep.Config.Iterations, rep.Config.PriceJitterBps, rep.Config.BarDropProb*100.0, rep.Config.ExtraLatencyBps*2.0, rep.Config.Seed)
	sb.WriteString("| Metric | Baseline | Median Torture | P10 | Worst |\n")
	sb.WriteString("|:---|---:|---:|---:|---:|\n")
	fmt.Fprintf(&sb, "| Net PnL (USDT) | $%.2f | $%.2f | $%.2f | $%.2f |\n",
		rep.Baseline.TotalNetPnL, rep.MedianNetPnL, rep.P10NetPnL, rep.WorstNetPnL)
	fmt.Fprintf(&sb, "| Sharpe | %.3f | %.3f | %.3f | %.3f |\n",
		rep.Baseline.SharpeRatio, rep.MedianSharpe, rep.P10Sharpe, rep.WorstSharpe)
	fmt.Fprintf(&sb, "| Profit Factor | %.3f | %.3f | - | - |\n",
		rep.Baseline.ProfitFactor, rep.MedianProfitFactor)
	fmt.Fprintf(&sb, "| MTM Max DD | %.2f%% | - | - | %.2f%% |\n",
		rep.Baseline.MTMMaxDrawdownPct, rep.WorstMTMMaxDDPct)
	if rep.DelayBar2Summary != nil {
		fmt.Fprintf(&sb, "\n- **Signal Delay +1 Bar Check:** Net=`$%.2f`, PF=`%.3f`, Sharpe=`%.3f`, Trades=`%d`, DD=`%.2f%%`\n",
			rep.DelayBar2Summary.TotalNetPnL, rep.DelayBar2Summary.ProfitFactor,
			rep.DelayBar2Summary.SharpeRatio, rep.DelayBar2Summary.TotalTrades, rep.DelayBar2Summary.MTMMaxDrawdownPct)
	}
	return sb.String()
}

// ExecutePlateau runs automatic ±DeltaPct neighbor sensitivity testing and renders Markdown.
func ExecutePlateau(ctx context.Context, ds *LoadedDataset, opts PlateauOptions) (*validation.PlateauReport, string, error) {
	if ds == nil {
		return nil, "", fmt.Errorf("nil dataset")
	}
	if err := CheckHoldoutGuard(opts.From, opts.To, opts.UnlockHoldout); err != nil {
		return nil, "", err
	}
	if _, vErr := CheckHoldoutVaults(ctx, ds.Store, opts.From, opts.To, opts.UnlockVault); vErr != nil {
		return nil, "", vErr
	}
	runOpts := RunOptions{CommonOptions: opts.CommonOptions}
	evalCfg, brokerCfg, replayCfg := BuildEngineConfigs(ds, runOpts)
	bench := ds.getBenchmarkSym(opts.BenchmarkSym)

	rep, err := validation.RunPlateauAnalysis(ctx, validation.PlateauConfig{
		BaseReplayCfg: replayCfg,
		EvalCfg:       evalCfg,
		BaseBrokerCfg: brokerCfg,
		CandleMap:     ds.CandleMap,
		Filters:       ds.Filters,
		BenchmarkSym:  bench,
		DeltaPct:      opts.DeltaPct,
		SleeveFilter:  opts.SleeveFilter,
		Workers:       opts.Workers,
	})
	if err != nil {
		return nil, "", err
	}

	if opts.SaveToDB && ds.Store != nil {
		cfgMap := SanitizedTradingConfig(ds.AppCfg, ds.Interval, ds.ExecTF, opts.UniverseMode, "none",
			opts.HonestMode, opts.ForceMarket, brokerCfg.EquityModeCompounding, opts.Unconstrained,
			brokerCfg.SLGapFillEnabled, replayCfg.DeductPendingMargin, opts.WarmupBars, ds.InitialEquity)
		cfgHash, _ := HashConfigSnapshot(cfgMap)
		dataHash := ComputeDatasetHash(ds)
		commitHash, gitDirty := DetectGitProvenance(opts.CommitHash)
		fromUTC := opts.From.UTC().Format("2006-01-02")
		toUTC := opts.To.UTC().Format("2006-01-02")
		runID := generateRunID("plateau", opts.Deterministic, cfgHash, dataHash)
		sig := ComputeTrialSignature(cfgHash, dataHash, fromUTC, toUTC, "plateau:"+rep.SleeveFilter, ds.ExecTF)
		_ = ds.Store.RecordExperimentTrial(ctx, data.ExperimentLedgerEntry{
			RunID:           runID,
			TrialSignature:  sig,
			CommitHash:      commitHash,
			GitDirty:        gitDirty,
			ConfigHash:      cfgHash,
			DataHash:        dataHash,
			FromUTC:         fromUTC,
			ToUTC:           toUTC,
			HoldoutUnlocked: opts.UnlockHoldout,
			TotalTrades:     rep.Baseline.TotalTrades,
			NetProfitFactor: rep.Baseline.NetProfitFactor,
			Sharpe:          rep.Baseline.SharpeRatio,
			Note:            strings.TrimSpace(fmt.Sprintf("%s plateau=%s score=%.1f%% n=%d", opts.TrialNote, rep.Verdict, rep.PlateauScorePct, len(rep.Neighbors))),
		})
	}

	md := formatPlateauMarkdown(rep, opts.From, opts.To)
	if err := writeValidationMD(opts.OutMarkdown, md); err != nil {
		return &rep, md, err
	}
	if err := writeValidationJSON(opts.OutJSON, rep); err != nil {
		return &rep, md, err
	}
	return &rep, md, nil
}

func formatPlateauMarkdown(rep validation.PlateauReport, from, to time.Time) string {
	var sb strings.Builder
	fmt.Fprintf(&sb, "## TRML Parameter Plateau Scorer (%s..%s | ±%.0f%% | Sleeve=%s)\n\n",
		from.UTC().Format("2006-01-02"), to.UTC().Format("2006-01-02"), rep.DeltaPct, rep.SleeveFilter)
	fmt.Fprintf(&sb, "- **Verdict:** `%s` | **Plateau Score:** `%.1f%%` | **Positive Neighbors:** `%.1f%%` (%d neighbors)\n",
		rep.Verdict, rep.PlateauScorePct, rep.PositiveNeighborPct, len(rep.Neighbors))
	fmt.Fprintf(&sb, "- **Baseline:** Net=`$%.2f`, Sharpe=`%.3f`, PF=`%.3f`, DD=`%.2f%%`\n",
		rep.Baseline.TotalNetPnL, rep.Baseline.SharpeRatio, rep.Baseline.ProfitFactor, rep.Baseline.MTMMaxDrawdownPct)
	fmt.Fprintf(&sb, "- **Neighbor Summary:** Worst Net=`$%.2f`, Median Sharpe=`%.3f`\n",
		rep.WorstNeighborNetPnL, rep.MedianNeighborSharpe)
	if len(rep.FragileParams) > 0 {
		fmt.Fprintf(&sb, "- **Fragile Params:** `%s`\n", strings.Join(rep.FragileParams, ", "))
	}
	sb.WriteString("\n| Sleeve | Param | Dir | Base | Test | Net PnL | Sharpe | PF | DD% | Trades | Status |\n")
	sb.WriteString("|:---|:---|:---|---:|---:|---:|---:|---:|---:|---:|:---|\n")
	for _, nb := range rep.Neighbors {
		status := "OK"
		if nb.Fragile {
			status = "FRAGILE"
		}
		fmt.Fprintf(&sb, "| %s | %s | %s | %s | %s | $%.2f | %.3f | %.3f | %.2f%% | %d | %s |\n",
			nb.Sleeve, nb.Param, nb.Direction, nb.BaseValue, nb.TestValue,
			nb.NetPnL, nb.Sharpe, nb.ProfitFactor, nb.MTMMaxDDPct, nb.TotalTrades, status)
	}
	return sb.String()
}

// ExecuteCPCVSingle replays a single configuration, computes purged-embargoed CPCV stability
// and Hansen's SPA against zero return, and returns a Markdown summary.
func ExecuteCPCVSingle(ctx context.Context, ds *LoadedDataset, opts CPCVOptions) (*validation.SingleCPCVReport, string, error) {
	if ds == nil {
		return nil, "", fmt.Errorf("nil dataset")
	}
	if err := CheckHoldoutGuard(opts.From, opts.To, opts.UnlockHoldout); err != nil {
		return nil, "", err
	}
	if _, vErr := CheckHoldoutVaults(ctx, ds.Store, opts.From, opts.To, opts.UnlockVault); vErr != nil {
		return nil, "", vErr
	}
	runOpts := RunOptions{CommonOptions: opts.CommonOptions}
	evalCfg, brokerCfg, replayCfg := BuildEngineConfigs(ds, runOpts)
	sim := simbroker.NewSimBroker(brokerCfg)
	eng := replay.NewReplayEngine(replayCfg, evalCfg, sim, ds.CandleMap, ds.Filters)
	if err := eng.Run(ctx); err != nil {
		return nil, "", err
	}

	curve := sim.EquityCurve
	if !opts.TodayMode && !ds.RequestedFrom.IsZero() {
		curve = trimEquityCurveFrom(sim.EquityCurve, ds.RequestedFrom)
	}
	_, rets := extractDailyMTMReturns(curve, ds.InitialEquity)
	rep, err := validation.CalculateSingleStrategyCPCV(rets, opts.Groups, opts.TestGroups, opts.PurgeDays, opts.EmbargoDays)
	if err != nil {
		return nil, "", err
	}
	spa, spaErr := validation.CalculateHansenSPA(validation.SPAConfig{
		CandidateLabels:     []string{"STRATEGY"},
		CandidateReturns:    [][]float64{rets},
		BootstrapIterations: opts.SPAIterations,
		AvgBlockLen:         opts.SPABlockDays,
		Seed:                opts.Seed,
	})
	if spaErr == nil {
		rep.SPA = &spa
	}

	var sb strings.Builder
	fmt.Fprintf(&sb, "## TRML Single-Strategy Purged-Embargoed CPCV (%s..%s)\n\n", opts.From.UTC().Format("2006-01-02"), opts.To.UTC().Format("2006-01-02"))
	fmt.Fprintf(&sb, "> %s\n\n", rep.BurnedDataWarning)
	fmt.Fprintf(&sb, "- **Groups/Test:** `N=%d, k=%d` (`%d` splits, `%d` complete paths) | **Purge/Embargo:** `%dd / %dd` | **Days:** `%d`\n",
		rep.NumGroups, rep.TestGroups, rep.NumSplits, rep.CompletePathsCount, rep.PurgePeriods, rep.EmbargoPeriods, rep.NumObservations)
	fmt.Fprintf(&sb, "- **Full-Sample Sharpe:** `%.3f` | **Mean IS:** `%.3f` | **Mean OOS:** `%.3f` | **Median OOS:** `%.3f` | **P10 OOS:** `%.3f`\n",
		rep.FullSampleSharpe, rep.MeanISSharpe, rep.MeanOOSSharpe, rep.MedianOOSSharpe, rep.P10OOSSharpe)
	fmt.Fprintf(&sb, "- **Positive OOS Splits:** `%.1f%%` | **Median IS->OOS Degradation:** `%.1f%%`\n",
		rep.PositiveOOSSplitsPct, rep.MedianDegradationPct)
	if rep.SPA != nil {
		fmt.Fprintf(&sb, "- **Hansen SPA (vs 0):** `t=%.3f`, `p_l=%.4f`, `p_c=%.4f`, `p_u=%.4f` (Sig@5%%=`%v`)\n",
			rep.SPA.BestTStat, rep.SPA.PValueLower, rep.SPA.PValueConsistent, rep.SPA.PValueUpper, rep.SPA.SignificantAt05)
	}
	md := sb.String()
	if err := writeValidationMD(opts.OutMarkdown, md); err != nil {
		return &rep, md, err
	}
	if err := writeValidationJSON(opts.OutJSON, rep); err != nil {
		return &rep, md, err
	}
	return &rep, md, nil
}

// loadDailyReturnsCSV loads date->return from either daily.csv (date_utc, daily_r/total_r)
// or equity.csv (TimeUTC, EffectiveEquity) produced by `cmd/backtest run`.
func loadDailyReturnsCSV(path string) (map[string]float64, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer func() { _ = f.Close() }()
	r := csv.NewReader(f)
	rows, err := r.ReadAll()
	if err != nil {
		return nil, err
	}
	if len(rows) < 2 {
		return nil, fmt.Errorf("csv %s has insufficient rows", path)
	}
	hdr := make(map[string]int, len(rows[0]))
	for i, col := range rows[0] {
		hdr[strings.ToLower(strings.TrimSpace(col))] = i
	}

	// Format 1: equity.csv (TimeUTC, EffectiveEquity)
	if ti, okT := hdr["timeutc"]; okT {
		if ei, okE := hdr["effectiveequity"]; okE {
			dailyEq := make(map[string]float64)
			var dates []string
			for _, row := range rows[1:] {
				if ti >= len(row) || ei >= len(row) {
					continue
				}
				day := strings.TrimSpace(row[ti])
				if len(day) >= 10 {
					day = day[:10]
				}
				eq, pErr := strconv.ParseFloat(strings.TrimSpace(row[ei]), 64)
				if pErr != nil || eq <= 0 {
					continue
				}
				if _, seen := dailyEq[day]; !seen {
					dates = append(dates, day)
				}
				dailyEq[day] = eq
			}
			sort.Strings(dates)
			out := make(map[string]float64, len(dates))
			for i := 1; i < len(dates); i++ {
				prev := dailyEq[dates[i-1]]
				cur := dailyEq[dates[i]]
				if prev > 0 {
					out[dates[i]] = (cur - prev) / prev
				}
			}
			return out, nil
		}
	}

	// Format 2: daily.csv (date_utc / date + total_r / daily_r / return)
	dateCol := -1
	for _, k := range []string{"date_utc", "date"} {
		if idx, ok := hdr[k]; ok {
			dateCol = idx
			break
		}
	}
	valCol := -1
	for _, k := range []string{"total_r", "daily_r", "return", "net_r", "all_r"} {
		if idx, ok := hdr[k]; ok {
			valCol = idx
			break
		}
	}
	if dateCol < 0 || valCol < 0 {
		return nil, fmt.Errorf("csv %s missing recognizable date/return columns", path)
	}
	out := make(map[string]float64, len(rows)-1)
	for _, row := range rows[1:] {
		if dateCol >= len(row) || valCol >= len(row) {
			continue
		}
		day := strings.TrimSpace(row[dateCol])
		if len(day) >= 10 {
			day = day[:10]
		}
		v, pErr := strconv.ParseFloat(strings.TrimSpace(row[valCol]), 64)
		if pErr != nil {
			continue
		}
		out[day] = v
	}
	return out, nil
}

// EvaluateCandidateCSVsCPCVSPA loads multiple candidate daily/equity CSV files, aligns dates,
// and computes CSCV/CPCV PBO plus Hansen's SPA test.
func EvaluateCandidateCSVsCPCVSPA(candidatePaths []string, benchmarkPath string, opts CPCVOptions) (*validation.CPCVPBOResult, *validation.SPAResult, string, error) {
	if len(candidatePaths) < 2 {
		return nil, nil, "", fmt.Errorf("--candidates requires at least 2 CSV files")
	}
	series := make([]map[string]float64, len(candidatePaths))
	labels := make([]string, len(candidatePaths))
	dateSet := make(map[string]bool)
	for i, p := range candidatePaths {
		m, err := loadDailyReturnsCSV(p)
		if err != nil {
			return nil, nil, "", fmt.Errorf("load candidate %s: %w", p, err)
		}
		series[i] = m
		labels[i] = filepath.Base(filepath.Dir(p))
		if labels[i] == "." || labels[i] == "" {
			labels[i] = filepath.Base(p)
		} else {
			labels[i] = labels[i] + "/" + filepath.Base(p)
		}
		for d := range m {
			dateSet[d] = true
		}
	}
	var benchMap map[string]float64
	if strings.TrimSpace(benchmarkPath) != "" {
		var err error
		benchMap, err = loadDailyReturnsCSV(benchmarkPath)
		if err != nil {
			return nil, nil, "", fmt.Errorf("load benchmark %s: %w", benchmarkPath, err)
		}
	}

	dates := make([]string, 0, len(dateSet))
	for d := range dateSet {
		dates = append(dates, d)
	}
	sort.Strings(dates)

	mat := make([][]float64, len(series))
	for i, m := range series {
		row := make([]float64, len(dates))
		for j, d := range dates {
			row[j] = m[d]
		}
		mat[i] = row
	}
	var benchVec []float64
	if benchMap != nil {
		benchVec = make([]float64, len(dates))
		for j, d := range dates {
			benchVec[j] = benchMap[d]
		}
	}

	pbo, err := validation.CalculateCPCVPBO(validation.CPCVConfig{
		CandidateLabels: labels,
		DailyReturns:    mat,
		NumBlocks:       opts.Groups,
		PurgePeriods:    opts.PurgeDays,
		EmbargoPeriods:  opts.EmbargoDays,
	})
	if err != nil {
		return nil, nil, "", err
	}
	spa, err := validation.CalculateHansenSPA(validation.SPAConfig{
		CandidateLabels:     labels,
		CandidateReturns:    mat,
		BenchmarkReturns:    benchVec,
		BootstrapIterations: opts.SPAIterations,
		AvgBlockLen:         opts.SPABlockDays,
		Seed:                opts.Seed,
	})
	if err != nil {
		return &pbo, nil, "", err
	}

	var sb strings.Builder
	sb.WriteString("## TRML Multi-Candidate CPCV/PBO & Hansen SPA\n\n")
	fmt.Fprintf(&sb, "> %s\n\n", pbo.BurnedDataWarning)
	fmt.Fprintf(&sb, "- **Candidates:** `%d` | **Aligned Days:** `%d` | **Blocks:** `%d` (`%d` splits) | **Purge/Embargo:** `%dd / %dd`\n",
		pbo.NumCandidates, pbo.NumObservations, pbo.NumBlocks, pbo.NumSplits, pbo.PurgePeriods, pbo.EmbargoPeriods)
	fmt.Fprintf(&sb, "- **PBO:** `%.2f%%` | **Prob(OOS Loss):** `%.2f%%` | **Mean OOS Rank:** `%.1f%%` | **Median Logit:** `%.3f`\n",
		pbo.PBOPct, pbo.ProbOOSLossPct, pbo.MeanOOSRankPct, pbo.MedianLogit)
	fmt.Fprintf(&sb, "- **IS->OOS Sharpe:** Mean IS=`%.3f`, Mean OOS=`%.3f`, Degradation Slope=`%.3f`\n",
		pbo.MeanISSharpe, pbo.MeanOOSSharpe, pbo.DegradationSlope)
	fmt.Fprintf(&sb, "- **Hansen SPA:** Best=`%s` (`%+.2f bps/d`, `t=%.3f`), `p_l=%.4f`, `p_c=%.4f`, `p_u=%.4f` (Sig@5%%=`%v`)\n",
		spa.BestCandidateLabel, spa.BestMeanDiffBps, spa.BestTStat, spa.PValueLower, spa.PValueConsistent, spa.PValueUpper, spa.SignificantAt05)
	md := sb.String()
	payload := struct {
		PBO *validation.CPCVPBOResult `json:"pbo"`
		SPA *validation.SPAResult     `json:"spa"`
	}{PBO: &pbo, SPA: &spa}
	if err := writeValidationMD(opts.OutMarkdown, md); err != nil {
		return &pbo, &spa, md, err
	}
	if err := writeValidationJSON(opts.OutJSON, payload); err != nil {
		return &pbo, &spa, md, err
	}
	return &pbo, &spa, md, nil
}
