package main

import (
	"context"
	"flag"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/shopspring/decimal"
	"trml/internal/analytics"
	"trml/internal/backtest/metrics"
	"trml/internal/backtest/replay"
	"trml/internal/backtest/runner"
	"trml/internal/backtest/simbroker"
	"trml/internal/strategy"
)

func frozenVariants() []variantSpec {
	return []variantSpec{
		{
			ID:            "CORE_SLV6",
			EnableSLV6:    true,
			SLV2OrderType: "MARKET",
			SLV3OrderType: "LIMIT",
			SLV3LimitTTL:  "4h",
			SLV6OrderType: "MARKET",
		},
		{
			ID:            "S5A_SLV2_LIM4H_SLV6_MKT",
			EnableSLV6:    true,
			SLV2OrderType: "LIMIT",
			SLV2LimitTTL:  "4h",
			SLV3OrderType: "LIMIT",
			SLV3LimitTTL:  "4h",
			SLV6OrderType: "MARKET",
		},
		{
			ID:               "S5B_S5A_DD_THROTTLE",
			EnableSLV6:       true,
			SLV2OrderType:    "LIMIT",
			SLV2LimitTTL:     "4h",
			SLV3OrderType:    "LIMIT",
			SLV3LimitTTL:     "4h",
			SLV6OrderType:    "MARKET",
			DDThrottleT1Pct:  0.10,
			DDThrottleT1Mult: 0.75,
			DDThrottleT2Pct:  0.18,
			DDThrottleT2Mult: 0.55,
		},
	}
}

func applyFrozenVariant(e *strategy.EvaluatorConfig, v variantSpec) error {
	// Frozen baselines: SLV2 & SLV3 locked ON; SLV4 & SLV5 disabled.
	e.SLV2.Enabled = true
	e.SLV3.Enabled = true
	e.SLV4.Enabled = false
	e.SLV5.Enabled = false
	e.SLV6.Enabled = v.EnableSLV6
	if v.SLV2OrderType != "" {
		e.SLV2.EntryOrderType = v.SLV2OrderType
		if v.SLV2LimitTTL != "" {
			dur, err := time.ParseDuration(v.SLV2LimitTTL)
			if err != nil {
				return fmt.Errorf("invalid SLV2LimitTTL %q for variant %s: %w", v.SLV2LimitTTL, v.ID, err)
			}
			e.SLV2.LimitTTL = dur
		} else {
			e.SLV2.LimitTTL = 0
		}
	}
	if v.SLV3OrderType != "" {
		e.SLV3.EntryOrderType = v.SLV3OrderType
		if v.SLV3LimitTTL != "" {
			dur, err := time.ParseDuration(v.SLV3LimitTTL)
			if err != nil {
				return fmt.Errorf("invalid SLV3LimitTTL %q for variant %s: %w", v.SLV3LimitTTL, v.ID, err)
			}
			e.SLV3.LimitTTL = dur
		} else {
			e.SLV3.LimitTTL = 0
		}
	}
	if v.SLV6OrderType != "" {
		e.SLV6.EntryOrderType = v.SLV6OrderType
		e.SLV6.LimitTTL = 0
	}
	// Always overwrite DD-throttle fields so 0 disables any inherited backtest.env defaults.
	e.DDThrottleThresholdPct = v.DDThrottleT1Pct
	e.DDThrottleRiskMult = v.DDThrottleT1Mult
	e.DDThrottleTier2ThresholdPct = v.DDThrottleT2Pct
	e.DDThrottleTier2RiskMult = v.DDThrottleT2Mult
	return nil
}

func resolveCanonicalSandboxPath(p string) (string, error) {
	abs, err := filepath.Abs(p)
	if err != nil {
		return "", err
	}
	// Walk upward until an existing ancestor resolves symlinks (handles non-existent leaf files too).
	cur := abs
	var tail []string
	for {
		if resolved, err := filepath.EvalSymlinks(cur); err == nil {
			parts := append([]string{resolved}, tail...)
			return filepath.Join(parts...), nil
		} else if !os.IsNotExist(err) {
			return "", err
		}
		parent := filepath.Dir(cur)
		if parent == cur {
			return abs, nil
		}
		tail = append([]string{filepath.Base(cur)}, tail...)
		cur = parent
	}
}

func sourceBacktestRoots() []string {
	var roots []string
	seen := make(map[string]struct{})
	addRoot := func(cand string) {
		abs, err := filepath.Abs(cand)
		if err != nil {
			return
		}
		if _, exists := seen[abs]; exists {
			return
		}
		seen[abs] = struct{}{}
		roots = append(roots, abs)
	}
	addRoot(filepath.Join("data", "backtest"))
	if wd, err := os.Getwd(); err == nil {
		cur := wd
		for {
			if _, statErr := os.Stat(filepath.Join(cur, "go.mod")); statErr == nil {
				addRoot(filepath.Join(cur, "data", "backtest"))
				break
			}
			parent := filepath.Dir(cur)
			if parent == cur {
				break
			}
			cur = parent
		}
	}
	return roots
}

func validateSandboxDataDir(dataDir string) (string, error) {
	clean := filepath.Clean(dataDir)
	if strings.Contains(clean, filepath.Join("data", "backtest")) {
		return "", fmt.Errorf("refusing repo data/backtest path (%s); pass isolated CoW sandbox (e.g. /tmp/trml-smartlab-data)", clean)
	}
	srcRoots := sourceBacktestRoots()
	repoBacktest := ""
	if len(srcRoots) > 0 {
		repoBacktest, _ = resolveCanonicalSandboxPath(srcRoots[0])
	}
	checkInsideRepoBacktest := func(target string) error {
		canon, err := resolveCanonicalSandboxPath(target)
		if err != nil {
			return fmt.Errorf("failed to resolve sandbox path %s: %w", target, err)
		}
		if strings.Contains(canon, filepath.Join("data", "backtest")) {
			return fmt.Errorf("refusing path resolving inside data/backtest (%s -> %s)", target, canon)
		}
		if repoBacktest != "" {
			rel, err := filepath.Rel(repoBacktest, canon)
			if err == nil && rel != ".." && !strings.HasPrefix(rel, ".."+string(filepath.Separator)) {
				return fmt.Errorf("refusing path resolving inside repo data/backtest (%s -> %s)", target, canon)
			}
		}
		return nil
	}
	if err := checkInsideRepoBacktest(clean); err != nil {
		return "", err
	}
	dbPath := filepath.Join(clean, "backtest.db")
	if info, err := os.Lstat(dbPath); err == nil {
		if info.Mode()&os.ModeSymlink != 0 {
			return "", fmt.Errorf("refusing symlinked backtest.db at %s; sandbox must hold an independent CoW copy", dbPath)
		}
		if st, ok := info.Sys().(*syscall.Stat_t); ok && uint64(st.Nlink) > 1 {
			return "", fmt.Errorf("refusing hardlinked backtest.db at %s (link count=%d); sandbox must hold an independent CoW copy", dbPath, st.Nlink)
		}
		if err := checkInsideRepoBacktest(dbPath); err != nil {
			return "", err
		}
		for _, root := range srcRoots {
			srcDB := filepath.Join(root, "backtest.db")
			if srcInfo, statErr := os.Stat(srcDB); statErr == nil && os.SameFile(info, srcInfo) {
				return "", fmt.Errorf("refusing hardlinked/same-file backtest.db at %s matching source %s", dbPath, srcDB)
			}
		}
	}
	cacheDir := filepath.Join(clean, "cache")
	info, err := os.Lstat(cacheDir)
	if err != nil {
		return "", fmt.Errorf("missing cache directory %s: %w", cacheDir, err)
	}
	if info.Mode()&os.ModeSymlink != 0 {
		return "", fmt.Errorf("refusing symlinked cache directory at %s; sandbox must hold an independent CoW copy", cacheDir)
	}
	if err := checkInsideRepoBacktest(cacheDir); err != nil {
		return "", err
	}
	for _, root := range srcRoots {
		srcCache := filepath.Join(root, "cache")
		if srcInfo, statErr := os.Stat(srcCache); statErr == nil && os.SameFile(info, srcInfo) {
			return "", fmt.Errorf("refusing cache directory %s matching source %s", cacheDir, srcCache)
		}
	}
	return cacheDir, nil
}

func runSlice(
	ctx context.Context,
	ds *runner.LoadedDataset,
	v variantSpec,
	stress float64,
	initEq float64,
	collectTelemetry bool,
) (sliceOutcome, float64, float64, error) {
	e, bc, rc := runner.BuildEngineConfigs(ds, runner.RunOptions{
		CommonOptions: runner.CommonOptions{
			WarmupBars:    200,
			HonestMode:    true,
			Compounding:   true,
			BenchmarkSym:  "BTCUSDT",
			Deterministic: true,
		},
	})
	bc.InitialEquityUSDT = decimal.NewFromFloat(initEq)
	bc.SlippageRate = bc.SlippageRate.Mul(decimal.NewFromFloat(stress))
	bc.SlippageSet = true
	bc.DynamicSlippageRangeMult *= stress
	bc.LatencyAdverseBps *= stress
	e.Sizing.SlippageRate = bc.SlippageRate

	if err := applyFrozenVariant(&e, v); err != nil {
		return sliceOutcome{}, 0, 0, err
	}

	var col *analytics.Collector
	if collectTelemetry {
		col = analytics.NewCollector()
		maxSlots := e.MaxSlots
		if maxSlots <= 0 {
			maxSlots = 6
		}
		rc.OnBarState = func(barCloseUTC time.Time, equityUSDT float64, openSlots int, usedMarginUSDT float64) {
			if barCloseUTC.Before(ds.RequestedFrom) {
				return
			}
			col.RecordBarState(barCloseUTC, 15*time.Minute, equityUSDT, openSlots, maxSlots, usedMarginUSDT)
		}
		rc.OnCycleStart = func(barCloseUTC time.Time, approvedCount int, freeSlots int) {
			if barCloseUTC.Before(ds.RequestedFrom) {
				return
			}
			col.RecordCycleCompetition(barCloseUTC, approvedCount, freeSlots)
		}
		rc.OnCandidateEvent = func(ev replay.CandidateEvent) {
			if ev.BarCloseUTC.Before(ds.RequestedFrom) || ev.Stage == "STRATEGY" {
				return
			}
			col.RecordDecision(analytics.DecisionEvent{
				BarCloseUTC:        ev.BarCloseUTC,
				Symbol:             ev.Symbol,
				Side:               ev.Side,
				StrategyID:         ev.StrategyID,
				Stage:              ev.Stage,
				Reason:             ev.Reason,
				SubReason:          ev.SubReason,
				SignalClose:        ev.Close,
				EstSLDistPct:       ev.EstSLDistPct,
				ShadowSizingOK:     ev.ShadowSizingOK,
				ShadowSizingReason: ev.ShadowSizingReason,
				ActiveSlots:        ev.ActiveSlots,
			})
		}
	}

	s := simbroker.NewSimBroker(bc)
	eng := replay.NewReplayEngine(rc, e, s, ds.CandleMap, ds.Filters)
	if err := eng.Run(ctx); err != nil {
		return sliceOutcome{}, 0, 0, err
	}
	if len(s.OpenPositions) > 0 || len(s.PendingOrders) > 0 {
		return sliceOutcome{}, 0, 0, fmt.Errorf("%s (%d, %.2fx) left unclosed state (open=%d pend=%d)",
			v.ID, ds.RequestedFrom.Year(), stress, len(s.OpenPositions), len(s.PendingOrders))
	}

	trimmed := trimCurve(s.EquityCurve, ds.RequestedFrom)
	summary := metrics.CalculateMetricsV2(s.ClosedTrades, trimmed, initEq, ds.CandleMap["BTCUSDT"], runner.BuildExecutionAudit(s.Stats, eng.Stats))
	dayRets := dailyReturnsFromCurve(trimmed, initEq)

	var rep analytics.Report
	if col != nil {
		rep = col.Finalize(s.ClosedTrades, ds.CandleMap)
		rep.Decisions = nil
		rep.TradeMarkouts = nil
	}
	det := make(map[string]int64, len(eng.DetailedRejectReasons))
	for k, val := range eng.DetailedRejectReasons {
		det[k] = val
	}
	makerFee, _ := bc.MakerFeeRate.Float64()
	takerFee, _ := bc.TakerFeeRate.Float64()
	return sliceOutcome{
		VariantID:  v.ID,
		Year:       ds.RequestedFrom.Year(),
		Stress:     stress,
		RawTrades:  append([]simbroker.SimTradeRecord(nil), s.ClosedTrades...),
		Trades:     summary.Trades,
		Summary:    summary,
		DayReturns: dayRets,
		Report:     rep,
		Detailed:   det,
		ExecStats:  s.Stats,
	}, makerFee, takerFee, nil
}

type timeWindow struct {
	Label string
	Year  int
	From  time.Time
	To    time.Time
}

func runWindows(
	ctx context.Context,
	cacheDir string,
	windows []timeWindow,
	variants []variantSpec,
	stresses []float64,
	initEq float64,
	dsrN int,
	workers int,
) ([]sliceOutcome, float64, float64, error) {
	step := 15 * time.Minute
	out := make([]sliceOutcome, 0, len(windows)*len(variants)*len(stresses))
	var makerFee, takerFee float64

	for _, w := range windows {
		ds, err := runner.PrepareDataset(ctx, runner.CommonOptions{
			EnvPath:           "backtest.env",
			CacheDir:          cacheDir,
			From:              w.From,
			To:                w.To.Add(-step),
			Interval:          "15m",
			InitialEquity:     initEq,
			Offline:           true,
			DynamicUniverse:   true,
			UniverseMode:      "pit",
			UnlockHoldout:     true,
			WarmupBars:        200,
			PreFromWarmupDays: 125,
			HonestMode:        true,
			Deterministic:     true,
			Compounding:       true,
			DSRTrials:         dsrN,
			SaveToDB:          false,
		})
		if err != nil {
			return nil, 0, 0, fmt.Errorf("PrepareDataset(%s): %w", w.Label, err)
		}
		fmt.Printf("[%s] loaded window=%s symbols=%d\n", time.Now().Format(time.TimeOnly), w.Label, len(ds.CandleMap))

		type task struct {
			v      variantSpec
			stress float64
		}
		var tasks []task
		for _, v := range variants {
			for _, st := range stresses {
				tasks = append(tasks, task{v: v, stress: st})
			}
		}

		resCh := make(chan sliceOutcome, len(tasks))
		errCh := make(chan error, len(tasks))
		var wg sync.WaitGroup
		sem := make(chan struct{}, min(len(tasks), max(1, workers)))
		var feeMu sync.Mutex

		for _, t := range tasks {
			wg.Add(1)
			go func(t task) {
				defer wg.Done()
				sem <- struct{}{}
				defer func() { <-sem }()
				t0 := time.Now()
				collectTel := math.Abs(t.stress-1.75) < 1e-6
				res, mk, tk, rErr := runSlice(ctx, ds, t.v, t.stress, initEq, collectTel)
				if rErr != nil {
					errCh <- rErr
					return
				}
				res.Label = w.Label
				feeMu.Lock()
				makerFee, takerFee = mk, tk
				feeMu.Unlock()
				fmt.Printf("  [%s] done %-23s win=%-10s %.2fx (%d fills, net=%+.2f) in %s\n",
					time.Now().Format(time.TimeOnly), t.v.ID, w.Label, t.stress, len(res.RawTrades), res.Summary.TotalNetPnL, time.Since(t0).Round(time.Second))
				resCh <- res
			}(t)
		}
		wg.Wait()
		close(resCh)
		close(errCh)
		if ds.Store != nil {
			_ = ds.Store.Close()
		}
		for e := range errCh {
			return nil, 0, 0, e
		}
		for r := range resCh {
			out = append(out, r)
		}
		ds = nil
		runtime.GC()
	}
	return out, makerFee, takerFee, nil
}

func main() {
	dataDir := flag.String("data-dir", "/tmp/trml-smartlab-data", "Isolated CoW sandbox dir containing cache/ and standalone backtest.db")
	outDir := flag.String("out-dir", "research_notes/2026-12-14_smart_engine_lab/evidence_v2/eq200", "Output CSV/JSON directory")
	equity := flag.Float64("equity", 200.0, "Initial equity USDT")
	mode := flag.String("mode", "both", "Simulation mode: annual, continuous, or both")
	dsrN := flag.Int("dsr-n", 449, "Cumulative trial count N for Deflated Sharpe")
	workers := flag.Int("workers", 3, "Max concurrent simulations per window")
	stressesFlag := flag.String("stresses", "1.0,1.75,2.5", "Comma-separated friction multipliers")
	flag.Parse()

	cacheDir, err := validateSandboxDataDir(*dataDir)
	if err != nil {
		fmt.Fprintf(os.Stderr, "%v\n", err)
		os.Exit(1)
	}

	var stresses []float64
	for _, part := range strings.Split(*stressesFlag, ",") {
		s, pErr := strconv.ParseFloat(strings.TrimSpace(part), 64)
		if pErr != nil {
			fmt.Fprintf(os.Stderr, "invalid stress %q: %v\n", part, pErr)
			os.Exit(1)
		}
		stresses = append(stresses, s)
	}

	variants := frozenVariants()
	ctx := context.Background()
	runAnnual := *mode == "annual" || *mode == "both"
	runCont := *mode == "continuous" || *mode == "both"
	if !runAnnual && !runCont {
		fmt.Fprintf(os.Stderr, "invalid --mode=%q (expected annual, continuous, or both)\n", *mode)
		os.Exit(1)
	}

	var allSLRiskRows, allIntegrityRows, allBootstrapRows [][]string
	var makerFee, takerFee float64

	if runAnnual {
		annualWin := []timeWindow{
			{Label: "2022", Year: 2022, From: time.Date(2022, 1, 1, 0, 0, 0, 0, time.UTC), To: time.Date(2023, 1, 1, 0, 0, 0, 0, time.UTC)},
			{Label: "2023", Year: 2023, From: time.Date(2023, 1, 1, 0, 0, 0, 0, time.UTC), To: time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC)},
			{Label: "2024", Year: 2024, From: time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC), To: time.Date(2025, 1, 1, 0, 0, 0, 0, time.UTC)},
			{Label: "2025", Year: 2025, From: time.Date(2025, 1, 1, 0, 0, 0, 0, time.UTC), To: time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)},
			{Label: "2026", Year: 2026, From: time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC), To: time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC)},
		}
		outcomes, mk, tk, rErr := runWindows(ctx, cacheDir, annualWin, variants, stresses, *equity, *dsrN, *workers)
		if rErr != nil {
			fmt.Fprintf(os.Stderr, "annual mode failed: %v\n", rErr)
			os.Exit(1)
		}
		makerFee, takerFee = mk, tk
		exp, expErr := exportModeArtifacts(*outDir, "annual", variants, outcomes, stresses, *equity, *dsrN, makerFee, takerFee)
		if expErr != nil {
			fmt.Fprintf(os.Stderr, "export annual failed: %v\n", expErr)
			os.Exit(1)
		}
		allSLRiskRows = append(allSLRiskRows, exp.SLRiskRows...)
		allIntegrityRows = append(allIntegrityRows, exp.IntegrityRows...)
		allBootstrapRows = append(allBootstrapRows, exp.BootstrapRows...)
	}

	if runCont {
		contWin := []timeWindow{
			{Label: "2022_2026", Year: 2022, From: time.Date(2022, 1, 1, 0, 0, 0, 0, time.UTC), To: time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC)},
		}
		outcomes, mk, tk, rErr := runWindows(ctx, cacheDir, contWin, variants, stresses, *equity, *dsrN, *workers)
		if rErr != nil {
			fmt.Fprintf(os.Stderr, "continuous mode failed: %v\n", rErr)
			os.Exit(1)
		}
		makerFee, takerFee = mk, tk
		exp, expErr := exportModeArtifacts(*outDir, "continuous", variants, outcomes, stresses, *equity, *dsrN, makerFee, takerFee)
		if expErr != nil {
			fmt.Fprintf(os.Stderr, "export continuous failed: %v\n", expErr)
			os.Exit(1)
		}
		allSLRiskRows = append(allSLRiskRows, exp.SLRiskRows...)
		allIntegrityRows = append(allIntegrityRows, exp.IntegrityRows...)
		allBootstrapRows = append(allBootstrapRows, exp.BootstrapRows...)
	}

	if err := writeCSV(filepath.Join(*outDir, "paired_bootstrap_175x.csv"),
		[]string{"mode", "comparison", "block_days", "num_days", "mean_diff_bps", "ci95_lo_bps", "ci95_hi_bps", "pct_le_zero"},
		allBootstrapRows); err != nil {
		fmt.Fprintf(os.Stderr, "write paired_bootstrap_175x.csv failed: %v\n", err)
		os.Exit(1)
	}
	if err := writeCSV(filepath.Join(*outDir, "sl_risk_audit_175x.csv"),
		[]string{"mode", "variant", "sleeve", "trades", "sl_above_8pct", "sl_above_10pct", "avg_sl_dist_pct", "max_sl_dist_pct", "avg_risk_usdt", "max_risk_usdt", "avg_risk_pct_eq", "max_risk_pct_eq"},
		allSLRiskRows); err != nil {
		fmt.Fprintf(os.Stderr, "write sl_risk_audit_175x.csv failed: %v\n", err)
		os.Exit(1)
	}
	if err := writeCSV(filepath.Join(*outDir, "data_integrity_175x.csv"),
		[]string{"mode", "variant", "year_month", "zero_funding_trades_gt8h", "symbols"},
		allIntegrityRows); err != nil {
		fmt.Fprintf(os.Stderr, "write data_integrity_175x.csv failed: %v\n", err)
		os.Exit(1)
	}

	effectiveCfg := map[string]any{
		"generated_at_utc": time.Now().UTC().Format(time.RFC3339),
		"initial_equity":   *equity,
		"dsr_n":            *dsrN,
		"stresses":         stresses,
		"maker_fee_rate":   makerFee,
		"taker_fee_rate":   takerFee,
		"honest_mode":      true,
		"universe_mode":    "pit",
		"compounding":      true,
		"warmup_days":      125,
		"variants":         variants,
	}
	if err := writeJSON(filepath.Join(*outDir, "effective_config.json"), effectiveCfg); err != nil {
		fmt.Fprintf(os.Stderr, "write effective_config.json failed: %v\n", err)
		os.Exit(1)
	}
	fmt.Printf("SmartLab v2 completed cleanly -> %s\n", *outDir)
}
