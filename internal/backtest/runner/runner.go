package runner

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/shopspring/decimal"
	"trml/internal/backtest/data"
	"trml/internal/backtest/metrics"
	"trml/internal/backtest/replay"
	"trml/internal/backtest/report"
	"trml/internal/backtest/simbroker"
	"trml/internal/backtest/validation"
	"trml/internal/config"
	"trml/internal/model"
	"trml/internal/scanner"
	"trml/internal/strategy"
)

// CommonOptions holds shared CLI/runner parameters across run, walkforward, and stress.
type CommonOptions struct {
	EnvPath             string
	CacheDir            string
	SymbolsCSV          string
	Interval            string
	ExecTF              string
	UniverseMode        string
	From                time.Time
	To                  time.Time
	InitialEquity       float64
	Offline             bool
	AllowRESTFallback   bool
	DynamicUniverse     bool
	WarmupBars          int
	TodayMode           bool
	TodayStartUTC       time.Time
	OverrideCompounding *bool
	Unconstrained       bool
	Compounding         bool
	CommitHash          string
	BenchmarkSym        string
	SaveToDB            bool
	HonestMode          bool
	ForceMarket         bool
	DSRTrials           int

	// Report export paths (optional)
	OutMarkdown  string
	OutTradesCSV string
	OutEquityCSV string
	OutJSON      string
}

// RunOptions configures a single full backtest run.
type RunOptions struct {
	CommonOptions
	SLGapFill                   bool
	DeductPendingMargin         bool
	OverrideSLGapFill           *bool
	OverrideDeductPendingMargin *bool
	OverrideCompounding         *bool
}

// WalkForwardOptions configures rolling Walk-Forward validation.
type WalkForwardOptions struct {
	CommonOptions
	TrainDays int
	TestDays  int
	StepDays  int
}

// StressOptions configures escalating friction stress scenarios.
type StressOptions struct {
	CommonOptions
	Multipliers    []float64
	TestPen2       bool
	TestMarketOnly bool
}

// LoadedDataset bundles point-in-time universe, OHLCV, optional 1m sub-bars, funding, onboard dates, and SQLite store.
type LoadedDataset struct {
	AppCfg        *config.Config
	Interval      string
	CandleDur     time.Duration
	ExecTF        string
	RequestedFrom time.Time
	TodayStartUTC time.Time
	UniverseCfg   scanner.UniverseConfig
	InitialEquity float64
	Symbols       []string
	Catalog       data.CatalogedExchangeInfo
	ListingTimes  map[string]time.Time
	UniverseRes   data.UniverseResolution
	CandleMap     map[string][]data.HistoricalCandle
	ExecCandles   map[string][]data.HistoricalCandle
	Filters       map[string]model.ExchangeFilter
	FundingMgr    *data.FundingManager
	Store         *data.BacktestStore
	HTTPClient    *data.BacktestHTTPClient
}

// Close releases SQLite connections associated with the loaded dataset.
func (d *LoadedDataset) Close() {
	if d != nil && d.Store != nil {
		_ = d.Store.Close()
		d.Store = nil
	}
}

// RunOutput holds results, metrics, Monte Carlo telemetry, DSR, and formatted markdown output.
type RunOutput struct {
	RunID                 string
	Summary               metrics.BacktestSummary
	MonteCarlo            validation.MonteCarloResult
	DeflatedSharpe        *validation.DeflatedSharpeResult
	RejectReasons         map[string]int64
	DetailedRejectReasons map[string]int64
	Trades                []simbroker.SimTradeRecord
	EquityCurve           []simbroker.EquityPoint
	Markdown              string
	Meta                  report.ReportMeta
}

// PrepareDataset loads configuration, universe, klines, optional 1m execution bars, funding, and onboard listing times.
func PrepareDataset(ctx context.Context, opts CommonOptions) (*LoadedDataset, error) {
	if opts.CacheDir == "" {
		opts.CacheDir = filepath.Join("data", "backtest", "cache")
	}
	if opts.BenchmarkSym == "" {
		opts.BenchmarkSym = scanner.BenchmarkSymbol
	}
	if opts.UniverseMode == "" {
		opts.UniverseMode = "pit"
	}

	appCfg, err := LoadConfigForBacktest(opts.EnvPath)
	if err != nil {
		return nil, fmt.Errorf("failed loading backtest config (%s): %w", opts.EnvPath, err)
	}

	initEq := 125.0
	if appCfg != nil && appCfg.InitialEquity.GreaterThan(decimal.Zero) {
		initEq = appCfg.InitialEquity.InexactFloat64()
	}
	if opts.InitialEquity > 0 {
		initEq = opts.InitialEquity
	}

	interval, candleDur, univCfg := ResolveBacktestUniverseConfig(appCfg, opts.Interval)

	requestedFrom := opts.From
	loadFrom := opts.From
	minLead := ComputePreFromWarmupLead(appCfg, candleDur)

	todayStart := opts.TodayStartUTC
	if opts.TodayMode {
		if todayStart.IsZero() {
			ref := opts.To.UTC()
			if ref.IsZero() {
				ref = time.Now().UTC()
			}
			todayStart = time.Date(ref.Year(), ref.Month(), ref.Day(), 0, 0, 0, 0, time.UTC)
		}
		if requiredFrom := todayStart.Add(-minLead); opts.From.IsZero() || opts.From.After(requiredFrom) {
			opts.From = requiredFrom
		}
		loadFrom = opts.From
	} else if !opts.From.IsZero() {
		loadFrom = opts.From.Add(-minLead)
	}

	dirs := data.ResolveBacktestDirs(opts.CacheDir)
	store, dbErr := data.OpenBacktestStore(dirs.DBPath)
	if dbErr != nil {
		slog.Warn("gagal membuka backtest.db; hasil tidak disimpan ke sqlite", "err", dbErr)
	}

	httpClient := data.NewBacktestHTTPClient(data.BacktestHTTPConfig{AllowRESTFallback: opts.AllowRESTFallback})
	minFloorVol := univCfg.SLV3MinVol24h
	if !univCfg.SLV3Enabled {
		for _, pair := range []struct {
			en  bool
			vol float64
		}{
			{univCfg.SLV4Enabled, univCfg.SLV4MinVol24h},
			{univCfg.SLV5Enabled, univCfg.SLV5MinVol24h},
			{univCfg.SLV2Enabled, univCfg.SLV2MinVol24h},
		} {
			if pair.en {
				minFloorVol = pair.vol
				break
			}
		}
	}
	symbols, cat, univRes := ResolveDatasetSymbols(
		ctx, opts.SymbolsCSV, opts.UniverseMode, opts.DynamicUniverse,
		opts.Offline, opts.CacheDir, minFloorVol, httpClient, store,
	)

	dl := data.NewDownloader(opts.CacheDir)
	dl.SetHTTPClient(httpClient)
	dl.SetStore(store)
	if opts.Offline {
		dl.SetOffline(true)
	}

	allowDelisted := strings.EqualFold(strings.TrimSpace(opts.UniverseMode), "pit")
	candleMap, filters := LoadCandlesParallelWithCatalog(ctx, dl, symbols, interval, loadFrom, opts.To, cat, store, allowDelisted)
	if len(candleMap) == 0 {
		if store != nil {
			_ = store.Close()
		}
		return nil, fmt.Errorf("no candle data available in [%s..%s]", opts.From.Format("2006-01-02"), opts.To.Format("2006-01-02"))
	}

	listingTimes := inferListingTimes(dirs, candleMap, cat, interval)

	rawExecTF := strings.ToLower(strings.TrimSpace(opts.ExecTF))
	execTF := rawExecTF
	if execTF == "" {
		execTF = interval
	} else if execTF != "1m" && !strings.EqualFold(execTF, interval) {
		slog.Warn("exec-tf tidak didukung untuk interval utama; fallback ke interval utama", "requested_exec_tf", opts.ExecTF, "interval", interval)
		execTF = interval
	}
	var execCandles map[string][]data.HistoricalCandle
	if execTF == "1m" && !strings.EqualFold(interval, "1m") {
		execCandles, _ = LoadCandlesParallelWithCatalog(ctx, dl, symbols, "1m", loadFrom, opts.To, cat, store, allowDelisted)
		if len(execCandles) == 0 {
			slog.Warn("Sub-bar 1m cache kosong; fallback ke eksekusi bar utama", "interval", interval)
			execCandles = nil
			execTF = interval
		}
	}

	fundingMgr := data.NewFundingManager(opts.CacheDir)
	fundingMgr.SetHTTPClient(httpClient)
	if opts.Offline {
		fundingMgr.SetOffline(true)
	}
	_ = fundingMgr.LoadFundingRates(ctx, symbols, loadFrom, opts.To)

	return &LoadedDataset{
		AppCfg:        appCfg,
		Interval:      interval,
		CandleDur:     candleDur,
		ExecTF:        execTF,
		RequestedFrom: requestedFrom,
		TodayStartUTC: todayStart,
		UniverseCfg:   univCfg,
		InitialEquity: initEq,
		Symbols:       symbols,
		Catalog:       cat,
		ListingTimes:  listingTimes,
		UniverseRes:   univRes,
		CandleMap:     candleMap,
		ExecCandles:   execCandles,
		Filters:       filters,
		FundingMgr:    fundingMgr,
		Store:         store,
		HTTPClient:    httpClient,
	}, nil
}

// ExecuteRun executes a complete single-window Backtest v2 pipeline, persists to backtest.db, and exports reports.
func ExecuteRun(ctx context.Context, ds *LoadedDataset, opts RunOptions) (*RunOutput, error) {
	if ds == nil {
		return nil, fmt.Errorf("nil dataset")
	}

	evalCfg, brokerCfg, replayCfg := BuildEngineConfigs(ds, opts)
	sim := simbroker.NewSimBroker(brokerCfg)
	eng := replay.NewReplayEngine(replayCfg, evalCfg, sim, ds.CandleMap, ds.Filters)

	if err := eng.Run(ctx); err != nil {
		return nil, err
	}

	equityCurve := sim.EquityCurve
	if !opts.TodayMode && !ds.RequestedFrom.IsZero() {
		equityCurve = trimEquityCurveFrom(sim.EquityCurve, ds.RequestedFrom)
	}

	execAudit := BuildExecutionAudit(sim.Stats, eng.Stats)
	summary := metrics.CalculateMetricsV2(
		sim.ClosedTrades, equityCurve, ds.InitialEquity,
		ds.CandleMap[ds.getBenchmarkSym(opts.BenchmarkSym)], execAudit,
	)

	var mc validation.MonteCarloResult
	if brokerCfg.EquityModeCompounding {
		mc = validation.RunCompoundingMonteCarlo(summary.Trades, ds.InitialEquity, 1000, 42)
	} else {
		mc = validation.RunMonteCarlo(validation.ExtractAggregatedPnLs(summary), ds.InitialEquity, 1000, 42)
	}
	dsrTrials := opts.DSRTrials
	if dsrTrials <= 0 {
		dsrTrials = 50
	}
	dsr := validation.CalculateDeflatedSharpe(equityCurve, ds.InitialEquity, dsrTrials)
	runID := generateRunID("run")

	meta := buildReportMeta(runID, ds, opts.CommonOptions, brokerCfg, evalCfg, sim.ClosedTrades, &mc, &dsr, nil, nil)
	md := report.GenerateMarkdownReport(summary, meta, eng.RejectReasons)

	out := &RunOutput{
		RunID:                 runID,
		Summary:               summary,
		MonteCarlo:            mc,
		DeflatedSharpe:        &dsr,
		RejectReasons:         eng.RejectReasons,
		DetailedRejectReasons: eng.DetailedRejectReasons,
		Trades:                sim.ClosedTrades,
		EquityCurve:           equityCurve,
		Markdown:              md,
		Meta:                  meta,
	}

	if opts.SaveToDB && ds.Store != nil {
		if err := persistRunResult(ctx, ds.Store, runID, "run", ds, opts.CommonOptions, brokerCfg.EquityModeCompounding, brokerCfg.SLGapFillEnabled, replayCfg.DeductPendingMargin, opts.HonestMode, summary, sim.ClosedTrades, equityCurve, nil); err != nil {
			slog.Warn("gagal menyimpan run ke backtest.db", "run_id", runID, "err", err)
		}
	}

	if err := exportArtifacts(opts.CommonOptions, md, report.JSONReportPayload{
		RunID:                 runID,
		CommitHash:            meta.CommitHash,
		DataRangeFrom:         meta.DataRangeFrom,
		DataRangeTo:           meta.DataRangeTo,
		Summary:               summary,
		RejectReasons:         eng.RejectReasons,
		DetailedRejectReasons: eng.DetailedRejectReasons,
		MonteCarlo:            &mc,
		DeflatedSharpe:        &dsr,
		Trades:                sim.ClosedTrades,
		EquityCurve:           equityCurve,
	}, sim.ClosedTrades, equityCurve); err != nil {
		return out, err
	}
	return out, nil
}

// ExecuteWalkForward runs rolling IS/OOS validation, saves folds to backtest.db, and exports reports.
func ExecuteWalkForward(ctx context.Context, ds *LoadedDataset, opts WalkForwardOptions) (*validation.WalkForwardReport, string, error) {
	if ds == nil {
		return nil, "", fmt.Errorf("nil dataset")
	}
	runOpts := RunOptions{CommonOptions: opts.CommonOptions}
	evalCfg, brokerCfg, replayCfg := BuildEngineConfigs(ds, runOpts)

	bench := ds.getBenchmarkSym(opts.BenchmarkSym)
	wfaRes, err := validation.RunWalkForward(ctx, validation.WalkForwardConfig{
		TrainDays:     opts.TrainDays,
		TestDays:      opts.TestDays,
		StepDays:      opts.StepDays,
		From:          opts.From,
		To:            opts.To,
		InitialEquity: ds.InitialEquity,
		BenchmarkSym:  bench,
		ReplayCfg:     replayCfg,
		EvalCfg:       evalCfg,
		BrokerCfg:     brokerCfg,
		CandleMap:     ds.CandleMap,
		Filters:       ds.Filters,
	})
	if err != nil {
		return nil, "", err
	}

	var mc validation.MonteCarloResult
	if brokerCfg.EquityModeCompounding {
		mc = validation.RunCompoundingMonteCarlo(wfaRes.StitchedOOSSummary.Trades, ds.InitialEquity, 1000, 42)
	} else {
		mc = validation.RunMonteCarlo(validation.ExtractAggregatedPnLs(wfaRes.StitchedOOSSummary), ds.InitialEquity, 1000, 42)
	}
	runID := generateRunID("wfa")

	var storedFolds []data.WalkForwardFoldRecord
	for _, f := range wfaRes.Folds {
		storedFolds = append(storedFolds, data.WalkForwardFoldRecord{
			FoldIndex:      f.FoldIndex,
			IsFromUTC:      f.ISFrom.UTC().Format("2006-01-02"),
			IsToUTC:        f.ISTo.UTC().Format("2006-01-02"),
			OOSFromUTC:     f.OOSFrom.UTC().Format("2006-01-02"),
			OOSToUTC:       f.OOSTo.UTC().Format("2006-01-02"),
			ISExpectancy:   f.ISSummary.ExpectancyUSDT,
			OOSExpectancy:  f.OOSSummary.ExpectancyUSDT,
			DegradationPct: f.DegradationPct,
			Verdict:        f.Verdict,
		})
	}
	if opts.SaveToDB && ds.Store != nil {
		if err := persistRunResult(ctx, ds.Store, runID, "walkforward", ds, opts.CommonOptions, brokerCfg.EquityModeCompounding, brokerCfg.SLGapFillEnabled, replayCfg.DeductPendingMargin, opts.HonestMode, wfaRes.StitchedOOSSummary, nil, wfaRes.StitchedOOSCurve, storedFolds); err != nil {
			slog.Warn("gagal menyimpan walkforward run ke backtest.db", "run_id", runID, "err", err)
		}
	}

	dsrTrials := opts.DSRTrials
	if dsrTrials <= 0 {
		dsrTrials = 50
	}
	dsr := validation.CalculateDeflatedSharpe(wfaRes.StitchedOOSCurve, ds.InitialEquity, dsrTrials)

	meta := buildReportMeta(runID, ds, opts.CommonOptions, brokerCfg, evalCfg, nil, &mc, &dsr, nil, &wfaRes)
	md := report.GenerateMarkdownReport(wfaRes.StitchedOOSSummary, meta, nil)

	if err := exportArtifacts(opts.CommonOptions, md, report.JSONReportPayload{
		RunID:          runID,
		CommitHash:     meta.CommitHash,
		DataRangeFrom:  meta.DataRangeFrom,
		DataRangeTo:    meta.DataRangeTo,
		Summary:        wfaRes.StitchedOOSSummary,
		MonteCarlo:     &mc,
		DeflatedSharpe: &dsr,
		WalkForward:    &wfaRes,
		EquityCurve:    wfaRes.StitchedOOSCurve,
	}, nil, wfaRes.StitchedOOSCurve); err != nil {
		return &wfaRes, md, err
	}
	return &wfaRes, md, nil
}

// ExecuteStress runs the friction stress matrix across slippage multipliers and generates a report.
func ExecuteStress(ctx context.Context, ds *LoadedDataset, opts StressOptions) ([]validation.StressScenario, string, error) {
	if ds == nil {
		return nil, "", fmt.Errorf("nil dataset")
	}
	runOpts := RunOptions{CommonOptions: opts.CommonOptions}
	evalCfg, brokerCfg, replayCfg := BuildEngineConfigs(ds, runOpts)
	bench := ds.getBenchmarkSym(opts.BenchmarkSym)

	scenarios, err := validation.RunFrictionStressMatrix(ctx, validation.StressConfig{
		BaseReplayCfg:  replayCfg,
		EvalCfg:        evalCfg,
		BaseBrokerCfg:  brokerCfg,
		CandleMap:      ds.CandleMap,
		Filters:        ds.Filters,
		BenchmarkSym:   bench,
		Multipliers:    opts.Multipliers,
		TestPen2:       opts.TestPen2,
		TestMarketOnly: opts.TestMarketOnly,
	})
	if err != nil {
		return nil, "", err
	}

	baseSummary := metrics.BacktestSummary{}
	if len(scenarios) > 0 {
		baseSummary = scenarios[0].Summary
	}
	runID := generateRunID("stress")
	meta := buildReportMeta(runID, ds, opts.CommonOptions, brokerCfg, evalCfg, nil, nil, nil, scenarios, nil)
	md := report.GenerateMarkdownReport(baseSummary, meta, nil)

	if err := exportArtifacts(opts.CommonOptions, md, report.JSONReportPayload{
		RunID:           runID,
		CommitHash:      meta.CommitHash,
		DataRangeFrom:   meta.DataRangeFrom,
		DataRangeTo:     meta.DataRangeTo,
		Summary:         baseSummary,
		StressScenarios: scenarios,
	}, nil, nil); err != nil {
		return scenarios, md, err
	}
	return scenarios, md, nil
}

// BuildEngineConfigs translates dataset & run flags into aligned EvaluatorConfig, SimBrokerConfig, and ReplayConfig.
func BuildEngineConfigs(ds *LoadedDataset, opts RunOptions) (strategy.EvaluatorConfig, simbroker.SimBrokerConfig, replay.ReplayConfig) {
	var evalCfg strategy.EvaluatorConfig
	var brokerCfg simbroker.SimBrokerConfig
	if ds.AppCfg != nil {
		evalCfg = BuildEvaluatorConfigFromAppConfig(ds.AppCfg)
		brokerCfg = BuildSimBrokerConfigFromAppConfig(ds.AppCfg, ds.InitialEquity)
	} else {
		evalCfg = BuildDefaultEvaluatorConfig(opts.EnvPath)
		brokerCfg = BuildSimBrokerConfig(opts.EnvPath, ds.InitialEquity)
	}
	if ds.CandleDur > 0 {
		evalCfg.CandleDuration = ds.CandleDur
		brokerCfg.CandleDuration = ds.CandleDur
	}

	if ds.AppCfg != nil && ds.AppCfg.MaxSlots > 0 {
		brokerCfg.MaxSlots = ds.AppCfg.MaxSlots
	}
	if opts.OverrideCompounding != nil {
		brokerCfg.EquityModeCompounding = *opts.OverrideCompounding
	} else if opts.CommonOptions.OverrideCompounding != nil {
		brokerCfg.EquityModeCompounding = *opts.CommonOptions.OverrideCompounding
	} else if opts.Compounding || (ds.AppCfg != nil && ds.AppCfg.EquityModeCompounding) {
		brokerCfg.EquityModeCompounding = true
	}
	if opts.OverrideSLGapFill != nil {
		brokerCfg.SLGapFillEnabled = *opts.OverrideSLGapFill
	} else if opts.SLGapFill || (ds.AppCfg != nil && ds.AppCfg.SLGapFillEnabled) {
		brokerCfg.SLGapFillEnabled = true
	}
	if opts.HonestMode {
		brokerCfg.LimitMinPenetrationBps = 4.0
		brokerCfg.LimitMinVolumeThroughMult = 10.0
		brokerCfg.DynamicSlippageRangeMult = 0.05
		brokerCfg.LatencyAdverseBps = 1.5
		brokerCfg.SLGapFillEnabled = true
	}
	if opts.ForceMarket {
		brokerCfg.ForceMarketEntry = true
		evalCfg.SLV2.EntryOrderType = "MARKET"
		evalCfg.SLV3.EntryOrderType = "MARKET"
		evalCfg.SLV4.EntryOrderType = "MARKET"
		evalCfg.SLV5.EntryOrderType = "MARKET"
	}
	if opts.Unconstrained {
		brokerCfg.MaxSlots = 1000
		brokerCfg.MaxDailyDrawdownPct = -1.0
		brokerCfg.MaxWeeklyDrawdownPct = 0.0
		evalCfg.MaxSlots = 1000
		evalCfg.MaxDirectionalSlots = 0
		evalCfg.MaxEntriesPerCycle = 0
		evalCfg.MaxWeeklyDrawdownPct = 0.0
		evalCfg.SLV2.CooldownMinutes = 0
		evalCfg.SLV3.CooldownMinutes = 0
		evalCfg.SLV4.CooldownMinutes = 0
		evalCfg.SLV5.CooldownMinutes = 0
		evalCfg.SLV5.StandbyMaxBaseSlots = 999
		evalCfg.SLV5.StandbyMinIdle = 0
		evalCfg.SLV5.StandbyMaxOwnSlots = 0
		evalCfg.SLV2.MaxOwnSlots = 0
		evalCfg.SLV3.MaxOwnSlots = 0
		evalCfg.SLV4.MaxOwnSlots = 0
		evalCfg.SLV5.MaxOwnSlots = 0
		evalCfg.StoplossGuard.TradeLimit = 0
	}

	warmup := opts.WarmupBars
	if warmup <= 0 {
		warmup = 200
	}
	todayCutoff := opts.TodayStartUTC
	if todayCutoff.IsZero() {
		todayCutoff = ds.TodayStartUTC
	}
	if (opts.TodayMode || !todayCutoff.IsZero()) && len(ds.CandleMap) > 0 {
		if todayCutoff.IsZero() {
			ref := opts.To.UTC()
			if ref.IsZero() {
				ref = time.Now().UTC()
			}
			todayCutoff = time.Date(ref.Year(), ref.Month(), ref.Day(), 0, 0, 0, 0, time.UTC)
		}
		if preCount := countUniquePreCutoffBars(ds.CandleMap, todayCutoff); preCount > 0 {
			warmup = preCount
		}
	} else if !ds.RequestedFrom.IsZero() && len(ds.CandleMap) > 0 {
		if preCount := countUniquePreCutoffBars(ds.CandleMap, ds.RequestedFrom); preCount > 0 {
			warmup = preCount
		}
	}

	deductPending := opts.DeductPendingMargin || (ds.AppCfg != nil && ds.AppCfg.DeductPendingMargin)
	if opts.OverrideDeductPendingMargin != nil {
		deductPending = *opts.OverrideDeductPendingMargin
	}

	spreadFrac := evalCfg.MaxSpreadPct / 100.0
	if spreadFrac <= 0 || spreadFrac > 0.01 {
		spreadFrac = 0.0002
	}

	replayCfg := replay.ReplayConfig{
		WarmupBars:               warmup,
		SpreadPct:                spreadFrac,
		FundingRate:              0.0001,
		FundingMgr:               ds.FundingMgr,
		ExecCandleMap:            ds.ExecCandles,
		BenchmarkSym:             ds.getBenchmarkSym(opts.BenchmarkSym),
		ListingTimes:             ds.ListingTimes,
		UnconstrainedMode:        opts.Unconstrained,
		DeductPendingMargin:      deductPending,
		EquityModeCompounding:    brokerCfg.EquityModeCompounding,
		SettleOpenPositionsAtEnd: true,
	}
	return evalCfg, brokerCfg, replayCfg
}

// BuildExecutionAudit adapts broker & replay telemetry into metrics.ExecutionAudit.
func BuildExecutionAudit(bStats simbroker.SimExecutionStats, rStats replay.ReplayStats) *metrics.ExecutionAudit {
	return &metrics.ExecutionAudit{
		SimExecutionStats: bStats,
		SubBarExecCount:   rStats.SubBarExecCount,
		DelistForceClosed: rStats.DelistForceClosed,
	}
}

func (d *LoadedDataset) getBenchmarkSym(override string) string {
	if override != "" {
		return override
	}
	return scanner.BenchmarkSymbol
}

func generateRunID(prefix string) string {
	var b [4]byte
	_, _ = rand.Read(b[:])
	return fmt.Sprintf("%s-%s-%s", prefix, time.Now().UTC().Format("20060102-150405"), hex.EncodeToString(b[:]))
}

func buildReportMeta(
	runID string,
	ds *LoadedDataset,
	opts CommonOptions,
	brokerCfg simbroker.SimBrokerConfig,
	evalCfg strategy.EvaluatorConfig,
	trades []simbroker.SimTradeRecord,
	mc *validation.MonteCarloResult,
	dsr *validation.DeflatedSharpeResult,
	stress []validation.StressScenario,
	wfa *validation.WalkForwardReport,
) report.ReportMeta {
	makerBps := evalCfg.Sizing.MakerFeeRate.Mul(decimal.NewFromFloat(10000)).InexactFloat64()
	takerBps := evalCfg.Sizing.TakerFeeRate.Mul(decimal.NewFromFloat(10000)).InexactFloat64()
	slipBps := evalCfg.Sizing.SlippageRate.Mul(decimal.NewFromFloat(10000)).InexactFloat64()
	feeModel := fmt.Sprintf("Maker %.1f bps, Taker %.1f bps, Slippage %.1f bps | Real Binance Funding & Dynamic Spread", makerBps, takerBps, slipBps)
	if brokerCfg.DynamicSlippageRangeMult > 0 || brokerCfg.LatencyAdverseBps > 0 {
		feeModel = fmt.Sprintf("%s | HONEST DynSlip=%.0f%%*Range, Lat=%.1f bps",
			feeModel, brokerCfg.DynamicSlippageRangeMult*100.0, brokerCfg.LatencyAdverseBps)
	}

	entryTypeLabel := brokerCfg.EntryOrderType
	if brokerCfg.ForceMarketEntry {
		entryTypeLabel = "FORCE_MARKET"
	}
	execMode := fmt.Sprintf("%s (%s step), Penetration %d Tick, Intrabar SL-First, Repeg=%d, Timeout=%s",
		entryTypeLabel, ds.ExecTF, brokerCfg.PenetrationTicks, brokerCfg.MaxEntryRepegAttempts, brokerCfg.LimitOrderTimeout)
	if brokerCfg.LimitMinPenetrationBps > 0 || brokerCfg.LimitMinVolumeThroughMult > 0 {
		execMode = fmt.Sprintf("%s | HONEST (Pen>=%.1fbps, Vol>=%.0fx, GapFill=%v)",
			execMode, brokerCfg.LimitMinPenetrationBps, brokerCfg.LimitMinVolumeThroughMult, brokerCfg.SLGapFillEnabled)
	}
	if opts.Unconstrained {
		execMode = "UNCONSTRAINED SIGNAL EVALUATION (1 R flat, unlimited concurrent slots, 0 cooldown)"
	}

	univInfo := fmt.Sprintf("mode=%s | %d loaded (%d active, %d delisted, %d TradFi blocklisted)",
		opts.UniverseMode, len(ds.CandleMap), ds.UniverseRes.ActiveCryptoCount, ds.UniverseRes.DelistedCount, ds.UniverseRes.BlocklistedTradFi)

	return report.ReportMeta{
		RunID:              runID,
		CommitHash:         opts.CommitHash,
		DataRangeFrom:      opts.From.UTC().Format("2006-01-02"),
		DataRangeTo:        opts.To.UTC().Format("2006-01-02"),
		Symbols:            ds.Symbols,
		UniverseDisclosure: univInfo,
		ExecutionMode:      execMode,
		FeeModel:           feeModel,
		FeaturesMode:       fmt.Sprintf("D1_DUO_PURE (4h Long + 2h Short) | Kline %s (Exec %s) + Real Binance Filters, OnboardDate & Funding", ds.Interval, ds.ExecTF),
		Trades:             trades,
		MonteCarlo:         mc,
		DeflatedSharpe:     dsr,
		StressScenarios:    stress,
		WalkForward:        wfa,
	}
}

func persistRunResult(
	ctx context.Context,
	store *data.BacktestStore,
	runID, mode string,
	ds *LoadedDataset,
	opts CommonOptions,
	compounding, slGapFill, deductPendingMargin, honestMode bool,
	summary metrics.BacktestSummary,
	trades []simbroker.SimTradeRecord,
	curve []simbroker.EquityPoint,
	folds []data.WalkForwardFoldRecord,
) error {
	maxSlots := 0
	maxDirSlots := 0
	maxEntriesPerCycle := 0
	slv2Enabled := false
	slv3Enabled := false
	slv4Enabled := false
	slv5Enabled := false
	minAgeDays := 0
	if ds.AppCfg != nil {
		maxSlots = ds.AppCfg.MaxSlots
		maxDirSlots = ds.AppCfg.MaxDirectionalSlots
		maxEntriesPerCycle = ds.AppCfg.MaxEntriesPerCycle
		slv2Enabled = ds.AppCfg.Duo.SLV2.Enabled
		slv3Enabled = ds.AppCfg.Duo.SLV3.Enabled
		slv4Enabled = ds.AppCfg.Duo.SLV4.Enabled
		slv5Enabled = ds.AppCfg.Duo.SLV5.Enabled
		minAgeDays = ds.AppCfg.Duo.MinListingAgeDays
	}
	cfgBytes, _ := json.Marshal(map[string]any{
		"strategy":              "D1_DUO_PURE",
		"interval":              ds.Interval,
		"exec_tf":               ds.ExecTF,
		"universe":              opts.UniverseMode,
		"compounding":           compounding,
		"symbols_cnt":           len(ds.Symbols),
		"max_slots":             maxSlots,
		"max_directional_slots": maxDirSlots,
		"max_entries_per_cycle": maxEntriesPerCycle,
		"slv2_enabled":          slv2Enabled,
		"slv3_enabled":          slv3Enabled,
		"slv4_enabled":          slv4Enabled,
		"slv5_enabled":          slv5Enabled,
		"min_listing_age_days":  minAgeDays,
		"sl_gap_fill":           slGapFill,
		"deduct_pending_margin": deductPendingMargin,
		"honest_mode":           honestMode,
	})
	runRec := data.BacktestRunRecord{
		RunID:         runID,
		CommitHash:    opts.CommitHash,
		Mode:          mode,
		FromUTC:       opts.From.UTC().Format("2006-01-02"),
		ToUTC:         opts.To.UTC().Format("2006-01-02"),
		ExecTF:        ds.ExecTF,
		OIMode:        "none",
		UniverseMode:  opts.UniverseMode,
		TotalTrades:   summary.TotalTrades,
		WinRatePct:    summary.WinRatePct,
		NetPnLUSDT:    summary.TotalNetPnL,
		ProfitFactor:  summary.ProfitFactor,
		MTMMaxDDPct:   summary.MTMMaxDrawdownPct,
		ExpectancyUSD: summary.ExpectancyUSDT,
		OICoveragePct: 0,
		ConfigJSON:    string(cfgBytes),
	}

	storedTrades := make([]data.StoredRunTrade, 0, len(trades))
	for _, tr := range trades {
		storedTrades = append(storedTrades, data.StoredRunTrade{
			Symbol:      tr.Symbol,
			Side:        string(tr.Side),
			EntryTimeMs: tr.EntryTime.UnixMilli(),
			ExitTimeMs:  tr.ExitTime.UnixMilli(),
			EntryPrice:  tr.EntryPrice.InexactFloat64(),
			ExitPrice:   tr.ExitPrice.InexactFloat64(),
			Qty:         tr.Qty.InexactFloat64(),
			NetPnLUSDT:  tr.NetPnL.InexactFloat64(),
			FeeUSDT:     tr.FeeTotal.InexactFloat64(),
			FundingUSDT: tr.FundingTotal.InexactFloat64(),
			ExitReason:  tr.ExitReason,
		})
	}
	storedCurve := make([]data.StoredEquityPoint, 0, len(curve))
	for _, pt := range curve {
		storedCurve = append(storedCurve, data.StoredEquityPoint{
			TimeMs:          pt.Time.UnixMilli(),
			RealizedEquity:  pt.RealizedEquity,
			EffectiveEquity: pt.EffectiveEquity,
			UsedMargin:      pt.UsedMargin,
			OpenPositions:   pt.OpenPositions,
		})
	}
	return store.SaveBacktestRun(ctx, runRec, storedTrades, storedCurve, folds)
}

func exportArtifacts(
	opts CommonOptions,
	md string,
	jsonPayload report.JSONReportPayload,
	trades []simbroker.SimTradeRecord,
	curve []simbroker.EquityPoint,
) error {
	if opts.OutMarkdown != "" {
		if err := os.MkdirAll(filepath.Dir(opts.OutMarkdown), 0755); err != nil {
			return err
		}
		if err := data.WriteFileAtomic(opts.OutMarkdown, []byte(md), 0644); err != nil {
			return err
		}
	}
	if opts.OutTradesCSV != "" {
		if err := report.WriteTradesCSV(opts.OutTradesCSV, trades); err != nil {
			return err
		}
	}
	if opts.OutEquityCSV != "" {
		if err := report.WriteEquityCurveCSV(opts.OutEquityCSV, curve); err != nil {
			return err
		}
	}
	if opts.OutJSON != "" {
		if err := report.WriteJSONReport(opts.OutJSON, jsonPayload); err != nil {
			return err
		}
	}
	return nil
}

// inferListingTimes resolves point-in-time onboard timestamps from exchange_info.json
// or falls back to the earliest cached .bin/.csv month for delisted/archived symbols.
func inferListingTimes(
	dirs data.BacktestDirs,
	candleMap map[string][]data.HistoricalCandle,
	cat data.CatalogedExchangeInfo,
	interval string,
) map[string]time.Time {
	out := make(map[string]time.Time, len(candleMap))

	globalEarliestMonth := ""
	if dirs.StoreDir != "" {
		globalEarliestMonth = findEarliestStoreMonth(dirs.StoreDir, "*", interval)
		if interval != "15m" {
			if m15 := findEarliestStoreMonth(dirs.StoreDir, "*", "15m"); m15 != "" && (globalEarliestMonth == "" || m15 < globalEarliestMonth) {
				globalEarliestMonth = m15
			}
		}
	}
	var preArchiveMature time.Time
	if globalEarliestMonth != "" {
		if parsedGlobal, err := time.Parse("2006-01", globalEarliestMonth); err == nil {
			preArchiveMature = parsedGlobal.AddDate(-1, 0, 0).UTC()
		}
	}

	for sym := range candleMap {
		if ts, ok := cat.OnboardDates[sym]; ok && !ts.IsZero() {
			out[sym] = ts.UTC()
			continue
		}
		if dirs.StoreDir == "" {
			continue
		}
		earliestMonth := findEarliestStoreMonth(dirs.StoreDir, sym, interval)
		if earliestMonth == "" && interval != "15m" {
			earliestMonth = findEarliestStoreMonth(dirs.StoreDir, sym, "15m")
		}
		if earliestMonth == "" {
			continue
		}
		if !preArchiveMature.IsZero() && earliestMonth <= globalEarliestMonth {
			out[sym] = preArchiveMature
		} else if parsed, err := time.Parse("2006-01", earliestMonth); err == nil {
			out[sym] = parsed.UTC()
		}
	}
	return out
}

func findEarliestStoreMonth(storeDir, sym, interval string) string {
	pattern := filepath.Join(storeDir, sym, interval, "*")
	matches, err := filepath.Glob(pattern)
	if err != nil || len(matches) == 0 {
		return ""
	}
	earliest := ""
	for _, m := range matches {
		ext := strings.ToLower(filepath.Ext(m))
		if ext != ".bin" && ext != ".csv" {
			continue
		}
		base := strings.TrimSuffix(filepath.Base(m), filepath.Ext(m))
		if len(base) != 7 || base[4] != '-' {
			continue
		}
		if _, err := time.Parse("2006-01", base); err != nil {
			continue
		}
		if earliest == "" || base < earliest {
			earliest = base
		}
	}
	return earliest
}

// ComputePreFromWarmupLead returns the pre-window lookback duration required to warm up 4h/2h/1h strategy indicators.
func ComputePreFromWarmupLead(appCfg *config.Config, candleDur time.Duration) time.Duration {
	minLead := 24 * time.Hour
	if barLead := time.Duration(200) * candleDur; barLead > minLead {
		minLead = barLead
	}
	if appCfg != nil && (appCfg.Duo.SLV2.Enabled || appCfg.Duo.SLV4.Enabled || appCfg.Duo.SLV5.Enabled) && minLead < 100*24*time.Hour {
		minLead = 100 * 24 * time.Hour
	} else if appCfg != nil && appCfg.Duo.SLV3.Enabled && minLead < 50*24*time.Hour {
		minLead = 50 * 24 * time.Hour
	}
	return minLead
}

func countUniquePreCutoffBars(candleMap map[string][]data.HistoricalCandle, cutoff time.Time) int {
	if cutoff.IsZero() {
		return 0
	}
	preCutoff := make(map[int64]struct{})
	for _, bars := range candleMap {
		for _, c := range bars {
			if c.CloseTime.Before(cutoff) {
				preCutoff[c.CloseTime.UnixMilli()] = struct{}{}
			}
		}
	}
	return len(preCutoff)
}

func trimEquityCurveFrom(curve []simbroker.EquityPoint, from time.Time) []simbroker.EquityPoint {
	if from.IsZero() || len(curve) == 0 {
		return curve
	}
	out := make([]simbroker.EquityPoint, 0, len(curve))
	for _, pt := range curve {
		if !pt.Time.Before(from) {
			out = append(out, pt)
		}
	}
	return out
}

// --- Shared Config & Universe Loaders (reused by cmd/backtest & tests) ---

// LoadConfigForBacktest safely loads config/env files even when live trading API keys are absent.
func LoadConfigForBacktest(envPath string) (*config.Config, error) {
	if envPath != "" {
		if _, err := os.Stat(envPath); err == nil {
			return config.LoadConfigFile(envPath)
		}
	}
	if _, err := os.Stat("backtest.env"); err == nil {
		return config.LoadConfigFile("backtest.env")
	}
	return config.LoadConfig()
}

// ResolveBacktestUniverseConfig determines active interval, bar duration, and UniverseConfig.
func ResolveBacktestUniverseConfig(cfg *config.Config, intervalOverride string) (string, time.Duration, scanner.UniverseConfig) {
	interval := "15m"
	if cfg != nil && cfg.Timeframe != "" {
		interval = cfg.Timeframe
	}
	if intervalOverride != "" {
		interval = intervalOverride
	}
	candleDur, tfErr := config.ParseTimeframeToDuration(interval)
	if tfErr != nil || candleDur <= 0 {
		candleDur = 15 * time.Minute
	}
	return interval, candleDur, scanner.FromAppConfig(cfg)
}

// SplitSymbols parses comma/newline-delimited symbols or a symbol list file (.txt/.csv).
func SplitSymbols(s string) []string {
	if strings.HasSuffix(s, ".txt") || strings.HasSuffix(s, ".csv") {
		if content, err := os.ReadFile(s); err == nil {
			s = string(content)
		}
	}
	fields := strings.FieldsFunc(s, func(r rune) bool {
		return r == ',' || r == '\n' || r == '\r' || r == '\t' || r == ' '
	})
	res := make([]string, 0, len(fields))
	for _, p := range fields {
		if c := strings.TrimSpace(strings.ToUpper(p)); c != "" {
			res = append(res, c)
		}
	}
	return res
}

// EnsureBenchmarkSymbol guarantees BTCUSDT is included in the dataset for 4h regime gates.
func EnsureBenchmarkSymbol(symbols []string) []string {
	for _, s := range symbols {
		if s == scanner.BenchmarkSymbol {
			return symbols
		}
	}
	return append([]string{scanner.BenchmarkSymbol}, symbols...)
}

// ResolveDatasetSymbols resolves point-in-time historical, cached, or explicit symbol lists.
func ResolveDatasetSymbols(
	ctx context.Context,
	symbolsFlag, universeMode string,
	universeScan, offline bool,
	cacheDir string,
	minVolume24h float64,
	httpClient *data.BacktestHTTPClient,
	store *data.BacktestStore,
) ([]string, data.CatalogedExchangeInfo, data.UniverseResolution) {
	var cat data.CatalogedExchangeInfo
	if offline {
		cat, _ = data.LoadExchangeFiltersCatalogOffline(cacheDir)
	} else {
		cat, _ = data.LoadExchangeFiltersCatalog(ctx, cacheDir, httpClient, false)
	}

	var univRes data.UniverseResolution
	var symbols []string

	if strings.TrimSpace(symbolsFlag) != "" {
		symbols = SplitSymbols(symbolsFlag)
	} else if !universeScan {
		symbols = []string{"SOLUSDT", "DOGEUSDT", "NEARUSDT"}
	} else {
		switch strings.ToLower(strings.TrimSpace(universeMode)) {
		case "cache":
			var err error
			symbols, err = data.DiscoverMarketSymbolsOffline(cacheDir)
			if err != nil {
				symbols = []string{"BTCUSDT", "ETHUSDT", "SOLUSDT"}
			}
		case "legacy-ticker":
			if offline {
				symbols, _ = data.DiscoverMarketSymbolsOffline(cacheDir)
			} else {
				symbols, _ = data.DiscoverMarketSymbols(ctx, cacheDir, minVolume24h)
			}
		default: // "pit" (Point-in-Time S3 historical universe)
			var err error
			univRes, err = data.DiscoverPointInTimeUniverse(ctx, cacheDir, httpClient, store, offline)
			if err == nil && len(univRes.Symbols) > 0 {
				symbols = univRes.Symbols
			} else {
				symbols, err = data.DiscoverMarketSymbolsOffline(cacheDir)
				if err != nil {
					symbols = []string{"BTCUSDT", "ETHUSDT", "SOLUSDT"}
				}
			}
		}
	}

	symbols = EnsureBenchmarkSymbol(symbols)
	return symbols, cat, univRes
}

// LoadCandlesParallelWithCatalog loads historical OHLCV bars and exchange filters concurrently.
func LoadCandlesParallelWithCatalog(
	ctx context.Context,
	downloader *data.Downloader,
	symbols []string,
	interval string,
	from, to time.Time,
	cat data.CatalogedExchangeInfo,
	store *data.BacktestStore,
	allowInferredDelisted bool,
) (map[string][]data.HistoricalCandle, map[string]model.ExchangeFilter) {
	candleMap := make(map[string][]data.HistoricalCandle)
	filters := make(map[string]model.ExchangeFilter)
	toPersist := make(map[string]data.StoredFilterMeta)
	var mu sync.Mutex

	total := len(symbols)
	if total == 0 {
		return candleMap, filters
	}

	taskChan := make(chan string, total)
	for _, s := range symbols {
		taskChan <- s
	}
	close(taskChan)

	numWorkers := 8
	if total < numWorkers {
		numWorkers = total
	}

	var wg sync.WaitGroup
	var completed int32

	for i := 0; i < numWorkers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for sym := range taskChan {
				if cat.Blocklisted != nil && cat.Blocklisted[sym] {
					atomic.AddInt32(&completed, 1)
					continue
				}
				_, hasActive := cat.ActiveFilters[sym]
				if len(cat.ActiveFilters) > 0 && !hasActive && !allowInferredDelisted {
					atomic.AddInt32(&completed, 1)
					continue
				}

				candles, err := downloader.FetchCandleRange(ctx, sym, interval, from, to)
				atomic.AddInt32(&completed, 1)
				if err != nil || len(candles) == 0 {
					continue
				}

				var ef model.ExchangeFilter
				isInferred := false
				src := "exchange_info"
				if f, ok := cat.ActiveFilters[sym]; ok {
					ef = f
				} else if allowInferredDelisted {
					ef = data.InferFilterFromCandles(candles)
					isInferred = true
					src = "inferred_ohlcv"
				} else {
					ef = model.ExchangeFilter{
						TickSize:    decimal.NewFromFloat(0.01),
						StepSize:    decimal.NewFromFloat(0.1),
						MinNotional: decimal.NewFromFloat(5.0),
						MinQty:      decimal.NewFromFloat(0.1),
					}
					isInferred = true
					src = "default_fallback"
				}

				mu.Lock()
				candleMap[sym] = candles
				filters[sym] = ef
				toPersist[sym] = data.StoredFilterMeta{
					Filter:   ef,
					Inferred: isInferred,
					Source:   src,
				}
				mu.Unlock()
			}
		}()
	}
	wg.Wait()

	if store != nil && len(toPersist) > 0 {
		_ = store.UpsertExchangeFilters(ctx, toPersist)
	}
	return candleMap, filters
}

// BuildSimBrokerConfigFromAppConfig translates an in-memory Config struct into SimBrokerConfig for D1_DUO_PURE.
func BuildSimBrokerConfigFromAppConfig(cfg *config.Config, equity float64) simbroker.SimBrokerConfig {
	if cfg == nil {
		eqDec := decimal.NewFromFloat(125.0)
		if equity > 0 {
			eqDec = decimal.NewFromFloat(equity)
		}
		return simbroker.SimBrokerConfig{
			InitialEquityUSDT:       eqDec,
			MaxSlots:                6,
			MaxDailyDrawdownPct:     -0.03,
			AccountLeverage:         8.0,
			EntryOrderType:          "LIMIT",
			MakerFeeRate:            decimal.NewFromFloat(0.0002),
			TakerFeeRate:            decimal.NewFromFloat(0.0005),
			SlippageRate:            decimal.NewFromFloat(0.0002),
			MakerFeeSet:             true,
			TakerFeeSet:             true,
			SlippageSet:             true,
			PenetrationTicksSet:     true,
			CandleDuration:          15 * time.Minute,
			SignalDelayBars:         1,
			LimitTimeoutBars:        16,
			LimitOrderTimeout:       4 * time.Hour,
			MaxEntryRepegAttempts:   2,
			MaxEntryRepegDriftPct:   0.005,
			PenetrationTicks:        1,
			IntrabarConflictSLFirst: true,
			PartialTPEnabled:        false,
			Tier1BEEnabled:          false,
			Tier2ProfitLockEnabled:  false,
			TrailingEnabled:         true,
			ChandelierTrailing:      true,
			TrailingActivateATR:     0.0,
			TrailingDistanceATR:     2.8,
			MaxHoldingDuration:      168 * time.Hour,
			EquityModeCompounding:   true,
		}
	}

	eqDec := decimal.NewFromFloat(125.0)
	if equity > 0 {
		eqDec = decimal.NewFromFloat(equity)
	} else if cfg.InitialEquity.GreaterThan(decimal.Zero) {
		eqDec = cfg.InitialEquity
	}
	maxDD := cfg.MaxDailyDrawdown
	if maxDD >= 0 {
		maxDD = -0.03
	}
	trailDist := cfg.TrailingDistanceATR
	if trailDist <= 0 {
		trailDist = 2.8
	}
	maxHold := 168 * time.Hour
	if cfg.MaxHoldingDuration > 0 {
		maxHold = cfg.MaxHoldingDuration
	}

	sigDelay := 1
	if s := os.Getenv("SIGNAL_DELAY_BARS"); s != "" {
		if v, err := strconv.Atoi(s); err == nil && v >= 0 {
			sigDelay = v
		}
	}
	penTicks := 1
	if s := os.Getenv("PENETRATION_TICKS"); s != "" {
		if v, err := strconv.Atoi(s); err == nil && v >= 0 {
			penTicks = v
		}
	}

	entryOrderType := cfg.EntryOrderType
	if entryOrderType == "" {
		entryOrderType = "LIMIT"
	}
	limitTimeout := cfg.LimitOrderTimeout
	if limitTimeout <= 0 {
		limitTimeout = 4 * time.Hour
	}
	candleDur := cfg.CandleDuration
	if candleDur <= 0 {
		candleDur = 15 * time.Minute
	}

	return simbroker.SimBrokerConfig{
		InitialEquityUSDT:       eqDec,
		MaxSlots:                cfg.MaxSlots,
		MaxDailyDrawdownPct:     maxDD,
		MaxWeeklyDrawdownPct:    cfg.MaxWeeklyDrawdown,
		AccountLeverage:         cfg.Leverage,
		EntryOrderType:          entryOrderType,
		MakerFeeRate:            cfg.MakerFeeRate,
		TakerFeeRate:            cfg.TakerFeeRate,
		SlippageRate:            cfg.SlippageRate,
		MakerFeeSet:             true,
		TakerFeeSet:             true,
		SlippageSet:             true,
		PenetrationTicksSet:     true,
		CandleDuration:          candleDur,
		SLGapFillEnabled:        cfg.SLGapFillEnabled,
		SignalDelayBars:         sigDelay,
		LimitTimeoutBars:        16,
		LimitOrderTimeout:       limitTimeout,
		MaxEntryRepegAttempts:   cfg.EntryRepegMaxAttempts,
		MaxEntryRepegDriftPct:   cfg.EntryRepegMaxDriftPct,
		PenetrationTicks:        penTicks,
		IntrabarConflictSLFirst: true,
		PartialTPEnabled:        false,
		Tier1BEEnabled:          false,
		Tier2ProfitLockEnabled:  false,
		TrailingEnabled:         cfg.TrailingEnabled,
		ChandelierTrailing:      cfg.ChandelierTrailing,
		TrailingActivateATR:     cfg.TrailingActivateATR,
		TrailingDistanceATR:     trailDist,
		MaxHoldingDuration:      maxHold,
		StaleLossExitDuration:   cfg.StaleLossExitDuration,
		EquityModeCompounding:   cfg.EquityModeCompounding,
		StrategyExitProfiles:    strategy.BuildDuoExitProfiles(cfg),
	}
}

// BuildSimBrokerConfig translates env/config values into SimBrokerConfig with full Live parity.
func BuildSimBrokerConfig(envPath string, equity float64) simbroker.SimBrokerConfig {
	cfg, err := LoadConfigForBacktest(envPath)
	if err != nil {
		cfg = nil
	}
	return BuildSimBrokerConfigFromAppConfig(cfg, equity)
}

// BuildEvaluatorConfigFromAppConfig builds D1_DUO_PURE EvaluatorConfig aligned with an in-memory Config struct.
func BuildEvaluatorConfigFromAppConfig(cfg *config.Config) strategy.EvaluatorConfig {
	if cfg == nil {
		return strategy.EvaluatorConfig{
			CandleDuration:      15 * time.Minute,
			MaxSpreadPct:        0.15,
			MaxSlots:            6,
			MaxDailyDrawdownPct: -0.03,
			MinListingAgeDays:   180,
			SLV2: strategy.DuoSleeveConfig{
				Enabled:             true,
				TopN:                60,
				MinVolume24hUSDT:    100_000_000,
				MinER20:             0.20,
				EMAFast:             12,
				EMASlow:             36,
				EMATrend:            200,
				BlockBTC4hBear:      true,
				SLATRMultiplier:     2.8,
				MinSLDistancePct:    decimal.NewFromFloat(0.020),
				MaxSLDistancePct:    0.08,
				TrailingEnabled:     true,
				ChandelierTrailing:  true,
				TrailingActivateATR: 0.0,
				TrailingDistanceATR: 2.8,
				MaxHoldingDuration:  168 * time.Hour,
				CooldownMinutes:     480,
				EntryOrderType:      "MARKET",
				MaxLongFundingRate:  0.99,
			},
			SLV3: strategy.DuoSleeveConfig{
				Enabled:             true,
				TopN:                250,
				MinVolume24hUSDT:    25_000_000,
				MinER20:             0.25,
				EMAFast:             12,
				EMASlow:             36,
				EMATrend:            200,
				SLATRMultiplier:     2.8,
				MinSLDistancePct:    decimal.NewFromFloat(0.018),
				MaxSLDistancePct:    0.08,
				TrailingEnabled:     true,
				ChandelierTrailing:  true,
				TrailingActivateATR: 0.0,
				TrailingDistanceATR: 2.8,
				MaxHoldingDuration:  144 * time.Hour,
				LimitTTL:            4 * time.Hour,
				CooldownMinutes:     360,
				EntryOrderType:      "LIMIT",
				MinShortFundingRate: -0.99,
			},
			Sizing: strategy.SizingConfig{
				RiskPerTradePct:                decimal.NewFromFloat(0.015),
				MaxSlotMarginFraction:          decimal.NewFromFloat(0.30),
				AvailableBalanceBufferFraction: decimal.NewFromFloat(0.90),
				AccountLeverage:                8.0,
				SLMultiplier:                   2.8,
				TPMultiplier:                   0.0,
				MinSLDistancePct:               decimal.NewFromFloat(0.018),
				MaxSLDistancePct:               0.08,
				MakerFeeRate:                   decimal.NewFromFloat(0.0002),
				TakerFeeRate:                   decimal.NewFromFloat(0.0005),
				SlippageRate:                   decimal.NewFromFloat(0.0002),
				EntryOrderType:                 "LIMIT",
				DisableTakeProfit:              true,
			},
		}
	}

	evalCfg := strategy.FromAppConfig(*cfg)
	maxDD := cfg.MaxDailyDrawdown
	if maxDD >= 0 {
		maxDD = -0.03
	}
	evalCfg.MaxDailyDrawdownPct = maxDD
	return evalCfg
}

// BuildDefaultEvaluatorConfig builds EvaluatorConfig aligned with config/env.
func BuildDefaultEvaluatorConfig(envPath string) strategy.EvaluatorConfig {
	cfg, err := LoadConfigForBacktest(envPath)
	if err != nil {
		cfg = nil
	}
	return BuildEvaluatorConfigFromAppConfig(cfg)
}
