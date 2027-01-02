package runner

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/shopspring/decimal"
	"trml/internal/backtest/data"
	"trml/internal/backtest/simbroker"
	"trml/internal/config"
	"trml/internal/model"
)

func TestRunner_ExecuteRunWalkForwardStressAndPersist(t *testing.T) {
	tmp := t.TempDir()
	envPath := filepath.Join(tmp, "test.env")
	if err := os.WriteFile(envPath, []byte("ENV=development\nTRADING_MODE=PAPER\nTIMEFRAME=15m\nMAX_SLOTS=6\n"), 0644); err != nil {
		t.Fatal(err)
	}

	dirs := data.ResolveBacktestDirs(filepath.Join(tmp, "cache"))
	store, err := data.OpenBacktestStore(dirs.DBPath)
	if err != nil {
		t.Fatalf("OpenBacktestStore failed: %v", err)
	}
	defer func() { _ = store.Close() }()

	t0 := time.Date(2026, 4, 1, 0, 0, 0, 0, time.UTC)
	bars := make([]data.HistoricalCandle, 18*24)
	price := 100.0
	for i := range bars {
		price += 0.05
		bars[i] = data.HistoricalCandle{
			Symbol:      "SOLUSDT",
			OpenTime:    t0.Add(time.Duration(i) * time.Hour),
			CloseTime:   t0.Add(time.Duration(i+1) * time.Hour),
			Open:        price - 0.1,
			High:        price + 0.3,
			Low:         price - 0.3,
			Close:       price,
			Volume:      1000,
			QuoteVolume: 100000,
		}
	}

	ds := &LoadedDataset{
		Interval:      "1h",
		CandleDur:     time.Hour,
		ExecTF:        "1h",
		InitialEquity: 1000.0,
		Symbols:       []string{"SOLUSDT"},
		CandleMap:     map[string][]data.HistoricalCandle{"SOLUSDT": bars},
		Filters: map[string]model.ExchangeFilter{
			"SOLUSDT": {TickSize: decimal.NewFromFloat(0.01), StepSize: decimal.NewFromFloat(0.1), MinQty: decimal.NewFromFloat(0.1), MinNotional: decimal.NewFromFloat(5.0)},
		},
		Store: store,
	}

	outDir := filepath.Join(tmp, "reports")
	common := CommonOptions{
		EnvPath:      envPath,
		UniverseMode: "symbols",
		From:         t0,
		To:           t0.Add(18 * 24 * time.Hour),
		BenchmarkSym: "SOLUSDT",
		CommitHash:   "testsha",
		SaveToDB:     true,
		WarmupBars:   25,
		OutMarkdown:  filepath.Join(outDir, "run.md"),
		OutTradesCSV: filepath.Join(outDir, "trades.csv"),
		OutEquityCSV: filepath.Join(outDir, "equity.csv"),
		OutJSON:      filepath.Join(outDir, "report.json"),
	}

	runOut, err := ExecuteRun(context.Background(), ds, RunOptions{CommonOptions: common})
	if err != nil {
		t.Fatalf("ExecuteRun failed: %v", err)
	}
	if !strings.Contains(runOut.Markdown, "Run ID") {
		t.Fatalf("expected Run ID in markdown report")
	}
	for _, p := range []string{common.OutMarkdown, common.OutTradesCSV, common.OutEquityCSV, common.OutJSON} {
		if _, err := os.Stat(p); err != nil {
			t.Fatalf("expected output artifact %s: %v", p, err)
		}
	}

	// Execute Walk-Forward and persist
	wfaOpts := WalkForwardOptions{
		CommonOptions: common,
		TrainDays:     6,
		TestDays:      4,
		StepDays:      4,
	}
	wfaRes, wfaMD, err := ExecuteWalkForward(context.Background(), ds, wfaOpts)
	if err != nil {
		t.Fatalf("ExecuteWalkForward failed: %v", err)
	}
	if len(wfaRes.Folds) < 2 || !strings.Contains(wfaMD, "Rolling Stability (Fixed-Parameter OOS Windows") {
		t.Fatalf("unexpected Rolling Stability result: folds=%d", len(wfaRes.Folds))
	}

	// Verify sibling manifest/setups/daily files and ledger entries were written cleanly
	for _, p := range []string{
		filepath.Join(outDir, "report_manifest.json"),
		filepath.Join(outDir, "report_setups.csv"),
		filepath.Join(outDir, "report_daily.csv"),
	} {
		if _, err := os.Stat(p); err != nil {
			t.Fatalf("expected auto sibling artifact %s: %v", p, err)
		}
	}
	if counts, err := store.CountExperimentTrials(context.Background()); err != nil || counts.TotalRows != 2 {
		t.Fatalf("expected 2 ledger entries, got %+v err=%v", counts, err)
	}

	// Verify both runs were persisted in backtest.db
	runs, err := store.ListRecentRuns(context.Background(), 10)
	if err != nil || len(runs) != 2 {
		t.Fatalf("expected 2 persisted runs in backtest.db, got %d (err=%v)", len(runs), err)
	}

	// Execute Friction Stress Matrix
	stressRes, stressMD, err := ExecuteStress(context.Background(), ds, StressOptions{
		CommonOptions: common,
		Multipliers:   []float64{1.0, 2.0, 3.0},
		TestPen2:      true,
	})
	if err != nil {
		t.Fatalf("ExecuteStress failed: %v", err)
	}
	if len(stressRes) != 4 || !strings.Contains(stressMD, "Friction & Slippage Stress Matrix") {
		t.Fatalf("unexpected stress output: count=%d", len(stressRes))
	}
}

func TestResolveBacktestUniverseConfig_UsesDuoSleeves(t *testing.T) {
	cfg := &config.Config{
		Timeframe:      "15m",
		CandleDuration: 15 * time.Minute,
		MaxSpreadPct:   0.15,
		Duo: config.DuoStrategyConfig{
			MinListingAgeDays: 180,
			SLV2: config.DuoSleeveConfig{
				Enabled:          true,
				MinVolume24hUSDT: 100_000_000,
				TopN:             60,
			},
			SLV3: config.DuoSleeveConfig{
				Enabled:          true,
				MinVolume24hUSDT: 25_000_000,
				TopN:             250,
			},
		},
	}
	interval, dur, univCfg := ResolveBacktestUniverseConfig(cfg, "")
	if interval != "15m" || dur != 15*time.Minute {
		t.Fatalf("expected 15m interval, got %s %v", interval, dur)
	}
	if !univCfg.SLV2Enabled || univCfg.SLV2MinVol24h != 100_000_000 || univCfg.SLV3MinVol24h != 25_000_000 {
		t.Fatalf("unexpected Duo universe config: %+v", univCfg)
	}
}

func TestBuildEngineConfigs_PreservesAppCfgAndFractionalSpreadAndOverrideCompounding(t *testing.T) {
	falseVal := false
	todayCut := time.Date(2026, 10, 10, 0, 0, 0, 0, time.UTC)
	bars := make([]data.HistoricalCandle, 120)
	start := todayCut.Add(-24 * time.Hour)
	for i := range bars {
		bars[i] = data.HistoricalCandle{
			Symbol:    "SOLUSDT",
			OpenTime:  start.Add(time.Duration(i) * 15 * time.Minute),
			CloseTime: start.Add(time.Duration(i+1)*15*time.Minute - time.Millisecond),
			Open:      100,
			High:      101,
			Low:       99,
			Close:     100.5,
			Volume:    1000,
		}
	}

	ds := &LoadedDataset{
		AppCfg: &config.Config{
			Timeframe:             "15m",
			CandleDuration:        15 * time.Minute,
			MaxSpreadPct:          0.06,
			EquityModeCompounding: true,
			EntryOrderType:        "MARKET",
			MaxSlots:              6,
			Duo: config.DuoStrategyConfig{
				MinListingAgeDays: 180,
				SLV2: config.DuoSleeveConfig{
					Enabled: true,
					EMAFast: 12,
					EMASlow: 36,
				},
				SLV3: config.DuoSleeveConfig{
					Enabled: true,
					EMAFast: 12,
					EMASlow: 36,
				},
			},
		},
		Interval:      "15m",
		CandleDur:     15 * time.Minute,
		TodayStartUTC: todayCut,
		CandleMap:     map[string][]data.HistoricalCandle{"SOLUSDT": bars},
		InitialEquity: 500.0,
	}

	evalCfg, brokerCfg, replayCfg := BuildEngineConfigs(ds, RunOptions{
		CommonOptions: CommonOptions{
			TodayMode:           true,
			OverrideCompounding: &falseVal,
		},
	})
	if !evalCfg.SLV2.Enabled || !evalCfg.SLV3.Enabled || evalCfg.MinListingAgeDays != 180 {
		t.Fatalf("expected full Duo AppCfg fields preserved without disk re-read, got SLV2=%v SLV3=%v age=%d",
			evalCfg.SLV2.Enabled, evalCfg.SLV3.Enabled, evalCfg.MinListingAgeDays)
	}
	if brokerCfg.EntryOrderType != "MARKET" {
		t.Fatalf("expected EntryOrderType=MARKET from AppCfg, got %s", brokerCfg.EntryOrderType)
	}
	if brokerCfg.EquityModeCompounding {
		t.Fatalf("expected CommonOptions.OverrideCompounding=false to override AppCfg EquityModeCompounding=true")
	}
	if replayCfg.SpreadPct < 0.00059 || replayCfg.SpreadPct > 0.00061 {
		t.Fatalf("expected fractional SpreadPct 0.0006 (not 0.06), got %f", replayCfg.SpreadPct)
	}
	// 24h on 15m before todayCut = 95 strictly-prior bars (the 23:45..23:59:59.999 bar closes at todayCut 00:00:00 UTC).
	if replayCfg.WarmupBars != 95 {
		t.Fatalf("expected TodayMode WarmupBars=95 pre-today bars on 15m, got %d", replayCfg.WarmupBars)
	}
	if !replayCfg.SettleOpenPositionsAtEnd {
		t.Fatalf("expected SettleOpenPositionsAtEnd=true in BuildEngineConfigs")
	}
}

func TestRunner_RequestedFromWarmup_ForceMarket_Chandelier_And_InferListingTimes(t *testing.T) {
	// 1. Pre-RequestedFrom warmup counting + ForceMarket propagating to SLV2/SLV3 + ChandelierTrailing wiring
	reqFrom := time.Date(2025, 4, 1, 0, 0, 0, 0, time.UTC)
	bars := make([]data.HistoricalCandle, 16)
	start := reqFrom.Add(-2 * time.Hour) // 8 bars before reqFrom + 8 bars from reqFrom onward on 15m
	for i := range bars {
		bars[i] = data.HistoricalCandle{
			Symbol:    "SOLUSDT",
			OpenTime:  start.Add(time.Duration(i) * 15 * time.Minute),
			CloseTime: start.Add(time.Duration(i+1)*15*time.Minute - time.Millisecond),
			Open:      100, High: 101, Low: 99, Close: 100.5, Volume: 1000,
		}
	}
	ds := &LoadedDataset{
		AppCfg: &config.Config{
			Timeframe:          "15m",
			CandleDuration:     15 * time.Minute,
			MaxSlots:           6,
			TrailingEnabled:    true,
			ChandelierTrailing: true,
			Duo: config.DuoStrategyConfig{
				SLV2: config.DuoSleeveConfig{Enabled: true, EntryOrderType: "LIMIT"},
				SLV3: config.DuoSleeveConfig{Enabled: true, EntryOrderType: "LIMIT"},
			},
		},
		Interval:      "15m",
		CandleDur:     15 * time.Minute,
		RequestedFrom: reqFrom,
		CandleMap:     map[string][]data.HistoricalCandle{"SOLUSDT": bars},
		InitialEquity: 500.0,
	}
	evalCfg, brokerCfg, replayCfg := BuildEngineConfigs(ds, RunOptions{
		CommonOptions: CommonOptions{ForceMarket: true},
	})
	// 2h on 15m before reqFrom = 7 strictly-prior bars (bar closing at 23:59:59.999 belongs to the 00:00:00 UTC opening cycle).
	if replayCfg.WarmupBars != 7 {
		t.Fatalf("expected pre-RequestedFrom WarmupBars=7, got %d", replayCfg.WarmupBars)
	}
	if !brokerCfg.ChandelierTrailing {
		t.Fatalf("expected SimBrokerConfig.ChandelierTrailing=true")
	}
	if !brokerCfg.ForceMarketEntry || evalCfg.SLV2.EntryOrderType != "MARKET" || evalCfg.SLV3.EntryOrderType != "MARKET" {
		t.Fatalf("expected ForceMarket to force MARKET on broker, SLV2 (%s), and SLV3 (%s)", evalCfg.SLV2.EntryOrderType, evalCfg.SLV3.EntryOrderType)
	}

	// Nil AppCfg fallback uses 0.99 / -0.99 funding defaults and ChandelierTrailing=true
	nilEval := BuildEvaluatorConfigFromAppConfig(nil)
	nilBroker := BuildSimBrokerConfigFromAppConfig(nil, 200.0)
	if nilEval.SLV2.MaxLongFundingRate != 0.99 || nilEval.SLV3.MinShortFundingRate != -0.99 || !nilBroker.ChandelierTrailing {
		t.Fatalf("unexpected nil config defaults: SLV2Fund=%.2f SLV3Fund=%.2f Chandelier=%v",
			nilEval.SLV2.MaxLongFundingRate, nilEval.SLV3.MinShortFundingRate, nilBroker.ChandelierTrailing)
	}

	// 2. inferListingTimes supports .csv + dynamic global archive earliest month (e.g. 2025-01 -> 2024-01-01)
	tmpStore := t.TempDir()
	btcDir := filepath.Join(tmpStore, "BTCUSDT", "15m")
	altDir := filepath.Join(tmpStore, "NEWCSVUSDT", "15m")
	if err := os.MkdirAll(btcDir, 0755); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(altDir, 0755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(btcDir, "2025-01.bin"), []byte("x"), 0644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(altDir, "2025-06.csv"), []byte("x"), 0644); err != nil {
		t.Fatal(err)
	}
	inferred := inferListingTimes(
		data.BacktestDirs{StoreDir: tmpStore},
		map[string][]data.HistoricalCandle{"BTCUSDT": nil, "NEWCSVUSDT": nil},
		data.CatalogedExchangeInfo{},
		"15m",
	)
	if got := inferred["BTCUSDT"]; !got.Equal(time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC)) {
		t.Fatalf("expected global earliest 2025-01 symbol matured to 2024-01-01, got %v", got)
	}
	if got := inferred["NEWCSVUSDT"]; !got.Equal(time.Date(2025, 6, 1, 0, 0, 0, 0, time.UTC)) {
		t.Fatalf("expected .csv listing month 2025-06, got %v", got)
	}

	leadSLV6 := ComputePreFromWarmupLead(&config.Config{
		Duo: config.DuoStrategyConfig{SLV6: config.DuoSleeveConfig{Enabled: true}},
	}, 15*time.Minute)
	if leadSLV6 < 125*24*time.Hour {
		t.Fatalf("expected ComputePreFromWarmupLead >= 125d when SLV6 enabled, got %v", leadSLV6)
	}
}

func TestLoadConfigForBacktest_MissingExplicitEnvFailsClosed(t *testing.T) {
	missing := filepath.Join(t.TempDir(), "does_not_exist.env")
	if _, err := LoadConfigForBacktest(missing); err == nil {
		t.Fatalf("expected error when explicit env path %q does not exist", missing)
	}
}

func TestBatch3_BoundaryBarWarmupTrimAndDotEnvLayering(t *testing.T) {
	// (a) Bar closing at prevDay 23:59:59.999 normalizes to exact 00:00:00 UTC cutoff -> active, not warmup, and retained by trimEquityCurveFrom.
	cutoff := time.Date(2026, 4, 1, 0, 0, 0, 0, time.UTC)
	bars := []data.HistoricalCandle{
		{Symbol: "SOLUSDT", OpenTime: cutoff.Add(-30 * time.Minute), CloseTime: cutoff.Add(-15*time.Minute - time.Millisecond)},
		{Symbol: "SOLUSDT", OpenTime: cutoff.Add(-15 * time.Minute), CloseTime: cutoff.Add(-time.Millisecond)},
		{Symbol: "SOLUSDT", OpenTime: cutoff, CloseTime: cutoff.Add(15*time.Minute - time.Millisecond)},
	}
	if pre := data.CountUniquePreCutoffBars(map[string][]data.HistoricalCandle{"SOLUSDT": bars}, cutoff); pre != 1 {
		t.Fatalf("expected exactly 1 strictly pre-cutoff bar, got %d", pre)
	}
	curve := []simbroker.EquityPoint{
		{Time: cutoff.Add(-15*time.Minute - time.Millisecond), RealizedEquity: 100},
		{Time: cutoff.Add(-time.Millisecond), RealizedEquity: 101},
		{Time: cutoff.Add(15*time.Minute - time.Millisecond), RealizedEquity: 102},
	}
	trimmed := trimEquityCurveFrom(curve, cutoff)
	if len(trimmed) != 2 || trimmed[0].RealizedEquity != 101 {
		t.Fatalf("expected boundary bar closing at 23:59:59.999 retained in trimEquityCurveFrom, got %+v", trimmed)
	}

	// (b) LoadConfigForBacktest(".env") layers config/strategy.env underneath .env identically to config.LoadConfig().
	tmp := t.TempDir()
	stratDir := filepath.Join(tmp, "config")
	if err := os.MkdirAll(stratDir, 0755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(stratDir, "strategy.env"), []byte("MAX_SLOTS=8\nSLV6_ENABLED=true\nSLV2_ENTRY_ORDER_TYPE=LIMIT\n"), 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(tmp, ".env"), []byte("DRY_RUN_MODE=true\nRISK_PER_TRADE_PCT=0.005\n"), 0600); err != nil {
		t.Fatal(err)
	}
	wd, err := os.Getwd()
	if err != nil {
		t.Fatal(err)
	}
	if err := os.Chdir(tmp); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.Chdir(wd) })

	btCfg, err := LoadConfigForBacktest(".env")
	if err != nil {
		t.Fatalf("LoadConfigForBacktest(.env): %v", err)
	}
	botCfg, err := config.LoadConfig()
	if err != nil {
		t.Fatalf("config.LoadConfig(): %v", err)
	}
	btHash, _ := btCfg.StrategyConfigFingerprint()
	botHash, _ := botCfg.StrategyConfigFingerprint()
	if btHash != botHash || btCfg.MaxSlots != 8 || !btCfg.Duo.SLV6.Enabled || btCfg.RiskPerTradePct.String() != "0.005" {
		t.Fatalf("expected layered .env match: btHash=%s botHash=%s slots=%d slv6=%v risk=%s",
			btHash, botHash, btCfg.MaxSlots, btCfg.Duo.SLV6.Enabled, btCfg.RiskPerTradePct)
	}
}
