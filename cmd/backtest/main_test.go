package main

import (
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/shopspring/decimal"
	"trml/internal/backtest/data"
	"trml/internal/model"
)

func TestBuildSimBrokerConfig_FromEnvFile(t *testing.T) {
	tmpDir := t.TempDir()
	envFile := filepath.Join(tmpDir, "test_backtest.env")
	content := `ENV=development
TRADING_MODE=PAPER
TIMEFRAME=15m
MAX_SLOTS=6
MAX_DAILY_DRAWDOWN_PCT=-0.03
ACCOUNT_LEVERAGE=8
ENTRY_ORDER_TYPE=LIMIT
MAKER_FEE_RATE=0.0002
TAKER_FEE_RATE=0.0005
SLIPPAGE_RATE=0.0002
TRAILING_ENABLED=true
CHANDELIER_TRAILING=true
TRAILING_ACTIVATE_ATR=0.0
TRAILING_DISTANCE_ATR=2.8
MAX_HOLDING_DURATION=168h
LIMIT_ORDER_TIMEOUT=4h
ENTRY_REPEG_MAX_ATTEMPTS=0
MIN_LISTING_AGE_DAYS=180
EQUITY_MODE_COMPOUNDING=true
`
	if err := os.WriteFile(envFile, []byte(content), 0644); err != nil {
		t.Fatalf("write temp env failed: %v", err)
	}

	simCfg := buildSimBrokerConfig(envFile, 250.0)
	if !simCfg.InitialEquityUSDT.Equal(decimal.NewFromFloat(250.0)) {
		t.Errorf("expected equity override 250.0, got %s", simCfg.InitialEquityUSDT)
	}
	if simCfg.MaxSlots != 6 {
		t.Errorf("expected MaxSlots 6, got %d", simCfg.MaxSlots)
	}
	if !simCfg.EquityModeCompounding {
		t.Errorf("expected EquityModeCompounding true from env file")
	}
	if simCfg.MaxHoldingDuration != 168*time.Hour {
		t.Errorf("expected 168h max holding, got %v", simCfg.MaxHoldingDuration)
	}
	if simCfg.LimitOrderTimeout != 4*time.Hour {
		t.Errorf("expected LimitOrderTimeout 4h, got %v", simCfg.LimitOrderTimeout)
	}
	if simCfg.MaxEntryRepegAttempts != 0 || simCfg.EntryOrderType != "LIMIT" {
		t.Errorf("expected LIMIT repeg=0, got type=%s repeg=%d", simCfg.EntryOrderType, simCfg.MaxEntryRepegAttempts)
	}

	evalCfg := buildDefaultEvaluatorConfig(envFile)
	if evalCfg.MinListingAgeDays != 180 {
		t.Errorf("expected MinListingAgeDays 180, got %d", evalCfg.MinListingAgeDays)
	}
	if evalCfg.CandleDuration != 15*time.Minute {
		t.Errorf("expected CandleDuration 15m, got %v", evalCfg.CandleDuration)
	}

	cfg, err := loadConfigForBacktest(envFile)
	if err != nil {
		t.Fatalf("loadConfigForBacktest failed: %v", err)
	}
	interval, dur, univCfg := resolveBacktestUniverseConfig(cfg, "")
	if interval != "15m" || dur != 15*time.Minute || !univCfg.SLV2Enabled || !univCfg.SLV3Enabled {
		t.Errorf("unexpected universe config resolution: interval=%s dur=%v univ=%+v", interval, dur, univCfg)
	}

	if !isCompoundingConfigured(envFile) {
		t.Errorf("expected isCompoundingConfigured true for EQUITY_MODE_COMPOUNDING=true")
	}
}

func TestIsCompoundingConfigured_FalseByDefault(t *testing.T) {
	tmpDir := t.TempDir()
	envFile := filepath.Join(tmpDir, "fixed.env")
	if err := os.WriteFile(envFile, []byte("EQUITY_MODE_COMPOUNDING=false\n"), 0644); err != nil {
		t.Fatalf("write temp env failed: %v", err)
	}
	t.Setenv("EQUITY_MODE_COMPOUNDING", "")
	if isCompoundingConfigured(envFile) {
		t.Errorf("expected false when EQUITY_MODE_COMPOUNDING=false")
	}
}

func TestLoadCandlesParallel_SkipsAbsentSymbolsWhenExchangeFiltersPresent(t *testing.T) {
	cacheDir := t.TempDir()
	from := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	to := time.Date(2026, 1, 1, 0, 5, 0, 0, time.UTC)
	writeKline := func(sym string) {
		dir := filepath.Join(cacheDir, sym, "5m")
		if err := os.MkdirAll(dir, 0755); err != nil {
			t.Fatalf("mkdir failed: %v", err)
		}
		content := "open_time,open,high,low,close,volume,close_time,quote_volume,count,taker_buy_volume,taker_buy_quote_volume,ignore\n" +
			"1767225600000,100.0,101.0,99.0,100.5,10.0,1767225899999,1005.0,50,6.0,603.0,0\n"
		path := filepath.Join(dir, sym+"-5m-2026-01.csv")
		if err := os.WriteFile(path, []byte(content), 0644); err != nil {
			t.Fatalf("write kline failed: %v", err)
		}
	}
	writeKline("BTCUSDT")
	writeKline("NVDAUSDT")

	dl := data.NewDownloader(cacheDir)
	dl.SetOffline(true)

	// 1. When exchangeFilters is populated, symbols absent from it (e.g. TRADIFI_PERPETUAL) must be skipped.
	exFilters := map[string]model.ExchangeFilter{
		"BTCUSDT": {
			TickSize:    decimal.NewFromFloat(0.1),
			StepSize:    decimal.NewFromFloat(0.001),
			MinNotional: decimal.NewFromFloat(5.0),
			MinQty:      decimal.NewFromFloat(0.001),
		},
	}
	candles, filters := loadCandlesParallel(context.Background(), dl, []string{"BTCUSDT", "NVDAUSDT"}, "5m", from, to, exFilters)
	if len(candles) != 1 || candles["BTCUSDT"] == nil || candles["NVDAUSDT"] != nil {
		t.Fatalf("expected only BTCUSDT loaded when exchangeFilters excludes NVDAUSDT, got %v", candles)
	}
	if _, ok := filters["NVDAUSDT"]; ok {
		t.Fatalf("did not expect synthetic filter for excluded NVDAUSDT")
	}

	// 2. When exchangeFilters is nil/empty, fallback synthetic filters allow offline standalone runs.
	candlesFallback, filtersFallback := loadCandlesParallel(context.Background(), dl, []string{"BTCUSDT"}, "5m", from, to, nil)
	if len(candlesFallback) != 1 || !filtersFallback["BTCUSDT"].TickSize.Equal(decimal.NewFromFloat(0.01)) {
		t.Fatalf("expected fallback synthetic filter when exchangeFilters is nil, got %+v", filtersFallback)
	}
}
