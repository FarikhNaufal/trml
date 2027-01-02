package replay

import (
	"context"
	"testing"
	"time"

	"github.com/shopspring/decimal"
	"trml/internal/backtest/data"
	"trml/internal/backtest/simbroker"
	"trml/internal/config"
	"trml/internal/model"
	"trml/internal/strategy"
)

func TestReplayEngine_WithFundingAndDynamicSpread(t *testing.T) {
	sym := "SOLUSDT"
	start := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)

	// 250 completed 4h bars mapped as 15m sub-bars (~42 days)
	total4h := 250
	solCandles := make15mFor4hHistSeries(sym, start, total4h, func(b int) float64 {
		switch {
		case b < 205:
			return 100.0 + float64(b)*0.15
		case b < 245:
			return 100.0 + 205*0.15 - float64(b-205)*0.25
		default:
			return 100.0 + 205*0.15 - 40*0.25 + float64(b-244)*3.5
		}
	})
	btcCandles := make15mFor4hHistSeries("BTCUSDT", start, total4h, func(b int) float64 {
		return 60000.0 + float64(b)*50.0
	})

	filters := map[string]model.ExchangeFilter{
		sym: {
			TickSize:    decimal.NewFromFloat(0.01),
			StepSize:    decimal.NewFromFloat(0.01),
			MinQty:      decimal.NewFromFloat(0.01),
			MinNotional: decimal.NewFromFloat(5.0),
			OnboardDate: start.AddDate(-1, 0, 0),
		},
		"BTCUSDT": {
			TickSize:    decimal.NewFromFloat(0.1),
			StepSize:    decimal.NewFromFloat(0.001),
			MinNotional: decimal.NewFromFloat(5.0),
		},
	}

	fm := data.NewFundingManager("")
	var frList []data.HistoricalFundingRate
	for ft := start; ft.Before(start.Add(time.Duration(total4h) * 4 * time.Hour)); ft = ft.Add(8 * time.Hour) {
		frList = append(frList, data.HistoricalFundingRate{
			FundingTime:   ft,
			FundingRate:   0.0001,
			IntervalHours: 8,
		})
	}
	fm.SetRatesForTesting(sym, frList)

	appCfg, _ := config.LoadConfigFile("")
	evalCfg := strategy.FromAppConfig(*appCfg)
	evalCfg.Sizing.RiskPerTradePct = decimal.NewFromFloat(0.015)

	sim := simbroker.NewSimBroker(simbroker.SimBrokerConfig{
		InitialEquityUSDT:    decimal.NewFromFloat(1000.0),
		MaxSlots:             6,
		CandleDuration:       15 * time.Minute,
		AccountLeverage:      8.0,
		MakerFeeRate:         decimal.NewFromFloat(0.0002),
		TakerFeeRate:         decimal.NewFromFloat(0.0005),
		MaxDailyDrawdownPct:  -0.03,
		StrategyExitProfiles: strategy.BuildDuoExitProfiles(appCfg),
	})

	eng := NewReplayEngine(ReplayConfig{
		WarmupBars:               210 * 16,
		FundingMgr:               fm,
		SpreadPct:                0.0002,
		BenchmarkSym:             "BTCUSDT",
		SettleOpenPositionsAtEnd: true,
	}, evalCfg, sim, map[string][]data.HistoricalCandle{
		sym:       solCandles,
		"BTCUSDT": btcCandles,
	}, filters)

	if err := eng.Run(context.Background()); err != nil {
		t.Fatalf("engine.Run failed: %v", err)
	}
	if eng.TotalSignalsEvaluated == 0 {
		t.Fatalf("expected Duo signals to be evaluated")
	}
}

func TestReplayEngine_MissingFundingFailsClosedWithNonNilManager(t *testing.T) {
	sym := "SOLUSDT"
	start := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	total4h := 250
	solCandles := make15mFor4hHistSeries(sym, start, total4h, func(b int) float64 {
		switch {
		case b < 205:
			return 100.0 + float64(b)*0.15
		case b < 245:
			return 100.0 + 205*0.15 - float64(b-205)*0.25
		default:
			return 100.0 + 205*0.15 - 40*0.25 + float64(b-244)*3.5
		}
	})
	btcCandles := make15mFor4hHistSeries("BTCUSDT", start, total4h, func(b int) float64 {
		return 60000.0 + float64(b)*50.0
	})
	filters := map[string]model.ExchangeFilter{
		sym:       {TickSize: decimal.NewFromFloat(0.01), StepSize: decimal.NewFromFloat(0.01), MinQty: decimal.NewFromFloat(0.01), MinNotional: decimal.NewFromFloat(5.0), OnboardDate: start.AddDate(-1, 0, 0)},
		"BTCUSDT": {TickSize: decimal.NewFromFloat(0.1), StepSize: decimal.NewFromFloat(0.001), MinNotional: decimal.NewFromFloat(5.0)},
	}
	// Empty FundingMgr (no historical rates for SOLUSDT) MUST fail closed with STALE_FUNDING_FEED.
	fm := data.NewFundingManager("")
	appCfg, _ := config.LoadConfigFile("")
	evalCfg := strategy.FromAppConfig(*appCfg)
	evalCfg.Sizing.RiskPerTradePct = decimal.NewFromFloat(0.015)

	sim := simbroker.NewSimBroker(simbroker.SimBrokerConfig{
		InitialEquityUSDT:    decimal.NewFromFloat(1000.0),
		MaxSlots:             6,
		CandleDuration:       15 * time.Minute,
		AccountLeverage:      8.0,
		MakerFeeRate:         decimal.NewFromFloat(0.0002),
		TakerFeeRate:         decimal.NewFromFloat(0.0005),
		MaxDailyDrawdownPct:  -0.03,
		StrategyExitProfiles: strategy.BuildDuoExitProfiles(appCfg),
	})
	eng := NewReplayEngine(ReplayConfig{
		WarmupBars:               210 * 16,
		FundingMgr:               fm,
		FundingRate:              0.0001,
		SpreadPct:                0.0002,
		BenchmarkSym:             "BTCUSDT",
		SettleOpenPositionsAtEnd: true,
	}, evalCfg, sim, map[string][]data.HistoricalCandle{
		sym:       solCandles,
		"BTCUSDT": btcCandles,
	}, filters)
	if err := eng.Run(context.Background()); err != nil {
		t.Fatalf("engine.Run failed: %v", err)
	}
	if eng.TotalSignalsEvaluated == 0 {
		t.Fatalf("expected signals to be evaluated")
	}
	if eng.RejectReasons["STALE_FUNDING_FEED"] == 0 {
		t.Fatalf("expected STALE_FUNDING_FEED rejections when FundingMgr lacks rates, got %+v", eng.RejectReasons)
	}
	if len(sim.ClosedTrades) != 0 {
		t.Fatalf("expected 0 trades when funding feed is missing, got %d", len(sim.ClosedTrades))
	}
}
