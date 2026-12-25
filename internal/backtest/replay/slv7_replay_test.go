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

func TestReplayEngine_SLV7EntryTrailingAndRatioExit(t *testing.T) {
	t0 := time.Date(2026, 3, 1, 0, 0, 0, 0, time.UTC)
	totalDays := 65
	total1h := totalDays * 24

	btcBars := make([]data.HistoricalCandle, total1h)
	dogeBars := make([]data.HistoricalCandle, total1h)

	for i := 0; i < total1h; i++ {
		op := t0.Add(time.Duration(i) * time.Hour)
		cl := op.Add(time.Hour - time.Millisecond)
		h8Idx := i / 8
		subH8 := i % 8

		// BTC drifts steadily up so DOGE/BTC falls strongly.
		btcPx := 60000.0 + float64(i)*25.0
		btcBars[i] = data.HistoricalCandle{
			Symbol: "BTCUSDT", OpenTime: op, CloseTime: cl,
			Open: btcPx - 10, High: btcPx + 30, Low: btcPx - 30, Close: btcPx,
			Volume: 100, QuoteVolume: 50_000_000,
		}

		// DOGE drifts down steadily (strong ratio + USD breakdown), accelerates on h8Idx=160 (entry),
		// keeps falling 161..170 (SL trails down monotonically), then pops cleanly on h8Idx=172 to fire ratio Donch10 exit.
		dogePx := 120.0 - float64(h8Idx)*0.20 - float64(subH8)*0.01
		hiOff, loOff := 0.25, 0.25
		if h8Idx == 160 {
			dogePx = 82.0
		} else if h8Idx >= 161 && h8Idx <= 170 {
			dogePx = 80.5 - float64(h8Idx-161)*0.6
		} else if h8Idx >= 172 {
			dogePx = 86.0
		}
		dogeBars[i] = data.HistoricalCandle{
			Symbol: "DOGEUSDT", OpenTime: op, CloseTime: cl,
			Open: dogePx + 0.05, High: dogePx + hiOff, Low: dogePx - loOff, Close: dogePx,
			Volume: 1000, QuoteVolume: 2_500_000,
		}
	}

	appCfg, err := config.LoadConfigFile("")
	if err != nil {
		t.Fatalf("LoadConfigFile: %v", err)
	}
	appCfg.CandleDuration = time.Hour
	appCfg.Duo.SLV2.Enabled = false
	appCfg.Duo.SLV3.Enabled = false
	appCfg.Duo.SLV6.Enabled = false
	appCfg.Duo.SLV7.Enabled = true
	appCfg.Duo.SLV7.MinVolume24hUSDT = 25_000_000

	evalCfg := strategy.FromAppConfig(*appCfg)
	evalCfg.Sizing.RiskPerTradePct = decimal.NewFromFloat(0.01)

	sim := simbroker.NewSimBroker(simbroker.SimBrokerConfig{
		InitialEquityUSDT:    decimal.NewFromFloat(500.0),
		CandleDuration:       time.Hour,
		MaxSlots:             8,
		AccountLeverage:      5.0,
		MakerFeeRate:         decimal.NewFromFloat(0.0002),
		TakerFeeRate:         decimal.NewFromFloat(0.0005),
		SlippageRate:         decimal.NewFromFloat(0.0002),
		SLGapFillEnabled:     true,
		MaxDailyDrawdownPct:  -0.03,
		StrategyExitProfiles: strategy.BuildDuoExitProfiles(appCfg),
	})

	filters := map[string]model.ExchangeFilter{
		"BTCUSDT": {
			TickSize: decimal.NewFromFloat(0.1), StepSize: decimal.NewFromFloat(0.001),
			MinQty: decimal.NewFromFloat(0.001), MinNotional: decimal.NewFromFloat(5),
			OnboardDate: t0.AddDate(-2, 0, 0),
		},
		"DOGEUSDT": {
			TickSize: decimal.NewFromFloat(0.01), StepSize: decimal.NewFromFloat(0.1),
			MinQty: decimal.NewFromFloat(0.1), MinNotional: decimal.NewFromFloat(5),
			OnboardDate: t0.AddDate(-2, 0, 0),
		},
	}

	eng := NewReplayEngine(ReplayConfig{
		WarmupBars:               200,
		SpreadPct:                0.0002,
		FundingRate:              0.0001,
		BenchmarkSym:             "BTCUSDT",
		SettleOpenPositionsAtEnd: true,
		ListingTimes: map[string]time.Time{
			"BTCUSDT":  t0.AddDate(-2, 0, 0),
			"DOGEUSDT": t0.AddDate(-2, 0, 0),
		},
	}, evalCfg, sim, map[string][]data.HistoricalCandle{
		"BTCUSDT":  btcBars,
		"DOGEUSDT": dogeBars,
	}, filters)

	if err := eng.Run(context.Background()); err != nil {
		t.Fatalf("ReplayEngine.Run failed: %v", err)
	}
	if len(sim.ClosedTrades) == 0 {
		t.Fatalf("expected at least one SLV7 closed trade, rejects=%+v detailed=%+v", eng.RejectReasons, eng.DetailedRejectReasons)
	}
	foundSLV7 := false
	for _, tr := range sim.ClosedTrades {
		if tr.StrategyID == strategy.StrategyIDSLV7Idio8hShort && tr.Side == model.SideShort {
			foundSLV7 = true
		}
	}
	if !foundSLV7 {
		t.Fatalf("expected SLV7_IDIO8H_S SHORT trade, got %+v", sim.ClosedTrades)
	}
	if eng.DetailedRejectReasons["SLV7_TRAIL_UPDATED"] == 0 {
		t.Fatalf("expected SLV7_TRAIL_UPDATED > 0, got detailed=%+v", eng.DetailedRejectReasons)
	}
}
