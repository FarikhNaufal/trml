package test

import (
	"sync"
	"testing"
	"time"

	"github.com/shopspring/decimal"
	"trml/internal/backtest/data"
	"trml/internal/backtest/simbroker"
	"trml/internal/broker"
	"trml/internal/config"
	"trml/internal/model"
	"trml/internal/strategy"
)

func TestCrossModeParity_SimBrokerVsDryRunBroker(t *testing.T) {
	cfg, _ := config.LoadConfigFile("")
	cfg.Leverage = 8.0
	cfg.MaxSlots = 3
	cfg.Duo.SLV2.Enabled = true
	cfg.Duo.SLV2.EntryOrderType = "MARKET"
	cfg.Duo.SLV2.SLATRMultiplier = 2.8
	cfg.Duo.SLV2.TrailingEnabled = true
	cfg.Duo.SLV2.ChandelierTrailing = true
	cfg.Duo.SLV2.TrailingDistanceATR = 2.8
	cfg.Duo.SLV2.MaxHoldingDuration = 96 * time.Hour

	exitProfiles := strategy.BuildDuoExitProfiles(cfg)
	evalCfg := strategy.FromAppConfig(*cfg)
	filter := model.ExchangeFilter{
		TickSize:    decimal.NewFromFloat(0.01),
		StepSize:    decimal.NewFromFloat(0.01),
		MinQty:      decimal.NewFromFloat(0.01),
		MinNotional: decimal.NewFromFloat(5.0),
		OnboardDate: time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC),
	}
	baseTime := time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC)

	snap := model.MarketSnapshot{
		Symbol:      "ETHUSDT",
		Now:         baseTime,
		BestBid:     100.0,
		BestAsk:     100.0,
		MarkPrice:   100.0,
		FundingRate: 0.0001,
		Filter:      filter,
	}
	cand := strategy.DuoCandidate{
		Symbol:     "ETHUSDT",
		Side:       model.SideLong,
		StrategyID: strategy.StrategyIDSLV2CTA4hLong,
		Approved:   true,
		Reason:     "SIGNAL_APPROVED",
		Close:      100.0,
		ATR14:      2.0,
		Score:      50.0,
	}
	intent, ok, reason := strategy.BuildDuoOrderIntent(cand, snap, decimal.NewFromInt(1000), decimal.NewFromInt(1000), evalCfg)
	if !ok {
		t.Fatalf("BuildDuoOrderIntent failed: %s", reason)
	}

	// 1. Setup SimBroker (Backtest) & DryRunBroker with identical exit profiles & initial equity.
	sim := simbroker.NewSimBroker(simbroker.SimBrokerConfig{
		InitialEquityUSDT:      decimal.NewFromInt(1000),
		MaxSlots:               cfg.MaxSlots,
		MaxDailyDrawdownPct:    cfg.MaxDailyDrawdown,
		MaxWeeklyDrawdownPct:   cfg.MaxWeeklyDrawdown,
		AccountLeverage:        cfg.Leverage,
		EntryOrderType:         "MARKET",
		MakerFeeRate:           cfg.MakerFeeRate,
		TakerFeeRate:           cfg.TakerFeeRate,
		SlippageRate:           decimal.Zero,
		MakerFeeSet:            true,
		TakerFeeSet:            true,
		SlippageSet:            true,
		CandleDuration:         15 * time.Minute,
		SignalDelayBars:        0,
		PartialTPEnabled:       false,
		Tier1BEEnabled:         false,
		Tier2ProfitLockEnabled: false,
		TrailingEnabled:        true,
		ChandelierTrailing:     true,
		TrailingActivateATR:    cfg.Duo.SLV2.TrailingActivateATR,
		TrailingDistanceATR:    cfg.Duo.SLV2.TrailingDistanceATR,
		MaxHoldingDuration:     cfg.MaxHoldingDuration,
		StaleLossExitDuration:  cfg.StaleLossExitDuration,
		StrategyExitProfiles:   exitProfiles,
		EquityModeCompounding:  true,
	})
	sim.ExchangeFilters["ETHUSDT"] = filter

	dry := broker.NewDryRunBroker(decimal.NewFromInt(1000), broker.DryRunConfig{
		MaxSlots:               cfg.MaxSlots,
		MaxDailyDrawdownPct:    cfg.MaxDailyDrawdown,
		MaxWeeklyDrawdownPct:   cfg.MaxWeeklyDrawdown,
		AccountLeverage:        cfg.Leverage,
		EntryOrderType:         "MARKET",
		MakerFeeRate:           cfg.MakerFeeRate.InexactFloat64(),
		TakerFeeRate:           cfg.TakerFeeRate.InexactFloat64(),
		SlippageRate:           0,
		PartialTPEnabled:       false,
		Tier1BEEnabled:         false,
		Tier2ProfitLockEnabled: false,
		TrailingEnabled:        true,
		ChandelierTrailing:     true,
		TrailingActivateATR:    cfg.Duo.SLV2.TrailingActivateATR,
		TrailingDistanceATR:    cfg.Duo.SLV2.TrailingDistanceATR,
		MaxHoldingDuration:     cfg.MaxHoldingDuration,
		StaleLossExitDuration:  cfg.StaleLossExitDuration,
		StrategyExitProfiles:   exitProfiles,
	})
	dry.GetExchangeFilterFn = func(symbol string) (model.ExchangeFilter, bool) { return filter, true }
	dry.GetBestQuoteFn = func(symbol string) (float64, float64, bool) { return 100.0, 100.0, true }
	var dryMu sync.Mutex
	var dryClosed []broker.TradeClosedRecord
	dry.OnTradeClosedFn = func(rec broker.TradeClosedRecord) {
		dryMu.Lock()
		dryClosed = append(dryClosed, rec)
		dryMu.Unlock()
	}

	if subSim, err := sim.SubmitLimitEntry(intent); !subSim || err != nil {
		t.Fatalf("SimBroker submit failed: %v", err)
	}
	if subDry, err := dry.SubmitLimitEntry(intent); !subDry || err != nil {
		t.Fatalf("DryRunBroker submit failed: %v", err)
	}

	// Bar 0: fill market entry at 100.0; DryRunBroker filled synchronously via GetBestQuoteFn.
	sim.ProcessCandle(data.HistoricalCandle{
		Symbol:    "ETHUSDT",
		OpenTime:  baseTime,
		CloseTime: baseTime.Add(15*time.Minute - time.Millisecond),
		Open:      100.0,
		High:      100.0,
		Low:       100.0,
		Close:     100.0,
	}, 0)

	// Step up to Peak = 110.0 so both ratchet Chandelier SL to 110 - 2.8*2.0 = 104.40.
	tPeak := baseTime.Add(1 * time.Hour)
	sim.ProcessCandle(data.HistoricalCandle{
		Symbol:    "ETHUSDT",
		OpenTime:  tPeak,
		CloseTime: tPeak.Add(15*time.Minute - time.Millisecond),
		Open:      100.5,
		High:      110.0,
		Low:       100.5,
		Close:     108.0,
	}, 1)
	dry.OnRealtimeTick("ETHUSDT", 109.99, 110.01, 110.0, 110.0, 1.0, false, tPeak)
	dry.OnRealtimeTick("ETHUSDT", 107.99, 108.01, 108.0, 108.0, 1.0, false, tPeak.Add(time.Minute))

	sim.Mu.Lock()
	sp := sim.OpenPositions["ETHUSDT"]
	var simSL float64
	var simTier int
	if sp != nil {
		simSL, _ = sp.CurrentSLPrice.Float64()
		simTier = sp.ProtectionTier
	}
	simOpenCount := len(sim.OpenPositions)
	sim.Mu.Unlock()

	dryPos := dry.GetActivePositions()
	if simOpenCount != 1 || len(dryPos) != 1 {
		t.Fatalf("expected 1 open position in both modes, got sim=%d dry=%d", simOpenCount, len(dryPos))
	}
	if simSL != dryPos[0].SLPrice || simTier != dryPos[0].ProtectionTier {
		t.Fatalf("trailing SL/tier mismatch between modes: sim=(sl=%.2f tier=%d) dry=(sl=%.2f tier=%d)",
			simSL, simTier, dryPos[0].SLPrice, dryPos[0].ProtectionTier)
	}

	// Advance past MaxHoldingDuration without hitting SL (106.0 > SL 104.40) -> both must exit TIME_STOP_MAX_HOLDING.
	maxHoldExact := baseTime.Add(96 * time.Hour)
	dry.CheckTimeouts(maxHoldExact) // == boundary must NOT close
	if len(dry.GetActivePositions()) != 1 {
		t.Fatalf("dryrun closed prematurely at exact MaxHoldingDuration boundary")
	}

	tHoldOver := maxHoldExact.Add(time.Minute)
	sim.ProcessCandle(data.HistoricalCandle{
		Symbol:    "ETHUSDT",
		OpenTime:  tHoldOver.Add(-15 * time.Minute),
		CloseTime: tHoldOver,
		Open:      106.0,
		High:      106.0,
		Low:       105.5,
		Close:     106.0,
	}, 2)
	dry.OnRealtimeTick("ETHUSDT", 105.99, 106.01, 106.0, 106.0, 1.0, false, tHoldOver)
	dry.CheckTimeouts(tHoldOver)
	dry.Close()

	sim.Mu.Lock()
	simClosed := append([]simbroker.SimTradeRecord(nil), sim.ClosedTrades...)
	sim.Mu.Unlock()
	dryMu.Lock()
	dryClosedCopy := append([]broker.TradeClosedRecord(nil), dryClosed...)
	dryMu.Unlock()

	if len(simClosed) != 1 || len(dryClosedCopy) != 1 {
		t.Fatalf("expected 1 closed trade in each mode, got sim=%d dry=%d", len(simClosed), len(dryClosedCopy))
	}
	if simClosed[0].ExitReason != "TIME_STOP_MAX_HOLDING" || dryClosedCopy[0].ExitReason != "TIME_STOP_MAX_HOLDING" {
		t.Fatalf("exit reason parity mismatch: sim=%s dry=%s", simClosed[0].ExitReason, dryClosedCopy[0].ExitReason)
	}
	if simClosed[0].ExitPrice.String() != dryClosedCopy[0].ExitPrice.String() {
		t.Fatalf("exit price mismatch: sim=%s dry=%s", simClosed[0].ExitPrice, dryClosedCopy[0].ExitPrice)
	}
}
