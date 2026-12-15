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

func make15mFor4hHistSeries(sym string, t0 time.Time, total4h int, close4hFn func(b int) float64) []data.HistoricalCandle {
	out := make([]data.HistoricalCandle, 0, total4h*16)
	for b := 0; b < total4h; b++ {
		c4 := close4hFn(b)
		for q := 0; q < 16; q++ {
			idx := b*16 + q
			openT := t0.Add(time.Duration(idx) * 15 * time.Minute)
			closeT := openT.Add(15*time.Minute - time.Millisecond)
			hi := c4 * 1.004
			lo := c4 * 0.996
			c := c4
			if q < 15 {
				c = c4 * 1.001
			}
			out = append(out, data.HistoricalCandle{
				Symbol:              sym,
				OpenTime:            openT,
				CloseTime:           closeT,
				Open:                c4,
				High:                hi,
				Low:                 lo,
				Close:               c,
				Volume:              30_000,
				QuoteVolume:         3_000_000, // 96 bars * 3M = $288M 24h volume
				TakerBuyQuoteVolume: 1_400_000,
			})
		}
	}
	return out
}

func make15mFor2hHistSeries(sym string, t0 time.Time, total2h int, qvPer15m float64, close2hFn func(b int) float64) []data.HistoricalCandle {
	out := make([]data.HistoricalCandle, 0, total2h*8)
	for b := 0; b < total2h; b++ {
		c2 := close2hFn(b)
		for q := 0; q < 8; q++ {
			idx := b*8 + q
			openT := t0.Add(time.Duration(idx) * 15 * time.Minute)
			closeT := openT.Add(15*time.Minute - time.Millisecond)
			c := c2
			if q < 7 {
				c = c2 * 0.999
			}
			out = append(out, data.HistoricalCandle{
				Symbol:              sym,
				OpenTime:            openT,
				CloseTime:           closeT,
				Open:                c2,
				High:                c2 * 1.015,
				Low:                 c2 * 0.992,
				Close:               c,
				Volume:              qvPer15m / c2,
				QuoteVolume:         qvPer15m,
				TakerBuyQuoteVolume: qvPer15m * 0.45,
			})
		}
	}
	return out
}

func TestSimBrokerFixedEquityAvailableBalanceDeductsUsedMargin(t *testing.T) {
	sim := simbroker.NewSimBroker(simbroker.SimBrokerConfig{
		InitialEquityUSDT:     decimal.NewFromFloat(100.0),
		MaxSlots:              5,
		AccountLeverage:       10.0,
		EquityModeCompounding: false,
	})

	ok, err := sim.SubmitLimitEntry(model.OrderIntent{
		ClientOrderID: "FIXED_EQ_1",
		Symbol:        "ETHUSDT",
		Side:          model.SideShort,
		Qty:           decimal.NewFromFloat(0.1),
		LimitPrice:    decimal.NewFromFloat(2000.0),
		SLPrice:       decimal.NewFromFloat(2100.0),
		TPPrice:       decimal.NewFromFloat(1800.0),
		CreatedAt:     time.Now().UTC(),
	})
	if !ok || err != nil {
		t.Fatalf("SubmitLimitEntry failed: %v", err)
	}

	avail := sim.GetAvailableBalanceUSDT()
	if !avail.Equal(decimal.NewFromFloat(80.0)) {
		t.Fatalf("expected available balance 80.0 USDT (100 - 20 usedMargin), got %s", avail)
	}
}

func TestReplayEngine_SubBar1mExecutionAndDelistSettlement(t *testing.T) {
	t0 := time.Date(2026, 3, 1, 0, 0, 0, 0, time.UTC)
	step15m := 15 * time.Minute

	btcCandles := make([]data.HistoricalCandle, 30)
	for i := range btcCandles {
		btcCandles[i] = data.HistoricalCandle{
			OpenTime:    t0.Add(time.Duration(i) * step15m),
			CloseTime:   t0.Add(time.Duration(i+1) * step15m),
			Symbol:      "BTCUSDT",
			Open:        50000,
			High:        50100,
			Low:         49900,
			Close:       50050,
			Volume:      100,
			QuoteVolume: 5_000_000,
		}
	}

	deadCandles := make([]data.HistoricalCandle, 8)
	for i := range deadCandles {
		deadCandles[i] = data.HistoricalCandle{
			OpenTime:    t0.Add(time.Duration(i) * step15m),
			CloseTime:   t0.Add(time.Duration(i+1) * step15m),
			Symbol:      "DEADUSDT",
			Open:        10.0,
			High:        10.2,
			Low:         9.8,
			Close:       10.0,
			Volume:      1000,
			QuoteVolume: 10000,
		}
	}

	dead1m := make([]data.HistoricalCandle, 0, len(deadCandles)*15)
	for _, c15 := range deadCandles {
		for m := 0; m < 15; m++ {
			mo := c15.OpenTime.Add(time.Duration(m) * time.Minute)
			dead1m = append(dead1m, data.HistoricalCandle{
				OpenTime:  mo,
				CloseTime: mo.Add(time.Minute),
				Symbol:    "DEADUSDT",
				Open:      10.0,
				High:      10.1,
				Low:       9.9,
				Close:     10.0,
				Volume:    200,
			})
		}
	}

	sim := simbroker.NewSimBroker(simbroker.SimBrokerConfig{
		InitialEquityUSDT: decimal.NewFromFloat(1000),
		MaxSlots:          3,
		EntryOrderType:    "MARKET",
		MakerFeeRate:      decimal.NewFromFloat(0.0002),
		TakerFeeRate:      decimal.NewFromFloat(0.0005),
	})
	sim.SetExchangeFilter("DEADUSDT", model.ExchangeFilter{
		TickSize:    decimal.NewFromFloat(0.01),
		StepSize:    decimal.NewFromFloat(1.0),
		MinNotional: decimal.NewFromFloat(5.0),
	})
	_, _ = sim.SubmitLimitEntry(model.OrderIntent{
		ClientOrderID: "DELIST_POS",
		Symbol:        "DEADUSDT",
		Side:          model.SideLong,
		LimitPrice:    decimal.NewFromFloat(10.0),
		Qty:           decimal.NewFromFloat(5.0),
		SLPrice:       decimal.NewFromFloat(8.0),
		TPPrice:       decimal.NewFromFloat(15.0),
		CreatedAt:     deadCandles[4].CloseTime,
	})

	eng := NewReplayEngine(ReplayConfig{
		WarmupBars:    2,
		BenchmarkSym:  "BTCUSDT",
		ExecCandleMap: map[string][]data.HistoricalCandle{"DEADUSDT": dead1m},
	}, strategy.EvaluatorConfig{
		CandleDuration:      15 * time.Minute,
		MaxDailyDrawdownPct: -0.03,
	}, sim, map[string][]data.HistoricalCandle{
		"BTCUSDT":  btcCandles,
		"DEADUSDT": deadCandles,
	}, map[string]model.ExchangeFilter{
		"DEADUSDT": {TickSize: decimal.NewFromFloat(0.01), StepSize: decimal.NewFromFloat(1.0), MinNotional: decimal.NewFromFloat(5.0)},
	})

	if err := eng.Run(context.Background()); err != nil {
		t.Fatalf("replay failed: %v", err)
	}
	if eng.Stats.SubBarExecCount == 0 || eng.Stats.DelistForceClosed != 1 || sim.Stats.DelistSettled != 1 {
		t.Fatalf("expected 1m sub-bar execution & delist settlement, replay=%+v sim=%+v", eng.Stats, sim.Stats)
	}
	if len(sim.ClosedTrades) != 1 || sim.ClosedTrades[0].ExitReason != "DELIST_OR_DATA_END_SETTLE" {
		t.Fatalf("expected DELIST_OR_DATA_END_SETTLE trade, got %+v", sim.ClosedTrades)
	}
}

func TestReplayEngine_D1DuoPure_ExecutesSLV2AndSLV3_EnforcesListingAgeAndSlots(t *testing.T) {
	t0 := time.Date(2025, 1, 1, 0, 0, 0, 0, time.UTC)

	// Mature 4h Long winner (SOLUSDT) + Immature coin (YOUNGUSDT)
	total4h := 260
	bullCrossCurve := func(b int) float64 {
		switch {
		case b < 210:
			return 100.0 + float64(b)*0.15
		case b < 250:
			return 100.0 + 210*0.15 - float64(b-210)*0.25
		default:
			return 100.0 + 210*0.15 - 40*0.25 + float64(b-249)*3.5
		}
	}
	solBars := make15mFor4hHistSeries("SOLUSDT", t0, total4h, bullCrossCurve)
	youngBars := make15mFor4hHistSeries("YOUNGUSDT", t0, total4h, bullCrossCurve)
	btcBars := make15mFor4hHistSeries("BTCUSDT", t0, total4h, func(b int) float64 {
		return 60000.0 + float64(b)*40.0 // BTC BULL
	})

	// Mature 2h Short winner (DOGEUSDT, same horizon = 520 x 2h bars, $48M/24h = 500k per 15m bar * 96)
	total2h := total4h * 2
	dogeBars := make15mFor2hHistSeries("DOGEUSDT", t0, total2h, 500_000, func(b int) float64 {
		switch {
		case b < 450:
			return 200.0 - float64(b)*0.12
		case b < 495:
			return 200.0 - 450*0.12 + float64(b-450)*0.25
		default:
			return 200.0 - 450*0.12 + 45*0.25 - float64(b-494)*1.8
		}
	})

	f := model.ExchangeFilter{
		TickSize:    decimal.NewFromFloat(0.01),
		StepSize:    decimal.NewFromFloat(0.01),
		MinQty:      decimal.NewFromFloat(0.01),
		MinNotional: decimal.NewFromFloat(5.0),
	}

	appCfg, _ := config.LoadConfigFile("")
	evalCfg := strategy.FromAppConfig(*appCfg)
	evalCfg.Sizing.RiskPerTradePct = decimal.NewFromFloat(0.015)

	sim := simbroker.NewSimBroker(simbroker.SimBrokerConfig{
		InitialEquityUSDT:    decimal.NewFromFloat(1000.0),
		CandleDuration:       15 * time.Minute,
		MaxSlots:             6,
		AccountLeverage:      8.0,
		LimitOrderTimeout:    4 * time.Hour,
		MaxDailyDrawdownPct:  -0.03,
		StrategyExitProfiles: strategy.BuildDuoExitProfiles(appCfg),
	})

	matureDate := t0.AddDate(-1, 0, 0)
	youngDate := t0.Add(time.Duration(total4h-50) * 4 * time.Hour)

	eng := NewReplayEngine(ReplayConfig{
		WarmupBars:               210 * 16,
		SettleOpenPositionsAtEnd: true,
		ListingTimes: map[string]time.Time{
			"SOLUSDT":   matureDate,
			"DOGEUSDT":  matureDate,
			"YOUNGUSDT": youngDate,
		},
	}, evalCfg, sim, map[string][]data.HistoricalCandle{
		"BTCUSDT":   btcBars,
		"SOLUSDT":   solBars,
		"DOGEUSDT":  dogeBars,
		"YOUNGUSDT": youngBars,
	}, map[string]model.ExchangeFilter{
		"BTCUSDT":   f,
		"SOLUSDT":   f,
		"DOGEUSDT":  f,
		"YOUNGUSDT": f,
	})

	if err := eng.Run(context.Background()); err != nil {
		t.Fatalf("replay run failed: %v", err)
	}

	seenSLV2 := false
	seenSLV3 := false
	for _, tr := range sim.ClosedTrades {
		if tr.Symbol == "YOUNGUSDT" {
			t.Fatalf("expected immature YOUNGUSDT to be rejected by 180d listing guard, got trade %+v", tr)
		}
		if tr.StrategyID == strategy.StrategyIDSLV2CTA4hLong {
			seenSLV2 = true
		}
		if tr.StrategyID == strategy.StrategyIDSLV3Trend2hShort {
			seenSLV3 = true
		}
	}
	if !seenSLV2 || !seenSLV3 {
		t.Fatalf("expected both SLV2 and SLV3 trades, got slv2=%v slv3=%v (trades=%+v rejects=%+v)", seenSLV2, seenSLV3, sim.ClosedTrades, eng.RejectReasons)
	}
	if eng.RejectReasons["SYMBOL_IMMATURE_LISTING"] == 0 {
		t.Fatalf("expected SYMBOL_IMMATURE_LISTING reject reason for YOUNGUSDT, got %+v", eng.RejectReasons)
	}
}

func TestReplayEngine_TopNUniverseCap(t *testing.T) {
	t0 := time.Date(2025, 1, 1, 0, 0, 0, 0, time.UTC)
	total4h := 260
	bullCrossCurve := func(b int) float64 {
		switch {
		case b < 210:
			return 100.0 + float64(b)*0.15
		case b < 250:
			return 100.0 + 210*0.15 - float64(b-210)*0.25
		default:
			return 100.0 + 210*0.15 - 40*0.25 + float64(b-249)*3.5
		}
	}
	aLowBars := make15mFor4hHistSeries("ALOWUSDT", t0, total4h, bullCrossCurve)
	zHighBars := make15mFor4hHistSeries("ZHIGHUSDT", t0, total4h, bullCrossCurve)
	for i := range zHighBars {
		zHighBars[i].QuoteVolume *= 3.0 // higher 24h volume than ALOWUSDT despite sorting later alphabetically
	}
	btcBars := make15mFor4hHistSeries("BTCUSDT", t0, total4h, func(b int) float64 {
		return 60000.0 + float64(b)*40.0
	})
	f := model.ExchangeFilter{
		TickSize: decimal.NewFromFloat(0.01), StepSize: decimal.NewFromFloat(0.01),
		MinQty: decimal.NewFromFloat(0.01), MinNotional: decimal.NewFromFloat(5.0),
	}
	appCfg, _ := config.LoadConfigFile("")
	evalCfg := strategy.FromAppConfig(*appCfg)
	evalCfg.Sizing.RiskPerTradePct = decimal.NewFromFloat(0.015)
	evalCfg.SLV2.Enabled = true
	evalCfg.SLV2.TopN = 1
	evalCfg.SLV3.Enabled = false

	sim := simbroker.NewSimBroker(simbroker.SimBrokerConfig{
		InitialEquityUSDT:    decimal.NewFromFloat(1000.0),
		CandleDuration:       15 * time.Minute,
		MaxSlots:             6,
		AccountLeverage:      8.0,
		LimitOrderTimeout:    4 * time.Hour,
		MaxDailyDrawdownPct:  -0.03,
		StrategyExitProfiles: strategy.BuildDuoExitProfiles(appCfg),
	})
	matureDate := t0.AddDate(-1, 0, 0)
	eng := NewReplayEngine(ReplayConfig{
		WarmupBars:               210 * 16,
		SettleOpenPositionsAtEnd: true,
		ListingTimes:             map[string]time.Time{"ALOWUSDT": matureDate, "ZHIGHUSDT": matureDate},
	}, evalCfg, sim, map[string][]data.HistoricalCandle{
		"BTCUSDT": btcBars, "ALOWUSDT": aLowBars, "ZHIGHUSDT": zHighBars,
	}, map[string]model.ExchangeFilter{
		"BTCUSDT": f, "ALOWUSDT": f, "ZHIGHUSDT": f,
	})
	if err := eng.Run(context.Background()); err != nil {
		t.Fatalf("replay run failed: %v", err)
	}
	if len(sim.ClosedTrades) == 0 {
		t.Fatalf("expected ZHIGHUSDT trade under TopN=1, got 0 trades (rejects=%+v)", eng.RejectReasons)
	}
	for _, tr := range sim.ClosedTrades {
		if tr.Symbol == "ALOWUSDT" {
			t.Fatalf("expected ALOWUSDT excluded by SLV2 TopN=1 ranking, got trade %+v", tr)
		}
	}
	if eng.RejectReasons["UNIVERSE_TOPN_EXCLUDED"] == 0 {
		t.Fatalf("expected UNIVERSE_TOPN_EXCLUDED rejections, got %+v", eng.RejectReasons)
	}

	// Standalone SLV4 (with SLV2=false, SLV3=false) must still resample 4h candles and evaluate
	evalOnly4 := evalCfg
	evalOnly4.SLV2.Enabled = false
	evalOnly4.SLV3.Enabled = false
	evalOnly4.SLV4.Enabled = true
	evalOnly4.SLV4.TopN = 0
	evalOnly4.SLV4.MinVolume24hUSDT = 0
	evalOnly4.SLV4.MinRVOL20 = 0
	evalOnly4.SLV4.MaxLongFundingRate = 0.99
	sim4 := simbroker.NewSimBroker(simbroker.SimBrokerConfig{
		InitialEquityUSDT:    decimal.NewFromFloat(1000.0),
		CandleDuration:       15 * time.Minute,
		MaxSlots:             6,
		AccountLeverage:      8.0,
		LimitOrderTimeout:    4 * time.Hour,
		MaxDailyDrawdownPct:  -0.03,
		StrategyExitProfiles: strategy.BuildDuoExitProfiles(appCfg),
	})
	eng4 := NewReplayEngine(ReplayConfig{
		WarmupBars:               210 * 16,
		SettleOpenPositionsAtEnd: true,
		ListingTimes:             map[string]time.Time{"ZHIGHUSDT": matureDate},
	}, evalOnly4, sim4, map[string][]data.HistoricalCandle{
		"BTCUSDT": btcBars, "ZHIGHUSDT": zHighBars,
	}, map[string]model.ExchangeFilter{
		"BTCUSDT": f, "ZHIGHUSDT": f,
	})
	if err := eng4.Run(context.Background()); err != nil {
		t.Fatalf("standalone SLV4 replay run failed: %v", err)
	}
	if eng4.TotalSignalsEvaluated == 0 {
		t.Fatalf("expected standalone SLV4 to resample 4h candles and evaluate signals, got TotalSignalsEvaluated=0")
	}

	// MaxEntriesPerCycle=1 must allow at most 1 approved entry when 2 symbols qualify on the same 4h bar
	evalCap1 := evalOnly4
	evalCap1.MaxEntriesPerCycle = 1
	evalCap1.SLV4.TopN = 0
	simCap := simbroker.NewSimBroker(simbroker.SimBrokerConfig{
		InitialEquityUSDT:    decimal.NewFromFloat(1000.0),
		CandleDuration:       15 * time.Minute,
		MaxSlots:             6,
		AccountLeverage:      8.0,
		LimitOrderTimeout:    4 * time.Hour,
		MaxDailyDrawdownPct:  -0.03,
		StrategyExitProfiles: strategy.BuildDuoExitProfiles(appCfg),
	})
	engCap := NewReplayEngine(ReplayConfig{
		WarmupBars:               210 * 16,
		SettleOpenPositionsAtEnd: true,
		ListingTimes:             map[string]time.Time{"ALOWUSDT": matureDate, "ZHIGHUSDT": matureDate},
	}, evalCap1, simCap, map[string][]data.HistoricalCandle{
		"BTCUSDT": btcBars, "ALOWUSDT": zHighBars, "ZHIGHUSDT": zHighBars,
	}, map[string]model.ExchangeFilter{
		"BTCUSDT": f, "ALOWUSDT": f, "ZHIGHUSDT": f,
	})
	if err := engCap.Run(context.Background()); err != nil {
		t.Fatalf("MaxEntriesPerCycle=1 replay failed: %v", err)
	}
	if engCap.RejectReasons["MAX_CYCLE_CAP_REACHED"] == 0 {
		t.Fatalf("expected MAX_CYCLE_CAP_REACHED rejections when 2 symbols qualify under cap=1, got rejects=%+v", engCap.RejectReasons)
	}
}

func TestReplayEngine_SLV5StandbyPriorityAndIdleGate(t *testing.T) {
	t0 := time.Date(2026, 6, 1, 0, 0, 0, 0, time.UTC)
	total4h := 240
	total15m := total4h * 16

	// Downtrending 4h/1h curve with periodic mild bounces & red breakdown closes.
	barsA := make([]data.HistoricalCandle, total15m)
	barsB := make([]data.HistoricalCandle, total15m)
	btcBars := make([]data.HistoricalCandle, total15m)
	px := 200.0
	for i := 0; i < total15m; i++ {
		openT := t0.Add(time.Duration(i) * 15 * time.Minute)
		closeT := openT.Add(15*time.Minute - time.Millisecond)
		hrIdx := i / 4
		subIdx := i % 4
		// Gentle steady bear drift with small hourly bounce on bar 0-2 and sharp red breakdown on bar 3 every 8 hours
		stepPx := px - float64(i)*0.02
		qv := 2_500_000.0
		hi := stepPx + 0.35
		lo := stepPx - 0.35
		c := stepPx
		if hrIdx >= 220 && hrIdx%10 >= 5 && hrIdx%10 <= 7 {
			// Pullback bounce up toward EMA20
			c = stepPx + 0.9
			hi = stepPx + 1.4
			lo = stepPx - 0.1
		} else if hrIdx >= 220 && hrIdx%10 == 8 {
			// Breakdown hour: bar 3 dumps sharply with higher volume
			if subIdx == 3 {
				c = stepPx - 1.2
				lo = c - 0.3
				qv = 6_000_000.0
			}
		}
		mkBar := func(sym string, mult float64) data.HistoricalCandle {
			return data.HistoricalCandle{
				Symbol: sym, OpenTime: openT, CloseTime: closeT,
				Open: stepPx * mult, High: hi * mult, Low: lo * mult, Close: c * mult,
				Volume: 1000, QuoteVolume: qv,
			}
		}
		barsA[i] = mkBar("COIN1USDT", 1.0)
		barsB[i] = mkBar("COIN2USDT", 1.1)
		btcBars[i] = data.HistoricalCandle{
			Symbol: "BTCUSDT", OpenTime: openT, CloseTime: closeT,
			Open: 60000.0, High: 60100.0, Low: 59900.0, Close: 60000.0, // flat CHOP
			Volume: 1000, QuoteVolume: 50_000_000.0,
		}
	}

	f := model.ExchangeFilter{
		TickSize: decimal.NewFromFloat(0.01), StepSize: decimal.NewFromFloat(0.01),
		MinQty: decimal.NewFromFloat(0.01), MinNotional: decimal.NewFromFloat(5.0),
	}
	appCfg, _ := config.LoadConfigFile("")
	evalCfg := strategy.FromAppConfig(*appCfg)
	evalCfg.Sizing.RiskPerTradePct = decimal.NewFromFloat(0.01)
	evalCfg.SLV2.Enabled = false
	evalCfg.SLV3.Enabled = false
	evalCfg.SLV4.Enabled = false
	evalCfg.SLV5.Enabled = true
	evalCfg.SLV5.StandbyMaxOwnSlots = 1
	evalCfg.SLV5.StandbyMaxBaseSlots = 1
	evalCfg.SLV5.StandbyMinIdle = 18 * time.Hour

	sim := simbroker.NewSimBroker(simbroker.SimBrokerConfig{
		InitialEquityUSDT:    decimal.NewFromFloat(1000.0),
		CandleDuration:       15 * time.Minute,
		MaxSlots:             6,
		AccountLeverage:      8.0,
		TrailingEnabled:      true,
		ChandelierTrailing:   true,
		TrailingDistanceATR:  2.8,
		MaxHoldingDuration:   48 * time.Hour,
		MaxDailyDrawdownPct:  -0.03,
		StrategyExitProfiles: strategy.BuildDuoExitProfiles(appCfg),
	})
	matureDate := t0.AddDate(-1, 0, 0)
	eng := NewReplayEngine(ReplayConfig{
		WarmupBars:               210 * 16,
		SettleOpenPositionsAtEnd: true,
		ListingTimes:             map[string]time.Time{"COIN1USDT": matureDate, "COIN2USDT": matureDate},
	}, evalCfg, sim, map[string][]data.HistoricalCandle{
		"BTCUSDT": btcBars, "COIN1USDT": barsA, "COIN2USDT": barsB,
	}, map[string]model.ExchangeFilter{
		"BTCUSDT": f, "COIN1USDT": f, "COIN2USDT": f,
	})
	if err := eng.Run(context.Background()); err != nil {
		t.Fatalf("SLV5 replay run failed: %v", err)
	}
	if len(sim.ClosedTrades) == 0 {
		t.Fatalf("expected at least 1 SLV5 trade in downtrend chop replay, rejects=%+v", eng.RejectReasons)
	}
	for _, tr := range sim.ClosedTrades {
		if tr.StrategyID != strategy.StrategyIDSLV5Pullback1hShort {
			t.Fatalf("unexpected strategy ID: %s", tr.StrategyID)
		}
	}
	// With StandbyMaxOwnSlots=1 and 2 qualifying coins, check max concurrent opens stayed <= 1.
	for _, pt := range sim.EquityCurve {
		if pt.OpenPositions > 1 {
			t.Fatalf("expected StandbyMaxOwnSlots=1 to cap SLV5 opens <= 1, got %d at %s", pt.OpenPositions, pt.Time)
		}
	}
}

func TestSLV5Replay_RejectsStale4hBarsAfterMissing15mGapAndRespects1hTopN(t *testing.T) {
	t0 := time.Date(2026, 2, 1, 0, 0, 0, 0, time.UTC)
	total4h := 230
	btcBars := make15mFor4hHistSeries("BTCUSDT", t0, total4h, func(b int) float64 {
		return 60000.0 + float64(b%2)*20.0
	})
	barsRaw := make([]data.HistoricalCandle, 0, total4h*16)
	for b := 0; b < total4h; b++ {
		c4 := 200.0 - float64(b)*0.6
		for q := 0; q < 16; q++ {
			// Skip one 15m bar inside block b=225 ([225*4h .. 226*4h)) so that 4h candle fails completion,
			// while 1h sub-candles in the later hours complete normally.
			if b == 225 && q == 1 {
				continue
			}
			idx := b*16 + q
			openT := t0.Add(time.Duration(idx) * 15 * time.Minute)
			closeT := openT.Add(15*time.Minute - time.Millisecond)
			hi := c4 + 1.0
			lo := c4 - 1.0
			if b == 226 && q >= 0 && q < 3 {
				hi += 4.0 // Mild 1h bounce near EMA20 in hour 1 of block 226
			}
			c := c4
			op := c4 + 0.2
			qVol := 1.2e6
			if b == 226 && q == 3 {
				c = c4 - 3.5
				lo = c - 0.5
				qVol = 8e6
			}
			barsRaw = append(barsRaw, data.HistoricalCandle{
				Symbol: "GAPUSDT", OpenTime: openT, CloseTime: closeT,
				Open: op, High: hi, Low: lo, Close: c, QuoteVolume: qVol,
			})
		}
	}

	appCfg, err := config.LoadConfigFile("")
	if err != nil {
		t.Fatalf("LoadConfigFile: %v", err)
	}
	evalCfg := strategy.FromAppConfig(*appCfg)
	evalCfg.SLV2.Enabled = false
	evalCfg.SLV3.Enabled = false
	evalCfg.SLV4.Enabled = false
	evalCfg.SLV5.Enabled = true
	evalCfg.SLV5.StandbyMaxBaseSlots = 1
	evalCfg.SLV5.StandbyMinIdle = 0
	evalCfg.SLV5.TopN = 1

	sim := simbroker.NewSimBroker(simbroker.SimBrokerConfig{
		InitialEquityUSDT:    decimal.NewFromFloat(1000.0),
		CandleDuration:       15 * time.Minute,
		MaxSlots:             6,
		AccountLeverage:      8.0,
		StrategyExitProfiles: strategy.BuildDuoExitProfiles(appCfg),
	})
	f := model.ExchangeFilter{TickSize: decimal.NewFromFloat(0.01), StepSize: decimal.NewFromFloat(0.01), MinQty: decimal.NewFromFloat(0.01), MinNotional: decimal.NewFromFloat(5)}
	eng := NewReplayEngine(ReplayConfig{
		WarmupBars:               215 * 16,
		SettleOpenPositionsAtEnd: true,
		ListingTimes:             map[string]time.Time{"GAPUSDT": t0.AddDate(-1, 0, 0)},
	}, evalCfg, sim, map[string][]data.HistoricalCandle{
		"BTCUSDT": btcBars, "GAPUSDT": barsRaw,
	}, map[string]model.ExchangeFilter{
		"BTCUSDT": f, "GAPUSDT": f,
	})

	// Run through block 226 hour 1 (226*4h + 1h): block 225 4h failed to complete due to missing bar,
	// so expectedH4Close (t0 + 226*4h) > sym4h last close (t0 + 225*4h) -> SLV5 must skip stale 4h bars!
	cutoff := t0.Add(time.Duration(226*16+4) * 15 * time.Minute)
	var trimmed []data.HistoricalCandle
	for _, b := range barsRaw {
		if b.CloseTime.Before(cutoff) {
			trimmed = append(trimmed, b)
		}
	}
	eng.candleMap["GAPUSDT"] = trimmed
	var trimmedBTC []data.HistoricalCandle
	for _, b := range btcBars {
		if b.CloseTime.Before(cutoff) {
			trimmedBTC = append(trimmedBTC, b)
		}
	}
	eng.candleMap["BTCUSDT"] = trimmedBTC

	if err := eng.Run(context.Background()); err != nil {
		t.Fatalf("gap replay failed: %v", err)
	}
	block226Start := t0.Add(226 * 4 * time.Hour)
	for _, tr := range sim.ClosedTrades {
		if !tr.EntryTime.Before(block226Start) {
			t.Fatalf("expected NO SLV5 entry after missing 4h bar gap at >= %v, got %+v", block226Start, tr)
		}
	}

	// Also verify selectTopNExcludedSymbols uses 1h barSpan when volWindowBars == 24 and CloseTime is zero.
	simClose := t0.Add(225*4*time.Hour + time.Hour)
	make24hZeroClose := func(perHourVol float64) []model.Candle {
		out := make([]model.Candle, 24)
		for i := 0; i < 24; i++ {
			out[i] = model.Candle{
				OpenTime:        simClose.Add(time.Duration(i-24) * time.Hour),
				QuoteVolumeUSDT: perHourVol,
			}
		}
		return out
	}
	zeroClose1h := map[string][]model.Candle{
		"AUSDT": make24hZeroClose(1.5e6), // $36M / 24h
		"BUSDT": make24hZeroClose(3.0e6), // $72M / 24h
	}
	excluded := eng.selectTopNExcludedSymbols(
		[]string{"AUSDT", "BUSDT"},
		map[string]bool{"AUSDT": true, "BUSDT": true},
		zeroClose1h,
		simClose,
		24,
		strategy.DuoSleeveConfig{TopN: 1},
	)
	if !excluded["AUSDT"] || excluded["BUSDT"] {
		t.Fatalf("expected 1h volWindowBars=24 TopN to exclude lower-vol AUSDT and keep BUSDT, got %+v", excluded)
	}
}

func TestReplayEngine_TemporaryDataGapDoesNotTriggerFalseDelist(t *testing.T) {
	t0 := time.Date(2026, 10, 27, 20, 0, 0, 0, time.UTC)
	var btcCandles, gapCandles []data.HistoricalCandle
	// Create 40h of 15m bars (160 bars). BTC exists on all; GAPUSDT misses a 6h slice [10..33] then resumes and hits TP.
	for i := 0; i < 60; i++ {
		ot := t0.Add(time.Duration(i) * 15 * time.Minute)
		ct := ot.Add(15*time.Minute - time.Millisecond)
		btcCandles = append(btcCandles, data.HistoricalCandle{
			Symbol: "BTCUSDT", OpenTime: ot, CloseTime: ct,
			Open: 80000, High: 80100, Low: 79900, Close: 80050, Volume: 1000, QuoteVolume: 80_000_000,
		})
		if i >= 12 && i <= 35 {
			continue // 6-hour data gap mid-window
		}
		price := 10.0
		high := 10.2
		if i == 40 {
			high = 16.0 // hits TP=15 cleanly AFTER gap resumes
			price = 15.5
		}
		gapCandles = append(gapCandles, data.HistoricalCandle{
			Symbol: "GAPUSDT", OpenTime: ot, CloseTime: ct,
			Open: 10.0, High: high, Low: 9.8, Close: price, Volume: 1000, QuoteVolume: 10000,
		})
	}

	sim := simbroker.NewSimBroker(simbroker.SimBrokerConfig{
		InitialEquityUSDT: decimal.NewFromFloat(1000),
		MaxSlots:          3,
		EntryOrderType:    "MARKET",
		MakerFeeRate:      decimal.NewFromFloat(0.0002),
		TakerFeeRate:      decimal.NewFromFloat(0.0005),
	})
	filter := model.ExchangeFilter{
		TickSize:    decimal.NewFromFloat(0.01),
		StepSize:    decimal.NewFromFloat(1.0),
		MinNotional: decimal.NewFromFloat(5.0),
	}
	sim.SetExchangeFilter("GAPUSDT", filter)
	_, _ = sim.SubmitLimitEntry(model.OrderIntent{
		ClientOrderID: "GAP_TEST_POS",
		Symbol:        "GAPUSDT",
		Side:          model.SideLong,
		LimitPrice:    decimal.NewFromFloat(10.0),
		Qty:           decimal.NewFromFloat(5.0),
		SLPrice:       decimal.NewFromFloat(8.0),
		TPPrice:       decimal.NewFromFloat(15.0),
		CreatedAt:     gapCandles[4].CloseTime,
	})

	eng := NewReplayEngine(ReplayConfig{
		WarmupBars:   2,
		BenchmarkSym: "BTCUSDT",
	}, strategy.EvaluatorConfig{
		CandleDuration:      15 * time.Minute,
		MaxDailyDrawdownPct: -0.03,
	}, sim, map[string][]data.HistoricalCandle{
		"BTCUSDT": btcCandles,
		"GAPUSDT": gapCandles,
	}, map[string]model.ExchangeFilter{
		"GAPUSDT": filter,
	})

	if err := eng.Run(context.Background()); err != nil {
		t.Fatalf("replay failed: %v", err)
	}
	if eng.Stats.DelistForceClosed != 0 || sim.Stats.DelistSettled != 0 {
		t.Fatalf("expected temporary data gap NOT to trigger DELIST_OR_DATA_END_SETTLE, replay=%+v sim=%+v", eng.Stats, sim.Stats)
	}
	if eng.Stats.DataGapHoldBars == 0 {
		t.Fatalf("expected DataGapHoldBars > 0 across 6h data gap")
	}
	if len(sim.ClosedTrades) != 1 || sim.ClosedTrades[0].ExitReason == "DELIST_OR_DATA_END_SETTLE" {
		t.Fatalf("expected position to resume and hit normal exit after gap, got %+v", sim.ClosedTrades)
	}
}

func TestReplayEngine_Incomplete1mSubBarsFallbackToParent15mBar(t *testing.T) {
	t0 := time.Date(2026, 6, 1, 0, 0, 0, 0, time.UTC)
	step15m := 15 * time.Minute

	btcCandles := make([]data.HistoricalCandle, 10)
	mainCandles := make([]data.HistoricalCandle, 10)
	for i := 0; i < 10; i++ {
		op := t0.Add(time.Duration(i) * step15m)
		cl := op.Add(step15m)
		btcCandles[i] = data.HistoricalCandle{
			OpenTime: op, CloseTime: cl, Symbol: "BTCUSDT",
			Open: 50000, High: 50100, Low: 49900, Close: 50000, Volume: 100, QuoteVolume: 5000000,
		}
		lo := 99.0
		closePx := 100.0
		if i == 6 {
			// Parent 15m bar clearly breaches SL=95 (Low=90).
			lo = 90.0
			closePx = 92.0
		}
		mainCandles[i] = data.HistoricalCandle{
			OpenTime: op, CloseTime: cl, Symbol: "TESTUSDT",
			Open: 100.0, High: 101.0, Low: lo, Close: closePx, Volume: 1000, QuoteVolume: 100000,
		}
	}

	// Provide ONLY 1 of 15 1m candles inside bar 6 (with Low=99, hiding Low=90).
	partial1m := []data.HistoricalCandle{
		{
			OpenTime:  mainCandles[6].OpenTime,
			CloseTime: mainCandles[6].OpenTime.Add(time.Minute),
			Symbol:    "TESTUSDT",
			Open:      100.0,
			High:      100.5,
			Low:       99.0,
			Close:     100.0,
			Volume:    100,
		},
	}

	sim := simbroker.NewSimBroker(simbroker.SimBrokerConfig{
		InitialEquityUSDT: decimal.NewFromFloat(1000),
		MaxSlots:          3,
		EntryOrderType:    "MARKET",
		MakerFeeRate:      decimal.NewFromFloat(0.0002),
		TakerFeeRate:      decimal.NewFromFloat(0.0005),
	})
	filter := model.ExchangeFilter{
		TickSize:    decimal.NewFromFloat(0.01),
		StepSize:    decimal.NewFromFloat(1.0),
		MinNotional: decimal.NewFromFloat(5.0),
	}
	sim.SetExchangeFilter("TESTUSDT", filter)
	_, err := sim.SubmitLimitEntry(model.OrderIntent{
		ClientOrderID: "LONG_FALLBACK_SL",
		Symbol:        "TESTUSDT",
		Side:          model.SideLong,
		LimitPrice:    decimal.NewFromFloat(100.0),
		Qty:           decimal.NewFromFloat(2.0),
		SLPrice:       decimal.NewFromFloat(95.0),
		TPPrice:       decimal.NewFromFloat(120.0),
		CreatedAt:     mainCandles[3].CloseTime,
	})
	if err != nil {
		t.Fatalf("SubmitLimitEntry failed: %v", err)
	}

	eng := NewReplayEngine(ReplayConfig{
		WarmupBars:    2,
		BenchmarkSym:  "BTCUSDT",
		ExecCandleMap: map[string][]data.HistoricalCandle{"TESTUSDT": partial1m},
	}, strategy.EvaluatorConfig{
		CandleDuration:      15 * time.Minute,
		MaxDailyDrawdownPct: -0.03,
	}, sim, map[string][]data.HistoricalCandle{
		"BTCUSDT":  btcCandles,
		"TESTUSDT": mainCandles,
	}, map[string]model.ExchangeFilter{
		"TESTUSDT": filter,
	})

	if err := eng.Run(context.Background()); err != nil {
		t.Fatalf("replay failed: %v", err)
	}
	if eng.Stats.SubBarFallbackCount == 0 {
		t.Fatalf("expected SubBarFallbackCount > 0 on incomplete 1m window, got %+v", eng.Stats)
	}
	if len(sim.ClosedTrades) != 1 || sim.ClosedTrades[0].ExitReason != "STOP_LOSS" {
		t.Fatalf("expected parent 15m bar fallback to trigger STOP_LOSS at 95, got trades=%+v", sim.ClosedTrades)
	}
}

func TestReplayEngine_OnCandidateEventHookCapturesRejections(t *testing.T) {
	t0 := time.Date(2026, 6, 1, 0, 0, 0, 0, time.UTC)
	step := 15 * time.Minute
	totalBars := 250 * 8 // 250 2h bars
	btc := make([]data.HistoricalCandle, totalBars)
	alt := make([]data.HistoricalCandle, totalBars)
	for i := 0; i < totalBars; i++ {
		op := t0.Add(time.Duration(i) * step)
		cl := op.Add(step)
		btc[i] = data.HistoricalCandle{
			OpenTime: op, CloseTime: cl, Symbol: "BTCUSDT",
			Open: 50000, High: 50100, Low: 49900, Close: 50000, Volume: 100, QuoteVolume: 5_000_000,
		}
		px := 100.0 + float64(i%4)*0.3
		alt[i] = data.HistoricalCandle{
			OpenTime: op, CloseTime: cl, Symbol: "ALTUSDT",
			Open: px, High: px + 0.4, Low: px - 0.4, Close: px, Volume: 100_000, QuoteVolume: 20_000_000,
		}
	}

	sim := simbroker.NewSimBroker(simbroker.SimBrokerConfig{
		InitialEquityUSDT: decimal.NewFromFloat(200),
		MaxSlots:          6,
		EntryOrderType:    "MARKET",
		MakerFeeRate:      decimal.NewFromFloat(0.0002),
		TakerFeeRate:      decimal.NewFromFloat(0.0005),
	})
	filter := model.ExchangeFilter{
		TickSize: decimal.NewFromFloat(0.01), StepSize: decimal.NewFromFloat(0.01),
		MinQty: decimal.NewFromFloat(0.01), MinNotional: decimal.NewFromFloat(5.0),
		OnboardDate: t0.AddDate(-1, 0, 0),
	}
	sim.SetExchangeFilter("ALTUSDT", filter)

	var events []CandidateEvent
	eng := NewReplayEngine(ReplayConfig{
		WarmupBars:       200,
		BenchmarkSym:     "BTCUSDT",
		ListingTimes:     map[string]time.Time{"ALTUSDT": filter.OnboardDate},
		OnCandidateEvent: func(ev CandidateEvent) { events = append(events, ev) },
	}, strategy.EvaluatorConfig{
		CandleDuration:    15 * time.Minute,
		MaxSlots:          6,
		MinListingAgeDays: 180,
		SLV3: strategy.DuoSleeveConfig{
			Enabled:          true,
			MinVolume24hUSDT: 25_000_000,
			MinER20:          0.99,
			EMAFast:          12,
			EMASlow:          36,
			EMATrend:         200,
			RiskScale:        1.0,
		},
	}, sim, map[string][]data.HistoricalCandle{
		"BTCUSDT": btc,
		"ALTUSDT": alt,
	}, map[string]model.ExchangeFilter{
		"ALTUSDT": filter,
	})

	if err := eng.Run(context.Background()); err != nil {
		t.Fatalf("replay run failed: %v", err)
	}
	if len(events) == 0 {
		t.Fatalf("expected OnCandidateEvent to receive STRATEGY events")
	}
	foundLowER := false
	for _, ev := range events {
		if ev.Stage == "STRATEGY" && ev.Reason == "SLV3_LOW_ER20" {
			foundLowER = true
			if ev.Close <= 0 || ev.BarOpenUTC.IsZero() || ev.BarCloseUTC.IsZero() {
				t.Fatalf("expected populated Close/BarOpenUTC/BarCloseUTC, got %+v", ev)
			}
			break
		}
	}
	if !foundLowER {
		t.Fatalf("expected SLV3_LOW_ER20 CandidateEvent, got first event=%+v", events[0])
	}
}

func TestReplayEngine_OnCandidateEventPreservesSLV5SLATRMultiplierOverride(t *testing.T) {
	t0 := time.Date(2026, 6, 1, 0, 0, 0, 0, time.UTC)
	step := 15 * time.Minute
	totalBars := 250 * 16 // 250 4h bars = 1000 1h bars = 4000 15m bars
	btc := make([]data.HistoricalCandle, totalBars)
	alt := make([]data.HistoricalCandle, totalBars)
	for i := 0; i < totalBars; i++ {
		op := t0.Add(time.Duration(i) * step)
		cl := op.Add(step)
		btcPx := 60000.0 - float64(i)*0.5
		btc[i] = data.HistoricalCandle{
			OpenTime: op, CloseTime: cl, Symbol: "BTCUSDT",
			Open: btcPx, High: btcPx + 50, Low: btcPx - 50, Close: btcPx, Volume: 100, QuoteVolume: 5_000_000,
		}
		hr := i / 4
		px := 350.0 - float64(hr)*0.22
		openPx := px + 0.25
		hi := px + 0.65
		lo := px - 0.65
		qVol := 500_000.0 // 2.0M per 1h bar -> 48M 24h
		switch hr {
		case 996, 997, 998:
			base := 350.0 - 995.0*0.22
			px = base + 0.30*float64(hr-995)
			openPx = px - 0.10
			hi = base + 2.80 // high wick relative to ~1.3 ATR yields SLATRMultiplierOverride > 1.3
			lo = px - 0.30
			qVol = 550_000.0
		case 999:
			base := 350.0 - 995.0*0.22
			openPx = base + 0.40
			px = base - 1.20
			hi = openPx + 0.20
			lo = px - 0.30
			qVol = 1_250_000.0 // 5.0M per 1h bar -> strong RVOL20
		}
		alt[i] = data.HistoricalCandle{
			OpenTime: op, CloseTime: cl, Symbol: "ALTUSDT",
			Open: openPx, High: hi, Low: lo, Close: px, Volume: qVol / px, QuoteVolume: qVol,
		}
	}

	sim := simbroker.NewSimBroker(simbroker.SimBrokerConfig{
		InitialEquityUSDT: decimal.NewFromFloat(200),
		MaxSlots:          6,
		EntryOrderType:    "MARKET",
		MakerFeeRate:      decimal.NewFromFloat(0.0002),
		TakerFeeRate:      decimal.NewFromFloat(0.0005),
	})
	filter := model.ExchangeFilter{
		TickSize: decimal.NewFromFloat(0.001), StepSize: decimal.NewFromFloat(0.01),
		MinQty: decimal.NewFromFloat(0.01), MinNotional: decimal.NewFromFloat(5.0),
		OnboardDate: t0.AddDate(-1, 0, 0),
	}
	sim.SetExchangeFilter("ALTUSDT", filter)

	var slv5Events []CandidateEvent
	var lastReasons []string
	eng := NewReplayEngine(ReplayConfig{
		WarmupBars:   3960,
		BenchmarkSym: "BTCUSDT",
		ListingTimes: map[string]time.Time{"ALTUSDT": filter.OnboardDate},
		OnCandidateEvent: func(ev CandidateEvent) {
			if ev.StrategyID == strategy.StrategyIDSLV5Pullback1hShort {
				if ev.Stage != "STRATEGY" {
					slv5Events = append(slv5Events, ev)
				} else {
					lastReasons = append(lastReasons, ev.Reason)
				}
			}
		},
	}, strategy.EvaluatorConfig{
		CandleDuration:    15 * time.Minute,
		MaxSlots:          6,
		MinListingAgeDays: 180,
		SLV5: strategy.DuoSleeveConfig{
			Enabled:             true,
			MinVolume24hUSDT:    20_000_000,
			MinER20:             0.22,
			EMAFast:             20,
			EMASlow:             50,
			EMATrend:            200,
			SLATRMultiplier:     1.3,
			MinSLDistancePct:    decimal.NewFromFloat(0.008),
			MaxSLDistancePct:    0.08,
			MinRVOL20:           1.1,
			CooldownMinutes:     720,
			EntryOrderType:      "MARKET",
			StandbyMaxBaseSlots: 1,
			StandbyMaxOwnSlots:  1,
			MinShortFundingRate: -0.99,
		},
		Sizing: strategy.SizingConfig{
			RiskPerTradePct:                decimal.NewFromFloat(0.01),
			MaxSlotMarginFraction:          decimal.NewFromFloat(0.30),
			AvailableBalanceBufferFraction: decimal.NewFromFloat(0.90),
			AccountLeverage:                5.0,
		},
	}, sim, map[string][]data.HistoricalCandle{
		"BTCUSDT": btc,
		"ALTUSDT": alt,
	}, map[string]model.ExchangeFilter{
		"ALTUSDT": filter,
	})

	if err := eng.Run(context.Background()); err != nil {
		t.Fatalf("replay run failed: %v", err)
	}
	if len(slv5Events) == 0 {
		t.Fatalf("expected at least 1 post-strategy SLV5 CandidateEvent (reasons=%v)", lastReasons)
	}
	foundOverride := false
	for _, ev := range slv5Events {
		if ev.Candidate.SLATRMultiplierOverride > 1.3 {
			foundOverride = true
			if ev.Candidate.StrategyID != strategy.StrategyIDSLV5Pullback1hShort || ev.Candidate.Close != ev.Close {
				t.Fatalf("expected full DuoCandidate preserved, got %+v", ev)
			}
			break
		}
	}
	if !foundOverride {
		t.Fatalf("expected SLV5 SLATRMultiplierOverride > 1.3 in CandidateEvent, got %+v", slv5Events[0].Candidate)
	}
}

func TestReplay_CrossSymbolOpenSnapshotNoLookAhead(t *testing.T) {
	d := decimal.NewFromInt
	for _, existingClose := range []float64{100, 98, 93} {
		for _, incoming := range []string{"ADAUSDT", "ETHUSDT"} {
			t0 := time.Date(2025, 1, 1, 10, 0, 0, 0, time.UTC)
			t1 := t0.Add(15 * time.Minute)
			sb := simbroker.NewSimBroker(simbroker.SimBrokerConfig{
				InitialEquityUSDT:     d(200),
				MaxSlots:              3,
				AccountLeverage:       5,
				MaxDailyDrawdownPct:   -0.03,
				TakerFeeSet:           true,
				SlippageSet:           true,
				EquityModeCompounding: true,
			})
			mkCandle := func(sym string, start time.Time, closePx float64) data.HistoricalCandle {
				return data.HistoricalCandle{
					Symbol:    sym,
					OpenTime:  start,
					CloseTime: start.Add(15*time.Minute - time.Millisecond),
					Open:      100,
					High:      100,
					Low:       closePx,
					Close:     closePx,
				}
			}
			submit := func(sym string, when time.Time) {
				ok, err := sb.SubmitLimitEntry(model.OrderIntent{
					ClientOrderID:  sym,
					Symbol:         sym,
					Side:           model.SideLong,
					StrategyID:     strategy.StrategyIDSLV2CTA4hLong,
					EntryOrderType: "MARKET",
					Qty:            decimal.NewFromFloat(0.2),
					SLPrice:        d(92),
					CreatedAt:      when,
				})
				if !ok || err != nil {
					t.Fatalf("SubmitLimitEntry(%s): ok=%v err=%v", sym, ok, err)
				}
			}

			submit("DOGEUSDT", t0)
			sb.ProcessCandle(mkCandle("DOGEUSDT", t0, 100), 0)
			sb.RealizedEquityUSDT = d(195) // already down $5 (-2.5%) since UTC day open
			submit(incoming, t1)

			candles := map[string][]data.HistoricalCandle{
				"DOGEUSDT": {mkCandle("DOGEUSDT", t1, existingClose)},
				incoming:   {mkCandle(incoming, t1, 100)},
			}
			eng := NewReplayEngine(ReplayConfig{SettleOpenPositionsAtEnd: true}, strategy.EvaluatorConfig{}, sb, candles, nil)
			if err := eng.Run(context.Background()); err != nil {
				t.Fatalf("eng.Run: %v", err)
			}

			var eq decimal.Decimal
			for _, tr := range sb.ClosedTrades {
				if tr.Symbol == incoming {
					eq = tr.EntrySizingEquityUSDT
					if !tr.EntryTime.Equal(t1) {
						t.Fatalf("unexpected entry time %v", tr.EntryTime)
					}
				}
			}
			if !eq.Equal(d(195)) {
				t.Fatalf("existingClose=%.0f incoming=%s: want bar-open EntrySizingEquityUSDT=195, got %s (breaker=%v)",
					existingClose, incoming, eq, sb.CircuitBreakerTripped)
			}
		}
	}
}

func TestReplay_SymbolRenamingInvariance(t *testing.T) {
	type runSummary struct {
		mktSizingEq decimal.Decimal
		limSizingEq decimal.Decimal
		finalRealEq decimal.Decimal
		breaker     bool
		totalNet    decimal.Decimal
		tradeCount  int
	}

	runWithNames := func(openSym, mktSym, limSym string) runSummary {
		t0 := time.Date(2025, 2, 1, 7, 45, 0, 0, time.UTC)
		t1 := time.Date(2025, 2, 1, 8, 0, 0, 0, time.UTC) // 08:00 UTC triggers funding settlement
		sb := simbroker.NewSimBroker(simbroker.SimBrokerConfig{
			InitialEquityUSDT:     decimal.NewFromInt(200),
			MaxSlots:              6,
			AccountLeverage:       5,
			MaxDailyDrawdownPct:   -0.03,
			MakerFeeRate:          decimal.NewFromFloat(0.0002),
			TakerFeeRate:          decimal.NewFromFloat(0.0005),
			SlippageRate:          decimal.Zero,
			MakerFeeSet:           true,
			TakerFeeSet:           true,
			SlippageSet:           true,
			EquityModeCompounding: true,
			CandleDuration:        15 * time.Minute,
		})

		openInitCandle := data.HistoricalCandle{
			Symbol: openSym, OpenTime: t0, CloseTime: t0.Add(15*time.Minute - time.Millisecond),
			Open: 100, High: 100, Low: 100, Close: 100, QuoteVolume: 1_000_000,
		}
		if ok, err := sb.SubmitLimitEntry(model.OrderIntent{
			ClientOrderID: "OPEN_1", Symbol: openSym, Side: model.SideLong,
			StrategyID: strategy.StrategyIDSLV2CTA4hLong, EntryOrderType: "MARKET",
			Qty: decimal.NewFromFloat(0.25), SLPrice: decimal.NewFromInt(92), CreatedAt: t0,
		}); !ok || err != nil {
			t.Fatalf("submit open: ok=%v err=%v", ok, err)
		}
		sb.ProcessCandle(openInitCandle, 0)
		sb.RealizedEquityUSDT = decimal.NewFromInt(195)

		if ok, err := sb.SubmitLimitEntry(model.OrderIntent{
			ClientOrderID: "MKT_1", Symbol: mktSym, Side: model.SideLong,
			StrategyID: strategy.StrategyIDSLV6H8TrendLong, EntryOrderType: "MARKET",
			Qty: decimal.NewFromFloat(0.2), SLPrice: decimal.NewFromInt(92), CreatedAt: t1,
		}); !ok || err != nil {
			t.Fatalf("submit mkt: ok=%v err=%v", ok, err)
		}
		if ok, err := sb.SubmitLimitEntry(model.OrderIntent{
			ClientOrderID: "LIM_1", Symbol: limSym, Side: model.SideLong,
			StrategyID: strategy.StrategyIDSLV2CTA4hLong, EntryOrderType: "LIMIT",
			LimitPrice: decimal.NewFromInt(99), LimitTTL: time.Hour,
			Qty: decimal.NewFromFloat(0.2), SLPrice: decimal.NewFromInt(92), CreatedAt: t1,
		}); !ok || err != nil {
			t.Fatalf("submit lim: ok=%v err=%v", ok, err)
		}

		fm := data.NewFundingManager("")
		fm.SetRatesForTesting(openSym, []data.HistoricalFundingRate{{
			FundingTime: t1, FundingRate: 0.001, IntervalHours: 8,
		}})

		candles := map[string][]data.HistoricalCandle{
			openSym: {{
				Symbol: openSym, OpenTime: t1, CloseTime: t1.Add(15*time.Minute - time.Millisecond),
				Open: 100, High: 100, Low: 91, Close: 92, QuoteVolume: 1_000_000,
			}},
			mktSym: {{
				Symbol: mktSym, OpenTime: t1, CloseTime: t1.Add(15*time.Minute - time.Millisecond),
				Open: 100, High: 101, Low: 99, Close: 100.5, QuoteVolume: 1_000_000,
			}},
			limSym: {{
				Symbol: limSym, OpenTime: t1, CloseTime: t1.Add(15*time.Minute - time.Millisecond),
				Open: 100, High: 100.5, Low: 98, Close: 100, QuoteVolume: 5_000_000,
			}},
		}
		eng := NewReplayEngine(ReplayConfig{
			FundingMgr:               fm,
			SettleOpenPositionsAtEnd: true,
		}, strategy.EvaluatorConfig{CandleDuration: 15 * time.Minute}, sb, candles, nil)
		if err := eng.Run(context.Background()); err != nil {
			t.Fatalf("eng.Run: %v", err)
		}

		out := runSummary{
			finalRealEq: sb.RealizedEquityUSDT,
			breaker:     sb.CircuitBreakerTripped,
			tradeCount:  len(sb.ClosedTrades),
		}
		for _, tr := range sb.ClosedTrades {
			out.totalNet = out.totalNet.Add(tr.NetPnL)
			if tr.Symbol == mktSym {
				out.mktSizingEq = tr.EntrySizingEquityUSDT
			} else if tr.Symbol == limSym {
				out.limSizingEq = tr.EntrySizingEquityUSDT
			}
		}
		return out
	}

	r1 := runWithNames("AAAUSDT", "MMMUSDT", "ZZZUSDT")
	r2 := runWithNames("ZZZUSDT", "MMMUSDT", "AAAUSDT")

	if !r1.mktSizingEq.Equal(r2.mktSizingEq) ||
		!r1.limSizingEq.Equal(r2.limSizingEq) ||
		!r1.finalRealEq.Equal(r2.finalRealEq) ||
		!r1.totalNet.Equal(r2.totalNet) ||
		r1.breaker != r2.breaker ||
		r1.tradeCount != r2.tradeCount {
		t.Fatalf("replay must be invariant under symbol renaming:\nr1=%+v\nr2=%+v", r1, r2)
	}
	if r1.mktSizingEq.IsZero() || r1.limSizingEq.IsZero() {
		t.Fatalf("expected both MARKET and LIMIT fills to execute at bar-open equity, got r1=%+v", r1)
	}
}
