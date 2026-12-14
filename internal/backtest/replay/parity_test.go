package replay

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/shopspring/decimal"
	"trml/internal/analytics"
	"trml/internal/backtest/data"
	"trml/internal/backtest/metrics"
	"trml/internal/backtest/simbroker"
	"trml/internal/config"
	"trml/internal/exchange"
	"trml/internal/model"
	"trml/internal/strategy"
)

func TestReplayEngine_BaseAcceptedInCycleRejectsSameCycleSLV5(t *testing.T) {
	t0 := time.Date(2026, 2, 1, 0, 0, 0, 0, time.UTC)
	total4h := 240
	total15m := total4h * 16

	sbBars := make([]data.HistoricalCandle, total15m)
	btcBars := make([]data.HistoricalCandle, total15m)
	px := 200.0
	for i := 0; i < total15m; i++ {
		openT := t0.Add(time.Duration(i) * 15 * time.Minute)
		closeT := openT.Add(15*time.Minute - time.Millisecond)
		hrIdx := i / 4
		subIdx := i % 4
		stepPx := px - float64(i)*0.02
		qv := 2_500_000.0
		hi := stepPx + 0.35
		lo := stepPx - 0.35
		c := stepPx
		// Place bounces & breakdown on hrIdx % 12 == 11 so close lands on exact 4h boundaries ((12k+12) % 4 == 0).
		if hrIdx >= 220 && hrIdx%12 >= 8 && hrIdx%12 <= 10 {
			c = stepPx + 0.9
			hi = stepPx + 1.4
			lo = stepPx - 0.1
		} else if hrIdx >= 220 && hrIdx%12 == 11 {
			if subIdx == 3 {
				c = stepPx - 1.2
				lo = c - 0.3
				qv = 6_000_000.0
			}
		}
		sbBars[i] = data.HistoricalCandle{
			Symbol: "SBCOINUSDT", OpenTime: openT, CloseTime: closeT,
			Open: stepPx, High: hi, Low: lo, Close: c, Volume: 1000, QuoteVolume: qv,
		}
		btcBars[i] = data.HistoricalCandle{
			Symbol: "BTCUSDT", OpenTime: openT, CloseTime: closeT,
			Open: 60000.0, High: 60100.0, Low: 59900.0, Close: 60000.0, Volume: 1000, QuoteVolume: 50_000_000.0,
		}
	}

	appCfg, _ := config.LoadConfigFile("")
	evalSolo := strategy.FromAppConfig(*appCfg)
	evalSolo.Sizing.RiskPerTradePct = decimal.NewFromFloat(0.01)
	evalSolo.SLV2.Enabled = false
	evalSolo.SLV3.Enabled = false
	evalSolo.SLV4.Enabled = false
	evalSolo.SLV5.Enabled = true
	evalSolo.SLV5.StandbyMaxOwnSlots = 1
	evalSolo.SLV5.StandbyMaxBaseSlots = 1
	evalSolo.SLV5.StandbyMinIdle = 18 * time.Hour
	evalSolo.SLV5.EntryOrderType = "MARKET"

	f := model.ExchangeFilter{
		TickSize: decimal.NewFromFloat(0.01), StepSize: decimal.NewFromFloat(0.01),
		MinQty: decimal.NewFromFloat(0.01), MinNotional: decimal.NewFromFloat(5.0),
	}
	mature := t0.AddDate(-1, 0, 0)
	simSolo := simbroker.NewSimBroker(simbroker.SimBrokerConfig{
		InitialEquityUSDT:    decimal.NewFromFloat(1000.0),
		CandleDuration:       15 * time.Minute,
		MaxSlots:             6,
		AccountLeverage:      5.0,
		MaxDailyDrawdownPct:  -0.05,
		StrategyExitProfiles: strategy.BuildDuoExitProfiles(appCfg),
	})
	engSolo := NewReplayEngine(ReplayConfig{
		WarmupBars:               210 * 16,
		SettleOpenPositionsAtEnd: true,
		ListingTimes:             map[string]time.Time{"SBCOINUSDT": mature},
	}, evalSolo, simSolo, map[string][]data.HistoricalCandle{
		"BTCUSDT": btcBars, "SBCOINUSDT": sbBars,
	}, map[string]model.ExchangeFilter{
		"BTCUSDT": f, "SBCOINUSDT": f,
	})
	if err := engSolo.Run(context.Background()); err != nil {
		t.Fatalf("solo SLV5 replay failed: %v", err)
	}
	if len(simSolo.ClosedTrades) == 0 {
		t.Fatalf("expected solo SLV5 to fire at least once; rejects=%+v", engSolo.RejectReasons)
	}

	// Verify SignalTime lands on a 4h boundary (SignalTime - t0 is a multiple of 4h).
	slv5Sig := simSolo.ClosedTrades[0].SignalTime
	slv5CloseBar4h := int(slv5Sig.Sub(t0)/(4*time.Hour)) - 1
	slv4TriggerEnd := slv5Sig.Add(30 * time.Minute)

	// Probe BASEUSDT solo first to discover the exact 4h bar index offset where SLV2 MARKET triggers.
	makeBaseSeries := func(downStart, breakStart int) []data.HistoricalCandle {
		return make15mFor4hHistSeries("BASEUSDT", t0, total4h, func(b int) float64 {
			switch {
			case b < downStart:
				return 100.0 + float64(b)*0.15
			case b < breakStart:
				return 100.0 + float64(downStart)*0.15 - float64(b-(downStart-1))*0.35
			default:
				return 100.0 + float64(downStart)*0.15 - float64(breakStart-downStart)*0.35 + float64(b-breakStart+1)*4.0
			}
		})
	}
	evalBaseOnly := evalSolo
	evalBaseOnly.SLV2.Enabled = true
	evalBaseOnly.SLV2.TopN = 0
	evalBaseOnly.SLV2.MinVolume24hUSDT = 0
	evalBaseOnly.SLV2.MinER20 = 0
	evalBaseOnly.SLV2.EntryOrderType = "MARKET"
	evalBaseOnly.SLV5.Enabled = false

	simProbe := simbroker.NewSimBroker(simbroker.SimBrokerConfig{
		InitialEquityUSDT:    decimal.NewFromFloat(1000.0),
		CandleDuration:       15 * time.Minute,
		MaxSlots:             6,
		AccountLeverage:      5.0,
		MaxDailyDrawdownPct:  -0.05,
		StrategyExitProfiles: strategy.BuildDuoExitProfiles(appCfg),
	})
	engProbe := NewReplayEngine(ReplayConfig{
		WarmupBars:               195 * 16,
		SettleOpenPositionsAtEnd: true,
		ListingTimes:             map[string]time.Time{"BASEUSDT": mature},
	}, evalBaseOnly, simProbe, map[string][]data.HistoricalCandle{
		"BTCUSDT": btcBars, "BASEUSDT": makeBaseSeries(180, 215),
	}, map[string]model.ExchangeFilter{
		"BTCUSDT": f, "BASEUSDT": f,
	})
	if err := engProbe.Run(context.Background()); err != nil || len(simProbe.ClosedTrades) == 0 {
		t.Fatalf("expected solo SLV2 trigger; err=%v trades=%d rejects=%+v", err, len(simProbe.ClosedTrades), engProbe.RejectReasons)
	}
	probeBar := int(simProbe.ClosedTrades[0].SignalTime.Sub(t0)/(4*time.Hour)) - 1
	shift := slv5CloseBar4h - probeBar
	baseBars := makeBaseSeries(180+shift, 215+shift)

	trimTo := func(src []data.HistoricalCandle, end time.Time) []data.HistoricalCandle {
		out := make([]data.HistoricalCandle, 0, len(src))
		for _, c := range src {
			if !c.OpenTime.After(end) {
				out = append(out, c)
			}
		}
		return out
	}

	evalBoth := evalSolo
	evalBoth.SLV2.Enabled = true
	evalBoth.SLV2.TopN = 0
	evalBoth.SLV2.MinVolume24hUSDT = 0
	evalBoth.SLV2.MinER20 = 0
	evalBoth.SLV2.EntryOrderType = "MARKET"
	evalBoth.MaxEntriesPerCycle = 3 // Must NOT block via MaxEntriesPerCycle, ONLY via baseAcceptedInCycle!

	simBoth := simbroker.NewSimBroker(simbroker.SimBrokerConfig{
		InitialEquityUSDT:    decimal.NewFromFloat(1000.0),
		CandleDuration:       15 * time.Minute,
		MaxSlots:             6,
		AccountLeverage:      5.0,
		MaxDailyDrawdownPct:  -0.05,
		StrategyExitProfiles: strategy.BuildDuoExitProfiles(appCfg),
	})
	engBoth := NewReplayEngine(ReplayConfig{
		WarmupBars:               210 * 16,
		SettleOpenPositionsAtEnd: true,
		ListingTimes:             map[string]time.Time{"SBCOINUSDT": mature, "BASEUSDT": mature},
	}, evalBoth, simBoth, map[string][]data.HistoricalCandle{
		"BTCUSDT":    trimTo(btcBars, slv4TriggerEnd),
		"SBCOINUSDT": trimTo(sbBars, slv4TriggerEnd),
		"BASEUSDT":   trimTo(baseBars, slv4TriggerEnd),
	}, map[string]model.ExchangeFilter{
		"BTCUSDT": f, "SBCOINUSDT": f, "BASEUSDT": f,
	})
	if err := engBoth.Run(context.Background()); err != nil {
		t.Fatalf("combined base+SLV5 replay failed: %v", err)
	}

	if engBoth.DetailedRejectReasons["ENTRY_SUBMITTED:SLV2"] == 0 {
		t.Fatalf("expected SLV2 MARKET entry submitted in combined cycle (slv5Sig=%v, shift=%d); detailed=%+v rejects=%+v",
			slv5Sig, shift, engBoth.DetailedRejectReasons, engBoth.RejectReasons)
	}
	if engBoth.DetailedRejectReasons["STANDBY_IDLE_WINDOW_NOT_MET:SLV5"] == 0 {
		t.Fatalf("expected baseAcceptedInCycle to reject same-cycle SLV5 with STANDBY_IDLE_WINDOW_NOT_MET; detailed=%+v rejects=%+v",
			engBoth.DetailedRejectReasons, engBoth.RejectReasons)
	}
}

func TestReplayEngine_LiveStrategyDifferentialParity(t *testing.T) {
	t0 := time.Date(2026, 3, 1, 0, 0, 0, 0, time.UTC)
	total4h := 250
	btcBars := make15mFor4hHistSeries("BTCUSDT", t0, total4h, func(b int) float64 {
		return 60000.0 + float64(b)*30.0
	})
	altBars := make15mFor4hHistSeries("SOLUSDT", t0, total4h, func(b int) float64 {
		switch {
		case b < 205:
			return 100.0 + float64(b)*0.15
		case b < 238:
			return 100.0 + 205*0.15 - float64(b-205)*0.25
		default:
			return 100.0 + 205*0.15 - 33*0.25 + float64(b-237)*3.5
		}
	})

	appCfg, _ := config.LoadConfigFile("")
	evalCfg := strategy.FromAppConfig(*appCfg)
	evalCfg.Sizing.RiskPerTradePct = decimal.NewFromFloat(0.015)
	evalCfg.SLV2.Enabled = false
	evalCfg.SLV3.Enabled = false
	evalCfg.SLV4.Enabled = true
	evalCfg.SLV4.TopN = 0
	evalCfg.SLV4.MinVolume24hUSDT = 0
	evalCfg.SLV4.MinRVOL20 = 0
	evalCfg.SLV4.MaxLongFundingRate = -0.0001
	evalCfg.SLV5.Enabled = false

	fm := data.NewFundingManager("")
	var fRates []data.HistoricalFundingRate
	for h := 0; h < total4h*4; h += 8 {
		fRates = append(fRates, data.HistoricalFundingRate{
			FundingTime:   t0.Add(time.Duration(h) * time.Hour),
			FundingRate:   -0.0003,
			IntervalHours: 8,
		})
	}
	fm.SetRatesForTesting("SOLUSDT", fRates)

	f := model.ExchangeFilter{
		TickSize: decimal.NewFromFloat(0.01), StepSize: decimal.NewFromFloat(0.01),
		MinQty: decimal.NewFromFloat(0.01), MinNotional: decimal.NewFromFloat(5.0),
	}
	mature := t0.AddDate(-1, 0, 0)
	sim := simbroker.NewSimBroker(simbroker.SimBrokerConfig{
		InitialEquityUSDT:    decimal.NewFromFloat(500.0),
		CandleDuration:       15 * time.Minute,
		MaxSlots:             6,
		AccountLeverage:      5.0,
		StrategyExitProfiles: strategy.BuildDuoExitProfiles(appCfg),
	})
	eng := NewReplayEngine(ReplayConfig{
		WarmupBars:               210 * 16,
		SettleOpenPositionsAtEnd: true,
		FundingMgr:               fm,
		ListingTimes:             map[string]time.Time{"SOLUSDT": mature},
	}, evalCfg, sim, map[string][]data.HistoricalCandle{
		"BTCUSDT": btcBars, "SOLUSDT": altBars,
	}, map[string]model.ExchangeFilter{
		"BTCUSDT": f, "SOLUSDT": f,
	})
	if err := eng.Run(context.Background()); err != nil {
		t.Fatalf("replay parity run failed: %v", err)
	}
	if len(sim.ClosedTrades) == 0 {
		t.Fatalf("expected SLV4 trade with negative settled funding, rejects=%+v", eng.RejectReasons)
	}

	firstTrade := sim.ClosedTrades[0]
	sigBar4hEnd := firstTrade.SignalTime
	var cList15m []model.Candle
	for _, c := range altBars {
		if !c.CloseTime.After(sigBar4hEnd.Add(time.Millisecond)) {
			cList15m = append(cList15m, c.ToModelCandle())
		}
	}
	var sym4h, btc4h []model.Candle
	for _, c := range resampleHistToModel4h(altBars) {
		if !c.CloseTime.After(sigBar4hEnd.Add(time.Millisecond)) {
			sym4h = append(sym4h, c)
		}
	}
	for _, c := range resampleHistToModel4h(btcBars) {
		if !c.CloseTime.After(sigBar4hEnd.Add(time.Millisecond)) {
			btc4h = append(btc4h, c)
		}
	}
	regime, regimeValid := strategy.ClassifyBTC4hRegime(btc4h)
	last15mOpen := cList15m[len(cList15m)-1].OpenTime
	fr, ivH, _ := fm.GetFundingRateStrictWithInterval("SOLUSDT", last15mOpen, 10*time.Hour)
	snap, okSnap := BuildSymbolSnapshot("SOLUSDT", last15mOpen, cList15m, f, lastExitInfo{}, 0, fr, evalCfg)
	if !okSnap {
		t.Fatalf("BuildSymbolSnapshot returned false")
	}
	snap.FundingIntervalHours = ivH
	cand := strategy.EvaluateSLV4Carry4hLongCandidate(snap, sym4h, regime, regimeValid, mature, false, false, evalCfg)
	if !cand.Approved {
		t.Fatalf("expected direct live SLV4 evaluator approval at %v, got reject=%s (%s)", firstTrade.SignalTime, cand.Reason, cand.SubReason)
	}
	intent, okIntent, bReason, _ := strategy.BuildDuoOrderIntentDetailed(cand, snap, decimal.NewFromFloat(500.0), decimal.NewFromFloat(500.0), evalCfg)
	if !okIntent {
		t.Fatalf("expected BuildDuoOrderIntentDetailed OK, got %s", bReason)
	}
	if !intent.SLPrice.Equal(firstTrade.SLPrice) || !intent.Qty.Equal(firstTrade.InitialQty) {
		t.Fatalf("differential mismatch SL/Qty: live=(%s,%s) replay=(%s,%s)",
			intent.SLPrice, intent.Qty, firstTrade.SLPrice, firstTrade.InitialQty)
	}
	wantKey := metrics.StableTradeKey("SOLUSDT", "LONG", cand.StrategyID, firstTrade.SignalTime, firstTrade.EntryTime)
	if firstTrade.TradeKey != wantKey {
		t.Fatalf("TradeKey mismatch: got %q, want %q", firstTrade.TradeKey, wantKey)
	}
}

func resampleHistToModel4h(bars []data.HistoricalCandle) []model.Candle {
	m := make([]model.Candle, len(bars))
	for i, c := range bars {
		m[i] = c.ToModelCandle()
	}
	return strategy.ResampleCompleted4HourlyStrict(m, 15*time.Minute)
}

func TestSLV4FundingCutoffParity_ALLOUSDT_Dec9(t *testing.T) {
	// Exact Dec 9 2026 16:00:00 UTC (23:00 WIB) ALLOUSDT scenario:
	// Replay evaluates raw candle close simTime = 15:59:59.999 UTC, so 16:00:00.002 (-0.023553%)
	// must NOT leak into the 12:00..16:00 UTC bar; both replay and bot must read 12:00:00 (+0.0050%).
	barEndUTC := time.Date(2026, 12, 9, 16, 0, 0, 0, time.UTC)
	simTime := barEndUTC.Add(-time.Millisecond)
	t08 := time.Date(2026, 12, 9, 8, 0, 0, 0, time.UTC)
	t12 := time.Date(2026, 12, 9, 12, 0, 0, 0, time.UTC)
	t16Jitter := time.Date(2026, 12, 9, 16, 0, 0, 2_000_000, time.UTC)

	fm := data.NewFundingManager("")
	fm.SetRatesForTesting("ALLOUSDT", []data.HistoricalFundingRate{
		{FundingTime: t08, FundingRate: 0.000050, IntervalHours: 4},
		{FundingTime: t12, FundingRate: 0.000050, IntervalHours: 4},
		{FundingTime: t16Jitter, FundingRate: -0.00023553, IntervalHours: 4},
	})
	replayFR, replayIV, replayOK := fm.GetFundingRateStrictWithInterval("ALLOUSDT", simTime, 10*time.Hour)
	if !replayOK || replayFR != 0.000050 || replayIV != 4.0 {
		t.Fatalf("unexpected replay funding: fr=%v iv=%v ok=%v", replayFR, replayIV, replayOK)
	}

	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = fmt.Fprintf(w, `[
			{"symbol":"ALLOUSDT","fundingTime":%d,"fundingRate":"0.00005000"},
			{"symbol":"ALLOUSDT","fundingTime":%d,"fundingRate":"0.00005000"},
			{"symbol":"ALLOUSDT","fundingTime":%d,"fundingRate":"-0.00023553"}
		]`, t08.UnixMilli(), t12.UnixMilli(), t16Jitter.UnixMilli())
	}))
	defer ts.Close()

	botRec, botOK, botErr := exchange.NewClient(ts.URL, "KEY", "SECRET").FetchLatestSettledFundingRate(context.Background(), "ALLOUSDT", barEndUTC)
	if botErr != nil || !botOK {
		t.Fatalf("bot FetchLatestSettledFundingRate failed: ok=%v err=%v", botOK, botErr)
	}
	if botRec.FundingRate != replayFR || botRec.IntervalHours != replayIV {
		t.Fatalf("cutoff parity mismatch: replay=(fr=%v iv=%v) bot=(fr=%v iv=%v)", replayFR, replayIV, botRec.FundingRate, botRec.IntervalHours)
	}

	// Verify both feed values yield the identical SLV4 rejection decision.
	tStart := barEndUTC.Add(-220 * 4 * time.Hour)
	btcHist := make15mFor4hHistSeries("BTCUSDT", tStart, 220, func(b int) float64 {
		return 60000.0 + float64(b)*30.0
	})
	alloHist := make15mFor4hHistSeries("ALLOUSDT", tStart, 220, func(b int) float64 {
		if b < 219 {
			return 100.0 + float64(b)*0.1
		}
		return 130.0
	})
	allo4h := resampleHistToModel4h(alloHist)
	btc4h := resampleHistToModel4h(btcHist)
	regime, regimeValid := strategy.ClassifyBTC4hRegime(btc4h)
	appCfg, _ := config.LoadConfigFile("")
	evalCfg := strategy.FromAppConfig(*appCfg)
	evalCfg.SLV4.Enabled = true
	evalCfg.SLV4.MinVolume24hUSDT = 0
	evalCfg.SLV4.MinRVOL20 = 0
	evalCfg.SLV4.MaxLongFundingRate = -0.0001
	f := model.ExchangeFilter{TickSize: decimal.NewFromFloat(0.0001), StepSize: decimal.NewFromFloat(0.1), MinQty: decimal.NewFromFloat(0.1), MinNotional: decimal.NewFromFloat(5)}
	mature := barEndUTC.AddDate(-1, 0, 0)

	makeSnap := func(fr, iv float64) model.MarketSnapshot {
		return model.MarketSnapshot{
			Symbol: "ALLOUSDT", Filter: f, Now: barEndUTC,
			BestBid: 129.98, BestAsk: 130.02, BookUpdatedAt: barEndUTC,
			MarkPrice: 130.0, MarkPriceUpdatedAt: barEndUTC,
			FundingRate: fr, FundingIntervalHours: iv, FundingUpdatedAt: barEndUTC,
		}
	}
	candReplay := strategy.EvaluateSLV4Carry4hLongCandidate(makeSnap(replayFR, replayIV), allo4h, regime, regimeValid, mature, false, false, evalCfg)
	candBot := strategy.EvaluateSLV4Carry4hLongCandidate(makeSnap(botRec.FundingRate, botRec.IntervalHours), allo4h, regime, regimeValid, mature, false, false, evalCfg)
	if candReplay.Approved || candBot.Approved || candReplay.Reason != "SLV4_FUNDING_NOT_NEGATIVE_ENOUGH" || candBot.Reason != candReplay.Reason {
		t.Fatalf("expected matching SLV4_FUNDING_NOT_NEGATIVE_ENOUGH rejection, got replay=%+v bot=%+v", candReplay, candBot)
	}
}

func TestReplayEngine_PortfolioGateAndUnconstrainedCharacterization(t *testing.T) {
	t0 := time.Date(2026, 4, 1, 0, 0, 0, 0, time.UTC)
	total2h := 520
	makeBear := func(sym string, startPx float64) []data.HistoricalCandle {
		return make15mFor2hHistSeries(sym, t0, total2h, 500_000, func(b int) float64 {
			switch {
			case b < 450:
				return startPx - float64(b)*0.12
			case b < 495:
				return startPx - 450*0.12 + float64(b-450)*0.25
			default:
				return startPx - 450*0.12 + 45*0.25 - float64(b-494)*1.8
			}
		})
	}
	btcBars := make15mFor2hHistSeries("BTCUSDT", t0, total2h, 50_000_000, func(b int) float64 { return 60000.0 })
	coinA := makeBear("AAAUSDT", 200.0)
	coinB := makeBear("BBBUSDT", 200.0)

	f := model.ExchangeFilter{TickSize: decimal.NewFromFloat(0.01), StepSize: decimal.NewFromFloat(0.01), MinQty: decimal.NewFromFloat(0.01), MinNotional: decimal.NewFromFloat(5)}
	mature := t0.AddDate(-1, 0, 0)
	appCfg, _ := config.LoadConfigFile("")
	evalCfg := strategy.FromAppConfig(*appCfg)
	evalCfg.Sizing.RiskPerTradePct = decimal.NewFromFloat(0.015)
	evalCfg.MaxEntriesPerCycle = 2
	evalCfg.SLV2.Enabled = false
	evalCfg.SLV4.Enabled = false
	evalCfg.SLV5.Enabled = false
	evalCfg.SLV3.Enabled = true
	evalCfg.SLV3.TopN = 0
	evalCfg.SLV3.MinVolume24hUSDT = 0
	evalCfg.SLV3.MinER20 = 0.25
	evalCfg.SLV3.MaxOwnSlots = 1
	evalCfg.SLV3.EntryOrderType = "MARKET"

	runCase := func(unconstrained bool) ([]CandidateEvent, int) {
		var events []CandidateEvent
		sim := simbroker.NewSimBroker(simbroker.SimBrokerConfig{
			InitialEquityUSDT:    decimal.NewFromFloat(500.0),
			CandleDuration:       15 * time.Minute,
			MaxSlots:             6,
			AccountLeverage:      8.0,
			EntryOrderType:       "MARKET",
			StrategyExitProfiles: strategy.BuildDuoExitProfiles(appCfg),
		})
		eng := NewReplayEngine(ReplayConfig{
			WarmupBars:               210 * 16,
			SettleOpenPositionsAtEnd: true,
			UnconstrainedMode:        unconstrained,
			ListingTimes:             map[string]time.Time{"AAAUSDT": mature, "BBBUSDT": mature},
			OnCandidateEvent:         func(ev CandidateEvent) { events = append(events, ev) },
		}, evalCfg, sim, map[string][]data.HistoricalCandle{
			"BTCUSDT": btcBars, "AAAUSDT": coinA, "BBBUSDT": coinB,
		}, map[string]model.ExchangeFilter{
			"BTCUSDT": f, "AAAUSDT": f, "BBBUSDT": f,
		})
		if err := eng.Run(context.Background()); err != nil {
			t.Fatalf("ReplayEngine.Run(unconstrained=%v): %v", unconstrained, err)
		}
		return events, len(sim.ClosedTrades)
	}

	conEvents, conTrades := runCase(false)
	uncEvents, uncTrades := runCase(true)

	sawOwnSlotReject := false
	for _, ev := range conEvents {
		if ev.Stage == "PORTFOLIO" && ev.Reason == "SLEEVE_MAX_OWN_SLOTS_REACHED" {
			sawOwnSlotReject = true
		}
	}
	if !sawOwnSlotReject || conTrades == 0 {
		t.Fatalf("expected SLEEVE_MAX_OWN_SLOTS_REACHED in constrained run, saw=%v trades=%d", sawOwnSlotReject, conTrades)
	}
	for _, ev := range uncEvents {
		if ev.Stage == "PORTFOLIO" {
			t.Fatalf("expected UnconstrainedMode=true to bypass PORTFOLIO gate, got %+v", ev)
		}
	}
	if uncTrades <= conTrades {
		t.Fatalf("expected UnconstrainedMode=true to take more trades (%d <= %d)", uncTrades, conTrades)
	}
}

func TestReplayEngine_SLV6EntryTrailingAndDonch10ExitParity(t *testing.T) {
	// 65 daily BTC bars (~2080 4h? Use 1h sub-bars: 1560 1h bars = 65 days)
	t0 := time.Date(2026, 3, 1, 0, 0, 0, 0, time.UTC)
	totalDays := 62
	total1h := totalDays * 24

	btcBars := make([]data.HistoricalCandle, total1h)
	xrpBars := make([]data.HistoricalCandle, total1h)
	ethBars := make([]data.HistoricalCandle, total1h)

	for i := 0; i < total1h; i++ {
		op := t0.Add(time.Duration(i) * time.Hour)
		cl := op.Add(time.Hour - time.Millisecond)
		h8Idx := i / 8
		subH8 := i % 8

		btcPx := 60000.0 + float64(i)*8.0
		btcBars[i] = data.HistoricalCandle{
			Symbol: "BTCUSDT", OpenTime: op, CloseTime: cl,
			Open: btcPx - 5, High: btcPx + 20, Low: btcPx - 20, Close: btcPx,
			Volume: 100, QuoteVolume: 50_000_000,
		}

		// XRP trends steadily up until h8Idx=164, breaks out on h8Idx=165 (entry), pushes up 166..174 with Low >= 111.5
		// so trailing SL tightens (~108.x), then on h8Idx=176 closes gently at 111.0 (Low 110.8 > SL, Close < Donch10Low 111.5).
		xrpPx := 100.0 + float64(h8Idx)*0.05 + float64(subH8)*0.002
		hiOff, loOff := 0.15, 0.15
		if h8Idx == 165 {
			xrpPx = 111.0
		} else if h8Idx >= 166 && h8Idx <= 175 {
			hiOff, loOff = 0.4, 0.4
			xrpPx = 111.7 + float64(h8Idx-166)*0.12
		} else if h8Idx >= 176 {
			hiOff, loOff = 0.15, 0.15
			xrpPx = 111.0
		}
		xrpBars[i] = data.HistoricalCandle{
			Symbol: "XRPUSDT", OpenTime: op, CloseTime: cl,
			Open: xrpPx - 0.05, High: xrpPx + hiOff, Low: xrpPx - loOff, Close: xrpPx,
			Volume: 1000, QuoteVolume: 2_000_000,
		}
		ethBars[i] = xrpBars[i]
		ethBars[i].Symbol = "ETHUSDT"
		ethBars[i].QuoteVolume = 20_000_000
	}

	appCfg, err := config.LoadConfigFile("")
	if err != nil {
		t.Fatalf("LoadConfigFile: %v", err)
	}
	appCfg.CandleDuration = time.Hour
	appCfg.Duo.SLV2.Enabled = false
	appCfg.Duo.SLV3.Enabled = false
	appCfg.Duo.SLV4.Enabled = false
	appCfg.Duo.SLV5.Enabled = false
	appCfg.Duo.SLV6.Enabled = true
	appCfg.Duo.SLV6.MinVolume24hUSDT = 25_000_000

	evalCfg := strategy.FromAppConfig(*appCfg)
	evalCfg.Sizing.RiskPerTradePct = decimal.NewFromFloat(0.01)

	sim := simbroker.NewSimBroker(simbroker.SimBrokerConfig{
		InitialEquityUSDT:    decimal.NewFromFloat(500.0),
		CandleDuration:       time.Hour,
		MaxSlots:             6,
		AccountLeverage:      5.0,
		EntryOrderType:       "MARKET",
		SlippageRate:         decimal.NewFromFloat(0.0002),
		TakerFeeRate:         decimal.NewFromFloat(0.0005),
		StrategyExitProfiles: strategy.BuildDuoExitProfiles(appCfg),
	})

	mature := t0.AddDate(-1, 0, 0)
	fXRP := model.ExchangeFilter{
		TickSize: decimal.NewFromFloat(0.01), StepSize: decimal.NewFromFloat(0.1),
		MinQty: decimal.NewFromFloat(0.1), MinNotional: decimal.NewFromFloat(5.0), OnboardDate: mature,
	}
	fETH := fXRP
	fETH.MinNotional = decimal.NewFromFloat(20.0)
	fBTC := fXRP

	eng := NewReplayEngine(ReplayConfig{
		WarmupBars:               54 * 24,
		SettleOpenPositionsAtEnd: true,
		ListingTimes:             map[string]time.Time{"XRPUSDT": mature, "ETHUSDT": mature},
	}, evalCfg, sim, map[string][]data.HistoricalCandle{
		"BTCUSDT": btcBars, "XRPUSDT": xrpBars, "ETHUSDT": ethBars,
	}, map[string]model.ExchangeFilter{
		"BTCUSDT": fBTC, "XRPUSDT": fXRP, "ETHUSDT": fETH,
	})

	if err := eng.Run(context.Background()); err != nil {
		t.Fatalf("ReplayEngine.Run failed: %v", err)
	}

	var xrpTrades []simbroker.SimTradeRecord
	for _, tr := range sim.ClosedTrades {
		if tr.Symbol == "ETHUSDT" {
			t.Fatalf("expected ETHUSDT ($20 minNotional) excluded from SLV6, got trade %+v", tr)
		}
		if tr.Symbol == "XRPUSDT" && tr.StrategyID == strategy.StrategyIDSLV6H8TrendLong {
			xrpTrades = append(xrpTrades, tr)
		}
	}
	if len(xrpTrades) == 0 {
		t.Fatalf("expected at least 1 SLV6 XRPUSDT trade, got closed=%+v rejects=%+v", sim.ClosedTrades, eng.RejectReasons)
	}
	if eng.DetailedRejectReasons["SLV6_TRAIL_UPDATED"] == 0 {
		t.Fatalf("expected SLV6_TRAIL_UPDATED during uptrend, got details=%+v", eng.DetailedRejectReasons)
	}
	if eng.DetailedRejectReasons["SLV6_EXIT_SCHED:H8_DONCH10_EXIT"] == 0 {
		t.Fatalf("expected H8_DONCH10_EXIT schedule on reversal, got details=%+v trades=%+v", eng.DetailedRejectReasons, xrpTrades)
	}
}

func TestReplayEngine_PassiveTelemetryParity(t *testing.T) {
	t0 := time.Date(2026, 2, 1, 0, 0, 0, 0, time.UTC)
	total1h := 185 * 8
	btcBars := make([]data.HistoricalCandle, total1h)
	xrpBars := make([]data.HistoricalCandle, total1h)
	for i := 0; i < total1h; i++ {
		op := t0.Add(time.Duration(i) * time.Hour)
		cl := op.Add(time.Hour - time.Millisecond)
		h8Idx := i / 8
		subH8 := i % 8

		btcPx := 60000.0 + float64(i)*8.0
		btcBars[i] = data.HistoricalCandle{
			Symbol: "BTCUSDT", OpenTime: op, CloseTime: cl,
			Open: btcPx - 5, High: btcPx + 20, Low: btcPx - 20, Close: btcPx,
			Volume: 100, QuoteVolume: 50_000_000,
		}
		xrpPx := 100.0 + float64(h8Idx)*0.05 + float64(subH8)*0.002
		hiOff, loOff := 0.15, 0.15
		if h8Idx == 165 {
			xrpPx = 111.0
		} else if h8Idx >= 166 && h8Idx <= 175 {
			hiOff, loOff = 0.4, 0.4
			xrpPx = 111.7 + float64(h8Idx-166)*0.12
		} else if h8Idx >= 176 {
			hiOff, loOff = 0.15, 0.15
			xrpPx = 111.0
		}
		xrpBars[i] = data.HistoricalCandle{
			Symbol: "XRPUSDT", OpenTime: op, CloseTime: cl,
			Open: xrpPx - 0.05, High: xrpPx + hiOff, Low: xrpPx - loOff, Close: xrpPx,
			Volume: 1000, QuoteVolume: 2_000_000,
		}
	}

	appCfg, err := config.LoadConfigFile("")
	if err != nil {
		t.Fatalf("LoadConfigFile: %v", err)
	}
	appCfg.CandleDuration = time.Hour
	appCfg.Duo.SLV2.Enabled = false
	appCfg.Duo.SLV3.Enabled = false
	appCfg.Duo.SLV4.Enabled = false
	appCfg.Duo.SLV5.Enabled = false
	appCfg.Duo.SLV6.Enabled = true
	appCfg.Duo.SLV6.MinVolume24hUSDT = 25_000_000

	evalCfg := strategy.FromAppConfig(*appCfg)
	evalCfg.Sizing.RiskPerTradePct = decimal.NewFromFloat(0.01)
	mature := t0.AddDate(-1, 0, 0)
	flt := model.ExchangeFilter{
		TickSize: decimal.NewFromFloat(0.01), StepSize: decimal.NewFromFloat(0.1),
		MinQty: decimal.NewFromFloat(0.1), MinNotional: decimal.NewFromFloat(5.0), OnboardDate: mature,
	}

	runOnce := func(withTelemetry bool) (*simbroker.SimBroker, *analytics.Collector, *ReplayEngine) {
		sim := simbroker.NewSimBroker(simbroker.SimBrokerConfig{
			InitialEquityUSDT:    decimal.NewFromFloat(500.0),
			CandleDuration:       time.Hour,
			MaxSlots:             6,
			AccountLeverage:      5.0,
			EntryOrderType:       "MARKET",
			SlippageRate:         decimal.NewFromFloat(0.0002),
			TakerFeeRate:         decimal.NewFromFloat(0.0005),
			StrategyExitProfiles: strategy.BuildDuoExitProfiles(appCfg),
		})
		rc := ReplayConfig{
			WarmupBars:               54 * 24,
			SettleOpenPositionsAtEnd: true,
			ListingTimes:             map[string]time.Time{"XRPUSDT": mature},
		}
		var col *analytics.Collector
		if withTelemetry {
			col = analytics.NewCollector()
			rc.OnBarState = func(barCloseUTC time.Time, eq float64, openSlots int, usedMargin float64) {
				col.RecordBarState(barCloseUTC, time.Hour, eq, openSlots, 6, usedMargin)
			}
			rc.OnCycleStart = func(barCloseUTC time.Time, approvedCount int, freeSlots int) {
				col.RecordCycleCompetition(barCloseUTC, approvedCount, freeSlots)
			}
			rc.OnCandidateEvent = func(ev CandidateEvent) {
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
		eng := NewReplayEngine(rc, evalCfg, sim, map[string][]data.HistoricalCandle{
			"BTCUSDT": btcBars, "XRPUSDT": xrpBars,
		}, map[string]model.ExchangeFilter{
			"BTCUSDT": flt, "XRPUSDT": flt,
		})
		if err := eng.Run(context.Background()); err != nil {
			t.Fatalf("ReplayEngine.Run(telemetry=%v): %v", withTelemetry, err)
		}
		return sim, col, eng
	}

	simPlain, _, engPlain := runOnce(false)
	simTel, col, engTel := runOnce(true)

	if len(simPlain.ClosedTrades) != len(simTel.ClosedTrades) || len(simTel.ClosedTrades) == 0 {
		t.Fatalf("trade count mismatch: plain=%d telemetry=%d", len(simPlain.ClosedTrades), len(simTel.ClosedTrades))
	}
	for i := range simPlain.ClosedTrades {
		if !simPlain.ClosedTrades[i].NetPnL.Equal(simTel.ClosedTrades[i].NetPnL) {
			t.Fatalf("trade[%d] NetPnL mismatch: plain=%s telemetry=%s", i, simPlain.ClosedTrades[i].NetPnL, simTel.ClosedTrades[i].NetPnL)
		}
	}
	if engPlain.SignalsApproved != engTel.SignalsApproved || engPlain.SignalsRejected != engTel.SignalsRejected {
		t.Fatalf("signal counters mismatch: plain=(%d,%d) telemetry=(%d,%d)",
			engPlain.SignalsApproved, engPlain.SignalsRejected, engTel.SignalsApproved, engTel.SignalsRejected)
	}

	rep := col.Finalize(simTel.ClosedTrades, map[string][]data.HistoricalCandle{"BTCUSDT": btcBars, "XRPUSDT": xrpBars})
	if rep.Efficiency.TotalBars == 0 || rep.Efficiency.TotalEvalCycles == 0 || len(rep.Decisions) == 0 || len(rep.TradeMarkouts) == 0 {
		t.Fatalf("expected populated passive telemetry report, got bars=%d cycles=%d decisions=%d markouts=%d",
			rep.Efficiency.TotalBars, rep.Efficiency.TotalEvalCycles, len(rep.Decisions), len(rep.TradeMarkouts))
	}
}
