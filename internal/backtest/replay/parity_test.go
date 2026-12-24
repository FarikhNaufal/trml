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
	appCfg.Duo.SLV6.Enabled = true
	appCfg.Duo.SLV6.MinVolume24hUSDT = 25_000_000

	evalCfg := strategy.FromAppConfig(*appCfg)
	evalCfg.Sizing.RiskPerTradePct = decimal.NewFromFloat(0.01)
	mature := t0.AddDate(-1, 0, 0)
	flt := model.ExchangeFilter{
		TickSize: decimal.NewFromFloat(0.01), StepSize: decimal.NewFromFloat(0.1),
		MinQty: decimal.NewFromFloat(0.1), MinNotional: decimal.NewFromFloat(5.0), OnboardDate: mature,
	}

	type localTelemetry struct {
		bars      int
		cycles    int
		decisions []CandidateEvent
	}
	runOnce := func(withTelemetry bool) (*simbroker.SimBroker, *localTelemetry, *ReplayEngine) {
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
		var col *localTelemetry
		if withTelemetry {
			col = &localTelemetry{}
			rc.OnBarState = func(barCloseUTC time.Time, eq float64, openSlots int, usedMargin float64) {
				col.bars++
			}
			rc.OnCycleStart = func(barCloseUTC time.Time, approvedCount int, freeSlots int) {
				col.cycles++
			}
			rc.OnCandidateEvent = func(ev CandidateEvent) {
				col.decisions = append(col.decisions, ev)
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

	if col.bars == 0 || col.cycles == 0 || len(col.decisions) == 0 {
		t.Fatalf("expected populated passive telemetry events, got bars=%d cycles=%d decisions=%d",
			col.bars, col.cycles, len(col.decisions))
	}
}
