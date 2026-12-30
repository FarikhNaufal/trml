package validation

import (
	"context"
	"math"
	"testing"
	"time"

	"github.com/shopspring/decimal"
	"trml/internal/backtest/data"
	"trml/internal/backtest/replay"
	"trml/internal/backtest/simbroker"
	"trml/internal/model"
	"trml/internal/strategy"
)

func buildSyntheticValidationCandles(numBars int) map[string][]data.HistoricalCandle {
	start := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	mk := func(sym string, base, drift float64) []data.HistoricalCandle {
		out := make([]data.HistoricalCandle, numBars)
		px := base
		for i := 0; i < numBars; i++ {
			open := px
			wave := math.Sin(float64(i)/12.0) * base * 0.002
			closeP := open*(1.0+drift) + wave
			if closeP <= 0.01 {
				closeP = 0.01
			}
			hi := math.Max(open, closeP) * 1.003
			lo := math.Min(open, closeP) * 0.997
			qVol := 500000.0
			tbq := qVol * 0.55
			ot := start.Add(time.Duration(i) * 15 * time.Minute)
			out[i] = data.HistoricalCandle{
				Symbol:              sym,
				OpenTime:            ot,
				CloseTime:           ot.Add(15*time.Minute - time.Millisecond),
				Open:                open,
				High:                hi,
				Low:                 lo,
				Close:               closeP,
				Volume:              qVol / closeP,
				QuoteVolume:         qVol,
				TradeCount:          100,
				TakerBuyBaseVolume:  tbq / closeP,
				TakerBuyQuoteVolume: tbq,
				BarDeltaUSDT:        2*tbq - qVol,
			}
			px = closeP
		}
		return out
	}
	return map[string][]data.HistoricalCandle{
		"BTCUSDT": mk("BTCUSDT", 50000, 0.0002),
		"ETHUSDT": mk("ETHUSDT", 3000, 0.0003),
		"SOLUSDT": mk("SOLUSDT", 120, 0.0004),
	}
}

func TestPerturbCandleMapInvariantsAndDeterminism(t *testing.T) {
	src := buildSyntheticValidationCandles(400)
	origBTC0 := src["BTCUSDT"][0]
	origSOL0 := src["SOLUSDT"][0]

	p1, drop1 := PerturbCandleMap(src, "BTCUSDT", 20.0, 0.02, 12345)
	p2, drop2 := PerturbCandleMap(src, "BTCUSDT", 20.0, 0.02, 12345)

	if drop1 != drop2 {
		t.Fatalf("expected deterministic drop count: %d vs %d", drop1, drop2)
	}
	if drop1 == 0 {
		t.Fatalf("expected some non-benchmark bars dropped at prob=0.02 across 800 bars")
	}
	if len(p1["BTCUSDT"]) != len(src["BTCUSDT"]) {
		t.Fatalf("benchmark symbol must never drop bars: got %d want %d", len(p1["BTCUSDT"]), len(src["BTCUSDT"]))
	}
	if src["BTCUSDT"][0] != origBTC0 || src["SOLUSDT"][0] != origSOL0 {
		t.Fatalf("PerturbCandleMap mutated source candles")
	}

	refNow := time.Date(2027, 1, 1, 0, 0, 0, 0, time.UTC)
	for sym, bars := range p1 {
		valid := data.FilterClosedCandles(bars, refNow)
		if len(valid) != len(bars) {
			t.Fatalf("symbol %s had %d invalid candles after perturbation", sym, len(bars)-len(valid))
		}
		bars2 := p2[sym]
		if len(bars) != len(bars2) {
			t.Fatalf("symbol %s length mismatch across same seed", sym)
		}
		for i := range bars {
			if bars[i] != bars2[i] {
				t.Fatalf("symbol %s bar %d differs across same seed", sym, i)
			}
			if bars[i].TakerBuyQuoteVolume < 0 || bars[i].TakerBuyQuoteVolume > bars[i].QuoteVolume {
				t.Fatalf("symbol %s bar %d violates TakerBuyQuoteVolume bounds", sym, i)
			}
			wantDelta := 2.0*bars[i].TakerBuyQuoteVolume - bars[i].QuoteVolume
			if math.Abs(bars[i].BarDeltaUSDT-wantDelta) > 1e-6 {
				t.Fatalf("symbol %s bar %d BarDeltaUSDT mismatch", sym, i)
			}
		}
	}
}

func TestRunTortureTestDeterminismAndCancel(t *testing.T) {
	candles := buildSyntheticValidationCandles(120)
	filters := map[string]model.ExchangeFilter{
		"BTCUSDT": {TickSize: decimal.NewFromFloat(0.1), StepSize: decimal.NewFromFloat(0.001), MinNotional: decimal.NewFromFloat(5)},
		"ETHUSDT": {TickSize: decimal.NewFromFloat(0.01), StepSize: decimal.NewFromFloat(0.01), MinNotional: decimal.NewFromFloat(5)},
		"SOLUSDT": {TickSize: decimal.NewFromFloat(0.01), StepSize: decimal.NewFromFloat(0.1), MinNotional: decimal.NewFromFloat(5)},
	}
	baseCfg := TortureConfig{
		BaseReplayCfg: replay.ReplayConfig{WarmupBars: 10, BenchmarkSym: "BTCUSDT", SettleOpenPositionsAtEnd: true},
		EvalCfg:       strategy.EvaluatorConfig{CandleDuration: 15 * time.Minute, MaxSlots: 4, MaxDailyDrawdownPct: -0.03},
		BaseBrokerCfg: simbroker.SimBrokerConfig{
			InitialEquityUSDT: decimal.NewFromFloat(200),
			MaxSlots:          4,
			CandleDuration:    15 * time.Minute,
		},
		CandleMap:       candles,
		Filters:         filters,
		BenchmarkSym:    "BTCUSDT",
		Iterations:      4,
		Seed:            99,
		Workers:         1,
		PriceJitterBps:  15,
		BarDropProb:     0.01,
		ExtraLatencyBps: 5,
		TestDelayBar2:   true,
	}

	r1, err := RunTortureTest(context.Background(), baseCfg)
	if err != nil {
		t.Fatalf("RunTortureTest w=1 failed: %v", err)
	}
	baseCfg.Workers = 4
	r4, err := RunTortureTest(context.Background(), baseCfg)
	if err != nil {
		t.Fatalf("RunTortureTest w=4 failed: %v", err)
	}
	if len(r1.Runs) != len(r4.Runs) {
		t.Fatalf("run count mismatch: %d vs %d", len(r1.Runs), len(r4.Runs))
	}
	for i := range r1.Runs {
		if r1.Runs[i] != r4.Runs[i] {
			t.Fatalf("iter %d mismatch between w=1 (%+v) and w=4 (%+v)", i, r1.Runs[i], r4.Runs[i])
		}
	}
	if r1.DelayBar2Summary == nil {
		t.Fatalf("expected DelayBar2Summary to be populated")
	}

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := RunTortureTest(ctx, baseCfg); err == nil {
		t.Fatalf("expected cancelled context error")
	}
}

func TestClassifyTortureVerdict(t *testing.T) {
	cases := []struct {
		name                             string
		baseNet, baseSR, surv, medSR, p1 float64
		want                             string
	}{
		{"negative_base", -10, -0.5, 90, 1.0, 5, "BASELINE_NEGATIVE"},
		{"robust", 100, 1.2, 85, 0.9, 10, "ROBUST"},
		{"fragile_p10_neg", 100, 1.2, 85, 0.9, -2, "FRAGILE"},
		{"fragile_mid_surv", 100, 1.2, 60, 0.9, 1, "FRAGILE"},
		{"collapsed", 100, 1.2, 30, 0.2, -20, "COLLAPSED"},
	}
	for _, tc := range cases {
		if got := classifyTortureVerdict(tc.baseNet, tc.baseSR, tc.surv, tc.medSR, tc.p1); got != tc.want {
			t.Errorf("%s: got %s want %s", tc.name, got, tc.want)
		}
	}
}

func TestStreamingPerturbMatchesPerturbCandleMap(t *testing.T) {
	candles := buildSyntheticValidationCandles(200)
	filters := map[string]model.ExchangeFilter{
		"BTCUSDT": {TickSize: decimal.NewFromFloat(0.1), StepSize: decimal.NewFromFloat(0.001), MinNotional: decimal.NewFromFloat(5)},
		"ETHUSDT": {TickSize: decimal.NewFromFloat(0.01), StepSize: decimal.NewFromFloat(0.01), MinNotional: decimal.NewFromFloat(5)},
		"SOLUSDT": {TickSize: decimal.NewFromFloat(0.01), StepSize: decimal.NewFromFloat(0.1), MinNotional: decimal.NewFromFloat(5)},
	}
	evalCfg := strategy.EvaluatorConfig{CandleDuration: 15 * time.Minute, MaxSlots: 4, MaxDailyDrawdownPct: -0.03}
	brokerCfg := simbroker.SimBrokerConfig{
		InitialEquityUSDT: decimal.NewFromFloat(200),
		MaxSlots:          4,
		CandleDuration:    15 * time.Minute,
	}
	baseReplay := replay.ReplayConfig{WarmupBars: 10, BenchmarkSym: "BTCUSDT", SettleOpenPositionsAtEnd: true}

	matCandles, matDropped := PerturbCandleMap(candles, "BTCUSDT", 20.0, 0.02, 777)
	sumMat, _, err := runSingleReplaySummaryWithStats(context.Background(), baseReplay, evalCfg, brokerCfg, matCandles, filters, "BTCUSDT")
	if err != nil {
		t.Fatalf("materialized replay failed: %v", err)
	}

	streamReplay := baseReplay
	streamReplay.Perturb = &replay.CandlePerturbConfig{
		Seed:           777,
		PriceJitterBps: 20.0,
		BarDropProb:    0.02,
		BenchmarkSym:   "BTCUSDT",
	}
	sumStream, streamStats, err := runSingleReplaySummaryWithStats(context.Background(), streamReplay, evalCfg, brokerCfg, candles, filters, "BTCUSDT")
	if err != nil {
		t.Fatalf("streaming replay failed: %v", err)
	}
	if int(streamStats.DroppedBars) != matDropped {
		t.Fatalf("dropped bars mismatch: streaming=%d materialized=%d", streamStats.DroppedBars, matDropped)
	}
	if sumStream.TotalNetPnL != sumMat.TotalNetPnL || sumStream.TotalTrades != sumMat.TotalTrades ||
		sumStream.SharpeRatio != sumMat.SharpeRatio || sumStream.MTMMaxDrawdownPct != sumMat.MTMMaxDrawdownPct {
		t.Fatalf("summary mismatch: stream=(net=%.6f tr=%d sr=%.6f dd=%.6f) mat=(net=%.6f tr=%d sr=%.6f dd=%.6f)",
			sumStream.TotalNetPnL, sumStream.TotalTrades, sumStream.SharpeRatio, sumStream.MTMMaxDrawdownPct,
			sumMat.TotalNetPnL, sumMat.TotalTrades, sumMat.SharpeRatio, sumMat.MTMMaxDrawdownPct)
	}
}
