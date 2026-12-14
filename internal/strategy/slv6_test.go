package strategy

import (
	"testing"
	"time"

	"github.com/shopspring/decimal"
	"trml/internal/config"
	"trml/internal/model"
)

func makeSLV6EvalConfig() EvaluatorConfig {
	cfg := makeDuoEvalConfig()
	cfg.MaxSlots = 6
	cfg.MaxDirectionalSlots = 5
	cfg.MaxEntriesPerCycle = 3
	cfg.SLV6 = config.DuoSleeveConfig{
		Enabled:             true,
		TopN:                40,
		MinVolume24hUSDT:    25_000_000,
		MaxMinNotionalUSDT:  10.0,
		MinER20:             0.25,
		EMAFast:             20,
		EMASlow:             50,
		EMATrend:            200,
		SLATRMultiplier:     2.0,
		MinSLDistancePct:    decimal.NewFromFloat(0.025),
		MaxSLDistancePct:    0.10,
		TrailingEnabled:     false,
		ChandelierTrailing:  false,
		TrailingDistanceATR: 3.0,
		MaxHoldingDuration:  504 * time.Hour,
		CooldownMinutes:     1440,
		EntryOrderType:      "MARKET",
		MaxLongFundingRate:  0.99,
		MinShortFundingRate: -0.99,
		HighLookback:        20,
		ExitLookback:        10,
		RiskScale:           0.50,
		MaxOwnSlots:         2,
		ReserveCoreSlots:    1,
	}
	return cfg
}

func make8hTrendBars(endUTC time.Time, count int, basePrice, step float64, volPer8h float64) []model.Candle {
	bars := make([]model.Candle, count)
	start := endUTC.Add(-time.Duration(count) * 8 * time.Hour)
	for i := 0; i < count; i++ {
		c := basePrice + float64(i)*step
		if c < 1.0 {
			c = 1.0
		}
		o := c - 0.1
		h := c + 0.5
		l := c - 0.5
		if o > h {
			h = o
		}
		if o < l {
			l = o
		}
		op := start.Add(time.Duration(i) * 8 * time.Hour)
		bars[i] = model.Candle{
			OpenTime:        op,
			CloseTime:       op.Add(8*time.Hour - time.Millisecond),
			Open:            o,
			High:            h,
			Low:             l,
			Close:           c,
			VolumeBase:      1000,
			QuoteVolumeUSDT: volPer8h,
		}
	}
	return bars
}

func make1dBars(evalCloseUTC time.Time, count int, basePrice, step float64) []model.Candle {
	lastDayOpen := evalCloseUTC.UTC().Truncate(24 * time.Hour).Add(-24 * time.Hour)
	start := lastDayOpen.Add(-time.Duration(count-1) * 24 * time.Hour)
	bars := make([]model.Candle, count)
	for i := 0; i < count; i++ {
		c := basePrice + float64(i)*step
		op := start.Add(time.Duration(i) * 24 * time.Hour)
		bars[i] = model.Candle{
			OpenTime:        op,
			CloseTime:       op.Add(24*time.Hour - time.Millisecond),
			Open:            c - 1.0,
			High:            c + 2.0,
			Low:             c - 2.0,
			Close:           c,
			VolumeBase:      1000,
			QuoteVolumeUSDT: 1_000_000_000,
		}
	}
	return bars
}

func TestSLV6_EntryGuardsAnd200Sizing(t *testing.T) {
	cfg := makeSLV6EvalConfig()
	evalClose := time.Date(2026, 6, 10, 16, 0, 0, 0, time.UTC)
	snap := makeReadySnap("XRPUSDT", evalClose, 100.0)
	snap.Filter = model.ExchangeFilter{
		TickSize:    decimal.NewFromFloat(0.01),
		StepSize:    decimal.NewFromFloat(0.1),
		MinQty:      decimal.NewFromFloat(0.1),
		MinNotional: decimal.NewFromFloat(5.0),
	}
	bars8h := make8hTrendBars(evalClose, 60, 50.0, 0.8, 12_000_000)
	// Ensure strong breakout on last bar above Donch20 high
	bars8h[len(bars8h)-1].Close += 2.0
	bars8h[len(bars8h)-1].High = bars8h[len(bars8h)-1].Close + 0.5
	listing := evalClose.Add(-365 * 24 * time.Hour)

	// 1. Happy path approval + $200 sizing
	cand := EvaluateSleeve(StrategyIDSLV6H8TrendLong, SleeveEvalInput{
		Snapshot:    snap,
		Candles8h:   bars8h,
		BTC1dBull:   true,
		BTC1dValid:  true,
		BTC1dEMA50:  65000,
		ListingTime: listing,
	}, cfg)
	if !cand.Approved || cand.Reason != "SIGNAL_APPROVED" || cand.Side != model.SideLong || cand.Score <= 0 {
		t.Fatalf("expected SLV6 approval, got %+v", cand)
	}
	intent, okIntent, reason, sub := BuildDuoOrderIntentDetailed(cand, snap, decimal.NewFromFloat(200.0), decimal.NewFromFloat(200.0), cfg)
	if !okIntent || reason != "SIGNAL_APPROVED" || intent.EntryOrderType != "MARKET" {
		t.Fatalf("expected $200 sizing approval, got ok=%v reason=%s sub=%s intent=%+v", okIntent, reason, sub, intent)
	}
	slDist, _ := intent.LimitPrice.Sub(intent.SLPrice).Div(intent.LimitPrice).Float64()
	if slDist < 0.024 || slDist > 0.101 {
		t.Fatalf("expected SL distance within [2.5%%, 10%%], got %.4f", slDist)
	}

	// 2. MinNotional > $10 (ETHUSDT $20) rejected deterministically
	ethSnap := snap
	ethSnap.Symbol = "ETHUSDT"
	ethSnap.Filter.MinNotional = decimal.NewFromFloat(20.0)
	if c := EvaluateSLV6H8TrendLongCandidate(ethSnap, bars8h, true, true, 65000, listing, false, false, cfg); c.Approved || c.Reason != "SLV6_MIN_NOTIONAL_EXCEEDED" {
		t.Fatalf("expected SLV6_MIN_NOTIONAL_EXCEEDED, got %+v", c)
	}

	// 3. BTC 1d below EMA50 or invalid rejected
	if c := EvaluateSLV6H8TrendLongCandidate(snap, bars8h, false, false, 0, listing, false, false, cfg); c.Approved || c.Reason != "BTC_1D_TREND_UNAVAILABLE" {
		t.Fatalf("expected BTC_1D_TREND_UNAVAILABLE, got %+v", c)
	}
	if c := EvaluateSLV6H8TrendLongCandidate(snap, bars8h, false, true, 70000, listing, false, false, cfg); c.Approved || c.Reason != "SLV6_BTC_1D_BELOW_EMA50" {
		t.Fatalf("expected SLV6_BTC_1D_BELOW_EMA50, got %+v", c)
	}

	// 4. Low 24h volume rejected (< $25M over 3x8h)
	lowVolBars := make8hTrendBars(evalClose, 60, 50.0, 0.8, 5_000_000)
	lowVolBars[len(lowVolBars)-1].Close += 2.0
	if c := EvaluateSLV6H8TrendLongCandidate(snap, lowVolBars, true, true, 65000, listing, false, false, cfg); c.Approved || c.Reason != "SLV6_LOW_24H_VOLUME" {
		t.Fatalf("expected SLV6_LOW_24H_VOLUME, got %+v", c)
	}

	// 5. Missing bar (gap) in last 20 8h bars rejected
	gapBars := append([]model.Candle(nil), bars8h[:len(bars8h)-5]...)
	gapBars = append(gapBars, bars8h[len(bars8h)-4:]...)
	if c := EvaluateSLV6H8TrendLongCandidate(snap, gapBars, true, true, 65000, listing, false, false, cfg); c.Approved || c.Reason != "INSUFFICIENT_8H_CONTIGUOUS_HISTORY" {
		t.Fatalf("expected INSUFFICIENT_8H_CONTIGUOUS_HISTORY, got %+v", c)
	}

	// 6. Low ER20 rejected (oscillating alternating closes)
	chopBars := make8hTrendBars(evalClose, 60, 100.0, 0.0, 12_000_000)
	for i := 35; i < len(chopBars)-1; i++ {
		if i%2 == 0 {
			chopBars[i].Close = 95
			chopBars[i].High = 96
			chopBars[i].Low = 94
		} else {
			chopBars[i].Close = 100
			chopBars[i].High = 101
			chopBars[i].Low = 99
		}
	}
	chopBars[len(chopBars)-1].Close = 102
	chopBars[len(chopBars)-1].High = 102.5
	if c := EvaluateSLV6H8TrendLongCandidate(snap, chopBars, true, true, 65000, listing, false, false, cfg); c.Approved || c.Reason != "SLV6_LOW_ER20" {
		t.Fatalf("expected SLV6_LOW_ER20, got %+v", c)
	}
}

func TestSLV6_Resampling1d8hAndPortfolioGatePriority(t *testing.T) {
	// 1. 4h -> 8h and 4h -> 1d causal aggregation
	day0 := time.Date(2026, 6, 1, 0, 0, 0, 0, time.UTC)
	var bars4h []model.Candle
	for d := 0; d < 52; d++ {
		for s := 0; s < 6; s++ {
			op := day0.Add(time.Duration(d)*24*time.Hour + time.Duration(s)*4*time.Hour)
			px := 100.0 + float64(d)*2.0 + float64(s)*0.1
			bars4h = append(bars4h, model.Candle{
				OpenTime:        op,
				CloseTime:       op.Add(4*time.Hour - time.Millisecond),
				Open:            px - 0.5,
				High:            px + 1.0,
				Low:             px - 1.0,
				Close:           px,
				VolumeBase:      10,
				QuoteVolumeUSDT: 1000,
			})
		}
	}
	var btc1d []model.Candle
	for d := 1; d <= 52; d++ {
		dc := day0.Add(time.Duration(d) * 24 * time.Hour)
		btc1d = MergeCompletedDailyFrom4h(btc1d, bars4h[:d*6], dc, SLV6BTC1dHistoryCap)
	}
	evalClose := day0.Add(52*24*time.Hour + 8*time.Hour)
	bull, valid, _, ema50 := ClassifyBTC1dBullTrend(btc1d, evalClose)
	if !valid || !bull || ema50 <= 0 {
		t.Fatalf("expected valid bull 1d BTC classification, got bull=%v valid=%v ema50=%.2f", bull, valid, ema50)
	}
	// Missing latest completed day must fail closed
	if _, v2, _, _ := ClassifyBTC1dBullTrend(btc1d[:len(btc1d)-1], evalClose); v2 {
		t.Fatalf("expected missing completed BTC daily bar to invalidate 1d regime")
	}

	var bars8h []model.Candle
	for k := 2; k <= 60; k += 2 {
		hc := day0.Add(time.Duration(k) * 4 * time.Hour)
		bars8h = MergeCompleted8HourlyFrom4h(bars8h, bars4h[:k], hc, SLV6HistoryCap)
	}
	if len(bars8h) != 30 {
		t.Fatalf("expected 30 merged 8h bars, got %d", len(bars8h))
	}

	// 2. Priority: base (SLV2/SLV3) < companion (SLV6) < standby (SLV5), tie-break Vol24 desc
	slv3 := DuoCandidate{Symbol: "SOLUSDT", Side: model.SideShort, StrategyID: StrategyIDSLV3Trend2hShort, Score: 1.0}
	slv6HighVol := DuoCandidate{Symbol: "XRPUSDT", Side: model.SideLong, StrategyID: StrategyIDSLV6H8TrendLong, Score: 0.2, Vol24hUSDT: 80_000_000}
	slv6LowVol := DuoCandidate{Symbol: "ADAUSDT", Side: model.SideLong, StrategyID: StrategyIDSLV6H8TrendLong, Score: 0.2, Vol24hUSDT: 40_000_000}
	slv5HighScore := DuoCandidate{Symbol: "DOGEUSDT", Side: model.SideShort, StrategyID: StrategyIDSLV5Pullback1hShort, Score: 99.0}

	if CompareDuoCandidates(slv3, slv6HighVol) >= 0 {
		t.Fatalf("expected CORE SLV3 to outrank companion SLV6")
	}
	if CompareDuoCandidates(slv6HighVol, slv5HighScore) >= 0 {
		t.Fatalf("expected companion SLV6 to outrank standby SLV5")
	}
	if CompareDuoCandidates(slv6HighVol, slv6LowVol) >= 0 {
		t.Fatalf("expected higher Vol24hUSDT tie-break for SLV6")
	}
	if IsMarketBaseEntry(StrategyIDSLV6H8TrendLong, "MARKET") {
		t.Fatalf("companion SLV6 must NOT count as base entry in IsMarketBaseEntry")
	}

	// 3. Portfolio Core Reserve & MaxOwnSlots
	cfg := makeSLV6EvalConfig()
	baseIn := PortfolioGateInput{Now: evalClose, ActiveSlots: 4, ActiveLongSlots: 2, HasActiveOwnSlots: true, ActiveOwnSlots: 1}
	if ok, r, _ := EvaluatePortfolioCandidateGate(slv6HighVol, baseIn, cfg); !ok {
		t.Fatalf("expected SLV6 allowed at 4/6 slots (1 slot reserved for CORE), got %s", r)
	}
	fullGlobal := baseIn
	fullGlobal.ActiveSlots = 5
	if ok, r, _ := EvaluatePortfolioCandidateGate(slv6HighVol, fullGlobal, cfg); ok || r != "COMPANION_CORE_GLOBAL_RESERVE" {
		t.Fatalf("expected COMPANION_CORE_GLOBAL_RESERVE at 5/6 slots, got ok=%v r=%s", ok, r)
	}
	fullLong := baseIn
	fullLong.ActiveLongSlots = 4
	if ok, r, _ := EvaluatePortfolioCandidateGate(slv6HighVol, fullLong, cfg); ok || r != "COMPANION_CORE_DIR_RESERVE" {
		t.Fatalf("expected COMPANION_CORE_DIR_RESERVE at 4/5 long slots, got ok=%v r=%s", ok, r)
	}
	ownFull := baseIn
	ownFull.ActiveOwnSlots = 2
	if ok, r, _ := EvaluatePortfolioCandidateGate(slv6HighVol, ownFull, cfg); ok || r != "SLEEVE_MAX_OWN_SLOTS_REACHED" {
		t.Fatalf("expected SLEEVE_MAX_OWN_SLOTS_REACHED at 2 own slots, got ok=%v r=%s", ok, r)
	}
}

func TestSLV6_BarManagementPriority(t *testing.T) {
	cfg := makeSLV6EvalConfig()
	evalClose := time.Date(2026, 6, 10, 16, 0, 0, 0, time.UTC)
	expectedOpen := evalClose.Add(-8 * time.Hour)

	// Trending 8h bars -> trailing SL update when Close stays above Donch10Low and EMA50
	bars := make8hTrendBars(evalClose, 60, 50.0, 0.8, 12_000_000)
	decTrail := EvaluateSLV6BarManagement(model.SideLong, 80.0, bars, expectedOpen, cfg.SLV6)
	if decTrail.Action != SLV6ActionTrailSL || decTrail.CandidateSL <= 80.0 || decTrail.CandidateSL >= bars[len(bars)-1].Close {
		t.Fatalf("expected monotonic SLV6 trail update above 80.0, got %+v", decTrail)
	}

	// Non-monotonic (currentSL already higher) -> ActionNone
	if decNone := EvaluateSLV6BarManagement(model.SideLong, decTrail.CandidateSL+1.0, bars, expectedOpen, cfg.SLV6); decNone.Action != SLV6ActionNone {
		t.Fatalf("expected ActionNone when currentSL already tighter, got %+v", decNone)
	}

	// EMA50 exit when below EMA50 but above Donch10 low (set Donch10 low artificially low)
	emaBars := make8hTrendBars(evalClose, 60, 100.0, 0.0, 12_000_000)
	for i := len(emaBars) - 11; i < len(emaBars)-1; i++ {
		emaBars[i].Low = 80.0
	}
	emaBars[len(emaBars)-1].Close = 95.0 // > Donch10 low (80) but < EMA50 (~100)
	decEMA := EvaluateSLV6BarManagement(model.SideLong, 70.0, emaBars, expectedOpen, cfg.SLV6)
	if decEMA.Action != SLV6ActionExit || decEMA.ExitReason != "H8_EMA50_EXIT" {
		t.Fatalf("expected H8_EMA50_EXIT, got %+v", decEMA)
	}

	// Donch10 exit takes priority even when also below EMA50
	donchBars := make8hTrendBars(evalClose, 60, 100.0, 0.0, 12_000_000)
	donchBars[len(donchBars)-1].Close = 90.0 // < Donch10 low (99.5) AND < EMA50
	decDonch := EvaluateSLV6BarManagement(model.SideLong, 70.0, donchBars, expectedOpen, cfg.SLV6)
	if decDonch.Action != SLV6ActionExit || decDonch.ExitReason != "H8_DONCH10_EXIT" {
		t.Fatalf("expected H8_DONCH10_EXIT priority over EMA50, got %+v", decDonch)
	}
}

func TestSLV6_CoreReserveFailClosedAtExtremeSlotLimits(t *testing.T) {
	cfg := makeSLV6EvalConfig()
	slv6 := DuoCandidate{Symbol: "XRPUSDT", Side: model.SideLong, StrategyID: StrategyIDSLV6H8TrendLong, Score: 0.5}

	// MaxDirectionalSlots=1, ReserveCoreSlots=1 -> 0 active long slots must still block SLV6
	cfgDir1 := cfg
	cfgDir1.MaxSlots = 6
	cfgDir1.MaxDirectionalSlots = 1
	in := PortfolioGateInput{ActiveSlots: 0, ActiveLongSlots: 0, HasActiveOwnSlots: true, ActiveOwnSlots: 0}
	if ok, r, _ := EvaluatePortfolioCandidateGate(slv6, in, cfgDir1); ok || r != "COMPANION_CORE_DIR_RESERVE" {
		t.Fatalf("expected COMPANION_CORE_DIR_RESERVE when MaxDirectionalSlots=1 & ReserveCoreSlots=1, got ok=%v r=%s", ok, r)
	}

	// MaxSlots=1, ReserveCoreSlots=1 -> 0 active global slots must block SLV6
	cfgGlob1 := cfg
	cfgGlob1.MaxSlots = 1
	cfgGlob1.MaxDirectionalSlots = 5
	if ok, r, _ := EvaluatePortfolioCandidateGate(slv6, in, cfgGlob1); ok || r != "COMPANION_CORE_GLOBAL_RESERVE" {
		t.Fatalf("expected COMPANION_CORE_GLOBAL_RESERVE when MaxSlots=1 & ReserveCoreSlots=1, got ok=%v r=%s", ok, r)
	}
}

func TestSLV6_ClassifyBTC1dBullTrendUsesExact120BarTail(t *testing.T) {
	evalClose := time.Date(2026, 8, 19, 0, 0, 0, 0, time.UTC)
	lastOpen := evalClose.Add(-24 * time.Hour)
	bars120 := make([]model.Candle, SLV6BTC1dHistoryCap)
	for i := range bars120 {
		op := lastOpen.Add(-time.Duration(SLV6BTC1dHistoryCap-1-i) * 24 * time.Hour)
		px := 50000.0 + float64(i)*100.0
		bars120[i] = model.Candle{OpenTime: op, CloseTime: op.Add(24*time.Hour - time.Millisecond), Open: px, High: px + 50, Low: px - 50, Close: px}
	}
	// Prepend 30 older bars with wildly different prices; tail truncation must make EMA50 identical to exact 120-bar slice.
	bars150 := make([]model.Candle, 30, 150)
	for i := range bars150 {
		op := bars120[0].OpenTime.Add(-time.Duration(30-i) * 24 * time.Hour)
		bars150[i] = model.Candle{OpenTime: op, CloseTime: op.Add(24*time.Hour - time.Millisecond), Open: 1000, High: 1050, Low: 950, Close: 1000}
	}
	bars150 = append(bars150, bars120...)

	b1, v1, _, ema1 := ClassifyBTC1dBullTrend(bars120, evalClose)
	b2, v2, _, ema2 := ClassifyBTC1dBullTrend(bars150, evalClose)
	if !v1 || !v2 || b1 != b2 || ema1 != ema2 {
		t.Fatalf("expected identical EMA50 for 120-bar vs 150-bar slices: (bull=%v valid=%v ema=%.6f) vs (bull=%v valid=%v ema=%.6f)",
			b1, v1, ema1, b2, v2, ema2)
	}
}
