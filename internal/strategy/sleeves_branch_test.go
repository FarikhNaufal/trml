package strategy

import (
	"math"
	"testing"
	"time"

	"github.com/shopspring/decimal"
	"trml/internal/model"
)

func buildTest15mSubCandles(start time.Time, numBars15m int, closeFn func(i int) float64, qvPer15m float64) []model.Candle {
	out := make([]model.Candle, numBars15m)
	for i := 0; i < numBars15m; i++ {
		c := closeFn(i)
		openT := start.Add(time.Duration(i) * 15 * time.Minute)
		out[i] = model.Candle{
			OpenTime:          openT,
			CloseTime:         openT.Add(15*time.Minute - time.Millisecond),
			Open:              c * 0.999,
			High:              c * 1.005,
			Low:               c * 0.995,
			Close:             c,
			VolumeBase:        qvPer15m / math.Max(c, 1.0),
			QuoteVolumeUSDT:   qvPer15m,
			TakerBuyQuoteUSDT: qvPer15m * 0.5,
		}
	}
	return out
}

func buildTest4hBreakoutBars(count int, endUTC time.Time, qv, trigQV float64) []model.Candle {
	out := make([]model.Candle, count)
	for i := 0; i < count; i++ {
		px := 100.0 + float64(i)*0.20
		curQV := qv
		if i == count-1 {
			px = out[i-1].High + 4.0
			curQV = trigQV
		}
		openT := endUTC.Add(time.Duration(i-count) * 4 * time.Hour)
		out[i] = model.Candle{
			OpenTime:        openT,
			CloseTime:       openT.Add(4*time.Hour - time.Millisecond),
			Open:            px - 0.5,
			High:            px + 0.6,
			Low:             px - 0.8,
			Close:           px,
			VolumeBase:      curQV / px,
			QuoteVolumeUSDT: curQV,
		}
	}
	return out
}

func buildTestSLV5Series(now time.Time) ([]model.Candle, []model.Candle) {
	sym4h := make([]model.Candle, 70)
	for i := range sym4h {
		px := 200.0 - float64(i)*1.2
		openT := now.Add(time.Duration(i-70) * 4 * time.Hour)
		sym4h[i] = model.Candle{
			OpenTime:        openT,
			CloseTime:       openT.Add(4*time.Hour - time.Millisecond),
			Open:            px + 0.5,
			High:            px + 1.0,
			Low:             px - 1.0,
			Close:           px,
			QuoteVolumeUSDT: 20_000_000,
		}
	}
	sym1h := make([]model.Candle, 210)
	for i := 0; i < 206; i++ {
		px := 150.0 - float64(i)*0.25
		openT := now.Add(time.Duration(i-210) * time.Hour)
		sym1h[i] = model.Candle{
			OpenTime:        openT,
			CloseTime:       openT.Add(time.Hour - time.Millisecond),
			Open:            px + 0.3,
			High:            px + 0.6,
			Low:             px - 0.6,
			Close:           px,
			QuoteVolumeUSDT: 2_000_000,
		}
	}
	emaTail, _ := calculateEMASeriesTail(sym1h[:206], 20, 1)
	basePx := sym1h[205].Close
	for j := 0; j < 3; j++ {
		idx := 206 + j
		px := basePx + 0.3*float64(j+1)
		hi := math.Max(px+0.4, emaTail[0]*1.001)
		openT := now.Add(time.Duration(idx-210) * time.Hour)
		sym1h[idx] = model.Candle{
			OpenTime:        openT,
			CloseTime:       openT.Add(time.Hour - time.Millisecond),
			Open:            px - 0.1,
			High:            hi,
			Low:             px - 0.3,
			Close:           px,
			QuoteVolumeUSDT: 2_200_000,
		}
	}
	trigClose := sym1h[208].Low - 0.5
	sym1h[209] = model.Candle{
		OpenTime:        now.Add(-time.Hour),
		CloseTime:       now.Add(-time.Millisecond),
		Open:            sym1h[208].Close,
		High:            sym1h[208].Close + 0.2,
		Low:             trigClose - 0.3,
		Close:           trigClose,
		QuoteVolumeUSDT: 5_000_000,
	}
	return sym4h, sym1h
}

func TestEvaluateSleeve_DispatchAndFailClosed(t *testing.T) {
	now := time.Date(2026, 6, 10, 12, 0, 0, 0, time.UTC)
	listTime := now.AddDate(-1, 0, 0)
	cfg := makeDuoEvalConfig()
	cfg.SLV4.Enabled = true
	cfg.SLV5.Enabled = true

	bull4h := buildBullCrossBars(260, now.Add(-260*4*time.Hour), 4*time.Hour, 30_000_000)
	bull4h = bull4h[:findFirstBullCrossIdx(bull4h)]
	bear2h := buildBearCrossBars(260, now.Add(-260*2*time.Hour), 2*time.Hour, 5_000_000)
	bear2h = bear2h[:findFirstBearCrossIdx(bear2h)]
	break4h := buildTest4hBreakoutBars(80, now, 10_000_000, 25_000_000)
	slv5_4h, slv5_1h := buildTestSLV5Series(now)

	snapBull := makeReadySnap("ETHUSDT", now, bull4h[len(bull4h)-1].Close)
	snapBear := makeReadySnap("SOLUSDT", now, bear2h[len(bear2h)-1].Close)
	snapCarry := makeReadySnap("SUIUSDT", now, break4h[len(break4h)-1].Close)
	snapCarry.FundingRate = -0.0020
	snapSLV5 := makeReadySnap("ADAUSDT", now, slv5_1h[len(slv5_1h)-1].Close)

	got2 := EvaluateSleeve(" slv2_cta4h_l_100m ", SleeveEvalInput{Snapshot: snapBull, Candles4h: bull4h, BTCRegime: BTCRegimeBull, BTCRegimeValid: true, ListingTime: listTime}, cfg)
	want2 := EvaluateSLV2LongCandidate(snapBull, bull4h, BTCRegimeBull, true, listTime, false, false, cfg)
	if got2 != want2 || !got2.Approved {
		t.Fatalf("SLV2 EvaluateSleeve mismatch: got=%+v want=%+v", got2, want2)
	}

	got3 := EvaluateSleeve(StrategyIDSLV3Trend2hShort, SleeveEvalInput{Snapshot: snapBear, Candles2h: bear2h, ListingTime: listTime}, cfg)
	want3 := EvaluateSLV3ShortCandidate(snapBear, bear2h, listTime, false, false, cfg)
	if got3 != want3 || !got3.Approved {
		t.Fatalf("SLV3 EvaluateSleeve mismatch: got=%+v want=%+v", got3, want3)
	}

	got4 := EvaluateSleeve(StrategyIDSLV4Carry4hLong, SleeveEvalInput{Snapshot: snapCarry, Candles4h: break4h, BTCRegime: BTCRegimeBull, BTCRegimeValid: true, ListingTime: listTime}, cfg)
	want4 := EvaluateSLV4Carry4hLongCandidate(snapCarry, break4h, BTCRegimeBull, true, listTime, false, false, cfg)
	if got4 != want4 || !got4.Approved {
		t.Fatalf("SLV4 EvaluateSleeve mismatch: got=%+v want=%+v", got4, want4)
	}

	got5 := EvaluateSleeve(StrategyIDSLV5Pullback1hShort, SleeveEvalInput{Snapshot: snapSLV5, Candles1h: slv5_1h, Candles4h: slv5_4h, BTCRegime: BTCRegimeChop, BTCRegimeValid: true, ListingTime: listTime}, cfg)
	want5 := EvaluateSLV5Pullback1hShortCandidate(snapSLV5, slv5_1h, slv5_4h, BTCRegimeChop, true, listTime, false, false, cfg)
	if got5 != want5 || !got5.Approved {
		t.Fatalf("SLV5 EvaluateSleeve mismatch: got=%+v want=%+v", got5, want5)
	}

	for _, badID := range []string{"", "UNKNOWN_SLV"} {
		bad := EvaluateSleeve(badID, SleeveEvalInput{Snapshot: snapBull}, cfg)
		if bad.Approved || bad.Reason != "UNKNOWN_STRATEGY_ID" {
			t.Fatalf("expected UNKNOWN_STRATEGY_ID for %q, got %+v", badID, bad)
		}
	}
	zeroSpec := SleeveSpec{ID: "ZERO"}
	zeroOut := zeroSpec.Evaluate(SleeveEvalInput{Snapshot: snapBull}, cfg)
	if zeroOut.Approved || zeroOut.Reason != "UNKNOWN_STRATEGY_ID" {
		t.Fatalf("expected zero SleeveSpec fail closed, got %+v", zeroOut)
	}
	if zeroSpec.Config(cfg) != (DuoSleeveConfig{}) || zeroSpec.AppConfig(nil).Enabled {
		t.Fatalf("expected zero/nil SleeveSpec Config/AppConfig to return zero struct")
	}
	if !IsSLV2Strategy(StrategyIDSLV2CTA4hLong) || !IsSLV3Strategy(StrategyIDSLV3Trend2hShort) || !IsSLV4Strategy(StrategyIDSLV4Carry4hLong) {
		t.Fatalf("expected individual IsSLV* predicates true")
	}
}

func TestEvaluateSLV2LongCandidate_AllBranches(t *testing.T) {
	now := time.Date(2026, 6, 10, 12, 0, 0, 0, time.UTC)
	listTime := now.AddDate(-1, 0, 0)
	baseCfg := makeDuoEvalConfig()
	baseBars := buildBullCrossBars(260, now.Add(-260*4*time.Hour), 4*time.Hour, 30_000_000)
	baseBars = baseBars[:findFirstBullCrossIdx(baseBars)]
	baseSnap := makeReadySnap("ETHUSDT", now, baseBars[len(baseBars)-1].Close)

	tests := []struct {
		name       string
		mutateCfg  func(*EvaluatorConfig)
		mutateSnap func(*model.MarketSnapshot)
		bars       func() []model.Candle
		btcRegime  BTC4hRegime
		btcValid   bool
		active     bool
		breached   bool
		wantReason string
	}{
		{name: "disabled", mutateCfg: func(c *EvaluatorConfig) { c.SLV2.Enabled = false }, wantReason: "SLV2_DISABLED"},
		{name: "circuit_breaker", breached: true, wantReason: "CIRCUIT_BREAKER_ACTIVE"},
		{name: "symbol_active", active: true, wantReason: "SYMBOL_ALREADY_ACTIVE"},
		{name: "immature_listing", mutateSnap: func(s *model.MarketSnapshot) { s.Now = listTime.Add(30 * 24 * time.Hour) }, wantReason: "SYMBOL_IMMATURE_LISTING"},
		{name: "cooldown", mutateSnap: func(s *model.MarketSnapshot) { s.LastExitTime = now.Add(-30 * time.Minute) }, wantReason: "SYMBOL_IN_COOLDOWN"},
		{name: "stale_bbo", mutateSnap: func(s *model.MarketSnapshot) { s.BookUpdatedAt = time.Time{} }, wantReason: "STALE_BBO_FEED"},
		{name: "stale_mark", mutateSnap: func(s *model.MarketSnapshot) { s.MarkPriceUpdatedAt = time.Time{} }, wantReason: "STALE_MARK_PRICE_FEED"},
		{name: "stale_funding", mutateSnap: func(s *model.MarketSnapshot) { s.FundingUpdatedAt = time.Time{} }, wantReason: "STALE_FUNDING_FEED"},
		{name: "invalid_bbo", mutateSnap: func(s *model.MarketSnapshot) { s.BestAsk = s.BestBid }, wantReason: "INVALID_BID_ASK"},
		{name: "spread_exceeded", mutateSnap: func(s *model.MarketSnapshot) { s.BestAsk = s.BestBid * 1.02 }, wantReason: "SPREAD_EXCEEDED"},
		{name: "btc_unavailable", mutateCfg: func(c *EvaluatorConfig) { c.SLV4.BlockBTC4hBear = true }, btcValid: false, wantReason: "BTC_4H_REGIME_UNAVAILABLE"},
		{name: "btc_bear", mutateCfg: func(c *EvaluatorConfig) { c.SLV4.BlockBTC4hBear = true }, btcRegime: BTCRegimeBear, btcValid: true, wantReason: "BTC_4H_BEAR_BLOCKED"},
		{name: "insufficient_history_via_resample", mutateSnap: func(s *model.MarketSnapshot) {
			s.ClosedCandles = buildTest15mSubCandles(now.Add(-8*time.Hour), 32, func(i int) float64 { return 100.0 + float64(i)*0.1 }, 500_000)
		}, bars: func() []model.Candle { return nil }, wantReason: "INSUFFICIENT_4H_HISTORY"},
		{name: "low_24h_vol", mutateCfg: func(c *EvaluatorConfig) { c.SLV2.MinVolume24hUSDT = 500_000_000 }, wantReason: "SLV2_LOW_24H_VOLUME"},
		{name: "low_er20", mutateCfg: func(c *EvaluatorConfig) { c.SLV2.MinER20 = 0.99 }, wantReason: "SLV2_LOW_ER20"},
		{name: "invalid_atr", bars: func() []model.Candle {
			b := append([]model.Candle(nil), baseBars...)
			b[len(b)-1].High = math.NaN()
			return b
		}, wantReason: "INVALID_4H_ATR"},
		{name: "invalid_ema", bars: func() []model.Candle {
			b := append([]model.Candle(nil), baseBars...)
			b[0].Close = 0
			return b
		}, wantReason: "INVALID_4H_EMA"},
		{name: "no_cross", bars: func() []model.Candle { return baseBars[:len(baseBars)-10] }, wantReason: "SLV2_NO_4H_EMA_CROSS"},
		{name: "invalid_funding", mutateSnap: func(s *model.MarketSnapshot) { s.FundingRate = math.NaN() }, wantReason: "INVALID_FUNDING_RATE"},
		{name: "funding_capped", mutateCfg: func(c *EvaluatorConfig) { c.SLV2.MaxLongFundingRate = 0.0005 }, mutateSnap: func(s *model.MarketSnapshot) { s.FundingRate = 0.01 }, wantReason: "SLV2_LONG_FUNDING_CAPPED"},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			cfg := baseCfg
			if tc.mutateCfg != nil {
				tc.mutateCfg(&cfg)
			}
			snap := baseSnap
			if tc.mutateSnap != nil {
				tc.mutateSnap(&snap)
			}
			bars := baseBars
			if tc.bars != nil {
				bars = tc.bars()
			}
			btcValid := true
			btcReg := BTCRegimeBull
			if tc.name == "btc_unavailable" {
				btcValid = false
			}
			if tc.btcRegime != 0 {
				btcReg = tc.btcRegime
			}
			cand := EvaluateSLV2LongCandidate(snap, bars, btcReg, btcValid, listTime, tc.active, tc.breached, cfg)
			if cand.Approved || cand.Reason != tc.wantReason {
				t.Fatalf("got approved=%v reason=%q, want %q", cand.Approved, cand.Reason, tc.wantReason)
			}
		})
	}
}

func TestEvaluateSLV3ShortCandidate_AllBranches(t *testing.T) {
	now := time.Date(2026, 6, 10, 12, 0, 0, 0, time.UTC)
	listTime := now.AddDate(-1, 0, 0)
	baseCfg := makeDuoEvalConfig()
	baseBars := buildBearCrossBars(260, now.Add(-260*2*time.Hour), 2*time.Hour, 5_000_000)
	baseBars = baseBars[:findFirstBearCrossIdx(baseBars)]
	baseSnap := makeReadySnap("SOLUSDT", now, baseBars[len(baseBars)-1].Close)

	tests := []struct {
		name       string
		mutateCfg  func(*EvaluatorConfig)
		mutateSnap func(*model.MarketSnapshot)
		bars       func() []model.Candle
		breached   bool
		wantReason string
	}{
		{name: "disabled", mutateCfg: func(c *EvaluatorConfig) { c.SLV3.Enabled = false }, wantReason: "SLV3_DISABLED"},
		{name: "pre_guard", breached: true, wantReason: "CIRCUIT_BREAKER_ACTIVE"},
		{name: "insufficient_history_resample", mutateSnap: func(s *model.MarketSnapshot) {
			s.ClosedCandles = buildTest15mSubCandles(now.Add(-4*time.Hour), 16, func(i int) float64 { return 200.0 - float64(i)*0.1 }, 500_000)
		}, bars: func() []model.Candle { return nil }, wantReason: "INSUFFICIENT_2H_HISTORY"},
		{name: "low_24h_vol", mutateCfg: func(c *EvaluatorConfig) { c.SLV3.MinVolume24hUSDT = 500_000_000 }, wantReason: "SLV3_LOW_24H_VOLUME"},
		{name: "low_er20", mutateCfg: func(c *EvaluatorConfig) { c.SLV3.MinER20 = 0.99 }, wantReason: "SLV3_LOW_ER20"},
		{name: "invalid_atr", bars: func() []model.Candle {
			b := append([]model.Candle(nil), baseBars...)
			b[len(b)-1].Low = math.NaN()
			return b
		}, wantReason: "INVALID_2H_ATR"},
		{name: "invalid_ema", bars: func() []model.Candle {
			b := append([]model.Candle(nil), baseBars...)
			b[0].Close = 0
			return b
		}, wantReason: "INVALID_2H_EMA"},
		{name: "no_cross", bars: func() []model.Candle { return baseBars[:len(baseBars)-10] }, wantReason: "SLV3_NO_2H_EMA_CROSS"},
		{name: "invalid_funding", mutateSnap: func(s *model.MarketSnapshot) { s.FundingRate = math.NaN() }, wantReason: "INVALID_FUNDING_RATE"},
		{name: "funding_too_negative", mutateCfg: func(c *EvaluatorConfig) { c.SLV3.MinShortFundingRate = -0.0005 }, mutateSnap: func(s *model.MarketSnapshot) { s.FundingRate = -0.01 }, wantReason: "SLV3_SHORT_FUNDING_TOO_NEGATIVE"},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			cfg := baseCfg
			if tc.mutateCfg != nil {
				tc.mutateCfg(&cfg)
			}
			snap := baseSnap
			if tc.mutateSnap != nil {
				tc.mutateSnap(&snap)
			}
			bars := baseBars
			if tc.bars != nil {
				bars = tc.bars()
			}
			cand := EvaluateSLV3ShortCandidate(snap, bars, listTime, false, tc.breached, cfg)
			if cand.Approved || cand.Reason != tc.wantReason {
				t.Fatalf("got approved=%v reason=%q, want %q", cand.Approved, cand.Reason, tc.wantReason)
			}
		})
	}
}

func TestEvaluateSLV4Carry4hLongCandidate_AllBranches(t *testing.T) {
	now := time.Date(2026, 6, 10, 12, 0, 0, 0, time.UTC)
	listTime := now.AddDate(-1, 0, 0)
	baseCfg := makeDuoEvalConfig()
	baseCfg.SLV4.Enabled = true
	baseBars := buildTest4hBreakoutBars(80, now, 10_000_000, 25_000_000)
	baseSnap := makeReadySnap("SUIUSDT", now, baseBars[len(baseBars)-1].Close)
	baseSnap.FundingRate = -0.0020 // carryBps=20 > 8.0 piecewise cap

	tests := []struct {
		name       string
		mutateCfg  func(*EvaluatorConfig)
		mutateSnap func(*model.MarketSnapshot)
		bars       func() []model.Candle
		btcRegime  BTC4hRegime
		btcValid   bool
		breached   bool
		wantOK     bool
		wantReason string
	}{
		{name: "disabled", mutateCfg: func(c *EvaluatorConfig) { c.SLV4.Enabled = false }, btcValid: true, wantReason: "SLV4_DISABLED"},
		{name: "pre_guard", btcValid: true, breached: true, wantReason: "CIRCUIT_BREAKER_ACTIVE"},
		{name: "btc_unavailable", mutateCfg: func(c *EvaluatorConfig) { c.SLV4.BlockBTC4hBear = true }, btcValid: false, wantReason: "BTC_4H_REGIME_UNAVAILABLE"},
		{name: "btc_bear", mutateCfg: func(c *EvaluatorConfig) { c.SLV4.BlockBTC4hBear = true }, btcRegime: BTCRegimeBear, btcValid: true, wantReason: "BTC_4H_BEAR_BLOCKED"},
		{name: "insufficient_history_resample", mutateCfg: func(c *EvaluatorConfig) { c.SLV4.HighLookback = 0 }, mutateSnap: func(s *model.MarketSnapshot) {
			s.ClosedCandles = buildTest15mSubCandles(now.Add(-8*time.Hour), 32, func(i int) float64 { return 100.0 }, 500_000)
		}, bars: func() []model.Candle { return nil }, btcValid: true, wantReason: "INSUFFICIENT_4H_HISTORY"},
		{name: "low_vol", mutateCfg: func(c *EvaluatorConfig) { c.SLV4.MinVolume24hUSDT = 500_000_000 }, btcValid: true, wantReason: "SLV4_LOW_24H_VOLUME"},
		{name: "low_rvol", mutateCfg: func(c *EvaluatorConfig) { c.SLV4.MinRVOL20 = 10.0 }, btcValid: true, wantReason: "SLV4_LOW_RVOL20"},
		{name: "invalid_atr", bars: func() []model.Candle {
			b := append([]model.Candle(nil), baseBars...)
			b[len(b)-1].High = math.NaN()
			return b
		}, btcValid: true, wantReason: "INVALID_4H_ATR"},
		{name: "invalid_ema", bars: func() []model.Candle {
			b := append([]model.Candle(nil), baseBars...)
			b[0].Close = 0
			return b
		}, btcValid: true, wantReason: "INVALID_4H_EMA"},
		{name: "below_ema_trend", bars: func() []model.Candle {
			b := append([]model.Candle(nil), baseBars...)
			b[len(b)-1].Close = 50.0
			return b
		}, btcValid: true, wantReason: "SLV4_BELOW_EMA_TREND"},
		{name: "no_high_break", bars: func() []model.Candle {
			b := append([]model.Candle(nil), baseBars...)
			b[len(b)-1].Close = b[len(b)-2].High - 0.1
			return b
		}, btcValid: true, wantReason: "SLV4_NO_HIGH_BREAK"},
		{name: "invalid_funding", mutateSnap: func(s *model.MarketSnapshot) { s.FundingRate = math.NaN() }, btcValid: true, wantReason: "INVALID_FUNDING_RATE"},
		{name: "funding_not_neg", mutateSnap: func(s *model.MarketSnapshot) { s.FundingRate = 0.0001 }, btcValid: true, wantReason: "SLV4_FUNDING_NOT_NEGATIVE_ENOUGH"},
		{name: "approved_high_carry_piecewise", btcRegime: BTCRegimeBull, btcValid: true, wantOK: true, wantReason: "SIGNAL_APPROVED"},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			cfg := baseCfg
			if tc.mutateCfg != nil {
				tc.mutateCfg(&cfg)
			}
			snap := baseSnap
			if tc.mutateSnap != nil {
				tc.mutateSnap(&snap)
			}
			bars := baseBars
			if tc.bars != nil {
				bars = tc.bars()
			}
			cand := EvaluateSLV4Carry4hLongCandidate(snap, bars, tc.btcRegime, tc.btcValid, listTime, false, tc.breached, cfg)
			if cand.Approved != tc.wantOK || cand.Reason != tc.wantReason {
				t.Fatalf("got approved=%v reason=%q, want approved=%v reason=%q", cand.Approved, cand.Reason, tc.wantOK, tc.wantReason)
			}
		})
	}
}

func TestEvaluateSLV5Pullback1hShortCandidate_AllBranches(t *testing.T) {
	now := time.Date(2026, 6, 10, 12, 0, 0, 0, time.UTC)
	listTime := now.AddDate(-1, 0, 0)
	baseCfg := makeDuoEvalConfig()
	baseCfg.SLV5.Enabled = true
	base4h, base1h := buildTestSLV5Series(now)
	baseSnap := makeReadySnap("SOLUSDT", now, base1h[len(base1h)-1].Close)

	tests := []struct {
		name       string
		mutateCfg  func(*EvaluatorConfig)
		mutateSnap func(*model.MarketSnapshot)
		bars1h     func() []model.Candle
		bars4h     func() []model.Candle
		btcRegime  BTC4hRegime
		btcValid   bool
		breached   bool
		wantReason string
	}{
		{name: "disabled", mutateCfg: func(c *EvaluatorConfig) { c.SLV5.Enabled = false }, btcValid: true, wantReason: "SLV5_DISABLED"},
		{name: "pre_guard", btcValid: true, breached: true, wantReason: "CIRCUIT_BREAKER_ACTIVE"},
		{name: "invalid_funding", mutateSnap: func(s *model.MarketSnapshot) { s.FundingRate = math.NaN() }, btcValid: true, wantReason: "INVALID_FUNDING_RATE"},
		{name: "btc_unavailable", btcValid: false, wantReason: "BTC_4H_REGIME_UNAVAILABLE"},
		{name: "btc_bull", btcRegime: BTCRegimeBull, btcValid: true, wantReason: "SLV5_BTC_4H_BULL_BLOCKED"},
		{name: "insufficient_4h_resample", mutateSnap: func(s *model.MarketSnapshot) {
			s.ClosedCandles = buildTest15mSubCandles(now.Add(-4*time.Hour), 16, func(i int) float64 { return 100.0 }, 500_000)
		}, bars1h: func() []model.Candle { return nil }, bars4h: func() []model.Candle { return nil }, btcValid: true, wantReason: "INSUFFICIENT_4H_HISTORY"},
		{name: "low_4h_er20_default", mutateCfg: func(c *EvaluatorConfig) { c.SLV5.MinER20 = 0 }, bars4h: func() []model.Candle {
			b := append([]model.Candle(nil), base4h...)
			for i := range b {
				px := 100.0 + float64(i%2)*2.0
				b[i].Open, b[i].High, b[i].Low, b[i].Close = px, px+0.5, px-0.5, px
			}
			return b
		}, btcValid: true, wantReason: "SLV5_LOW_4H_ER20"},
		{name: "invalid_4h_ema", bars4h: func() []model.Candle {
			b := append([]model.Candle(nil), base4h...)
			b[0].Close = 0
			return b
		}, btcValid: true, wantReason: "INVALID_4H_EMA"},
		{name: "no_4h_downtrend", bars4h: func() []model.Candle {
			b := append([]model.Candle(nil), base4h...)
			b[len(b)-1].Close = 500.0
			return b
		}, btcValid: true, wantReason: "SLV5_NO_4H_DOWNTREND"},
		{name: "insufficient_1h", bars1h: func() []model.Candle { return base1h[:30] }, btcValid: true, wantReason: "INSUFFICIENT_1H_HISTORY"},
		{name: "low_24h_vol", mutateCfg: func(c *EvaluatorConfig) { c.SLV5.MinVolume24hUSDT = 500_000_000 }, btcValid: true, wantReason: "SLV5_LOW_24H_VOLUME"},
		{name: "invalid_1h_atr", bars1h: func() []model.Candle {
			b := append([]model.Candle(nil), base1h...)
			b[len(b)-1].Close = 0
			return b
		}, btcValid: true, wantReason: "INVALID_1H_ATR"},
		{name: "natr_too_high", bars1h: func() []model.Candle {
			b := append([]model.Candle(nil), base1h...)
			for i := len(b) - 10; i < len(b)-1; i++ {
				b[i].High += 20.0
			}
			return b
		}, btcValid: true, wantReason: "SLV5_NATR_OUT_OF_RANGE"},
		{name: "low_rvol20", mutateCfg: func(c *EvaluatorConfig) { c.SLV5.MinRVOL20 = 20.0 }, btcValid: true, wantReason: "SLV5_LOW_RVOL20"},
		{name: "invalid_1h_ema", bars1h: func() []model.Candle {
			b := append([]model.Candle(nil), base1h...)
			b[0].Close = 0
			return b
		}, btcValid: true, wantReason: "INVALID_1H_EMA"},
		{name: "no_1h_downtrend", bars1h: func() []model.Candle {
			b := append([]model.Candle(nil), base1h...)
			for i := len(b) - 5; i < len(b); i++ {
				b[i].Close += 25.0
				b[i].High += 25.0
				b[i].Low += 25.0
			}
			return b
		}, btcValid: true, wantReason: "SLV5_NO_1H_DOWNTREND"},
		{name: "no_1h_pullback_break", bars1h: func() []model.Candle {
			b := append([]model.Candle(nil), base1h...)
			b[len(b)-1].Close = b[len(b)-2].High + 0.1
			return b
		}, btcValid: true, wantReason: "SLV5_NO_1H_PULLBACK_BREAK"},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			cfg := baseCfg
			if tc.mutateCfg != nil {
				tc.mutateCfg(&cfg)
			}
			snap := baseSnap
			if tc.mutateSnap != nil {
				tc.mutateSnap(&snap)
			}
			b1, b4 := base1h, base4h
			if tc.bars1h != nil {
				b1 = tc.bars1h()
			}
			if tc.bars4h != nil {
				b4 = tc.bars4h()
			}
			cand := EvaluateSLV5Pullback1hShortCandidate(snap, b1, b4, tc.btcRegime, tc.btcValid, listTime, false, tc.breached, cfg)
			if cand.Approved || cand.Reason != tc.wantReason {
				t.Fatalf("got approved=%v reason=%q, want %q", cand.Approved, cand.Reason, tc.wantReason)
			}
		})
	}

	// CanEvaluateStandbySleeve branches
	if ok, r := CanEvaluateStandbySleeve(DuoSleeveConfig{Enabled: false}, 0, time.Time{}, now); ok || r != "SLV5_DISABLED" {
		t.Fatalf("expected SLV5_DISABLED, got ok=%v r=%s", ok, r)
	}
	if ok, r := CanEvaluateStandbySleeve(DuoSleeveConfig{Enabled: true, StandbyMaxBaseSlots: 1}, 2, time.Time{}, now); ok || r != "STANDBY_BASE_SLOTS_BUSY" {
		t.Fatalf("expected STANDBY_BASE_SLOTS_BUSY, got ok=%v r=%s", ok, r)
	}
}

func TestResampling_ClassifyBTC4hRegime_And_Helpers(t *testing.T) {
	if BTCRegimeBull.String() != "BULL" || BTCRegimeBear.String() != "BEAR" || BTCRegimeChop.String() != "CHOP" {
		t.Fatalf("unexpected BTC4hRegime String() outputs")
	}

	baseT := time.Date(2026, 6, 10, 12, 0, 0, 0, time.UTC)
	if Is4HourCloseTimestamp(time.Time{}) || Is2HourCloseTimestamp(time.Time{}) || Is1HourCloseTimestamp(time.Time{}) {
		t.Fatalf("expected zero timestamp to return false")
	}
	if !Is1HourCloseTimestamp(baseT.Add(-time.Millisecond)) || Is1HourCloseTimestamp(baseT.Add(30*time.Minute)) {
		t.Fatalf("unexpected Is1HourCloseTimestamp result")
	}
	if Is2HourCloseTimestamp(baseT.Add(time.Hour)) || Is4HourCloseTimestamp(baseT.Add(2*time.Hour)) {
		t.Fatalf("expected odd boundaries to return false")
	}

	sub := buildTest15mSubCandles(baseT.Add(-8*time.Hour), 32, func(i int) float64 { return 100.0 + float64(i)*0.2 }, 100_000)
	r1h := ResampleCompleted1HourlyStrict(sub, 15*time.Minute)
	if len(r1h) != 8 {
		t.Fatalf("expected 8 completed 1h bars, got %d", len(r1h))
	}
	// Duplicate/older bars preserve capped slice; newer bars append & trim to maxBars.
	if same := MergeCompleted1HourlyCandle(r1h, sub, 15*time.Minute, 4); len(same) != 4 {
		t.Fatalf("expected capped duplicate merge len=4, got %d", len(same))
	}
	if merged4 := MergeCompleted4HourlyCandle(ResampleCompleted4HourlyStrict(sub[:16], 15*time.Minute), sub[16:], 15*time.Minute, 1); len(merged4) != 1 {
		t.Fatalf("expected MergeCompleted4HourlyCandle cap=1, got len=%d", len(merged4))
	}
	if merged2 := MergeCompleted2HourlyCandle(ResampleCompleted2HourlyStrict(sub[:8], 15*time.Minute), sub[8:16], 15*time.Minute, 2); len(merged2) != 2 {
		t.Fatalf("expected MergeCompleted2HourlyCandle len=2, got %d", len(merged2))
	}

	// ClassifyBTC4hRegime: <201, BULL, BEAR, CHOP, invalid close
	if _, ok := ClassifyBTC4hRegime(make([]model.Candle, 50)); ok {
		t.Fatalf("expected <201 bars to fail ClassifyBTC4hRegime")
	}
	makeSeries := func(fn func(i int) float64) []model.Candle {
		s := make([]model.Candle, 210)
		for i := range s {
			px := fn(i)
			s[i] = model.Candle{OpenTime: baseT.Add(time.Duration(i-210) * 4 * time.Hour), Open: px, High: px + 1, Low: px - 1, Close: px}
		}
		return s
	}
	if reg, ok := ClassifyBTC4hRegime(makeSeries(func(i int) float64 { return 50000 + float64(i)*100 })); !ok || reg != BTCRegimeBull {
		t.Fatalf("expected BULL, got %v ok=%v", reg, ok)
	}
	if reg, ok := ClassifyBTC4hRegime(makeSeries(func(i int) float64 { return 80000 - float64(i)*100 })); !ok || reg != BTCRegimeBear {
		t.Fatalf("expected BEAR, got %v ok=%v", reg, ok)
	}
	if reg, ok := ClassifyBTC4hRegime(makeSeries(func(i int) float64 { return 50000 + float64(i%2)*50 })); !ok || reg != BTCRegimeChop {
		t.Fatalf("expected CHOP, got %v ok=%v", reg, ok)
	}
	badLast := makeSeries(func(i int) float64 { return 50000 + float64(i) })
	badLast[len(badLast)-1].Close = 0
	if _, ok := ClassifyBTC4hRegime(badLast); ok {
		t.Fatalf("expected invalid last close to fail ClassifyBTC4hRegime")
	}

	// applyPortfolioDDThrottleAndCap tier 1 & tier 2 & cap
	ddCfg := EvaluatorConfig{
		DDThrottleThresholdPct:      0.05,
		DDThrottleRiskMult:          0.5,
		DDThrottleTier2ThresholdPct: 0.10,
		DDThrottleTier2RiskMult:     0.25,
		MaxEffectiveRiskPerTradePct: 0.004,
	}
	baseRisk := decimal.NewFromFloat(0.02)
	if r := applyPortfolioDDThrottleAndCap(baseRisk, model.MarketSnapshot{PortfolioDrawdownPct: 0.06}, ddCfg); !r.Equal(decimal.NewFromFloat(0.004)) {
		t.Fatalf("expected capped tier-1 risk 0.004, got %s", r)
	}
	ddCfg.MaxEffectiveRiskPerTradePct = 0.05
	if r := applyPortfolioDDThrottleAndCap(baseRisk, model.MarketSnapshot{PortfolioDrawdownPct: 0.12}, ddCfg); !r.Equal(decimal.NewFromFloat(0.005)) {
		t.Fatalf("expected tier-2 risk 0.005, got %s", r)
	}

	// Remaining edge cases on protections, exit profiles, cycle limits, and SL estimation
	if BuildDuoExitProfiles(nil) != nil {
		t.Fatalf("expected nil exit profiles on nil config")
	}
	if ok, r, _ := CheckCycleSlotLimits(DuoCandidate{Side: model.SideLong}, 0, 0, 0, 0, 2, 0, 2, false); ok || r != "MAX_DIRECTIONAL_SLOTS_REACHED" {
		t.Fatalf("expected LONG directional cap, got ok=%v r=%s", ok, r)
	}
	if !IsSymbolMature(baseT, baseT.Add(time.Hour), 0) || !IsSymbolMature(baseT, time.Time{}, 180) || IsSymbolMature(baseT, baseT.Add(time.Hour), 180) {
		t.Fatalf("unexpected IsSymbolMature behavior")
	}
	if _, _, _, _, ok := EstimateDuoPreSizingSL(DuoCandidate{StrategyID: StrategyIDSLV3Trend2hShort}, makeReadySnap("SOLUSDT", baseT, 100), ddCfg); ok {
		t.Fatalf("expected invalid ATR to fail EstimateDuoPreSizingSL")
	}
	if got := NormalizeFundingRateTo8h(-0.001, 4.0); math.Abs(got-(-0.002)) > 1e-12 {
		t.Fatalf("expected 4h funding scaled 2x to -0.002, got %v", got)
	}
}
