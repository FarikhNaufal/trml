package strategy

import (
	"math"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/shopspring/decimal"
	"trml/internal/config"
	"trml/internal/model"
)

func makeDuoEvalConfig() EvaluatorConfig {
	cfg, _ := config.LoadConfigFile("")
	return FromAppConfig(*cfg)
}

func makeReadySnap(sym string, now time.Time, mid float64) model.MarketSnapshot {
	return model.MarketSnapshot{
		Symbol:             sym,
		BestBid:            mid * 0.9998,
		BestAsk:            mid * 1.0002,
		MarkPrice:          mid,
		FundingRate:        0.0001,
		BookUpdatedAt:      now,
		MarkPriceUpdatedAt: now,
		FundingUpdatedAt:   now,
		Now:                now,
		Filter: model.ExchangeFilter{
			TickSize:    decimal.NewFromFloat(0.01),
			StepSize:    decimal.NewFromFloat(0.01),
			MinQty:      decimal.NewFromFloat(0.01),
			MinNotional: decimal.NewFromFloat(5.0),
		},
	}
}

func buildBullCrossBars(count int, start time.Time, dur time.Duration, quoteVol float64) []model.Candle {
	bars := make([]model.Candle, count)
	for i := 0; i < count; i++ {
		var closeP float64
		switch {
		case i < count-45:
			// Gentle uptrend so EMA200 stays well below recent prices
			closeP = 100.0 + float64(i)*0.20
		case i < count-5:
			// Pullback phase so EMA12 <= EMA36
			closeP = 100.0 + float64(count-45)*0.20 - float64(i-(count-45))*0.30
		default:
			// Clean bullish surge so EMA12 crosses above EMA36 with Close > EMA200 and ER20 >= 0.20
			closeP = 100.0 + float64(count-45)*0.20 - 40*0.30 + float64(i-(count-6))*5.0
		}
		bars[i] = model.Candle{
			OpenTime:        start.Add(time.Duration(i) * dur),
			CloseTime:       start.Add(time.Duration(i+1)*dur - time.Millisecond),
			Open:            closeP * 0.995,
			High:            closeP * 1.006,
			Low:             closeP * 0.992,
			Close:           closeP,
			VolumeBase:      quoteVol / closeP,
			QuoteVolumeUSDT: quoteVol,
		}
	}
	return bars
}

func buildBearCrossBars(count int, start time.Time, dur time.Duration, quoteVol float64) []model.Candle {
	bars := make([]model.Candle, count)
	for i := 0; i < count; i++ {
		var closeP float64
		switch {
		case i < count-45:
			closeP = 400.0 - float64(i)*0.20
		case i < count-5:
			closeP = 400.0 - float64(count-45)*0.20 + float64(i-(count-45))*0.35
		default:
			closeP = 400.0 - float64(count-45)*0.20 + 40*0.35 - float64(i-(count-6))*6.0
		}
		bars[i] = model.Candle{
			OpenTime:        start.Add(time.Duration(i) * dur),
			CloseTime:       start.Add(time.Duration(i+1)*dur - time.Millisecond),
			Open:            closeP * 1.005,
			High:            closeP * 1.008,
			Low:             closeP * 0.994,
			Close:           closeP,
			VolumeBase:      quoteVol / closeP,
			QuoteVolumeUSDT: quoteVol,
		}
	}
	return bars
}

func findFirstBullCrossIdx(bars []model.Candle) int {
	for i := 201; i <= len(bars); i++ {
		sub := bars[:i]
		pf, cf, okF := calculateEMALastTwo(sub, 12)
		ps, cs, okS := calculateEMALastTwo(sub, 36)
		if okF && okS && pf <= ps && cf > ps && cf > cs {
			return i
		}
	}
	return len(bars)
}

func findFirstBearCrossIdx(bars []model.Candle) int {
	for i := 201; i <= len(bars); i++ {
		sub := bars[:i]
		pf, cf, okF := calculateEMALastTwo(sub, 12)
		ps, cs, okS := calculateEMALastTwo(sub, 36)
		if okF && okS && pf >= ps && cf < ps && cf < cs {
			return i
		}
	}
	return len(bars)
}

func TestIs4HourAnd2HourCloseTimestampAndResample(t *testing.T) {
	t4 := time.Date(2026, 10, 1, 8, 0, 0, 0, time.UTC)
	t4ms := time.Date(2026, 10, 1, 7, 59, 59, 999_000_000, time.UTC)
	t2 := time.Date(2026, 10, 1, 6, 0, 0, 0, time.UTC)
	tOdd := time.Date(2026, 10, 1, 5, 0, 0, 0, time.UTC)

	if !Is4HourCloseTimestamp(t4) || !Is4HourCloseTimestamp(t4ms) {
		t.Fatalf("expected 08:00 and 07:59:59.999 to be 4h close boundaries")
	}
	if Is4HourCloseTimestamp(t2) {
		t.Fatalf("expected 06:00 not to be a 4h boundary")
	}
	if !Is2HourCloseTimestamp(t2) || !Is2HourCloseTimestamp(t4) {
		t.Fatalf("expected 06:00 and 08:00 to be 2h close boundaries")
	}
	if Is2HourCloseTimestamp(tOdd) {
		t.Fatalf("expected 05:00 not to be a 2h boundary")
	}

	// Build 16x 15m candles = 1x 4h bar and 2x 2h bars
	base := time.Date(2026, 10, 1, 0, 0, 0, 0, time.UTC)
	c15 := make([]model.Candle, 16)
	for i := 0; i < 16; i++ {
		c15[i] = model.Candle{
			OpenTime:        base.Add(time.Duration(i) * 15 * time.Minute),
			CloseTime:       base.Add(time.Duration(i+1)*15*time.Minute - time.Millisecond),
			Open:            100 + float64(i),
			High:            102 + float64(i),
			Low:             99 + float64(i),
			Close:           101 + float64(i),
			QuoteVolumeUSDT: 1_000_000,
		}
	}
	c4h := ResampleCompleted4HourlyStrict(c15, 15*time.Minute)
	c2h := ResampleCompleted2HourlyStrict(c15, 15*time.Minute)
	if len(c4h) != 1 || c4h[0].QuoteVolumeUSDT != 16_000_000 {
		t.Fatalf("expected 1 completed 4h candle with 16M qv, got len=%d", len(c4h))
	}
	if len(c2h) != 2 || c2h[0].QuoteVolumeUSDT != 8_000_000 || c2h[1].QuoteVolumeUSDT != 8_000_000 {
		t.Fatalf("expected 2 completed 2h candles with 8M qv each, got len=%d", len(c2h))
	}
}

func TestSLV2LongCandidate_FiltersCrossAndOrderIntent(t *testing.T) {
	cfg := makeDuoEvalConfig()
	now := time.Date(2026, 10, 15, 8, 0, 0, 0, time.UTC)
	bars := buildBullCrossBars(260, now.Add(-260*4*time.Hour), 4*time.Hour, 25_000_000) // 6 * 25M = $150M/24h
	crossLen := findFirstBullCrossIdx(bars)
	sub := bars[:crossLen]
	lastClose := sub[len(sub)-1].Close
	snap := makeReadySnap("SOLUSDT", now, lastClose)
	matureList := now.AddDate(0, 0, -200)

	// 1. Approved in BTC CHOP/BULL
	cand := EvaluateSLV2LongCandidate(snap, sub, BTCRegimeChop, true, matureList, false, false, cfg)
	if !cand.Approved || cand.StrategyID != StrategyIDSLV2CTA4hLong || cand.Side != model.SideLong {
		t.Fatalf("expected SLV2 approval, got reason=%s sub=%s", cand.Reason, cand.SubReason)
	}

	// Build Market OrderIntent -> verify 2.0% floor / 8% cap / MARKET mode
	intent, ok, reason := BuildDuoOrderIntent(cand, snap, decimal.NewFromFloat(1000), decimal.NewFromFloat(1000), cfg)
	if !ok {
		t.Fatalf("expected BuildDuoOrderIntent success, got %s", reason)
	}
	if intent.EntryOrderType != "MARKET" || !intent.TPPrice.IsZero() {
		t.Fatalf("expected MARKET entry and TPPrice=0, got type=%s tp=%s", intent.EntryOrderType, intent.TPPrice)
	}

	// 2. Blocked in BTC 4h BEAR
	bearCand := EvaluateSLV2LongCandidate(snap, sub, BTCRegimeBear, true, matureList, false, false, cfg)
	if bearCand.Approved || bearCand.Reason != "BTC_4H_BEAR_BLOCKED" {
		t.Fatalf("expected BTC_4H_BEAR_BLOCKED, got approved=%v reason=%s", bearCand.Approved, bearCand.Reason)
	}

	// 3. Blocked when 24h Volume < $100M
	lowVol := buildBullCrossBars(260, now.Add(-260*4*time.Hour), 4*time.Hour, 10_000_000)[:crossLen] // $60M < $100M
	lvCand := EvaluateSLV2LongCandidate(snap, lowVol, BTCRegimeBull, true, matureList, false, false, cfg)
	if lvCand.Approved || lvCand.Reason != "SLV2_LOW_24H_VOLUME" {
		t.Fatalf("expected SLV2_LOW_24H_VOLUME, got approved=%v reason=%s", lvCand.Approved, lvCand.Reason)
	}

	// 4. Blocked when listing age < 180 days
	youngList := now.AddDate(0, 0, -90)
	ymCand := EvaluateSLV2LongCandidate(snap, sub, BTCRegimeBull, true, youngList, false, false, cfg)
	if ymCand.Approved || ymCand.Reason != "SYMBOL_IMMATURE_LISTING" {
		t.Fatalf("expected SYMBOL_IMMATURE_LISTING, got approved=%v reason=%s", ymCand.Approved, ymCand.Reason)
	}
}

func TestSLV3ShortCandidate_CrossLimitTTLAndGuards(t *testing.T) {
	cfg := makeDuoEvalConfig()
	now := time.Date(2026, 10, 15, 6, 0, 0, 0, time.UTC)
	bars := buildBearCrossBars(260, now.Add(-260*2*time.Hour), 2*time.Hour, 3_000_000) // 12 * 3M = $36M/24h
	crossLen := findFirstBearCrossIdx(bars)
	sub := bars[:crossLen]
	lastClose := sub[len(sub)-1].Close
	snap := makeReadySnap("DOGEUSDT", now, lastClose)
	matureList := now.AddDate(0, 0, -250)

	cand := EvaluateSLV3ShortCandidate(snap, sub, matureList, false, false, cfg)
	if !cand.Approved || cand.StrategyID != StrategyIDSLV3Trend2hShort || cand.Side != model.SideShort {
		t.Fatalf("expected SLV3 approval, got reason=%s sub=%s", cand.Reason, cand.SubReason)
	}

	intent, ok, reason := BuildDuoOrderIntent(cand, snap, decimal.NewFromFloat(1000), decimal.NewFromFloat(1000), cfg)
	if !ok {
		t.Fatalf("expected BuildDuoOrderIntent success, got %s", reason)
	}
	if intent.EntryOrderType != "LIMIT" || !intent.TPPrice.IsZero() {
		t.Fatalf("expected LIMIT entry at close and TPPrice=0, got type=%s tp=%s", intent.EntryOrderType, intent.TPPrice)
	}
	if intent.LimitTTL != 4*time.Hour {
		t.Fatalf("expected intent LimitTTL=4h from SLV3, got %v", intent.LimitTTL)
	}
	// Passive GTX anchor: BestAsk above Close should raise SHORT LimitPrice to BestAsk so maker does not cross
	wideSnap := snap
	wideSnap.BestBid = lastClose + 0.05
	wideSnap.BestAsk = lastClose + 0.15
	passiveIntent, okP, _ := BuildDuoOrderIntent(cand, wideSnap, decimal.NewFromFloat(1000), decimal.NewFromFloat(1000), cfg)
	if !okP || passiveIntent.LimitPrice.InexactFloat64() < wideSnap.BestAsk-0.01 {
		t.Fatalf("expected passive SHORT limit anchored >= BestAsk %.2f, got %s", wideSnap.BestAsk, passiveIntent.LimitPrice)
	}
	if out := ResampleCompleted2HourlyStrict(bars, 4*time.Hour); len(out) != 0 {
		t.Fatalf("expected ResampleCompleted2HourlyStrict to reject 4h step bars, got %d", len(out))
	}
}

func TestBuildDuoExitProfiles_AndStoplossGuard(t *testing.T) {
	appCfg, err := config.LoadConfigFile("")
	if err != nil {
		t.Fatalf("LoadConfigFile: %v", err)
	}
	profiles := BuildDuoExitProfiles(appCfg)
	if len(profiles) != 5 {
		t.Fatalf("expected 5 Duo/Carry/Standby/Companion exit profiles, got %d", len(profiles))
	}
	if !profiles[StrategyIDSLV2CTA4hLong].ChandelierTrailing ||
		!profiles[StrategyIDSLV3Trend2hShort].ChandelierTrailing ||
		!profiles[StrategyIDSLV4Carry4hLong].ChandelierTrailing ||
		!profiles[StrategyIDSLV5Pullback1hShort].ChandelierTrailing {
		t.Fatalf("expected ChandelierTrailing=true on all 4 sleeves")
	}
	if profiles[StrategyIDSLV4Carry4hLong].MaxHoldingDuration != 96*time.Hour {
		t.Fatalf("expected SLV4 MaxHoldingDuration=96h, got %v", profiles[StrategyIDSLV4Carry4hLong].MaxHoldingDuration)
	}
	if profiles[StrategyIDSLV5Pullback1hShort].MaxHoldingDuration != 48*time.Hour {
		t.Fatalf("expected SLV5 MaxHoldingDuration=48h, got %v", profiles[StrategyIDSLV5Pullback1hShort].MaxHoldingDuration)
	}

	guard := NewStoplossGuard(StoplossGuardConfig{
		TradeLimit:   3,
		Lookback:     24 * time.Hour,
		StopDuration: 12 * time.Hour,
	})
	base := time.Date(2026, 10, 1, 0, 0, 0, 0, time.UTC)
	guard.RecordStopLoss(base)
	guard.RecordStopLoss(base.Add(2 * time.Hour))
	if paused, _ := guard.IsPaused(base.Add(3 * time.Hour)); paused {
		t.Fatalf("should not pause before TradeLimit=3")
	}
	guard.RecordStopLoss(base.Add(4 * time.Hour))
	if paused, until := guard.IsPaused(base.Add(5 * time.Hour)); !paused || !until.Equal(base.Add(16*time.Hour)) {
		t.Fatalf("expected StoplossGuard paused until %v, got paused=%v until=%v", base.Add(16*time.Hour), paused, until)
	}
	if paused, _ := guard.IsPaused(base.Add(17 * time.Hour)); paused {
		t.Fatalf("expected StoplossGuard to unpause after stop duration")
	}

	// Out-of-order stop-loss recording must retain newer timestamps inside lookback
	ooo := NewStoplossGuard(StoplossGuardConfig{TradeLimit: 2, Lookback: 24 * time.Hour, StopDuration: 12 * time.Hour})
	ooo.RecordStopLoss(base.Add(14 * time.Minute))
	ooo.RecordStopLoss(base.Add(2 * time.Minute))
	if p, until := ooo.IsPaused(base.Add(20 * time.Minute)); !p || !until.Equal(base.Add(14*time.Minute+12*time.Hour)) {
		t.Fatalf("expected out-of-order StoplossGuard trigger until +12h14m, got paused=%v until=%v", p, until)
	}

	// BuildDuoExitProfiles must retain ALL sleeves even when SLV2_ENABLED=false or SLV4_ENABLED=false (to protect existing open positions across restarts)
	appCfg.Duo.SLV2.Enabled = false
	appCfg.Duo.SLV4.Enabled = false
	profDisabled := BuildDuoExitProfiles(appCfg)
	if len(profDisabled) != 5 || profDisabled[StrategyIDSLV4Carry4hLong].MaxHoldingDuration != 96*time.Hour {
		t.Fatalf("expected all 5 sleeve exit profiles retained when SLV2/SLV4 disabled, got len=%d slv4=%+v",
			len(profDisabled), profDisabled[StrategyIDSLV4Carry4hLong])
	}
}

// TestDuoLookaheadZero mirrors Freqtrade lookahead-analysis: signal and indicators at bar t
// must be bit-identical whether evaluated on prefix [0..t] or inside a longer array [0..N].
func TestDuoLookaheadZero(t *testing.T) {
	cfg := makeDuoEvalConfig()
	now := time.Date(2026, 10, 15, 8, 0, 0, 0, time.UTC)
	full := buildBullCrossBars(300, now.Add(-300*4*time.Hour), 4*time.Hour, 30_000_000)
	crossIdx := findFirstBullCrossIdx(full)
	matureList := now.AddDate(0, 0, -300)

	// Prefix up to crossIdx vs copying exact prefix before mutating future bars heavily
	prefixA := make([]model.Candle, crossIdx)
	copy(prefixA, full[:crossIdx])

	withFuture := make([]model.Candle, len(full))
	copy(withFuture, full)
	for i := crossIdx; i < len(withFuture); i++ {
		withFuture[i].Close = 10.0
		withFuture[i].High = 12.0
		withFuture[i].Low = 9.0
	}

	snap := makeReadySnap("SOLUSDT", now, prefixA[len(prefixA)-1].Close)
	cA := EvaluateSLV2LongCandidate(snap, prefixA, BTCRegimeBull, true, matureList, false, false, cfg)
	cB := EvaluateSLV2LongCandidate(snap, withFuture[:crossIdx], BTCRegimeBull, true, matureList, false, false, cfg)

	if cA.Approved != cB.Approved || cA.Score != cB.Score || cA.EMAFast != cB.EMAFast ||
		cA.EMASlow != cB.EMASlow || cA.EMATrend != cB.EMATrend || cA.ATR14 != cB.ATR14 {
		t.Fatalf("lookahead divergence detected: %+v vs %+v", cA, cB)
	}
}

// TestDuoRecursiveWarmupStability mirrors Freqtrade recursive-analysis:
// 600 startup candles must converge within <0.1% of a 1200-candle history.
func TestDuoRecursiveWarmupStability(t *testing.T) {
	now := time.Date(2026, 10, 15, 8, 0, 0, 0, time.UTC)
	longHist := buildBullCrossBars(1200, now.Add(-1200*4*time.Hour), 4*time.Hour, 25_000_000)
	shortHist := longHist[len(longHist)-SLV2HistoryCap:]

	_, e12Full, _ := calculateEMALastTwo(longHist, 12)
	_, e12Short, _ := calculateEMALastTwo(shortHist, 12)
	_, e36Full, _ := calculateEMALastTwo(longHist, 36)
	_, e36Short, _ := calculateEMALastTwo(shortHist, 36)

	rel12 := math.Abs(e12Full-e12Short) / e12Full
	rel36 := math.Abs(e36Full-e36Short) / e36Full
	if rel12 > 1e-3 || rel36 > 1e-3 {
		t.Fatalf("recursive warmup drift too high with 600-bar cap: rel12=%.6f rel36=%.6f", rel12, rel36)
	}
}

func TestEvaluateSLV4Carry4hLongAndPortfolioProtections(t *testing.T) {
	cfg := makeDuoEvalConfig()
	cfg.SLV4.Enabled = true
	now := time.Date(2026, 11, 4, 8, 0, 0, 0, time.UTC) // Wednesday
	matureList := now.AddDate(0, 0, -220)

	// Build 70 uptrending 4h bars capped near 100, with final bar breaking above 102 on RVOL >= 1.2
	bars := make([]model.Candle, 70)
	for i := range bars {
		openT := now.Add(-time.Duration(len(bars)-i) * 4 * time.Hour)
		closeP := 95.0 + 0.1*float64(i)
		highP := closeP + 0.4
		volUSDT := 6_000_000.0
		if i == len(bars)-1 {
			closeP = 108.0
			highP = 108.5
			volUSDT = 12_000_000.0 // RVOL20 ~= 2.0
		}
		bars[i] = model.Candle{
			OpenTime:        openT,
			CloseTime:       openT.Add(4 * time.Hour),
			Open:            closeP - 0.5,
			High:            highP,
			Low:             closeP - 1.0,
			Close:           closeP,
			QuoteVolumeUSDT: volUSDT,
		}
	}

	snap := makeReadySnap("ENAUSDT", now, 108.0)
	snap.FundingRate = -0.00025

	cand := EvaluateSLV4Carry4hLongCandidate(snap, bars, BTCRegimeChop, true, matureList, false, false, cfg)
	if !cand.Approved || cand.StrategyID != StrategyIDSLV4Carry4hLong || cand.Side != model.SideLong || cand.Score < 8.0 {
		t.Fatalf("expected SLV4 Carry Long approved with normalized score >= 8.0, got %+v", cand)
	}
	snapMin := snap
	snapMin.FundingRate = -0.00010
	candMin := EvaluateSLV4Carry4hLongCandidate(snapMin, bars, BTCRegimeChop, true, matureList, false, false, cfg)
	if !candMin.Approved || candMin.Score < 8.0 || cand.Score <= candMin.Score {
		t.Fatalf("expected SLV4 threshold score >= 8.0 and monotonic in negative carry: min=%.2f mid=%.2f", candMin.Score, cand.Score)
	}

	// Positive funding must reject cleanly
	snapPosFund := snap
	snapPosFund.FundingRate = 0.0001
	rej := EvaluateSLV4Carry4hLongCandidate(snapPosFund, bars, BTCRegimeChop, true, matureList, false, false, cfg)
	if rej.Approved || rej.Reason != "SLV4_FUNDING_NOT_NEGATIVE_ENOUGH" {
		t.Fatalf("expected SLV4_FUNDING_NOT_NEGATIVE_ENOUGH, got %+v", rej)
	}

	// 8H Funding Interval Normalization: -0.00005 at 1h interval equals -0.00040 per 8h and approves with 4x carry score vs -0.0001 at 8h
	snap1h := snap
	snap1h.FundingRate = -0.00005
	snap1h.FundingIntervalHours = 1.0
	cand1h := EvaluateSLV4Carry4hLongCandidate(snap1h, bars, BTCRegimeChop, true, matureList, false, false, cfg)
	if !cand1h.Approved || math.Abs(cand1h.FundingRate-(-0.00040)) > 1e-9 {
		t.Fatalf("expected 1h funding normalized to -0.00040 8h-equiv, got %+v", cand1h)
	}
	if NormalizeFundingRateTo8h(-0.0002, 4.0) != -0.0004 || NormalizeFundingRateTo8h(-0.0002, 0) != -0.0002 {
		t.Fatalf("unexpected NormalizeFundingRateTo8h result")
	}

	// ISO Week Monday 00:00 UTC rollover alignment
	mon := time.Date(2026, 11, 2, 0, 0, 0, 0, time.UTC)
	sun := time.Date(2026, 11, 8, 23, 59, 0, 0, time.UTC)
	nextMon := time.Date(2026, 11, 9, 0, 0, 0, 0, time.UTC)
	if UTCWeekStartEpochDay(now) != UTCWeekStartEpochDay(mon) || UTCWeekStartEpochDay(sun) != UTCWeekStartEpochDay(mon) {
		t.Fatalf("expected Wed and Sun to share Monday week epoch day")
	}
	if UTCWeekStartEpochDay(nextMon) != UTCWeekStartEpochDay(mon)+7 {
		t.Fatalf("expected next Monday to advance week epoch day by +7")
	}

	// Weekly drawdown & Directional cap helpers
	if breached, _ := EvaluateWeeklyDrawdownBreach(false, decimal.NewFromFloat(200), decimal.NewFromFloat(187), -0.06); !breached {
		t.Fatalf("expected -6.5%% weekly drawdown to trip -6%% guard")
	}
	if !IsDirectionalSlotCapReached(model.SideLong, 4, 1, 4) || IsDirectionalSlotCapReached(model.SideShort, 4, 1, 4) {
		t.Fatalf("unexpected directional slot cap behavior")
	}
}

func TestCompareDuoCandidatesAndCycleSlotLimits(t *testing.T) {
	cands := []DuoCandidate{
		{Symbol: "ETHUSDT", StrategyID: StrategyIDSLV4Carry4hLong, Side: model.SideLong, Score: 10.0},
		{Symbol: "BTCUSDT", StrategyID: StrategyIDSLV2CTA4hLong, Side: model.SideLong, Score: 10.0},
		{Symbol: "BTCUSDT", StrategyID: StrategyIDSLV4Carry4hLong, Side: model.SideLong, Score: 10.0},
		{Symbol: "SOLUSDT", StrategyID: StrategyIDSLV3Trend2hShort, Side: model.SideShort, Score: 15.0},
	}
	slices.SortFunc(cands, CompareDuoCandidates)
	if cands[0].Symbol != "SOLUSDT" || cands[1].Symbol != "BTCUSDT" || cands[1].StrategyID != StrategyIDSLV2CTA4hLong || cands[3].Symbol != "ETHUSDT" {
		t.Fatalf("unexpected candidate sort order: %+v", cands)
	}

	if ok, reason, _ := CheckCycleSlotLimits(cands[0], 2, 2, 1, 6, 0, 1, 4, false); ok || reason != "MAX_CYCLE_CAP_REACHED" {
		t.Fatalf("expected MAX_CYCLE_CAP_REACHED, got ok=%v reason=%s", ok, reason)
	}
	if ok, reason, _ := CheckCycleSlotLimits(cands[0], 0, 2, 6, 6, 3, 3, 4, false); ok || reason != "MAX_SLOTS_REACHED" {
		t.Fatalf("expected MAX_SLOTS_REACHED, got ok=%v reason=%s", ok, reason)
	}
	if ok, reason, _ := CheckCycleSlotLimits(cands[0], 0, 2, 4, 6, 0, 4, 4, false); ok || reason != "MAX_DIRECTIONAL_SLOTS_REACHED" {
		t.Fatalf("expected MAX_DIRECTIONAL_SLOTS_REACHED, got ok=%v reason=%s", ok, reason)
	}
	if ok, reason, _ := CheckCycleSlotLimits(cands[0], 0, 2, 2, 6, 1, 1, 4, true); ok || reason != "SYMBOL_ALREADY_ACTIVE" {
		t.Fatalf("expected SYMBOL_ALREADY_ACTIVE, got ok=%v reason=%s", ok, reason)
	}
	if ok, reason, _ := CheckCycleSlotLimits(cands[0], 0, 2, 2, 6, 1, 1, 4, false); !ok || reason != "" {
		t.Fatalf("expected allowed=true, got ok=%v reason=%s", ok, reason)
	}
}

func TestEvaluateSLV5Pullback1hShortCandidate_And_StandbyGate(t *testing.T) {
	now := time.Date(2026, 6, 10, 12, 0, 0, 0, time.UTC)
	evalCfg := makeDuoEvalConfig()
	if evalCfg.SLV5.Enabled {
		t.Fatalf("expected SLV5 default Enabled=false so live behavior is untouched")
	}
	evalCfg.SLV5.Enabled = true

	// Build clean downtrending 4H series (70 bars) -> EMA20 < EMA50, ER20 >= 0.22, Close < EMA20.
	sym4h := make([]model.Candle, 70)
	for i := range sym4h {
		px := 200.0 - float64(i)*1.2
		sym4h[i] = model.Candle{
			OpenTime:        now.Add(time.Duration(i-70) * 4 * time.Hour),
			CloseTime:       now.Add(time.Duration(i-69)*4*time.Hour - time.Millisecond),
			Open:            px + 0.5,
			High:            px + 1.0,
			Low:             px - 1.0,
			Close:           px,
			QuoteVolumeUSDT: 20_000_000,
		}
	}

	// Build 210 1H bars: steady decline for 206 bars, mild 3-bar pullback touching EMA20 (staying <= EMA50),
	// then breakdown bar closing red below previous bar low and below EMA20 with RVOL20 >= 1.1.
	sym1h := make([]model.Candle, 210)
	for i := 0; i < 206; i++ {
		px := 150.0 - float64(i)*0.25
		sym1h[i] = model.Candle{
			OpenTime:        now.Add(time.Duration(i-210) * time.Hour),
			CloseTime:       now.Add(time.Duration(i-209)*time.Hour - time.Millisecond),
			Open:            px + 0.3,
			High:            px + 0.6,
			Low:             px - 0.6,
			Close:           px,
			QuoteVolumeUSDT: 2_000_000,
		}
	}
	emaTail, okTail := calculateEMASeriesTail(sym1h[:206], 20, 1)
	if !okTail {
		t.Fatalf("failed warmup EMA20")
	}
	basePx := sym1h[205].Close
	// Bar 206..208: gentle bounce touching EMA20 (~emaTail[0]) without closing above EMA50.
	for j := 0; j < 3; j++ {
		idx := 206 + j
		px := basePx + 0.3*float64(j+1)
		hi := math.Max(px+0.4, emaTail[0]*1.001)
		sym1h[idx] = model.Candle{
			OpenTime:        now.Add(time.Duration(idx-210) * time.Hour),
			CloseTime:       now.Add(time.Duration(idx-209)*time.Hour - time.Millisecond),
			Open:            px - 0.1,
			High:            hi,
			Low:             px - 0.3,
			Close:           px,
			QuoteVolumeUSDT: 2_200_000,
		}
	}
	// Bar 209 (trigger): red breakdown close < sym1h[208].Low and < EMA20 with volume boost.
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

	snap := makeReadySnap("SOLUSDT", now, trigClose)
	listTime := now.AddDate(-1, 0, 0)

	// Must block when BTC 4H regime is unavailable or BULL.
	invalidCand := EvaluateSLV5Pullback1hShortCandidate(snap, sym1h, sym4h, BTCRegimeChop, false, listTime, false, false, evalCfg)
	if invalidCand.Approved || invalidCand.Reason != "BTC_4H_REGIME_UNAVAILABLE" {
		t.Fatalf("expected SLV5 blocked when BTC regime unavailable, got %+v", invalidCand)
	}
	bullCand := EvaluateSLV5Pullback1hShortCandidate(snap, sym1h, sym4h, BTCRegimeBull, true, listTime, false, false, evalCfg)
	if bullCand.Approved || bullCand.Reason != "SLV5_BTC_4H_BULL_BLOCKED" {
		t.Fatalf("expected SLV5 blocked in BTC BULL regime, got %+v", bullCand)
	}

	// Must approve in BTC CHOP regime.
	chopCand := EvaluateSLV5Pullback1hShortCandidate(snap, sym1h, sym4h, BTCRegimeChop, true, listTime, false, false, evalCfg)
	if !chopCand.Approved || chopCand.Side != model.SideShort || chopCand.SLATRMultiplierOverride < 1.3 {
		t.Fatalf("expected SLV5 approved in BTC CHOP regime, got %+v", chopCand)
	}

	// BuildDuoOrderIntent applies 0.50 RiskScale for SLV5 vs 1.0 for base sleeves.
	intent, okIntent, intentReason := BuildDuoOrderIntent(chopCand, snap, decimal.NewFromInt(1000), decimal.NewFromInt(1000), evalCfg)
	if !okIntent {
		t.Fatalf("BuildDuoOrderIntent failed: %s", intentReason)
	}
	// Expected risk ~ 0.5% * 1000 = $5 => qty * slDist ~ $5.
	actualSLDist := intent.SLPrice.Sub(intent.LimitPrice)
	if impliedRisk := intent.Qty.Mul(actualSLDist); impliedRisk.GreaterThan(decimal.NewFromFloat(6.0)) {
		t.Fatalf("expected 0.5x risk scale (~$5), got qty=%s slDist=%s impliedRisk=%s", intent.Qty, actualSLDist, impliedRisk)
	}

	// Standby gate and base-over-standby cycle priority checks.
	if okSB, reasonSB := CanEvaluateStandbySleeve(evalCfg.SLV5, 2, now.Add(-24*time.Hour), now); okSB || reasonSB != "STANDBY_BASE_SLOTS_BUSY" {
		t.Fatalf("expected standby gate blocked when baseSlots=2, got ok=%v reason=%s", okSB, reasonSB)
	}
	if okSB, reasonSB := CanEvaluateStandbySleeve(evalCfg.SLV5, 1, now.Add(-12*time.Hour), now); okSB || reasonSB != "STANDBY_IDLE_WINDOW_NOT_MET" {
		t.Fatalf("expected standby gate blocked when idle=12h < 18h, got ok=%v reason=%s", okSB, reasonSB)
	}
	if okSB, _ := CanEvaluateStandbySleeve(evalCfg.SLV5, 1, now.Add(-18*time.Hour), now); !okSB {
		t.Fatalf("expected standby gate allowed at exact 18h idle & baseSlots=1")
	}
	if okOwn, ownReason, _ := CheckStandbyOwnSlotLimit(chopCand, 2, evalCfg); okOwn || ownReason != "STANDBY_MAX_OWN_SLOTS_REACHED" {
		t.Fatalf("expected STANDBY_MAX_OWN_SLOTS_REACHED at 2 own slots, got ok=%v reason=%s", okOwn, ownReason)
	}
	baseCand := DuoCandidate{Symbol: "BTCUSDT", StrategyID: StrategyIDSLV2CTA4hLong, Score: 1.0}
	if CompareDuoCandidates(baseCand, chopCand) >= 0 {
		t.Fatalf("expected base sleeve to outrank SLV5 regardless of raw score")
	}

	nanSnap := snap
	nanSnap.FundingRate = math.NaN()
	if nanCand := EvaluateSLV5Pullback1hShortCandidate(nanSnap, sym1h, sym4h, BTCRegimeChop, true, listTime, false, false, evalCfg); nanCand.Approved || nanCand.Reason != "INVALID_FUNDING_RATE" {
		t.Fatalf("expected SLV5 NaN funding rejected with INVALID_FUNDING_RATE, got %+v", nanCand)
	}

	// Verify SLV5 respects custom SLATRMultiplier floor above 1.3.
	highFloorCfg := evalCfg
	highFloorCfg.SLV5.SLATRMultiplier = 2.4
	floorCand := EvaluateSLV5Pullback1hShortCandidate(snap, sym1h, sym4h, BTCRegimeChop, true, listTime, false, false, highFloorCfg)
	if !floorCand.Approved || floorCand.SLATRMultiplierOverride < 2.4 {
		t.Fatalf("expected SLV5 SLATRMultiplierOverride >= 2.4 when configured, got %+v", floorCand)
	}

	// Verify RiskScale multiplication is clamped by MaxEffectiveRiskPerTradePct.
	cappedCfg := evalCfg
	cappedCfg.Sizing.RiskPerTradePct = decimal.NewFromFloat(0.01)
	cappedCfg.MaxEffectiveRiskPerTradePct = 0.015
	cappedCfg.SLV5.RiskScale = 3.0
	cappedCand := EvaluateSLV5Pullback1hShortCandidate(snap, sym1h, sym4h, BTCRegimeChop, true, listTime, false, false, cappedCfg)
	if !cappedCand.Approved {
		t.Fatalf("expected cappedCand approved, got %+v", cappedCand)
	}
	cappedIntent, okCapped, cappedReason := BuildDuoOrderIntent(cappedCand, snap, decimal.NewFromInt(1000), decimal.NewFromInt(1000), cappedCfg)
	if !okCapped {
		t.Fatalf("BuildDuoOrderIntent failed for cappedCfg: %s", cappedReason)
	}
	cappedRisk := cappedIntent.Qty.Mul(cappedIntent.SLPrice.Sub(cappedIntent.LimitPrice))
	if cappedRisk.GreaterThan(decimal.NewFromFloat(15.5)) || cappedRisk.LessThan(decimal.NewFromFloat(12.0)) {
		t.Fatalf("expected RiskScale=3.0 clamped to MaxEffectiveRiskPerTradePct (1.5%% = $15), got qty=%s risk=%s", cappedIntent.Qty, cappedRisk)
	}
}

func TestEvaluateSLV2AndSLV3_ConditionalReentryExtremeBars(t *testing.T) {
	// Build 220 4h bars trending gently down then crossing up around bar 200 and continuing higher to bar 219.
	n := 220
	bars := make([]model.Candle, n)
	baseT := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	for i := 0; i < n; i++ {
		var closePx float64
		switch {
		case i < 185:
			closePx = 100.0 - float64(i)*0.02
		case i < 205:
			closePx = 96.0 + float64(i-185)*0.6
		default:
			// Consolidate briefly under peak then break out sharply on final bar.
			closePx = 107.0 + float64(i-205)*0.05
		}
		if i == n-1 {
			closePx = 115.0
		}
		bars[i] = model.Candle{
			OpenTime:        baseT.Add(time.Duration(i) * 4 * time.Hour),
			CloseTime:       baseT.Add(time.Duration(i+1)*4*time.Hour - time.Millisecond),
			Open:            closePx - 0.1,
			High:            closePx + 0.2,
			Low:             closePx - 0.3,
			Close:           closePx,
			QuoteVolumeUSDT: 30_000_000,
		}
	}

	epStart, okEp := findCurrentEMAEpisodeOpenTime(bars, 12, 36, true)
	if !okEp || epStart.IsZero() {
		t.Fatalf("expected valid bullish EMA12/36 episode start")
	}

	evalNow := bars[n-1].CloseTime.Add(time.Millisecond)
	listTime := baseT.AddDate(-1, 0, 0)
	cfg := EvaluatorConfig{
		CandleDuration:    15 * time.Minute,
		MaxBookStaleness:  30 * time.Second,
		MaxMarkStaleness:  30 * time.Second,
		MaxDataStaleness:  30 * time.Second,
		MaxSpreadPct:      0.15,
		MinListingAgeDays: 180,
		SLV2: DuoSleeveConfig{
			Enabled:            true,
			MinVolume24hUSDT:   100_000_000,
			MinER20:            0.15,
			EMAFast:            12,
			EMASlow:            36,
			EMATrend:           200,
			BlockBTC4hBear:     true,
			SLATRMultiplier:    2.8,
			MaxSLDistancePct:   0.12,
			CooldownMinutes:    480,
			ReentryExtremeBars: 20,
			EntryOrderType:     "MARKET",
		},
	}

	snap := makeReadySnap("SOLUSDT", evalNow, 115.0)
	// 1. Prior exit BEFORE episode start -> must reject (not a re-entry in this episode)
	snap.LastExitTime = epStart.Add(-8 * time.Hour)
	cBefore := EvaluateSLV2LongCandidate(snap, bars, BTCRegimeChop, true, listTime, false, false, cfg)
	if cBefore.Approved || cBefore.Reason != "SLV2_NO_4H_EMA_CROSS" {
		t.Fatalf("expected SLV2_NO_4H_EMA_CROSS when LastExitTime preceded EMA episode, got %+v", cBefore)
	}

	// 2. Prior exit AFTER episode start (and past 8h cooldown) + new 20-bar high -> must approve as REENTRY
	snap.LastExitTime = evalNow.Add(-12 * time.Hour)
	if snap.LastExitTime.Before(epStart) {
		snap.LastExitTime = epStart.Add(4 * time.Hour)
	}
	cAfter := EvaluateSLV2LongCandidate(snap, bars, BTCRegimeChop, true, listTime, false, false, cfg)
	if !cAfter.Approved || !strings.Contains(cAfter.SubReason, "4H_REENTRY_HIGH20_") {
		t.Fatalf("expected approved 4H_REENTRY_HIGH20_ candidate, got %+v", cAfter)
	}

	// 3. ReentryExtremeBars=0 (default event mode) must reject the same bar
	cfgOff := cfg
	cfgOff.SLV2.ReentryExtremeBars = 0
	cOff := EvaluateSLV2LongCandidate(snap, bars, BTCRegimeChop, true, listTime, false, false, cfgOff)
	if cOff.Approved || cOff.Reason != "SLV2_NO_4H_EMA_CROSS" {
		t.Fatalf("expected default event mode (ReentryExtremeBars=0) to reject non-cross bar, got %+v", cOff)
	}

	// 4. Sleeve own-slot cap (e.g. SLV4_MAX_OWN_SLOTS=2) enforces limit without blocking other sleeves.
	cfgCap := EvaluatorConfig{SLV4: DuoSleeveConfig{MaxOwnSlots: 2}}
	slv4Cand := DuoCandidate{Symbol: "BTCUSDT", StrategyID: StrategyIDSLV4Carry4hLong}
	slv2Cand := DuoCandidate{Symbol: "ETHUSDT", StrategyID: StrategyIDSLV2CTA4hLong}
	if ok1, _, _ := CheckSleeveOwnSlotLimit(slv4Cand, 1, cfgCap); !ok1 {
		t.Fatalf("expected SLV4 with 1 active slot under MaxOwnSlots=2 to be allowed")
	}
	if ok2, reason2, _ := CheckSleeveOwnSlotLimit(slv4Cand, 2, cfgCap); ok2 || reason2 != "SLEEVE_MAX_OWN_SLOTS_REACHED" {
		t.Fatalf("expected SLEEVE_MAX_OWN_SLOTS_REACHED at active=2, got ok=%v reason=%s", ok2, reason2)
	}
	if okOther, _, _ := CheckSleeveOwnSlotLimit(slv2Cand, 2, cfgCap); !okOther {
		t.Fatalf("expected SLV2 unaffected by SLV4 MaxOwnSlots=2")
	}
}

func TestEvaluateDuo_PopulatesCloseAndBarOpenBeforeEarlyReturns(t *testing.T) {
	now := time.Date(2026, 6, 10, 12, 0, 0, 0, time.UTC)
	listTime := now.AddDate(-1, 0, 0)
	evalCfg := makeDuoEvalConfig()
	evalCfg.SLV2.MinER20 = 0.99
	evalCfg.SLV3.MinER20 = 0.99
	evalCfg.SLV4.Enabled = true
	evalCfg.SLV4.MinRVOL20 = 50.0
	evalCfg.SLV5.Enabled = true
	evalCfg.SLV5.MinER20 = 0.99

	makeBars := func(count int, dur time.Duration, basePx float64) []model.Candle {
		out := make([]model.Candle, count)
		for i := range out {
			px := basePx + float64(i%3)*0.5
			openT := now.Add(time.Duration(i-count) * dur)
			out[i] = model.Candle{
				OpenTime:        openT,
				CloseTime:       openT.Add(dur - time.Millisecond),
				Open:            px - 0.1,
				High:            px + 0.5,
				Low:             px - 0.5,
				Close:           px,
				QuoteVolumeUSDT: 30_000_000,
			}
		}
		return out
	}

	bars4h := makeBars(210, 4*time.Hour, 100.0)
	bars2h := makeBars(210, 2*time.Hour, 200.0)
	bars1h := makeBars(210, time.Hour, 300.0)

	snap := makeReadySnap("TESTUSDT", now, bars2h[len(bars2h)-1].Close)
	snap.FundingRate = -0.0005

	c2 := EvaluateSLV2LongCandidate(snap, bars4h, BTCRegimeChop, true, listTime, false, false, evalCfg)
	if c2.Reason != "SLV2_LOW_ER20" {
		t.Fatalf("expected SLV2_LOW_ER20, got %+v", c2)
	}
	if !c2.BarOpenUTC.Equal(bars4h[len(bars4h)-1].OpenTime) || c2.Close != bars4h[len(bars4h)-1].Close {
		t.Fatalf("expected SLV2 meta (%v, %v), got (%v, %v)", bars4h[len(bars4h)-1].OpenTime, bars4h[len(bars4h)-1].Close, c2.BarOpenUTC, c2.Close)
	}

	c3 := EvaluateSLV3ShortCandidate(snap, bars2h, listTime, false, false, evalCfg)
	if c3.Reason != "SLV3_LOW_ER20" {
		t.Fatalf("expected SLV3_LOW_ER20, got %+v", c3)
	}
	if !c3.BarOpenUTC.Equal(bars2h[len(bars2h)-1].OpenTime) || c3.Close != bars2h[len(bars2h)-1].Close {
		t.Fatalf("expected SLV3 meta (%v, %v), got (%v, %v)", bars2h[len(bars2h)-1].OpenTime, bars2h[len(bars2h)-1].Close, c3.BarOpenUTC, c3.Close)
	}

	c4 := EvaluateSLV4Carry4hLongCandidate(snap, bars4h, BTCRegimeChop, true, listTime, false, false, evalCfg)
	if c4.Reason != "SLV4_LOW_RVOL20" {
		t.Fatalf("expected SLV4_LOW_RVOL20, got %+v", c4)
	}
	if !c4.BarOpenUTC.Equal(bars4h[len(bars4h)-1].OpenTime) || c4.Close != bars4h[len(bars4h)-1].Close {
		t.Fatalf("expected SLV4 meta (%v, %v), got (%v, %v)", bars4h[len(bars4h)-1].OpenTime, bars4h[len(bars4h)-1].Close, c4.BarOpenUTC, c4.Close)
	}

	c5 := EvaluateSLV5Pullback1hShortCandidate(snap, bars1h, bars4h, BTCRegimeChop, true, listTime, false, false, evalCfg)
	if c5.Reason != "SLV5_LOW_4H_ER20" {
		t.Fatalf("expected SLV5_LOW_4H_ER20, got %+v", c5)
	}
	if !c5.BarOpenUTC.Equal(bars1h[len(bars1h)-1].OpenTime) || c5.Close != bars1h[len(bars1h)-1].Close {
		t.Fatalf("expected SLV5 1h meta (%v, %v), got (%v, %v)", bars1h[len(bars1h)-1].OpenTime, bars1h[len(bars1h)-1].Close, c5.BarOpenUTC, c5.Close)
	}
	if c5.ER20 <= 0 {
		t.Fatalf("expected SLV5 ER20 populated before early return, got %v", c5.ER20)
	}
}

func TestDuoIdentityFallback_And_SleeveLookupBehavior(t *testing.T) {
	appCfg, err := config.LoadConfigFile("")
	if err != nil {
		t.Fatalf("LoadConfigFile: %v", err)
	}
	evalCfg := FromAppConfig(*appCfg)
	evalCfg.Sizing.RiskPerTradePct = decimal.NewFromFloat(0.01)
	evalCfg.SLV2.SLATRMultiplier = 2.1
	evalCfg.SLV2.EntryOrderType = "MARKET"
	evalCfg.SLV2.MaxOwnSlots = 1
	evalCfg.SLV3.SLATRMultiplier = 3.1
	evalCfg.SLV3.EntryOrderType = "LIMIT"
	evalCfg.SLV3.MaxOwnSlots = 2
	evalCfg.SLV4.SLATRMultiplier = 2.4
	evalCfg.SLV4.EntryOrderType = "MARKET"
	evalCfg.SLV4.MaxOwnSlots = 3
	evalCfg.SLV5.SLATRMultiplier = 1.9
	evalCfg.SLV5.EntryOrderType = "MARKET"
	evalCfg.SLV5.MaxOwnSlots = 4

	now := time.Date(2026, 6, 10, 12, 0, 0, 0, time.UTC)
	snap := makeReadySnap("SOLUSDT", now, 100.0)
	eq := decimal.NewFromFloat(500.0)

	// Canonical IDs (trimmed/case-insensitive) succeed; empty "" and unknown IDs fail closed during sizing.
	cases := []struct {
		id         string
		wantFail   bool
		wantSL     float64
		wantType   string
		wantOwn    int
		wantNorm   string
		wantReason string
	}{
		{StrategyIDSLV2CTA4hLong, false, 2.1, "MARKET", 1, StrategyIDSLV2CTA4hLong, "SIGNAL_APPROVED"},
		{"  slv2_cta4h_l_100m  ", false, 2.1, "MARKET", 1, "slv2_cta4h_l_100m", "SIGNAL_APPROVED"},
		{StrategyIDSLV3Trend2hShort, false, 3.1, "LIMIT", 2, StrategyIDSLV3Trend2hShort, "SIGNAL_APPROVED"},
		{StrategyIDSLV4Carry4hLong, false, 2.4, "MARKET", 3, StrategyIDSLV4Carry4hLong, "SIGNAL_APPROVED"},
		{StrategyIDSLV5Pullback1hShort, false, 1.9, "MARKET", 4, StrategyIDSLV5Pullback1hShort, "SIGNAL_APPROVED"},
		{"", true, 0, "", 0, StrategyIDUnknown, "UNKNOWN_STRATEGY_ID"},
		{"CUSTOM_UNKNOWN", true, 0, "", 0, "CUSTOM_UNKNOWN", "UNKNOWN_STRATEGY_ID"},
	}

	for _, tc := range cases {
		cand := DuoCandidate{
			Symbol:     "SOLUSDT",
			Side:       model.SideLong,
			StrategyID: tc.id,
			Close:      100.0,
			ATR14:      1.0,
			Approved:   true,
		}
		_, slPrice, _, _, okEst := EstimateDuoPreSizingSL(cand, snap, evalCfg)
		intent, okIntent, reason, sub := BuildDuoOrderIntentDetailed(cand, snap, eq, eq, evalCfg)
		if tc.wantFail {
			if okEst || okIntent || reason != tc.wantReason || sub != tc.wantNorm {
				t.Fatalf("id=%q: expected fail-closed (%s, %s), got okEst=%v okIntent=%v reason=%s sub=%s",
					tc.id, tc.wantReason, tc.wantNorm, okEst, okIntent, reason, sub)
			}
		} else {
			if !okEst {
				t.Fatalf("EstimateDuoPreSizingSL(%q) returned false", tc.id)
			}
			if !okIntent {
				t.Fatalf("BuildDuoOrderIntentDetailed(%q) failed: %s (%s)", tc.id, reason, sub)
			}
			if intent.EntryOrderType != tc.wantType || intent.StrategyID != tc.wantNorm {
				t.Fatalf("id=%q: got type=%s norm=%s, want type=%s norm=%s", tc.id, intent.EntryOrderType, intent.StrategyID, tc.wantType, tc.wantNorm)
			}
			// SLV2/4/5 MARKET use BestAsk=100.01 (sl ~ 100.01 - wantSL); SLV3 LIMIT uses Close=100.0 (sl ~ 100.0 - wantSL).
			slDiff := 100.0 - slPrice
			if tc.wantType == "MARKET" {
				slDiff = 100.01 - slPrice
			}
			if math.Abs(slDiff-tc.wantSL) > 0.05 {
				t.Fatalf("id=%q: expected SL dist ~%.2f, got %.4f (slPrice=%.4f)", tc.id, tc.wantSL, slDiff, slPrice)
			}
		}
		if tc.wantOwn > 0 {
			if okOwn, ownReason, _ := CheckSleeveOwnSlotLimit(cand, tc.wantOwn, evalCfg); okOwn || ownReason != "SLEEVE_MAX_OWN_SLOTS_REACHED" {
				t.Fatalf("id=%q: expected SLEEVE_MAX_OWN_SLOTS_REACHED at %d, got ok=%v reason=%s", tc.id, tc.wantOwn, okOwn, ownReason)
			}
		} else {
			if okOwn, _, _ := CheckSleeveOwnSlotLimit(cand, 100, evalCfg); !okOwn {
				t.Fatalf("id=%q: expected no MaxOwnSlots cap for empty/unknown ID", tc.id)
			}
		}
		filter := SleeveSlotFilter(tc.id)
		if !filter(tc.wantNorm) {
			t.Fatalf("SleeveSlotFilter(%q) failed to match %q", tc.id, tc.wantNorm)
		}
	}

	// Disabled all sleeves still retains all 4 exit profiles for open-position protection.
	appCfg.Duo.SLV2.Enabled = false
	appCfg.Duo.SLV3.Enabled = false
	appCfg.Duo.SLV4.Enabled = false
	appCfg.Duo.SLV5.Enabled = false
	profiles := BuildDuoExitProfiles(appCfg)
	if len(profiles) != 5 {
		t.Fatalf("expected 5 exit profiles even with all sleeves disabled, got %d", len(profiles))
	}
}

func TestEvaluatePortfolioCandidateGate_And_IsMarketBaseEntry(t *testing.T) {
	now := time.Date(2026, 6, 10, 12, 0, 0, 0, time.UTC)
	cfg := makeDuoEvalConfig()
	cfg.MaxSlots = 6
	cfg.MaxDirectionalSlots = 4
	cfg.MaxEntriesPerCycle = 2
	cfg.SLV5.Enabled = true
	cfg.SLV5.StandbyMaxBaseSlots = 1
	cfg.SLV5.StandbyMinIdle = 18 * time.Hour
	cfg.SLV5.StandbyMaxOwnSlots = 1
	cfg.SLV3.MaxOwnSlots = 1

	slv5Cand := DuoCandidate{Symbol: "BTCUSDT", Side: model.SideShort, StrategyID: StrategyIDSLV5Pullback1hShort}
	baseIn := PortfolioGateInput{
		Now:               now,
		LastBaseEntryTime: now.Add(-20 * time.Hour),
	}

	in := baseIn
	in.BaseAcceptedInCycle = true
	if ok, r, _ := EvaluatePortfolioCandidateGate(slv5Cand, in, cfg); ok || r != "STANDBY_IDLE_WINDOW_NOT_MET" {
		t.Fatalf("expected same-cycle base suppression, got ok=%v r=%s", ok, r)
	}

	in = baseIn
	in.ActiveStandbySlots = 1
	if ok, r, _ := EvaluatePortfolioCandidateGate(slv5Cand, in, cfg); ok || r != "STANDBY_MAX_OWN_SLOTS_REACHED" {
		t.Fatalf("expected STANDBY_MAX_OWN_SLOTS_REACHED, got ok=%v r=%s", ok, r)
	}

	slv3Cand := DuoCandidate{Symbol: "SOLUSDT", Side: model.SideShort, StrategyID: StrategyIDSLV3Trend2hShort}
	in = baseIn
	in.HasActiveOwnSlots = true
	in.ActiveOwnSlots = 1
	if ok, r, _ := EvaluatePortfolioCandidateGate(slv3Cand, in, cfg); ok || r != "SLEEVE_MAX_OWN_SLOTS_REACHED" {
		t.Fatalf("expected SLEEVE_MAX_OWN_SLOTS_REACHED, got ok=%v r=%s", ok, r)
	}

	in.ActiveOwnSlots = 0
	in.AcceptedInCycle = 2
	if ok, r, _ := EvaluatePortfolioCandidateGate(slv3Cand, in, cfg); ok || r != "MAX_CYCLE_CAP_REACHED" {
		t.Fatalf("expected MAX_CYCLE_CAP_REACHED, got ok=%v r=%s", ok, r)
	}

	in.AcceptedInCycle = 0
	if ok, r, _ := EvaluatePortfolioCandidateGate(slv3Cand, in, cfg); !ok || r != "" {
		t.Fatalf("expected gate approval, got ok=%v r=%s", ok, r)
	}

	if !IsMarketBaseEntry(StrategyIDSLV2CTA4hLong, "market") || IsMarketBaseEntry(StrategyIDSLV3Trend2hShort, "LIMIT") || IsMarketBaseEntry(StrategyIDSLV5Pullback1hShort, "MARKET") {
		t.Fatalf("unexpected IsMarketBaseEntry behavior")
	}
}
