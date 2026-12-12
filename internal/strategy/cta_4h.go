package strategy

import (
	"fmt"
	"math"
	"sort"
	"strings"
	"time"

	"github.com/shopspring/decimal"
	"trml/internal/broker/protection"
	"trml/internal/config"
	"trml/internal/indicator"
	"trml/internal/model"
)

const (
	// SLV2HistoryCap retains 600 completed 4h bars (100 days) so 4h EMA200 converges cleanly.
	SLV2HistoryCap = 600
	// SLV3HistoryCap retains 600 completed 2h bars (50 days) so 2h EMA200 converges cleanly.
	SLV3HistoryCap = 600
	// SLV5HistoryCap retains 600 completed 1h bars (25 days) so 1h EMA/ATR/RVOL converge cleanly.
	SLV5HistoryCap = 600
)

// BTC4hRegime classifies BTC 4h macro trend state for SLV2's BEAR filter.
type BTC4hRegime int8

const (
	BTCRegimeBear BTC4hRegime = -1
	BTCRegimeChop BTC4hRegime = 0
	BTCRegimeBull BTC4hRegime = 1
)

func (r BTC4hRegime) String() string {
	switch r {
	case BTCRegimeBull:
		return "BULL"
	case BTCRegimeBear:
		return "BEAR"
	default:
		return "CHOP"
	}
}

// DuoCandidate holds the deterministic causal signal output for SLV2 (4h Long) or SLV3 (2h Short).
type DuoCandidate struct {
	Symbol                  string
	Side                    model.Side
	StrategyID              string
	Score                   float64
	Close                   float64
	ATR14                   float64
	EMAFast                 float64
	EMASlow                 float64
	EMATrend                float64
	ER20                    float64
	Vol24hUSDT              float64
	FundingRate             float64
	SLATRMultiplierOverride float64
	BarOpenUTC              time.Time
	Approved                bool
	Reason                  string
	SubReason               string
}

func normalizeBoundaryTime(t time.Time) time.Time {
	if !t.IsZero() && t.UnixMilli()%1000 == 999 {
		return t.Add(time.Millisecond)
	}
	return t
}

// Is4HourCloseTimestamp reports whether t falls on an exact UTC 4h bar boundary.
func Is4HourCloseTimestamp(t time.Time) bool {
	if t.IsZero() {
		return false
	}
	norm := normalizeBoundaryTime(t).UTC()
	return norm.Hour()%4 == 0 && norm.Minute() == 0 && norm.Second() == 0
}

// Is2HourCloseTimestamp reports whether t falls on an exact UTC 2h bar boundary.
func Is2HourCloseTimestamp(t time.Time) bool {
	if t.IsZero() {
		return false
	}
	norm := normalizeBoundaryTime(t).UTC()
	return norm.Hour()%2 == 0 && norm.Minute() == 0 && norm.Second() == 0
}

// Is1HourCloseTimestamp reports whether t falls on an exact UTC 1h bar boundary.
func Is1HourCloseTimestamp(t time.Time) bool {
	if t.IsZero() {
		return false
	}
	norm := normalizeBoundaryTime(t).UTC()
	return norm.Minute() == 0 && norm.Second() == 0
}

type intervalResampleBucket struct {
	candle   model.Candle
	count    int
	seenOpen map[int64]bool
}

func resampleCompletedIntervalStrict(candles []model.Candle, targetDur, expectedSubStep time.Duration) []model.Candle {
	if len(candles) == 0 || targetDur <= 0 {
		return nil
	}
	if expectedSubStep > 0 && expectedSubStep > targetDur {
		return nil
	}
	bucketSecs := int64(targetDur / time.Second)
	if bucketSecs <= 0 {
		return nil
	}

	requiredBars := 0
	if expectedSubStep > 0 && expectedSubStep < targetDur && (targetDur%expectedSubStep == 0) {
		requiredBars = int(targetDur / expectedSubStep)
	}

	var inferredStep time.Duration
	var prevOpen time.Time
	for _, c := range candles {
		ref := c.OpenTime
		if ref.IsZero() {
			ref = c.CloseTime
		}
		if ref.IsZero() {
			continue
		}
		if !prevOpen.IsZero() && ref.After(prevOpen) {
			step := ref.Sub(prevOpen)
			if inferredStep == 0 || step < inferredStep {
				inferredStep = step
			}
		}
		prevOpen = ref
	}

	estBuckets := len(candles)/4 + 1
	if requiredBars > 4 {
		estBuckets = len(candles)/requiredBars + 1
	}
	buckets := make(map[int64]*intervalResampleBucket, estBuckets)
	keys := make([]int64, 0, estBuckets)

	for _, c := range candles {
		ref := c.OpenTime
		if ref.IsZero() {
			ref = c.CloseTime
		}
		if ref.IsZero() || !isFinitePositive(c.Open) || !isFinitePositive(c.High) ||
			!isFinitePositive(c.Low) || !isFinitePositive(c.Close) || c.Low > c.High {
			continue
		}
		volBase := c.VolumeBase
		if !isFiniteFloat(volBase) || volBase < 0 {
			volBase = 0
		}
		quoteVol := c.QuoteVolumeUSDT
		if !isFiniteFloat(quoteVol) || quoteVol < 0 {
			quoteVol = 0
		}
		takerQuote := c.TakerBuyQuoteUSDT
		if !isFiniteFloat(takerQuote) || takerQuote < 0 {
			takerQuote = 0
		}

		bucketKey := (ref.UTC().Unix() / bucketSecs) * bucketSecs
		cClose := c.CloseTime
		if cClose.IsZero() && inferredStep > 0 {
			cClose = c.OpenTime.Add(inferredStep)
		}

		b, ok := buckets[bucketKey]
		if !ok {
			openT := time.Unix(bucketKey, 0).UTC()
			capSeen := 4
			if requiredBars > capSeen {
				capSeen = requiredBars
			}
			b = &intervalResampleBucket{
				candle: model.Candle{
					OpenTime:          openT,
					CloseTime:         cClose,
					Open:              c.Open,
					High:              c.High,
					Low:               c.Low,
					Close:             c.Close,
					VolumeBase:        volBase,
					QuoteVolumeUSDT:   quoteVol,
					TakerBuyQuoteUSDT: takerQuote,
				},
				seenOpen: make(map[int64]bool, capSeen),
			}
			if !c.OpenTime.IsZero() {
				b.seenOpen[c.OpenTime.UTC().UnixMilli()] = true
			}
			b.count = 1
			buckets[bucketKey] = b
			keys = append(keys, bucketKey)
			continue
		}

		if !c.OpenTime.IsZero() {
			ms := c.OpenTime.UTC().UnixMilli()
			if b.seenOpen[ms] {
				continue
			}
			b.seenOpen[ms] = true
		}

		if c.High > b.candle.High {
			b.candle.High = c.High
		}
		if c.Low < b.candle.Low {
			b.candle.Low = c.Low
		}
		b.candle.Close = c.Close
		if cClose.After(b.candle.CloseTime) {
			b.candle.CloseTime = cClose
		}
		b.candle.VolumeBase += volBase
		b.candle.QuoteVolumeUSDT += quoteVol
		b.candle.TakerBuyQuoteUSDT += takerQuote
		b.count++
	}

	if len(keys) == 0 {
		return nil
	}
	sort.Slice(keys, func(i, j int) bool { return keys[i] < keys[j] })

	out := make([]model.Candle, 0, len(keys))
	for _, k := range keys {
		b := buckets[k]
		if requiredBars > 0 && b.count != requiredBars {
			continue
		}
		almostDone := b.candle.OpenTime.Add(targetDur - time.Minute)
		if !b.candle.CloseTime.IsZero() && b.candle.CloseTime.Before(almostDone) {
			continue
		}
		out = append(out, b.candle)
	}
	return out
}

func mergeCompletedIntervalCandle(existing, recentSubCandles []model.Candle, targetDur, expectedSubStep time.Duration, maxBars int) []model.Candle {
	completed := resampleCompletedIntervalStrict(recentSubCandles, targetDur, expectedSubStep)
	if len(completed) == 0 {
		return existing
	}

	var lastOpen time.Time
	if len(existing) > 0 {
		lastOpen = existing[len(existing)-1].OpenTime
	}
	appended := 0
	for _, c := range completed {
		if !lastOpen.IsZero() && !c.OpenTime.After(lastOpen) {
			continue
		}
		appended++
	}
	if appended == 0 {
		if maxBars > 0 && len(existing) > maxBars {
			return append([]model.Candle(nil), existing[len(existing)-maxBars:]...)
		}
		return existing
	}

	out := make([]model.Candle, len(existing), len(existing)+appended)
	copy(out, existing)
	for _, c := range completed {
		if !lastOpen.IsZero() && !c.OpenTime.After(lastOpen) {
			continue
		}
		out = append(out, c)
		lastOpen = c.OpenTime
	}
	if maxBars > 0 && len(out) > maxBars {
		out = append([]model.Candle(nil), out[len(out)-maxBars:]...)
	}
	return out
}

// ResampleCompleted4HourlyStrict deterministically aggregates closed sub-4h candles into complete UTC 4h bars.
func ResampleCompleted4HourlyStrict(candles []model.Candle, expectedSubStep time.Duration) []model.Candle {
	return resampleCompletedIntervalStrict(candles, 4*time.Hour, expectedSubStep)
}

// MergeCompleted4HourlyCandle resamples recent sub-4h bars into completed UTC 4h candles capped to maxBars.
func MergeCompleted4HourlyCandle(existing, recentSubCandles []model.Candle, expectedSubStep time.Duration, maxBars int) []model.Candle {
	return mergeCompletedIntervalCandle(existing, recentSubCandles, 4*time.Hour, expectedSubStep, maxBars)
}

// ResampleCompleted2HourlyStrict deterministically aggregates closed sub-2h candles into complete UTC 2h bars.
func ResampleCompleted2HourlyStrict(candles []model.Candle, expectedSubStep time.Duration) []model.Candle {
	return resampleCompletedIntervalStrict(candles, 2*time.Hour, expectedSubStep)
}

// MergeCompleted2HourlyCandle resamples recent sub-2h bars into completed UTC 2h candles capped to maxBars.
func MergeCompleted2HourlyCandle(existing, recentSubCandles []model.Candle, expectedSubStep time.Duration, maxBars int) []model.Candle {
	return mergeCompletedIntervalCandle(existing, recentSubCandles, 2*time.Hour, expectedSubStep, maxBars)
}

// ResampleCompleted1HourlyStrict deterministically aggregates closed sub-1h candles into complete UTC 1h bars.
func ResampleCompleted1HourlyStrict(candles []model.Candle, expectedSubStep time.Duration) []model.Candle {
	return resampleCompletedIntervalStrict(candles, 1*time.Hour, expectedSubStep)
}

// MergeCompleted1HourlyCandle resamples recent sub-1h bars into completed UTC 1h candles capped to maxBars.
func MergeCompleted1HourlyCandle(existing, recentSubCandles []model.Candle, expectedSubStep time.Duration, maxBars int) []model.Candle {
	return mergeCompletedIntervalCandle(existing, recentSubCandles, 1*time.Hour, expectedSubStep, maxBars)
}

// ClassifyBTC4hRegime classifies BTC 4h regime (BULL / CHOP / BEAR) using EMA50, EMA200, and ER20 >= 0.25.
func ClassifyBTC4hRegime(btc4h []model.Candle) (BTC4hRegime, bool) {
	if len(btc4h) < 201 {
		return BTCRegimeChop, false
	}
	e50, ok50 := indicator.CalculateEMASafe(btc4h, 50)
	e200, ok200 := indicator.CalculateEMASafe(btc4h, 200)
	er20, okER := indicator.CalculateEfficiencyRatio(btc4h, 20)
	if !ok50 || !ok200 || !okER || !isFinitePositive(e50) || !isFinitePositive(e200) {
		return BTCRegimeChop, false
	}
	lastClose := btc4h[len(btc4h)-1].Close
	if !isFinitePositive(lastClose) {
		return BTCRegimeChop, false
	}
	if lastClose > e200 && e50 > e200 && er20 >= 0.25 {
		return BTCRegimeBull, true
	}
	if lastClose < e200 && e50 < e200 && er20 >= 0.25 {
		return BTCRegimeBear, true
	}
	return BTCRegimeChop, true
}

// RollingQuoteVolumeUSDT sums USDT quote volume across the most recent windowBars closed candles.
func RollingQuoteVolumeUSDT(bars []model.Candle, windowBars int) float64 {
	if len(bars) >= windowBars && windowBars > 0 {
		sum := 0.0
		for i := len(bars) - windowBars; i < len(bars); i++ {
			if isFiniteFloat(bars[i].QuoteVolumeUSDT) && bars[i].QuoteVolumeUSDT > 0 {
				sum += bars[i].QuoteVolumeUSDT
			}
		}
		return sum
	}
	return 0
}

func evaluateDuoPreGuards(
	snap model.MarketSnapshot,
	hasActiveSymbol, isDailyBreached bool,
	listingTime time.Time,
	minAgeDays, cooldownMinutes int,
	cfg EvaluatorConfig,
) (ok bool, reason, subReason string) {
	if isDailyBreached {
		return false, "CIRCUIT_BREAKER_ACTIVE", ""
	}
	if hasActiveSymbol {
		return false, "SYMBOL_ALREADY_ACTIVE", ""
	}
	if !IsSymbolMature(snap.Now, listingTime, minAgeDays) {
		return false, "SYMBOL_IMMATURE_LISTING", fmt.Sprintf("LISTED_%s_MIN_%dD", listingTime.Format("2006-01-02"), minAgeDays)
	}
	if cooldownMinutes > 0 && !snap.LastExitTime.IsZero() {
		cdDur := time.Duration(cooldownMinutes) * time.Minute
		if snap.Now.Sub(snap.LastExitTime) < cdDur {
			remSec := int(cdDur.Seconds() - snap.Now.Sub(snap.LastExitTime).Seconds())
			return false, "SYMBOL_IN_COOLDOWN", fmt.Sprintf("COOLDOWN_ACTIVE_%ds_REMAINING", remSec)
		}
	}
	if snap.BookUpdatedAt.IsZero() || (cfg.MaxBookStaleness > 0 && snap.Now.Sub(snap.BookUpdatedAt) > cfg.MaxBookStaleness) {
		return false, "STALE_BBO_FEED", ""
	}
	if snap.MarkPriceUpdatedAt.IsZero() || (cfg.MaxMarkStaleness > 0 && snap.Now.Sub(snap.MarkPriceUpdatedAt) > cfg.MaxMarkStaleness) {
		return false, "STALE_MARK_PRICE_FEED", ""
	}
	if snap.FundingUpdatedAt.IsZero() || (cfg.MaxDataStaleness > 0 && snap.Now.Sub(snap.FundingUpdatedAt) > cfg.MaxDataStaleness) {
		return false, "STALE_FUNDING_FEED", ""
	}
	if !isFinitePositive(snap.BestBid) || !isFinitePositive(snap.BestAsk) || snap.BestAsk <= snap.BestBid {
		return false, "INVALID_BID_ASK", ""
	}
	spreadPct := ((snap.BestAsk - snap.BestBid) / snap.BestBid) * 100.0
	if !isFiniteFloat(spreadPct) || (cfg.MaxSpreadPct > 0 && spreadPct > cfg.MaxSpreadPct) {
		return false, "SPREAD_EXCEEDED", fmt.Sprintf("SPREAD_%.3f%%_MAX_%.3f%%", spreadPct, cfg.MaxSpreadPct)
	}
	return true, "", ""
}

func applyPortfolioDDThrottleAndCap(riskPct decimal.Decimal, snap model.MarketSnapshot, cfg EvaluatorConfig) decimal.Decimal {
	if cfg.DDThrottleTier2ThresholdPct > 0 && isFinitePositive(cfg.DDThrottleTier2RiskMult) && cfg.DDThrottleTier2RiskMult < 1.0 &&
		snap.PortfolioDrawdownPct >= cfg.DDThrottleTier2ThresholdPct {
		riskPct = riskPct.Mul(decimal.NewFromFloat(cfg.DDThrottleTier2RiskMult))
	} else if cfg.DDThrottleThresholdPct > 0 && isFinitePositive(cfg.DDThrottleRiskMult) && cfg.DDThrottleRiskMult < 1.0 &&
		snap.PortfolioDrawdownPct >= cfg.DDThrottleThresholdPct {
		riskPct = riskPct.Mul(decimal.NewFromFloat(cfg.DDThrottleRiskMult))
	}
	if isFinitePositive(cfg.MaxEffectiveRiskPerTradePct) {
		capDec := decimal.NewFromFloat(cfg.MaxEffectiveRiskPerTradePct)
		if riskPct.GreaterThan(capDec) {
			riskPct = capDec
		}
	}
	return riskPct
}

func calculateEMALastTwo(candles []model.Candle, period int) (prev, curr float64, ok bool) {
	if period <= 0 || len(candles) < period+1 {
		return 0, 0, false
	}
	sum := 0.0
	for i := 0; i < period; i++ {
		c := candles[i].Close
		if !isFinitePositive(c) {
			return 0, 0, false
		}
		sum += c
	}
	ema := sum / float64(period)
	if !isFinitePositive(ema) {
		return 0, 0, false
	}
	k := 2.0 / float64(period+1)
	lastIdx := len(candles) - 1
	for i := period; i <= lastIdx; i++ {
		if i == lastIdx {
			prev = ema
		}
		c := candles[i].Close
		if !isFinitePositive(c) {
			return 0, 0, false
		}
		ema = (c-ema)*k + ema
	}
	if !isFinitePositive(prev) || !isFinitePositive(ema) {
		return 0, 0, false
	}
	return prev, ema, true
}

func calculateEMASeriesTail(candles []model.Candle, period, tail int) ([]float64, bool) {
	if period <= 0 || tail <= 0 || len(candles) < period+tail-1 {
		return nil, false
	}
	sum := 0.0
	for i := 0; i < period; i++ {
		c := candles[i].Close
		if !isFinitePositive(c) {
			return nil, false
		}
		sum += c
	}
	ema := sum / float64(period)
	if !isFinitePositive(ema) {
		return nil, false
	}
	k := 2.0 / float64(period+1)
	tailStart := len(candles) - tail
	out := make([]float64, tail)
	if period-1 >= tailStart {
		out[period-1-tailStart] = ema
	}
	for i := period; i < len(candles); i++ {
		c := candles[i].Close
		if !isFinitePositive(c) {
			return nil, false
		}
		ema = (c-ema)*k + ema
		if !isFinitePositive(ema) {
			return nil, false
		}
		if i >= tailStart {
			out[i-tailStart] = ema
		}
	}
	return out, true
}

func findCurrentEMAEpisodeOpenTime(candles []model.Candle, fastPeriod, slowPeriod int, bullish bool) (time.Time, bool) {
	if fastPeriod <= 0 || slowPeriod <= fastPeriod || len(candles) <= slowPeriod {
		return time.Time{}, false
	}
	sumFast := 0.0
	for i := 0; i < fastPeriod; i++ {
		c := candles[i].Close
		if !isFinitePositive(c) {
			return time.Time{}, false
		}
		sumFast += c
	}
	emaFast := sumFast / float64(fastPeriod)
	kFast := 2.0 / float64(fastPeriod+1)
	sumSlow := sumFast
	for i := fastPeriod; i < slowPeriod; i++ {
		c := candles[i].Close
		if !isFinitePositive(c) {
			return time.Time{}, false
		}
		emaFast = (c-emaFast)*kFast + emaFast
		sumSlow += c
	}
	emaSlow := sumSlow / float64(slowPeriod)
	kSlow := 2.0 / float64(slowPeriod+1)

	var epStart time.Time
	hasEpisode := false
	for i := slowPeriod; i < len(candles); i++ {
		prevAligned := (bullish && emaFast > emaSlow) || (!bullish && emaFast < emaSlow)
		c := candles[i].Close
		if !isFinitePositive(c) {
			return time.Time{}, false
		}
		emaFast = (c-emaFast)*kFast + emaFast
		emaSlow = (c-emaSlow)*kSlow + emaSlow
		currAligned := (bullish && emaFast > emaSlow) || (!bullish && emaFast < emaSlow)
		if !currAligned {
			hasEpisode = false
			epStart = time.Time{}
		} else if !prevAligned {
			hasEpisode = true
			epStart = candles[i].OpenTime
		}
	}
	if !hasEpisode {
		return time.Time{}, false
	}
	return epStart, true
}

func populateCandidateBarMeta(cand *DuoCandidate, bars []model.Candle) {
	if cand == nil || len(bars) == 0 {
		return
	}
	last := bars[len(bars)-1]
	cand.BarOpenUTC = last.OpenTime
	cand.Close = last.Close
}

// EvaluateSLV2LongCandidate evaluates Sleeve 1 (SLV2_CTA4H_L_100M): 4h Long EMA12/36 cross above EMA200,
// $100M+ 24h volume, 180d+ listing age, ER20 >= 0.20, non-BEAR BTC 4h regime, and SL <= 8% guard.
func EvaluateSLV2LongCandidate(
	snap model.MarketSnapshot,
	candles4h []model.Candle,
	btcRegime BTC4hRegime,
	btcRegimeValid bool,
	listingTime time.Time,
	hasActiveSymbol, isDailyBreached bool,
	cfg EvaluatorConfig,
) DuoCandidate {
	slv := cfg.SLV2
	cand := DuoCandidate{
		Symbol:      snap.Symbol,
		Side:        model.SideLong,
		StrategyID:  StrategyIDSLV2CTA4hLong,
		FundingRate: snap.FundingRate,
	}
	if !slv.Enabled {
		cand.Reason = "SLV2_DISABLED"
		return cand
	}
	sym4h := candles4h
	if len(sym4h) == 0 {
		sym4h = ResampleCompleted4HourlyStrict(snap.ClosedCandles, cfg.CandleDuration)
	}
	populateCandidateBarMeta(&cand, sym4h)
	if ok, r, sub := evaluateDuoPreGuards(snap, hasActiveSymbol, isDailyBreached, listingTime, cfg.MinListingAgeDays, slv.CooldownMinutes, cfg); !ok {
		cand.Reason = r
		cand.SubReason = sub
		return cand
	}

	if slv.BlockBTC4hBear {
		if !btcRegimeValid {
			cand.Reason = "BTC_4H_REGIME_UNAVAILABLE"
			return cand
		}
		if btcRegime == BTCRegimeBear {
			cand.Reason = "BTC_4H_BEAR_BLOCKED"
			return cand
		}
	}

	minBars := max(slv.EMATrend+1, max(slv.EMASlow+2, 42))
	if len(sym4h) < minBars {
		cand.Reason = "INSUFFICIENT_4H_HISTORY"
		cand.SubReason = fmt.Sprintf("4H_BARS_%d_LT_%d", len(sym4h), minBars)
		return cand
	}

	vol24 := RollingQuoteVolumeUSDT(sym4h, 6)
	cand.Vol24hUSDT = vol24
	if slv.MinVolume24hUSDT > 0 && vol24 < slv.MinVolume24hUSDT {
		cand.Reason = "SLV2_LOW_24H_VOLUME"
		cand.SubReason = fmt.Sprintf("VOL24_%.0f_LT_%.0f", vol24, slv.MinVolume24hUSDT)
		return cand
	}

	er20, okER := indicator.CalculateEfficiencyRatio(sym4h, 20)
	cand.ER20 = er20
	if !okER || er20 < slv.MinER20 {
		cand.Reason = "SLV2_LOW_ER20"
		cand.SubReason = fmt.Sprintf("ER20_%.3f_LT_%.3f", er20, slv.MinER20)
		return cand
	}

	atr14, okATR := indicator.CalculateATRSafe(sym4h, 14)
	if !okATR || !isFinitePositive(atr14) {
		cand.Reason = "INVALID_4H_ATR"
		return cand
	}
	prevF, currF, okF := calculateEMALastTwo(sym4h, slv.EMAFast)
	prevS, currS, okS := calculateEMALastTwo(sym4h, slv.EMASlow)
	e200, ok200 := indicator.CalculateEMASafe(sym4h, slv.EMATrend)
	if !okF || !okS || !ok200 || !isFinitePositive(e200) {
		cand.Reason = "INVALID_4H_EMA"
		return cand
	}
	cand.ATR14 = atr14
	cand.EMAFast = currF
	cand.EMASlow = currS
	cand.EMATrend = e200

	crossed := prevF <= prevS && currF > currS && cand.Close > e200
	isReentry := false
	if !crossed {
		last := len(sym4h) - 1
		if slv.ReentryExtremeBars > 0 && last >= slv.ReentryExtremeBars && currF > currS && cand.Close > e200 && !snap.LastExitTime.IsZero() {
			if epStart, okEp := findCurrentEMAEpisodeOpenTime(sym4h, slv.EMAFast, slv.EMASlow, true); okEp && !snap.LastExitTime.Before(epStart) {
				prevHi := 0.0
				for k := last - slv.ReentryExtremeBars; k < last; k++ {
					if sym4h[k].High > prevHi {
						prevHi = sym4h[k].High
					}
				}
				if prevHi > 0 && cand.Close > prevHi {
					isReentry = true
				}
			}
		}
		if !isReentry {
			cand.Reason = "SLV2_NO_4H_EMA_CROSS"
			return cand
		}
	}
	if !isFiniteFloat(snap.FundingRate) {
		cand.Reason = "INVALID_FUNDING_RATE"
		return cand
	}
	if slv.MaxLongFundingRate > 0 && slv.MaxLongFundingRate < 0.9 && snap.FundingRate > slv.MaxLongFundingRate {
		cand.Reason = "SLV2_LONG_FUNDING_CAPPED"
		return cand
	}

	rvol20 := indicator.CalculateVolumeRatio(sym4h, 20)
	cand.Score = math.Log10(math.Max(1.0, vol24)) * math.Max(1.0, rvol20)
	cand.Approved = true
	cand.Reason = "SIGNAL_APPROVED"
	if isReentry {
		cand.SubReason = fmt.Sprintf("4H_REENTRY_HIGH%d_SCORE_%.2f", slv.ReentryExtremeBars, cand.Score)
	} else {
		cand.SubReason = fmt.Sprintf("4H_EMA_CROSS_LONG_SCORE_%.2f", cand.Score)
	}
	return cand
}

// EvaluateSLV3ShortCandidate evaluates Sleeve 2 (SLV3_TREND2H_S): 2h Short EMA12/36 cross below EMA200,
// $25M+ 24h volume, 180d+ listing age, ER20 >= 0.25, no BTC block, Limit@Close TTL 4h, and SL <= 8% guard.
func EvaluateSLV3ShortCandidate(
	snap model.MarketSnapshot,
	candles2h []model.Candle,
	listingTime time.Time,
	hasActiveSymbol, isDailyBreached bool,
	cfg EvaluatorConfig,
) DuoCandidate {
	slv := cfg.SLV3
	cand := DuoCandidate{
		Symbol:      snap.Symbol,
		Side:        model.SideShort,
		StrategyID:  StrategyIDSLV3Trend2hShort,
		FundingRate: snap.FundingRate,
	}
	if !slv.Enabled {
		cand.Reason = "SLV3_DISABLED"
		return cand
	}
	sym2h := candles2h
	if len(sym2h) == 0 {
		sym2h = ResampleCompleted2HourlyStrict(snap.ClosedCandles, cfg.CandleDuration)
	}
	populateCandidateBarMeta(&cand, sym2h)
	if ok, r, sub := evaluateDuoPreGuards(snap, hasActiveSymbol, isDailyBreached, listingTime, cfg.MinListingAgeDays, slv.CooldownMinutes, cfg); !ok {
		cand.Reason = r
		cand.SubReason = sub
		return cand
	}

	minBars := max(slv.EMATrend+1, max(slv.EMASlow+2, 42))
	if len(sym2h) < minBars {
		cand.Reason = "INSUFFICIENT_2H_HISTORY"
		cand.SubReason = fmt.Sprintf("2H_BARS_%d_LT_%d", len(sym2h), minBars)
		return cand
	}

	vol24 := RollingQuoteVolumeUSDT(sym2h, 12)
	cand.Vol24hUSDT = vol24
	if slv.MinVolume24hUSDT > 0 && vol24 < slv.MinVolume24hUSDT {
		cand.Reason = "SLV3_LOW_24H_VOLUME"
		cand.SubReason = fmt.Sprintf("VOL24_%.0f_LT_%.0f", vol24, slv.MinVolume24hUSDT)
		return cand
	}

	er20, okER := indicator.CalculateEfficiencyRatio(sym2h, 20)
	cand.ER20 = er20
	if !okER || er20 < slv.MinER20 {
		cand.Reason = "SLV3_LOW_ER20"
		cand.SubReason = fmt.Sprintf("ER20_%.3f_LT_%.3f", er20, slv.MinER20)
		return cand
	}

	atr14, okATR := indicator.CalculateATRSafe(sym2h, 14)
	if !okATR || !isFinitePositive(atr14) {
		cand.Reason = "INVALID_2H_ATR"
		return cand
	}
	prevF, currF, okF := calculateEMALastTwo(sym2h, slv.EMAFast)
	prevS, currS, okS := calculateEMALastTwo(sym2h, slv.EMASlow)
	e200, ok200 := indicator.CalculateEMASafe(sym2h, slv.EMATrend)
	if !okF || !okS || !ok200 || !isFinitePositive(e200) {
		cand.Reason = "INVALID_2H_EMA"
		return cand
	}
	cand.ATR14 = atr14
	cand.EMAFast = currF
	cand.EMASlow = currS
	cand.EMATrend = e200

	crossed := prevF >= prevS && currF < currS && cand.Close < e200
	isReentry := false
	if !crossed {
		last := len(sym2h) - 1
		if slv.ReentryExtremeBars > 0 && last >= slv.ReentryExtremeBars && currF < currS && cand.Close < e200 && !snap.LastExitTime.IsZero() {
			if epStart, okEp := findCurrentEMAEpisodeOpenTime(sym2h, slv.EMAFast, slv.EMASlow, false); okEp && !snap.LastExitTime.Before(epStart) {
				prevLo := math.Inf(1)
				for k := last - slv.ReentryExtremeBars; k < last; k++ {
					if sym2h[k].Low > 0 && sym2h[k].Low < prevLo {
						prevLo = sym2h[k].Low
					}
				}
				if !math.IsInf(prevLo, 1) && cand.Close < prevLo {
					isReentry = true
				}
			}
		}
		if !isReentry {
			cand.Reason = "SLV3_NO_2H_EMA_CROSS"
			return cand
		}
	}
	if !isFiniteFloat(snap.FundingRate) {
		cand.Reason = "INVALID_FUNDING_RATE"
		return cand
	}
	if slv.MinShortFundingRate < 0 && slv.MinShortFundingRate > -0.9 && snap.FundingRate < slv.MinShortFundingRate {
		cand.Reason = "SLV3_SHORT_FUNDING_TOO_NEGATIVE"
		return cand
	}

	rvol20 := indicator.CalculateVolumeRatio(sym2h, 20)
	cand.Score = math.Log10(math.Max(1.0, vol24)) * math.Max(1.0, rvol20)
	cand.Approved = true
	cand.Reason = "SIGNAL_APPROVED"
	if isReentry {
		cand.SubReason = fmt.Sprintf("2H_REENTRY_LOW%d_SCORE_%.2f", slv.ReentryExtremeBars, cand.Score)
	} else {
		cand.SubReason = fmt.Sprintf("2H_EMA_CROSS_SHORT_SCORE_%.2f", cand.Score)
	}
	return cand
}

// EvaluateSLV4Carry4hLongCandidate evaluates Sleeve 3 (SLV4_CARRY4H_L):
// 4h Negative-Carry Short-Squeeze Breakout: Close > EMA50, Close > High(N prev bars), RVOL20 >= 1.2,
// NormalizeFundingRateTo8h scales a per-settlement funding rate to an 8-hour equivalent.
// When intervalHours is unset (<= 0), the standard 8-hour settlement interval is assumed.
func NormalizeFundingRateTo8h(fundingRate, intervalHours float64) float64 {
	if intervalHours <= 0 || intervalHours == 8.0 {
		return fundingRate
	}
	return fundingRate * (8.0 / intervalHours)
}

// EvaluateSLV4Carry4hLongCandidate evaluates Pod 4 (4h Trend Breakout + Negative Funding Squeeze Long):
// 4h Close > 4h EMA_50, 4h Close > Max(High[-20:-1]), RVOL_20 >= 1.20, Volume24h >= $25M,
// 8h-equivalent funding carry (NormalizeFundingRateTo8h <= MaxLongFundingRate, e.g. -0.0001), Age >= 180d.
func EvaluateSLV4Carry4hLongCandidate(
	snap model.MarketSnapshot,
	candles4h []model.Candle,
	btcRegime BTC4hRegime,
	btcRegimeValid bool,
	listingTime time.Time,
	hasActiveSymbol, isDailyBreached bool,
	cfg EvaluatorConfig,
) DuoCandidate {
	slv := cfg.SLV4
	fr8h := NormalizeFundingRateTo8h(snap.FundingRate, snap.FundingIntervalHours)
	cand := DuoCandidate{
		Symbol:      snap.Symbol,
		Side:        model.SideLong,
		StrategyID:  StrategyIDSLV4Carry4hLong,
		FundingRate: fr8h,
	}
	if !slv.Enabled {
		cand.Reason = "SLV4_DISABLED"
		return cand
	}
	sym4h := candles4h
	if len(sym4h) == 0 {
		sym4h = ResampleCompleted4HourlyStrict(snap.ClosedCandles, cfg.CandleDuration)
	}
	populateCandidateBarMeta(&cand, sym4h)
	if ok, r, sub := evaluateDuoPreGuards(snap, hasActiveSymbol, isDailyBreached, listingTime, cfg.MinListingAgeDays, slv.CooldownMinutes, cfg); !ok {
		cand.Reason = r
		cand.SubReason = sub
		return cand
	}
	if slv.BlockBTC4hBear {
		if !btcRegimeValid {
			cand.Reason = "BTC_4H_REGIME_UNAVAILABLE"
			return cand
		}
		if btcRegime == BTCRegimeBear {
			cand.Reason = "BTC_4H_BEAR_BLOCKED"
			return cand
		}
	}

	hiLook := slv.HighLookback
	if hiLook <= 0 {
		hiLook = 20
	}
	minBars := max(slv.EMATrend+1, max(hiLook+2, 42))
	if len(sym4h) < minBars {
		cand.Reason = "INSUFFICIENT_4H_HISTORY"
		cand.SubReason = fmt.Sprintf("4H_BARS_%d_LT_%d", len(sym4h), minBars)
		return cand
	}

	vol24 := RollingQuoteVolumeUSDT(sym4h, 6)
	cand.Vol24hUSDT = vol24
	if slv.MinVolume24hUSDT > 0 && vol24 < slv.MinVolume24hUSDT {
		cand.Reason = "SLV4_LOW_24H_VOLUME"
		return cand
	}

	rvol20 := indicator.CalculateVolumeRatio(sym4h, 20)
	if slv.MinRVOL20 > 0 && rvol20 < slv.MinRVOL20 {
		cand.Reason = "SLV4_LOW_RVOL20"
		return cand
	}

	last := len(sym4h) - 1

	atr14, okATR := indicator.CalculateATRSafe(sym4h, 14)
	if !okATR || !isFinitePositive(atr14) {
		cand.Reason = "INVALID_4H_ATR"
		return cand
	}
	eTrend, okTrend := indicator.CalculateEMASafe(sym4h, slv.EMATrend)
	if !okTrend || !isFinitePositive(eTrend) {
		cand.Reason = "INVALID_4H_EMA"
		return cand
	}
	cand.ATR14 = atr14
	cand.EMATrend = eTrend

	if cand.Close <= eTrend {
		cand.Reason = "SLV4_BELOW_EMA_TREND"
		return cand
	}
	prevHi := 0.0
	for k := last - hiLook; k < last; k++ {
		if sym4h[k].High > prevHi {
			prevHi = sym4h[k].High
		}
	}
	if prevHi <= 0 || cand.Close <= prevHi {
		cand.Reason = "SLV4_NO_HIGH_BREAK"
		return cand
	}
	if !isFiniteFloat(fr8h) {
		cand.Reason = "INVALID_FUNDING_RATE"
		return cand
	}
	if fr8h > slv.MaxLongFundingRate {
		cand.Reason = "SLV4_FUNDING_NOT_NEGATIVE_ENOUGH"
		return cand
	}

	carryBps := math.Max(0.0, -fr8h*10000.0)
	carryBonus := carryBps * 1.5
	if carryBps > 8.0 {
		carryBonus = 12.0 + (carryBps-8.0)*0.25
	}
	cand.Score = (7.5 + carryBonus) * math.Max(1.0, rvol20)
	cand.Approved = true
	cand.Reason = "SIGNAL_APPROVED"
	cand.SubReason = fmt.Sprintf("4H_CARRY_SQUEEZE_FR8H_%.5f_SCORE_%.2f", fr8h, cand.Score)
	return cand
}

// CanEvaluateStandbySleeve reports whether a conditional standby sleeve (SLV5) is permitted to run
// in the current cycle based on active base positions and idle hours since last base entry.
func CanEvaluateStandbySleeve(
	slv DuoSleeveConfig,
	activeBaseSlots int,
	lastBaseEntryTime, now time.Time,
) (allowed bool, reason string) {
	if !slv.Enabled {
		return false, "SLV5_DISABLED"
	}
	if activeBaseSlots > slv.StandbyMaxBaseSlots {
		return false, "STANDBY_BASE_SLOTS_BUSY"
	}
	if slv.StandbyMinIdle > 0 && !lastBaseEntryTime.IsZero() && now.Sub(lastBaseEntryTime) < slv.StandbyMinIdle {
		return false, "STANDBY_IDLE_WINDOW_NOT_MET"
	}
	return true, ""
}

// EvaluateSLV5Pullback1hShortCandidate evaluates Sleeve 4 (SLV5_PULLBACK1H_S):
// 4H downtrend filter (EMA20 < EMA50, ER20 >= 0.22, non-BULL BTC) + 1H EMA20 pullback rejection SHORT.
func EvaluateSLV5Pullback1hShortCandidate(
	snap model.MarketSnapshot,
	candles1h, candles4h []model.Candle,
	btcRegime BTC4hRegime,
	btcRegimeValid bool,
	listingTime time.Time,
	hasActiveSymbol, isDailyBreached bool,
	cfg EvaluatorConfig,
) DuoCandidate {
	slv := cfg.SLV5
	cand := DuoCandidate{
		Symbol:      snap.Symbol,
		Side:        model.SideShort,
		StrategyID:  StrategyIDSLV5Pullback1hShort,
		FundingRate: snap.FundingRate,
	}
	if !slv.Enabled {
		cand.Reason = "SLV5_DISABLED"
		return cand
	}
	sym1h := candles1h
	if len(sym1h) == 0 {
		sym1h = ResampleCompleted1HourlyStrict(snap.ClosedCandles, cfg.CandleDuration)
	}
	sym4h := candles4h
	if len(sym4h) == 0 {
		sym4h = ResampleCompleted4HourlyStrict(snap.ClosedCandles, cfg.CandleDuration)
	}
	populateCandidateBarMeta(&cand, sym1h)
	if ok, r, sub := evaluateDuoPreGuards(snap, hasActiveSymbol, isDailyBreached, listingTime, cfg.MinListingAgeDays, slv.CooldownMinutes, cfg); !ok {
		cand.Reason = r
		cand.SubReason = sub
		return cand
	}
	if !isFiniteFloat(snap.FundingRate) {
		cand.Reason = "INVALID_FUNDING_RATE"
		return cand
	}
	if !btcRegimeValid {
		cand.Reason = "BTC_4H_REGIME_UNAVAILABLE"
		return cand
	}
	if btcRegime == BTCRegimeBull {
		cand.Reason = "SLV5_BTC_4H_BULL_BLOCKED"
		return cand
	}

	if len(sym4h) < 60 {
		cand.Reason = "INSUFFICIENT_4H_HISTORY"
		return cand
	}
	er20_4h, okER4 := indicator.CalculateEfficiencyRatio(sym4h, 20)
	cand.ER20 = er20_4h
	minER4 := slv.MinER20
	if minER4 <= 0 {
		minER4 = 0.22
	}
	if !okER4 || er20_4h < minER4 {
		cand.Reason = "SLV5_LOW_4H_ER20"
		cand.SubReason = fmt.Sprintf("ER20_4H_%.3f_LT_%.3f", er20_4h, minER4)
		return cand
	}
	e20_4h, okE20_4 := indicator.CalculateEMASafe(sym4h, 20)
	e50_4h, okE50_4 := indicator.CalculateEMASafe(sym4h, 50)
	if !okE20_4 || !okE50_4 || !isFinitePositive(e20_4h) || !isFinitePositive(e50_4h) {
		cand.Reason = "INVALID_4H_EMA"
		return cand
	}
	if e20_4h >= e50_4h || sym4h[len(sym4h)-1].Close >= e20_4h {
		cand.Reason = "SLV5_NO_4H_DOWNTREND"
		return cand
	}

	min1hBars := max(slv.EMATrend+1, max(slv.EMASlow+4, 60))
	if len(sym1h) < min1hBars {
		cand.Reason = "INSUFFICIENT_1H_HISTORY"
		cand.SubReason = fmt.Sprintf("1H_BARS_%d_LT_%d", len(sym1h), min1hBars)
		return cand
	}

	vol24 := RollingQuoteVolumeUSDT(sym1h, 24)
	cand.Vol24hUSDT = vol24
	if slv.MinVolume24hUSDT > 0 && vol24 < slv.MinVolume24hUSDT {
		cand.Reason = "SLV5_LOW_24H_VOLUME"
		cand.SubReason = fmt.Sprintf("VOL24_%.0f_LT_%.0f", vol24, slv.MinVolume24hUSDT)
		return cand
	}

	last := len(sym1h) - 1
	b := sym1h[last]
	pb := sym1h[last-1]

	atr14, okATR := indicator.CalculateATRSafe(sym1h, 14)
	if !okATR || !isFinitePositive(atr14) || !isFinitePositive(b.Close) {
		cand.Reason = "INVALID_1H_ATR"
		return cand
	}
	natr := atr14 / b.Close
	if natr < 0.004 || natr > 0.055 {
		cand.Reason = "SLV5_NATR_OUT_OF_RANGE"
		cand.SubReason = fmt.Sprintf("NATR_%.4f", natr)
		return cand
	}

	rvol20 := indicator.CalculateVolumeRatio(sym1h, 20)
	if slv.MinRVOL20 > 0 && rvol20 < slv.MinRVOL20 {
		cand.Reason = "SLV5_LOW_RVOL20"
		cand.SubReason = fmt.Sprintf("RVOL20_%.2f_LT_%.2f", rvol20, slv.MinRVOL20)
		return cand
	}

	ema20Tail, ok20 := calculateEMASeriesTail(sym1h, slv.EMAFast, 4)
	ema50Tail, ok50 := calculateEMASeriesTail(sym1h, slv.EMASlow, 4)
	if !ok20 || !ok50 {
		cand.Reason = "INVALID_1H_EMA"
		return cand
	}
	cand.ATR14 = atr14
	cand.EMAFast = ema20Tail[3]
	cand.EMASlow = ema50Tail[3]
	cand.EMATrend = e50_4h

	if ema20Tail[3] >= ema50Tail[3] {
		cand.Reason = "SLV5_NO_1H_DOWNTREND"
		return cand
	}

	touched := false
	held50 := true
	maxHi := b.High
	for i := 0; i < 3; i++ {
		barK := sym1h[last-3+i]
		if barK.High >= ema20Tail[i]*0.998 {
			touched = true
		}
		if barK.Close > ema50Tail[i] {
			held50 = false
		}
		if barK.High > maxHi {
			maxHi = barK.High
		}
	}
	if !(touched && held50 && b.Close < pb.Low && b.Close < ema20Tail[3] && b.Close < b.Open) {
		cand.Reason = "SLV5_NO_1H_PULLBACK_BREAK"
		return cand
	}

	slFloorATR := slv.SLATRMultiplier
	if slFloorATR <= 0 {
		slFloorATR = 1.3
	}
	slDist := math.Max(slFloorATR*atr14, math.Min(3.0*atr14, (maxHi-b.Close)+0.4*atr14))
	cand.SLATRMultiplierOverride = slDist / atr14
	cand.Score = er20_4h * rvol20
	cand.Approved = true
	cand.Reason = "SIGNAL_APPROVED"
	cand.SubReason = fmt.Sprintf("1H_PULLBACK_SHORT_ER4_%.2f_RVOL_%.2f", er20_4h, rvol20)
	return cand
}

// BuildDuoOrderIntent constructs a friction-aware OrderIntent enforcing sleeve entry mode (Market for SLV2/SLV4,
// Limit@Close for SLV3), SL floor, MaxSLDistancePct <= 8%, and Chandelier effective ATR.
func BuildDuoOrderIntent(
	cand DuoCandidate,
	snap model.MarketSnapshot,
	effectiveEquity, availBal decimal.Decimal,
	cfg EvaluatorConfig,
) (model.OrderIntent, bool, string) {
	intent, ok, reason, _ := BuildDuoOrderIntentDetailed(cand, snap, effectiveEquity, availBal, cfg)
	return intent, ok, reason
}

// resolveDuoOrderSizingParams resolves sleeve sizing configuration, entry type, initial raw entry price,
// SL ATR multiplier, and max SL distance cap for a DuoCandidate.
func resolveDuoOrderSizingParams(cand DuoCandidate, snap model.MarketSnapshot, cfg EvaluatorConfig) (slv DuoSleeveConfig, entryType string, rawEntry, slMult, maxSL float64) {
	slv = cfg.SLV3
	if IsSLV2Strategy(cand.StrategyID) {
		slv = cfg.SLV2
	} else if IsSLV4Strategy(cand.StrategyID) {
		slv = cfg.SLV4
	} else if IsSLV5Strategy(cand.StrategyID) {
		slv = cfg.SLV5
	}

	entryType = strings.ToUpper(strings.TrimSpace(slv.EntryOrderType))
	if entryType == "" {
		if IsSLV2Strategy(cand.StrategyID) || IsSLV4Strategy(cand.StrategyID) || IsSLV5Strategy(cand.StrategyID) {
			entryType = "MARKET"
		} else {
			entryType = "LIMIT"
		}
	}

	if entryType == "MARKET" {
		if cand.Side == model.SideLong {
			rawEntry = snap.BestAsk
		} else {
			rawEntry = snap.BestBid
		}
	} else {
		rawEntry = cand.Close
		// Anchor LIMIT entries passively on the maker side of BBO when live/sim quotes exist so GTX never immediately crosses.
		if cand.Side == model.SideLong {
			if isFinitePositive(snap.BestBid) && (!isFinitePositive(rawEntry) || snap.BestBid < rawEntry) {
				rawEntry = snap.BestBid
			}
		} else {
			if isFinitePositive(snap.BestAsk) && (!isFinitePositive(rawEntry) || snap.BestAsk > rawEntry) {
				rawEntry = snap.BestAsk
			}
		}
	}

	slMult = slv.SLATRMultiplier
	if cand.SLATRMultiplierOverride > 0 {
		slMult = cand.SLATRMultiplierOverride
	}
	if slMult <= 0 {
		slMult = 2.8
	}
	maxSL = slv.MaxSLDistancePct
	if maxSL <= 0 {
		maxSL = 0.08
	}
	return slv, entryType, rawEntry, slMult, maxSL
}

// EstimateDuoPreSizingSL computes pre-sizing entry, quantized SL price, relative SL distance fraction,
// and configured max SL cap for audit diagnostics when sizing or SL guards reject a signal candidate.
func EstimateDuoPreSizingSL(cand DuoCandidate, snap model.MarketSnapshot, cfg EvaluatorConfig) (rawEntry, slPrice, slDistPct, maxSLPct float64, ok bool) {
	if !isFinitePositive(cand.ATR14) {
		return 0, 0, 0, 0, false
	}
	slv, _, rawEntryVal, slMult, maxSL := resolveDuoOrderSizingParams(cand, snap, cfg)
	if !isFinitePositive(rawEntryVal) || !isFinitePositive(slMult) {
		return 0, 0, 0, 0, false
	}

	entryDec := decimal.NewFromFloat(rawEntryVal)
	if qEntry, err := model.QuantizePrice(entryDec, snap.Filter.TickSize, cand.Side == model.SideShort); err == nil && qEntry.GreaterThan(decimal.Zero) {
		entryDec = qEntry
	}

	slDist := decimal.NewFromFloat(cand.ATR14).Mul(decimal.NewFromFloat(slMult))
	if slv.MinSLDistancePct.GreaterThan(decimal.Zero) {
		minSLDist := entryDec.Mul(slv.MinSLDistancePct)
		if slDist.LessThan(minSLDist) {
			slDist = minSLDist
		}
	}

	var slTarget decimal.Decimal
	if cand.Side == model.SideLong {
		slTarget = entryDec.Sub(slDist)
	} else {
		slTarget = entryDec.Add(slDist)
	}
	slDec := slTarget
	if qSL, err := model.QuantizePrice(slTarget, snap.Filter.TickSize, cand.Side == model.SideShort); err == nil && qSL.GreaterThan(decimal.Zero) {
		slDec = qSL
	}

	entryF, _ := entryDec.Float64()
	slF, _ := slDec.Float64()
	if !isFinitePositive(entryF) || slDec.LessThanOrEqual(decimal.Zero) {
		return 0, 0, 0, 0, false
	}
	distF, _ := entryDec.Sub(slDec).Abs().Div(entryDec).Float64()
	if !isFinitePositive(distF) {
		return 0, 0, 0, 0, false
	}
	return entryF, slF, distF, maxSL, true
}

// BuildDuoOrderIntentDetailed also returns the granular sub-reason when sizing or SL guards reject an order intent.
func BuildDuoOrderIntentDetailed(
	cand DuoCandidate,
	snap model.MarketSnapshot,
	effectiveEquity, availBal decimal.Decimal,
	cfg EvaluatorConfig,
) (model.OrderIntent, bool, string, string) {
	if !cand.Approved {
		return model.OrderIntent{}, false, cand.Reason, cand.SubReason
	}

	slv, entryType, rawEntry, slMult, maxSL := resolveDuoOrderSizingParams(cand, snap, cfg)

	riskPct := applyPortfolioDDThrottleAndCap(cfg.Sizing.RiskPerTradePct, snap, cfg)
	if slv.RiskScale > 0 && slv.RiskScale != 1.0 {
		riskPct = riskPct.Mul(decimal.NewFromFloat(slv.RiskScale))
		if isFinitePositive(cfg.MaxEffectiveRiskPerTradePct) {
			maxEff := decimal.NewFromFloat(cfg.MaxEffectiveRiskPerTradePct)
			if riskPct.GreaterThan(maxEff) {
				riskPct = maxEff
			}
		}
	}

	sizingCfg := SizingConfig{
		RiskPerTradePct:                riskPct,
		MaxSlotMarginFraction:          cfg.Sizing.MaxSlotMarginFraction,
		AvailableBalanceBufferFraction: cfg.Sizing.AvailableBalanceBufferFraction,
		AccountLeverage:                cfg.Sizing.AccountLeverage,
		SLMultiplier:                   slMult,
		TPMultiplier:                   0,
		MinSLDistancePct:               slv.MinSLDistancePct,
		MaxSLDistancePct:               maxSL,
		MakerFeeRate:                   cfg.Sizing.MakerFeeRate,
		TakerFeeRate:                   cfg.Sizing.TakerFeeRate,
		SlippageRate:                   cfg.Sizing.SlippageRate,
		EntryOrderType:                 entryType,
		DisableTakeProfit:              true,
	}

	intent, ok, sizingSubReason := BuildSafeDecimalOrderIntentWithReason(snap, effectiveEquity, availBal, cand.Side, rawEntry, cand.ATR14, sizingCfg)
	if !ok {
		return model.OrderIntent{}, false, "SIZING_OR_SL_GUARD_FAILED", sizingSubReason
	}
	intent.StrategyID = NormalizeStrategyID(cand.StrategyID)
	intent.EntryOrderType = entryType
	intent.SubReason = cand.SubReason
	fr := cand.FundingRate
	if fr == 0 {
		fr = snap.FundingRate
	}
	intent.EntryFundingRate = fr
	if entryType == "LIMIT" && slv.LimitTTL > 0 {
		intent.LimitTTL = slv.LimitTTL
	}
	return intent, true, "SIGNAL_APPROVED", cand.SubReason
}

// BuildDuoExitProfiles constructs per-sleeve Chandelier exit profiles for ALL sleeves (SLV2, SLV3, SLV4) regardless of Enabled,
// so pausing new entries on a sleeve preserves Chandelier protection and MaxHoldingDuration on existing open positions across restarts.
func BuildDuoExitProfiles(cfg *config.Config) map[string]protection.StrategyExitProfile {
	if cfg == nil {
		return nil
	}
	makeProfile := func(s config.DuoSleeveConfig) protection.StrategyExitProfile {
		return protection.StrategyExitProfile{
			HasOverride:            true,
			PartialTPEnabled:       false,
			Tier1BEEnabled:         false,
			Tier2ProfitLockEnabled: false,
			TrailingEnabled:        s.TrailingEnabled,
			ChandelierTrailing:     s.ChandelierTrailing,
			TrailingActivateATR:    s.TrailingActivateATR,
			TrailingDistanceATR:    s.TrailingDistanceATR,
			StaleLossExitDuration:  0,
			MaxHoldingDuration:     s.MaxHoldingDuration,
		}
	}
	return map[string]protection.StrategyExitProfile{
		StrategyIDSLV2CTA4hLong:       makeProfile(cfg.Duo.SLV2),
		StrategyIDSLV3Trend2hShort:    makeProfile(cfg.Duo.SLV3),
		StrategyIDSLV4Carry4hLong:     makeProfile(cfg.Duo.SLV4),
		StrategyIDSLV5Pullback1hShort: makeProfile(cfg.Duo.SLV5),
	}
}

// CompareDuoCandidates defines deterministic cycle-ranking order across Replay Backtest, DryRun, and Live:
// base sleeves (SLV2/SLV3/SLV4) before standby (SLV5), then higher Score first, then Symbol ascending, then StrategyID ascending.
func CompareDuoCandidates(a, b DuoCandidate) int {
	aStandby := IsSLV5Strategy(a.StrategyID)
	bStandby := IsSLV5Strategy(b.StrategyID)
	if aStandby != bStandby {
		if !aStandby {
			return -1
		}
		return 1
	}
	if a.Score != b.Score {
		if a.Score > b.Score {
			return -1
		}
		return 1
	}
	if a.Symbol != b.Symbol {
		return strings.Compare(a.Symbol, b.Symbol)
	}
	return strings.Compare(a.StrategyID, b.StrategyID)
}

// CheckCycleSlotLimits enforces per-cycle entry caps, global slot limits, directional slot caps,
// and per-symbol exclusivity identically across Replay Backtest, DryRun, and Live.
func CheckCycleSlotLimits(
	cand DuoCandidate,
	acceptedInCycle, maxEntriesPerCycle int,
	activeSlots, maxSlots int,
	activeLongSlots, activeShortSlots, maxDirectionalSlots int,
	symbolAlreadyActive bool,
) (allowed bool, reason, subReason string) {
	if maxSlots <= 0 {
		maxSlots = 6
	}
	if maxEntriesPerCycle > 0 && acceptedInCycle >= maxEntriesPerCycle {
		return false, "MAX_CYCLE_CAP_REACHED", fmt.Sprintf("CYCLE_%d_MAX_%d", acceptedInCycle, maxEntriesPerCycle)
	}
	if activeSlots >= maxSlots {
		return false, "MAX_SLOTS_REACHED", fmt.Sprintf("SLOTS_%d_MAX_%d", activeSlots, maxSlots)
	}
	if IsDirectionalSlotCapReached(cand.Side, activeLongSlots, activeShortSlots, maxDirectionalSlots) {
		sideUsed := activeShortSlots
		if cand.Side == model.SideLong {
			sideUsed = activeLongSlots
		}
		return false, "MAX_DIRECTIONAL_SLOTS_REACHED", fmt.Sprintf("%s_%d_MAX_%d", cand.Side, sideUsed, maxDirectionalSlots)
	}
	if symbolAlreadyActive {
		return false, "SYMBOL_ALREADY_ACTIVE", ""
	}
	return true, "", ""
}

// CheckStandbyOwnSlotLimit enforces StandbyMaxOwnSlots for SLV5 across Replay Backtest, DryRun, and Live.
func CheckStandbyOwnSlotLimit(cand DuoCandidate, activeStandbySlots int, cfg EvaluatorConfig) (allowed bool, reason, subReason string) {
	if IsSLV5Strategy(cand.StrategyID) && cfg.SLV5.StandbyMaxOwnSlots > 0 && activeStandbySlots >= cfg.SLV5.StandbyMaxOwnSlots {
		return false, "STANDBY_MAX_OWN_SLOTS_REACHED", fmt.Sprintf("SLV5_%d_MAX_%d", activeStandbySlots, cfg.SLV5.StandbyMaxOwnSlots)
	}
	return true, "", ""
}

// SleeveSlotFilter returns a predicate matching active positions/orders belonging to the same sleeve as strategyID.
func SleeveSlotFilter(strategyID string) func(string) bool {
	switch {
	case IsSLV2Strategy(strategyID):
		return IsSLV2Strategy
	case IsSLV3Strategy(strategyID):
		return IsSLV3Strategy
	case IsSLV4Strategy(strategyID):
		return IsSLV4Strategy
	case IsSLV5Strategy(strategyID):
		return IsSLV5Strategy
	default:
		norm := NormalizeStrategyID(strategyID)
		return func(id string) bool { return NormalizeStrategyID(id) == norm }
	}
}

// CheckSleeveOwnSlotLimit enforces optional per-sleeve MaxOwnSlots caps across Replay Backtest, DryRun, and Live.
func CheckSleeveOwnSlotLimit(cand DuoCandidate, activeOwnSlots int, cfg EvaluatorConfig) (allowed bool, reason, subReason string) {
	var maxOwn int
	switch {
	case IsSLV2Strategy(cand.StrategyID):
		maxOwn = cfg.SLV2.MaxOwnSlots
	case IsSLV3Strategy(cand.StrategyID):
		maxOwn = cfg.SLV3.MaxOwnSlots
	case IsSLV4Strategy(cand.StrategyID):
		maxOwn = cfg.SLV4.MaxOwnSlots
	case IsSLV5Strategy(cand.StrategyID):
		maxOwn = cfg.SLV5.MaxOwnSlots
	}
	if maxOwn > 0 && activeOwnSlots >= maxOwn {
		return false, "SLEEVE_MAX_OWN_SLOTS_REACHED", fmt.Sprintf("%s_%d_MAX_%d", NormalizeStrategyID(cand.StrategyID), activeOwnSlots, maxOwn)
	}
	return true, "", ""
}
