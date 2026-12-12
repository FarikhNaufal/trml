package strategy

import (
	"sort"
	"time"

	"trml/internal/indicator"
	"trml/internal/model"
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
