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

// Is8HourCloseTimestamp reports whether t falls on an exact UTC 8h bar boundary (00:00, 08:00, 16:00).
func Is8HourCloseTimestamp(t time.Time) bool {
	if t.IsZero() {
		return false
	}
	norm := model.NormalizeCloseTimeBoundary(t).UTC()
	return norm.Hour()%8 == 0 && norm.Minute() == 0 && norm.Second() == 0
}

// Is4HourCloseTimestamp reports whether t falls on an exact UTC 4h bar boundary.
func Is4HourCloseTimestamp(t time.Time) bool {
	if t.IsZero() {
		return false
	}
	norm := model.NormalizeCloseTimeBoundary(t).UTC()
	return norm.Hour()%4 == 0 && norm.Minute() == 0 && norm.Second() == 0
}

// Is2HourCloseTimestamp reports whether t falls on an exact UTC 2h bar boundary.
func Is2HourCloseTimestamp(t time.Time) bool {
	if t.IsZero() {
		return false
	}
	norm := model.NormalizeCloseTimeBoundary(t).UTC()
	return norm.Hour()%2 == 0 && norm.Minute() == 0 && norm.Second() == 0
}

type intervalResampleBucket struct {
	candle        model.Candle
	count         int
	seenOpen      map[int64]bool
	firstOpenTime time.Time
	lastOpenTime  time.Time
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

	// Single zero-allocation pass checking monotonicity and duplicates while inferring step.
	var inferredStep time.Duration
	var prevOpen time.Time
	var prevOpenMs int64
	hasPrevOpenMs := false
	isOrderedUnique := true
	validCount := 0
	for _, c := range candles {
		ref := c.OpenTime
		if ref.IsZero() {
			ref = c.CloseTime
		}
		if ref.IsZero() {
			continue
		}
		if !prevOpen.IsZero() {
			if ref.After(prevOpen) {
				step := ref.Sub(prevOpen)
				if inferredStep == 0 || step < inferredStep {
					inferredStep = step
				}
			} else if ref.Before(prevOpen) {
				isOrderedUnique = false
				break
			}
		}
		prevOpen = ref
		if !isFinitePositive(c.Open) || !isFinitePositive(c.High) ||
			!isFinitePositive(c.Low) || !isFinitePositive(c.Close) || c.Low > c.High {
			continue
		}
		if !c.OpenTime.IsZero() {
			ms := c.OpenTime.UTC().UnixMilli()
			if hasPrevOpenMs && ms <= prevOpenMs {
				isOrderedUnique = false
				break
			}
			prevOpenMs = ms
			hasPrevOpenMs = true
		}
		validCount++
	}
	if validCount == 0 {
		return nil
	}
	if !isOrderedUnique {
		return resampleCompletedIntervalStrictMap(candles, targetDur, expectedSubStep)
	}

	// Zero-map single-pass streaming aggregation for the ordered unique common case.
	estBuckets := validCount/4 + 1
	if requiredBars > 4 {
		estBuckets = validCount/requiredBars + 1
	}
	out := make([]model.Candle, 0, estBuckets)
	var cur model.Candle
	var curBucketKey int64
	curCount := 0
	hasCur := false

	flush := func() {
		if !hasCur {
			return
		}
		if requiredBars > 0 && curCount != requiredBars {
			return
		}
		almostDone := cur.OpenTime.Add(targetDur - time.Minute)
		if !cur.CloseTime.IsZero() && cur.CloseTime.Before(almostDone) {
			return
		}
		out = append(out, cur)
	}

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

		if !hasCur || bucketKey != curBucketKey {
			flush()
			curBucketKey = bucketKey
			curCount = 1
			hasCur = true
			cur = model.Candle{
				OpenTime:          time.Unix(bucketKey, 0).UTC(),
				CloseTime:         cClose,
				Open:              c.Open,
				High:              c.High,
				Low:               c.Low,
				Close:             c.Close,
				VolumeBase:        volBase,
				QuoteVolumeUSDT:   quoteVol,
				TakerBuyQuoteUSDT: takerQuote,
			}
			continue
		}
		if c.High > cur.High {
			cur.High = c.High
		}
		if c.Low < cur.Low {
			cur.Low = c.Low
		}
		cur.Close = c.Close
		if cClose.After(cur.CloseTime) {
			cur.CloseTime = cClose
		}
		cur.VolumeBase += volBase
		cur.QuoteVolumeUSDT += quoteVol
		cur.TakerBuyQuoteUSDT += takerQuote
		curCount++
	}
	flush()
	if len(out) == 0 {
		return nil
	}
	return out
}

func resampleCompletedIntervalStrictMap(candles []model.Candle, targetDur, expectedSubStep time.Duration) []model.Candle {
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
				seenOpen:      make(map[int64]bool, capSeen),
				firstOpenTime: ref,
				lastOpenTime:  ref,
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

		if ref.Before(b.firstOpenTime) {
			b.candle.Open = c.Open
			b.firstOpenTime = ref
		}
		if c.High > b.candle.High {
			b.candle.High = c.High
		}
		if c.Low < b.candle.Low {
			b.candle.Low = c.Low
		}
		if ref.After(b.lastOpenTime) || (ref.Equal(b.lastOpenTime) && cClose.After(b.candle.CloseTime)) {
			b.candle.Close = c.Close
			b.lastOpenTime = ref
		}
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
			copy(existing[:maxBars], existing[len(existing)-maxBars:])
			return existing[:maxBars]
		}
		return existing
	}

	if maxBars <= 0 {
		for _, c := range completed {
			if !lastOpen.IsZero() && !c.OpenTime.After(lastOpen) {
				continue
			}
			existing = append(existing, c)
			lastOpen = c.OpenTime
		}
		return existing
	}

	origLastOpen := lastOpen
	total := len(existing) + appended
	var out []model.Candle
	skipNew := 0
	if total <= maxBars {
		if cap(existing) < maxBars {
			buf := make([]model.Candle, len(existing), maxBars)
			copy(buf, existing)
			out = buf
		} else {
			out = existing
		}
	} else {
		keep := maxBars - appended
		if keep <= 0 {
			skipNew = appended - maxBars
			if cap(existing) < maxBars {
				out = make([]model.Candle, 0, maxBars)
			} else {
				out = existing[:0]
			}
		} else {
			if cap(existing) < maxBars {
				buf := make([]model.Candle, keep, maxBars)
				copy(buf, existing[len(existing)-keep:])
				out = buf
			} else {
				copy(existing[:keep], existing[len(existing)-keep:])
				out = existing[:keep]
			}
		}
	}
	for _, c := range completed {
		if !origLastOpen.IsZero() && !c.OpenTime.After(origLastOpen) {
			continue
		}
		origLastOpen = c.OpenTime
		if skipNew > 0 {
			skipNew--
			continue
		}
		out = append(out, c)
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

// ResampleCompleted8HourlyStrict deterministically aggregates closed sub-8h candles into complete UTC 8h bars.
func ResampleCompleted8HourlyStrict(candles []model.Candle, expectedSubStep time.Duration) []model.Candle {
	return resampleCompletedIntervalStrict(candles, 8*time.Hour, expectedSubStep)
}

// MergeCompletedMulti4hBar appends one completed multi-4h bar (such as 8h = 2x4h or 1d = 6x4h) ending at barClose
// when sym4h contains contiguous valid 4h bars covering the entire interval.
func MergeCompletedMulti4hBar(existing, sym4h []model.Candle, barClose time.Time, count4h, maxBars int) []model.Candle {
	if len(sym4h) < count4h || count4h <= 0 {
		return existing
	}
	dur := time.Duration(count4h) * 4 * time.Hour
	bc := barClose.UTC()
	barStart := bc.Add(-dur)
	if len(existing) > 0 && !existing[len(existing)-1].OpenTime.Before(barStart) {
		return existing
	}

	targetLastOpen := bc.Add(-4 * time.Hour)
	endIdx := -1
	for i := len(sym4h) - 1; i >= count4h-1; i-- {
		if sym4h[i].OpenTime.Equal(targetLastOpen) {
			endIdx = i
			break
		}
		if sym4h[i].OpenTime.Before(targetLastOpen) {
			break
		}
	}
	if endIdx < count4h-1 {
		return existing
	}

	var maxH, minL, sumV, sumQV, sumTQ float64
	firstIdx := endIdx - (count4h - 1)
	for k := 0; k < count4h; k++ {
		b := sym4h[firstIdx+k]
		if !b.OpenTime.Equal(barStart.Add(time.Duration(k) * 4 * time.Hour)) {
			return existing
		}
		if !isFinitePositive(b.Open) || !isFinitePositive(b.High) || !isFinitePositive(b.Low) || !isFinitePositive(b.Close) ||
			b.Low > b.High || !isFiniteFloat(b.VolumeBase) || b.VolumeBase < 0 ||
			!isFiniteFloat(b.QuoteVolumeUSDT) || b.QuoteVolumeUSDT < 0 {
			return existing
		}
		if k == 0 || b.High > maxH {
			maxH = b.High
		}
		if k == 0 || b.Low < minL {
			minL = b.Low
		}
		sumV += b.VolumeBase
		sumQV += b.QuoteVolumeUSDT
		if isFiniteFloat(b.TakerBuyQuoteUSDT) && b.TakerBuyQuoteUSDT > 0 {
			sumTQ += b.TakerBuyQuoteUSDT
		}
	}

	outBar := model.Candle{
		OpenTime:          barStart,
		CloseTime:         sym4h[endIdx].CloseTime,
		Open:              sym4h[firstIdx].Open,
		High:              maxH,
		Low:               minL,
		Close:             sym4h[endIdx].Close,
		VolumeBase:        sumV,
		QuoteVolumeUSDT:   sumQV,
		TakerBuyQuoteUSDT: sumTQ,
	}
	if maxBars <= 0 {
		return append(existing, outBar)
	}
	if len(existing) < maxBars {
		if cap(existing) < maxBars {
			buf := make([]model.Candle, len(existing), maxBars)
			copy(buf, existing)
			existing = buf
		}
		return append(existing, outBar)
	}
	keep := maxBars - 1
	if cap(existing) < maxBars {
		buf := make([]model.Candle, keep, maxBars)
		if keep > 0 {
			copy(buf, existing[len(existing)-keep:])
		}
		existing = buf
	} else {
		if keep > 0 {
			copy(existing[:keep], existing[len(existing)-keep:])
		}
		existing = existing[:keep]
	}
	return append(existing, outBar)
}

// MergeCompleted8HourlyFrom4h appends a completed UTC 8h bar (00/08/16 close) built from 2 contiguous 4h bars.
func MergeCompleted8HourlyFrom4h(existing, sym4h []model.Candle, h8Close time.Time, maxBars int) []model.Candle {
	hc := h8Close.UTC()
	if hc.Hour()%8 != 0 || hc.Minute() != 0 || hc.Second() != 0 {
		return existing
	}
	return MergeCompletedMulti4hBar(existing, sym4h, hc, 2, maxBars)
}

// MergeCompletedDailyFrom4h appends a completed UTC daily bar (00:00 close) built from 6 contiguous 4h bars.
func MergeCompletedDailyFrom4h(existing, sym4h []model.Candle, dayClose time.Time, maxBars int) []model.Candle {
	dc := dayClose.UTC()
	if dc.Hour() != 0 || dc.Minute() != 0 || dc.Second() != 0 {
		return existing
	}
	return MergeCompletedMulti4hBar(existing, sym4h, dc, 6, maxBars)
}

// ClassifyBTC1dBullTrend classifies whether BTC's latest completed UTC daily close is strictly above daily EMA50.
func ClassifyBTC1dBullTrend(btc1d []model.Candle, evalCloseUTC time.Time) (bull bool, valid bool, closePx float64, ema50 float64) {
	if len(btc1d) < 50 {
		return false, false, 0, 0
	}
	if !evalCloseUTC.IsZero() {
		expectedLastDayStart := evalCloseUTC.UTC().Truncate(24 * time.Hour).Add(-24 * time.Hour)
		if !btc1d[len(btc1d)-1].OpenTime.Equal(expectedLastDayStart) {
			return false, false, 0, 0
		}
	}
	if len(btc1d) > SLV6BTC1dHistoryCap {
		btc1d = btc1d[len(btc1d)-SLV6BTC1dHistoryCap:]
	}
	e50, ok50 := indicator.CalculateEMASafe(btc1d, 50)
	if !ok50 || !isFinitePositive(e50) {
		return false, false, 0, 0
	}
	lastClose := btc1d[len(btc1d)-1].Close
	if !isFinitePositive(lastClose) {
		return false, false, 0, 0
	}
	return lastClose > e50, true, lastClose, e50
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
