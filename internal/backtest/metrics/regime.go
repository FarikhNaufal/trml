package metrics

import (
	"sort"
	"time"

	"trml/internal/backtest/data"
	"trml/internal/indicator"
	"trml/internal/model"
)

const (
	RegimeBTCBull    = "BTC_BULL"
	RegimeBTCBear    = "BTC_BEAR"
	RegimeBTCChopVol = "BTC_CHOP_HIGH_VOL"
	RegimeUnknown    = "BTC_UNCLASSIFIED"
)

// ClassifyBTCRegimes stratifies trade outcomes by benchmark BTC 4h market regime at each trade's entry time.
// Uses only completed 4h benchmark bars with CloseTime <= trade.EntryTime (zero look-ahead),
// matching ClassifyBTC4hRegime (EMA50, EMA200, ER20 >= 0.25).
func ClassifyBTCRegimes(trades []AggregatedTrade, btcCandles []data.HistoricalCandle) []SegmentStats {
	if len(trades) == 0 || len(btcCandles) == 0 {
		return nil
	}

	btc4h := resampleBTC4hCandles(btcCandles)
	if len(btc4h) == 0 {
		unknown := newSegment(RegimeUnknown)
		for i := range trades {
			trades[i].Regime = RegimeUnknown
			unknown.addTrade(trades[i])
		}
		return []SegmentStats{
			newSegment(RegimeBTCBull).finalize(),
			newSegment(RegimeBTCBear).finalize(),
			newSegment(RegimeBTCChopVol).finalize(),
			unknown.finalize(),
		}
	}

	bull := newSegment(RegimeBTCBull)
	bear := newSegment(RegimeBTCBear)
	chop := newSegment(RegimeBTCChopVol)
	unknown := newSegment(RegimeUnknown)

	for i := range trades {
		regime := ClassifyTradeRegimeAtTime(btc4h, trades[i].EntryTime)
		trades[i].Regime = regime
		switch regime {
		case RegimeBTCBull:
			bull.addTrade(trades[i])
		case RegimeBTCBear:
			bear.addTrade(trades[i])
		case RegimeBTCChopVol:
			chop.addTrade(trades[i])
		default:
			unknown.addTrade(trades[i])
		}
	}

	out := []SegmentStats{
		bull.finalize(),
		bear.finalize(),
		chop.finalize(),
	}
	if unknown.stat.TotalTrades > 0 {
		out = append(out, unknown.finalize())
	}
	return out
}

// ClassifyTradeRegimeAtTime classifies one timestamp against causal resampled 4h BTC candles.
func ClassifyTradeRegimeAtTime(btc4h []model.Candle, entryTime time.Time) string {
	idx := sort.Search(len(btc4h), func(i int) bool {
		return normalizeRegimeCloseTime(btc4h[i].CloseTime).After(entryTime)
	})
	if idx < 201 {
		return RegimeUnknown
	}
	start := idx - 600
	if start < 0 {
		start = 0
	}
	return detectWindowRegime(btc4h[start:idx])
}

func normalizeRegimeCloseTime(t time.Time) time.Time {
	if t.UnixMilli()%1000 == 999 {
		return t.Add(time.Millisecond)
	}
	return t
}

func resampleBTC4hCandles(btcCandles []data.HistoricalCandle) []model.Candle {
	sorted := make([]data.HistoricalCandle, 0, len(btcCandles))
	for _, c := range btcCandles {
		if c.Close <= 0 {
			continue
		}
		sorted = append(sorted, c)
	}
	sort.Slice(sorted, func(i, j int) bool {
		if !sorted[i].OpenTime.Equal(sorted[j].OpenTime) {
			return sorted[i].OpenTime.Before(sorted[j].OpenTime)
		}
		return sorted[i].CloseTime.Before(sorted[j].CloseTime)
	})

	// Deduplicate identical OpenTime timestamps (retaining the latest sample).
	dedup := make([]data.HistoricalCandle, 0, len(sorted))
	for _, c := range sorted {
		if len(dedup) > 0 && dedup[len(dedup)-1].OpenTime.Equal(c.OpenTime) {
			dedup[len(dedup)-1] = c
			continue
		}
		dedup = append(dedup, c)
	}

	// Infer sub-bar duration from minimum positive OpenTime spacing so leading gaps don't inflate subDur.
	subDur := time.Duration(0)
	for i := 1; i < len(dedup); i++ {
		if d := dedup[i].OpenTime.Sub(dedup[i-1].OpenTime); d > 0 && d <= 4*time.Hour {
			if subDur == 0 || d < subDur {
				subDur = d
			}
		}
	}
	if subDur == 0 && len(dedup) > 0 {
		if d := normalizeRegimeCloseTime(dedup[0].CloseTime).Sub(dedup[0].OpenTime); d > 0 && d <= 4*time.Hour {
			subDur = d
		}
	}

	const bucketDur = 4 * time.Hour
	expectedBars := 1
	if subDur > 0 && subDur < bucketDur && bucketDur%subDur == 0 {
		expectedBars = int(bucketDur / subDur)
	}
	out := make([]model.Candle, 0, len(dedup))
	var (
		hasCur      bool
		curBucket   time.Time
		curCandle   model.Candle
		curCount    int
		lastCloseTs time.Time
	)

	flushIfComplete := func() {
		if !hasCur {
			return
		}
		bucketEnd := curBucket.Add(bucketDur)
		// Completed if lastCloseTs reached bucketEnd and expected sub-bar count is present.
		completeTol := subDur + time.Minute
		if subDur <= 0 || subDur >= bucketDur {
			completeTol = 5 * time.Minute
		}
		if bucketEnd.Sub(lastCloseTs) <= completeTol && (expectedBars <= 1 || curCount == expectedBars) {
			curCandle.OpenTime = curBucket
			curCandle.CloseTime = bucketEnd.Add(-time.Millisecond)
			out = append(out, curCandle)
		}
	}

	for _, c := range dedup {
		mc := c.ToModelCandle()
		bStart := mc.OpenTime.UTC().Truncate(bucketDur)
		normClose := normalizeRegimeCloseTime(mc.CloseTime)
		if !hasCur || !bStart.Equal(curBucket) {
			flushIfComplete()
			hasCur = true
			curBucket = bStart
			curCandle = mc
			curCount = 1
			lastCloseTs = normClose
			continue
		}
		curCount++
		if mc.High > curCandle.High {
			curCandle.High = mc.High
		}
		if mc.Low < curCandle.Low {
			curCandle.Low = mc.Low
		}
		curCandle.Close = mc.Close
		curCandle.VolumeBase += mc.VolumeBase
		curCandle.QuoteVolumeUSDT += mc.QuoteVolumeUSDT
		curCandle.TakerBuyQuoteUSDT += mc.TakerBuyQuoteUSDT
		lastCloseTs = normClose
	}
	flushIfComplete()
	return out
}

func detectWindowRegime(window []model.Candle) string {
	n := len(window)
	if n < 201 {
		return RegimeUnknown
	}
	lastClose := window[n-1].Close
	if lastClose <= 0 {
		return RegimeUnknown
	}

	ema50, ok50 := indicator.CalculateEMASafe(window, 50)
	ema200, ok200 := indicator.CalculateEMASafe(window, 200)
	er20, okER := indicator.CalculateEfficiencyRatio(window, 20)
	if !ok50 || !ok200 || !okER || ema50 <= 0 || ema200 <= 0 {
		return RegimeUnknown
	}

	if lastClose > ema200 && ema50 > ema200 && er20 >= 0.25 {
		return RegimeBTCBull
	}
	if lastClose < ema200 && ema50 < ema200 && er20 >= 0.25 {
		return RegimeBTCBear
	}
	return RegimeBTCChopVol
}
