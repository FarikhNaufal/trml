package data

import (
	"fmt"
	"math"
	"sort"
	"time"
)

// ValidateCandles memeriksa kualitas data candlestick secara menyeluruh dan mengembalikan DataValidationResult.
func ValidateCandles(symbol string, candles []HistoricalCandle, expectedStep time.Duration) DataValidationResult {
	res := DataValidationResult{
		Symbol:    symbol,
		TotalBars: len(candles),
		Warnings:  make([]string, 0),
	}

	if len(candles) == 0 {
		res.Warnings = append(res.Warnings, "kumpulan candle kosong (0 bar)")
		return res
	}

	// Pastikan terurut berdasarkan OpenTime
	sort.Slice(candles, func(i, j int) bool {
		return candles[i].OpenTime.Before(candles[j].OpenTime)
	})

	res.StartTime = candles[0].OpenTime
	res.EndTime = candles[len(candles)-1].CloseTime

	seenTimes := make(map[int64]bool)
	nowUTC := time.Now().UTC()

	for i := 0; i < len(candles); i++ {
		c := candles[i]
		openMs := c.OpenTime.UnixMilli()

		// Deteksi duplikasi
		if seenTimes[openMs] {
			res.Duplicates++
		}
		seenTimes[openMs] = true

		if c.CloseTime.After(nowUTC) {
			res.FutureBars++
		}

		// Deteksi harga tidak valid / NaN / Inf
		if math.IsNaN(c.Open) || math.IsNaN(c.High) || math.IsNaN(c.Low) || math.IsNaN(c.Close) ||
			math.IsInf(c.Open, 0) || math.IsInf(c.High, 0) || math.IsInf(c.Low, 0) || math.IsInf(c.Close, 0) ||
			c.Open <= 0 || c.High <= 0 || c.Low <= 0 || c.Close <= 0 {
			res.OHLCAnomalies++
			res.Warnings = append(res.Warnings, fmt.Sprintf("bar %s memiliki harga <= 0 atau NaN/Inf", c.OpenTime.Format(time.RFC3339)))
		} else if c.Low > c.High || c.Low > math.Min(c.Open, c.Close) || c.High < math.Max(c.Open, c.Close) {
			res.OHLCAnomalies++
			res.Warnings = append(res.Warnings, fmt.Sprintf("bar %s anomali High/Low vs Open/Close", c.OpenTime.Format(time.RFC3339)))
		}

		// Deteksi volume nol
		if c.Volume <= 0 {
			res.ZeroVolCount++
		}

		// Deteksi celah waktu (gap) terhadap bar sebelumnya
		if i > 0 {
			prev := candles[i-1]
			diff := c.OpenTime.Sub(prev.OpenTime)
			if diff > expectedStep {
				res.GapsCount++
				if res.GapsCount <= 5 { // batasi log warning agar tidak flood
					res.Warnings = append(res.Warnings, fmt.Sprintf("gap waktu terdeteksi antara %s dan %s (durasi: %v)", prev.OpenTime.Format(time.RFC3339), c.OpenTime.Format(time.RFC3339), diff))
				}
			}
		}
	}

	if res.GapsCount > 5 {
		res.Warnings = append(res.Warnings, fmt.Sprintf("total %d gap waktu terdeteksi pada simbol %s", res.GapsCount, symbol))
	}

	return res
}

// GapSample records one example time gap detected in historical candle data.
type GapSample struct {
	Symbol      string    `json:"symbol"`
	PrevTime    time.Time `json:"prev_time"`
	NextTime    time.Time `json:"next_time"`
	MissingBars int       `json:"missing_bars"`
}

// DataIntegritySummary aggregates candle quality checks across all loaded symbols.
type DataIntegritySummary struct {
	SymbolsChecked      int         `json:"symbols_checked"`
	SymbolsWithGaps     int         `json:"symbols_with_gaps"`
	TotalGaps           int         `json:"total_gaps"`
	TotalGapMissingBars int         `json:"total_gap_missing_bars"`
	ZeroVolBars         int         `json:"zero_vol_bars"`
	OHLCAnomalies       int         `json:"ohlc_anomalies"`
	GapSamples          []GapSample `json:"gap_samples,omitempty"`
}

// TrimSettlingPhantomTail removes trailing zero-volume phantom bars emitted after a SETTLING/delisted contract stops trading.
func TrimSettlingPhantomTail(candles []HistoricalCandle, minFlatTailBars int) []HistoricalCandle {
	if len(candles) == 0 {
		return nil
	}
	if minFlatTailBars <= 0 {
		minFlatTailBars = 4
	}
	lastActive := -1
	for i := len(candles) - 1; i >= 0; i-- {
		if candles[i].Volume > 0 || candles[i].TradeCount > 0 {
			lastActive = i
			break
		}
	}
	if lastActive < 0 {
		return nil
	}
	if len(candles)-1-lastActive >= minFlatTailBars {
		return candles[:lastActive+1]
	}
	return candles
}

// ValidateCandleMap inspects all loaded symbol candle slices for internal time gaps and OHLC/volume anomalies.
func ValidateCandleMap(candleMap map[string][]HistoricalCandle, expectedStep time.Duration) DataIntegritySummary {
	var out DataIntegritySummary
	if len(candleMap) == 0 || expectedStep <= 0 {
		return out
	}

	syms := make([]string, 0, len(candleMap))
	for sym := range candleMap {
		syms = append(syms, sym)
	}
	sort.Strings(syms)

	for _, sym := range syms {
		candles := candleMap[sym]
		out.SymbolsChecked++
		rep := ValidateCandles(sym, candles, expectedStep)
		out.ZeroVolBars += rep.ZeroVolCount
		out.OHLCAnomalies += rep.OHLCAnomalies
		if rep.GapsCount == 0 {
			continue
		}
		out.SymbolsWithGaps++
		out.TotalGaps += rep.GapsCount
		for i := 1; i < len(candles); i++ {
			diff := candles[i].OpenTime.Sub(candles[i-1].OpenTime)
			if diff > expectedStep {
				missing := int(diff/expectedStep) - 1
				if missing < 1 {
					missing = 1
				}
				out.TotalGapMissingBars += missing
				if len(out.GapSamples) < 10 {
					out.GapSamples = append(out.GapSamples, GapSample{
						Symbol:      sym,
						PrevTime:    candles[i-1].OpenTime,
						NextTime:    candles[i].OpenTime,
						MissingBars: missing,
					})
				}
			}
		}
	}
	return out
}


