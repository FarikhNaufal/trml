package indicator

import (
	"math"

	"trml/internal/model"
)

// CalculateEMA menghitung Exponential Moving Average dari slice candle.
// Menggunakan SMA dari 'period' bar pertama sebagai seed, lalu menerapkan rekursi multiplier = 2 / (period + 1).
func CalculateEMA(candles []model.Candle, period int) float64 {
	val, _ := CalculateEMASafe(candles, period)
	return val
}

// CalculateEMASafe menghitung EMA dan mengembalikan false jika panjang candle tidak mencukupi atau hasil invalid
func CalculateEMASafe(candles []model.Candle, period int) (float64, bool) {
	if len(candles) < period || period <= 0 {
		return 0.0, false
	}
	sum := 0.0
	for i := 0; i < period; i++ {
		c := candles[i].Close
		if math.IsNaN(c) || math.IsInf(c, 0) || c <= 0 {
			return 0.0, false
		}
		sum += c
	}
	ema := sum / float64(period)
	if math.IsNaN(ema) || math.IsInf(ema, 0) || ema <= 0 {
		return 0.0, false
	}
	multiplier := 2.0 / float64(period+1)

	for i := period; i < len(candles); i++ {
		c := candles[i].Close
		if math.IsNaN(c) || math.IsInf(c, 0) || c <= 0 {
			return 0.0, false
		}
		ema = (c-ema)*multiplier + ema
	}
	if math.IsNaN(ema) || math.IsInf(ema, 0) || ema <= 0 {
		return 0.0, false
	}
	return ema, true
}

// CalculateATR menghitung Average True Range menggunakan Wilder's Smoothing (RMA).
// Membutuhkan minimal (period + 1) candle: period candle untuk seed SMA awal dari True Range,
// dan candle-candle selanjutnya untuk rekursi smoothing RMA: ATR_t = ((ATR_{t-1} * (N-1)) + TR_t) / N.
func CalculateATR(candles []model.Candle, period int) float64 {
	val, _ := CalculateATRSafe(candles, period)
	return val
}

// CalculateATRSafe menghitung ATR dan mengembalikan false jika panjang candle tidak mencukupi atau hasil invalid
func CalculateATRSafe(candles []model.Candle, period int) (float64, bool) {
	if len(candles) < period+1 || period <= 0 {
		return 0.0, false
	}
	sumTR := 0.0
	atr := 0.0
	for i := 1; i < len(candles); i++ {
		if math.IsNaN(candles[i].High) || math.IsNaN(candles[i].Low) || math.IsNaN(candles[i].Close) ||
			math.IsNaN(candles[i-1].Close) || math.IsInf(candles[i].High, 0) || math.IsInf(candles[i].Low, 0) ||
			math.IsInf(candles[i].Close, 0) || math.IsInf(candles[i-1].Close, 0) {
			return 0.0, false
		}
		highLow := candles[i].High - candles[i].Low
		highPrevClose := math.Abs(candles[i].High - candles[i-1].Close)
		lowPrevClose := math.Abs(candles[i].Low - candles[i-1].Close)
		tr := math.Max(highLow, math.Max(highPrevClose, lowPrevClose))
		if math.IsNaN(tr) || math.IsInf(tr, 0) || tr < 0 {
			return 0.0, false
		}
		if i <= period {
			sumTR += tr
			if i == period {
				atr = sumTR / float64(period)
				if math.IsNaN(atr) || math.IsInf(atr, 0) || atr <= 0 {
					return 0.0, false
				}
			}
		} else {
			atr = ((atr * float64(period-1)) + tr) / float64(period)
		}
	}
	if math.IsNaN(atr) || math.IsInf(atr, 0) || atr <= 0 {
		return 0.0, false
	}
	return atr, true
}

// CalculateEfficiencyRatio computes Kaufman's Efficiency Ratio over the last `period` steps:
// ER = |Close[last] - Close[last-period]| / sum_{k=last-period+1..last} |Close[k] - Close[k-1]|.
func CalculateEfficiencyRatio(candles []model.Candle, period int) (float64, bool) {
	if period <= 0 || len(candles) <= period {
		return 0.0, false
	}
	start := len(candles) - 1 - period
	cStart := candles[start].Close
	cEnd := candles[len(candles)-1].Close
	if math.IsNaN(cStart) || math.IsInf(cStart, 0) || cStart <= 0 ||
		math.IsNaN(cEnd) || math.IsInf(cEnd, 0) || cEnd <= 0 {
		return 0.0, false
	}
	netMove := math.Abs(cEnd - cStart)
	path := 0.0
	for k := start + 1; k < len(candles); k++ {
		c := candles[k].Close
		prev := candles[k-1].Close
		if math.IsNaN(c) || math.IsInf(c, 0) || c <= 0 ||
			math.IsNaN(prev) || math.IsInf(prev, 0) || prev <= 0 {
			return 0.0, false
		}
		path += math.Abs(c - prev)
	}
	if path <= 0 || math.IsNaN(path) || math.IsInf(path, 0) {
		return 0.0, true
	}
	return netMove / path, true
}

// CalculateVolumeRatio computes the quote volume ratio of the latest closed candle against
// the mean quote volume of the preceding `lookback` closed candles.
func CalculateVolumeRatio(candles []model.Candle, lookback int) float64 {
	if lookback <= 0 || len(candles) <= lookback {
		return 0.0
	}
	last := candles[len(candles)-1].QuoteVolumeUSDT
	if math.IsNaN(last) || math.IsInf(last, 0) || last < 0 {
		return 0.0
	}
	sum := 0.0
	start := len(candles) - 1 - lookback
	for i := start; i < len(candles)-1; i++ {
		qv := candles[i].QuoteVolumeUSDT
		if math.IsNaN(qv) || math.IsInf(qv, 0) || qv < 0 {
			return 0.0
		}
		sum += qv
	}
	avg := sum / float64(lookback)
	if avg <= 0 || math.IsNaN(avg) || math.IsInf(avg, 0) {
		return 0.0
	}
	return last / avg
}
