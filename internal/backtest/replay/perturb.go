package replay

import (
	"hash/fnv"
	"math"
	"math/rand"
	"slices"
	"time"

	"trml/internal/backtest/data"
)

// CandlePerturbConfig configures zero-copy streaming OHLCV jitter and bar-drop perturbation inside ReplayEngine.
type CandlePerturbConfig struct {
	Seed           int64
	PriceJitterBps float64
	BarDropProb    float64
	BenchmarkSym   string
}

func clampPerturb(v, lo, hi float64) float64 {
	if v < lo {
		return lo
	}
	if v > hi {
		return hi
	}
	return v
}

// SymbolPerturbSeed derives an independent deterministic per-symbol RNG seed from baseSeed and symbol.
func SymbolPerturbSeed(baseSeed int64, symbol string) int64 {
	h := fnv.New64a()
	var buf [8]byte
	u := uint64(baseSeed)
	buf[0] = byte(u)
	buf[1] = byte(u >> 8)
	buf[2] = byte(u >> 16)
	buf[3] = byte(u >> 24)
	buf[4] = byte(u >> 32)
	buf[5] = byte(u >> 40)
	buf[6] = byte(u >> 48)
	buf[7] = byte(u >> 56)
	_, _ = h.Write(buf[:])
	_, _ = h.Write([]byte(symbol))
	return int64(h.Sum64())
}

// PerturbCandleWithRNG applies bounded normal OHLCV jitter to c while strictly preserving OHLCV invariants.
func PerturbCandleWithRNG(c data.HistoricalCandle, rng *rand.Rand, sigma float64) data.HistoricalCandle {
	if sigma <= 0 || rng == nil || c.Open <= 0 || c.High <= 0 || c.Low <= 0 || c.Close <= 0 {
		return c
	}
	const tinyPos = 1e-12
	origBodyHi := math.Max(c.Open, c.Close)
	origBodyLo := math.Min(c.Open, c.Close)
	upperWick := c.High - origBodyHi
	if upperWick < 0 {
		upperWick = 0
	}
	lowerWick := origBodyLo - c.Low
	if lowerWick < 0 {
		lowerWick = 0
	}

	epsO := clampPerturb(rng.NormFloat64()*sigma, -3.0*sigma, 3.0*sigma)
	epsC := clampPerturb(rng.NormFloat64()*sigma, -3.0*sigma, 3.0*sigma)
	newO := c.Open * (1.0 + epsO)
	newC := c.Close * (1.0 + epsC)
	if newO <= tinyPos {
		newO = tinyPos
	}
	if newC <= tinyPos {
		newC = tinyPos
	}

	uScale := 1.0 + clampPerturb(rng.NormFloat64()*sigma*2.0, -0.5, 0.5)
	lScale := 1.0 + clampPerturb(rng.NormFloat64()*sigma*2.0, -0.5, 0.5)
	newBodyHi := math.Max(newO, newC)
	newBodyLo := math.Min(newO, newC)
	newH := newBodyHi + upperWick*uScale
	newL := newBodyLo - lowerWick*lScale
	if newL <= tinyPos {
		newL = math.Min(tinyPos, newBodyLo)
		if newL <= 0 {
			newL = tinyPos
		}
	}
	if newH < newBodyHi {
		newH = newBodyHi
	}
	if newL > newBodyLo {
		newL = newBodyLo
	}

	nc := c
	nc.Open = newO
	nc.Close = newC
	nc.High = newH
	nc.Low = newL

	volFactor := clampPerturb(1.0+rng.NormFloat64()*0.05, 0.5, 1.5)
	if nc.Volume > 0 {
		nc.Volume *= volFactor
	}
	if nc.QuoteVolume > 0 {
		nc.QuoteVolume *= volFactor
	}
	if nc.TakerBuyBaseVolume > 0 {
		nc.TakerBuyBaseVolume *= volFactor
		if nc.Volume > 0 && nc.TakerBuyBaseVolume > nc.Volume {
			nc.TakerBuyBaseVolume = nc.Volume
		}
	}
	if nc.TakerBuyQuoteVolume > 0 {
		nc.TakerBuyQuoteVolume *= volFactor
		if nc.TakerBuyQuoteVolume > nc.QuoteVolume {
			nc.TakerBuyQuoteVolume = nc.QuoteVolume
		}
	}
	if nc.TakerBuyQuoteVolume < 0 {
		nc.TakerBuyQuoteVolume = 0
	}
	nc.BarDeltaUSDT = 2.0*nc.TakerBuyQuoteVolume - nc.QuoteVolume
	return nc
}

// BuildTimeline builds a sorted, deduplicated UTC CloseTime timeline across candleMap
// using a flat int64 slice instead of a large map[int64]time.Time.
func BuildTimeline(candleMap map[string][]data.HistoricalCandle) []time.Time {
	totalBars := 0
	for _, candles := range candleMap {
		totalBars += len(candles)
	}
	if totalBars == 0 {
		return nil
	}

	allMs := make([]int64, 0, totalBars)
	for _, candles := range candleMap {
		for _, c := range candles {
			allMs = append(allMs, c.CloseTime.UnixMilli())
		}
	}
	slices.Sort(allMs)

	uniqueCount := 1
	for i := 1; i < len(allMs); i++ {
		if allMs[i] != allMs[uniqueCount-1] {
			allMs[uniqueCount] = allMs[i]
			uniqueCount++
		}
	}
	timeline := make([]time.Time, uniqueCount)
	for i := 0; i < uniqueCount; i++ {
		timeline[i] = time.UnixMilli(allMs[i]).UTC()
	}
	return timeline
}
