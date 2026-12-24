package validation

import (
	"math/rand"
	"sort"
	"time"

	"trml/internal/backtest/simbroker"
)

// PairedBootstrapResult summarizes a paired circular block bootstrap of (candidate - control) daily returns.
type PairedBootstrapResult struct {
	BlockDays   int
	Iterations  int
	NumDays     int
	MeanDiffBps float64
	CI95LoBps   float64
	CI95HiBps   float64
	PctLeZero   float64
}

// circularBlockBootstrapMaxDD samples blocks of days with replacement and returns the P95 max drawdown (%).
func circularBlockBootstrapMaxDD(dayRets [][]float64, initEq float64, iterations, blockDays int, seed int64) float64 {
	spanDays := len(dayRets)
	if spanDays == 0 || initEq <= 0 || iterations <= 0 {
		return 0
	}
	effBlock := blockDays
	if effBlock > spanDays {
		effBlock = spanDays
	}
	if effBlock < 1 {
		effBlock = 1
	}

	rng := rand.New(rand.NewSource(seed))
	ddSamples := make([]float64, iterations)
	for it := 0; it < iterations; it++ {
		simEq := initEq
		peak := initEq
		maxDDPct := 0.0
		daysSimulated := 0
		for daysSimulated < spanDays {
			start := rng.Intn(spanDays)
			for off := 0; off < effBlock && daysSimulated < spanDays; off++ {
				for _, r := range dayRets[(start+off)%spanDays] {
					simEq *= 1.0 + r
					if simEq < 0 {
						simEq = 0
					}
					if simEq > peak {
						peak = simEq
					}
					if peak > 0 {
						ddPct := ((peak - simEq) / peak) * 100.0
						if ddPct > 100.0 {
							ddPct = 100.0
						}
						if ddPct > maxDDPct {
							maxDDPct = ddPct
						}
					}
				}
				daysSimulated++
			}
		}
		ddSamples[it] = maxDDPct
	}
	sort.Float64s(ddSamples)
	return percentileSorted(ddSamples, 0.95)
}

// ComputeDailyMTMBootstrapDD95 runs circular block bootstrap directly on chronological daily MTM returns.
func ComputeDailyMTMBootstrapDD95(dailyReturns []float64, iterations, blockDays int, seed int64) float64 {
	if len(dailyReturns) == 0 || iterations <= 0 {
		return 0
	}
	dayRets := make([][]float64, len(dailyReturns))
	for i, r := range dailyReturns {
		if r < -1.0 {
			r = -1.0
		}
		dayRets[i] = []float64{r}
	}
	return circularBlockBootstrapMaxDD(dayRets, 100.0, iterations, blockDays, seed)
}

// ComputeSliceNormalizedDD95 normalizes each slice's trade returns against its OWN resetting initial equity
// before pooling daily buckets into a circular block bootstrap for P95 drawdown (%).
func ComputeSliceNormalizedDD95(slices [][]simbroker.SimTradeRecord, initEq float64, iterations, blockDays int, seed int64) float64 {
	if initEq <= 0 || iterations <= 0 {
		return 0
	}
	type dayRetSample struct {
		exitDay time.Time
		ret     float64
	}
	var samples []dayRetSample
	for _, sl := range slices {
		if len(sl) == 0 {
			continue
		}
		ordered := append([]simbroker.SimTradeRecord(nil), sl...)
		sort.SliceStable(ordered, func(i, j int) bool {
			if !ordered[i].ExitTime.Equal(ordered[j].ExitTime) {
				return ordered[i].ExitTime.Before(ordered[j].ExitTime)
			}
			if ordered[i].Symbol != ordered[j].Symbol {
				return ordered[i].Symbol < ordered[j].Symbol
			}
			return ordered[i].ID < ordered[j].ID
		})
		eq := initEq
		for _, tr := range ordered {
			pnl, _ := tr.NetPnL.Float64()
			ret := 0.0
			if eq > 0 {
				ret = pnl / eq
				if ret < -1.0 {
					ret = -1.0
				}
			} else if pnl < 0 {
				ret = -1.0
			}
			eq += pnl
			ref := tr.ExitTime.UTC()
			if ref.IsZero() {
				ref = tr.EntryTime.UTC()
			}
			day := time.Date(ref.Year(), ref.Month(), ref.Day(), 0, 0, 0, 0, time.UTC)
			samples = append(samples, dayRetSample{exitDay: day, ret: ret})
		}
	}
	if len(samples) == 0 {
		return 0
	}
	minDay, maxDay := samples[0].exitDay, samples[0].exitDay
	for _, s := range samples {
		if s.exitDay.Before(minDay) {
			minDay = s.exitDay
		}
		if s.exitDay.After(maxDay) {
			maxDay = s.exitDay
		}
	}
	spanDays := int(maxDay.Sub(minDay)/(24*time.Hour)) + 1
	if spanDays < 1 {
		spanDays = 1
	}
	dayRets := make([][]float64, spanDays)
	for _, s := range samples {
		idx := int(s.exitDay.Sub(minDay) / (24 * time.Hour))
		if idx < 0 {
			idx = 0
		}
		if idx >= spanDays {
			idx = spanDays - 1
		}
		dayRets[idx] = append(dayRets[idx], s.ret)
	}
	return circularBlockBootstrapMaxDD(dayRets, 100.0, iterations, blockDays, seed)
}

// ComputePairedBlockBootstrap compares candidate vs control daily returns on identical calendar dates.
func ComputePairedBlockBootstrap(
	dates []string,
	candRet, ctrlRet map[string]float64,
	blockDays, iterations int,
	seed int64,
) PairedBootstrapResult {
	res := PairedBootstrapResult{BlockDays: blockDays, Iterations: iterations}
	n := len(dates)
	if n == 0 || iterations <= 0 {
		return res
	}
	diffs := make([]float64, n)
	var sumDiff float64
	for i, d := range dates {
		diff := (candRet[d] - ctrlRet[d]) * 10000.0 // bps
		diffs[i] = diff
		sumDiff += diff
	}
	res.NumDays = n
	res.MeanDiffBps = sumDiff / float64(n)

	effBlock := blockDays
	if effBlock > n {
		effBlock = n
	}
	if effBlock < 1 {
		effBlock = 1
	}
	rng := rand.New(rand.NewSource(seed))
	bootMeans := make([]float64, iterations)
	leZero := 0
	for it := 0; it < iterations; it++ {
		var bSum float64
		count := 0
		for count < n {
			start := rng.Intn(n)
			for off := 0; off < effBlock && count < n; off++ {
				bSum += diffs[(start+off)%n]
				count++
			}
		}
		mean := bSum / float64(n)
		bootMeans[it] = mean
		if mean <= 0 {
			leZero++
		}
	}
	sort.Float64s(bootMeans)
	res.CI95LoBps = percentileSorted(bootMeans, 0.025)
	res.CI95HiBps = percentileSorted(bootMeans, 0.975)
	res.PctLeZero = (float64(leZero) / float64(iterations)) * 100.0
	return res
}
