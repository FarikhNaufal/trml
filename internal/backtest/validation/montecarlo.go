package validation

import (
	"math"
	"math/rand"
	"sort"
	"time"

	"trml/internal/backtest/metrics"
)

// MonteCarloResult stores trade-sequence shuffling & bootstrap distribution statistics.
type MonteCarloResult struct {
	Method           string  `json:"method,omitempty"`
	BlockDays        int     `json:"block_days,omitempty"`
	Iterations       int     `json:"iterations"`
	Seed             int64   `json:"seed"`
	TradesCount      int     `json:"trades_count"`
	MeanMaxDDPct     float64 `json:"mean_max_dd_pct"`
	P50MaxDDPct      float64 `json:"p50_max_dd_pct"`
	P95MaxDDPct      float64 `json:"p95_max_dd_pct"`
	P99MaxDDPct      float64 `json:"p99_max_dd_pct"`
	RiskOfRuin25Pct  float64 `json:"risk_of_ruin_25_pct"`
	RiskOfRuin50Pct  float64 `json:"risk_of_ruin_50_pct"`
	ExpectancyMean   float64 `json:"expectancy_mean"`
	ExpectancyCI95Lo float64 `json:"expectancy_ci95_low"`
	ExpectancyCI95Hi float64 `json:"expectancy_ci95_high"`
}

// RunMonteCarlo performs deterministic trade-order shuffling to estimate tail drawdown
// and bootstrap sampling to estimate expectancy confidence intervals.
func RunMonteCarlo(pnls []float64, initialEquity float64, iterations int, seed int64) MonteCarloResult {
	n := len(pnls)
	res := MonteCarloResult{
		Iterations:  iterations,
		Seed:        seed,
		TradesCount: n,
	}
	if n == 0 || initialEquity <= 0 || iterations <= 0 {
		return res
	}

	rng := rand.New(rand.NewSource(seed))
	shuffled := make([]float64, n)
	ddSamples := make([]float64, iterations)
	bootMeans := make([]float64, iterations)

	var sumDD, sumExp float64
	var ruin25Count, ruin50Count int

	for it := 0; it < iterations; it++ {
		copy(shuffled, pnls)
		rng.Shuffle(n, func(i, j int) {
			shuffled[i], shuffled[j] = shuffled[j], shuffled[i]
		})

		eq := initialEquity
		peak := initialEquity
		maxDDPct := 0.0
		for _, p := range shuffled {
			eq += p
			effEq := eq
			if effEq < 0 {
				effEq = 0
			}
			if effEq > peak {
				peak = effEq
			}
			if peak > 0 {
				ddPct := ((peak - effEq) / peak) * 100.0
				if ddPct > maxDDPct {
					maxDDPct = ddPct
				}
			}
		}
		ddSamples[it] = maxDDPct
		sumDD += maxDDPct
		if maxDDPct >= 25.0 {
			ruin25Count++
		}
		if maxDDPct >= 50.0 {
			ruin50Count++
		}

		// Bootstrap with replacement for mean expectancy CI
		bootSum := 0.0
		for j := 0; j < n; j++ {
			bootSum += pnls[rng.Intn(n)]
		}
		meanExp := bootSum / float64(n)
		bootMeans[it] = meanExp
		sumExp += meanExp
	}

	sort.Float64s(ddSamples)
	sort.Float64s(bootMeans)

	res.MeanMaxDDPct = sumDD / float64(iterations)
	res.P50MaxDDPct = percentileSorted(ddSamples, 0.50)
	res.P95MaxDDPct = percentileSorted(ddSamples, 0.95)
	res.P99MaxDDPct = percentileSorted(ddSamples, 0.99)
	res.RiskOfRuin25Pct = (float64(ruin25Count) / float64(iterations)) * 100.0
	res.RiskOfRuin50Pct = (float64(ruin50Count) / float64(iterations)) * 100.0
	res.ExpectancyMean = sumExp / float64(iterations)
	res.ExpectancyCI95Lo = percentileSorted(bootMeans, 0.025)
	res.ExpectancyCI95Hi = percentileSorted(bootMeans, 0.975)
	return res
}

// RunCompoundingMonteCarlo performs multiplicative return-shuffling across trades
// (preserving percentage-of-equity scaling in compounding runs) and bootstraps USDT expectancy CIs.
func RunCompoundingMonteCarlo(trades []metrics.AggregatedTrade, initialEquity float64, iterations int, seed int64) MonteCarloResult {
	n := len(trades)
	res := MonteCarloResult{
		Iterations:  iterations,
		Seed:        seed,
		TradesCount: n,
	}
	if n == 0 || initialEquity <= 0 || iterations <= 0 {
		return res
	}

	type indexedTrade struct {
		idx int
		tr  metrics.AggregatedTrade
	}
	ordered := make([]indexedTrade, n)
	for i, tr := range trades {
		ordered[i] = indexedTrade{idx: i, tr: tr}
	}
	sort.Slice(ordered, func(i, j int) bool {
		if ordered[i].tr.ExitTime.Equal(ordered[j].tr.ExitTime) {
			return ordered[i].idx < ordered[j].idx
		}
		return ordered[i].tr.ExitTime.Before(ordered[j].tr.ExitTime)
	})

	pnls := make([]float64, n)
	rets := make([]float64, n)
	eq := initialEquity
	for i, it := range ordered {
		pnl := it.tr.NetPnL
		pnls[i] = pnl
		if eq <= 0 {
			rets[i] = -1.0
			continue
		}
		r := pnl / eq
		if r < -1.0 {
			r = -1.0
		}
		rets[i] = r
		eq += pnl
	}

	rng := rand.New(rand.NewSource(seed))
	shuffled := make([]float64, n)
	ddSamples := make([]float64, iterations)
	bootMeans := make([]float64, iterations)

	var sumDD, sumExp float64
	var ruin25Count, ruin50Count int

	for it := 0; it < iterations; it++ {
		copy(shuffled, rets)
		rng.Shuffle(n, func(i, j int) {
			shuffled[i], shuffled[j] = shuffled[j], shuffled[i]
		})

		simEq := initialEquity
		peak := initialEquity
		maxDDPct := 0.0
		for _, r := range shuffled {
			simEq *= 1.0 + r
			if simEq < 0 {
				simEq = 0
			}
			if simEq > peak {
				peak = simEq
			}
			if peak > 0 {
				ddPct := ((peak - simEq) / peak) * 100.0
				if ddPct > maxDDPct {
					maxDDPct = ddPct
				}
			}
		}
		ddSamples[it] = maxDDPct
		sumDD += maxDDPct
		if maxDDPct >= 25.0 {
			ruin25Count++
		}
		if maxDDPct >= 50.0 {
			ruin50Count++
		}

		bootSum := 0.0
		for j := 0; j < n; j++ {
			bootSum += pnls[rng.Intn(n)]
		}
		meanExp := bootSum / float64(n)
		bootMeans[it] = meanExp
		sumExp += meanExp
	}

	sort.Float64s(ddSamples)
	sort.Float64s(bootMeans)

	res.MeanMaxDDPct = sumDD / float64(iterations)
	res.P50MaxDDPct = percentileSorted(ddSamples, 0.50)
	res.P95MaxDDPct = percentileSorted(ddSamples, 0.95)
	res.P99MaxDDPct = percentileSorted(ddSamples, 0.99)
	res.RiskOfRuin25Pct = (float64(ruin25Count) / float64(iterations)) * 100.0
	res.RiskOfRuin50Pct = (float64(ruin50Count) / float64(iterations)) * 100.0
	res.ExpectancyMean = sumExp / float64(iterations)
	res.ExpectancyCI95Lo = percentileSorted(bootMeans, 0.025)
	res.ExpectancyCI95Hi = percentileSorted(bootMeans, 0.975)
	return res
}

// ExtractAggregatedPnLs collects setup-level net PnLs from a BacktestSummary.
func ExtractAggregatedPnLs(summary metrics.BacktestSummary) []float64 {
	out := make([]float64, 0, len(summary.Trades))
	for _, t := range summary.Trades {
		out = append(out, t.NetPnL)
	}
	return out
}

func percentileSorted(sorted []float64, q float64) float64 {
	if len(sorted) == 0 {
		return 0
	}
	idx := int(math.Floor(q * float64(len(sorted)-1)))
	if idx < 0 {
		idx = 0
	}
	if idx >= len(sorted) {
		idx = len(sorted) - 1
	}
	return sorted[idx]
}

// RunDailyBlockBootstrapMonteCarlo performs circular daily moving-block bootstrap
// across calendar days so correlated same-day stops/clusters remain intact.
func RunDailyBlockBootstrapMonteCarlo(
	trades []metrics.AggregatedTrade,
	initialEquity float64,
	iterations int,
	blockDays int,
	seed int64,
	compounding bool,
) MonteCarloResult {
	if blockDays <= 0 {
		blockDays = 5
	}
	method := "DAILY_BLOCK_BOOTSTRAP_ADDITIVE"
	if compounding {
		method = "DAILY_BLOCK_BOOTSTRAP_COMPOUNDING"
	}
	n := len(trades)
	res := MonteCarloResult{
		Method:      method,
		BlockDays:   blockDays,
		Iterations:  iterations,
		Seed:        seed,
		TradesCount: n,
	}
	if n == 0 || initialEquity <= 0 || iterations <= 0 {
		return res
	}

	type orderedTrade struct {
		idx     int
		exitDay time.Time
		tr      metrics.AggregatedTrade
	}
	ordered := make([]orderedTrade, n)
	for i, tr := range trades {
		ref := tr.ExitTime.UTC()
		if ref.IsZero() {
			ref = tr.EntryTime.UTC()
		}
		day := time.Date(ref.Year(), ref.Month(), ref.Day(), 0, 0, 0, 0, time.UTC)
		ordered[i] = orderedTrade{idx: i, exitDay: day, tr: tr}
	}
	sort.Slice(ordered, func(i, j int) bool {
		if !ordered[i].tr.ExitTime.Equal(ordered[j].tr.ExitTime) {
			return ordered[i].tr.ExitTime.Before(ordered[j].tr.ExitTime)
		}
		if ordered[i].tr.Symbol != ordered[j].tr.Symbol {
			return ordered[i].tr.Symbol < ordered[j].tr.Symbol
		}
		return ordered[i].idx < ordered[j].idx
	})

	minDay := ordered[0].exitDay
	maxDay := ordered[0].exitDay
	for _, ot := range ordered {
		if ot.exitDay.Before(minDay) {
			minDay = ot.exitDay
		}
		if ot.exitDay.After(maxDay) {
			maxDay = ot.exitDay
		}
	}
	spanDays := int(maxDay.Sub(minDay)/(24*time.Hour)) + 1
	if spanDays <= 0 {
		spanDays = 1
	}

	type tradeSample struct {
		pnl float64
		ret float64
	}
	days := make([][]tradeSample, spanDays)
	eq := initialEquity
	for _, ot := range ordered {
		pnl := ot.tr.NetPnL
		ret := 0.0
		if eq > 0 {
			ret = pnl / eq
			if ret < -1.0 {
				ret = -1.0
			}
		} else if pnl < 0 {
			ret = -1.0
		}
		if compounding {
			eq += pnl
		}
		dIdx := int(ot.exitDay.Sub(minDay) / (24 * time.Hour))
		if dIdx < 0 {
			dIdx = 0
		}
		if dIdx >= spanDays {
			dIdx = spanDays - 1
		}
		days[dIdx] = append(days[dIdx], tradeSample{pnl: pnl, ret: ret})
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
	bootMeans := make([]float64, iterations)
	var sumDD, sumExp float64
	var ruin25Count, ruin50Count int

	for it := 0; it < iterations; it++ {
		simEq := initialEquity
		peak := initialEquity
		maxDDPct := 0.0
		bootPnLSum := 0.0
		bootTrades := 0

		daysSimulated := 0
		for daysSimulated < spanDays {
			start := rng.Intn(spanDays)
			for off := 0; off < effBlock && daysSimulated < spanDays; off++ {
				d := days[(start+off)%spanDays]
				for _, s := range d {
					bootPnLSum += s.pnl
					bootTrades++
					if compounding {
						simEq *= 1.0 + s.ret
					} else {
						simEq += s.pnl
					}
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
		sumDD += maxDDPct
		if maxDDPct >= 25.0 {
			ruin25Count++
		}
		if maxDDPct >= 50.0 {
			ruin50Count++
		}
		meanExp := 0.0
		if bootTrades > 0 {
			meanExp = bootPnLSum / float64(bootTrades)
		}
		bootMeans[it] = meanExp
		sumExp += meanExp
	}

	sort.Float64s(ddSamples)
	sort.Float64s(bootMeans)

	res.MeanMaxDDPct = sumDD / float64(iterations)
	res.P50MaxDDPct = percentileSorted(ddSamples, 0.50)
	res.P95MaxDDPct = percentileSorted(ddSamples, 0.95)
	res.P99MaxDDPct = percentileSorted(ddSamples, 0.99)
	res.RiskOfRuin25Pct = (float64(ruin25Count) / float64(iterations)) * 100.0
	res.RiskOfRuin50Pct = (float64(ruin50Count) / float64(iterations)) * 100.0
	res.ExpectancyMean = sumExp / float64(iterations)
	res.ExpectancyCI95Lo = percentileSorted(bootMeans, 0.025)
	res.ExpectancyCI95Hi = percentileSorted(bootMeans, 0.975)
	return res
}
