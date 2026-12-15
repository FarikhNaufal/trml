package main

import (
	"math"
	"math/rand"
	"sort"
	"strings"
	"time"

	"trml/internal/backtest/metrics"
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

// MinNotionalBreakdown attributes MIN_NOTIONAL rejections accurately per sleeve.
type MinNotionalBreakdown struct {
	Total               int64
	SLV2                int64
	SLV3                int64
	SLV6                int64
	Other               int64
	BelowMinNotional    int64
	MarginCapMinNotional int64
}

// SLRiskAuditRow summarizes post-fill initial stop-loss distances and actual dollar risk per sleeve.
type SLRiskAuditRow struct {
	Sleeve             string
	Trades             int
	SLAbove8Pct        int
	SLAbove10Pct       int
	AvgSLDistPct       float64
	MaxSLDistPct       float64
	AvgActualRiskUSDT  float64
	MaxActualRiskUSDT  float64
	AvgActualRiskPctEq float64
	MaxActualRiskPctEq float64
}

// QuarterlyMTMRow captures compounded calendar-quarter MTM return and realized trade fill stats.
type QuarterlyMTMRow struct {
	Quarter      string
	Days         int
	Fills        int
	MTMReturnPct float64
	RealizedNet  float64
}

// ZeroFundingRow summarizes trades held >8h with zero recorded funding settlements by YYYY-MM.
type ZeroFundingRow struct {
	YearMonth string
	Count     int
	Symbols   string
}

func trimCurve(curve []simbroker.EquityPoint, from time.Time) []simbroker.EquityPoint {
	if from.IsZero() {
		return curve
	}
	idx := 0
	for idx < len(curve) && curve[idx].Time.Before(from) {
		idx++
	}
	return curve[idx:]
}

func dailyReturnsFromCurve(curve []simbroker.EquityPoint, initEq float64) map[string]float64 {
	dayEnd := make(map[string]float64)
	var days []string
	for _, pt := range curve {
		d := pt.Time.Add(-time.Nanosecond).UTC().Format(time.DateOnly)
		if _, seen := dayEnd[d]; !seen {
			days = append(days, d)
		}
		dayEnd[d] = pt.EffectiveEquity
	}
	sort.Strings(days)
	rets := make(map[string]float64, len(days))
	prev := initEq
	for _, d := range days {
		eq := dayEnd[d]
		if prev > 0 {
			rets[d] = eq/prev - 1.0
		}
		prev = eq
	}
	return rets
}

func percentileSorted(sorted []float64, p float64) float64 {
	if len(sorted) == 0 {
		return 0
	}
	if p <= 0 {
		return sorted[0]
	}
	if p >= 1 {
		return sorted[len(sorted)-1]
	}
	pos := p * float64(len(sorted)-1)
	lo := int(math.Floor(pos))
	hi := int(math.Ceil(pos))
	if lo == hi {
		return sorted[lo]
	}
	frac := pos - float64(lo)
	return sorted[lo] + frac*(sorted[hi]-sorted[lo])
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

// ExtractMinNotionalBySleeve counts MIN_NOTIONAL and MARGIN_CAP_BELOW_MIN_NOTIONAL rejections per sleeve.
func ExtractMinNotionalBySleeve(details map[string]int64) MinNotionalBreakdown {
	var out MinNotionalBreakdown
	for k, cnt := range details {
		if !strings.HasPrefix(k, "SIZING_OR_SL_GUARD_FAILED:") {
			continue
		}
		parts := strings.Split(k, ":")
		if len(parts) < 3 {
			continue
		}
		sub := parts[len(parts)-1]
		switch sub {
		case "MIN_NOTIONAL":
			out.BelowMinNotional += cnt
		case "MARGIN_CAP_BELOW_MIN_NOTIONAL":
			out.MarginCapMinNotional += cnt
		default:
			continue
		}
		out.Total += cnt
		switch parts[1] {
		case "SLV2":
			out.SLV2 += cnt
		case "SLV3":
			out.SLV3 += cnt
		case "SLV6":
			out.SLV6 += cnt
		default:
			out.Other += cnt
		}
	}
	return out
}

// ComputePostFillSLRiskAudit measures actual post-fill initial stop distances and initial-SL dollar risk (% equity).
func ComputePostFillSLRiskAudit(slices [][]simbroker.SimTradeRecord, initEq float64, makerFeeRate, takerFeeRate float64) []SLRiskAuditRow {
	type agg struct {
		trades                                   int
		abv8, abv10                              int
		sumSLPct, maxSLPct                       float64
		sumRiskUSDT, maxRiskUSDT                 float64
		sumRiskPctEq, maxRiskPctEq               float64
	}
	bySleeve := make(map[string]*agg)
	getAgg := func(k string) *agg {
		a, ok := bySleeve[k]
		if !ok {
			a = &agg{}
			bySleeve[k] = a
		}
		return a
	}

	for _, sl := range slices {
		entries := append([]simbroker.SimTradeRecord(nil), sl...)
		sort.SliceStable(entries, func(i, j int) bool {
			if !entries[i].EntryTime.Equal(entries[j].EntryTime) {
				return entries[i].EntryTime.Before(entries[j].EntryTime)
			}
			if !entries[i].ExitTime.Equal(entries[j].ExitTime) {
				return entries[i].ExitTime.Before(entries[j].ExitTime)
			}
			return entries[i].Symbol < entries[j].Symbol
		})
		exits := append([]simbroker.SimTradeRecord(nil), sl...)
		sort.SliceStable(exits, func(i, j int) bool {
			if !exits[i].ExitTime.Equal(exits[j].ExitTime) {
				return exits[i].ExitTime.Before(exits[j].ExitTime)
			}
			return exits[i].Symbol < exits[j].Symbol
		})
		eq := initEq
		exitIdx := 0
		for _, tr := range entries {
			// Advance equity strictly with positions already closed by entry time to keep risk causal.
			for exitIdx < len(exits) && !exits[exitIdx].ExitTime.After(tr.EntryTime) {
				exPnL, _ := exits[exitIdx].NetPnL.Float64()
				eq += exPnL
				exitIdx++
			}
			entryF, _ := tr.EntryPrice.Float64()
			slF, _ := tr.SLPrice.Float64()
			qtyF, _ := tr.InitialQty.Float64()
			if qtyF <= 0 {
				qtyF, _ = tr.Qty.Float64()
			}

			var slDistPct, riskUSDT, riskPctEq float64
			if entryF > 0 && slF > 0 && qtyF > 0 {
				slDistPct = (math.Abs(entryF-slF) / entryF) * 100.0
				entryRate := takerFeeRate
				if tr.EntryWasMaker {
					entryRate = makerFeeRate
				}
				riskUSDT = math.Abs(entryF-slF)*qtyF + entryF*qtyF*entryRate + slF*qtyF*takerFeeRate
				eqDenom := eq
				if sizingEqF, _ := tr.EntrySizingEquityUSDT.Float64(); sizingEqF > 0 {
					eqDenom = sizingEqF
				}
				if eqDenom > 0 {
					riskPctEq = (riskUSDT / eqDenom) * 100.0
				}
			}

			slv := metrics.SleeveShortTag(tr.StrategyID)
			for _, key := range []string{slv, "ALL"} {
				a := getAgg(key)
				a.trades++
				if slDistPct > 8.0 {
					a.abv8++
				}
				if slDistPct > 10.0 {
					a.abv10++
				}
				a.sumSLPct += slDistPct
				if slDistPct > a.maxSLPct {
					a.maxSLPct = slDistPct
				}
				a.sumRiskUSDT += riskUSDT
				if riskUSDT > a.maxRiskUSDT {
					a.maxRiskUSDT = riskUSDT
				}
				a.sumRiskPctEq += riskPctEq
				if riskPctEq > a.maxRiskPctEq {
					a.maxRiskPctEq = riskPctEq
				}
			}
		}
	}

	keys := make([]string, 0, len(bySleeve))
	for k := range bySleeve {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	rows := make([]SLRiskAuditRow, 0, len(keys))
	for _, k := range keys {
		a := bySleeve[k]
		if a.trades == 0 {
			continue
		}
		ft := float64(a.trades)
		rows = append(rows, SLRiskAuditRow{
			Sleeve:             k,
			Trades:             a.trades,
			SLAbove8Pct:        a.abv8,
			SLAbove10Pct:       a.abv10,
			AvgSLDistPct:       a.sumSLPct / ft,
			MaxSLDistPct:       a.maxSLPct,
			AvgActualRiskUSDT:  a.sumRiskUSDT / ft,
			MaxActualRiskUSDT:  a.maxRiskUSDT,
			AvgActualRiskPctEq: a.sumRiskPctEq / ft,
			MaxActualRiskPctEq: a.maxRiskPctEq,
		})
	}
	return rows
}

// ComputeQuarterlyMTMBreakdown compounds daily MTM returns by UTC calendar quarter and tallies realized trades.
func ComputeQuarterlyMTMBreakdown(
	dailyDates []string,
	dailyReturns map[string]float64,
	trades []simbroker.SimTradeRecord,
) []QuarterlyMTMRow {
	type qAgg struct {
		days    int
		growth  float64
		fills   int
		realNet float64
	}
	qMap := make(map[string]*qAgg)
	getQ := func(qk string) *qAgg {
		q, ok := qMap[qk]
		if !ok {
			q = &qAgg{growth: 1.0}
			qMap[qk] = q
		}
		return q
	}
	quarterKey := func(t time.Time) string {
		u := t.UTC()
		return time.Date(u.Year(), u.Month(), 1, 0, 0, 0, 0, time.UTC).Format("2006") +
			"-Q" + string(rune('1'+(int(u.Month())-1)/3))
	}

	for _, d := range dailyDates {
		t, err := time.Parse(time.DateOnly, d)
		if err != nil {
			continue
		}
		q := getQ(quarterKey(t))
		q.days++
		q.growth *= 1.0 + dailyReturns[d]
	}
	for _, tr := range trades {
		q := getQ(quarterKey(tr.ExitTime))
		q.fills++
		netF, _ := tr.NetPnL.Float64()
		q.realNet += netF
	}

	keys := make([]string, 0, len(qMap))
	for k := range qMap {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	out := make([]QuarterlyMTMRow, 0, len(keys))
	for _, k := range keys {
		q := qMap[k]
		out = append(out, QuarterlyMTMRow{
			Quarter:      k,
			Days:         q.days,
			Fills:        q.fills,
			MTMReturnPct: (q.growth - 1.0) * 100.0,
			RealizedNet:  q.realNet,
		})
	}
	return out
}

// AuditZeroFundingTrades lists trades held strictly longer than 8h with zero recorded funding settlements.
func AuditZeroFundingTrades(trades []simbroker.SimTradeRecord) []ZeroFundingRow {
	type zAgg struct {
		count int
		syms  map[string]bool
	}
	byYM := make(map[string]*zAgg)
	for _, tr := range trades {
		if tr.ExitTime.Sub(tr.EntryTime) <= 8*time.Hour {
			continue
		}
		fundF, _ := tr.FundingTotal.Float64()
		if fundF != 0 {
			continue
		}
		ym := tr.EntryTime.UTC().Format("2006-01")
		a, ok := byYM[ym]
		if !ok {
			a = &zAgg{syms: make(map[string]bool)}
			byYM[ym] = a
		}
		a.count++
		a.syms[tr.Symbol] = true
	}
	yms := make([]string, 0, len(byYM))
	for ym := range byYM {
		yms = append(yms, ym)
	}
	sort.Strings(yms)
	rows := make([]ZeroFundingRow, 0, len(yms))
	for _, ym := range yms {
		a := byYM[ym]
		syms := make([]string, 0, len(a.syms))
		for s := range a.syms {
			syms = append(syms, s)
		}
		sort.Strings(syms)
		rows = append(rows, ZeroFundingRow{
			YearMonth: ym,
			Count:     a.count,
			Symbols:   strings.Join(syms, "|"),
		})
	}
	return rows
}
