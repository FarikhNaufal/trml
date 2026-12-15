package main

import (
	"encoding/csv"
	"encoding/json"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"slices"
	"sort"
	"strconv"
	"time"

	"trml/internal/analytics"
	"trml/internal/backtest/metrics"
	"trml/internal/backtest/simbroker"
	"trml/internal/backtest/validation"
)

type variantSpec struct {
	ID               string  `json:"id"`
	EnableSLV6       bool    `json:"enable_slv6"`
	SLV2OrderType    string  `json:"slv2_order_type"`
	SLV2LimitTTL     string  `json:"slv2_limit_ttl,omitempty"`
	SLV3OrderType    string  `json:"slv3_order_type"`
	SLV3LimitTTL     string  `json:"slv3_limit_ttl"`
	SLV6OrderType    string  `json:"slv6_order_type"`
	DDThrottleT1Pct  float64 `json:"dd_throttle_t1_pct,omitempty"`
	DDThrottleT1Mult float64 `json:"dd_throttle_t1_mult,omitempty"`
	DDThrottleT2Pct  float64 `json:"dd_throttle_t2_pct,omitempty"`
	DDThrottleT2Mult float64 `json:"dd_throttle_t2_mult,omitempty"`
	SLV4Enabled      bool    `json:"slv4_enabled"`
	SLV5Enabled      bool    `json:"slv5_enabled"`
}

type sliceOutcome struct {
	VariantID  string
	Label      string
	Year       int
	Stress     float64
	RawTrades  []simbroker.SimTradeRecord
	Trades     []metrics.AggregatedTrade
	Summary    metrics.BacktestSummary
	DayReturns map[string]float64
	Report     analytics.Report
	Detailed   map[string]int64
	ExecStats  simbroker.SimExecutionStats
}

type pooledStats struct {
	VariantID        string
	Stress           float64
	Submitted        int64
	Fills            int
	FillRatePct      float64
	TradesPerDay     float64
	NetPnL           float64
	ProfitFactor     float64
	WorstSliceDDPct  float64
	StitchedFinalEq  float64
	StitchedMaxDDPct float64
	DD95NormPct      float64
	DD95MTMPct       float64
	Sharpe           float64
	DSRN             float64
	DSR2N            float64
	PositiveYears    int
	TotalYears       int
	ExBestYearNet    float64
	WorstDayPct      float64
	MinNotional      MinNotionalBreakdown
	SLV2Submitted    int64
	SLV2Fills        int
	SLV2Net          float64
	SLV3Submitted    int64
	SLV3Fills        int
	SLV3Net          float64
	SLV6Submitted    int64
	SLV6Fills        int
	SLV6Net          float64
	SortedDays       []string
	DailyReturns     map[string]float64
	DailyCurve       []simbroker.EquityPoint
	AllRawTrades     []simbroker.SimTradeRecord
	RawSlices        [][]simbroker.SimTradeRecord
}

func writeCSV(path string, header []string, rows [][]string) error {
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return err
	}
	f, err := os.Create(path)
	if err != nil {
		return err
	}
	defer func() { _ = f.Close() }()
	w := csv.NewWriter(f)
	if err := w.Write(header); err != nil {
		return err
	}
	for _, r := range rows {
		if err := w.Write(r); err != nil {
			return err
		}
	}
	w.Flush()
	return w.Error()
}

func writeJSON(path string, v any) error {
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return err
	}
	raw, err := json.MarshalIndent(v, "", "  ")
	if err != nil {
		return err
	}
	return os.WriteFile(path, append(raw, '\n'), 0o644)
}

func poolOutcomes(vID string, stress float64, outcomes []sliceOutcome, initEq float64, dsrN int) pooledStats {
	slices.SortFunc(outcomes, func(a, b sliceOutcome) int {
		if a.Year < b.Year {
			return -1
		}
		if a.Year > b.Year {
			return 1
		}
		return 0
	})
	ps := pooledStats{
		VariantID:    vID,
		Stress:       stress,
		TotalYears:   len(outcomes),
		DailyReturns: make(map[string]float64),
		RawSlices:    make([][]simbroker.SimTradeRecord, 0, len(outcomes)),
	}

	var won, lost, bestYearNet float64
	var hasBest bool
	mergedDetailed := make(map[string]int64)
	for _, o := range outcomes {
		ps.RawSlices = append(ps.RawSlices, o.RawTrades)
		ps.AllRawTrades = append(ps.AllRawTrades, o.RawTrades...)
		yNet := o.Summary.TotalNetPnL
		ps.NetPnL += yNet
		if yNet > 0 {
			ps.PositiveYears++
		}
		if !hasBest || yNet > bestYearNet {
			bestYearNet = yNet
			hasBest = true
		}
		if o.Summary.MTMMaxDrawdownPct > ps.WorstSliceDDPct {
			ps.WorstSliceDDPct = o.Summary.MTMMaxDrawdownPct
		}
		for k, cnt := range o.Detailed {
			mergedDetailed[k] += cnt
		}
		for _, tr := range o.Trades {
			if tr.NetPnL > 0 {
				won += tr.NetPnL
			} else {
				lost -= tr.NetPnL
			}
			switch tr.Sleeve {
			case "SLV2":
				ps.SLV2Fills++
				ps.SLV2Net += tr.NetPnL
			case "SLV3":
				ps.SLV3Fills++
				ps.SLV3Net += tr.NetPnL
			case "SLV6":
				ps.SLV6Fills++
				ps.SLV6Net += tr.NetPnL
			}
		}
		for d, r := range o.DayReturns {
			if prevR, seen := ps.DailyReturns[d]; seen {
				ps.DailyReturns[d] = (1.0+prevR)*(1.0+r) - 1.0
			} else {
				ps.DailyReturns[d] = r
				ps.SortedDays = append(ps.SortedDays, d)
			}
		}
	}

	ps.Fills = len(ps.AllRawTrades)
	ps.SLV2Submitted = mergedDetailed["ENTRY_SUBMITTED:SLV2"]
	ps.SLV3Submitted = mergedDetailed["ENTRY_SUBMITTED:SLV3"]
	ps.SLV6Submitted = mergedDetailed["ENTRY_SUBMITTED:SLV6"]
	ps.Submitted = ps.SLV2Submitted + ps.SLV3Submitted + ps.SLV6Submitted
	if ps.Submitted > 0 {
		ps.FillRatePct = (float64(ps.Fills) / float64(ps.Submitted)) * 100.0
	}
	ps.MinNotional = ExtractMinNotionalBySleeve(mergedDetailed)
	ps.ExBestYearNet = ps.NetPnL - bestYearNet
	// In continuous single-slice mode, derive calendar-year consistency across UTC years instead of reporting 1/1.
	if len(outcomes) == 1 {
		calYears := make(map[int]struct{})
		yearNet := make(map[int]float64)
		for _, d := range ps.SortedDays {
			if len(d) >= 4 {
				if yr, err := strconv.Atoi(d[:4]); err == nil {
					calYears[yr] = struct{}{}
				}
			}
		}
		for _, tr := range outcomes[0].Trades {
			yr := tr.ExitTime.UTC().Year()
			calYears[yr] = struct{}{}
			yearNet[yr] += tr.NetPnL
		}
		if len(calYears) > 1 {
			ps.TotalYears = len(calYears)
			ps.PositiveYears = 0
			bestCalNet := math.Inf(-1)
			for yr := range calYears {
				net := yearNet[yr]
				if net > 0 {
					ps.PositiveYears++
				}
				if net > bestCalNet {
					bestCalNet = net
				}
			}
			ps.ExBestYearNet = ps.NetPnL - bestCalNet
		}
	}
	if lost > 0 {
		ps.ProfitFactor = won / lost
	} else if won > 0 {
		ps.ProfitFactor = 99.99
	}

	sort.Strings(ps.SortedDays)
	eq := initEq
	peak := initEq
	ps.DailyCurve = make([]simbroker.EquityPoint, 0, len(ps.SortedDays))
	orderedRets := make([]float64, 0, len(ps.SortedDays))
	for _, d := range ps.SortedDays {
		dayRet := ps.DailyReturns[d]
		orderedRets = append(orderedRets, dayRet)
		if dayRet*100.0 < ps.WorstDayPct {
			ps.WorstDayPct = dayRet * 100.0
		}
		eq *= 1.0 + dayRet
		if eq > peak {
			peak = eq
		}
		dd := (1.0 - eq/peak) * 100.0
		if dd > ps.StitchedMaxDDPct {
			ps.StitchedMaxDDPct = dd
		}
		t, _ := time.Parse(time.DateOnly, d)
		ps.DailyCurve = append(ps.DailyCurve, simbroker.EquityPoint{
			Time:            t,
			EffectiveEquity: eq,
		})
	}
	ps.StitchedFinalEq = eq
	if len(ps.SortedDays) > 0 {
		ps.TradesPerDay = float64(ps.Fills) / float64(len(ps.SortedDays))
	}
	if len(ps.DailyCurve) > 2 {
		if dsrN < 1 {
			dsrN = 449
		}
		dN := validation.CalculateDeflatedSharpe(ps.DailyCurve, initEq, dsrN)
		d2N := validation.CalculateDeflatedSharpe(ps.DailyCurve, initEq, dsrN*2)
		ps.Sharpe = dN.ObservedSharpeAnn
		ps.DSRN = dN.DSRPct
		ps.DSR2N = d2N.DSRPct
	}
	ps.DD95NormPct = ComputeSliceNormalizedDD95(ps.RawSlices, initEq, 1000, 5, 42)
	ps.DD95MTMPct = ComputeDailyMTMBootstrapDD95(orderedRets, 10000, 5, 42)
	return ps
}

func mergeReports(outcomes []sliceOutcome) analytics.Report {
	var merged analytics.Report
	if len(outcomes) == 0 {
		return merged
	}
	var totalSlotHrs, totalMarginHrs, sumSlots, sumMarginPct, totalNet float64
	var totalBars, barsEmpty, barsFull, evalCycles, compCycles int64

	type rejKey struct {
		strat, stage, reason string
		shOK                 bool
	}
	type rejM struct {
		strat, stage, reason string
		shOK                 bool
		count                int
		slWeighted           float64
		c1h, c4h, c24        int
		s1h, s4h, pos4h, s24 float64
	}
	type markM struct {
		strat                          string
		count, maker, taker            int
		cSlip, c15, c1h, c4h, c24, cR  int
		sSlip, s15, s1h, s4h, s24, net float64
		sR                             float64
	}
	rejMap := make(map[rejKey]*rejM)
	markMap := make(map[string]*markM)

	for _, o := range outcomes {
		ef := o.Report.Efficiency
		if ef.TotalBars > 0 {
			fb := float64(ef.TotalBars)
			totalBars += ef.TotalBars
			totalSlotHrs += ef.SlotHoursUsed
			totalMarginHrs += ef.MarginHoursUsed
			sumSlots += ef.AvgSlotsUsed * fb
			sumMarginPct += ef.AvgMarginUtilPct * fb
			barsEmpty += int64(math.Round((ef.PctTimeEmpty / 100.0) * fb))
			barsFull += int64(math.Round((ef.PctTimeSlotsFull / 100.0) * fb))
			totalNet += ef.TotalNetPnL
		}
		evalCycles += ef.TotalEvalCycles
		compCycles += ef.CompetitionCycles

		for _, r := range o.Report.Rejections {
			k := rejKey{r.StrategyID, r.Stage, r.Reason, r.ShadowSizingOK}
			a, ok := rejMap[k]
			if !ok {
				a = &rejM{strat: r.StrategyID, stage: r.Stage, reason: r.Reason, shOK: r.ShadowSizingOK}
				rejMap[k] = a
			}
			a.count += r.Count
			a.slWeighted += r.AvgEstSLDistPct * float64(r.Count)
			a.c1h += r.Markout1hCount
			a.s1h += r.AvgMarkout1hBps * float64(r.Markout1hCount)
			a.c4h += r.Markout4hCount
			a.s4h += r.AvgMarkout4hBps * float64(r.Markout4hCount)
			a.pos4h += (r.PctPos4h / 100.0) * float64(r.Markout4hCount)
			a.c24 += r.Markout24hCount
			a.s24 += r.AvgMarkout24hBps * float64(r.Markout24hCount)
		}
		for _, m := range o.Report.MarkoutSummary {
			a, ok := markMap[m.StrategyID]
			if !ok {
				a = &markM{strat: m.StrategyID}
				markMap[m.StrategyID] = a
			}
			a.count += m.Count
			a.maker += m.MakerCount
			a.taker += m.TakerCount
			a.cSlip += m.SlippageCount
			a.sSlip += m.AvgSlippageVsSignalBps * float64(m.SlippageCount)
			a.c15 += m.Markout15mCount
			a.s15 += m.AvgMarkout15mBps * float64(m.Markout15mCount)
			a.c1h += m.Markout1hCount
			a.s1h += m.AvgMarkout1hBps * float64(m.Markout1hCount)
			a.c4h += m.Markout4hCount
			a.s4h += m.AvgMarkout4hBps * float64(m.Markout4hCount)
			a.c24 += m.Markout24hCount
			a.s24 += m.AvgMarkout24hBps * float64(m.Markout24hCount)
			a.net += m.TotalNetPnL
			a.cR += m.RCount
			a.sR += m.AvgR * float64(m.RCount)
		}
	}

	eff := analytics.CapitalEfficiency{
		TotalBars:         totalBars,
		SlotHoursUsed:     totalSlotHrs,
		MarginHoursUsed:   totalMarginHrs,
		TotalEvalCycles:   evalCycles,
		CompetitionCycles: compCycles,
		TotalNetPnL:       totalNet,
	}
	if totalBars > 0 {
		fb := float64(totalBars)
		eff.AvgSlotsUsed = sumSlots / fb
		eff.AvgMarginUtilPct = sumMarginPct / fb
		eff.PctTimeEmpty = (float64(barsEmpty) / fb) * 100.0
		eff.PctTimeSlotsFull = (float64(barsFull) / fb) * 100.0
	}
	if evalCycles > 0 {
		eff.CompetitionCyclesPct = (float64(compCycles) / float64(evalCycles)) * 100.0
	}
	if totalSlotHrs > 0 {
		eff.NetPer1kSlotHours = (totalNet / totalSlotHrs) * 1000.0
	}
	if totalMarginHrs > 0 {
		eff.NetPerMarginHour = totalNet / totalMarginHrs
	}
	merged.Efficiency = eff

	for _, a := range rejMap {
		r := analytics.RejectionSummary{
			StrategyID: a.strat, Stage: a.stage, Reason: a.reason, ShadowSizingOK: a.shOK,
			Count: a.count, Markout1hCount: a.c1h, Markout4hCount: a.c4h, Markout24hCount: a.c24,
		}
		if a.count > 0 {
			r.AvgEstSLDistPct = a.slWeighted / float64(a.count)
		}
		if a.c1h > 0 {
			r.AvgMarkout1hBps = a.s1h / float64(a.c1h)
		}
		if a.c4h > 0 {
			r.AvgMarkout4hBps = a.s4h / float64(a.c4h)
			r.PctPos4h = (a.pos4h / float64(a.c4h)) * 100.0
		}
		if a.c24 > 0 {
			r.AvgMarkout24hBps = a.s24 / float64(a.c24)
		}
		merged.Rejections = append(merged.Rejections, r)
	}
	sort.Slice(merged.Rejections, func(i, j int) bool {
		if merged.Rejections[i].Count != merged.Rejections[j].Count {
			return merged.Rejections[i].Count > merged.Rejections[j].Count
		}
		return merged.Rejections[i].StrategyID+merged.Rejections[i].Reason < merged.Rejections[j].StrategyID+merged.Rejections[j].Reason
	})

	for _, a := range markMap {
		m := analytics.TradeMarkoutSummary{
			StrategyID:      a.strat,
			Count:           a.count,
			MakerCount:      a.maker,
			TakerCount:      a.taker,
			SlippageCount:   a.cSlip,
			Markout15mCount: a.c15,
			Markout1hCount:  a.c1h,
			Markout4hCount:  a.c4h,
			Markout24hCount: a.c24,
			TotalNetPnL:     a.net,
			RCount:          a.cR,
		}
		if a.cSlip > 0 {
			m.AvgSlippageVsSignalBps = a.sSlip / float64(a.cSlip)
		}
		if a.c15 > 0 {
			m.AvgMarkout15mBps = a.s15 / float64(a.c15)
		}
		if a.c1h > 0 {
			m.AvgMarkout1hBps = a.s1h / float64(a.c1h)
		}
		if a.c4h > 0 {
			m.AvgMarkout4hBps = a.s4h / float64(a.c4h)
		}
		if a.c24 > 0 {
			m.AvgMarkout24hBps = a.s24 / float64(a.c24)
		}
		if a.cR > 0 {
			m.AvgR = a.sR / float64(a.cR)
		}
		merged.MarkoutSummary = append(merged.MarkoutSummary, m)
	}
	sort.Slice(merged.MarkoutSummary, func(i, j int) bool {
		return merged.MarkoutSummary[i].StrategyID < merged.MarkoutSummary[j].StrategyID
	})
	return merged
}

type modeExport struct {
	Pooled175x    map[string]pooledStats
	SLRiskRows    [][]string
	IntegrityRows [][]string
	BootstrapRows [][]string
}

func exportModeArtifacts(
	outDir string,
	modePrefix string,
	variants []variantSpec,
	outcomes []sliceOutcome,
	stresses []float64,
	initEq float64,
	dsrN int,
	makerFeeRate float64,
	takerFeeRate float64,
) (modeExport, error) {
	res := modeExport{Pooled175x: make(map[string]pooledStats)}

	var summaryRows [][]string
	var yearlyRows, quarterlyRows, markRows, effRows, rejRows, tradeRows, dayRows [][]string

	for _, v := range variants {
		for _, st := range stresses {
			var sub []sliceOutcome
			for _, o := range outcomes {
				if o.VariantID == v.ID && math.Abs(o.Stress-st) < 1e-6 {
					sub = append(sub, o)
				}
			}
			ps := poolOutcomes(v.ID, st, sub, initEq, dsrN)
			summaryRows = append(summaryRows, []string{
				ps.VariantID, fmt.Sprintf("%.2f", ps.Stress),
				strconv.FormatInt(ps.Submitted, 10), strconv.Itoa(ps.Fills),
				fmt.Sprintf("%.2f", ps.FillRatePct), fmt.Sprintf("%.3f", ps.TradesPerDay),
				fmt.Sprintf("%.2f", ps.NetPnL), fmt.Sprintf("%.3f", ps.ProfitFactor),
				fmt.Sprintf("%.2f", ps.WorstSliceDDPct), fmt.Sprintf("%.2f", ps.StitchedFinalEq),
				fmt.Sprintf("%.2f", ps.StitchedMaxDDPct), fmt.Sprintf("%.2f", ps.DD95NormPct),
				fmt.Sprintf("%.2f", ps.DD95MTMPct), fmt.Sprintf("%.3f", ps.Sharpe),
				fmt.Sprintf("%.2f", ps.DSRN), fmt.Sprintf("%.2f", ps.DSR2N),
				fmt.Sprintf("%d/%d", ps.PositiveYears, ps.TotalYears),
				fmt.Sprintf("%.2f", ps.ExBestYearNet), fmt.Sprintf("%.2f", ps.WorstDayPct),
				strconv.FormatInt(ps.MinNotional.Total, 10),
				strconv.FormatInt(ps.MinNotional.SLV2, 10),
				strconv.FormatInt(ps.MinNotional.SLV3, 10),
				strconv.FormatInt(ps.MinNotional.SLV6, 10),
				strconv.FormatInt(ps.SLV2Submitted, 10), strconv.Itoa(ps.SLV2Fills), fmt.Sprintf("%.2f", ps.SLV2Net),
				strconv.FormatInt(ps.SLV3Submitted, 10), strconv.Itoa(ps.SLV3Fills), fmt.Sprintf("%.2f", ps.SLV3Net),
				strconv.FormatInt(ps.SLV6Submitted, 10), strconv.Itoa(ps.SLV6Fills), fmt.Sprintf("%.2f", ps.SLV6Net),
			})

			if math.Abs(st-1.75) < 1e-6 {
				res.Pooled175x[v.ID] = ps
				rep := mergeReports(sub)
				for _, m := range rep.MarkoutSummary {
					markRows = append(markRows, []string{
						v.ID, m.StrategyID, strconv.Itoa(m.Count),
						strconv.Itoa(m.MakerCount), strconv.Itoa(m.TakerCount),
						fmt.Sprintf("%.2f", m.AvgSlippageVsSignalBps),
						fmt.Sprintf("%.2f", m.AvgMarkout15mBps),
						fmt.Sprintf("%.2f", m.AvgMarkout1hBps),
						fmt.Sprintf("%.2f", m.AvgMarkout4hBps),
						fmt.Sprintf("%.2f", m.AvgMarkout24hBps),
						fmt.Sprintf("%.2f", m.TotalNetPnL),
						fmt.Sprintf("%.4f", m.AvgR),
					})
				}
				ef := rep.Efficiency
				effRows = append(effRows, []string{
					v.ID, strconv.FormatInt(ef.TotalBars, 10),
					fmt.Sprintf("%.1f", ef.SlotHoursUsed), fmt.Sprintf("%.1f", ef.MarginHoursUsed),
					fmt.Sprintf("%.3f", ef.AvgSlotsUsed), fmt.Sprintf("%.2f", ef.AvgMarginUtilPct),
					fmt.Sprintf("%.2f", ef.PctTimeEmpty), fmt.Sprintf("%.2f", ef.PctTimeSlotsFull),
					strconv.FormatInt(ef.CompetitionCycles, 10), strconv.FormatInt(ef.TotalEvalCycles, 10),
					fmt.Sprintf("%.2f", ef.CompetitionCyclesPct), fmt.Sprintf("%.2f", ef.TotalNetPnL),
					fmt.Sprintf("%.2f", ef.NetPer1kSlotHours), fmt.Sprintf("%.4f", ef.NetPerMarginHour),
				})
				for _, r := range rep.Rejections {
					rejRows = append(rejRows, []string{
						v.ID, r.StrategyID, r.Stage, r.Reason, strconv.FormatBool(r.ShadowSizingOK),
						strconv.Itoa(r.Count), fmt.Sprintf("%.2f", r.AvgEstSLDistPct*100.0),
						strconv.Itoa(r.Markout1hCount), fmt.Sprintf("%.1f", r.AvgMarkout1hBps),
						strconv.Itoa(r.Markout4hCount), fmt.Sprintf("%.1f", r.AvgMarkout4hBps),
						fmt.Sprintf("%.1f", r.PctPos4h),
						strconv.Itoa(r.Markout24hCount), fmt.Sprintf("%.1f", r.AvgMarkout24hBps),
					})
				}

				for _, row := range ComputeQuarterlyMTMBreakdown(ps.SortedDays, ps.DailyReturns, ps.AllRawTrades) {
					quarterlyRows = append(quarterlyRows, []string{
						v.ID, row.Quarter, strconv.Itoa(row.Days), strconv.Itoa(row.Fills),
						fmt.Sprintf("%.2f", row.MTMReturnPct), fmt.Sprintf("%.2f", row.RealizedNet),
					})
				}

				for _, row := range ComputePostFillSLRiskAudit(ps.RawSlices, initEq, makerFeeRate, takerFeeRate) {
					res.SLRiskRows = append(res.SLRiskRows, []string{
						modePrefix, v.ID, row.Sleeve, strconv.Itoa(row.Trades),
						strconv.Itoa(row.SLAbove8Pct), strconv.Itoa(row.SLAbove10Pct),
						fmt.Sprintf("%.3f", row.AvgSLDistPct), fmt.Sprintf("%.3f", row.MaxSLDistPct),
						fmt.Sprintf("%.4f", row.AvgActualRiskUSDT), fmt.Sprintf("%.4f", row.MaxActualRiskUSDT),
						fmt.Sprintf("%.3f", row.AvgActualRiskPctEq), fmt.Sprintf("%.3f", row.MaxActualRiskPctEq),
					})
				}

				for _, row := range AuditZeroFundingTrades(ps.AllRawTrades) {
					res.IntegrityRows = append(res.IntegrityRows, []string{
						modePrefix, v.ID, row.YearMonth, strconv.Itoa(row.Count), row.Symbols,
					})
				}

				for _, d := range ps.SortedDays {
					dayRows = append(dayRows, []string{v.ID, d, fmt.Sprintf("%.8f", ps.DailyReturns[d])})
				}
				for _, tr := range ps.AllRawTrades {
					ep, _ := tr.EntryPrice.Float64()
					xp, _ := tr.ExitPrice.Float64()
					slp, _ := tr.SLPrice.Float64()
					qty, _ := tr.InitialQty.Float64()
					net, _ := tr.NetPnL.Float64()
					fee, _ := tr.FeeTotal.Float64()
					fund, _ := tr.FundingTotal.Float64()
					sizingEq, _ := tr.EntrySizingEquityUSDT.Float64()
					tradeRows = append(tradeRows, []string{
						v.ID, tr.Symbol, string(tr.Side), tr.StrategyID, metrics.SleeveShortTag(tr.StrategyID),
						tr.SignalTime.UTC().Format(time.RFC3339),
						tr.EntryTime.UTC().Format(time.RFC3339),
						tr.ExitTime.UTC().Format(time.RFC3339),
						fmt.Sprintf("%.6f", ep), fmt.Sprintf("%.6f", xp), fmt.Sprintf("%.6f", slp),
						fmt.Sprintf("%.6f", qty), fmt.Sprintf("%.4f", net), fmt.Sprintf("%.4f", fee),
						fmt.Sprintf("%.4f", fund), strconv.FormatBool(tr.EntryWasMaker), tr.ExitReason,
						fmt.Sprintf("%.4f", sizingEq),
					})
				}
			}
		}
	}

	if modePrefix == "annual" {
		for _, o := range outcomes {
			if math.Abs(o.Stress-1.75) > 1e-6 {
				continue
			}
			var s2f, s3f, s6f int
			var s2n, s3n, s6n float64
			for _, tr := range o.Trades {
				switch tr.Sleeve {
				case "SLV2":
					s2f++
					s2n += tr.NetPnL
				case "SLV3":
					s3f++
					s3n += tr.NetPnL
				case "SLV6":
					s6f++
					s6n += tr.NetPnL
				}
			}
			yearlyRows = append(yearlyRows, []string{
				o.VariantID, strconv.Itoa(o.Year), strconv.Itoa(o.Summary.TotalTrades),
				strconv.Itoa(s2f), strconv.Itoa(s3f), strconv.Itoa(s6f),
				fmt.Sprintf("%.2f", s2n), fmt.Sprintf("%.2f", s3n), fmt.Sprintf("%.2f", s6n),
				fmt.Sprintf("%.4f", o.Summary.AvgRMultiple), fmt.Sprintf("%.3f", o.Summary.NetProfitFactor),
				fmt.Sprintf("%.2f", o.Summary.TotalNetPnL), fmt.Sprintf("%.2f", o.Summary.MTMMaxDrawdownPct),
			})
		}
		sort.Slice(yearlyRows, func(i, j int) bool {
			if yearlyRows[i][0] != yearlyRows[j][0] {
				return yearlyRows[i][0] < yearlyRows[j][0]
			}
			return yearlyRows[i][1] < yearlyRows[j][1]
		})
		if err := writeCSV(filepath.Join(outDir, "annual_yearly_175x.csv"),
			[]string{"variant", "year", "fills", "slv2_fills", "slv3_fills", "slv6_fills", "slv2_net", "slv3_net", "slv6_net", "avg_r", "pf", "net_pnl", "mtm_dd_pct"},
			yearlyRows); err != nil {
			return res, err
		}
	}

	// Paired block bootstrap vs CORE_SLV6 at 1.75x for block lengths 5, 7, 14
	if ctrl, okCtrl := res.Pooled175x["CORE_SLV6"]; okCtrl {
		for _, candID := range []string{"S5A_SLV2_LIM4H_SLV6_MKT", "S5B_S5A_DD_THROTTLE"} {
			cand, okCand := res.Pooled175x[candID]
			if !okCand {
				continue
			}
			for _, blk := range []int{5, 7, 14} {
				pb := ComputePairedBlockBootstrap(ctrl.SortedDays, cand.DailyReturns, ctrl.DailyReturns, blk, 20000, 42)
				res.BootstrapRows = append(res.BootstrapRows, []string{
					modePrefix, candID + "_vs_CORE_SLV6",
					strconv.Itoa(pb.BlockDays), strconv.Itoa(pb.NumDays),
					fmt.Sprintf("%.4f", pb.MeanDiffBps),
					fmt.Sprintf("%.4f", pb.CI95LoBps),
					fmt.Sprintf("%.4f", pb.CI95HiBps),
					fmt.Sprintf("%.2f", pb.PctLeZero),
				})
			}
		}
	}

	if err := writeCSV(filepath.Join(outDir, modePrefix+"_summary.csv"),
		[]string{
			"variant", "stress", "submitted", "fills", "fill_rate_pct", "trades_per_day",
			"net_pnl", "pf", "worst_slice_dd_pct", "stitched_eq", "stitched_dd_pct",
			"dd95_norm_pct", "dd95_mtm_pct", "sharpe", "dsr_n", "dsr_2n",
			"pos_years", "ex_best_year_net", "worst_day_pct",
			"min_notional_total", "min_notional_slv2", "min_notional_slv3", "min_notional_slv6",
			"slv2_submitted", "slv2_fills", "slv2_net",
			"slv3_submitted", "slv3_fills", "slv3_net",
			"slv6_submitted", "slv6_fills", "slv6_net",
		}, summaryRows); err != nil {
		return res, err
	}
	if err := writeCSV(filepath.Join(outDir, modePrefix+"_quarterly_mtm_175x.csv"),
		[]string{"variant", "quarter", "days", "fills", "mtm_return_pct", "realized_net"},
		quarterlyRows); err != nil {
		return res, err
	}
	if err := writeCSV(filepath.Join(outDir, modePrefix+"_markouts_175x.csv"),
		[]string{"variant", "strategy_id", "count", "maker", "taker", "avg_slip_vs_sig_bps", "markout_15m_bps", "markout_1h_bps", "markout_4h_bps", "markout_24h_bps", "net_pnl", "avg_r"},
		markRows); err != nil {
		return res, err
	}
	if err := writeCSV(filepath.Join(outDir, modePrefix+"_efficiency_175x.csv"),
		[]string{"variant", "total_bars", "slot_hours", "margin_hours", "avg_slots", "avg_margin_util_pct", "pct_empty", "pct_full", "comp_cycles", "eval_cycles", "comp_pct", "net_pnl", "net_per_1k_slot_hrs", "net_per_margin_hr"},
		effRows); err != nil {
		return res, err
	}
	if err := writeCSV(filepath.Join(outDir, modePrefix+"_rejections_175x.csv"),
		[]string{"variant", "strategy_id", "stage", "reason", "shadow_sizing_ok", "count", "avg_est_sl_pct", "m1h_n", "m1h_bps", "m4h_n", "m4h_bps", "pct_pos_4h", "m24h_n", "m24h_bps"},
		rejRows); err != nil {
		return res, err
	}
	if err := writeCSV(filepath.Join(outDir, modePrefix+"_trades_175x.csv"),
		[]string{"variant", "symbol", "side", "strategy_id", "sleeve", "signal_time", "entry_time", "exit_time", "entry_price", "exit_price", "sl_price", "initial_qty", "net_pnl", "fee_total", "funding_total", "entry_was_maker", "exit_reason", "entry_sizing_equity_usdt"},
		tradeRows); err != nil {
		return res, err
	}
	if err := writeCSV(filepath.Join(outDir, modePrefix+"_daily_returns_175x.csv"),
		[]string{"variant", "date_utc", "daily_return"},
		dayRows); err != nil {
		return res, err
	}
	return res, nil
}
