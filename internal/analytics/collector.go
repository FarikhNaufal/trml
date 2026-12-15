package analytics

import (
	"fmt"
	"math"
	"sort"
	"strings"
	"sync/atomic"
	"time"

	"trml/internal/backtest/data"
	"trml/internal/backtest/simbroker"
	"trml/internal/model"
)

// Collector gathers passive candidate decisions, bar-level capital efficiency, and cycle competition
// without allocating inside hot loops beyond lightweight appends, then finalizes markouts via binary search.
type Collector struct {
	nextDecisionID    atomic.Int64
	decisions         []DecisionEvent
	totalBars         int64
	slotHoursUsed     float64
	marginHoursUsed   float64
	sumSlots          float64
	sumMarginUtilPct  float64
	barsEmpty         int64
	barsFull          int64
	totalEvalCycles   int64
	competitionCycles int64
}

func NewCollector() *Collector {
	return &Collector{}
}

// RecordDecision appends a candidate decision event with an assigned monotonic DecisionID.
func (c *Collector) RecordDecision(ev DecisionEvent) {
	if c == nil {
		return
	}
	if ev.DecisionID == 0 {
		ev.DecisionID = c.nextDecisionID.Add(1)
	}
	c.decisions = append(c.decisions, ev)
}

// RecordBarState updates cumulative slot-hours, margin utilization, and empty/full time.
func (c *Collector) RecordBarState(
	_ time.Time,
	barDur time.Duration,
	equityUSDT float64,
	openSlots int,
	maxSlots int,
	usedMarginUSDT float64,
) {
	if c == nil {
		return
	}
	hours := barDur.Hours()
	if hours <= 0 {
		hours = 0.25
	}
	c.totalBars++
	c.slotHoursUsed += float64(openSlots) * hours
	c.marginHoursUsed += usedMarginUSDT * hours
	c.sumSlots += float64(openSlots)
	if equityUSDT > 0 && !math.IsNaN(equityUSDT) && !math.IsInf(equityUSDT, 0) {
		c.sumMarginUtilPct += (usedMarginUSDT / equityUSDT) * 100.0
	}
	if openSlots == 0 {
		c.barsEmpty++
	}
	if maxSlots > 0 && openSlots >= maxSlots {
		c.barsFull++
	}
}

// RecordCycleCompetition records whether an evaluation cycle had more approved candidates than free slots.
func (c *Collector) RecordCycleCompetition(_ time.Time, approvedCandidates int, freeSlots int) {
	if c == nil {
		return
	}
	c.totalEvalCycles++
	if approvedCandidates > 0 && approvedCandidates > freeSlots {
		c.competitionCycles++
	}
}

// directionalMarkoutBps returns +bps when futureClose moved in favor of side relative to refPrice.
func directionalMarkoutBps(side model.Side, refPrice, futureClose float64) float64 {
	if refPrice <= 0 || futureClose <= 0 || math.IsNaN(refPrice) || math.IsNaN(futureClose) {
		return 0
	}
	if side == model.SideLong {
		return ((futureClose - refPrice) / refPrice) * 10000.0
	}
	if side == model.SideShort {
		return ((refPrice - futureClose) / refPrice) * 10000.0
	}
	return 0
}

// slippageVsSignalBps returns +bps when EntryPrice is worse than SignalClose (paid more for Long / sold lower for Short).
func slippageVsSignalBps(side model.Side, signalClose, entryPrice float64) float64 {
	if signalClose <= 0 || entryPrice <= 0 || math.IsNaN(signalClose) || math.IsNaN(entryPrice) {
		return 0
	}
	if side == model.SideLong {
		return ((entryPrice - signalClose) / signalClose) * 10000.0
	}
	if side == model.SideShort {
		return ((signalClose - entryPrice) / signalClose) * 10000.0
	}
	return 0
}

// findPriceAtHorizon uses binary search on sorted candles to return the completed bar close at refTime + delta.
func findPriceAtHorizon(bars []data.HistoricalCandle, refTime time.Time, delta time.Duration) (float64, bool) {
	if len(bars) == 0 || refTime.IsZero() {
		return 0, false
	}
	targetUTC := refTime.Add(delta)
	// First index with OpenTime >= targetUTC -> predecessor is the latest candle with OpenTime < targetUTC.
	idx := sort.Search(len(bars), func(i int) bool {
		return !bars[i].OpenTime.Before(targetUTC)
	})
	i := idx - 1
	if i < 0 {
		return 0, false
	}
	b := bars[i]
	if !b.CloseTime.After(refTime) || targetUTC.Sub(b.OpenTime) > time.Hour || b.Close <= 0 {
		return 0, false
	}
	return b.Close, true
}

// findNearestSignalClose locates the signal candle close at SignalTime for trade slippage comparison.
func findNearestSignalClose(bars []data.HistoricalCandle, signalTime time.Time) float64 {
	if len(bars) == 0 || signalTime.IsZero() {
		return 0
	}
	idx := sort.Search(len(bars), func(i int) bool {
		return !bars[i].OpenTime.Before(signalTime)
	})
	i := idx - 1
	if i < 0 || signalTime.Sub(bars[i].OpenTime) > time.Hour || bars[i].Close <= 0 {
		return 0
	}
	return bars[i].Close
}

// Finalize joins decisions and executed trades with causal markouts and computes capital efficiency summaries.
func (c *Collector) Finalize(trades []simbroker.SimTradeRecord, candleMap map[string][]data.HistoricalCandle) Report {
	rep := Report{
		Decisions: append([]DecisionEvent(nil), c.decisions...),
	}

	// 1. Capital Efficiency
	eff := CapitalEfficiency{
		TotalBars:         c.totalBars,
		SlotHoursUsed:     c.slotHoursUsed,
		MarginHoursUsed:   c.marginHoursUsed,
		TotalEvalCycles:   c.totalEvalCycles,
		CompetitionCycles: c.competitionCycles,
	}
	if c.totalBars > 0 {
		fb := float64(c.totalBars)
		eff.AvgSlotsUsed = c.sumSlots / fb
		eff.AvgMarginUtilPct = c.sumMarginUtilPct / fb
		eff.PctTimeEmpty = (float64(c.barsEmpty) / fb) * 100.0
		eff.PctTimeSlotsFull = (float64(c.barsFull) / fb) * 100.0
	}
	if c.totalEvalCycles > 0 {
		eff.CompetitionCyclesPct = (float64(c.competitionCycles) / float64(c.totalEvalCycles)) * 100.0
	}

	// 2. Trade Markouts & Net Total
	type markAgg struct {
		strat       string
		count       int
		makerCount  int
		takerCount  int
		slipCount   int
		sumSlip     float64
		c15         int
		sum15       float64
		c1h         int
		sum1h       float64
		c4h         int
		sum4h       float64
		c24         int
		sum24       float64
		totalNetPnL float64
		sumR        float64
		rCount      int
	}
	aggMap := make(map[string]*markAgg)
	getAgg := func(k string) *markAgg {
		a, ok := aggMap[k]
		if !ok {
			a = &markAgg{strat: k}
			aggMap[k] = a
		}
		return a
	}

	rep.TradeMarkouts = make([]TradeMarkout, 0, len(trades))
	var totalNet float64
	for _, tr := range trades {
		netF, _ := tr.NetPnL.Float64()
		totalNet += netF
		entryF, _ := tr.EntryPrice.Float64()
		slF, _ := tr.SLPrice.Float64()
		qtyF, _ := tr.InitialQty.Float64()
		if qtyF <= 0 {
			qtyF, _ = tr.Qty.Float64()
		}
		var rMult float64
		var hasR bool
		if riskUSDT := math.Abs(entryF-slF) * qtyF; riskUSDT > 0 {
			rMult = netF / riskUSDT
			hasR = true
		}

		bars := candleMap[tr.Symbol]
		sigClose := findNearestSignalClose(bars, tr.SignalTime)
		var slipBps float64
		var hasSlip bool
		if sigClose > 0 && entryF > 0 {
			slipBps = slippageVsSignalBps(tr.Side, sigClose, entryF)
			hasSlip = true
		}

		tm := TradeMarkout{
			Symbol:              tr.Symbol,
			StrategyID:          tr.StrategyID,
			Side:                tr.Side,
			EntryWasMaker:       tr.EntryWasMaker,
			EntryTime:           tr.EntryTime,
			EntryPrice:          entryF,
			SignalClose:         sigClose,
			SlippageVsSignalBps: slipBps,
			NetPnL:              netF,
			RMultiple:           rMult,
		}
		if px, ok := findPriceAtHorizon(bars, tr.EntryTime, 15*time.Minute); ok {
			tm.HasMarkout15m = true
			tm.Markout15mBps = directionalMarkoutBps(tr.Side, entryF, px)
		}
		if px, ok := findPriceAtHorizon(bars, tr.EntryTime, time.Hour); ok {
			tm.HasMarkout1h = true
			tm.Markout1hBps = directionalMarkoutBps(tr.Side, entryF, px)
		}
		if px, ok := findPriceAtHorizon(bars, tr.EntryTime, 4*time.Hour); ok {
			tm.HasMarkout4h = true
			tm.Markout4hBps = directionalMarkoutBps(tr.Side, entryF, px)
		}
		if px, ok := findPriceAtHorizon(bars, tr.EntryTime, 24*time.Hour); ok {
			tm.HasMarkout24h = true
			tm.Markout24hBps = directionalMarkoutBps(tr.Side, entryF, px)
		}
		rep.TradeMarkouts = append(rep.TradeMarkouts, tm)

		for _, bucket := range []string{tr.StrategyID, "ALL"} {
			if bucket == "" {
				continue
			}
			a := getAgg(bucket)
			a.count++
			if tr.EntryWasMaker {
				a.makerCount++
			} else {
				a.takerCount++
			}
			a.totalNetPnL += netF
			if hasR {
				a.sumR += rMult
				a.rCount++
			}
			if hasSlip {
				a.sumSlip += slipBps
				a.slipCount++
			}
			if tm.HasMarkout15m {
				a.sum15 += tm.Markout15mBps
				a.c15++
			}
			if tm.HasMarkout1h {
				a.sum1h += tm.Markout1hBps
				a.c1h++
			}
			if tm.HasMarkout4h {
				a.sum4h += tm.Markout4hBps
				a.c4h++
			}
			if tm.HasMarkout24h {
				a.sum24 += tm.Markout24hBps
				a.c24++
			}
		}
	}

	eff.TotalNetPnL = totalNet
	if eff.SlotHoursUsed > 0 {
		eff.NetPer1kSlotHours = (totalNet / eff.SlotHoursUsed) * 1000.0
	}
	if eff.MarginHoursUsed > 0 {
		eff.NetPerMarginHour = totalNet / eff.MarginHoursUsed
	}
	rep.Efficiency = eff

	var stratKeys []string
	for k := range aggMap {
		stratKeys = append(stratKeys, k)
	}
	sort.Strings(stratKeys)
	for _, k := range stratKeys {
		a := aggMap[k]
		s := TradeMarkoutSummary{
			StrategyID:      a.strat,
			Count:           a.count,
			MakerCount:      a.makerCount,
			TakerCount:      a.takerCount,
			SlippageCount:   a.slipCount,
			Markout15mCount: a.c15,
			Markout1hCount:  a.c1h,
			Markout4hCount:  a.c4h,
			Markout24hCount: a.c24,
			TotalNetPnL:     a.totalNetPnL,
			RCount:          a.rCount,
		}
		if a.slipCount > 0 {
			s.AvgSlippageVsSignalBps = a.sumSlip / float64(a.slipCount)
		}
		if a.c15 > 0 {
			s.AvgMarkout15mBps = a.sum15 / float64(a.c15)
		}
		if a.c1h > 0 {
			s.AvgMarkout1hBps = a.sum1h / float64(a.c1h)
		}
		if a.c4h > 0 {
			s.AvgMarkout4hBps = a.sum4h / float64(a.c4h)
		}
		if a.c24 > 0 {
			s.AvgMarkout24hBps = a.sum24 / float64(a.c24)
		}
		if a.rCount > 0 {
			s.AvgR = a.sumR / float64(a.rCount)
		}
		rep.MarkoutSummary = append(rep.MarkoutSummary, s)
	}

	// 3. Rejection & SL-Band Opportunity Cost Summaries
	type rejKey struct {
		strat  string
		stage  string
		reason string
		shOK   bool
	}
	type rejAgg struct {
		key     rejKey
		count   int
		slCount int
		sumSL   float64
		c1h     int
		sum1h   float64
		c4h     int
		sum4h   float64
		pos4h   int
		c24h    int
		sum24h  float64
	}
	rejMap := make(map[rejKey]*rejAgg)

	type bandKey struct {
		strat string
		band  string
	}
	type bandAgg struct {
		key    bandKey
		count  int
		sumSL  float64
		c4h    int
		sum4h  float64
		c24h   int
		sum24h float64
		pos24h int
	}
	bandMap := make(map[bandKey]*bandAgg)

	for _, d := range c.decisions {
		if d.Stage == "SUBMITTED" {
			continue
		}
		rk := rejKey{strat: d.StrategyID, stage: d.Stage, reason: d.Reason, shOK: d.ShadowSizingOK}
		ra, ok := rejMap[rk]
		if !ok {
			ra = &rejAgg{key: rk}
			rejMap[rk] = ra
		}
		ra.count++
		if d.EstSLDistPct > 0 {
			ra.slCount++
			ra.sumSL += d.EstSLDistPct
		}

		bars := candleMap[d.Symbol]
		var m1h, m4h, m24h float64
		var ok1h, ok4h, ok24h bool
		if d.Stage != "STRATEGY" && d.SignalClose > 0 && (d.Side == model.SideLong || d.Side == model.SideShort) && len(bars) > 0 {
			if px, okP := findPriceAtHorizon(bars, d.BarCloseUTC, time.Hour); okP {
				m1h = directionalMarkoutBps(d.Side, d.SignalClose, px)
				ok1h = true
				ra.c1h++
				ra.sum1h += m1h
			}
			if px, okP := findPriceAtHorizon(bars, d.BarCloseUTC, 4*time.Hour); okP {
				m4h = directionalMarkoutBps(d.Side, d.SignalClose, px)
				ok4h = true
				ra.c4h++
				ra.sum4h += m4h
				if m4h > 0 {
					ra.pos4h++
				}
			}
			if px, okP := findPriceAtHorizon(bars, d.BarCloseUTC, 24*time.Hour); okP {
				m24h = directionalMarkoutBps(d.Side, d.SignalClose, px)
				ok24h = true
				ra.c24h++
				ra.sum24h += m24h
			}
		}

		if d.Stage == "SIZING" && strings.Contains(d.SubReason, "SL_DISTANCE_CAP_EXCEEDED") && d.EstSLDistPct > 0 {
			band := ">12%"
			if d.EstSLDistPct <= 0.10 {
				band = "08-10%"
			} else if d.EstSLDistPct <= 0.12 {
				band = "10-12%"
			}
			bk := bandKey{strat: d.StrategyID, band: band}
			ba, okB := bandMap[bk]
			if !okB {
				ba = &bandAgg{key: bk}
				bandMap[bk] = ba
			}
			ba.count++
			ba.sumSL += d.EstSLDistPct
			if ok4h {
				ba.c4h++
				ba.sum4h += m4h
			}
			if ok24h {
				ba.c24h++
				ba.sum24h += m24h
				if m24h > 0 {
					ba.pos24h++
				}
			}
		}
		_ = ok1h
	}

	for _, ra := range rejMap {
		rs := RejectionSummary{
			StrategyID:      ra.key.strat,
			Stage:           ra.key.stage,
			Reason:          ra.key.reason,
			ShadowSizingOK:  ra.key.shOK,
			Count:           ra.count,
			Markout1hCount:  ra.c1h,
			Markout4hCount:  ra.c4h,
			Markout24hCount: ra.c24h,
		}
		if ra.slCount > 0 {
			rs.AvgEstSLDistPct = ra.sumSL / float64(ra.slCount)
		}
		if ra.c1h > 0 {
			rs.AvgMarkout1hBps = ra.sum1h / float64(ra.c1h)
		}
		if ra.c4h > 0 {
			rs.AvgMarkout4hBps = ra.sum4h / float64(ra.c4h)
			rs.PctPos4h = (float64(ra.pos4h) / float64(ra.c4h)) * 100.0
		}
		if ra.c24h > 0 {
			rs.AvgMarkout24hBps = ra.sum24h / float64(ra.c24h)
		}
		rep.Rejections = append(rep.Rejections, rs)
	}
	sort.Slice(rep.Rejections, func(i, j int) bool {
		if rep.Rejections[i].Count != rep.Rejections[j].Count {
			return rep.Rejections[i].Count > rep.Rejections[j].Count
		}
		ki := fmt.Sprintf("%s|%s|%s|%v", rep.Rejections[i].StrategyID, rep.Rejections[i].Stage, rep.Rejections[i].Reason, rep.Rejections[i].ShadowSizingOK)
		kj := fmt.Sprintf("%s|%s|%s|%v", rep.Rejections[j].StrategyID, rep.Rejections[j].Stage, rep.Rejections[j].Reason, rep.Rejections[j].ShadowSizingOK)
		return ki < kj
	})

	for _, ba := range bandMap {
		bs := SLCapBandSummary{
			StrategyID:      ba.key.strat,
			Band:            ba.key.band,
			Count:           ba.count,
			Markout4hCount:  ba.c4h,
			Markout24hCount: ba.c24h,
		}
		if ba.count > 0 {
			bs.AvgEstSLDistPct = ba.sumSL / float64(ba.count)
		}
		if ba.c4h > 0 {
			bs.AvgMarkout4hBps = ba.sum4h / float64(ba.c4h)
		}
		if ba.c24h > 0 {
			bs.AvgMarkout24hBps = ba.sum24h / float64(ba.c24h)
			bs.PctPos24h = (float64(ba.pos24h) / float64(ba.c24h)) * 100.0
		}
		rep.SLCapBands = append(rep.SLCapBands, bs)
	}
	sort.Slice(rep.SLCapBands, func(i, j int) bool {
		if rep.SLCapBands[i].StrategyID != rep.SLCapBands[j].StrategyID {
			return rep.SLCapBands[i].StrategyID < rep.SLCapBands[j].StrategyID
		}
		return rep.SLCapBands[i].Band < rep.SLCapBands[j].Band
	})

	return rep
}
