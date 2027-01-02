package simbroker

import (
	"sort"
	"strings"
	"time"

	"github.com/shopspring/decimal"
	"trml/internal/backtest/data"
	"trml/internal/broker/protection"
	"trml/internal/model"
)

type tickSymbolState struct {
	sym    string
	candle data.HistoricalCandle
	filter model.ExchangeFilter
	slice  data.TickSlice
	aggIdx int
	bboIdx int
	hasBBO bool
	lastB  data.HistoricalBookTicker
}

func (s *SimBroker) resolveTickParams() (orderLatMs, cancelLatMs int64, queueMult, slSlipBps float64) {
	orderLatMs = s.Cfg.OrderLatencyMs
	if orderLatMs <= 0 {
		orderLatMs = 100
	}
	cancelLatMs = s.Cfg.CancelLatencyMs
	if cancelLatMs <= 0 {
		cancelLatMs = 100
	}
	queueMult = s.Cfg.QueuePositionInitMult
	if queueMult <= 0 {
		queueMult = 1.0
	}
	slSlipBps = s.Cfg.TickSLSlippageBps
	if slSlipBps <= 0 {
		slSlipBps = 2.0
	}
	return orderLatMs, cancelLatMs, queueMult, slSlipBps
}

func (s *SimBroker) tickActiveAtMs(pending *SimPendingOrder, orderLatMs int64) int64 {
	if pending.ActiveAtMs > 0 {
		return pending.ActiveAtMs
	}
	baseMs := pending.PlacedTime.UnixMilli()
	barDur := s.Cfg.CandleDuration
	if barDur <= 0 {
		barDur = 5 * time.Minute
	}
	if s.Cfg.SignalDelayBars > 1 {
		baseMs += int64(s.Cfg.SignalDelayBars-1) * barDur.Milliseconds()
	}
	pending.ActiveAtMs = baseMs + orderLatMs
	return pending.ActiveAtMs
}

func (s *SimBroker) effectiveTickTakerSlipRate(slSlipBps float64) decimal.Decimal {
	bps := slSlipBps + s.Cfg.LatencyAdverseBps
	if bps < 0 {
		bps = 0
	}
	rate := decimal.NewFromFloat(bps / 10000.0)
	if s.Cfg.SlippageRate.GreaterThan(decimal.Zero) {
		rate = rate.Add(s.Cfg.SlippageRate)
	}
	return rate
}

// ProcessCandleBatchWithTicks executes causal multi-symbol replay using millisecond-interleaved
// aggTrades + bookTicker streams for symbols present in tickSlices and falling back cleanly to
// candle semantics for all other symbols.
func (s *SimBroker) ProcessCandleBatchWithTicks(
	candles []data.HistoricalCandle,
	barIndex int64,
	tickSlices map[string]data.TickSlice,
) {
	if len(tickSlices) == 0 {
		s.ProcessCandleBatch(candles, barIndex)
		return
	}

	valid := make([]data.HistoricalCandle, 0, len(candles))
	for _, c := range candles {
		if isFinitePos(c.Open) && isFinitePos(c.High) && isFinitePos(c.Low) && isFinitePos(c.Close) {
			valid = append(valid, c)
		}
	}
	if len(valid) == 0 {
		return
	}

	s.Mu.Lock()
	defer s.Mu.Unlock()

	openTime := valid[0].OpenTime
	batchCloseTime := normalizeCloseTime(valid[0].CloseTime)
	for _, c := range valid[1:] {
		if ct := normalizeCloseTime(c.CloseTime); ct.After(batchCloseTime) {
			batchCloseTime = ct
		}
	}
	s.CurrentSimTime = batchCloseTime

	// Fase 1: Snapshot Open & rollover/breaker across ALL symbols.
	openSizingEq := s.processBatchOpenPhaseLocked(valid, openTime)

	// Partition tick-backed vs candle-only symbols deterministically.
	tickStates := make([]*tickSymbolState, 0, len(tickSlices))
	isTickSym := make(map[string]bool, len(tickSlices))
	for _, c := range valid {
		ts, ok := tickSlices[c.Symbol]
		if !ok || ts.Empty() {
			continue
		}
		isTickSym[c.Symbol] = true
		tickStates = append(tickStates, &tickSymbolState{
			sym:    c.Symbol,
			candle: c,
			filter: s.exchangeFilterLocked(c.Symbol),
			slice:  ts,
		})
	}
	sort.Slice(tickStates, func(i, j int) bool { return tickStates[i].sym < tickStates[j].sym })

	// Fase 2: Non-tick symbol bar-open actions.
	for _, c := range valid {
		if !isTickSym[c.Symbol] {
			s.processCandleOpenSymbolLocked(c, barIndex, openSizingEq)
		}
	}

	// Fase 3A: Causal millisecond-interleaved tick execution across tick-backed symbols.
	orderLatMs, cancelLatMs, queueMult, slSlipBps := s.resolveTickParams()
	intrabarSizingEq := s.calculateEffectiveEquityLocked()

	for {
		var nextSt *tickSymbolState
		nextTs := int64(0)
		nextIsBBO := false
		found := false

		for _, st := range tickStates {
			if st.bboIdx < len(st.slice.BookTickers) {
				ts := st.slice.BookTickers[st.bboIdx].TimeMs
				if !found || ts < nextTs || (ts == nextTs && (!nextIsBBO && st.sym == nextSt.sym)) {
					found = true
					nextSt = st
					nextTs = ts
					nextIsBBO = true
				}
			}
			if st.aggIdx < len(st.slice.AggTrades) {
				ts := st.slice.AggTrades[st.aggIdx].TimeMs
				if !found || ts < nextTs {
					found = true
					nextSt = st
					nextTs = ts
					nextIsBBO = false
				}
			}
		}
		if !found {
			break
		}

		if nextIsBBO {
			bbo := nextSt.slice.BookTickers[nextSt.bboIdx]
			nextSt.bboIdx++
			nextSt.hasBBO = true
			nextSt.lastB = bbo
			s.onTickBookTickerLocked(nextSt, bbo, barIndex, intrabarSizingEq, orderLatMs, cancelLatMs, queueMult, slSlipBps)
		} else {
			tr := nextSt.slice.AggTrades[nextSt.aggIdx]
			nextSt.aggIdx++
			s.onTickAggTradeLocked(nextSt, tr, barIndex, intrabarSizingEq, orderLatMs, cancelLatMs, queueMult, slSlipBps)
		}
	}

	// Finalize any pending orders whose cancel timeout elapsed by barClose.
	closeMs := batchCloseTime.UnixMilli()
	for _, st := range tickStates {
		pending, exists := s.PendingOrders[st.sym]
		if !exists {
			continue
		}
		if !pending.TimeoutTime.IsZero() && closeMs >= pending.TimeoutTime.UnixMilli()+cancelLatMs {
			s.finalizeOrTimeoutPendingLocked(st, pending, barIndex, closeMs, intrabarSizingEq)
		}
	}

	// Fase 3B: Non-tick symbol candle intrabar execution.
	for _, c := range valid {
		if !isTickSym[c.Symbol] {
			s.processCandleIntrabarSymbolLocked(c, barIndex, intrabarSizingEq)
		}
	}

	// Fase 4: Shared bar-close protection, stale/max-holding time-stops, and breaker check.
	s.processBatchClosePhaseLocked(valid, barIndex)
}

func (s *SimBroker) finalizeOrTimeoutPendingLocked(
	st *tickSymbolState,
	pending *SimPendingOrder,
	barIndex int64,
	tsMs int64,
	sizingEq decimal.Decimal,
) {
	if pending.FilledQty.GreaterThan(decimal.Zero) {
		vwap := pending.Intent.LimitPrice
		if pending.FilledNotional.GreaterThan(decimal.Zero) {
			vwap = pending.FilledNotional.Div(pending.FilledQty)
		}
		makerFee := pending.FilledQty.Mul(vwap).Mul(s.Cfg.MakerFeeRate)
		s.RealizedEquityUSDT = s.RealizedEquityUSDT.Sub(makerFee)

		pCopy := *pending
		pCopy.Intent.Qty = pending.FilledQty
		pos := s.newSimPositionLocked(st.candle, &pCopy, vwap, makerFee, true, barIndex, sizingEq)
		pos.OpenTime = time.UnixMilli(tsMs).UTC()
		pos.LastClosePrice = vwap
		s.OpenPositions[st.sym] = pos
		delete(s.PendingOrders, st.sym)
		s.Stats.Filled++
		return
	}
	delete(s.PendingOrders, st.sym)
	s.Stats.TimedOut++
}

func (s *SimBroker) ensureTickLimitValidatedLocked(
	st *tickSymbolState,
	pending *SimPendingOrder,
	refPrice float64,
	queueMult float64,
) bool {
	if pending.GTXValidated {
		if !pending.QueueInitialized {
			s.initTickQueueLocked(st, pending, queueMult)
		}
		return true
	}
	bidF, askF := 0.0, 0.0
	if st.hasBBO {
		bidF, askF = st.lastB.BidPrice, st.lastB.AskPrice
	} else {
		bidF, askF = syntheticBarOpenBBO(pending.Intent.Side, decimal.NewFromFloat(refPrice), st.filter.TickSize)
	}
	if protection.WouldCrossMakerBook(pending.Intent.Side, pending.Intent.LimitPrice, bidF, askF) {
		maxRepegs, maxDrift := resolveSimRepegSettings(s.Cfg.MaxEntryRepegAttempts, s.Cfg.MaxEntryRepegDriftPct)
		if pending.RepegAttempts < maxRepegs {
			if repegged, okRepeg, _ := protection.RepegLimitEntryIntent(
				pending.Intent, pending.OrigLimitPrice, bidF, askF, st.filter, maxDrift,
			); okRepeg {
				pending.Intent = repegged
				pending.RepegAttempts++
				pending.GTXValidated = true
				s.Stats.Repegged++
				s.initTickQueueLocked(st, pending, queueMult)
				return true
			}
		}
		delete(s.PendingOrders, st.sym)
		s.Stats.TickGTXRejected++
		s.Stats.RepegAborted++
		return false
	}
	pending.GTXValidated = true
	s.initTickQueueLocked(st, pending, queueMult)
	return true
}

func (s *SimBroker) initTickQueueLocked(st *tickSymbolState, pending *SimPendingOrder, queueMult float64) {
	if pending.QueueInitialized {
		return
	}
	var ahead decimal.Decimal
	if st.hasBBO {
		if pending.Intent.Side == model.SideLong {
			ahead = decimal.NewFromFloat(st.lastB.BidQty * queueMult)
		} else {
			ahead = decimal.NewFromFloat(st.lastB.AskQty * queueMult)
		}
	} else {
		ahead = pending.Intent.Qty.Mul(decimal.NewFromFloat(10.0 * queueMult))
	}
	if ahead.IsNegative() {
		ahead = decimal.Zero
	}
	pending.QueueAheadQty = ahead
	pending.QueueInitialized = true
}

func (s *SimBroker) openTickMarketOrderLocked(
	st *tickSymbolState,
	pending *SimPendingOrder,
	tsMs int64,
	refPrice float64,
	sizingEq decimal.Decimal,
	barIndex int64,
	slSlipBps float64,
) {
	fillPrice := decimal.NewFromFloat(refPrice)
	if st.hasBBO {
		if pending.Intent.Side == model.SideLong {
			fillPrice = decimal.NewFromFloat(st.lastB.AskPrice)
		} else {
			fillPrice = decimal.NewFromFloat(st.lastB.BidPrice)
		}
	}
	slipRate := s.effectiveTickTakerSlipRate(slSlipBps)
	if slipRate.GreaterThan(decimal.Zero) {
		if pending.Intent.Side == model.SideLong {
			fillPrice = fillPrice.Mul(decimal.NewFromFloat(1.0).Add(slipRate))
		} else {
			fillPrice = fillPrice.Mul(decimal.NewFromFloat(1.0).Sub(slipRate))
		}
	}
	if st.filter.TickSize.GreaterThan(decimal.Zero) {
		if q, qErr := model.QuantizePrice(fillPrice, st.filter.TickSize, pending.Intent.Side == model.SideLong); qErr == nil && q.GreaterThan(decimal.Zero) {
			fillPrice = q
		}
	}
	takerFee := fillPrice.Mul(pending.Intent.Qty).Mul(s.Cfg.TakerFeeRate)
	s.RealizedEquityUSDT = s.RealizedEquityUSDT.Sub(takerFee)

	pos := s.newSimPositionLocked(st.candle, pending, fillPrice, takerFee, false, barIndex, sizingEq)
	pos.OpenTime = time.UnixMilli(tsMs).UTC()
	pos.LastClosePrice = fillPrice
	s.OpenPositions[st.sym] = pos
	delete(s.PendingOrders, st.sym)
	s.Stats.Filled++
	s.Stats.MarketFilled++
}

func (s *SimBroker) onTickBookTickerLocked(
	st *tickSymbolState,
	bbo data.HistoricalBookTicker,
	barIndex int64,
	sizingEq decimal.Decimal,
	orderLatMs, cancelLatMs int64,
	queueMult, slSlipBps float64,
) {
	if pending, exists := s.PendingOrders[st.sym]; exists {
		activeAt := s.tickActiveAtMs(pending, orderLatMs)
		if bbo.TimeMs >= activeAt {
			if !pending.TimeoutTime.IsZero() && bbo.TimeMs >= pending.TimeoutTime.UnixMilli()+cancelLatMs {
				s.finalizeOrTimeoutPendingLocked(st, pending, barIndex, bbo.TimeMs, sizingEq)
			} else if strings.EqualFold(s.effectivePendingOrderType(pending), "MARKET") {
				refP := bbo.AskPrice
				if pending.Intent.Side == model.SideShort {
					refP = bbo.BidPrice
				}
				s.openTickMarketOrderLocked(st, pending, bbo.TimeMs, refP, sizingEq, barIndex, slSlipBps)
			} else if s.ensureTickLimitValidatedLocked(st, pending, bbo.BidPrice, queueMult) {
				// Cancellations ahead shrink queue; new resting size joins behind us.
				if pending.Intent.Side == model.SideLong {
					bq := decimal.NewFromFloat(bbo.BidQty)
					if decimal.NewFromFloat(bbo.BidPrice).Equal(pending.Intent.LimitPrice) && bq.LessThan(pending.QueueAheadQty) {
						pending.QueueAheadQty = bq
					}
				} else {
					aq := decimal.NewFromFloat(bbo.AskQty)
					if decimal.NewFromFloat(bbo.AskPrice).Equal(pending.Intent.LimitPrice) && aq.LessThan(pending.QueueAheadQty) {
						pending.QueueAheadQty = aq
					}
				}
			}
		}
	}

	if pos, hasPos := s.OpenPositions[st.sym]; hasPos && pos.Qty.GreaterThan(decimal.Zero) {
		if pos.ScheduledExitReason != "" && barIndex > pos.OpenBarIndex && bbo.TimeMs >= st.candle.OpenTime.UnixMilli()+orderLatMs {
			s.closeTickScheduledExitLocked(st, pos, bbo.TimeMs, bbo.BidPrice, bbo.AskPrice, barIndex, slSlipBps)
			return
		}
		if bbo.TimeMs > pos.OpenTime.UnixMilli() {
			mark := bbo.BidPrice
			if pos.Side == model.SideShort {
				mark = bbo.AskPrice
			}
			s.updateAndCheckTickPositionLocked(st, pos, bbo.TimeMs, mark, bbo.BidPrice, bbo.AskPrice, barIndex, slSlipBps)
		}
	}
}

func (s *SimBroker) onTickAggTradeLocked(
	st *tickSymbolState,
	tr data.HistoricalAggTrade,
	barIndex int64,
	sizingEq decimal.Decimal,
	orderLatMs, cancelLatMs int64,
	queueMult, slSlipBps float64,
) {
	if pending, exists := s.PendingOrders[st.sym]; exists {
		activeAt := s.tickActiveAtMs(pending, orderLatMs)
		if tr.TimeMs >= activeAt {
			if !pending.TimeoutTime.IsZero() && tr.TimeMs >= pending.TimeoutTime.UnixMilli()+cancelLatMs {
				s.finalizeOrTimeoutPendingLocked(st, pending, barIndex, tr.TimeMs, sizingEq)
			} else if strings.EqualFold(s.effectivePendingOrderType(pending), "MARKET") {
				s.openTickMarketOrderLocked(st, pending, tr.TimeMs, tr.Price, sizingEq, barIndex, slSlipBps)
			} else if s.ensureTickLimitValidatedLocked(st, pending, tr.Price, queueMult) {
				s.matchTickLimitAggTradeLocked(st, pending, tr, barIndex, sizingEq)
			}
		}
	}

	if pos, hasPos := s.OpenPositions[st.sym]; hasPos && pos.Qty.GreaterThan(decimal.Zero) {
		if pos.ScheduledExitReason != "" && barIndex > pos.OpenBarIndex && tr.TimeMs >= st.candle.OpenTime.UnixMilli()+orderLatMs {
			bidF, askF := tr.Price, tr.Price
			if st.hasBBO {
				bidF, askF = st.lastB.BidPrice, st.lastB.AskPrice
			}
			s.closeTickScheduledExitLocked(st, pos, tr.TimeMs, bidF, askF, barIndex, slSlipBps)
			return
		}
		if tr.TimeMs > pos.OpenTime.UnixMilli() {
			bidF, askF := tr.Price, tr.Price
			if st.hasBBO {
				bidF, askF = st.lastB.BidPrice, st.lastB.AskPrice
			}
			s.updateAndCheckTickPositionLocked(st, pos, tr.TimeMs, tr.Price, bidF, askF, barIndex, slSlipBps)
		}
	}
}

func (s *SimBroker) matchTickLimitAggTradeLocked(
	st *tickSymbolState,
	pending *SimPendingOrder,
	tr data.HistoricalAggTrade,
	barIndex int64,
	sizingEq decimal.Decimal,
) {
	limitP := pending.Intent.LimitPrice
	tradeP := decimal.NewFromFloat(tr.Price)
	remQty := pending.Intent.Qty.Sub(pending.FilledQty)
	if remQty.LessThanOrEqual(decimal.Zero) {
		s.finalizeOrTimeoutPendingLocked(st, pending, barIndex, tr.TimeMs, sizingEq)
		return
	}

	priceThrough := (pending.Intent.Side == model.SideLong && tradeP.LessThan(limitP)) ||
		(pending.Intent.Side == model.SideShort && tradeP.GreaterThan(limitP))
	if priceThrough {
		pending.FilledQty = pending.FilledQty.Add(remQty)
		pending.FilledNotional = pending.FilledNotional.Add(remQty.Mul(limitP))
		s.Stats.TickPriceThroughFills++
		s.finalizeOrTimeoutPendingLocked(st, pending, barIndex, tr.TimeMs, sizingEq)
		return
	}

	passiveMatch := (pending.Intent.Side == model.SideLong && tr.IsBuyerMaker) ||
		(pending.Intent.Side == model.SideShort && !tr.IsBuyerMaker)
	if !tradeP.Equal(limitP) || !passiveMatch {
		return
	}

	trQty := decimal.NewFromFloat(tr.Qty)
	prevAhead := pending.QueueAheadQty
	if trQty.LessThanOrEqual(prevAhead) {
		pending.QueueAheadQty = prevAhead.Sub(trQty)
		return
	}

	avail := trQty.Sub(prevAhead)
	pending.QueueAheadQty = decimal.Zero

	if !s.Cfg.AllowPartialFills {
		if avail.GreaterThanOrEqual(remQty) {
			pending.FilledQty = pending.Intent.Qty
			pending.FilledNotional = pending.Intent.Qty.Mul(limitP)
			s.Stats.TickQueueDepleted++
			s.finalizeOrTimeoutPendingLocked(st, pending, barIndex, tr.TimeMs, sizingEq)
		} else {
			// Conservative all-or-none mode: hold front-of-queue until a print covers remQty.
			pending.QueueAheadQty = decimal.Zero
		}
		return
	}

	fillQty := remQty
	if avail.LessThan(remQty) {
		fillQty = avail
		if st.filter.StepSize.GreaterThan(decimal.Zero) {
			if q, qErr := model.QuantizeQtyFloor(fillQty, st.filter.StepSize); qErr == nil {
				fillQty = q
			}
		}
	}
	if fillQty.LessThanOrEqual(decimal.Zero) {
		return
	}
	pending.FilledQty = pending.FilledQty.Add(fillQty)
	pending.FilledNotional = pending.FilledNotional.Add(fillQty.Mul(limitP))
	if pending.FilledQty.GreaterThanOrEqual(pending.Intent.Qty) {
		s.Stats.TickQueueDepleted++
		s.finalizeOrTimeoutPendingLocked(st, pending, barIndex, tr.TimeMs, sizingEq)
	} else {
		s.Stats.TickPartialFills++
	}
}

func (s *SimBroker) closeTickScheduledExitLocked(
	st *tickSymbolState,
	pos *SimPosition,
	tsMs int64,
	bidF, askF float64,
	barIndex int64,
	slSlipBps float64,
) {
	ref := bidF
	if pos.Side == model.SideShort {
		ref = askF
	}
	exitPrice := decimal.NewFromFloat(ref)
	slBreached := !pos.CurrentSLPrice.IsZero() &&
		((pos.Side == model.SideLong && exitPrice.LessThanOrEqual(pos.CurrentSLPrice)) ||
			(pos.Side == model.SideShort && exitPrice.GreaterThanOrEqual(pos.CurrentSLPrice)))
	if slBreached {
		return
	}
	slipRate := s.effectiveTickTakerSlipRate(slSlipBps)
	if pos.Side == model.SideLong {
		exitPrice = exitPrice.Mul(decimal.NewFromFloat(1.0).Sub(slipRate))
	} else {
		exitPrice = exitPrice.Mul(decimal.NewFromFloat(1.0).Add(slipRate))
	}
	s.recordClosedTradeLocked(pos, pos.Qty, exitPrice, pos.ScheduledExitReason, time.UnixMilli(tsMs).UTC(), int(barIndex-pos.OpenBarIndex))
	delete(s.OpenPositions, st.sym)
}

func (s *SimBroker) updateAndCheckTickPositionLocked(
	st *tickSymbolState,
	pos *SimPosition,
	tsMs int64,
	markF, bidF, askF float64,
	barIndex int64,
	slSlipBps float64,
) {
	markDec := decimal.NewFromFloat(markF)
	pos.LastClosePrice = markDec

	ePriceF, _ := pos.EntryPrice.Float64()
	if pos.Side == model.SideLong {
		if markF > ePriceF {
			if pct := ((markF - ePriceF) / ePriceF) * 100.0; pct > pos.MaxMFE {
				pos.MaxMFE = pct
			}
		}
		if markF < ePriceF {
			if pct := ((ePriceF - markF) / ePriceF) * 100.0; pct > pos.MaxMAE {
				pos.MaxMAE = pct
			}
		}
		if markDec.GreaterThan(pos.PeakPrice) {
			pos.PeakPrice = markDec
		}
		if pos.LastWorstBarIdx != barIndex || pos.LastWorstPrice.LessThanOrEqual(decimal.Zero) || markDec.LessThan(pos.LastWorstPrice) {
			pos.LastWorstBarIdx = barIndex
			pos.LastWorstPrice = markDec
		}
	} else {
		if markF < ePriceF {
			if pct := ((ePriceF - markF) / ePriceF) * 100.0; pct > pos.MaxMFE {
				pos.MaxMFE = pct
			}
		}
		if markF > ePriceF {
			if pct := ((markF - ePriceF) / ePriceF) * 100.0; pct > pos.MaxMAE {
				pos.MaxMAE = pct
			}
		}
		if pos.PeakPrice.IsZero() || markDec.LessThan(pos.PeakPrice) {
			pos.PeakPrice = markDec
		}
		if pos.LastWorstBarIdx != barIndex || pos.LastWorstPrice.LessThanOrEqual(decimal.Zero) || markDec.GreaterThan(pos.LastWorstPrice) {
			pos.LastWorstBarIdx = barIndex
			pos.LastWorstPrice = markDec
		}
	}

	// Chronological SL trigger check (using conservative side of trade/BBO).
	slHit := false
	exitBase := pos.CurrentSLPrice
	if !pos.CurrentSLPrice.IsZero() {
		if pos.Side == model.SideLong {
			bidDec := decimal.NewFromFloat(bidF)
			if markDec.LessThanOrEqual(pos.CurrentSLPrice) || bidDec.LessThanOrEqual(pos.CurrentSLPrice) {
				slHit = true
				exitBase = decimal.Min(pos.CurrentSLPrice, decimal.Min(markDec, bidDec))
			}
		} else {
			askDec := decimal.NewFromFloat(askF)
			if markDec.GreaterThanOrEqual(pos.CurrentSLPrice) || askDec.GreaterThanOrEqual(pos.CurrentSLPrice) {
				slHit = true
				exitBase = decimal.Max(pos.CurrentSLPrice, decimal.Max(markDec, askDec))
			}
		}
	}
	if slHit {
		slipRate := s.effectiveTickTakerSlipRate(slSlipBps)
		if pos.Side == model.SideLong {
			exitBase = exitBase.Mul(decimal.NewFromFloat(1.0).Sub(slipRate))
		} else {
			exitBase = exitBase.Mul(decimal.NewFromFloat(1.0).Add(slipRate))
		}
		exitReason := "STOP_LOSS"
		switch pos.ProtectionTier {
		case 3:
			if protection.IsSLAtOrBeyondBreakEven(pos.Side, pos.EntryPrice, pos.CurrentSLPrice) {
				exitReason = "TRAILING_STOP"
			}
		case 2:
			exitReason = "PROFIT_LOCK"
		case 1:
			exitReason = "BREAK_EVEN"
		}
		s.recordClosedTradeLocked(pos, pos.Qty, exitBase, exitReason, time.UnixMilli(tsMs).UTC(), int(barIndex-pos.OpenBarIndex))
		delete(s.OpenPositions, st.sym)
		return
	}

	// Chronological Partial TP1
	protCfg := s.toProtectionConfigFor(pos.StrategyID)
	if protCfg.PartialTPEnabled && !pos.IsTP1Hit && !pos.TP1Price.IsZero() {
		tp1Hit := (pos.Side == model.SideLong && markDec.GreaterThanOrEqual(pos.TP1Price)) ||
			(pos.Side == model.SideShort && markDec.LessThanOrEqual(pos.TP1Price))
		if tp1Hit {
			splitPlan := protection.PlanPartialTP1Split(pos.InitialQty, pos.Qty, decimal.Zero, pos.TP1Price, s.Cfg.PartialTP1Ratio, st.filter)
			if splitPlan.SplitPossible {
				s.recordClosedTradeLocked(pos, splitPlan.CloseQty, pos.TP1Price, "PARTIAL_TAKE_PROFIT", time.UnixMilli(tsMs).UTC(), int(barIndex-pos.OpenBarIndex))
				pos.Qty = splitPlan.RemainingQty
			} else {
				s.Stats.UnsplittableTP1++
			}
			pos.IsTP1Hit = true
			beSL := protection.CalculateBreakEvenSL(pos.toSnapshot(st.filter.TickSize), protCfg)
			if isMoreProtectiveSL(pos.Side, pos.CurrentSLPrice, beSL) {
				pos.CurrentSLPrice = beSL
			}
			if pos.ProtectionTier < 1 {
				pos.ProtectionTier = 1
			}
		}
	}

	// Chronological Full TP
	if !pos.TPPrice.IsZero() && (!protCfg.TrailingEnabled || !pos.IsTP1Hit) {
		tpHit := (pos.Side == model.SideLong && markDec.GreaterThanOrEqual(pos.TPPrice)) ||
			(pos.Side == model.SideShort && markDec.LessThanOrEqual(pos.TPPrice))
		if tpHit {
			s.recordClosedTradeLocked(pos, pos.Qty, pos.TPPrice, "TAKE_PROFIT", time.UnixMilli(tsMs).UTC(), int(barIndex-pos.OpenBarIndex))
			delete(s.OpenPositions, st.sym)
		}
	}
}
