package replay

import (
	"context"
	"fmt"
	"math"
	"sort"
	"strings"
	"time"

	"github.com/shopspring/decimal"
	"trml/internal/backtest/data"
	"trml/internal/backtest/simbroker"
	"trml/internal/model"
	"trml/internal/strategy"
)

// CandidateEvent captures a single strategy/portfolio/sizing/execution evaluation outcome in ReplayEngine.
// It is only emitted when ReplayConfig.OnCandidateEvent is non-nil.
type CandidateEvent struct {
	BarCloseUTC        time.Time
	BarOpenUTC         time.Time
	Symbol             string
	Side               model.Side
	StrategyID         string
	Stage              string // "STRATEGY", "PORTFOLIO", "SIZING", "BROKER", "SUBMITTED"
	Reason             string
	SubReason          string
	Close              float64
	ATR14              float64
	ER20               float64
	FundingRate        float64
	Vol24hUSDT         float64
	Score              float64
	EstSLDistPct       float64
	ShadowSizingOK     bool
	ShadowSizingReason string
	Candidate          strategy.DuoCandidate
	ActiveSlots        int
	ActiveLongSlots    int
	ActiveShortSlots   int
	ActiveStandbySlots int
	ActiveBaseSlots    int
	SizingEquityUSDT   float64
}

// ReplayConfig configures synchronized multi-symbol D1_DUO_PURE bar-by-bar simulation.
type ReplayConfig struct {
	WarmupBars               int                                // sub-bar warmup count before recording equity / signals
	SpreadPct                float64                            // baseline spread fallback (default 0.0002)
	FundingRate              float64                            // fallback funding rate when manager absent (0.0001)
	FundingMgr               *data.FundingManager               // historical funding rate manager
	ExecCandleMap            map[string][]data.HistoricalCandle // optional 1m candles for sub-bar execution
	BenchmarkSym             string                             // default "BTCUSDT"
	ListingTimes             map[string]time.Time               // optional per-symbol onboard timestamps for 180d age filter
	UnconstrainedMode        bool                               // signal evaluation mode ignoring slot limits/cooldowns
	DeductPendingMargin      bool                               // deduct pending order margin inside the same bar
	EquityModeCompounding    bool                               // compounding vs fixed initial equity
	SettleOpenPositionsAtEnd bool                               // force-close open positions at WFA window boundary
	OnCandidateEvent         func(CandidateEvent)               // optional read-only hook for rejected/accepted candidate diagnostics
	OnBarState               func(barCloseUTC time.Time, equityUSDT float64, openSlots int, usedMarginUSDT float64)
	OnCycleStart             func(barCloseUTC time.Time, approvedCount int, freeSlots int)
}

// ReplayStats captures execution and delisting telemetry produced by a ReplayEngine run.
type ReplayStats struct {
	SubBarExecCount     int64 `json:"sub_bar_exec_count"`
	SubBarFallbackCount int64 `json:"sub_bar_fallback_count"`
	DelistForceClosed   int64 `json:"delist_force_closed"`
	DataGapHoldBars     int64 `json:"data_gap_hold_bars"`
}

type lastExitInfo struct {
	time   time.Time
	reason string
}

// ReplayEngine replays historical market candles, D1_DUO_PURE signals (4h Long + 2h Short), and SimBroker execution.
type ReplayEngine struct {
	cfg               ReplayConfig
	evaluatorCfg      strategy.EvaluatorConfig
	broker            *simbroker.SimBroker
	candleMap         map[string][]data.HistoricalCandle
	filters           map[string]model.ExchangeFilter
	fundingMgr        *data.FundingManager
	lastSLV2Exits     map[string]lastExitInfo
	lastSLV3Exits     map[string]lastExitInfo
	lastSLV4Exits     map[string]lastExitInfo
	lastSLV5Exits     map[string]lastExitInfo
	lastSLV6Exits     map[string]lastExitInfo
	lastBaseEntryTime time.Time
	lastBTCRegime     strategy.BTC4hRegime
	lastBTCRegimeOK   bool
	slGuard           *strategy.StoplossGuard

	// Signal observability
	TotalSignalsEvaluated int64
	SignalsApproved       int64
	SignalsRejected       int64
	RejectReasons         map[string]int64
	DetailedRejectReasons map[string]int64
	Stats                 ReplayStats
}

func NewReplayEngine(
	cfg ReplayConfig,
	evaluatorCfg strategy.EvaluatorConfig,
	broker *simbroker.SimBroker,
	candleMap map[string][]data.HistoricalCandle,
	filters map[string]model.ExchangeFilter,
) *ReplayEngine {
	if cfg.WarmupBars <= 0 {
		cfg.WarmupBars = 200
	}
	if cfg.SpreadPct <= 0 {
		cfg.SpreadPct = 0.0002
	}
	if cfg.BenchmarkSym == "" {
		cfg.BenchmarkSym = "BTCUSDT"
	}
	if evaluatorCfg.MaxDailyDrawdownPct >= 0 {
		evaluatorCfg.MaxDailyDrawdownPct = -0.03
	}

	return &ReplayEngine{
		cfg:                   cfg,
		evaluatorCfg:          evaluatorCfg,
		broker:                broker,
		candleMap:             candleMap,
		filters:               filters,
		fundingMgr:            cfg.FundingMgr,
		lastSLV2Exits:         make(map[string]lastExitInfo),
		lastSLV3Exits:         make(map[string]lastExitInfo),
		lastSLV4Exits:         make(map[string]lastExitInfo),
		lastSLV5Exits:         make(map[string]lastExitInfo),
		lastSLV6Exits:         make(map[string]lastExitInfo),
		slGuard:               strategy.NewStoplossGuard(evaluatorCfg.StoplossGuard),
		RejectReasons:         make(map[string]int64),
		DetailedRejectReasons: make(map[string]int64),
	}
}

func sleeveDetailTag(strategyID string) string {
	if spec, ok := strategy.LookupSleeveSpec(strategyID); ok {
		return spec.ShortTag
	}
	return "OTHER"
}

// Run executes deterministic chronological multi-symbol replay for D1_DUO_PURE.
func (r *ReplayEngine) Run(ctx context.Context) error {
	timeline := r.buildTimeline()
	if len(timeline) == 0 {
		return fmt.Errorf("no candle data available for replay")
	}

	sortedSymbols := make([]string, 0, len(r.candleMap))
	for sym := range r.candleMap {
		sortedSymbols = append(sortedSymbols, sym)
	}
	sort.Strings(sortedSymbols)

	for sym, f := range r.filters {
		r.broker.SetExchangeFilter(sym, f)
	}

	candleIndices := make(map[string]int, len(sortedSymbols))
	execIndices := make(map[string]int, len(r.cfg.ExecCandleMap))
	rollingCandles := make(map[string][]model.Candle, len(sortedSymbols))
	lastSeenBarTime := make(map[string]time.Time, len(sortedSymbols))
	lastSeenClose := make(map[string]float64, len(sortedSymbols))

	candleDur := r.evaluatorCfg.CandleDuration
	if candleDur <= 0 {
		candleDur = 15 * time.Minute
	}
	bufferCap := 64
	if req := int((4*time.Hour)/candleDur) + 8; req > bufferCap {
		bufferCap = req
	}

	h4SubTail := 20
	if req := int((4*time.Hour)/candleDur) + 4; req > h4SubTail {
		h4SubTail = req
	}
	h2SubTail := 12
	if req := int((2*time.Hour)/candleDur) + 4; req > h2SubTail {
		h2SubTail = req
	}
	h1SubTail := 8
	if req := int(time.Hour/candleDur) + 4; req > h1SubTail {
		h1SubTail = req
	}

	cta4hCandles := make(map[string][]model.Candle, len(sortedSymbols))
	trend2hCandles := make(map[string][]model.Candle, len(sortedSymbols))
	pullback1hCandles := make(map[string][]model.Candle, len(sortedSymbols))
	h8Candles := make(map[string][]model.Candle, len(sortedSymbols))
	daily1dCandles := make(map[string][]model.Candle)
	lastClosedTradeIdx := 0
	var prevSimTime time.Time
	closedAtSimTime := make(map[string]bool, len(sortedSymbols))
	barBatch := make([]data.HistoricalCandle, 0, len(sortedSymbols))

	for barIdx, simTime := range timeline {
		select {
		case <-ctx.Done():
			return ctx.Err()
		default:
		}

		clear(closedAtSimTime)
		r.stepAllSymbolsAtTime(
			sortedSymbols, simTime, prevSimTime, int64(barIdx), bufferCap,
			candleIndices, execIndices, rollingCandles,
			lastSeenBarTime, lastSeenClose, closedAtSimTime, &barBatch,
		)

		is1hClose := strategy.Is1HourCloseTimestamp(simTime)
		is2hClose := strategy.Is2HourCloseTimestamp(simTime)
		is4hClose := strategy.Is4HourCloseTimestamp(simTime)
		is8hClose := strategy.Is8HourCloseTimestamp(simTime)

		if is1hClose && r.evaluatorCfg.SLV5.Enabled {
			for _, sym := range sortedSymbols {
				if sym == r.cfg.BenchmarkSym || !closedAtSimTime[sym] {
					continue
				}
				cList := rollingCandles[sym]
				if len(cList) == 0 {
					continue
				}
				startIdx := max(0, len(cList)-h1SubTail)
				pullback1hCandles[sym] = strategy.MergeCompleted1HourlyCandle(
					pullback1hCandles[sym], cList[startIdx:], candleDur, strategy.SLV5HistoryCap,
				)
			}
		}

		if is2hClose && r.evaluatorCfg.SLV3.Enabled {
			for _, sym := range sortedSymbols {
				if sym == r.cfg.BenchmarkSym || !closedAtSimTime[sym] {
					continue
				}
				cList := rollingCandles[sym]
				if len(cList) == 0 {
					continue
				}
				startIdx := max(0, len(cList)-h2SubTail)
				trend2hCandles[sym] = strategy.MergeCompleted2HourlyCandle(
					trend2hCandles[sym], cList[startIdx:], candleDur, strategy.SLV3HistoryCap,
				)
			}
		}

		if is4hClose {
			hasOpenSLV6 := len(r.broker.GetOpenPositionsByStrategy(strategy.IsSLV6Strategy)) > 0
			if r.evaluatorCfg.SLV2.Enabled || r.evaluatorCfg.SLV4.Enabled || r.evaluatorCfg.SLV5.Enabled || r.evaluatorCfg.SLV6.Enabled || hasOpenSLV6 {
				simClose4h := effectiveEvalTime(simTime).UTC()
				isDayClose := simClose4h.Hour() == 0 && simClose4h.Minute() == 0
				for _, sym := range sortedSymbols {
					if !closedAtSimTime[sym] {
						continue
					}
					cList := rollingCandles[sym]
					if len(cList) == 0 {
						continue
					}
					startIdx := max(0, len(cList)-h4SubTail)
					cta4hCandles[sym] = strategy.MergeCompleted4HourlyCandle(
						cta4hCandles[sym], cList[startIdx:], candleDur, strategy.SLV2HistoryCap,
					)
					if is8hClose && (r.evaluatorCfg.SLV6.Enabled || hasOpenSLV6) && sym != r.cfg.BenchmarkSym {
						h8Candles[sym] = strategy.MergeCompleted8HourlyFrom4h(
							h8Candles[sym], cta4hCandles[sym], simClose4h, strategy.SLV6HistoryCap,
						)
					}
					if isDayClose && r.evaluatorCfg.SLV6.Enabled && sym == r.cfg.BenchmarkSym {
						daily1dCandles[sym] = strategy.MergeCompletedDailyFrom4h(
							daily1dCandles[sym], cta4hCandles[sym], simClose4h, strategy.SLV6BTC1dHistoryCap,
						)
					}
				}
			}
		}

		if !r.cfg.UnconstrainedMode {
			r.broker.CheckIsolatedMarginLiquidation(0.005, simTime, int64(barIdx))
			r.broker.CheckCrossMarginLiquidation(0.005, simTime, int64(barIdx))
		}

		lastClosedTradeIdx = r.syncLastExits(lastClosedTradeIdx)

		if barIdx >= r.cfg.WarmupBars {
			r.broker.RecordTimelineEquity(simTime)
			if r.cfg.OnBarState != nil {
				var eqF, usedMarginF float64
				if nEq := len(r.broker.EquityCurve); nEq > 0 {
					lastEq := r.broker.EquityCurve[nEq-1]
					eqF = lastEq.EffectiveEquity
					usedMarginF = lastEq.UsedMargin
				}
				r.cfg.OnBarState(simTime, eqF, r.broker.GetActiveSlotCount(), usedMarginF)
			}
			if is1hClose || is2hClose || is4hClose {
				r.evaluateDuoAtBarClose(
					simTime, int64(barIdx), is1hClose, is2hClose, is4hClose, is8hClose, sortedSymbols, closedAtSimTime,
					rollingCandles, pullback1hCandles, trend2hCandles, cta4hCandles, h8Candles, daily1dCandles,
				)
			}
		}

		prevSimTime = simTime
	}

	lastTime := timeline[len(timeline)-1]
	lastBarIdx := int64(len(timeline) - 1)
	for _, sym := range sortedSymbols {
		if !r.broker.HasActiveOrderOrPosition(sym) {
			continue
		}
		if candleIndices[sym] < len(r.candleMap[sym]) {
			continue
		}
		lastSymTime := lastSeenBarTime[sym]
		if !lastSymTime.IsZero() && lastTime.Sub(lastSymTime) >= 2*time.Hour {
			if r.broker.ForceClosePosition(sym, decimal.NewFromFloat(lastSeenClose[sym]), "DELIST_OR_DATA_END_SETTLE", lastTime, lastBarIdx) {
				r.Stats.DelistForceClosed++
			}
		}
	}
	if r.cfg.SettleOpenPositionsAtEnd {
		settledAny := false
		for _, sym := range sortedSymbols {
			if !r.broker.HasActiveOrderOrPosition(sym) {
				continue
			}
			if r.broker.ForceClosePosition(sym, decimal.NewFromFloat(lastSeenClose[sym]), "WINDOW_END_SETTLE", lastTime, lastBarIdx) {
				settledAny = true
			}
		}
		if settledAny {
			r.broker.RecordTimelineEquity(lastTime)
		}
	}
	return nil
}

func (r *ReplayEngine) buildTimeline() []time.Time {
	timeMap := make(map[int64]time.Time)
	for _, candles := range r.candleMap {
		for _, c := range candles {
			timeMap[c.CloseTime.UnixMilli()] = c.CloseTime
		}
	}
	timeline := make([]time.Time, 0, len(timeMap))
	for _, t := range timeMap {
		timeline = append(timeline, t)
	}
	sort.Slice(timeline, func(i, j int) bool {
		return timeline[i].Before(timeline[j])
	})
	return timeline
}

func normCloseTimeMilli(t time.Time) int64 {
	if !t.IsZero() && t.UnixMilli()%1000 == 999 {
		return t.Add(time.Millisecond).UnixMilli()
	}
	return t.UnixMilli()
}

func (r *ReplayEngine) stepAllSymbolsAtTime(
	sortedSymbols []string,
	simTime, prevSimTime time.Time,
	barIndex int64,
	bufferCap int,
	candleIndices, execIndices map[string]int,
	rollingCandles map[string][]model.Candle,
	lastSeenBarTime map[string]time.Time,
	lastSeenClose map[string]float64,
	closedAtSimTime map[string]bool,
	barBatch *[]data.HistoricalCandle,
) {
	mainBatch := (*barBatch)[:0]

	// Step 1: Collect main candles closing at simTime and apply Open-time funding settlements before stepping prices.
	for _, sym := range sortedSymbols {
		candles := r.candleMap[sym]
		idx := candleIndices[sym]
		if idx >= len(candles) || !candles[idx].CloseTime.Equal(simTime) {
			continue
		}
		c := candles[idx]
		closedAtSimTime[sym] = true
		lastSeenBarTime[sym] = c.CloseTime
		lastSeenClose[sym] = c.Close

		if r.fundingMgr != nil && r.broker.HasActiveOrderOrPosition(sym) {
			if rate, isSettlement := r.fundingMgr.CheckSettlement(sym, c.OpenTime, c.CloseTime); isSettlement {
				fundMark := c.Open
				if fundMark <= 0 {
					fundMark = c.Close
				}
				r.broker.ApplyFundingSettlement(sym, decimal.NewFromFloat(fundMark), decimal.NewFromFloat(rate))
			}
		}
		mainBatch = append(mainBatch, c)
	}
	*barBatch = mainBatch

	// Step 2: Advance broker state causally across all symbols sharing a timestamp.
	if len(r.cfg.ExecCandleMap) == 0 {
		if len(mainBatch) > 0 {
			r.broker.ProcessCandleBatch(mainBatch, barIndex)
		}
	} else {
		var subBuckets map[int64][]data.HistoricalCandle
		var fallbackBatch []data.HistoricalCandle
		mainBySym := make(map[string]data.HistoricalCandle, len(mainBatch))
		for _, mc := range mainBatch {
			mainBySym[mc.Symbol] = mc
		}
		for _, sym := range sortedSymbols {
			mc, hasBar := mainBySym[sym]
			var barOpen time.Time
			if hasBar {
				barOpen = mc.OpenTime
			}
			subSlice, incomplete := r.collectExecSubBars(sym, barOpen, simTime, prevSimTime, execIndices)
			isActive := r.broker.HasActiveOrderOrPosition(sym)
			if isActive && !incomplete && len(subSlice) > 0 {
				if subBuckets == nil {
					subBuckets = make(map[int64][]data.HistoricalCandle)
				}
				for _, sc := range subSlice {
					ms := normCloseTimeMilli(sc.CloseTime)
					subBuckets[ms] = append(subBuckets[ms], sc)
				}
				r.Stats.SubBarExecCount += int64(len(subSlice))
			} else if hasBar {
				if isActive && incomplete {
					r.Stats.SubBarFallbackCount++
				}
				fallbackBatch = append(fallbackBatch, mc)
			}
		}
		if len(subBuckets) == 0 {
			if len(fallbackBatch) > 0 {
				r.broker.ProcessCandleBatch(fallbackBatch, barIndex)
			}
		} else {
			for _, fc := range fallbackBatch {
				ms := normCloseTimeMilli(fc.CloseTime)
				subBuckets[ms] = append(subBuckets[ms], fc)
			}
			bucketTimes := make([]int64, 0, len(subBuckets))
			for ts := range subBuckets {
				bucketTimes = append(bucketTimes, ts)
			}
			sort.Slice(bucketTimes, func(i, j int) bool { return bucketTimes[i] < bucketTimes[j] })
			for _, ts := range bucketTimes {
				r.broker.ProcessCandleBatch(subBuckets[ts], barIndex)
			}
		}
	}

	// Step 3: Update rolling indicator buffers and handle delists / data-gap holds.
	for _, sym := range sortedSymbols {
		candles := r.candleMap[sym]
		idx := candleIndices[sym]
		if closedAtSimTime[sym] {
			c := candles[idx]
			rc := rollingCandles[sym]
			if len(rc) < bufferCap {
				if cap(rc) < bufferCap {
					buf := make([]model.Candle, len(rc), bufferCap)
					copy(buf, rc)
					rc = buf
				}
				rc = append(rc, c.ToModelCandle())
			} else {
				copy(rc[:bufferCap-1], rc[1:])
				rc[bufferCap-1] = c.ToModelCandle()
			}
			rollingCandles[sym] = rc
			candleIndices[sym]++
			continue
		}
		if r.broker.HasActiveOrderOrPosition(sym) {
			lastSym := lastSeenBarTime[sym]
			if !lastSym.IsZero() && simTime.Sub(lastSym) >= 2*time.Hour {
				if idx >= len(candles) {
					if r.broker.ForceClosePosition(sym, decimal.NewFromFloat(lastSeenClose[sym]), "DELIST_OR_DATA_END_SETTLE", simTime, barIndex) {
						r.Stats.DelistForceClosed++
					}
				} else {
					r.Stats.DataGapHoldBars++
				}
			}
		}
	}
}

func normalizeBarSpan(d time.Duration) time.Duration {
	if d <= 0 {
		return 0
	}
	if d%time.Minute >= 59*time.Second {
		return d + time.Millisecond
	}
	return d
}

func (r *ReplayEngine) collectExecSubBars(
	sym string,
	barOpenTime, simTime, prevSimTime time.Time,
	execIndices map[string]int,
) ([]data.HistoricalCandle, bool) {
	subCandles := r.cfg.ExecCandleMap[sym]
	if len(subCandles) == 0 {
		return nil, !barOpenTime.IsZero()
	}

	idx := execIndices[sym]
	if !prevSimTime.IsZero() {
		for idx < len(subCandles) && !subCandles[idx].CloseTime.After(prevSimTime) {
			idx++
		}
	}

	startIdx := idx
	endIdx := idx
	for endIdx < len(subCandles) && !subCandles[endIdx].CloseTime.After(simTime) {
		endIdx++
	}
	execIndices[sym] = endIdx

	if !barOpenTime.IsZero() && simTime.After(barOpenTime) {
		barSpan := normalizeBarSpan(simTime.Sub(barOpenTime))
		var window []data.HistoricalCandle
		for i := startIdx; i < endIdx; i++ {
			if !subCandles[i].OpenTime.Before(barOpenTime.Add(-time.Second)) {
				window = append(window, subCandles[i])
			}
		}
		subSpan := time.Minute
		if len(window) > 0 {
			if s := normalizeBarSpan(window[0].CloseTime.Sub(window[0].OpenTime)); s > 0 {
				subSpan = s
			}
		}
		expectedCount := int(barSpan / subSpan)
		if expectedCount < 1 {
			expectedCount = 1
		}
		complete := len(window) >= expectedCount
		if complete {
			first := window[0]
			last := window[len(window)-1]
			if first.OpenTime.Sub(barOpenTime) > subSpan || simTime.Sub(last.CloseTime) > subSpan+time.Second {
				complete = false
			}
			for i := 1; i < len(window) && complete; i++ {
				if window[i].OpenTime.Sub(window[i-1].OpenTime) > subSpan+time.Second {
					complete = false
				}
			}
		}
		if !complete {
			return nil, true
		}
	}

	return subCandles[startIdx:endIdx], false
}

func (r *ReplayEngine) syncLastExits(fromIdx int) int {
	r.broker.Mu.Lock()
	defer r.broker.Mu.Unlock()

	for i := fromIdx; i < len(r.broker.ClosedTrades); i++ {
		tr := r.broker.ClosedTrades[i]
		if tr.ExitReason == "PARTIAL_TAKE_PROFIT" {
			continue
		}
		info := lastExitInfo{
			time:   tr.ExitTime,
			reason: tr.ExitReason,
		}
		if strategy.IsSLV2Strategy(tr.StrategyID) {
			r.lastSLV2Exits[tr.Symbol] = info
		} else if strategy.IsSLV3Strategy(tr.StrategyID) {
			r.lastSLV3Exits[tr.Symbol] = info
		} else if strategy.IsSLV4Strategy(tr.StrategyID) {
			r.lastSLV4Exits[tr.Symbol] = info
		} else if strategy.IsSLV5Strategy(tr.StrategyID) {
			r.lastSLV5Exits[tr.Symbol] = info
		} else if strategy.IsSLV6Strategy(tr.StrategyID) {
			r.lastSLV6Exits[tr.Symbol] = info
		}
		if tr.ExitReason == "STOP_LOSS" && r.slGuard != nil {
			r.slGuard.RecordStopLoss(tr.ExitTime)
		}
	}
	return len(r.broker.ClosedTrades)
}

func (r *ReplayEngine) symbolListingTime(sym string) time.Time {
	if len(r.cfg.ListingTimes) > 0 {
		if t, ok := r.cfg.ListingTimes[sym]; ok && !t.IsZero() {
			return t
		}
	}
	if f, ok := r.filters[sym]; ok && !f.OnboardDate.IsZero() {
		return f.OnboardDate
	}
	return time.Time{}
}

type duoApprovedItem struct {
	cand strategy.DuoCandidate
	snap model.MarketSnapshot
}

// selectTopNExcludedSymbols ranks mature liquid symbols by 24h rolling quote volume descending
// and returns the set of eligible symbols cut off beyond slv.TopN.
func (r *ReplayEngine) selectTopNExcludedSymbols(
	sortedSymbols []string,
	closedAtSimTime map[string]bool,
	tfCandles map[string][]model.Candle,
	simClose time.Time,
	volWindowBars int,
	slv strategy.DuoSleeveConfig,
) map[string]bool {
	type rankedSym struct {
		sym string
		vol float64
	}
	barSpan := 4 * time.Hour
	if volWindowBars == 3 {
		barSpan = 8 * time.Hour
	} else if volWindowBars == 12 {
		barSpan = 2 * time.Hour
	} else if volWindowBars == 24 {
		barSpan = time.Hour
	}
	maxMinNotional := decimal.NewFromFloat(slv.MaxMinNotionalUSDT)
	ranked := make([]rankedSym, 0, len(sortedSymbols))
	for _, sym := range sortedSymbols {
		if sym == r.cfg.BenchmarkSym || !closedAtSimTime[sym] {
			continue
		}
		if slv.MaxMinNotionalUSDT > 0 && r.filters[sym].MinNotional.GreaterThan(maxMinNotional) {
			continue
		}
		bars := tfCandles[sym]
		if len(bars) == 0 {
			continue
		}
		barClose := effectiveEvalTime(bars[len(bars)-1].CloseTime)
		if barClose.IsZero() {
			barClose = bars[len(bars)-1].OpenTime.Add(barSpan)
		}
		if barClose.Before(simClose) {
			continue
		}
		if !strategy.IsSymbolMature(simClose, r.symbolListingTime(sym), r.evaluatorCfg.MinListingAgeDays) {
			continue
		}
		vol24 := strategy.RollingQuoteVolumeUSDT(bars, volWindowBars)
		if slv.MinVolume24hUSDT > 0 && vol24 < slv.MinVolume24hUSDT {
			continue
		}
		ranked = append(ranked, rankedSym{sym: sym, vol: vol24})
	}
	if len(ranked) <= slv.TopN {
		return nil
	}
	sort.Slice(ranked, func(i, j int) bool {
		if ranked[i].vol != ranked[j].vol {
			return ranked[i].vol > ranked[j].vol
		}
		return ranked[i].sym < ranked[j].sym
	})
	excluded := make(map[string]bool, len(ranked)-slv.TopN)
	for i := slv.TopN; i < len(ranked); i++ {
		excluded[ranked[i].sym] = true
	}
	return excluded
}

func (r *ReplayEngine) evaluateDuoAtBarClose(
	simTime time.Time,
	barIdx int64,
	is1hClose, is2hClose, is4hClose, is8hClose bool,
	sortedSymbols []string,
	closedAtSimTime map[string]bool,
	rollingCandles map[string][]model.Candle,
	pullback1hCandles map[string][]model.Candle,
	trend2hCandles map[string][]model.Candle,
	cta4hCandles map[string][]model.Candle,
	h8Candles map[string][]model.Candle,
	daily1dCandles map[string][]model.Candle,
) {
	simClose := effectiveEvalTime(simTime)
	isDailyBreached := r.broker.IsCircuitBreakerTripped()
	if !r.cfg.UnconstrainedMode && r.slGuard != nil {
		if paused, _ := r.slGuard.IsPaused(simClose); paused {
			isDailyBreached = true
		}
	}
	portDD := r.broker.GetDrawdownFromPeakPct()

	if (is4hClose || (!r.lastBTCRegimeOK && r.evaluatorCfg.SLV5.Enabled)) && (r.evaluatorCfg.SLV2.Enabled || r.evaluatorCfg.SLV4.Enabled || r.evaluatorCfg.SLV5.Enabled) {
		btcBars := cta4hCandles[r.cfg.BenchmarkSym]
		if len(btcBars) > 0 {
			h4Close := effectiveEvalTime(btcBars[len(btcBars)-1].CloseTime)
			if h4Close.IsZero() {
				h4Close = btcBars[len(btcBars)-1].OpenTime.Add(4 * time.Hour)
			}
			expectedMinClose := simClose.UTC().Truncate(4 * time.Hour)
			if !h4Close.Before(expectedMinClose) {
				r.lastBTCRegime, r.lastBTCRegimeOK = strategy.ClassifyBTC4hRegime(btcBars)
			} else {
				r.lastBTCRegimeOK = false
			}
		} else {
			r.lastBTCRegimeOK = false
		}
	}
	btcRegime, btcRegimeValid := r.lastBTCRegime, r.lastBTCRegimeOK

	var btc1dBull, btc1dValid bool
	var btc1dEMA50 float64
	if is8hClose && r.evaluatorCfg.SLV6.Enabled {
		btc1dBull, btc1dValid, _, btc1dEMA50 = strategy.ClassifyBTC1dBullTrend(daily1dCandles[r.cfg.BenchmarkSym], simClose)
	}

	var slv2Excluded, slv3Excluded, slv4Excluded, slv5Excluded, slv6Excluded map[string]bool
	if is4hClose && r.evaluatorCfg.SLV2.Enabled && r.evaluatorCfg.SLV2.TopN > 0 {
		slv2Excluded = r.selectTopNExcludedSymbols(sortedSymbols, closedAtSimTime, cta4hCandles, simClose, 6, r.evaluatorCfg.SLV2)
	}
	if is2hClose && r.evaluatorCfg.SLV3.Enabled && r.evaluatorCfg.SLV3.TopN > 0 {
		slv3Excluded = r.selectTopNExcludedSymbols(sortedSymbols, closedAtSimTime, trend2hCandles, simClose, 12, r.evaluatorCfg.SLV3)
	}
	if is4hClose && r.evaluatorCfg.SLV4.Enabled && r.evaluatorCfg.SLV4.TopN > 0 {
		slv4Excluded = r.selectTopNExcludedSymbols(sortedSymbols, closedAtSimTime, cta4hCandles, simClose, 6, r.evaluatorCfg.SLV4)
	}
	if is8hClose && r.evaluatorCfg.SLV6.Enabled && r.evaluatorCfg.SLV6.TopN > 0 {
		slv6Excluded = r.selectTopNExcludedSymbols(sortedSymbols, closedAtSimTime, h8Candles, simClose, 3, r.evaluatorCfg.SLV6)
	}
	standbyOpenOK := false
	if r.broker != nil {
		if fillT := r.broker.GetLastBaseEntryFillTime(); fillT.After(r.lastBaseEntryTime) {
			r.lastBaseEntryTime = fillT
		}
	}
	if is1hClose && r.evaluatorCfg.SLV5.Enabled {
		if r.cfg.UnconstrainedMode {
			standbyOpenOK = true
		} else {
			baseSlots := r.broker.GetActiveSlotCountByFilter(func(id string) bool { return !strategy.IsSLV5Strategy(id) })
			okStandby, sbReason := strategy.CanEvaluateStandbySleeve(r.evaluatorCfg.SLV5, baseSlots, r.lastBaseEntryTime, simClose)
			if okStandby {
				standbyOpenOK = true
			} else if sbReason != "" {
				r.RejectReasons[sbReason]++
			}
		}
		if standbyOpenOK && r.evaluatorCfg.SLV5.TopN > 0 {
			slv5Excluded = r.selectTopNExcludedSymbols(sortedSymbols, closedAtSimTime, pullback1hCandles, simClose, 24, r.evaluatorCfg.SLV5)
		}
	}

	var approved []duoApprovedItem
	evalAndRecord := func(stratID string, snap model.MarketSnapshot, in strategy.SleeveEvalInput) {
		r.TotalSignalsEvaluated++
		cand := strategy.EvaluateSleeve(stratID, in, r.evaluatorCfg)
		if cand.Approved {
			approved = append(approved, duoApprovedItem{cand: cand, snap: snap})
			return
		}
		r.SignalsRejected++
		r.RejectReasons[cand.Reason]++
		r.emitCandidateEvent(simClose, cand, "STRATEGY", cand.Reason, cand.SubReason, 0, 0, 0, 0, 0, 0)
	}
	for _, sym := range sortedSymbols {
		if sym == r.cfg.BenchmarkSym || !closedAtSimTime[sym] {
			continue
		}
		cList := rollingCandles[sym]
		if len(cList) == 0 {
			continue
		}

		fundingRate := r.cfg.FundingRate
		if r.fundingMgr != nil {
			fundingRate = r.fundingMgr.GetFundingRate(sym, simTime)
		}
		hasActive := r.broker.HasActiveOrderOrPosition(sym)
		if r.cfg.UnconstrainedMode {
			hasActive = false
			isDailyBreached = false
		}
		listTime := r.symbolListingTime(sym)

		// Evaluate Sleeve 2: 2h Short
		if is2hClose && r.evaluatorCfg.SLV3.Enabled {
			sym2h := trend2hCandles[sym]
			if len(sym2h) > 0 {
				h2Close := effectiveEvalTime(sym2h[len(sym2h)-1].CloseTime)
				if h2Close.IsZero() {
					h2Close = sym2h[len(sym2h)-1].OpenTime.Add(2 * time.Hour)
				}
				if !h2Close.Before(simClose) {
					if slv3Excluded[sym] {
						r.RejectReasons["UNIVERSE_TOPN_EXCLUDED"]++
					} else {
						exitInfo := r.lastSLV3Exits[sym]
						if r.cfg.UnconstrainedMode {
							exitInfo = lastExitInfo{}
						}
						if snap, okSnap := BuildSymbolSnapshot(sym, simTime, cList, r.filters[sym], exitInfo, r.cfg.SpreadPct, fundingRate, r.evaluatorCfg); okSnap {
							snap.PortfolioDrawdownPct = portDD
							evalAndRecord(strategy.StrategyIDSLV3Trend2hShort, snap, strategy.SleeveEvalInput{
								Snapshot:        snap,
								Candles2h:       sym2h,
								ListingTime:     listTime,
								HasActiveSymbol: hasActive,
								IsDailyBreached: isDailyBreached,
							})
						}
					}
				}
			}
		}

		// Evaluate Sleeve 1: 4h Long
		if is4hClose && r.evaluatorCfg.SLV2.Enabled {
			sym4h := cta4hCandles[sym]
			if len(sym4h) > 0 {
				h4Close := effectiveEvalTime(sym4h[len(sym4h)-1].CloseTime)
				if h4Close.IsZero() {
					h4Close = sym4h[len(sym4h)-1].OpenTime.Add(4 * time.Hour)
				}
				if !h4Close.Before(simClose) {
					if slv2Excluded[sym] {
						r.RejectReasons["UNIVERSE_TOPN_EXCLUDED"]++
					} else {
						exitInfo := r.lastSLV2Exits[sym]
						if r.cfg.UnconstrainedMode {
							exitInfo = lastExitInfo{}
						}
						if snap, okSnap := BuildSymbolSnapshot(sym, simTime, cList, r.filters[sym], exitInfo, r.cfg.SpreadPct, fundingRate, r.evaluatorCfg); okSnap {
							snap.PortfolioDrawdownPct = portDD
							evalAndRecord(strategy.StrategyIDSLV2CTA4hLong, snap, strategy.SleeveEvalInput{
								Snapshot:        snap,
								Candles4h:       sym4h,
								BTCRegime:       btcRegime,
								BTCRegimeValid:  btcRegimeValid,
								ListingTime:     listTime,
								HasActiveSymbol: hasActive,
								IsDailyBreached: isDailyBreached,
							})
						}
					}
				}
			}
		}

		// Evaluate Sleeve 3: 4h Carry Long
		if is4hClose && r.evaluatorCfg.SLV4.Enabled {
			sym4h := cta4hCandles[sym]
			if len(sym4h) > 0 {
				h4Close := effectiveEvalTime(sym4h[len(sym4h)-1].CloseTime)
				if h4Close.IsZero() {
					h4Close = sym4h[len(sym4h)-1].OpenTime.Add(4 * time.Hour)
				}
				if !h4Close.Before(simClose) {
					if slv4Excluded[sym] {
						r.RejectReasons["UNIVERSE_TOPN_EXCLUDED"]++
					} else {
						exitInfo := r.lastSLV4Exits[sym]
						if r.cfg.UnconstrainedMode {
							exitInfo = lastExitInfo{}
						}
						frStrict := fundingRate
						frIntervalHours := 8.0
						frFresh := r.fundingMgr == nil
						if r.fundingMgr != nil {
							frStrict, frIntervalHours, frFresh = r.fundingMgr.GetFundingRateStrictWithInterval(sym, simTime, 10*time.Hour)
						}
						if snap, okSnap := BuildSymbolSnapshot(sym, simTime, cList, r.filters[sym], exitInfo, r.cfg.SpreadPct, frStrict, r.evaluatorCfg); okSnap {
							snap.FundingIntervalHours = frIntervalHours
							if !frFresh {
								snap.FundingUpdatedAt = time.Time{}
							}
							snap.PortfolioDrawdownPct = portDD
							evalAndRecord(strategy.StrategyIDSLV4Carry4hLong, snap, strategy.SleeveEvalInput{
								Snapshot:        snap,
								Candles4h:       sym4h,
								BTCRegime:       btcRegime,
								BTCRegimeValid:  btcRegimeValid,
								ListingTime:     listTime,
								HasActiveSymbol: hasActive,
								IsDailyBreached: isDailyBreached,
							})
						}
					}
				}
			}
		}

		// Evaluate Sleeve 4: 1h Pullback Short Standby
		if standbyOpenOK && is1hClose && r.evaluatorCfg.SLV5.Enabled {
			sym1h := pullback1hCandles[sym]
			sym4h := cta4hCandles[sym]
			if len(sym1h) > 0 && len(sym4h) > 0 {
				h1Close := effectiveEvalTime(sym1h[len(sym1h)-1].CloseTime)
				if h1Close.IsZero() {
					h1Close = sym1h[len(sym1h)-1].OpenTime.Add(time.Hour)
				}
				h4Close := effectiveEvalTime(sym4h[len(sym4h)-1].CloseTime)
				if h4Close.IsZero() {
					h4Close = sym4h[len(sym4h)-1].OpenTime.Add(4 * time.Hour)
				}
				expectedH4Close := simClose.UTC().Truncate(4 * time.Hour)
				if !h1Close.Before(simClose) && !h4Close.Before(expectedH4Close) {
					if slv5Excluded[sym] {
						r.RejectReasons["UNIVERSE_TOPN_EXCLUDED"]++
					} else {
						exitInfo := r.lastSLV5Exits[sym]
						if r.cfg.UnconstrainedMode {
							exitInfo = lastExitInfo{}
						}
						if snap, okSnap := BuildSymbolSnapshot(sym, simTime, cList, r.filters[sym], exitInfo, r.cfg.SpreadPct, fundingRate, r.evaluatorCfg); okSnap {
							snap.PortfolioDrawdownPct = portDD
							evalAndRecord(strategy.StrategyIDSLV5Pullback1hShort, snap, strategy.SleeveEvalInput{
								Snapshot:        snap,
								Candles1h:       sym1h,
								Candles4h:       sym4h,
								BTCRegime:       btcRegime,
								BTCRegimeValid:  btcRegimeValid,
								ListingTime:     listTime,
								HasActiveSymbol: hasActive,
								IsDailyBreached: isDailyBreached,
							})
						}
					}
				}
			}
		}

		// Evaluate Sleeve 5: 8h Long Trend Companion (SLV6)
		if is8hClose && r.evaluatorCfg.SLV6.Enabled {
			if r.evaluatorCfg.SLV6.MaxMinNotionalUSDT > 0 && r.filters[sym].MinNotional.GreaterThan(decimal.NewFromFloat(r.evaluatorCfg.SLV6.MaxMinNotionalUSDT)) {
				continue
			}
			sym8h := h8Candles[sym]
			if len(sym8h) > 0 {
				h8Close := effectiveEvalTime(sym8h[len(sym8h)-1].CloseTime)
				if h8Close.IsZero() {
					h8Close = sym8h[len(sym8h)-1].OpenTime.Add(8 * time.Hour)
				}
				if !h8Close.Before(simClose) {
					if slv6Excluded[sym] {
						r.RejectReasons["UNIVERSE_TOPN_EXCLUDED"]++
					} else {
						exitInfo := r.lastSLV6Exits[sym]
						if r.cfg.UnconstrainedMode {
							exitInfo = lastExitInfo{}
						}
						if snap, okSnap := BuildSymbolSnapshot(sym, simTime, cList, r.filters[sym], exitInfo, r.cfg.SpreadPct, fundingRate, r.evaluatorCfg); okSnap {
							snap.PortfolioDrawdownPct = portDD
							evalAndRecord(strategy.StrategyIDSLV6H8TrendLong, snap, strategy.SleeveEvalInput{
								Snapshot:        snap,
								Candles8h:       sym8h,
								BTC1dBull:       btc1dBull,
								BTC1dValid:      btc1dValid,
								BTC1dEMA50:      btc1dEMA50,
								ListingTime:     listTime,
								HasActiveSymbol: hasActive,
								IsDailyBreached: isDailyBreached,
							})
						}
					}
				}
			}
		}
	}

	if r.cfg.OnCycleStart != nil && (is2hClose || is4hClose || is8hClose || (is1hClose && r.evaluatorCfg.SLV5.Enabled)) {
		maxSlots := r.evaluatorCfg.MaxSlots
		if maxSlots <= 0 {
			maxSlots = 6
		}
		freeSlots := maxSlots - r.broker.GetActiveSlotCount()
		if freeSlots < 0 {
			freeSlots = 0
		}
		r.cfg.OnCycleStart(simClose, len(approved), freeSlots)
	}

	if len(approved) > 0 {
		sort.Slice(approved, func(i, j int) bool {
			return strategy.CompareDuoCandidates(approved[i].cand, approved[j].cand) < 0
		})

		activeSlots := r.broker.GetActiveSlotCount()
		activeLongSlots := r.broker.GetActiveSideSlotCount(model.SideLong)
		activeShortSlots := r.broker.GetActiveSideSlotCount(model.SideShort)
		activeStandbySlots := r.broker.GetActiveSlotCountByFilter(strategy.IsSLV5Strategy)
		activeBaseSlots := r.broker.GetActiveSlotCountByFilter(func(id string) bool { return !strategy.IsSLV5Strategy(id) })
		totEq := r.broker.GetSizingEquityUSDT()
		if !r.cfg.EquityModeCompounding && r.broker.Cfg.InitialEquityUSDT.GreaterThan(decimal.Zero) && totEq.GreaterThan(r.broker.Cfg.InitialEquityUSDT) {
			totEq = r.broker.Cfg.InitialEquityUSDT
		}
		availBal := r.broker.GetAvailableBalanceUSDT()
		if r.cfg.UnconstrainedMode {
			activeSlots = 0
			activeLongSlots = 0
			activeShortSlots = 0
			activeStandbySlots = 0
			activeBaseSlots = 0
			availBal = decimal.NewFromFloat(1_000_000.0)
		}

		var eqF float64
		if r.cfg.OnCandidateEvent != nil {
			eqF, _ = totEq.Float64()
		}
		unconstrainedBal := decimal.NewFromFloat(1_000_000.0)

		acceptedInCycle := 0
		baseAcceptedInCycle := false

		for _, item := range approved {
			slvTag := sleeveDetailTag(item.cand.StrategyID)
			isReentry := strings.Contains(item.cand.SubReason, "_REENTRY_")
			r.DetailedRejectReasons["RAW_APPROVED:"+slvTag]++
			if isReentry {
				r.DetailedRejectReasons["REENTRY_RAW_APPROVED:"+slvTag]++
			}
			if !r.cfg.UnconstrainedMode {
				var curLastBase time.Time
				if strategy.IsSLV5Strategy(item.cand.StrategyID) && !baseAcceptedInCycle {
					if fillT := r.broker.GetLastBaseEntryFillTime(); fillT.After(r.lastBaseEntryTime) {
						r.lastBaseEntryTime = fillT
					}
					curLastBase = r.lastBaseEntryTime
				}
				gateIn := strategy.PortfolioGateInput{
					Now:                 simClose,
					AcceptedInCycle:     acceptedInCycle,
					BaseAcceptedInCycle: baseAcceptedInCycle,
					LastBaseEntryTime:   curLastBase,
					ActiveSlots:         activeSlots,
					ActiveLongSlots:     activeLongSlots,
					ActiveShortSlots:    activeShortSlots,
					ActiveStandbySlots:  activeStandbySlots,
					ActiveBaseSlots:     activeBaseSlots,
					HasActiveOwnSlots:   true,
					ActiveOwnSlots:      r.broker.GetActiveSlotCountByFilter(strategy.SleeveSlotFilter(item.cand.StrategyID)),
					SymbolAlreadyActive: r.broker.HasActiveOrderOrPosition(item.cand.Symbol),
				}
				if allowed, reason, subReason := strategy.EvaluatePortfolioCandidateGate(item.cand, gateIn, r.evaluatorCfg); !allowed {
					r.SignalsRejected++
					r.RejectReasons[reason]++
					r.DetailedRejectReasons[reason+":"+slvTag]++
					if r.cfg.OnCandidateEvent != nil {
						_, _, estSLDist, _, _ := strategy.EstimateDuoPreSizingSL(item.cand, item.snap, r.evaluatorCfg)
						_, shadowOK, _, shadowSub := strategy.BuildDuoOrderIntentDetailed(item.cand, item.snap, totEq, unconstrainedBal, r.evaluatorCfg)
						r.emitCandidateEventExt(simClose, item.cand, "PORTFOLIO", reason, subReason,
							estSLDist, shadowOK, shadowSub, activeSlots, activeLongSlots, activeShortSlots, activeStandbySlots, activeBaseSlots, eqF)
					}
					continue
				}
			}
			intent, okBuild, buildReason, buildSubReason := strategy.BuildDuoOrderIntentDetailed(item.cand, item.snap, totEq, availBal, r.evaluatorCfg)
			if !okBuild {
				r.SignalsRejected++
				r.RejectReasons[buildReason]++
				r.DetailedRejectReasons[buildReason+":"+slvTag+":"+buildSubReason]++
				if r.cfg.OnCandidateEvent != nil {
					_, _, estSLDist, _, _ := strategy.EstimateDuoPreSizingSL(item.cand, item.snap, r.evaluatorCfg)
					r.emitCandidateEventExt(simClose, item.cand, "SIZING", buildReason, buildSubReason,
						estSLDist, false, buildSubReason, activeSlots, activeLongSlots, activeShortSlots, activeStandbySlots, activeBaseSlots, eqF)
				}
				continue
			}

			var intentSLDist float64
			if r.cfg.OnCandidateEvent != nil {
				intentEntryF, _ := intent.LimitPrice.Float64()
				intentSLF, _ := intent.SLPrice.Float64()
				if intentEntryF > 0 && intentSLF > 0 {
					intentSLDist = math.Abs(intentEntryF-intentSLF) / intentEntryF
				}
			}

			if okSub, subErr := r.broker.SubmitLimitEntry(intent); okSub {
				if r.cfg.OnCandidateEvent != nil {
					r.emitCandidateEventExt(simClose, item.cand, "SUBMITTED", "SIGNAL_APPROVED", item.cand.SubReason,
						intentSLDist, true, "", activeSlots, activeLongSlots, activeShortSlots, activeStandbySlots, activeBaseSlots, eqF)
				}
				r.SignalsApproved++
				acceptedInCycle++
				effOrderType := strings.TrimSpace(intent.EntryOrderType)
				if effOrderType == "" {
					effOrderType = r.broker.Cfg.EntryOrderType
				}
				if r.broker.Cfg.ForceMarketEntry {
					effOrderType = "MARKET"
				}
				if strategy.IsMarketBaseEntry(intent.StrategyID, effOrderType) {
					baseAcceptedInCycle = true
				}
				r.DetailedRejectReasons["ENTRY_SUBMITTED:"+slvTag]++
				if isReentry {
					r.DetailedRejectReasons["REENTRY_SUBMITTED:"+slvTag]++
				}
				if !r.cfg.UnconstrainedMode {
					activeSlots = r.broker.GetActiveSlotCount()
					activeLongSlots = r.broker.GetActiveSideSlotCount(model.SideLong)
					activeShortSlots = r.broker.GetActiveSideSlotCount(model.SideShort)
					activeStandbySlots = r.broker.GetActiveSlotCountByFilter(strategy.IsSLV5Strategy)
					activeBaseSlots = r.broker.GetActiveSlotCountByFilter(func(id string) bool { return !strategy.IsSLV5Strategy(id) })
					if r.cfg.DeductPendingMargin {
						availBal = r.broker.GetAvailableBalanceUSDT()
					}
				}
			} else {
				r.SignalsRejected++
				r.RejectReasons["BROKER_SUBMIT_REJECTED"]++
				r.DetailedRejectReasons["BROKER_SUBMIT_REJECTED:"+slvTag]++
				subReason := ""
				if subErr != nil {
					subReason = subErr.Error()
				}
				if r.cfg.OnCandidateEvent != nil {
					r.emitCandidateEventExt(simClose, item.cand, "BROKER", "BROKER_SUBMIT_REJECTED", subReason,
						intentSLDist, true, "", activeSlots, activeLongSlots, activeShortSlots, activeStandbySlots, activeBaseSlots, eqF)
				}
			}
		}
	}

	if is8hClose {
		r.manageSLV6Positions(simClose, barIdx, closedAtSimTime, h8Candles)
	}
}

func (r *ReplayEngine) manageSLV6Positions(
	simClose time.Time,
	barIdx int64,
	closedAtSimTime map[string]bool,
	h8Candles map[string][]model.Candle,
) {
	openPos := r.broker.GetOpenPositionsByStrategy(strategy.IsSLV6Strategy)
	if len(openPos) == 0 {
		return
	}
	sort.Slice(openPos, func(i, j int) bool { return openPos[i].Symbol < openPos[j].Symbol })
	expectedOpen := simClose.UTC().Add(-8 * time.Hour)
	for _, pos := range openPos {
		if pos.OpenBarIndex >= barIdx || pos.ScheduledExitReason != "" || !closedAtSimTime[pos.Symbol] {
			continue
		}
		curSL, _ := pos.CurrentSLPrice.Float64()
		dec := strategy.EvaluateSLV6BarManagement(pos.Side, curSL, h8Candles[pos.Symbol], expectedOpen, r.evaluatorCfg.SLV6)
		switch dec.Action {
		case strategy.SLV6ActionExit:
			if r.broker.ScheduleStrategyExit(pos.Symbol, strategy.IsSLV6Strategy, dec.ExitReason, barIdx) {
				r.DetailedRejectReasons["SLV6_EXIT_SCHED:"+dec.ExitReason]++
			}
		case strategy.SLV6ActionTrailSL:
			if r.broker.UpdateMonotonicTrailingSL(pos.Symbol, strategy.IsSLV6Strategy, decimal.NewFromFloat(dec.CandidateSL), barIdx) {
				r.DetailedRejectReasons["SLV6_TRAIL_UPDATED"]++
			}
		}
	}
}

func (r *ReplayEngine) emitCandidateEvent(
	barCloseUTC time.Time,
	cand strategy.DuoCandidate,
	stage, reason, subReason string,
	activeSlots, activeLongSlots, activeShortSlots, activeStandbySlots, activeBaseSlots int,
	sizingEqUSDT float64,
) {
	r.emitCandidateEventExt(barCloseUTC, cand, stage, reason, subReason, 0, false, "",
		activeSlots, activeLongSlots, activeShortSlots, activeStandbySlots, activeBaseSlots, sizingEqUSDT)
}

func (r *ReplayEngine) emitCandidateEventExt(
	barCloseUTC time.Time,
	cand strategy.DuoCandidate,
	stage, reason, subReason string,
	estSLDistPct float64,
	shadowOK bool,
	shadowReason string,
	activeSlots, activeLongSlots, activeShortSlots, activeStandbySlots, activeBaseSlots int,
	sizingEqUSDT float64,
) {
	if r == nil || r.cfg.OnCandidateEvent == nil {
		return
	}
	r.cfg.OnCandidateEvent(CandidateEvent{
		BarCloseUTC:        barCloseUTC,
		BarOpenUTC:         cand.BarOpenUTC,
		Symbol:             cand.Symbol,
		Side:               cand.Side,
		StrategyID:         cand.StrategyID,
		Stage:              stage,
		Reason:             reason,
		SubReason:          subReason,
		Close:              cand.Close,
		ATR14:              cand.ATR14,
		ER20:               cand.ER20,
		FundingRate:        cand.FundingRate,
		Vol24hUSDT:         cand.Vol24hUSDT,
		Score:              cand.Score,
		EstSLDistPct:       estSLDistPct,
		ShadowSizingOK:     shadowOK,
		ShadowSizingReason: shadowReason,
		Candidate:          cand,
		ActiveSlots:        activeSlots,
		ActiveLongSlots:    activeLongSlots,
		ActiveShortSlots:   activeShortSlots,
		ActiveStandbySlots: activeStandbySlots,
		ActiveBaseSlots:    activeBaseSlots,
		SizingEquityUSDT:   sizingEqUSDT,
	})
}
