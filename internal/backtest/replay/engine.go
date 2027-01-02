package replay

import (
	"context"
	"errors"
	"fmt"
	"math"
	"math/rand"
	"sort"
	"strings"
	"time"

	"github.com/shopspring/decimal"
	"trml/internal/backtest/data"
	"trml/internal/backtest/simbroker"
	"trml/internal/broker/protection"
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
	SizingEquityUSDT   float64
}

// ReplayConfig configures synchronized multi-symbol D1_DUO_PURE bar-by-bar simulation.
type ReplayConfig struct {
	WarmupBars               int                                // sub-bar warmup count before recording equity / signals
	SpreadPct                float64                            // baseline spread fallback (default 0.0002)
	FundingRate              float64                            // fallback funding rate when manager absent (0.0001)
	FundingMgr               *data.FundingManager               // historical funding rate manager
	ExecCandleMap            map[string][]data.HistoricalCandle // optional 1m candles for sub-bar execution
	TickProvider             data.TickProvider                  // optional aggTrades+bookTicker provider for tick execution
	PrecomputedTimeline      []time.Time                        // optional shared timeline from BuildTimeline
	Perturb                  *CandlePerturbConfig               // optional zero-copy streaming OHLCV perturbation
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
	TickExecBars        int64 `json:"tick_exec_bars,omitempty"`
	TickFallbackBars    int64 `json:"tick_fallback_bars,omitempty"`
	DroppedBars         int64 `json:"dropped_bars,omitempty"`
}

type lastExitInfo struct {
	time   time.Time
	reason string
}

// ReplayEngine replays historical market candles, D1_DUO_PURE signals (4h Long + 2h Short), and SimBroker execution.
type ReplayEngine struct {
	cfg                 ReplayConfig
	evaluatorCfg        strategy.EvaluatorConfig
	broker              *simbroker.SimBroker
	candleMap           map[string][]data.HistoricalCandle
	filters             map[string]model.ExchangeFilter
	fundingMgr          *data.FundingManager
	lastExitsByStrategy map[string]map[string]lastExitInfo
	lastBTCRegime       strategy.BTC4hRegime
	lastBTCRegimeOK     bool
	slGuard             *strategy.StoplossGuard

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

	lastExits := make(map[string]map[string]lastExitInfo, 3)
	for _, spec := range strategy.AllSleeveSpecs() {
		lastExits[spec.ID] = make(map[string]lastExitInfo)
	}
	return &ReplayEngine{
		cfg:                   cfg,
		evaluatorCfg:          evaluatorCfg,
		broker:                broker,
		candleMap:             candleMap,
		filters:               filters,
		fundingMgr:            cfg.FundingMgr,
		lastExitsByStrategy:   lastExits,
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
	timeline := r.cfg.PrecomputedTimeline
	if len(timeline) == 0 {
		timeline = BuildTimeline(r.candleMap)
	}
	if len(timeline) == 0 {
		return fmt.Errorf("no candle data available for replay")
	}
	if eqCap := len(timeline) - r.cfg.WarmupBars + 2; eqCap > 0 {
		r.broker.EnsureEquityCapacity(eqCap)
	}

	numSyms := len(r.candleMap)
	sortedSymbols := make([]string, 0, numSyms)
	for sym := range r.candleMap {
		sortedSymbols = append(sortedSymbols, sym)
	}
	sort.Strings(sortedSymbols)

	for sym, f := range r.filters {
		r.broker.SetExchangeFilter(sym, f)
	}

	symCandles := make([][]data.HistoricalCandle, numSyms)
	symIndices := make([]int, numSyms)
	symClosed := make([]bool, numSyms)
	symLastSeenTime := make([]time.Time, numSyms)
	symLastSeenClose := make([]float64, numSyms)
	symRolling := make([][]model.Candle, numSyms)
	stepCandles := make([]data.HistoricalCandle, numSyms)
	execIndices := make(map[string]int, len(r.cfg.ExecCandleMap))

	var symPerturbRNG []*rand.Rand
	var symCanDrop []bool
	var perturbSigma, perturbDropProb float64
	if r.cfg.Perturb != nil {
		p := r.cfg.Perturb
		benchSym := p.BenchmarkSym
		if benchSym == "" {
			benchSym = r.cfg.BenchmarkSym
		}
		if p.PriceJitterBps > 0 {
			perturbSigma = p.PriceJitterBps / 10000.0
		}
		perturbDropProb = clampPerturb(p.BarDropProb, 0.0, 0.5)
		symPerturbRNG = make([]*rand.Rand, numSyms)
		symCanDrop = make([]bool, numSyms)
		for i, sym := range sortedSymbols {
			symPerturbRNG[i] = rand.New(rand.NewSource(SymbolPerturbSeed(p.Seed, sym)))
			symCanDrop[i] = perturbDropProb > 0 && sym != benchSym
		}
	}
	for i, sym := range sortedSymbols {
		symCandles[i] = r.candleMap[sym]
	}

	candleDur := r.evaluatorCfg.CandleDuration
	if candleDur <= 0 {
		candleDur = 15 * time.Minute
	}
	bufferCap := 64
	if req := int((4*time.Hour)/candleDur) + 8; req > bufferCap {
		bufferCap = req
	}
	rollingAllocCap := bufferCap * 2

	h4SubTail := 20
	if req := int((4*time.Hour)/candleDur) + 4; req > h4SubTail {
		h4SubTail = req
	}
	h2SubTail := 12
	if req := int((2*time.Hour)/candleDur) + 4; req > h2SubTail {
		h2SubTail = req
	}

	cta4hCandles := make(map[string][]model.Candle, numSyms)
	trend2hCandles := make(map[string][]model.Candle, numSyms)
	h8Candles := make(map[string][]model.Candle, numSyms)
	daily1dCandles := make(map[string][]model.Candle)
	lastClosedTradeIdx := 0
	var prevSimTime time.Time
	closedAtSimTime := make(map[string]bool, numSyms)
	rollingView := make(map[string][]model.Candle, numSyms)
	barBatch := make([]data.HistoricalCandle, 0, numSyms)
	tickMode := r.cfg.TickProvider != nil && r.broker.Cfg.TickExecutionEnabled
	hasExecSubBars := len(r.cfg.ExecCandleMap) > 0

	for barIdx, simTime := range timeline {
		select {
		case <-ctx.Done():
			return ctx.Err()
		default:
		}

		clear(symClosed)
		mainBatch := barBatch[:0]
		anyActive := r.broker.HasAnyActiveOrderOrPosition()
		needFullBatch := tickMode || hasExecSubBars

		// Step 1: Collect candles closing at simTime (streaming-perturb if configured) and settle funding.
		for i, sym := range sortedSymbols {
			candles := symCandles[i]
			idx := symIndices[i]
			if idx >= len(candles) || !candles[idx].CloseTime.Equal(simTime) {
				continue
			}
			c := candles[idx]
			if symPerturbRNG != nil {
				if symCanDrop[i] && symPerturbRNG[i].Float64() < perturbDropProb {
					symIndices[i]++
					r.Stats.DroppedBars++
					continue
				}
				if perturbSigma > 0 {
					c = PerturbCandleWithRNG(c, symPerturbRNG[i], perturbSigma)
				}
			}
			stepCandles[i] = c
			symClosed[i] = true
			symLastSeenTime[i] = c.CloseTime
			symLastSeenClose[i] = c.Close

			isSymActive := false
			if anyActive {
				isSymActive = r.broker.HasActiveOrderOrPosition(sym)
				if isSymActive && r.fundingMgr != nil {
					if rate, isSettlement := r.fundingMgr.CheckSettlement(sym, c.OpenTime, c.CloseTime); isSettlement {
						fundMark := c.Open
						if fundMark <= 0 {
							fundMark = c.Close
						}
						r.broker.ApplyFundingSettlement(sym, decimal.NewFromFloat(fundMark), decimal.NewFromFloat(rate))
					}
				}
			}
			if needFullBatch || isSymActive || len(mainBatch) == 0 {
				mainBatch = append(mainBatch, c)
			}
		}
		barBatch = mainBatch

		// Step 2: Advance broker state causally across all symbols sharing a timestamp.
		if tickMode && len(mainBatch) > 0 {
			var tickSlices map[string]data.TickSlice
			for _, mc := range mainBatch {
				if !r.broker.HasActiveOrderOrPosition(mc.Symbol) {
					continue
				}
				sl, ok := r.cfg.TickProvider.LoadWindow(mc.Symbol, mc.OpenTime.UnixMilli(), mc.CloseTime.UnixMilli())
				if ok && !sl.Empty() {
					if tickSlices == nil {
						tickSlices = make(map[string]data.TickSlice)
					}
					tickSlices[mc.Symbol] = sl
					r.Stats.TickExecBars++
					r.broker.Stats.TickExecBars++
				} else {
					r.Stats.TickFallbackBars++
					r.broker.Stats.TickFallbackBars++
				}
			}
			if len(tickSlices) > 0 {
				r.broker.ProcessCandleBatchWithTicks(mainBatch, int64(barIdx), tickSlices)
			} else {
				r.broker.ProcessCandleBatch(mainBatch, int64(barIdx))
			}
		} else if !hasExecSubBars {
			if len(mainBatch) > 0 {
				r.broker.ProcessCandleBatch(mainBatch, int64(barIdx))
			}
		} else {
			r.stepSubBarBatch(sortedSymbols, mainBatch, simTime, prevSimTime, int64(barIdx), execIndices)
		}

		// Step 3: Update amortized rolling buffers and handle delists / data-gap holds.
		for i, sym := range sortedSymbols {
			if symClosed[i] {
				rc := symRolling[i]
				if len(rc) >= rollingAllocCap {
					keep := bufferCap - 1
					copy(rc[:keep], rc[len(rc)-keep:])
					rc = rc[:keep]
				} else if cap(rc) < rollingAllocCap {
					buf := make([]model.Candle, len(rc), rollingAllocCap)
					copy(buf, rc)
					rc = buf
				}
				rc = append(rc, stepCandles[i].ToModelCandle())
				symRolling[i] = rc
				symIndices[i]++
				continue
			}
			if anyActive && r.broker.HasActiveOrderOrPosition(sym) {
				lastSym := symLastSeenTime[i]
				if !lastSym.IsZero() && simTime.Sub(lastSym) >= 2*time.Hour {
					if symIndices[i] >= len(symCandles[i]) {
						if r.broker.ForceClosePosition(sym, decimal.NewFromFloat(symLastSeenClose[i]), "DELIST_OR_DATA_END_SETTLE", simTime, int64(barIdx)) {
							r.Stats.DelistForceClosed++
						}
					} else {
						r.Stats.DataGapHoldBars++
					}
				}
			}
		}

		is2hClose := strategy.Is2HourCloseTimestamp(simTime)
		is4hClose := strategy.Is4HourCloseTimestamp(simTime)
		is8hClose := strategy.Is8HourCloseTimestamp(simTime)

		if is2hClose || is4hClose {
			clear(closedAtSimTime)
			for i, sym := range sortedSymbols {
				if symClosed[i] {
					closedAtSimTime[sym] = true
				}
				rc := symRolling[i]
				if len(rc) > bufferCap {
					rollingView[sym] = rc[len(rc)-bufferCap:]
				} else {
					rollingView[sym] = rc
				}
			}
		}

		if is2hClose && r.evaluatorCfg.SLV3.Enabled {
			for i, sym := range sortedSymbols {
				if sym == r.cfg.BenchmarkSym || !symClosed[i] {
					continue
				}
				cList := rollingView[sym]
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
			hasOpenSLV7 := len(r.broker.GetOpenPositionsByStrategy(strategy.IsSLV7Strategy)) > 0
			if r.evaluatorCfg.SLV2.Enabled || r.evaluatorCfg.SLV6.Enabled || hasOpenSLV6 || r.evaluatorCfg.SLV7.Enabled || hasOpenSLV7 {
				simClose4h := model.NormalizeCloseTimeBoundary(simTime).UTC()
				isDayClose := simClose4h.Hour() == 0 && simClose4h.Minute() == 0
				needAltH8 := is8hClose && (r.evaluatorCfg.SLV6.Enabled || hasOpenSLV6 || r.evaluatorCfg.SLV7.Enabled || hasOpenSLV7)
				needBTCH8 := is8hClose && (r.evaluatorCfg.SLV7.Enabled || hasOpenSLV7)
				for i, sym := range sortedSymbols {
					if !symClosed[i] {
						continue
					}
					cList := rollingView[sym]
					if len(cList) == 0 {
						continue
					}
					startIdx := max(0, len(cList)-h4SubTail)
					cta4hCandles[sym] = strategy.MergeCompleted4HourlyCandle(
						cta4hCandles[sym], cList[startIdx:], candleDur, strategy.SLV2HistoryCap,
					)
					if (needAltH8 && sym != r.cfg.BenchmarkSym) || (needBTCH8 && sym == r.cfg.BenchmarkSym) {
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
			if is2hClose || is4hClose {
				r.evaluateDuoAtBarClose(
					simTime, int64(barIdx), is2hClose, is4hClose, is8hClose, sortedSymbols, closedAtSimTime,
					rollingView, trend2hCandles, cta4hCandles, h8Candles, daily1dCandles,
				)
			}
		}

		prevSimTime = simTime
	}

	lastTime := timeline[len(timeline)-1]
	lastBarIdx := int64(len(timeline) - 1)
	for i, sym := range sortedSymbols {
		if !r.broker.HasActiveOrderOrPosition(sym) {
			continue
		}
		if symIndices[i] < len(symCandles[i]) {
			continue
		}
		lastSymTime := symLastSeenTime[i]
		if !lastSymTime.IsZero() && lastTime.Sub(lastSymTime) >= 2*time.Hour {
			if r.broker.ForceClosePosition(sym, decimal.NewFromFloat(symLastSeenClose[i]), "DELIST_OR_DATA_END_SETTLE", lastTime, lastBarIdx) {
				r.Stats.DelistForceClosed++
			}
		}
	}
	if r.cfg.SettleOpenPositionsAtEnd {
		settledAny := false
		for i, sym := range sortedSymbols {
			if !r.broker.HasActiveOrderOrPosition(sym) {
				continue
			}
			if r.broker.ForceClosePosition(sym, decimal.NewFromFloat(symLastSeenClose[i]), "WINDOW_END_SETTLE", lastTime, lastBarIdx) {
				settledAny = true
			}
		}
		if settledAny {
			r.broker.RecordTimelineEquity(lastTime)
		}
	}
	return nil
}

func (r *ReplayEngine) stepSubBarBatch(
	sortedSymbols []string,
	mainBatch []data.HistoricalCandle,
	simTime, prevSimTime time.Time,
	barIndex int64,
	execIndices map[string]int,
) {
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
				ms := model.NormalizeCloseTimeBoundary(sc.CloseTime).UnixMilli()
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
		return
	}
	for _, fc := range fallbackBatch {
		ms := model.NormalizeCloseTimeBoundary(fc.CloseTime).UnixMilli()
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
		if spec, ok := strategy.LookupSleeveSpec(tr.StrategyID); ok {
			if r.lastExitsByStrategy[spec.ID] == nil {
				r.lastExitsByStrategy[spec.ID] = make(map[string]lastExitInfo)
			}
			r.lastExitsByStrategy[spec.ID][tr.Symbol] = info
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
		barClose := model.NormalizeCloseTimeBoundary(bars[len(bars)-1].CloseTime)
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
	is2hClose, is4hClose, is8hClose bool,
	sortedSymbols []string,
	closedAtSimTime map[string]bool,
	rollingCandles map[string][]model.Candle,
	trend2hCandles map[string][]model.Candle,
	cta4hCandles map[string][]model.Candle,
	h8Candles map[string][]model.Candle,
	daily1dCandles map[string][]model.Candle,
) {
	simClose := model.NormalizeCloseTimeBoundary(simTime)
	isDailyBreached := r.broker.IsCircuitBreakerTripped()
	if !r.cfg.UnconstrainedMode && r.slGuard != nil {
		if paused, _ := r.slGuard.IsPaused(simClose); paused {
			isDailyBreached = true
		}
	}
	portDD := r.broker.GetDrawdownFromPeakPct()

	if is4hClose && r.evaluatorCfg.SLV2.Enabled {
		btcBars := cta4hCandles[r.cfg.BenchmarkSym]
		if len(btcBars) > 0 {
			h4Close := model.NormalizeCloseTimeBoundary(btcBars[len(btcBars)-1].CloseTime)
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

	var btc8hBars []model.Candle
	var btc8hByOpen map[int64]model.Candle
	if is8hClose && (r.evaluatorCfg.SLV7.Enabled || len(r.broker.GetOpenPositionsByStrategy(strategy.IsSLV7Strategy)) > 0) {
		btc8hBars = h8Candles[r.cfg.BenchmarkSym]
		if len(btc8hBars) > 0 {
			btc8hByOpen = strategy.IndexCandlesByOpen(btc8hBars)
		}
	}

	specs := strategy.AllSleeveSpecs()
	sleeveCandles := func(spec strategy.SleeveSpec) (barsBySym map[string][]model.Candle, barsPerDay int, triggered bool) {
		switch spec.TriggerDuration {
		case 2 * time.Hour:
			return trend2hCandles, 12, is2hClose
		case 4 * time.Hour:
			return cta4hCandles, 6, is4hClose
		case 8 * time.Hour:
			return h8Candles, 3, is8hClose
		default:
			return nil, 0, false
		}
	}
	excludedBySleeve := make(map[string]map[string]bool, len(specs))
	maxMinNotionalBySpec := make([]decimal.Decimal, len(specs))
	for si, spec := range specs {
		sc := spec.Config(r.evaluatorCfg)
		if sc.MaxMinNotionalUSDT > 0 {
			maxMinNotionalBySpec[si] = decimal.NewFromFloat(sc.MaxMinNotionalUSDT)
		}
		barsBySym, barsPerDay, triggered := sleeveCandles(spec)
		if triggered && sc.Enabled && sc.TopN > 0 && barsBySym != nil {
			excludedBySleeve[spec.ID] = r.selectTopNExcludedSymbols(sortedSymbols, closedAtSimTime, barsBySym, simClose, barsPerDay, sc)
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
		r.emitCandidateEvent(simClose, cand, "STRATEGY", cand.Reason, cand.SubReason, 0, 0, 0, 0)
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
			if rate, ok := r.fundingMgr.GetFundingRateStrict(sym, simTime, 24*time.Hour); ok {
				fundingRate = rate
			} else {
				fundingRate = math.NaN()
			}
		}
		hasActive := r.broker.HasActiveOrderOrPosition(sym)
		if r.cfg.UnconstrainedMode {
			hasActive = false
			isDailyBreached = false
		}
		listTime := r.symbolListingTime(sym)

		for si, spec := range specs {
			sc := spec.Config(r.evaluatorCfg)
			barsBySym, _, triggered := sleeveCandles(spec)
			if !triggered || !sc.Enabled || barsBySym == nil {
				continue
			}
			if sc.MaxMinNotionalUSDT > 0 && r.filters[sym].MinNotional.GreaterThan(maxMinNotionalBySpec[si]) {
				continue
			}
			symBars := barsBySym[sym]
			if len(symBars) == 0 {
				continue
			}
			barClose := model.NormalizeCloseTimeBoundary(symBars[len(symBars)-1].CloseTime)
			if barClose.IsZero() {
				barClose = symBars[len(symBars)-1].OpenTime.Add(spec.TriggerDuration)
			}
			if barClose.Before(simClose) {
				continue
			}
			if excludedBySleeve[spec.ID][sym] {
				r.RejectReasons["UNIVERSE_TOPN_EXCLUDED"]++
				continue
			}
			var exitInfo lastExitInfo
			if !r.cfg.UnconstrainedMode {
				exitInfo = r.lastExitsByStrategy[spec.ID][sym]
			}
			snap, okSnap := BuildSymbolSnapshot(sym, simTime, cList, r.filters[sym], exitInfo, r.cfg.SpreadPct, fundingRate, r.evaluatorCfg)
			if !okSnap {
				continue
			}
			snap.PortfolioDrawdownPct = portDD
			in := strategy.SleeveEvalInput{
				Snapshot:        snap,
				BTC8hCandles:    btc8hBars,
				BTC8hByOpen:     btc8hByOpen,
				BTCRegime:       btcRegime,
				BTCRegimeValid:  btcRegimeValid,
				BTC1dBull:       btc1dBull,
				BTC1dValid:      btc1dValid,
				BTC1dEMA50:      btc1dEMA50,
				ListingTime:     listTime,
				HasActiveSymbol: hasActive,
				IsDailyBreached: isDailyBreached,
			}
			switch spec.TriggerDuration {
			case 2 * time.Hour:
				in.Candles2h = symBars
			case 4 * time.Hour:
				in.Candles4h = symBars
			case 8 * time.Hour:
				in.Candles8h = symBars
			}
			evalAndRecord(spec.ID, snap, in)
		}
	}

	if r.cfg.OnCycleStart != nil && (is2hClose || is4hClose || is8hClose) {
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
		totEq := r.broker.GetSizingEquityUSDT()
		if !r.cfg.EquityModeCompounding && r.broker.Cfg.InitialEquityUSDT.GreaterThan(decimal.Zero) && totEq.GreaterThan(r.broker.Cfg.InitialEquityUSDT) {
			totEq = r.broker.Cfg.InitialEquityUSDT
		}
		availBal := r.broker.GetAvailableBalanceUSDT()
		if r.cfg.UnconstrainedMode {
			activeSlots = 0
			activeLongSlots = 0
			activeShortSlots = 0
			availBal = decimal.NewFromFloat(1_000_000.0)
		}

		var eqF float64
		if r.cfg.OnCandidateEvent != nil {
			eqF, _ = totEq.Float64()
		}
		unconstrainedBal := decimal.NewFromFloat(1_000_000.0)

		acceptedInCycle := 0

		for _, item := range approved {
			slvTag := sleeveDetailTag(item.cand.StrategyID)
			isReentry := strings.Contains(item.cand.SubReason, "_REENTRY_")
			r.DetailedRejectReasons["RAW_APPROVED:"+slvTag]++
			if isReentry {
				r.DetailedRejectReasons["REENTRY_RAW_APPROVED:"+slvTag]++
			}
			if !r.cfg.UnconstrainedMode {
				gateIn := strategy.PortfolioGateInput{
					Now:                 simClose,
					AcceptedInCycle:     acceptedInCycle,
					ActiveSlots:         activeSlots,
					ActiveLongSlots:     activeLongSlots,
					ActiveShortSlots:    activeShortSlots,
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
							estSLDist, shadowOK, shadowSub, activeSlots, activeLongSlots, activeShortSlots, eqF)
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
						estSLDist, false, buildSubReason, activeSlots, activeLongSlots, activeShortSlots, eqF)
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
						intentSLDist, true, "", activeSlots, activeLongSlots, activeShortSlots, eqF)
				}
				r.SignalsApproved++
				acceptedInCycle++
				r.DetailedRejectReasons["ENTRY_SUBMITTED:"+slvTag]++
				if isReentry {
					r.DetailedRejectReasons["REENTRY_SUBMITTED:"+slvTag]++
				}
				if !r.cfg.UnconstrainedMode {
					activeSlots = r.broker.GetActiveSlotCount()
					activeLongSlots = r.broker.GetActiveSideSlotCount(model.SideLong)
					activeShortSlots = r.broker.GetActiveSideSlotCount(model.SideShort)
					if r.cfg.DeductPendingMargin {
						availBal = r.broker.GetAvailableBalanceUSDT()
					}
				}
			} else {
				r.SignalsRejected++
				rejCode := "BROKER_SUBMIT_REJECTED"
				subReason := ""
				var capErr *protection.EntryHardCapError
				if errors.As(subErr, &capErr) {
					rejCode = capErr.Code
					subReason = capErr.Detail
				} else if subErr != nil {
					subReason = subErr.Error()
				}
				r.RejectReasons[rejCode]++
				r.DetailedRejectReasons[rejCode+":"+slvTag]++
				if r.cfg.OnCandidateEvent != nil {
					r.emitCandidateEventExt(simClose, item.cand, "BROKER", rejCode, subReason,
						intentSLDist, true, "", activeSlots, activeLongSlots, activeShortSlots, eqF)
				}
			}
		}
	}

	if is8hClose {
		r.manageSLV6Positions(simClose, barIdx, closedAtSimTime, h8Candles)
		r.manageSLV7Positions(simClose, barIdx, closedAtSimTime, h8Candles, btc8hBars, btc8hByOpen)
	}
}

func (r *ReplayEngine) manageSLV7Positions(
	simClose time.Time,
	barIdx int64,
	closedAtSimTime map[string]bool,
	h8Candles map[string][]model.Candle,
	btc8hBars []model.Candle,
	btc8hByOpen map[int64]model.Candle,
) {
	openPos := r.broker.GetOpenPositionsByStrategy(strategy.IsSLV7Strategy)
	if len(openPos) == 0 || len(btc8hBars) == 0 {
		return
	}
	sort.Slice(openPos, func(i, j int) bool { return openPos[i].Symbol < openPos[j].Symbol })
	expectedOpen := simClose.UTC().Add(-8 * time.Hour)
	for _, pos := range openPos {
		if pos.OpenBarIndex >= barIdx || pos.ScheduledExitReason != "" || !closedAtSimTime[pos.Symbol] {
			continue
		}
		curSL, _ := pos.CurrentSLPrice.Float64()
		dec := strategy.EvaluateSLV7BarManagement(pos.Side, curSL, h8Candles[pos.Symbol], btc8hBars, btc8hByOpen, expectedOpen, r.evaluatorCfg.SLV7)
		switch dec.Action {
		case strategy.SLV7ActionExit:
			if r.broker.ScheduleStrategyExit(pos.Symbol, strategy.IsSLV7Strategy, dec.ExitReason, barIdx) {
				r.DetailedRejectReasons["SLV7_EXIT_SCHED:"+dec.ExitReason]++
			}
		case strategy.SLV7ActionTrailSL:
			if r.broker.UpdateMonotonicTrailingSL(pos.Symbol, strategy.IsSLV7Strategy, decimal.NewFromFloat(dec.CandidateSL), barIdx) {
				r.DetailedRejectReasons["SLV7_TRAIL_UPDATED"]++
			}
		}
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
	activeSlots, activeLongSlots, activeShortSlots int,
	sizingEqUSDT float64,
) {
	r.emitCandidateEventExt(barCloseUTC, cand, stage, reason, subReason, 0, false, "",
		activeSlots, activeLongSlots, activeShortSlots, sizingEqUSDT)
}

func (r *ReplayEngine) emitCandidateEventExt(
	barCloseUTC time.Time,
	cand strategy.DuoCandidate,
	stage, reason, subReason string,
	estSLDistPct float64,
	shadowOK bool,
	shadowReason string,
	activeSlots, activeLongSlots, activeShortSlots int,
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
		SizingEquityUSDT:   sizingEqUSDT,
	})
}
