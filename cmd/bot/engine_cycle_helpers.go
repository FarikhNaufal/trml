package main

import (
	"context"
	"fmt"
	"log/slog"
	"math"
	"slices"
	"strings"
	"time"

	"github.com/shopspring/decimal"
	"trml/internal/broker"
	"trml/internal/exchange"
	"trml/internal/model"
	"trml/internal/scanner"
	"trml/internal/storage"
	"trml/internal/strategy"
)

type duoCycleBarData struct {
	data1h                map[string][]model.Candle
	data2h                map[string][]model.Candle
	data4h                map[string][]model.Candle
	data8h                map[string][]model.Candle
	pendingSLV6ManageSyms []string
	btcRegime             strategy.BTC4hRegime
	btcRegimeValid        bool
	btc1dBull             bool
	btc1dValid            bool
	btc1dEMA50            float64
	okStandbyEval         bool
	slv5EvaluatedCount    int
	slv5GateLabel         string
	slv4SettledMap        map[string]exchange.SettledFundingRate
	useSettledSLV4        bool
}

type strategyPositionManager interface {
	ClosePositionByStrategy(symbol, strategyID, reason string, fallbackPrice decimal.Decimal, now time.Time) bool
	UpdateStrategyTrailingSL(symbol, strategyID string, candSL, currentPrice decimal.Decimal) bool
}

type duoQuoteWindow struct {
	bookMap          map[string]model.BookQuote
	premMap          map[string]exchange.PremiumIndexQuote
	bookFetchedAt    time.Time
	fundingFetchedAt time.Time
}

func (e *BotEngine) collectDuoCycleInputs(
	ctx context.Context,
	barEndUTC, now time.Time,
	scanRes scanner.UniverseScanResult,
	is1hClose, is2hClose, is4hClose bool,
	fetchKlinesFn func(symbol, interval string, limit int) []model.Candle,
) duoCycleBarData {
	e.barMu.Lock()
	if e.candles1h == nil {
		e.candles1h = make(map[string][]model.Candle)
	}
	if e.candles2h == nil {
		e.candles2h = make(map[string][]model.Candle)
	}
	if e.candles4h == nil {
		e.candles4h = make(map[string][]model.Candle)
	}
	if e.candles8h == nil {
		e.candles8h = make(map[string][]model.Candle)
	}
	if e.candles1d == nil {
		e.candles1d = make(map[string][]model.Candle)
	}
	e.barMu.Unlock()

	var out duoCycleBarData
	latest8hEnd := barEndUTC.UTC().Truncate(8 * time.Hour)
	pendingOpenSLV6 := e.pendingOpenSLV6Symbols(barEndUTC)
	if len(pendingOpenSLV6) > 0 && !latest8hEnd.IsZero() {
		baseCtx := ctx
		if e.rootCtx != nil {
			baseCtx = e.rootCtx
		}
		if baseCtx == nil {
			baseCtx = context.Background()
		}
		openCtx, openCancel := context.WithTimeout(baseCtx, 15*time.Second)
		out.data8h = e.fetchAndMergeBarHistory(openCtx, pendingOpenSLV6, "8h", 8*time.Hour, latest8hEnd, strategy.SLV6HistoryCap, e.candles8h, fetchKlinesFn)
		openCancel()
		out.pendingSLV6ManageSyms = pendingOpenSLV6
	}
	if is2hClose && e.evaluatorCfg.SLV3.Enabled && len(scanRes.SLV3Symbols) > 0 {
		out.data2h = e.fetchAndMergeBarHistory(ctx, scanRes.SLV3Symbols, "2h", 2*time.Hour, barEndUTC, strategy.SLV3HistoryCap, e.candles2h, fetchKlinesFn)
	}
	if is4hClose && (e.evaluatorCfg.SLV2.Enabled || e.evaluatorCfg.SLV4.Enabled || e.evaluatorCfg.SLV5.Enabled) {
		seen4h := make(map[string]bool, 1+len(scanRes.SLV2Symbols)+len(scanRes.SLV4Symbols)+len(scanRes.SLV5Symbols))
		targets4h := make([]string, 0, 1+len(scanRes.SLV2Symbols)+len(scanRes.SLV4Symbols)+len(scanRes.SLV5Symbols))
		add4h := func(s string) {
			if s == "" || seen4h[s] {
				return
			}
			seen4h[s] = true
			targets4h = append(targets4h, s)
		}
		add4h(BenchmarkSymbol)
		if e.evaluatorCfg.SLV2.Enabled {
			for _, s := range scanRes.SLV2Symbols {
				add4h(s)
			}
		}
		if e.evaluatorCfg.SLV4.Enabled {
			for _, s := range scanRes.SLV4Symbols {
				add4h(s)
			}
		}
		if e.evaluatorCfg.SLV5.Enabled {
			for _, s := range scanRes.SLV5Symbols {
				add4h(s)
			}
		}
		out.data4h = e.fetchAndMergeBarHistory(ctx, targets4h, "4h", 4*time.Hour, barEndUTC, strategy.SLV2HistoryCap, e.candles4h, fetchKlinesFn)
	}
	lastBaseAt := e.syncAndGetLastBaseEntryTime()
	activeBaseSlotsAtStart := e.broker.GetActiveSlotCount()
	if counter, okC := e.broker.(sleeveSlotCounter); okC {
		activeBaseSlotsAtStart = counter.GetActiveSlotCountByFilter(func(id string) bool { return !strategy.IsSLV5Strategy(id) })
	}
	okStandbyEval, standbyGateReason := strategy.CanEvaluateStandbySleeve(e.evaluatorCfg.SLV5, activeBaseSlotsAtStart, lastBaseAt, now)
	out.okStandbyEval = okStandbyEval
	if is1hClose && okStandbyEval && e.evaluatorCfg.SLV5.Enabled {
		out.slv5EvaluatedCount = len(scanRes.SLV5Symbols)
	}
	out.slv5GateLabel = "OPEN"
	if !okStandbyEval {
		out.slv5GateLabel = standbyGateReason
	}
	if is1hClose && okStandbyEval && len(scanRes.SLV5Symbols) > 0 {
		out.data1h = e.fetchAndMergeBarHistory(ctx, scanRes.SLV5Symbols, "1h", time.Hour, barEndUTC, strategy.SLV5HistoryCap, e.candles1h, fetchKlinesFn)
		if !is4hClose {
			// Reuse cached 4h candles for SLV5 on odd UTC hours; hydrate cold/newly-promoted symbols + BTC on boot cleanly.
			latest4hEnd := barEndUTC.UTC().Truncate(4 * time.Hour)
			expected4hOpen := latest4hEnd.Add(-4 * time.Hour)
			var missing4h []string
			seenMiss4h := make(map[string]bool, len(scanRes.SLV5Symbols)+1)
			addMissing4h := func(sym string) {
				if sym == "" || seenMiss4h[sym] {
					return
				}
				seenMiss4h[sym] = true
				missing4h = append(missing4h, sym)
			}
			e.statesMu.RLock()
			curBTCRegimeValid := e.lastBTCRegimeValid
			curBTCRegimeBarOpen := e.lastBTCRegimeBarOpen
			e.statesMu.RUnlock()
			e.barMu.Lock()
			btcCached := e.candles4h[BenchmarkSymbol]
			if !curBTCRegimeValid || !curBTCRegimeBarOpen.Equal(expected4hOpen) || len(btcCached) == 0 || !btcCached[len(btcCached)-1].OpenTime.Equal(expected4hOpen) {
				addMissing4h(BenchmarkSymbol)
			}
			for _, s := range scanRes.SLV5Symbols {
				bars := e.candles4h[s]
				if len(bars) < 60 || bars[len(bars)-1].OpenTime.Before(expected4hOpen) {
					addMissing4h(s)
				}
			}
			e.barMu.Unlock()
			if len(missing4h) > 0 {
				_ = e.fetchAndMergeBarHistory(ctx, missing4h, "4h", 4*time.Hour, latest4hEnd, strategy.SLV2HistoryCap, e.candles4h, fetchKlinesFn)
			}
			e.barMu.Lock()
			out.data4h = make(map[string][]model.Candle, len(scanRes.SLV5Symbols)+1)
			if btcBars := e.candles4h[BenchmarkSymbol]; len(btcBars) > 0 {
				out.data4h[BenchmarkSymbol] = slices.Clone(btcBars)
			}
			for _, s := range scanRes.SLV5Symbols {
				if bars := e.candles4h[s]; len(bars) > 0 {
					out.data4h[s] = slices.Clone(bars)
				}
			}
			e.barMu.Unlock()
		}
	}
	e.pruneBarHistoryMaps(scanRes.SLV3Symbols, scanRes.SLV2Symbols, scanRes.SLV4Symbols, scanRes.SLV5Symbols, scanRes.SLV6Symbols)

	is8hClose := strategy.Is8HourCloseTimestamp(barEndUTC)
	openSLV6Syms := e.openSLV6Symbols()
	if is8hClose && (e.evaluatorCfg.SLV6.Enabled || len(openSLV6Syms) > 0) {
		expected8hOpen := barEndUTC.Add(-8 * time.Hour)
		seen8h := make(map[string]bool, len(scanRes.SLV6Symbols)+len(openSLV6Syms))
		targets8h := make([]string, 0, len(scanRes.SLV6Symbols)+len(openSLV6Syms))
		add8h := func(s string) {
			if s == "" || s == BenchmarkSymbol || seen8h[s] {
				return
			}
			if bars := out.data8h[s]; len(bars) > 0 && bars[len(bars)-1].OpenTime.Equal(expected8hOpen) {
				seen8h[s] = true
				return
			}
			seen8h[s] = true
			targets8h = append(targets8h, s)
		}
		if e.evaluatorCfg.SLV6.Enabled {
			for _, s := range scanRes.SLV6Symbols {
				add8h(s)
			}
		}
		for _, s := range openSLV6Syms {
			add8h(s)
		}
		if len(targets8h) > 0 {
			more8h := e.fetchAndMergeBarHistory(ctx, targets8h, "8h", 8*time.Hour, barEndUTC, strategy.SLV6HistoryCap, e.candles8h, fetchKlinesFn)
			if out.data8h == nil {
				out.data8h = more8h
			} else {
				for sym, bars := range more8h {
					out.data8h[sym] = bars
				}
			}
		}
	}

	if is8hClose && e.evaluatorCfg.SLV6.Enabled {
		expectedDayEnd := barEndUTC.UTC().Truncate(24 * time.Hour)
		expectedDayOpen := expectedDayEnd.Add(-24 * time.Hour)
		e.barMu.Lock()
		btc1dCached := slices.Clone(e.candles1d[BenchmarkSymbol])
		e.barMu.Unlock()
		need1dFetch := len(btc1dCached) < strategy.SLV6BTC1dHistoryCap || btc1dCached[len(btc1dCached)-1].OpenTime.Before(expectedDayOpen)
		if need1dFetch {
			fetched1d := e.fetchAndMergeBarHistory(ctx, []string{BenchmarkSymbol}, "1d", 24*time.Hour, expectedDayEnd, strategy.SLV6BTC1dHistoryCap, e.candles1d, fetchKlinesFn)
			if bars := fetched1d[BenchmarkSymbol]; len(bars) > 0 {
				btc1dCached = bars
			}
		}
		bull1d, valid1d, ema50_1d := e.updateBTC1dTrendState(btc1dCached, barEndUTC)
		out.btc1dBull = bull1d
		out.btc1dValid = valid1d
		out.btc1dEMA50 = ema50_1d
		if !valid1d {
			slog.Warn("duo cycle: BTC 1d trend unavailable/stale; blocking SLV6 entries")
		}
	}

	e.statesMu.RLock()
	btcRegime, btcRegimeValid := e.lastBTCRegime, e.lastBTCRegimeValid
	btcRegimeBarOpen := e.lastBTCRegimeBarOpen
	e.statesMu.RUnlock()
	expectedBTC4hOpen := barEndUTC.UTC().Truncate(4 * time.Hour).Add(-4 * time.Hour)
	if btcRegimeValid && !btcRegimeBarOpen.IsZero() && !btcRegimeBarOpen.Equal(expectedBTC4hOpen) {
		btcRegimeValid = false
	}
	if (is4hClose || (!btcRegimeValid && okStandbyEval && e.evaluatorCfg.SLV5.Enabled)) && (e.evaluatorCfg.SLV2.Enabled || e.evaluatorCfg.SLV4.Enabled || e.evaluatorCfg.SLV5.Enabled) {
		btcBars := out.data4h[BenchmarkSymbol]
		if len(btcBars) > 0 && btcBars[len(btcBars)-1].OpenTime.Equal(expectedBTC4hOpen) {
			btcRegime, btcRegimeValid = e.updateBTC4hRegimeState(btcBars)
		} else {
			btcRegimeValid = false
		}
		if !btcRegimeValid {
			slog.Warn("duo cycle: BTC 4h regime classification invalid/stale; blocking regime-dependent entries and preserving telemetry")
		}
	}
	out.btcRegime = btcRegime
	out.btcRegimeValid = btcRegimeValid

	if is4hClose && e.evaluatorCfg.SLV4.Enabled && len(scanRes.SLV4Symbols) > 0 {
		out.slv4SettledMap, out.useSettledSLV4 = e.fetchSLV4SettledFunding(ctx, scanRes.SLV4Symbols, barEndUTC)
	}
	return out
}

func (e *BotEngine) refreshDuoQuotes(
	ctx context.Context,
	filters map[string]model.ExchangeFilter,
	volMap map[string]float64,
	qw *duoQuoteWindow,
	refreshQuotesOpt ...quoteRefreshFunc,
) {
	if len(refreshQuotesOpt) == 0 || refreshQuotesOpt[0] == nil {
		return
	}
	freshBooks, freshPrems, bfAt, ffAt := refreshQuotesOpt[0](ctx)
	if len(freshBooks) > 0 {
		qw.bookMap = freshBooks
		if !bfAt.IsZero() {
			qw.bookFetchedAt = bfAt
		}
	}
	if len(freshPrems) > 0 {
		qw.premMap = freshPrems
		if !ffAt.IsZero() {
			qw.fundingFetchedAt = ffAt
		}
	}
	e.applyUniverseScan(filters, volMap, qw.bookMap, qw.premMap, qw.bookFetchedAt)
}

func (e *BotEngine) buildDuoSymbolSnapshot(
	sym string,
	evalNow time.Time,
	portDD float64,
	filters map[string]model.ExchangeFilter,
	qw duoQuoteWindow,
	cooldownMap map[string]storage.RecentExitRecord,
) model.MarketSnapshot {
	bq, hasBook := qw.bookMap[sym]
	pq, hasPrem := qw.premMap[sym]
	snap := model.MarketSnapshot{
		Symbol:               sym,
		Filter:               filters[sym],
		Now:                  evalNow,
		BestBid:              bq.BestBid,
		BestAsk:              bq.BestAsk,
		MarkPrice:            pq.MarkPrice,
		FundingRate:          pq.LastFundingRate,
		FundingIntervalHours: e.getFundingIntervalHours(sym),
		PortfolioDrawdownPct: portDD,
	}
	if hasBook && bq.BestBid > 0 && bq.BestAsk > bq.BestBid {
		snap.BookUpdatedAt = qw.bookFetchedAt
	}
	if hasPrem && pq.MarkPrice > 0 {
		snap.MarkPriceUpdatedAt = qw.fundingFetchedAt
		snap.FundingUpdatedAt = qw.fundingFetchedAt
	} else if snap.BestBid > 0 && snap.BestAsk > snap.BestBid {
		snap.MarkPrice = (snap.BestBid + snap.BestAsk) / 2.0
		snap.MarkPriceUpdatedAt = qw.bookFetchedAt
	}
	e.cooldownMu.RLock()
	if exitRec, okC := cooldownMap[sym]; okC {
		snap.LastExitTime = exitRec.ClosedAt
		snap.LastExitReason = exitRec.ExitReason
	}
	e.cooldownMu.RUnlock()
	return snap
}

func (e *BotEngine) evaluateDuoCandidatesSnapshot(
	barEndUTC time.Time,
	is1hClose, is2hClose, is4hClose bool,
	filters map[string]model.ExchangeFilter,
	scanRes scanner.UniverseScanResult,
	inputs duoCycleBarData,
	qw duoQuoteWindow,
) (approved, rejected []duoAuditRecord, sizingEquity, availBal decimal.Decimal) {
	evalNow := e.exchangeNow()
	accountStale := e.cfg != nil && !e.cfg.DryRun && e.liveBroker != nil && e.liveBroker.IsAccountStale(time.Now().UTC())
	totEq := e.broker.GetEffectiveTotalEquityUSDT()
	availBal = e.broker.GetAvailableBalanceUSDT()
	portDD := e.broker.GetDrawdownFromPeakPct()
	sizingEquity = totEq
	if e.cfg != nil && !e.cfg.EquityModeCompounding && e.cfg.InitialEquity.GreaterThan(decimal.Zero) {
		sizingEquity = decimal.Min(e.cfg.InitialEquity, totEq)
	}
	maxDailyDD := e.evaluatorCfg.MaxDailyDrawdownPct
	if e.cfg != nil && e.cfg.MaxDailyDrawdown < 0 {
		maxDailyDD = e.cfg.MaxDailyDrawdown
	}
	isDailyBreached := e.broker.IsCircuitBreakerTripped() || (e.broker.GetDailyTotalDrawdownPct() <= maxDailyDD)
	if !isDailyBreached && e.slGuard != nil {
		if paused, _ := e.slGuard.IsPaused(evalNow); paused {
			isDailyBreached = true
		}
	}

	bar1hOpen := barEndUTC.Add(-1 * time.Hour)
	bar2hOpen := barEndUTC.Add(-2 * time.Hour)
	bar4hOpen := barEndUTC.Add(-4 * time.Hour)
	bar8hOpen := barEndUTC.Add(-8 * time.Hour)
	is8hClose := strategy.Is8HourCloseTimestamp(barEndUTC)
	expectedBTC4hOpen := barEndUTC.UTC().Truncate(4 * time.Hour).Add(-4 * time.Hour)

	appendResult := func(sym string, snap model.MarketSnapshot, cand strategy.DuoCandidate) {
		rec := duoAuditRecord{sym: sym, snap: snap, cand: cand, decision: "REJECT", reason: cand.Reason, subReason: cand.SubReason}
		if cand.Approved {
			approved = append(approved, rec)
		} else {
			rejected = append(rejected, rec)
		}
	}

	if is2hClose && e.evaluatorCfg.SLV3.Enabled {
		for _, sym := range scanRes.SLV3Symbols {
			snap := e.buildDuoSymbolSnapshot(sym, evalNow, portDD, filters, qw, e.slv3CooldownExits)
			c2h := inputs.data2h[sym]
			var cand strategy.DuoCandidate
			switch {
			case accountStale:
				cand = staleBarCandidate(sym, model.SideShort, strategy.StrategyIDSLV3Trend2hShort, "STALE_ACCOUNT_FEED", bar2hOpen, c2h)
			case len(c2h) == 0 || !c2h[len(c2h)-1].OpenTime.Equal(bar2hOpen):
				cand = staleBarCandidate(sym, model.SideShort, strategy.StrategyIDSLV3Trend2hShort, "STALE_2H_CANDLE", bar2hOpen, c2h)
			default:
				cand = strategy.EvaluateSleeve(strategy.StrategyIDSLV3Trend2hShort, strategy.SleeveEvalInput{
					Snapshot:        snap,
					Candles2h:       c2h,
					ListingTime:     filters[sym].OnboardDate,
					HasActiveSymbol: e.broker.HasActiveOrderOrPosition(sym),
					IsDailyBreached: isDailyBreached,
				}, e.evaluatorCfg)
			}
			appendResult(sym, snap, cand)
		}
	}

	if is4hClose && e.evaluatorCfg.SLV2.Enabled {
		for _, sym := range scanRes.SLV2Symbols {
			snap := e.buildDuoSymbolSnapshot(sym, evalNow, portDD, filters, qw, e.slv2CooldownExits)
			c4h := inputs.data4h[sym]
			var cand strategy.DuoCandidate
			switch {
			case accountStale:
				cand = staleBarCandidate(sym, model.SideLong, strategy.StrategyIDSLV2CTA4hLong, "STALE_ACCOUNT_FEED", bar4hOpen, c4h)
			case len(c4h) == 0 || !c4h[len(c4h)-1].OpenTime.Equal(bar4hOpen):
				cand = staleBarCandidate(sym, model.SideLong, strategy.StrategyIDSLV2CTA4hLong, "STALE_4H_CANDLE", bar4hOpen, c4h)
			default:
				cand = strategy.EvaluateSleeve(strategy.StrategyIDSLV2CTA4hLong, strategy.SleeveEvalInput{
					Snapshot:        snap,
					Candles4h:       c4h,
					BTCRegime:       inputs.btcRegime,
					BTCRegimeValid:  inputs.btcRegimeValid,
					ListingTime:     filters[sym].OnboardDate,
					HasActiveSymbol: e.broker.HasActiveOrderOrPosition(sym),
					IsDailyBreached: isDailyBreached,
				}, e.evaluatorCfg)
			}
			appendResult(sym, snap, cand)
		}
	}

	if is4hClose && e.evaluatorCfg.SLV4.Enabled {
		for _, sym := range scanRes.SLV4Symbols {
			snap := e.buildDuoSymbolSnapshot(sym, evalNow, portDD, filters, qw, e.slv4CooldownExits)
			if inputs.useSettledSLV4 {
				if sf, okSF := inputs.slv4SettledMap[sym]; okSF {
					snap.FundingRate = sf.FundingRate
					snap.FundingUpdatedAt = evalNow
					if sf.IntervalHours > 0 {
						snap.FundingIntervalHours = sf.IntervalHours
					}
				} else {
					snap.FundingRate = 0
					snap.FundingUpdatedAt = time.Time{}
				}
			}
			c4h := inputs.data4h[sym]
			var cand strategy.DuoCandidate
			switch {
			case accountStale:
				cand = staleBarCandidate(sym, model.SideLong, strategy.StrategyIDSLV4Carry4hLong, "STALE_ACCOUNT_FEED", bar4hOpen, c4h)
			case len(c4h) == 0 || !c4h[len(c4h)-1].OpenTime.Equal(bar4hOpen):
				cand = staleBarCandidate(sym, model.SideLong, strategy.StrategyIDSLV4Carry4hLong, "STALE_4H_CANDLE", bar4hOpen, c4h)
			default:
				cand = strategy.EvaluateSleeve(strategy.StrategyIDSLV4Carry4hLong, strategy.SleeveEvalInput{
					Snapshot:        snap,
					Candles4h:       c4h,
					BTCRegime:       inputs.btcRegime,
					BTCRegimeValid:  inputs.btcRegimeValid,
					ListingTime:     filters[sym].OnboardDate,
					HasActiveSymbol: e.broker.HasActiveOrderOrPosition(sym),
					IsDailyBreached: isDailyBreached,
				}, e.evaluatorCfg)
			}
			appendResult(sym, snap, cand)
		}
	}

	if is1hClose && inputs.okStandbyEval && e.evaluatorCfg.SLV5.Enabled {
		for _, sym := range scanRes.SLV5Symbols {
			snap := e.buildDuoSymbolSnapshot(sym, evalNow, portDD, filters, qw, e.slv5CooldownExits)
			c1h := inputs.data1h[sym]
			c4h := inputs.data4h[sym]
			var cand strategy.DuoCandidate
			switch {
			case accountStale:
				cand = staleBarCandidate(sym, model.SideShort, strategy.StrategyIDSLV5Pullback1hShort, "STALE_ACCOUNT_FEED", bar1hOpen, c1h)
			case len(c1h) == 0 || !c1h[len(c1h)-1].OpenTime.Equal(bar1hOpen):
				cand = staleBarCandidate(sym, model.SideShort, strategy.StrategyIDSLV5Pullback1hShort, "STALE_1H_CANDLE", bar1hOpen, c1h)
			case len(c4h) == 0 || !c4h[len(c4h)-1].OpenTime.Equal(expectedBTC4hOpen):
				cand = staleBarCandidate(sym, model.SideShort, strategy.StrategyIDSLV5Pullback1hShort, "STALE_4H_CANDLE", bar1hOpen, c1h)
			default:
				cand = strategy.EvaluateSleeve(strategy.StrategyIDSLV5Pullback1hShort, strategy.SleeveEvalInput{
					Snapshot:        snap,
					Candles1h:       c1h,
					Candles4h:       c4h,
					BTCRegime:       inputs.btcRegime,
					BTCRegimeValid:  inputs.btcRegimeValid,
					ListingTime:     filters[sym].OnboardDate,
					HasActiveSymbol: e.broker.HasActiveOrderOrPosition(sym),
					IsDailyBreached: isDailyBreached,
				}, e.evaluatorCfg)
			}
			appendResult(sym, snap, cand)
		}
	}

	if is8hClose && e.evaluatorCfg.SLV6.Enabled {
		for _, sym := range scanRes.SLV6Symbols {
			snap := e.buildDuoSymbolSnapshot(sym, evalNow, portDD, filters, qw, e.slv6CooldownExits)
			c8h := inputs.data8h[sym]
			var cand strategy.DuoCandidate
			switch {
			case accountStale:
				cand = staleBarCandidate(sym, model.SideLong, strategy.StrategyIDSLV6H8TrendLong, "STALE_ACCOUNT_FEED", bar8hOpen, c8h)
			case len(c8h) == 0 || !c8h[len(c8h)-1].OpenTime.Equal(bar8hOpen):
				cand = staleBarCandidate(sym, model.SideLong, strategy.StrategyIDSLV6H8TrendLong, "STALE_8H_CANDLE", bar8hOpen, c8h)
			default:
				cand = strategy.EvaluateSleeve(strategy.StrategyIDSLV6H8TrendLong, strategy.SleeveEvalInput{
					Snapshot:        snap,
					Candles8h:       c8h,
					BTC1dBull:       inputs.btc1dBull,
					BTC1dValid:      inputs.btc1dValid,
					BTC1dEMA50:      inputs.btc1dEMA50,
					ListingTime:     filters[sym].OnboardDate,
					HasActiveSymbol: e.broker.HasActiveOrderOrPosition(sym),
					IsDailyBreached: isDailyBreached,
				}, e.evaluatorCfg)
			}
			appendResult(sym, snap, cand)
		}
	}

	slices.SortFunc(approved, func(a, b duoAuditRecord) int {
		return strategy.CompareDuoCandidates(a.cand, b.cand)
	})
	return approved, rejected, sizingEquity, availBal
}

func (e *BotEngine) formatSLSizingDiagnostic(rec *duoAuditRecord, buildSubReason string, sizingEquity, availBal decimal.Decimal) {
	if _, _, slDistPct, maxSLPct, okEst := strategy.EstimateDuoPreSizingSL(rec.cand, rec.snap, e.evaluatorCfg); okEst {
		baseSub := rec.subReason
		if baseSub == "" {
			baseSub = "SIZING_FAILED"
		}
		rec.subReason = fmt.Sprintf("%s|SL_DIST_%.2f%%|MAX_%.2f%%|SCORE_%.2f", baseSub, slDistPct*100.0, maxSLPct*100.0, rec.cand.Score)
		if buildSubReason == "SL_DISTANCE_CAP_EXCEEDED" {
			if slDistPct > 0.10 {
				rec.subReason += "|QTY10_OK=false(OVER_10P)"
				return
			}
			shadowCfg := e.evaluatorCfg
			shadowCfg.SLV2.MaxSLDistancePct = math.Max(shadowCfg.SLV2.MaxSLDistancePct, 0.10)
			shadowCfg.SLV3.MaxSLDistancePct = math.Max(shadowCfg.SLV3.MaxSLDistancePct, 0.10)
			shadowCfg.SLV4.MaxSLDistancePct = math.Max(shadowCfg.SLV4.MaxSLDistancePct, 0.10)
			shadowCfg.SLV5.MaxSLDistancePct = math.Max(shadowCfg.SLV5.MaxSLDistancePct, 0.10)
			shadowCfg.SLV6.MaxSLDistancePct = math.Max(shadowCfg.SLV6.MaxSLDistancePct, 0.10)
			shadowIntent, ok10, _, sub10 := strategy.BuildDuoOrderIntentDetailed(rec.cand, rec.snap, sizingEquity, availBal, shadowCfg)
			if ok10 {
				rec.subReason += fmt.Sprintf("|QTY10_OK=true|QTY10=%s", shadowIntent.Qty.String())
			} else {
				if sub10 == "" {
					sub10 = "SIZING_FAILED"
				}
				rec.subReason += fmt.Sprintf("|QTY10_OK=false(%s)", sub10)
			}
		}
	}
}

func (e *BotEngine) dispatchAndPersistDuoResults(ctx context.Context, barEndUTC time.Time, finalResults []duoAuditRecord) []duoAuditRecord {
	// Phase A: Dispatch all live network orders and update market WS streams before slow SQLite writes.
	var acceptedRecs []duoAuditRecord
	var streamSyms []string
	for i := range finalResults {
		rec := &finalResults[i]
		if rec.needLiveNet && e.liveBroker != nil {
			submitted, submitErr := e.liveBroker.SubmitReservedEntryWithParams(rec.intent, rec.liveOrigLimit, rec.liveStartAtt)
			if !submitted || submitErr != nil {
				rec.approved = false
				rec.decision = "REJECT"
				rec.reason = "BROKER_REJECTED"
				if submitErr != nil {
					rec.subReason = submitErr.Error()
				}
				if e.broker.HasActiveOrderOrPosition(rec.sym) {
					streamSyms = append(streamSyms, rec.sym)
				}
			}
		}
		if rec.approved {
			acceptedRecs = append(acceptedRecs, *rec)
			streamSyms = append(streamSyms, rec.sym)
		}
	}
	_ = e.syncAndGetLastBaseEntryTime()

	if len(streamSyms) > 0 {
		e.reconcileMarketStreams(ctx, streamSyms...)
		e.seedApprovedQuotes(acceptedRecs)
	}

	// Phase B: Persist SQLite signal audit records and attach IDs asynchronously relative to order entry.
	for i := range finalResults {
		rec := &finalResults[i]
		evalSide := string(rec.cand.Side)
		if evalSide == "" {
			evalSide = "NONE"
		}
		spreadPct := 0.0
		if rec.snap.BestBid > 0 && rec.snap.BestAsk > rec.snap.BestBid {
			spreadPct = ((rec.snap.BestAsk - rec.snap.BestBid) / rec.snap.BestBid) * 100.0
		}
		var limF, slF, tpF float64
		if rec.approved {
			limF, _ = rec.intent.LimitPrice.Float64()
			slF, _ = rec.intent.SLPrice.Float64()
			tpF, _ = rec.intent.TPPrice.Float64()
		}
		auditTime := rec.cand.BarOpenUTC
		if auditTime.IsZero() {
			auditTime = expectedBarOpenForStrategy(rec.cand.StrategyID, barEndUTC)
		}
		stateMode := e.storageMode()
		if e.repo != nil {
			sigID, logErr := e.repo.LogSignalAuditForMode(
				context.Background(),
				stateMode,
				auditTime,
				rec.sym,
				evalSide,
				rec.cand.Close,
				rec.cand.EMATrend,
				rec.cand.EMASlow,
				rec.cand.ATR14,
				rec.cand.ER20,
				0.0,
				rec.cand.FundingRate,
				spreadPct,
				rec.cand.Vol24hUSDT/1_000_000.0,
				rec.cand.Score,
				limF,
				slF,
				tpF,
				rec.decision,
				rec.reason,
				rec.subReason,
				strategy.NormalizeStrategyID(rec.cand.StrategyID),
			)
			if logErr != nil {
				slog.Error("failed to log D1_DUO_PURE signal audit", "symbol", rec.sym, "err", logErr)
			} else if rec.approved && sigID > 0 {
				e.attachSignalAuditID(rec.intent.Symbol, rec.intent.ClientOrderID, sigID)
			}
		}
	}
	return acceptedRecs
}

func (e *BotEngine) manageOpenSLV6Positions(barEndUTC time.Time, data8h map[string][]model.Candle, qw duoQuoteWindow) {
	if e == nil || e.broker == nil || len(data8h) == 0 {
		return
	}
	mgr, ok := e.broker.(strategyPositionManager)
	if !ok {
		return
	}
	positions := e.broker.GetActivePositions()
	if len(positions) == 0 {
		return
	}
	slices.SortFunc(positions, func(a, b broker.ActivePositionDTO) int {
		return strings.Compare(a.Symbol, b.Symbol)
	})

	latest8hEnd := barEndUTC.UTC().Truncate(8 * time.Hour)
	expectedBarOpen := latest8hEnd.Add(-8 * time.Hour)
	evalNow := e.exchangeNow()
	markManaged := func(sym string) {
		e.slv6ManageMu.Lock()
		if e.slv6LastManaged8hBar == nil {
			e.slv6LastManaged8hBar = make(map[string]time.Time)
		}
		e.slv6LastManaged8hBar[sym] = expectedBarOpen
		e.slv6ManageMu.Unlock()
	}
	for _, pos := range positions {
		if !strategy.IsSLV6Strategy(pos.StrategyID) || pos.Symbol == "" {
			continue
		}
		if pos.OpenTimeUTC != "" {
			openT, err := time.Parse(time.RFC3339Nano, pos.OpenTimeUTC)
			if err != nil {
				openT, err = time.Parse(time.RFC3339, pos.OpenTimeUTC)
			}
			if err == nil && !openT.IsZero() && !openT.Before(latest8hEnd) {
				continue
			}
		}
		e.slv6ManageMu.Lock()
		alreadyManaged := e.slv6LastManaged8hBar != nil && e.slv6LastManaged8hBar[pos.Symbol].Equal(expectedBarOpen)
		e.slv6ManageMu.Unlock()
		if alreadyManaged {
			continue
		}
		bars8h := data8h[pos.Symbol]
		if len(bars8h) == 0 || !bars8h[len(bars8h)-1].OpenTime.Equal(expectedBarOpen) {
			continue
		}
		side := model.Side(strings.ToUpper(strings.TrimSpace(pos.Side)))
		dec := strategy.EvaluateSLV6BarManagement(side, pos.SLPrice, bars8h, expectedBarOpen, e.evaluatorCfg.SLV6)
		curPrice := bars8h[len(bars8h)-1].Close
		if pq, okP := qw.premMap[pos.Symbol]; okP && pq.MarkPrice > 0 {
			curPrice = pq.MarkPrice
		} else if bq, okB := qw.bookMap[pos.Symbol]; okB && bq.BestBid > 0 && bq.BestAsk > bq.BestBid {
			curPrice = (bq.BestBid + bq.BestAsk) / 2.0
		} else if pos.MarkPrice > 0 {
			curPrice = pos.MarkPrice
		}
		switch dec.Action {
		case strategy.SLV6ActionExit:
			if mgr.ClosePositionByStrategy(pos.Symbol, strategy.StrategyIDSLV6H8TrendLong, dec.ExitReason, decimal.NewFromFloat(curPrice), evalNow) {
				markManaged(pos.Symbol)
				slog.Info("slv6 8h exit triggered", "symbol", pos.Symbol, "reason", dec.ExitReason, "refPrice", curPrice)
			}
		case strategy.SLV6ActionTrailSL:
			if mgr.UpdateStrategyTrailingSL(pos.Symbol, strategy.StrategyIDSLV6H8TrendLong, decimal.NewFromFloat(dec.CandidateSL), decimal.NewFromFloat(curPrice)) {
				markManaged(pos.Symbol)
				if e.liveBroker != nil {
					slog.Info("slv6 8h trailing SL update dispatched", "symbol", pos.Symbol, "newSL", dec.CandidateSL, "refPrice", curPrice)
				} else {
					slog.Info("slv6 8h trailing SL tightened", "symbol", pos.Symbol, "newSL", dec.CandidateSL, "refPrice", curPrice)
				}
			}
		case strategy.SLV6ActionNone:
			markManaged(pos.Symbol)
		}
	}
}
