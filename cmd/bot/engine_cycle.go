package main

import (
	"context"
	"fmt"
	"log/slog"
	"math"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/shopspring/decimal"
	"trml/internal/exchange"
	"trml/internal/indicator"
	"trml/internal/model"
	"trml/internal/scanner"
	"trml/internal/storage"
	"trml/internal/strategy"
)

type duoSlotCounts struct {
	total   int
	long    int
	short   int
	standby int
	base    int
}

func (e *BotEngine) snapshotDuoSlotCounts() duoSlotCounts {
	total := e.broker.GetActiveSlotCount()
	counts := duoSlotCounts{
		total: total,
		base:  total,
	}
	if sideCounter, okSide := e.broker.(sideSlotCounter); okSide {
		counts.long = sideCounter.GetActiveSideSlotCount(model.SideLong)
		counts.short = sideCounter.GetActiveSideSlotCount(model.SideShort)
	}
	if counter, okC := e.broker.(sleeveSlotCounter); okC {
		counts.standby = counter.GetActiveSlotCountByFilter(strategy.IsSLV5Strategy)
		counts.base = counter.GetActiveSlotCountByFilter(func(id string) bool { return !strategy.IsSLV5Strategy(id) })
	}
	return counts
}

type baseEntryFillTracker interface {
	GetLastBaseEntryFillTime() time.Time
}

func (e *BotEngine) syncAndGetLastBaseEntryTime() time.Time {
	if e == nil {
		return time.Time{}
	}
	var brokerFillT time.Time
	if tracker, okT := e.broker.(baseEntryFillTracker); okT {
		brokerFillT = tracker.GetLastBaseEntryFillTime()
	}
	e.lastBaseEntryMu.Lock()
	if !brokerFillT.IsZero() && brokerFillT.After(e.lastBaseEntryTime) {
		e.lastBaseEntryTime = brokerFillT
	}
	res := e.lastBaseEntryTime
	e.lastBaseEntryMu.Unlock()
	return res
}

func expectedBarOpenForStrategy(strategyID string, barEndUTC time.Time) time.Time {
	if spec, ok := strategy.LookupSleeveSpec(strategyID); ok && spec.TriggerDuration > 0 {
		return barEndUTC.Add(-spec.TriggerDuration)
	}
	return barEndUTC
}

func staleBarCandidate(sym string, side model.Side, strategyID, reason string, expectedOpen time.Time, bars []model.Candle) strategy.DuoCandidate {
	cand := strategy.DuoCandidate{
		Symbol:     sym,
		Side:       side,
		StrategyID: strategyID,
		Reason:     reason,
		BarOpenUTC: expectedOpen,
	}
	if n := len(bars); n > 0 && bars[n-1].OpenTime.Equal(expectedOpen) {
		cand.Close = bars[n-1].Close
	}
	return cand
}

func (e *BotEngine) exchangeNow() time.Time {
	if e != nil && e.client != nil {
		return time.Now().UTC().Add(time.Duration(e.client.GetTimeOffset()) * time.Millisecond)
	}
	return time.Now().UTC()
}

func nextDuoEvalDelay(now time.Time) time.Duration {
	return nextDuoEvalDelayStep(now, 2*time.Hour)
}

func nextDuoEvalDelayStep(now time.Time, step time.Duration) time.Duration {
	if step <= 0 {
		step = 2 * time.Hour
	}
	utcNow := now.UTC()
	target := utcNow.Truncate(step).Add(6 * time.Second)
	for !target.After(utcNow) {
		target = target.Add(step)
	}
	return target.Sub(utcNow)
}

func (e *BotEngine) refreshMarketUniverse(ctx context.Context) {
	if e == nil || e.client == nil || e.shuttingDown.Load() {
		return
	}
	scanCtx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()

	filters, err := e.client.FetchExchangeInfo(scanCtx)
	if err != nil {
		slog.Warn("universe refresh: FetchExchangeInfo failed", "err", err)
		return
	}
	volMap, err := e.client.Fetch24hTickers(scanCtx)
	if err != nil {
		slog.Warn("universe refresh: Fetch24hTickers failed", "err", err)
		return
	}
	bookMap, err := e.client.FetchBookTickers(scanCtx)
	if err != nil {
		slog.Warn("universe refresh: FetchBookTickers failed", "err", err)
		return
	}
	premMap, premErr := e.client.FetchPremiumIndexMap(scanCtx)
	if premErr != nil {
		slog.Warn("universe refresh: FetchPremiumIndexMap failed", "err", premErr)
		premMap = nil
	}
	fundingIntervals, fiErr := e.client.FetchFundingIntervals(scanCtx)
	if fiErr != nil {
		slog.Warn("universe refresh: FetchFundingIntervals failed", "err", fiErr)
	}

	e.filtersMu.Lock()
	e.exchangeFilters = filters
	if fiErr == nil && fundingIntervals != nil {
		e.fundingIntervals = fundingIntervals
	}
	e.filtersMu.Unlock()

	now := e.exchangeNow()
	scanRes := e.applyUniverseScan(filters, volMap, bookMap, premMap, now)
	e.refreshBTC4hRegime(scanCtx)
	e.refreshBTC1dTrend(scanCtx)
	e.reconcileMarketStreams(ctx)
	slog.Info("universe refreshed",
		"totalPerp", scanRes.Diagnostics.TotalPerpUSDT,
		"slv2", len(scanRes.SLV2Symbols),
		"slv3", len(scanRes.SLV3Symbols),
		"slv4", len(scanRes.SLV4Symbols),
		"slv5", len(scanRes.SLV5Symbols),
		"slv6", len(scanRes.SLV6Symbols),
		"ageRejected", scanRes.Diagnostics.AgeRejected,
		"volRejected", scanRes.Diagnostics.VolRejected,
	)
}

func (e *BotEngine) openSLV6Symbols() []string {
	if e == nil || e.broker == nil {
		return nil
	}
	positions := e.broker.GetActivePositions()
	if len(positions) == 0 {
		return nil
	}
	seen := make(map[string]bool, len(positions))
	var out []string
	for _, pos := range positions {
		if strategy.IsSLV6Strategy(pos.StrategyID) && pos.Symbol != "" && !seen[pos.Symbol] {
			seen[pos.Symbol] = true
			out = append(out, pos.Symbol)
		}
	}
	slices.Sort(out)
	return out
}

func (e *BotEngine) pendingOpenSLV6Symbols(barEndUTC time.Time) []string {
	if e == nil || e.broker == nil || barEndUTC.IsZero() {
		return nil
	}
	positions := e.broker.GetActivePositions()
	if len(positions) == 0 {
		return nil
	}
	latest8hEnd := barEndUTC.UTC().Truncate(8 * time.Hour)
	expectedBarOpen := latest8hEnd.Add(-8 * time.Hour)
	e.slv6ManageMu.Lock()
	defer e.slv6ManageMu.Unlock()
	seen := make(map[string]bool, len(positions))
	var out []string
	for _, pos := range positions {
		if !strategy.IsSLV6Strategy(pos.StrategyID) || pos.Symbol == "" || seen[pos.Symbol] {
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
		if e.slv6LastManaged8hBar != nil && e.slv6LastManaged8hBar[pos.Symbol].Equal(expectedBarOpen) {
			continue
		}
		seen[pos.Symbol] = true
		out = append(out, pos.Symbol)
	}
	slices.Sort(out)
	return out
}

func (e *BotEngine) managePendingOpenSLV6Fallback(ctx context.Context, barEndUTC time.Time) {
	if e == nil || e.client == nil || e.broker == nil {
		return
	}
	pending := e.pendingOpenSLV6Symbols(barEndUTC)
	if len(pending) == 0 {
		return
	}
	latest8hEnd := barEndUTC.UTC().Truncate(8 * time.Hour)
	baseCtx := ctx
	if e.rootCtx != nil {
		baseCtx = e.rootCtx
	}
	if baseCtx == nil {
		baseCtx = context.Background()
	}
	fbCtx, cancel := context.WithTimeout(baseCtx, 20*time.Second)
	defer cancel()

	e.barMu.Lock()
	if e.candles8h == nil {
		e.candles8h = make(map[string][]model.Candle)
	}
	e.barMu.Unlock()

	fetchFn := func(sym, interval string, limit int) []model.Candle {
		k, kErr := retryOnceWithBackoff(fbCtx, time.Second, func() ([]model.Candle, error) {
			return e.client.FetchKlines(fbCtx, sym, interval, limit)
		})
		if kErr != nil {
			slog.Warn("duo cycle: open SLV6 fallback kline fetch failed", "symbol", sym, "interval", interval, "err", kErr)
			return nil
		}
		return k
	}
	data8h := e.fetchAndMergeBarHistory(fbCtx, pending, "8h", 8*time.Hour, latest8hEnd, strategy.SLV6HistoryCap, e.candles8h, fetchFn)
	if len(data8h) == 0 {
		return
	}
	var qw duoQuoteWindow
	if premMap, err := e.client.FetchPremiumIndexMap(fbCtx); err == nil && len(premMap) > 0 {
		qw.premMap = premMap
		qw.fundingFetchedAt = e.exchangeNow()
	}
	e.manageOpenSLV6Positions(latest8hEnd, data8h, qw)
}

func (e *BotEngine) refreshBTC1dTrend(ctx context.Context) {
	if e == nil || e.client == nil || !e.evaluatorCfg.SLV6.Enabled {
		return
	}
	btc1d, err := e.client.FetchKlines(ctx, BenchmarkSymbol, "1d", strategy.SLV6BTC1dHistoryCap+1)
	if err != nil || len(btc1d) == 0 {
		if err != nil {
			slog.Warn("universe refresh: BTC 1d kline fetch failed; preserving prior trend", "err", err)
		}
		return
	}
	dayEndUTC := e.exchangeNow().UTC().Truncate(24 * time.Hour)
	btc1d = mergeSortedCandles(nil, filterClosedCandlesBefore(btc1d, dayEndUTC), strategy.SLV6BTC1dHistoryCap)
	e.barMu.Lock()
	if e.candles1d == nil {
		e.candles1d = make(map[string][]model.Candle)
	}
	e.candles1d[BenchmarkSymbol] = slices.Clone(btc1d)
	e.barMu.Unlock()
	e.updateBTC1dTrendState(btc1d, dayEndUTC)
}

func (e *BotEngine) updateBTC1dTrendState(btc1d []model.Candle, evalCloseUTC time.Time) (bool, bool, float64) {
	bull, valid, _, ema50 := strategy.ClassifyBTC1dBullTrend(btc1d, evalCloseUTC)
	if !valid {
		return false, false, 0
	}
	e.statesMu.Lock()
	e.lastBTC1dBull = bull
	e.lastBTC1dValid = true
	e.lastBTC1dEMA50 = ema50
	if n := len(btc1d); n > 0 {
		e.lastBTC1dBarOpen = btc1d[n-1].OpenTime
	}
	e.statesMu.Unlock()
	return bull, true, ema50
}

func (e *BotEngine) refreshBTC4hRegime(ctx context.Context) {
	if e == nil || e.client == nil || (!e.evaluatorCfg.SLV2.Enabled && !e.evaluatorCfg.SLV4.Enabled && !e.evaluatorCfg.SLV5.Enabled) {
		return
	}
	btc4h, err := e.client.FetchKlines(ctx, BenchmarkSymbol, "4h", strategy.SLV2HistoryCap)
	if err != nil || len(btc4h) == 0 {
		if err != nil {
			slog.Warn("universe refresh: BTC 4h kline fetch failed; preserving prior regime", "err", err)
		}
		return
	}
	barEndUTC := e.exchangeNow().UTC().Truncate(4 * time.Hour)
	btc4h = mergeSortedCandles(nil, filterClosedCandlesBefore(btc4h, barEndUTC), strategy.SLV2HistoryCap)
	e.updateBTC4hRegimeState(btc4h)
}

func (e *BotEngine) updateBTC4hRegimeState(btc4h []model.Candle) (strategy.BTC4hRegime, bool) {
	btcRegime, btcRegimeValid := strategy.ClassifyBTC4hRegime(btc4h)
	if !btcRegimeValid {
		return btcRegime, false
	}
	btcER, _ := indicator.CalculateEfficiencyRatio(btc4h, 20)
	var btcRet24 float64
	if len(btc4h) >= 7 && btc4h[len(btc4h)-7].Close > 0 {
		btcRet24 = ((btc4h[len(btc4h)-1].Close - btc4h[len(btc4h)-7].Close) / btc4h[len(btc4h)-7].Close) * 100.0
	}
	e.statesMu.Lock()
	e.lastBTCRegime = btcRegime
	e.lastBTCRegimeValid = true
	if n := len(btc4h); n > 0 {
		e.lastBTCRegimeBarOpen = btc4h[n-1].OpenTime
	}
	e.lastBTCER20 = btcER
	e.lastBTCRet24hPct = btcRet24
	e.statesMu.Unlock()
	return btcRegime, true
}

func filterClosedCandlesBefore(candles []model.Candle, barEndUTC time.Time) []model.Candle {
	out := make([]model.Candle, 0, len(candles))
	for _, c := range candles {
		if c.OpenTime.Before(barEndUTC) && !c.CloseTime.After(barEndUTC) {
			out = append(out, c)
		}
	}
	return out
}

func (e *BotEngine) getFundingIntervalHours(sym string) float64 {
	if e == nil {
		return 8.0
	}
	e.filtersMu.RLock()
	iv := e.fundingIntervals[sym]
	e.filtersMu.RUnlock()
	if iv <= 0 {
		return 8.0
	}
	return iv
}

func (e *BotEngine) applyUniverseScan(
	filters map[string]model.ExchangeFilter,
	volMap map[string]float64,
	bookMap map[string]model.BookQuote,
	premMap map[string]exchange.PremiumIndexQuote,
	now time.Time,
) scanner.UniverseScanResult {
	res := scanner.SelectLiquidUniverse(filters, volMap, bookMap, now, e.universeCfg)
	slv2Set := make(map[string]bool, len(res.SLV2Symbols))
	for _, s := range res.SLV2Symbols {
		slv2Set[s] = true
	}
	slv3Set := make(map[string]bool, len(res.SLV3Symbols))
	for _, s := range res.SLV3Symbols {
		slv3Set[s] = true
	}
	slv4Set := make(map[string]bool, len(res.SLV4Symbols))
	for _, s := range res.SLV4Symbols {
		slv4Set[s] = true
	}
	slv5Set := make(map[string]bool, len(res.SLV5Symbols))
	for _, s := range res.SLV5Symbols {
		slv5Set[s] = true
	}
	slv6Set := make(map[string]bool, len(res.SLV6Symbols))
	for _, s := range res.SLV6Symbols {
		slv6Set[s] = true
	}

	quotes := make(map[string]duoCachedQuote, len(res.Symbols)+1)
	fillQuote := func(sym string, vol float64) {
		var q duoCachedQuote
		q.Volume24hUSDT = vol
		q.UpdatedAt = now
		if bq, okB := bookMap[sym]; okB && bq.BestBid > 0 && bq.BestAsk > bq.BestBid {
			q.SpreadPct = ((bq.BestAsk - bq.BestBid) / bq.BestBid) * 100.0
			q.MarkPrice = (bq.BestBid + bq.BestAsk) / 2.0
		}
		if premMap != nil {
			if pq, okP := premMap[sym]; okP {
				if pq.MarkPrice > 0 {
					q.MarkPrice = pq.MarkPrice
				}
				q.FundingRate = pq.LastFundingRate
			}
		}
		quotes[sym] = q
	}
	for _, item := range res.Symbols {
		fillQuote(item.Symbol, item.Volume24hUSDT)
	}
	if _, hasBTC := quotes[BenchmarkSymbol]; !hasBTC {
		fillQuote(BenchmarkSymbol, volMap[BenchmarkSymbol])
	}

	e.statesMu.Lock()
	e.slv2Symbols = res.SLV2Symbols
	e.slv2Set = slv2Set
	e.slv3Symbols = res.SLV3Symbols
	e.slv3Set = slv3Set
	e.slv4Symbols = res.SLV4Symbols
	e.slv4Set = slv4Set
	e.slv5Symbols = res.SLV5Symbols
	e.slv5Set = slv5Set
	e.slv6Symbols = res.SLV6Symbols
	e.slv6Set = slv6Set
	e.duoQuoteCache = quotes
	e.lastScanDiag = res.Diagnostics
	e.lastScanAt = res.ScannedAtUTC
	e.hasScanDiag = true
	e.statesMu.Unlock()
	return res
}

func retryOnceWithBackoff[T any](ctx context.Context, delay time.Duration, fn func() (T, error)) (T, error) {
	val, err := fn()
	if err == nil || ctx == nil || ctx.Err() != nil {
		return val, err
	}
	t := time.NewTimer(delay)
	select {
	case <-ctx.Done():
		t.Stop()
		return val, ctx.Err()
	case <-t.C:
	}
	return fn()
}

func (e *BotEngine) evaluateDuoCycleWithRetry(ctx context.Context, maxRetries int, retryDelay time.Duration) bool {
	if maxRetries < 0 {
		maxRetries = 0
	}
	for attempt := 0; attempt <= maxRetries; attempt++ {
		if e.evaluateDuoCycle(ctx) {
			return true
		}
		if attempt == maxRetries {
			break
		}
		slog.Warn("duo cycle: retrying transient failure", "attempt", attempt+1, "maxRetries", maxRetries, "delay", retryDelay)
		t := time.NewTimer(retryDelay)
		select {
		case <-ctx.Done():
			t.Stop()
			return false
		case <-t.C:
		}
	}
	e.notifyAlertAsync("cycle_eval_failed", "critical", "TRML evaluation cycle failed",
		fmt.Sprintf("evaluateDuoCycle failed after %d attempts", maxRetries+1))
	return false
}

func (e *BotEngine) evaluateDuoCycle(ctx context.Context) bool {
	if e == nil || e.shuttingDown.Load() || e.broker == nil || e.client == nil || (!e.cfg.Duo.IsEnabled() && len(e.openSLV6Symbols()) == 0) {
		return true
	}
	now := e.exchangeNow()
	step := 2 * time.Hour
	if e.cfg.Duo.SLV5.Enabled {
		step = time.Hour
	}
	barEndUTC := now.UTC().Truncate(step)
	barKey := barEndUTC.Unix()
	lastKey := e.lastEvalBarUnix.Load()
	if barKey <= lastKey {
		return true
	}
	if !e.lastEvalBarUnix.CompareAndSwap(lastKey, barKey) {
		return true
	}

	e.evalWg.Add(1)
	defer e.evalWg.Done()

	cycleCtx, cancel := context.WithTimeout(ctx, 90*time.Second)
	defer cancel()

	filters, err := retryOnceWithBackoff(cycleCtx, 2*time.Second, func() (map[string]model.ExchangeFilter, error) {
		return e.client.FetchExchangeInfo(cycleCtx)
	})
	if err != nil {
		slog.Warn("duo cycle: FetchExchangeInfo failed", "err", err)
		e.managePendingOpenSLV6Fallback(ctx, barEndUTC)
		e.lastEvalBarUnix.CompareAndSwap(barKey, lastKey)
		return false
	}
	e.filtersMu.Lock()
	e.exchangeFilters = filters
	e.filtersMu.Unlock()

	volMap, err := retryOnceWithBackoff(cycleCtx, 2*time.Second, func() (map[string]float64, error) {
		return e.client.Fetch24hTickers(cycleCtx)
	})
	if err != nil {
		slog.Warn("duo cycle: Fetch24hTickers failed", "err", err)
		e.managePendingOpenSLV6Fallback(ctx, barEndUTC)
		e.lastEvalBarUnix.CompareAndSwap(barKey, lastKey)
		return false
	}
	initialBookMap, err := retryOnceWithBackoff(cycleCtx, 2*time.Second, func() (map[string]model.BookQuote, error) {
		return e.client.FetchBookTickers(cycleCtx)
	})
	if err != nil {
		slog.Warn("duo cycle: initial FetchBookTickers failed", "err", err)
		e.managePendingOpenSLV6Fallback(ctx, barEndUTC)
		e.lastEvalBarUnix.CompareAndSwap(barKey, lastKey)
		return false
	}
	initialBookAt := e.exchangeNow()

	if e.cfg != nil && !e.cfg.DryRun && e.liveBroker != nil && e.liveBroker.IsAccountStale(time.Now().UTC()) {
		rCtx, rCancel := context.WithTimeout(cycleCtx, 3*time.Second)
		_ = e.liveBroker.RefreshAccount(rCtx)
		rCancel()
	}

	fetchKlinesFn := func(sym, interval string, limit int) []model.Candle {
		k, kErr := retryOnceWithBackoff(cycleCtx, 2*time.Second, func() ([]model.Candle, error) {
			return e.client.FetchKlines(cycleCtx, sym, interval, limit)
		})
		if kErr != nil {
			slog.Warn("duo cycle: kline fetch failed", "symbol", sym, "interval", interval, "err", kErr)
			return nil
		}
		return k
	}
	refreshQuotesFn := func(qCtx context.Context) (map[string]model.BookQuote, map[string]exchange.PremiumIndexQuote, time.Time, time.Time) {
		freshBooks, bErr := retryOnceWithBackoff(qCtx, time.Second, func() (map[string]model.BookQuote, error) {
			return e.client.FetchBookTickers(qCtx)
		})
		bookAt := e.exchangeNow()
		if bErr != nil {
			slog.Warn("duo cycle: post-kline FetchBookTickers failed; using scan-time BBO", "err", bErr)
			freshBooks = initialBookMap
			bookAt = initialBookAt
		}
		freshPrems, pErr := retryOnceWithBackoff(qCtx, time.Second, func() (map[string]exchange.PremiumIndexQuote, error) {
			return e.client.FetchPremiumIndexMap(qCtx)
		})
		premAt := e.exchangeNow()
		if pErr != nil {
			slog.Warn("duo cycle: post-kline FetchPremiumIndexMap failed", "err", pErr)
			freshPrems = nil
			premAt = time.Time{}
		}
		return freshBooks, freshPrems, bookAt, premAt
	}
	e.evaluateDuoBarWithData(cycleCtx, barEndUTC, filters, volMap, initialBookMap, nil, fetchKlinesFn, refreshQuotesFn)
	return true
}

func (e *BotEngine) fetchAndMergeBarHistory(
	ctx context.Context,
	symbols []string,
	interval string,
	barDur time.Duration,
	barEndUTC time.Time,
	capBars int,
	storeMap map[string][]model.Candle,
	fetchKlinesFn func(symbol, interval string, limit int) []model.Candle,
) map[string][]model.Candle {
	out := make(map[string][]model.Candle, len(symbols))
	if len(symbols) == 0 || fetchKlinesFn == nil {
		return out
	}
	barOpenUTC := barEndUTC.Add(-barDur)
	var mu sync.Mutex

	fetchBatch := func(batchSyms []string) []string {
		if len(batchSyms) == 0 {
			return nil
		}
		workers := 6
		if len(batchSyms) < workers {
			workers = len(batchSyms)
		}
		symCh := make(chan string, len(batchSyms))
		for _, s := range batchSyms {
			symCh <- s
		}
		close(symCh)

		var stale []string
		var wg sync.WaitGroup
		for w := 0; w < workers; w++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				for sym := range symCh {
					if ctx != nil && ctx.Err() != nil {
						return
					}
					e.barMu.Lock()
					existing := slices.Clone(storeMap[sym])
					e.barMu.Unlock()

					needFull := len(existing) < capBars-20 || (barDur >= 24*time.Hour && len(existing) < capBars)
					if !needFull && len(existing) > 0 {
						lastOpen := existing[len(existing)-1].OpenTime
						if barOpenUTC.Sub(lastOpen) > 12*barDur {
							needFull = true
						}
					}
					limit := 24
					if needFull {
						limit = capBars + 1
					}

					minCachedForSkip := capBars - 20
					if barDur >= 24*time.Hour {
						minCachedForSkip = capBars
					}
					var merged []model.Candle
					if len(existing) > 0 && existing[len(existing)-1].OpenTime.Equal(barOpenUTC) && len(existing) >= minCachedForSkip {
						merged = existing
					} else {
						raw := fetchKlinesFn(sym, interval, limit)
						if valid, vErr := model.ValidateAndFilterCandles(raw, barEndUTC, barDur); vErr == nil && len(valid) > 0 {
							merged = mergeSortedCandles(existing, valid, capBars)
							e.barMu.Lock()
							storeMap[sym] = merged
							e.barMu.Unlock()
						} else {
							merged = existing
						}
					}
					hasClosingBar := len(merged) > 0 && merged[len(merged)-1].OpenTime.Equal(barOpenUTC)
					mu.Lock()
					if len(merged) > 0 {
						out[sym] = merged
					}
					if !hasClosingBar {
						stale = append(stale, sym)
					}
					mu.Unlock()
				}
			}()
		}
		wg.Wait()
		return stale
	}

	staleSyms := fetchBatch(symbols)
	retryDelay := e.staleCandleRetryDelay
	if retryDelay == 0 && e.client != nil {
		retryDelay = 10 * time.Second
	}
	if len(staleSyms) > 0 && retryDelay > 0 && (ctx == nil || ctx.Err() == nil) {
		t := time.NewTimer(retryDelay)
		var ctxDone <-chan struct{}
		if ctx != nil {
			ctxDone = ctx.Done()
		}
		select {
		case <-ctxDone:
			t.Stop()
		case <-t.C:
			stillStale := fetchBatch(staleSyms)
			recovered := len(staleSyms) - len(stillStale)
			if len(stillStale) > 0 {
				slog.Warn("duo cycle: stale candle mini-retry incomplete",
					"interval", interval,
					"barOpenUTC", barOpenUTC.UTC().Format(time.RFC3339),
					"retried", len(staleSyms),
					"recovered", recovered,
					"stillStale", len(stillStale),
				)
			} else {
				slog.Info("duo cycle: stale candle mini-retry recovered all closing bars",
					"interval", interval,
					"barOpenUTC", barOpenUTC.UTC().Format(time.RFC3339),
					"recovered", recovered,
				)
			}
		}
	}
	return out
}

const (
	slv4MaxSettledFundingAge  = 10 * time.Hour
	defaultSLV4FundingTimeout = 15 * time.Second
	defaultSLV4CycleReserve   = 20 * time.Second
)

func (e *BotEngine) fetchSLV4SettledFunding(
	ctx context.Context,
	symbols []string,
	barEndUTC time.Time,
) (map[string]exchange.SettledFundingRate, bool) {
	if e == nil {
		return nil, false
	}
	fetchFn := e.fetchSettledFundingFn
	if fetchFn == nil && e.client != nil {
		fetchFn = e.client.FetchLatestSettledFundingRate
	}
	if fetchFn == nil {
		return nil, false
	}

	out := make(map[string]exchange.SettledFundingRate, len(symbols))
	if len(symbols) == 0 {
		return out, true
	}

	var cutoff time.Time
	if !barEndUTC.IsZero() {
		cutoff = barEndUTC.UTC().Add(-time.Millisecond)
	}
	isFresh := func(rec exchange.SettledFundingRate) bool {
		if rec.FundingTime.IsZero() {
			return false
		}
		if !cutoff.IsZero() {
			if rec.FundingTime.After(cutoff) {
				return false
			}
			if cutoff.Sub(rec.FundingTime) > slv4MaxSettledFundingAge {
				return false
			}
		}
		return true
	}

	seen := make(map[string]bool, len(symbols))
	toFetch := make([]string, 0, len(symbols))

	e.settledFundingMu.RLock()
	for _, s := range symbols {
		sym := strings.ToUpper(strings.TrimSpace(s))
		if sym == "" || seen[sym] {
			continue
		}
		seen[sym] = true

		cached, hasCached := e.settledFundingCache[sym]
		intervalHours := e.getFundingIntervalHours(sym)
		if intervalHours <= 0 {
			intervalHours = 8.0
		}
		if hasCached && cached.IntervalHours > 0 {
			intervalHours = math.Min(intervalHours, cached.IntervalHours)
		}
		intervalDur := time.Duration(intervalHours * float64(time.Hour))

		if hasCached && isFresh(cached) && (cutoff.IsZero() || cached.FundingTime.Add(intervalDur).After(cutoff)) {
			out[sym] = cached
			continue
		}
		toFetch = append(toFetch, sym)
	}
	e.settledFundingMu.RUnlock()

	if len(toFetch) == 0 {
		return out, true
	}

	parentCtx := ctx
	if parentCtx == nil {
		parentCtx = context.Background()
	}
	if parentCtx.Err() != nil {
		return out, true
	}
	timeout := e.slv4FundingTimeout
	if timeout <= 0 {
		timeout = defaultSLV4FundingTimeout
	}
	reserve := e.slv4CycleReserve
	if reserve <= 0 {
		reserve = defaultSLV4CycleReserve
	}
	if deadline, hasDeadline := parentCtx.Deadline(); hasDeadline {
		remaining := time.Until(deadline)
		budget := remaining - reserve
		if budget <= 0 {
			slog.Warn("duo cycle: skipping SLV4 settled funding REST to reserve cycle time for SLV2/SLV3",
				"remaining", remaining.Round(time.Millisecond),
				"reserve", reserve,
				"cached", len(out),
				"pending", len(toFetch),
			)
			return out, true
		}
		if budget < timeout {
			timeout = budget
		}
	}
	slv4Ctx, slv4Cancel := context.WithTimeout(parentCtx, timeout)
	defer slv4Cancel()

	workers := 4
	if len(toFetch) < workers {
		workers = len(toFetch)
	}
	symCh := make(chan string, len(toFetch))
	for _, s := range toFetch {
		symCh <- s
	}
	close(symCh)

	var mu sync.Mutex
	fetched := make(map[string]exchange.SettledFundingRate, len(toFetch))
	var wg sync.WaitGroup
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for sym := range symCh {
				if slv4Ctx.Err() != nil {
					return
				}
				var gotRec exchange.SettledFundingRate
				var gotOK bool
				if _, err := retryOnceWithBackoff(slv4Ctx, time.Second, func() (struct{}, error) {
					rec, ok, fErr := fetchFn(slv4Ctx, sym, barEndUTC)
					if fErr != nil {
						return struct{}{}, fErr
					}
					gotRec = rec
					gotOK = ok
					return struct{}{}, nil
				}); err != nil {
					slog.Warn("duo cycle: settled funding fetch failed", "symbol", sym, "err", err)
					continue
				}

				if gotOK && isFresh(gotRec) {
					mu.Lock()
					fetched[sym] = gotRec
					mu.Unlock()
				}
			}
		}()
	}
	wg.Wait()

	if slv4Ctx.Err() != nil && parentCtx.Err() == nil {
		slog.Warn("duo cycle: SLV4 settled funding timed out; proceeding with SLV2/SLV3 and fail-closed SLV4",
			"timeout", timeout.Round(time.Millisecond),
			"fetched", len(fetched),
			"requested", len(toFetch),
		)
	}

	if len(fetched) > 0 {
		e.settledFundingMu.Lock()
		if e.settledFundingCache == nil {
			e.settledFundingCache = make(map[string]exchange.SettledFundingRate, len(fetched))
		}
		for sym, rec := range fetched {
			e.settledFundingCache[sym] = rec
			out[sym] = rec
		}
		e.settledFundingMu.Unlock()
	}
	return out, true
}

type quoteRefreshFunc func(context.Context) (map[string]model.BookQuote, map[string]exchange.PremiumIndexQuote, time.Time, time.Time)

func (e *BotEngine) evaluateDuoBarWithData(
	ctx context.Context,
	barEndUTC time.Time,
	filters map[string]model.ExchangeFilter,
	volMap map[string]float64,
	bookMap map[string]model.BookQuote,
	premMap map[string]exchange.PremiumIndexQuote,
	fetchKlinesFn func(symbol, interval string, limit int) []model.Candle,
	refreshQuotesOpt ...quoteRefreshFunc,
) {
	if e == nil || e.shuttingDown.Load() || e.broker == nil ||
		(!e.evaluatorCfg.SLV2.Enabled && !e.evaluatorCfg.SLV3.Enabled && !e.evaluatorCfg.SLV4.Enabled && !e.evaluatorCfg.SLV5.Enabled && !e.evaluatorCfg.SLV6.Enabled && len(e.openSLV6Symbols()) == 0) {
		return
	}
	now := e.exchangeNow()
	scanRes := e.applyUniverseScan(filters, volMap, bookMap, premMap, now)
	is1hClose := true
	is2hClose := barEndUTC.UTC().Hour()%2 == 0
	is4hClose := barEndUTC.UTC().Hour()%4 == 0
	is8hClose := strategy.Is8HourCloseTimestamp(barEndUTC)

	inputs := e.collectDuoCycleInputs(ctx, barEndUTC, now, scanRes, is1hClose, is2hClose, is4hClose, fetchKlinesFn)
	qw := duoQuoteWindow{
		bookMap:          bookMap,
		premMap:          premMap,
		bookFetchedAt:    now,
		fundingFetchedAt: now,
	}
	e.refreshDuoQuotes(ctx, filters, volMap, &qw, refreshQuotesOpt...)

	buildRecs := func() ([]duoAuditRecord, []duoAuditRecord, decimal.Decimal, decimal.Decimal) {
		return e.evaluateDuoCandidatesSnapshot(barEndUTC, is1hClose, is2hClose, is4hClose, filters, scanRes, inputs, qw)
	}

	var verifiedApprovedSet map[string]bool
	if e.cfg != nil && !e.cfg.DryRun {
		verifiedApprovedSet = make(map[string]bool)
		preApproved, _, _, _ := buildRecs()
		e.seedApprovedQuotes(preApproved)
		if len(preApproved) > 0 {
			approvedSyms := make([]string, 0, len(preApproved))
			for _, rec := range preApproved {
				approvedSyms = append(approvedSyms, rec.sym)
			}
			verified := e.verifyLiveSymbolList(ctx, approvedSyms)
			for _, s := range verified {
				verifiedApprovedSet[s] = true
			}
			// Refresh BBO/Mark/Funding & akun bila perlu pasca verifikasi REST sekuensial agar timestamp tidak melewati staleness window.
			e.refreshDuoQuotes(ctx, filters, volMap, &qw, refreshQuotesOpt...)
			if freshApproved, _, _, _ := buildRecs(); len(freshApproved) > 0 {
				e.seedApprovedQuotes(freshApproved)
			}
			if e.liveBroker != nil && e.client != nil && e.liveBroker.IsAccountStale(time.Now().UTC()) {
				rCtx, rCancel := context.WithTimeout(ctx, 3*time.Second)
				_ = e.liveBroker.RefreshAccount(rCtx)
				rCancel()
			}
		}
	} else {
		preApproved, _, _, _ := buildRecs()
		e.seedApprovedQuotes(preApproved)
	}

	e.evalSubmitMu.Lock()
	approved, rejected, sizingEquity, availBal := buildRecs()
	finalResults := make([]duoAuditRecord, 0, len(approved)+len(rejected))
	finalResults = append(finalResults, rejected...)

	acceptedInCycle := 0
	slots := e.snapshotDuoSlotCounts()

	baseAcceptedInCycle := false
	markAccepted := func(rec *duoAuditRecord, acceptedIntent model.OrderIntent) {
		rec.intent = acceptedIntent
		rec.approved = true
		acceptedInCycle++
		rec.decision = "APPROVE"
		rec.reason = "SIGNAL_APPROVED"
		if strategy.IsMarketBaseEntry(acceptedIntent.StrategyID, acceptedIntent.EntryOrderType) {
			baseAcceptedInCycle = true
		}
		slots = e.snapshotDuoSlotCounts()
		if e.cfg == nil || e.cfg.DeductPendingMargin {
			availBal = e.broker.GetAvailableBalanceUSDT()
		}
	}

	for i := range approved {
		rec := approved[i]
		if verifiedApprovedSet != nil && !verifiedApprovedSet[rec.sym] {
			rec.decision = "REJECT"
			rec.reason = "LIVE_SYMBOL_SETUP_FAILED"
			finalResults = append(finalResults, rec)
			continue
		}
		var curLastBase time.Time
		if strategy.IsSLV5Strategy(rec.cand.StrategyID) && !baseAcceptedInCycle {
			curLastBase = e.syncAndGetLastBaseEntryTime()
		}
		var activeOwn int
		var hasOwnCounter bool
		if counter, okC := e.broker.(sleeveSlotCounter); okC {
			hasOwnCounter = true
			activeOwn = counter.GetActiveSlotCountByFilter(strategy.SleeveSlotFilter(rec.cand.StrategyID))
		}
		gateIn := strategy.PortfolioGateInput{
			Now:                 rec.snap.Now,
			AcceptedInCycle:     acceptedInCycle,
			BaseAcceptedInCycle: baseAcceptedInCycle,
			LastBaseEntryTime:   curLastBase,
			ActiveSlots:         slots.total,
			ActiveLongSlots:     slots.long,
			ActiveShortSlots:    slots.short,
			ActiveStandbySlots:  slots.standby,
			ActiveBaseSlots:     slots.base,
			HasActiveOwnSlots:   hasOwnCounter,
			ActiveOwnSlots:      activeOwn,
			SymbolAlreadyActive: e.broker.HasActiveOrderOrPosition(rec.sym),
		}
		if allowed, reason, subReason := strategy.EvaluatePortfolioCandidateGate(rec.cand, gateIn, e.evaluatorCfg); !allowed {
			rec.decision = "REJECT"
			rec.reason = reason
			if subReason != "" || reason == "SYMBOL_ALREADY_ACTIVE" {
				rec.subReason = subReason
			}
			finalResults = append(finalResults, rec)
			continue
		}

		intent, okBuild, buildReason, buildSubReason := strategy.BuildDuoOrderIntentDetailed(rec.cand, rec.snap, sizingEquity, availBal, e.evaluatorCfg)
		if !okBuild {
			rec.decision = "REJECT"
			rec.reason = buildReason
			if buildSubReason != "" {
				rec.subReason = buildSubReason
			}
			if buildReason == "SIZING_OR_SL_GUARD_FAILED" {
				e.formatSLSizingDiagnostic(&rec, buildSubReason, sizingEquity, availBal)
			}
			finalResults = append(finalResults, rec)
			continue
		}

		if e.liveBroker != nil {
			prepared, prepErr := e.liveBroker.PreparePreSubmitIntent(intent)
			if prepErr != nil {
				rec.decision = "REJECT"
				rec.reason = "BROKER_REJECTED"
				rec.subReason = prepErr.Error()
				finalResults = append(finalResults, rec)
				continue
			}
			startAttempt := 0
			if !prepared.LimitPrice.Equal(intent.LimitPrice) {
				startAttempt = 1
			}
			reserved, reserveErr := e.liveBroker.ReserveEntryIntent(prepared)
			if !reserved || reserveErr != nil {
				rec.decision = "REJECT"
				rec.reason = "BROKER_REJECTED"
				if reserveErr != nil {
					rec.subReason = reserveErr.Error()
				}
				finalResults = append(finalResults, rec)
				continue
			}
			markAccepted(&rec, prepared)
			rec.needLiveNet = true
			rec.liveOrigLimit = intent.LimitPrice
			rec.liveStartAtt = startAttempt
		} else {
			reserved, submitErr := e.broker.SubmitLimitEntry(intent)
			if reserved && submitErr == nil {
				markAccepted(&rec, intent)
				slog.Info("DUO ENTRY ACCEPTED", "symbol", intent.Symbol, "side", intent.Side, "strategyID", intent.StrategyID, "score", rec.cand.Score, "qty", intent.Qty, "price", intent.LimitPrice)
			} else {
				rec.decision = "REJECT"
				rec.reason = "BROKER_REJECTED"
				if submitErr != nil {
					rec.subReason = submitErr.Error()
				}
			}
		}
		finalResults = append(finalResults, rec)
	}
	e.evalSubmitMu.Unlock()

	acceptedRecs := e.dispatchAndPersistDuoResults(ctx, barEndUTC, finalResults)
	if is8hClose || len(inputs.pendingSLV6ManageSyms) > 0 {
		e.manageOpenSLV6Positions(barEndUTC.UTC().Truncate(8*time.Hour), inputs.data8h, qw)
	}

	e.lastCycleCompletedAtUnix.Store(time.Now().UTC().Unix())
	if e.notifier != nil {
		pingMsg := fmt.Sprintf("bar=%s approved=%d", barEndUTC.UTC().Format(time.RFC3339), len(acceptedRecs))
		go func() {
			_ = e.notifier.PingHeartbeat(context.Background(), pingMsg)
		}()
	}
	slog.Info("D1_DUO cycle completed",
		"barEndUTC", barEndUTC.UTC().Format(time.RFC3339),
		"is4h", is4hClose,
		"is8h", is8hClose,
		"slv3Eval", len(scanRes.SLV3Symbols),
		"slv2Eval", len(scanRes.SLV2Symbols),
		"slv4Eval", len(scanRes.SLV4Symbols),
		"slv5Eval", inputs.slv5EvaluatedCount,
		"slv5Pool", len(scanRes.SLV5Symbols),
		"slv5Gate", inputs.slv5GateLabel,
		"slv6Eval", len(scanRes.SLV6Symbols),
		"approved", len(acceptedRecs),
	)
}

func (e *BotEngine) seedApprovedQuotes(recs []duoAuditRecord) {
	if e == nil || len(recs) == 0 {
		return
	}
	e.statesMu.Lock()
	if e.activeStates == nil {
		e.activeStates = make(map[string]*model.SymbolState)
	}
	for _, rec := range recs {
		st, exists := e.activeStates[rec.sym]
		if !exists || st == nil {
			st = model.NewSymbolState(rec.sym, rec.snap.Filter, 16, 16)
			e.activeStates[rec.sym] = st
		}
		if rec.snap.BestBid > 0 && rec.snap.BestAsk > rec.snap.BestBid {
			st.Mu.Lock()
			st.BestBid = rec.snap.BestBid
			st.BestAsk = rec.snap.BestAsk
			st.BookUpdatedAt = rec.snap.BookUpdatedAt
			if rec.snap.MarkPrice > 0 {
				st.MarkPrice = rec.snap.MarkPrice
				st.MarkPriceUpdatedAt = rec.snap.MarkPriceUpdatedAt
			}
			st.FundingRate = rec.snap.FundingRate
			st.FundingUpdatedAt = rec.snap.FundingUpdatedAt
			st.Mu.Unlock()
		}
	}
	e.statesMu.Unlock()

	if e.broker != nil {
		for _, rec := range recs {
			if rec.snap.BestBid > 0 && rec.snap.BestAsk > rec.snap.BestBid {
				ts := rec.snap.BookUpdatedAt
				if ts.IsZero() {
					ts = rec.snap.Now
				}
				e.broker.OnRealtimeTick(rec.sym, rec.snap.BestBid, rec.snap.BestAsk, rec.snap.MarkPrice, 0, 0, false, ts)
			}
		}
	}
}

func (e *BotEngine) pruneBarHistoryMaps(slv3Syms, slv2Syms, slv4Syms, slv5Syms, slv6Syms []string) {
	keep1h := make(map[string]bool, len(slv5Syms)+8)
	for _, s := range slv5Syms {
		keep1h[s] = true
	}
	keep2h := make(map[string]bool, len(slv3Syms)+8)
	for _, s := range slv3Syms {
		keep2h[s] = true
	}
	keep4h := make(map[string]bool, len(slv2Syms)+len(slv4Syms)+len(slv5Syms)+9)
	keep4h[BenchmarkSymbol] = true
	for _, s := range slv2Syms {
		keep4h[s] = true
	}
	for _, s := range slv4Syms {
		keep4h[s] = true
	}
	for _, s := range slv5Syms {
		keep4h[s] = true
	}
	keep8h := make(map[string]bool, len(slv6Syms)+8)
	for _, s := range slv6Syms {
		keep8h[s] = true
	}
	if e.broker != nil {
		for _, s := range e.broker.GetMonitoredSymbols() {
			keep1h[s] = true
			keep2h[s] = true
			keep4h[s] = true
			keep8h[s] = true
		}
	}
	e.barMu.Lock()
	for sym := range e.candles1h {
		if !keep1h[sym] {
			delete(e.candles1h, sym)
		}
	}
	for sym := range e.candles2h {
		if !keep2h[sym] {
			delete(e.candles2h, sym)
		}
	}
	for sym := range e.candles4h {
		if !keep4h[sym] {
			delete(e.candles4h, sym)
		}
	}
	for sym := range e.candles8h {
		if !keep8h[sym] {
			delete(e.candles8h, sym)
		}
	}
	if !e.evaluatorCfg.SLV6.Enabled {
		delete(e.candles1d, BenchmarkSymbol)
	}
	for sym := range e.candles1d {
		if sym != BenchmarkSymbol {
			delete(e.candles1d, sym)
		}
	}
	e.barMu.Unlock()
}

func mergeSortedCandles(existing, incoming []model.Candle, capBars int) []model.Candle {
	byOpen := make(map[int64]model.Candle, len(existing)+len(incoming))
	for _, c := range existing {
		byOpen[c.OpenTime.UnixMilli()] = c
	}
	for _, c := range incoming {
		byOpen[c.OpenTime.UnixMilli()] = c
	}
	out := make([]model.Candle, 0, len(byOpen))
	for _, c := range byOpen {
		out = append(out, c)
	}
	slices.SortFunc(out, func(a, b model.Candle) int {
		return a.OpenTime.Compare(b.OpenTime)
	})
	if capBars > 0 && len(out) > capBars {
		out = append([]model.Candle(nil), out[len(out)-capBars:]...)
	}
	return out
}

func (e *BotEngine) verifyLiveSymbolList(ctx context.Context, candidates []string) []string {
	now := time.Now().UTC()
	e.verifiedMu.RLock()
	oneWayOK := !e.oneWayVerifiedAt.IsZero() && now.Sub(e.oneWayVerifiedAt) < liveVerifyTTL
	e.verifiedMu.RUnlock()
	if !oneWayOK {
		owCtx, owCancel := context.WithTimeout(ctx, 10*time.Second)
		owErr := e.client.EnsureOneWayMode(owCtx)
		owCancel()
		if owErr != nil {
			slog.Error("account One-Way mode check failed; blocking new live entries", "err", owErr)
			return nil
		}
		e.verifiedMu.Lock()
		e.oneWayVerifiedAt = now
		e.verifiedMu.Unlock()
	}

	targetLev := int(math.Round(e.cfg.Leverage))
	verifiedOut := make([]string, 0, len(candidates))
	verifiedSet := make(map[string]bool, len(candidates))
	seenCand := make(map[string]bool, len(candidates))
	var pendingVerify []string

	for _, sym := range candidates {
		if sym == "" || seenCand[sym] {
			continue
		}
		seenCand[sym] = true
		e.verifiedMu.RLock()
		verifiedAt, okVer := e.verifiedSymbols[sym]
		e.verifiedMu.RUnlock()
		if okVer && now.Sub(verifiedAt) < liveVerifyTTL {
			verifiedSet[sym] = true
			continue
		}
		setCtx, setCancel := context.WithTimeout(ctx, 10*time.Second)
		err := e.client.SetSymbolMarginAndLeverage(setCtx, sym, targetLev)
		setCancel()
		if err != nil {
			slog.Warn("symbol margin/leverage setup failed; skipping verification", "symbol", sym, "err", err)
			continue
		}
		pendingVerify = append(pendingVerify, sym)
	}

	if len(pendingVerify) > 0 {
		bulkCtx, bulkCancel := context.WithTimeout(ctx, 15*time.Second)
		risks, rErr := e.client.GetPositionRisk(bulkCtx, "")
		bulkCancel()
		if rErr != nil {
			slog.Warn("bulk positionRisk verification failed", "count", len(pendingVerify), "err", rErr)
		} else {
			riskMap := make(map[string]exchange.PositionRiskResponse, len(risks))
			for _, pr := range risks {
				if pr.Symbol != "" {
					riskMap[pr.Symbol] = pr
				}
			}
			for _, sym := range pendingVerify {
				pr, found := riskMap[sym]
				if !found {
					continue
				}
				if pr.MarginType != "" && !strings.EqualFold(pr.MarginType, "isolated") {
					slog.Warn("symbol marginType verification mismatch", "symbol", sym, "got", pr.MarginType)
					continue
				}
				if pr.Leverage != "" {
					if actualLev, convErr := strconv.Atoi(strings.TrimSpace(pr.Leverage)); convErr != nil || actualLev != targetLev {
						slog.Warn("symbol leverage verification mismatch", "symbol", sym, "expected", targetLev, "got", pr.Leverage)
						continue
					}
				}
				verifiedSet[sym] = true
				e.verifiedMu.Lock()
				e.verifiedSymbols[sym] = now
				e.verifiedMu.Unlock()
			}
		}
	}

	for sym := range seenCand {
		if verifiedSet[sym] {
			verifiedOut = append(verifiedOut, sym)
		}
	}
	return verifiedOut
}

func (e *BotEngine) attachSignalAuditID(symbol, clientOrderID string, signalAuditID int64) {
	if signalAuditID <= 0 || e.broker == nil {
		return
	}
	if attacher, ok := e.broker.(interface {
		AttachSignalAuditID(symbol, clientOrderID string, signalAuditID int64)
	}); ok {
		attacher.AttachSignalAuditID(symbol, clientOrderID, signalAuditID)
	}
}

func upsertCooldownExitLocked(m *map[string]storage.RecentExitRecord, symbol, strategyID string, closedAt time.Time, exitReason string) {
	if *m == nil {
		*m = make(map[string]storage.RecentExitRecord)
	}
	prev, exists := (*m)[symbol]
	if !exists || !closedAt.Before(prev.ClosedAt) {
		(*m)[symbol] = storage.RecentExitRecord{
			Symbol:     symbol,
			StrategyID: strategyID,
			ClosedAt:   closedAt,
			ExitReason: exitReason,
		}
	}
}

func (e *BotEngine) recordSymbolExitForStrategy(symbol, strategyID string, closedAt time.Time, exitReason string) {
	if symbol == "" || exitReason == "" || exitReason == "PARTIAL_TAKE_PROFIT" {
		return
	}
	e.cooldownMu.Lock()
	switch {
	case strategy.IsSLV2Strategy(strategyID):
		upsertCooldownExitLocked(&e.slv2CooldownExits, symbol, strategyID, closedAt, exitReason)
	case strategy.IsSLV3Strategy(strategyID):
		upsertCooldownExitLocked(&e.slv3CooldownExits, symbol, strategyID, closedAt, exitReason)
	case strategy.IsSLV4Strategy(strategyID):
		upsertCooldownExitLocked(&e.slv4CooldownExits, symbol, strategyID, closedAt, exitReason)
	case strategy.IsSLV5Strategy(strategyID):
		upsertCooldownExitLocked(&e.slv5CooldownExits, symbol, strategyID, closedAt, exitReason)
	case strategy.IsSLV6Strategy(strategyID):
		upsertCooldownExitLocked(&e.slv6CooldownExits, symbol, strategyID, closedAt, exitReason)
		e.slv6ManageMu.Lock()
		delete(e.slv6LastManaged8hBar, symbol)
		e.slv6ManageMu.Unlock()
	default:
		upsertCooldownExitLocked(&e.slv2CooldownExits, symbol, strategyID, closedAt, exitReason)
		upsertCooldownExitLocked(&e.slv3CooldownExits, symbol, strategyID, closedAt, exitReason)
		upsertCooldownExitLocked(&e.slv4CooldownExits, symbol, strategyID, closedAt, exitReason)
		upsertCooldownExitLocked(&e.slv5CooldownExits, symbol, strategyID, closedAt, exitReason)
		upsertCooldownExitLocked(&e.slv6CooldownExits, symbol, strategyID, closedAt, exitReason)
	}
	e.cooldownMu.Unlock()

	if (exitReason == "STOP_LOSS" || exitReason == "EMERGENCY_CLOSE_SL_BREACHED") && e.slGuard != nil {
		e.slGuard.RecordStopLoss(closedAt)
	}
}
