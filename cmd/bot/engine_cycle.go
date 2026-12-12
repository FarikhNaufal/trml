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
	switch strategy.NormalizeStrategyID(strategyID) {
	case strategy.StrategyIDSLV2CTA4hLong, strategy.StrategyIDSLV4Carry4hLong:
		return barEndUTC.Add(-4 * time.Hour)
	case strategy.StrategyIDSLV3Trend2hShort:
		return barEndUTC.Add(-2 * time.Hour)
	case strategy.StrategyIDSLV5Pullback1hShort:
		return barEndUTC.Add(-1 * time.Hour)
	default:
		return barEndUTC
	}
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
	e.reconcileMarketStreams(ctx)
	slog.Info("universe refreshed",
		"totalPerp", scanRes.Diagnostics.TotalPerpUSDT,
		"slv2", len(scanRes.SLV2Symbols),
		"slv3", len(scanRes.SLV3Symbols),
		"slv4", len(scanRes.SLV4Symbols),
		"slv5", len(scanRes.SLV5Symbols),
		"ageRejected", scanRes.Diagnostics.AgeRejected,
		"volRejected", scanRes.Diagnostics.VolRejected,
	)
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
	e.duoQuoteCache = quotes
	e.lastScanDiag = res.Diagnostics
	e.lastScanAt = res.ScannedAtUTC
	e.hasScanDiag = true
	e.lastCycleCompletedAtUnix.Store(time.Now().UTC().Unix())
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

func (e *BotEngine) evaluateDuoCycle(ctx context.Context) {
	if e == nil || !e.cfg.Duo.IsEnabled() || e.shuttingDown.Load() || e.broker == nil || e.client == nil {
		return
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
		return
	}
	if !e.lastEvalBarUnix.CompareAndSwap(lastKey, barKey) {
		return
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
		e.lastEvalBarUnix.CompareAndSwap(barKey, lastKey)
		return
	}
	e.filtersMu.Lock()
	e.exchangeFilters = filters
	e.filtersMu.Unlock()

	volMap, err := retryOnceWithBackoff(cycleCtx, 2*time.Second, func() (map[string]float64, error) {
		return e.client.Fetch24hTickers(cycleCtx)
	})
	if err != nil {
		slog.Warn("duo cycle: Fetch24hTickers failed", "err", err)
		e.lastEvalBarUnix.CompareAndSwap(barKey, lastKey)
		return
	}
	initialBookMap, err := retryOnceWithBackoff(cycleCtx, 2*time.Second, func() (map[string]model.BookQuote, error) {
		return e.client.FetchBookTickers(cycleCtx)
	})
	if err != nil {
		slog.Warn("duo cycle: initial FetchBookTickers failed", "err", err)
		e.lastEvalBarUnix.CompareAndSwap(barKey, lastKey)
		return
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

					needFull := len(existing) < capBars-20
					if !needFull && len(existing) > 0 {
						lastOpen := existing[len(existing)-1].OpenTime
						if barOpenUTC.Sub(lastOpen) > 12*barDur {
							needFull = true
						}
					}
					limit := 24
					if needFull {
						limit = capBars
					}

					var merged []model.Candle
					if len(existing) > 0 && existing[len(existing)-1].OpenTime.Equal(barOpenUTC) && len(existing) >= capBars-20 {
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
	if e == nil || (!e.evaluatorCfg.SLV2.Enabled && !e.evaluatorCfg.SLV3.Enabled && !e.evaluatorCfg.SLV4.Enabled && !e.evaluatorCfg.SLV5.Enabled) || e.shuttingDown.Load() || e.broker == nil {
		return
	}
	now := e.exchangeNow()
	scanRes := e.applyUniverseScan(filters, volMap, bookMap, premMap, now)
	is1hClose := true
	is2hClose := barEndUTC.UTC().Hour()%2 == 0
	is4hClose := barEndUTC.UTC().Hour()%4 == 0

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
	e.barMu.Unlock()

	var data1h, data2h, data4h map[string][]model.Candle
	if is2hClose && e.evaluatorCfg.SLV3.Enabled && len(scanRes.SLV3Symbols) > 0 {
		data2h = e.fetchAndMergeBarHistory(ctx, scanRes.SLV3Symbols, "2h", 2*time.Hour, barEndUTC, strategy.SLV3HistoryCap, e.candles2h, fetchKlinesFn)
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
		data4h = e.fetchAndMergeBarHistory(ctx, targets4h, "4h", 4*time.Hour, barEndUTC, strategy.SLV2HistoryCap, e.candles4h, fetchKlinesFn)
	}
	lastBaseAt := e.syncAndGetLastBaseEntryTime()
	activeBaseSlotsAtStart := e.broker.GetActiveSlotCount()
	if counter, okC := e.broker.(sleeveSlotCounter); okC {
		activeBaseSlotsAtStart = counter.GetActiveSlotCountByFilter(func(id string) bool { return !strategy.IsSLV5Strategy(id) })
	}
	okStandbyEval, standbyGateReason := strategy.CanEvaluateStandbySleeve(e.evaluatorCfg.SLV5, activeBaseSlotsAtStart, lastBaseAt, now)
	slv5EvaluatedCount := 0
	if is1hClose && okStandbyEval && e.evaluatorCfg.SLV5.Enabled {
		slv5EvaluatedCount = len(scanRes.SLV5Symbols)
	}
	slv5GateLabel := "OPEN"
	if !okStandbyEval {
		slv5GateLabel = standbyGateReason
	}
	if is1hClose && okStandbyEval && len(scanRes.SLV5Symbols) > 0 {
		data1h = e.fetchAndMergeBarHistory(ctx, scanRes.SLV5Symbols, "1h", time.Hour, barEndUTC, strategy.SLV5HistoryCap, e.candles1h, fetchKlinesFn)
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
			data4h = make(map[string][]model.Candle, len(scanRes.SLV5Symbols)+1)
			if btcBars := e.candles4h[BenchmarkSymbol]; len(btcBars) > 0 {
				data4h[BenchmarkSymbol] = slices.Clone(btcBars)
			}
			for _, s := range scanRes.SLV5Symbols {
				if bars := e.candles4h[s]; len(bars) > 0 {
					data4h[s] = slices.Clone(bars)
				}
			}
			e.barMu.Unlock()
		}
	}
	e.pruneBarHistoryMaps(scanRes.SLV3Symbols, scanRes.SLV2Symbols, scanRes.SLV4Symbols, scanRes.SLV5Symbols)

	e.statesMu.RLock()
	btcRegime, btcRegimeValid := e.lastBTCRegime, e.lastBTCRegimeValid
	btcRegimeBarOpen := e.lastBTCRegimeBarOpen
	e.statesMu.RUnlock()
	expectedBTC4hOpen := barEndUTC.UTC().Truncate(4 * time.Hour).Add(-4 * time.Hour)
	if btcRegimeValid && !btcRegimeBarOpen.IsZero() && !btcRegimeBarOpen.Equal(expectedBTC4hOpen) {
		btcRegimeValid = false
	}
	if (is4hClose || (!btcRegimeValid && okStandbyEval && e.evaluatorCfg.SLV5.Enabled)) && (e.evaluatorCfg.SLV2.Enabled || e.evaluatorCfg.SLV4.Enabled || e.evaluatorCfg.SLV5.Enabled) {
		btcBars := data4h[BenchmarkSymbol]
		if len(btcBars) > 0 && btcBars[len(btcBars)-1].OpenTime.Equal(expectedBTC4hOpen) {
			btcRegime, btcRegimeValid = e.updateBTC4hRegimeState(btcBars)
		} else {
			btcRegimeValid = false
		}
		if !btcRegimeValid {
			slog.Warn("duo cycle: BTC 4h regime classification invalid/stale; blocking regime-dependent entries and preserving telemetry")
		}
	}

	var slv4SettledMap map[string]exchange.SettledFundingRate
	var useSettledSLV4 bool
	if is4hClose && e.evaluatorCfg.SLV4.Enabled && len(scanRes.SLV4Symbols) > 0 {
		slv4SettledMap, useSettledSLV4 = e.fetchSLV4SettledFunding(ctx, scanRes.SLV4Symbols, barEndUTC)
	}

	bookFetchedAt := now
	fundingFetchedAt := now
	refreshQuotes := func() {
		if len(refreshQuotesOpt) == 0 || refreshQuotesOpt[0] == nil {
			return
		}
		freshBooks, freshPrems, bfAt, ffAt := refreshQuotesOpt[0](ctx)
		if len(freshBooks) > 0 {
			bookMap = freshBooks
			if !bfAt.IsZero() {
				bookFetchedAt = bfAt
			}
		}
		if len(freshPrems) > 0 {
			premMap = freshPrems
			if !ffAt.IsZero() {
				fundingFetchedAt = ffAt
			}
		}
		e.applyUniverseScan(filters, volMap, bookMap, premMap, bookFetchedAt)
	}
	refreshQuotes()

	buildSnap := func(sym string, evalNow time.Time, portDD float64, cooldownMap map[string]storage.RecentExitRecord) model.MarketSnapshot {
		bq, hasBook := bookMap[sym]
		pq, hasPrem := premMap[sym]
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
			snap.BookUpdatedAt = bookFetchedAt
		}
		if hasPrem && pq.MarkPrice > 0 {
			snap.MarkPriceUpdatedAt = fundingFetchedAt
			snap.FundingUpdatedAt = fundingFetchedAt
		} else if snap.BestBid > 0 && snap.BestAsk > snap.BestBid {
			snap.MarkPrice = (snap.BestBid + snap.BestAsk) / 2.0
			snap.MarkPriceUpdatedAt = bookFetchedAt
		}
		e.cooldownMu.RLock()
		if exitRec, okC := cooldownMap[sym]; okC {
			snap.LastExitTime = exitRec.ClosedAt
			snap.LastExitReason = exitRec.ExitReason
		}
		e.cooldownMu.RUnlock()
		return snap
	}

	buildRecs := func() ([]duoAuditRecord, []duoAuditRecord, decimal.Decimal, decimal.Decimal) {
		evalNow := e.exchangeNow()
		accountStale := e.cfg != nil && !e.cfg.DryRun && e.liveBroker != nil && e.liveBroker.IsAccountStale(time.Now().UTC())
		totEq := e.broker.GetEffectiveTotalEquityUSDT()
		availBal := e.broker.GetAvailableBalanceUSDT()
		portDD := e.broker.GetDrawdownFromPeakPct()
		sizingEquity := totEq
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

		var approved []duoAuditRecord
		var rejected []duoAuditRecord
		bar1hOpen := barEndUTC.Add(-1 * time.Hour)
		bar2hOpen := barEndUTC.Add(-2 * time.Hour)
		bar4hOpen := barEndUTC.Add(-4 * time.Hour)

		if is2hClose && e.evaluatorCfg.SLV3.Enabled {
			for _, sym := range scanRes.SLV3Symbols {
				snap := buildSnap(sym, evalNow, portDD, e.slv3CooldownExits)
				c2h := data2h[sym]
				var cand strategy.DuoCandidate
				switch {
				case accountStale:
					cand = staleBarCandidate(sym, model.SideShort, strategy.StrategyIDSLV3Trend2hShort, "STALE_ACCOUNT_FEED", bar2hOpen, c2h)
				case len(c2h) == 0 || !c2h[len(c2h)-1].OpenTime.Equal(bar2hOpen):
					cand = staleBarCandidate(sym, model.SideShort, strategy.StrategyIDSLV3Trend2hShort, "STALE_2H_CANDLE", bar2hOpen, c2h)
				default:
					cand = strategy.EvaluateSLV3ShortCandidate(snap, c2h, filters[sym].OnboardDate, e.broker.HasActiveOrderOrPosition(sym), isDailyBreached, e.evaluatorCfg)
				}
				rec := duoAuditRecord{sym: sym, snap: snap, cand: cand, decision: "REJECT", reason: cand.Reason, subReason: cand.SubReason}
				if cand.Approved {
					approved = append(approved, rec)
				} else {
					rejected = append(rejected, rec)
				}
			}
		}

		if is4hClose && e.evaluatorCfg.SLV2.Enabled {
			for _, sym := range scanRes.SLV2Symbols {
				snap := buildSnap(sym, evalNow, portDD, e.slv2CooldownExits)
				c4h := data4h[sym]
				var cand strategy.DuoCandidate
				switch {
				case accountStale:
					cand = staleBarCandidate(sym, model.SideLong, strategy.StrategyIDSLV2CTA4hLong, "STALE_ACCOUNT_FEED", bar4hOpen, c4h)
				case len(c4h) == 0 || !c4h[len(c4h)-1].OpenTime.Equal(bar4hOpen):
					cand = staleBarCandidate(sym, model.SideLong, strategy.StrategyIDSLV2CTA4hLong, "STALE_4H_CANDLE", bar4hOpen, c4h)
				default:
					cand = strategy.EvaluateSLV2LongCandidate(snap, c4h, btcRegime, btcRegimeValid, filters[sym].OnboardDate, e.broker.HasActiveOrderOrPosition(sym), isDailyBreached, e.evaluatorCfg)
				}
				rec := duoAuditRecord{sym: sym, snap: snap, cand: cand, decision: "REJECT", reason: cand.Reason, subReason: cand.SubReason}
				if cand.Approved {
					approved = append(approved, rec)
				} else {
					rejected = append(rejected, rec)
				}
			}
		}

		if is4hClose && e.evaluatorCfg.SLV4.Enabled {
			for _, sym := range scanRes.SLV4Symbols {
				snap := buildSnap(sym, evalNow, portDD, e.slv4CooldownExits)
				if useSettledSLV4 {
					if sf, okSF := slv4SettledMap[sym]; okSF {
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
				c4h := data4h[sym]
				var cand strategy.DuoCandidate
				switch {
				case accountStale:
					cand = staleBarCandidate(sym, model.SideLong, strategy.StrategyIDSLV4Carry4hLong, "STALE_ACCOUNT_FEED", bar4hOpen, c4h)
				case len(c4h) == 0 || !c4h[len(c4h)-1].OpenTime.Equal(bar4hOpen):
					cand = staleBarCandidate(sym, model.SideLong, strategy.StrategyIDSLV4Carry4hLong, "STALE_4H_CANDLE", bar4hOpen, c4h)
				default:
					cand = strategy.EvaluateSLV4Carry4hLongCandidate(snap, c4h, btcRegime, btcRegimeValid, filters[sym].OnboardDate, e.broker.HasActiveOrderOrPosition(sym), isDailyBreached, e.evaluatorCfg)
				}
				rec := duoAuditRecord{sym: sym, snap: snap, cand: cand, decision: "REJECT", reason: cand.Reason, subReason: cand.SubReason}
				if cand.Approved {
					approved = append(approved, rec)
				} else {
					rejected = append(rejected, rec)
				}
			}
		}

		if is1hClose && okStandbyEval && e.evaluatorCfg.SLV5.Enabled {
			for _, sym := range scanRes.SLV5Symbols {
				snap := buildSnap(sym, evalNow, portDD, e.slv5CooldownExits)
				c1h := data1h[sym]
				c4h := data4h[sym]
				var cand strategy.DuoCandidate
				switch {
				case accountStale:
					cand = staleBarCandidate(sym, model.SideShort, strategy.StrategyIDSLV5Pullback1hShort, "STALE_ACCOUNT_FEED", bar1hOpen, c1h)
				case len(c1h) == 0 || !c1h[len(c1h)-1].OpenTime.Equal(bar1hOpen):
					cand = staleBarCandidate(sym, model.SideShort, strategy.StrategyIDSLV5Pullback1hShort, "STALE_1H_CANDLE", bar1hOpen, c1h)
				case len(c4h) == 0 || !c4h[len(c4h)-1].OpenTime.Equal(expectedBTC4hOpen):
					cand = staleBarCandidate(sym, model.SideShort, strategy.StrategyIDSLV5Pullback1hShort, "STALE_4H_CANDLE", bar1hOpen, c1h)
				default:
					cand = strategy.EvaluateSLV5Pullback1hShortCandidate(snap, c1h, c4h, btcRegime, btcRegimeValid, filters[sym].OnboardDate, e.broker.HasActiveOrderOrPosition(sym), isDailyBreached, e.evaluatorCfg)
				}
				rec := duoAuditRecord{sym: sym, snap: snap, cand: cand, decision: "REJECT", reason: cand.Reason, subReason: cand.SubReason}
				if cand.Approved {
					approved = append(approved, rec)
				} else {
					rejected = append(rejected, rec)
				}
			}
		}

		slices.SortFunc(approved, func(a, b duoAuditRecord) int {
			return strategy.CompareDuoCandidates(a.cand, b.cand)
		})
		return approved, rejected, sizingEquity, availBal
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
			refreshQuotes()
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

	maxSlots := e.evaluatorCfg.MaxSlots
	if maxSlots <= 0 {
		maxSlots = 6
	}
	maxEntriesPerCycle := e.evaluatorCfg.MaxEntriesPerCycle
	acceptedInCycle := 0
	activeSlots := e.broker.GetActiveSlotCount()
	var activeLongSlots, activeShortSlots int
	if sideCounter, okSide := e.broker.(sideSlotCounter); okSide {
		activeLongSlots = sideCounter.GetActiveSideSlotCount(model.SideLong)
		activeShortSlots = sideCounter.GetActiveSideSlotCount(model.SideShort)
	}
	activeStandbySlots := 0
	activeBaseSlots := activeSlots
	if counter, okC := e.broker.(sleeveSlotCounter); okC {
		activeStandbySlots = counter.GetActiveSlotCountByFilter(strategy.IsSLV5Strategy)
		activeBaseSlots = counter.GetActiveSlotCountByFilter(func(id string) bool { return !strategy.IsSLV5Strategy(id) })
	}

	baseAcceptedInCycle := false
	for i := range approved {
		rec := approved[i]
		if verifiedApprovedSet != nil && !verifiedApprovedSet[rec.sym] {
			rec.decision = "REJECT"
			rec.reason = "LIVE_SYMBOL_SETUP_FAILED"
			finalResults = append(finalResults, rec)
			continue
		}
		if strategy.IsSLV5Strategy(rec.cand.StrategyID) {
			if baseAcceptedInCycle {
				rec.decision = "REJECT"
				rec.reason = "STANDBY_IDLE_WINDOW_NOT_MET"
				finalResults = append(finalResults, rec)
				continue
			}
			curLastBase := e.syncAndGetLastBaseEntryTime()
			if okSB, sbReason := strategy.CanEvaluateStandbySleeve(e.evaluatorCfg.SLV5, activeBaseSlots, curLastBase, rec.snap.Now); !okSB {
				rec.decision = "REJECT"
				rec.reason = sbReason
				finalResults = append(finalResults, rec)
				continue
			}
			if okOwn, ownReason, ownSub := strategy.CheckStandbyOwnSlotLimit(rec.cand, activeStandbySlots, e.evaluatorCfg); !okOwn {
				rec.decision = "REJECT"
				rec.reason = ownReason
				rec.subReason = ownSub
				finalResults = append(finalResults, rec)
				continue
			}
		}
		if counter, okC := e.broker.(sleeveSlotCounter); okC {
			activeOwn := counter.GetActiveSlotCountByFilter(strategy.SleeveSlotFilter(rec.cand.StrategyID))
			if okSleeveOwn, ownReason, ownSub := strategy.CheckSleeveOwnSlotLimit(rec.cand, activeOwn, e.evaluatorCfg); !okSleeveOwn {
				rec.decision = "REJECT"
				rec.reason = ownReason
				rec.subReason = ownSub
				finalResults = append(finalResults, rec)
				continue
			}
		}
		if allowed, reason, subReason := strategy.CheckCycleSlotLimits(
			rec.cand,
			acceptedInCycle, maxEntriesPerCycle,
			activeSlots, maxSlots,
			activeLongSlots, activeShortSlots, e.evaluatorCfg.MaxDirectionalSlots,
			e.broker.HasActiveOrderOrPosition(rec.sym),
		); !allowed {
			rec.decision = "REJECT"
			rec.reason = reason
			rec.subReason = subReason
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
				if _, _, slDistPct, maxSLPct, okEst := strategy.EstimateDuoPreSizingSL(rec.cand, rec.snap, e.evaluatorCfg); okEst {
					baseSub := rec.subReason
					if baseSub == "" {
						baseSub = "SIZING_FAILED"
					}
					rec.subReason = fmt.Sprintf("%s|SL_DIST_%.2f%%|MAX_%.2f%%|SCORE_%.2f", baseSub, slDistPct*100.0, maxSLPct*100.0, rec.cand.Score)
					if buildSubReason == "SL_DISTANCE_CAP_EXCEEDED" {
						if slDistPct > 0.10 {
							rec.subReason += "|QTY10_OK=false(OVER_10P)"
						} else {
							shadowCfg := e.evaluatorCfg
							shadowCfg.SLV2.MaxSLDistancePct = math.Max(shadowCfg.SLV2.MaxSLDistancePct, 0.10)
							shadowCfg.SLV3.MaxSLDistancePct = math.Max(shadowCfg.SLV3.MaxSLDistancePct, 0.10)
							shadowCfg.SLV4.MaxSLDistancePct = math.Max(shadowCfg.SLV4.MaxSLDistancePct, 0.10)
							shadowCfg.SLV5.MaxSLDistancePct = math.Max(shadowCfg.SLV5.MaxSLDistancePct, 0.10)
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
			rec.intent = prepared
			rec.approved = true
			acceptedInCycle++
			rec.decision = "APPROVE"
			rec.reason = "SIGNAL_APPROVED"
			rec.needLiveNet = true
			rec.liveOrigLimit = intent.LimitPrice
			rec.liveStartAtt = startAttempt
			if !strategy.IsSLV5Strategy(intent.StrategyID) && strings.EqualFold(intent.EntryOrderType, "MARKET") {
				baseAcceptedInCycle = true
			}
			activeSlots = e.broker.GetActiveSlotCount()
			if sideCounter, okSide := e.broker.(sideSlotCounter); okSide {
				activeLongSlots = sideCounter.GetActiveSideSlotCount(model.SideLong)
				activeShortSlots = sideCounter.GetActiveSideSlotCount(model.SideShort)
			}
			if counter, okC := e.broker.(sleeveSlotCounter); okC {
				activeStandbySlots = counter.GetActiveSlotCountByFilter(strategy.IsSLV5Strategy)
				activeBaseSlots = counter.GetActiveSlotCountByFilter(func(id string) bool { return !strategy.IsSLV5Strategy(id) })
			}
			if e.cfg == nil || e.cfg.DeductPendingMargin {
				availBal = e.broker.GetAvailableBalanceUSDT()
			}
		} else {
			reserved, submitErr := e.broker.SubmitLimitEntry(intent)
			if reserved && submitErr == nil {
				rec.intent = intent
				rec.approved = true
				acceptedInCycle++
				rec.decision = "APPROVE"
				rec.reason = "SIGNAL_APPROVED"
				if !strategy.IsSLV5Strategy(intent.StrategyID) && strings.EqualFold(intent.EntryOrderType, "MARKET") {
					baseAcceptedInCycle = true
				}
				activeSlots = e.broker.GetActiveSlotCount()
				if sideCounter, okSide := e.broker.(sideSlotCounter); okSide {
					activeLongSlots = sideCounter.GetActiveSideSlotCount(model.SideLong)
					activeShortSlots = sideCounter.GetActiveSideSlotCount(model.SideShort)
				}
				if counter, okC := e.broker.(sleeveSlotCounter); okC {
					activeStandbySlots = counter.GetActiveSlotCountByFilter(strategy.IsSLV5Strategy)
					activeBaseSlots = counter.GetActiveSlotCountByFilter(func(id string) bool { return !strategy.IsSLV5Strategy(id) })
				}
				if e.cfg == nil || e.cfg.DeductPendingMargin {
					availBal = e.broker.GetAvailableBalanceUSDT()
				}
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

	e.lastCycleCompletedAtUnix.Store(time.Now().UTC().Unix())
	slog.Info("D1_DUO cycle completed",
		"barEndUTC", barEndUTC.UTC().Format(time.RFC3339),
		"is4h", is4hClose,
		"slv3Eval", len(scanRes.SLV3Symbols),
		"slv2Eval", len(scanRes.SLV2Symbols),
		"slv4Eval", len(scanRes.SLV4Symbols),
		"slv5Eval", slv5EvaluatedCount,
		"slv5Pool", len(scanRes.SLV5Symbols),
		"slv5Gate", slv5GateLabel,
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

func (e *BotEngine) pruneBarHistoryMaps(slv3Syms, slv2Syms, slv4Syms, slv5Syms []string) {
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
	if e.broker != nil {
		for _, s := range e.broker.GetMonitoredSymbols() {
			keep1h[s] = true
			keep2h[s] = true
			keep4h[s] = true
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
	default:
		upsertCooldownExitLocked(&e.slv2CooldownExits, symbol, strategyID, closedAt, exitReason)
		upsertCooldownExitLocked(&e.slv3CooldownExits, symbol, strategyID, closedAt, exitReason)
		upsertCooldownExitLocked(&e.slv4CooldownExits, symbol, strategyID, closedAt, exitReason)
		upsertCooldownExitLocked(&e.slv5CooldownExits, symbol, strategyID, closedAt, exitReason)
	}
	e.cooldownMu.Unlock()

	if (exitReason == "STOP_LOSS" || exitReason == "EMERGENCY_CLOSE_SL_BREACHED") && e.slGuard != nil {
		e.slGuard.RecordStopLoss(closedAt)
	}
}
