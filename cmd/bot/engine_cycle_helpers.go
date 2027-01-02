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
	"trml/internal/strategy"
)

type duoCycleBarData struct {
	data2h                map[string][]model.Candle
	data4h                map[string][]model.Candle
	data8h                map[string][]model.Candle
	pendingSLV6ManageSyms []string
	btcRegime             strategy.BTC4hRegime
	btcRegimeValid        bool
	btc1dBull             bool
	btc1dValid            bool
	btc1dEMA50            float64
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
	barEndUTC time.Time,
	scanRes scanner.UniverseScanResult,
	is2hClose, is4hClose bool,
	fetchKlinesFn func(symbol, interval string, limit int) []model.Candle,
) duoCycleBarData {
	e.barMu.Lock()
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
	pendingOpen8h, pendingNeedBTC8h := e.pendingOpen8hSymbols(barEndUTC)
	if len(pendingOpen8h) > 0 && !latest8hEnd.IsZero() {
		fetchPending := pendingOpen8h
		if pendingNeedBTC8h && !slices.Contains(pendingOpen8h, BenchmarkSymbol) {
			fetchPending = append([]string{BenchmarkSymbol}, pendingOpen8h...)
		}
		baseCtx := ctx
		if e.rootCtx != nil {
			baseCtx = e.rootCtx
		}
		if baseCtx == nil {
			baseCtx = context.Background()
		}
		openCtx, openCancel := context.WithTimeout(baseCtx, 15*time.Second)
		out.data8h = e.fetchAndMergeBarHistory(openCtx, fetchPending, "8h", 8*time.Hour, latest8hEnd, strategy.SLV6HistoryCap, e.candles8h, fetchKlinesFn)
		openCancel()
		out.pendingSLV6ManageSyms = pendingOpen8h
	}
	if is2hClose && e.evaluatorCfg.SLV3.Enabled && len(scanRes.SLV3Symbols) > 0 {
		out.data2h = e.fetchAndMergeBarHistory(ctx, scanRes.SLV3Symbols, "2h", 2*time.Hour, barEndUTC, strategy.SLV3HistoryCap, e.candles2h, fetchKlinesFn)
	}
	if is4hClose && e.evaluatorCfg.SLV2.Enabled {
		seen4h := make(map[string]bool, 1+len(scanRes.SLV2Symbols))
		targets4h := make([]string, 0, 1+len(scanRes.SLV2Symbols))
		add4h := func(s string) {
			if s == "" || seen4h[s] {
				return
			}
			seen4h[s] = true
			targets4h = append(targets4h, s)
		}
		add4h(BenchmarkSymbol)
		for _, s := range scanRes.SLV2Symbols {
			add4h(s)
		}
		out.data4h = e.fetchAndMergeBarHistory(ctx, targets4h, "4h", 4*time.Hour, barEndUTC, strategy.SLV2HistoryCap, e.candles4h, fetchKlinesFn)
	}
	e.pruneBarHistoryMaps(scanRes.SLV3Symbols, scanRes.SLV2Symbols, scanRes.SLV6Symbols, scanRes.SLV7Symbols)

	is8hClose := strategy.Is8HourCloseTimestamp(barEndUTC)
	open8hSyms := e.openSLV6Symbols()
	needBTC8h := e.evaluatorCfg.SLV7.Enabled || e.hasOpenSLV7Position()
	if is8hClose && (e.evaluatorCfg.SLV6.Enabled || e.evaluatorCfg.SLV7.Enabled || len(open8hSyms) > 0) {
		expected8hOpen := barEndUTC.Add(-8 * time.Hour)
		seen8h := make(map[string]bool, 1+len(scanRes.SLV6Symbols)+len(scanRes.SLV7Symbols)+len(open8hSyms))
		targets8h := make([]string, 0, 1+len(scanRes.SLV6Symbols)+len(scanRes.SLV7Symbols)+len(open8hSyms))
		add8h := func(s string, allowBenchmark bool) {
			if s == "" || (!allowBenchmark && s == BenchmarkSymbol) || seen8h[s] {
				return
			}
			if bars := out.data8h[s]; len(bars) > 0 && bars[len(bars)-1].OpenTime.Equal(expected8hOpen) {
				seen8h[s] = true
				return
			}
			seen8h[s] = true
			targets8h = append(targets8h, s)
		}
		if needBTC8h {
			add8h(BenchmarkSymbol, true)
		}
		if e.evaluatorCfg.SLV6.Enabled {
			for _, s := range scanRes.SLV6Symbols {
				add8h(s, false)
			}
		}
		if e.evaluatorCfg.SLV7.Enabled {
			for _, s := range scanRes.SLV7Symbols {
				add8h(s, false)
			}
		}
		for _, s := range open8hSyms {
			add8h(s, false)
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
	if is4hClose && e.evaluatorCfg.SLV2.Enabled {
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
	if len(freshBooks) > 0 && !bfAt.IsZero() && (qw.bookFetchedAt.IsZero() || !bfAt.Before(qw.bookFetchedAt)) {
		qw.bookMap = freshBooks
		qw.bookFetchedAt = bfAt
	}
	if len(freshPrems) > 0 && !ffAt.IsZero() && (qw.fundingFetchedAt.IsZero() || !ffAt.Before(qw.fundingFetchedAt)) {
		qw.premMap = freshPrems
		qw.fundingFetchedAt = ffAt
	}
	e.applyUniverseScan(filters, volMap, qw.bookMap, qw.premMap, qw.bookFetchedAt)
}

func (e *BotEngine) buildDuoSymbolSnapshot(
	sym string,
	evalNow time.Time,
	portDD float64,
	filters map[string]model.ExchangeFilter,
	qw duoQuoteWindow,
	strategyID string,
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
		if !math.IsNaN(pq.LastFundingRate) && !math.IsInf(pq.LastFundingRate, 0) {
			snap.FundingUpdatedAt = qw.fundingFetchedAt
		} else {
			snap.FundingRate = math.NaN()
		}
	} else if snap.BestBid > 0 && snap.BestAsk > snap.BestBid {
		snap.MarkPrice = (snap.BestBid + snap.BestAsk) / 2.0
		snap.MarkPriceUpdatedAt = qw.bookFetchedAt
	}
	e.cooldownMu.RLock()
	if exitRec, okC := e.cooldownExits[strategyID][sym]; okC {
		snap.LastExitTime = exitRec.ClosedAt
		snap.LastExitReason = exitRec.ExitReason
	}
	e.cooldownMu.RUnlock()
	return snap
}

func (e *BotEngine) evaluateDuoCandidatesSnapshot(
	barEndUTC time.Time,
	is2hClose, is4hClose bool,
	filters map[string]model.ExchangeFilter,
	scanRes scanner.UniverseScanResult,
	inputs duoCycleBarData,
	qw duoQuoteWindow,
) (approved, rejected []duoAuditRecord, sizingEquity, availBal decimal.Decimal) {
	evalNow := e.exchangeNow()
	accountStale := e.cfg != nil && !e.cfg.DryRun && ((e.actorBroker != nil && e.actorBroker.IsAccountStale(time.Now().UTC())) || (e.liveBroker != nil && e.liveBroker.IsAccountStale(time.Now().UTC())))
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

	bar2hOpen := barEndUTC.Add(-2 * time.Hour)
	bar4hOpen := barEndUTC.Add(-4 * time.Hour)
	bar8hOpen := barEndUTC.Add(-8 * time.Hour)
	is8hClose := strategy.Is8HourCloseTimestamp(barEndUTC)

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
			snap := e.buildDuoSymbolSnapshot(sym, evalNow, portDD, filters, qw, strategy.StrategyIDSLV3Trend2hShort)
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
			snap := e.buildDuoSymbolSnapshot(sym, evalNow, portDD, filters, qw, strategy.StrategyIDSLV2CTA4hLong)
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

	if is8hClose && e.evaluatorCfg.SLV6.Enabled {
		for _, sym := range scanRes.SLV6Symbols {
			snap := e.buildDuoSymbolSnapshot(sym, evalNow, portDD, filters, qw, strategy.StrategyIDSLV6H8TrendLong)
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

	if is8hClose && e.evaluatorCfg.SLV7.Enabled {
		btc8h := inputs.data8h[BenchmarkSymbol]
		btc8hFresh := len(btc8h) > 0 && btc8h[len(btc8h)-1].OpenTime.Equal(bar8hOpen)
		var btc8hByOpen map[int64]model.Candle
		if btc8hFresh {
			btc8hByOpen = strategy.IndexCandlesByOpen(btc8h)
		}
		for _, sym := range scanRes.SLV7Symbols {
			snap := e.buildDuoSymbolSnapshot(sym, evalNow, portDD, filters, qw, strategy.StrategyIDSLV7Idio8hShort)
			c8h := inputs.data8h[sym]
			var cand strategy.DuoCandidate
			switch {
			case accountStale:
				cand = staleBarCandidate(sym, model.SideShort, strategy.StrategyIDSLV7Idio8hShort, "STALE_ACCOUNT_FEED", bar8hOpen, c8h)
			case !btc8hFresh:
				cand = staleBarCandidate(sym, model.SideShort, strategy.StrategyIDSLV7Idio8hShort, "STALE_BTC_8H_CANDLE", bar8hOpen, c8h)
			case len(c8h) == 0 || !c8h[len(c8h)-1].OpenTime.Equal(bar8hOpen):
				cand = staleBarCandidate(sym, model.SideShort, strategy.StrategyIDSLV7Idio8hShort, "STALE_8H_CANDLE", bar8hOpen, c8h)
			default:
				cand = strategy.EvaluateSleeve(strategy.StrategyIDSLV7Idio8hShort, strategy.SleeveEvalInput{
					Snapshot:        snap,
					Candles8h:       c8h,
					BTC8hCandles:    btc8h,
					BTC8hByOpen:     btc8hByOpen,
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
			shadowCfg.SLV6.MaxSLDistancePct = math.Max(shadowCfg.SLV6.MaxSLDistancePct, 0.10)
			shadowCfg.SLV7.MaxSLDistancePct = math.Max(shadowCfg.SLV7.MaxSLDistancePct, 0.10)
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
		} else if e.broker != nil && e.broker.HasActiveOrderOrPosition(rec.sym) {
			streamSyms = append(streamSyms, rec.sym)
		}
	}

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
		if sp := model.SpreadPct(rec.snap.BestBid, rec.snap.BestAsk); !math.IsNaN(sp) {
			spreadPct = sp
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
	btc8h := data8h[BenchmarkSymbol]
	btc8hFresh := len(btc8h) > 0 && btc8h[len(btc8h)-1].OpenTime.Equal(expectedBarOpen)
	var btc8hByOpen map[int64]model.Candle
	if btc8hFresh {
		btc8hByOpen = strategy.IndexCandlesByOpen(btc8h)
	}
	for _, pos := range positions {
		if !is8hManagedStrategy(pos.StrategyID) || pos.Symbol == "" {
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
		curPrice := bars8h[len(bars8h)-1].Close
		if pq, okP := qw.premMap[pos.Symbol]; okP && pq.MarkPrice > 0 {
			curPrice = pq.MarkPrice
		} else if bq, okB := qw.bookMap[pos.Symbol]; okB && bq.BestBid > 0 && bq.BestAsk > bq.BestBid {
			curPrice = (bq.BestBid + bq.BestAsk) / 2.0
		} else if pos.MarkPrice > 0 {
			curPrice = pos.MarkPrice
		}
		if strategy.IsSLV7Strategy(pos.StrategyID) {
			if !btc8hFresh {
				continue
			}
			dec := strategy.EvaluateSLV7BarManagement(side, pos.SLPrice, bars8h, btc8h, btc8hByOpen, expectedBarOpen, e.evaluatorCfg.SLV7)
			switch dec.Action {
			case strategy.SLV7ActionExit:
				if mgr.ClosePositionByStrategy(pos.Symbol, strategy.StrategyIDSLV7Idio8hShort, dec.ExitReason, decimal.NewFromFloat(curPrice), evalNow) {
					markManaged(pos.Symbol)
					slog.Info("slv7 8h exit triggered", "symbol", pos.Symbol, "reason", dec.ExitReason, "refPrice", curPrice)
				}
			case strategy.SLV7ActionTrailSL:
				if mgr.UpdateStrategyTrailingSL(pos.Symbol, strategy.StrategyIDSLV7Idio8hShort, decimal.NewFromFloat(dec.CandidateSL), decimal.NewFromFloat(curPrice)) {
					markManaged(pos.Symbol)
					if e.liveBroker != nil {
						slog.Info("slv7 8h trailing SL update dispatched", "symbol", pos.Symbol, "newSL", dec.CandidateSL, "refPrice", curPrice)
					} else {
						slog.Info("slv7 8h trailing SL tightened", "symbol", pos.Symbol, "newSL", dec.CandidateSL, "refPrice", curPrice)
					}
				}
			case strategy.SLV7ActionNone:
				markManaged(pos.Symbol)
			}
			continue
		}
		dec := strategy.EvaluateSLV6BarManagement(side, pos.SLPrice, bars8h, expectedBarOpen, e.evaluatorCfg.SLV6)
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
