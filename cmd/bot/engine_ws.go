package main

import (
	"context"
	"fmt"
	"log/slog"
	"math"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/shopspring/decimal"
	"trml/internal/config"
	"trml/internal/model"
	"trml/internal/strategy"
	"trml/internal/ws"
)

func (e *BotEngine) reconcileMarketStreams(ctx context.Context, extraSymbols ...string) {
	if e == nil {
		return
	}
	e.streamMu.Lock()
	defer e.streamMu.Unlock()

	monitoredSet := make(map[string]bool)
	if e.broker != nil {
		for _, sym := range e.broker.GetMonitoredSymbols() {
			if sym != "" {
				monitoredSet[sym] = true
			}
		}
	}

	e.statesMu.RLock()
	slv2Copy := slices.Clone(e.slv2Symbols)
	prevStream := slices.Clone(e.lastStreamSymbols)
	prevActive := slices.Clone(e.lastActiveStreamSymbols)
	e.statesMu.RUnlock()

	activeSet := make(map[string]bool, len(monitoredSet)+len(extraSymbols))
	activeList := make([]string, 0, len(monitoredSet)+len(extraSymbols))
	addActive := func(sym string) {
		up := strings.ToUpper(strings.TrimSpace(sym))
		if up == "" || activeSet[up] {
			return
		}
		activeSet[up] = true
		activeList = append(activeList, up)
	}
	for sym := range monitoredSet {
		addActive(sym)
	}
	for _, sym := range extraSymbols {
		addActive(sym)
	}
	slices.Sort(activeList)

	desiredSet := make(map[string]bool, len(activeList)+maxIdleStreamAltCoins+1)
	desired := make([]string, 0, len(activeList)+maxIdleStreamAltCoins+1)
	addSym := func(sym string) {
		up := strings.ToUpper(strings.TrimSpace(sym))
		if up == "" || desiredSet[up] {
			return
		}
		desiredSet[up] = true
		desired = append(desired, up)
	}
	addSym(BenchmarkSymbol)
	for _, sym := range activeList {
		addSym(sym)
	}
	addedIdle := 0
	for _, sym := range slv2Copy {
		if addedIdle >= maxIdleStreamAltCoins {
			break
		}
		if !desiredSet[sym] {
			addSym(sym)
			addedIdle++
		}
	}
	slices.Sort(desired)

	publicNeeded := len(activeList) > 0
	publicAlive := !publicNeeded || e.publicDynStream != nil
	streamAlive := publicAlive && e.marketDynStream != nil && (e.streamCtx == nil || e.streamCtx.Err() == nil)

	e.statesMu.Lock()
	unchanged := slices.Equal(prevStream, desired) && slices.Equal(prevActive, activeList) && streamAlive
	for sym := range e.activeStates {
		if !desiredSet[sym] {
			delete(e.activeStates, sym)
		}
	}
	for _, sym := range desired {
		if _, exists := e.activeStates[sym]; !exists {
			e.filtersMu.RLock()
			ef := e.exchangeFilters[sym]
			e.filtersMu.RUnlock()
			e.activeStates[sym] = model.NewSymbolState(sym, ef, 16, 16)
		}
	}
	e.lastStreamSymbols = desired
	e.lastActiveStreamSymbols = activeList
	e.statesMu.Unlock()

	if unchanged || ctx == nil || ctx.Err() != nil || e.cfg == nil || e.cfg.WSPublicURL == "" {
		return
	}
	e.applyMarketStreamUpdateLocked(ctx, activeList, desired)
}

func buildMarketStreamSubscriptions(symbols []string, includeAggTrade bool) (publicStreams, marketStreams []string) {
	seen := make(map[string]bool, len(symbols)+1)
	all := make([]string, 0, len(symbols)+1)
	addSym := func(sym string) {
		up := strings.ToUpper(strings.TrimSpace(sym))
		if up == "" || seen[up] {
			return
		}
		seen[up] = true
		all = append(all, up)
	}
	addSym(BenchmarkSymbol)
	for _, s := range symbols {
		addSym(s)
	}
	for _, sym := range all {
		lower := strings.ToLower(sym)
		publicStreams = append(publicStreams, fmt.Sprintf("%s@bookTicker", lower))
		marketStreams = append(marketStreams, fmt.Sprintf("%s@markPrice@1s", lower))
		if includeAggTrade {
			marketStreams = append(marketStreams, fmt.Sprintf("%s@aggTrade", lower))
		}
	}
	return publicStreams, marketStreams
}

// buildTieredMarketStreamSubscriptions subscribes heavy orderbook/tick streams (@bookTicker, @aggTrade)
// only for actively traded/monitored symbols, while keeping lightweight @markPrice@1s for display/benchmark symbols.
func buildTieredMarketStreamSubscriptions(activeSymbols, displaySymbols []string, includeAggTrade bool) (publicStreams, marketStreams []string) {
	activeSeen := make(map[string]bool, len(activeSymbols))
	active := make([]string, 0, len(activeSymbols))
	for _, s := range activeSymbols {
		up := strings.ToUpper(strings.TrimSpace(s))
		if up == "" || activeSeen[up] {
			continue
		}
		activeSeen[up] = true
		active = append(active, up)
	}

	displaySeen := make(map[string]bool, len(displaySymbols)+1)
	idle := make([]string, 0, len(displaySymbols)+1)
	addIdle := func(s string) {
		up := strings.ToUpper(strings.TrimSpace(s))
		if up == "" || activeSeen[up] || displaySeen[up] {
			return
		}
		displaySeen[up] = true
		idle = append(idle, up)
	}
	addIdle(BenchmarkSymbol)
	for _, s := range displaySymbols {
		addIdle(s)
	}

	for _, sym := range active {
		lower := strings.ToLower(sym)
		publicStreams = append(publicStreams, fmt.Sprintf("%s@bookTicker", lower))
		marketStreams = append(marketStreams, fmt.Sprintf("%s@markPrice@1s", lower))
		if includeAggTrade {
			marketStreams = append(marketStreams, fmt.Sprintf("%s@aggTrade", lower))
		}
	}
	for _, sym := range idle {
		lower := strings.ToLower(sym)
		marketStreams = append(marketStreams, fmt.Sprintf("%s@markPrice@1s", lower))
	}
	return publicStreams, marketStreams
}

// applyMarketStreamUpdateLocked must be called with e.streamMu held.
func (e *BotEngine) applyMarketStreamUpdateLocked(parentCtx context.Context, activeSymbols, displaySymbols []string) {
	opCtx := parentCtx
	if opCtx == nil {
		if e.rootCtx != nil {
			opCtx = e.rootCtx
		} else {
			opCtx = context.Background()
		}
	}
	if opCtx.Err() != nil {
		return
	}
	lifeCtx := e.rootCtx
	if lifeCtx == nil {
		if _, hasDeadline := opCtx.Deadline(); hasDeadline {
			lifeCtx = context.Background()
		} else {
			lifeCtx = opCtx
		}
	}
	if lifeCtx.Err() != nil {
		return
	}
	includeAggTrade := e.cfg == nil || e.cfg.DryRun
	publicStreams, marketStreams := buildTieredMarketStreamSubscriptions(activeSymbols, displaySymbols, includeAggTrade)

	needPublic := len(publicStreams) > 0
	hasPublic := e.publicDynStream != nil
	streamAlive := e.marketDynStream != nil && e.streamCancel != nil && (e.streamCtx == nil || e.streamCtx.Err() == nil)
	if streamAlive && needPublic == hasPublic {
		var pubErr error
		if needPublic {
			pubErr = e.publicDynStream.UpdateStreams(opCtx, publicStreams)
		}
		mktErr := e.marketDynStream.UpdateStreams(opCtx, marketStreams)
		if pubErr == nil && mktErr == nil {
			return
		}
		slog.Warn("differential WS update failed, falling back to clean stream restart", "pubErr", pubErr, "mktErr", mktErr)
	}

	if e.streamCancel != nil {
		e.streamCancel()
	}

	streamCtx, cancel := context.WithCancel(lifeCtx)
	e.streamCtx = streamCtx
	publicCtx, publicCancel := context.WithCancel(streamCtx)
	marketCtx, marketCancel := context.WithCancel(streamCtx)
	e.streamCancel = func() {
		publicCancel()
		marketCancel()
		cancel()
	}

	handlers := ws.EventHandlers{
		OnBookTicker: func(symbol string, bestBid, bestAsk float64, now time.Time) {
			e.statesMu.RLock()
			st := e.activeStates[symbol]
			e.statesMu.RUnlock()
			if st != nil {
				st.Mu.Lock()
				st.BestBid = bestBid
				st.BestAsk = bestAsk
				st.BookUpdatedAt = now
				st.Mu.Unlock()
			}
			// Jangan kirim cached markPrice dari OnBookTicker agar MarkUpdatedAt hanya diperbarui oleh stream @markPrice@1s.
			e.broker.OnRealtimeTick(symbol, bestBid, bestAsk, 0, 0, 0, false, now)
		},
		OnAggTrade: func(symbol string, tradePrice, tradeQty float64, isBuyerMaker bool, now time.Time) {
			e.statesMu.RLock()
			st := e.activeStates[symbol]
			e.statesMu.RUnlock()
			var bestBid, bestAsk float64
			if st != nil {
				st.Mu.Lock()
				bestBid = st.BestBid
				bestAsk = st.BestAsk
				st.Mu.Unlock()
			}
			e.broker.OnRealtimeTick(symbol, bestBid, bestAsk, 0, tradePrice, tradeQty, isBuyerMaker, now)
		},
		OnMarkPrice: func(symbol string, markPrice, fundingRate float64, now time.Time) {
			e.statesMu.RLock()
			st := e.activeStates[symbol]
			e.statesMu.RUnlock()
			var bestBid, bestAsk float64
			if st != nil {
				st.Mu.Lock()
				st.MarkPrice = markPrice
				st.MarkPriceUpdatedAt = now
				if !math.IsNaN(fundingRate) && !math.IsInf(fundingRate, 0) {
					st.FundingRate = fundingRate
					st.FundingUpdatedAt = now
				}
				bestBid = st.BestBid
				bestAsk = st.BestAsk
				st.Mu.Unlock()
			}
			e.broker.OnRealtimeTick(symbol, bestBid, bestAsk, markPrice, 0, 0, false, now)
			if e.actorBroker != nil {
				e.actorBroker.ApplyFundingTick(symbol, markPrice, fundingRate, now)
			} else if e.dryRunBroker != nil {
				e.dryRunBroker.ApplyFundingTick(symbol, markPrice, fundingRate, now)
			}
		},
	}

	if len(publicStreams) > 0 {
		publicMgr := ws.NewStreamManager(handlers)
		publicMgr.NowFn = e.exchangeNow
		publicMgr.IdleTimeout = 30 * time.Second
		publicMgr.PingInterval = 15 * time.Second
		publicMgr.PingTimeout = 6 * time.Second
		publicDyn := ws.NewShardedDynamicStream(publicMgr, e.cfg.WSPublicURL, publicStreams, maxBookTickerStreamsPerConn)
		e.publicDynStream = publicDyn
		e.streamWg.Add(1)
		go func() {
			defer e.streamWg.Done()
			publicDyn.Start(publicCtx)
		}()
	} else {
		e.publicDynStream = nil
	}

	marketMgr := ws.NewStreamManager(handlers)
	marketMgr.NowFn = e.exchangeNow
	marketDyn := ws.NewShardedDynamicStream(marketMgr, e.cfg.WSMarketURL, marketStreams, maxMarketStreamsPerConn)
	e.marketDynStream = marketDyn
	e.streamWg.Add(1)
	go func() {
		defer e.streamWg.Done()
		marketDyn.Start(marketCtx)
	}()
}

func (e *BotEngine) maxBookStalenessDuration() time.Duration {
	if e != nil && e.cfg != nil && e.cfg.MaxBookStaleness > 0 {
		return e.cfg.MaxBookStaleness
	}
	return 15 * time.Second
}

func (e *BotEngine) getBestQuote(symbol string) (float64, float64, bool) {
	e.statesMu.RLock()
	st := e.activeStates[symbol]
	e.statesMu.RUnlock()
	if st == nil {
		return 0, 0, false
	}
	maxStale := e.maxBookStalenessDuration()

	st.Mu.Lock()
	bid := st.BestBid
	ask := st.BestAsk
	updatedAt := st.BookUpdatedAt
	st.Mu.Unlock()

	if bid <= 0 || ask <= 0 || updatedAt.IsZero() {
		return 0, 0, false
	}
	if maxStale > 0 && e.exchangeNow().Sub(updatedAt) > maxStale {
		return 0, 0, false
	}
	return bid, ask, true
}

func (e *BotEngine) runUserDataStreamSupervisor(ctx context.Context) {
	for {
		select {
		case <-ctx.Done():
			return
		default:
		}

		listenKey, err := e.client.CreateListenKey(ctx)
		if err != nil {
			slog.Error("failed to create user data stream listenKey; retrying in 5s", "err", err)
			select {
			case <-ctx.Done():
				return
			case <-time.After(5 * time.Second):
				continue
			}
		}

		maskedKey := listenKey
		if len(listenKey) > 12 {
			maskedKey = listenKey[:6] + "..." + listenKey[len(listenKey)-4:]
		}
		slog.Info("user data stream listenKey created", "listenKey", maskedKey)

		sessionCtx, sessionCancel := context.WithCancel(ctx)
		var sessionWg sync.WaitGroup

		sessionWg.Add(1)
		go func() {
			defer sessionWg.Done()
			ticker := time.NewTicker(30 * time.Minute)
			defer ticker.Stop()
			for {
				select {
				case <-sessionCtx.Done():
					return
				case <-ticker.C:
					if err := e.client.KeepAliveListenKey(sessionCtx); err != nil {
						slog.Warn("failed to keepalive listenKey; cycling user stream session...", "err", err)
						sessionCancel()
						return
					}
				}
			}
		}()

		userStreamURL := ws.BuildUserDataStreamURL(e.cfg.WSPrivateBaseURL, listenKey, e.cfg.Env == config.EnvMainnet)
		handlers := ws.EventHandlers{
			OnOrderTradeUpdateDetailed: func(evt model.OrderTradeUpdateEvent) {
				if e.actorBroker != nil {
					e.actorBroker.HandleUserDataOrderUpdateDetailed(evt)
				} else if e.liveBroker != nil {
					e.liveBroker.HandleUserDataOrderUpdateDetailed(evt)
				}
			},
			OnAccountUpdateEvent: func(evt model.AccountUpdateEvent) {
				var breakerTripped bool
				var weekBreakerTripped bool
				var recoveryFailed bool
				var weekStartEpoch int64
				effEq := evt.WalletBalance.Add(evt.UnrealizedPnL)
				startEquity := effEq
				weekStartEq := effEq
				if e.actorBroker != nil {
					e.actorBroker.HandleAccountUpdateEvent(evt)
					rs := e.actorBroker.GetRiskStateSnapshot()
					breakerTripped = rs.DailyBreakerTripped
					weekBreakerTripped = rs.WeeklyBreakerTripped
					recoveryFailed = rs.RecoveryFailed
					weekStartEpoch = rs.WeekStartEpochDay
					effEq = rs.EffectiveEquity
					if rs.SessionStartEquity.GreaterThan(decimal.Zero) {
						startEquity = rs.SessionStartEquity
					}
					if rs.WeekStartEquity.GreaterThan(decimal.Zero) {
						weekStartEq = rs.WeekStartEquity
					}
				} else if e.liveBroker != nil {
					e.liveBroker.HandleAccountUpdateEvent(evt)
					e.liveBroker.Mu.Lock()
					breakerTripped = e.liveBroker.CircuitBreakerTripped
					weekBreakerTripped = e.liveBroker.WeeklyBreakerTripped
					recoveryFailed = e.liveBroker.RiskStateRecoveryFailed
					weekStartEpoch = e.liveBroker.WeekStartEpochDayUTC
					effEq = e.liveBroker.WalletBalanceUSDT.Add(e.liveBroker.UnrealizedPnLUSDT)
					startEquity = effEq
					if e.liveBroker.SessionStartEquityUSDT.GreaterThan(decimal.Zero) {
						startEquity = e.liveBroker.SessionStartEquityUSDT
					}
					if e.liveBroker.WeekStartEquityUSDT.GreaterThan(decimal.Zero) {
						weekStartEq = e.liveBroker.WeekStartEquityUSDT
					}
					e.liveBroker.Mu.Unlock()
				}
				if recoveryFailed {
					return
				}
				evtTime := evt.EventTime.UTC()
				if evtTime.IsZero() {
					evtTime = time.Now().UTC()
				}
				liveMode := e.storageMode()
				epochDay := evtTime.Unix() / 86400
				if epochDay > 0 && startEquity.GreaterThan(decimal.Zero) {
					_ = e.repo.SaveDailyStateForMode(ctx, liveMode, epochDay, startEquity, effEq, breakerTripped)
				}
				if weekStartEpoch <= 0 {
					weekStartEpoch = strategy.UTCWeekStartEpochDay(evtTime)
				}
				if weekStartEpoch > 0 && weekStartEq.GreaterThan(decimal.Zero) {
					_ = e.repo.SaveWeeklyStateForMode(ctx, liveMode, weekStartEpoch, weekStartEq, effEq, weekBreakerTripped)
				}
			},
			OnAlgoOrderUpdate: func(evt model.AlgoOrderUpdateEvent) {
				if e.actorBroker != nil {
					e.actorBroker.HandleAlgoOrderUpdate(evt)
				} else if e.liveBroker != nil {
					e.liveBroker.HandleAlgoOrderUpdate(evt)
				}
			},
			OnConnected: func() {
				if e.actorBroker != nil {
					sessionWg.Add(1)
					go func() {
						defer sessionWg.Done()
						rCtx, rCancel := context.WithTimeout(sessionCtx, 8*time.Second)
						defer rCancel()
						if err := e.actorBroker.RefreshAccount(rCtx); err != nil {
							slog.Warn("user stream reconnect actor account reconciliation failed", "err", err)
						}
					}()
					return
				}
				if e.liveBroker == nil {
					return
				}
				sessionWg.Add(1)
				go func() {
					defer sessionWg.Done()
					rCtx, rCancel := context.WithTimeout(sessionCtx, 8*time.Second)
					defer rCancel()
					if err := e.liveBroker.RefreshAccount(rCtx); err != nil {
						slog.Warn("user stream reconnect account reconciliation failed", "err", err)
					}
				}()
			},
			OnListenKeyExpired: func() {
				slog.Warn("user data stream received listenKeyExpired, restarting session")
				sessionCancel()
			},
		}

		streamMgr := ws.NewStreamManager(handlers)
		streamMgr.MaxConsecutiveDialFailures = 5
		streamMgr.StartSupervisedStream(sessionCtx, userStreamURL)

		sessionCancel()
		sessionWg.Wait()
		delCtx, delCancel := context.WithTimeout(context.Background(), 5*time.Second)
		_ = e.client.DeleteListenKey(delCtx, listenKey)
		delCancel()
	}
}
