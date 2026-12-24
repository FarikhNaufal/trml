package main

import (
	"context"
	"fmt"
	"log/slog"
	"strings"
	"time"

	"github.com/shopspring/decimal"
	"trml/internal/broker"
	"trml/internal/broker/protection"
	"trml/internal/config"
	"trml/internal/exchange"
	"trml/internal/model"
	"trml/internal/storage"
	"trml/internal/strategy"
)

func storedPositionMatchesExchange(sp storage.StoredLivePosition, actualSide model.Side, exQty, exEntry decimal.Decimal) (bool, string) {
	if sp.Side != "" && model.Side(sp.Side) != actualSide {
		return false, fmt.Sprintf("side mismatch (stored=%s exchange=%s)", sp.Side, actualSide)
	}
	if sp.Qty.LessThanOrEqual(decimal.Zero) || exQty.LessThanOrEqual(decimal.Zero) {
		return false, fmt.Sprintf("invalid quantity (stored=%s exchange=%s)", sp.Qty, exQty)
	}
	if sp.EntryPrice.LessThanOrEqual(decimal.Zero) || exEntry.LessThanOrEqual(decimal.Zero) {
		return false, fmt.Sprintf("missing entry price (stored=%s exchange=%s)", sp.EntryPrice, exEntry)
	}
	relDelta, _ := exEntry.Sub(sp.EntryPrice).Abs().Div(sp.EntryPrice).Float64()
	if relDelta > 0.001 {
		return false, fmt.Sprintf("entry price changed (stored=%s exchange=%s)", sp.EntryPrice, exEntry)
	}
	return true, ""
}

func pendingExitMatchesExchangePosition(sp storage.StoredLivePosition, ep exchange.PositionRiskResponse, actualSide model.Side) (bool, string) {
	if strings.TrimSpace(sp.PendingExitReason) == "" {
		return false, ""
	}
	exQty := ep.PositionAmt.Abs()
	if matchOK, reason := storedPositionMatchesExchange(sp, actualSide, exQty, ep.EntryPrice); !matchOK {
		return false, reason
	}
	if exQty.GreaterThan(sp.Qty) {
		return false, fmt.Sprintf("quantity increased or invalid (stored=%s exchange=%s)", sp.Qty, exQty)
	}
	return true, ""
}

func (e *BotEngine) preloadExchangeFiltersAtBoot(ctx context.Context) {
	if e == nil || e.client == nil {
		return
	}
	var filters map[string]model.ExchangeFilter
	var err error
	for attempt := 1; attempt <= 2; attempt++ {
		fCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
		filters, err = e.client.FetchExchangeInfo(fCtx)
		cancel()
		if err == nil && len(filters) > 0 {
			break
		}
		if attempt < 2 {
			time.Sleep(300 * time.Millisecond)
		}
	}
	if err != nil {
		slog.Warn("boot: failed to preload exchange filters before live reconciliation", "err", err)
		return
	}
	e.filtersMu.Lock()
	e.exchangeFilters = filters
	e.filtersMu.Unlock()
	slog.Info("boot: preloaded exchange filters before live reconciliation", "count", len(filters))
}

func isBotManagedAlgoClientID(clientID string) bool {
	c := strings.TrimSpace(clientID)
	for _, prefix := range []string{"ALGO_SL_", "ALGOSL_R_", "ALGO_TP_", "live_sl"} {
		if strings.HasPrefix(c, prefix) {
			return true
		}
	}
	return false
}

func (e *BotEngine) sweepFlatOrphanBotAlgoOrders(ctx context.Context, activeOnExchange map[string]exchange.PositionRiskResponse) {
	if e == nil || e.client == nil {
		return
	}
	sCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
	algoOrds, err := e.client.GetOpenAlgoOrders(sCtx, "")
	cancel()
	if err != nil {
		slog.Warn("reconcile: failed to sweep open algo orders for flat symbols", "err", err)
		return
	}
	for _, ao := range algoOrds {
		if ao.AlgoID == 0 || !isBotManagedAlgoClientID(ao.ClientAlgoID) {
			continue
		}
		if _, hasPos := activeOnExchange[ao.Symbol]; hasPos {
			continue
		}
		if e.liveBroker != nil && e.liveBroker.HasActiveOrderOrPosition(ao.Symbol) {
			continue
		}
		cCtx, cCancel := context.WithTimeout(ctx, 5*time.Second)
		if cErr := e.client.CancelAlgoOrder(cCtx, ao.Symbol, ao.AlgoID); cErr != nil {
			slog.Warn("reconcile: failed to cancel leftover flat bot algo order",
				"symbol", ao.Symbol, "algoID", ao.AlgoID, "clientAlgoID", ao.ClientAlgoID, "err", cErr)
		} else {
			slog.Info("reconcile: canceled leftover flat bot algo order",
				"symbol", ao.Symbol, "algoID", ao.AlgoID, "clientAlgoID", ao.ClientAlgoID)
		}
		cCancel()
	}
}

func (e *BotEngine) reconcileLivePositionsAtBoot(ctx context.Context, repo storage.Repository) {
	liveMode := e.storageMode()
	e.liveBroker.SetSuppressPositionPersistence(true)
	defer e.liveBroker.SetSuppressPositionPersistence(false)

	if !e.cfg.ResetPeakEquityOnBoot {
		if peakEq, peakHit, okState, errState := repo.GetPeakStateForMode(ctx, liveMode); errState != nil {
			e.latchRiskStateRecoveryFailure("live_peak_state", errState)
		} else if okState {
			if peakEq.GreaterThan(decimal.Zero) {
				e.liveBroker.SetPeakEffectiveEquityUSDT(peakEq)
			}
			if peakHit {
				e.liveBroker.Mu.Lock()
				e.liveBroker.PeakBreakerTripped = true
				e.liveBroker.Mu.Unlock()
				slog.Warn("restored latched LIVE peak drawdown kill-switch from database (manual RESET_PEAK_EQUITY_ON_BOOT=true required to clear)",
					"mode", liveMode, "peakEquity", peakEq)
			}
		}
		if peakEq, okPeak, errPeak := repo.GetPeakEquityForMode(ctx, liveMode); errPeak != nil {
			e.latchRiskStateRecoveryFailure("live_peak_equity", errPeak)
		} else if okPeak {
			e.liveBroker.SetPeakEffectiveEquityUSDT(peakEq)
		}
	} else {
		e.liveBroker.Mu.Lock()
		e.liveBroker.PeakBreakerTripped = false
		e.liveBroker.Mu.Unlock()
		if errReset := repo.ResetPeakStateForMode(ctx, liveMode); errReset != nil {
			slog.Warn("failed to reset LIVE peak drawdown kill-switch state in database", "mode", liveMode, "err", errReset)
		}
	}
	slog.Info("reconciling live open positions with Binance exchange...")
	// Load persisted positions from SQLite BEFORE RefreshAccount so temporary REST-adopted snapshots
	// never overwrite stored StrategyID, initial SL, or PendingExit metadata.
	storedLivePositions, storedPositionsLoadErr := repo.GetAllLivePositions(ctx)
	if storedPositionsLoadErr != nil {
		slog.Error("failed to load stored live positions from database; holding new entries fail-closed and disabling orphan auto-close", "err", storedPositionsLoadErr)
		e.latchRiskStateRecoveryFailure("live_boot_load_positions", storedPositionsLoadErr)
	}
	storedIntents, intentLoadErr := repo.GetAllLiveEntryIntents(ctx)
	if intentLoadErr != nil {
		slog.Warn("reconcile: failed to load durable live entry intents", "err", intentLoadErr)
	}
	latestIntentBySymSide := make(map[string]storage.StoredLiveEntryIntent, len(storedIntents))
	nowBoot := time.Now().UTC()
	for _, it := range storedIntents {
		if !it.CreatedAt.IsZero() && nowBoot.Sub(it.CreatedAt) > 24*time.Hour {
			continue
		}
		key := it.Symbol + "|" + it.Side
		prev, ok := latestIntentBySymSide[key]
		if !ok || it.CreatedAt.After(prev.CreatedAt) {
			latestIntentBySymSide[key] = it
		}
	}

	initCtx, initCancel := context.WithTimeout(ctx, 10*time.Second)
	if err := e.liveBroker.RefreshAccount(initCtx); err != nil {
		slog.Error("failed to seed initial live account balance via REST; holding new entries fail-closed", "err", err)
		e.latchRiskStateRecoveryFailure("live_boot_refresh_account", err)
	} else {
		e.liveBroker.Mu.Lock()
		sDay := e.liveBroker.SessionStartEpochDay
		sEq := e.liveBroker.SessionStartEquityUSDT
		effEq := e.liveBroker.WalletBalanceUSDT.Add(e.liveBroker.UnrealizedPnLUSDT)
		breaker := e.liveBroker.CircuitBreakerTripped
		recoveryFailed := e.liveBroker.RiskStateRecoveryFailed
		e.liveBroker.Mu.Unlock()
		if !recoveryFailed && sDay > 0 && sEq.GreaterThan(decimal.Zero) {
			_ = repo.SaveDailyStateForMode(ctx, liveMode, sDay, sEq, effEq, breaker)
		}
	}
	initCancel()

	var exchangePositions []exchange.PositionRiskResponse
	var err error
	for attempt := 1; attempt <= 2; attempt++ {
		posCtx, posCancel := context.WithTimeout(ctx, 10*time.Second)
		exchangePositions, err = e.client.GetPositionRisk(posCtx, "")
		posCancel()
		if err == nil {
			break
		}
		if attempt < 2 {
			time.Sleep(500 * time.Millisecond)
		}
	}
	if err != nil {
		slog.Error("failed to fetch position risk from Binance at boot reconciliation after retries; holding new entries fail-closed while keeping protections active", "err", err)
		e.latchRiskStateRecoveryFailure("live_boot_position_risk", err)
		storedSymSet := make(map[string]bool, len(storedLivePositions))
		for _, sp := range storedLivePositions {
			storedSymSet[sp.Symbol] = true
			e.liveBroker.Mu.Lock()
			liveQty := e.liveBroker.ActivePositions[sp.Symbol]
			liveSide := e.liveBroker.PositionSides[sp.Symbol]
			liveEntry := e.liveBroker.PositionEntryPrices[sp.Symbol]
			e.liveBroker.Mu.Unlock()
			if liveQty.GreaterThan(decimal.Zero) {
				if matchOK, mismatchReason := storedPositionMatchesExchange(sp, liveSide, liveQty, liveEntry); !matchOK {
					slog.Warn("reconcile: skipping stale DB position during GetPositionRisk fallback because fresher exchange account snapshot disagrees",
						"symbol", sp.Symbol, "storedSide", sp.Side, "exchangeSide", liveSide,
						"storedQty", sp.Qty, "exchangeQty", liveQty, "storedEntry", sp.EntryPrice, "exchangeEntry", liveEntry,
						"mismatch", mismatchReason)
					continue
				}
				if sp.PendingExitReason != "" {
					signedLive := liveQty
					if liveSide == model.SideShort {
						signedLive = liveQty.Neg()
					}
					if okPend, pendReason := pendingExitMatchesExchangePosition(sp, exchange.PositionRiskResponse{PositionAmt: signedLive, EntryPrice: liveEntry}, liveSide); !okPend {
						slog.Warn("reconcile: discarding stale pending exit during GetPositionRisk fallback",
							"symbol", sp.Symbol, "reason", sp.PendingExitReason, "mismatch", pendReason)
						sp.PendingExitReason = ""
						sp.PendingExitStrategyID = ""
						sp.PendingExitSide = ""
						sp.PendingExitClientOrderID = ""
					}
				}
			}
			restoreQty := sp.Qty
			restoreEntry := sp.EntryPrice
			if liveQty.GreaterThan(decimal.Zero) {
				restoreQty = liveQty
				if liveEntry.GreaterThan(decimal.Zero) {
					restoreEntry = liveEntry
				}
			}
			e.liveBroker.RestoreOpenPosition(&broker.LiveOpenPosition{
				Symbol:                   sp.Symbol,
				Side:                     model.Side(sp.Side),
				StrategyID:               sp.StrategyID,
				Qty:                      restoreQty,
				InitialQty:               sp.InitialQty,
				ProtectedQty:             sp.Qty,
				EntryPrice:               restoreEntry,
				SLOrderID:                sp.SLOrderID,
				SLClientAlgoID:           sp.SLClientAlgoID,
				SLPrice:                  sp.SLPrice,
				InitialSLPrice:           sp.InitialSLPrice,
				TPOrderID:                sp.TPOrderID,
				TPClientAlgoID:           sp.TPClientAlgoID,
				TPPrice:                  sp.TPPrice,
				TP1Price:                 sp.TP1Price,
				TP1OrderID:               sp.TP1OrderID,
				TP1ClientOrderID:         sp.TP1ClientOrderID,
				IsTP1Hit:                 sp.IsTP1Hit,
				ATRAtEntry:               sp.ATRAtEntry,
				ProtectionTier:           sp.ProtectionTier,
				SignalAuditID:            sp.SignalAuditID,
				OpenTime:                 sp.OpenedAt,
				MaxMAE:                   sp.MaxMAE,
				MaxMFE:                   sp.MaxMFE,
				PeakPrice:                sp.PeakPrice,
				UpdatedAt:                sp.UpdatedAt,
				PendingExitReason:        sp.PendingExitReason,
				PendingExitStrategyID:    sp.PendingExitStrategyID,
				PendingExitSide:          model.Side(sp.PendingExitSide),
				PendingExitClientOrderID: sp.PendingExitClientOrderID,
			})
		}
		e.liveBroker.Mu.Lock()
		for sym, qty := range e.liveBroker.ActivePositions {
			if qty.GreaterThan(decimal.Zero) && !storedSymSet[sym] {
				if _, hasProt := e.liveBroker.Protections[sym]; !hasProt {
					side := e.liveBroker.PositionSides[sym]
					e.liveBroker.Protections[sym] = &model.LivePositionProtection{
						Symbol:     sym,
						Side:       side,
						SLStatus:   model.ProtectionFailed,
						InitialQty: qty,
					}
				}
			}
		}
		e.liveBroker.Mu.Unlock()
		e.liveBroker.SetSuppressPositionPersistence(false)
		return
	}

	storedMap := make(map[string]storage.StoredLivePosition, len(storedLivePositions))
	knownClientIDs := make(map[string]bool, len(storedLivePositions)*3)
	for _, sp := range storedLivePositions {
		storedMap[sp.Symbol] = sp
		if sp.TP1ClientOrderID != "" {
			knownClientIDs[sp.TP1ClientOrderID] = true
		}
		if sp.SLClientAlgoID != "" {
			knownClientIDs[sp.SLClientAlgoID] = true
		}
		if sp.TPClientAlgoID != "" {
			knownClientIDs[sp.TPClientAlgoID] = true
		}
	}

	ctxOpen, cancelOpen := context.WithTimeout(ctx, 15*time.Second)
	allOpenOrders, errOpen := e.client.GetOpenOrders(ctxOpen, "")
	cancelOpen()
	if errOpen != nil {
		slog.Error("failed to fetch open orders from Binance at boot reconciliation; holding new entries fail-closed", "err", errOpen)
		e.latchRiskStateRecoveryFailure("live_boot_open_orders", errOpen)
	}
	if errOpen == nil && len(allOpenOrders) > 0 {
		for _, ord := range allOpenOrders {
			if !model.IsTRMLClientOrderID(ord.ClientOrderID) && !knownClientIDs[ord.ClientOrderID] {
				slog.Warn("reconcile: skipping unmanaged open order at boot (not owned by TRML)",
					"symbol", ord.Symbol, "orderID", ord.OrderID, "clientOrderID", ord.ClientOrderID, "type", ord.Type)
				continue
			}
			if !ord.ReduceOnly && ord.Type != "STOP_MARKET" && ord.Type != "STOP" && ord.Type != "TAKE_PROFIT_MARKET" {
				ctxCancel, cancelC := context.WithTimeout(ctx, 5*time.Second)
				cancelErr := e.client.CancelOrder(ctxCancel, ord.Symbol, ord.OrderID, ord.ClientOrderID)
				cancelC()
				if cancelErr != nil {
					shouldAdopt := true
					ordSide := model.SideLong
					if ord.Side == "SELL" {
						ordSide = model.SideShort
					}
					tQty, _ := decimal.NewFromString(ord.OrigQty)
					cQty, _ := decimal.NewFromString(ord.ExecutedQty)
					lPrice, _ := decimal.NewFromString(ord.Price)
					ordStatus := model.StatusNew
					switch ord.Status {
					case "PARTIALLY_FILLED":
						ordStatus = model.StatusPartiallyFilled
					case "FILLED":
						ordStatus = model.StatusFilled
					}
					if ord.ClientOrderID != "" {
						ctxQ, cancelQ := context.WithTimeout(ctx, 5*time.Second)
						qRec, qErr := e.client.QueryOrder(ctxQ, ord.Symbol, ord.ClientOrderID)
						cancelQ()
						if qErr == nil && qRec != nil {
							if qRec.Status == model.StatusFilled || qRec.Status == model.StatusCanceled || qRec.Status == model.StatusExpired || qRec.Status == model.StatusRejected {
								shouldAdopt = false
							} else {
								ordStatus = qRec.Status
								cQty = qRec.CumulativeFilledQty
							}
						}
					}
					if shouldAdopt {
						adopted := &model.LiveOrderRecord{
							ClientOrderID:       ord.ClientOrderID,
							ExchangeOrderID:     ord.OrderID,
							Symbol:              ord.Symbol,
							Side:                ordSide,
							TargetQty:           tQty,
							CumulativeFilledQty: cQty,
							LimitPrice:          lPrice,
							Status:              ordStatus,
							IsEntry:             true,
							CreatedAt:           time.UnixMilli(ord.Time).UTC(),
						}
						if sp, hasStored := storedMap[ord.Symbol]; hasStored {
							adopted.StrategyID = sp.StrategyID
							adopted.SLPrice = sp.SLPrice
							adopted.InitialSLPrice = sp.InitialSLPrice
							adopted.TPPrice = sp.TPPrice
							adopted.TP1Price = sp.TP1Price
							adopted.ATRAtEntry = sp.ATRAtEntry
						}
						e.liveBroker.AdoptPendingEntryRecord(adopted)
					}
				}
			}
		}
	}

	var freshPositions []exchange.PositionRiskResponse
	var errFresh error
	for attempt := 1; attempt <= 2; attempt++ {
		ctxPos, cancelPos := context.WithTimeout(ctx, 10*time.Second)
		freshPositions, errFresh = e.client.GetPositionRisk(ctxPos, "")
		cancelPos()
		if errFresh == nil {
			exchangePositions = freshPositions
			break
		}
		if attempt < 2 {
			time.Sleep(200 * time.Millisecond)
		}
	}
	if errFresh != nil {
		slog.Error("reconcile: failed to refresh GetPositionRisk after open-order cleanup; holding new entries fail-closed while reconciling cached inventory",
			"err", errFresh)
		e.latchRiskStateRecoveryFailure("live_boot_position_risk_refresh", errFresh)
	}

	activeOnExchange := make(map[string]exchange.PositionRiskResponse)
	for _, ep := range exchangePositions {
		if ep.PositionAmt.Abs().GreaterThan(decimal.Zero) {
			activeOnExchange[ep.Symbol] = ep
		}
	}

	for sym, sp := range storedMap {
		if ep, exists := activeOnExchange[sym]; exists {
			actualSide := model.SideLong
			if ep.PositionAmt.IsNegative() {
				actualSide = model.SideShort
			}
			exQty := ep.PositionAmt.Abs()
			if matchOK, mismatchReason := storedPositionMatchesExchange(sp, actualSide, exQty, ep.EntryPrice); !matchOK {
				slog.Warn("reconcile: stored position identity mismatches live exchange position; detaching stale metadata and reconciling via orphan policy",
					"symbol", sym, "storedSide", sp.Side, "exchangeSide", actualSide,
					"storedQty", sp.Qty, "exchangeQty", exQty, "storedEntry", sp.EntryPrice, "exchangeEntry", ep.EntryPrice,
					"mismatch", mismatchReason)
				for _, algoID := range []int64{sp.SLOrderID, sp.TPOrderID} {
					if algoID != 0 {
						ctxC, cancelC := context.WithTimeout(ctx, 5*time.Second)
						_ = e.client.CancelAlgoOrder(ctxC, sym, algoID)
						cancelC()
					}
				}
				if sp.TP1OrderID != 0 {
					ctxC, cancelC := context.WithTimeout(ctx, 5*time.Second)
					_ = e.client.CancelOrder(ctxC, sym, sp.TP1OrderID, sp.TP1ClientOrderID)
					cancelC()
				}
				e.liveBroker.ClearSymbolState(sym)
				delete(storedMap, sym)
				if delErr := repo.DeleteLivePosition(ctx, sym); delErr != nil {
					slog.Error("reconcile: failed to delete mismatched stale live position from database", "symbol", sym, "err", delErr)
				}
				continue
			}
			if sp.PendingExitReason != "" {
				if matchOK, mismatchReason := pendingExitMatchesExchangePosition(sp, ep, actualSide); !matchOK {
					slog.Warn("reconcile: discarding persisted pending strategy exit because exchange position identity changed",
						"symbol", sym, "reason", sp.PendingExitReason, "mismatch", mismatchReason)
					sp.PendingExitReason = ""
					sp.PendingExitStrategyID = ""
					sp.PendingExitSide = ""
					sp.PendingExitClientOrderID = ""
				}
			}
			e.liveBroker.RestoreOpenPosition(&broker.LiveOpenPosition{
				Symbol:                   sp.Symbol,
				Side:                     actualSide,
				StrategyID:               sp.StrategyID,
				Qty:                      exQty,
				InitialQty:               sp.InitialQty,
				ProtectedQty:             sp.Qty,
				EntryPrice:               ep.EntryPrice,
				SLOrderID:                sp.SLOrderID,
				SLClientAlgoID:           sp.SLClientAlgoID,
				SLPrice:                  sp.SLPrice,
				InitialSLPrice:           sp.InitialSLPrice,
				TPOrderID:                sp.TPOrderID,
				TPClientAlgoID:           sp.TPClientAlgoID,
				TPPrice:                  sp.TPPrice,
				TP1Price:                 sp.TP1Price,
				TP1OrderID:               sp.TP1OrderID,
				TP1ClientOrderID:         sp.TP1ClientOrderID,
				IsTP1Hit:                 sp.IsTP1Hit,
				ATRAtEntry:               sp.ATRAtEntry,
				ProtectionTier:           sp.ProtectionTier,
				SignalAuditID:            sp.SignalAuditID,
				OpenTime:                 sp.OpenedAt,
				MaxMAE:                   sp.MaxMAE,
				MaxMFE:                   sp.MaxMFE,
				PeakPrice:                sp.PeakPrice,
				UpdatedAt:                sp.UpdatedAt,
				PendingExitReason:        sp.PendingExitReason,
				PendingExitStrategyID:    sp.PendingExitStrategyID,
				PendingExitSide:          model.Side(sp.PendingExitSide),
				PendingExitClientOrderID: sp.PendingExitClientOrderID,
			})
		} else {
			for _, algoID := range []int64{sp.SLOrderID, sp.TPOrderID} {
				if algoID != 0 {
					ctxC, cancelC := context.WithTimeout(ctx, 5*time.Second)
					_ = e.client.CancelAlgoOrder(ctxC, sym, algoID)
					cancelC()
				}
			}
			if sp.TP1OrderID != 0 {
				ctxC, cancelC := context.WithTimeout(ctx, 5*time.Second)
				_ = e.client.CancelOrder(ctxC, sym, sp.TP1OrderID, sp.TP1ClientOrderID)
				cancelC()
			}
			exitReason := "OFFLINE_CLOSED"
			closedAt := time.Now().UTC()
			takerFee := 0.0005
			if e.cfg != nil && e.cfg.TakerFeeRate.GreaterThan(decimal.Zero) {
				takerFee = e.cfg.TakerFeeRate.InexactFloat64()
			}
			if rec := broker.RecoverOfflineClosedTrade(
				ctx,
				e.client.FetchSymbolUserTrades,
				sym,
				model.Side(sp.Side),
				sp.StrategyID,
				"",
				sp.Qty,
				sp.EntryPrice,
				sp.InitialSLPrice,
				sp.SLPrice,
				sp.TPPrice,
				sp.OpenedAt,
				sp.MaxMAE,
				sp.MaxMFE,
				sp.SignalAuditID,
				decimal.Zero,
				decimal.Zero,
				decimal.Zero,
				takerFee,
			); rec != nil {
				broker.EnrichTradeRecordWithFunding(ctx, e.client.FetchFundingIncome, rec)
				exitReason = rec.ExitReason
				closedAt = rec.ClosedAt
				if logErr := repo.LogTradeForMode(ctx, liveMode, rec.ClientOrderID, rec.Symbol, rec.Side, rec.Qty, rec.EntryPrice, rec.ExitPrice, rec.SLPrice, rec.TPPrice, rec.NetPnL, rec.ExitReason, rec.OpenedAt, rec.ClosedAt, rec.MAE, rec.MFE, rec.SignalAuditID, rec.StrategyID); logErr != nil {
					slog.Warn("reconcile: failed to log recovered offline-closed LIVE trade", "symbol", sym, "err", logErr)
				}
				slog.Info("reconcile: recovered offline-closed LIVE trade from userTrades", "symbol", sym, "exitPrice", rec.ExitPrice, "netPnL", rec.NetPnL, "exitReason", rec.ExitReason)
			}
			e.recordSymbolExitForStrategy(sym, sp.StrategyID, closedAt, exitReason)
			if delErr := repo.DeleteLivePosition(ctx, sym); delErr != nil {
				slog.Error("reconcile: failed to delete offline-closed live position from database", "symbol", sym, "err", delErr)
			}
		}
	}

	for sym, ep := range activeOnExchange {
		if _, exists := storedMap[sym]; exists {
			continue
		}
		if strings.EqualFold(strings.TrimSpace(e.cfg.OrphanPositionPolicy), "IGNORE") {
			slog.Warn("reconcile: ignoring unmanaged exchange position per ORPHAN_POSITION_POLICY=IGNORE", "symbol", sym, "positionAmt", ep.PositionAmt)
			e.liveBroker.IgnoreOrphanSymbol(sym)
			continue
		}
		side := model.SideLong
		if ep.PositionAmt.IsNegative() {
			side = model.SideShort
		}
		ctxOrphan, cancelOrphan := context.WithTimeout(ctx, 10*time.Second)
		algoOrds, algoErr := e.client.GetOpenAlgoOrders(ctxOrphan, sym)
		openOrds, ordErr := e.client.GetOpenOrders(ctxOrphan, sym)
		cancelOrphan()

		expectedExitSide := "SELL"
		if side == model.SideShort {
			expectedExitSide = "BUY"
		}
		var hasActiveSL bool
		var slAlgoID int64
		var slClientID string
		var activeSLPrice decimal.Decimal

		if algoErr == nil {
			for i := range algoOrds {
				ord := &algoOrds[i]
				if ord.Side == expectedExitSide && (ord.OrderType == "STOP_MARKET" || ord.OrderType == "STOP") {
					if tpDec, pErr := decimal.NewFromString(ord.TriggerPrice); pErr == nil && tpDec.GreaterThan(decimal.Zero) {
						hasActiveSL = true
						slAlgoID = ord.AlgoID
						slClientID = ord.ClientAlgoID
						activeSLPrice = tpDec
						break
					}
				}
			}
		}
		if !hasActiveSL && ordErr == nil {
			for i := range openOrds {
				ord := &openOrds[i]
				if ord.Side == expectedExitSide && (ord.Type == "STOP_MARKET" || ord.Type == "STOP") {
					if spDec, pErr := decimal.NewFromString(ord.StopPrice); pErr == nil && spDec.GreaterThan(decimal.Zero) {
						hasActiveSL = true
						slAlgoID = ord.OrderID
						slClientID = ord.ClientOrderID
						activeSLPrice = spDec
						break
					}
				}
			}
		}

		intentKey := sym + "|" + string(side)
		matchedIntent, hasMatchedIntent := latestIntentBySymSide[intentKey]

		if !hasMatchedIntent && shouldEmergencyCloseOrphanPosition(storedPositionsLoadErr, hasActiveSL, algoErr, ordErr, e.cfg.OrphanPositionPolicy) {
			slog.Error("CRITICAL: UNMANAGED LIVE POSITION HAS NO ACTIVE SL - EMERGENCY MARKET CLOSE", "symbol", sym, "side", side, "qty", ep.PositionAmt.Abs())
			// Batalkan reduceOnly open orders terlebih dahulu agar tidak memicu -2022 saat EmergencyMarketClose.
			for _, oo := range openOrds {
				if oo.ReduceOnly && oo.OrderID != 0 {
					ctxC, cancelC := context.WithTimeout(ctx, 5*time.Second)
					_ = e.client.CancelOrder(ctxC, sym, oo.OrderID, oo.ClientOrderID)
					cancelC()
				}
			}
			ctxEmg, cancelEmg := context.WithTimeout(ctx, 10*time.Second)
			closeErr := e.client.EmergencyMarketClose(ctxEmg, sym, side, ep.PositionAmt.Abs())
			cancelEmg()
			if closeErr == nil {
				for _, ao := range algoOrds {
					if ao.AlgoID != 0 {
						ctxC, cancelC := context.WithTimeout(ctx, 5*time.Second)
						_ = e.client.CancelAlgoOrder(ctxC, sym, ao.AlgoID)
						cancelC()
					}
				}
				e.liveBroker.ClearSymbolState(sym)
				e.recordSymbolExitForStrategy(sym, "", time.Now().UTC(), "ORPHAN_EMERGENCY_CLOSE")
			} else {
				slog.Error("reconcile: orphan EmergencyMarketClose failed; restoring as ProtectionFailed for RepairFailedProtections retry",
					"symbol", sym, "err", closeErr)
				e.liveBroker.RestoreOpenPosition(&broker.LiveOpenPosition{
					Symbol:     sym,
					Side:       side,
					Qty:        ep.PositionAmt.Abs(),
					InitialQty: ep.PositionAmt.Abs(),
					EntryPrice: ep.EntryPrice,
					SLOrderID:  0,
					OpenTime:   time.Now().UTC(),
					UpdatedAt:  time.Now().UTC(),
				})
				e.liveBroker.Mu.Lock()
				if p := e.liveBroker.Protections[sym]; p != nil {
					p.SLStatus = model.ProtectionFailed
					p.SLRetryCount = 3
				}
				e.liveBroker.Mu.Unlock()
			}
		} else if hasMatchedIntent {
			slPriceToUse := activeSLPrice
			initSLToUse := matchedIntent.SLPrice
			if slPriceToUse.LessThanOrEqual(decimal.Zero) {
				slPriceToUse = matchedIntent.SLPrice
			}
			if initSLToUse.LessThanOrEqual(decimal.Zero) {
				initSLToUse = slPriceToUse
			}
			openAt := matchedIntent.CreatedAt
			if openAt.IsZero() {
				openAt = time.Now().UTC()
			}
			slog.Warn("reconcile: recovered live position plan from durable live_entry_intents after crash before position save",
				"symbol", sym, "side", side, "strategyID", matchedIntent.StrategyID,
				"clientOrderID", matchedIntent.ClientOrderID, "plannedSL", initSLToUse, "hasActiveSL", hasActiveSL)
			e.liveBroker.RestoreOpenPosition(&broker.LiveOpenPosition{
				ClientOrderID:  matchedIntent.ClientOrderID,
				Symbol:         sym,
				Side:           side,
				StrategyID:     matchedIntent.StrategyID,
				Qty:            ep.PositionAmt.Abs(),
				InitialQty:     ep.PositionAmt.Abs(),
				EntryPrice:     ep.EntryPrice,
				SLOrderID:      slAlgoID,
				SLClientAlgoID: slClientID,
				SLPrice:        slPriceToUse,
				InitialSLPrice: initSLToUse,
				TPPrice:        matchedIntent.TPPrice,
				ATRAtEntry:     matchedIntent.ATRAtEntry,
				SignalAuditID:  matchedIntent.SignalAuditID,
				OpenTime:       openAt,
				UpdatedAt:      time.Now().UTC(),
			})
			if !hasActiveSL {
				e.liveBroker.Mu.Lock()
				if p := e.liveBroker.Protections[sym]; p != nil {
					p.SLStatus = model.ProtectionFailed
					p.SLRetryCount = 0
				}
				e.liveBroker.Mu.Unlock()
			}
			_ = repo.DeleteLiveEntryIntent(ctx, matchedIntent.ClientOrderID)
		} else {
			e.liveBroker.RestoreOpenPosition(&broker.LiveOpenPosition{
				Symbol:         sym,
				Side:           side,
				Qty:            ep.PositionAmt.Abs(),
				InitialQty:     ep.PositionAmt.Abs(),
				EntryPrice:     ep.EntryPrice,
				SLOrderID:      slAlgoID,
				SLClientAlgoID: slClientID,
				SLPrice:        activeSLPrice,
				InitialSLPrice: activeSLPrice,
				OpenTime:       time.Now().UTC(),
				UpdatedAt:      time.Now().UTC(),
			})
		}
	}

	e.sweepFlatOrphanBotAlgoOrders(ctx, activeOnExchange)
	for _, it := range storedIntents {
		_, hasPos := activeOnExchange[it.Symbol]
		isStale := !it.CreatedAt.IsZero() && nowBoot.Sub(it.CreatedAt) > 24*time.Hour
		if (!hasPos && !e.liveBroker.HasActiveOrderOrPosition(it.Symbol) && isStale) || (hasPos && storedMap[it.Symbol].Symbol != "") {
			_ = repo.DeleteLiveEntryIntent(ctx, it.ClientOrderID)
		}
	}

	e.liveBroker.SetSuppressPositionPersistence(false)
	e.liveBroker.PersistAllOpenPositions()
	e.liveBroker.RepairFailedProtections(time.Now().UTC())
}

// nextDuoEvalDelay waits until 6 seconds after the next UTC 2h boundary (covering 2h SLV3 & 4h SLV2 closes).
func (e *BotEngine) hydrateLastBaseEntryTime(ctx context.Context, repo *storage.SQLiteRepository, stateMode string) {
	if e == nil {
		return
	}
	var latest time.Time
	if repo != nil {
		if t, err := repo.GetLatestBaseEntryTimeForMode(ctx, stateMode); err == nil && t.After(latest) {
			latest = t
		}
	}
	if e.broker != nil {
		for _, pos := range e.broker.GetActivePositions() {
			upStrat := strings.ToUpper(strings.TrimSpace(pos.StrategyID))
			if upStrat == "" || upStrat == "UNKNOWN" || strategy.IsSLV5Strategy(upStrat) || pos.OpenTimeUTC == "" {
				continue
			}
			if t, err := time.Parse(time.RFC3339Nano, pos.OpenTimeUTC); err == nil && t.After(latest) {
				latest = t
			} else if t, err := time.Parse(time.RFC3339, pos.OpenTimeUTC); err == nil && t.After(latest) {
				latest = t
			}
		}
	}
	if !latest.IsZero() {
		e.lastBaseEntryMu.Lock()
		if latest.After(e.lastBaseEntryTime) {
			e.lastBaseEntryTime = latest.UTC()
		}
		e.lastBaseEntryMu.Unlock()
		slog.Info("hydrated standby gate lastBaseEntryTime", "mode", stateMode, "lastBaseEntryUTC", latest.UTC())
	}
}

type commissionRateGetter interface {
	GetCommissionRate(ctx context.Context, symbol string) (exchange.CommissionRateResponse, error)
}

func checkExchangeCommissionPreflight(
	ctx context.Context,
	client commissionRateGetter,
	cfg *config.Config,
	symbol string,
) (matched bool, resp exchange.CommissionRateResponse, err error) {
	if client == nil || cfg == nil {
		return false, exchange.CommissionRateResponse{}, fmt.Errorf("commission preflight: nil client or config")
	}
	resp, err = client.GetCommissionRate(ctx, symbol)
	if err != nil {
		slog.Warn("live commissionRate preflight check failed; keeping configured fee rates",
			"symbol", symbol, "err", err)
		return false, resp, err
	}
	tol := decimal.NewFromFloat(1e-7)
	makerDiff := resp.MakerCommissionRate.Sub(cfg.MakerFeeRate).Abs()
	takerDiff := resp.TakerCommissionRate.Sub(cfg.TakerFeeRate).Abs()
	if makerDiff.GreaterThan(tol) || takerDiff.GreaterThan(tol) {
		slog.Warn("LIVE ACCOUNT FEE MISMATCH: Binance /fapi/v1/commissionRate differs from .env (check VIP tier / BNB fee discount)",
			"symbol", resp.Symbol,
			"accountMaker", resp.MakerCommissionRate.String(),
			"cfgMaker", cfg.MakerFeeRate.String(),
			"accountTaker", resp.TakerCommissionRate.String(),
			"cfgTaker", cfg.TakerFeeRate.String(),
		)
		return false, resp, nil
	}
	slog.Info("live commissionRate preflight verified (matches .env fee schedule)",
		"symbol", resp.Symbol,
		"makerRate", resp.MakerCommissionRate.String(),
		"takerRate", resp.TakerCommissionRate.String(),
	)
	return true, resp, nil
}

type positionRiskGetter interface {
	GetPositionRisk(ctx context.Context, symbol string) ([]exchange.PositionRiskResponse, error)
}

func auditLiveLiquidationMargins(ctx context.Context, client positionRiskGetter, live *broker.BinanceLiveBroker) int {
	if client == nil || live == nil {
		return 0
	}
	positions := live.GetActivePositions()
	if len(positions) == 0 {
		return 0
	}
	risks, err := client.GetPositionRisk(ctx, "")
	if err != nil {
		slog.Warn("live liquidation margin audit failed", "err", err)
		return 0
	}
	liqMap := make(map[string]decimal.Decimal, len(risks))
	for _, r := range risks {
		if r.Symbol != "" && r.LiquidationPrice.GreaterThan(decimal.Zero) {
			liqMap[strings.ToUpper(strings.TrimSpace(r.Symbol))] = r.LiquidationPrice
		}
	}
	violations := 0
	for _, pos := range positions {
		liqPrice, ok := liqMap[strings.ToUpper(strings.TrimSpace(pos.Symbol))]
		if !ok || pos.SLPrice <= 0 {
			continue
		}
		slDec := decimal.NewFromFloat(pos.SLPrice)
		safe, bufPct := protection.IsStopLossInsideLiquidation(model.Side(pos.Side), slDec, liqPrice)
		if !safe {
			violations++
			slog.Error("CRITICAL LIQUIDATION GUARD VIOLATION: protective SL lies beyond exchange liquidationPrice; tightening SL inside safe margin",
				"symbol", pos.Symbol, "side", pos.Side, "slPrice", pos.SLPrice,
				"liquidationPrice", liqPrice.String(), "bufferPct", bufPct*100.0)
			var safeSL decimal.Decimal
			if model.Side(pos.Side) == model.SideLong {
				safeSL = liqPrice.Mul(decimal.NewFromFloat(1.006))
			} else if model.Side(pos.Side) == model.SideShort {
				safeSL = liqPrice.Mul(decimal.NewFromFloat(0.994))
			}
			live.UpdateLiquidationSafetySL(pos.Symbol, safeSL)
		}
	}
	return violations
}

func shouldEmergencyCloseOrphanPosition(storedDBLoadErr error, hasActiveSL bool, algoErr, ordErr error, orphanPolicy string) bool {
	if storedDBLoadErr != nil {
		return false
	}
	norm := strings.ToUpper(strings.TrimSpace(orphanPolicy))
	return !hasActiveSL && algoErr == nil && ordErr == nil && (norm == "CLOSE_IMMEDIATELY" || norm == "CLOSE")
}

func resolveBrokerRepegAttempts(attempts int) int {
	if attempts <= 0 {
		return -1
	}
	return attempts
}
