package broker

import (
	"context"
	"fmt"
	"github.com/shopspring/decimal"
	"log/slog"
	"strings"
	"time"
	"trml/internal/broker/protection"
	"trml/internal/model"
)

// HandleAccountUpdate memproses snapshot akun lengkap dari REST atau test helper (Solusi P0-2).
func (b *BinanceLiveBroker) HandleAccountUpdate(
	walletBal decimal.Decimal,
	unrealizedPnL decimal.Decimal,
	availBal decimal.Decimal,
	positions map[string]model.LivePosition,
	eventTime time.Time,
) {
	b.HandleAccountUpdateEvent(model.AccountUpdateEvent{
		WalletBalance:    walletBal,
		AvailableBalance: availBal,
		UnrealizedPnL:    unrealizedPnL,
		Positions:        positions,
		EventTime:        eventTime,
		IsFullSnapshot:   true,
	})
}

// HandleAccountUpdateEvent memproses baik snapshot REST penuh maupun delta WebSocket ACCOUNT_UPDATE parsial
// tanpa menimpa total UnrealizedPnLUSDT atau AvailableBalanceUSDT oleh data parsial/crossWallet.
func (b *BinanceLiveBroker) HandleAccountUpdateEvent(evt model.AccountUpdateEvent) {
	b.handleAccountUpdateEventInternal(evt, 0, 0)
}

func (b *BinanceLiveBroker) handleAccountUpdateEventInternal(evt model.AccountUpdateEvent, restReqSeq, restWSSeqBefore uint64) bool {
	var ordersToCancel []model.LiveOrderRecord
	triggerAsyncRefresh := false

	b.Mu.Lock()
	if restReqSeq > 0 {
		wsSeqNow := b.wsAccountEventSeq.Load()
		if restReqSeq < b.appliedAccountRefreshSeq || wsSeqNow != restWSSeqBefore {
			appliedSeq := b.appliedAccountRefreshSeq
			b.Mu.Unlock()
			slog.Warn("live: discarding stale REST account snapshot superseded by newer update",
				"restReqSeq", restReqSeq, "appliedSeq", appliedSeq,
				"wsSeqBefore", restWSSeqBefore, "wsSeqNow", wsSeqNow)
			return false
		}
		b.appliedAccountRefreshSeq = restReqSeq
	} else {
		orderTime := evt.ExchangeEventTime
		if orderTime.IsZero() {
			orderTime = evt.EventTime
		}
		if !evt.IsFullSnapshot && !orderTime.IsZero() && !b.lastWSAccountEventTime.IsZero() && orderTime.Before(b.lastWSAccountEventTime) {
			lastWSTime := b.lastWSAccountEventTime
			b.Mu.Unlock()
			slog.Warn("live: discarding out-of-order WS account update",
				"orderTime", orderTime, "lastWSEventTime", lastWSTime)
			return false
		}
		if !evt.IsFullSnapshot && !orderTime.IsZero() {
			b.lastWSAccountEventTime = orderTime
		}
		b.wsAccountEventSeq.Add(1)
	}
	if evt.IsFullSnapshot {
		b.WalletBalanceUSDT = evt.WalletBalance
		b.UnrealizedPnLUSDT = evt.UnrealizedPnL
		b.AvailableBalanceUSDT = evt.AvailableBalance
		preservedMargins := make(map[string]decimal.Decimal)
		for cid, m := range b.ReservedEntryMargins {
			if rec, ok := b.OrdersByClient[cid]; ok && rec != nil && rec.IsEntry && rec.Status == model.StatusPendingNew {
				preservedMargins[cid] = m
			}
		}
		b.ReservedEntryMargins = preservedMargins
		if b.PositionUnrealizedPnLs == nil {
			b.PositionUnrealizedPnLs = make(map[string]decimal.Decimal)
		} else {
			clear(b.PositionUnrealizedPnLs)
		}
	} else {
		if evt.WalletBalance.GreaterThan(decimal.Zero) {
			b.WalletBalanceUSDT = evt.WalletBalance
		}
		if b.PositionUnrealizedPnLs == nil {
			b.PositionUnrealizedPnLs = make(map[string]decimal.Decimal)
		}
	}
	if b.LastAccountUpdateTime.IsZero() || evt.EventTime.After(b.LastAccountUpdateTime) {
		b.LastAccountUpdateTime = evt.EventTime
	}

	hasDecreasedOrClosed := false
	type unprotectedClosedEntry struct {
		symbol     string
		strategyID string
	}
	var unprotectedClosed []unprotectedClosedEntry
	if b.LastAccountPosPrevQty == nil {
		b.LastAccountPosPrevQty = make(map[string]decimal.Decimal)
	}
	if b.LastWSCloseDetectedAt == nil {
		b.LastWSCloseDetectedAt = make(map[string]time.Time)
	}
	for sym, pos := range evt.Positions {
		if b.ops.ignoredOrphanSymbols[sym] {
			continue
		}
		if pos.Qty.GreaterThan(decimal.Zero) {
			delete(b.LastWSCloseDetectedAt, sym)
			prevSide := b.PositionSides[sym]
			prevQty, existed := b.ActivePositions[sym]
			if prevSide != "" && pos.Side != "" && prevSide != pos.Side {
				hasDecreasedOrClosed = true
				b.resetForPositionSideFlipLocked(sym, pos.Side, pos.EntryPrice, pos.Qty, evt.EventTime)
			} else {
				if !existed || prevQty.LessThanOrEqual(decimal.Zero) {
					b.bumpPositionGenerationLocked(sym)
				}
				if existed && pos.Qty.LessThan(prevQty) {
					hasDecreasedOrClosed = true
					if existingPrev := b.LastAccountPosPrevQty[sym]; existingPrev.LessThan(prevQty) {
						b.LastAccountPosPrevQty[sym] = prevQty
					}
				} else if existed && pos.Qty.GreaterThan(prevQty) {
					delete(b.LastAccountPosPrevQty, sym)
				}
				if _, exists := b.PositionOpenTimes[sym]; !exists {
					b.PositionOpenTimes[sym] = evt.EventTime
				}
				b.PositionSides[sym] = pos.Side
				b.PositionEntryPrices[sym] = pos.EntryPrice
				b.ActivePositions[sym] = pos.Qty
			}
			b.PositionUnrealizedPnLs[sym] = pos.UnrealizedPnL
		} else {
			hasDecreasedOrClosed = true
			if !evt.IsFullSnapshot {
				if _, hasWS := b.LastWSCloseDetectedAt[sym]; !hasWS {
					b.LastWSCloseDetectedAt[sym] = time.Now().UTC()
				}
			}
			delete(b.LastAccountPosPrevQty, sym)
			_, hadActive := b.ActivePositions[sym]
			rawStrat := b.PositionStrategyIDs[sym]
			delete(b.ActivePositions, sym)
			delete(b.PositionUnrealizedPnLs, sym)
			_, hasProt := b.Protections[sym]
			hasPendingEntry := b.hasPendingEntryOrderLocked(sym)
			if !hasProt && !hasPendingEntry {
				if hadActive || rawStrat != "" {
					unprotectedClosed = append(unprotectedClosed, unprotectedClosedEntry{
						symbol:     sym,
						strategyID: normalizeBrokerStrategyID(rawStrat),
					})
				}
				b.clearSymbolStateLocked(sym)
			}
		}
	}

	if !evt.IsFullSnapshot {
		// Hitung ulang total UnrealizedPnLUSDT dari seluruh posisi terbuka agar update parsial 1 koin tidak menghapus uPnL koin lain.
		totalUPnL := decimal.Zero
		for sym, qty := range b.ActivePositions {
			if qty.GreaterThan(decimal.Zero) {
				totalUPnL = totalUPnL.Add(b.PositionUnrealizedPnLs[sym])
			}
		}
		b.UnrealizedPnLUSDT = totalUPnL

		// Jangan timpa AvailableBalanceUSDT dengan CrossWallet (cw); jaga estimasi konservatif sambil menjadwalkan REST sync.
		// Hitung tanpa order yang sudah tercatat di ReservedEntryMargins agar GetAvailableBalanceUSDT tidak memotong ganda.
		estAvail := b.estimateAvailableBalanceWithOptsLocked(false)
		if b.AvailableBalanceUSDT.IsZero() || estAvail.LessThan(b.AvailableBalanceUSDT) {
			b.AvailableBalanceUSDT = estAvail
		}
		if b.FetchAccountFn != nil && (len(evt.Positions) > 0 || hasDecreasedOrClosed) {
			if hasDecreasedOrClosed || b.lastAsyncRefresh.IsZero() || evt.EventTime.Sub(b.lastAsyncRefresh) >= 3*time.Second {
				b.lastAsyncRefresh = evt.EventTime
				triggerAsyncRefresh = true
			}
		}
	}

	effectiveEquity := b.WalletBalanceUSDT.Add(b.UnrealizedPnLUSDT)

	if !b.RiskStateRecoveryFailed {
		epochDay := evt.EventTime.UTC().Unix() / 86400
		if b.SessionStartEpochDay != epochDay || b.SessionStartEquityUSDT.LessThanOrEqual(decimal.Zero) {
			b.SessionStartEpochDay = epochDay
			b.SessionStartEquityUSDT = effectiveEquity
			b.CircuitBreakerTripped = false
		}
		if !evt.EventTime.IsZero() {
			weekDay := protection.UTCWeekStartEpochDay(evt.EventTime)
			if b.WeekStartEpochDayUTC != weekDay || b.WeekStartEquityUSDT.LessThanOrEqual(decimal.Zero) {
				b.WeekStartEpochDayUTC = weekDay
				b.WeekStartEquityUSDT = effectiveEquity
				b.WeeklyBreakerTripped = false
			}
		} else if b.WeekStartEquityUSDT.LessThanOrEqual(decimal.Zero) && effectiveEquity.GreaterThan(decimal.Zero) {
			b.WeekStartEpochDayUTC = protection.UTCWeekStartEpochDay(time.Now().UTC())
			b.WeekStartEquityUSDT = effectiveEquity
		}
	}

	trippedNow := b.RiskStateRecoveryFailed
	if b.SessionStartEquityUSDT.GreaterThan(decimal.Zero) {
		ddDec := effectiveEquity.Sub(b.SessionStartEquityUSDT).Div(b.SessionStartEquityUSDT)
		ddFloat, _ := ddDec.Float64()
		if ddFloat <= b.Cfg.MaxDailyDrawdownPct {
			b.CircuitBreakerTripped = true
			trippedNow = true
		}
	}
	if b.isWeeklyDrawdownBreachedLocked() {
		trippedNow = true
	}
	if b.isPeakDrawdownBreachedLocked() {
		trippedNow = true
	}
	if trippedNow {
		for _, ord := range b.OrdersByClient {
			if ord != nil && ord.IsEntry && (ord.Status == model.StatusNew || ord.Status == model.StatusPendingNew || ord.Status == model.StatusPartiallyFilled) {
				ordersToCancel = append(ordersToCancel, *ord)
			}
		}
	}
	b.Mu.Unlock()

	for _, uc := range unprotectedClosed {
		b.notifyPositionDeleted(uc.symbol)
		closedAt := evt.EventTime.UTC()
		if closedAt.IsZero() {
			closedAt = time.Now().UTC()
		}
		if b.OnStrategyCooldownRecordedFn != nil {
			b.OnStrategyCooldownRecordedFn(uc.symbol, uc.strategyID, closedAt, "EXCHANGE_CLOSED")
		}
		if b.OnCooldownRecordedFn != nil {
			b.OnCooldownRecordedFn(uc.symbol, closedAt, "EXCHANGE_CLOSED")
		}
	}

	if triggerAsyncRefresh && b.FetchAccountFn != nil {
		b.goAsync(func() {
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			_ = b.RefreshAccount(ctx)
		})
	}

	if len(ordersToCancel) > 0 && b.CancelOrderFn != nil {
		for _, ord := range ordersToCancel {
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			_ = b.CancelOrderFn(ctx, ord.Symbol, ord.ExchangeOrderID, ord.ClientOrderID)
			cancel()
		}
	}
	return true
}

// HandleUserDataOrderUpdate merekonsiliasi event ORDER_TRADE_UPDATE (Solusi P0-3 & P0-6).
// Mempertahankan signature 7-argumen untuk kompatibilitas tes; stream live memanggil HandleUserDataOrderUpdateDetailed.
func (b *BinanceLiveBroker) HandleUserDataOrderUpdate(
	clientOrderID string,
	exchangeOrderID int64,
	symbol string,
	status model.OrderLifecycleStatus,
	cumFilledQty, avgPrice, realizedProfit decimal.Decimal,
) {
	b.HandleUserDataOrderUpdateDetailed(model.OrderTradeUpdateEvent{
		ClientOrderID:   clientOrderID,
		ExchangeOrderID: exchangeOrderID,
		Symbol:          symbol,
		Status:          status,
		CumFilledQty:    cumFilledQty,
		AvgPrice:        avgPrice,
		RealizedProfit:  realizedProfit,
		HasFillMeta:     false,
	})
}

// HandleUserDataOrderUpdateDetailed merekonsiliasi event ORDER_TRADE_UPDATE beserta komisi & flag maker/taker aktual.
type orderPartialExitOutcome int

const (
	partialExitNone orderPartialExitOutcome = iota
	partialExitConsumed
	partialExitNeedsZeroConfirm
)

type exitCloseSideEffects struct {
	exitSlipRec          *model.ExecutionSlippageRecord
	tradeRec             *TradeClosedRecord
	fallbackClosedSymbol string
	fallbackClosedStrat  string
	fallbackClosedReason string
	algoOrdersToCancel   []int64
	cancelSymbol         string
	entryOrdersToCancel  []model.LiveOrderRecord
}

func (b *BinanceLiveBroker) HandleUserDataOrderUpdateDetailed(evt model.OrderTradeUpdateEvent) {
	now := time.Now().UTC()
	b.Mu.Lock()
	if b.isStaleOrderEventLocked(evt, now) {
		b.Mu.Unlock()
		return
	}
	var untrackedSynthetic bool
	rec, exists := b.findTrackedOrderLocked(evt.ClientOrderID, evt.ExchangeOrderID)
	if !exists {
		genBefore := b.currentPositionGenerationLocked(evt.Symbol)
		sideBefore := b.PositionSides[evt.Symbol]
		b.Mu.Unlock()
		queriedRec := b.queryMissingOrderForUpdate(evt.Symbol, evt.ClientOrderID)
		b.Mu.Lock()
		if b.isStaleOrderEventLocked(evt, time.Now().UTC()) {
			b.Mu.Unlock()
			return
		}
		rec, exists = b.findTrackedOrderLocked(evt.ClientOrderID, evt.ExchangeOrderID)
		if !exists {
			rec, untrackedSynthetic, exists = b.resolveMissingOrderLocked(evt, queriedRec, genBefore, sideBefore)
		}
		if !exists {
			b.Mu.Unlock()
			return
		}
	}

	if !rec.IsEntry && b.isStaleExitOrderLocked(evt, rec) {
		slog.Warn("live: ignoring stale WS exit event from superseded position generation or opposite side",
			"symbol", evt.Symbol, "clientOrderID", evt.ClientOrderID, "exchangeOrderID", evt.ExchangeOrderID,
			"orderPosGen", rec.PositionGeneration, "curPosGen", b.currentPositionGenerationLocked(evt.Symbol),
			"orderPosSide", rec.PositionSide, "curPosSide", b.PositionSides[evt.Symbol])
		if rec.ClientOrderID != "" && b.OrdersByClient[rec.ClientOrderID] == rec {
			if rec != nil && evt.CumFilledQty.GreaterThan(rec.AppliedExitQty) {
				rec.AppliedExitQty = evt.CumFilledQty
			}
			delete(b.OrdersByClient, rec.ClientOrderID)
		}
		if rec.ExchangeOrderID != 0 && b.OrdersByExchangeID[rec.ExchangeOrderID] == rec {
			delete(b.OrdersByExchangeID, rec.ExchangeOrderID)
		}
		b.markStaleExitOrderLocked(evt.ClientOrderID, evt.ExchangeOrderID, time.Now().UTC())
		b.Mu.Unlock()
		return
	}

	deltaFilled := b.applyOrderUpdateMetaLocked(rec, evt)

	// SKENARIO 1: Update Order Entry
	if rec.IsEntry {
		entrySlipRec, lifeRec, plan, needPlanExecution, ignored := b.processEntryOrderUpdateLocked(evt, rec)
		b.Mu.Unlock()
		if !ignored {
			b.dispatchEntryOrderSideEffects(entrySlipRec, lifeRec, plan, needPlanExecution)
		}
		return
	}

	// SKENARIO 2: Update Order Exit
	if evt.Status == model.StatusPartiallyFilled && deltaFilled.GreaterThan(decimal.Zero) {
		partialOverlap := b.recordPartialExitChunkLocked(rec, evt, deltaFilled)
		fetchFn := b.FetchAccountFn
		b.Mu.Unlock()
		if partialOverlap && fetchFn != nil {
			b.goAsync(func() {
				rCtx, rCancel := context.WithTimeout(context.Background(), 5*time.Second)
				defer rCancel()
				_ = b.RefreshAccount(rCtx)
			})
		}
		return
	}

	if evt.Status == model.StatusFilled {
		prot, hasProt, isTrackedSL, isTrackedTP, isSystemClose := b.classifyExitOrderLocked(evt, rec)
		outcome, prevPosQty, partialOverlap := b.handlePartialExitLocked(evt, rec, deltaFilled, prot, hasProt, isTrackedSL, isTrackedTP, isSystemClose, untrackedSynthetic)
		if outcome == partialExitConsumed {
			fetchFn := b.FetchAccountFn
			b.Mu.Unlock()
			if partialOverlap && fetchFn != nil {
				b.goAsync(func() {
					rCtx, rCancel := context.WithTimeout(context.Background(), 5*time.Second)
					defer rCancel()
					_ = b.RefreshAccount(rCtx)
				})
			}
			return
		}
		if outcome == partialExitNeedsZeroConfirm {
			confirmFn := b.ConfirmPositionZeroFn
			fetchFn := b.FetchAccountFn
			recClientID := rec.ClientOrderID
			genBefore := b.currentPositionGenerationLocked(evt.Symbol)
			sideBefore := b.PositionSides[evt.Symbol]
			b.Mu.Unlock()

			cCtx, cCancel := context.WithTimeout(context.Background(), 5*time.Second)
			isZero, cErr := confirmFn(cCtx, evt.Symbol)
			cCancel()
			if cErr != nil || !isZero {
				slog.Warn("live: exit fill exceeded local qty; REST confirmation shows open/unknown position so retaining SL/TP",
					"symbol", evt.Symbol, "prevPosQty", prevPosQty, "cumFilledQty", evt.CumFilledQty, "isSystemClose", isSystemClose, "isZero", isZero, "err", cErr)
				b.Mu.Lock()
				b.retainOpenPositionAfterUnconfirmedExitLocked(evt.Symbol, evt.ExchangeOrderID, recClientID, isTrackedSL, genBefore, sideBefore)
				b.Mu.Unlock()
				if fetchFn != nil {
					b.goAsync(func() {
						rCtx, rCancel := context.WithTimeout(context.Background(), 5*time.Second)
						defer rCancel()
						_ = b.RefreshAccount(rCtx)
					})
				}
				return
			}

			b.Mu.Lock()
			if b.currentPositionGenerationLocked(evt.Symbol) != genBefore ||
				b.PositionSides[evt.Symbol] != sideBefore ||
				b.isStaleOrderEventLocked(evt, time.Now().UTC()) ||
				b.isStaleExitOrderLocked(evt, rec) {
				slog.Warn("live: position changed generation or side during REST ConfirmPositionZero; aborting stale exit close",
					"symbol", evt.Symbol, "clientOrderID", evt.ClientOrderID, "exchangeOrderID", evt.ExchangeOrderID,
					"genBefore", genBefore, "curGen", b.currentPositionGenerationLocked(evt.Symbol),
					"sideBefore", sideBefore, "curSide", b.PositionSides[evt.Symbol])
				if recClientID != "" && b.OrdersByClient[recClientID] == rec {
					delete(b.OrdersByClient, recClientID)
				}
				if evt.ExchangeOrderID != 0 && b.OrdersByExchangeID[evt.ExchangeOrderID] == rec {
					delete(b.OrdersByExchangeID, evt.ExchangeOrderID)
				}
				b.markStaleExitOrderLocked(recClientID, evt.ExchangeOrderID, time.Now().UTC())
				b.Mu.Unlock()
				return
			}
			prot, hasProt, isTrackedSL, isTrackedTP, _ = b.classifyExitOrderLocked(evt, rec)
			_, hadPos := b.ActivePositions[evt.Symbol]
			if !hadPos && !hasProt {
				b.Mu.Unlock()
				return
			}
		}

		effects := b.finalizeFullExitLocked(evt, rec, deltaFilled, prot, hasProt, isTrackedSL, isTrackedTP)
		b.Mu.Unlock()
		b.dispatchExitCloseSideEffects(effects)
		return
	}

	b.Mu.Unlock()
}

func (b *BinanceLiveBroker) isStaleOrderEventLocked(evt model.OrderTradeUpdateEvent, now time.Time) bool {
	return b.recentlyClosedClientIDLocked(evt.ClientOrderID, now) ||
		b.isStaleExitExchangeIDLocked(evt.ExchangeOrderID, now)
}

func (b *BinanceLiveBroker) isStaleExitOrderLocked(evt model.OrderTradeUpdateEvent, rec *model.LiveOrderRecord) bool {
	if rec == nil || rec.IsEntry {
		return false
	}
	symbol := evt.Symbol
	curGen := b.currentPositionGenerationLocked(symbol)
	if rec.PositionGeneration > 0 && rec.PositionGeneration != curGen {
		return true
	}
	curSide := b.PositionSides[symbol]
	if curSide != "" {
		if rec.PositionSide != "" && rec.PositionSide != curSide {
			return true
		}
		if rec.Side != "" && rec.Side == curSide {
			return true
		}
		if evt.OrderSide != "" && evt.OrderSide == curSide {
			return true
		}
	}
	return false
}

func (b *BinanceLiveBroker) findTrackedOrderLocked(clientOrderID string, exchangeOrderID int64) (*model.LiveOrderRecord, bool) {
	rec, exists := b.OrdersByClient[clientOrderID]
	if !exists && exchangeOrderID != 0 {
		rec, exists = b.OrdersByExchangeID[exchangeOrderID]
	}
	return rec, exists
}

func (b *BinanceLiveBroker) queryMissingOrderForUpdate(symbol, clientOrderID string) *model.LiveOrderRecord {
	if b.QueryOrderFn == nil || strings.TrimSpace(clientOrderID) == "" {
		return nil
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	qRec, err := b.QueryOrderFn(ctx, symbol, clientOrderID)
	cancel()
	if err == nil && qRec != nil {
		return qRec
	}
	return nil
}

func isTaggedAlgoExitClientID(cid string) bool {
	return strings.HasPrefix(cid, "ALGO_SL_") ||
		strings.HasPrefix(cid, "ALGOSL_") ||
		strings.HasPrefix(cid, "live_sl") ||
		strings.HasPrefix(cid, "ALGO_TP_") ||
		strings.HasPrefix(cid, "ALGOTP_")
}

func matchesActiveProtectionExit(prot *model.LivePositionProtection, clientOrderID string, exchangeOrderID int64) bool {
	if prot == nil {
		return false
	}
	if exchangeOrderID != 0 && (exchangeOrderID == prot.SLOrderID || exchangeOrderID == prot.TPOrderID) {
		return true
	}
	if clientOrderID != "" && (clientOrderID == prot.SLClientAlgoID || clientOrderID == prot.TPClientAlgoID) {
		return true
	}
	return false
}

func (b *BinanceLiveBroker) resolveMissingOrderLocked(evt model.OrderTradeUpdateEvent, queriedRec *model.LiveOrderRecord, genBefore uint64, sideBefore model.Side) (*model.LiveOrderRecord, bool, bool) {
	symbol := evt.Symbol
	curGen := b.currentPositionGenerationLocked(symbol)
	curSide := b.PositionSides[symbol]
	prot, hasProt := b.Protections[symbol]
	if queriedRec != nil {
		if !queriedRec.IsEntry {
			if curGen != genBefore || (sideBefore != "" && curSide != sideBefore) {
				slog.Warn("live: rejecting missing exit order recovered from REST after position generation or side change",
					"symbol", symbol, "clientOrderID", evt.ClientOrderID, "genBefore", genBefore, "curGen", curGen,
					"sideBefore", sideBefore, "curSide", curSide)
				b.markStaleExitOrderLocked(evt.ClientOrderID, evt.ExchangeOrderID, time.Now().UTC())
				return nil, false, false
			}
			if curSide != "" && ((queriedRec.Side != "" && queriedRec.Side == curSide) || (evt.OrderSide != "" && evt.OrderSide == curSide)) {
				slog.Warn("live: rejecting missing exit order recovered from REST due to position side mismatch",
					"symbol", symbol, "clientOrderID", evt.ClientOrderID, "orderSide", queriedRec.Side, "curSide", curSide)
				b.markStaleExitOrderLocked(evt.ClientOrderID, evt.ExchangeOrderID, time.Now().UTC())
				return nil, false, false
			}
			if openTime := b.PositionOpenTimes[symbol]; !openTime.IsZero() && !queriedRec.CreatedAt.IsZero() && queriedRec.CreatedAt.Before(openTime.Add(-2*time.Second)) {
				slog.Warn("live: rejecting historical REST exit order predating current position open time",
					"symbol", symbol, "clientOrderID", evt.ClientOrderID, "orderCreatedAt", queriedRec.CreatedAt, "posOpenTime", openTime)
				b.markStaleExitOrderLocked(evt.ClientOrderID, evt.ExchangeOrderID, time.Now().UTC())
				return nil, false, false
			}
			matchesActiveProt := hasProt && prot != nil && (matchesActiveProtectionExit(prot, evt.ClientOrderID, evt.ExchangeOrderID) ||
				matchesActiveProtectionExit(prot, queriedRec.ClientOrderID, queriedRec.ExchangeOrderID))
			if (isTaggedAlgoExitClientID(evt.ClientOrderID) || isTaggedAlgoExitClientID(queriedRec.ClientOrderID)) &&
				hasProt && prot != nil && (prot.SLOrderID != 0 || prot.TPOrderID != 0) && !matchesActiveProt {
				slog.Warn("live: ignoring REST algo exit order mismatched with active protection order IDs",
					"symbol", symbol, "clientOrderID", evt.ClientOrderID, "exchangeOrderID", evt.ExchangeOrderID,
					"activeSLID", prot.SLOrderID, "activeTPID", prot.TPOrderID)
				b.markStaleExitOrderLocked(evt.ClientOrderID, evt.ExchangeOrderID, time.Now().UTC())
				return nil, false, false
			}
			// Nolkan CumulativeFilledQty sebelum assignment agar deltaFilled == cumFilledQty event ini.
			queriedRec.CumulativeFilledQty = decimal.Zero
			queriedRec.PositionGeneration = curGen
			queriedRec.PositionSide = curSide
			keyCID := queriedRec.ClientOrderID
			if keyCID == "" {
				keyCID = evt.ClientOrderID
			}
			if keyCID != "" {
				b.OrdersByClient[keyCID] = queriedRec
			}
			if queriedRec.ExchangeOrderID != 0 {
				b.OrdersByExchangeID[queriedRec.ExchangeOrderID] = queriedRec
			}
			return queriedRec, !matchesActiveProt, true
		}
		// Nolkan CumulativeFilledQty sebelum assignment agar deltaFilled == cumFilledQty event ini.
		queriedRec.CumulativeFilledQty = decimal.Zero
		if queriedRec.IsEntry {
			if queriedRec.SLPrice.IsZero() {
				if !b.InitialSLPrices[symbol].IsZero() {
					queriedRec.SLPrice = b.InitialSLPrices[symbol]
					queriedRec.InitialSLPrice = b.InitialSLPrices[symbol]
				} else if p, ok := b.Protections[symbol]; ok && p != nil && p.SLPrice.GreaterThan(decimal.Zero) {
					queriedRec.SLPrice = p.SLPrice
					queriedRec.InitialSLPrice = p.InitialSLPrice
				}
			}
			if queriedRec.TPPrice.IsZero() {
				if p, ok := b.Protections[symbol]; ok && p != nil && p.TPPrice.GreaterThan(decimal.Zero) {
					queriedRec.TPPrice = p.TPPrice
				}
			}
			if queriedRec.ATRAtEntry.IsZero() && b.ATRAtEntry[symbol].GreaterThan(decimal.Zero) {
				queriedRec.ATRAtEntry = b.ATRAtEntry[symbol]
			}
			if queriedRec.SignalAuditID == 0 {
				if p, ok := b.Protections[symbol]; ok && p != nil && p.SignalAuditID > 0 {
					queriedRec.SignalAuditID = p.SignalAuditID
				}
			}
			if queriedRec.StrategyID == "" && b.PositionStrategyIDs[symbol] != "" {
				queriedRec.StrategyID = b.PositionStrategyIDs[symbol]
			}
		}
		keyCID := queriedRec.ClientOrderID
		if keyCID == "" {
			keyCID = evt.ClientOrderID
		}
		if keyCID != "" {
			b.OrdersByClient[keyCID] = queriedRec
		}
		if queriedRec.ExchangeOrderID != 0 {
			b.OrdersByExchangeID[queriedRec.ExchangeOrderID] = queriedRec
		}
		return queriedRec, false, true
	}

	_, hasPos := b.ActivePositions[symbol]
	if (hasPos || hasProt) && (evt.Status == model.StatusFilled || evt.Status == model.StatusPartiallyFilled) {
		if curGen != genBefore || (sideBefore != "" && curSide != sideBefore) {
			slog.Warn("live: rejecting untracked WS exit event after position generation or side change",
				"symbol", symbol, "clientOrderID", evt.ClientOrderID, "genBefore", genBefore, "curGen", curGen,
				"sideBefore", sideBefore, "curSide", curSide)
			b.markStaleExitOrderLocked(evt.ClientOrderID, evt.ExchangeOrderID, time.Now().UTC())
			return nil, false, false
		}
		if curSide != "" && evt.OrderSide != "" && evt.OrderSide == curSide {
			slog.Warn("live: rejecting untracked WS exit event whose OrderSide matches current open side",
				"symbol", symbol, "clientOrderID", evt.ClientOrderID, "orderSide", evt.OrderSide, "curSide", curSide)
			b.markStaleExitOrderLocked(evt.ClientOrderID, evt.ExchangeOrderID, time.Now().UTC())
			return nil, false, false
		}
		if isTaggedAlgoExitClientID(evt.ClientOrderID) && hasProt && prot != nil && (prot.SLOrderID != 0 || prot.TPOrderID != 0) &&
			!matchesActiveProtectionExit(prot, evt.ClientOrderID, evt.ExchangeOrderID) {
			slog.Warn("live: ignoring untracked algo exit event mismatched with active protection order IDs",
				"symbol", symbol, "clientOrderID", evt.ClientOrderID, "exchangeOrderID", evt.ExchangeOrderID,
				"activeSLID", prot.SLOrderID, "activeTPID", prot.TPOrderID)
			b.markStaleExitOrderLocked(evt.ClientOrderID, evt.ExchangeOrderID, time.Now().UTC())
			return nil, false, false
		}
		if strings.HasPrefix(evt.ClientOrderID, "live_emg_") && curGen > 0 && !b.ClosingInFlight[symbol] && b.ClosingReason[symbol] == "" {
			slog.Warn("live: ignoring untracked live_emg exit event after position generation change",
				"symbol", symbol, "clientOrderID", evt.ClientOrderID, "curGen", curGen)
			b.markStaleExitOrderLocked(evt.ClientOrderID, evt.ExchangeOrderID, time.Now().UTC())
			return nil, false, false
		}
		rec := &model.LiveOrderRecord{
			ClientOrderID:       evt.ClientOrderID,
			ExchangeOrderID:     evt.ExchangeOrderID,
			Symbol:              symbol,
			Side:                model.OppositeSide(curSide),
			IsEntry:             false,
			Status:              evt.Status,
			TargetQty:           evt.CumFilledQty,
			CumulativeFilledQty: decimal.Zero,
			AvgPrice:            evt.AvgPrice,
			PositionGeneration:  curGen,
			PositionSide:        curSide,
			CreatedAt:           time.Now().UTC(),
		}
		b.OrdersByClient[evt.ClientOrderID] = rec
		if evt.ExchangeOrderID != 0 {
			b.OrdersByExchangeID[evt.ExchangeOrderID] = rec
		}
		return rec, true, true
	}
	return nil, false, false
}

func (b *BinanceLiveBroker) applyOrderUpdateMetaLocked(rec *model.LiveOrderRecord, evt model.OrderTradeUpdateEvent) decimal.Decimal {
	prevCumFilled := rec.CumulativeFilledQty
	deltaFilled := evt.CumFilledQty.Sub(prevCumFilled)
	if deltaFilled.IsNegative() {
		deltaFilled = decimal.Zero
	}

	rec.ExchangeOrderID = evt.ExchangeOrderID
	rec.Status = evt.Status
	// Pastikan CumulativeFilledQty monotonic agar event out-of-order atau duplikat tidak pernah mengurangi posisi/fee dua kali.
	if evt.CumFilledQty.GreaterThan(prevCumFilled) {
		rec.CumulativeFilledQty = evt.CumFilledQty
	}
	if evt.AvgPrice.GreaterThan(decimal.Zero) {
		rec.AvgPrice = evt.AvgPrice
	}
	b.OrdersByExchangeID[evt.ExchangeOrderID] = rec
	return deltaFilled
}

func (b *BinanceLiveBroker) recordEntryFeeLocked(rec *model.LiveOrderRecord, evt model.OrderTradeUpdateEvent) {
	symbol := evt.Symbol
	if b.EntryFeesUSDT == nil {
		b.EntryFeesUSDT = make(map[string]decimal.Decimal)
	}
	if b.EntryWasMaker == nil {
		b.EntryWasMaker = make(map[string]bool)
	}
	if evt.HasFillMeta {
		b.EntryWasMaker[symbol] = evt.IsMaker
		// Hitung delta komisi terhadap CumulativeFeeQty agar WS commission tetap tercatat walau REST MARKET RESULT lebih dulu mengisi CumulativeFilledQty.
		feeDelta := evt.CumFilledQty.Sub(rec.CumulativeFeeQty)
		if feeDelta.GreaterThan(decimal.Zero) {
			if evt.Commission.GreaterThan(decimal.Zero) && isUSDCommissionAsset(evt.CommissionAsset) {
				b.EntryFeesUSDT[symbol] = b.EntryFeesUSDT[symbol].Add(evt.Commission)
			} else if evt.AvgPrice.GreaterThan(decimal.Zero) {
				chunkQty := evt.LastFilledQty
				if chunkQty.LessThanOrEqual(decimal.Zero) || chunkQty.GreaterThan(feeDelta) {
					chunkQty = feeDelta
				}
				rate := b.effectiveFeeRate(evt.IsMaker)
				b.EntryFeesUSDT[symbol] = b.EntryFeesUSDT[symbol].Add(chunkQty.Mul(evt.AvgPrice).Mul(decimal.NewFromFloat(rate)))
			}
			rec.CumulativeFeeQty = evt.CumFilledQty
		}
	} else if _, set := b.EntryWasMaker[symbol]; !set {
		effOrderType := effectiveEntryOrderType(rec.EntryOrderType, b.Cfg.EntryOrderType)
		b.EntryWasMaker[symbol] = strings.EqualFold(effOrderType, "LIMIT")
	}
}

func (b *BinanceLiveBroker) buildEntrySlippageRecordLocked(rec *model.LiveOrderRecord, evt model.OrderTradeUpdateEvent) *model.ExecutionSlippageRecord {
	if rec.SlippageLogged || evt.AvgPrice.LessThanOrEqual(decimal.Zero) {
		return nil
	}
	symbol := evt.Symbol
	refP := rec.RefPrice
	refSrc := rec.RefSource
	effType := effectiveEntryOrderType(rec.EntryOrderType, b.Cfg.EntryOrderType)
	isMarket := strings.EqualFold(effType, "MARKET")
	if refP.LessThanOrEqual(decimal.Zero) {
		if !isMarket && rec.LimitPrice.GreaterThan(decimal.Zero) {
			refP = rec.LimitPrice
			refSrc = "LIMIT_PRICE"
		} else if mark := b.LastMarkPrices[symbol]; mark.GreaterThan(decimal.Zero) {
			refP = mark
			refSrc = "MARK"
		}
	}
	execSide := model.ExecSideForEntry(rec.Side)
	bps, ok := model.ComputeSlippageBps(execSide, refP, evt.AvgPrice)
	if !ok {
		return nil
	}
	kind := "ENTRY_LIMIT"
	orderType := "LIMIT"
	if isMarket {
		kind = "ENTRY_MARKET"
		orderType = "MARKET"
	}
	stratID := normalizeBrokerStrategyID(rec.StrategyID)
	posSide := "LONG"
	if rec.Side == model.SideShort {
		posSide = "SHORT"
	}
	qty := rec.CumulativeFilledQty
	if qty.LessThanOrEqual(decimal.Zero) {
		qty = evt.CumFilledQty
	}
	rec.SlippageLogged = true
	return &model.ExecutionSlippageRecord{
		Mode:            "LIVE",
		ClientOrderID:   rec.ClientOrderID,
		ExchangeOrderID: evt.ExchangeOrderID,
		Symbol:          symbol,
		StrategyID:      stratID,
		Sleeve:          model.SleeveFromStrategyID(stratID),
		PositionSide:    posSide,
		ExecSide:        execSide,
		Kind:            kind,
		OrderType:       orderType,
		RefSource:       refSrc,
		RefPrice:        refP,
		FillPrice:       evt.AvgPrice,
		Qty:             qty,
		NotionalUSDT:    evt.AvgPrice.Mul(qty),
		SlippageBps:     bps,
		ExecutedAt:      time.Now().UTC(),
	}
}

func (b *BinanceLiveBroker) processEntryOrderUpdateLocked(evt model.OrderTradeUpdateEvent, rec *model.LiveOrderRecord) (*model.ExecutionSlippageRecord, *model.ExecutionOrderLifecycle, model.ProtectionPlanAction, bool, bool) {
	symbol := evt.Symbol
	var entrySlipRec *model.ExecutionSlippageRecord
	var lifeRec *model.ExecutionOrderLifecycle
	var plan model.ProtectionPlanAction
	var needPlanExecution bool
	now := time.Now().UTC()

	switch evt.Status {
	case model.StatusPartiallyFilled, model.StatusFilled:
		if evt.CumFilledQty.GreaterThan(decimal.Zero) {
			b.recordEntryFeeLocked(rec, evt)
			if evt.Status == model.StatusFilled {
				delete(b.ReservedEntryMargins, rec.ClientOrderID)
				entrySlipRec = b.buildEntrySlippageRecordLocked(rec, evt)
				lRec := b.buildEntryLifecycleFromRecord(rec, "FILLED", "FILLED", now)
				lifeRec = &lRec
			} else {
				lev := b.Cfg.AccountLeverage
				if lev <= 0 {
					lev = 8.0
				}
				if remQty := rec.TargetQty.Sub(rec.CumulativeFilledQty); remQty.GreaterThan(decimal.Zero) {
					refPrice := rec.LimitPrice
					if refPrice.LessThanOrEqual(decimal.Zero) {
						refPrice = evt.AvgPrice
					}
					if refPrice.GreaterThan(decimal.Zero) {
						b.ReservedEntryMargins[rec.ClientOrderID] = refPrice.Mul(remQty).Div(decimal.NewFromFloat(lev))
					}
				} else {
					delete(b.ReservedEntryMargins, rec.ClientOrderID)
				}
				lRec := b.buildEntryLifecycleFromRecord(rec, "PARTIALLY_FILLED", "", now)
				lifeRec = &lRec
			}
			plan, needPlanExecution = b.applyEntryFillLocked(rec, rec.CumulativeFilledQty, evt.AvgPrice, now)
		}
	case model.StatusCanceled, model.StatusExpired:
		delete(b.ReservedEntryMargins, rec.ClientOrderID)
		if evt.CumFilledQty.GreaterThan(decimal.Zero) {
			b.recordEntryFeeLocked(rec, evt)
			b.InitialQtys[symbol] = evt.CumFilledQty
			entrySlipRec = b.buildEntrySlippageRecordLocked(rec, evt)
			termReason := string(evt.Status)
			if evt.Status == model.StatusExpired {
				termReason = "PARTIAL_TIMEOUT"
			}
			lRec := b.buildEntryLifecycleFromRecord(rec, "FILLED", termReason, now)
			lifeRec = &lRec
			plan, needPlanExecution = b.applyEntryFillLocked(rec, evt.CumFilledQty, evt.AvgPrice, now)
		} else {
			status := "CANCELED"
			termReason := "CANCELED"
			if evt.Status == model.StatusExpired {
				status = "EXPIRED"
				termReason = "TIMEOUT"
			}
			lRec := b.buildEntryLifecycleFromRecord(rec, status, termReason, now)
			lifeRec = &lRec
			delete(b.OrdersByExchangeID, evt.ExchangeOrderID)
			b.rollbackReservedEntryLocked(symbol, rec.ClientOrderID)
		}
	case model.StatusRejected:
		lRec := b.buildEntryLifecycleFromRecord(rec, "REJECTED", "EXCHANGE_REJECTED", now)
		lifeRec = &lRec
		delete(b.ReservedEntryMargins, rec.ClientOrderID)
		delete(b.OrdersByExchangeID, evt.ExchangeOrderID)
		b.rollbackReservedEntryLocked(symbol, rec.ClientOrderID)
	}
	return entrySlipRec, lifeRec, plan, needPlanExecution, false
}

func (b *BinanceLiveBroker) dispatchEntryOrderSideEffects(entrySlipRec *model.ExecutionSlippageRecord, lifeRec *model.ExecutionOrderLifecycle, plan model.ProtectionPlanAction, needPlanExecution bool) {
	if entrySlipRec != nil {
		b.emitSlippageRecord(*entrySlipRec)
	}
	if lifeRec != nil {
		b.emitOrderLifecycle(*lifeRec)
	}
	if needPlanExecution {
		p := plan
		b.goAsync(func() { b.executeProtectionPlan(p) })
	}
}

// consumeAccountUpdateOverlapLocked reconciles an earlier ACCOUNT_UPDATE quantity reduction
// with a cumulative exit fill so neither misses intermediate chunks nor double-deducts already-reflected chunks.
func (b *BinanceLiveBroker) consumeAccountUpdateOverlapLocked(symbol string, curPos, deltaSub decimal.Decimal) (netDeduct decimal.Decimal, partialOverlap bool) {
	if curPos.GreaterThan(decimal.Zero) {
		lastPrev := b.LastAccountPosPrevQty[symbol]
		if lastPrev.GreaterThan(curPos) {
			absorbed := lastPrev.Sub(curPos)
			if absorbed.GreaterThanOrEqual(deltaSub) {
				newPrev := lastPrev.Sub(deltaSub)
				if newPrev.GreaterThan(curPos) {
					b.LastAccountPosPrevQty[symbol] = newPrev
				} else {
					delete(b.LastAccountPosPrevQty, symbol)
				}
				return decimal.Zero, false
			}
			delete(b.LastAccountPosPrevQty, symbol)
			return deltaSub.Sub(absorbed), true
		}
	}
	return deltaSub, false
}

func (b *BinanceLiveBroker) recordPartialExitChunkLocked(rec *model.LiveOrderRecord, evt model.OrderTradeUpdateEvent, deltaFilled decimal.Decimal) bool {
	symbol := evt.Symbol
	if b.ExitRealizedProfits == nil {
		b.ExitRealizedProfits = make(map[string]decimal.Decimal)
	}
	if b.ExitFeesUSDT == nil {
		b.ExitFeesUSDT = make(map[string]decimal.Decimal)
	}
	b.ExitRealizedProfits[symbol] = b.ExitRealizedProfits[symbol].Add(evt.RealizedProfit)
	if evt.Commission.GreaterThan(decimal.Zero) && isUSDCommissionAsset(evt.CommissionAsset) {
		b.ExitFeesUSDT[symbol] = b.ExitFeesUSDT[symbol].Add(evt.Commission)
	} else if evt.HasFillMeta && evt.AvgPrice.GreaterThan(decimal.Zero) {
		chunkQty := evt.LastFilledQty
		if chunkQty.LessThanOrEqual(decimal.Zero) {
			chunkQty = deltaFilled
		}
		rate := b.effectiveFeeRate(evt.IsMaker)
		b.ExitFeesUSDT[symbol] = b.ExitFeesUSDT[symbol].Add(chunkQty.Mul(evt.AvgPrice).Mul(decimal.NewFromFloat(rate)))
	}
	partialOverlap := false
	if rec != nil {
		unapplied := evt.CumFilledQty.Sub(rec.AppliedExitQty)
		if unapplied.GreaterThan(decimal.Zero) {
			curPos := b.ActivePositions[symbol]
			netDeduct, overlap := b.consumeAccountUpdateOverlapLocked(symbol, curPos, unapplied)
			partialOverlap = overlap
			if netDeduct.IsZero() {
				rec.AppliedExitQty = evt.CumFilledQty
				if prot := b.Protections[symbol]; prot != nil {
					prot.ProtectedQty = curPos
				}
			} else if curPos.GreaterThan(netDeduct) {
				rem := curPos.Sub(netDeduct)
				b.ActivePositions[symbol] = rem
				rec.AppliedExitQty = evt.CumFilledQty
				if prot := b.Protections[symbol]; prot != nil {
					prot.ProtectedQty = rem
				}
			}
		}
	}
	return partialOverlap
}

func (b *BinanceLiveBroker) classifyExitOrderLocked(evt model.OrderTradeUpdateEvent, rec *model.LiveOrderRecord) (*model.LivePositionProtection, bool, bool, bool, bool) {
	symbol := evt.Symbol
	prot, hasProt := b.Protections[symbol]
	isTrackedSL := hasProt && prot != nil && ((evt.ExchangeOrderID != 0 && evt.ExchangeOrderID == prot.SLOrderID) || (evt.ClientOrderID != "" && evt.ClientOrderID == prot.SLClientAlgoID))
	isTrackedTP := hasProt && prot != nil && ((evt.ExchangeOrderID != 0 && evt.ExchangeOrderID == prot.TPOrderID) || (evt.ClientOrderID != "" && evt.ClientOrderID == prot.TPClientAlgoID))
	if !isTrackedSL && rec != nil && !rec.IsEntry && rec.SLPrice.GreaterThan(decimal.Zero) &&
		(strings.HasPrefix(rec.ClientOrderID, "ALGO_SL_") || strings.HasPrefix(rec.ClientOrderID, "ALGOSL_") || strings.HasPrefix(rec.ClientOrderID, "live_sl")) {
		isTrackedSL = true
	}
	if !isTrackedTP && rec != nil && !rec.IsEntry && rec.TPPrice.GreaterThan(decimal.Zero) &&
		(strings.HasPrefix(rec.ClientOrderID, "ALGO_TP_") || strings.HasPrefix(rec.ClientOrderID, "ALGOTP_")) {
		isTrackedTP = true
	}
	isSystemClose := isTrackedSL || isTrackedTP || b.ClosingInFlight[symbol] || strings.HasPrefix(evt.ClientOrderID, "live_emg_")
	return prot, hasProt, isTrackedSL, isTrackedTP, isSystemClose
}

func (b *BinanceLiveBroker) handlePartialExitLocked(
	evt model.OrderTradeUpdateEvent,
	rec *model.LiveOrderRecord,
	deltaFilled decimal.Decimal,
	prot *model.LivePositionProtection,
	hasProt, isTrackedSL, isTrackedTP, isSystemClose, untrackedSynthetic bool,
) (orderPartialExitOutcome, decimal.Decimal, bool) {
	symbol := evt.Symbol
	prevPosQty, hadPos := b.ActivePositions[symbol]
	if !hadPos || !evt.CumFilledQty.GreaterThan(decimal.Zero) {
		return partialExitNone, prevPosQty, false
	}

	// Tangani ketiga kasus pengurutan event apabila penutupan ini hanya parsial (masih ada sisa posisi aktif),
	// baik untuk close eksternal/manual maupun system exit (misal SL lama qty lebih kecil saat limit masih mengisi, atau partial emergency close):
	// 1) ACCOUNT_UPDATE tiba lebih dulu dengan pengurangan sementara posisi tersisa > 0,
	// 2) ORDER_TRADE_UPDATE tiba lebih dulu sehingga prevPosQty > deltaSub,
	// 3) Ambigu (prevPosQty < deltaSub tanpa jejak LastAccountPosPrevQty) -> konfirmasi REST PositionRisk dulu sebelum membatalkan SL/TP.
	deltaSub := deltaFilled
	if rec != nil {
		deltaSub = evt.CumFilledQty.Sub(rec.AppliedExitQty)
		if deltaSub.LessThanOrEqual(decimal.Zero) {
			return partialExitConsumed, prevPosQty, false
		}
	} else if deltaSub.LessThanOrEqual(decimal.Zero) {
		deltaSub = evt.CumFilledQty
	}
	applyPartialExitStateLocked := func(remQty decimal.Decimal) {
		if evt.RealizedProfit.GreaterThan(decimal.Zero) || evt.RealizedProfit.IsNegative() {
			if b.ExitRealizedProfits == nil {
				b.ExitRealizedProfits = make(map[string]decimal.Decimal)
			}
			b.ExitRealizedProfits[symbol] = b.ExitRealizedProfits[symbol].Add(evt.RealizedProfit)
		}
		if evt.HasFillMeta && deltaSub.GreaterThan(decimal.Zero) {
			if b.ExitFeesUSDT == nil {
				b.ExitFeesUSDT = make(map[string]decimal.Decimal)
			}
			if evt.Commission.GreaterThan(decimal.Zero) && isUSDCommissionAsset(evt.CommissionAsset) {
				b.ExitFeesUSDT[symbol] = b.ExitFeesUSDT[symbol].Add(evt.Commission)
			} else if evt.AvgPrice.GreaterThan(decimal.Zero) {
				rate := b.effectiveFeeRate(evt.IsMaker)
				b.ExitFeesUSDT[symbol] = b.ExitFeesUSDT[symbol].Add(deltaSub.Mul(evt.AvgPrice).Mul(decimal.NewFromFloat(rate)))
			}
		}
		if isSystemClose {
			delete(b.ClosingInFlight, symbol)
			delete(b.ClosingReason, symbol)
		}
		if hasProt && prot != nil {
			prot.ProtectedQty = remQty
			if isTrackedSL && ((evt.ExchangeOrderID != 0 && evt.ExchangeOrderID == prot.SLOrderID) || (evt.ClientOrderID != "" && evt.ClientOrderID == prot.SLClientAlgoID)) {
				prot.SLOrderID = 0
				prot.SLClientAlgoID = ""
				prot.SLStatus = model.ProtectionFailed
				prot.SLRetryCount = 0
				prot.LastError = "partial SL filled while position remains open; re-arming SL for remaining qty"
			}
			if isTrackedTP && ((evt.ExchangeOrderID != 0 && evt.ExchangeOrderID == prot.TPOrderID) || (evt.ClientOrderID != "" && evt.ClientOrderID == prot.TPClientAlgoID)) {
				hadTPTarget := prot.TPPrice.GreaterThan(decimal.Zero)
				prot.TPOrderID = 0
				prot.TPClientAlgoID = ""
				if hadTPTarget {
					prot.TPStatus = model.ProtectionFailed
				}
			}
		}
		if rec != nil && evt.CumFilledQty.GreaterThan(rec.AppliedExitQty) {
			rec.AppliedExitQty = evt.CumFilledQty
		}
		nowMark := time.Now().UTC()
		if rec != nil {
			delete(b.OrdersByClient, rec.ClientOrderID)
			b.markStaleExitOrderLocked(rec.ClientOrderID, evt.ExchangeOrderID, nowMark)
		}
		if evt.ClientOrderID != "" && (rec == nil || evt.ClientOrderID != rec.ClientOrderID) {
			delete(b.OrdersByClient, evt.ClientOrderID)
			b.markStaleExitOrderLocked(evt.ClientOrderID, evt.ExchangeOrderID, nowMark)
		}
		if evt.ExchangeOrderID != 0 {
			delete(b.OrdersByExchangeID, evt.ExchangeOrderID)
			if rec == nil && evt.ClientOrderID == "" {
				b.markStaleExitOrderLocked("", evt.ExchangeOrderID, nowMark)
			}
		}
		b.notifyPositionSavedLocked(symbol)
	}

	netDeduct, partialOverlap := b.consumeAccountUpdateOverlapLocked(symbol, prevPosQty, deltaSub)
	if netDeduct.IsZero() {
		applyPartialExitStateLocked(prevPosQty)
		return partialExitConsumed, prevPosQty, false
	}
	if prevPosQty.GreaterThan(netDeduct) {
		remAfter := prevPosQty.Sub(netDeduct)
		if remAfter.GreaterThan(decimal.Zero) {
			b.ActivePositions[symbol] = remAfter
			applyPartialExitStateLocked(remAfter)
			return partialExitConsumed, prevPosQty, partialOverlap
		}
	}
	if prevPosQty.GreaterThan(decimal.Zero) && prevPosQty.LessThan(netDeduct) && b.ConfirmPositionZeroFn != nil {
		return partialExitNeedsZeroConfirm, prevPosQty, false
	}
	if untrackedSynthetic && hasProt && prot != nil && (prot.SLOrderID != 0 || prot.TPOrderID != 0) &&
		evt.ExchangeOrderID != prot.SLOrderID && evt.ExchangeOrderID != prot.TPOrderID &&
		b.ConfirmPositionZeroFn != nil {
		return partialExitNeedsZeroConfirm, prevPosQty, false
	}
	return partialExitNone, prevPosQty, false
}

func (b *BinanceLiveBroker) retainOpenPositionAfterUnconfirmedExitLocked(symbol string, exchangeOrderID int64, recClientID string, isTrackedSL bool, genBefore uint64, sideBefore model.Side) {
	samePos := b.currentPositionGenerationLocked(symbol) == genBefore && b.PositionSides[symbol] == sideBefore
	if samePos {
		prot, hasProt := b.Protections[symbol]
		if pQty, okPos := b.ActivePositions[symbol]; okPos && pQty.GreaterThan(decimal.Zero) && hasProt && prot != nil {
			if isTrackedSL && ((exchangeOrderID != 0 && exchangeOrderID == prot.SLOrderID) || (recClientID != "" && recClientID == prot.SLClientAlgoID)) {
				prot.SLOrderID = 0
				prot.SLClientAlgoID = ""
				prot.SLStatus = model.ProtectionFailed
				prot.SLRetryCount = 0
			}
		}
	}
	delete(b.OrdersByClient, recClientID)
	if exchangeOrderID != 0 {
		delete(b.OrdersByExchangeID, exchangeOrderID)
	}
	b.markStaleExitOrderLocked(recClientID, exchangeOrderID, time.Now().UTC())
	if samePos {
		b.notifyPositionSavedLocked(symbol)
	}
}

func slExitReasonForTier(currentTier int, closedSide model.Side, closedEntry, slPrice decimal.Decimal) string {
	switch currentTier {
	case 3:
		if slPrice.IsZero() || protection.IsSLAtOrBeyondBreakEven(closedSide, closedEntry, slPrice) {
			return "TRAILING_STOP"
		}
		return "STOP_LOSS"
	case 2:
		return "PROFIT_LOCK"
	case 1:
		return "BREAK_EVEN"
	default:
		return "STOP_LOSS"
	}
}

func (b *BinanceLiveBroker) resolveExitReasonAndSiblingCancelsLocked(
	evt model.OrderTradeUpdateEvent,
	prot *model.LivePositionProtection,
	closedSide model.Side,
	closedEntry decimal.Decimal,
	isTrackedSL, isTrackedTP bool,
) (string, []int64) {
	symbol := evt.Symbol
	currentTier := b.ProtectionTiers[symbol]
	var algoOrdersToCancel []int64
	if isTrackedSL && prot.SLOrderID != 0 && evt.ExchangeOrderID != 0 && evt.ExchangeOrderID != prot.SLOrderID {
		// SL lama terisi dalam race sebelum pembatalan SL pengganti selesai: batalkan SL baru agar tidak jadi orphan.
		algoOrdersToCancel = append(algoOrdersToCancel, prot.SLOrderID)
	}
	if isTrackedSL && prot.TPOrderID != 0 {
		algoOrdersToCancel = append(algoOrdersToCancel, prot.TPOrderID)
		return slExitReasonForTier(currentTier, closedSide, closedEntry, prot.SLPrice), algoOrdersToCancel
	}
	if isTrackedTP && prot.SLOrderID != 0 {
		algoOrdersToCancel = append(algoOrdersToCancel, prot.SLOrderID)
		return "TAKE_PROFIT", algoOrdersToCancel
	}
	if isTrackedSL {
		return slExitReasonForTier(currentTier, closedSide, closedEntry, prot.SLPrice), algoOrdersToCancel
	}
	if isTrackedTP {
		return "TAKE_PROFIT", algoOrdersToCancel
	}
	// Exit bukan dari SL algo dan bukan dari TP algo (misal Time-Stop, Emergency Close, atau Manual Close di Binance)
	var exitReason string
	if reason, exists := b.ClosingReason[symbol]; exists && reason != "" {
		exitReason = reason
	} else if strings.HasPrefix(evt.ClientOrderID, "live_emg_") {
		exitReason = "TIME_STOP_MAX_HOLDING"
	} else {
		exitReason = "MANUAL_CLOSE"
	}
	if prot.SLOrderID != 0 {
		algoOrdersToCancel = append(algoOrdersToCancel, prot.SLOrderID)
	}
	if prot.TPOrderID != 0 {
		algoOrdersToCancel = append(algoOrdersToCancel, prot.TPOrderID)
	}
	return exitReason, algoOrdersToCancel
}

func (b *BinanceLiveBroker) buildExitSlippageRecordLocked(
	evt model.OrderTradeUpdateEvent,
	prot *model.LivePositionProtection,
	clientOrderIDForRec, stratID, exitReason string,
	closedQty decimal.Decimal,
) *model.ExecutionSlippageRecord {
	if evt.AvgPrice.LessThanOrEqual(decimal.Zero) {
		return nil
	}
	symbol := evt.Symbol
	var slipKind, slipOrderType, slipRefSource string
	var slipRefPrice decimal.Decimal
	switch exitReason {
	case "STOP_LOSS", "BREAK_EVEN", "PROFIT_LOCK", "TRAILING_STOP":
		if exitReason == "STOP_LOSS" {
			slipKind = "EXIT_SL"
		} else {
			slipKind = "EXIT_TRAILING"
		}
		slipOrderType = "STOP_MARKET"
		slipRefSource = "STOP_TRIGGER"
		slipRefPrice = prot.SLPrice
		if slipRefPrice.LessThanOrEqual(decimal.Zero) {
			slipRefPrice = b.LastSentSLPrices[symbol]
		}
	case "TAKE_PROFIT":
		slipKind = "EXIT_TP"
		slipOrderType = "TAKE_PROFIT_MARKET"
		slipRefSource = "TP_TRIGGER"
		slipRefPrice = prot.TPPrice
	default:
		slipKind = "EXIT_MARKET"
		slipOrderType = "MARKET"
		slipRefSource = "MARK"
		slipRefPrice = b.LastMarkPrices[symbol]
	}
	execSide := model.ExecSideForExit(prot.Side)
	bps, ok := model.ComputeSlippageBps(execSide, slipRefPrice, evt.AvgPrice)
	if !ok {
		return nil
	}
	posSide := "LONG"
	if prot.Side == model.SideShort {
		posSide = "SHORT"
	}
	return &model.ExecutionSlippageRecord{
		Mode:            "LIVE",
		ClientOrderID:   clientOrderIDForRec,
		ExchangeOrderID: evt.ExchangeOrderID,
		Symbol:          symbol,
		StrategyID:      stratID,
		Sleeve:          model.SleeveFromStrategyID(stratID),
		PositionSide:    posSide,
		ExecSide:        execSide,
		Kind:            slipKind,
		ExitReason:      exitReason,
		OrderType:       slipOrderType,
		RefSource:       slipRefSource,
		RefPrice:        slipRefPrice,
		FillPrice:       evt.AvgPrice,
		Qty:             closedQty,
		NotionalUSDT:    evt.AvgPrice.Mul(closedQty),
		SlippageBps:     bps,
		ExecutedAt:      time.Now().UTC(),
	}
}

func (b *BinanceLiveBroker) finalizeFullExitLocked(
	evt model.OrderTradeUpdateEvent,
	rec *model.LiveOrderRecord,
	deltaFilled decimal.Decimal,
	prot *model.LivePositionProtection,
	hasProt, isTrackedSL, isTrackedTP bool,
) exitCloseSideEffects {
	symbol := evt.Symbol
	closedSide := b.PositionSides[symbol]
	closedEntry := b.PositionEntryPrices[symbol]
	delete(b.ActivePositions, symbol)
	delete(b.PositionSides, symbol)
	openTime := b.PositionOpenTimes[symbol]
	delete(b.PositionOpenTimes, symbol)

	eff := exitCloseSideEffects{cancelSymbol: symbol}
	if hasProt && prot != nil {
		var exitReason string
		exitReason, eff.algoOrdersToCancel = b.resolveExitReasonAndSiblingCancelsLocked(evt, prot, closedSide, closedEntry, isTrackedSL, isTrackedTP)

		entryPrice := b.PositionEntryPrices[symbol]
		exitPrice := evt.AvgPrice
		if exitPrice.LessThanOrEqual(decimal.Zero) {
			switch exitReason {
			case "STOP_LOSS", "BREAK_EVEN", "PROFIT_LOCK", "TRAILING_STOP":
				exitPrice = prot.SLPrice
			case "TAKE_PROFIT":
				exitPrice = prot.TPPrice
			default:
				exitPrice = entryPrice
			}
		}

		closedQty := evt.CumFilledQty
		if closedQty.LessThanOrEqual(decimal.Zero) {
			closedQty = rec.TargetQty
		}

		grossRP := b.ExitRealizedProfits[symbol].Add(evt.RealizedProfit)
		if grossRP.IsZero() && entryPrice.GreaterThan(decimal.Zero) && exitPrice.GreaterThan(decimal.Zero) {
			if prot.Side == model.SideLong {
				grossRP = exitPrice.Sub(entryPrice).Mul(closedQty)
			} else {
				grossRP = entryPrice.Sub(exitPrice).Mul(closedQty)
			}
		}

		initQty := b.InitialQtys[symbol]
		if initQty.LessThanOrEqual(decimal.Zero) {
			initQty = closedQty
		}
		var entryFeePortion, exitFee decimal.Decimal
		if totalEntryFee := b.EntryFeesUSDT[symbol]; totalEntryFee.GreaterThan(decimal.Zero) && initQty.GreaterThan(decimal.Zero) {
			ratio := closedQty.Div(initQty)
			if ratio.GreaterThan(decimal.NewFromInt(1)) {
				ratio = decimal.NewFromInt(1)
			}
			entryFeePortion = totalEntryFee.Mul(ratio)
		} else if evt.HasFillMeta && entryPrice.GreaterThan(decimal.Zero) {
			wasMaker := b.EntryWasMaker[symbol]
			entryFeePortion = entryPrice.Mul(closedQty).Mul(decimal.NewFromFloat(b.effectiveFeeRate(wasMaker)))
		}

		exitComm := b.ExitFeesUSDT[symbol]
		if deltaFilled.GreaterThan(decimal.Zero) {
			if evt.Commission.GreaterThan(decimal.Zero) && isUSDCommissionAsset(evt.CommissionAsset) {
				exitComm = exitComm.Add(evt.Commission)
			} else if exitComm.GreaterThan(decimal.Zero) && exitPrice.GreaterThan(decimal.Zero) {
				// Chunk sebelumnya terestimasi tetapi chunk terakhir memakai aset non-USD (misal BNB): lengkapi estimasi delta terakhir.
				exitComm = exitComm.Add(exitPrice.Mul(deltaFilled).Mul(decimal.NewFromFloat(b.effectiveFeeRate(evt.IsMaker))))
			}
		}
		if exitComm.GreaterThan(decimal.Zero) {
			exitFee = exitComm
		} else if evt.HasFillMeta && exitPrice.GreaterThan(decimal.Zero) {
			exitFee = exitPrice.Mul(closedQty).Mul(decimal.NewFromFloat(b.effectiveFeeRate(evt.IsMaker)))
		}

		netPnL := grossRP.Sub(entryFeePortion).Sub(exitFee)

		slToLog := b.InitialSLPrices[symbol]
		if slToLog.IsZero() {
			slToLog = prot.SLPrice
		}

		clientOrderIDForRec := rec.ClientOrderID
		if clientOrderIDForRec == "" || strings.HasPrefix(clientOrderIDForRec, "live_emg_") {
			if baseID, exists := b.PositionClientOrderIDs[symbol]; exists && baseID != "" {
				clientOrderIDForRec = baseID
			}
		}
		if clientOrderIDForRec == "" {
			clientOrderIDForRec = rec.ClientOrderID
		}

		stratID := normalizeBrokerStrategyID(b.PositionStrategyIDs[symbol])
		eff.exitSlipRec = b.buildExitSlippageRecordLocked(evt, prot, clientOrderIDForRec, stratID, exitReason, closedQty)

		eff.tradeRec = &TradeClosedRecord{
			ClientOrderID: clientOrderIDForRec,
			Symbol:        symbol,
			Side:          string(prot.Side),
			StrategyID:    stratID,
			Qty:           closedQty,
			EntryPrice:    entryPrice,
			ExitPrice:     exitPrice,
			SLPrice:       slToLog,
			TPPrice:       prot.TPPrice,
			NetPnL:        netPnL,
			MAE:           b.ActiveMAE[symbol],
			MFE:           b.ActiveMFE[symbol],
			ExitReason:    exitReason,
			OpenedAt:      openTime,
			ClosedAt:      time.Now().UTC(),
			SignalAuditID: prot.SignalAuditID,
		}
	}
	if eff.tradeRec == nil {
		eff.fallbackClosedSymbol = symbol
		eff.fallbackClosedStrat = normalizeBrokerStrategyID(b.PositionStrategyIDs[symbol])
		eff.fallbackClosedReason = strings.TrimSpace(b.ClosingReason[symbol])
		if eff.fallbackClosedReason == "" {
			eff.fallbackClosedReason = "EXCHANGE_CLOSED"
		}
	}
	eff.entryOrdersToCancel = b.cleanupClosedPositionLocked(symbol)
	nowMark := time.Now().UTC()
	delete(b.OrdersByClient, rec.ClientOrderID)
	delete(b.OrdersByExchangeID, evt.ExchangeOrderID)
	b.markStaleExitOrderLocked(rec.ClientOrderID, evt.ExchangeOrderID, nowMark)
	if evt.ClientOrderID != "" && evt.ClientOrderID != rec.ClientOrderID {
		b.markStaleExitOrderLocked(evt.ClientOrderID, 0, nowMark)
	}
	return eff
}

func (b *BinanceLiveBroker) dispatchExitCloseSideEffects(eff exitCloseSideEffects) {
	if eff.exitSlipRec != nil {
		b.emitSlippageRecord(*eff.exitSlipRec)
	}
	if eff.tradeRec != nil {
		b.notifyPositionDeleted(eff.tradeRec.Symbol)
		if b.OnStrategyCooldownRecordedFn != nil {
			b.OnStrategyCooldownRecordedFn(eff.tradeRec.Symbol, eff.tradeRec.StrategyID, eff.tradeRec.ClosedAt, eff.tradeRec.ExitReason)
		}
		if b.OnCooldownRecordedFn != nil {
			b.OnCooldownRecordedFn(eff.tradeRec.Symbol, eff.tradeRec.ClosedAt, eff.tradeRec.ExitReason)
		}
		if b.OnTradeClosedFn != nil {
			recCopy := *eff.tradeRec
			cb := b.OnTradeClosedFn
			fetchFundingFn := b.FetchFundingIncomeFn
			b.goAsync(func() {
				EnrichTradeRecordWithFunding(context.Background(), fetchFundingFn, &recCopy)
				cb(recCopy)
			})
		}
	} else if eff.fallbackClosedSymbol != "" {
		b.notifyPositionDeleted(eff.fallbackClosedSymbol)
		closedAt := time.Now().UTC()
		if b.OnStrategyCooldownRecordedFn != nil {
			b.OnStrategyCooldownRecordedFn(eff.fallbackClosedSymbol, eff.fallbackClosedStrat, closedAt, eff.fallbackClosedReason)
		}
		if b.OnCooldownRecordedFn != nil {
			b.OnCooldownRecordedFn(eff.fallbackClosedSymbol, closedAt, eff.fallbackClosedReason)
		}
	}

	for _, cancelID := range eff.algoOrdersToCancel {
		if cancelID != 0 && b.CancelAlgoOrderFn != nil {
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			_ = b.CancelAlgoOrderFn(ctx, eff.cancelSymbol, cancelID)
			cancel()
		}
	}

	if len(eff.entryOrdersToCancel) > 0 && b.CancelOrderFn != nil {
		for _, ord := range eff.entryOrdersToCancel {
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			_ = b.CancelOrderFn(ctx, ord.Symbol, ord.ExchangeOrderID, ord.ClientOrderID)
			cancel()
		}
	}
}

// HandleAlgoOrderUpdate memproses event ALGO_UPDATE dari Binance User Data Stream.
// Jika SL/TP algo order dibatalkan/kadaluarsa/ditolak saat posisi aktif masih ada, tandai FAILED agar segera diperbaiki.
func (b *BinanceLiveBroker) HandleAlgoOrderUpdate(evt model.AlgoOrderUpdateEvent) {
	if evt.Symbol == "" {
		return
	}
	status := strings.ToUpper(strings.TrimSpace(evt.AlgoStatus))
	if status != "CANCELED" && status != "EXPIRED" && status != "REJECTED" {
		return
	}

	b.Mu.Lock()
	defer b.Mu.Unlock()

	qty, hasPos := b.ActivePositions[evt.Symbol]
	if !hasPos || qty.LessThanOrEqual(decimal.Zero) || b.ClosingInFlight[evt.Symbol] {
		return
	}
	prot, hasProt := b.Protections[evt.Symbol]
	if !hasProt || prot == nil {
		return
	}

	changed := false
	if (evt.AlgoID != 0 && evt.AlgoID == prot.SLOrderID) || (evt.ClientAlgoID != "" && evt.ClientAlgoID == prot.SLClientAlgoID) {
		slog.Warn("live: ALGO_UPDATE reported SL order inactive on exchange; marking ProtectionFailed for repair",
			"symbol", evt.Symbol, "algoID", evt.AlgoID, "clientAlgoID", evt.ClientAlgoID, "status", status)
		prot.SLOrderID = 0
		prot.SLClientAlgoID = ""
		prot.SLStatus = model.ProtectionFailed
		prot.LastAttemptTime = time.Time{}
		prot.LastError = fmt.Sprintf("algo SL %s via ALGO_UPDATE", status)
		changed = true
	} else if (evt.AlgoID != 0 && evt.AlgoID == prot.TPOrderID) || (evt.ClientAlgoID != "" && evt.ClientAlgoID == prot.TPClientAlgoID) {
		slog.Warn("live: ALGO_UPDATE reported TP order inactive on exchange; marking TP ProtectionFailed for repair",
			"symbol", evt.Symbol, "algoID", evt.AlgoID, "clientAlgoID", evt.ClientAlgoID, "status", status)
		prot.TPOrderID = 0
		prot.TPClientAlgoID = ""
		prot.TPStatus = model.ProtectionFailed
		prot.LastTPAttempt = time.Time{}
		prot.LastError = fmt.Sprintf("algo TP %s via ALGO_UPDATE", status)
		changed = true
	}

	if changed {
		if evt.ClientAlgoID != "" {
			delete(b.OrdersByClient, evt.ClientAlgoID)
		}
		if evt.AlgoID != 0 {
			delete(b.OrdersByExchangeID, evt.AlgoID)
		}
		b.notifyPositionSavedLocked(evt.Symbol)
	}
}

func (b *BinanceLiveBroker) OnRealtimeTick(symbol string, bestBid, bestAsk, markPrice, tradePrice, tradeQty float64, isBuyerMaker bool, now time.Time) {
	if markPrice <= 0 {
		return
	}
	b.Mu.Lock()
	defer b.Mu.Unlock()

	qty, hasPos := b.ActivePositions[symbol]
	if !hasPos || qty.LessThanOrEqual(decimal.Zero) {
		return
	}
	entryPrice, hasEntry := b.PositionEntryPrices[symbol]
	if !hasEntry || entryPrice.LessThanOrEqual(decimal.Zero) {
		return
	}
	side := b.PositionSides[symbol]
	entryF, _ := entryPrice.Float64()
	if entryF <= 0 {
		return
	}

	if b.LastMarkPrices == nil {
		b.LastMarkPrices = make(map[string]decimal.Decimal)
	}
	if b.LastMarkUpdatedAt == nil {
		b.LastMarkUpdatedAt = make(map[string]time.Time)
	}
	b.LastMarkPrices[symbol] = decimal.NewFromFloat(markPrice)
	b.LastMarkUpdatedAt[symbol] = now

	if side == model.SideLong {
		if markPrice > entryF {
			favPct := ((markPrice - entryF) / entryF) * 100.0
			if favPct > b.ActiveMFE[symbol] {
				b.ActiveMFE[symbol] = favPct
			}
		}
		if markPrice < entryF {
			advPct := ((entryF - markPrice) / entryF) * 100.0
			if advPct > b.ActiveMAE[symbol] {
				b.ActiveMAE[symbol] = advPct
			}
		}
	} else {
		if markPrice < entryF {
			favPct := ((entryF - markPrice) / entryF) * 100.0
			if favPct > b.ActiveMFE[symbol] {
				b.ActiveMFE[symbol] = favPct
			}
		}
		if markPrice > entryF {
			advPct := ((markPrice - entryF) / entryF) * 100.0
			if advPct > b.ActiveMAE[symbol] {
				b.ActiveMAE[symbol] = advPct
			}
		}
	}

	symProtCfg := b.toProtectionConfigFor(b.PositionStrategyIDs[symbol])

	// Proteksi Dinamis Tier 1, Tier 2, & Tier 3 Trailing Stop untuk Live Trading
	atr := b.ATRAtEntry[symbol]
	if atr.GreaterThan(decimal.Zero) {
		markPriceDec := decimal.NewFromFloat(markPrice)
		prot, hasProt := b.Protections[symbol]
		currentTier := b.ProtectionTiers[symbol]

		peakPrice, hasPeak := b.PeakPrices[symbol]
		if !hasPeak || peakPrice.IsZero() {
			peakPrice = entryPrice
		}
		if side == model.SideLong {
			if markPriceDec.GreaterThan(peakPrice) {
				peakPrice = markPriceDec
				b.PeakPrices[symbol] = peakPrice
			}
		} else {
			if markPriceDec.LessThan(peakPrice) {
				peakPrice = markPriceDec
				b.PeakPrices[symbol] = peakPrice
			}
		}

		if hasProt && prot.SLStatus == model.ProtectionAcked && b.PlaceAlgoOrderFn != nil {
			var tickSize decimal.Decimal
			if b.GetExchangeFilterFn != nil {
				if f, ok := b.GetExchangeFilterFn(symbol); ok && f.TickSize.GreaterThan(decimal.Zero) {
					tickSize = f.TickSize
				}
			}

			snap := protection.PositionSnapshot{
				Symbol:         symbol,
				Side:           side,
				EntryPrice:     entryPrice,
				CurrentSLPrice: prot.SLPrice,
				PeakPrice:      peakPrice,
				ATRAtEntry:     atr,
				ProtectionTier: protection.ProtectionTier(currentTier),
				IsTP1Hit:       false,
				TickSize:       tickSize,
			}
			protDec := protection.EvaluatePositionProtection(snap, markPriceDec, symProtCfg)

			var newTargetTier int
			var newSL decimal.Decimal
			if protDec.ShouldUpdate {
				newTargetTier = int(protDec.NewTier)
				newSL = protDec.NewSLPrice
			}

			if newTargetTier > 0 && !newSL.IsZero() {

				// Throttling & Debounce Guard untuk update order SL
				if b.AlgoUpdateInFlight[symbol] {
					return
				}

				nowUTC := now
				if nowUTC.IsZero() {
					nowUTC = time.Now().UTC()
				}
				if lastFail := b.LastAlgoFailTimes[symbol]; !lastFail.IsZero() && nowUTC.Sub(lastFail) < 3*time.Second {
					return
				}
				lastUpdate := b.LastAlgoUpdateTimes[symbol]
				lastSentSL := b.LastSentSLPrices[symbol]

				// Jika masih tier yang sama (misal tier 3 trailing update berulang), batasi jeda minimal 3 detik DAN pergeseran harga >= 0.05 ATR
				if newTargetTier == currentTier {
					if nowUTC.Sub(lastUpdate) < 3*time.Second {
						return
					}
					minMove := atr.Mul(decimal.NewFromFloat(0.05))
					if tickSize.GreaterThan(decimal.Zero) {
						twoTicks := tickSize.Mul(decimal.NewFromInt(2))
						if twoTicks.GreaterThan(minMove) {
							minMove = twoTicks
						}
					}
					if !lastSentSL.IsZero() && newSL.Sub(lastSentSL).Abs().LessThan(minMove) {
						return
					}
				}

				oldSLID := prot.SLOrderID
				oldClientSLID := prot.SLClientAlgoID
				prot.PlanGeneration++
				gen := prot.PlanGeneration
				exitSide := model.OppositeSide(side)
				clientSLID := model.FormatClientID("live_sl", symbol, nowUTC)

				b.AlgoUpdateInFlight[symbol] = true
				b.LastAlgoUpdateTimes[symbol] = nowUTC

				targetQty := prot.ProtectedQty
				if targetQty.IsZero() {
					targetQty = qty
				}

				symCopy := symbol
				b.replaceStopLossAsync(slReplaceRequest{
					symbol:                  symCopy,
					exitSide:                exitSide,
					targetQty:               targetQty,
					targetSL:                newSL,
					clientSLAlgoID:          clientSLID,
					oldSLID:                 oldSLID,
					oldClientSLID:           oldClientSLID,
					generation:              gen,
					targetTier:              newTargetTier,
					maxAttempts:             1,
					markFailedOnErr:         false,
					closeOnImmediateTrigger: true,
					contextLabel:            "dynamic_protection",
					attemptTime:             nowUTC,
					onDone: func() {
						b.Mu.Lock()
						b.AlgoUpdateInFlight[symCopy] = false
						b.Mu.Unlock()
					},
				})
			}
		}
	}
}
