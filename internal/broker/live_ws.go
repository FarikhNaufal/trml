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
	tp1OrderToCancel     int64
	tp1ClientOrder       string
	entryOrdersToCancel  []model.LiveOrderRecord
}

func (b *BinanceLiveBroker) HandleUserDataOrderUpdateDetailed(evt model.OrderTradeUpdateEvent) {
	if b.handleTP1OrderUpdate(evt) {
		return
	}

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

func (b *BinanceLiveBroker) handleTP1OrderUpdate(evt model.OrderTradeUpdateEvent) bool {
	clientOrderID := evt.ClientOrderID
	exchangeOrderID := evt.ExchangeOrderID
	symbol := evt.Symbol
	status := evt.Status
	cumFilledQty := evt.CumFilledQty
	avgPrice := evt.AvgPrice

	// Guard Kritis MISS #1: Order Partial TP1 ("ALGO_TP1_..." atau Limit Maker TP1)
	// Order penutupan TP1 reduceOnly tidak boleh masuk ke Skenario 2 (penutupan posisi penuh),
	// karena akan menghapus sisa lot runner dan proteksinya dari memori.
	now := time.Now().UTC()
	b.Mu.Lock()
	if b.isStaleOrderEventLocked(evt, now) {
		b.Mu.Unlock()
		return true
	}
	isTP1Order := strings.HasPrefix(clientOrderID, "ALGO_TP1_") || strings.HasSuffix(clientOrderID, "_TP1")
	if !isTP1Order && exchangeOrderID != 0 {
		if prot, ok := b.Protections[symbol]; ok && prot.TP1OrderID == exchangeOrderID {
			isTP1Order = true
		}
	}
	if !isTP1Order {
		b.Mu.Unlock()
		return false
	}
	if rec, exists := b.findTrackedOrderLocked(clientOrderID, exchangeOrderID); exists && b.isStaleExitOrderLocked(evt, rec) {
		slog.Warn("live: ignoring stale TP1 order update from superseded position generation or side",
			"symbol", symbol, "clientOrderID", clientOrderID, "exchangeOrderID", exchangeOrderID)
		b.markStaleExitOrderLocked(clientOrderID, exchangeOrderID, now)
		b.Mu.Unlock()
		return true
	}
	if curSide := b.PositionSides[symbol]; curSide != "" && evt.OrderSide != "" && evt.OrderSide == curSide {
		slog.Warn("live: ignoring TP1 order update whose OrderSide matches current open position side",
			"symbol", symbol, "clientOrderID", clientOrderID, "orderSide", evt.OrderSide, "curSide", curSide)
		b.markStaleExitOrderLocked(clientOrderID, exchangeOrderID, now)
		b.Mu.Unlock()
		return true
	}
	if prot, ok := b.Protections[symbol]; ok && prot != nil && (prot.TP1OrderID != 0 || prot.TP1ClientOrderID != "") {
		matchesTP1 := (exchangeOrderID != 0 && exchangeOrderID == prot.TP1OrderID) ||
			(clientOrderID != "" && clientOrderID == prot.TP1ClientOrderID)
		if !matchesTP1 {
			slog.Warn("live: ignoring untracked TP1 order update mismatched with active protection TP1 IDs",
				"symbol", symbol, "clientOrderID", clientOrderID, "exchangeOrderID", exchangeOrderID,
				"activeTP1ID", prot.TP1OrderID, "activeTP1ClientID", prot.TP1ClientOrderID)
			b.markStaleExitOrderLocked(clientOrderID, exchangeOrderID, now)
			b.Mu.Unlock()
			return true
		}
	}
	b.Mu.Unlock()

	tp1IsMaker := true
	if evt.HasFillMeta {
		tp1IsMaker = evt.IsMaker
	}
	if status == model.StatusPartiallyFilled && cumFilledQty.GreaterThan(decimal.Zero) {
		b.recordTP1PartialChunkWithFee(symbol, clientOrderID, cumFilledQty, avgPrice, evt.Commission, evt.CommissionAsset)
	} else if status == model.StatusFilled {
		b.processTP1ExecutedWithFee(symbol, cumFilledQty, avgPrice, clientOrderID, tp1IsMaker, evt.Commission, evt.CommissionAsset)
	} else if status == model.StatusCanceled || status == model.StatusExpired || status == model.StatusRejected {
		var canceledPartialRec *TradeClosedRecord
		var fullClose bool
		var siblingAlgoIDs []int64
		var entryOrdersToCancel []model.LiveOrderRecord
		b.Mu.Lock()
		if prot, ok := b.Protections[symbol]; ok && (prot.TP1OrderID == exchangeOrderID || (clientOrderID != "" && prot.TP1ClientOrderID == clientOrderID)) {
			prot.TP1OrderID = 0
			prot.TP1ClientOrderID = ""
		}
		if !b.IsTP1Hits[symbol] {
			prevFilled := b.TP1FilledQtys[symbol]
			prevCommitted := b.TP1CommittedQtys[symbol]
			if cumFilledQty.GreaterThan(prevFilled) {
				rem, recordedCum, hasPos, hasProt := b.deductTP1QtyLocked(symbol, prevCommitted, prevFilled, cumFilledQty)
				if hasPos || hasProt {
					if hasPos && b.ActivePositions[symbol].GreaterThan(decimal.Zero) {
						b.ActivePositions[symbol] = rem
					}
					if evt.Commission.GreaterThan(decimal.Zero) && isUSDCommissionAsset(evt.CommissionAsset) {
						b.TP1FeesUSDT[symbol] = b.TP1FeesUSDT[symbol].Add(evt.Commission)
					}
					prevFilled = recordedCum
				}
			}
			if prevFilled.GreaterThan(decimal.Zero) {
				exitP := avgPrice
				if exitP.IsZero() {
					exitP = b.TP1LastFillPrices[symbol]
				}
				if exitP.IsZero() {
					exitP = b.TP1Prices[symbol]
				}
				remAfter, hasPos := b.ActivePositions[symbol]
				_, hasProt := b.Protections[symbol]
				initQty := b.InitialQtys[symbol]
				// Anggap full close hanya jika sisa posisi benar-benar nol DAN memang tidak ada runner tersisa
				// (cegah double-deduction/false full close saat ACCOUNT_UPDATE datang lebih dulu untuk partial TP1).
				isZeroAfterTP1 := !hasPos || remAfter.LessThanOrEqual(decimal.Zero)
				if hasProt && isZeroAfterTP1 && (hasPos || initQty.LessThanOrEqual(decimal.Zero) || prevCommitted.Add(prevFilled).GreaterThanOrEqual(initQty)) {
					var fullRec TradeClosedRecord
					fullRec, siblingAlgoIDs, entryOrdersToCancel = b.finalizeTP1FullCloseLocked(symbol, prevFilled, exitP, clientOrderID, tp1IsMaker)
					canceledPartialRec = &fullRec
					fullClose = true
				} else {
					recVal := b.buildTP1TradeRecordLocked(symbol, prevFilled, exitP, clientOrderID, tp1IsMaker)
					canceledPartialRec = &recVal
					b.TP1CommittedQtys[symbol] = b.TP1CommittedQtys[symbol].Add(prevFilled)
					delete(b.TP1FilledQtys, symbol)
					delete(b.TP1LastFillPrices, symbol)
					b.notifyPositionSavedLocked(symbol)
				}
			}
		}
		b.Mu.Unlock()
		if fullClose && canceledPartialRec != nil {
			b.dispatchTP1FullClose(*canceledPartialRec, siblingAlgoIDs, entryOrdersToCancel)
		} else if canceledPartialRec != nil && b.OnTradeClosedFn != nil {
			recCopy := *canceledPartialRec
			cb := b.OnTradeClosedFn
			b.goAsync(func() { cb(recCopy) })
		}
	}
	if status == model.StatusFilled || status == model.StatusCanceled || status == model.StatusExpired || status == model.StatusRejected {
		b.Mu.Lock()
		b.markStaleExitOrderLocked(clientOrderID, exchangeOrderID, time.Now().UTC())
		b.Mu.Unlock()
	}
	return true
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
			if queriedRec.TP1Price.IsZero() && b.TP1Prices[symbol].GreaterThan(decimal.Zero) {
				queriedRec.TP1Price = b.TP1Prices[symbol]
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
	// Jika posisi sudah mencapai TP1 milestone, tolak penambahan fill ke runner
	if b.IsTP1Hits[symbol] {
		slog.Warn("live: received entry fill after TP1 milestone reached; ignoring to protect runner state", "symbol", symbol, "orderID", evt.ExchangeOrderID)
		return nil, nil, model.ProtectionPlanAction{}, false, true
	}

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
		if slPrice.IsZero() || isSLAtOrBeyondBreakEven(closedSide, closedEntry, slPrice) {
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
		if prot.TP1OrderID != 0 {
			eff.tp1OrderToCancel = prot.TP1OrderID
			eff.tp1ClientOrder = prot.TP1ClientOrderID
		}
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

	if eff.tp1OrderToCancel != 0 && b.CancelOrderFn != nil {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		_ = b.CancelOrderFn(ctx, eff.cancelSymbol, eff.tp1OrderToCancel, eff.tp1ClientOrder)
		cancel()
	}

	if len(eff.entryOrdersToCancel) > 0 && b.CancelOrderFn != nil {
		for _, ord := range eff.entryOrdersToCancel {
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			_ = b.CancelOrderFn(ctx, ord.Symbol, ord.ExchangeOrderID, ord.ClientOrderID)
			cancel()
		}
	}
}

// recordTP1PartialChunk mencatat fill parsial berulang dari resting Limit Maker TP1
// agar ActivePositions dan delta qty tetap sinkron sebelum StatusFilled final tiba.
func (b *BinanceLiveBroker) recordTP1PartialChunk(symbol, clientOrderID string, cumFilledQty, avgPrice decimal.Decimal) {
	b.recordTP1PartialChunkWithFee(symbol, clientOrderID, cumFilledQty, avgPrice, decimal.Zero, "")
}

// deductTP1QtyLocked menghitung sisa qty posisi secara SSOT setelah potongan TP1 tanpa double deduction
// bila ACCOUNT_UPDATE / RefreshAccount tiba lebih awal daripada event ORDER_TRADE_UPDATE.
func (b *BinanceLiveBroker) deductTP1QtyLocked(
	symbol string,
	prevCommitted, prevFilled, newCumFilled decimal.Decimal,
) (remQty, recordedCum decimal.Decimal, hasPos bool, hasProt bool) {
	curQty, okPos := b.ActivePositions[symbol]
	_, okProt := b.Protections[symbol]
	if (!okPos || curQty.LessThanOrEqual(decimal.Zero)) && !okProt {
		return decimal.Zero, newCumFilled, false, false
	}

	initQty := b.InitialQtys[symbol]
	deductQty := newCumFilled
	if prevFilled.GreaterThan(decimal.Zero) {
		deductQty = newCumFilled.Sub(prevFilled)
		if deductQty.IsNegative() {
			deductQty = decimal.Zero
		}
	}
	recordedCum = newCumFilled
	if okPos && curQty.GreaterThan(decimal.Zero) && deductQty.GreaterThan(curQty) {
		deductQty = curQty
		if prevFilled.GreaterThan(decimal.Zero) {
			recordedCum = prevFilled.Add(deductQty)
		} else {
			recordedCum = deductQty
		}
	}

	if !okPos || curQty.LessThanOrEqual(decimal.Zero) {
		return decimal.Zero, recordedCum, okPos, okProt
	}

	if initQty.GreaterThan(decimal.Zero) {
		expectedRem := initQty.Sub(prevCommitted.Add(recordedCum))
		if expectedRem.IsNegative() {
			expectedRem = decimal.Zero
		}
		if curQty.GreaterThan(expectedRem) {
			remQty = curQty.Sub(deductQty)
			if expectedRem.GreaterThan(decimal.Zero) && remQty.LessThan(expectedRem) {
				remQty = expectedRem
			}
		} else {
			remQty = curQty
		}
	} else {
		remQty = curQty.Sub(deductQty)
	}
	if remQty.IsNegative() {
		remQty = decimal.Zero
	}
	return remQty, recordedCum, okPos, okProt
}

func (b *BinanceLiveBroker) recordTP1PartialChunkWithFee(symbol, clientOrderID string, cumFilledQty, avgPrice, commission decimal.Decimal, commissionAsset string) {
	b.Mu.Lock()
	defer b.Mu.Unlock()

	if b.IsTP1Hits[symbol] {
		return
	}
	prevFilled := b.TP1FilledQtys[symbol]
	if cumFilledQty.LessThanOrEqual(prevFilled) {
		return
	}

	remQty, recordedCum, hasPos, hasProt := b.deductTP1QtyLocked(symbol, b.TP1CommittedQtys[symbol], prevFilled, cumFilledQty)
	if !hasPos && !hasProt {
		return
	}
	if hasPos && b.ActivePositions[symbol].GreaterThan(decimal.Zero) {
		b.ActivePositions[symbol] = remQty
	}

	b.TP1FilledQtys[symbol] = recordedCum
	if commission.GreaterThan(decimal.Zero) && isUSDCommissionAsset(commissionAsset) {
		if b.TP1FeesUSDT == nil {
			b.TP1FeesUSDT = make(map[string]decimal.Decimal)
		}
		b.TP1FeesUSDT[symbol] = b.TP1FeesUSDT[symbol].Add(commission)
	}
	if avgPrice.GreaterThan(decimal.Zero) {
		b.TP1LastFillPrices[symbol] = avgPrice
	}

	if prot, ok := b.Protections[symbol]; ok && prot != nil && hasPos {
		prot.ProtectedQty = remQty
	}
	if clientOrderID != "" {
		if ord, exists := b.OrdersByClient[clientOrderID]; exists {
			ord.Status = model.StatusPartiallyFilled
			ord.CumulativeFilledQty = b.TP1FilledQtys[symbol]
			if avgPrice.GreaterThan(decimal.Zero) {
				ord.AvgPrice = avgPrice
			}
		}
	}
	b.notifyPositionSavedLocked(symbol)
}

func (b *BinanceLiveBroker) finalizeTP1FullCloseLocked(
	symbol string,
	closedQty, exitPrice decimal.Decimal,
	clientOrderID string,
	isMaker bool,
) (TradeClosedRecord, []int64, []model.LiveOrderRecord) {
	var siblingAlgoIDs []int64
	if prot, ok := b.Protections[symbol]; ok && prot != nil {
		if prot.SLOrderID != 0 {
			siblingAlgoIDs = append(siblingAlgoIDs, prot.SLOrderID)
		}
		if prot.TPOrderID != 0 {
			siblingAlgoIDs = append(siblingAlgoIDs, prot.TPOrderID)
		}
	}
	tradeRec := b.buildTP1TradeRecordLocked(symbol, closedQty, exitPrice, clientOrderID, isMaker)
	tradeRec.ExitReason = "TAKE_PROFIT"
	entryOrdersToCancel := b.cleanupClosedPositionLocked(symbol)
	b.notifyPositionDeleted(symbol)
	return tradeRec, siblingAlgoIDs, entryOrdersToCancel
}

func (b *BinanceLiveBroker) dispatchTP1FullClose(
	tradeRec TradeClosedRecord,
	siblingAlgoIDs []int64,
	entryOrdersToCancel []model.LiveOrderRecord,
) {
	if b.OnStrategyCooldownRecordedFn != nil {
		b.OnStrategyCooldownRecordedFn(tradeRec.Symbol, tradeRec.StrategyID, tradeRec.ClosedAt, tradeRec.ExitReason)
	}
	if b.OnCooldownRecordedFn != nil {
		b.OnCooldownRecordedFn(tradeRec.Symbol, tradeRec.ClosedAt, tradeRec.ExitReason)
	}
	if b.OnTradeClosedFn != nil {
		cb := b.OnTradeClosedFn
		b.goAsync(func() { cb(tradeRec) })
	}
	if b.CancelAlgoOrderFn != nil {
		for _, algoID := range siblingAlgoIDs {
			ctxC, cancelC := context.WithTimeout(context.Background(), 5*time.Second)
			_ = b.CancelAlgoOrderFn(ctxC, tradeRec.Symbol, algoID)
			cancelC()
		}
	}
	if b.CancelOrderFn != nil {
		for _, ord := range entryOrdersToCancel {
			ctxC, cancelC := context.WithTimeout(context.Background(), 5*time.Second)
			_ = b.CancelOrderFn(ctxC, ord.Symbol, ord.ExchangeOrderID, ord.ClientOrderID)
			cancelC()
		}
	}
}

func (b *BinanceLiveBroker) buildTP1TradeRecordLocked(
	symbol string,
	closedQty, exitPrice decimal.Decimal,
	clientOrderID string,
	isMaker bool,
) TradeClosedRecord {
	side := b.PositionSides[symbol]
	ePrice := b.PositionEntryPrices[symbol]
	prot, ok := b.Protections[symbol]

	var grossPnL decimal.Decimal
	if side == model.SideLong {
		grossPnL = exitPrice.Sub(ePrice).Mul(closedQty)
	} else {
		grossPnL = ePrice.Sub(exitPrice).Mul(closedQty)
	}

	feeRate := b.effectiveFeeRate(isMaker)
	exitFee := b.TP1FeesUSDT[symbol]
	delete(b.TP1FeesUSDT, symbol)
	if exitFee.LessThanOrEqual(decimal.Zero) {
		exitFee = exitPrice.Mul(closedQty).Mul(decimal.NewFromFloat(feeRate))
	}

	initQty := b.InitialQtys[symbol]
	var entryFee decimal.Decimal
	if totalEntryFee := b.EntryFeesUSDT[symbol]; totalEntryFee.GreaterThan(decimal.Zero) && initQty.GreaterThan(decimal.Zero) {
		ratio := closedQty.Div(initQty)
		if ratio.GreaterThan(decimal.NewFromInt(1)) {
			ratio = decimal.NewFromInt(1)
		}
		entryFee = totalEntryFee.Mul(ratio)
	} else {
		wasMaker, tracked := b.EntryWasMaker[symbol]
		effEntryType := effectiveEntryOrderType(b.PositionEntryOrderTypes[symbol], b.Cfg.EntryOrderType)
		entryIsMaker := (tracked && wasMaker) || (!tracked && strings.EqualFold(effEntryType, "LIMIT"))
		entryFee = ePrice.Mul(closedQty).Mul(decimal.NewFromFloat(b.effectiveFeeRate(entryIsMaker)))
	}
	netPnL := grossPnL.Sub(entryFee).Sub(exitFee)

	initialSL := b.InitialSLPrices[symbol]
	if initialSL.IsZero() && ok {
		initialSL = prot.SLPrice
	}
	sigID := int64(0)
	if ok {
		sigID = prot.SignalAuditID
	}

	return TradeClosedRecord{
		ClientOrderID: clientOrderID,
		Symbol:        symbol,
		Side:          string(side),
		StrategyID:    normalizeBrokerStrategyID(b.PositionStrategyIDs[symbol]),
		Qty:           closedQty,
		EntryPrice:    ePrice,
		ExitPrice:     exitPrice,
		SLPrice:       initialSL,
		TPPrice:       b.TP1Prices[symbol],
		NetPnL:        netPnL,
		MAE:           b.ActiveMAE[symbol],
		MFE:           b.ActiveMFE[symbol],
		ExitReason:    "PARTIAL_TAKE_PROFIT",
		OpenedAt:      b.PositionOpenTimes[symbol],
		ClosedAt:      time.Now().UTC(),
		SignalAuditID: sigID,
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

func (b *BinanceLiveBroker) processTP1Executed(
	symbol string,
	actualCloseQty, actualExitPrice decimal.Decimal,
	clientOrderID string,
	isMaker bool,
) {
	b.processTP1ExecutedWithFee(symbol, actualCloseQty, actualExitPrice, clientOrderID, isMaker, decimal.Zero, "")
}

// processTP1ExecutedWithFee memproses eksekusi TP1 beserta komisi WS aktual, memperbarui runner lot,
// dan menggeser SL ke Break-Even secara asinkron tanpa memblokir read-loop WS.
func (b *BinanceLiveBroker) processTP1ExecutedWithFee(
	symbol string,
	actualCloseQty, actualExitPrice decimal.Decimal,
	clientOrderID string,
	isMaker bool,
	commission decimal.Decimal,
	commissionAsset string,
) {
	b.Mu.Lock()
	if b.IsTP1Hits[symbol] {
		b.Mu.Unlock()
		return
	}
	b.IsTP1Hits[symbol] = true
	delete(b.TP1InFlight, symbol)

	// Lepaskan dan batalkan sisa order entry limit yang belum terisi agar runner tidak bertambah tanpa SL.
	pendingEntriesToCancel := b.collectAndDetachPendingEntriesLocked(symbol)

	prevFilled := b.TP1FilledQtys[symbol]
	prevPrice := b.TP1LastFillPrices[symbol]
	prevCommitted := b.TP1CommittedQtys[symbol]
	delete(b.TP1FilledQtys, symbol)
	delete(b.TP1LastFillPrices, symbol)
	delete(b.TP1CommittedQtys, symbol)

	curQty, hasPos := b.ActivePositions[symbol]
	_, hasProt := b.Protections[symbol]
	if (!hasPos || curQty.LessThanOrEqual(decimal.Zero)) && !hasProt {
		b.Mu.Unlock()
		b.cancelEntryOrdersAsync(pendingEntriesToCancel)
		return
	}

	if commission.GreaterThan(decimal.Zero) && isUSDCommissionAsset(commissionAsset) {
		if b.TP1FeesUSDT == nil {
			b.TP1FeesUSDT = make(map[string]decimal.Decimal)
		}
		b.TP1FeesUSDT[symbol] = b.TP1FeesUSDT[symbol].Add(commission)
	}

	ratio := b.Cfg.PartialTP1Ratio
	if ratio <= 0.05 || ratio >= 0.95 {
		ratio = 0.50
	}
	initQty := b.InitialQtys[symbol]
	if actualCloseQty.IsZero() {
		baseQty := curQty
		if baseQty.LessThanOrEqual(decimal.Zero) {
			baseQty = initQty
		}
		actualCloseQty = baseQty.Mul(decimal.NewFromFloat(ratio))
	}
	if actualCloseQty.LessThanOrEqual(decimal.Zero) {
		b.Mu.Unlock()
		b.cancelEntryOrdersAsync(pendingEntriesToCancel)
		return
	}

	if actualExitPrice.IsZero() {
		if !prevPrice.IsZero() {
			actualExitPrice = prevPrice
		} else {
			actualExitPrice = b.TP1Prices[symbol]
		}
	}

	// Cegah double deduction secara SSOT jika ACCOUNT_UPDATE / RefreshAccount lebih dulu memotong ActivePositions.
	remQty, recordedCloseQty, _, _ := b.deductTP1QtyLocked(symbol, prevCommitted, prevFilled, actualCloseQty)
	actualCloseQty = recordedCloseQty

	if remQty.LessThanOrEqual(decimal.Zero) {
		tradeRec, siblingAlgoIDs, entryOrdersToCancel := b.finalizeTP1FullCloseLocked(symbol, actualCloseQty, actualExitPrice, clientOrderID, isMaker)
		entryOrdersToCancel = append(entryOrdersToCancel, pendingEntriesToCancel...)
		b.Mu.Unlock()
		b.dispatchTP1FullClose(tradeRec, siblingAlgoIDs, entryOrdersToCancel)
		return
	}
	b.ActivePositions[symbol] = remQty

	side := b.PositionSides[symbol]
	ePrice := b.PositionEntryPrices[symbol]
	prot, ok := b.Protections[symbol]

	// Pindahkan SL ke Break-Even via Unified Protection Engine
	var tickSize decimal.Decimal
	if b.GetExchangeFilterFn != nil {
		if f, ok := b.GetExchangeFilterFn(symbol); ok && f.TickSize.GreaterThan(decimal.Zero) {
			tickSize = f.TickSize
		}
	}
	var currentSL decimal.Decimal
	if ok {
		currentSL = prot.SLPrice
	}
	snap := protection.PositionSnapshot{
		Symbol:         symbol,
		Side:           side,
		EntryPrice:     ePrice,
		CurrentSLPrice: currentSL,
		InitialSLPrice: b.InitialSLPrices[symbol],
		ATRAtEntry:     b.ATRAtEntry[symbol],
		TickSize:       tickSize,
	}
	beSL := protection.CalculateBreakEvenSL(snap, b.toProtectionConfigFor(b.PositionStrategyIDs[symbol]))

	var oldSLID int64
	var oldClientSLID string
	var gen uint64 = 1
	clientSLID := model.FormatClientID("live_sl_be", symbol, time.Now().UTC())
	if ok {
		oldSLID = prot.SLOrderID
		oldClientSLID = prot.SLClientAlgoID
		prot.ProtectedQty = remQty
		prot.PlanGeneration++
		gen = prot.PlanGeneration
		prot.TP1OrderID = 0
		prot.TP1ClientOrderID = ""
	}

	if clientOrderID != "" {
		if ord, exists := b.OrdersByClient[clientOrderID]; exists {
			ord.Status = model.StatusFilled
			ord.CumulativeFilledQty = actualCloseQty
			ord.AvgPrice = actualExitPrice
		}
	}

	tradeRec := b.buildTP1TradeRecordLocked(symbol, actualCloseQty, actualExitPrice, clientOrderID, isMaker)
	b.notifyPositionSavedLocked(symbol)
	b.Mu.Unlock()

	b.cancelEntryOrdersAsync(pendingEntriesToCancel)

	if b.OnTradeClosedFn != nil {
		cb := b.OnTradeClosedFn
		b.goAsync(func() { cb(tradeRec) })
	}

	if b.PlaceAlgoOrderFn != nil {
		b.replaceStopLossAsync(slReplaceRequest{
			symbol:          symbol,
			exitSide:        model.OppositeSide(side),
			targetQty:       remQty,
			targetSL:        beSL,
			clientSLAlgoID:  clientSLID,
			oldSLID:         oldSLID,
			oldClientSLID:   oldClientSLID,
			generation:      gen,
			targetTier:      1,
			maxAttempts:     3,
			markFailedOnErr: true,
			contextLabel:    "tp1_be",
		})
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

	// Partial Take Profit (Scale-Out Phase 2 untuk Live Broker)
	symProtCfg := b.toProtectionConfigFor(b.PositionStrategyIDs[symbol])
	tp1Price := b.TP1Prices[symbol]
	if symProtCfg.PartialTPEnabled && !b.IsTP1Hits[symbol] && !tp1Price.IsZero() && !b.TP1InFlight[symbol] {
		markPriceDec := decimal.NewFromFloat(markPrice)
		isTP1Hit := false
		if side == model.SideLong {
			isTP1Hit = markPriceDec.GreaterThanOrEqual(tp1Price)
		} else {
			isTP1Hit = markPriceDec.LessThanOrEqual(tp1Price)
		}
		if isTP1Hit {
			prot, hasProt := b.Protections[symbol]
			hasRestingTP1 := hasProt && prot != nil && prot.TP1OrderID != 0

			// Jika resting Limit Maker TP1 sudah aktif di bursa, biarkan bursa mencocokkan via Maker.
			// Event fill akan masuk via HandleUserDataOrderUpdate.
			// Hanya fallback ke Market Taker jika tidak ada resting limit order,
			// ATAU harga telah melampaui TP1 sejauh >= 0.5 ATR (maker order tertahan/terlewat).
			atrVal := b.ATRAtEntry[symbol]
			needMarketFallback := !hasRestingTP1
			if hasRestingTP1 && atrVal.GreaterThan(decimal.Zero) {
				threshold := atrVal.Mul(decimal.NewFromFloat(0.5))
				if side == model.SideLong && markPriceDec.Sub(tp1Price).GreaterThan(threshold) {
					needMarketFallback = true
				} else if side == model.SideShort && tp1Price.Sub(markPriceDec).GreaterThan(threshold) {
					needMarketFallback = true
				}
			}

			if !needMarketFallback {
				goto skipTP1Handling
			}

			initialQty := b.InitialQtys[symbol]
			if initialQty.IsZero() {
				initialQty = qty
			}
			alreadyTP1 := b.TP1FilledQtys[symbol].Add(b.TP1CommittedQtys[symbol])
			var ef model.ExchangeFilter
			if b.GetExchangeFilterFn != nil {
				ef, _ = b.GetExchangeFilterFn(symbol)
			}
			splitPlan := protection.PlanPartialTP1Split(initialQty, qty, alreadyTP1, tp1Price, b.Cfg.PartialTP1Ratio, ef)
			closeQty := splitPlan.CloseQty
			splitPossible := splitPlan.SplitPossible

			if !splitPossible {
				b.IsTP1Hits[symbol] = true
				pendingEntriesToCancel := b.collectAndDetachPendingEntriesLocked(symbol)
				var cancelTP1ID int64
				var cancelTP1CID string
				if hasRestingTP1 && b.CancelOrderFn != nil {
					cancelTP1ID = prot.TP1OrderID
					cancelTP1CID = prot.TP1ClientOrderID
					prot.TP1OrderID = 0
					prot.TP1ClientOrderID = ""
				}
				slog.Info("live: position notional too small for partial TP1 split (< 5 USDT); moving SL to BE and letting 100% position run as runner",
					"symbol", symbol, "qty", qty, "tp1Price", tp1Price)

				var currentSL decimal.Decimal
				if hasProt {
					currentSL = prot.SLPrice
				}
				snap := protection.PositionSnapshot{
					Symbol:         symbol,
					Side:           side,
					EntryPrice:     entryPrice,
					CurrentSLPrice: currentSL,
					InitialSLPrice: b.InitialSLPrices[symbol],
					ATRAtEntry:     b.ATRAtEntry[symbol],
					TickSize:       ef.TickSize,
				}
				beSL := protection.CalculateBreakEvenSL(snap, b.toProtectionConfigFor(b.PositionStrategyIDs[symbol]))

				var oldSLID int64
				var oldClientSLID string
				var gen uint64 = 1
				clientSLID := model.FormatClientID("live_sl_be", symbol, time.Now().UTC())
				if hasProt {
					oldSLID = prot.SLOrderID
					oldClientSLID = prot.SLClientAlgoID
					prot.PlanGeneration++
					gen = prot.PlanGeneration
				}

				b.notifyPositionSavedLocked(symbol)

				b.cancelEntryOrdersAsync(pendingEntriesToCancel)

				if cancelTP1ID != 0 && b.CancelOrderFn != nil {
					symCopy, ordID, cid := symbol, cancelTP1ID, cancelTP1CID
					b.goAsync(func() {
						ctxC, cancelC := context.WithTimeout(context.Background(), 5*time.Second)
						_ = b.CancelOrderFn(ctxC, symCopy, ordID, cid)
						cancelC()
					})
				}

				if b.PlaceAlgoOrderFn != nil {
					b.replaceStopLossAsync(slReplaceRequest{
						symbol:          symbol,
						exitSide:        model.OppositeSide(side),
						targetQty:       qty,
						targetSL:        beSL,
						clientSLAlgoID:  clientSLID,
						oldSLID:         oldSLID,
						oldClientSLID:   oldClientSLID,
						generation:      gen,
						targetTier:      1,
						maxAttempts:     3,
						markFailedOnErr: true,
						contextLabel:    "non_split_tp1_be",
					})
				}
				return
			}

			// Batasi frekuensi & jumlah percobaan TP1 market fallback agar stream @bookTicker tidak memicu badai API.
			if b.TP1FallbackAttempts[symbol] >= 3 {
				goto skipTP1Handling
			}
			if lastAttempt := b.LastTP1FallbackTime[symbol]; !lastAttempt.IsZero() && now.Sub(lastAttempt) < 5*time.Second {
				goto skipTP1Handling
			}
			if b.TP1FallbackAttempts == nil {
				b.TP1FallbackAttempts = make(map[string]int)
			}
			if b.LastTP1FallbackTime == nil {
				b.LastTP1FallbackTime = make(map[string]time.Time)
			}
			b.TP1FallbackAttempts[symbol]++
			fallbackAttempt := b.TP1FallbackAttempts[symbol]
			b.LastTP1FallbackTime[symbol] = now

			// Batalkan antrean pending entry yang masih tersisa agar tidak terisi setelah TP1 milestone
			pendingEntriesToCancel := b.collectAndDetachPendingEntriesLocked(symbol)

			// Batalkan resting TP1 limit jika ada sebelum eksekusi market fallback
			var cancelTP1ID int64
			var cancelTP1ClientID string
			var planGen uint64
			if hasRestingTP1 {
				cancelTP1ID = prot.TP1OrderID
				cancelTP1ClientID = prot.TP1ClientOrderID
				planGen = prot.PlanGeneration
				prot.TP1OrderID = 0
				prot.TP1ClientOrderID = ""
			}
			restingPriorFilled := b.TP1FilledQtys[symbol]

			b.TP1InFlight[symbol] = true
			exitSide := model.OppositeSide(side)

			var tp1ClientOrderID string
			if fallbackAttempt == 1 {
				if baseID, ok := b.PositionClientOrderIDs[symbol]; ok && baseID != "" {
					if len(baseID) > 32 {
						tp1ClientOrderID = fmt.Sprintf("%s_TP1", baseID[:32])
					} else {
						tp1ClientOrderID = fmt.Sprintf("%s_TP1", baseID)
					}
				}
			}
			if tp1ClientOrderID == "" {
				tp1ClientOrderID = model.FormatClientID("ALGO_TP1", symbol, now)
			}

			symCopy, cQty, cID, cTP1ID, cTP1CID, priorFilled, pGen, entriesToCancel := symbol, closeQty, tp1ClientOrderID, cancelTP1ID, cancelTP1ClientID, restingPriorFilled, planGen, pendingEntriesToCancel
			b.goAsync(func() {
				defer func() {
					b.Mu.Lock()
					b.TP1InFlight[symCopy] = false
					b.Mu.Unlock()
				}()

				if b.CancelOrderFn != nil {
					for _, eOrd := range entriesToCancel {
						ctxE, cancelE := context.WithTimeout(context.Background(), 5*time.Second)
						_ = b.CancelOrderFn(ctxE, symCopy, eOrd.ExchangeOrderID, eOrd.ClientOrderID)
						cancelE()
					}
				}

				if cTP1ID != 0 && b.CancelOrderFn != nil {
					ctxC, cancelC := context.WithTimeout(context.Background(), 5*time.Second)
					cancelErr := b.CancelOrderFn(ctxC, symCopy, cTP1ID, cTP1CID)
					cancelC()
					if cancelErr != nil {
						if b.QueryOrderFn != nil && cTP1CID != "" {
							qCtx, qCancel := context.WithTimeout(context.Background(), 5*time.Second)
							qRec, qErr := b.QueryOrderFn(qCtx, symCopy, cTP1CID)
							qCancel()
							if qErr != nil {
								slog.Warn("live: aborting TP1 market fallback because resting TP1 cancel & verify failed",
									"symbol", symCopy, "tp1ClientID", cTP1CID, "cancelErr", cancelErr, "queryErr", qErr)
								return
							}
							if qRec != nil {
								unaccountedDelta := qRec.CumulativeFilledQty.Sub(priorFilled)
								if unaccountedDelta.IsNegative() {
									unaccountedDelta = decimal.Zero
								}
								if qRec.Status == model.StatusFilled {
									exitP := qRec.AvgPrice
									if exitP.IsZero() {
										exitP = qRec.LimitPrice
									}
									b.processTP1Executed(symCopy, qRec.CumulativeFilledQty, exitP, cTP1CID, true)
									return
								}
								// Jika resting TP1 masih aktif (NEW / PARTIALLY_FILLED) karena cancel gagal, JANGAN eksekusi market close ganda
								// atau tandai IsTP1Hits=true; pulihkan ID order TP1 dan catat chunk fill baru bila ada.
								if qRec.Status == model.StatusNew || qRec.Status == model.StatusPartiallyFilled {
									b.Mu.Lock()
									if p, ok := b.Protections[symCopy]; ok && p != nil && p.PlanGeneration == pGen {
										p.TP1OrderID = cTP1ID
										p.TP1ClientOrderID = cTP1CID
									}
									b.Mu.Unlock()
									if unaccountedDelta.GreaterThan(decimal.Zero) {
										exitP := qRec.AvgPrice
										if exitP.IsZero() {
											exitP = qRec.LimitPrice
										}
										b.recordTP1PartialChunk(symCopy, cTP1CID, qRec.CumulativeFilledQty, exitP)
									}
									slog.Warn("live: aborting TP1 market fallback because resting TP1 order is still active on exchange",
										"symbol", symCopy, "tp1OrderID", cTP1ID, "status", qRec.Status, "cumFilled", qRec.CumulativeFilledQty)
									return
								}
								// Status terminal CANCELED/EXPIRED/REJECTED: hanya kurangi delta fill baru yang belum terhitung dalam cQty.
								if unaccountedDelta.GreaterThan(decimal.Zero) {
									exitP := qRec.AvgPrice
									if exitP.IsZero() {
										exitP = qRec.LimitPrice
									}
									b.recordTP1PartialChunk(symCopy, cTP1CID, qRec.CumulativeFilledQty, exitP)
									cQty = cQty.Sub(unaccountedDelta)
									if cQty.LessThanOrEqual(decimal.Zero) {
										b.processTP1Executed(symCopy, qRec.CumulativeFilledQty, exitP, cTP1CID, true)
										return
									}
								}
							}
						} else if strings.Contains(cancelErr.Error(), "-2011") || strings.Contains(cancelErr.Error(), "Unknown order") {
							slog.Warn("live: aborting TP1 market fallback because resting TP1 returned -2011 (likely already filled)",
								"symbol", symCopy, "tp1OrderID", cTP1ID, "err", cancelErr)
							return
						}
					}
				}

				b.Mu.Lock()
				alreadyHit := b.IsTP1Hits[symCopy]
				remActive := b.ActivePositions[symCopy]
				b.Mu.Unlock()
				if alreadyHit || remActive.LessThanOrEqual(decimal.Zero) {
					return
				}

				if b.MarketCloseFn == nil {
					return
				}

				var orderID int64
				var fillPrice decimal.Decimal
				var execQty decimal.Decimal
				var err error
				for attempt := 1; attempt <= 3; attempt++ {
					if attempt > 1 && b.QueryOrderFn != nil {
						ctxQ, cancelQ := context.WithTimeout(context.Background(), 5*time.Second)
						qRec, qErr := b.QueryOrderFn(ctxQ, symCopy, cID)
						cancelQ()
						if qErr == nil && qRec != nil {
							if qRec.Status == model.StatusFilled || qRec.CumulativeFilledQty.GreaterThan(decimal.Zero) {
								if qRec.ExchangeOrderID != 0 {
									orderID = qRec.ExchangeOrderID
								} else {
									orderID = 1
								}
								execQty = qRec.CumulativeFilledQty
								if qRec.AvgPrice.GreaterThan(decimal.Zero) {
									fillPrice = qRec.AvgPrice
								}
								err = nil
								break
							}
							if qRec.Status == model.StatusNew || qRec.Status == model.StatusPartiallyFilled {
								slog.Warn("live: aborting TP1 market fallback retry because order already active on exchange",
									"symbol", symCopy, "clientOrderID", cID, "status", qRec.Status)
								return
							}
						}
					}
					ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
					orderID, fillPrice, execQty, err = b.MarketCloseFn(ctx, symCopy, exitSide, cQty, cID)
					cancel()
					if err == nil && orderID != 0 {
						break
					}
					if attempt < 3 {
						time.Sleep(time.Duration(attempt*250) * time.Millisecond)
					}
				}

				if err == nil && orderID != 0 {
					actualCloseQty := execQty
					actualExitPrice := fillPrice

					if (actualCloseQty.IsZero() || actualExitPrice.IsZero()) && b.QueryOrderFn != nil {
						for qAttempt := 1; qAttempt <= 3; qAttempt++ {
							ctxQ, cancelQ := context.WithTimeout(context.Background(), 5*time.Second)
							qRec, qErr := b.QueryOrderFn(ctxQ, symCopy, cID)
							cancelQ()
							if qErr == nil && qRec != nil {
								if qRec.Status == model.StatusCanceled || qRec.Status == model.StatusExpired || qRec.Status == model.StatusRejected {
									slog.Error("live: TP1 market close was canceled/expired/rejected without fill", "symbol", symCopy, "status", qRec.Status)
									return
								}
								if qRec.CumulativeFilledQty.GreaterThan(decimal.Zero) {
									actualCloseQty = qRec.CumulativeFilledQty
								}
								if qRec.AvgPrice.GreaterThan(decimal.Zero) {
									actualExitPrice = qRec.AvgPrice
								} else if qRec.LimitPrice.GreaterThan(decimal.Zero) {
									actualExitPrice = qRec.LimitPrice
								}
								if qRec.Status == model.StatusFilled {
									break
								}
							}
							if qAttempt < 3 {
								time.Sleep(time.Duration(qAttempt*200) * time.Millisecond)
							}
						}
					}

					b.processTP1Executed(symCopy, actualCloseQty, actualExitPrice, cID, false /* isMaker */)
				} else {
					slog.Error("live: failed to execute partial TP1 fallback market close", "symbol", symCopy, "err", err)
				}
			})
			return
		}
	}
skipTP1Handling:

	if b.TP1InFlight[symbol] {
		return
	}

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
				IsTP1Hit:       b.IsTP1Hits[symbol],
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
