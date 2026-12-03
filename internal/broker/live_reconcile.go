package broker

import (
	"context"
	"fmt"
	"github.com/shopspring/decimal"
	"log/slog"
	"time"
	"trml/internal/model"
)

// RestoreOpenPosition memulihkan posisi live dari database/exchange ke memory saat startup (TD-01 & TD-02)
func (b *BinanceLiveBroker) RestoreOpenPosition(pos *LiveOpenPosition) {
	if pos == nil || pos.Symbol == "" {
		return
	}

	b.Mu.Lock()
	protCfg := b.toProtectionConfigFor(pos.StrategyID)
	partialTPEnabled := protCfg.PartialTPEnabled
	trailingEnabled := protCfg.TrailingEnabled
	verifyFn := b.VerifyAlgoOrderFn
	verifyDetailsFn := b.VerifyAlgoOrderDetailsFn
	b.Mu.Unlock()

	slStatus := model.ProtectionAcked
	if pos.SLOrderID == 0 || pos.SLPrice.IsZero() {
		slStatus = model.ProtectionFailed
	}
	tpStatus := model.ProtectionAcked
	needTP := pos.TPPrice.GreaterThan(decimal.Zero)
	if needTP && (!partialTPEnabled || !trailingEnabled) && pos.TPOrderID == 0 {
		tpStatus = model.ProtectionFailed
	}

	protectedQty := pos.Qty
	if pos.ProtectedQty.GreaterThan(decimal.Zero) && pos.ProtectedQty.LessThan(pos.Qty) {
		protectedQty = pos.ProtectedQty
	}

	slOrderID := pos.SLOrderID
	slClientAlgoID := pos.SLClientAlgoID
	tpOrderID := pos.TPOrderID
	tpClientAlgoID := pos.TPClientAlgoID

	// Verifikasi aktual ke Binance DI LUAR b.Mu agar lock tidak pernah tertahan blocking network I/O 5 detik.
	if verifyDetailsFn != nil && (slStatus == model.ProtectionAcked || tpStatus == model.ProtectionAcked) {
		ctxV, cancelV := context.WithTimeout(context.Background(), 5*time.Second)
		res, err := verifyDetailsFn(ctxV, pos.Symbol, slOrderID, tpOrderID, slClientAlgoID, tpClientAlgoID)
		cancelV()
		if err == nil {
			if slOrderID != 0 {
				if !res.SLAlive {
					slog.Warn("live: stored SL order not alive on Binance; marking ProtectionFailed for repair", "symbol", pos.Symbol, "slOrderID", slOrderID)
					slStatus = model.ProtectionFailed
					slOrderID = 0
					slClientAlgoID = ""
					protectedQty = decimal.Zero
				} else if !res.SLClosePosition && (res.SLQty.LessThanOrEqual(decimal.Zero) || res.SLQty.LessThan(pos.Qty)) {
					slog.Warn("live: stored SL order quantity is smaller than live position quantity; marking ProtectionFailed to upgrade SL",
						"symbol", pos.Symbol, "slOrderID", slOrderID, "slQty", res.SLQty, "posQty", pos.Qty)
					slStatus = model.ProtectionFailed
					protectedQty = res.SLQty
				} else {
					protectedQty = pos.Qty
				}
			}
			if tpOrderID != 0 {
				if !res.TPAlive {
					slog.Warn("live: stored TP order not alive on Binance; marking ProtectionFailed for repair", "symbol", pos.Symbol, "tpOrderID", tpOrderID)
					tpStatus = model.ProtectionFailed
					tpOrderID = 0
					tpClientAlgoID = ""
				} else if !res.TPClosePosition && (res.TPQty.LessThanOrEqual(decimal.Zero) || res.TPQty.LessThan(pos.Qty)) {
					slog.Warn("live: stored TP order quantity is smaller than live position quantity; marking ProtectionFailed to upgrade TP",
						"symbol", pos.Symbol, "tpOrderID", tpOrderID, "tpQty", res.TPQty, "posQty", pos.Qty)
					tpStatus = model.ProtectionFailed
				}
			}
		} else if pos.ProtectedQty.GreaterThan(decimal.Zero) && pos.ProtectedQty.LessThan(pos.Qty) {
			slog.Warn("live: failed to verify stored SL order details and position qty grew since snapshot; marking ProtectionFailed to upgrade SL",
				"symbol", pos.Symbol, "slOrderID", slOrderID, "storedQty", pos.ProtectedQty, "posQty", pos.Qty, "err", err)
			slStatus = model.ProtectionFailed
			protectedQty = pos.ProtectedQty
		}
	} else if verifyFn != nil && (slStatus == model.ProtectionAcked || tpStatus == model.ProtectionAcked) {
		ctxV, cancelV := context.WithTimeout(context.Background(), 5*time.Second)
		slAlive, tpAlive, err := verifyFn(ctxV, pos.Symbol, slOrderID, tpOrderID, slClientAlgoID, tpClientAlgoID)
		cancelV()
		if err == nil {
			if slOrderID != 0 && !slAlive {
				slog.Warn("live: stored SL order not alive on Binance; marking ProtectionFailed for repair", "symbol", pos.Symbol, "slOrderID", slOrderID)
				slStatus = model.ProtectionFailed
				slOrderID = 0
				slClientAlgoID = ""
				protectedQty = decimal.Zero
			}
			if tpOrderID != 0 && !tpAlive {
				slog.Warn("live: stored TP order not alive on Binance; marking ProtectionFailed for repair", "symbol", pos.Symbol, "tpOrderID", tpOrderID)
				tpStatus = model.ProtectionFailed
				tpOrderID = 0
				tpClientAlgoID = ""
			}
		} else if pos.ProtectedQty.GreaterThan(decimal.Zero) && pos.ProtectedQty.LessThan(pos.Qty) {
			slStatus = model.ProtectionFailed
			protectedQty = pos.ProtectedQty
		}
	} else if pos.ProtectedQty.GreaterThan(decimal.Zero) && pos.ProtectedQty.LessThan(pos.Qty) {
		slStatus = model.ProtectionFailed
		protectedQty = pos.ProtectedQty
	}

	if slStatus == model.ProtectionFailed && slOrderID == 0 {
		protectedQty = decimal.Zero
	}

	b.Mu.Lock()
	defer b.Mu.Unlock()

	b.ActivePositions[pos.Symbol] = pos.Qty
	b.PositionSides[pos.Symbol] = pos.Side
	b.PositionStrategyIDs[pos.Symbol] = normalizeBrokerStrategyID(pos.StrategyID)
	b.PositionEntryPrices[pos.Symbol] = pos.EntryPrice
	b.PositionOpenTimes[pos.Symbol] = pos.OpenTime
	b.ActiveMAE[pos.Symbol] = pos.MaxMAE
	b.ActiveMFE[pos.Symbol] = pos.MaxMFE
	if pos.ProtectionTier > 0 {
		b.ProtectionTiers[pos.Symbol] = pos.ProtectionTier
	}
	if pos.PeakPrice.GreaterThan(decimal.Zero) {
		b.PeakPrices[pos.Symbol] = pos.PeakPrice
	} else if pos.EntryPrice.GreaterThan(decimal.Zero) {
		b.PeakPrices[pos.Symbol] = pos.EntryPrice
	}
	if pos.InitialQty.GreaterThan(decimal.Zero) {
		b.InitialQtys[pos.Symbol] = pos.InitialQty
	} else {
		b.InitialQtys[pos.Symbol] = pos.Qty
	}
	if pos.InitialSLPrice.GreaterThan(decimal.Zero) {
		b.InitialSLPrices[pos.Symbol] = pos.InitialSLPrice
	} else if pos.SLPrice.GreaterThan(decimal.Zero) {
		b.InitialSLPrices[pos.Symbol] = pos.SLPrice
	}
	if pos.TP1Price.GreaterThan(decimal.Zero) {
		b.TP1Prices[pos.Symbol] = pos.TP1Price
	}
	b.IsTP1Hits[pos.Symbol] = pos.IsTP1Hit
	if pos.ATRAtEntry.GreaterThan(decimal.Zero) {
		b.ATRAtEntry[pos.Symbol] = pos.ATRAtEntry
	}

	b.Protections[pos.Symbol] = &model.LivePositionProtection{
		Symbol:           pos.Symbol,
		Side:             pos.Side,
		PlanGeneration:   1,
		ProtectedQty:     protectedQty,
		InitialQty:       pos.InitialQty,
		SLOrderID:        slOrderID,
		SLClientAlgoID:   slClientAlgoID,
		SLStatus:         slStatus,
		SLPrice:          pos.SLPrice,
		InitialSLPrice:   pos.InitialSLPrice,
		TPOrderID:        tpOrderID,
		TPClientAlgoID:   tpClientAlgoID,
		TPStatus:         tpStatus,
		TPPrice:          pos.TPPrice,
		TP1Price:         pos.TP1Price,
		TP1OrderID:       pos.TP1OrderID,
		TP1ClientOrderID: pos.TP1ClientOrderID,
		IsTP1Hit:         pos.IsTP1Hit,
		LastAttemptTime:  pos.UpdatedAt,
		SignalAuditID:    pos.SignalAuditID,
	}

	if slClientAlgoID != "" {
		b.OrdersByClient[slClientAlgoID] = &model.LiveOrderRecord{
			ClientOrderID:   slClientAlgoID,
			ExchangeOrderID: slOrderID,
			Symbol:          pos.Symbol,
			Side:            model.OppositeSide(pos.Side),
			IsEntry:         false,
			IsAlgo:          true,
			Status:          model.StatusNew,
			TargetQty:       pos.Qty,
			SLPrice:         pos.SLPrice,
			CreatedAt:       pos.OpenTime,
		}
		if slOrderID != 0 {
			b.OrdersByExchangeID[slOrderID] = b.OrdersByClient[slClientAlgoID]
		}
	}

	if tpClientAlgoID != "" {
		b.OrdersByClient[tpClientAlgoID] = &model.LiveOrderRecord{
			ClientOrderID:   tpClientAlgoID,
			ExchangeOrderID: tpOrderID,
			Symbol:          pos.Symbol,
			Side:            model.OppositeSide(pos.Side),
			IsEntry:         false,
			IsAlgo:          true,
			Status:          model.StatusNew,
			TargetQty:       pos.Qty,
			TPPrice:         pos.TPPrice,
			CreatedAt:       pos.OpenTime,
		}
		if tpOrderID != 0 {
			b.OrdersByExchangeID[tpOrderID] = b.OrdersByClient[tpClientAlgoID]
		}
	}

	if pos.TP1ClientOrderID != "" {
		b.OrdersByClient[pos.TP1ClientOrderID] = &model.LiveOrderRecord{
			ClientOrderID:   pos.TP1ClientOrderID,
			ExchangeOrderID: pos.TP1OrderID,
			Symbol:          pos.Symbol,
			Side:            model.OppositeSide(pos.Side),
			IsEntry:         false,
			IsAlgo:          false,
			Status:          model.StatusNew,
			LimitPrice:      pos.TP1Price,
			CreatedAt:       pos.OpenTime,
		}
		if pos.TP1OrderID != 0 {
			b.OrdersByExchangeID[pos.TP1OrderID] = b.OrdersByClient[pos.TP1ClientOrderID]
		}
	}
}

// RefreshAccount mengambil data saldo dompet dan posisi aktif terkini via REST API Binance (FetchAccountFn)
// dan langsung memperbarui state in-memory live broker (Solusi P0-2 untuk mencegah account staleness),
// sekaligus merekonsiliasi posisi yang terisi atau tertutup selama User Data WS terputus.
func (b *BinanceLiveBroker) RefreshAccount(ctx context.Context) error {
	if b.FetchAccountFn == nil {
		return nil
	}
	wb, up, ab, pos, err := b.FetchAccountFn(ctx)
	if err != nil {
		return fmt.Errorf("refresh account balance: %w", err)
	}
	now := time.Now().UTC()
	b.HandleAccountUpdate(wb, up, ab, pos, now)
	b.reconcileAfterAccountSnapshot(pos, now)
	return nil
}

const offlineReconcileGrace = 15 * time.Second

func (b *BinanceLiveBroker) reconcileAfterAccountSnapshot(positions map[string]model.LivePosition, now time.Time) {
	var plans []model.ProtectionPlanAction
	type offlineCloseCleanup struct {
		symbol      string
		strategyID  string
		slAlgoID    int64
		tpAlgoID    int64
		tp1OrderID  int64
		entryOrders []model.LiveOrderRecord
	}
	var closedCleanups []offlineCloseCleanup

	b.Mu.Lock()
	// 1. Posisi terbuka di Binance yang belum punya SL/TP lokal (miss ORDER_TRADE_UPDATE saat WS/internet mati)
	for sym, pos := range positions {
		if !pos.Qty.GreaterThan(decimal.Zero) || b.ops.ignoredOrphanSymbols[sym] {
			continue
		}
		if b.IsTP1Hits[sym] {
			continue
		}
		if prot, hasProt := b.Protections[sym]; hasProt && prot != nil {
			if prot.SLStatus == model.ProtectionPending || prot.SLStatus == model.ProtectionFailed {
				continue
			}
			if prot.SLStatus == model.ProtectionAcked && prot.ProtectedQty.GreaterThanOrEqual(pos.Qty) {
				continue
			}
		}
		var entryRec *model.LiveOrderRecord
		if cid, ok := b.PositionClientOrderIDs[sym]; ok && cid != "" {
			if r := b.OrdersByClient[cid]; r != nil && r.IsEntry && r.Symbol == sym {
				entryRec = r
			}
		}
		if entryRec == nil {
			for _, r := range b.OrdersByClient {
				if r != nil && r.IsEntry && r.Symbol == sym {
					entryRec = r
					break
				}
			}
		}
		if entryRec == nil {
			continue
		}
		// Hindari race dengan SubmitLimitEntry yang baru beberapa milidetik berjalan sebelum ExchangeOrderID terisi
		if entryRec.Status == model.StatusPendingNew && entryRec.ExchangeOrderID == 0 && now.Sub(entryRec.CreatedAt) < 5*time.Second {
			continue
		}
		if entryRec.TargetQty.GreaterThan(decimal.Zero) && pos.Qty.LessThan(entryRec.TargetQty) {
			entryRec.Status = model.StatusPartiallyFilled
		} else {
			entryRec.Status = model.StatusFilled
		}
		entryRec.CumulativeFilledQty = pos.Qty
		entryRec.AvgPrice = pos.EntryPrice
		if plan, needExec := b.applyEntryFillLocked(entryRec, pos.Qty, pos.EntryPrice, now); needExec {
			slog.Warn("live: reconciled missed entry fill from REST account snapshot; arming SL/TP protections",
				"symbol", sym, "clientOrderID", entryRec.ClientOrderID, "qty", pos.Qty, "entryPrice", pos.EntryPrice)
			plans = append(plans, plan)
		}
	}

	// 2. Posisi lokal yang sudah tidak ada di snapshot REST Binance penuh (tertutup SL/TP saat offline)
	trackedSymbols := make(map[string]bool)
	for sym, q := range b.ActivePositions {
		if q.GreaterThan(decimal.Zero) {
			trackedSymbols[sym] = true
		}
	}
	for sym := range b.Protections {
		trackedSymbols[sym] = true
	}

	confirmFn := b.ConfirmPositionZeroFn
	var missingCandidates []string
	for sym := range trackedSymbols {
		if pos, exists := positions[sym]; exists && pos.Qty.GreaterThan(decimal.Zero) {
			continue
		}
		if b.ClosingInFlight[sym] {
			continue
		}
		if openTime, hasOpen := b.PositionOpenTimes[sym]; hasOpen && now.Sub(openTime) < offlineReconcileGrace {
			continue
		}
		if wsClosedAt, hasWSClose := b.LastWSCloseDetectedAt[sym]; hasWSClose && now.Sub(wsClosedAt) < offlineReconcileGrace {
			continue
		}
		if confirmFn != nil {
			missingCandidates = append(missingCandidates, sym)
			continue
		}
		var slAlgoID, tpAlgoID, tp1OrderID int64
		if prot := b.Protections[sym]; prot != nil {
			slAlgoID = prot.SLOrderID
			tpAlgoID = prot.TPOrderID
			tp1OrderID = prot.TP1OrderID
		}
		stratID := b.PositionStrategyIDs[sym]
		entryOrdersToCancel := b.cleanupClosedPositionLocked(sym)
		closedCleanups = append(closedCleanups, offlineCloseCleanup{
			symbol:      sym,
			strategyID:  stratID,
			slAlgoID:    slAlgoID,
			tpAlgoID:    tpAlgoID,
			tp1OrderID:  tp1OrderID,
			entryOrders: entryOrdersToCancel,
		})
	}
	b.Mu.Unlock()

	if confirmFn != nil && len(missingCandidates) > 0 {
		var confirmedZero []string
		for _, sym := range missingCandidates {
			cCtx, cCancel := context.WithTimeout(context.Background(), 5*time.Second)
			isZero, cErr := confirmFn(cCtx, sym)
			cCancel()
			if cErr != nil || !isZero {
				slog.Warn("live: offline-close confirmation aborted (position still open or confirm failed); retaining local state and SL/TP",
					"symbol", sym, "isZero", isZero, "err", cErr)
				continue
			}
			confirmedZero = append(confirmedZero, sym)
		}
		if len(confirmedZero) > 0 {
			b.Mu.Lock()
			for _, sym := range confirmedZero {
				if b.ClosingInFlight[sym] {
					continue
				}
				if openTime, hasOpen := b.PositionOpenTimes[sym]; hasOpen && now.Sub(openTime) < offlineReconcileGrace {
					continue
				}
				if wsClosedAt, hasWSClose := b.LastWSCloseDetectedAt[sym]; hasWSClose && now.Sub(wsClosedAt) < offlineReconcileGrace {
					continue
				}
				_, hasActive := b.ActivePositions[sym]
				_, hasProt := b.Protections[sym]
				if !hasActive && !hasProt {
					continue
				}
				var slAlgoID, tpAlgoID, tp1OrderID int64
				if prot := b.Protections[sym]; prot != nil {
					slAlgoID = prot.SLOrderID
					tpAlgoID = prot.TPOrderID
					tp1OrderID = prot.TP1OrderID
				}
				stratID := b.PositionStrategyIDs[sym]
				entryOrdersToCancel := b.cleanupClosedPositionLocked(sym)
				closedCleanups = append(closedCleanups, offlineCloseCleanup{
					symbol:      sym,
					strategyID:  stratID,
					slAlgoID:    slAlgoID,
					tpAlgoID:    tpAlgoID,
					tp1OrderID:  tp1OrderID,
					entryOrders: entryOrdersToCancel,
				})
			}
			b.Mu.Unlock()
		}
	}

	for _, plan := range plans {
		p := plan
		b.goAsync(func() { b.executeProtectionPlan(p) })
	}

	for _, cl := range closedCleanups {
		slog.Warn("live: reconciled offline-closed position from full account snapshot; cleaning stale local state",
			"symbol", cl.symbol, "slAlgoID", cl.slAlgoID, "tpAlgoID", cl.tpAlgoID)
		b.notifyPositionDeleted(cl.symbol)
		if b.OnStrategyCooldownRecordedFn != nil {
			b.OnStrategyCooldownRecordedFn(cl.symbol, cl.strategyID, now, "OFFLINE_CLOSED")
		}
		if b.OnCooldownRecordedFn != nil {
			b.OnCooldownRecordedFn(cl.symbol, now, "OFFLINE_CLOSED")
		}
		for _, algoID := range []int64{cl.slAlgoID, cl.tpAlgoID} {
			if algoID != 0 && b.CancelAlgoOrderFn != nil {
				ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
				_ = b.CancelAlgoOrderFn(ctx, cl.symbol, algoID)
				cancel()
			}
		}
		if cl.tp1OrderID != 0 && b.CancelOrderFn != nil {
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			_ = b.CancelOrderFn(ctx, cl.symbol, cl.tp1OrderID, "")
			cancel()
		}
		if b.CancelOrderFn != nil {
			for _, eOrd := range cl.entryOrders {
				ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
				_ = b.CancelOrderFn(ctx, eOrd.Symbol, eOrd.ExchangeOrderID, eOrd.ClientOrderID)
				cancel()
			}
		}
	}
}

func (b *BinanceLiveBroker) applyEntryFillLocked(
	rec *model.LiveOrderRecord,
	filledQty, avgPrice decimal.Decimal,
	now time.Time,
) (model.ProtectionPlanAction, bool) {
	symbol := rec.Symbol
	alreadyTP1 := b.TP1FilledQtys[symbol].Add(b.TP1CommittedQtys[symbol])
	netQty := filledQty.Sub(alreadyTP1)
	if netQty.IsNegative() {
		netQty = decimal.Zero
	}
	b.ActivePositions[symbol] = netQty
	b.PositionSides[symbol] = rec.Side
	if b.PositionStrategyIDs == nil {
		b.PositionStrategyIDs = make(map[string]string)
	}
	if b.PositionStrategyIDs[symbol] == "" {
		b.PositionStrategyIDs[symbol] = normalizeBrokerStrategyID(rec.StrategyID)
	}
	if avgPrice.GreaterThan(decimal.Zero) {
		b.PositionEntryPrices[symbol] = avgPrice
	}
	if _, hasOpenTime := b.PositionOpenTimes[symbol]; !hasOpenTime {
		b.PositionOpenTimes[symbol] = now
	}
	if !b.IsTP1Hits[symbol] && filledQty.GreaterThan(b.InitialQtys[symbol]) {
		b.InitialQtys[symbol] = filledQty
	} else if b.InitialQtys[symbol].IsZero() {
		b.InitialQtys[symbol] = filledQty
	}
	if b.InitialSLPrices[symbol].IsZero() {
		if rec.InitialSLPrice.GreaterThan(decimal.Zero) {
			b.InitialSLPrices[symbol] = rec.InitialSLPrice
		} else {
			b.InitialSLPrices[symbol] = rec.SLPrice
		}
	}
	if b.TP1Prices[symbol].IsZero() {
		b.TP1Prices[symbol] = rec.TP1Price
	}
	if b.ATRAtEntry[symbol].IsZero() {
		b.ATRAtEntry[symbol] = rec.ATRAtEntry
	}
	return b.planProtectionSyncLocked(rec)
}
