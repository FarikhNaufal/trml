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

func (b *BinanceLiveBroker) planProtectionSyncLocked(entryRec *model.LiveOrderRecord) (model.ProtectionPlanAction, bool) {
	alreadyTP1 := b.TP1FilledQtys[entryRec.Symbol].Add(b.TP1CommittedQtys[entryRec.Symbol])
	targetQty := entryRec.CumulativeFilledQty.Sub(alreadyTP1)
	if targetQty.LessThanOrEqual(decimal.Zero) {
		if curPos := b.ActivePositions[entryRec.Symbol]; curPos.GreaterThan(decimal.Zero) {
			targetQty = curPos
		} else {
			return model.ProtectionPlanAction{}, false
		}
	}

	prot, exists := b.Protections[entryRec.Symbol]
	if exists && prot.SLStatus == model.ProtectionAcked && prot.ProtectedQty.Equal(targetQty) {
		return model.ProtectionPlanAction{}, false
	}
	if exists && prot.SLStatus == model.ProtectionPending && prot.InitialQty.Equal(entryRec.CumulativeFilledQty) && alreadyTP1.IsZero() {
		return model.ProtectionPlanAction{}, false
	}

	var gen uint64 = 1
	var oldSLID, oldTPID, oldTP1ID int64
	var oldTP1ClientID string
	if exists {
		gen = prot.PlanGeneration + 1
		oldSLID = prot.SLOrderID
		oldTPID = prot.TPOrderID
		oldTP1ID = prot.TP1OrderID
		oldTP1ClientID = prot.TP1ClientOrderID
	}

	now := time.Now().UTC()
	slAlgoClientID := model.FormatClientID("ALGO_SL", entryRec.Symbol, now)
	tpAlgoClientID := model.FormatClientID("ALGO_TP", entryRec.Symbol, now)

	stratID := strings.TrimSpace(entryRec.StrategyID)
	if stratID == "" {
		stratID = b.PositionStrategyIDs[entryRec.Symbol]
	}
	protCfg := b.toProtectionConfigFor(stratID)

	needTP := !protCfg.PartialTPEnabled || !protCfg.TrailingEnabled
	if entryRec.TPPrice.LessThanOrEqual(decimal.Zero) {
		needTP = false
	}
	action := model.ProtectionPlanAction{
		Symbol:            entryRec.Symbol,
		Generation:        gen,
		CancelSLID:        oldSLID,
		CancelTPID:        oldTPID,
		CancelTP1ID:       oldTP1ID,
		CancelTP1ClientID: oldTP1ClientID,
		NeedNewSL:         true,
		NeedNewTP:         needTP,
		ExitSide:          model.OppositeSide(entryRec.Side),
		TargetQty:         targetQty,
		SLPrice:           entryRec.SLPrice,
		TPPrice:           entryRec.TPPrice,
		ClientSLAlgoID:    slAlgoClientID,
		ClientTPAlgoID:    tpAlgoClientID,
	}

	// Persiapan resting Limit Maker TP1 jika PartialTPEnabled dan TP1Price valid (SSOT protection.PlanPartialTP1Split)
	if protCfg.PartialTPEnabled && !b.IsTP1Hits[entryRec.Symbol] && entryRec.TP1Price.GreaterThan(decimal.Zero) {
		var ef model.ExchangeFilter
		if b.GetExchangeFilterFn != nil {
			ef, _ = b.GetExchangeFilterFn(entryRec.Symbol)
		}
		splitPlan := protection.PlanPartialTP1Split(
			entryRec.CumulativeFilledQty, targetQty, alreadyTP1,
			entryRec.TP1Price, b.Cfg.PartialTP1Ratio, ef,
		)
		if splitPlan.SplitPossible {
			tp1ClientID := model.FormatClientID("ALGO_TP1", entryRec.Symbol, now)
			action.NeedNewTP1Limit = true
			action.TP1Qty = splitPlan.CloseQty
			action.TP1Price = entryRec.TP1Price
			action.ClientTP1ID = tp1ClientID
		}
	}

	plannedSL := entryRec.SLPrice
	if plannedSL.IsZero() {
		// Fallback safe SL based on 1.5% distance jika order diadopsi tanpa parameter SL eksplisit
		minDist := decimal.NewFromFloat(0.015)
		refPrice := entryRec.LimitPrice
		if refPrice.IsZero() {
			if posPrice, has := b.PositionEntryPrices[entryRec.Symbol]; has {
				refPrice = posPrice
			}
		}
		if refPrice.GreaterThan(decimal.Zero) {
			if entryRec.Side == model.SideLong {
				plannedSL = refPrice.Mul(decimal.NewFromInt(1).Sub(minDist))
			} else {
				plannedSL = refPrice.Mul(decimal.NewFromInt(1).Add(minDist))
			}
		}
	}
	slPrice := plannedSL
	initialSL := plannedSL
	if exists && prot != nil && prot.Side == entryRec.Side {
		if prot.InitialSLPrice.GreaterThan(decimal.Zero) {
			initialSL = prot.InitialSLPrice
		}
		if prot.SLPrice.GreaterThan(decimal.Zero) {
			if entryRec.Side == model.SideLong && prot.SLPrice.GreaterThan(slPrice) {
				slPrice = prot.SLPrice
			} else if entryRec.Side == model.SideShort && prot.SLPrice.LessThan(slPrice) {
				slPrice = prot.SLPrice
			}
		}
	}
	action.SLPrice = slPrice

	tpStatus := model.ProtectionPending
	if !needTP {
		tpStatus = model.ProtectionAcked
	}

	b.Protections[entryRec.Symbol] = &model.LivePositionProtection{
		Symbol:           entryRec.Symbol,
		Side:             entryRec.Side,
		PlanGeneration:   gen,
		ProtectedQty:     decimal.Zero,
		InitialQty:       entryRec.CumulativeFilledQty,
		SLOrderID:        oldSLID,
		SLStatus:         model.ProtectionPending,
		SLClientAlgoID:   slAlgoClientID,
		SLPrice:          slPrice,
		InitialSLPrice:   initialSL,
		TPOrderID:        oldTPID,
		TPStatus:         tpStatus,
		TPClientAlgoID:   tpAlgoClientID,
		TPPrice:          entryRec.TPPrice,
		TP1Price:         entryRec.TP1Price,
		TP1OrderID:       oldTP1ID,
		TP1ClientOrderID: oldTP1ClientID,
		IsTP1Hit:         false,
		LastAttemptTime:  now,
		SignalAuditID:    entryRec.SignalAuditID,
	}

	return action, true
}

func (b *BinanceLiveBroker) executeProtectionPlan(action model.ProtectionPlanAction) {
	// Kuantisasi harga SL dan TP ke TickSize simbol sebelum ditembakkan ke bursa
	if b.GetExchangeFilterFn != nil {
		if f, ok := b.GetExchangeFilterFn(action.Symbol); ok && f.TickSize.GreaterThan(decimal.Zero) {
			roundUpSL := (action.ExitSide == model.SideLong)
			if qSL, err := model.QuantizePrice(action.SLPrice, f.TickSize, roundUpSL); err == nil {
				action.SLPrice = qSL
			}
			if action.TPPrice.GreaterThan(decimal.Zero) {
				roundUpTP := (action.ExitSide == model.SideShort)
				if qTP, err := model.QuantizePrice(action.TPPrice, f.TickSize, roundUpTP); err == nil {
					action.TPPrice = qTP
				}
			}
		}
	}

	// LANGKAH 1: Pasang SL baru TERLEBIH DAHULU (Solusi P0-4 Anti-Naked Position)
	var newSLOrderID int64
	var slErr error

	for attempt := 1; attempt <= 3; attempt++ {
		if attempt > 1 && action.ClientSLAlgoID != "" {
			if b.VerifyAlgoOrderDetailsFn != nil {
				vCtx, vCancel := context.WithTimeout(context.Background(), 5*time.Second)
				res, vErr := b.VerifyAlgoOrderDetailsFn(vCtx, action.Symbol, 0, 0, action.ClientSLAlgoID, "")
				vCancel()
				if vErr == nil && res.SLAlive {
					if res.SLAlgoID != 0 {
						newSLOrderID = res.SLAlgoID
					} else {
						newSLOrderID = 1
					}
					slErr = nil
					break
				}
			} else if b.VerifyAlgoOrderFn != nil {
				vCtx, vCancel := context.WithTimeout(context.Background(), 5*time.Second)
				slAlive, _, vErr := b.VerifyAlgoOrderFn(vCtx, action.Symbol, 0, 0, action.ClientSLAlgoID, "")
				vCancel()
				if vErr == nil && slAlive {
					newSLOrderID = 1
					slErr = nil
					break
				}
			}
		}
		if b.PlaceAlgoOrderFn != nil && action.NeedNewSL {
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			newSLOrderID, slErr = b.PlaceAlgoOrderFn(ctx, action.Symbol, action.ExitSide, "STOP_MARKET", action.TargetQty, action.SLPrice, action.ClientSLAlgoID)
			cancel()
			if slErr == nil && newSLOrderID != 0 {
				break
			}
			if isImmediateTriggerError(slErr) {
				break
			}
			time.Sleep(time.Duration(attempt*300) * time.Millisecond)
		}
	}

	if slErr != nil || newSLOrderID == 0 {
		b.Mu.Lock()
		prot, protExists := b.Protections[action.Symbol]
		protGenMatches := protExists && prot != nil && prot.PlanGeneration == action.Generation
		if protGenMatches {
			prot.SLStatus = model.ProtectionFailed
			prot.LastError = fmt.Sprintf("SL placement failed after retries: %v", slErr)
		}
		hasOldSL := action.CancelSLID != 0
		posQty := b.ActivePositions[action.Symbol]
		recentClose := !b.LastClosingAttempt[action.Symbol].IsZero() && time.Since(b.LastClosingAttempt[action.Symbol]) < 10*time.Second
		shouldEmergencyClose := !hasOldSL && protGenMatches && posQty.GreaterThan(decimal.Zero) && !b.ClosingInFlight[action.Symbol] && !recentClose && b.EmergencyMarketCloseFn != nil
		if shouldEmergencyClose {
			b.ClosingInFlight[action.Symbol] = true
			b.ClosingReason[action.Symbol] = "EMERGENCY_CLOSE_SL_PLACEMENT_FAIL"
		}
		b.Mu.Unlock()

		if shouldEmergencyClose {
			defer func() {
				b.Mu.Lock()
				delete(b.ClosingInFlight, action.Symbol)
				b.Mu.Unlock()
			}()
			var closeErr error
			positionSide := model.OppositeSide(action.ExitSide)
			for closeAttempt := 1; closeAttempt <= 3; closeAttempt++ {
				ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
				closeErr = b.EmergencyMarketCloseFn(ctx, action.Symbol, positionSide, action.TargetQty, "CRITICAL: SL placement failed, emergency exit executed")
				cancel()
				if closeErr == nil {
					b.Mu.Lock()
					if b.LastClosingAttempt == nil {
						b.LastClosingAttempt = make(map[string]time.Time)
					}
					b.LastClosingAttempt[action.Symbol] = time.Now().UTC()
					b.Mu.Unlock()
					break
				}
				if closeAttempt < 3 {
					time.Sleep(time.Duration(closeAttempt*250) * time.Millisecond)
				}
			}
			if closeErr != nil {
				b.Mu.Lock()
				delete(b.ClosingReason, action.Symbol)
				b.Mu.Unlock()
				slog.Error("CRITICAL ALERT: EMERGENCY CLOSE FAILED", "symbol", action.Symbol, "positionSide", positionSide, "qty", action.TargetQty, "err", closeErr)
			}
		}
		return
	}

	// LANGKAH 2: Pasang TP baru
	var newTPOrderID int64
	var tpErr error
	for attempt := 1; attempt <= 3; attempt++ {
		if b.PlaceAlgoOrderFn != nil && action.NeedNewTP {
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			newTPOrderID, tpErr = b.PlaceAlgoOrderFn(ctx, action.Symbol, action.ExitSide, "TAKE_PROFIT_MARKET", action.TargetQty, action.TPPrice, action.ClientTPAlgoID)
			cancel()
			if tpErr == nil && newTPOrderID != 0 {
				break
			}
			time.Sleep(time.Duration(attempt*300) * time.Millisecond)
		}
	}

	// LANGKAH 2b: Pasang TP1 Limit Maker Order (Reduce-Only) jika didukung
	var newTP1OrderID int64
	actualTP1ClientID := action.ClientTP1ID
	var tp1Err error
	if action.NeedNewTP1Limit && b.PlaceLimitCloseFn != nil {
		tp1Price := action.TP1Price
		if b.GetExchangeFilterFn != nil {
			if f, ok := b.GetExchangeFilterFn(action.Symbol); ok && f.TickSize.GreaterThan(decimal.Zero) {
				roundUpTP := (action.ExitSide == model.SideShort)
				if qTP, err := model.QuantizePrice(tp1Price, f.TickSize, roundUpTP); err == nil {
					tp1Price = qTP
				}
			}
		}
		for attempt := 1; attempt <= 3; attempt++ {
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			var usedCID string
			newTP1OrderID, usedCID, tp1Err = b.PlaceLimitCloseFn(ctx, action.Symbol, action.ExitSide, action.TP1Qty, tp1Price, action.ClientTP1ID)
			cancel()
			if tp1Err == nil && newTP1OrderID != 0 {
				if usedCID != "" {
					actualTP1ClientID = usedCID
				}
				break
			}
			time.Sleep(time.Duration(attempt*250) * time.Millisecond)
		}
		if tp1Err != nil {
			slog.Warn("live: resting TP1 limit placement failed; will rely on realtime tick market exit",
				"symbol", action.Symbol, "err", tp1Err)
		}
	}

	cancelNewlyPlacedOrphans := func() {
		slog.Warn("live: protection plan superseded or position closed; canceling newly placed orphan orders",
			"symbol", action.Symbol, "generation", action.Generation, "newSLID", newSLOrderID, "newTPID", newTPOrderID, "newTP1ID", newTP1OrderID)
		if newSLOrderID != 0 && b.CancelAlgoOrderFn != nil {
			ctxC, cancelC := context.WithTimeout(context.Background(), 5*time.Second)
			_ = b.CancelAlgoOrderFn(ctxC, action.Symbol, newSLOrderID)
			cancelC()
		}
		if newTPOrderID != 0 && b.CancelAlgoOrderFn != nil {
			ctxC, cancelC := context.WithTimeout(context.Background(), 5*time.Second)
			_ = b.CancelAlgoOrderFn(ctxC, action.Symbol, newTPOrderID)
			cancelC()
		}
		if newTP1OrderID != 0 && b.CancelOrderFn != nil {
			ctxC, cancelC := context.WithTimeout(context.Background(), 5*time.Second)
			_ = b.CancelOrderFn(ctxC, action.Symbol, newTP1OrderID, actualTP1ClientID)
			cancelC()
		}
	}

	// LANGKAH 3: Commit ID baru & status ke prot DI BAWAH LOCK TERLEBIH DAHULU sebelum membatalkan SL/TP lama.
	// Mencegah race ALGO_UPDATE(CANCELED) atas oldSLID/oldTPID menghapus ClientAlgoID baru dari prot!
	var oldSLClientID, oldTPClientID string
	b.Mu.Lock()
	prot, ok := b.Protections[action.Symbol]
	if !ok || prot == nil || prot.PlanGeneration != action.Generation {
		b.Mu.Unlock()
		cancelNewlyPlacedOrphans()
		return
	}

	if action.CancelSLID != 0 {
		if oldRec, exists := b.OrdersByExchangeID[action.CancelSLID]; exists && oldRec != nil {
			oldSLClientID = oldRec.ClientOrderID
		}
	}
	if action.CancelTPID != 0 {
		if oldRec, exists := b.OrdersByExchangeID[action.CancelTPID]; exists && oldRec != nil {
			oldTPClientID = oldRec.ClientOrderID
		}
	}

	prot.SLOrderID = newSLOrderID
	prot.SLClientAlgoID = action.ClientSLAlgoID
	prot.SLPrice = action.SLPrice
	prot.SLStatus = model.ProtectionAcked
	prot.SLRetryCount = 0
	prot.ProtectedQty = action.TargetQty
	if b.LastSentSLPrices == nil {
		b.LastSentSLPrices = make(map[string]decimal.Decimal)
	}
	b.LastSentSLPrices[action.Symbol] = action.SLPrice

	if action.NeedNewTP {
		if tpErr != nil || newTPOrderID == 0 {
			prot.TPStatus = model.ProtectionFailed
			prot.LastError = fmt.Sprintf("TP placement failed: %v", tpErr)
			prot.LastTPAttempt = time.Now().UTC()
		} else {
			prot.TPOrderID = newTPOrderID
			prot.TPClientAlgoID = action.ClientTPAlgoID
			prot.TPPrice = action.TPPrice
			prot.TPStatus = model.ProtectionAcked
			prot.TPRetryCount = 0
		}
	} else {
		prot.TPStatus = model.ProtectionAcked
	}

	posGen := b.currentPositionGenerationLocked(action.Symbol)
	posSide := b.PositionSides[action.Symbol]
	b.OrdersByClient[action.ClientSLAlgoID] = &model.LiveOrderRecord{
		ClientOrderID:      action.ClientSLAlgoID,
		ExchangeOrderID:    newSLOrderID,
		Symbol:             action.Symbol,
		Side:               action.ExitSide,
		IsEntry:            false,
		IsAlgo:             true,
		Status:             model.StatusNew,
		TargetQty:          action.TargetQty,
		SLPrice:            action.SLPrice,
		PositionGeneration: posGen,
		PositionSide:       posSide,
		CreatedAt:          time.Now().UTC(),
	}
	b.OrdersByExchangeID[newSLOrderID] = b.OrdersByClient[action.ClientSLAlgoID]

	if newTPOrderID != 0 {
		b.OrdersByClient[action.ClientTPAlgoID] = &model.LiveOrderRecord{
			ClientOrderID:      action.ClientTPAlgoID,
			ExchangeOrderID:    newTPOrderID,
			Symbol:             action.Symbol,
			Side:               action.ExitSide,
			IsEntry:            false,
			IsAlgo:             true,
			Status:             model.StatusNew,
			TargetQty:          action.TargetQty,
			TPPrice:            action.TPPrice,
			PositionGeneration: posGen,
			PositionSide:       posSide,
			CreatedAt:          time.Now().UTC(),
		}
		b.OrdersByExchangeID[newTPOrderID] = b.OrdersByClient[action.ClientTPAlgoID]
	}

	if newTP1OrderID != 0 {
		prot.TP1OrderID = newTP1OrderID
		prot.TP1ClientOrderID = actualTP1ClientID
		b.OrdersByClient[actualTP1ClientID] = &model.LiveOrderRecord{
			ClientOrderID:      actualTP1ClientID,
			ExchangeOrderID:    newTP1OrderID,
			Symbol:             action.Symbol,
			Side:               action.ExitSide,
			IsEntry:            false,
			IsAlgo:             false,
			Status:             model.StatusNew,
			TargetQty:          action.TP1Qty,
			LimitPrice:         action.TP1Price,
			PositionGeneration: posGen,
			PositionSide:       posSide,
			CreatedAt:          time.Now().UTC(),
		}
		b.OrdersByExchangeID[newTP1OrderID] = b.OrdersByClient[actualTP1ClientID]
	} else if action.CancelTP1ID != 0 && prot.TP1OrderID == action.CancelTP1ID {
		prot.TP1OrderID = 0
		prot.TP1ClientOrderID = ""
	}

	b.notifyPositionSavedLocked(action.Symbol)
	b.Mu.Unlock()

	// LANGKAH 4: Batalkan SL, TP, dan TP1 lama setelah ID baru aman ter-commit di prot
	if action.CancelSLID != 0 && action.CancelSLID != newSLOrderID && b.CancelAlgoOrderFn != nil {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		_ = b.CancelAlgoOrderFn(ctx, action.Symbol, action.CancelSLID)
		cancel()
	}
	if action.CancelTPID != 0 && action.CancelTPID != newTPOrderID && b.CancelAlgoOrderFn != nil {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		_ = b.CancelAlgoOrderFn(ctx, action.Symbol, action.CancelTPID)
		cancel()
	}
	if action.CancelTP1ID != 0 && action.CancelTP1ID != newTP1OrderID && b.CancelOrderFn != nil {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		_ = b.CancelOrderFn(ctx, action.Symbol, action.CancelTP1ID, action.CancelTP1ClientID)
		cancel()
	}

	// Bersihkan mapping lama setelah pembatalan selesai
	if (action.CancelSLID != 0 && action.CancelSLID != newSLOrderID) ||
		(action.CancelTPID != 0 && action.CancelTPID != newTPOrderID) ||
		(action.CancelTP1ID != 0 && action.CancelTP1ID != newTP1OrderID) {
		b.Mu.Lock()
		if action.CancelSLID != 0 && action.CancelSLID != newSLOrderID {
			delete(b.OrdersByExchangeID, action.CancelSLID)
		}
		if oldSLClientID != "" && oldSLClientID != action.ClientSLAlgoID {
			delete(b.OrdersByClient, oldSLClientID)
		}
		if action.CancelTPID != 0 && action.CancelTPID != newTPOrderID {
			delete(b.OrdersByExchangeID, action.CancelTPID)
		}
		if oldTPClientID != "" && oldTPClientID != action.ClientTPAlgoID {
			delete(b.OrdersByClient, oldTPClientID)
		}
		if action.CancelTP1ID != 0 && action.CancelTP1ID != newTP1OrderID {
			delete(b.OrdersByExchangeID, action.CancelTP1ID)
		}
		if action.CancelTP1ClientID != "" && action.CancelTP1ClientID != actualTP1ClientID {
			delete(b.OrdersByClient, action.CancelTP1ClientID)
		}
		b.Mu.Unlock()
	}
}

// CheckMaxHoldingTimeouts memeriksa dan menutup posisi live yang melebihi batas durasi holding maksimal atau stale-loss duration
func (b *BinanceLiveBroker) CheckMaxHoldingTimeouts(now time.Time) {
	if (b.Cfg.MaxHoldingDuration <= 0 && b.Cfg.StaleLossExitDuration <= 0 && len(b.Cfg.StrategyExitProfiles) == 0) || b.EmergencyMarketCloseFn == nil {
		return
	}

	type closeTarget struct {
		symbol       string
		positionSide model.Side
		qty          decimal.Decimal
		reason       string
	}
	var targets []closeTarget

	b.Mu.Lock()
	for sym, openTime := range b.PositionOpenTimes {
		stratID := b.PositionStrategyIDs[sym]
		maxHoldDur := protection.ResolveMaxHoldingDuration(b.Cfg.MaxHoldingDuration, b.Cfg.StrategyExitProfiles, normalizeBrokerStrategyID(stratID))
		staleDur := protection.ResolveStaleLossExitDuration(b.Cfg.StaleLossExitDuration, b.Cfg.StrategyExitProfiles, normalizeBrokerStrategyID(stratID))
		reason := ""
		if protection.ShouldTriggerMaxHoldingExit(openTime, now, maxHoldDur) {
			reason = "TIME_STOP_MAX_HOLDING"
		} else if staleDur > 0 {
			markDec := b.LastMarkPrices[sym]
			markAt := b.LastMarkUpdatedAt[sym]
			markFresh := b.Cfg.MaxMarkStaleness <= 0 || (!markAt.IsZero() && now.Sub(markAt) <= b.Cfg.MaxMarkStaleness)
			if markFresh && protection.ShouldTriggerStaleLossExit(b.PositionSides[sym], b.PositionEntryPrices[sym], markDec, openTime, now, staleDur) {
				reason = "TIME_STOP_STALE_LOSS"
			}
		}
		if reason == "" {
			continue
		}
		backoffUntil := b.ops.emergencyFailBackoff[sym]
		if b.ClosingInFlight[sym] ||
			b.AlgoUpdateInFlight[sym] ||
			b.ops.pendingStrategyExits[sym] != nil ||
			(!b.LastClosingAttempt[sym].IsZero() && now.Sub(b.LastClosingAttempt[sym]) < 10*time.Second) ||
			(!backoffUntil.IsZero() && now.Before(backoffUntil)) {
			continue
		}
		qty, exists := b.ActivePositions[sym]
		if exists && qty.GreaterThan(decimal.Zero) {
			side, hasSide := b.PositionSides[sym]
			if !hasSide || side == "" {
				slog.Warn("cannot determine position side for time-stop, skipping", "symbol", sym, "side", side)
				continue
			}
			b.ClosingInFlight[sym] = true
			b.ClosingReason[sym] = reason
			targets = append(targets, closeTarget{
				symbol:       sym,
				positionSide: side,
				qty:          qty,
				reason:       reason,
			})
		}
	}
	b.Mu.Unlock()

	for _, tgt := range targets {
		t := tgt
		b.goAsync(func() {
			var closeErr error
			for attempt := 1; attempt <= 3; attempt++ {
				ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
				closeErr = b.EmergencyMarketCloseFn(ctx, t.symbol, t.positionSide, t.qty, t.reason)
				cancel()
				if closeErr == nil {
					slog.Info("time-stop emergency close executed successfully", "symbol", t.symbol, "reason", t.reason, "attempt", attempt)
					break
				}
				slog.Warn("time-stop emergency close attempt failed", "symbol", t.symbol, "reason", t.reason, "attempt", attempt, "err", closeErr)
				if attempt < 3 {
					time.Sleep(time.Duration(attempt) * 500 * time.Millisecond)
				}
			}

			// Reset flag in-flight; tahan retry berulang selama 10s jika sukses agar WS/REST sempat menyusul.
			b.Mu.Lock()
			delete(b.ClosingInFlight, t.symbol)
			if closeErr == nil {
				if b.LastClosingAttempt == nil {
					b.LastClosingAttempt = make(map[string]time.Time)
				}
				b.LastClosingAttempt[t.symbol] = time.Now().UTC()
			} else {
				delete(b.ClosingReason, t.symbol)
			}
			b.Mu.Unlock()

			if closeErr != nil {
				slog.Error("time-stop emergency close failed after 3 attempts", "symbol", t.symbol, "reason", t.reason, "err", closeErr)
			}
		})
	}
}

// RepairFailedProtections mencoba memasang ulang Stop Loss dan Take Profit order yang gagal
// Dilengkapi guard cooldown, max retries, non-blocking I/O, auto-close bila SL gagal, dan ghost order guard.
func (b *BinanceLiveBroker) RepairFailedProtections(now time.Time) {
	if b.PlaceAlgoOrderFn == nil {
		return
	}

	// 1. Repair Stop Loss
	type slRepairTarget struct {
		symbol         string
		exitSide       model.Side
		qty            decimal.Decimal
		slPrice        decimal.Decimal
		clientSLAlgoID string
		reusedClientID bool
		oldSLID        int64
		oldClientSLID  string
		generation     uint64
		retryCount     int
	}
	var slTargets []slRepairTarget

	b.Mu.Lock()
	for sym, prot := range b.Protections {
		if prot.SLStatus != model.ProtectionFailed {
			continue
		}
		qty, hasPos := b.ActivePositions[sym]
		if !hasPos || !qty.GreaterThan(decimal.Zero) {
			continue
		}
		backoffUntil := b.ops.emergencyFailBackoff[sym]
		if b.ClosingInFlight[sym] ||
			b.AlgoUpdateInFlight[sym] ||
			b.ops.pendingStrategyExits[sym] != nil ||
			(!b.LastClosingAttempt[sym].IsZero() && now.Sub(b.LastClosingAttempt[sym]) < 10*time.Second) ||
			(!backoffUntil.IsZero() && now.Before(backoffUntil)) {
			continue
		}
		// Jika retry sudah mencapai 3x, posisikan ke emergency close agar modal uang riil aman
		if prot.SLRetryCount >= 3 {
			posSide := b.PositionSides[sym]
			if posSide == "" {
				slog.Warn("live: cannot determine position side for SL repair emergency close, skipping", "symbol", sym)
				continue
			}
			b.dispatchEmergencyCloseLocked(sym, posSide, qty, "EMERGENCY_CLOSE_SL_REPAIR_FAIL", "SL repair exceeded max retries; emergency close", now)
			continue
		}
		if prot.SLRetryCount > 0 && !prot.LastAttemptTime.IsZero() && now.Sub(prot.LastAttemptTime) < 5*time.Second {
			continue
		}
		side, hasSide := b.PositionSides[sym]
		if !hasSide {
			continue
		}
		exitSide := model.OppositeSide(side)
		if exitSide == "" {
			continue
		}
		slTargetPrice := prot.SLPrice
		if slTargetPrice.LessThanOrEqual(decimal.Zero) {
			refPrice := b.PositionEntryPrices[sym]
			if refPrice.LessThanOrEqual(decimal.Zero) {
				refPrice = b.LastMarkPrices[sym]
			}
			if refPrice.LessThanOrEqual(decimal.Zero) {
				continue
			}
			minDist := decimal.NewFromFloat(0.015)
			if side == model.SideLong {
				slTargetPrice = refPrice.Mul(decimal.NewFromInt(1).Sub(minDist))
			} else {
				slTargetPrice = refPrice.Mul(decimal.NewFromInt(1).Add(minDist))
			}
			prot.SLPrice = slTargetPrice
			if prot.InitialSLPrice.LessThanOrEqual(decimal.Zero) {
				prot.InitialSLPrice = slTargetPrice
			}
			b.InitialSLPrices[sym] = slTargetPrice
		}

		if b.AlgoUpdateInFlight == nil {
			b.AlgoUpdateInFlight = make(map[string]bool)
		}
		b.AlgoUpdateInFlight[sym] = true
		prot.PlanGeneration++
		prot.SLRetryCount++
		prot.LastAttemptTime = now

		if b.ops.pendingRepairClientSL == nil {
			b.ops.pendingRepairClientSL = make(map[string]string)
		}
		clientAlgoID := b.ops.pendingRepairClientSL[sym]
		reusedClientID := clientAlgoID != ""
		if !reusedClientID {
			clientAlgoID = model.FormatClientID("ALGOSL_R", sym, now)
			b.ops.pendingRepairClientSL[sym] = clientAlgoID
		}
		slTargets = append(slTargets, slRepairTarget{
			symbol:         sym,
			exitSide:       exitSide,
			qty:            qty,
			slPrice:        slTargetPrice,
			clientSLAlgoID: clientAlgoID,
			reusedClientID: reusedClientID,
			oldSLID:        prot.SLOrderID,
			oldClientSLID:  prot.SLClientAlgoID,
			generation:     prot.PlanGeneration,
			retryCount:     prot.SLRetryCount,
		})
	}
	b.Mu.Unlock()

	for _, tgt := range slTargets {
		slPrice := tgt.slPrice
		if b.GetExchangeFilterFn != nil {
			if f, ok := b.GetExchangeFilterFn(tgt.symbol); ok && f.TickSize.GreaterThan(decimal.Zero) {
				roundUp := (tgt.exitSide == model.SideLong)
				if qSL, err := model.QuantizePrice(slPrice, f.TickSize, roundUp); err == nil {
					slPrice = qSL
				}
			}
		}

		var newSLID int64
		var err error
		usedClientID := tgt.clientSLAlgoID
		adoptedExisting := false
		if tgt.reusedClientID && b.VerifyAlgoOrderDetailsFn != nil {
			vCtx, vCancel := context.WithTimeout(context.Background(), 5*time.Second)
			res, vErr := b.VerifyAlgoOrderDetailsFn(vCtx, tgt.symbol, 0, 0, tgt.clientSLAlgoID, "")
			vCancel()
			if vErr == nil && res.SLAlive && res.SLAlgoID != 0 {
				if res.SLClosePosition || res.SLQty.IsZero() || res.SLQty.GreaterThanOrEqual(tgt.qty) {
					newSLID = res.SLAlgoID
					adoptedExisting = true
					slog.Info("SL repair adopted previously accepted stop order instead of placing duplicate",
						"symbol", tgt.symbol, "slOrderID", newSLID, "clientAlgoID", usedClientID)
				} else {
					if b.CancelAlgoOrderFn != nil {
						cCtx, cCancel := context.WithTimeout(context.Background(), 5*time.Second)
						_ = b.CancelAlgoOrderFn(cCtx, tgt.symbol, res.SLAlgoID)
						cCancel()
					}
					usedClientID = model.FormatClientID("ALGOSL_R", tgt.symbol, time.Now().UTC())
					b.Mu.Lock()
					if b.ops.pendingRepairClientSL == nil {
						b.ops.pendingRepairClientSL = make(map[string]string)
					}
					b.ops.pendingRepairClientSL[tgt.symbol] = usedClientID
					b.Mu.Unlock()
				}
			}
		}

		if !adoptedExisting {
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			newSLID, err = b.PlaceAlgoOrderFn(
				ctx,
				tgt.symbol,
				tgt.exitSide,
				"STOP_MARKET",
				tgt.qty,
				slPrice,
				usedClientID,
			)
			cancel()
		}

		b.Mu.Lock()
		delete(b.AlgoUpdateInFlight, tgt.symbol)
		posQty, stillActive := b.ActivePositions[tgt.symbol]
		prot, hasProt := b.Protections[tgt.symbol]

		if err != nil || newSLID == 0 {
			immediateTrigger := isImmediateTriggerError(err)
			if immediateTrigger || isDefinitivePlacementReject(err) {
				delete(b.ops.pendingRepairClientSL, tgt.symbol)
			}
			if hasProt && prot.PlanGeneration == tgt.generation {
				prot.LastError = fmt.Sprintf("SL repair attempt %d failed: %v", tgt.retryCount, err)
				if immediateTrigger {
					prot.SLRetryCount = 3
				}
			}
			slog.Warn("SL repair placement failed", "symbol", tgt.symbol, "attempt", tgt.retryCount, "immediateTrigger", immediateTrigger, "err", err)
			if immediateTrigger && stillActive && posQty.GreaterThan(decimal.Zero) && b.EmergencyMarketCloseFn != nil {
				if posSide := b.PositionSides[tgt.symbol]; posSide != "" {
					b.dispatchEmergencyCloseLocked(tgt.symbol, posSide, posQty, "EMERGENCY_CLOSE_SL_REPAIR_FAIL",
						fmt.Sprintf("SL repair rejected -2021 (price crossed trigger %s); immediate emergency close", slPrice), time.Now().UTC())
				}
			}
			b.Mu.Unlock()
			continue
		}

		delete(b.ops.pendingRepairClientSL, tgt.symbol)
		if !stillActive || !posQty.GreaterThan(decimal.Zero) || !hasProt || prot.PlanGeneration != tgt.generation ||
			(prot.SLStatus == model.ProtectionAcked && prot.SLOrderID != 0) {
			slog.Warn("position closed or protection already superseded while SL repair in flight; canceling orphan SL", "symbol", tgt.symbol, "slOrderID", newSLID)
			b.Mu.Unlock()
			if b.CancelAlgoOrderFn != nil {
				cCtx, cCancel := context.WithTimeout(context.Background(), 5*time.Second)
				_ = b.CancelAlgoOrderFn(cCtx, tgt.symbol, newSLID)
				cCancel()
			}
			continue
		}

		prot.SLOrderID = newSLID
		prot.SLClientAlgoID = usedClientID
		prot.SLPrice = slPrice
		prot.ProtectedQty = tgt.qty
		prot.SLStatus = model.ProtectionAcked
		prot.SLRetryCount = 0
		prot.LastError = ""
		if b.LastSentSLPrices == nil {
			b.LastSentSLPrices = make(map[string]decimal.Decimal)
		}
		b.LastSentSLPrices[tgt.symbol] = slPrice

		b.OrdersByClient[usedClientID] = &model.LiveOrderRecord{
			ClientOrderID:      usedClientID,
			ExchangeOrderID:    newSLID,
			Symbol:             tgt.symbol,
			Side:               tgt.exitSide,
			IsEntry:            false,
			IsAlgo:             true,
			Status:             model.StatusNew,
			TargetQty:          tgt.qty,
			SLPrice:            slPrice,
			PositionGeneration: b.currentPositionGenerationLocked(tgt.symbol),
			PositionSide:       b.PositionSides[tgt.symbol],
			CreatedAt:          now,
		}
		b.OrdersByExchangeID[newSLID] = b.OrdersByClient[usedClientID]
		b.notifyPositionSavedLocked(tgt.symbol)
		b.Mu.Unlock()

		// Batalkan SL lama bila masih tersisa setelah SL baru terpasang, lalu bersihkan map lama.
		if tgt.oldSLID != 0 && tgt.oldSLID != newSLID && b.CancelAlgoOrderFn != nil {
			cCtx, cCancel := context.WithTimeout(context.Background(), 5*time.Second)
			_ = b.CancelAlgoOrderFn(cCtx, tgt.symbol, tgt.oldSLID)
			cCancel()
		}
		if (tgt.oldSLID != 0 && tgt.oldSLID != newSLID) || (tgt.oldClientSLID != "" && tgt.oldClientSLID != usedClientID) {
			b.Mu.Lock()
			if tgt.oldSLID != 0 && tgt.oldSLID != newSLID {
				delete(b.OrdersByExchangeID, tgt.oldSLID)
			}
			if tgt.oldClientSLID != "" && tgt.oldClientSLID != usedClientID {
				delete(b.OrdersByClient, tgt.oldClientSLID)
			}
			b.Mu.Unlock()
		}

		slog.Info("SL repair successfully placed stop loss order", "symbol", tgt.symbol, "slOrderID", newSLID, "price", slPrice)
	}

	// 2. Repair Take Profit
	type tpRepairTarget struct {
		symbol         string
		exitSide       model.Side
		qty            decimal.Decimal
		tpPrice        decimal.Decimal
		clientTPAlgoID string
		oldTPID        int64
		oldClientTPID  string
		generation     uint64
	}
	var targets []tpRepairTarget

	b.Mu.Lock()
	for sym, prot := range b.Protections {
		symProtCfg := b.toProtectionConfigFor(b.PositionStrategyIDs[sym])
		if symProtCfg.PartialTPEnabled && symProtCfg.TrailingEnabled {
			continue
		}
		if prot.TPStatus != model.ProtectionFailed {
			continue
		}
		qty, hasPos := b.ActivePositions[sym]
		if !hasPos || !qty.GreaterThan(decimal.Zero) {
			continue
		}
		if b.TPRepairInFlight[sym] {
			continue
		}
		if prot.TPRetryCount >= 5 {
			continue
		}
		if !prot.LastTPAttempt.IsZero() && now.Sub(prot.LastTPAttempt) < 10*time.Second {
			continue
		}
		side, hasSide := b.PositionSides[sym]
		if !hasSide {
			continue
		}
		exitSide := model.OppositeSide(side)
		if exitSide == "" {
			continue
		}
		if prot.TPPrice.LessThanOrEqual(decimal.Zero) {
			continue
		}

		b.TPRepairInFlight[sym] = true
		prot.TPRetryCount++
		prot.LastTPAttempt = now

		clientAlgoID := model.FormatClientID("ALGOTP_R", sym, now)
		targets = append(targets, tpRepairTarget{
			symbol:         sym,
			exitSide:       exitSide,
			qty:            qty,
			tpPrice:        prot.TPPrice,
			clientTPAlgoID: clientAlgoID,
			oldTPID:        prot.TPOrderID,
			oldClientTPID:  prot.TPClientAlgoID,
			generation:     prot.PlanGeneration,
		})
	}
	b.Mu.Unlock()

	for _, tgt := range targets {
		tpPrice := tgt.tpPrice
		if b.GetExchangeFilterFn != nil {
			if f, ok := b.GetExchangeFilterFn(tgt.symbol); ok && f.TickSize.GreaterThan(decimal.Zero) {
				roundUp := (tgt.exitSide == model.SideShort)
				if qTP, err := model.QuantizePrice(tpPrice, f.TickSize, roundUp); err == nil {
					tpPrice = qTP
				}
			}
		}

		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		newTPID, err := b.PlaceAlgoOrderFn(
			ctx,
			tgt.symbol,
			tgt.exitSide,
			"TAKE_PROFIT_MARKET",
			tgt.qty,
			tpPrice,
			tgt.clientTPAlgoID,
		)
		cancel()

		b.Mu.Lock()
		delete(b.TPRepairInFlight, tgt.symbol)

		posQty, stillActive := b.ActivePositions[tgt.symbol]
		prot, hasProt := b.Protections[tgt.symbol]

		if err != nil || newTPID == 0 {
			if hasProt && prot.PlanGeneration == tgt.generation {
				prot.LastError = fmt.Sprintf("TP repair attempt %d failed: %v", prot.TPRetryCount, err)
			}
			slog.Warn("TP repair placement failed", "symbol", tgt.symbol, "err", err)
			b.Mu.Unlock()
			continue
		}

		// Ghost Order Guard: jika posisi sudah tertutup saat order terbang, batalkan TP baru seketika
		if !stillActive || !posQty.GreaterThan(decimal.Zero) || !hasProt || prot.PlanGeneration != tgt.generation {
			slog.Warn("position closed while TP repair order in flight; canceling orphan TP", "symbol", tgt.symbol, "tpOrderID", newTPID)
			b.Mu.Unlock()
			if b.CancelAlgoOrderFn != nil {
				cCtx, cCancel := context.WithTimeout(context.Background(), 5*time.Second)
				_ = b.CancelAlgoOrderFn(cCtx, tgt.symbol, newTPID)
				cCancel()
			}
			continue
		}

		// Sukses: update TPStatus menjadi ProtectionAcked beserta TPClientAlgoID & harga terkuantisasi
		prot.TPOrderID = newTPID
		prot.TPClientAlgoID = tgt.clientTPAlgoID
		prot.TPPrice = tpPrice
		prot.TPStatus = model.ProtectionAcked
		prot.TPRetryCount = 0
		prot.LastError = ""

		b.OrdersByClient[tgt.clientTPAlgoID] = &model.LiveOrderRecord{
			ClientOrderID:      tgt.clientTPAlgoID,
			ExchangeOrderID:    newTPID,
			Symbol:             tgt.symbol,
			Side:               tgt.exitSide,
			IsEntry:            false,
			IsAlgo:             true,
			Status:             model.StatusNew,
			TargetQty:          tgt.qty,
			TPPrice:            tpPrice,
			PositionGeneration: b.currentPositionGenerationLocked(tgt.symbol),
			PositionSide:       b.PositionSides[tgt.symbol],
			CreatedAt:          now,
		}
		b.OrdersByExchangeID[newTPID] = b.OrdersByClient[tgt.clientTPAlgoID]
		b.notifyPositionSavedLocked(tgt.symbol)
		b.Mu.Unlock()

		if tgt.oldTPID != 0 && tgt.oldTPID != newTPID && b.CancelAlgoOrderFn != nil {
			cCtx, cCancel := context.WithTimeout(context.Background(), 5*time.Second)
			_ = b.CancelAlgoOrderFn(cCtx, tgt.symbol, tgt.oldTPID)
			cCancel()
		}
		if (tgt.oldTPID != 0 && tgt.oldTPID != newTPID) || (tgt.oldClientTPID != "" && tgt.oldClientTPID != tgt.clientTPAlgoID) {
			b.Mu.Lock()
			if tgt.oldTPID != 0 && tgt.oldTPID != newTPID {
				delete(b.OrdersByExchangeID, tgt.oldTPID)
			}
			if tgt.oldClientTPID != "" && tgt.oldClientTPID != tgt.clientTPAlgoID {
				delete(b.OrdersByClient, tgt.oldClientTPID)
			}
			b.Mu.Unlock()
		}

		slog.Info("TP repair successfully restored take-profit order", "symbol", tgt.symbol, "tpOrderID", newTPID, "price", tpPrice)
	}
}

func isImmediateTriggerError(err error) bool {
	if err == nil {
		return false
	}
	msg := err.Error()
	return strings.Contains(msg, "-2021") || strings.Contains(msg, "immediately trigger")
}

type slReplaceRequest struct {
	symbol                  string
	strategyID              string
	exitSide                model.Side
	targetQty               decimal.Decimal
	targetSL                decimal.Decimal
	clientSLAlgoID          string
	oldSLID                 int64
	oldClientSLID           string
	generation              uint64
	targetTier              int
	maxAttempts             int
	markFailedOnErr         bool
	closeOnImmediateTrigger bool
	contextLabel            string
	attemptTime             time.Time
	onDone                  func()
}

func (b *BinanceLiveBroker) latchPendingStrategyExitLocked(symbol, strategyID, reason string, side model.Side, now time.Time) {
	if symbol == "" || strings.TrimSpace(reason) == "" {
		return
	}
	if b.ops.pendingStrategyExits == nil {
		b.ops.pendingStrategyExits = make(map[string]*pendingStrategyExit)
	}
	b.ops.pendingStrategyExits[symbol] = &pendingStrategyExit{
		symbol:        symbol,
		strategyID:    normalizeBrokerStrategyID(strategyID),
		clientOrderID: b.PositionClientOrderIDs[symbol],
		openTime:      b.PositionOpenTimes[symbol],
		qty:           b.ActivePositions[symbol],
		entryPrice:    b.PositionEntryPrices[symbol],
		generation:    b.currentPositionGenerationLocked(symbol),
		side:          side,
		reason:        strings.TrimSpace(reason),
		requestedAt:   now,
	}
	b.notifyPositionSavedLocked(symbol)
}

func (b *BinanceLiveBroker) pendingExitMatchesPositionLocked(sym string, pend *pendingStrategyExit) (decimal.Decimal, bool) {
	if pend == nil || pend.side == "" {
		return decimal.Zero, false
	}
	qty, hasPos := b.ActivePositions[sym]
	if !hasPos || !qty.GreaterThan(decimal.Zero) {
		return decimal.Zero, false
	}
	if b.PositionSides[sym] != pend.side {
		return decimal.Zero, false
	}
	if b.currentPositionGenerationLocked(sym) != pend.generation {
		return decimal.Zero, false
	}
	curStrat := normalizeBrokerStrategyID(b.PositionStrategyIDs[sym])
	if pend.strategyID != "" && curStrat != pend.strategyID {
		return decimal.Zero, false
	}
	if pend.clientOrderID != "" && b.PositionClientOrderIDs[sym] != pend.clientOrderID {
		return decimal.Zero, false
	}
	if !pend.openTime.IsZero() && !b.PositionOpenTimes[sym].Equal(pend.openTime) {
		return decimal.Zero, false
	}
	if pend.qty.GreaterThan(decimal.Zero) && qty.GreaterThan(pend.qty) {
		return decimal.Zero, false
	}
	if pend.entryPrice.GreaterThan(decimal.Zero) {
		curEntry := b.PositionEntryPrices[sym]
		if curEntry.LessThanOrEqual(decimal.Zero) {
			return decimal.Zero, false
		}
		relDelta, _ := curEntry.Sub(pend.entryPrice).Abs().Div(pend.entryPrice).Float64()
		if relDelta > 0.001 {
			return decimal.Zero, false
		}
	}
	if pend.qty.GreaterThan(decimal.Zero) && qty.LessThan(pend.qty) {
		pend.qty = qty
	}
	return qty, true
}

// reserveEmergencyCloseLocked marks ClosingInFlight and ClosingReason if an immediate/repair close can be launched.
func (b *BinanceLiveBroker) reserveEmergencyCloseLocked(sym string, posSide model.Side, qty decimal.Decimal, closingReason string, now time.Time) bool {
	if b.EmergencyMarketCloseFn == nil || posSide == "" || qty.LessThanOrEqual(decimal.Zero) {
		return false
	}
	if b.ClosingInFlight == nil {
		b.ClosingInFlight = make(map[string]bool)
	}
	if b.ClosingReason == nil {
		b.ClosingReason = make(map[string]string)
	}
	backoffUntil := b.ops.emergencyFailBackoff[sym]
	if b.ClosingInFlight[sym] ||
		(!b.LastClosingAttempt[sym].IsZero() && now.Sub(b.LastClosingAttempt[sym]) < 10*time.Second) ||
		(!backoffUntil.IsZero() && now.Before(backoffUntil)) {
		return false
	}
	b.ClosingInFlight[sym] = true
	b.ClosingReason[sym] = closingReason
	return true
}

func (b *BinanceLiveBroker) executeEmergencyClose(sym string, posSide model.Side, qty decimal.Decimal, closingReason, detail string, now time.Time) {
	var closeErr error
	defer func() {
		b.Mu.Lock()
		delete(b.ClosingInFlight, sym)
		if closeErr == nil {
			delete(b.ops.emergencyFailBackoff, sym)
			if b.LastClosingAttempt == nil {
				b.LastClosingAttempt = make(map[string]time.Time)
			}
			b.LastClosingAttempt[sym] = time.Now().UTC()
		} else {
			delete(b.ClosingReason, sym)
			if b.ops.emergencyFailBackoff == nil {
				b.ops.emergencyFailBackoff = make(map[string]time.Time)
			}
			backoffBase := now
			if realNow := time.Now().UTC(); now.Before(realNow) && realNow.Sub(now) < time.Minute {
				backoffBase = realNow
			}
			b.ops.emergencyFailBackoff[sym] = backoffBase.Add(10 * time.Second)
		}
		b.Mu.Unlock()
	}()
	for closeAttempt := 1; closeAttempt <= 3; closeAttempt++ {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		closeErr = b.EmergencyMarketCloseFn(ctx, sym, posSide, qty, detail)
		cancel()
		if closeErr == nil {
			break
		}
		if closeAttempt < 3 {
			time.Sleep(time.Duration(closeAttempt*250) * time.Millisecond)
		}
	}
	if closeErr != nil {
		slog.Error("CRITICAL ALERT: EMERGENCY CLOSE FAILED", "symbol", sym, "positionSide", posSide, "qty", qty, "reason", closingReason, "err", closeErr)
	}
}

// dispatchEmergencyCloseLocked schedules an asynchronous 3-attempt market close under Mu lock.
func (b *BinanceLiveBroker) dispatchEmergencyCloseLocked(sym string, posSide model.Side, qty decimal.Decimal, closingReason, detail string, now time.Time) bool {
	if !b.reserveEmergencyCloseLocked(sym, posSide, qty, closingReason, now) {
		return false
	}
	b.goAsync(func() {
		b.executeEmergencyClose(sym, posSide, qty, closingReason, detail, now)
	})
	return true
}

func (b *BinanceLiveBroker) replaceStopLossAsync(req slReplaceRequest) {
	if b.PlaceAlgoOrderFn == nil {
		if req.onDone != nil {
			req.onDone()
		}
		return
	}
	attempts := req.maxAttempts
	if attempts <= 0 {
		attempts = 1
	}
	b.goAsync(func() {
		if req.onDone != nil {
			defer req.onDone()
		}
		var newID int64
		var slErr error
		for attempt := 1; attempt <= attempts; attempt++ {
			ctxSL, cancelSL := context.WithTimeout(context.Background(), 5*time.Second)
			newID, slErr = b.PlaceAlgoOrderFn(ctxSL, req.symbol, req.exitSide, "STOP_MARKET", req.targetQty, req.targetSL, req.clientSLAlgoID)
			cancelSL()
			if slErr == nil && newID != 0 {
				break
			}
			if isImmediateTriggerError(slErr) {
				break
			}
			if attempt < attempts {
				time.Sleep(time.Duration(attempt*250) * time.Millisecond)
			}
		}

		if slErr == nil && newID != 0 {
			committed := false
			b.Mu.Lock()
			posQty, stillActive := b.ActivePositions[req.symbol]
			if p, ok := b.Protections[req.symbol]; ok && stillActive && posQty.GreaterThan(decimal.Zero) && p.PlanGeneration == req.generation {
				tighteningConflict := (req.contextLabel == "slv6_trail" || req.contextLabel == "dynamic_protection") &&
					p.SLStatus == model.ProtectionAcked && p.SLPrice.GreaterThan(decimal.Zero) &&
					!isSLStrictlyTighter(b.PositionSides[req.symbol], p.SLPrice, req.targetSL)
				if !tighteningConflict {
					p.SLOrderID = newID
					p.SLPrice = req.targetSL
					p.SLClientAlgoID = req.clientSLAlgoID
					p.SLStatus = model.ProtectionAcked
					p.SLRetryCount = 0
					p.ProtectedQty = req.targetQty
					if b.LastSentSLPrices == nil {
						b.LastSentSLPrices = make(map[string]decimal.Decimal)
					}
					b.LastSentSLPrices[req.symbol] = req.targetSL
					if req.targetTier > b.ProtectionTiers[req.symbol] {
						b.ProtectionTiers[req.symbol] = req.targetTier
					}
					b.OrdersByClient[req.clientSLAlgoID] = &model.LiveOrderRecord{
						ClientOrderID:      req.clientSLAlgoID,
						ExchangeOrderID:    newID,
						Symbol:             req.symbol,
						Side:               req.exitSide,
						TargetQty:          req.targetQty,
						SLPrice:            req.targetSL,
						Status:             model.StatusNew,
						IsEntry:            false,
						IsAlgo:             true,
						PositionGeneration: b.currentPositionGenerationLocked(req.symbol),
						PositionSide:       b.PositionSides[req.symbol],
						CreatedAt:          time.Now().UTC(),
					}
					b.OrdersByExchangeID[newID] = b.OrdersByClient[req.clientSLAlgoID]
					b.notifyPositionSavedLocked(req.symbol)
					committed = true
				}
			}
			b.Mu.Unlock()

			if committed {
				oldCanceledOrGone := true
				if req.oldSLID != 0 && req.oldSLID != newID && b.CancelAlgoOrderFn != nil {
					ctxC, cancelC := context.WithTimeout(context.Background(), 5*time.Second)
					if cancelErr := b.CancelAlgoOrderFn(ctxC, req.symbol, req.oldSLID); cancelErr != nil &&
						!strings.Contains(cancelErr.Error(), "Unknown order") &&
						!strings.Contains(cancelErr.Error(), "Order does not exist") &&
						!strings.Contains(cancelErr.Error(), "-2011") {
						oldCanceledOrGone = false
						slog.Warn("live: failed to cancel superseded SL algo order; retaining old order mapping to recognize any race fill",
							"symbol", req.symbol, "oldSLID", req.oldSLID, "newSLID", newID, "err", cancelErr)
					}
					cancelC()
				}
				// Hapus SL lama dari tracking map HANYA SETELAH pembatalan dikonfirmasi selesai/tidak ada di buku agar fill balapan tetap dikenali sebagai SL.
				if oldCanceledOrGone && ((req.oldSLID != 0 && req.oldSLID != newID) || (req.oldClientSLID != "" && req.oldClientSLID != req.clientSLAlgoID)) {
					b.Mu.Lock()
					if req.oldSLID != 0 && req.oldSLID != newID {
						delete(b.OrdersByExchangeID, req.oldSLID)
					}
					if req.oldClientSLID != "" && req.oldClientSLID != req.clientSLAlgoID {
						delete(b.OrdersByClient, req.oldClientSLID)
					}
					b.Mu.Unlock()
				}
				slog.Info("live: protection SL updated",
					"symbol", req.symbol, "context", req.contextLabel, "tier", req.targetTier, "newSL", req.targetSL, "algoID", newID)
			} else if b.CancelAlgoOrderFn != nil {
				slog.Warn("live: replacement SL superseded or position closed; canceling orphan SL",
					"symbol", req.symbol, "context", req.contextLabel, "orphanSLID", newID, "generation", req.generation)
				ctxC, cancelC := context.WithTimeout(context.Background(), 5*time.Second)
				_ = b.CancelAlgoOrderFn(ctxC, req.symbol, newID)
				cancelC()
			}
			return
		}

		b.Mu.Lock()
		if b.LastAlgoFailTimes == nil {
			b.LastAlgoFailTimes = make(map[string]time.Time)
		}
		failAt := req.attemptTime
		if failAt.IsZero() {
			failAt = time.Now().UTC()
		}
		b.LastAlgoFailTimes[req.symbol] = failAt
		if req.markFailedOnErr {
			if p, ok := b.Protections[req.symbol]; ok && p.PlanGeneration == req.generation {
				if isImmediateTriggerError(slErr) && req.oldSLID != 0 {
					// Harga sudah menembus target SL (misal BE SL -2021): jangan timpa p.SLPrice atau buang SL lama.
					slog.Warn("live: replacement SL rejected -2021 (price crossed trigger); retaining previous SL",
						"symbol", req.symbol, "context", req.contextLabel, "targetSL", req.targetSL, "retainedSL", p.SLPrice)
				} else {
					p.SLStatus = model.ProtectionFailed
					p.SLPrice = req.targetSL
					p.LastError = fmt.Sprintf("%s SL placement failed: %v", req.contextLabel, slErr)
					p.LastAttemptTime = time.Now().UTC()
				}
			}
		}
		var emgPosSide model.Side
		var emgQty decimal.Decimal
		var emgReason, emgDetail string
		var runEmgClose bool
		if req.closeOnImmediateTrigger && isImmediateTriggerError(slErr) && b.EmergencyMarketCloseFn != nil {
			posQty, stillActive := b.ActivePositions[req.symbol]
			posSide := b.PositionSides[req.symbol]
			entryPrice := b.PositionEntryPrices[req.symbol]
			curStrat := normalizeBrokerStrategyID(b.PositionStrategyIDs[req.symbol])
			ownerOK := req.strategyID == "" || strings.EqualFold(curStrat, normalizeBrokerStrategyID(req.strategyID))
			p, hasProt := b.Protections[req.symbol]
			if stillActive && posQty.GreaterThan(decimal.Zero) && posSide != "" && ownerOK && hasProt && p.PlanGeneration == req.generation {
				closingReason := "EMERGENCY_CLOSE_SL_BREACHED"
				if entryPrice.GreaterThan(decimal.Zero) &&
					((posSide == model.SideLong && req.targetSL.GreaterThanOrEqual(entryPrice)) ||
						(posSide == model.SideShort && req.targetSL.LessThanOrEqual(entryPrice))) {
					closingReason = "TRAILING_STOP"
				}
				if req.strategyID != "" {
					b.latchPendingStrategyExitLocked(req.symbol, curStrat, closingReason, posSide, failAt)
				}
				if b.reserveEmergencyCloseLocked(req.symbol, posSide, posQty, closingReason, failAt) {
					emgPosSide = posSide
					emgQty = posQty
					emgReason = closingReason
					emgDetail = fmt.Sprintf("%s SL rejected -2021 (targetSL=%s); immediate market close", req.contextLabel, req.targetSL)
					runEmgClose = true
					slog.Warn("live: dynamic SL rejected -2021 (price crossed trailing/BE SL); closing position at market immediately",
						"symbol", req.symbol, "context", req.contextLabel, "targetSL", req.targetSL, "reason", closingReason)
				}
			}
		}
		b.Mu.Unlock()
		if runEmgClose {
			b.executeEmergencyClose(req.symbol, emgPosSide, emgQty, emgReason, emgDetail, failAt)
		}
		slog.Error("live: failed to place replacement SL",
			"symbol", req.symbol, "context", req.contextLabel, "targetSL", req.targetSL, "err", slErr)
	})
}

// VerifyLiveProtections mengaudit secara berkala apakah STOP_MARKET SL di Binance masih aktif
// agar posisi tidak berjalan tanpa SL bila event ALGO_UPDATE terlewat saat WebSocket terputus.
func (b *BinanceLiveBroker) VerifyLiveProtections(ctx context.Context) {
	verifyDetailsFn := b.VerifyAlgoOrderDetailsFn
	if verifyDetailsFn == nil {
		return
	}
	now := time.Now().UTC()
	type checkTarget struct {
		symbol   string
		slID     int64
		tpID     int64
		clientSL string
		clientTP string
		gen      uint64
	}
	var targets []checkTarget

	b.Mu.Lock()
	if b.LastSLVerifiedAt == nil {
		b.LastSLVerifiedAt = make(map[string]time.Time)
	}
	for sym, qty := range b.ActivePositions {
		if !qty.GreaterThan(decimal.Zero) || b.ClosingInFlight[sym] || b.AlgoUpdateInFlight[sym] {
			continue
		}
		prot := b.Protections[sym]
		if prot == nil || prot.SLStatus != model.ProtectionAcked {
			continue
		}
		if lastCheck, ok := b.LastSLVerifiedAt[sym]; ok && now.Sub(lastCheck) < 50*time.Second {
			continue
		}
		targets = append(targets, checkTarget{
			symbol:   sym,
			slID:     prot.SLOrderID,
			tpID:     prot.TPOrderID,
			clientSL: prot.SLClientAlgoID,
			clientTP: prot.TPClientAlgoID,
			gen:      prot.PlanGeneration,
		})
	}
	b.Mu.Unlock()

	for _, tgt := range targets {
		details, err := verifyDetailsFn(ctx, tgt.symbol, tgt.slID, tgt.tpID, tgt.clientSL, tgt.clientTP)
		checkTime := time.Now().UTC()
		b.Mu.Lock()
		if b.LastSLVerifiedAt == nil {
			b.LastSLVerifiedAt = make(map[string]time.Time)
		}
		b.LastSLVerifiedAt[tgt.symbol] = checkTime
		if err == nil {
			if prot := b.Protections[tgt.symbol]; prot != nil &&
				prot.PlanGeneration == tgt.gen &&
				prot.SLOrderID == tgt.slID &&
				prot.SLStatus == model.ProtectionAcked &&
				!b.ClosingInFlight[tgt.symbol] &&
				!b.AlgoUpdateInFlight[tgt.symbol] {
				activeQty := b.ActivePositions[tgt.symbol]
				underSized := !details.SLClosePosition && activeQty.GreaterThan(decimal.Zero) &&
					(details.SLQty.LessThanOrEqual(decimal.Zero) || details.SLQty.LessThan(activeQty))
				if !details.SLAlive || underSized {
					prot.SLStatus = model.ProtectionFailed
					if !details.SLAlive {
						prot.ProtectedQty = decimal.Zero
					} else {
						prot.ProtectedQty = details.SLQty
					}
					b.notifyPositionSavedLocked(tgt.symbol)
					slog.Error("live: periodic SL check detected missing/under-sized SL on Binance; flagging ProtectionFailed for repair",
						"symbol", tgt.symbol, "slOrderID", tgt.slID, "clientSL", tgt.clientSL,
						"slAlive", details.SLAlive, "slQty", details.SLQty, "activeQty", activeQty)
				}
			}
		}
		b.Mu.Unlock()
	}
}

// UpdateLiquidationSafetySL memperketat SL ke dalam batas aman di bawah/atas liquidationPrice bila melanggar margin guard.
func (b *BinanceLiveBroker) UpdateLiquidationSafetySL(symbol string, safeSL decimal.Decimal) bool {
	if symbol == "" || safeSL.LessThanOrEqual(decimal.Zero) {
		return false
	}
	b.Mu.Lock()
	qty := b.ActivePositions[symbol]
	prot := b.Protections[symbol]
	side := b.PositionSides[symbol]
	if !qty.GreaterThan(decimal.Zero) || prot == nil || b.ClosingInFlight[symbol] || b.AlgoUpdateInFlight[symbol] || b.PlaceAlgoOrderFn == nil {
		b.Mu.Unlock()
		return false
	}
	var tickSize decimal.Decimal
	if b.GetExchangeFilterFn != nil {
		if ef, ok := b.GetExchangeFilterFn(symbol); ok {
			tickSize = ef.TickSize
		}
	}
	targetSL := safeSL
	if tickSize.GreaterThan(decimal.Zero) {
		if qSL, qErr := model.QuantizePrice(safeSL, tickSize, side == model.SideLong); qErr == nil && qSL.GreaterThan(decimal.Zero) {
			targetSL = qSL
		}
	}
	isTighter := false
	if side == model.SideLong {
		isTighter = prot.SLPrice.IsZero() || targetSL.GreaterThan(prot.SLPrice)
	} else {
		isTighter = prot.SLPrice.IsZero() || targetSL.LessThan(prot.SLPrice)
	}
	if !isTighter {
		b.Mu.Unlock()
		return false
	}
	exitSide := model.OppositeSide(side)
	if exitSide == "" {
		b.Mu.Unlock()
		return false
	}
	prot.PlanGeneration++
	gen := prot.PlanGeneration
	oldSLID := prot.SLOrderID
	oldClientSLID := prot.SLClientAlgoID
	targetTier := b.ProtectionTiers[symbol]
	b.AlgoUpdateInFlight[symbol] = true
	clientSLAlgoID := model.FormatClientID("ALGO_SL", symbol, time.Now().UTC())
	b.Mu.Unlock()

	b.replaceStopLossAsync(slReplaceRequest{
		symbol:          symbol,
		exitSide:        exitSide,
		targetQty:       qty,
		targetSL:        targetSL,
		clientSLAlgoID:  clientSLAlgoID,
		oldSLID:         oldSLID,
		oldClientSLID:   oldClientSLID,
		generation:      gen,
		targetTier:      targetTier,
		maxAttempts:     3,
		markFailedOnErr: true,
		contextLabel:    "liq_guard",
		onDone: func() {
			b.Mu.Lock()
			delete(b.AlgoUpdateInFlight, symbol)
			b.Mu.Unlock()
		},
	})
	return true
}

// ProcessPendingStrategyExits retries any durable structural strategy exit (such as H8_DONCH10_EXIT,
// H8_EMA50_EXIT, or -2021 trailing market close) after transient timeouts or partial fills until flat.
func (b *BinanceLiveBroker) ProcessPendingStrategyExits(now time.Time) {
	if b == nil || b.EmergencyMarketCloseFn == nil {
		return
	}
	if now.IsZero() {
		now = time.Now().UTC()
	}

	b.Mu.Lock()
	var candidates []string
	for sym, pend := range b.ops.pendingStrategyExits {
		qty, match := b.pendingExitMatchesPositionLocked(sym, pend)
		if !match || !qty.GreaterThan(decimal.Zero) {
			delete(b.ops.pendingStrategyExits, sym)
			b.notifyPositionSavedLocked(sym)
			continue
		}
		backoffUntil := b.ops.emergencyFailBackoff[sym]
		if b.ClosingInFlight[sym] ||
			(!b.LastClosingAttempt[sym].IsZero() && now.Sub(b.LastClosingAttempt[sym]) < 10*time.Second) ||
			(!backoffUntil.IsZero() && now.Before(backoffUntil)) {
			continue
		}
		candidates = append(candidates, sym)
	}
	b.Mu.Unlock()

	if len(candidates) == 0 {
		return
	}
	if b.FetchAccountFn != nil {
		rCtx, rCancel := context.WithTimeout(context.Background(), 3*time.Second)
		refreshErr := b.RefreshAccount(rCtx)
		rCancel()
		if refreshErr != nil {
			slog.Warn("live: delaying pending strategy exit retry after RefreshAccount failure",
				"symbols", candidates, "err", refreshErr)
			return
		}
	}

	b.Mu.Lock()
	defer b.Mu.Unlock()
	for _, sym := range candidates {
		pend := b.ops.pendingStrategyExits[sym]
		if pend == nil {
			continue
		}
		qty, match := b.pendingExitMatchesPositionLocked(sym, pend)
		if !match || !qty.GreaterThan(decimal.Zero) {
			delete(b.ops.pendingStrategyExits, sym)
			b.notifyPositionSavedLocked(sym)
			continue
		}
		backoffUntil := b.ops.emergencyFailBackoff[sym]
		if b.ClosingInFlight[sym] ||
			(!b.LastClosingAttempt[sym].IsZero() && now.Sub(b.LastClosingAttempt[sym]) < 10*time.Second) ||
			(!backoffUntil.IsZero() && now.Before(backoffUntil)) {
			continue
		}
		b.dispatchEmergencyCloseLocked(sym, pend.side, qty, pend.reason, pend.reason, now)
	}
}

// ClosePositionByStrategy latches and dispatches a durable asynchronous market close for an open live position owned by strategyID.
func (b *BinanceLiveBroker) ClosePositionByStrategy(symbol, strategyID, reason string, _ decimal.Decimal, now time.Time) bool {
	if b == nil || symbol == "" || strings.TrimSpace(strategyID) == "" || strings.TrimSpace(reason) == "" {
		return false
	}
	if now.IsZero() {
		now = time.Now().UTC()
	}
	b.Mu.Lock()
	qty := b.ActivePositions[symbol]
	side, hasSide := b.PositionSides[symbol]
	curStrat := b.PositionStrategyIDs[symbol]
	if !qty.GreaterThan(decimal.Zero) || !hasSide || side == "" || b.EmergencyMarketCloseFn == nil ||
		!strings.EqualFold(normalizeBrokerStrategyID(curStrat), strings.TrimSpace(strategyID)) {
		b.Mu.Unlock()
		return false
	}
	b.latchPendingStrategyExitLocked(symbol, curStrat, reason, side, now)
	_ = b.dispatchEmergencyCloseLocked(symbol, side, qty, reason, reason, now)
	b.Mu.Unlock()
	return true
}

// UpdateStrategyTrailingSL monotonically tightens a live position's protective STOP_MARKET order when owned by strategyID.
func (b *BinanceLiveBroker) UpdateStrategyTrailingSL(symbol, strategyID string, candSL, currentPrice decimal.Decimal) bool {
	if b == nil || symbol == "" || strings.TrimSpace(strategyID) == "" || candSL.LessThanOrEqual(decimal.Zero) {
		return false
	}
	b.Mu.Lock()
	qty := b.ActivePositions[symbol]
	prot := b.Protections[symbol]
	side := b.PositionSides[symbol]
	curStrat := b.PositionStrategyIDs[symbol]
	if !qty.GreaterThan(decimal.Zero) || prot == nil ||
		b.ClosingInFlight[symbol] || b.AlgoUpdateInFlight[symbol] ||
		b.ops.pendingStrategyExits[symbol] != nil ||
		prot.SLStatus != model.ProtectionAcked || prot.SLOrderID == 0 || prot.ProtectedQty.LessThan(qty) ||
		b.PlaceAlgoOrderFn == nil || !strings.EqualFold(normalizeBrokerStrategyID(curStrat), strings.TrimSpace(strategyID)) {
		b.Mu.Unlock()
		return false
	}
	exitSide := model.OppositeSide(side)
	if exitSide == "" {
		b.Mu.Unlock()
		return false
	}
	var tickSize decimal.Decimal
	if b.GetExchangeFilterFn != nil {
		if ef, okF := b.GetExchangeFilterFn(symbol); okF {
			tickSize = ef.TickSize
		}
	}
	qSL, okCheck := quantizeAndCheckMonotonicSL(side, prot.SLPrice, candSL, currentPrice, b.LastMarkPrices[symbol], tickSize)
	if !okCheck {
		b.Mu.Unlock()
		return false
	}
	prot.PlanGeneration++
	gen := prot.PlanGeneration
	oldSLID := prot.SLOrderID
	oldClientSLID := prot.SLClientAlgoID
	targetTier := b.ProtectionTiers[symbol]
	if isSLAtOrBeyondBreakEven(side, b.PositionEntryPrices[symbol], qSL) && targetTier < 3 {
		targetTier = 3
	}
	if b.AlgoUpdateInFlight == nil {
		b.AlgoUpdateInFlight = make(map[string]bool)
	}
	b.AlgoUpdateInFlight[symbol] = true
	clientSLAlgoID := model.FormatClientID("ALGO_SL", symbol, time.Now().UTC())
	normStrat := normalizeBrokerStrategyID(curStrat)
	attemptAt := time.Now().UTC()
	b.Mu.Unlock()

	b.replaceStopLossAsync(slReplaceRequest{
		symbol:                  symbol,
		strategyID:              normStrat,
		exitSide:                exitSide,
		targetQty:               qty,
		targetSL:                qSL,
		clientSLAlgoID:          clientSLAlgoID,
		oldSLID:                 oldSLID,
		oldClientSLID:           oldClientSLID,
		generation:              gen,
		targetTier:              targetTier,
		maxAttempts:             3,
		markFailedOnErr:         false,
		closeOnImmediateTrigger: true,
		contextLabel:            "slv6_trail",
		attemptTime:             attemptAt,
		onDone: func() {
			b.Mu.Lock()
			delete(b.AlgoUpdateInFlight, symbol)
			b.Mu.Unlock()
		},
	})
	return true
}
