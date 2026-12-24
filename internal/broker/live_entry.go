package broker

import (
	"context"
	"fmt"
	"github.com/shopspring/decimal"
	"log/slog"
	"strings"
	"time"
	"trml/internal/model"
)

// AdoptPendingEntryRecord mengadopsi order entry pending dari bursa saat rekonsiliasi startup
func (b *BinanceLiveBroker) AdoptPendingEntryRecord(rec *model.LiveOrderRecord) {
	if rec == nil || rec.Symbol == "" {
		return
	}
	b.Mu.Lock()
	defer b.Mu.Unlock()

	rec.IsEntry = true
	b.OrdersByClient[rec.ClientOrderID] = rec
	b.PositionClientOrderIDs[rec.Symbol] = rec.ClientOrderID
	if rec.ExchangeOrderID != 0 {
		b.OrdersByExchangeID[rec.ExchangeOrderID] = rec
	}
	slog.Info("live: adopted pending entry order from exchange",
		"symbol", rec.Symbol, "clientOrderID", rec.ClientOrderID, "exchangeOrderID", rec.ExchangeOrderID, "side", rec.Side, "qty", rec.TargetQty)
}

func (b *BinanceLiveBroker) checkEntryBreakerLocked() error {
	if b.RiskStateRecoveryFailed {
		if b.RiskStateRecoveryReason != "" {
			return fmt.Errorf("risk state recovery failed (entries halted fail-closed): %s", b.RiskStateRecoveryReason)
		}
		return fmt.Errorf("risk state recovery failed (entries halted fail-closed)")
	}
	if b.CircuitBreakerTripped || b.isDailyDrawdownBreachedLocked() {
		return fmt.Errorf("daily circuit breaker tripped")
	}
	if b.WeeklyBreakerTripped || b.isWeeklyDrawdownBreachedLocked() {
		return fmt.Errorf("weekly circuit breaker tripped")
	}
	if b.PeakBreakerTripped || b.isPeakDrawdownBreachedLocked() {
		return fmt.Errorf("peak drawdown kill-switch latched")
	}
	return nil
}

// ReserveEntryIntent melakukan reservasi slot atomik in-memory tanpa I/O jaringan (Fase 1 Solusi P0-1)
func (b *BinanceLiveBroker) ReserveEntryIntent(intent model.OrderIntent) (bool, error) {
	b.Mu.Lock()
	defer b.Mu.Unlock()

	if err := b.checkEntryBreakerLocked(); err != nil {
		return false, err
	}

	if b.LastAccountUpdateTime.IsZero() || time.Since(b.LastAccountUpdateTime) > b.Cfg.MaxAccountStaleness {
		return false, fmt.Errorf("account data is stale (> %v)", b.Cfg.MaxAccountStaleness)
	}

	if _, exists := b.OrdersByClient[intent.ClientOrderID]; exists {
		return false, fmt.Errorf("order %s already exists", intent.ClientOrderID)
	}
	if b.ops.ignoredOrphanSymbols[intent.Symbol] {
		return false, fmt.Errorf("symbol %s is marked as ignored unmanaged orphan", intent.Symbol)
	}
	if posQty, hasPos := b.ActivePositions[intent.Symbol]; hasPos && posQty.GreaterThan(decimal.Zero) {
		return false, fmt.Errorf("position already exists for symbol %s", intent.Symbol)
	}
	if prot := b.Protections[intent.Symbol]; prot != nil {
		return false, fmt.Errorf("position close still pending reconciliation for symbol %s", intent.Symbol)
	}
	if b.hasPendingEntryOrderLocked(intent.Symbol) {
		return false, fmt.Errorf("pending entry order already exists for %s", intent.Symbol)
	}
	if len(b.activeSymbolsLocked()) >= b.Cfg.MaxSlots {
		return false, fmt.Errorf("max slots (%d) reached", b.Cfg.MaxSlots)
	}

	b.clearSymbolTransientMetadataLocked(intent.Symbol)

	b.OrdersByClient[intent.ClientOrderID] = &model.LiveOrderRecord{
		ClientOrderID:       intent.ClientOrderID,
		Symbol:              intent.Symbol,
		Side:                intent.Side,
		StrategyID:          normalizeBrokerStrategyID(intent.StrategyID),
		EntryOrderType:      effectiveEntryOrderType(intent.EntryOrderType, b.Cfg.EntryOrderType),
		IsEntry:             true,
		IsAlgo:              false,
		Status:              model.StatusPendingNew,
		TargetQty:           intent.Qty,
		CumulativeFilledQty: decimal.Zero,
		LimitPrice:          intent.LimitPrice,
		LimitTTL:            intent.LimitTTL,
		SLPrice:             intent.SLPrice,
		InitialSLPrice:      intent.SLPrice,
		TPPrice:             intent.TPPrice,
		TP1Price:            intent.TP1Price,
		ATRAtEntry:          intent.ATRAtEntry,
		SignalAuditID:       intent.SignalAuditID,
		CreatedAt:           time.Now().UTC(),
	}
	lev := b.Cfg.AccountLeverage
	if lev <= 0 {
		lev = 8.0
	}
	if intent.LimitPrice.GreaterThan(decimal.Zero) && intent.Qty.GreaterThan(decimal.Zero) {
		if b.ReservedEntryMargins == nil {
			b.ReservedEntryMargins = make(map[string]decimal.Decimal)
		}
		b.ReservedEntryMargins[intent.ClientOrderID] = intent.LimitPrice.Mul(intent.Qty).Div(decimal.NewFromFloat(lev))
	}
	b.ATRAtEntry[intent.Symbol] = intent.ATRAtEntry
	b.InitialSLPrices[intent.Symbol] = intent.SLPrice
	b.TP1Prices[intent.Symbol] = intent.TP1Price
	b.IsTP1Hits[intent.Symbol] = false
	b.PositionClientOrderIDs[intent.Symbol] = intent.ClientOrderID
	b.PositionStrategyIDs[intent.Symbol] = normalizeBrokerStrategyID(intent.StrategyID)
	if b.PositionEntryOrderTypes == nil {
		b.PositionEntryOrderTypes = make(map[string]string)
	}
	b.PositionEntryOrderTypes[intent.Symbol] = effectiveEntryOrderType(intent.EntryOrderType, b.Cfg.EntryOrderType)
	return true, nil
}

// PreparePreSubmitIntent memvalidasi dan melakukan pre-repeg GTX cepat di memory menggunakan BBO lokal sebelum reservasi slot.
func (b *BinanceLiveBroker) PreparePreSubmitIntent(intent model.OrderIntent) (model.OrderIntent, error) {
	effOrderType := effectiveEntryOrderType(intent.EntryOrderType, b.Cfg.EntryOrderType)
	isLimit := !strings.EqualFold(effOrderType, "MARKET")
	if !isLimit || b.GetBestQuoteFn == nil {
		return intent, nil
	}
	maxRepegs, maxDrift := resolveEntryRepegSettings(b.Cfg.MaxEntryRepegAttempts, b.Cfg.MaxEntryRepegDriftPct)
	if bid, ask, ok := b.GetBestQuoteFn(intent.Symbol); ok && bid > 0 && ask > 0 {
		if wouldCrossMakerBook(intent.Side, intent.LimitPrice, bid, ask) {
			if maxRepegs <= 0 {
				return intent, fmt.Errorf("live: limit entry crossed spread before submit (bid=%v ask=%v limit=%s)", bid, ask, intent.LimitPrice)
			}
			var ef model.ExchangeFilter
			if b.GetExchangeFilterFn != nil {
				ef, _ = b.GetExchangeFilterFn(intent.Symbol)
			}
			updated, okRepeg, reason := repegLimitEntryIntent(intent, intent.LimitPrice, bid, ask, ef, maxDrift)
			if !okRepeg {
				return intent, fmt.Errorf("live: pre-submit GTX repeg rejected (%s)", reason)
			}
			slog.Info("live: entry order PRE-REPEGGED at submit (prevented GTX cross)",
				"symbol", intent.Symbol, "clientOrderID", intent.ClientOrderID,
				"oldLimit", intent.LimitPrice, "newLimit", updated.LimitPrice, "bid", bid, "ask", ask)
			return updated, nil
		}
	}
	return intent, nil
}

// SubmitReservedEntry mengeksekusi penempatan order ke bursa untuk intent yang telah direservasi secara atomik.
func (b *BinanceLiveBroker) SubmitReservedEntry(intent model.OrderIntent) (bool, error) {
	return b.submitReservedEntryWithParams(intent, intent.LimitPrice, 0)
}

// SubmitReservedEntryWithParams mengeksekusi penempatan order ke bursa untuk intent yang telah direservasi
// dengan meneruskan origLimit dan startAttempt dari hasil PreparePreSubmitIntent agar batas repeg dan drift akurat.
func (b *BinanceLiveBroker) SubmitReservedEntryWithParams(intent model.OrderIntent, origLimit decimal.Decimal, startAttempt int) (bool, error) {
	return b.submitReservedEntryWithParams(intent, origLimit, startAttempt)
}

// SubmitLimitEntry mengimplementasikan Two-Phase Commit: Reservasi Atomik -> I/O Bursa -> Update/Reconcile (Solusi P0-1)
func (b *BinanceLiveBroker) SubmitLimitEntry(intent model.OrderIntent) (bool, error) {
	// Fallback On-Demand Refresh: jika data akun belum terisi atau mendekati batas staleness,
	// refresh langsung via REST API sebelum reservasi (Solusi P0-2).
	if b.FetchAccountFn != nil {
		b.Mu.Lock()
		isStale := b.LastAccountUpdateTime.IsZero() || time.Since(b.LastAccountUpdateTime) > (b.Cfg.MaxAccountStaleness/2)
		b.Mu.Unlock()
		if isStale {
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			_ = b.RefreshAccount(ctx)
			cancel()
		}
	}

	origLimit := intent.LimitPrice
	startAttempt := 0
	prepared, prepErr := b.PreparePreSubmitIntent(intent)
	if prepErr != nil {
		return false, prepErr
	}
	if !prepared.LimitPrice.Equal(intent.LimitPrice) {
		startAttempt = 1
	}
	intent = prepared

	reserved, err := b.ReserveEntryIntent(intent)
	if !reserved {
		return false, err
	}
	return b.submitReservedEntryWithParams(intent, origLimit, startAttempt)
}

func (b *BinanceLiveBroker) submitReservedEntryWithParams(intent model.OrderIntent, origLimit decimal.Decimal, startAttempt int) (bool, error) {
	effOrderType := effectiveEntryOrderType(intent.EntryOrderType, b.Cfg.EntryOrderType)
	isLimit := !strings.EqualFold(effOrderType, "MARKET")
	maxRepegs, maxDrift := resolveEntryRepegSettings(b.Cfg.MaxEntryRepegAttempts, b.Cfg.MaxEntryRepegDriftPct)
	if origLimit.LessThanOrEqual(decimal.Zero) {
		origLimit = intent.LimitPrice
	}

	placeFn := b.PlaceEntryFn
	if !isLimit {
		if b.PlaceMarketEntryWithResultFn != nil {
			placeFn = nil
		} else if b.PlaceMarketEntryFn != nil {
			placeFn = b.PlaceMarketEntryFn
		} else if strings.EqualFold(b.Cfg.EntryOrderType, "MARKET") && b.PlaceEntryFn != nil {
			placeFn = b.PlaceEntryFn
		} else {
			b.Mu.Lock()
			b.rollbackReservedEntryLocked(intent.Symbol, intent.ClientOrderID)
			b.Mu.Unlock()
			return false, fmt.Errorf("PlaceMarketEntryFn adapter is not configured for MARKET intent")
		}
	}
	if isLimit && placeFn == nil {
		b.Mu.Lock()
		b.rollbackReservedEntryLocked(intent.Symbol, intent.ClientOrderID)
		b.Mu.Unlock()
		return false, fmt.Errorf("PlaceEntryFn adapter is not configured")
	}

	currIntent := intent
	var exchangeOrderID int64
	var marketAvgPrice decimal.Decimal
	var marketExecQty decimal.Decimal
	var marketStatus model.OrderLifecycleStatus
	var err error

	// Capture causal reference price right before order dispatch for passive slippage telemetry.
	var refPrice decimal.Decimal
	var refSource string
	if isLimit {
		refPrice = currIntent.LimitPrice
		refSource = "LIMIT_PRICE"
	} else {
		if b.GetBestQuoteFn != nil {
			if bid, ask, ok := b.GetBestQuoteFn(currIntent.Symbol); ok && bid > 0 && ask > 0 {
				refPrice = decimal.NewFromFloat((bid + ask) / 2.0)
				refSource = "MID_BBO"
			}
		}
		if refPrice.LessThanOrEqual(decimal.Zero) {
			b.Mu.Lock()
			if mark := b.LastMarkPrices[currIntent.Symbol]; mark.GreaterThan(decimal.Zero) {
				refPrice = mark
				refSource = "MARK"
			}
			b.Mu.Unlock()
		}
		if refPrice.LessThanOrEqual(decimal.Zero) && currIntent.LimitPrice.GreaterThan(decimal.Zero) {
			refPrice = currIntent.LimitPrice
			refSource = "SIGNAL_CLOSE"
		}
	}
	if refPrice.GreaterThan(decimal.Zero) {
		b.Mu.Lock()
		if rec, exists := b.OrdersByClient[currIntent.ClientOrderID]; exists && rec != nil {
			rec.RefPrice = refPrice
			rec.RefSource = refSource
		}
		b.Mu.Unlock()
	}

	for attempt := startAttempt; attempt <= maxRepegs; attempt++ {
		if b.shuttingDown.Load() {
			b.Mu.Lock()
			b.rollbackReservedEntryLocked(currIntent.Symbol, currIntent.ClientOrderID)
			b.Mu.Unlock()
			return false, fmt.Errorf("live: broker shutting down; entry %s aborted before dispatch", currIntent.ClientOrderID)
		}
		b.Mu.Lock()
		if breakerErr := b.checkEntryBreakerLocked(); breakerErr != nil {
			b.rollbackReservedEntryLocked(currIntent.Symbol, currIntent.ClientOrderID)
			b.Mu.Unlock()
			return false, fmt.Errorf("live: entry %s aborted before dispatch: %w", currIntent.ClientOrderID, breakerErr)
		}
		b.Mu.Unlock()

		if b.OnEntryIntentPersistSyncFn != nil {
			if pErr := b.OnEntryIntentPersistSyncFn(currIntent); pErr != nil {
				b.Mu.Lock()
				b.rollbackReservedEntryLocked(currIntent.Symbol, currIntent.ClientOrderID)
				b.Mu.Unlock()
				return false, fmt.Errorf("live: entry %s aborted because durable intent persist failed: %w", currIntent.ClientOrderID, pErr)
			}
		}

		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		if !isLimit && b.PlaceMarketEntryWithResultFn != nil {
			exchangeOrderID, marketAvgPrice, marketExecQty, marketStatus, err = b.PlaceMarketEntryWithResultFn(ctx, currIntent)
		} else {
			exchangeOrderID, err = placeFn(ctx, currIntent)
		}
		cancel()
		if err == nil {
			break
		}
		if !isLimit || !isGTXPostOnlyError(err) || attempt >= maxRepegs || b.GetBestQuoteFn == nil {
			break
		}

		bid, ask, ok := b.GetBestQuoteFn(currIntent.Symbol)
		if !ok || bid <= 0 || ask <= 0 {
			break
		}
		var ef model.ExchangeFilter
		if b.GetExchangeFilterFn != nil {
			ef, _ = b.GetExchangeFilterFn(currIntent.Symbol)
		}
		updated, okRepeg, reason := repegLimitEntryIntent(currIntent, origLimit, bid, ask, ef, maxDrift)
		if !okRepeg {
			slog.Warn("live: entry order GTX repeg aborted",
				"symbol", currIntent.Symbol, "clientOrderID", currIntent.ClientOrderID,
				"attempt", attempt+1, "reason", reason)
			break
		}
		// Jika target price kebetulan sama persis dengan yang baru saja ditolak -5022, dorong 1 tick keluar
		if updated.LimitPrice.Equal(currIntent.LimitPrice) && ef.TickSize.GreaterThan(decimal.Zero) {
			var nudgedBid, nudgedAsk float64
			if currIntent.Side == model.SideShort {
				nudgedBid = updated.LimitPrice.InexactFloat64()
				nudgedAsk, _ = updated.LimitPrice.Add(ef.TickSize).Float64()
			} else {
				nudgedAsk = updated.LimitPrice.InexactFloat64()
				nudgedBid, _ = updated.LimitPrice.Sub(ef.TickSize).Float64()
			}
			if altUpdated, okAlt, _ := repegLimitEntryIntent(currIntent, origLimit, nudgedBid, nudgedAsk, ef, maxDrift); okAlt {
				updated = altUpdated
			} else {
				break
			}
		}

		oldClientID := currIntent.ClientOrderID
		updated.ClientOrderID = model.FormatClientID("live_repeg", currIntent.Symbol, time.Now().UTC())

		lev := b.Cfg.AccountLeverage
		if lev <= 0 {
			lev = 8.0
		}

		b.Mu.Lock()
		if rec, exists := b.OrdersByClient[oldClientID]; exists {
			delete(b.OrdersByClient, oldClientID)
			rec.ClientOrderID = updated.ClientOrderID
			rec.LimitPrice = updated.LimitPrice
			rec.RefPrice = updated.LimitPrice
			rec.RefSource = "LIMIT_PRICE"
			rec.SLPrice = updated.SLPrice
			rec.InitialSLPrice = updated.SLPrice
			rec.TPPrice = updated.TPPrice
			rec.TP1Price = updated.TP1Price
			b.OrdersByClient[updated.ClientOrderID] = rec
			b.InitialSLPrices[updated.Symbol] = updated.SLPrice
			b.TP1Prices[updated.Symbol] = updated.TP1Price
			b.PositionClientOrderIDs[updated.Symbol] = updated.ClientOrderID
		}
		if b.ReservedEntryMargins != nil {
			delete(b.ReservedEntryMargins, oldClientID)
			if updated.LimitPrice.GreaterThan(decimal.Zero) && updated.Qty.GreaterThan(decimal.Zero) {
				b.ReservedEntryMargins[updated.ClientOrderID] = updated.LimitPrice.Mul(updated.Qty).Div(decimal.NewFromFloat(lev))
			}
		}
		b.Mu.Unlock()

		if b.OnEntryIntentDeleteFn != nil && oldClientID != "" && oldClientID != updated.ClientOrderID {
			delFn := b.OnEntryIntentDeleteFn
			oldCID := oldClientID
			b.goAsync(func() { delFn(oldCID) })
		}
		slog.Info("live: entry order RE-PEGGED after GTX reject",
			"symbol", updated.Symbol, "oldClientOrderID", oldClientID, "newClientOrderID", updated.ClientOrderID,
			"oldLimit", currIntent.LimitPrice, "newLimit", updated.LimitPrice, "attempt", attempt+1)
		currIntent = updated
	}

	if err != nil {
		// Pencegahan Duplikasi: Jika penempatan error/timeout, periksa apakah bursa sebenarnya sudah menerima order
		var queryErr error
		if b.QueryOrderFn != nil {
			ctxQ, cancelQ := context.WithTimeout(context.Background(), 5*time.Second)
			ordRec, qErr := b.QueryOrderFn(ctxQ, currIntent.Symbol, currIntent.ClientOrderID)
			cancelQ()
			queryErr = qErr
			if qErr == nil && ordRec != nil && ordRec.ExchangeOrderID != 0 {
				isTerminalZero := ordRec.CumulativeFilledQty.LessThanOrEqual(decimal.Zero) &&
					(ordRec.Status == model.StatusCanceled || ordRec.Status == model.StatusExpired || ordRec.Status == model.StatusRejected)
				if !isTerminalZero {
					slog.Warn("entry placement returned error but order confirmed alive on Binance; retaining reservation",
						"symbol", currIntent.Symbol, "clientOrderID", currIntent.ClientOrderID, "exchangeOrderID", ordRec.ExchangeOrderID, "status", ordRec.Status)
					b.Mu.Lock()
					if b.recentlyClosedClientIDLocked(currIntent.ClientOrderID, time.Now().UTC()) {
						b.Mu.Unlock()
						return true, nil
					}
					if rec, exists := b.OrdersByClient[currIntent.ClientOrderID]; exists {
						rec.Status = ordRec.Status
						rec.ExchangeOrderID = ordRec.ExchangeOrderID
						b.OrdersByExchangeID[ordRec.ExchangeOrderID] = rec
						if ordRec.Status == model.StatusNew || ordRec.Status == model.StatusPendingNew || ordRec.Status == model.StatusPartiallyFilled {
							lev := b.Cfg.AccountLeverage
							if lev <= 0 {
								lev = 8.0
							}
							if currIntent.LimitPrice.GreaterThan(decimal.Zero) && currIntent.Qty.GreaterThan(decimal.Zero) {
								if b.ReservedEntryMargins == nil {
									b.ReservedEntryMargins = make(map[string]decimal.Decimal)
								}
								b.ReservedEntryMargins[currIntent.ClientOrderID] = currIntent.LimitPrice.Mul(currIntent.Qty).Div(decimal.NewFromFloat(lev))
							}
						} else {
							delete(b.ReservedEntryMargins, currIntent.ClientOrderID)
						}
					}
					b.Mu.Unlock()
					if ordRec.CumulativeFilledQty.GreaterThan(decimal.Zero) {
						b.HandleUserDataOrderUpdate(
							currIntent.ClientOrderID,
							ordRec.ExchangeOrderID,
							currIntent.Symbol,
							ordRec.Status,
							ordRec.CumulativeFilledQty,
							ordRec.AvgPrice,
							decimal.Zero,
						)
					}
					return true, nil
				}
			}
		}

		// Jika placement maupun verifikasi query mengalami error ambigu (bukan penolakan bisnis 4xx atau, untuk LIMIT, konfirmasi -2013),
		// pertahankan OrdersByClient & metadata SL/TP agar WS fill atau CheckPendingEntryTimeouts tidak kehilangan proteksi.
		// Untuk MARKET, Binance dapat mengembalikan -2013 sesaat ketika order sedang propagasi.
		if b.QueryOrderFn != nil && queryErr != nil && !isDefinitivePlacementReject(err) && (!isDefinitiveOrderNotFound(queryErr) || !isLimit) {
			slog.Warn("live: entry placement and verification both failed ambiguously; preserving local order metadata for reconciliation",
				"symbol", currIntent.Symbol, "clientOrderID", currIntent.ClientOrderID, "orderType", effOrderType, "placeErr", err, "queryErr", queryErr)
			return false, fmt.Errorf("entry placement ambiguous (verify error: %v): %w", queryErr, err)
		}

		b.Mu.Lock()
		b.rollbackReservedEntryLocked(currIntent.Symbol, currIntent.ClientOrderID)
		b.Mu.Unlock()
		if b.OnEntryIntentDeleteFn != nil {
			delFn := b.OnEntryIntentDeleteFn
			cid := currIntent.ClientOrderID
			b.goAsync(func() { delFn(cid) })
		}
		rejAt := currIntent.CreatedAt
		if rejAt.IsZero() {
			rejAt = time.Now().UTC()
		}
		b.emitOrderLifecycle(model.ExecutionOrderLifecycle{
			ClientOrderID:  currIntent.ClientOrderID,
			Mode:           "LIVE",
			Symbol:         currIntent.Symbol,
			Side:           string(currIntent.Side),
			StrategyID:     normalizeBrokerStrategyID(currIntent.StrategyID),
			OrderType:      effOrderType,
			SignalPrice:    origLimit,
			LimitPrice:     currIntent.LimitPrice,
			SLPrice:        currIntent.SLPrice,
			TargetQty:      currIntent.Qty,
			Status:         "REJECTED",
			TerminalReason: err.Error(),
			SignalAuditID:  currIntent.SignalAuditID,
			SubmittedAt:    rejAt,
			TerminalAt:     time.Now().UTC(),
		})
		return false, fmt.Errorf("entry placement rejected/failed: %w", err)
	}

	var submitLife *model.ExecutionOrderLifecycle
	b.Mu.Lock()
	if rec, exists := b.OrdersByClient[currIntent.ClientOrderID]; exists {
		if rec.Status == model.StatusPendingNew {
			rec.Status = model.StatusNew
		}
		rec.ExchangeOrderID = exchangeOrderID
		b.OrdersByExchangeID[exchangeOrderID] = rec
		if rec.Status == model.StatusPendingNew || rec.Status == model.StatusNew || rec.Status == model.StatusPartiallyFilled {
			lev := b.Cfg.AccountLeverage
			if lev <= 0 {
				lev = 8.0
			}
			if currIntent.LimitPrice.GreaterThan(decimal.Zero) && currIntent.Qty.GreaterThan(decimal.Zero) {
				if b.ReservedEntryMargins == nil {
					b.ReservedEntryMargins = make(map[string]decimal.Decimal)
				}
				b.ReservedEntryMargins[currIntent.ClientOrderID] = currIntent.LimitPrice.Mul(currIntent.Qty).Div(decimal.NewFromFloat(lev))
			}
		} else {
			delete(b.ReservedEntryMargins, currIntent.ClientOrderID)
		}
		if isLimit || marketExecQty.LessThanOrEqual(decimal.Zero) {
			lRec := b.buildEntryLifecycleFromRecord(rec, "SUBMITTED", "", time.Now().UTC())
			lRec.SignalPrice = origLimit
			lRec.SignalAuditID = currIntent.SignalAuditID
			submitLife = &lRec
		}
	} else {
		delete(b.ReservedEntryMargins, currIntent.ClientOrderID)
	}
	b.Mu.Unlock()
	if submitLife != nil {
		b.emitOrderLifecycle(*submitLife)
	}

	// Untuk MARKET entry, jika balasan POST RESULT tidak memuat avgPrice atau executedQty (mis. perubahan respons Binance),
	// tanyakan status order langsung agar SL & entryPrice terpasang sinkron tanpa menunggu WS.
	if !isLimit && exchangeOrderID != 0 && (marketExecQty.LessThanOrEqual(decimal.Zero) || marketAvgPrice.LessThanOrEqual(decimal.Zero)) && b.QueryOrderFn != nil {
		for qAttempt := 1; qAttempt <= 3; qAttempt++ {
			if qAttempt == 2 {
				time.Sleep(100 * time.Millisecond)
			} else if qAttempt == 3 {
				time.Sleep(250 * time.Millisecond)
			}
			ctxQ, cancelQ := context.WithTimeout(context.Background(), 5*time.Second)
			qRec, qErr := b.QueryOrderFn(ctxQ, currIntent.Symbol, currIntent.ClientOrderID)
			cancelQ()
			if qErr != nil || qRec == nil {
				continue
			}
			if qRec.CumulativeFilledQty.GreaterThan(decimal.Zero) {
				marketExecQty = qRec.CumulativeFilledQty
			}
			if qRec.AvgPrice.GreaterThan(decimal.Zero) {
				marketAvgPrice = qRec.AvgPrice
			}
			if qRec.Status != "" {
				marketStatus = qRec.Status
			}
			isTermZero := marketExecQty.LessThanOrEqual(decimal.Zero) &&
				(qRec.Status == model.StatusCanceled || qRec.Status == model.StatusExpired || qRec.Status == model.StatusRejected)
			if (marketExecQty.GreaterThan(decimal.Zero) && marketAvgPrice.GreaterThan(decimal.Zero)) || isTermZero {
				break
			}
		}
	}

	// Untuk MARKET entry dengan respons RESULT langsung dari Binance, proses fill & pasang SL/TP
	// secara sinkron tanpa menunggu User Data WS agar posisi tidak pernah terbuka tanpa proteksi.
	if !isLimit && marketExecQty.GreaterThan(decimal.Zero) {
		fillStatus := marketStatus
		if fillStatus == "" {
			fillStatus = model.StatusFilled
		}
		b.HandleUserDataOrderUpdate(
			currIntent.ClientOrderID,
			exchangeOrderID,
			currIntent.Symbol,
			fillStatus,
			marketExecQty,
			marketAvgPrice,
			decimal.Zero,
		)
	}

	return true, nil
}

func isDefinitiveOrderNotFound(err error) bool {
	if err == nil {
		return false
	}
	msg := err.Error()
	for _, tok := range []string{"-2013", "Order does not exist", "Unknown order"} {
		if strings.Contains(msg, tok) {
			return true
		}
	}
	return false
}

func isDefinitivePlacementReject(err error) bool {
	if err == nil {
		return false
	}
	msg := err.Error()
	for _, tok := range []string{
		"-2010", "-2019", "-5022",
		"-1013", "-1111", "-4003", "-4005", "-4014", "-4131",
		"Post Only",
	} {
		if strings.Contains(msg, tok) {
			return true
		}
	}
	return false
}

func (b *BinanceLiveBroker) collectAndDetachPendingEntriesLocked(symbol string) []model.LiveOrderRecord {
	var entries []model.LiveOrderRecord
	for cID, ord := range b.OrdersByClient {
		if ord != nil && ord.Symbol == symbol && ord.IsEntry &&
			(ord.Status == model.StatusNew || ord.Status == model.StatusPendingNew || ord.Status == model.StatusPartiallyFilled) {
			entries = append(entries, *ord)
			delete(b.OrdersByClient, cID)
			delete(b.ReservedEntryMargins, cID)
			if ord.ExchangeOrderID != 0 {
				delete(b.OrdersByExchangeID, ord.ExchangeOrderID)
			}
		}
	}
	if len(entries) > 0 {
		if curPos := b.ActivePositions[symbol]; curPos.GreaterThan(decimal.Zero) {
			actualTotalEntry := curPos.Add(b.TP1FilledQtys[symbol]).Add(b.TP1CommittedQtys[symbol])
			if actualTotalEntry.GreaterThan(decimal.Zero) {
				b.InitialQtys[symbol] = actualTotalEntry
			}
		}
	}
	return entries
}

func (b *BinanceLiveBroker) cancelEntryOrdersAsync(entries []model.LiveOrderRecord) {
	if len(entries) == 0 || b.CancelOrderFn == nil {
		return
	}
	b.goAsync(func() {
		for _, ord := range entries {
			ctxE, cancelE := context.WithTimeout(context.Background(), 5*time.Second)
			_ = b.CancelOrderFn(ctxE, ord.Symbol, ord.ExchangeOrderID, ord.ClientOrderID)
			cancelE()
		}
	})
}

const ambiguousMarketEntryTimeout = 15 * time.Second

func (b *BinanceLiveBroker) CheckPendingEntryTimeouts(now time.Time) {
	var expiredOrders []model.LiveOrderRecord

	b.Mu.Lock()
	for _, ord := range b.OrdersByClient {
		if ord != nil && ord.IsEntry && (ord.Status == model.StatusNew || ord.Status == model.StatusPendingNew || ord.Status == model.StatusPartiallyFilled) {
			ttl := resolveOrderLimitTimeout(ord.LimitTTL, b.Cfg.LimitOrderTimeout)
			isAmbiguousMarket := strings.EqualFold(strings.TrimSpace(ord.EntryOrderType), "MARKET") && ord.Status == model.StatusPendingNew
			if isAmbiguousMarket && (ttl <= 0 || ttl > ambiguousMarketEntryTimeout) {
				ttl = ambiguousMarketEntryTimeout
			}
			if ttl > 0 && now.Sub(ord.CreatedAt) > ttl {
				expiredOrders = append(expiredOrders, *ord)
			}
		}
	}
	b.Mu.Unlock()

	if len(expiredOrders) == 0 {
		return
	}

	for _, ord := range expiredOrders {
		isAmbiguousMarket := strings.EqualFold(strings.TrimSpace(ord.EntryOrderType), "MARKET") && ord.Status == model.StatusPendingNew
		if isAmbiguousMarket && b.QueryOrderFn != nil {
			qCtx, qCancel := context.WithTimeout(context.Background(), 5*time.Second)
			qRec, qErr := b.QueryOrderFn(qCtx, ord.Symbol, ord.ClientOrderID)
			qCancel()
			if qErr != nil {
				if isDefinitiveOrderNotFound(qErr) {
					b.Mu.Lock()
					if rec, exists := b.OrdersByClient[ord.ClientOrderID]; exists {
						if rec.ExchangeOrderID != 0 {
							delete(b.OrdersByExchangeID, rec.ExchangeOrderID)
						}
						b.rollbackReservedEntryLocked(ord.Symbol, ord.ClientOrderID)
					}
					b.Mu.Unlock()
					if b.OnEntryIntentDeleteFn != nil {
						delFn := b.OnEntryIntentDeleteFn
						cid := ord.ClientOrderID
						b.goAsync(func() { delFn(cid) })
					}
				} else {
					slog.Warn("live: ambiguous MARKET entry verification failed; retaining reservation for retry",
						"symbol", ord.Symbol, "clientOrderID", ord.ClientOrderID, "err", qErr)
				}
				continue
			}
			if qRec != nil {
				if qRec.CumulativeFilledQty.GreaterThan(decimal.Zero) {
					b.reconcileQueriedPendingFill(ord, qRec, now)
					continue
				}
				isTerminalZero := qRec.Status == model.StatusCanceled || qRec.Status == model.StatusExpired || qRec.Status == model.StatusRejected
				if isTerminalZero || qRec.ExchangeOrderID == 0 {
					b.Mu.Lock()
					if rec, exists := b.OrdersByClient[ord.ClientOrderID]; exists {
						if rec.ExchangeOrderID != 0 {
							delete(b.OrdersByExchangeID, rec.ExchangeOrderID)
						}
						b.rollbackReservedEntryLocked(ord.Symbol, ord.ClientOrderID)
					}
					b.Mu.Unlock()
					continue
				}
			}
		}
		if b.CancelOrderFn == nil && b.CancelOrderWithResultFn == nil {
			continue
		}
		var canceledRec *model.LiveOrderRecord
		var err error
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		if b.CancelOrderWithResultFn != nil {
			canceledRec, err = b.CancelOrderWithResultFn(ctx, ord.Symbol, ord.ExchangeOrderID, ord.ClientOrderID)
		} else {
			err = b.CancelOrderFn(ctx, ord.Symbol, ord.ExchangeOrderID, ord.ClientOrderID)
		}
		cancel()

		if err == nil {
			var exchangeFilledQty, exchangeAvgPrice decimal.Decimal
			if canceledRec != nil {
				exchangeFilledQty = canceledRec.CumulativeFilledQty
				exchangeAvgPrice = canceledRec.AvgPrice
			} else if b.QueryOrderFn != nil && ord.CumulativeFilledQty.LessThanOrEqual(decimal.Zero) {
				qCtx, qCancel := context.WithTimeout(context.Background(), 5*time.Second)
				qRec, qErr := b.QueryOrderFn(qCtx, ord.Symbol, ord.ClientOrderID)
				qCancel()
				if qErr == nil && qRec != nil && qRec.CumulativeFilledQty.GreaterThan(decimal.Zero) {
					exchangeFilledQty = qRec.CumulativeFilledQty
					exchangeAvgPrice = qRec.AvgPrice
				}
			}

			var timeoutLife *model.ExecutionOrderLifecycle
			var plan model.ProtectionPlanAction
			var needPlanExec bool
			b.Mu.Lock()
			if rec, exists := b.OrdersByClient[ord.ClientOrderID]; exists {
				effectiveFilled := rec.CumulativeFilledQty
				if exchangeFilledQty.GreaterThan(effectiveFilled) {
					effectiveFilled = exchangeFilledQty
				}
				if effectiveFilled.LessThanOrEqual(decimal.Zero) && b.ActivePositions[ord.Symbol].GreaterThan(decimal.Zero) {
					effectiveFilled = b.ActivePositions[ord.Symbol]
				}

				effectiveAvg := exchangeAvgPrice
				if effectiveAvg.LessThanOrEqual(decimal.Zero) {
					effectiveAvg = rec.AvgPrice
				}
				if effectiveAvg.LessThanOrEqual(decimal.Zero) {
					effectiveAvg = b.PositionEntryPrices[ord.Symbol]
				}
				if effectiveAvg.LessThanOrEqual(decimal.Zero) {
					effectiveAvg = rec.LimitPrice
				}

				if effectiveFilled.LessThanOrEqual(decimal.Zero) {
					lRec := b.buildEntryLifecycleFromRecord(rec, "EXPIRED", "TIMEOUT", now)
					timeoutLife = &lRec
					delete(b.OrdersByExchangeID, rec.ExchangeOrderID)
					b.rollbackReservedEntryLocked(ord.Symbol, ord.ClientOrderID)
					if b.OnEntryIntentDeleteFn != nil {
						delFn := b.OnEntryIntentDeleteFn
						cid := ord.ClientOrderID
						b.goAsync(func() { delFn(cid) })
					}
				} else {
					rec.Status = model.StatusExpired
					rec.CumulativeFilledQty = effectiveFilled
					if effectiveAvg.GreaterThan(decimal.Zero) {
						rec.AvgPrice = effectiveAvg
					}
					lRec := b.buildEntryLifecycleFromRecord(rec, "FILLED", "PARTIAL_TIMEOUT", now)
					timeoutLife = &lRec
					b.InitialQtys[ord.Symbol] = effectiveFilled
					prot := b.Protections[ord.Symbol]
					needArm := prot == nil || prot.SLStatus == model.ProtectionFailed || prot.ProtectedQty.LessThan(effectiveFilled)
					if needArm {
						plan, needPlanExec = b.applyEntryFillLocked(rec, effectiveFilled, effectiveAvg, now)
					}
					delete(b.OrdersByClient, ord.ClientOrderID)
					delete(b.ReservedEntryMargins, ord.ClientOrderID)
					if rec.ExchangeOrderID != 0 {
						delete(b.OrdersByExchangeID, rec.ExchangeOrderID)
					}
				}
			}
			if ord.ExchangeOrderID != 0 {
				delete(b.OrdersByExchangeID, ord.ExchangeOrderID)
			}
			b.Mu.Unlock()
			if timeoutLife != nil {
				b.emitOrderLifecycle(*timeoutLife)
			}
			if needPlanExec {
				slog.Warn("live: timeout cancel discovered missed partial fill; arming SL/TP protections",
					"symbol", ord.Symbol, "clientOrderID", ord.ClientOrderID, "filledQty", plan.TargetQty)
				p := plan
				b.goAsync(func() { b.executeProtectionPlan(p) })
			}
			continue
		}

		if strings.Contains(err.Error(), "Unknown order") || strings.Contains(err.Error(), "-2011") {
			// Jika cancel mengembalikan -2011, verifikasi lewat REST QueryOrder:
			// order masih mungkin NEW/PARTIALLY_FILLED/FILLED (race cancel vs match atau status baru).
			if b.QueryOrderFn != nil {
				qCtx, qCancel := context.WithTimeout(context.Background(), 5*time.Second)
				qRec, qErr := b.QueryOrderFn(qCtx, ord.Symbol, ord.ClientOrderID)
				qCancel()
				if qErr != nil && !isDefinitiveOrderNotFound(qErr) {
					slog.Warn("live: QueryOrder failed ambiguously after -2011 timeout cancel; retaining entry record for retry",
						"symbol", ord.Symbol, "clientOrderID", ord.ClientOrderID, "err", qErr)
					continue
				}
				if qErr == nil && qRec != nil {
					if qRec.CumulativeFilledQty.GreaterThan(decimal.Zero) {
						b.reconcileQueriedPendingFill(ord, qRec, now)
						continue
					}
					if qRec.Status == model.StatusNew || qRec.Status == model.StatusPendingNew || qRec.Status == model.StatusPartiallyFilled {
						b.Mu.Lock()
						if rec, exists := b.OrdersByClient[ord.ClientOrderID]; exists {
							rec.Status = qRec.Status
							if qRec.ExchangeOrderID != 0 {
								rec.ExchangeOrderID = qRec.ExchangeOrderID
								b.OrdersByExchangeID[qRec.ExchangeOrderID] = rec
							}
						}
						b.Mu.Unlock()
						slog.Warn("live: timeout cancel returned -2011 but QueryOrder confirmed order still active; retaining tracking",
							"symbol", ord.Symbol, "clientOrderID", ord.ClientOrderID, "status", qRec.Status, "exchangeOrderID", qRec.ExchangeOrderID)
						continue
					}
				}
			}

			var timeout2011Life *model.ExecutionOrderLifecycle
			b.Mu.Lock()
			if rec, exists := b.OrdersByClient[ord.ClientOrderID]; exists {
				rec.Status = model.StatusExpired
				if rec.CumulativeFilledQty.GreaterThan(decimal.Zero) {
					lRec := b.buildEntryLifecycleFromRecord(rec, "FILLED", "PARTIAL_TIMEOUT", now)
					timeout2011Life = &lRec
					b.InitialQtys[ord.Symbol] = rec.CumulativeFilledQty
					delete(b.OrdersByClient, ord.ClientOrderID)
					delete(b.ReservedEntryMargins, ord.ClientOrderID)
					if rec.ExchangeOrderID != 0 {
						delete(b.OrdersByExchangeID, rec.ExchangeOrderID)
					}
				} else {
					lRec := b.buildEntryLifecycleFromRecord(rec, "EXPIRED", "TIMEOUT", now)
					timeout2011Life = &lRec
					if rec.ExchangeOrderID != 0 {
						delete(b.OrdersByExchangeID, rec.ExchangeOrderID)
					}
					b.rollbackReservedEntryLocked(ord.Symbol, ord.ClientOrderID)
				}
			}
			if ord.ExchangeOrderID != 0 {
				delete(b.OrdersByExchangeID, ord.ExchangeOrderID)
			}
			b.Mu.Unlock()
			if timeout2011Life != nil {
				b.emitOrderLifecycle(*timeout2011Life)
			}
		}
	}
}

func (b *BinanceLiveBroker) reconcileQueriedPendingFill(ord model.LiveOrderRecord, qRec *model.LiveOrderRecord, now time.Time) {
	var refreshErr error
	if b.FetchAccountFn != nil {
		rCtx, rCancel := context.WithTimeout(context.Background(), 5*time.Second)
		refreshErr = b.RefreshAccount(rCtx)
		rCancel()
	}
	b.Mu.Lock()
	openQty := b.ActivePositions[ord.Symbol]
	_, hasProt := b.Protections[ord.Symbol]
	b.Mu.Unlock()
	if (b.FetchAccountFn == nil || openQty.GreaterThan(decimal.Zero)) && !hasProt {
		cid := qRec.ClientOrderID
		if cid == "" {
			cid = ord.ClientOrderID
		}
		b.HandleUserDataOrderUpdate(
			cid,
			qRec.ExchangeOrderID,
			qRec.Symbol,
			qRec.Status,
			qRec.CumulativeFilledQty,
			qRec.AvgPrice,
			decimal.Zero,
		)
	} else if b.FetchAccountFn != nil && refreshErr != nil {
		slog.Warn("live: RefreshAccount failed after filled pending entry query; retaining entry record for retry",
			"symbol", ord.Symbol, "clientOrderID", ord.ClientOrderID, "err", refreshErr)
	} else if b.FetchAccountFn != nil && refreshErr == nil && openQty.LessThanOrEqual(decimal.Zero) {
		b.Mu.Lock()
		delete(b.OrdersByClient, ord.ClientOrderID)
		delete(b.ReservedEntryMargins, ord.ClientOrderID)
		if ord.ExchangeOrderID != 0 {
			delete(b.OrdersByExchangeID, ord.ExchangeOrderID)
		}
		if qRec.ExchangeOrderID != 0 {
			delete(b.OrdersByExchangeID, qRec.ExchangeOrderID)
		}
		b.Mu.Unlock()
	} else if hasProt {
		var upgradePlan model.ProtectionPlanAction
		var needUpgrade bool
		b.Mu.Lock()
		if rec, exists := b.OrdersByClient[ord.ClientOrderID]; exists {
			prevFilled := rec.CumulativeFilledQty
			rec.Status = qRec.Status
			rec.CumulativeFilledQty = qRec.CumulativeFilledQty
			if qRec.AvgPrice.GreaterThan(decimal.Zero) {
				rec.AvgPrice = qRec.AvgPrice
			}
			if qRec.CumulativeFilledQty.GreaterThan(prevFilled) {
				upgradePlan, needUpgrade = b.applyEntryFillLocked(rec, qRec.CumulativeFilledQty, qRec.AvgPrice, now)
			}
			if qRec.Status == model.StatusFilled || qRec.Status == model.StatusCanceled || qRec.Status == model.StatusExpired {
				delete(b.ReservedEntryMargins, ord.ClientOrderID)
			}
			if qRec.Status == model.StatusCanceled || qRec.Status == model.StatusExpired {
				b.InitialQtys[ord.Symbol] = qRec.CumulativeFilledQty
				delete(b.OrdersByClient, ord.ClientOrderID)
				if rec.ExchangeOrderID != 0 {
					delete(b.OrdersByExchangeID, rec.ExchangeOrderID)
				}
			}
		}
		b.Mu.Unlock()
		if needUpgrade {
			p := upgradePlan
			b.goAsync(func() { b.executeProtectionPlan(p) })
		}
	}
}

// CancelAllPendingEntries membatalkan seluruh entry order limit yang masih resting saat graceful shutdown.
func (b *BinanceLiveBroker) CancelAllPendingEntries(ctx context.Context) {
	b.MarkShuttingDown()
	var pending []model.LiveOrderRecord
	b.Mu.Lock()
	for _, ord := range b.OrdersByClient {
		if ord != nil && ord.IsEntry && (ord.Status == model.StatusNew || ord.Status == model.StatusPendingNew || ord.Status == model.StatusPartiallyFilled) {
			pending = append(pending, *ord)
		}
	}
	cancelWithResFn := b.CancelOrderWithResultFn
	cancelFn := b.CancelOrderFn
	queryFn := b.QueryOrderFn
	b.Mu.Unlock()

	reconcileFailedCancel := func(ord model.LiveOrderRecord) {
		if queryFn == nil || ord.ClientOrderID == "" {
			return
		}
		qCtx, qCancel := context.WithTimeout(ctx, 5*time.Second)
		qRec, qErr := queryFn(qCtx, ord.Symbol, ord.ClientOrderID)
		qCancel()
		if qErr != nil || qRec == nil {
			return
		}
		if qRec.CumulativeFilledQty.GreaterThan(decimal.Zero) {
			b.HandleUserDataOrderUpdate(ord.ClientOrderID, qRec.ExchangeOrderID, ord.Symbol, qRec.Status, qRec.CumulativeFilledQty, qRec.AvgPrice, decimal.Zero)
		} else if qRec.Status == model.StatusCanceled || qRec.Status == model.StatusExpired || qRec.Status == model.StatusRejected {
			b.Mu.Lock()
			b.rollbackReservedEntryLocked(ord.Symbol, ord.ClientOrderID)
			b.Mu.Unlock()
		}
	}

	for _, ord := range pending {
		if cancelWithResFn != nil {
			res, err := cancelWithResFn(ctx, ord.Symbol, ord.ExchangeOrderID, ord.ClientOrderID)
			if err != nil {
				slog.Warn("live shutdown: failed to cancel pending entry order; querying order status", "symbol", ord.Symbol, "clientOrderID", ord.ClientOrderID, "err", err)
				reconcileFailedCancel(ord)
				continue
			}
			if res != nil && res.CumulativeFilledQty.GreaterThan(decimal.Zero) {
				b.HandleUserDataOrderUpdate(ord.ClientOrderID, res.ExchangeOrderID, ord.Symbol, model.StatusCanceled, res.CumulativeFilledQty, res.AvgPrice, decimal.Zero)
			} else {
				b.Mu.Lock()
				b.rollbackReservedEntryLocked(ord.Symbol, ord.ClientOrderID)
				b.Mu.Unlock()
			}
		} else if cancelFn != nil {
			if err := cancelFn(ctx, ord.Symbol, ord.ExchangeOrderID, ord.ClientOrderID); err != nil {
				slog.Warn("live shutdown: failed to cancel pending entry order; querying order status", "symbol", ord.Symbol, "clientOrderID", ord.ClientOrderID, "err", err)
				reconcileFailedCancel(ord)
			}
		}
	}
}
