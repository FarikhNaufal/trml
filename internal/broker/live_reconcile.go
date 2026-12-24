package broker

import (
	"context"
	"fmt"
	"log/slog"
	"strings"
	"time"

	"github.com/shopspring/decimal"
	"trml/internal/model"
	"trml/internal/strategy"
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

	if prevSide := b.PositionSides[pos.Symbol]; (prevSide != "" && prevSide != pos.Side) || b.ActivePositions[pos.Symbol].LessThanOrEqual(decimal.Zero) {
		b.bumpPositionGenerationLocked(pos.Symbol)
	}
	b.ActivePositions[pos.Symbol] = pos.Qty
	b.PositionSides[pos.Symbol] = pos.Side
	if pos.ClientOrderID != "" {
		b.PositionClientOrderIDs[pos.Symbol] = pos.ClientOrderID
	}
	normStrat := normalizeBrokerStrategyID(pos.StrategyID)
	b.PositionStrategyIDs[pos.Symbol] = normStrat
	b.PositionEntryPrices[pos.Symbol] = pos.EntryPrice
	b.PositionOpenTimes[pos.Symbol] = pos.OpenTime
	b.recordBaseEntryFillLocked(normStrat, pos.OpenTime)
	b.ActiveMAE[pos.Symbol] = pos.MaxMAE
	b.ActiveMFE[pos.Symbol] = pos.MaxMFE
	if pos.ProtectionTier > 0 {
		b.ProtectionTiers[pos.Symbol] = pos.ProtectionTier
	} else {
		delete(b.ProtectionTiers, pos.Symbol)
	}
	if pos.PeakPrice.GreaterThan(decimal.Zero) {
		b.PeakPrices[pos.Symbol] = pos.PeakPrice
	} else if pos.EntryPrice.GreaterThan(decimal.Zero) {
		b.PeakPrices[pos.Symbol] = pos.EntryPrice
	} else {
		delete(b.PeakPrices, pos.Symbol)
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
	} else {
		delete(b.InitialSLPrices, pos.Symbol)
	}
	if pos.TP1Price.GreaterThan(decimal.Zero) {
		b.TP1Prices[pos.Symbol] = pos.TP1Price
	} else {
		delete(b.TP1Prices, pos.Symbol)
	}
	b.IsTP1Hits[pos.Symbol] = pos.IsTP1Hit
	if pos.ATRAtEntry.GreaterThan(decimal.Zero) {
		b.ATRAtEntry[pos.Symbol] = pos.ATRAtEntry
	} else {
		delete(b.ATRAtEntry, pos.Symbol)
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

	if pendReason := strings.TrimSpace(pos.PendingExitReason); pendReason != "" &&
		(pos.PendingExitSide == "" || pos.PendingExitSide == pos.Side) &&
		(pos.ProtectedQty.LessThanOrEqual(decimal.Zero) || pos.Qty.LessThanOrEqual(pos.ProtectedQty)) {
		if b.ops.pendingStrategyExits == nil {
			b.ops.pendingStrategyExits = make(map[string]*pendingStrategyExit)
		}
		pendSide := pos.PendingExitSide
		if pendSide == "" {
			pendSide = pos.Side
		}
		pendStrat := normalizeBrokerStrategyID(pos.PendingExitStrategyID)
		if pendStrat == "" || pendStrat == "UNKNOWN" {
			pendStrat = normStrat
		}
		pendCID := strings.TrimSpace(pos.PendingExitClientOrderID)
		if pendCID != "" && b.PositionClientOrderIDs[pos.Symbol] == "" {
			b.PositionClientOrderIDs[pos.Symbol] = pendCID
		} else if pendCID == "" {
			pendCID = b.PositionClientOrderIDs[pos.Symbol]
		}
		b.ops.pendingStrategyExits[pos.Symbol] = &pendingStrategyExit{
			symbol:        pos.Symbol,
			strategyID:    pendStrat,
			clientOrderID: pendCID,
			openTime:      pos.OpenTime,
			qty:           pos.Qty,
			entryPrice:    pos.EntryPrice,
			generation:    b.currentPositionGenerationLocked(pos.Symbol),
			side:          pendSide,
			reason:        pendReason,
			requestedAt:   pos.UpdatedAt,
		}
	} else {
		delete(b.ops.pendingStrategyExits, pos.Symbol)
	}

	posGen := b.currentPositionGenerationLocked(pos.Symbol)
	if slClientAlgoID != "" {
		b.OrdersByClient[slClientAlgoID] = &model.LiveOrderRecord{
			ClientOrderID:      slClientAlgoID,
			ExchangeOrderID:    slOrderID,
			Symbol:             pos.Symbol,
			Side:               model.OppositeSide(pos.Side),
			IsEntry:            false,
			IsAlgo:             true,
			Status:             model.StatusNew,
			TargetQty:          pos.Qty,
			SLPrice:            pos.SLPrice,
			PositionGeneration: posGen,
			PositionSide:       pos.Side,
			CreatedAt:          pos.OpenTime,
		}
		if slOrderID != 0 {
			b.OrdersByExchangeID[slOrderID] = b.OrdersByClient[slClientAlgoID]
		}
	}

	if tpClientAlgoID != "" {
		b.OrdersByClient[tpClientAlgoID] = &model.LiveOrderRecord{
			ClientOrderID:      tpClientAlgoID,
			ExchangeOrderID:    tpOrderID,
			Symbol:             pos.Symbol,
			Side:               model.OppositeSide(pos.Side),
			IsEntry:            false,
			IsAlgo:             true,
			Status:             model.StatusNew,
			TargetQty:          pos.Qty,
			TPPrice:            pos.TPPrice,
			PositionGeneration: posGen,
			PositionSide:       pos.Side,
			CreatedAt:          pos.OpenTime,
		}
		if tpOrderID != 0 {
			b.OrdersByExchangeID[tpOrderID] = b.OrdersByClient[tpClientAlgoID]
		}
	}

	if pos.TP1ClientOrderID != "" {
		b.OrdersByClient[pos.TP1ClientOrderID] = &model.LiveOrderRecord{
			ClientOrderID:      pos.TP1ClientOrderID,
			ExchangeOrderID:    pos.TP1OrderID,
			Symbol:             pos.Symbol,
			Side:               model.OppositeSide(pos.Side),
			IsEntry:            false,
			IsAlgo:             false,
			Status:             model.StatusNew,
			LimitPrice:         pos.TP1Price,
			PositionGeneration: posGen,
			PositionSide:       pos.Side,
			CreatedAt:          pos.OpenTime,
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
	reqSeq := b.accountRefreshSeq.Add(1)
	wsSeqBefore := b.wsAccountEventSeq.Load()
	reqStartedAt := time.Now().UTC()

	wb, up, ab, pos, err := b.FetchAccountFn(ctx)
	if err != nil {
		return fmt.Errorf("refresh account balance: %w", err)
	}
	applied := b.handleAccountUpdateEventInternal(model.AccountUpdateEvent{
		WalletBalance:    wb,
		AvailableBalance: ab,
		UnrealizedPnL:    up,
		Positions:        pos,
		EventTime:        reqStartedAt,
		IsFullSnapshot:   true,
	}, reqSeq, wsSeqBefore)
	if !applied {
		return nil
	}
	b.reconcileAfterAccountSnapshot(pos, reqStartedAt)
	return nil
}

const offlineReconcileGrace = 15 * time.Second

type offlineCloseCleanup struct {
	symbol        string
	side          model.Side
	strategyID    string
	clientOrderID string
	qty           decimal.Decimal
	entryPrice    decimal.Decimal
	initialSL     decimal.Decimal
	slPrice       decimal.Decimal
	tpPrice       decimal.Decimal
	openTime      time.Time
	mae           float64
	mfe           float64
	signalAuditID int64
	entryFees     decimal.Decimal
	exitRealized  decimal.Decimal
	exitFees      decimal.Decimal
	slAlgoID      int64
	tpAlgoID      int64
	tp1OrderID    int64
	entryOrders   []model.LiveOrderRecord
}

func (b *BinanceLiveBroker) buildOfflineCloseCleanupLocked(sym string) offlineCloseCleanup {
	var slAlgoID, tpAlgoID, tp1OrderID int64
	var slPrice, tpPrice decimal.Decimal
	var sigAuditID int64
	if prot := b.Protections[sym]; prot != nil {
		slAlgoID = prot.SLOrderID
		tpAlgoID = prot.TPOrderID
		tp1OrderID = prot.TP1OrderID
		slPrice = prot.SLPrice
		tpPrice = prot.TPPrice
		sigAuditID = prot.SignalAuditID
	}
	if slPrice.LessThanOrEqual(decimal.Zero) {
		slPrice = b.LastSentSLPrices[sym]
	}
	cl := offlineCloseCleanup{
		symbol:        sym,
		side:          b.PositionSides[sym],
		strategyID:    b.PositionStrategyIDs[sym],
		clientOrderID: b.PositionClientOrderIDs[sym],
		qty:           b.ActivePositions[sym],
		entryPrice:    b.PositionEntryPrices[sym],
		initialSL:     b.InitialSLPrices[sym],
		slPrice:       slPrice,
		tpPrice:       tpPrice,
		openTime:      b.PositionOpenTimes[sym],
		mae:           b.ActiveMAE[sym],
		mfe:           b.ActiveMFE[sym],
		signalAuditID: sigAuditID,
		entryFees:     b.EntryFeesUSDT[sym],
		exitRealized:  b.ExitRealizedProfits[sym],
		exitFees:      b.ExitFeesUSDT[sym],
		slAlgoID:      slAlgoID,
		tpAlgoID:      tpAlgoID,
		tp1OrderID:    tp1OrderID,
	}
	cl.entryOrders = b.cleanupClosedPositionLocked(sym)
	return cl
}

// RecoverOfflineClosedTrade queries recent symbol fills from Binance and reconstructs a TradeClosedRecord
// when a position closed while WebSocket/bot was disconnected or offline.
func RecoverOfflineClosedTrade(
	ctx context.Context,
	fetchFn func(ctx context.Context, symbol string, startTime time.Time, limit int) ([]model.LiveUserTrade, error),
	symbol string,
	side model.Side,
	strategyID, clientOrderID string,
	qty, entryPrice, initialSL, slPrice, tpPrice decimal.Decimal,
	openTime time.Time,
	mae, mfe float64,
	signalAuditID int64,
	priorEntryFees, priorExitRealized, priorExitFees decimal.Decimal,
	takerFeeRate float64,
) *TradeClosedRecord {
	if fetchFn == nil || symbol == "" || (side != model.SideLong && side != model.SideShort) {
		return nil
	}
	var since time.Time
	if !openTime.IsZero() {
		since = openTime.Add(-2 * time.Minute)
	} else {
		since = time.Now().UTC().Add(-7 * 24 * time.Hour)
	}
	qCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	trades, err := fetchFn(qCtx, symbol, since, 100)
	cancel()
	if err != nil || len(trades) == 0 {
		return nil
	}

	exitSide := "SELL"
	if side == model.SideShort {
		exitSide = "BUY"
	}

	var closedQty, quoteSum, realizedSum, exitFeeSum decimal.Decimal
	var closedAt time.Time
	var matchingFills int
	for _, tr := range trades {
		if !openTime.IsZero() && tr.Time.Before(openTime.Add(-1*time.Minute)) {
			continue
		}
		if !strings.EqualFold(tr.Side, exitSide) {
			continue
		}
		if tr.Qty.LessThanOrEqual(decimal.Zero) || tr.Price.LessThanOrEqual(decimal.Zero) {
			continue
		}
		matchingFills++
		closedQty = closedQty.Add(tr.Qty)
		quoteSum = quoteSum.Add(tr.Price.Mul(tr.Qty))
		realizedSum = realizedSum.Add(tr.RealizedPnL)
		if tr.Commission.GreaterThan(decimal.Zero) && isUSDCommissionAsset(tr.CommissionAsset) {
			exitFeeSum = exitFeeSum.Add(tr.Commission)
		} else if takerFeeRate > 0 {
			exitFeeSum = exitFeeSum.Add(tr.Price.Mul(tr.Qty).Mul(decimal.NewFromFloat(takerFeeRate)))
		}
		if tr.Time.After(closedAt) {
			closedAt = tr.Time
		}
	}
	if matchingFills == 0 || closedQty.LessThanOrEqual(decimal.Zero) {
		return nil
	}
	if !qty.IsZero() && closedQty.GreaterThan(qty) {
		// Batasi qty yang dicatat maksimal sebesar ukuran posisi aktif bila ada noise trade lama,
		// tetapi tetap jaga realizedSum/exitFee yang terbaca bila selisih minor.
		closedQty = qty
	}

	exitPrice := quoteSum.Div(closedQty)
	grossRP := priorExitRealized.Add(realizedSum)
	if grossRP.IsZero() && entryPrice.GreaterThan(decimal.Zero) {
		if side == model.SideLong {
			grossRP = exitPrice.Sub(entryPrice).Mul(closedQty)
		} else {
			grossRP = entryPrice.Sub(exitPrice).Mul(closedQty)
		}
	}
	entryFee := priorEntryFees
	if entryFee.IsZero() && entryPrice.GreaterThan(decimal.Zero) && takerFeeRate > 0 {
		entryFee = entryPrice.Mul(closedQty).Mul(decimal.NewFromFloat(takerFeeRate))
	}
	totalExitFee := priorExitFees.Add(exitFeeSum)
	netPnL := grossRP.Sub(entryFee).Sub(totalExitFee)

	exitReason := "OFFLINE_CLOSED"
	if tpPrice.GreaterThan(decimal.Zero) &&
		((side == model.SideLong && exitPrice.GreaterThanOrEqual(tpPrice.Mul(decimal.NewFromFloat(0.9985)))) ||
			(side == model.SideShort && exitPrice.LessThanOrEqual(tpPrice.Mul(decimal.NewFromFloat(1.0015))))) {
		exitReason = "TAKE_PROFIT"
	} else if slPrice.GreaterThan(decimal.Zero) &&
		((side == model.SideLong && exitPrice.LessThanOrEqual(slPrice.Mul(decimal.NewFromFloat(1.0015)))) ||
			(side == model.SideShort && exitPrice.GreaterThanOrEqual(slPrice.Mul(decimal.NewFromFloat(0.9985))))) {
		if entryPrice.GreaterThan(decimal.Zero) &&
			((side == model.SideLong && slPrice.GreaterThanOrEqual(entryPrice)) ||
				(side == model.SideShort && slPrice.LessThanOrEqual(entryPrice))) {
			exitReason = "TRAILING_STOP"
		} else {
			exitReason = "STOP_LOSS"
		}
	} else if netPnL.IsNegative() {
		exitReason = "STOP_LOSS"
	}

	slToLog := initialSL
	if slToLog.IsZero() {
		slToLog = slPrice
	}
	if clientOrderID == "" {
		ts := openTime.UTC().Unix()
		if ts <= 0 {
			ts = closedAt.UTC().Unix()
		}
		clientOrderID = fmt.Sprintf("OFFLINE_%s_%d", model.SanitizeClientIDPart(symbol), ts)
	}
	if closedAt.IsZero() {
		closedAt = time.Now().UTC()
	}
	return &TradeClosedRecord{
		ClientOrderID: clientOrderID,
		Symbol:        symbol,
		Side:          string(side),
		StrategyID:    normalizeBrokerStrategyID(strategyID),
		Qty:           closedQty,
		EntryPrice:    entryPrice,
		ExitPrice:     exitPrice,
		SLPrice:       slToLog,
		TPPrice:       tpPrice,
		NetPnL:        netPnL,
		MAE:           mae,
		MFE:           mfe,
		ExitReason:    exitReason,
		OpenedAt:      openTime,
		ClosedAt:      closedAt,
		SignalAuditID: signalAuditID,
	}
}

// EnrichTradeRecordWithFunding queries signed exchange funding income for [rec.OpenedAt, rec.ClosedAt]
// and adds the signed sum (negative = paid, positive = received) to rec.NetPnL.
// Failures are logged as warnings so trade-ledger recording is never dropped.
func EnrichTradeRecordWithFunding(
	ctx context.Context,
	fetchFn func(ctx context.Context, symbol string, startTime, endTime time.Time) (decimal.Decimal, error),
	rec *TradeClosedRecord,
) {
	if fetchFn == nil || rec == nil || rec.Symbol == "" || rec.OpenedAt.IsZero() {
		return
	}
	endTime := rec.ClosedAt
	if endTime.IsZero() {
		endTime = time.Now().UTC()
	}
	fCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	fundingSum, err := fetchFn(fCtx, rec.Symbol, rec.OpenedAt, endTime)
	cancel()
	if err != nil {
		slog.Warn("live: failed to fetch funding income for closed trade; keeping NetPnL without funding adjustment",
			"symbol", rec.Symbol, "clientOrderID", rec.ClientOrderID, "err", err)
		return
	}
	if !fundingSum.IsZero() {
		rec.NetPnL = rec.NetPnL.Add(fundingSum)
		slog.Info("live: enriched closed trade NetPnL with funding income",
			"symbol", rec.Symbol, "clientOrderID", rec.ClientOrderID, "fundingIncome", fundingSum, "netPnL", rec.NetPnL)
	}
}

func (b *BinanceLiveBroker) reconcileAfterAccountSnapshot(positions map[string]model.LivePosition, now time.Time) {
	var plans []model.ProtectionPlanAction
	var closedCleanups []offlineCloseCleanup
	fetchTradesFn := b.FetchUserTradesFn
	fetchFundingFn := b.FetchFundingIncomeFn
	takerFeeRate := b.effectiveFeeRate(false)
	onTradeClosedFn := b.OnTradeClosedFn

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
			if prot.Side != "" && pos.Side != "" && prot.Side != pos.Side {
				slog.Warn("live: REST reconcile detected protection side mismatch; clearing stale protection and pending exit",
					"symbol", sym, "protSide", prot.Side, "posSide", pos.Side)
				delete(b.Protections, sym)
				delete(b.ops.pendingStrategyExits, sym)
			} else {
				if prot.SLStatus == model.ProtectionPending || prot.SLStatus == model.ProtectionFailed {
					continue
				}
				if prot.SLStatus == model.ProtectionAcked && prot.ProtectedQty.GreaterThanOrEqual(pos.Qty) {
					continue
				}
			}
		}
		sideMatches := func(r *model.LiveOrderRecord) bool {
			return r != nil && r.IsEntry && r.Symbol == sym && (r.Side == "" || pos.Side == "" || r.Side == pos.Side)
		}
		var entryRec *model.LiveOrderRecord
		if cid, ok := b.PositionClientOrderIDs[sym]; ok && cid != "" {
			if r := b.OrdersByClient[cid]; sideMatches(r) {
				entryRec = r
			}
		}
		if entryRec == nil {
			for _, r := range b.OrdersByClient {
				if sideMatches(r) {
					entryRec = r
					break
				}
			}
		}
		if entryRec == nil {
			b.adoptMissingProtectionLocked(sym, pos, now)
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
		closedCleanups = append(closedCleanups, b.buildOfflineCloseCleanupLocked(sym))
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
				closedCleanups = append(closedCleanups, b.buildOfflineCloseCleanupLocked(sym))
			}
			b.Mu.Unlock()
		}
	}

	for _, plan := range plans {
		p := plan
		b.goAsync(func() { b.executeProtectionPlan(p) })
	}

	for _, cl := range closedCleanups {
		exitReason := "OFFLINE_CLOSED"
		closedAt := now
		if rec := RecoverOfflineClosedTrade(
			context.Background(),
			fetchTradesFn,
			cl.symbol,
			cl.side,
			cl.strategyID,
			cl.clientOrderID,
			cl.qty,
			cl.entryPrice,
			cl.initialSL,
			cl.slPrice,
			cl.tpPrice,
			cl.openTime,
			cl.mae,
			cl.mfe,
			cl.signalAuditID,
			cl.entryFees,
			cl.exitRealized,
			cl.exitFees,
			takerFeeRate,
		); rec != nil {
			EnrichTradeRecordWithFunding(context.Background(), fetchFundingFn, rec)
			exitReason = rec.ExitReason
			closedAt = rec.ClosedAt
			if onTradeClosedFn != nil {
				recCopy := *rec
				cb := onTradeClosedFn
				b.goAsync(func() { cb(recCopy) })
			}
			slog.Info("live: recovered offline-closed trade ledger from userTrades",
				"symbol", cl.symbol, "exitPrice", rec.ExitPrice, "netPnL", rec.NetPnL, "exitReason", rec.ExitReason)
			if rec.ExitPrice.GreaterThan(decimal.Zero) {
				var slipKind, slipOrderType, slipRefSource string
				var slipRefPrice decimal.Decimal
				switch rec.ExitReason {
				case "STOP_LOSS", "TRAILING_STOP":
					if rec.ExitReason == "STOP_LOSS" {
						slipKind = "EXIT_SL"
					} else {
						slipKind = "EXIT_TRAILING"
					}
					slipOrderType = "STOP_MARKET"
					slipRefSource = "STOP_TRIGGER_RECONCILE"
					slipRefPrice = cl.slPrice
				case "TAKE_PROFIT":
					slipKind = "EXIT_TP"
					slipOrderType = "TAKE_PROFIT_MARKET"
					slipRefSource = "TP_TRIGGER_RECONCILE"
					slipRefPrice = cl.tpPrice
				}
				execSide := model.ExecSideForExit(cl.side)
				if slipKind != "" && slipRefPrice.GreaterThan(decimal.Zero) {
					if bps, ok := model.ComputeSlippageBps(execSide, slipRefPrice, rec.ExitPrice); ok {
						posSide := "LONG"
						if cl.side == model.SideShort {
							posSide = "SHORT"
						}
						stratID := normalizeBrokerStrategyID(rec.StrategyID)
						b.emitSlippageRecord(model.ExecutionSlippageRecord{
							Mode:          "LIVE",
							ClientOrderID: rec.ClientOrderID,
							Symbol:        rec.Symbol,
							StrategyID:    stratID,
							Sleeve:        model.SleeveFromStrategyID(stratID),
							PositionSide:  posSide,
							ExecSide:      execSide,
							Kind:          slipKind,
							ExitReason:    rec.ExitReason,
							OrderType:     slipOrderType,
							RefSource:     slipRefSource,
							RefPrice:      slipRefPrice,
							FillPrice:     rec.ExitPrice,
							Qty:           rec.Qty,
							NotionalUSDT:  rec.ExitPrice.Mul(rec.Qty),
							SlippageBps:   bps,
							ExecutedAt:    rec.ClosedAt,
						})
					}
				}
			}
		} else {
			slog.Warn("live: reconciled offline-closed position from full account snapshot; cleaning stale local state",
				"symbol", cl.symbol, "slAlgoID", cl.slAlgoID, "tpAlgoID", cl.tpAlgoID)
		}
		b.notifyPositionDeleted(cl.symbol)
		if b.OnStrategyCooldownRecordedFn != nil {
			b.OnStrategyCooldownRecordedFn(cl.symbol, cl.strategyID, closedAt, exitReason)
		}
		if b.OnCooldownRecordedFn != nil {
			b.OnCooldownRecordedFn(cl.symbol, closedAt, exitReason)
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
	if prevSide := b.PositionSides[symbol]; prevSide != "" && rec.Side != "" && prevSide != rec.Side {
		b.detachStaleExitOrdersForSymbolLocked(symbol, now)
		delete(b.ops.pendingStrategyExits, symbol)
		b.bumpPositionGenerationLocked(symbol)
	} else if prevQty, existed := b.ActivePositions[symbol]; !existed || prevQty.LessThanOrEqual(decimal.Zero) {
		b.detachStaleExitOrdersForSymbolLocked(symbol, now)
		delete(b.ops.pendingStrategyExits, symbol)
		b.bumpPositionGenerationLocked(symbol)
	}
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
	if b.PositionStrategyIDs[symbol] == "" || (b.PositionStrategyIDs[symbol] == "UNKNOWN" && strings.TrimSpace(rec.StrategyID) != "") {
		b.PositionStrategyIDs[symbol] = normalizeBrokerStrategyID(rec.StrategyID)
	}
	if avgPrice.GreaterThan(decimal.Zero) {
		b.PositionEntryPrices[symbol] = avgPrice
	}
	openTime, hasOpenTime := b.PositionOpenTimes[symbol]
	if !hasOpenTime || openTime.IsZero() {
		openTime = now
		b.PositionOpenTimes[symbol] = openTime
	}
	b.recordBaseEntryFillLocked(b.PositionStrategyIDs[symbol], openTime)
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

func (b *BinanceLiveBroker) adoptMissingProtectionLocked(sym string, pos model.LivePosition, now time.Time) {
	if sym == "" || pos.Qty.LessThanOrEqual(decimal.Zero) {
		return
	}
	if b.ActivePositions == nil {
		b.ActivePositions = make(map[string]decimal.Decimal)
	}
	if b.PositionSides == nil {
		b.PositionSides = make(map[string]model.Side)
	}
	if b.PositionEntryPrices == nil {
		b.PositionEntryPrices = make(map[string]decimal.Decimal)
	}
	if b.PositionOpenTimes == nil {
		b.PositionOpenTimes = make(map[string]time.Time)
	}
	if b.PositionStrategyIDs == nil {
		b.PositionStrategyIDs = make(map[string]string)
	}
	if b.PositionUnrealizedPnLs == nil {
		b.PositionUnrealizedPnLs = make(map[string]decimal.Decimal)
	}
	if b.InitialQtys == nil {
		b.InitialQtys = make(map[string]decimal.Decimal)
	}
	if b.InitialSLPrices == nil {
		b.InitialSLPrices = make(map[string]decimal.Decimal)
	}
	if b.PeakPrices == nil {
		b.PeakPrices = make(map[string]decimal.Decimal)
	}
	if b.Protections == nil {
		b.Protections = make(map[string]*model.LivePositionProtection)
	}

	b.ActivePositions[sym] = pos.Qty
	b.PositionSides[sym] = pos.Side
	if pos.EntryPrice.GreaterThan(decimal.Zero) {
		b.PositionEntryPrices[sym] = pos.EntryPrice
		if b.PeakPrices[sym].IsZero() {
			b.PeakPrices[sym] = pos.EntryPrice
		}
	}
	if _, hasOpen := b.PositionOpenTimes[sym]; !hasOpen {
		b.PositionOpenTimes[sym] = now
	}
	if b.PositionStrategyIDs[sym] == "" {
		b.PositionStrategyIDs[sym] = "UNKNOWN"
	}
	b.PositionUnrealizedPnLs[sym] = pos.UnrealizedPnL
	if b.InitialQtys[sym].LessThan(pos.Qty) {
		b.InitialQtys[sym] = pos.Qty
	}

	prot := b.Protections[sym]
	if prot == nil {
		var fallbackSL decimal.Decimal
		if pos.EntryPrice.GreaterThan(decimal.Zero) {
			minDist := decimal.NewFromFloat(0.015)
			if pos.Side == model.SideLong {
				fallbackSL = pos.EntryPrice.Mul(decimal.NewFromInt(1).Sub(minDist))
			} else if pos.Side == model.SideShort {
				fallbackSL = pos.EntryPrice.Mul(decimal.NewFromInt(1).Add(minDist))
			}
		}
		if fallbackSL.GreaterThan(decimal.Zero) && b.InitialSLPrices[sym].IsZero() {
			b.InitialSLPrices[sym] = fallbackSL
		}
		b.Protections[sym] = &model.LivePositionProtection{
			Symbol:          sym,
			Side:            pos.Side,
			PlanGeneration:  1,
			ProtectedQty:    decimal.Zero,
			InitialQty:      pos.Qty,
			SLStatus:        model.ProtectionFailed,
			SLPrice:         fallbackSL,
			InitialSLPrice:  fallbackSL,
			TPStatus:        model.ProtectionAcked,
			LastAttemptTime: time.Time{},
			LastError:       "adopted active exchange position lacking local entry record",
		}
	} else {
		prot.PlanGeneration++
		prot.Side = pos.Side
		prot.ProtectedQty = decimal.Zero
		prot.SLOrderID = 0
		prot.SLClientAlgoID = ""
		prot.SLStatus = model.ProtectionFailed
		prot.SLRetryCount = 0
		prot.LastAttemptTime = time.Time{}
		prot.LastError = "protection undersized/missing on active position without entry record; re-arming SL"
	}
	b.notifyPositionSavedLocked(sym)
	slog.Warn("live: adopted unprotected/undersized exchange position without local entry record; flagged ProtectionFailed for immediate SL repair",
		"symbol", sym, "side", pos.Side, "qty", pos.Qty, "entryPrice", pos.EntryPrice)
}

// GetLastBaseEntryFillTime returns the timestamp of the most recent filled base sleeve entry.
func (b *BinanceLiveBroker) GetLastBaseEntryFillTime() time.Time {
	b.Mu.Lock()
	defer b.Mu.Unlock()
	return b.LastBaseEntryFillTime
}

func (b *BinanceLiveBroker) recordBaseEntryFillLocked(strategyID string, fillAt time.Time) {
	if strategy.IsBaseDuoStrategy(strategyID) && !fillAt.IsZero() && fillAt.After(b.LastBaseEntryFillTime) {
		b.LastBaseEntryFillTime = fillAt
	}
}
