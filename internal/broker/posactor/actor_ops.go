package posactor

import (
	"context"
	"fmt"
	"log/slog"
	"math"
	"strings"
	"time"

	"github.com/shopspring/decimal"
	"trml/internal/broker/protection"
	"trml/internal/model"
	"trml/internal/storage"
)

// applyEntryFill applies an entry fill (partial or full) inside the actor loop,
// preserves any tighter existing SL (A2), persists the position, and triggers stop arming.
func (st *actorState) applyEntryFill(
	s *SymbolState,
	ord *OrderRecord,
	cumFilledQty, avgPrice, fee decimal.Decimal,
	isMaker bool,
	newOrderState OrderState,
	now time.Time,
) {
	if cumFilledQty.LessThanOrEqual(ord.FilledQty) {
		// Duplicate or out-of-order fill frame with no new quantity.
		if newOrderState.IsTerminal() && !ord.State.IsTerminal() {
			_ = s.transitionOrder(newOrderState)
			s.recordClosedOrder(ord.ClientOrderID, ord.ExchangeOrderID, now)
			st.emitOrderLifecycleAsync(ord, mapFSMToLifecycleString(newOrderState), mapFSMToLifecycleString(newOrderState), now)
			if s.Position == nil {
				st.resetSymbolToIdle(s)
			}
		}
		return
	}

	deltaQty := cumFilledQty.Sub(ord.FilledQty)
	fillPrice := avgPrice
	if fillPrice.LessThanOrEqual(decimal.Zero) {
		fillPrice = ord.LimitPrice
	}
	if ord.FirstFillAt.IsZero() {
		ord.FirstFillAt = now
	}
	ord.FilledQty = cumFilledQty
	if fillPrice.GreaterThan(decimal.Zero) {
		ord.AvgFillPrice = fillPrice
	}

	if s.Position == nil || s.Position.Qty.LessThanOrEqual(decimal.Zero) || s.Position.Side != ord.Side {
		if s.Position != nil && s.Position.Side != ord.Side {
			// Side flip: advance generation and discard any old pending exit.
			s.Generation++
			s.PendingExit = nil
			s.StopPlan = nil
		}
		plannedSL := ord.SLPrice
		if plannedSL.LessThanOrEqual(decimal.Zero) {
			plannedSL = fallbackStopPrice(ord.Side, fillPrice)
		}
		s.Position = &PositionRecord{
			ClientOrderID:         ord.ClientOrderID,
			Symbol:                ord.Symbol,
			Side:                  ord.Side,
			StrategyID:            normalizeStrategyID(ord.StrategyID),
			EntryOrderType:        ord.EntryOrderType,
			Generation:            s.Generation,
			Qty:                   deltaQty,
			InitialQty:            cumFilledQty,
			EntryPrice:            fillPrice,
			EntryFee:              fee,
			InitialSLPrice:        plannedSL,
			CurrentSLPrice:        plannedSL,
			TPPrice:               ord.TPPrice,
			ATRAtEntry:            ord.ATRAtEntry,
			PeakPrice:             fillPrice,
			LastMarkPrice:         fillPrice,
			MarkUpdatedAt:         now,
			OpenTime:              now,
			SignalAuditID:         ord.SignalAuditID,
			EntryWasMaker:         isMaker,
			LastFundingEpoch:      now.UTC().Unix() / (8 * 3600),
			AppliedExitQtyByOrder: make(map[string]decimal.Decimal),
		}
	} else {
		p := s.Position
		newQty := p.Qty.Add(deltaQty)
		if fillPrice.GreaterThan(decimal.Zero) && newQty.GreaterThan(decimal.Zero) {
			if p.ClientOrderID != "" && p.ClientOrderID == ord.ClientOrderID {
				// Binance ORDER_TRADE_UPDATE.ap and QueryOrder.avgPrice are already cumulative averages.
				p.EntryPrice = fillPrice
			} else {
				p.EntryPrice = p.EntryPrice.Mul(p.Qty).Add(fillPrice.Mul(deltaQty)).Div(newQty)
			}
		}
		p.Qty = newQty
		if cumFilledQty.GreaterThan(p.InitialQty) {
			p.InitialQty = cumFilledQty
		}
		p.EntryFee = p.EntryFee.Add(fee)
		// Rule #3 (A2): preserve tighter existing SL on partial fill #2!
		if bestSL, changed := TightenStopPrice(p.Side, p.CurrentSLPrice, ord.SLPrice); changed {
			p.CurrentSLPrice = bestSL
		}
		if p.StrategyID == "UNKNOWN" && ord.StrategyID != "" {
			p.StrategyID = normalizeStrategyID(ord.StrategyID)
		}
		if p.ATRAtEntry.IsZero() && ord.ATRAtEntry.GreaterThan(decimal.Zero) {
			p.ATRAtEntry = ord.ATRAtEntry
		}
	}

	if newOrderState == OrderStateFilled || cumFilledQty.GreaterThanOrEqual(ord.TargetQty) {
		newOrderState = OrderStateFilled
	} else if newOrderState == OrderStateUnknown || newOrderState == OrderStateActive || newOrderState == OrderStateSubmitted {
		newOrderState = OrderStatePartiallyFilled
	}
	if !ord.State.IsTerminal() && CanTransitionOrder(ord.State, newOrderState) {
		ord.State = newOrderState
	}

	if ord.State.IsTerminal() {
		if !ord.SlippageLogged {
			ord.SlippageLogged = true
			refSrc := "LIMIT_PRICE"
			if ord.EntryOrderType == "MARKET" {
				refSrc = "SIGNAL_PRICE"
			}
			st.emitSlippageAsync(ord.Symbol, ord.ClientOrderID, ord.ExchangeOrderID, ord.StrategyID, ord.Side,
				model.ExecSideForEntry(ord.Side), "ENTRY", "", ord.EntryOrderType, refSrc, ord.RefPrice, fillPrice, ord.FilledQty, now)
		}
		s.recordClosedOrder(ord.ClientOrderID, ord.ExchangeOrderID, now)
		st.emitOrderLifecycleAsync(ord, mapFSMToLifecycleString(ord.State), mapFSMToLifecycleString(ord.State), now)
		if st.actor.store != nil {
			store := st.actor.store
			cid := ord.ClientOrderID
			st.actor.enqueueDB(func() { _ = store.DeleteEntryIntent(context.Background(), cid) })
		}
		s.EntryOrder = nil
	} else {
		st.emitOrderLifecycleAsync(ord, mapFSMToLifecycleString(ord.State), "", now)
	}

	if s.State != PosStateOpenUnprotected && s.State != PosStateClosing {
		_ = s.transitionPosition(PosStateOpenUnprotected)
	}
	if st.actor.adapter != nil && st.actor.adapter.IsSimulated() {
		// Keep wallet synchronized with exchange fee deduction during sim ticks.
		st.walletBalance = st.walletBalance.Sub(fee)
	}
	st.recomputeUnrealizedPnL()
	st.persistPositionAsync(s)
	st.scheduleStopSync(s, s.Position.CurrentSLPrice, "INITIAL_OR_FILL_SYNC", false)
}

// scheduleStopSync dispatches a serialized stop placement/replacement/repair for symbol s.
// Eliminates P0-01 by guaranteeing only ONE stop operation is in-flight per symbol,
// fenced by (Generation, PlanSeq).
func (st *actorState) scheduleStopSync(s *SymbolState, targetSL decimal.Decimal, reason string, isTrailing bool) bool {
	if st.actor.adapter == nil || s.Position == nil || s.Position.Qty.LessThanOrEqual(decimal.Zero) {
		return false
	}
	pos := s.Position
	if s.StopPlan == nil || s.StopPlan.Generation != s.Generation {
		s.StopPlan = &StopPlanRecord{
			Generation: s.Generation,
		}
	}
	sp := s.StopPlan
	if sp.InFlight {
		return false
	}

	// Trailing strictly requires a confirmed stop covering full qty (fixes P0-01).
	if isTrailing {
		if s.State != PosStateProtected || !sp.Confirmed || sp.AlgoID == 0 || sp.ProtectedQty.LessThan(pos.Qty) {
			return false
		}
		tightSL, changed := TightenStopPrice(pos.Side, sp.StopPrice, targetSL)
		if !changed {
			return false
		}
		targetSL = tightSL
	} else {
		// Rule #3 (A2): even during initial/repair sync, never loosen confirmed SL!
		bestSL, _ := TightenStopPrice(pos.Side, sp.StopPrice, pos.CurrentSLPrice)
		if bestSL.GreaterThan(decimal.Zero) {
			targetSL = bestSL
		} else if targetSL.LessThanOrEqual(decimal.Zero) {
			targetSL = fallbackStopPrice(pos.Side, pos.EntryPrice)
		}
		// Skip if already fully protected at equal-or-tighter stop.
		if sp.Confirmed && sp.AlgoID != 0 && sp.ProtectedQty.GreaterThanOrEqual(pos.Qty) {
			_, tighter := TightenStopPrice(pos.Side, sp.StopPrice, targetSL)
			if !tighter {
				if s.State == PosStateOpenUnprotected {
					_ = s.transitionPosition(PosStateProtected)
				}
				return false
			}
		}
	}

	// Quantize stop price to exchange tick size if available.
	if st.actor.cfg.GetExchangeFilterFn != nil {
		if f, ok := st.actor.cfg.GetExchangeFilterFn(s.Symbol); ok && f.TickSize.GreaterThan(decimal.Zero) {
			if q, qErr := model.QuantizePrice(targetSL, f.TickSize, pos.Side == model.SideShort); qErr == nil && q.GreaterThan(decimal.Zero) {
				targetSL = q
			}
		}
	}

	st.nextStopPlanSeq++
	opSeq := st.nextStopPlanSeq
	opGen := s.Generation
	oldAlgoID := sp.AlgoID
	oldClientAlgoID := sp.ClientAlgoID
	needVerifyOpen := sp.ReusedClientAlgoID != "" || (!sp.Confirmed && sp.RetryCount > 0)
	clientAlgoID := sp.ReusedClientAlgoID
	if clientAlgoID == "" {
		clientAlgoID = model.FormatClientID("ALGO_SL", s.Symbol, st.actor.now())
	}

	sp.PlanSeq = opSeq
	sp.InFlight = true
	sp.LastAttemptAt = st.actor.now()
	sp.ReusedClientAlgoID = clientAlgoID

	req := StopOrderRequest{
		Symbol:       s.Symbol,
		ExitSide:     model.OppositeSide(pos.Side),
		Qty:          pos.Qty,
		StopPrice:    targetSL,
		ClientAlgoID: clientAlgoID,
	}
	adapter := st.actor.adapter
	actor := st.actor

	actor.dispatchIO(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
		defer cancel()

		// A8: Before placing a repair stop after uncertain failure, verify existing open stops on exchange.
		if needVerifyOpen {
			if openStops, qErr := adapter.FetchOpenStops(ctx, req.Symbol); qErr == nil {
				for _, osInfo := range openStops {
					if !isStopLossOrderType(osInfo.OrderType) || osInfo.Side != req.ExitSide || osInfo.ClosePosition {
						continue
					}
					if osInfo.Qty.GreaterThanOrEqual(req.Qty) && stopCoversOrTighter(req.ExitSide, osInfo.TriggerPrice, req.StopPrice) {
						adoptedReq := req
						adoptedReq.Qty = osInfo.Qty
						adoptedReq.StopPrice = osInfo.TriggerPrice
						actor.onStopOpComplete(req.Symbol, opGen, opSeq, adoptedReq, oldAlgoID, oldClientAlgoID, StopOrderResult{
							AlgoID:       osInfo.AlgoID,
							ClientAlgoID: osInfo.ClientAlgoID,
						}, nil, true, reason, isTrailing)
						return
					}
				}
			}
		}

		res, err := adapter.PlaceStopOrder(ctx, req)
		actor.onStopOpComplete(req.Symbol, opGen, opSeq, req, oldAlgoID, oldClientAlgoID, res, err, false, reason, isTrailing)
	})
	return true
}

func stopCoversOrTighter(exitSide model.Side, existingPrice, desiredPrice decimal.Decimal) bool {
	if existingPrice.LessThanOrEqual(decimal.Zero) {
		return false
	}
	if desiredPrice.LessThanOrEqual(decimal.Zero) {
		return true
	}
	if exitSide == model.SideShort { // LONG position stop (SELL)
		return existingPrice.GreaterThanOrEqual(desiredPrice)
	}
	return existingPrice.LessThanOrEqual(desiredPrice)
}

func (a *Actor) onStopOpComplete(
	symbol string,
	opGen, opSeq uint64,
	req StopOrderRequest,
	oldAlgoID int64,
	oldClientAlgoID string,
	res StopOrderResult,
	err error,
	adoptedExisting bool,
	reason string,
	isTrailing bool,
) {
	var cancelOrphanAlgoID int64
	var cancelOrphanClientID string
	var cancelOldAlgoID int64
	var cancelOldClientID string
	var triggerFallbackClose bool
	var fallbackSide model.Side
	var fallbackQty decimal.Decimal
	var fallbackRef decimal.Decimal
	var fallbackReason string

	a.callSync(func(st *actorState) {
		s := st.sym(symbol)
		// Generation & PlanSeq fencing (eliminates P0-01 stale repair rolling back SL).
		if s.Generation != opGen || s.Position == nil || s.Position.Qty.LessThanOrEqual(decimal.Zero) ||
			s.StopPlan == nil || s.StopPlan.PlanSeq != opSeq {
			if err == nil && res.AlgoID != 0 && !adoptedExisting {
				cancelOrphanAlgoID = res.AlgoID
				cancelOrphanClientID = res.ClientAlgoID
			}
			return
		}
		sp := s.StopPlan
		sp.InFlight = false

		if err != nil {
			sp.LastError = err.Error()
			sp.RetryCount++
			if res.ImmediateTrigger {
				// P1-01: -2021 immediate trigger fallback -> guarded MarketClose!
				sp.ReusedClientAlgoID = ""
				if isTrailing || !sp.Confirmed || sp.AlgoID == 0 {
					markBreached := false
					if s.Position.LastMarkPrice.GreaterThan(decimal.Zero) {
						if s.Position.Side == model.SideLong && s.Position.LastMarkPrice.LessThanOrEqual(req.StopPrice) {
							markBreached = true
						}
						if s.Position.Side == model.SideShort && s.Position.LastMarkPrice.GreaterThanOrEqual(req.StopPrice) {
							markBreached = true
						}
					}
					if markBreached || !sp.Confirmed || sp.AlgoID == 0 {
						st.setPendingExitLocked(s, "SL_IMMEDIATE_TRIGGER_FALLBACK", s.Position.StrategyID, s.Position.LastMarkPrice, a.now())
						if s.PendingExit != nil && s.PendingExit.Generation == s.Generation && !s.PendingExit.InFlight {
							s.PendingExit.InFlight = true
							s.PendingExit.Attempts++
							triggerFallbackClose = true
							fallbackSide = s.Position.Side
							fallbackQty = s.Position.Qty
							fallbackRef = s.Position.LastMarkPrice
							fallbackReason = "SL_IMMEDIATE_TRIGGER_FALLBACK"
						}
					}
				}
				return
			}
			if !res.Uncertain {
				sp.ReusedClientAlgoID = ""
			}
			if s.State != PosStateClosing && (!sp.Confirmed || sp.ProtectedQty.LessThan(s.Position.Qty)) {
				_ = s.transitionPosition(PosStateOpenUnprotected)
			}
			// After 3 consecutive non--2021 stop failures, emit incident alert and trigger emergency close.
			if sp.RetryCount >= 3 {
				if a.cfg.OnProtectionIncidentFn != nil {
					cb := a.cfg.OnProtectionIncidentFn
					incErr := sp.LastError
					retrySnap := sp.RetryCount
					a.dispatchIO(func() {
						cb(symbol, fmt.Sprintf("stop placement failed %d consecutive times: %s", retrySnap, incErr))
					})
				}
				st.setPendingExitLocked(s, "SL_PLACEMENT_FAILED_3X", s.Position.StrategyID, s.Position.LastMarkPrice, a.now())
				if s.PendingExit != nil && s.PendingExit.Generation == s.Generation && !s.PendingExit.InFlight {
					s.PendingExit.InFlight = true
					s.PendingExit.Attempts++
					triggerFallbackClose = true
					fallbackSide = s.Position.Side
					fallbackQty = s.Position.Qty
					fallbackRef = s.Position.LastMarkPrice
					fallbackReason = "SL_PLACEMENT_FAILED_3X"
				}
			}
			return
		}

		// Stop confirmed on exchange: apply Rule #3 monotonic check!
		sp.AlgoID = res.AlgoID
		sp.ClientAlgoID = res.ClientAlgoID
		sp.ReusedClientAlgoID = ""
		sp.Confirmed = true
		sp.LastError = ""
		sp.RetryCount = 0
		sp.LastVerifiedAt = a.now()
		if bestSL, changed := TightenStopPrice(s.Position.Side, sp.StopPrice, req.StopPrice); changed || sp.StopPrice.IsZero() {
			sp.StopPrice = bestSL
			s.Position.CurrentSLPrice = bestSL
		} else if s.Position.CurrentSLPrice.IsZero() {
			sp.StopPrice = req.StopPrice
			s.Position.CurrentSLPrice = req.StopPrice
		}
		sp.ProtectedQty = req.Qty
		if sp.TargetTier > s.Position.ProtectionTier {
			s.Position.ProtectionTier = sp.TargetTier
		}
		sp.TargetTier = 0
		if s.State != PosStateClosing {
			_ = s.transitionPosition(PosStateProtected)
		}
		st.persistPositionAsync(s)

		// Place-new-before-cancel-old: only cancel previous stop AFTER new stop is confirmed!
		if oldAlgoID != 0 && oldAlgoID != res.AlgoID {
			cancelOldAlgoID = oldAlgoID
			cancelOldClientID = oldClientAlgoID
		}
		slog.Debug("posactor: stop confirmed", "symbol", symbol, "reason", reason, "algoID", res.AlgoID, "sl", sp.StopPrice, "qty", sp.ProtectedQty)

		// Follow-up serialized stop sync if qty increased (e.g. 2nd partial fill) or a tighter trailing SL arrived while InFlight.
		if s.State != PosStateClosing && s.Position != nil && s.Position.Qty.GreaterThan(decimal.Zero) {
			if sp.ProtectedQty.LessThan(s.Position.Qty) {
				nextSL, _ := TightenStopPrice(s.Position.Side, sp.StopPrice, s.Position.CurrentSLPrice)
				if sp.PendingSLPrice.GreaterThan(decimal.Zero) {
					nextSL, _ = TightenStopPrice(s.Position.Side, nextSL, sp.PendingSLPrice)
				}
				sp.PendingSLPrice = decimal.Zero
				sp.PendingReason = ""
				st.scheduleStopSync(s, nextSL, "FOLLOWUP_QTY_UPGRADE", false)
			} else if sp.PendingSLPrice.GreaterThan(decimal.Zero) {
				pendSL := sp.PendingSLPrice
				pendReason := sp.PendingReason
				sp.PendingSLPrice = decimal.Zero
				sp.PendingReason = ""
				if tightSL, changed := TightenStopPrice(s.Position.Side, sp.StopPrice, pendSL); changed {
					st.scheduleStopSync(s, tightSL, pendReason, true)
				}
			}
		} else {
			sp.PendingSLPrice = decimal.Zero
			sp.PendingReason = ""
		}
	})

	if cancelOrphanAlgoID != 0 && a.adapter != nil {
		a.dispatchIO(func() {
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			_ = a.adapter.CancelStopOrder(ctx, symbol, cancelOrphanAlgoID, cancelOrphanClientID)
			cancel()
		})
	}
	if cancelOldAlgoID != 0 && a.adapter != nil {
		a.dispatchIO(func() {
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			_ = a.adapter.CancelStopOrder(ctx, symbol, cancelOldAlgoID, cancelOldClientID)
			cancel()
		})
	}
	if triggerFallbackClose {
		a.dispatchPendingExit(symbol, opGen, fallbackSide, fallbackQty, fallbackRef, fallbackReason)
	}
}

func (st *actorState) setPendingExitLocked(s *SymbolState, reason, strategyID string, refPrice decimal.Decimal, now time.Time) {
	if s.Position == nil || s.Position.Qty.LessThanOrEqual(decimal.Zero) {
		return
	}
	p := s.Position
	if s.PendingExit != nil && s.PendingExit.Generation == s.Generation {
		if s.PendingExit.Reason == "" {
			s.PendingExit.Reason = reason
		}
		if refPrice.GreaterThan(decimal.Zero) {
			s.PendingExit.RefPrice = refPrice
		}
		return
	}
	s.PendingExit = &PendingExitRecord{
		Generation:    s.Generation,
		Symbol:        s.Symbol,
		Side:          p.Side,
		StrategyID:    normalizeStrategyID(strategyID),
		ClientOrderID: p.ClientOrderID,
		Qty:           p.Qty,
		EntryPrice:    p.EntryPrice,
		Reason:        reason,
		RefPrice:      refPrice,
		RequestedAt:   now,
	}
	_ = s.transitionPosition(PosStateClosing)
	st.persistPositionAsync(s)
}

// ClosePositionByStrategy registers a durable PendingExit bound to the current position generation
// and dispatches an async market close (fixes P0-02 and P0.1).
func (a *Actor) ClosePositionByStrategy(symbol, strategyID, reason string, fallbackPrice decimal.Decimal, now time.Time) bool {
	if now.IsZero() {
		now = a.now()
	}
	upSym := strings.ToUpper(strings.TrimSpace(symbol))
	var shouldDispatch bool
	var gen uint64
	var side model.Side
	var qty decimal.Decimal
	a.callSync(func(st *actorState) {
		s := st.sym(upSym)
		if s.Position == nil || s.Position.Qty.LessThanOrEqual(decimal.Zero) {
			return
		}
		if strategyID != "" && s.Position.StrategyID != "" && s.Position.StrategyID != "UNKNOWN" &&
			!strings.EqualFold(s.Position.StrategyID, strategyID) {
			return
		}
		ref := fallbackPrice
		if ref.LessThanOrEqual(decimal.Zero) {
			ref = s.Position.LastMarkPrice
		}
		st.setPendingExitLocked(s, reason, s.Position.StrategyID, ref, now)
		if s.PendingExit != nil && !s.PendingExit.InFlight {
			s.PendingExit.InFlight = true
			s.PendingExit.Attempts++
			gen = s.Generation
			side = s.Position.Side
			qty = s.Position.Qty
			shouldDispatch = true
		}
	})
	if shouldDispatch {
		a.dispatchPendingExit(upSym, gen, side, qty, fallbackPrice, reason)
		a.maybeWaitSync()
		return true
	}
	return false
}

func (a *Actor) dispatchPendingExit(symbol string, opGen uint64, side model.Side, qty, refPrice decimal.Decimal, reason string) {
	if a.adapter == nil {
		return
	}
	exitCID := model.FormatClientID("live_emg", symbol, a.now())
	a.dispatchIO(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
		res, err := a.adapter.MarketClose(ctx, MarketCloseRequest{
			Symbol:        symbol,
			PositionSide:  side,
			Qty:           qty,
			ClientOrderID: exitCID,
			Reason:        reason,
			RefPrice:      refPrice,
		})
		cancel()

		a.callSync(func(st *actorState) {
			s := st.sym(symbol)
			// Fence stale close responses after generation change or side flip (P0.1).
			if s.Generation != opGen || s.Position == nil || s.Position.Qty.LessThanOrEqual(decimal.Zero) {
				return
			}
			if s.Position.Side != side {
				// Discard stale exit intent!
				s.PendingExit = nil
				return
			}
			if s.PendingExit != nil && s.PendingExit.Generation == opGen {
				s.PendingExit.InFlight = false
			}
			if err != nil {
				// Durable PendingExit retained with bounded backoff (P0-02)!
				if s.PendingExit != nil && s.PendingExit.Generation == opGen {
					backoff := time.Duration(min(30, 5*max(1, s.PendingExit.Attempts))) * time.Second
					s.PendingExit.NextRetryAt = a.now().Add(backoff)
				}
				return
			}
			if res.ExecutedQty.GreaterThan(decimal.Zero) {
				st.applyExitFill(s, exitCID, res.OrderID, side, res.ExecutedQty, res.AvgPrice, res.RealizedPnL, res.Fee, reason, a.now())
			} else if s.PendingExit != nil && s.PendingExit.Generation == opGen {
				// Exchange accepted close without immediate fill details; wait for WS fill frame before retrying.
				s.PendingExit.NextRetryAt = a.now().Add(10 * time.Second)
			}
		})
	})
}

func (st *actorState) applyExitFill(
	s *SymbolState,
	clientOrderID string,
	exchangeOrderID int64,
	orderExecSide model.Side,
	cumFilledQty, avgPrice, realizedPnL, fee decimal.Decimal,
	exitReason string,
	now time.Time,
) {
	if s.Position == nil || s.Position.Qty.LessThanOrEqual(decimal.Zero) {
		return
	}
	// Idempotency guard against duplicate terminal WS exit frames (P0.1).
	if s.isOrderAlreadyClosed(clientOrderID, exchangeOrderID) {
		return
	}
	p := s.Position
	if p.AppliedExitQtyByOrder == nil {
		p.AppliedExitQtyByOrder = make(map[string]decimal.Decimal)
	}
	orderKey := clientOrderID
	if orderKey == "" && exchangeOrderID != 0 {
		orderKey = fmt.Sprintf("eid:%d", exchangeOrderID)
	}
	prevApplied := p.AppliedExitQtyByOrder[orderKey]
	if cumFilledQty.LessThanOrEqual(prevApplied) {
		return
	}
	deltaQty := cumFilledQty.Sub(prevApplied)
	if deltaQty.GreaterThan(p.Qty) {
		deltaQty = p.Qty
	}
	p.AppliedExitQtyByOrder[orderKey] = prevApplied.Add(deltaQty)
	p.Qty = p.Qty.Sub(deltaQty)
	p.ExitRealizedProfit = p.ExitRealizedProfit.Add(realizedPnL)
	p.ExitFees = p.ExitFees.Add(fee)
	if exitReason != "" {
		p.LastExitReason = exitReason
	} else if orderExecSide != "" && p.LastExitReason == "" {
		p.LastExitReason = "STOP_LOSS"
	}

	if st.actor.adapter != nil && st.actor.adapter.IsSimulated() {
		// Mirror exchange wallet settlement cleanly for sim mode.
		if realizedPnL.IsZero() && avgPrice.GreaterThan(decimal.Zero) {
			if p.Side == model.SideLong {
				realizedPnL = avgPrice.Sub(p.EntryPrice).Mul(deltaQty)
			} else {
				realizedPnL = p.EntryPrice.Sub(avgPrice).Mul(deltaQty)
			}
		}
		st.walletBalance = st.walletBalance.Add(realizedPnL).Sub(fee)
	}

	if p.Qty.GreaterThan(decimal.Zero) {
		// Partial exit: keep position open and persist reduced qty.
		// If the tracked protective stop itself produced this partial fill, force re-arming for remaining qty.
		if s.StopPlan != nil &&
			((clientOrderID != "" && s.StopPlan.ClientAlgoID == clientOrderID) ||
				(exchangeOrderID != 0 && s.StopPlan.AlgoID == exchangeOrderID)) {
			s.StopPlan.Confirmed = false
			s.StopPlan.AlgoID = 0
			s.StopPlan.ProtectedQty = decimal.Zero
			if s.State != PosStateClosing {
				_ = s.transitionPosition(PosStateOpenUnprotected)
				st.scheduleStopSync(s, p.CurrentSLPrice, "PARTIAL_SL_REARM", false)
			}
		}
		st.recomputeUnrealizedPnL()
		st.persistPositionAsync(s)
		return
	}

	// Position fully closed.
	s.recordClosedOrder(clientOrderID, exchangeOrderID, now)
	reason := p.LastExitReason
	if reason == "" && s.PendingExit != nil && s.PendingExit.Reason != "" {
		reason = s.PendingExit.Reason
	}
	if reason == "" {
		reason = "CLOSED"
	}
	exitPrice := avgPrice
	if exitPrice.LessThanOrEqual(decimal.Zero) {
		exitPrice = p.LastMarkPrice
	}
	if exitPrice.LessThanOrEqual(decimal.Zero) {
		exitPrice = p.EntryPrice
	}
	grossPnL := p.ExitRealizedProfit
	if grossPnL.IsZero() && exitPrice.GreaterThan(decimal.Zero) {
		if p.Side == model.SideLong {
			grossPnL = exitPrice.Sub(p.EntryPrice).Mul(p.InitialQty)
		} else {
			grossPnL = p.EntryPrice.Sub(exitPrice).Mul(p.InitialQty)
		}
	}
	netPnL := grossPnL.Sub(p.EntryFee).Sub(p.ExitFees).Add(p.FundingPaid)

	var cancelAlgoID int64
	var cancelAlgoClientID string
	if s.StopPlan != nil && s.StopPlan.AlgoID != 0 {
		cancelAlgoID = s.StopPlan.AlgoID
		cancelAlgoClientID = s.StopPlan.ClientAlgoID
	}

	recCID := strings.TrimSpace(p.ClientOrderID)
	if recCID == "" {
		recCID = fmt.Sprintf("RECOV_%s_%d", p.Symbol, now.UnixMilli())
	}
	exitSL := p.InitialSLPrice
	if exitSL.LessThanOrEqual(decimal.Zero) {
		exitSL = p.CurrentSLPrice
	}
	rec := ClosedTradeEvent{
		ClientOrderID: recCID,
		Symbol:        p.Symbol,
		Side:          string(p.Side),
		StrategyID:    p.StrategyID,
		ConfigHash:    st.actor.cfg.ConfigHash,
		Qty:           p.InitialQty,
		EntryPrice:    p.EntryPrice,
		ExitPrice:     exitPrice,
		SLPrice:       exitSL,
		TPPrice:       p.TPPrice,
		NetPnL:        netPnL,
		ExitReason:    reason,
		OpenedAt:      p.OpenTime,
		ClosedAt:      now,
		MAE:           p.MaxMAE,
		MFE:           p.MaxMFE,
		SignalAuditID: p.SignalAuditID,
	}
	exitRef := p.CurrentSLPrice
	refSrc := "STOP_TRIGGER"
	if reason != "STOP_LOSS" && reason != "TRAILING_STOP" && p.LastMarkPrice.GreaterThan(decimal.Zero) {
		exitRef = p.LastMarkPrice
		refSrc = "MARK_PRICE"
	}
	st.emitSlippageAsync(p.Symbol, recCID, exchangeOrderID, p.StrategyID, p.Side,
		model.ExecSideForExit(p.Side), "EXIT", reason, "MARKET", refSrc, exitRef, exitPrice, p.InitialQty, now)
	lookupReq := ClosedTradeLookupRequest{
		Symbol:        p.Symbol,
		Side:          p.Side,
		StrategyID:    p.StrategyID,
		ClientOrderID: recCID,
		Qty:           p.InitialQty,
		EntryPrice:    p.EntryPrice,
		InitialSL:     p.InitialSLPrice,
		SLPrice:       p.CurrentSLPrice,
		TPPrice:       p.TPPrice,
		OpenTime:      p.OpenTime,
		ClosedAt:      now,
		EntryFee:      p.EntryFee,
		ExitRealized:  p.ExitRealizedProfit,
		ExitFee:       p.ExitFees,
		FundingPaid:   p.FundingPaid,
		MAE:           p.MaxMAE,
		MFE:           p.MaxMFE,
		SignalAuditID: p.SignalAuditID,
		ExitReason:    reason,
		TakerFeeRate:  st.actor.cfg.TakerFeeRate,
	}

	st.resetSymbolToIdle(s)
	st.recomputeUnrealizedPnL()
	st.evaluateAllBreakers(now)
	riskSnap := st.riskSnapshot()
	actor := st.actor
	isSim := actor.adapter != nil && actor.adapter.IsSimulated()

	actor.dispatchIO(func() {
		// Clean up any leftover protective stop on exchange.
		if cancelAlgoID != 0 && actor.adapter != nil {
			ctxC, cancelC := context.WithTimeout(context.Background(), 5*time.Second)
			_ = actor.adapter.CancelStopOrder(ctxC, rec.Symbol, cancelAlgoID, cancelAlgoClientID)
			cancelC()
		}
		// B9: Enrich closed trade PnL with funding income (live) or authoritative sim summary.
		if actor.adapter != nil {
			ctxP, cancelP := context.WithTimeout(context.Background(), 6*time.Second)
			if summary, sErr := actor.adapter.FetchClosedTradePnL(ctxP, lookupReq); sErr == nil && summary != nil {
				if summary.ExitPrice.GreaterThan(decimal.Zero) {
					rec.ExitPrice = summary.ExitPrice
				}
				if summary.HasNetPnL || !summary.NetPnL.IsZero() {
					rec.NetPnL = summary.NetPnL
				} else if !isSim && !summary.FundingPnL.IsZero() {
					rec.NetPnL = rec.NetPnL.Add(summary.FundingPnL)
				}
			}
			cancelP()
		}
		if actor.store != nil {
			store := actor.store
			actor.enqueueDB(func() {
				recErr := store.RecordTradeClose(context.Background(), rec, riskSnap)
				if recErr != nil {
					slog.Error("posactor: failed to record closed trade", "symbol", rec.Symbol, "cid", rec.ClientOrderID, "err", recErr)
					if actor.cfg.OnProtectionIncidentFn != nil {
						cb := actor.cfg.OnProtectionIncidentFn
						actor.dispatchIO(func() {
							cb(rec.Symbol, fmt.Sprintf("RecordTradeClose failed (%s): %v", rec.ClientOrderID, recErr))
						})
					}
					if isSim {
						return
					}
				}
				if !isSim {
					if delErr := store.DeletePosition(context.Background(), rec.Symbol); delErr != nil {
						slog.Error("posactor: failed to delete closed live position", "symbol", rec.Symbol, "err", delErr)
					}
				}
			})
		}
		if actor.cfg.OnCooldownRecordedFn != nil {
			actor.cfg.OnCooldownRecordedFn(rec.Symbol, rec.StrategyID, rec.ClosedAt, rec.ExitReason)
		}
		if actor.cfg.OnTradeClosedFn != nil {
			actor.cfg.OnTradeClosedFn(rec)
		}
	})
}

// UpdateStrategyTrailingSL updates a protective SL for strategy-managed trailing (e.g., SLV6 8h).
// Only permitted when the position is already Protected with confirmed qty >= position qty (P0-01).
func (a *Actor) UpdateStrategyTrailingSL(symbol, strategyID string, candSL, currentPrice decimal.Decimal) bool {
	if candSL.LessThanOrEqual(decimal.Zero) {
		return false
	}
	upSym := strings.ToUpper(strings.TrimSpace(symbol))
	scheduled := false
	a.callSync(func(st *actorState) {
		s := st.sym(upSym)
		if s.Position == nil || s.Position.Qty.LessThanOrEqual(decimal.Zero) {
			return
		}
		if strategyID != "" && s.Position.StrategyID != "" && s.Position.StrategyID != "UNKNOWN" &&
			!strings.EqualFold(s.Position.StrategyID, strategyID) {
			return
		}
		if currentPrice.GreaterThan(decimal.Zero) {
			s.Position.LastMarkPrice = currentPrice
		}
		scheduled = st.scheduleStopSync(s, candSL, "STRATEGY_TRAIL_SL", true)
	})
	if scheduled {
		a.maybeWaitSync()
	}
	return scheduled
}

// OnOrderUpdate processes an exchange ORDER_TRADE_UPDATE event through the single actor goroutine.
func (a *Actor) OnOrderUpdate(evt model.OrderTradeUpdateEvent) {
	a.applyOrderUpdate(evt)
	a.maybeWaitSync()
}

func (a *Actor) applyOrderUpdate(evt model.OrderTradeUpdateEvent) {
	now := a.now()
	a.callSync(func(st *actorState) {
		s := st.sym(evt.Symbol)
		// Reject duplicate terminal frames (P0.1).
		if s.isOrderAlreadyClosed(evt.ClientOrderID, evt.ExchangeOrderID) {
			return
		}

		// Case 1: Matches active/unknown/submitting entry order.
		if s.EntryOrder != nil &&
			((evt.ClientOrderID != "" && s.EntryOrder.ClientOrderID == evt.ClientOrderID) ||
				(evt.ExchangeOrderID != 0 && s.EntryOrder.ExchangeOrderID == evt.ExchangeOrderID)) {
			ord := s.EntryOrder
			if evt.ExchangeOrderID != 0 {
				ord.ExchangeOrderID = evt.ExchangeOrderID
			}
			fsmNext := orderLifecycleToFSM(evt.Status)
			if evt.CumFilledQty.GreaterThan(decimal.Zero) {
				st.applyEntryFill(s, ord, evt.CumFilledQty, evt.AvgPrice, evt.Commission, evt.IsMaker, fsmNext, now)
				return
			}
			if fsmNext.IsTerminal() {
				if !ord.State.IsTerminal() {
					ord.State = fsmNext
				}
				s.recordClosedOrder(ord.ClientOrderID, ord.ExchangeOrderID, now)
				st.emitOrderLifecycleAsync(ord, mapFSMToLifecycleString(fsmNext), mapFSMToLifecycleString(fsmNext), now)
				if a.store != nil {
					store := a.store
					cid := ord.ClientOrderID
					a.enqueueDB(func() { _ = store.DeleteEntryIntent(context.Background(), cid) })
				}
				if s.Position == nil {
					st.resetSymbolToIdle(s)
				} else {
					s.EntryOrder = nil
				}
				return
			}
			if CanTransitionOrder(ord.State, fsmNext) {
				ord.State = fsmNext
			}
			return
		}

		// Case 2: Exit fill for an open position (side must be opposite to position side!).
		if s.Position != nil && s.Position.Qty.GreaterThan(decimal.Zero) && evt.CumFilledQty.GreaterThan(decimal.Zero) {
			expectedExitSide := model.OppositeSide(s.Position.Side)
			if evt.OrderSide != "" && evt.OrderSide != expectedExitSide {
				// Stale/mismatched side frame (P0.1): NEVER reduce or cancel protection!
				return
			}
			reason := ""
			if s.StopPlan != nil && evt.ClientOrderID != "" && s.StopPlan.ClientAlgoID == evt.ClientOrderID {
				p := s.Position
				isProfitSideSL := p.EntryPrice.GreaterThan(decimal.Zero) && p.CurrentSLPrice.GreaterThan(decimal.Zero) &&
					((p.Side == model.SideLong && p.CurrentSLPrice.GreaterThanOrEqual(p.EntryPrice)) ||
						(p.Side == model.SideShort && p.CurrentSLPrice.LessThanOrEqual(p.EntryPrice)))
				switch protection.ProtectionTier(p.ProtectionTier) {
				case protection.Tier3TrailingRatchet:
					if isProfitSideSL {
						reason = "TRAILING_STOP"
					} else {
						reason = "STOP_LOSS"
					}
				case protection.Tier2ProfitLock:
					reason = "PROFIT_LOCK"
				case protection.Tier1BreakEven:
					reason = "BREAK_EVEN"
				default:
					if isProfitSideSL {
						reason = "TRAILING_STOP"
					} else {
						reason = "STOP_LOSS"
					}
				}
			} else if s.PendingExit != nil && s.PendingExit.Generation == s.Generation {
				reason = s.PendingExit.Reason
			}
			st.applyExitFill(s, evt.ClientOrderID, evt.ExchangeOrderID, evt.OrderSide, evt.CumFilledQty, evt.AvgPrice, evt.RealizedProfit, evt.Commission, reason, now)
			if evt.Status == model.StatusFilled || evt.Status == model.StatusCanceled || evt.Status == model.StatusExpired {
				s.recordClosedOrder(evt.ClientOrderID, evt.ExchangeOrderID, now)
			}
		}
	})
}

// OnAlgoStopUpdate processes an ALGO_UPDATE conditional stop event.
func (a *Actor) OnAlgoStopUpdate(evt model.AlgoOrderUpdateEvent) {
	status := strings.ToUpper(strings.TrimSpace(evt.AlgoStatus))
	a.callSync(func(st *actorState) {
		s := st.sym(evt.Symbol)
		if s.StopPlan == nil || s.Position == nil {
			return
		}
		if evt.AlgoID == 0 && evt.ClientAlgoID == "" {
			return
		}
		idMatches := (evt.AlgoID != 0 && s.StopPlan.AlgoID != 0 && evt.AlgoID == s.StopPlan.AlgoID) ||
			(evt.ClientAlgoID != "" && s.StopPlan.ClientAlgoID != "" && evt.ClientAlgoID == s.StopPlan.ClientAlgoID)
		if !idMatches {
			return
		}
		switch status {
		case "CANCELED", "EXPIRED", "REJECTED", "TRIGGERED", "FINISHED":
			s.StopPlan.Confirmed = false
			s.StopPlan.AlgoID = 0
			s.StopPlan.ProtectedQty = decimal.Zero
			if s.Position.Qty.GreaterThan(decimal.Zero) && s.State != PosStateClosing {
				_ = s.transitionPosition(PosStateOpenUnprotected)
			}
		case "NEW", "WORKING":
			if evt.AlgoID != 0 {
				s.StopPlan.AlgoID = evt.AlgoID
			}
			s.StopPlan.Confirmed = true
		}
	})
}

// OnAccountSnapshot updates wallet/available/unrealized equity and reconciles against exchange truth (Rule #4).
func (a *Actor) OnAccountSnapshot(snap AccountSnapshot) {
	a.applyAccountSnapshot(snap, 0)
}

func (a *Actor) applyAccountSnapshot(snap AccountSnapshot, refreshSeq uint64) {
	now := snap.EventTime.UTC()
	if snap.EventTime.IsZero() {
		now = a.now()
	}
	var repairSymbols []struct {
		sym string
		sl  decimal.Decimal
	}
	var closeOrphans []struct {
		sym  string
		side model.Side
		qty  decimal.Decimal
	}
	var vanishedSymbols []struct {
		sym string
		gen uint64
	}
	normPositions := make(map[string]ExchangePosition, len(snap.Positions))
	for sym, exPos := range snap.Positions {
		up := strings.ToUpper(strings.TrimSpace(sym))
		if up == "" {
			continue
		}
		exPos.Symbol = up
		normPositions[up] = exPos
	}
	a.callSync(func(st *actorState) {
		if refreshSeq > 0 {
			if refreshSeq < st.lastAppliedRefreshSeq {
				return
			}
			st.lastAppliedRefreshSeq = refreshSeq
		}
		if !snap.IsFullSnapshot && !snap.ExchangeEventTime.IsZero() {
			if !st.lastWSAccountTime.IsZero() && snap.ExchangeEventTime.Before(st.lastWSAccountTime) {
				return
			}
			st.lastWSAccountTime = snap.ExchangeEventTime
		}

		if snap.IsFullSnapshot {
			if snap.WalletBalance.GreaterThanOrEqual(decimal.Zero) {
				st.walletBalance = snap.WalletBalance
			}
			st.availableBalance = snap.AvailableBalance
			st.unrealizedPnL = snap.UnrealizedPnL
		} else {
			if snap.WalletBalance.GreaterThan(decimal.Zero) {
				st.walletBalance = snap.WalletBalance
			}
		}
		st.lastAccountUpdate = now

		reconcilePos := func(sym string, exPos ExchangePosition) {
			upSym := strings.ToUpper(strings.TrimSpace(sym))
			s := st.sym(upSym)
			if s.IgnoredOrphan {
				return
			}
			if exPos.Qty.LessThanOrEqual(decimal.Zero) {
				if !snap.IsFullSnapshot && s.Position != nil && s.Position.Qty.GreaterThan(decimal.Zero) && s.State != PosStateSubmitting {
					vanishedSymbols = append(vanishedSymbols, struct {
						sym string
						gen uint64
					}{upSym, s.Generation})
				}
				return
			}
			if s.Position == nil {
				if s.EntryOrder != nil && s.EntryOrder.Side == exPos.Side {
					ordStatus := OrderStateFilled
					if s.EntryOrder.TargetQty.GreaterThan(decimal.Zero) && exPos.Qty.LessThan(s.EntryOrder.TargetQty) {
						ordStatus = OrderStatePartiallyFilled
					}
					st.applyEntryFill(s, s.EntryOrder, exPos.Qty, exPos.EntryPrice, decimal.Zero, false, ordStatus, now)
					return
				}
				// Unmanaged live position spotted on exchange: honor OrphanPolicy.
				if a.cfg.OrphanPolicy == "IGNORE" {
					s.IgnoredOrphan = true
					return
				}
				fbSL := fallbackStopPrice(exPos.Side, exPos.EntryPrice)
				s.Generation++
				s.Position = &PositionRecord{
					Symbol:                upSym,
					Side:                  exPos.Side,
					StrategyID:            "UNKNOWN",
					Generation:            s.Generation,
					Qty:                   exPos.Qty,
					InitialQty:            exPos.Qty,
					EntryPrice:            exPos.EntryPrice,
					InitialSLPrice:        fbSL,
					CurrentSLPrice:        fbSL,
					PeakPrice:             exPos.EntryPrice,
					LastMarkPrice:         exPos.EntryPrice,
					MarkUpdatedAt:         now,
					OpenTime:              now,
					UnrealizedPnL:         exPos.UnrealizedPnL,
					AppliedExitQtyByOrder: make(map[string]decimal.Decimal),
				}
				_ = s.transitionPosition(PosStateOpenUnprotected)
				if a.cfg.OrphanPolicy == "CLOSE_IMMEDIATELY" {
					closeOrphans = append(closeOrphans, struct {
						sym  string
						side model.Side
						qty  decimal.Decimal
					}{upSym, exPos.Side, exPos.Qty})
				} else {
					repairSymbols = append(repairSymbols, struct {
						sym string
						sl  decimal.Decimal
					}{upSym, fbSL})
				}
				return
			}

			s.Position.UnrealizedPnL = exPos.UnrealizedPnL
			if s.Position.Side != exPos.Side {
				if a.cfg.OrphanPolicy == "IGNORE" {
					s.IgnoredOrphan = true
					return
				}
				// Side flipped on exchange! Bump generation and clear stale PendingExit/StopPlan.
				fbSL := fallbackStopPrice(exPos.Side, exPos.EntryPrice)
				s.Generation++
				s.PendingExit = nil
				s.StopPlan = nil
				s.Position = &PositionRecord{
					Symbol:                upSym,
					Side:                  exPos.Side,
					StrategyID:            "UNKNOWN",
					Generation:            s.Generation,
					Qty:                   exPos.Qty,
					InitialQty:            exPos.Qty,
					EntryPrice:            exPos.EntryPrice,
					InitialSLPrice:        fbSL,
					CurrentSLPrice:        fbSL,
					PeakPrice:             exPos.EntryPrice,
					LastMarkPrice:         exPos.EntryPrice,
					MarkUpdatedAt:         now,
					OpenTime:              now,
					UnrealizedPnL:         exPos.UnrealizedPnL,
					AppliedExitQtyByOrder: make(map[string]decimal.Decimal),
				}
				_ = s.transitionPosition(PosStateOpenUnprotected)
				if a.cfg.OrphanPolicy == "CLOSE_IMMEDIATELY" {
					closeOrphans = append(closeOrphans, struct {
						sym  string
						side model.Side
						qty  decimal.Decimal
					}{upSym, exPos.Side, exPos.Qty})
				} else {
					repairSymbols = append(repairSymbols, struct {
						sym string
						sl  decimal.Decimal
					}{upSym, fbSL})
				}
			} else if !s.Position.Qty.Equal(exPos.Qty) {
				s.Position.Qty = exPos.Qty
				if exPos.EntryPrice.GreaterThan(decimal.Zero) {
					s.Position.EntryPrice = exPos.EntryPrice
				}
				if s.State != PosStateClosing && (s.StopPlan == nil || s.StopPlan.ProtectedQty.LessThan(exPos.Qty)) {
					_ = s.transitionPosition(PosStateOpenUnprotected)
					repairSymbols = append(repairSymbols, struct {
						sym string
						sl  decimal.Decimal
					}{upSym, s.Position.CurrentSLPrice})
				}
			}
		}

		for sym, exPos := range normPositions {
			reconcilePos(sym, exPos)
		}

		if snap.IsFullSnapshot {
			for sym, s := range st.symbols {
				if s.Position == nil || s.Position.Qty.LessThanOrEqual(decimal.Zero) || s.State == PosStateSubmitting {
					continue
				}
				if exPos, ok := normPositions[sym]; !ok || exPos.Qty.LessThanOrEqual(decimal.Zero) {
					vanishedSymbols = append(vanishedSymbols, struct {
						sym string
						gen uint64
					}{sym, s.Generation})
				}
			}
		} else {
			// Partial WS ACCOUNT_UPDATE: recompute aggregate uPnL from open positions to prevent double-counting closed uPnL.
			totalUPnL := decimal.Zero
			for _, s := range st.symbols {
				if s.Position != nil && s.Position.Qty.GreaterThan(decimal.Zero) {
					totalUPnL = totalUPnL.Add(s.Position.UnrealizedPnL)
				}
			}
			st.unrealizedPnL = totalUPnL
		}

		st.evaluateAllBreakers(now)
	})
	for _, r := range repairSymbols {
		a.callSync(func(st *actorState) {
			s := st.sym(r.sym)
			st.scheduleStopSync(s, r.sl, "ACCOUNT_RECONCILE_REPAIR", false)
		})
	}
	for _, o := range closeOrphans {
		a.ClosePositionByStrategy(o.sym, "", "ORPHAN_CLOSE_POLICY", decimal.Zero, now)
	}
	for _, v := range vanishedSymbols {
		a.verifyAndRecoverVanishedPosition(v.sym, v.gen, now)
	}
	a.maybeWaitSync()
}

func (a *Actor) verifyAndRecoverVanishedPosition(symbol string, opGen uint64, now time.Time) {
	if a.adapter == nil {
		return
	}
	a.dispatchIO(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 6*time.Second)
		zero, err := a.adapter.ConfirmPositionZero(ctx, symbol)
		cancel()
		if err != nil || !zero {
			return
		}
		var cancelAlgoID int64
		var cancelAlgoCID string
		var rec ClosedTradeEvent
		var lookupReq ClosedTradeLookupRequest
		var riskSnap RiskStateSnapshot
		var closed bool
		a.callSync(func(st *actorState) {
			s := st.sym(symbol)
			if s.Generation != opGen || s.Position == nil || s.Position.Qty.LessThanOrEqual(decimal.Zero) {
				return
			}
			p := s.Position
			if s.StopPlan != nil && s.StopPlan.AlgoID != 0 {
				cancelAlgoID = s.StopPlan.AlgoID
				cancelAlgoCID = s.StopPlan.ClientAlgoID
			}
			reason := p.LastExitReason
			if reason == "" && s.PendingExit != nil && s.PendingExit.Reason != "" {
				reason = s.PendingExit.Reason
			}
			if reason == "" {
				reason = "EXCHANGE_CLOSED"
			}
			exitPrice := p.LastMarkPrice
			if exitPrice.LessThanOrEqual(decimal.Zero) {
				exitPrice = p.EntryPrice
			}
			gross := p.ExitRealizedProfit
			if gross.IsZero() && exitPrice.GreaterThan(decimal.Zero) {
				if p.Side == model.SideLong {
					gross = exitPrice.Sub(p.EntryPrice).Mul(p.InitialQty)
				} else {
					gross = p.EntryPrice.Sub(exitPrice).Mul(p.InitialQty)
				}
			}
			recCID := strings.TrimSpace(p.ClientOrderID)
			if recCID == "" {
				recCID = fmt.Sprintf("RECOV_%s_%d", p.Symbol, now.UnixMilli())
			}
			exitSL := p.InitialSLPrice
			if exitSL.LessThanOrEqual(decimal.Zero) {
				exitSL = p.CurrentSLPrice
			}
			rec = ClosedTradeEvent{
				ClientOrderID: recCID,
				Symbol:        p.Symbol,
				Side:          string(p.Side),
				StrategyID:    p.StrategyID,
				ConfigHash:    a.cfg.ConfigHash,
				Qty:           p.InitialQty,
				EntryPrice:    p.EntryPrice,
				ExitPrice:     exitPrice,
				SLPrice:       exitSL,
				TPPrice:       p.TPPrice,
				NetPnL:        gross.Sub(p.EntryFee).Sub(p.ExitFees).Add(p.FundingPaid),
				ExitReason:    reason,
				OpenedAt:      p.OpenTime,
				ClosedAt:      now,
				MAE:           p.MaxMAE,
				MFE:           p.MaxMFE,
				SignalAuditID: p.SignalAuditID,
			}
			lookupReq = ClosedTradeLookupRequest{
				Symbol:        p.Symbol,
				Side:          p.Side,
				StrategyID:    p.StrategyID,
				ClientOrderID: recCID,
				Qty:           p.InitialQty,
				EntryPrice:    p.EntryPrice,
				InitialSL:     p.InitialSLPrice,
				SLPrice:       p.CurrentSLPrice,
				TPPrice:       p.TPPrice,
				OpenTime:      p.OpenTime,
				ClosedAt:      now,
				EntryFee:      p.EntryFee,
				ExitRealized:  p.ExitRealizedProfit,
				ExitFee:       p.ExitFees,
				FundingPaid:   p.FundingPaid,
				MAE:           p.MaxMAE,
				MFE:           p.MaxMFE,
				SignalAuditID: p.SignalAuditID,
				ExitReason:    reason,
				TakerFeeRate:  a.cfg.TakerFeeRate,
			}
			st.resetSymbolToIdle(s)
			st.recomputeUnrealizedPnL()
			st.evaluateAllBreakers(now)
			riskSnap = st.riskSnapshot()
			closed = true
		})
		if !closed {
			return
		}
		if cancelAlgoID != 0 {
			ctxC, cancelC := context.WithTimeout(context.Background(), 5*time.Second)
			_ = a.adapter.CancelStopOrder(ctxC, symbol, cancelAlgoID, cancelAlgoCID)
			cancelC()
		}
		ctxP, cancelP := context.WithTimeout(context.Background(), 6*time.Second)
		if summary, sErr := a.adapter.FetchClosedTradePnL(ctxP, lookupReq); sErr == nil && summary != nil {
			if summary.ExitPrice.GreaterThan(decimal.Zero) {
				rec.ExitPrice = summary.ExitPrice
			}
			if summary.HasNetPnL || !summary.NetPnL.IsZero() {
				rec.NetPnL = summary.NetPnL
			} else if !summary.FundingPnL.IsZero() {
				rec.NetPnL = rec.NetPnL.Add(summary.FundingPnL)
			}
			if !summary.ClosedAt.IsZero() {
				rec.ClosedAt = summary.ClosedAt
			}
		}
		cancelP()
		if a.store != nil {
			store := a.store
			isSim := a.adapter.IsSimulated()
			a.enqueueDB(func() {
				recErr := store.RecordTradeClose(context.Background(), rec, riskSnap)
				if recErr != nil {
					slog.Error("posactor: failed to record vanished trade close", "symbol", rec.Symbol, "err", recErr)
					if isSim {
						return
					}
				}
				if !isSim {
					_ = store.DeletePosition(context.Background(), rec.Symbol)
				}
			})
		}
		if a.cfg.OnCooldownRecordedFn != nil {
			a.cfg.OnCooldownRecordedFn(rec.Symbol, rec.StrategyID, rec.ClosedAt, rec.ExitReason)
		}
		if a.cfg.OnTradeClosedFn != nil {
			a.cfg.OnTradeClosedFn(rec)
		}
	})
}

// OnRealtimeTick updates mark/MAE/MFE/breakers/trailing and drives SimExchangeAdapter when running in dry-run.
func (a *Actor) OnRealtimeTick(symbol string, bestBid, bestAsk, markPrice, tradePrice, tradeQty float64, isBuyerMaker bool, now time.Time) {
	if now.IsZero() {
		now = a.now()
	}
	upSym := strings.ToUpper(strings.TrimSpace(symbol))

	// Drive simulated exchange first so fills and STOP_MARKET triggers flow through the EXACT SAME actor event handlers!
	if sim, ok := a.adapter.(*SimExchangeAdapter); ok {
		evts := sim.OnTick(upSym, bestBid, bestAsk, markPrice, tradePrice, tradeQty, isBuyerMaker, now)
		for _, se := range evts.StopUpdates {
			a.OnAlgoStopUpdate(se)
		}
		for _, oe := range evts.OrderUpdates {
			a.applyOrderUpdate(oe)
		}
		if len(evts.OrderUpdates) > 0 || len(evts.StopUpdates) > 0 {
			a.maybeWaitSync()
		}
	}

	if !isFinitePositive(markPrice) && !isFinitePositive(tradePrice) {
		return
	}
	refPrice := markPrice
	if !isFinitePositive(refPrice) {
		refPrice = tradePrice
	}

	a.callSync(func(st *actorState) {
		s := st.sym(upSym)
		if s.Position == nil || s.Position.Qty.LessThanOrEqual(decimal.Zero) {
			return
		}
		p := s.Position
		mp := decimal.NewFromFloat(refPrice)
		p.LastMarkPrice = mp
		p.MarkUpdatedAt = now
		if p.PeakPrice.IsZero() {
			p.PeakPrice = p.EntryPrice
		}
		if p.Side == model.SideLong {
			if mp.GreaterThan(p.PeakPrice) {
				p.PeakPrice = mp
			}
			if p.EntryPrice.GreaterThan(decimal.Zero) {
				movePct := mp.Sub(p.EntryPrice).Div(p.EntryPrice).InexactFloat64() * 100.0
				if movePct > p.MaxMFE {
					p.MaxMFE = movePct
				}
				if movePct < 0 && -movePct > p.MaxMAE {
					p.MaxMAE = -movePct
				}
			}
		} else {
			if mp.LessThan(p.PeakPrice) {
				p.PeakPrice = mp
			}
			if p.EntryPrice.GreaterThan(decimal.Zero) {
				movePct := p.EntryPrice.Sub(mp).Div(p.EntryPrice).InexactFloat64() * 100.0
				if movePct > p.MaxMFE {
					p.MaxMFE = movePct
				}
				if movePct < 0 && -movePct > p.MaxMAE {
					p.MaxMAE = -movePct
				}
			}
		}

		st.recomputeUnrealizedPnL()
		st.evaluateAllBreakers(now)

		// SSOT trailing/BE protection evaluation.
		baseProt := protection.ProtectionConfig{
			TrailingEnabled:       a.cfg.TrailingEnabled,
			ChandelierTrailing:    a.cfg.ChandelierTrailing,
			TrailingActivateATR:   a.cfg.TrailingActivateATR,
			TrailingDistanceATR:   a.cfg.TrailingDistanceATR,
			MinBreakEvenOffsetPct: a.cfg.MinBreakEvenOffsetPct,
			TakerFeeRate:          decimal.NewFromFloat(a.cfg.TakerFeeRate),
			SlippageRate:          decimal.NewFromFloat(a.cfg.SlippageRate),
		}
		effProt := protection.ResolveProtectionConfig(baseProt, a.cfg.StrategyExitProfiles, p.StrategyID)
		var tickSize decimal.Decimal
		if a.cfg.GetExchangeFilterFn != nil {
			if f, ok := a.cfg.GetExchangeFilterFn(upSym); ok {
				tickSize = f.TickSize
			}
		}
		dec := protection.EvaluatePositionProtection(protection.PositionSnapshot{
			Symbol:         upSym,
			Side:           p.Side,
			EntryPrice:     p.EntryPrice,
			CurrentSLPrice: p.CurrentSLPrice,
			InitialSLPrice: p.InitialSLPrice,
			PeakPrice:      p.PeakPrice,
			ATRAtEntry:     p.ATRAtEntry,
			ProtectionTier: protection.ProtectionTier(p.ProtectionTier),
			TickSize:       tickSize,
		}, mp, effProt)
		if dec.ShouldUpdate {
			isSim := a.adapter != nil && a.adapter.IsSimulated()
			tierUpgrade := int(dec.NewTier) > p.ProtectionTier
			throttled := false
			if !isSim && !tierUpgrade && s.StopPlan != nil {
				if !s.StopPlan.LastTrailAt.IsZero() && now.Sub(s.StopPlan.LastTrailAt) < 3*time.Second {
					throttled = true
				}
				if !throttled && p.ATRAtEntry.GreaterThan(decimal.Zero) && s.StopPlan.StopPrice.GreaterThan(decimal.Zero) {
					minStep := p.ATRAtEntry.Mul(decimal.NewFromFloat(0.05))
					if dec.NewSLPrice.Sub(s.StopPlan.StopPrice).Abs().LessThan(minStep) {
						throttled = true
					}
				}
			}
			if throttled {
				return
			}
			if s.StopPlan != nil && tierUpgrade {
				s.StopPlan.TargetTier = int(dec.NewTier)
			}
			if st.scheduleStopSync(s, dec.NewSLPrice, dec.TriggerReason, true) {
				if s.StopPlan != nil {
					s.StopPlan.LastTrailAt = now
					if tierUpgrade {
						s.StopPlan.TargetTier = int(dec.NewTier)
					}
				}
			} else if s.StopPlan != nil && (s.StopPlan.InFlight || !s.StopPlan.Confirmed) {
				if best, ch := TightenStopPrice(p.Side, s.StopPlan.PendingSLPrice, dec.NewSLPrice); ch {
					s.StopPlan.PendingSLPrice = best
					s.StopPlan.PendingReason = dec.TriggerReason
				}
				if tierUpgrade && int(dec.NewTier) > s.StopPlan.TargetTier {
					s.StopPlan.TargetTier = int(dec.NewTier)
				}
			}
		}
	})
	a.maybeWaitSync()
}

// ApplyFundingTick settles periodic funding on SimExchangeAdapter and mirrors cashflow into actor state.
func (a *Actor) ApplyFundingTick(symbol string, markPrice, fundingRate float64, now time.Time) {
	sim, ok := a.adapter.(*SimExchangeAdapter)
	if !ok {
		return
	}
	delta, ep, applied := sim.ApplyFundingTick(symbol, markPrice, fundingRate, now)
	if !applied {
		return
	}
	a.callSync(func(st *actorState) {
		s := st.sym(symbol)
		if s.Position == nil {
			return
		}
		s.Position.FundingPaid = s.Position.FundingPaid.Add(delta)
		s.Position.LastFundingEpoch = ep
		st.walletBalance = st.walletBalance.Add(delta)
		st.evaluateAllBreakers(now)
		st.persistPositionAsync(s)
	})
}

// CheckTimeouts handles Rule #2 unknown-order polling, LIMIT TTL expiry, stop repairs,
// max holding/stale-loss time-stops, and durable PendingExit retries.
func (a *Actor) CheckTimeouts(now time.Time) {
	if now.IsZero() {
		now = a.now()
	}
	type orderAction struct {
		sym   string
		gen   uint64
		cid   string
		eid   int64
		query bool
	}
	type closeRetry struct {
		sym    string
		gen    uint64
		side   model.Side
		qty    decimal.Decimal
		ref    decimal.Decimal
		reason string
	}
	var orderActions []orderAction
	var closeRetries []closeRetry

	a.callSync(func(st *actorState) {
		dailyHit, weeklyHit, peakHit := st.evaluateAllBreakers(now)
		breakerTripped := st.recoveryFailed || dailyHit || weeklyHit || peakHit
		for _, s := range st.symbols {
			// 1. Unknown orders -> poll QueryOrder (Rule #2).
			if s.EntryOrder != nil && s.EntryOrder.State == OrderStateUnknown {
				if now.Sub(s.EntryOrder.LastQueryAt) >= 5*time.Second || s.EntryOrder.LastQueryAt.IsZero() {
					s.EntryOrder.LastQueryAt = now
					orderActions = append(orderActions, orderAction{
						sym:   s.Symbol,
						gen:   s.Generation,
						cid:   s.EntryOrder.ClientOrderID,
						eid:   s.EntryOrder.ExchangeOrderID,
						query: true,
					})
				}
			}
			// 2. Expired resting LIMIT orders (or any breaker trip) -> cancel via adapter (P0.2: keep tracking until confirmed!).
			if s.EntryOrder != nil && (s.EntryOrder.State == OrderStateActive || s.EntryOrder.State == OrderStatePartiallyFilled) {
				ttl := s.EntryOrder.LimitTTL
				if ttl <= 0 {
					ttl = a.cfg.LimitOrderTimeout
				}
				if ((ttl > 0 && now.Sub(s.EntryOrder.CreatedAt) >= ttl) || breakerTripped) && !s.EntryOrder.CancelRequested {
					s.EntryOrder.CancelRequested = true
					orderActions = append(orderActions, orderAction{
						sym:   s.Symbol,
						gen:   s.Generation,
						cid:   s.EntryOrder.ClientOrderID,
						eid:   s.EntryOrder.ExchangeOrderID,
						query: false,
					})
				}
			}
			// 3. Unprotected open position -> schedule stop repair with exponential backoff (A8).
			if s.Position != nil && s.Position.Qty.GreaterThan(decimal.Zero) && s.State == PosStateOpenUnprotected {
				canRepair := true
				if s.StopPlan != nil && s.StopPlan.RetryCount > 0 && !s.StopPlan.LastAttemptAt.IsZero() {
					backoff := 2 * time.Second
					if s.StopPlan.RetryCount == 2 {
						backoff = 5 * time.Second
					} else if s.StopPlan.RetryCount >= 3 {
						backoff = 10 * time.Second
					}
					if now.Sub(s.StopPlan.LastAttemptAt) < backoff {
						canRepair = false
					}
				}
				if canRepair {
					st.scheduleStopSync(s, s.Position.CurrentSLPrice, "WATCHDOG_REPAIR", false)
				}
			}
			// 4. Time stops -> durable PendingExit.
			if s.Position != nil && s.Position.Qty.GreaterThan(decimal.Zero) && s.PendingExit == nil {
				p := s.Position
				maxHold := protection.ResolveMaxHoldingDuration(a.cfg.MaxHoldingDuration, a.cfg.StrategyExitProfiles, p.StrategyID)
				staleLoss := protection.ResolveStaleLossExitDuration(a.cfg.StaleLossExitDuration, a.cfg.StrategyExitProfiles, p.StrategyID)
				if maxHold > 0 && !p.OpenTime.IsZero() && now.Sub(p.OpenTime) >= maxHold {
					st.setPendingExitLocked(s, "TIME_STOP_MAX_HOLDING", p.StrategyID, p.LastMarkPrice, now)
				} else if staleLoss > 0 && !p.OpenTime.IsZero() && now.Sub(p.OpenTime) >= staleLoss {
					markFresh := a.cfg.MaxMarkStaleness <= 0 || (!p.MarkUpdatedAt.IsZero() && now.Sub(p.MarkUpdatedAt) <= a.cfg.MaxMarkStaleness)
					if markFresh && p.LastMarkPrice.GreaterThan(decimal.Zero) && p.EntryPrice.GreaterThan(decimal.Zero) {
						losing := (p.Side == model.SideLong && p.LastMarkPrice.LessThan(p.EntryPrice)) ||
							(p.Side == model.SideShort && p.LastMarkPrice.GreaterThan(p.EntryPrice))
						if losing {
							st.setPendingExitLocked(s, "TIME_STOP_STALE_LOSS", p.StrategyID, p.LastMarkPrice, now)
						}
					}
				}
			}
			// 5. Retry due durable PendingExit (P0-02).
			if s.PendingExit != nil && s.Position != nil && s.PendingExit.Generation == s.Generation &&
				!s.PendingExit.InFlight && (s.PendingExit.NextRetryAt.IsZero() || !now.Before(s.PendingExit.NextRetryAt)) {
				s.PendingExit.InFlight = true
				s.PendingExit.Attempts++
				closeRetries = append(closeRetries, closeRetry{
					sym:    s.Symbol,
					gen:    s.Generation,
					side:   s.Position.Side,
					qty:    s.Position.Qty,
					ref:    s.Position.LastMarkPrice,
					reason: s.PendingExit.Reason,
				})
			}
		}
	})

	for _, oa := range orderActions {
		if oa.query {
			a.resolveUnknownOrder(oa.sym, oa.gen, oa.cid, oa.eid)
		} else {
			a.cancelExpiredEntry(oa.sym, oa.gen, oa.cid, oa.eid)
		}
	}
	for _, cr := range closeRetries {
		a.dispatchPendingExit(cr.sym, cr.gen, cr.side, cr.qty, cr.ref, cr.reason)
	}
	a.maybeWaitSync()
}

func (a *Actor) resolveUnknownOrder(symbol string, opGen uint64, clientOrderID string, exchangeOrderID int64) {
	if a.adapter == nil {
		return
	}
	a.dispatchIO(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 6*time.Second)
		qRes, qErr := a.adapter.QueryOrder(ctx, symbol, exchangeOrderID, clientOrderID)
		cancel()
		if !qRes.Uncertain && !qRes.Found {
			a.callSync(func(st *actorState) {
				s := st.sym(symbol)
				if s.Generation != opGen || s.EntryOrder == nil || s.EntryOrder.ClientOrderID != clientOrderID {
					return
				}
				if s.EntryOrder.EntryOrderType == "MARKET" {
					// A4: -2013 on MARKET stays UNKNOWN for bounded retries (3 checks and >=20s).
					s.EntryOrder.UnknownNotFoundCount++
					if s.EntryOrder.UnknownNotFoundCount < 3 || a.now().Sub(s.EntryOrder.CreatedAt) < 20*time.Second {
						return
					}
				}
				_ = s.transitionOrder(OrderStateCanceled)
				s.recordClosedOrder(clientOrderID, exchangeOrderID, a.now())
				st.resetSymbolToIdle(s)
				if a.store != nil {
					store := a.store
					a.enqueueDB(func() { _ = store.DeleteEntryIntent(context.Background(), clientOrderID) })
				}
			})
			return
		}
		if qErr != nil || qRes.Uncertain {
			// Keep UNKNOWN until confirmed resolved!
			return
		}
		a.applyOrderUpdate(model.OrderTradeUpdateEvent{
			ClientOrderID:   qRes.ClientOrderID,
			ExchangeOrderID: qRes.ExchangeOrderID,
			Symbol:          symbol,
			OrderSide:       qRes.Side,
			Status:          qRes.Status,
			CumFilledQty:    qRes.ExecutedQty,
			AvgPrice:        qRes.AvgPrice,
		})
	})
}

func (a *Actor) cancelExpiredEntry(symbol string, opGen uint64, clientOrderID string, exchangeOrderID int64) {
	if a.adapter == nil {
		return
	}
	a.dispatchIO(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 6*time.Second)
		cRes, cErr := a.adapter.CancelOrder(ctx, symbol, exchangeOrderID, clientOrderID)
		cancel()
		if cErr != nil || cRes.Uncertain {
			// P0.2: Never forget tracking on ambiguous cancel failure!
			a.callSync(func(st *actorState) {
				s := st.sym(symbol)
				if s.Generation == opGen && s.EntryOrder != nil && s.EntryOrder.ClientOrderID == clientOrderID {
					s.EntryOrder.CancelRequested = false
				}
			})
			return
		}
		if !cRes.Uncertain && !cRes.Found {
			a.callSync(func(st *actorState) {
				s := st.sym(symbol)
				if s.Generation != opGen || s.EntryOrder == nil || s.EntryOrder.ClientOrderID != clientOrderID {
					return
				}
				_ = s.transitionOrder(OrderStateCanceled)
				st.emitOrderLifecycleAsync(s.EntryOrder, "CANCELED", "NOT_FOUND_ON_CANCEL", a.now())
				s.recordClosedOrder(clientOrderID, exchangeOrderID, a.now())
				if s.Position == nil {
					st.resetSymbolToIdle(s)
				} else {
					s.EntryOrder = nil
				}
				if a.store != nil {
					store := a.store
					a.enqueueDB(func() { _ = store.DeleteEntryIntent(context.Background(), clientOrderID) })
				}
			})
			return
		}
		if cRes.Found {
			if cRes.Status == model.StatusNew || cRes.Status == model.StatusPendingNew {
				// Still alive on exchange (e.g. -2011 race resolved via QueryOrder returning NEW) — retain!
				a.callSync(func(st *actorState) {
					s := st.sym(symbol)
					if s.Generation == opGen && s.EntryOrder != nil && s.EntryOrder.ClientOrderID == clientOrderID {
						s.EntryOrder.CancelRequested = false
						if CanTransitionOrder(s.EntryOrder.State, OrderStateActive) {
							s.EntryOrder.State = OrderStateActive
						}
					}
				})
				return
			}
			a.applyOrderUpdate(model.OrderTradeUpdateEvent{
				ClientOrderID:   clientOrderID,
				ExchangeOrderID: cRes.ExchangeOrderID,
				Symbol:          symbol,
				OrderSide:       cRes.Side,
				Status:          cRes.Status,
				CumFilledQty:    cRes.ExecutedQty,
				AvgPrice:        cRes.AvgPrice,
			})
			if cRes.Status == model.StatusPartiallyFilled {
				a.callSync(func(st *actorState) {
					s := st.sym(symbol)
					if s.Generation == opGen && s.EntryOrder != nil && s.EntryOrder.ClientOrderID == clientOrderID {
						s.EntryOrder.CancelRequested = false
					}
				})
			}
		}
	})
}

// BootReconcile implements Rule #5: every startup reconciles persisted state against exchange ground truth,
// repairs missing/under-qty stops, sweeps flat orphan bot stops, and ONLY THEN unblocks new entries.
func (a *Actor) BootReconcile(ctx context.Context) error {
	now := a.now()
	var storedPositions []PersistedPosition
	var storedIntents []storage.StoredLiveEntryIntent

	if a.store != nil {
		var err error
		storedPositions, err = a.store.LoadPositions(ctx)
		if err != nil {
			a.LatchRiskStateRecoveryFailure(fmt.Sprintf("boot_load_positions: %v", err))
			return err
		}
		storedIntents, err = a.store.LoadEntryIntents(ctx)
		if err != nil {
			a.LatchRiskStateRecoveryFailure(fmt.Sprintf("boot_load_entry_intents: %v", err))
			return err
		}
	}

	if a.adapter == nil {
		a.callSync(func(st *actorState) { st.bootReconciled = true })
		return nil
	}

	acct, acctErr := a.adapter.FetchAccountSnapshot(ctx)
	if acctErr != nil {
		a.LatchRiskStateRecoveryFailure(fmt.Sprintf("boot_fetch_account: %v", acctErr))
		return acctErr
	}
	openOrders, ordErr := a.adapter.FetchOpenOrders(ctx, "")
	if ordErr != nil {
		a.LatchRiskStateRecoveryFailure(fmt.Sprintf("boot_fetch_open_orders: %v", ordErr))
		return ordErr
	}
	openStops, stopErr := a.adapter.FetchOpenStops(ctx, "")
	if stopErr != nil {
		a.LatchRiskStateRecoveryFailure(fmt.Sprintf("boot_fetch_open_stops: %v", stopErr))
		return stopErr
	}

	storedBySym := make(map[string]PersistedPosition, len(storedPositions))
	for _, sp := range storedPositions {
		storedBySym[strings.ToUpper(sp.Symbol)] = sp
	}
	latestIntentBySymSide := make(map[string]storage.StoredLiveEntryIntent, len(storedIntents))
	for _, it := range storedIntents {
		if !it.CreatedAt.IsZero() && now.Sub(it.CreatedAt) > 24*time.Hour {
			continue
		}
		k := strings.ToUpper(it.Symbol) + "|" + strings.ToUpper(it.Side)
		prev, ok := latestIntentBySymSide[k]
		if !ok || it.CreatedAt.After(prev.CreatedAt) {
			latestIntentBySymSide[k] = it
		}
	}
	stopsBySym := make(map[string][]OpenStopInfo)
	for _, osInfo := range openStops {
		if !isStopLossOrderType(osInfo.OrderType) {
			continue
		}
		stopsBySym[strings.ToUpper(osInfo.Symbol)] = append(stopsBySym[strings.ToUpper(osInfo.Symbol)], osInfo)
	}

	var toRepair []struct {
		sym string
		sl  decimal.Decimal
	}
	var toClose []struct {
		sym    string
		side   model.Side
		qty    decimal.Decimal
		reason string
	}
	var toCancelStaleStops []struct {
		sym    string
		algoID int64
		cid    string
	}
	var toCancelAfterRepair []struct {
		sym    string
		algoID int64
		cid    string
	}
	var toCancelStaleEntries []struct {
		sym string
		gen uint64
		cid string
		eid int64
	}
	var offlineClosedPositions []PersistedPosition
	var toDeleteDBSyms []string
	var toDeleteIntents []string

	normAcctPos := make(map[string]ExchangePosition, len(acct.Positions))
	for sym, exPos := range acct.Positions {
		up := strings.ToUpper(strings.TrimSpace(sym))
		if up == "" {
			continue
		}
		exPos.Symbol = up
		normAcctPos[up] = exPos
	}

	a.callSync(func(st *actorState) {
		if acct.WalletBalance.GreaterThanOrEqual(decimal.Zero) {
			st.walletBalance = acct.WalletBalance
		}
		st.availableBalance = acct.AvailableBalance
		st.unrealizedPnL = acct.UnrealizedPnL
		st.lastAccountUpdate = now
		st.evaluateAllBreakers(now)

		// 1. Reconcile open exchange positions.
		for sym, exPos := range normAcctPos {
			if exPos.Qty.LessThanOrEqual(decimal.Zero) {
				continue
			}
			s := st.sym(sym)
			s.Generation++
			sp, hasStored := storedBySym[sym]
			matchedStored := false
			if hasStored {
				if okMatch, mismatch := storedPositionMatches(sp, exPos.Side, exPos.Qty, exPos.EntryPrice); okMatch {
					matchedStored = true
				} else {
					// Mismatch: NEVER inherit old SL / strategy / PendingExit!
					// Do NOT append sym to toDeleteDBSyms here, because persistPositionAsync below will UPSERT
					// the reconciled position and a later FIFO DeletePosition would delete it.
					slog.Warn("posactor: boot stored position mismatch; detaching stale metadata",
						"symbol", sym, "mismatch", mismatch)
					if sp.SLOrderID != 0 {
						toCancelStaleStops = append(toCancelStaleStops, struct {
							sym    string
							algoID int64
							cid    string
						}{sym, sp.SLOrderID, sp.SLClientAlgoID})
					}
				}
			}

			var stratID, cid, entryOrderType string
			var plannedSL, initSL, tpPrice, atr, entryFee, lastMark decimal.Decimal
			var initQty decimal.Decimal
			var openTime time.Time
			var sigID int64
			var tier int
			var mae, mfe float64
			var peakPrice, fundingPaid decimal.Decimal
			var lastFundEp int64
			var pendExit *PendingExitRecord

			if matchedStored {
				stratID = normalizeStrategyID(sp.StrategyID)
				cid = sp.ClientOrderID
				entryOrderType = sp.EntryOrderType
				plannedSL = sp.SLPrice
				initSL = sp.InitialSLPrice
				tpPrice = sp.TPPrice
				atr = sp.ATRAtEntry
				entryFee = sp.EntryFee
				lastMark = sp.LastMarkPrice
				initQty = sp.InitialQty
				if initQty.LessThan(exPos.Qty) {
					initQty = exPos.Qty
				}
				openTime = sp.OpenTime
				sigID = sp.SignalAuditID
				tier = sp.ProtectionTier
				mae = sp.MaxMAE
				mfe = sp.MaxMFE
				peakPrice = sp.PeakPrice
				fundingPaid = sp.FundingPaid
				lastFundEp = sp.LastFundingEpoch
				// Verify persisted PendingExit (must have exQty <= storedQty).
				if sp.PendingExitReason != "" && exPos.Qty.LessThanOrEqual(sp.Qty) {
					pendExit = &PendingExitRecord{
						Generation:    s.Generation,
						Symbol:        sym,
						Side:          exPos.Side,
						StrategyID:    normalizeStrategyID(sp.PendingExitStrategyID),
						ClientOrderID: sp.PendingExitClientOrderID,
						Qty:           exPos.Qty,
						EntryPrice:    exPos.EntryPrice,
						Reason:        sp.PendingExitReason,
						RequestedAt:   now,
					}
				}
			} else if it, okIt := latestIntentBySymSide[sym+"|"+string(exPos.Side)]; okIt {
				// A1: Recover strategy & planned SL from synchronous entry intent!
				stratID = normalizeStrategyID(it.StrategyID)
				cid = it.ClientOrderID
				entryOrderType = it.EntryOrderType
				plannedSL = it.SLPrice
				initSL = it.SLPrice
				tpPrice = it.TPPrice
				atr = it.ATRAtEntry
				initQty = exPos.Qty
				openTime = it.CreatedAt
				sigID = it.SignalAuditID
				toDeleteIntents = append(toDeleteIntents, it.ClientOrderID)
			} else {
				// Unmanaged orphan position.
				if a.cfg.OrphanPolicy == "IGNORE" {
					s.IgnoredOrphan = true
					if hasStored {
						toDeleteDBSyms = append(toDeleteDBSyms, sym)
					}
					continue
				}
				stratID = "UNKNOWN"
				initQty = exPos.Qty
				plannedSL = fallbackStopPrice(exPos.Side, exPos.EntryPrice)
				initSL = plannedSL
				openTime = now
				if a.cfg.OrphanPolicy == "CLOSE_IMMEDIATELY" {
					toClose = append(toClose, struct {
						sym    string
						side   model.Side
						qty    decimal.Decimal
						reason string
					}{sym, exPos.Side, exPos.Qty, "ORPHAN_CLOSE_POLICY"})
				}
			}

			if plannedSL.LessThanOrEqual(decimal.Zero) {
				plannedSL = fallbackStopPrice(exPos.Side, exPos.EntryPrice)
			}
			if peakPrice.LessThanOrEqual(decimal.Zero) {
				peakPrice = exPos.EntryPrice
			}
			if openTime.IsZero() {
				openTime = now
			}
			if lastMark.LessThanOrEqual(decimal.Zero) {
				lastMark = exPos.EntryPrice
			}
			s.Position = &PositionRecord{
				ClientOrderID:         cid,
				Symbol:                sym,
				Side:                  exPos.Side,
				StrategyID:            stratID,
				EntryOrderType:        entryOrderType,
				Generation:            s.Generation,
				Qty:                   exPos.Qty,
				InitialQty:            initQty,
				EntryPrice:            exPos.EntryPrice,
				EntryFee:              entryFee,
				InitialSLPrice:        initSL,
				CurrentSLPrice:        plannedSL,
				TPPrice:               tpPrice,
				ATRAtEntry:            atr,
				PeakPrice:             peakPrice,
				LastMarkPrice:         lastMark,
				MarkUpdatedAt:         now,
				OpenTime:              openTime,
				ProtectionTier:        tier,
				SignalAuditID:         sigID,
				MaxMAE:                mae,
				MaxMFE:                mfe,
				FundingPaid:           fundingPaid,
				LastFundingEpoch:      lastFundEp,
				UnrealizedPnL:         exPos.UnrealizedPnL,
				AppliedExitQtyByOrder: make(map[string]decimal.Decimal),
			}
			s.PendingExit = pendExit

			// Check if an alive exchange stop already covers this position (and whether it is tighter or looser than plannedSL).
			exitSide := model.OppositeSide(exPos.Side)
			var validStop *OpenStopInfo
			for i := range stopsBySym[sym] {
				osInfo := &stopsBySym[sym][i]
				if osInfo.Side == exitSide && !osInfo.ClosePosition && osInfo.Qty.GreaterThanOrEqual(exPos.Qty) {
					if validStop == nil || stopCoversOrTighter(exitSide, osInfo.TriggerPrice, validStop.TriggerPrice) {
						validStop = osInfo
					}
				}
			}
			// Cancel duplicate bot-managed stops on the same open symbol after verifying the best stop.
			// When no valid stop exists, defer cancelling under-qty bot stops until after BOOT_REPAIR succeeds
			// so place-new-before-cancel-old is strictly preserved.
			if validStop != nil {
				for _, osInfo := range stopsBySym[sym] {
					if osInfo.AlgoID != validStop.AlgoID && isBotManagedAlgoClientID(osInfo.ClientAlgoID) {
						toCancelStaleStops = append(toCancelStaleStops, struct {
							sym    string
							algoID int64
							cid    string
						}{sym, osInfo.AlgoID, osInfo.ClientAlgoID})
					}
				}
			} else {
				for _, osInfo := range stopsBySym[sym] {
					if isBotManagedAlgoClientID(osInfo.ClientAlgoID) {
						toCancelAfterRepair = append(toCancelAfterRepair, struct {
							sym    string
							algoID int64
							cid    string
						}{sym, osInfo.AlgoID, osInfo.ClientAlgoID})
					}
				}
			}
			if validStop != nil {
				isTightEnough := stopCoversOrTighter(exitSide, validStop.TriggerPrice, plannedSL)
				bestSL, _ := TightenStopPrice(exPos.Side, plannedSL, validStop.TriggerPrice)
				s.Position.CurrentSLPrice = bestSL
				s.StopPlan = &StopPlanRecord{
					Generation:     s.Generation,
					AlgoID:         validStop.AlgoID,
					ClientAlgoID:   validStop.ClientAlgoID,
					StopPrice:      validStop.TriggerPrice,
					ProtectedQty:   validStop.Qty,
					Confirmed:      true,
					LastVerifiedAt: now,
				}
				if pendExit != nil {
					s.State = PosStateClosing
				} else if isTightEnough {
					s.State = PosStateProtected
				} else {
					// Existing stop is looser than planned/persisted SL: tighten via place-new-before-cancel-old.
					s.State = PosStateOpenUnprotected
					toRepair = append(toRepair, struct {
						sym string
						sl  decimal.Decimal
					}{sym, bestSL})
				}
			} else {
				s.StopPlan = &StopPlanRecord{
					Generation: s.Generation,
				}
				if pendExit != nil {
					s.State = PosStateClosing
				} else {
					s.State = PosStateOpenUnprotected
					toRepair = append(toRepair, struct {
						sym string
						sl  decimal.Decimal
					}{sym, plannedSL})
				}
			}
			st.persistPositionAsync(s)
		}

		// 2. Clean up persisted positions that closed offline (recovering live PnL/ledger when available).
		for sym, sp := range storedBySym {
			if _, alive := normAcctPos[sym]; !alive {
				if !a.adapter.IsSimulated() {
					offlineClosedPositions = append(offlineClosedPositions, sp)
				} else {
					toDeleteDBSyms = append(toDeleteDBSyms, sym)
				}
			}
		}

		// 3. Reconcile open exchange entry orders owned by TRML (skip empty CID and manual non-TRML orders).
		activeOrderCIDs := make(map[string]bool)
		for _, oo := range openOrders {
			if oo.ReduceOnly || oo.ClientOrderID == "" || !model.IsTRMLClientOrderID(oo.ClientOrderID) {
				continue
			}
			sym := strings.ToUpper(oo.Symbol)
			s := st.sym(sym)
			activeOrderCIDs[oo.ClientOrderID] = true
			ordState := orderLifecycleToFSM(oo.Status)
			if s.EntryOrder == nil {
				// Never bump Generation when a position is already restored on this symbol (would invalidate PendingExit/StopPlan).
				if s.Position == nil {
					s.Generation++
				}
				ord := &OrderRecord{
					ClientOrderID:   oo.ClientOrderID,
					ExchangeOrderID: oo.OrderID,
					Symbol:          sym,
					Side:            oo.Side,
					StrategyID:      "UNKNOWN",
					EntryOrderType:  effectiveOrderType(oo.Type, "LIMIT"),
					State:           ordState,
					Generation:      s.Generation,
					TargetQty:       oo.OrigQty,
					FilledQty:       oo.ExecutedQty,
					LimitPrice:      oo.Price,
					RefPrice:        oo.Price,
					CreatedAt:       oo.CreatedAt,
				}
				if it, okIt := latestIntentBySymSide[sym+"|"+string(oo.Side)]; okIt && it.ClientOrderID == oo.ClientOrderID {
					ord.StrategyID = normalizeStrategyID(it.StrategyID)
					ord.SLPrice = it.SLPrice
					ord.InitialSLPrice = it.SLPrice
					ord.TPPrice = it.TPPrice
					ord.ATRAtEntry = it.ATRAtEntry
					ord.SignalAuditID = it.SignalAuditID
				}
				s.EntryOrder = ord
				if s.Position == nil {
					s.State = PosStateSubmitting
				}
			}
			if a.cfg.LimitOrderTimeout > 0 && !oo.CreatedAt.IsZero() && now.Sub(oo.CreatedAt) >= a.cfg.LimitOrderTimeout {
				s.EntryOrder.CancelRequested = true
				toCancelStaleEntries = append(toCancelStaleEntries, struct {
					sym string
					gen uint64
					cid string
					eid int64
				}{sym, s.Generation, oo.ClientOrderID, oo.OrderID})
			}
		}

		// 4. Delete stale intents that have no open order and no matching position.
		for _, it := range storedIntents {
			if activeOrderCIDs[it.ClientOrderID] {
				continue
			}
			if _, alive := normAcctPos[strings.ToUpper(it.Symbol)]; alive {
				continue
			}
			toDeleteIntents = append(toDeleteIntents, it.ClientOrderID)
		}

		// 5. Sweep flat orphan bot stops (A8).
		for sym, stopList := range stopsBySym {
			s := st.symbols[sym]
			if s != nil && s.isActiveOrPending() {
				continue
			}
			for _, osInfo := range stopList {
				if isBotManagedAlgoClientID(osInfo.ClientAlgoID) {
					toCancelStaleStops = append(toCancelStaleStops, struct {
						sym    string
						algoID int64
						cid    string
					}{sym, osInfo.AlgoID, osInfo.ClientAlgoID})
				}
			}
		}
	})

	// Perform cancellations/deletions/repairs before unlocking entries.
	for _, oe := range toCancelStaleEntries {
		a.cancelExpiredEntry(oe.sym, oe.gen, oe.cid, oe.eid)
	}
	for _, cs := range toCancelStaleStops {
		_ = a.adapter.CancelStopOrder(ctx, cs.sym, cs.algoID, cs.cid)
	}
	// Recover offline-closed LIVE trades into trade_ledger before deleting DB position rows.
	for _, sp := range offlineClosedPositions {
		sym := strings.ToUpper(sp.Symbol)
		recCID := strings.TrimSpace(sp.ClientOrderID)
		if recCID == "" {
			recCID = fmt.Sprintf("RECOV_%s_%d", sym, now.UnixMilli())
		}
		summary, sErr := a.adapter.FetchClosedTradePnL(ctx, ClosedTradeLookupRequest{
			Symbol:        sym,
			Side:          sp.Side,
			StrategyID:    normalizeStrategyID(sp.StrategyID),
			ClientOrderID: recCID,
			Qty:           sp.InitialQty,
			EntryPrice:    sp.EntryPrice,
			InitialSL:     sp.InitialSLPrice,
			SLPrice:       sp.SLPrice,
			TPPrice:       sp.TPPrice,
			OpenTime:      sp.OpenTime,
			ClosedAt:      now,
			EntryFee:      sp.EntryFee,
			FundingPaid:   sp.FundingPaid,
			MAE:           sp.MaxMAE,
			MFE:           sp.MaxMFE,
			SignalAuditID: sp.SignalAuditID,
			ExitReason:    "OFFLINE_CLOSED",
			TakerFeeRate:  a.cfg.TakerFeeRate,
		})
		if sErr == nil && summary != nil && (summary.ExitPrice.GreaterThan(decimal.Zero) || summary.HasNetPnL) {
			closedAt := summary.ClosedAt
			if closedAt.IsZero() {
				closedAt = now
			}
			rec := ClosedTradeEvent{
				ClientOrderID: recCID,
				Symbol:        sym,
				Side:          string(sp.Side),
				StrategyID:    normalizeStrategyID(sp.StrategyID),
				ConfigHash:    a.cfg.ConfigHash,
				Qty:           sp.InitialQty,
				EntryPrice:    sp.EntryPrice,
				ExitPrice:     summary.ExitPrice,
				SLPrice:       sp.InitialSLPrice,
				TPPrice:       sp.TPPrice,
				NetPnL:        summary.NetPnL,
				ExitReason:    "OFFLINE_CLOSED",
				OpenedAt:      sp.OpenTime,
				ClosedAt:      closedAt,
				MAE:           sp.MaxMAE,
				MFE:           sp.MaxMFE,
				SignalAuditID: sp.SignalAuditID,
			}
			if a.store != nil {
				riskSnap := a.GetRiskStateSnapshot()
				store := a.store
				a.enqueueDB(func() {
					if err := store.RecordTradeClose(context.Background(), rec, riskSnap); err != nil {
						slog.Error("posactor: boot failed to record offline-closed trade", "symbol", sym, "err", err)
					}
				})
			}
			if a.cfg.OnCooldownRecordedFn != nil {
				a.cfg.OnCooldownRecordedFn(rec.Symbol, rec.StrategyID, rec.ClosedAt, rec.ExitReason)
			}
			if a.cfg.OnTradeClosedFn != nil {
				a.cfg.OnTradeClosedFn(rec)
			}
		}
		toDeleteDBSyms = append(toDeleteDBSyms, sym)
	}
	if a.store != nil {
		store := a.store
		for _, sym := range toDeleteDBSyms {
			symCopy := sym
			a.enqueueDB(func() { _ = store.DeletePosition(context.Background(), symCopy) })
		}
		for _, cid := range toDeleteIntents {
			cidCopy := cid
			a.enqueueDB(func() { _ = store.DeleteEntryIntent(context.Background(), cidCopy) })
		}
	}

	// Repair every unprotected or looser position synchronously BEFORE unlocking entries!
	for _, r := range toRepair {
		a.callSync(func(st *actorState) {
			s := st.sym(r.sym)
			st.scheduleStopSync(s, r.sl, "BOOT_REPAIR", false)
		})
	}
	a.WaitIdle()

	// Verify every BOOT_REPAIR target is now protected (or closing) before unlocking entries.
	var failedRepairs []string
	if len(toRepair) > 0 {
		a.callSync(func(st *actorState) {
			for _, r := range toRepair {
				s := st.sym(r.sym)
				if s.Position == nil || s.Position.Qty.LessThanOrEqual(decimal.Zero) {
					continue
				}
				if s.State == PosStateClosing && s.PendingExit != nil {
					continue
				}
				if s.State != PosStateProtected || s.StopPlan == nil || !s.StopPlan.Confirmed ||
					s.StopPlan.AlgoID == 0 || s.StopPlan.ProtectedQty.LessThan(s.Position.Qty) {
					failedRepairs = append(failedRepairs, r.sym)
				}
			}
		})
	}
	if len(failedRepairs) > 0 {
		reason := fmt.Sprintf("boot_repair_failed: %s", strings.Join(failedRepairs, ","))
		a.LatchRiskStateRecoveryFailure(reason)
		return fmt.Errorf("posactor: %s", reason)
	}

	// Cancel deferred under-qty bot stops only AFTER BOOT_REPAIR succeeded (place-new-before-cancel-old).
	for _, cs := range toCancelAfterRepair {
		var curAlgoID int64
		a.callSync(func(st *actorState) {
			if s, ok := st.symbols[cs.sym]; ok && s.StopPlan != nil {
				curAlgoID = s.StopPlan.AlgoID
			}
		})
		if curAlgoID != 0 && curAlgoID == cs.algoID {
			continue
		}
		_ = a.adapter.CancelStopOrder(ctx, cs.sym, cs.algoID, cs.cid)
	}

	for _, c := range toClose {
		a.ClosePositionByStrategy(c.sym, "", c.reason, decimal.Zero, now)
	}

	// Unlock entries only when recovery succeeded.
	a.callSync(func(st *actorState) {
		if !st.recoveryFailed {
			st.bootReconciled = true
		}
	})
	return nil
}

// Public read/control helpers for ActorBroker and tests.

func (a *Actor) GetEffectiveTotalEquityUSDT() decimal.Decimal {
	var out decimal.Decimal
	a.callSync(func(st *actorState) { out = st.effectiveEquity() })
	return out
}

func (a *Actor) GetAvailableBalanceUSDT() decimal.Decimal {
	var out decimal.Decimal
	a.callSync(func(st *actorState) {
		avail := st.availableBalance
		lev := decimal.NewFromFloat(a.cfg.AccountLeverage)
		if a.adapter != nil && a.adapter.IsSimulated() {
			used := decimal.Zero
			for _, s := range st.symbols {
				if s.Position != nil && s.Position.Qty.GreaterThan(decimal.Zero) {
					used = used.Add(s.Position.EntryPrice.Mul(s.Position.Qty).Div(lev))
				} else if s.EntryOrder != nil && !s.EntryOrder.State.IsTerminal() {
					rem := s.EntryOrder.TargetQty.Sub(s.EntryOrder.FilledQty)
					if rem.GreaterThan(decimal.Zero) {
						used = used.Add(s.EntryOrder.LimitPrice.Mul(rem).Div(lev))
					}
				}
			}
			avail = st.effectiveEquity().Sub(used)
			if avail.IsNegative() {
				avail = decimal.Zero
			}
		} else if lev.GreaterThan(decimal.Zero) {
			// In LIVE mode, deduct margin reserved by local IntentSaved/Submitted/Unknown orders
			// not yet reflected in Binance's availableBalance snapshot.
			pendUsed := decimal.Zero
			for _, s := range st.symbols {
				if s.EntryOrder == nil {
					continue
				}
				switch s.EntryOrder.State {
				case OrderStateIntentSaved, OrderStateSubmitted, OrderStateUnknown:
					rem := s.EntryOrder.TargetQty.Sub(s.EntryOrder.FilledQty)
					if rem.GreaterThan(decimal.Zero) {
						pendUsed = pendUsed.Add(s.EntryOrder.LimitPrice.Mul(rem).Div(lev))
					}
				}
			}
			if pendUsed.GreaterThan(decimal.Zero) {
				avail = avail.Sub(pendUsed)
				if avail.IsNegative() {
					avail = decimal.Zero
				}
			}
		}
		out = avail
	})
	return out
}

func (a *Actor) GetDailyTotalDrawdownPct() float64 {
	var out float64
	a.callSync(func(st *actorState) {
		if st.sessionStartEquity.GreaterThan(decimal.Zero) {
			out = st.effectiveEquity().Sub(st.sessionStartEquity).Div(st.sessionStartEquity).InexactFloat64()
		}
	})
	return out
}

func (a *Actor) GetWeeklyTotalDrawdownPct() float64 {
	var out float64
	a.callSync(func(st *actorState) {
		if st.weekStartEquity.GreaterThan(decimal.Zero) {
			out = st.effectiveEquity().Sub(st.weekStartEquity).Div(st.weekStartEquity).InexactFloat64()
		}
	})
	return out
}

func (a *Actor) GetPureRealizedEquityClosedTradesUSDT() decimal.Decimal {
	var out decimal.Decimal
	a.callSync(func(st *actorState) {
		out = st.walletBalance
	})
	return out
}

func (a *Actor) UpdateLiquidationSafetySL(symbol string, safeSL decimal.Decimal) bool {
	if safeSL.LessThanOrEqual(decimal.Zero) {
		return false
	}
	upSym := strings.ToUpper(strings.TrimSpace(symbol))
	scheduled := false
	a.callSync(func(st *actorState) {
		s := st.sym(upSym)
		if s.Position == nil || s.Position.Qty.LessThanOrEqual(decimal.Zero) {
			return
		}
		bestSL, changed := TightenStopPrice(s.Position.Side, s.Position.CurrentSLPrice, safeSL)
		if !changed {
			return
		}
		s.Position.CurrentSLPrice = bestSL
		st.persistPositionAsync(s)
		scheduled = st.scheduleStopSync(s, bestSL, "LIQUIDATION_SAFETY_GUARD", false)
	})
	if scheduled {
		a.maybeWaitSync()
	}
	return scheduled
}

func (a *Actor) GetDrawdownFromPeakPct() float64 {
	var out float64
	a.callSync(func(st *actorState) {
		if st.peakEquity.GreaterThan(decimal.Zero) {
			dd := st.peakEquity.Sub(st.effectiveEquity()).Div(st.peakEquity).InexactFloat64()
			if dd > 0 {
				out = dd
			}
		}
	})
	return out
}

func (a *Actor) IsCircuitBreakerTripped() bool {
	now := a.now()
	var tripped bool
	a.callSync(func(st *actorState) {
		d, w, p := st.evaluateAllBreakers(now)
		tripped = st.recoveryFailed || d || w || p
	})
	return tripped
}

func (a *Actor) IsRiskStateRecoveryFailed() bool {
	var out bool
	a.callSync(func(st *actorState) { out = st.recoveryFailed })
	return out
}

func (a *Actor) IsAccountStale(now time.Time) bool {
	if a.adapter != nil && a.adapter.IsSimulated() {
		return false
	}
	if now.IsZero() {
		now = a.now()
	}
	var stale bool
	a.callSync(func(st *actorState) {
		stale = st.lastAccountUpdate.IsZero() || now.Sub(st.lastAccountUpdate) > a.cfg.MaxAccountStaleness
	})
	return stale
}

func (a *Actor) LatchRiskStateRecoveryFailure(reason string) {
	a.callSync(func(st *actorState) {
		st.recoveryFailed = true
		if st.recoveryReason == "" {
			st.recoveryReason = reason
		}
	})
}

func (a *Actor) MarkShuttingDown() {
	a.callSync(func(st *actorState) { st.shuttingDown = true })
}

func (a *Actor) SetPeakState(peakEquity decimal.Decimal, tripped bool) {
	a.callSync(func(st *actorState) {
		if peakEquity.GreaterThan(st.peakEquity) {
			st.peakEquity = peakEquity
		}
		if tripped {
			st.peakTripped = true
		}
	})
}

func (a *Actor) ResetPeakState() {
	a.callSync(func(st *actorState) {
		st.peakEquity = decimal.Zero
		st.peakTripped = false
	})
}

func (a *Actor) SetDailyOrderCount(epochDay int64, count int) {
	a.callSync(func(st *actorState) {
		if epochDay > 0 {
			st.dailyOrdersEpochDay = epochDay
		}
		if count >= 0 {
			st.dailyOrdersCount = count
		}
	})
}

func (a *Actor) RestoreDailyWeeklyState(epochDay int64, startEq decimal.Decimal, dailyHit bool, weekDay int64, weekEq decimal.Decimal, weeklyHit bool) {
	a.callSync(func(st *actorState) {
		if epochDay > 0 {
			st.sessionEpochDay = epochDay
		}
		if startEq.GreaterThan(decimal.Zero) {
			st.sessionStartEquity = startEq
		}
		st.dailyTripped = dailyHit
		if weekDay > 0 {
			st.weekStartEpochDay = weekDay
		}
		if weekEq.GreaterThan(decimal.Zero) {
			st.weekStartEquity = weekEq
		}
		st.weeklyTripped = weeklyHit
	})
}

func (a *Actor) GetRiskStateSnapshot() RiskStateSnapshot {
	var out RiskStateSnapshot
	a.callSync(func(st *actorState) { out = st.riskSnapshot() })
	return out
}

func (a *Actor) GetActiveSlotCount() int {
	var out int
	a.callSync(func(st *actorState) { out = st.activeSlotCount() })
	return out
}

func (a *Actor) GetActiveSlotCountByFilter(match func(strategyID string) bool) int {
	if match == nil {
		return a.GetActiveSlotCount()
	}
	var out int
	a.callSync(func(st *actorState) {
		for _, s := range st.symbols {
			if s.Position != nil && s.Position.Qty.GreaterThan(decimal.Zero) && match(s.Position.StrategyID) {
				out++
			} else if s.EntryOrder != nil && !s.EntryOrder.State.IsTerminal() && match(s.EntryOrder.StrategyID) {
				out++
			}
		}
	})
	return out
}

func (a *Actor) GetActiveSideSlotCount(side model.Side) int {
	var out int
	a.callSync(func(st *actorState) {
		for _, s := range st.symbols {
			if s.Position != nil && s.Position.Qty.GreaterThan(decimal.Zero) && s.Position.Side == side {
				out++
			} else if s.EntryOrder != nil && !s.EntryOrder.State.IsTerminal() && s.EntryOrder.Side == side {
				out++
			}
		}
	})
	return out
}

func (a *Actor) HasActiveOrderOrPosition(symbol string) bool {
	upSym := strings.ToUpper(strings.TrimSpace(symbol))
	var out bool
	a.callSync(func(st *actorState) {
		if s, ok := st.symbols[upSym]; ok {
			out = s.isActiveOrPending()
		}
	})
	return out
}

func (a *Actor) GetMonitoredSymbols() []string {
	var out []string
	a.callSync(func(st *actorState) {
		for _, sym := range st.sortedSymbols() {
			if st.symbols[sym].isActiveOrPending() {
				out = append(out, sym)
			}
		}
	})
	return out
}

func (a *Actor) AttachSignalAuditID(symbol, clientOrderID string, sigID int64) {
	if sigID <= 0 {
		return
	}
	upSym := strings.ToUpper(strings.TrimSpace(symbol))
	a.callSync(func(st *actorState) {
		s := st.sym(upSym)
		if s.EntryOrder != nil && (clientOrderID == "" || s.EntryOrder.ClientOrderID == clientOrderID) {
			s.EntryOrder.SignalAuditID = sigID
		}
		if s.Position != nil && (clientOrderID == "" || s.Position.ClientOrderID == clientOrderID) {
			s.Position.SignalAuditID = sigID
			st.persistPositionAsync(s)
		}
	})
}

func (a *Actor) CancelAllPendingEntries(ctx context.Context) {
	type pend struct {
		sym string
		gen uint64
		cid string
		eid int64
	}
	var list []pend
	a.callSync(func(st *actorState) {
		for _, s := range st.symbols {
			if s.EntryOrder != nil && !s.EntryOrder.State.IsTerminal() {
				list = append(list, pend{
					sym: s.Symbol,
					gen: s.Generation,
					cid: s.EntryOrder.ClientOrderID,
					eid: s.EntryOrder.ExchangeOrderID,
				})
			}
		}
	})
	for _, p := range list {
		if ctx != nil && ctx.Err() != nil {
			return
		}
		a.cancelExpiredEntry(p.sym, p.gen, p.cid, p.eid)
	}
	a.WaitIdle()
}

func (a *Actor) RefreshAccount(ctx context.Context) error {
	if a.adapter == nil {
		return nil
	}
	var seq uint64
	a.callSync(func(st *actorState) {
		st.accountRefreshSeq++
		seq = st.accountRefreshSeq
	})
	snap, err := a.adapter.FetchAccountSnapshot(ctx)
	if err != nil {
		return err
	}
	a.applyAccountSnapshot(snap, seq)
	return nil
}

func (a *Actor) VerifyProtections(ctx context.Context) {
	if a.adapter == nil {
		return
	}
	openStops, err := a.adapter.FetchOpenStops(ctx, "")
	if err != nil {
		return
	}
	bySym := make(map[string][]OpenStopInfo)
	for _, stp := range openStops {
		if !isStopLossOrderType(stp.OrderType) {
			continue
		}
		bySym[strings.ToUpper(stp.Symbol)] = append(bySym[strings.ToUpper(stp.Symbol)], stp)
	}
	a.callSync(func(st *actorState) {
		for _, s := range st.symbols {
			if s.Position == nil || s.Position.Qty.LessThanOrEqual(decimal.Zero) || s.State == PosStateClosing {
				continue
			}
			if s.StopPlan != nil && s.StopPlan.InFlight {
				continue
			}
			exitSide := model.OppositeSide(s.Position.Side)
			found := false
			for _, osInfo := range bySym[s.Symbol] {
				if osInfo.Side == exitSide && !osInfo.ClosePosition && osInfo.Qty.GreaterThanOrEqual(s.Position.Qty) {
					found = true
					break
				}
			}
			if !found {
				if s.StopPlan != nil {
					s.StopPlan.Confirmed = false
					s.StopPlan.AlgoID = 0
					s.StopPlan.ProtectedQty = decimal.Zero
				}
				_ = s.transitionPosition(PosStateOpenUnprotected)
				st.scheduleStopSync(s, s.Position.CurrentSLPrice, "VERIFY_REPAIR", false)
			}
		}
	})
}

func (a *Actor) GetActivePositions() []ActivePositionView {
	now := a.now()
	var out []ActivePositionView
	a.callSync(func(st *actorState) {
		for _, sym := range st.sortedSymbols() {
			s := st.symbols[sym]
			if s.Position == nil || s.Position.Qty.LessThanOrEqual(decimal.Zero) {
				continue
			}
			p := s.Position
			entryF, _ := p.EntryPrice.Float64()
			markF, _ := p.LastMarkPrice.Float64()
			if markF <= 0 {
				markF = entryF
			}
			slF, _ := p.CurrentSLPrice.Float64()
			tpF, _ := p.TPPrice.Float64()
			peakF, _ := p.PeakPrice.Float64()
			upnl := p.UnrealizedPnL.InexactFloat64()
			notional := entryF * p.Qty.InexactFloat64()
			roe := 0.0
			if notional > 0 && a.cfg.AccountLeverage > 0 {
				roe = (upnl / (notional / a.cfg.AccountLeverage)) * 100.0
			}
			dur := int64(0)
			openStr := ""
			if !p.OpenTime.IsZero() {
				openStr = p.OpenTime.UTC().Format(time.RFC3339)
				dur = int64(now.Sub(p.OpenTime).Seconds())
				if dur < 0 {
					dur = 0
				}
			}
			isBE := p.ProtectionTier >= int(protection.Tier1BreakEven)
			if p.Side == model.SideLong && slF >= entryF && entryF > 0 {
				isBE = true
			} else if p.Side == model.SideShort && slF > 0 && slF <= entryF {
				isBE = true
			}
			var trailAct float64
			if p.ATRAtEntry.GreaterThan(decimal.Zero) && entryF > 0 {
				prof := protection.ResolveProtectionConfig(protection.ProtectionConfig{
					TrailingActivateATR: a.cfg.TrailingActivateATR,
				}, a.cfg.StrategyExitProfiles, p.StrategyID)
				if prof.TrailingActivateATR > 0 && !math.IsNaN(prof.TrailingActivateATR) {
					dist := p.ATRAtEntry.InexactFloat64() * prof.TrailingActivateATR
					if p.Side == model.SideLong {
						trailAct = entryF + dist
					} else {
						trailAct = entryF - dist
					}
				}
			}
			out = append(out, ActivePositionView{
				Symbol:             p.Symbol,
				Side:               string(p.Side),
				StrategyID:         p.StrategyID,
				Qty:                p.Qty.String(),
				EntryPrice:         entryF,
				MarkPrice:          markF,
				SLPrice:            slF,
				TPPrice:            tpF,
				UnrealizedPnL:      upnl,
				UnrealizedROEPct:   roe,
				OpenTimeUTC:        openStr,
				DurationSec:        dur,
				IsBreakEven:        isBE,
				ProtectionTier:     p.ProtectionTier,
				TrailActivatePrice: trailAct,
				PeakPrice:          peakF,
			})
		}
	})
	return out
}

// SymbolSnapshot returns a deep copy of a symbol's FSM state for tests & invariant auditing.
type SymbolSnapshot struct {
	Symbol        string
	Generation    uint64
	State         PositionState
	HasEntryOrder bool
	OrderState    OrderState
	OrderCID      string
	HasPosition   bool
	Side          model.Side
	Qty           decimal.Decimal
	EntryPrice    decimal.Decimal
	StrategyID    string
	StopConfirmed bool
	StopInFlight  bool
	StopAlgoID    int64
	StopClientID  string
	StopPrice     decimal.Decimal
	ProtectedQty  decimal.Decimal
	HasPendExit   bool
	PendExitReas  string
}

func (a *Actor) InspectSymbol(symbol string) SymbolSnapshot {
	upSym := strings.ToUpper(strings.TrimSpace(symbol))
	var out SymbolSnapshot
	a.callSync(func(st *actorState) {
		s, ok := st.symbols[upSym]
		if !ok {
			out = SymbolSnapshot{Symbol: upSym, State: PosStateIdle}
			return
		}
		out = SymbolSnapshot{
			Symbol:     s.Symbol,
			Generation: s.Generation,
			State:      s.State,
		}
		if s.EntryOrder != nil {
			out.HasEntryOrder = true
			out.OrderState = s.EntryOrder.State
			out.OrderCID = s.EntryOrder.ClientOrderID
		}
		if s.Position != nil {
			out.HasPosition = true
			out.Side = s.Position.Side
			out.Qty = s.Position.Qty
			out.EntryPrice = s.Position.EntryPrice
			out.StrategyID = s.Position.StrategyID
		}
		if s.StopPlan != nil {
			out.StopConfirmed = s.StopPlan.Confirmed
			out.StopInFlight = s.StopPlan.InFlight
			out.StopAlgoID = s.StopPlan.AlgoID
			out.StopClientID = s.StopPlan.ClientAlgoID
			out.StopPrice = s.StopPlan.StopPrice
			out.ProtectedQty = s.StopPlan.ProtectedQty
		}
		if s.PendingExit != nil {
			out.HasPendExit = true
			out.PendExitReas = s.PendingExit.Reason
		}
	})
	return out
}
