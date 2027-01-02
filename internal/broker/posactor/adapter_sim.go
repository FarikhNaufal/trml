package posactor

import (
	"context"
	"fmt"
	"math"
	"strings"
	"sync"
	"time"

	"github.com/shopspring/decimal"
	"trml/internal/broker/protection"
	"trml/internal/model"
)

// SimExchangeConfig configures the simulated in-memory exchange adapter.
type SimExchangeConfig struct {
	InitialBalance    decimal.Decimal
	Leverage          float64
	MakerFeeRate      float64
	TakerFeeRate      float64
	SlippageRate      float64
	SLGapFillEnabled  bool
	GetFilterFn       func(symbol string) (model.ExchangeFilter, bool)
	GetBestQuoteFn    func(symbol string) (float64, float64, bool)
	GetFundingHoursFn func(symbol string) float64
}

// SimTickEvents holds asynchronous exchange events generated while processing a market tick.
type SimTickEvents struct {
	OrderUpdates []model.OrderTradeUpdateEvent
	StopUpdates  []model.AlgoOrderUpdateEvent
}

// SimExchangeStateSnapshot captures surviving exchange state across simulated crashes.
type SimExchangeStateSnapshot struct {
	WalletBalance decimal.Decimal
	Positions     []ExchangePosition
	OpenOrders    []OpenOrderInfo
	OpenStops     []OpenStopInfo
}

type simOpenOrder struct {
	orderID        int64
	clientOrderID  string
	symbol         string
	side           model.Side
	orderType      string
	status         model.OrderLifecycleStatus
	origQty        decimal.Decimal
	executedQty    decimal.Decimal
	limitPrice     decimal.Decimal
	avgPrice       decimal.Decimal
	reduceOnly     bool
	createdAt      time.Time
	totalNotional  decimal.Decimal
	cumulativeFees decimal.Decimal
}

type simOpenStop struct {
	algoID        int64
	clientAlgoID  string
	symbol        string
	exitSide      model.Side
	qty           decimal.Decimal
	triggerPrice  decimal.Decimal
	closePosition bool
	reduceOnly    bool
	createdAt     time.Time
}

type simPosition struct {
	symbol           string
	side             model.Side
	qty              decimal.Decimal
	entryPrice       decimal.Decimal
	unrealizedPnL    decimal.Decimal
	lastMarkPrice    decimal.Decimal
	fundingPaid      decimal.Decimal
	lastFundingEpoch int64
	entryFee         decimal.Decimal
	exitFee          decimal.Decimal
	realizedPnL      decimal.Decimal
	lastClosedAt     time.Time
}

// SimExchangeAdapter implements ExchangeAdapter in memory with realistic Binance order/algo-stop semantics:
// - LIMIT GTX post-only spread-crossing rejection
// - Partial and full volume-through-limit fills on aggTrade ticks
// - Qty-based reduceOnly STOP_MARKET orders triggered by mark price with SLGapFillEnabled + taker fee + slippage
// - 8h (or per-symbol) funding settlement boundaries
// - Survivable state for crash-restart verification
type SimExchangeAdapter struct {
	mu          sync.Mutex
	cfg         SimExchangeConfig
	wallet      decimal.Decimal
	nextOrderID int64
	nextAlgoID  int64

	openOrders   map[string]*simOpenOrder // clientOrderID -> order
	openStops    map[int64]*simOpenStop   // algoID -> stop
	orderHistory map[string]*simOpenOrder // clientOrderID -> terminal/known order
	positions    map[string]*simPosition  // symbol -> open position
	lastQuotes   map[string]struct {
		bid, ask, mark float64
		at             time.Time
	}
	appliedFundingEpochs map[string]map[int64]bool
	lastClosedBySymbol   map[string]ClosedTradeFillSummary
	nowFn                func() time.Time
}

// NewSimExchangeAdapter creates a new simulated exchange adapter.
func NewSimExchangeAdapter(cfg SimExchangeConfig) *SimExchangeAdapter {
	initBal := cfg.InitialBalance
	if initBal.IsNegative() {
		initBal = decimal.Zero
	}
	if cfg.Leverage <= 0 {
		cfg.Leverage = 5.0
	}
	return &SimExchangeAdapter{
		cfg:          cfg,
		wallet:       initBal,
		nextOrderID:  1000,
		nextAlgoID:   5000,
		openOrders:   make(map[string]*simOpenOrder),
		openStops:    make(map[int64]*simOpenStop),
		orderHistory: make(map[string]*simOpenOrder),
		positions:    make(map[string]*simPosition),
		lastQuotes: make(map[string]struct {
			bid, ask, mark float64
			at             time.Time
		}),
		appliedFundingEpochs: make(map[string]map[int64]bool),
		lastClosedBySymbol:   make(map[string]ClosedTradeFillSummary),
		nowFn:                func() time.Time { return time.Now().UTC() },
	}
}

func (s *SimExchangeAdapter) Name() string      { return "sim_exchange" }
func (s *SimExchangeAdapter) IsSimulated() bool { return true }

// SetNowFn overrides clock source for deterministic simulation and tests.
func (s *SimExchangeAdapter) SetNowFn(fn func() time.Time) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if fn != nil {
		s.nowFn = fn
	}
}

// SetWalletBalance updates the simulated wallet balance (used for recovery/tests).
func (s *SimExchangeAdapter) SetWalletBalance(bal decimal.Decimal) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.wallet = bal
}

// SeedInitialPosition injects an already-open position directly into the simulated exchange (boot recovery / restart).
func (s *SimExchangeAdapter) SeedInitialPosition(pos ExchangePosition, openTime time.Time) {
	s.SeedInitialPositionFull(pos, openTime, decimal.Zero, decimal.Zero, pos.EntryPrice, 0)
}

// SeedInitialPositionFull injects an open position while preserving entry fee, accrued funding,
// mark price, and last settled funding epoch across dry-run restarts.
func (s *SimExchangeAdapter) SeedInitialPositionFull(
	pos ExchangePosition,
	openTime time.Time,
	entryFee, fundingPaid, lastMarkPrice decimal.Decimal,
	lastFundingEpoch int64,
) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if prev, exists := s.positions[pos.Symbol]; exists && prev != nil {
		// Reverse prior wallet adjustment so re-seeding the same symbol is idempotent.
		s.wallet = s.wallet.Add(prev.entryFee).Sub(prev.fundingPaid)
	}
	if pos.Qty.LessThanOrEqual(decimal.Zero) {
		delete(s.positions, pos.Symbol)
		return
	}
	if lastMarkPrice.LessThanOrEqual(decimal.Zero) {
		lastMarkPrice = pos.EntryPrice
	}
	if lastFundingEpoch == 0 && !openTime.IsZero() {
		lastFundingEpoch = openTime.UTC().Unix() / s.fundingEpochIntervalSecLocked(pos.Symbol)
	}
	// Align simulated wallet with open position entry fee & funding cashflow (matching applyFillLocked/ApplyFundingTick).
	s.wallet = s.wallet.Sub(entryFee).Add(fundingPaid)
	s.positions[pos.Symbol] = &simPosition{
		symbol:           pos.Symbol,
		side:             pos.Side,
		qty:              pos.Qty,
		entryPrice:       pos.EntryPrice,
		entryFee:         entryFee,
		fundingPaid:      fundingPaid,
		unrealizedPnL:    pos.UnrealizedPnL,
		lastMarkPrice:    lastMarkPrice,
		lastFundingEpoch: lastFundingEpoch,
	}
}

func (s *SimExchangeAdapter) ConfirmPositionZero(_ context.Context, symbol string) (bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	upSym := strings.ToUpper(strings.TrimSpace(symbol))
	p, ok := s.positions[upSym]
	if !ok || p == nil || p.qty.LessThanOrEqual(decimal.Zero) {
		return true, nil
	}
	return false, nil
}

// SeedOpenStop injects an open conditional stop directly into the simulated exchange (boot recovery / orphan sweep).
func (s *SimExchangeAdapter) SeedOpenStop(stop OpenStopInfo) int64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	id := stop.AlgoID
	if id == 0 {
		s.nextAlgoID++
		id = s.nextAlgoID
	} else if id >= s.nextAlgoID {
		s.nextAlgoID = id + 1
	}
	s.openStops[id] = &simOpenStop{
		algoID:        id,
		clientAlgoID:  stop.ClientAlgoID,
		symbol:        stop.Symbol,
		exitSide:      stop.Side,
		qty:           stop.Qty,
		triggerPrice:  stop.TriggerPrice,
		closePosition: stop.ClosePosition,
		reduceOnly:    stop.ReduceOnly,
		createdAt:     s.nowFn(),
	}
	return id
}

// SnapshotState returns an immutable snapshot of exchange state.
func (s *SimExchangeAdapter) SnapshotState() SimExchangeStateSnapshot {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := SimExchangeStateSnapshot{WalletBalance: s.wallet}
	for _, p := range s.positions {
		if p.qty.GreaterThan(decimal.Zero) {
			out.Positions = append(out.Positions, ExchangePosition{
				Symbol:        p.symbol,
				Side:          p.side,
				Qty:           p.qty,
				EntryPrice:    p.entryPrice,
				UnrealizedPnL: p.unrealizedPnL,
			})
		}
	}
	for _, o := range s.openOrders {
		out.OpenOrders = append(out.OpenOrders, toOpenOrderInfo(o))
	}
	for _, st := range s.openStops {
		out.OpenStops = append(out.OpenStops, toOpenStopInfo(st))
	}
	return out
}

func (s *SimExchangeAdapter) PlaceEntryOrder(_ context.Context, intent model.OrderIntent) (PlaceEntryResult, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	if intent.Qty.LessThanOrEqual(decimal.Zero) || intent.LimitPrice.LessThanOrEqual(decimal.Zero) {
		return PlaceEntryResult{}, fmt.Errorf("sim_exchange: invalid qty/price for %s", intent.Symbol)
	}
	if _, exists := s.openOrders[intent.ClientOrderID]; exists {
		return PlaceEntryResult{}, fmt.Errorf("sim_exchange: duplicate clientOrderId %s", intent.ClientOrderID)
	}

	now := intent.CreatedAt
	if now.IsZero() {
		now = s.nowFn()
	}
	effType := protection.NormalizeEntryOrderType(intent.EntryOrderType, "LIMIT")
	s.nextOrderID++
	oid := s.nextOrderID

	if effType == "MARKET" {
		fillPrice := intent.LimitPrice
		if s.cfg.SlippageRate > 0 {
			if intent.Side == model.SideLong {
				fillPrice = fillPrice.Mul(decimal.NewFromFloat(1.0 + s.cfg.SlippageRate))
			} else {
				fillPrice = fillPrice.Mul(decimal.NewFromFloat(1.0 - s.cfg.SlippageRate))
			}
			if s.cfg.GetFilterFn != nil {
				if f, ok := s.cfg.GetFilterFn(intent.Symbol); ok && f.TickSize.GreaterThan(decimal.Zero) {
					if q, qErr := model.QuantizePrice(fillPrice, f.TickSize, intent.Side == model.SideLong); qErr == nil {
						fillPrice = q
					}
				}
			}
		}
		fee := fillPrice.Mul(intent.Qty).Mul(decimal.NewFromFloat(s.cfg.TakerFeeRate))
		ord := &simOpenOrder{
			orderID:        oid,
			clientOrderID:  intent.ClientOrderID,
			symbol:         intent.Symbol,
			side:           intent.Side,
			orderType:      "MARKET",
			status:         model.StatusFilled,
			origQty:        intent.Qty,
			executedQty:    intent.Qty,
			limitPrice:     intent.LimitPrice,
			avgPrice:       fillPrice,
			createdAt:      now,
			totalNotional:  fillPrice.Mul(intent.Qty),
			cumulativeFees: fee,
		}
		s.orderHistory[ord.clientOrderID] = ord
		s.applyFillLocked(intent.Symbol, intent.Side, intent.Qty, fillPrice, fee, false, now)
		return PlaceEntryResult{
			ExchangeOrderID: oid,
			Status:          model.StatusFilled,
			AvgPrice:        fillPrice,
			ExecutedQty:     intent.Qty,
			Fee:             fee,
			IsMaker:         false,
		}, nil
	}

	// LIMIT GTX post-only crossing check against known BBO.
	bid, ask := 0.0, 0.0
	if s.cfg.GetBestQuoteFn != nil {
		if b, a, ok := s.cfg.GetBestQuoteFn(intent.Symbol); ok {
			bid, ask = b, a
		}
	}
	if bid <= 0 || ask <= 0 {
		if lq, ok := s.lastQuotes[intent.Symbol]; ok {
			bid, ask = lq.bid, lq.ask
		}
	}
	if bid > 0 && ask > 0 {
		limF, _ := intent.LimitPrice.Float64()
		if (intent.Side == model.SideLong && limF >= ask) || (intent.Side == model.SideShort && limF <= bid) {
			return PlaceEntryResult{}, fmt.Errorf("APIError code=-5022: Order would immediately match and take (Post Only GTX rejected)")
		}
	}

	ord := &simOpenOrder{
		orderID:       oid,
		clientOrderID: intent.ClientOrderID,
		symbol:        intent.Symbol,
		side:          intent.Side,
		orderType:     "LIMIT",
		status:        model.StatusNew,
		origQty:       intent.Qty,
		executedQty:   decimal.Zero,
		limitPrice:    intent.LimitPrice,
		createdAt:     now,
	}
	s.openOrders[ord.clientOrderID] = ord
	s.orderHistory[ord.clientOrderID] = ord
	return PlaceEntryResult{
		ExchangeOrderID: oid,
		Status:          model.StatusNew,
		AvgPrice:        decimal.Zero,
		ExecutedQty:     decimal.Zero,
		IsMaker:         true,
	}, nil
}

func (s *SimExchangeAdapter) CancelOrder(_ context.Context, _ string, exchangeOrderID int64, clientOrderID string) (OrderQueryResult, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	ord := s.findOrderLocked(exchangeOrderID, clientOrderID)
	if ord == nil {
		return OrderQueryResult{Found: false, ClientOrderID: clientOrderID, ExchangeOrderID: exchangeOrderID},
			fmt.Errorf("APIError code=-2011: Unknown order sent")
	}
	if ord.status == model.StatusNew || ord.status == model.StatusPartiallyFilled {
		ord.status = model.StatusCanceled
		delete(s.openOrders, ord.clientOrderID)
	}
	return toOrderQueryResult(ord), nil
}

func (s *SimExchangeAdapter) QueryOrder(_ context.Context, _ string, exchangeOrderID int64, clientOrderID string) (OrderQueryResult, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	ord := s.findOrderLocked(exchangeOrderID, clientOrderID)
	if ord == nil {
		return OrderQueryResult{Found: false, ClientOrderID: clientOrderID, ExchangeOrderID: exchangeOrderID},
			fmt.Errorf("APIError code=-2013: Order does not exist")
	}
	return toOrderQueryResult(ord), nil
}

func (s *SimExchangeAdapter) PlaceStopOrder(_ context.Context, req StopOrderRequest) (StopOrderResult, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if req.Qty.LessThanOrEqual(decimal.Zero) || req.StopPrice.LessThanOrEqual(decimal.Zero) {
		return StopOrderResult{}, fmt.Errorf("sim_exchange: invalid stop qty/price for %s", req.Symbol)
	}
	// Idempotent check on duplicate clientAlgoID.
	if req.ClientAlgoID != "" {
		for _, st := range s.openStops {
			if st.symbol == req.Symbol && st.clientAlgoID == req.ClientAlgoID {
				return StopOrderResult{AlgoID: st.algoID, ClientAlgoID: st.clientAlgoID}, nil
			}
		}
	}
	s.nextAlgoID++
	id := s.nextAlgoID
	s.openStops[id] = &simOpenStop{
		algoID:        id,
		clientAlgoID:  req.ClientAlgoID,
		symbol:        req.Symbol,
		exitSide:      req.ExitSide,
		qty:           req.Qty,
		triggerPrice:  req.StopPrice,
		closePosition: false,
		reduceOnly:    true,
		createdAt:     s.nowFn(),
	}
	return StopOrderResult{AlgoID: id, ClientAlgoID: req.ClientAlgoID}, nil
}

func (s *SimExchangeAdapter) CancelStopOrder(_ context.Context, symbol string, algoID int64, clientAlgoID string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if algoID != 0 {
		if st, ok := s.openStops[algoID]; ok && (symbol == "" || st.symbol == symbol) {
			delete(s.openStops, algoID)
			return nil
		}
	}
	if clientAlgoID != "" {
		for id, st := range s.openStops {
			if st.clientAlgoID == clientAlgoID && (symbol == "" || st.symbol == symbol) {
				delete(s.openStops, id)
				return nil
			}
		}
	}
	return nil
}

func (s *SimExchangeAdapter) MarketClose(_ context.Context, req MarketCloseRequest) (MarketCloseResult, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	pos, exists := s.positions[req.Symbol]
	if !exists || pos == nil || pos.qty.LessThanOrEqual(decimal.Zero) {
		return MarketCloseResult{}, fmt.Errorf("sim_exchange: no open position for %s", req.Symbol)
	}
	if req.PositionSide != "" && pos.side != req.PositionSide {
		return MarketCloseResult{}, fmt.Errorf("sim_exchange: side mismatch for %s (want %s got %s)", req.Symbol, req.PositionSide, pos.side)
	}
	closeQty := req.Qty
	if closeQty.LessThanOrEqual(decimal.Zero) || closeQty.GreaterThan(pos.qty) {
		closeQty = pos.qty
	}
	basePrice := req.RefPrice
	if basePrice.LessThanOrEqual(decimal.Zero) {
		basePrice = pos.lastMarkPrice
	}
	if basePrice.LessThanOrEqual(decimal.Zero) {
		basePrice = pos.entryPrice
	}
	execPrice := applyExitSlippage(pos.side, basePrice, s.cfg.SlippageRate)
	now := s.nowFn()
	fee, realized := s.reducePositionLocked(pos, closeQty, execPrice, now, req.Reason)
	s.nextOrderID++
	return MarketCloseResult{
		OrderID:     s.nextOrderID,
		AvgPrice:    execPrice,
		ExecutedQty: closeQty,
		Fee:         fee,
		RealizedPnL: realized,
	}, nil
}

func (s *SimExchangeAdapter) FetchAccountSnapshot(_ context.Context) (AccountSnapshot, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	totalUnrealized := decimal.Zero
	usedMargin := decimal.Zero
	posCopy := make(map[string]ExchangePosition, len(s.positions))
	lev := decimal.NewFromFloat(s.cfg.Leverage)
	for sym, p := range s.positions {
		if p.qty.LessThanOrEqual(decimal.Zero) {
			continue
		}
		totalUnrealized = totalUnrealized.Add(p.unrealizedPnL)
		usedMargin = usedMargin.Add(p.entryPrice.Mul(p.qty).Div(lev))
		posCopy[sym] = ExchangePosition{
			Symbol:        sym,
			Side:          p.side,
			Qty:           p.qty,
			EntryPrice:    p.entryPrice,
			UnrealizedPnL: p.unrealizedPnL,
		}
	}
	avail := s.wallet.Add(totalUnrealized).Sub(usedMargin)
	if avail.IsNegative() {
		avail = decimal.Zero
	}
	return AccountSnapshot{
		WalletBalance:    s.wallet,
		AvailableBalance: avail,
		UnrealizedPnL:    totalUnrealized,
		Positions:        posCopy,
		EventTime:        s.nowFn(),
		IsFullSnapshot:   true,
	}, nil
}

func (s *SimExchangeAdapter) FetchOpenOrders(_ context.Context, symbol string) ([]OpenOrderInfo, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	var out []OpenOrderInfo
	for _, o := range s.openOrders {
		if symbol == "" || o.symbol == symbol {
			out = append(out, toOpenOrderInfo(o))
		}
	}
	return out, nil
}

func (s *SimExchangeAdapter) FetchOpenStops(_ context.Context, symbol string) ([]OpenStopInfo, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	var out []OpenStopInfo
	for _, st := range s.openStops {
		if symbol == "" || st.symbol == symbol {
			out = append(out, toOpenStopInfo(st))
		}
	}
	return out, nil
}

func (s *SimExchangeAdapter) FetchClosedTradePnL(_ context.Context, req ClosedTradeLookupRequest) (*ClosedTradeFillSummary, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if summary, ok := s.lastClosedBySymbol[req.Symbol]; ok {
		cp := summary
		return &cp, nil
	}
	return nil, nil
}

// OnTick drives simulated GTX limit fills and STOP_MARKET triggers for a single symbol.
func (s *SimExchangeAdapter) OnTick(symbol string, bestBid, bestAsk, markPrice, tradePrice, tradeQty float64, isBuyerMaker bool, now time.Time) SimTickEvents {
	s.mu.Lock()
	defer s.mu.Unlock()

	var events SimTickEvents
	if now.IsZero() {
		now = s.nowFn()
	}
	lq := s.lastQuotes[symbol]
	if bestBid > 0 {
		lq.bid = bestBid
	}
	if bestAsk > 0 {
		lq.ask = bestAsk
	}
	if markPrice > 0 {
		lq.mark = markPrice
	}
	lq.at = now
	s.lastQuotes[symbol] = lq

	// 1. Update open position mark & unrealized PnL.
	if pos, ok := s.positions[symbol]; ok && pos.qty.GreaterThan(decimal.Zero) && markPrice > 0 {
		mp := decimal.NewFromFloat(markPrice)
		pos.lastMarkPrice = mp
		if pos.side == model.SideLong {
			pos.unrealizedPnL = mp.Sub(pos.entryPrice).Mul(pos.qty)
		} else {
			pos.unrealizedPnL = pos.entryPrice.Sub(mp).Mul(pos.qty)
		}
	}

	// 2. Volume-through-limit matching on aggTrade ticks.
	if tradePrice > 0 && tradeQty > 0 {
		tp := decimal.NewFromFloat(tradePrice)
		tq := decimal.NewFromFloat(tradeQty)
		for cid, ord := range s.openOrders {
			if ord.symbol != symbol || ord.orderType != "LIMIT" {
				continue
			}
			crossed := false
			if ord.side == model.SideLong {
				crossed = tp.LessThan(ord.limitPrice) || (tp.Equal(ord.limitPrice) && isBuyerMaker)
			} else {
				crossed = tp.GreaterThan(ord.limitPrice) || (tp.Equal(ord.limitPrice) && !isBuyerMaker)
			}
			if !crossed {
				continue
			}
			rem := ord.origQty.Sub(ord.executedQty)
			fillChunk := decimal.Min(rem, tq)
			if fillChunk.LessThanOrEqual(decimal.Zero) {
				continue
			}
			chunkFee := ord.limitPrice.Mul(fillChunk).Mul(decimal.NewFromFloat(s.cfg.MakerFeeRate))
			ord.executedQty = ord.executedQty.Add(fillChunk)
			ord.totalNotional = ord.totalNotional.Add(ord.limitPrice.Mul(fillChunk))
			ord.avgPrice = ord.totalNotional.Div(ord.executedQty)
			ord.cumulativeFees = ord.cumulativeFees.Add(chunkFee)

			status := model.StatusPartiallyFilled
			if ord.executedQty.GreaterThanOrEqual(ord.origQty) {
				status = model.StatusFilled
				delete(s.openOrders, cid)
			}
			ord.status = status
			s.applyFillLocked(ord.symbol, ord.side, fillChunk, ord.limitPrice, chunkFee, true, now)

			events.OrderUpdates = append(events.OrderUpdates, model.OrderTradeUpdateEvent{
				ClientOrderID:   ord.clientOrderID,
				ExchangeOrderID: ord.orderID,
				Symbol:          ord.symbol,
				OrderSide:       ord.side,
				Status:          status,
				CumFilledQty:    ord.executedQty,
				LastFilledQty:   fillChunk,
				AvgPrice:        ord.avgPrice,
				Commission:      chunkFee,
				CommissionAsset: "USDT",
				IsMaker:         true,
				HasFillMeta:     true,
			})
		}
	}

	// 3. Check STOP_MARKET triggers on mark price.
	if markPrice > 0 {
		mp := decimal.NewFromFloat(markPrice)
		if pos, ok := s.positions[symbol]; ok && pos.qty.GreaterThan(decimal.Zero) {
			var triggered *simOpenStop
			for _, st := range s.openStops {
				if st.symbol != symbol {
					continue
				}
				if pos.side == model.SideLong && st.exitSide == model.SideShort && mp.LessThanOrEqual(st.triggerPrice) {
					if triggered == nil || st.triggerPrice.GreaterThan(triggered.triggerPrice) {
						triggered = st
					}
				}
				if pos.side == model.SideShort && st.exitSide == model.SideLong && mp.GreaterThanOrEqual(st.triggerPrice) {
					if triggered == nil || st.triggerPrice.LessThan(triggered.triggerPrice) {
						triggered = st
					}
				}
			}
			if triggered != nil {
				delete(s.openStops, triggered.algoID)
				baseFill := triggered.triggerPrice
				if s.cfg.SLGapFillEnabled {
					baseFill = mp
				}
				execPrice := applyExitSlippage(pos.side, baseFill, s.cfg.SlippageRate)
				closeQty := decimal.Min(pos.qty, triggered.qty)
				if triggered.closePosition || closeQty.LessThanOrEqual(decimal.Zero) {
					closeQty = pos.qty
				}
				fee, realized := s.reducePositionLocked(pos, closeQty, execPrice, now, "STOP_LOSS")
				s.nextOrderID++
				events.StopUpdates = append(events.StopUpdates, model.AlgoOrderUpdateEvent{
					Symbol:       symbol,
					AlgoID:       triggered.algoID,
					ClientAlgoID: triggered.clientAlgoID,
					OrderType:    "STOP_MARKET",
					AlgoStatus:   "TRIGGERED",
					TriggerPrice: triggered.triggerPrice,
				})
				events.OrderUpdates = append(events.OrderUpdates, model.OrderTradeUpdateEvent{
					ClientOrderID:   triggered.clientAlgoID,
					ExchangeOrderID: s.nextOrderID,
					Symbol:          symbol,
					OrderSide:       triggered.exitSide,
					Status:          model.StatusFilled,
					CumFilledQty:    closeQty,
					LastFilledQty:   closeQty,
					AvgPrice:        execPrice,
					RealizedProfit:  realized,
					Commission:      fee,
					CommissionAsset: "USDT",
					IsMaker:         false,
					HasFillMeta:     true,
				})
			}
		}
	}

	return events
}

// ApplyFundingTick settles funding at symbol funding interval boundaries into wallet balance and accrued funding.
func (s *SimExchangeAdapter) ApplyFundingTick(symbol string, markPrice, fundingRate float64, now time.Time) (delta decimal.Decimal, epoch int64, applied bool) {
	if markPrice <= 0 || math.IsNaN(markPrice) || math.IsNaN(fundingRate) || math.IsInf(fundingRate, 0) {
		return decimal.Zero, 0, false
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	pos, exists := s.positions[symbol]
	if !exists || pos == nil || pos.qty.LessThanOrEqual(decimal.Zero) {
		return decimal.Zero, 0, false
	}
	intervalSec := s.fundingEpochIntervalSecLocked(symbol)
	currEpoch := now.UTC().Unix() / intervalSec
	if pos.lastFundingEpoch == 0 {
		pos.lastFundingEpoch = currEpoch
		return decimal.Zero, currEpoch, false
	}
	if currEpoch <= pos.lastFundingEpoch || currEpoch-pos.lastFundingEpoch > 48 {
		pos.lastFundingEpoch = currEpoch
		return decimal.Zero, currEpoch, false
	}
	if s.appliedFundingEpochs[symbol] == nil {
		s.appliedFundingEpochs[symbol] = make(map[int64]bool)
	}
	totalDelta := decimal.Zero
	for ep := pos.lastFundingEpoch + 1; ep <= currEpoch; ep++ {
		if s.appliedFundingEpochs[symbol][ep] {
			continue
		}
		notional := decimal.NewFromFloat(markPrice).Mul(pos.qty)
		rate := decimal.NewFromFloat(fundingRate)
		// Positive fundingRate: LONG pays (-), SHORT receives (+).
		cashflow := notional.Mul(rate).Neg()
		if pos.side == model.SideShort {
			cashflow = notional.Mul(rate)
		}
		s.wallet = s.wallet.Add(cashflow)
		pos.fundingPaid = pos.fundingPaid.Add(cashflow)
		totalDelta = totalDelta.Add(cashflow)
		s.appliedFundingEpochs[symbol][ep] = true
		applied = true
	}
	pos.lastFundingEpoch = currEpoch
	return totalDelta, currEpoch, applied
}

func (s *SimExchangeAdapter) fundingEpochIntervalSecLocked(symbol string) int64 {
	if s.cfg.GetFundingHoursFn == nil {
		return protection.FundingIntervalSec(0)
	}
	return protection.FundingIntervalSec(s.cfg.GetFundingHoursFn(symbol))
}

func (s *SimExchangeAdapter) applyFillLocked(symbol string, side model.Side, qty, price, fee decimal.Decimal, _ bool, now time.Time) {
	s.wallet = s.wallet.Sub(fee)
	pos, exists := s.positions[symbol]
	if !exists || pos.qty.LessThanOrEqual(decimal.Zero) || pos.side != side {
		s.positions[symbol] = &simPosition{
			symbol:           symbol,
			side:             side,
			qty:              qty,
			entryPrice:       price,
			lastMarkPrice:    price,
			entryFee:         fee,
			lastFundingEpoch: now.UTC().Unix() / s.fundingEpochIntervalSecLocked(symbol),
		}
		return
	}
	newQty := pos.qty.Add(qty)
	weightedEntry := pos.entryPrice.Mul(pos.qty).Add(price.Mul(qty)).Div(newQty)
	pos.qty = newQty
	pos.entryPrice = weightedEntry
	pos.entryFee = pos.entryFee.Add(fee)
	pos.lastMarkPrice = price
}

func (s *SimExchangeAdapter) reducePositionLocked(pos *simPosition, closeQty, execPrice decimal.Decimal, now time.Time, reason string) (fee, grossRealized decimal.Decimal) {
	if pos.side == model.SideLong {
		grossRealized = execPrice.Sub(pos.entryPrice).Mul(closeQty)
	} else {
		grossRealized = pos.entryPrice.Sub(execPrice).Mul(closeQty)
	}
	fee = execPrice.Mul(closeQty).Mul(decimal.NewFromFloat(s.cfg.TakerFeeRate))
	s.wallet = s.wallet.Add(grossRealized).Sub(fee)
	pos.realizedPnL = pos.realizedPnL.Add(grossRealized)
	pos.exitFee = pos.exitFee.Add(fee)
	pos.qty = pos.qty.Sub(closeQty)
	pos.lastClosedAt = now

	if pos.qty.LessThanOrEqual(decimal.Zero) {
		netPnL := pos.realizedPnL.Sub(pos.entryFee).Sub(pos.exitFee).Add(pos.fundingPaid)
		s.lastClosedBySymbol[pos.symbol] = ClosedTradeFillSummary{
			ExitPrice:  execPrice,
			NetPnL:     netPnL,
			HasNetPnL:  true,
			ExitReason: reason,
			ClosedAt:   now,
			FundingPnL: pos.fundingPaid,
		}
		delete(s.positions, pos.symbol)
	}
	return fee, grossRealized
}

func (s *SimExchangeAdapter) findOrderLocked(exchangeOrderID int64, clientOrderID string) *simOpenOrder {
	if clientOrderID != "" {
		if ord, ok := s.orderHistory[clientOrderID]; ok {
			return ord
		}
	}
	if exchangeOrderID != 0 {
		for _, ord := range s.orderHistory {
			if ord.orderID == exchangeOrderID {
				return ord
			}
		}
	}
	return nil
}

func applyExitSlippage(posSide model.Side, basePrice decimal.Decimal, slipRate float64) decimal.Decimal {
	if slipRate <= 0 || basePrice.LessThanOrEqual(decimal.Zero) {
		return basePrice
	}
	if posSide == model.SideLong {
		return basePrice.Mul(decimal.NewFromFloat(1.0 - slipRate))
	}
	return basePrice.Mul(decimal.NewFromFloat(1.0 + slipRate))
}

func toOpenOrderInfo(o *simOpenOrder) OpenOrderInfo {
	return OpenOrderInfo{
		OrderID:       o.orderID,
		ClientOrderID: o.clientOrderID,
		Symbol:        o.symbol,
		Side:          o.side,
		Type:          o.orderType,
		Status:        o.status,
		OrigQty:       o.origQty,
		ExecutedQty:   o.executedQty,
		Price:         o.limitPrice,
		ReduceOnly:    o.reduceOnly,
		CreatedAt:     o.createdAt,
	}
}

func toOpenStopInfo(st *simOpenStop) OpenStopInfo {
	return OpenStopInfo{
		AlgoID:        st.algoID,
		ClientAlgoID:  st.clientAlgoID,
		Symbol:        st.symbol,
		Side:          st.exitSide,
		OrderType:     "STOP_MARKET",
		Qty:           st.qty,
		TriggerPrice:  st.triggerPrice,
		ClosePosition: st.closePosition,
		ReduceOnly:    st.reduceOnly,
	}
}

func toOrderQueryResult(o *simOpenOrder) OrderQueryResult {
	return OrderQueryResult{
		Found:           true,
		ExchangeOrderID: o.orderID,
		ClientOrderID:   o.clientOrderID,
		Side:            o.side,
		Status:          o.status,
		OrigQty:         o.origQty,
		ExecutedQty:     o.executedQty,
		AvgPrice:        o.avgPrice,
	}
}
