package posactor

import (
	"fmt"
	"strings"
	"time"

	"github.com/shopspring/decimal"
	"trml/internal/model"
)

// OrderState represents the explicit lifecycle state of an entry order inside the Position Owner Actor.
type OrderState string

const (
	OrderStateIntentSaved     OrderState = "INTENT_SAVED"
	OrderStateSubmitted       OrderState = "SUBMITTED"
	OrderStateUnknown         OrderState = "UNKNOWN"
	OrderStateActive          OrderState = "ACTIVE"
	OrderStatePartiallyFilled OrderState = "PARTIALLY_FILLED"
	OrderStateFilled          OrderState = "FILLED"
	OrderStateCanceled        OrderState = "CANCELED"
	OrderStateExpired         OrderState = "EXPIRED"
	OrderStateRejected        OrderState = "REJECTED"
)

// IsTerminal reports whether the order state can no longer transition.
func (s OrderState) IsTerminal() bool {
	switch s {
	case OrderStateFilled, OrderStateCanceled, OrderStateExpired, OrderStateRejected:
		return true
	default:
		return false
	}
}

var legalOrderTransitions = map[OrderState]map[OrderState]bool{
	OrderStateIntentSaved: {
		OrderStateSubmitted: true,
		OrderStateRejected:  true,
		OrderStateCanceled:  true,
		OrderStateUnknown:   true,
	},
	OrderStateSubmitted: {
		OrderStateUnknown:         true,
		OrderStateActive:          true,
		OrderStatePartiallyFilled: true,
		OrderStateFilled:          true,
		OrderStateCanceled:        true,
		OrderStateExpired:         true,
		OrderStateRejected:        true,
	},
	OrderStateUnknown: {
		OrderStateActive:          true,
		OrderStatePartiallyFilled: true,
		OrderStateFilled:          true,
		OrderStateCanceled:        true,
		OrderStateExpired:         true,
		OrderStateRejected:        true,
	},
	OrderStateActive: {
		OrderStateActive:          true,
		OrderStatePartiallyFilled: true,
		OrderStateFilled:          true,
		OrderStateCanceled:        true,
		OrderStateExpired:         true,
		OrderStateUnknown:         true,
	},
	OrderStatePartiallyFilled: {
		OrderStatePartiallyFilled: true,
		OrderStateFilled:          true,
		OrderStateCanceled:        true,
		OrderStateExpired:         true,
		OrderStateUnknown:         true,
	},
}

// CanTransitionOrder validates explicit order FSM transitions.
func CanTransitionOrder(from, to OrderState) bool {
	if from == "" {
		return to == OrderStateIntentSaved || to == OrderStateActive || to == OrderStatePartiallyFilled || to == OrderStateUnknown
	}
	if from.IsTerminal() {
		return false
	}
	next, ok := legalOrderTransitions[from]
	if !ok {
		return false
	}
	return next[to]
}

// PositionState represents the explicit lifecycle state of a symbol inside the Position Owner Actor.
type PositionState string

const (
	PosStateIdle            PositionState = "IDLE"
	PosStateSubmitting      PositionState = "SUBMITTING"
	PosStateOpenUnprotected PositionState = "OPEN_UNPROTECTED"
	PosStateProtected       PositionState = "PROTECTED"
	PosStateClosing         PositionState = "CLOSING"
	PosStateClosed          PositionState = "CLOSED"
)

var legalPositionTransitions = map[PositionState]map[PositionState]bool{
	PosStateIdle: {
		PosStateSubmitting:      true,
		PosStateOpenUnprotected: true,
		PosStateProtected:       true,
	},
	PosStateSubmitting: {
		PosStateIdle:            true,
		PosStateOpenUnprotected: true,
		PosStateProtected:       true,
	},
	PosStateOpenUnprotected: {
		PosStateOpenUnprotected: true,
		PosStateProtected:       true,
		PosStateClosing:         true,
		PosStateClosed:          true,
	},
	PosStateProtected: {
		PosStateProtected:       true,
		PosStateOpenUnprotected: true,
		PosStateClosing:         true,
		PosStateClosed:          true,
	},
	PosStateClosing: {
		PosStateClosing:         true,
		PosStateProtected:       true,
		PosStateOpenUnprotected: true,
		PosStateClosed:          true,
	},
	PosStateClosed: {
		PosStateIdle: true,
	},
}

// CanTransitionPosition validates explicit position FSM transitions.
func CanTransitionPosition(from, to PositionState) bool {
	if from == "" {
		return to == PosStateIdle
	}
	next, ok := legalPositionTransitions[from]
	if !ok {
		return false
	}
	return next[to]
}

// TightenStopPrice is the canonical Rule #3 monotonic stop-loss guard.
// A stop loss can ONLY tighten in the favorable direction for the position's side.
// Returns (bestSL, changed). Rejects non-positive candidate stops.
func TightenStopPrice(side model.Side, currentSL, candidateSL decimal.Decimal) (decimal.Decimal, bool) {
	if candidateSL.LessThanOrEqual(decimal.Zero) {
		return currentSL, false
	}
	if currentSL.LessThanOrEqual(decimal.Zero) {
		return candidateSL, true
	}
	switch side {
	case model.SideLong:
		if candidateSL.GreaterThan(currentSL) {
			return candidateSL, true
		}
		return currentSL, false
	case model.SideShort:
		if candidateSL.LessThan(currentSL) {
			return candidateSL, true
		}
		return currentSL, false
	default:
		return currentSL, false
	}
}

// OrderRecord tracks an active/submitting/unknown entry order owned by SymbolState.
type OrderRecord struct {
	ClientOrderID        string
	ExchangeOrderID      int64
	Symbol               string
	Side                 model.Side
	StrategyID           string
	EntryOrderType       string
	State                OrderState
	Generation           uint64
	TargetQty            decimal.Decimal
	FilledQty            decimal.Decimal
	AvgFillPrice         decimal.Decimal
	LimitPrice           decimal.Decimal
	RefPrice             decimal.Decimal
	SLPrice              decimal.Decimal
	InitialSLPrice       decimal.Decimal
	TPPrice              decimal.Decimal
	ATRAtEntry           decimal.Decimal
	LimitTTL             time.Duration
	SignalAuditID        int64
	CreatedAt            time.Time
	FirstFillAt          time.Time
	LastQueryAt          time.Time
	CancelRequested      bool
	UncertainReason      string
	SlippageLogged       bool
	ConfirmedInSnapshot  bool
	UnknownNotFoundCount int
}

// PositionRecord holds all state for a single open position on a symbol.
type PositionRecord struct {
	ClientOrderID         string
	Symbol                string
	Side                  model.Side
	StrategyID            string
	EntryOrderType        string
	Generation            uint64
	Qty                   decimal.Decimal
	InitialQty            decimal.Decimal
	EntryPrice            decimal.Decimal
	EntryFee              decimal.Decimal
	InitialSLPrice        decimal.Decimal
	CurrentSLPrice        decimal.Decimal
	TPPrice               decimal.Decimal
	ATRAtEntry            decimal.Decimal
	PeakPrice             decimal.Decimal
	LastMarkPrice         decimal.Decimal
	MarkUpdatedAt         time.Time
	OpenTime              time.Time
	ProtectionTier        int
	SignalAuditID         int64
	MaxMAE                float64
	MaxMFE                float64
	FundingPaid           decimal.Decimal
	LastFundingEpoch      int64
	ExitRealizedProfit    decimal.Decimal
	ExitFees              decimal.Decimal
	EntryWasMaker         bool
	EntryFeeFromWS        bool
	LastExitReason        string
	AppliedExitQtyByOrder map[string]decimal.Decimal
	UnrealizedPnL         decimal.Decimal
}

// StopPlanRecord tracks the single active protective STOP_MARKET order for a symbol.
// Only one stop operation may be InFlight per symbol at a time (eliminating P0-01).
type StopPlanRecord struct {
	PlanSeq            uint64
	Generation         uint64
	AlgoID             int64
	ClientAlgoID       string
	PrevAlgoID         int64
	PrevClientAlgoID   string
	ReusedClientAlgoID string
	StopPrice          decimal.Decimal
	ProtectedQty       decimal.Decimal
	PendingSLPrice     decimal.Decimal
	PendingReason      string
	InFlight           bool
	Confirmed          bool
	TriggeredAt        time.Time
	LastAttemptAt      time.Time
	LastVerifiedAt     time.Time
	LastError          string
	RetryCount         int
	TargetTier         int
	PendingTargetTier  int
	LastTrailAt        time.Time
}

// PendingExitRecord represents a durable structural or emergency exit intent bound to a specific position generation.
type PendingExitRecord struct {
	Generation    uint64
	Symbol        string
	Side          model.Side
	StrategyID    string
	ClientOrderID string
	Qty           decimal.Decimal
	EntryPrice    decimal.Decimal
	Reason        string
	RefPrice      decimal.Decimal
	RequestedAt   time.Time
	Attempts      int
	NextRetryAt   time.Time
	InFlight      bool
}

// SymbolState is the single unified state record per symbol inside the Position Owner Actor.
// It replaces all parallel scattered maps found in the legacy live broker.
type SymbolState struct {
	Symbol                string
	Generation            uint64
	State                 PositionState
	EntryOrder            *OrderRecord
	Position              *PositionRecord
	StopPlan              *StopPlanRecord
	PendingExit           *PendingExitRecord
	ClosedOrderIDs        map[string]time.Time
	ClosedExchangeIDs     map[int64]time.Time
	IgnoredOrphan         bool
	StateVersion          uint64
	LastOrderExchangeTime time.Time
}

func newSymbolState(symbol string) *SymbolState {
	return &SymbolState{
		Symbol:            symbol,
		State:             PosStateIdle,
		ClosedOrderIDs:    make(map[string]time.Time),
		ClosedExchangeIDs: make(map[int64]time.Time),
	}
}

func (s *SymbolState) transitionOrder(to OrderState) error {
	if s.EntryOrder == nil {
		return fmt.Errorf("symbol %s has no entry order for transition -> %s", s.Symbol, to)
	}
	if !CanTransitionOrder(s.EntryOrder.State, to) {
		return fmt.Errorf("illegal order transition for %s (%s): %s -> %s",
			s.Symbol, s.EntryOrder.ClientOrderID, s.EntryOrder.State, to)
	}
	s.EntryOrder.State = to
	return nil
}

func (s *SymbolState) transitionPosition(to PositionState) error {
	if !CanTransitionPosition(s.State, to) {
		return fmt.Errorf("illegal position transition for %s (gen=%d): %s -> %s",
			s.Symbol, s.Generation, s.State, to)
	}
	s.State = to
	return nil
}

func (s *SymbolState) recordClosedOrder(clientOrderID string, exchangeOrderID int64, now time.Time) {
	if now.IsZero() {
		now = time.Now().UTC()
	}
	if cid := strings.TrimSpace(clientOrderID); cid != "" {
		if s.ClosedOrderIDs == nil {
			s.ClosedOrderIDs = make(map[string]time.Time)
		}
		s.ClosedOrderIDs[cid] = now
	}
	if exchangeOrderID != 0 {
		if s.ClosedExchangeIDs == nil {
			s.ClosedExchangeIDs = make(map[int64]time.Time)
		}
		s.ClosedExchangeIDs[exchangeOrderID] = now
	}
	// Keep idempotency maps bounded.
	const maxAge = 24 * time.Hour
	if len(s.ClosedOrderIDs) > 64 {
		for k, ts := range s.ClosedOrderIDs {
			if now.Sub(ts) > maxAge {
				delete(s.ClosedOrderIDs, k)
			}
		}
	}
	if len(s.ClosedExchangeIDs) > 64 {
		for k, ts := range s.ClosedExchangeIDs {
			if now.Sub(ts) > maxAge {
				delete(s.ClosedExchangeIDs, k)
			}
		}
	}
}

func (s *SymbolState) isOrderAlreadyClosed(clientOrderID string, exchangeOrderID int64) bool {
	if cid := strings.TrimSpace(clientOrderID); cid != "" && s.ClosedOrderIDs != nil {
		if _, exists := s.ClosedOrderIDs[cid]; exists {
			return true
		}
	}
	if exchangeOrderID != 0 && s.ClosedExchangeIDs != nil {
		if _, exists := s.ClosedExchangeIDs[exchangeOrderID]; exists {
			return true
		}
	}
	return false
}

func (s *SymbolState) isActiveOrPending() bool {
	return s.Position != nil && s.Position.Qty.GreaterThan(decimal.Zero) ||
		(s.EntryOrder != nil && !s.EntryOrder.State.IsTerminal())
}

func normalizeStrategyID(id string) string {
	trimmed := strings.TrimSpace(id)
	if trimmed == "" {
		return "UNKNOWN"
	}
	return trimmed
}

func orderLifecycleToFSM(status model.OrderLifecycleStatus) OrderState {
	switch status {
	case model.StatusNew, model.StatusPendingNew:
		return OrderStateActive
	case model.StatusPartiallyFilled:
		return OrderStatePartiallyFilled
	case model.StatusFilled:
		return OrderStateFilled
	case model.StatusCanceled:
		return OrderStateCanceled
	case model.StatusExpired:
		return OrderStateExpired
	case model.StatusRejected:
		return OrderStateRejected
	default:
		return OrderStateUnknown
	}
}

func mapFSMToLifecycleString(s OrderState) string {
	switch s {
	case OrderStateIntentSaved, OrderStateSubmitted, OrderStateActive:
		return "SUBMITTED"
	case OrderStateUnknown:
		return "UNKNOWN"
	case OrderStatePartiallyFilled:
		return "PARTIALLY_FILLED"
	case OrderStateFilled:
		return "FILLED"
	case OrderStateCanceled:
		return "CANCELED"
	case OrderStateExpired:
		return "EXPIRED"
	case OrderStateRejected:
		return "REJECTED"
	default:
		return string(s)
	}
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

func isStopLossOrderType(orderType string) bool {
	t := strings.ToUpper(strings.TrimSpace(orderType))
	return t == "" || t == "STOP_MARKET" || t == "STOP"
}
