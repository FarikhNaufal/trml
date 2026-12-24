package posactor

import (
	"context"
	"time"

	"github.com/shopspring/decimal"
	"trml/internal/model"
	"trml/internal/storage"
)

// PlaceEntryResult summarizes the exchange response to PlaceEntryOrder.
type PlaceEntryResult struct {
	ExchangeOrderID    int64
	Status             model.OrderLifecycleStatus
	AvgPrice           decimal.Decimal
	ExecutedQty        decimal.Decimal
	Fee                decimal.Decimal
	IsMaker            bool
	Uncertain          bool // True on HTTP 503, timeout, transport error, or -2013 on MARKET.
	MissingFillDetails bool // True when MARKET returns empty avgPrice/executedQty (A3).
}

// OrderQueryResult summarizes CancelOrder or QueryOrder outcomes.
type OrderQueryResult struct {
	Found           bool
	ExchangeOrderID int64
	ClientOrderID   string
	Side            model.Side
	Status          model.OrderLifecycleStatus
	OrigQty         decimal.Decimal
	ExecutedQty     decimal.Decimal
	AvgPrice        decimal.Decimal
	Uncertain       bool
}

// StopOrderRequest submits a qty-based reduceOnly STOP_MARKET order (never closePosition=true).
type StopOrderRequest struct {
	Symbol       string
	ExitSide     model.Side
	Qty          decimal.Decimal
	StopPrice    decimal.Decimal
	ClientAlgoID string
}

// StopOrderResult summarizes PlaceStopOrder response.
type StopOrderResult struct {
	AlgoID           int64
	ClientAlgoID     string
	ImmediateTrigger bool // True on Binance -2021 ("Order would immediately trigger").
	Uncertain        bool
}

// MarketCloseRequest submits a reduceOnly MARKET close order.
type MarketCloseRequest struct {
	Symbol        string
	PositionSide  model.Side
	Qty           decimal.Decimal
	ClientOrderID string
	Reason        string
	RefPrice      decimal.Decimal
}

// MarketCloseResult summarizes MarketClose execution.
type MarketCloseResult struct {
	OrderID     int64
	AvgPrice    decimal.Decimal
	ExecutedQty decimal.Decimal
	Fee         decimal.Decimal
	RealizedPnL decimal.Decimal
	Uncertain   bool
}

// ExchangePosition captures an open position reported by the exchange.
type ExchangePosition struct {
	Symbol        string
	Side          model.Side
	Qty           decimal.Decimal
	EntryPrice    decimal.Decimal
	UnrealizedPnL decimal.Decimal
}

// AccountSnapshot captures wallet/margin balances and active positions from the exchange.
type AccountSnapshot struct {
	WalletBalance     decimal.Decimal
	AvailableBalance  decimal.Decimal
	UnrealizedPnL     decimal.Decimal
	Positions         map[string]ExchangePosition
	EventTime         time.Time
	ExchangeEventTime time.Time
	IsFullSnapshot    bool
}

// OpenOrderInfo describes a resting regular order on the exchange.
type OpenOrderInfo struct {
	OrderID       int64
	ClientOrderID string
	Symbol        string
	Side          model.Side
	Type          string
	Status        model.OrderLifecycleStatus
	OrigQty       decimal.Decimal
	ExecutedQty   decimal.Decimal
	Price         decimal.Decimal
	ReduceOnly    bool
	CreatedAt     time.Time
}

// OpenStopInfo describes an open conditional STOP order on the exchange.
type OpenStopInfo struct {
	AlgoID        int64
	ClientAlgoID  string
	Symbol        string
	Side          model.Side
	OrderType     string
	Qty           decimal.Decimal
	TriggerPrice  decimal.Decimal
	ClosePosition bool
	ReduceOnly    bool
}

// ClosedTradeLookupRequest provides context to enrich a closed trade's realized PnL & funding.
type ClosedTradeLookupRequest struct {
	Symbol        string
	Side          model.Side
	StrategyID    string
	ClientOrderID string
	Qty           decimal.Decimal
	EntryPrice    decimal.Decimal
	InitialSL     decimal.Decimal
	SLPrice       decimal.Decimal
	TPPrice       decimal.Decimal
	OpenTime      time.Time
	ClosedAt      time.Time
	EntryFee      decimal.Decimal
	ExitRealized  decimal.Decimal
	ExitFee       decimal.Decimal
	FundingPaid   decimal.Decimal
	MAE           float64
	MFE           float64
	SignalAuditID int64
	ExitReason    string
	TakerFeeRate  float64
}

// ClosedTradeFillSummary holds authoritative exit fill/funding details from the exchange.
type ClosedTradeFillSummary struct {
	ExitPrice  decimal.Decimal
	NetPnL     decimal.Decimal
	HasNetPnL  bool
	ExitReason string
	ClosedAt   time.Time
	FundingPnL decimal.Decimal
}

// ExchangeAdapter is the thin execution interface shared by live (Binance) and dry-run (simulated exchange).
type ExchangeAdapter interface {
	Name() string
	IsSimulated() bool
	PlaceEntryOrder(ctx context.Context, intent model.OrderIntent) (PlaceEntryResult, error)
	CancelOrder(ctx context.Context, symbol string, exchangeOrderID int64, clientOrderID string) (OrderQueryResult, error)
	QueryOrder(ctx context.Context, symbol string, exchangeOrderID int64, clientOrderID string) (OrderQueryResult, error)
	PlaceStopOrder(ctx context.Context, req StopOrderRequest) (StopOrderResult, error)
	CancelStopOrder(ctx context.Context, symbol string, algoID int64, clientAlgoID string) error
	MarketClose(ctx context.Context, req MarketCloseRequest) (MarketCloseResult, error)
	FetchAccountSnapshot(ctx context.Context) (AccountSnapshot, error)
	FetchOpenOrders(ctx context.Context, symbol string) ([]OpenOrderInfo, error)
	FetchOpenStops(ctx context.Context, symbol string) ([]OpenStopInfo, error)
	FetchClosedTradePnL(ctx context.Context, req ClosedTradeLookupRequest) (*ClosedTradeFillSummary, error)
	ConfirmPositionZero(ctx context.Context, symbol string) (bool, error)
}

// PersistedPosition is the durable snapshot saved/restored by StateStore for both live and dry-run.
type PersistedPosition struct {
	Symbol                   string
	ClientOrderID            string
	Side                     model.Side
	StrategyID               string
	EntryOrderType           string
	Qty                      decimal.Decimal
	InitialQty               decimal.Decimal
	ProtectedQty             decimal.Decimal
	EntryPrice               decimal.Decimal
	EntryFee                 decimal.Decimal
	SLOrderID                int64
	SLClientAlgoID           string
	SLPrice                  decimal.Decimal
	InitialSLPrice           decimal.Decimal
	TPOrderID                int64
	TPClientAlgoID           string
	TPPrice                  decimal.Decimal
	ATRAtEntry               decimal.Decimal
	ProtectionTier           int
	SignalAuditID            int64
	OpenTime                 time.Time
	UpdatedAt                time.Time
	LastMarkPrice            decimal.Decimal
	MarkUpdatedAt            time.Time
	MaxMAE                   float64
	MaxMFE                   float64
	PeakPrice                decimal.Decimal
	FundingPaid              decimal.Decimal
	LastFundingEpoch         int64
	PendingExitReason        string
	PendingExitStrategyID    string
	PendingExitSide          model.Side
	PendingExitClientOrderID string
}

// ClosedTradeEvent carries the finalized trade ledger record emitted on close.
type ClosedTradeEvent struct {
	ClientOrderID string
	Symbol        string
	Side          string
	StrategyID    string
	ConfigHash    string
	Qty           decimal.Decimal
	EntryPrice    decimal.Decimal
	ExitPrice     decimal.Decimal
	SLPrice       decimal.Decimal
	TPPrice       decimal.Decimal
	NetPnL        decimal.Decimal
	ExitReason    string
	OpenedAt      time.Time
	ClosedAt      time.Time
	MAE           float64
	MFE           float64
	SignalAuditID int64
}

// RiskStateSnapshot exposes current actor risk/equity/breaker state for persistence and telemetry.
type RiskStateSnapshot struct {
	EpochDay             int64
	SessionStartEquity   decimal.Decimal
	DailyBreakerTripped  bool
	WeekStartEpochDay    int64
	WeekStartEquity      decimal.Decimal
	WeeklyBreakerTripped bool
	PeakEquity           decimal.Decimal
	PeakBreakerTripped   bool
	WalletBalance        decimal.Decimal
	EffectiveEquity      decimal.Decimal
	AvailableBalance     decimal.Decimal
	DailyOrdersEpochDay  int64
	DailyOrdersCount     int
	RecoveryFailed       bool
	RecoveryReason       string
	BootReconciled       bool
}

// ActivePositionView is a safe immutable DTO snapshot of an open position.
type ActivePositionView struct {
	Symbol             string
	Side               string
	StrategyID         string
	Qty                string
	EntryPrice         float64
	MarkPrice          float64
	SLPrice            float64
	TPPrice            float64
	UnrealizedPnL      float64
	UnrealizedROEPct   float64
	OpenTimeUTC        string
	DurationSec        int64
	IsBreakEven        bool
	ProtectionTier     int
	TrailActivatePrice float64
	PeakPrice          float64
}

// StateStore abstracts durable persistence for the Position Owner Actor.
// All methods may be nil-safe when no store is passed in pure unit tests.
type StateStore interface {
	SaveEntryIntentSync(ctx context.Context, intent model.OrderIntent) error
	DeleteEntryIntent(ctx context.Context, clientOrderID string) error
	LoadEntryIntents(ctx context.Context) ([]storage.StoredLiveEntryIntent, error)
	SavePosition(ctx context.Context, pos PersistedPosition) error
	DeletePosition(ctx context.Context, symbol string) error
	LoadPositions(ctx context.Context) ([]PersistedPosition, error)
	RecordTradeClose(ctx context.Context, rec ClosedTradeEvent, risk RiskStateSnapshot) error
	SaveDailyOrderCount(ctx context.Context, epochDay int64, count int) error
	SavePeakState(ctx context.Context, peakEquity decimal.Decimal, breakerTripped bool) error
	SaveDailyState(ctx context.Context, epochDay int64, startEq, realEq decimal.Decimal, tripped bool) error
	SaveWeeklyState(ctx context.Context, weekStartEpochDay int64, startEq, realEq decimal.Decimal, tripped bool) error
	RecordSlippage(ctx context.Context, rec model.ExecutionSlippageRecord) error
	UpsertOrderLifecycle(ctx context.Context, rec model.ExecutionOrderLifecycle) error
}
