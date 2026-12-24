package broker

import (
	"context"
	"fmt"
	"log/slog"
	"slices"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/shopspring/decimal"
	"trml/internal/broker/protection"
	"trml/internal/model"
)

type LiveBrokerConfig struct {
	MaxSlots                 int
	MaxDailyDrawdownPct      float64
	MaxWeeklyDrawdownPct     float64
	MaxPeakDrawdownPct       float64
	HardCaps                 protection.HardRiskCaps
	AccountLeverage          float64
	MaxAccountStaleness      time.Duration
	LimitOrderTimeout        time.Duration
	MaxHoldingDuration       time.Duration
	StaleLossExitDuration    time.Duration
	MaxMarkStaleness         time.Duration
	BreakEvenTriggerATR      float64
	Tier1BEEnabled           bool
	Tier1BETriggerLongATR    float64
	Tier1BETriggerShortATR   float64
	Tier2ProfitLockEnabled   bool
	Tier2ProfitLockATR       float64
	Tier2ProfitLockOffsetATR float64
	RunnerBECushionATR       float64
	TrailingEnabled          bool
	ChandelierTrailing       bool
	TrailingActivateATR      float64
	TrailingDistanceATR      float64
	MinBreakEvenOffsetPct    float64
	SlippageRate             float64
	TakerFeeRate             float64
	MakerFeeRate             float64
	EntryOrderType           string
	MaxEntryRepegAttempts    int
	MaxEntryRepegDriftPct    float64
	StrategyExitProfiles     map[string]protection.StrategyExitProfile
}

type LiveOpenPosition struct {
	ClientOrderID            string
	Symbol                   string
	Side                     model.Side
	StrategyID               string
	Qty                      decimal.Decimal
	InitialQty               decimal.Decimal
	ProtectedQty             decimal.Decimal
	EntryPrice               decimal.Decimal
	SLOrderID                int64
	SLClientAlgoID           string
	SLPrice                  decimal.Decimal
	InitialSLPrice           decimal.Decimal
	TPOrderID                int64
	TPClientAlgoID           string
	TPPrice                  decimal.Decimal
	TP1Price                 decimal.Decimal
	TP1OrderID               int64
	TP1ClientOrderID         string
	IsTP1Hit                 bool
	ATRAtEntry               decimal.Decimal
	ProtectionTier           int
	SignalAuditID            int64
	OpenTime                 time.Time
	MaxMAE                   float64
	MaxMFE                   float64
	PeakPrice                decimal.Decimal
	UpdatedAt                time.Time
	PendingExitReason        string
	PendingExitStrategyID    string
	PendingExitSide          model.Side
	PendingExitClientOrderID string
}

type AlgoOrderVerifyResult struct {
	SLAlive         bool
	SLAlgoID        int64
	SLQty           decimal.Decimal
	SLClosePosition bool
	TPAlive         bool
	TPAlgoID        int64
	TPQty           decimal.Decimal
	TPClosePosition bool
}

type pendingStrategyExit struct {
	symbol        string
	strategyID    string
	clientOrderID string
	openTime      time.Time
	qty           decimal.Decimal
	entryPrice    decimal.Decimal
	generation    uint64
	side          model.Side
	reason        string
	requestedAt   time.Time
}

type brokerOpsState struct {
	ignoredOrphanSymbols    map[string]bool                 // symbol -> unmanaged orphan ignored per ORPHAN_POSITION_POLICY=IGNORE
	recentlyClosedClientIDs map[string]time.Time            // clientOrderID -> timestamp closed to ignore late WS/Query replays
	staleExitExchangeIDs    map[int64]time.Time             // exchangeOrderID -> timestamp detached on close/flip to fence late WS exit frames
	emergencyFailBackoff    map[string]time.Time            // symbol -> backoff timestamp after failed 3x emergency close attempts
	pendingStrategyExits    map[string]*pendingStrategyExit // symbol -> durable structural exit awaiting position flat confirmation
	positionGenerations     map[string]uint64               // symbol -> monotonic generation bumped on flat/side-flip to fence stale intents
	pendingRepairClientSL   map[string]string               // symbol -> reused SL repair clientAlgoID until exchange state is resolved
}

func isSLStrictlyTighter(side model.Side, currentSL, candSL decimal.Decimal) bool {
	if candSL.LessThanOrEqual(decimal.Zero) {
		return false
	}
	if side == model.SideLong {
		return candSL.GreaterThan(currentSL)
	}
	return currentSL.IsZero() || candSL.LessThan(currentSL)
}

type BinanceLiveBroker struct {
	Mu                      sync.Mutex
	Cfg                     LiveBrokerConfig
	SessionStartEpochDay    int64
	SessionStartEquityUSDT  decimal.Decimal
	WeekStartEpochDayUTC    int64
	WeekStartEquityUSDT     decimal.Decimal
	WalletBalanceUSDT       decimal.Decimal
	UnrealizedPnLUSDT       decimal.Decimal
	AvailableBalanceUSDT    decimal.Decimal
	PeakEffectiveEquityUSDT decimal.Decimal
	LastAccountUpdateTime   time.Time
	CircuitBreakerTripped   bool
	WeeklyBreakerTripped    bool
	PeakBreakerTripped      bool
	DailyOrdersEpochDay     int64
	DailyOrdersCount        int
	RiskStateRecoveryFailed bool
	RiskStateRecoveryReason string

	OrdersByClient      map[string]*model.LiveOrderRecord
	OrdersByExchangeID  map[int64]*model.LiveOrderRecord
	Protections         map[string]*model.LivePositionProtection
	ActivePositions     map[string]decimal.Decimal // symbol -> current position qty
	InitialQtys         map[string]decimal.Decimal // symbol -> initial position qty
	InitialSLPrices     map[string]decimal.Decimal // symbol -> initial SL price
	PositionOpenTimes   map[string]time.Time       // symbol -> time position was opened
	PositionSides       map[string]model.Side      // symbol -> position side
	PositionEntryPrices map[string]decimal.Decimal // symbol -> entry price
	ClosingInFlight     map[string]bool            // symbol -> true if emergency market close in flight
	TPRepairInFlight    map[string]bool            // symbol -> true if TP repair order in flight
	AlgoUpdateInFlight  map[string]bool            // symbol -> true if algo order update goroutine in flight
	LastAlgoUpdateTimes map[string]time.Time       // symbol -> time of last algo order update
	LastSentSLPrices    map[string]decimal.Decimal // symbol -> last stop loss price sent to exchange
	ActiveMAE           map[string]float64         // symbol -> max adverse excursion pct
	ActiveMFE           map[string]float64         // symbol -> max favorable excursion pct
	ProtectionTiers     map[string]int             // symbol -> current protection tier (0, 1, 2, 3)
	ATRAtEntry          map[string]decimal.Decimal // symbol -> atr at entry
	PeakPrices          map[string]decimal.Decimal // symbol -> highest (long) or lowest (short) mark price

	PositionClientOrderIDs      map[string]string          // symbol -> clientOrderID of original entry
	PositionStrategyIDs         map[string]string          // symbol -> strategyID of original entry
	PositionEntryOrderTypes     map[string]string          // symbol -> effective entry order type ("LIMIT" / "MARKET")
	ClosingReason               map[string]string          // symbol -> reason for closing (e.g. TIME_STOP_MAX_HOLDING)
	PositionUnrealizedPnLs      map[string]decimal.Decimal // symbol -> latest unrealized PnL per symbol
	LastMarkPrices              map[string]decimal.Decimal // symbol -> latest mark price from OnRealtimeTick
	LastMarkUpdatedAt           map[string]time.Time       // symbol -> timestamp of latest mark price tick
	EntryFeesUSDT               map[string]decimal.Decimal // symbol -> accumulated entry commissions in USD
	EntryWasMaker               map[string]bool            // symbol -> true if entry filled as maker
	ExitRealizedProfits         map[string]decimal.Decimal // symbol -> accumulated partial exit realizedProfit
	ExitFeesUSDT                map[string]decimal.Decimal // symbol -> accumulated partial exit commissions in USD
	ReservedEntryMargins        map[string]decimal.Decimal // clientOrderID -> locally reserved initial margin pending REST sync
	LastAlgoFailTimes           map[string]time.Time       // symbol -> last dynamic/BE SL placement failure timestamp
	LastClosingAttempt          map[string]time.Time       // symbol -> last successful EmergencyMarketClose dispatch timestamp
	LastAccountPosPrevQty       map[string]decimal.Decimal // symbol -> pre-reduction position qty observed in ACCOUNT_UPDATE
	LastWSCloseDetectedAt       map[string]time.Time       // symbol -> timestamp ACCOUNT_UPDATE first observed pa=0
	LastSLVerifiedAt            map[string]time.Time       // symbol -> last periodic VerifyAlgoOrderDetails check timestamp
	ops                         brokerOpsState
	lastAsyncRefresh            time.Time // debounce timestamp for background RefreshAccount
	accountRefreshSeq           atomic.Uint64
	wsAccountEventSeq           atomic.Uint64
	appliedAccountRefreshSeq    uint64
	lastWSAccountEventTime      time.Time
	peakNotifyMu                sync.Mutex
	orderCountNotifyMu          sync.Mutex
	shuttingDown                atomic.Bool
	suppressPositionPersistence atomic.Bool

	PlaceEntryFn                 func(ctx context.Context, intent model.OrderIntent) (exchangeOrderID int64, err error)
	PlaceMarketEntryFn           func(ctx context.Context, intent model.OrderIntent) (exchangeOrderID int64, err error)
	PlaceMarketEntryWithResultFn func(ctx context.Context, intent model.OrderIntent) (exchangeOrderID int64, avgPrice, executedQty decimal.Decimal, status model.OrderLifecycleStatus, err error)
	PlaceAlgoOrderFn             func(ctx context.Context, symbol string, side model.Side, orderType string, qty, triggerPrice decimal.Decimal, clientAlgoID string) (algoID int64, err error)
	MarketCloseFn                func(ctx context.Context, symbol string, side model.Side, qty decimal.Decimal, clientOrderID string) (orderID int64, avgPrice, executedQty decimal.Decimal, err error)
	PlaceLimitCloseFn            func(ctx context.Context, symbol string, side model.Side, qty, price decimal.Decimal, clientOrderID string) (orderID int64, actualClientOrderID string, err error)
	CancelOrderFn                func(ctx context.Context, symbol string, exchangeOrderID int64, clientOrderID string) error
	CancelOrderWithResultFn      func(ctx context.Context, symbol string, exchangeOrderID int64, clientOrderID string) (*model.LiveOrderRecord, error)
	CancelAlgoOrderFn            func(ctx context.Context, symbol string, algoID int64) error
	VerifyAlgoOrderFn            func(ctx context.Context, symbol string, slAlgoID, tpAlgoID int64, clientSLID, clientTPID string) (slAlive, tpAlive bool, err error)
	VerifyAlgoOrderDetailsFn     func(ctx context.Context, symbol string, slAlgoID, tpAlgoID int64, clientSLID, clientTPID string) (AlgoOrderVerifyResult, error)
	ConfirmPositionZeroFn        func(ctx context.Context, symbol string) (isZero bool, err error)
	EmergencyMarketCloseFn       func(ctx context.Context, symbol string, side model.Side, qty decimal.Decimal, reason string) error
	QueryOrderFn                 func(ctx context.Context, symbol string, clientOrderID string) (*model.LiveOrderRecord, error)
	GetExchangeFilterFn          func(symbol string) (model.ExchangeFilter, bool)
	GetBestQuoteFn               func(symbol string) (bestBid, bestAsk float64, ok bool)
	OnTradeClosedFn              func(rec TradeClosedRecord)
	OnSlippageRecordedFn         func(rec model.ExecutionSlippageRecord)
	OnOrderLifecycleFn           func(rec model.ExecutionOrderLifecycle)
	OnPeakStateChangedFn         func(peakEquity decimal.Decimal, breakerTripped bool)
	OnDailyOrderCountChangedFn   func(epochDay int64, count int)
	OnCooldownRecordedFn         func(symbol string, closedAt time.Time, exitReason string)
	OnStrategyCooldownRecordedFn func(symbol, strategyID string, closedAt time.Time, exitReason string)
	OnPositionSavedFn            func(pos LiveOpenPosition)
	OnPositionDeletedFn          func(symbol string)
	OnEntryIntentPersistSyncFn   func(intent model.OrderIntent) error
	OnEntryIntentDeleteFn        func(clientOrderID string)
	FetchAccountFn               func(ctx context.Context) (walletBal, unrealizedPnL, availBal decimal.Decimal, positions map[string]model.LivePosition, err error)
	FetchUserTradesFn            func(ctx context.Context, symbol string, startTime time.Time, limit int) ([]model.LiveUserTrade, error)
	FetchFundingIncomeFn         func(ctx context.Context, symbol string, startTime, endTime time.Time) (decimal.Decimal, error)

	eventQueue   []LivePositionEvent
	eventCond    *sync.Cond
	eventWg      sync.WaitGroup
	asyncWg      sync.WaitGroup
	eventMu      sync.Mutex
	acceptClosed bool
	eventClosed  bool
}

func (b *BinanceLiveBroker) emitSlippageRecord(rec model.ExecutionSlippageRecord) {
	if rec.Mode == "" {
		rec.Mode = "LIVE"
	}
	if rec.Sleeve == "" {
		rec.Sleeve = model.SleeveFromStrategyID(rec.StrategyID)
	}
	if rec.ExecutedAt.IsZero() {
		rec.ExecutedAt = time.Now().UTC()
	}
	if rec.NotionalUSDT.IsZero() && rec.FillPrice.GreaterThan(decimal.Zero) && rec.Qty.GreaterThan(decimal.Zero) {
		rec.NotionalUSDT = rec.FillPrice.Mul(rec.Qty)
	}
	slog.Info("LIVE_SLIPPAGE",
		"symbol", rec.Symbol,
		"sleeve", rec.Sleeve,
		"strategyID", rec.StrategyID,
		"kind", rec.Kind,
		"exitReason", rec.ExitReason,
		"orderType", rec.OrderType,
		"execSide", rec.ExecSide,
		"refSource", rec.RefSource,
		"refPrice", rec.RefPrice,
		"fillPrice", rec.FillPrice,
		"slippageBps", fmt.Sprintf("%.2f", rec.SlippageBps),
		"notionalUSDT", rec.NotionalUSDT,
		"clientOrderID", rec.ClientOrderID,
	)
	if cb := b.OnSlippageRecordedFn; cb != nil {
		recCopy := rec
		b.goAsync(func() { cb(recCopy) })
	}
}

func (b *BinanceLiveBroker) emitOrderLifecycle(rec model.ExecutionOrderLifecycle) {
	if b == nil || b.OnOrderLifecycleFn == nil || strings.TrimSpace(rec.ClientOrderID) == "" {
		return
	}
	if rec.Mode == "" {
		rec.Mode = "LIVE"
	}
	rec.StrategyID = normalizeBrokerStrategyID(rec.StrategyID)
	if rec.Sleeve == "" {
		rec.Sleeve = model.SleeveFromStrategyID(rec.StrategyID)
	}
	if rec.SubmittedAt.IsZero() {
		rec.SubmittedAt = time.Now().UTC()
	}
	cb := b.OnOrderLifecycleFn
	recCopy := rec
	b.goAsync(func() { cb(recCopy) })
}

func (b *BinanceLiveBroker) buildEntryLifecycleFromRecord(rec *model.LiveOrderRecord, status, termReason string, now time.Time) model.ExecutionOrderLifecycle {
	if rec == nil {
		return model.ExecutionOrderLifecycle{}
	}
	sigPrice := rec.RefPrice
	if sigPrice.LessThanOrEqual(decimal.Zero) {
		sigPrice = rec.LimitPrice
	}
	subAt := rec.CreatedAt
	if subAt.IsZero() {
		subAt = now
	}
	var firstFillAt, termAt time.Time
	if rec.CumulativeFilledQty.GreaterThan(decimal.Zero) {
		firstFillAt = now
	}
	switch status {
	case "FILLED", "EXPIRED", "CANCELED", "REJECTED":
		termAt = now
	}
	return model.ExecutionOrderLifecycle{
		ClientOrderID:  rec.ClientOrderID,
		Mode:           "LIVE",
		Symbol:         rec.Symbol,
		Side:           string(rec.Side),
		StrategyID:     normalizeBrokerStrategyID(rec.StrategyID),
		OrderType:      effectiveEntryOrderType(rec.EntryOrderType, b.Cfg.EntryOrderType),
		SignalPrice:    sigPrice,
		LimitPrice:     rec.LimitPrice,
		SLPrice:        rec.SLPrice,
		TargetQty:      rec.TargetQty,
		FilledQty:      rec.CumulativeFilledQty,
		AvgFillPrice:   rec.AvgPrice,
		Status:         status,
		TerminalReason: termReason,
		SubmittedAt:    subAt,
		FirstFillAt:    firstFillAt,
		TerminalAt:     termAt,
	}
}

func (b *BinanceLiveBroker) goAsync(fn func()) {
	b.eventMu.Lock()
	if b.acceptClosed {
		b.eventMu.Unlock()
		return
	}
	b.asyncWg.Add(1)
	b.eventMu.Unlock()
	go func() {
		defer b.asyncWg.Done()
		fn()
	}()
}

type LivePositionEventType int

const (
	LivePositionEventSave LivePositionEventType = iota
	LivePositionEventDelete
)

type LivePositionEvent struct {
	Type   LivePositionEventType
	Pos    LiveOpenPosition
	Symbol string
}

func NewBinanceLiveBroker(cfg LiveBrokerConfig) *BinanceLiveBroker {
	if cfg.MaxSlots <= 0 {
		cfg.MaxSlots = 3
	}
	if cfg.MaxDailyDrawdownPct == 0 {
		cfg.MaxDailyDrawdownPct = -0.05
	}
	cfg.MaxPeakDrawdownPct = protection.NormalizePeakDrawdownLimit(cfg.MaxPeakDrawdownPct)
	cfg.HardCaps = protection.NormalizeHardRiskCaps(cfg.HardCaps)
	if cfg.AccountLeverage <= 0 {
		cfg.AccountLeverage = 8.0
	}
	if cfg.MaxAccountStaleness <= 0 {
		cfg.MaxAccountStaleness = 60 * time.Second
	}
	if cfg.LimitOrderTimeout <= 0 {
		cfg.LimitOrderTimeout = defaultLimitOrderTimeout
	}
	if cfg.MaxHoldingDuration <= 0 {
		cfg.MaxHoldingDuration = 4 * time.Hour
	}
	if cfg.MaxMarkStaleness <= 0 {
		cfg.MaxMarkStaleness = 15 * time.Second
	}
	if cfg.MinBreakEvenOffsetPct <= 0 {
		cfg.MinBreakEvenOffsetPct = 0.0010
	}
	b := &BinanceLiveBroker{
		Cfg:                     cfg,
		OrdersByClient:          make(map[string]*model.LiveOrderRecord),
		OrdersByExchangeID:      make(map[int64]*model.LiveOrderRecord),
		Protections:             make(map[string]*model.LivePositionProtection),
		ActivePositions:         make(map[string]decimal.Decimal),
		InitialQtys:             make(map[string]decimal.Decimal),
		InitialSLPrices:         make(map[string]decimal.Decimal),
		PositionOpenTimes:       make(map[string]time.Time),
		PositionSides:           make(map[string]model.Side),
		PositionEntryPrices:     make(map[string]decimal.Decimal),
		ClosingInFlight:         make(map[string]bool),
		TPRepairInFlight:        make(map[string]bool),
		AlgoUpdateInFlight:      make(map[string]bool),
		LastAlgoUpdateTimes:     make(map[string]time.Time),
		LastSentSLPrices:        make(map[string]decimal.Decimal),
		ActiveMAE:               make(map[string]float64),
		ActiveMFE:               make(map[string]float64),
		ProtectionTiers:         make(map[string]int),
		ATRAtEntry:              make(map[string]decimal.Decimal),
		PeakPrices:              make(map[string]decimal.Decimal),
		PositionClientOrderIDs:  make(map[string]string),
		PositionStrategyIDs:     make(map[string]string),
		PositionEntryOrderTypes: make(map[string]string),
		ClosingReason:           make(map[string]string),
		PositionUnrealizedPnLs:  make(map[string]decimal.Decimal),
		LastMarkPrices:          make(map[string]decimal.Decimal),
		LastMarkUpdatedAt:       make(map[string]time.Time),
		EntryFeesUSDT:           make(map[string]decimal.Decimal),
		EntryWasMaker:           make(map[string]bool),
		ExitRealizedProfits:     make(map[string]decimal.Decimal),
		ExitFeesUSDT:            make(map[string]decimal.Decimal),
		ReservedEntryMargins:    make(map[string]decimal.Decimal),
		LastAlgoFailTimes:       make(map[string]time.Time),
		LastClosingAttempt:      make(map[string]time.Time),
		LastAccountPosPrevQty:   make(map[string]decimal.Decimal),
	}
	b.eventCond = sync.NewCond(&b.eventMu)
	b.startEventWorker()
	return b
}

func (b *BinanceLiveBroker) startEventWorker() {
	b.eventWg.Add(1)
	go func() {
		defer b.eventWg.Done()
		for {
			b.eventMu.Lock()
			for len(b.eventQueue) == 0 && !b.eventClosed {
				b.eventCond.Wait()
			}
			if len(b.eventQueue) == 0 && b.eventClosed {
				b.eventMu.Unlock()
				return
			}
			evt := b.eventQueue[0]
			b.eventQueue[0] = LivePositionEvent{}
			b.eventQueue = b.eventQueue[1:]
			if len(b.eventQueue) == 0 {
				b.eventQueue = nil
			}
			b.eventMu.Unlock()
			b.dispatchPositionEvent(evt)
		}
	}()
}

func (b *BinanceLiveBroker) dispatchPositionEvent(evt LivePositionEvent) {
	if evt.Type == LivePositionEventSave && b.OnPositionSavedFn != nil {
		b.OnPositionSavedFn(evt.Pos)
	} else if evt.Type == LivePositionEventDelete && b.OnPositionDeletedFn != nil {
		b.OnPositionDeletedFn(evt.Symbol)
	}
}

func (b *BinanceLiveBroker) enqueuePositionEvent(evt LivePositionEvent) {
	b.eventMu.Lock()
	if b.eventClosed {
		b.eventMu.Unlock()
		return
	}
	if b.eventCond == nil {
		b.eventMu.Unlock()
		b.dispatchPositionEvent(evt)
		return
	}
	b.eventQueue = append(b.eventQueue, evt)
	b.eventCond.Signal()
	b.eventMu.Unlock()
}

func (b *BinanceLiveBroker) Close() {
	b.eventMu.Lock()
	if b.acceptClosed {
		b.eventMu.Unlock()
		return
	}
	b.acceptClosed = true
	b.eventMu.Unlock()

	// Tunggu seluruh goroutine asinkron selesai men-enqueue Save/Delete terakhir secara FIFO sebelum menutup worker.
	b.asyncWg.Wait()

	b.eventMu.Lock()
	b.eventClosed = true
	if b.eventCond != nil {
		b.eventCond.Broadcast()
	}
	b.eventMu.Unlock()

	b.eventWg.Wait()
}

// ClearSymbolState menghapus state in-memory sebuah simbol secara aman di bawah lock.
func (b *BinanceLiveBroker) ClearSymbolState(symbol string) {
	if symbol == "" {
		return
	}
	b.Mu.Lock()
	defer b.Mu.Unlock()
	b.clearSymbolStateLocked(symbol)
}

func (b *BinanceLiveBroker) SetSuppressPositionPersistence(suppress bool) {
	if b == nil {
		return
	}
	b.suppressPositionPersistence.Store(suppress)
}

func (b *BinanceLiveBroker) PersistAllOpenPositions() {
	if b == nil || b.suppressPositionPersistence.Load() {
		return
	}
	b.Mu.Lock()
	defer b.Mu.Unlock()
	for sym, qty := range b.ActivePositions {
		if qty.GreaterThan(decimal.Zero) {
			b.notifyPositionSavedLocked(sym)
		}
	}
}

func (b *BinanceLiveBroker) notifyPositionSavedLocked(symbol string) {
	if b.OnPositionSavedFn == nil || b.suppressPositionPersistence.Load() {
		return
	}
	qty, ok := b.ActivePositions[symbol]
	if !ok || qty.LessThanOrEqual(decimal.Zero) {
		return
	}
	prot, hasProt := b.Protections[symbol]
	if !hasProt {
		return
	}
	initialQty := b.InitialQtys[symbol]
	if initialQty.IsZero() {
		initialQty = qty
	}
	initialSL := b.InitialSLPrices[symbol]
	if initialSL.IsZero() {
		initialSL = prot.SLPrice
	}
	savedPos := LiveOpenPosition{
		ClientOrderID:  b.PositionClientOrderIDs[symbol],
		Symbol:         symbol,
		Side:           prot.Side,
		StrategyID:     normalizeBrokerStrategyID(b.PositionStrategyIDs[symbol]),
		Qty:            qty,
		InitialQty:     initialQty,
		EntryPrice:     b.PositionEntryPrices[symbol],
		SLOrderID:      prot.SLOrderID,
		SLClientAlgoID: prot.SLClientAlgoID,
		SLPrice:        prot.SLPrice,
		InitialSLPrice: initialSL,
		TPOrderID:      prot.TPOrderID,
		TPClientAlgoID: prot.TPClientAlgoID,
		TPPrice:        prot.TPPrice,
		ATRAtEntry:     b.ATRAtEntry[symbol],
		ProtectionTier: b.ProtectionTiers[symbol],
		SignalAuditID:  prot.SignalAuditID,
		OpenTime:       b.PositionOpenTimes[symbol],
		MaxMAE:         b.ActiveMAE[symbol],
		MaxMFE:         b.ActiveMFE[symbol],
		PeakPrice:      b.PeakPrices[symbol],
		UpdatedAt:      time.Now().UTC(),
	}
	if pend := b.ops.pendingStrategyExits[symbol]; pend != nil {
		savedPos.PendingExitReason = pend.reason
		savedPos.PendingExitStrategyID = pend.strategyID
		savedPos.PendingExitSide = pend.side
		savedPos.PendingExitClientOrderID = pend.clientOrderID
	}
	b.enqueuePositionEvent(LivePositionEvent{
		Type: LivePositionEventSave,
		Pos:  savedPos,
	})
}

func (b *BinanceLiveBroker) notifyPositionDeleted(symbol string) {
	if b.suppressPositionPersistence.Load() {
		return
	}
	b.enqueuePositionEvent(LivePositionEvent{
		Type:   LivePositionEventDelete,
		Symbol: symbol,
	})
}

func (b *BinanceLiveBroker) IsAccountStale(now time.Time) bool {
	b.Mu.Lock()
	defer b.Mu.Unlock()
	if b.LastAccountUpdateTime.IsZero() {
		return true
	}
	if b.Cfg.MaxAccountStaleness <= 0 {
		return false
	}
	return now.Sub(b.LastAccountUpdateTime) > b.Cfg.MaxAccountStaleness
}

func (b *BinanceLiveBroker) hasPendingEntryOrderLocked(symbol string) bool {
	for _, ord := range b.OrdersByClient {
		if ord != nil && ord.Symbol == symbol && ord.IsEntry &&
			(ord.Status == model.StatusNew || ord.Status == model.StatusPendingNew || ord.Status == model.StatusPartiallyFilled) {
			return true
		}
	}
	return false
}

func (b *BinanceLiveBroker) activeSymbolsLocked() map[string]struct{} {
	active := make(map[string]struct{}, len(b.ActivePositions)+len(b.Protections))
	for sym, posQty := range b.ActivePositions {
		if posQty.GreaterThan(decimal.Zero) {
			active[sym] = struct{}{}
		}
	}
	for sym, prot := range b.Protections {
		if prot != nil {
			active[sym] = struct{}{}
		}
	}
	for _, ord := range b.OrdersByClient {
		if ord != nil && ord.IsEntry &&
			(ord.Status == model.StatusNew || ord.Status == model.StatusPendingNew || ord.Status == model.StatusPartiallyFilled) {
			active[ord.Symbol] = struct{}{}
		}
	}
	return active
}

func (b *BinanceLiveBroker) recordRecentlyClosedLocked(clientOrderID string, now time.Time) {
	if clientOrderID == "" {
		return
	}
	if b.ops.recentlyClosedClientIDs == nil {
		b.ops.recentlyClosedClientIDs = make(map[string]time.Time)
	}
	for cid, closedAt := range b.ops.recentlyClosedClientIDs {
		if now.Sub(closedAt) > 10*time.Minute {
			delete(b.ops.recentlyClosedClientIDs, cid)
		}
	}
	b.ops.recentlyClosedClientIDs[clientOrderID] = now
}

func (b *BinanceLiveBroker) recentlyClosedClientIDLocked(clientOrderID string, now time.Time) bool {
	if clientOrderID == "" || b.ops.recentlyClosedClientIDs == nil {
		return false
	}
	closedAt, ok := b.ops.recentlyClosedClientIDs[clientOrderID]
	if !ok {
		return false
	}
	if now.Sub(closedAt) > 10*time.Minute {
		delete(b.ops.recentlyClosedClientIDs, clientOrderID)
		return false
	}
	return true
}

func (b *BinanceLiveBroker) markStaleExitOrderLocked(clientOrderID string, exchangeOrderID int64, now time.Time) {
	if clientOrderID != "" {
		b.recordRecentlyClosedLocked(clientOrderID, now)
	}
	if exchangeOrderID != 0 {
		if b.ops.staleExitExchangeIDs == nil {
			b.ops.staleExitExchangeIDs = make(map[int64]time.Time)
		}
		if len(b.ops.staleExitExchangeIDs) > 1000 {
			for id, ts := range b.ops.staleExitExchangeIDs {
				if now.Sub(ts) > 10*time.Minute {
					delete(b.ops.staleExitExchangeIDs, id)
				}
			}
		}
		b.ops.staleExitExchangeIDs[exchangeOrderID] = now
	}
}

func (b *BinanceLiveBroker) isStaleExitExchangeIDLocked(exchangeOrderID int64, now time.Time) bool {
	if exchangeOrderID == 0 || b.ops.staleExitExchangeIDs == nil {
		return false
	}
	ts, ok := b.ops.staleExitExchangeIDs[exchangeOrderID]
	if !ok {
		return false
	}
	if now.Sub(ts) > 10*time.Minute {
		delete(b.ops.staleExitExchangeIDs, exchangeOrderID)
		return false
	}
	return true
}

func (b *BinanceLiveBroker) detachStaleExitOrdersForSymbolLocked(symbol string, now time.Time) {
	if prot := b.Protections[symbol]; prot != nil {
		b.markStaleExitOrderLocked(prot.SLClientAlgoID, prot.SLOrderID, now)
		b.markStaleExitOrderLocked(prot.TPClientAlgoID, prot.TPOrderID, now)
	}
	for cID, ord := range b.OrdersByClient {
		if ord != nil && ord.Symbol == symbol && !ord.IsEntry {
			b.markStaleExitOrderLocked(cID, ord.ExchangeOrderID, now)
			if ord.ExchangeOrderID != 0 {
				delete(b.OrdersByExchangeID, ord.ExchangeOrderID)
			}
			delete(b.OrdersByClient, cID)
		}
	}
}

func (b *BinanceLiveBroker) cleanupClosedPositionLocked(symbol string) []model.LiveOrderRecord {
	now := time.Now().UTC()
	if baseCID := b.PositionClientOrderIDs[symbol]; baseCID != "" {
		b.recordRecentlyClosedLocked(baseCID, now)
	}
	b.detachStaleExitOrdersForSymbolLocked(symbol, now)
	var entryOrdersToCancel []model.LiveOrderRecord
	for _, ord := range b.OrdersByClient {
		if ord != nil && ord.Symbol == symbol && ord.IsEntry {
			b.recordRecentlyClosedLocked(ord.ClientOrderID, now)
			if ord.Status == model.StatusNew || ord.Status == model.StatusPendingNew || ord.Status == model.StatusPartiallyFilled {
				entryOrdersToCancel = append(entryOrdersToCancel, *ord)
			}
		}
	}
	b.clearSymbolStateLocked(symbol)
	return entryOrdersToCancel
}

func (b *BinanceLiveBroker) rollbackReservedEntryLocked(symbol, clientOrderID string) {
	delete(b.OrdersByClient, clientOrderID)
	delete(b.ReservedEntryMargins, clientOrderID)
	if qty, hasPos := b.ActivePositions[symbol]; !hasPos || qty.LessThanOrEqual(decimal.Zero) {
		delete(b.ATRAtEntry, symbol)
		delete(b.InitialSLPrices, symbol)
		delete(b.InitialQtys, symbol)
		if b.PositionClientOrderIDs[symbol] == clientOrderID {
			delete(b.PositionClientOrderIDs, symbol)
			delete(b.PositionStrategyIDs, symbol)
			delete(b.PositionEntryOrderTypes, symbol)
		}
		b.clearSymbolTransientMetadataLocked(symbol)
	}
}

func (b *BinanceLiveBroker) clearSymbolTransientMetadataLocked(symbol string) {
	delete(b.ClosingInFlight, symbol)
	delete(b.ClosingReason, symbol)
	delete(b.ProtectionTiers, symbol)
	delete(b.PeakPrices, symbol)
	delete(b.ActiveMAE, symbol)
	delete(b.ActiveMFE, symbol)
	delete(b.AlgoUpdateInFlight, symbol)
	delete(b.TPRepairInFlight, symbol)
	delete(b.LastAlgoUpdateTimes, symbol)
	delete(b.LastSentSLPrices, symbol)
	delete(b.LastMarkPrices, symbol)
	delete(b.LastMarkUpdatedAt, symbol)
	delete(b.PositionUnrealizedPnLs, symbol)
	delete(b.EntryFeesUSDT, symbol)
	delete(b.EntryWasMaker, symbol)
	delete(b.ExitRealizedProfits, symbol)
	delete(b.ExitFeesUSDT, symbol)
	delete(b.LastAlgoFailTimes, symbol)
	delete(b.LastClosingAttempt, symbol)
	delete(b.LastAccountPosPrevQty, symbol)
	delete(b.ops.pendingStrategyExits, symbol)
	delete(b.ops.pendingRepairClientSL, symbol)
}

func (b *BinanceLiveBroker) currentPositionGenerationLocked(symbol string) uint64 {
	if b.ops.positionGenerations == nil {
		return 0
	}
	return b.ops.positionGenerations[symbol]
}

func (b *BinanceLiveBroker) bumpPositionGenerationLocked(symbol string) uint64 {
	if symbol == "" {
		return 0
	}
	if b.ops.positionGenerations == nil {
		b.ops.positionGenerations = make(map[string]uint64)
	}
	gen := b.ops.positionGenerations[symbol] + 1
	b.ops.positionGenerations[symbol] = gen
	return gen
}

func (b *BinanceLiveBroker) resetForPositionSideFlipLocked(symbol string, newSide model.Side, newEntryPrice, newQty decimal.Decimal, eventTime time.Time) {
	if symbol == "" || newSide == "" {
		return
	}
	if eventTime.IsZero() {
		eventTime = time.Now().UTC()
	}
	slog.Warn("live: detected position side flip without flat snapshot; clearing stale state and protections",
		"symbol", symbol, "prevSide", b.PositionSides[symbol], "newSide", newSide, "qty", newQty)
	b.detachStaleExitOrdersForSymbolLocked(symbol, eventTime)
	delete(b.Protections, symbol)
	delete(b.PositionClientOrderIDs, symbol)
	delete(b.PositionStrategyIDs, symbol)
	delete(b.PositionEntryOrderTypes, symbol)
	delete(b.InitialQtys, symbol)
	delete(b.InitialSLPrices, symbol)
	delete(b.ATRAtEntry, symbol)
	delete(b.LastSLVerifiedAt, symbol)
	delete(b.ops.emergencyFailBackoff, symbol)
	b.clearSymbolTransientMetadataLocked(symbol)
	b.bumpPositionGenerationLocked(symbol)
	b.PositionOpenTimes[symbol] = eventTime
	b.PositionSides[symbol] = newSide
	b.PositionEntryPrices[symbol] = newEntryPrice
	b.ActivePositions[symbol] = newQty
}

func (b *BinanceLiveBroker) clearSymbolStateLocked(symbol string) {
	b.detachStaleExitOrdersForSymbolLocked(symbol, time.Now().UTC())
	delete(b.ActivePositions, symbol)
	delete(b.PositionOpenTimes, symbol)
	delete(b.PositionSides, symbol)
	delete(b.PositionEntryPrices, symbol)
	delete(b.PositionClientOrderIDs, symbol)
	delete(b.PositionStrategyIDs, symbol)
	delete(b.PositionEntryOrderTypes, symbol)
	delete(b.Protections, symbol)
	delete(b.InitialQtys, symbol)
	delete(b.InitialSLPrices, symbol)
	delete(b.ATRAtEntry, symbol)
	delete(b.LastWSCloseDetectedAt, symbol)
	delete(b.LastSLVerifiedAt, symbol)
	delete(b.ops.emergencyFailBackoff, symbol)
	b.clearSymbolTransientMetadataLocked(symbol)
	b.bumpPositionGenerationLocked(symbol)
	for cID, ord := range b.OrdersByClient {
		if ord != nil && ord.Symbol == symbol {
			delete(b.ReservedEntryMargins, cID)
			if ord.ExchangeOrderID != 0 {
				delete(b.OrdersByExchangeID, ord.ExchangeOrderID)
			}
			delete(b.OrdersByClient, cID)
		}
	}
}

func (b *BinanceLiveBroker) estimateAvailableBalanceLocked() decimal.Decimal {
	return b.estimateAvailableBalanceWithOptsLocked(true)
}

func (b *BinanceLiveBroker) estimateAvailableBalanceWithOptsLocked(includeReservedOrders bool) decimal.Decimal {
	effectiveEquity := b.WalletBalanceUSDT.Add(b.UnrealizedPnLUSDT)
	lev := b.Cfg.AccountLeverage
	if lev <= 0 {
		lev = 8.0
	}
	levDec := decimal.NewFromFloat(lev)
	usedMargin := decimal.Zero
	for sym, qty := range b.ActivePositions {
		if qty.GreaterThan(decimal.Zero) {
			ep := b.PositionEntryPrices[sym]
			if ep.GreaterThan(decimal.Zero) {
				usedMargin = usedMargin.Add(ep.Mul(qty).Div(levDec))
			}
		}
	}
	for cID, ord := range b.OrdersByClient {
		if ord != nil && ord.IsEntry && (ord.Status == model.StatusNew || ord.Status == model.StatusPendingNew || ord.Status == model.StatusPartiallyFilled) {
			if !includeReservedOrders {
				if _, alreadyReserved := b.ReservedEntryMargins[cID]; alreadyReserved {
					continue
				}
			}
			remQty := ord.TargetQty.Sub(ord.CumulativeFilledQty)
			if remQty.GreaterThan(decimal.Zero) && ord.LimitPrice.GreaterThan(decimal.Zero) {
				usedMargin = usedMargin.Add(ord.LimitPrice.Mul(remQty).Div(levDec))
			}
		}
	}
	avail := effectiveEquity.Sub(usedMargin)
	if avail.LessThan(decimal.Zero) {
		return decimal.Zero
	}
	return avail
}

func isUSDCommissionAsset(asset string) bool {
	switch strings.ToUpper(strings.TrimSpace(asset)) {
	case "", "USDT", "USDC", "FDUSD", "BFUSD", "BUSD":
		return true
	default:
		return false
	}
}

func (b *BinanceLiveBroker) effectiveFeeRate(isMaker bool) float64 {
	if isMaker {
		if b.Cfg.MakerFeeRate > 0 {
			return b.Cfg.MakerFeeRate
		}
		return 0.0002
	}
	if b.Cfg.TakerFeeRate > 0 {
		return b.Cfg.TakerFeeRate
	}
	return 0.0005
}

func (b *BinanceLiveBroker) isDailyDrawdownBreachedLocked() bool {
	if b.CircuitBreakerTripped {
		return true
	}
	if b.SessionStartEquityUSDT.LessThanOrEqual(decimal.Zero) {
		return false
	}
	effectiveEquity := b.WalletBalanceUSDT.Add(b.UnrealizedPnLUSDT)
	_, peakChanged, trippedChanged := b.evaluatePeakStateLocked()
	b.notifyPeakStateChangedLocked(peakChanged, trippedChanged)
	ddDec := effectiveEquity.Sub(b.SessionStartEquityUSDT).Div(b.SessionStartEquityUSDT)
	ddFloat, _ := ddDec.Float64()
	if ddFloat <= b.Cfg.MaxDailyDrawdownPct {
		b.CircuitBreakerTripped = true
		return true
	}
	return false
}

func (b *BinanceLiveBroker) isWeeklyDrawdownBreachedLocked() bool {
	effectiveEquity := b.WalletBalanceUSDT.Add(b.UnrealizedPnLUSDT)
	breached, _ := protection.EvaluateWeeklyDrawdownBreach(
		b.WeeklyBreakerTripped,
		b.WeekStartEquityUSDT,
		effectiveEquity,
		b.Cfg.MaxWeeklyDrawdownPct,
	)
	if breached {
		b.WeeklyBreakerTripped = true
	}
	return breached
}

func (b *BinanceLiveBroker) evaluatePeakStateLocked() (breached bool, peakChanged bool, trippedChanged bool) {
	effectiveEquity := b.WalletBalanceUSDT.Add(b.UnrealizedPnLUSDT)
	prevPeak := b.PeakEffectiveEquityUSDT
	prevTripped := b.PeakBreakerTripped

	newPeak, ddNonNeg := protection.UpdatePeakAndDrawdownPct(prevPeak, effectiveEquity)
	b.PeakEffectiveEquityUSDT = newPeak
	peakChanged = newPeak.GreaterThan(prevPeak)

	if b.PeakBreakerTripped {
		return true, peakChanged, false
	}
	if b.Cfg.MaxPeakDrawdownPct >= 0 || newPeak.LessThanOrEqual(decimal.Zero) {
		return false, peakChanged, false
	}
	if -ddNonNeg <= b.Cfg.MaxPeakDrawdownPct {
		b.PeakBreakerTripped = true
		trippedChanged = !prevTripped
		slog.Warn("LIVE PEAK DRAWDOWN KILL-SWITCH LATCHED",
			"peakEquity", newPeak, "effectiveEquity", effectiveEquity,
			"drawdownPct", -ddNonNeg, "limitPct", b.Cfg.MaxPeakDrawdownPct)
		return true, peakChanged, trippedChanged
	}
	return false, peakChanged, false
}

func (b *BinanceLiveBroker) notifyPeakStateChangedLocked(peakChanged, trippedChanged bool) {
	if (!peakChanged && !trippedChanged) || b.OnPeakStateChangedFn == nil {
		return
	}
	cb := b.OnPeakStateChangedFn
	b.goAsync(func() {
		// Serialize async persistence and re-read latest monotonic broker state so out-of-order
		// goroutines never overwrite a newer peak or latched kill-switch with stale values.
		b.peakNotifyMu.Lock()
		defer b.peakNotifyMu.Unlock()

		b.Mu.Lock()
		latestPeak := b.PeakEffectiveEquityUSDT
		latestTripped := b.PeakBreakerTripped
		b.Mu.Unlock()

		cb(latestPeak, latestTripped)
	})
}

// SetDailyOrderCount hydrates the UTC-day entry order counter monotonically from persistent storage.
func (b *BinanceLiveBroker) SetDailyOrderCount(epochDay int64, count int) {
	if epochDay <= 0 || count < 0 {
		return
	}
	b.Mu.Lock()
	defer b.Mu.Unlock()
	if epochDay > b.DailyOrdersEpochDay {
		b.DailyOrdersEpochDay = epochDay
		b.DailyOrdersCount = count
	} else if epochDay == b.DailyOrdersEpochDay && count > b.DailyOrdersCount {
		b.DailyOrdersCount = count
	}
}

// GetDailyOrderCount returns the current UTC epoch day and submitted entry order count.
func (b *BinanceLiveBroker) GetDailyOrderCount() (int64, int) {
	b.Mu.Lock()
	defer b.Mu.Unlock()
	return b.DailyOrdersEpochDay, b.DailyOrdersCount
}

func (b *BinanceLiveBroker) notifyDailyOrderCountChangedLocked() {
	if b.OnDailyOrderCountChangedFn == nil || b.DailyOrdersEpochDay <= 0 {
		return
	}
	cb := b.OnDailyOrderCountChangedFn
	b.goAsync(func() {
		b.orderCountNotifyMu.Lock()
		defer b.orderCountNotifyMu.Unlock()
		b.Mu.Lock()
		day := b.DailyOrdersEpochDay
		cnt := b.DailyOrdersCount
		b.Mu.Unlock()
		cb(day, cnt)
	})
}

func (b *BinanceLiveBroker) buildExposureSnapshotLocked(now time.Time) protection.ExposureSnapshot {
	if now.IsZero() {
		now = time.Now().UTC()
	}
	epochDay := now.UTC().Unix() / 86400
	if !b.RiskStateRecoveryFailed && epochDay != b.DailyOrdersEpochDay {
		b.DailyOrdersEpochDay = epochDay
		b.DailyOrdersCount = 0
	}
	existing := make([]protection.PositionExposure, 0, len(b.ActivePositions)+len(b.OrdersByClient))
	for sym, qty := range b.ActivePositions {
		if qty.LessThanOrEqual(decimal.Zero) {
			continue
		}
		sl := b.InitialSLPrices[sym]
		if prot := b.Protections[sym]; prot != nil && prot.SLPrice.GreaterThan(decimal.Zero) {
			sl = prot.SLPrice
		}
		existing = append(existing, protection.PositionExposure{
			Side:           b.PositionSides[sym],
			Qty:            qty,
			EntryPrice:     b.PositionEntryPrices[sym],
			SLPrice:        sl,
			IsOpen:         true,
			EntryOrderType: b.PositionEntryOrderTypes[sym],
		})
	}
	for _, rec := range b.OrdersByClient {
		if rec == nil || !rec.IsEntry || rec.IsAlgo {
			continue
		}
		if rec.Status != model.StatusNew && rec.Status != model.StatusPendingNew && rec.Status != model.StatusPartiallyFilled {
			continue
		}
		remQty := rec.TargetQty.Sub(rec.CumulativeFilledQty)
		if remQty.LessThanOrEqual(decimal.Zero) {
			continue
		}
		existing = append(existing, protection.PositionExposure{
			Side:           rec.Side,
			Qty:            remQty,
			EntryPrice:     rec.LimitPrice,
			SLPrice:        rec.SLPrice,
			IsOpen:         false,
			EntryOrderType: effectiveEntryOrderType(rec.EntryOrderType, b.Cfg.EntryOrderType),
		})
	}
	return protection.ExposureSnapshot{
		HeatEquityUSDT:       b.WalletBalanceUSDT,
		NotionalEquityUSDT:   b.WalletBalanceUSDT.Add(b.UnrealizedPnLUSDT),
		MakerFeeRate:         decimal.NewFromFloat(b.Cfg.MakerFeeRate),
		TakerFeeRate:         decimal.NewFromFloat(b.Cfg.TakerFeeRate),
		SlippageRate:         decimal.NewFromFloat(b.Cfg.SlippageRate),
		Existing:             existing,
		DailyOrdersSubmitted: b.DailyOrdersCount,
	}
}

func (b *BinanceLiveBroker) isPeakDrawdownBreachedLocked() bool {
	breached, peakChanged, trippedChanged := b.evaluatePeakStateLocked()
	b.notifyPeakStateChangedLocked(peakChanged, trippedChanged)
	return breached
}

func (b *BinanceLiveBroker) GetEffectiveTotalEquityUSDT() decimal.Decimal {
	b.Mu.Lock()
	defer b.Mu.Unlock()
	return b.WalletBalanceUSDT.Add(b.UnrealizedPnLUSDT)
}

func (b *BinanceLiveBroker) GetAvailableBalanceUSDT() decimal.Decimal {
	b.Mu.Lock()
	defer b.Mu.Unlock()
	avail := b.AvailableBalanceUSDT
	for _, margin := range b.ReservedEntryMargins {
		avail = avail.Sub(margin)
	}
	if avail.LessThan(decimal.Zero) {
		return decimal.Zero
	}
	return avail
}

func (b *BinanceLiveBroker) GetDailyTotalDrawdownPct() float64 {
	b.Mu.Lock()
	defer b.Mu.Unlock()

	if b.SessionStartEquityUSDT.LessThanOrEqual(decimal.Zero) {
		return 0.0
	}
	effectiveEquity := b.WalletBalanceUSDT.Add(b.UnrealizedPnLUSDT)
	_, peakChanged, trippedChanged := b.evaluatePeakStateLocked()
	b.notifyPeakStateChangedLocked(peakChanged, trippedChanged)
	ddDec := effectiveEquity.Sub(b.SessionStartEquityUSDT).Div(b.SessionStartEquityUSDT)
	f, _ := ddDec.Float64()
	return f
}

// SetPeakEffectiveEquityUSDT raises the live high-water mark equity if peak is higher than current peak.
func (b *BinanceLiveBroker) SetPeakEffectiveEquityUSDT(peak decimal.Decimal) {
	if peak.LessThanOrEqual(decimal.Zero) {
		return
	}
	b.Mu.Lock()
	defer b.Mu.Unlock()
	if peak.GreaterThan(b.PeakEffectiveEquityUSDT) {
		b.PeakEffectiveEquityUSDT = peak
	}
}

// GetDrawdownFromPeakPct returns non-negative drawdown fraction from running HWM equity.
func (b *BinanceLiveBroker) GetDrawdownFromPeakPct() float64 {
	b.Mu.Lock()
	defer b.Mu.Unlock()

	_, peakChanged, trippedChanged := b.evaluatePeakStateLocked()
	b.notifyPeakStateChangedLocked(peakChanged, trippedChanged)
	effectiveEquity := b.WalletBalanceUSDT.Add(b.UnrealizedPnLUSDT)
	_, dd := protection.UpdatePeakAndDrawdownPct(b.PeakEffectiveEquityUSDT, effectiveEquity)
	return dd
}

// LatchRiskStateRecoveryFailure latches a monotonic fail-closed entry halt when startup drawdown/peak DB recovery fails.
func (b *BinanceLiveBroker) LatchRiskStateRecoveryFailure(reason string) {
	if b == nil {
		return
	}
	trimmed := strings.TrimSpace(reason)
	b.Mu.Lock()
	defer b.Mu.Unlock()
	b.RiskStateRecoveryFailed = true
	if trimmed != "" {
		if b.RiskStateRecoveryReason == "" {
			b.RiskStateRecoveryReason = trimmed
		} else if !strings.Contains(b.RiskStateRecoveryReason, trimmed) {
			b.RiskStateRecoveryReason += "; " + trimmed
		}
	}
}

// IsRiskStateRecoveryFailed reports whether startup risk-state recovery failed and entries are halted fail-closed.
func (b *BinanceLiveBroker) IsRiskStateRecoveryFailed() bool {
	if b == nil {
		return false
	}
	b.Mu.Lock()
	defer b.Mu.Unlock()
	return b.RiskStateRecoveryFailed
}

func (b *BinanceLiveBroker) IsCircuitBreakerTripped() bool {
	b.Mu.Lock()
	defer b.Mu.Unlock()
	daily := b.isDailyDrawdownBreachedLocked()
	weekly := b.isWeeklyDrawdownBreachedLocked()
	peak := b.isPeakDrawdownBreachedLocked()
	return b.RiskStateRecoveryFailed || daily || weekly || peak
}

// GetWeeklyTotalDrawdownPct returns current live equity return fraction vs Monday 00:00 UTC baseline.
func (b *BinanceLiveBroker) GetWeeklyTotalDrawdownPct() float64 {
	b.Mu.Lock()
	defer b.Mu.Unlock()
	if b.WeekStartEquityUSDT.LessThanOrEqual(decimal.Zero) {
		return 0.0
	}
	effEq := b.WalletBalanceUSDT.Add(b.UnrealizedPnLUSDT)
	_, ddFrac := protection.EvaluateWeeklyDrawdownBreach(false, b.WeekStartEquityUSDT, effEq, -1.0)
	return ddFrac
}

func (b *BinanceLiveBroker) GetActiveSlotCount() int {
	b.Mu.Lock()
	defer b.Mu.Unlock()
	return len(b.activeSymbolsLocked())
}

func (b *BinanceLiveBroker) HasActiveOrderOrPosition(symbol string) bool {
	b.Mu.Lock()
	defer b.Mu.Unlock()

	if posQty, has := b.ActivePositions[symbol]; has && posQty.GreaterThan(decimal.Zero) {
		return true
	}
	if b.Protections[symbol] != nil {
		return true
	}
	return b.hasPendingEntryOrderLocked(symbol)
}

func (b *BinanceLiveBroker) GetMonitoredSymbols() []string {
	b.Mu.Lock()
	defer b.Mu.Unlock()

	syms := make([]string, 0, len(b.ActivePositions)+len(b.OrdersByClient))
	for sym, posQty := range b.ActivePositions {
		if posQty.GreaterThan(decimal.Zero) && !slices.Contains(syms, sym) {
			syms = append(syms, sym)
		}
	}
	for _, ord := range b.OrdersByClient {
		if ord.IsEntry && (ord.Status == model.StatusNew || ord.Status == model.StatusPendingNew || ord.Status == model.StatusPartiallyFilled) {
			if !slices.Contains(syms, ord.Symbol) {
				syms = append(syms, ord.Symbol)
			}
		}
	}
	return syms
}

func (b *BinanceLiveBroker) CheckTimeouts(now time.Time) {
	// Prioritize SL repair and pending structural exits FIRST so they are never starved behind pending entry / holding timeout loops.
	b.RepairFailedProtections(now)
	b.ProcessPendingStrategyExits(now)
	// Cancel resting pending entry orders whenever any breaker is tripped.
	if b.IsCircuitBreakerTripped() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		b.CancelAllPendingEntries(ctx)
		cancel()
	}
	b.CheckPendingEntryTimeouts(now)
	b.CheckMaxHoldingTimeouts(now)
}

func (b *BinanceLiveBroker) GetActivePositions() []ActivePositionDTO {
	b.Mu.Lock()
	defer b.Mu.Unlock()

	now := time.Now().UTC()
	result := make([]ActivePositionDTO, 0, len(b.ActivePositions))
	for sym, qty := range b.ActivePositions {
		if qty.LessThanOrEqual(decimal.Zero) {
			continue
		}
		side := b.PositionSides[sym]
		entryPrice := b.PositionEntryPrices[sym]
		openTime := b.PositionOpenTimes[sym]
		entryF, _ := entryPrice.Float64()
		markDec := b.LastMarkPrices[sym]
		if markDec.LessThanOrEqual(decimal.Zero) {
			markDec = entryPrice
		}
		markF, _ := markDec.Float64()

		lev := b.Cfg.AccountLeverage
		if lev <= 0 {
			lev = 8.0
		}

		var pnlF, roeF float64
		var mPnlF float64
		if markDec.GreaterThan(decimal.Zero) && entryPrice.GreaterThan(decimal.Zero) {
			if side == model.SideLong {
				mPnlF, _ = markDec.Sub(entryPrice).Mul(qty).Float64()
			} else {
				mPnlF, _ = entryPrice.Sub(markDec).Mul(qty).Float64()
			}
		}
		if uPnL, hasUPnL := b.PositionUnrealizedPnLs[sym]; hasUPnL && !uPnL.IsZero() {
			uF, _ := uPnL.Float64()
			if mPnlF != 0 && (uF*mPnlF) < 0 {
				pnlF = mPnlF
			} else {
				pnlF = uF
			}
		} else {
			pnlF = mPnlF
		}
		qtyF, _ := qty.Float64()
		if entryF > 0 && qtyF > 0 && pnlF != 0 {
			initialMargin := (entryF * qtyF) / lev
			if initialMargin > 0 {
				roeF = (pnlF / initialMargin) * 100.0
			}
		} else if entryF > 0 && markF > 0 {
			if side == model.SideLong {
				roeF = ((markF - entryF) / entryF) * lev * 100.0
			} else {
				roeF = ((entryF - markF) / entryF) * lev * 100.0
			}
		}

		var slF, tpF float64
		tier := b.ProtectionTiers[sym]
		isBE := tier == 1 || tier == 2
		if prot, ok := b.Protections[sym]; ok {
			slF, _ = prot.SLPrice.Float64()
			tpF, _ = prot.TPPrice.Float64()
			if side == model.SideLong && slF >= entryF && slF > 0 {
				isBE = true
			} else if side == model.SideShort && slF <= entryF && slF > 0 {
				isBE = true
			}
		}

		stratID := normalizeBrokerStrategyID(b.PositionStrategyIDs[sym])
		protCfg := b.toProtectionConfigFor(stratID)
		trailActF := computeTrailActivatePrice(side, entryPrice, b.ATRAtEntry[sym], protCfg)
		peakF, _ := b.PeakPrices[sym].Float64()

		result = append(result, ActivePositionDTO{
			Symbol:             sym,
			Side:               string(side),
			StrategyID:         stratID,
			Qty:                qty.String(),
			EntryPrice:         entryF,
			MarkPrice:          markF,
			SLPrice:            slF,
			TPPrice:            tpF,
			UnrealizedPnL:      pnlF,
			UnrealizedROEPct:   roeF,
			OpenTimeUTC:        openTime.Format(time.RFC3339),
			DurationSec:        int64(now.Sub(openTime).Seconds()),
			IsBreakEven:        isBE,
			ProtectionTier:     b.ProtectionTiers[sym],
			TrailActivatePrice: trailActF,
			PeakPrice:          peakF,
		})
	}
	sort.SliceStable(result, func(i, j int) bool {
		if result[i].OpenTimeUTC != result[j].OpenTimeUTC {
			return result[i].OpenTimeUTC > result[j].OpenTimeUTC
		}
		return result[i].Symbol < result[j].Symbol
	})
	return result
}

// GetActiveSlotCountByFilter counts unique active symbols whose StrategyID satisfies match.
func (b *BinanceLiveBroker) GetActiveSlotCountByFilter(match func(strategyID string) bool) int {
	if match == nil {
		return b.GetActiveSlotCount()
	}
	b.Mu.Lock()
	defer b.Mu.Unlock()

	activeSymbols := make(map[string]struct{})
	for sym, posQty := range b.ActivePositions {
		if posQty.GreaterThan(decimal.Zero) && match(normalizeBrokerStrategyID(b.PositionStrategyIDs[sym])) {
			activeSymbols[sym] = struct{}{}
		}
	}
	for sym, prot := range b.Protections {
		if prot == nil {
			continue
		}
		if _, hasPos := activeSymbols[sym]; hasPos {
			continue
		}
		strat := b.PositionStrategyIDs[sym]
		if match(normalizeBrokerStrategyID(strat)) {
			activeSymbols[sym] = struct{}{}
		}
	}
	for _, ord := range b.OrdersByClient {
		if ord == nil || !ord.IsEntry {
			continue
		}
		if ord.Status == model.StatusNew || ord.Status == model.StatusPendingNew || ord.Status == model.StatusPartiallyFilled {
			if _, hasPos := activeSymbols[ord.Symbol]; hasPos {
				continue
			}
			if posQty := b.ActivePositions[ord.Symbol]; posQty.GreaterThan(decimal.Zero) {
				continue
			}
			if match(normalizeBrokerStrategyID(ord.StrategyID)) {
				activeSymbols[ord.Symbol] = struct{}{}
			}
		}
	}
	return len(activeSymbols)
}

// GetActiveSideSlotCount counts unique active symbols (open positions + non-overlapping pending entry orders) on `side`.
func (b *BinanceLiveBroker) GetActiveSideSlotCount(side model.Side) int {
	b.Mu.Lock()
	defer b.Mu.Unlock()

	activeSymbols := make(map[string]struct{})
	for sym, posQty := range b.ActivePositions {
		if !posQty.GreaterThan(decimal.Zero) {
			continue
		}
		posSide := b.PositionSides[sym]
		if posSide == "" && b.Protections[sym] != nil {
			posSide = b.Protections[sym].Side
		}
		if posSide == side {
			activeSymbols[sym] = struct{}{}
		}
	}
	for sym, prot := range b.Protections {
		if prot == nil {
			continue
		}
		if _, hasPos := activeSymbols[sym]; hasPos {
			continue
		}
		posSide := b.PositionSides[sym]
		if posSide == "" {
			posSide = prot.Side
		}
		if posSide == side {
			activeSymbols[sym] = struct{}{}
		}
	}
	for _, ord := range b.OrdersByClient {
		if ord == nil || !ord.IsEntry {
			continue
		}
		if ord.Status == model.StatusNew || ord.Status == model.StatusPendingNew || ord.Status == model.StatusPartiallyFilled {
			if _, hasPos := activeSymbols[ord.Symbol]; hasPos {
				continue
			}
			if posQty := b.ActivePositions[ord.Symbol]; posQty.GreaterThan(decimal.Zero) {
				continue
			}
			if ord.Side == side {
				activeSymbols[ord.Symbol] = struct{}{}
			}
		}
	}
	return len(activeSymbols)
}

func (b *BinanceLiveBroker) toProtectionConfigFor(strategyID string) protection.ProtectionConfig {
	return protection.ResolveProtectionConfig(b.toProtectionConfig(), b.Cfg.StrategyExitProfiles, normalizeBrokerStrategyID(strategyID))
}

func (b *BinanceLiveBroker) toProtectionConfig() protection.ProtectionConfig {
	t1Long := b.Cfg.Tier1BETriggerLongATR
	if t1Long <= 0 {
		t1Long = b.Cfg.BreakEvenTriggerATR
	}
	t1Short := b.Cfg.Tier1BETriggerShortATR
	if t1Short <= 0 {
		t1Short = b.Cfg.BreakEvenTriggerATR
	}
	takerFee := b.Cfg.TakerFeeRate
	if takerFee <= 0 {
		takerFee = 0.0005
	}
	slippage := b.Cfg.SlippageRate
	if slippage <= 0 {
		slippage = 0.0002
	}
	return protection.ProtectionConfig{
		Tier1BEEnabled:           b.Cfg.Tier1BEEnabled,
		Tier1BETriggerLongATR:    t1Long,
		Tier1BETriggerShortATR:   t1Short,
		Tier2ProfitLockEnabled:   b.Cfg.Tier2ProfitLockEnabled,
		Tier2ProfitLockATR:       b.Cfg.Tier2ProfitLockATR,
		Tier2ProfitLockOffsetATR: b.Cfg.Tier2ProfitLockOffsetATR,
		TrailingEnabled:          b.Cfg.TrailingEnabled,
		ChandelierTrailing:       b.Cfg.ChandelierTrailing,
		TrailingActivateATR:      b.Cfg.TrailingActivateATR,
		TrailingDistanceATR:      b.Cfg.TrailingDistanceATR,
		PartialTPEnabled:         false,
		MinBreakEvenOffsetPct:    b.Cfg.MinBreakEvenOffsetPct,
		RunnerBECushionATR:       b.Cfg.RunnerBECushionATR,
		TakerFeeRate:             decimal.NewFromFloat(takerFee),
		SlippageRate:             decimal.NewFromFloat(slippage),
	}
}

// AttachSignalAuditID melampirkan signal_audit ID ke order entry atau proteksi live aktif setelah penulisan SQLite selesai paralel.
func (b *BinanceLiveBroker) AttachSignalAuditID(symbol, clientOrderID string, signalAuditID int64) {
	if signalAuditID <= 0 {
		return
	}
	b.Mu.Lock()
	defer b.Mu.Unlock()

	activeCID := b.PositionClientOrderIDs[symbol]
	matchesForSymbol := func(cID string) bool {
		if matchesEntryClientID(cID, clientOrderID) {
			return true
		}
		return activeCID != "" && cID == activeCID && strings.HasPrefix(cID, "live_repeg_")
	}

	for cID, rec := range b.OrdersByClient {
		if rec != nil && rec.IsEntry && rec.Symbol == symbol && rec.SignalAuditID == 0 && matchesForSymbol(cID) {
			rec.SignalAuditID = signalAuditID
		}
	}
	if prot, exists := b.Protections[symbol]; exists && prot != nil && prot.SignalAuditID == 0 {
		if activeCID == "" || matchesForSymbol(activeCID) {
			prot.SignalAuditID = signalAuditID
			b.notifyPositionSavedLocked(symbol)
		}
	}
}

// MarkShuttingDown menandai broker sedang berhenti agar tidak lagi men-dispatch order entry baru ke Binance.
func (b *BinanceLiveBroker) MarkShuttingDown() {
	b.shuttingDown.Store(true)
}

// IgnoreOrphanSymbol mengeluarkan simbol orphan tak terkelola dari state aktif agar tidak memakan slot atau ditutup paksa.
func (b *BinanceLiveBroker) IgnoreOrphanSymbol(symbol string) {
	if symbol == "" {
		return
	}
	b.Mu.Lock()
	defer b.Mu.Unlock()
	if b.ops.ignoredOrphanSymbols == nil {
		b.ops.ignoredOrphanSymbols = make(map[string]bool)
	}
	b.ops.ignoredOrphanSymbols[symbol] = true
	b.clearSymbolStateLocked(symbol)
}
