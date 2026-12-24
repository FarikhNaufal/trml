package broker

import (
	"fmt"
	"log/slog"
	"math"
	"slices"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/shopspring/decimal"
	"trml/internal/broker/protection"
	"trml/internal/model"
)

type VirtualPendingOrder struct {
	Intent         model.OrderIntent
	OrigLimitPrice decimal.Decimal
	FilledQty      decimal.Decimal
	RepegAttempts  int
	GTXValidated   bool
	FirstFillAt    time.Time
	SlippageLogged bool
}

type VirtualOpenPosition struct {
	ClientOrderID    string
	Symbol           string
	Side             model.Side
	StrategyID       string
	Qty              decimal.Decimal
	InitialQty       decimal.Decimal
	EntryPrice       decimal.Decimal
	EntryFee         decimal.Decimal
	CurrentSLPrice   decimal.Decimal
	InitialSLPrice   decimal.Decimal
	TPPrice          decimal.Decimal
	TP1Price         decimal.Decimal
	IsTP1Hit         bool
	ATRAtEntry       decimal.Decimal
	LastMarkPrice    decimal.Decimal
	MarkUpdatedAt    time.Time
	OpenTime         time.Time
	IsBreakEvenMoved bool
	ProtectionTier   int
	SignalAuditID    int64
	MaxMAE           float64
	MaxMFE           float64
	PeakPrice        decimal.Decimal
	FundingPaid      decimal.Decimal
	LastFundingEpoch int64
}

type DryRunConfig struct {
	MaxSlots                 int
	MaxDailyDrawdownPct      float64
	MaxWeeklyDrawdownPct     float64
	MaxPeakDrawdownPct       float64
	HardCaps                 protection.HardRiskCaps
	AccountLeverage          float64
	BreakEvenTriggerATR      float64
	Tier1BEEnabled           bool
	Tier1BETriggerLongATR    float64
	Tier1BETriggerShortATR   float64
	Tier2ProfitLockEnabled   bool
	Tier2ProfitLockATR       float64
	Tier2ProfitLockOffsetATR float64
	PartialTPEnabled         bool
	PartialTP1Ratio          float64
	PartialTP1ATRMult        float64
	RunnerBECushionATR       float64
	TrailingEnabled          bool
	TrailingActivateATR      float64
	TrailingDistanceATR      float64
	MinBreakEvenOffsetPct    float64
	LimitOrderTimeout        time.Duration
	MaxHoldingDuration       time.Duration
	StaleLossExitDuration    time.Duration
	MaxMarkStaleness         time.Duration
	MakerFeeRate             float64
	TakerFeeRate             float64
	SlippageRate             float64
	SLGapFillEnabled         bool
	ChandelierTrailing       bool
	EntryOrderType           string
	MaxEntryRepegAttempts    int
	MaxEntryRepegDriftPct    float64
	StrategyExitProfiles     map[string]protection.StrategyExitProfile
}

type TradeClosedRecord struct {
	ClientOrderID string
	Symbol        string
	Side          string
	StrategyID    string
	Qty           decimal.Decimal
	EntryPrice    decimal.Decimal
	ExitPrice     decimal.Decimal
	SLPrice       decimal.Decimal
	TPPrice       decimal.Decimal
	NetPnL        decimal.Decimal
	MAE           float64
	MFE           float64
	ExitReason    string
	OpenedAt      time.Time
	ClosedAt      time.Time
	SignalAuditID int64
}

func normalizeBrokerStrategyID(id string) string {
	trimmed := strings.TrimSpace(id)
	if trimmed == "" {
		return "UNKNOWN"
	}
	return trimmed
}

type PositionEventType int

const (
	PositionEventSave PositionEventType = iota
	PositionEventDelete
	PositionEventAtomicClose
)

type PositionEvent struct {
	Type                  PositionEventType
	Pos                   VirtualOpenPosition
	ClientOrderIDOrSymbol string
	ClosedTrade           *TradeClosedRecord
}

type DryRunBroker struct {
	Mu                           sync.Mutex
	Cfg                          DryRunConfig
	SessionDayEpochUTC           int64
	SessionStartEquity           decimal.Decimal
	WeekStartEpochDayUTC         int64
	WeekStartEquityUSDT          decimal.Decimal
	RealizedEquityUSDT           decimal.Decimal
	PeakEffectiveEquityUSDT      decimal.Decimal
	CircuitBreakerTripped        bool
	WeeklyBreakerTripped         bool
	PeakBreakerTripped           bool
	DailyOrdersEpochDay          int64
	DailyOrdersCount             int
	RiskStateRecoveryFailed      bool
	RiskStateRecoveryReason      string
	PendingOrders                map[string]*VirtualPendingOrder
	OpenPositions                map[string]*VirtualOpenPosition
	OnTradeClosedFn              func(rec TradeClosedRecord)
	OnTradeCloseAtomicFn         func(rec TradeClosedRecord) error
	OnPeakStateChangedFn         func(peakEquity decimal.Decimal, breakerTripped bool)
	OnDailyOrderCountChangedFn   func(epochDay int64, count int)
	OnSlippageRecordedFn         func(rec model.ExecutionSlippageRecord)
	OnOrderLifecycleFn           func(rec model.ExecutionOrderLifecycle)
	OnCooldownRecordedFn         func(symbol string, closedAt time.Time, exitReason string)
	OnStrategyCooldownRecordedFn func(symbol, strategyID string, closedAt time.Time, exitReason string)
	OnPositionSavedFn            func(pos VirtualOpenPosition)
	OnPositionDeletedFn          func(clientOrderIDOrSymbol string)
	GetExchangeFilterFn          func(symbol string) (model.ExchangeFilter, bool)
	GetBestQuoteFn               func(symbol string) (bestBid, bestAsk float64, ok bool)
	GetFundingIntervalHoursFn    func(symbol string) float64
	FetchFundingHistoryFn        func(symbol string, startUTC, endUTC time.Time) ([]FundingSettlementRecord, error)

	appliedFundingEpochs    map[string]map[int64]bool
	fundingRecoveryInFlight map[string]bool
	eventQueue              []PositionEvent
	eventCond               *sync.Cond
	eventWg                 sync.WaitGroup
	asyncWg                 sync.WaitGroup
	eventMu                 sync.Mutex
	peakNotifyMu            sync.Mutex
	orderCountNotifyMu      sync.Mutex
	acceptClosed            bool
	eventClosed             bool
	lastPeriodicSync        time.Time
}

func (d *DryRunBroker) goAsync(fn func()) {
	d.eventMu.Lock()
	if d.acceptClosed {
		d.eventMu.Unlock()
		return
	}
	d.asyncWg.Add(1)
	d.eventMu.Unlock()
	go func() {
		defer d.asyncWg.Done()
		fn()
	}()
}

func (d *DryRunBroker) emitSlippage(rec model.ExecutionSlippageRecord) {
	if d == nil || d.OnSlippageRecordedFn == nil {
		return
	}
	if rec.Mode == "" {
		rec.Mode = "DRY_RUN"
	}
	rec.StrategyID = normalizeBrokerStrategyID(rec.StrategyID)
	if rec.Sleeve == "" {
		rec.Sleeve = model.SleeveFromStrategyID(rec.StrategyID)
	}
	if rec.ExecutedAt.IsZero() {
		rec.ExecutedAt = time.Now().UTC()
	}
	if rec.NotionalUSDT.IsZero() && rec.FillPrice.GreaterThan(decimal.Zero) && rec.Qty.GreaterThan(decimal.Zero) {
		rec.NotionalUSDT = rec.FillPrice.Mul(rec.Qty)
	}
	cb := d.OnSlippageRecordedFn
	d.goAsync(func() { cb(rec) })
}

func (d *DryRunBroker) emitOrderLifecycle(rec model.ExecutionOrderLifecycle) {
	if d == nil || d.OnOrderLifecycleFn == nil || strings.TrimSpace(rec.ClientOrderID) == "" {
		return
	}
	if rec.Mode == "" {
		rec.Mode = "DRY_RUN"
	}
	rec.StrategyID = normalizeBrokerStrategyID(rec.StrategyID)
	if rec.Sleeve == "" {
		rec.Sleeve = model.SleeveFromStrategyID(rec.StrategyID)
	}
	if rec.SubmittedAt.IsZero() {
		rec.SubmittedAt = time.Now().UTC()
	}
	cb := d.OnOrderLifecycleFn
	d.goAsync(func() { cb(rec) })
}

func (d *DryRunBroker) buildPendingLifecycleRecord(ord *VirtualPendingOrder, status, termReason string, ts time.Time) model.ExecutionOrderLifecycle {
	sigPrice := ord.OrigLimitPrice
	if sigPrice.LessThanOrEqual(decimal.Zero) {
		sigPrice = ord.Intent.LimitPrice
	}
	subAt := ord.Intent.CreatedAt
	if subAt.IsZero() {
		subAt = ts
	}
	avgFill := decimal.Zero
	if ord.FilledQty.GreaterThan(decimal.Zero) {
		avgFill = ord.Intent.LimitPrice
	}
	var termAt time.Time
	switch status {
	case "FILLED", "EXPIRED", "CANCELED", "REJECTED":
		termAt = ts
		if termAt.IsZero() {
			termAt = time.Now().UTC()
		}
	}
	return model.ExecutionOrderLifecycle{
		ClientOrderID:  ord.Intent.ClientOrderID,
		Mode:           "DRY_RUN",
		Symbol:         ord.Intent.Symbol,
		Side:           string(ord.Intent.Side),
		StrategyID:     normalizeBrokerStrategyID(ord.Intent.StrategyID),
		OrderType:      effectiveEntryOrderType(ord.Intent.EntryOrderType, d.Cfg.EntryOrderType),
		SignalPrice:    sigPrice,
		LimitPrice:     ord.Intent.LimitPrice,
		SLPrice:        ord.Intent.SLPrice,
		TargetQty:      ord.Intent.Qty,
		FilledQty:      ord.FilledQty,
		AvgFillPrice:   avgFill,
		RepegCount:     ord.RepegAttempts,
		Status:         status,
		TerminalReason: termReason,
		SignalAuditID:  ord.Intent.SignalAuditID,
		SubmittedAt:    subAt,
		FirstFillAt:    ord.FirstFillAt,
		TerminalAt:     termAt,
	}
}

func (d *DryRunBroker) emitPendingOrderTerminalLocked(ord *VirtualPendingOrder, status, termReason string, ts time.Time) {
	if ord == nil {
		return
	}
	if ts.IsZero() {
		ts = time.Now().UTC()
	}
	if ord.FilledQty.GreaterThan(decimal.Zero) && !ord.SlippageLogged {
		ord.SlippageLogged = true
		sigPrice := ord.OrigLimitPrice
		if sigPrice.LessThanOrEqual(decimal.Zero) {
			sigPrice = ord.Intent.LimitPrice
		}
		execSide := model.ExecSideForEntry(ord.Intent.Side)
		if bps, ok := model.ComputeSlippageBps(execSide, sigPrice, ord.Intent.LimitPrice); ok {
			d.emitSlippage(model.ExecutionSlippageRecord{
				Mode:          "DRY_RUN",
				ClientOrderID: ord.Intent.ClientOrderID,
				Symbol:        ord.Intent.Symbol,
				StrategyID:    normalizeBrokerStrategyID(ord.Intent.StrategyID),
				PositionSide:  string(ord.Intent.Side),
				ExecSide:      execSide,
				Kind:          "ENTRY_LIMIT",
				OrderType:     "LIMIT",
				RefSource:     "SIGNAL_PRICE",
				RefPrice:      sigPrice,
				FillPrice:     ord.Intent.LimitPrice,
				Qty:           ord.FilledQty,
				SlippageBps:   bps,
				ExecutedAt:    ts,
			})
		}
	}
	d.emitOrderLifecycle(d.buildPendingLifecycleRecord(ord, status, termReason, ts))
}

func (d *DryRunBroker) emitExitSlippageLocked(pos *VirtualOpenPosition, exitPrice decimal.Decimal, reason, clientOrderID string, closedAt time.Time) {
	if pos == nil || d.OnSlippageRecordedFn == nil {
		return
	}
	kind := "EXIT_MARKET"
	orderType := "MARKET"
	refSource := "MARK"
	refPrice := pos.LastMarkPrice
	switch reason {
	case "STOP_LOSS", "TRAILING_STOP", "PROFIT_LOCK", "BREAK_EVEN":
		kind = "EXIT_SL"
		orderType = "STOP_MARKET"
		refSource = "STOP_TRIGGER"
		if pos.CurrentSLPrice.GreaterThan(decimal.Zero) {
			refPrice = pos.CurrentSLPrice
		}
	case "TAKE_PROFIT":
		kind = "EXIT_TP"
		orderType = "TAKE_PROFIT_MARKET"
		refSource = "TP_PRICE"
		if pos.TPPrice.GreaterThan(decimal.Zero) {
			refPrice = pos.TPPrice
		}
	default:
		if strings.HasPrefix(reason, "TIME_STOP_") {
			kind = "EXIT_TIME_STOP"
		}
	}
	if refPrice.LessThanOrEqual(decimal.Zero) {
		refPrice = exitPrice
	}
	execSide := model.ExecSideForExit(pos.Side)
	if bps, ok := model.ComputeSlippageBps(execSide, refPrice, exitPrice); ok {
		d.emitSlippage(model.ExecutionSlippageRecord{
			Mode:          "DRY_RUN",
			ClientOrderID: clientOrderID,
			Symbol:        pos.Symbol,
			StrategyID:    normalizeBrokerStrategyID(pos.StrategyID),
			PositionSide:  string(pos.Side),
			ExecSide:      execSide,
			Kind:          kind,
			ExitReason:    reason,
			OrderType:     orderType,
			RefSource:     refSource,
			RefPrice:      refPrice,
			FillPrice:     exitPrice,
			Qty:           pos.Qty,
			SlippageBps:   bps,
			ExecutedAt:    closedAt,
		})
	}
}

func (d *DryRunBroker) fundingEpochIntervalSec(symbol string) int64 {
	const defaultSec int64 = 28800
	if d.GetFundingIntervalHoursFn == nil {
		return defaultSec
	}
	hrs := d.GetFundingIntervalHoursFn(symbol)
	if hrs <= 0 || math.IsNaN(hrs) || math.IsInf(hrs, 0) || hrs > 24.0 {
		return defaultSec
	}
	sec := int64(math.Round(hrs * 3600.0))
	if sec < 3600 {
		return defaultSec
	}
	return sec
}

// RestoreOpenPosition memulihkan posisi virtual dari database ke memory saat startup
// dan menyesuaikan saldo realized equity dengan entryFee serta funding posisi agar akuntansi presisi
func (d *DryRunBroker) RestoreOpenPosition(pos *VirtualOpenPosition) {
	d.Mu.Lock()
	defer d.Mu.Unlock()
	if pos.InitialQty.IsZero() {
		pos.InitialQty = pos.Qty
	}
	if pos.PeakPrice.IsZero() {
		pos.PeakPrice = pos.EntryPrice
	}
	if pos.LastFundingEpoch == 0 && !pos.OpenTime.IsZero() {
		pos.LastFundingEpoch = pos.OpenTime.UTC().Unix() / d.fundingEpochIntervalSec(pos.Symbol)
	}
	if _, exists := d.OpenPositions[pos.Symbol]; !exists {
		entryFeeRem := pos.EntryFee
		if !pos.InitialQty.IsZero() && pos.InitialQty.GreaterThan(pos.Qty) {
			entryFeeRem = pos.EntryFee.Mul(pos.Qty).Div(pos.InitialQty)
		}
		d.RealizedEquityUSDT = d.RealizedEquityUSDT.Sub(entryFeeRem).Sub(pos.FundingPaid)
	}
	d.OpenPositions[pos.Symbol] = pos
}

func (d *DryRunBroker) enqueuePositionEvent(evt PositionEvent) {
	d.eventMu.Lock()
	if d.eventClosed {
		d.eventMu.Unlock()
		return
	}
	if d.eventCond == nil {
		d.eventMu.Unlock()
		d.dispatchPositionEvent(evt)
		return
	}
	d.eventQueue = append(d.eventQueue, evt)
	d.eventCond.Signal()
	d.eventMu.Unlock()
}

func (d *DryRunBroker) startEventWorker() {
	d.eventWg.Add(1)
	go func() {
		defer d.eventWg.Done()
		for {
			d.eventMu.Lock()
			for len(d.eventQueue) == 0 && !d.eventClosed {
				d.eventCond.Wait()
			}
			if len(d.eventQueue) == 0 && d.eventClosed {
				d.eventMu.Unlock()
				return
			}
			evt := d.eventQueue[0]
			d.eventQueue[0] = PositionEvent{}
			d.eventQueue = d.eventQueue[1:]
			if len(d.eventQueue) == 0 {
				d.eventQueue = nil
			}
			d.eventMu.Unlock()
			d.dispatchPositionEvent(evt)
		}
	}()
}

func (d *DryRunBroker) dispatchPositionEvent(evt PositionEvent) {
	switch evt.Type {
	case PositionEventSave:
		if d.OnPositionSavedFn != nil {
			d.OnPositionSavedFn(evt.Pos)
		}
	case PositionEventDelete:
		if d.OnPositionDeletedFn != nil {
			d.OnPositionDeletedFn(evt.ClientOrderIDOrSymbol)
		}
	case PositionEventAtomicClose:
		if d.OnTradeCloseAtomicFn != nil && evt.ClosedTrade != nil {
			_ = d.OnTradeCloseAtomicFn(*evt.ClosedTrade)
		}
	}
}

func (d *DryRunBroker) Close() {
	d.eventMu.Lock()
	if d.acceptClosed {
		d.eventMu.Unlock()
		return
	}
	d.acceptClosed = true
	d.eventMu.Unlock()

	d.asyncWg.Wait()

	d.eventMu.Lock()
	d.eventClosed = true
	if d.eventCond != nil {
		d.eventCond.Broadcast()
	}
	d.eventMu.Unlock()

	d.eventWg.Wait()
}

func NewDryRunBroker(initialEquity decimal.Decimal, cfg DryRunConfig) *DryRunBroker {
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
	if cfg.BreakEvenTriggerATR <= 0 {
		cfg.BreakEvenTriggerATR = 1.15
	}
	if cfg.MinBreakEvenOffsetPct <= 0 {
		cfg.MinBreakEvenOffsetPct = 0.0010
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
	broker := &DryRunBroker{
		Cfg:                     cfg,
		SessionStartEquity:      initialEquity,
		WeekStartEquityUSDT:     initialEquity,
		RealizedEquityUSDT:      initialEquity,
		PeakEffectiveEquityUSDT: initialEquity,
		PendingOrders:           make(map[string]*VirtualPendingOrder),
		OpenPositions:           make(map[string]*VirtualOpenPosition),
		lastPeriodicSync:        time.Now().UTC(),
	}
	broker.eventCond = sync.NewCond(&broker.eventMu)
	broker.startEventWorker()
	return broker
}

func (d *DryRunBroker) SubmitLimitEntry(intent model.OrderIntent) (bool, error) {
	origLimit := intent.LimitPrice
	gtxValidated := false
	repegAttempts := 0
	effOrderType := effectiveEntryOrderType(intent.EntryOrderType, d.Cfg.EntryOrderType)

	// Lakukan refresh BBO dan pre-repeg di luar lock agar tidak terjadi cross-lock contention
	if !strings.EqualFold(effOrderType, "MARKET") && d.GetBestQuoteFn != nil {
		if bid, ask, ok := d.GetBestQuoteFn(intent.Symbol); ok && bid > 0 && ask > 0 {
			if wouldCrossMakerBook(intent.Side, intent.LimitPrice, bid, ask) {
				maxRepegs, maxDrift := resolveEntryRepegSettings(d.Cfg.MaxEntryRepegAttempts, d.Cfg.MaxEntryRepegDriftPct)
				if maxRepegs <= 0 {
					rejAt := intent.CreatedAt
					if rejAt.IsZero() {
						rejAt = time.Now().UTC()
					}
					d.emitOrderLifecycle(model.ExecutionOrderLifecycle{
						ClientOrderID:  intent.ClientOrderID,
						Mode:           "DRY_RUN",
						Symbol:         intent.Symbol,
						Side:           string(intent.Side),
						StrategyID:     normalizeBrokerStrategyID(intent.StrategyID),
						OrderType:      "LIMIT",
						SignalPrice:    origLimit,
						LimitPrice:     intent.LimitPrice,
						SLPrice:        intent.SLPrice,
						TargetQty:      intent.Qty,
						Status:         "REJECTED",
						TerminalReason: "GTX_CROSS_REJECTED",
						SignalAuditID:  intent.SignalAuditID,
						SubmittedAt:    rejAt,
						TerminalAt:     rejAt,
					})
					return false, fmt.Errorf("dryrun: limit entry crossed spread at submit (bid=%v ask=%v limit=%s)", bid, ask, intent.LimitPrice)
				}
				var ef model.ExchangeFilter
				if d.GetExchangeFilterFn != nil {
					ef, _ = d.GetExchangeFilterFn(intent.Symbol)
				}
				updated, okRepeg, reason := repegLimitEntryIntent(intent, origLimit, bid, ask, ef, maxDrift)
				if !okRepeg {
					slog.Warn("dryrun: limit entry REJECTED at submit (cross spread & repeg rejected)",
						"symbol", intent.Symbol, "clientOrderID", intent.ClientOrderID,
						"origLimit", origLimit, "bid", bid, "ask", ask, "reason", reason)
					rejAt := intent.CreatedAt
					if rejAt.IsZero() {
						rejAt = time.Now().UTC()
					}
					d.emitOrderLifecycle(model.ExecutionOrderLifecycle{
						ClientOrderID:  intent.ClientOrderID,
						Mode:           "DRY_RUN",
						Symbol:         intent.Symbol,
						Side:           string(intent.Side),
						StrategyID:     normalizeBrokerStrategyID(intent.StrategyID),
						OrderType:      "LIMIT",
						SignalPrice:    origLimit,
						LimitPrice:     intent.LimitPrice,
						SLPrice:        intent.SLPrice,
						TargetQty:      intent.Qty,
						Status:         "REJECTED",
						TerminalReason: reason,
						SignalAuditID:  intent.SignalAuditID,
						SubmittedAt:    rejAt,
						TerminalAt:     rejAt,
					})
					return false, fmt.Errorf("dryrun: limit entry repeg rejected (%s)", reason)
				}
				slog.Info("dryrun: limit entry PRE-REPEGGED at submit (prevented GTX cross)",
					"symbol", intent.Symbol, "clientOrderID", intent.ClientOrderID,
					"oldLimit", intent.LimitPrice, "newLimit", updated.LimitPrice, "bid", bid, "ask", ask)
				intent = updated
				repegAttempts = 1
			}
			gtxValidated = true
		}
	}

	d.Mu.Lock()
	defer d.Mu.Unlock()

	if d.RiskStateRecoveryFailed {
		if d.RiskStateRecoveryReason != "" {
			return false, fmt.Errorf("risk state recovery failed (entries halted fail-closed): %s", d.RiskStateRecoveryReason)
		}
		return false, fmt.Errorf("risk state recovery failed (entries halted fail-closed)")
	}
	if d.isDailyDrawdownBreachedLocked() {
		return false, fmt.Errorf("daily circuit breaker active")
	}
	if d.isWeeklyDrawdownBreachedLocked() {
		return false, fmt.Errorf("weekly circuit breaker active")
	}
	if d.PeakBreakerTripped || d.isPeakDrawdownBreachedLocked() {
		return false, fmt.Errorf("peak drawdown kill-switch latched")
	}
	if _, exists := d.OpenPositions[intent.Symbol]; exists {
		return false, fmt.Errorf("position already open for symbol %s", intent.Symbol)
	}
	if _, exists := d.PendingOrders[intent.Symbol]; exists {
		return false, fmt.Errorf("pending order already exists for symbol %s", intent.Symbol)
	}
	activeCount := len(d.OpenPositions)
	for sym := range d.PendingOrders {
		if _, exists := d.OpenPositions[sym]; !exists {
			activeCount++
		}
	}
	if activeCount >= d.Cfg.MaxSlots {
		return false, fmt.Errorf("all %d slots are occupied", d.Cfg.MaxSlots)
	}

	nowUTC := intent.CreatedAt.UTC()
	if intent.CreatedAt.IsZero() {
		nowUTC = time.Now().UTC()
	}
	capDec := protection.EvaluateEntryHardCaps(intent, d.buildExposureSnapshotLocked(nowUTC), d.Cfg.HardCaps)
	if !capDec.Allowed {
		return false, &protection.EntryHardCapError{Code: capDec.ReasonCode, Detail: capDec.Detail}
	}

	if strings.EqualFold(effOrderType, "MARKET") {
		fillPrice := intent.LimitPrice
		if d.Cfg.SlippageRate > 0 {
			if intent.Side == model.SideLong {
				fillPrice = fillPrice.Mul(decimal.NewFromFloat(1.0 + d.Cfg.SlippageRate))
			} else {
				fillPrice = fillPrice.Mul(decimal.NewFromFloat(1.0 - d.Cfg.SlippageRate))
			}
			if d.GetExchangeFilterFn != nil {
				if f, ok := d.GetExchangeFilterFn(intent.Symbol); ok && f.TickSize.GreaterThan(decimal.Zero) {
					if qPrice, err := model.QuantizePrice(fillPrice, f.TickSize, intent.Side == model.SideLong); err == nil {
						fillPrice = qPrice
					}
				}
			}
		}
		entryFee := fillPrice.Mul(intent.Qty).Mul(decimal.NewFromFloat(d.Cfg.TakerFeeRate))
		d.RealizedEquityUSDT = d.RealizedEquityUSDT.Sub(entryFee)

		now := intent.CreatedAt
		if now.IsZero() {
			now = time.Now().UTC()
		}

		pos := &VirtualOpenPosition{
			ClientOrderID:    intent.ClientOrderID,
			Symbol:           intent.Symbol,
			Side:             intent.Side,
			StrategyID:       normalizeBrokerStrategyID(intent.StrategyID),
			Qty:              intent.Qty,
			InitialQty:       intent.Qty,
			EntryPrice:       fillPrice,
			EntryFee:         entryFee,
			CurrentSLPrice:   intent.SLPrice,
			InitialSLPrice:   intent.SLPrice,
			TPPrice:          intent.TPPrice,
			TP1Price:         intent.TP1Price,
			ATRAtEntry:       intent.ATRAtEntry,
			LastMarkPrice:    fillPrice,
			MarkUpdatedAt:    now,
			OpenTime:         now,
			IsBreakEvenMoved: false,
			SignalAuditID:    intent.SignalAuditID,
			PeakPrice:        fillPrice,
			LastFundingEpoch: now.UTC().Unix() / d.fundingEpochIntervalSec(intent.Symbol),
		}
		d.OpenPositions[intent.Symbol] = pos
		d.DailyOrdersCount++
		d.notifyDailyOrderCountChangedLocked()

		d.enqueuePositionEvent(PositionEvent{
			Type: PositionEventSave,
			Pos:  *pos,
		})

		slog.Info("dryrun: market entry FILLED",
			"symbol", intent.Symbol,
			"clientOrderID", intent.ClientOrderID,
			"side", intent.Side,
			"filledQty", intent.Qty,
			"price", fillPrice,
			"fee", entryFee,
			"signalAuditID", intent.SignalAuditID,
		)
		d.emitOrderLifecycle(model.ExecutionOrderLifecycle{
			ClientOrderID:  intent.ClientOrderID,
			Mode:           "DRY_RUN",
			Symbol:         intent.Symbol,
			Side:           string(intent.Side),
			StrategyID:     normalizeBrokerStrategyID(intent.StrategyID),
			OrderType:      "MARKET",
			SignalPrice:    origLimit,
			LimitPrice:     intent.LimitPrice,
			SLPrice:        intent.SLPrice,
			TargetQty:      intent.Qty,
			FilledQty:      intent.Qty,
			AvgFillPrice:   fillPrice,
			Status:         "FILLED",
			TerminalReason: "FILLED",
			SignalAuditID:  intent.SignalAuditID,
			SubmittedAt:    now,
			FirstFillAt:    now,
			TerminalAt:     now,
		})
		execSide := model.ExecSideForEntry(intent.Side)
		if bps, ok := model.ComputeSlippageBps(execSide, origLimit, fillPrice); ok {
			d.emitSlippage(model.ExecutionSlippageRecord{
				Mode:          "DRY_RUN",
				ClientOrderID: intent.ClientOrderID,
				Symbol:        intent.Symbol,
				StrategyID:    normalizeBrokerStrategyID(intent.StrategyID),
				PositionSide:  string(intent.Side),
				ExecSide:      execSide,
				Kind:          "ENTRY_MARKET",
				OrderType:     "MARKET",
				RefSource:     "SIGNAL_PRICE",
				RefPrice:      origLimit,
				FillPrice:     fillPrice,
				Qty:           intent.Qty,
				SlippageBps:   bps,
				ExecutedAt:    now,
			})
		}
		return true, nil
	}

	pendingOrd := &VirtualPendingOrder{
		Intent:         intent,
		OrigLimitPrice: origLimit,
		FilledQty:      decimal.Zero,
		RepegAttempts:  repegAttempts,
		GTXValidated:   gtxValidated,
	}
	d.PendingOrders[intent.Symbol] = pendingOrd
	d.DailyOrdersCount++
	d.notifyDailyOrderCountChangedLocked()
	subAt := intent.CreatedAt
	if subAt.IsZero() {
		subAt = time.Now().UTC()
	}
	d.emitOrderLifecycle(d.buildPendingLifecycleRecord(pendingOrd, "SUBMITTED", "", subAt))
	return true, nil
}

func (d *DryRunBroker) isDailyDrawdownBreachedLocked() bool {
	if d.CircuitBreakerTripped {
		return true
	}
	if d.SessionStartEquity.LessThanOrEqual(decimal.Zero) {
		return false
	}
	effEquity := d.calculateEffectiveEquityLocked()
	ddDec := effEquity.Sub(d.SessionStartEquity).Div(d.SessionStartEquity)
	ddFloat, _ := ddDec.Float64()
	if ddFloat <= d.Cfg.MaxDailyDrawdownPct {
		d.CircuitBreakerTripped = true
		return true
	}
	return false
}

func (d *DryRunBroker) isWeeklyDrawdownBreachedLocked() bool {
	breached, _ := protection.EvaluateWeeklyDrawdownBreach(
		d.WeeklyBreakerTripped,
		d.WeekStartEquityUSDT,
		d.calculateEffectiveEquityLocked(),
		d.Cfg.MaxWeeklyDrawdownPct,
	)
	if breached {
		d.WeeklyBreakerTripped = true
	}
	return breached
}

func (d *DryRunBroker) evaluatePeakStateLocked() (breached bool, peakChanged bool, trippedChanged bool) {
	effectiveEquity := d.calculateEffectiveEquityLocked()
	prevPeak := d.PeakEffectiveEquityUSDT
	prevTripped := d.PeakBreakerTripped

	newPeak, ddNonNeg := protection.UpdatePeakAndDrawdownPct(prevPeak, effectiveEquity)
	d.PeakEffectiveEquityUSDT = newPeak
	peakChanged = newPeak.GreaterThan(prevPeak)

	if d.PeakBreakerTripped {
		return true, peakChanged, false
	}
	if d.Cfg.MaxPeakDrawdownPct >= 0 || newPeak.LessThanOrEqual(decimal.Zero) {
		return false, peakChanged, false
	}
	if -ddNonNeg <= d.Cfg.MaxPeakDrawdownPct {
		d.PeakBreakerTripped = true
		trippedChanged = !prevTripped
		slog.Warn("DRY_RUN PEAK DRAWDOWN KILL-SWITCH LATCHED",
			"peakEquity", newPeak, "effectiveEquity", effectiveEquity,
			"drawdownPct", -ddNonNeg, "limitPct", d.Cfg.MaxPeakDrawdownPct)
		return true, peakChanged, trippedChanged
	}
	return false, peakChanged, false
}

func (d *DryRunBroker) notifyPeakStateChangedLocked(peakChanged, trippedChanged bool) {
	if (!peakChanged && !trippedChanged) || d.OnPeakStateChangedFn == nil {
		return
	}
	cb := d.OnPeakStateChangedFn
	d.goAsync(func() {
		d.peakNotifyMu.Lock()
		defer d.peakNotifyMu.Unlock()
		d.Mu.Lock()
		latestPeak := d.PeakEffectiveEquityUSDT
		latestTripped := d.PeakBreakerTripped
		d.Mu.Unlock()
		cb(latestPeak, latestTripped)
	})
}

func (d *DryRunBroker) isPeakDrawdownBreachedLocked() bool {
	breached, peakChanged, trippedChanged := d.evaluatePeakStateLocked()
	d.notifyPeakStateChangedLocked(peakChanged, trippedChanged)
	return breached
}

// SetPeakState restores persisted high-water mark equity and peak kill-switch flag at boot.
func (d *DryRunBroker) SetPeakState(peak decimal.Decimal, tripped bool) {
	d.Mu.Lock()
	defer d.Mu.Unlock()
	if peak.GreaterThan(d.PeakEffectiveEquityUSDT) {
		d.PeakEffectiveEquityUSDT = peak
	} else if peak.IsZero() && !tripped {
		d.PeakEffectiveEquityUSDT = d.calculateEffectiveEquityLocked()
	}
	if tripped {
		d.PeakBreakerTripped = true
	} else if peak.IsZero() {
		d.PeakBreakerTripped = false
	}
}

// SetDailyOrderCount hydrates the UTC-day entry order counter monotonically from persistent storage.
func (d *DryRunBroker) SetDailyOrderCount(epochDay int64, count int) {
	if epochDay <= 0 || count < 0 {
		return
	}
	d.Mu.Lock()
	defer d.Mu.Unlock()
	if epochDay > d.DailyOrdersEpochDay {
		d.DailyOrdersEpochDay = epochDay
		d.DailyOrdersCount = count
	} else if epochDay == d.DailyOrdersEpochDay && count > d.DailyOrdersCount {
		d.DailyOrdersCount = count
	}
}

// GetDailyOrderCount returns the current UTC epoch day and submitted entry order count.
func (d *DryRunBroker) GetDailyOrderCount() (int64, int) {
	d.Mu.Lock()
	defer d.Mu.Unlock()
	return d.DailyOrdersEpochDay, d.DailyOrdersCount
}

func (d *DryRunBroker) notifyDailyOrderCountChangedLocked() {
	if d.OnDailyOrderCountChangedFn == nil || d.DailyOrdersEpochDay <= 0 {
		return
	}
	cb := d.OnDailyOrderCountChangedFn
	d.goAsync(func() {
		d.orderCountNotifyMu.Lock()
		defer d.orderCountNotifyMu.Unlock()
		d.Mu.Lock()
		day := d.DailyOrdersEpochDay
		cnt := d.DailyOrdersCount
		d.Mu.Unlock()
		cb(day, cnt)
	})
}

func (d *DryRunBroker) buildExposureSnapshotLocked(now time.Time) protection.ExposureSnapshot {
	if now.IsZero() {
		now = time.Now().UTC()
	}
	epochDay := now.UTC().Unix() / 86400
	if !d.RiskStateRecoveryFailed && epochDay != d.DailyOrdersEpochDay {
		d.DailyOrdersEpochDay = epochDay
		d.DailyOrdersCount = 0
	}
	existing := make([]protection.PositionExposure, 0, len(d.OpenPositions)+len(d.PendingOrders))
	for _, pos := range d.OpenPositions {
		if pos == nil || pos.Qty.LessThanOrEqual(decimal.Zero) {
			continue
		}
		existing = append(existing, protection.PositionExposure{
			Side:       pos.Side,
			Qty:        pos.Qty,
			EntryPrice: pos.EntryPrice,
			SLPrice:    pos.CurrentSLPrice,
			IsOpen:     true,
		})
	}
	for _, ord := range d.PendingOrders {
		if ord == nil {
			continue
		}
		remQty := ord.Intent.Qty.Sub(ord.FilledQty)
		if remQty.LessThanOrEqual(decimal.Zero) {
			continue
		}
		existing = append(existing, protection.PositionExposure{
			Side:           ord.Intent.Side,
			Qty:            remQty,
			EntryPrice:     ord.Intent.LimitPrice,
			SLPrice:        ord.Intent.SLPrice,
			IsOpen:         false,
			EntryOrderType: effectiveEntryOrderType(ord.Intent.EntryOrderType, d.Cfg.EntryOrderType),
		})
	}
	return protection.ExposureSnapshot{
		HeatEquityUSDT:       d.RealizedEquityUSDT,
		NotionalEquityUSDT:   d.calculateEffectiveEquityLocked(),
		MakerFeeRate:         decimal.NewFromFloat(d.Cfg.MakerFeeRate),
		TakerFeeRate:         decimal.NewFromFloat(d.Cfg.TakerFeeRate),
		SlippageRate:         decimal.NewFromFloat(d.Cfg.SlippageRate),
		Existing:             existing,
		DailyOrdersSubmitted: d.DailyOrdersCount,
	}
}

func (d *DryRunBroker) cancelAllPendingOrdersLocked(reason string) {
	now := time.Now().UTC()
	for sym, ord := range d.PendingOrders {
		slog.Warn("dryrun: canceling pending limit order",
			"symbol", sym, "clientOrderID", ord.Intent.ClientOrderID,
			"limitPrice", ord.Intent.LimitPrice, "reason", reason)
		if ord.FilledQty.GreaterThan(decimal.Zero) {
			if pos, exists := d.OpenPositions[sym]; exists {
				pos.InitialQty = ord.FilledQty
				d.enqueuePositionEvent(PositionEvent{
					Type: PositionEventSave,
					Pos:  *pos,
				})
			}
		}
		status := "CANCELED"
		if ord.FilledQty.GreaterThan(decimal.Zero) {
			status = "FILLED"
		}
		d.emitPendingOrderTerminalLocked(ord, status, reason, now)
		delete(d.PendingOrders, sym)
	}
}

func (d *DryRunBroker) OnRealtimeTick(
	symbol string,
	bestBid, bestAsk, markPrice, tradePrice, tradeQty float64,
	isBuyerMaker bool,
	now time.Time,
) {
	var closedRecs []TradeClosedRecord
	d.Mu.Lock()
	defer func() {
		d.Mu.Unlock()
		if len(closedRecs) > 0 {
			for _, rec := range closedRecs {
				if d.OnStrategyCooldownRecordedFn != nil {
					d.OnStrategyCooldownRecordedFn(rec.Symbol, rec.StrategyID, rec.ClosedAt, rec.ExitReason)
				}
				if d.OnCooldownRecordedFn != nil {
					d.OnCooldownRecordedFn(rec.Symbol, rec.ClosedAt, rec.ExitReason)
				}
			}
		}
	}()

	// Solusi P1-7: Mark-to-market terlebih dahulu SEBELUM rollover baseline harian
	if markPrice > 0 {
		if pos, ok := d.OpenPositions[symbol]; ok {
			pos.LastMarkPrice = decimal.NewFromFloat(markPrice)
			pos.MarkUpdatedAt = now
			_ = d.isPeakDrawdownBreachedLocked()

			entryF, _ := pos.EntryPrice.Float64()
			if entryF > 0 {
				refFavPrice := markPrice
				if tradePrice > 0 {
					if pos.Side == model.SideLong && tradePrice > refFavPrice {
						refFavPrice = tradePrice
					} else if pos.Side == model.SideShort && tradePrice < refFavPrice {
						refFavPrice = tradePrice
					}
				}
				if pos.Side == model.SideLong {
					if refFavPrice > entryF {
						favPct := ((refFavPrice - entryF) / entryF) * 100.0
						if favPct > pos.MaxMFE {
							pos.MaxMFE = favPct
						}
					}
					if markPrice < entryF {
						advPct := ((entryF - markPrice) / entryF) * 100.0
						if advPct > pos.MaxMAE {
							pos.MaxMAE = advPct
						}
					}
				} else {
					if refFavPrice < entryF {
						favPct := ((entryF - refFavPrice) / entryF) * 100.0
						if favPct > pos.MaxMFE {
							pos.MaxMFE = favPct
						}
					}
					if markPrice > entryF {
						advPct := ((markPrice - entryF) / entryF) * 100.0
						if advPct > pos.MaxMAE {
							pos.MaxMAE = advPct
						}
					}
				}
			}
		}
	}

	if !d.RiskStateRecoveryFailed {
		epochDay := now.UTC().Unix() / 86400
		if epochDay != d.SessionDayEpochUTC {
			d.SessionDayEpochUTC = epochDay
			d.SessionStartEquity = d.calculateEffectiveEquityLocked()
			d.CircuitBreakerTripped = false
		}
		weekStartDay := protection.UTCWeekStartEpochDay(now)
		if weekStartDay != d.WeekStartEpochDayUTC || d.WeekStartEquityUSDT.LessThanOrEqual(decimal.Zero) {
			d.WeekStartEpochDayUTC = weekStartDay
			d.WeekStartEquityUSDT = d.calculateEffectiveEquityLocked()
			d.WeeklyBreakerTripped = false
		}
	}

	daily := d.isDailyDrawdownBreachedLocked()
	weekly := d.isWeeklyDrawdownBreachedLocked()
	peak := d.isPeakDrawdownBreachedLocked()
	if (d.RiskStateRecoveryFailed || daily || weekly || peak) && len(d.PendingOrders) > 0 {
		reason := "CIRCUIT_BREAKER_BREACHED"
		if peak || d.PeakBreakerTripped {
			reason = "PEAK_DRAWDOWN_KILL_SWITCH"
		}
		d.cancelAllPendingOrdersLocked(reason)
	}

	// 1. Evaluasi Antrean Limit Order Masuk (Solusi P1-1 & P1-2)
	if ord, exists := d.PendingOrders[symbol]; exists {
		// Validasi Post-Only GTX hanya dilakukan sekali saat penempatan / konfirmasi book awal.
		// Setelah lolos diterima di order book (GTXValidated=true), pergeseran BBO menyentuh/melewati harga limit bukan lagi GTX reject, melainkan potensi fill antrean.
		if !ord.GTXValidated && ord.FilledQty.IsZero() && bestBid > 0 && bestAsk > 0 {
			if wouldCrossMakerBook(ord.Intent.Side, ord.Intent.LimitPrice, bestBid, bestAsk) {
				maxRepegs, maxDrift := resolveEntryRepegSettings(d.Cfg.MaxEntryRepegAttempts, d.Cfg.MaxEntryRepegDriftPct)
				if ord.RepegAttempts < maxRepegs {
					var ef model.ExchangeFilter
					if d.GetExchangeFilterFn != nil {
						ef, _ = d.GetExchangeFilterFn(symbol)
					}
					if updated, okRepeg, reason := repegLimitEntryIntent(ord.Intent, ord.OrigLimitPrice, bestBid, bestAsk, ef, maxDrift); okRepeg {
						slog.Info("dryrun: limit entry RE-PEGGED (prevented GTX cross spread)",
							"symbol", symbol, "clientOrderID", ord.Intent.ClientOrderID,
							"oldLimit", ord.Intent.LimitPrice, "newLimit", updated.LimitPrice,
							"bestBid", bestBid, "bestAsk", bestAsk, "attempt", ord.RepegAttempts+1)
						ord.Intent = updated
						ord.RepegAttempts++
						ord.GTXValidated = true
					} else {
						slog.Warn("dryrun: limit entry CANCELED (GTX post-only cross spread)",
							"symbol", symbol, "clientOrderID", ord.Intent.ClientOrderID,
							"limitPrice", ord.Intent.LimitPrice, "bestBid", bestBid, "bestAsk", bestAsk, "repegFailReason", reason)
						d.emitPendingOrderTerminalLocked(ord, "CANCELED", reason, now)
						delete(d.PendingOrders, symbol)
						return
					}
				} else {
					slog.Warn("dryrun: limit entry CANCELED (GTX post-only cross spread)",
						"symbol", symbol, "clientOrderID", ord.Intent.ClientOrderID,
						"limitPrice", ord.Intent.LimitPrice, "bestBid", bestBid, "bestAsk", bestAsk, "repegFailReason", "max_attempts_reached")
					d.emitPendingOrderTerminalLocked(ord, "CANCELED", "max_attempts_reached", now)
					delete(d.PendingOrders, symbol)
					return
				}
			} else {
				ord.GTXValidated = true
			}
		}

		// Timeout antrean limit order
		limitTimeout := resolveOrderLimitTimeout(ord.Intent.LimitTTL, d.Cfg.LimitOrderTimeout)
		if limitTimeout > 0 && now.Sub(ord.Intent.CreatedAt) > limitTimeout {
			slog.Warn("dryrun: limit entry EXPIRED (unfilled after timeout)",
				"symbol", symbol, "clientOrderID", ord.Intent.ClientOrderID,
				"limitPrice", ord.Intent.LimitPrice, "timeout", d.Cfg.LimitOrderTimeout,
				"filledQty", ord.FilledQty, "targetQty", ord.Intent.Qty)
			termStatus := "EXPIRED"
			termReason := "TIMEOUT"
			if ord.FilledQty.GreaterThan(decimal.Zero) {
				termStatus = "FILLED"
				termReason = "PARTIAL_TIMEOUT"
				if pos, exists := d.OpenPositions[symbol]; exists {
					pos.InitialQty = ord.FilledQty
					d.enqueuePositionEvent(PositionEvent{
						Type: PositionEventSave,
						Pos:  *pos,
					})
				}
			}
			d.emitPendingOrderTerminalLocked(ord, termStatus, termReason, now)
			delete(d.PendingOrders, symbol)
		} else if tradePrice > 0 && tradeQty > 0 {
			// Aggressor-Side Matching:
			// Buy Limit di Bid hanya terisi jika agresor adalah penjual (isBuyerMaker == true)
			// Sell Limit di Ask hanya terisi jika agresor adalah pembeli (isBuyerMaker == false)
			tpDec := decimal.NewFromFloat(tradePrice)
			tqDec := decimal.NewFromFloat(tradeQty)

			var matched bool
			if ord.Intent.Side == model.SideLong {
				matched = (tpDec.LessThanOrEqual(ord.Intent.LimitPrice)) && isBuyerMaker
			} else {
				matched = (tpDec.GreaterThanOrEqual(ord.Intent.LimitPrice)) && !isBuyerMaker
			}

			if matched {
				remainingQty := ord.Intent.Qty.Sub(ord.FilledQty)
				fillChunk := decimal.Min(remainingQty, tqDec)
				if fillChunk.GreaterThan(decimal.Zero) {
					if ord.FirstFillAt.IsZero() {
						ord.FirstFillAt = now
					}
					ord.FilledQty = ord.FilledQty.Add(fillChunk)
					entryFee := ord.Intent.LimitPrice.Mul(fillChunk).Mul(decimal.NewFromFloat(d.Cfg.MakerFeeRate))
					d.RealizedEquityUSDT = d.RealizedEquityUSDT.Sub(entryFee)

					// Solusi P1-2: Segera sinkronisasikan partial fill ke OpenPositions
					d.syncPartialFillToOpenPositionLocked(ord, fillChunk, entryFee, now)

					slog.Info("dryrun: limit entry FILLED",
						"symbol", symbol, "clientOrderID", ord.Intent.ClientOrderID,
						"side", ord.Intent.Side, "filledChunk", fillChunk,
						"cumFilled", ord.FilledQty, "targetQty", ord.Intent.Qty,
						"price", ord.Intent.LimitPrice)

					if ord.FilledQty.GreaterThanOrEqual(ord.Intent.Qty) {
						d.emitPendingOrderTerminalLocked(ord, "FILLED", "FILLED", now)
						delete(d.PendingOrders, symbol)
					} else {
						d.emitOrderLifecycle(d.buildPendingLifecycleRecord(ord, "PARTIALLY_FILLED", "", now))
					}
				}
			}
		}
	}

	// 2. Evaluasi Posisi Terbuka (Break-Even, SL, TP, dan Time Stop)
	if pos, exists := d.OpenPositions[symbol]; exists {
		if d.Cfg.MaxMarkStaleness > 0 && !pos.MarkUpdatedAt.IsZero() && now.Sub(pos.MarkUpdatedAt) > d.Cfg.MaxMarkStaleness {
			return // Tolak mengevaluasi exit menggunakan mark price stale (Solusi P1-8)
		}

		triggerRefPrice := pos.LastMarkPrice
		if triggerRefPrice.LessThanOrEqual(decimal.Zero) {
			return
		}

		if pos.Side == model.SideLong {
			if pos.PeakPrice.IsZero() || triggerRefPrice.GreaterThan(pos.PeakPrice) {
				pos.PeakPrice = triggerRefPrice
			}
		} else {
			if pos.PeakPrice.IsZero() || triggerRefPrice.LessThan(pos.PeakPrice) {
				pos.PeakPrice = triggerRefPrice
			}
		}

		chartPriceDec := decimal.Zero
		if tradePrice > 0 {
			chartPriceDec = decimal.NewFromFloat(tradePrice)
		} else if pos.Side == model.SideLong && bestBid > 0 {
			chartPriceDec = decimal.NewFromFloat(bestBid)
		} else if pos.Side == model.SideShort && bestAsk > 0 {
			chartPriceDec = decimal.NewFromFloat(bestAsk)
		}

		slTouched := false
		tp1Touched := false
		tpFullTouched := false
		if pos.Side == model.SideLong {
			slTouched = !pos.CurrentSLPrice.IsZero() && triggerRefPrice.LessThanOrEqual(pos.CurrentSLPrice)
			tp1Touched = !pos.TP1Price.IsZero() && (triggerRefPrice.GreaterThanOrEqual(pos.TP1Price) || (!chartPriceDec.IsZero() && chartPriceDec.GreaterThanOrEqual(pos.TP1Price)))
			tpFullTouched = !pos.TPPrice.IsZero() && !chartPriceDec.IsZero() && chartPriceDec.GreaterThanOrEqual(pos.TPPrice)
		} else {
			slTouched = !pos.CurrentSLPrice.IsZero() && triggerRefPrice.GreaterThanOrEqual(pos.CurrentSLPrice)
			tp1Touched = !pos.TP1Price.IsZero() && (triggerRefPrice.LessThanOrEqual(pos.TP1Price) || (!chartPriceDec.IsZero() && chartPriceDec.LessThanOrEqual(pos.TP1Price)))
			tpFullTouched = !pos.TPPrice.IsZero() && !chartPriceDec.IsZero() && chartPriceDec.LessThanOrEqual(pos.TPPrice)
		}

		// 1. Stop Loss FIRST (pessimistic intrabar conflict parity with SimBroker, plus SL Gap-Fill support)
		if slTouched {
			baseSL := pos.CurrentSLPrice
			if d.Cfg.SLGapFillEnabled {
				if pos.Side == model.SideLong && triggerRefPrice.LessThan(baseSL) {
					baseSL = triggerRefPrice
				} else if pos.Side == model.SideShort && triggerRefPrice.GreaterThan(baseSL) {
					baseSL = triggerRefPrice
				}
			}
			var exitPrice decimal.Decimal
			if pos.Side == model.SideLong {
				exitPrice = baseSL.Mul(decimal.NewFromFloat(1.0 - d.Cfg.SlippageRate))
			} else {
				exitPrice = baseSL.Mul(decimal.NewFromFloat(1.0 + d.Cfg.SlippageRate))
			}
			exitReason := "STOP_LOSS"
			if pos.ProtectionTier == 3 {
				if isSLAtOrBeyondBreakEven(pos.Side, pos.EntryPrice, pos.CurrentSLPrice) {
					exitReason = "TRAILING_STOP"
				}
			} else if pos.ProtectionTier == 2 {
				exitReason = "PROFIT_LOCK"
			} else if pos.IsBreakEvenMoved {
				exitReason = "BREAK_EVEN"
			}
			closedRecs = append(closedRecs, d.closePositionAtLocked(pos, exitPrice, d.Cfg.TakerFeeRate, exitReason, now))
			delete(d.PendingOrders, symbol)
			return
		}

		// 2. Partial Take Profit (Scale-Out) - Maker Limit execution
		protCfg := d.toProtectionConfigFor(pos.StrategyID)
		if tp1Touched && protCfg.PartialTPEnabled && !pos.IsTP1Hit && !pos.TP1Price.IsZero() {
			d.executePartialTP1Locked(pos, pos.TP1Price, d.Cfg.MakerFeeRate, now)
		}

		// 3. Full Take Profit
		if tpFullTouched && !pos.TPPrice.IsZero() && (!protCfg.TrailingEnabled || !pos.IsTP1Hit) {
			closedRecs = append(closedRecs, d.closePositionAtLocked(pos, pos.TPPrice, d.Cfg.TakerFeeRate, "TAKE_PROFIT", now))
			delete(d.PendingOrders, symbol)
			return
		}

		// 4. Unified Position Protection Engine (Tier 1 Early BE, Tier 2 Profit Lock, Tier 3 Trailing Ratchet)
		var tickSize decimal.Decimal
		if d.GetExchangeFilterFn != nil {
			if f, ok := d.GetExchangeFilterFn(symbol); ok {
				tickSize = f.TickSize
			}
		}
		protDec := protection.EvaluatePositionProtection(pos.toSnapshot(tickSize), triggerRefPrice, protCfg)
		if protDec.ShouldUpdate {
			pos.CurrentSLPrice = protDec.NewSLPrice
			if protDec.NewTier < protection.Tier3TrailingRatchet || isSLAtOrBeyondBreakEven(pos.Side, pos.EntryPrice, protDec.NewSLPrice) {
				pos.IsBreakEvenMoved = true
			}
			pos.ProtectionTier = int(protDec.NewTier)
			d.enqueuePositionEvent(PositionEvent{
				Type: PositionEventSave,
				Pos:  *pos,
			})
			slog.Info("dryrun: protection updated",
				"symbol", symbol, "tier", protDec.NewTier, "reason", protDec.TriggerReason,
				"newSL", protDec.NewSLPrice, "peakPrice", pos.PeakPrice, "triggerPrice", triggerRefPrice)
		}

		// 5. Underwater Stale-Loss Time-Cut
		staleDur := protection.ResolveStaleLossExitDuration(d.Cfg.StaleLossExitDuration, d.Cfg.StrategyExitProfiles, pos.StrategyID)
		if protection.ShouldTriggerStaleLossExit(pos.Side, pos.EntryPrice, triggerRefPrice, pos.OpenTime, now, staleDur) {
			exitPrice := d.applyMarketExitSlippage(pos.Side, triggerRefPrice)
			closedRecs = append(closedRecs, d.closePositionAtLocked(pos, exitPrice, d.Cfg.TakerFeeRate, "TIME_STOP_STALE_LOSS", now))
			delete(d.PendingOrders, symbol)
			return
		}

		// 6. Time-Stop Max Holding (termasuk SlippageRate agar paritas dengan market close & SimBroker)
		maxHoldDur := protection.ResolveMaxHoldingDuration(d.Cfg.MaxHoldingDuration, d.Cfg.StrategyExitProfiles, pos.StrategyID)
		if protection.ShouldTriggerMaxHoldingExit(pos.OpenTime, now, maxHoldDur) {
			exitPrice := d.applyMarketExitSlippage(pos.Side, triggerRefPrice)
			closedRecs = append(closedRecs, d.closePositionAtLocked(pos, exitPrice, d.Cfg.TakerFeeRate, "TIME_STOP_MAX_HOLDING", now))
			delete(d.PendingOrders, symbol)
			return
		}
	}
}

func (d *DryRunBroker) applyMarketExitSlippage(side model.Side, refPrice decimal.Decimal) decimal.Decimal {
	if d.Cfg.SlippageRate <= 0 {
		return refPrice
	}
	if side == model.SideLong {
		return refPrice.Mul(decimal.NewFromFloat(1.0 - d.Cfg.SlippageRate))
	}
	return refPrice.Mul(decimal.NewFromFloat(1.0 + d.Cfg.SlippageRate))
}

type FundingSettlementRecord struct {
	FundingTime time.Time
	FundingRate float64
	MarkPrice   float64
}

func (d *DryRunBroker) applyFundingSettlementLocked(pos *VirtualOpenPosition, epoch int64, markPrice, fundingRate float64) bool {
	if pos == nil || pos.Qty.LessThanOrEqual(decimal.Zero) || markPrice <= 0 || math.IsNaN(fundingRate) || math.IsInf(fundingRate, 0) {
		return false
	}
	if d.appliedFundingEpochs == nil {
		d.appliedFundingEpochs = make(map[string]map[int64]bool)
	}
	symEpochs := d.appliedFundingEpochs[pos.Symbol]
	if symEpochs == nil {
		symEpochs = make(map[int64]bool)
		d.appliedFundingEpochs[pos.Symbol] = symEpochs
	}
	if symEpochs[epoch] || epoch <= pos.LastFundingEpoch {
		return false
	}

	fundingFee := pos.Qty.Mul(decimal.NewFromFloat(markPrice)).Mul(decimal.NewFromFloat(fundingRate))
	if pos.Side == model.SideLong {
		pos.FundingPaid = pos.FundingPaid.Add(fundingFee)
		d.RealizedEquityUSDT = d.RealizedEquityUSDT.Sub(fundingFee)
	} else {
		pos.FundingPaid = pos.FundingPaid.Sub(fundingFee)
		d.RealizedEquityUSDT = d.RealizedEquityUSDT.Add(fundingFee)
	}
	symEpochs[epoch] = true
	pos.LastFundingEpoch = epoch
	return true
}

// ReconcileFundingHistory memulihkan settlement pendanaan yang terlewat dari riwayat secara idempoten (deduplikasi per simbol dan epoch).
func (d *DryRunBroker) ReconcileFundingHistory(symbol string, records []FundingSettlementRecord, fallbackMarkPrice float64, now time.Time) int {
	if len(records) == 0 {
		return 0
	}
	intervalSec := d.fundingEpochIntervalSec(symbol)

	sorted := make([]FundingSettlementRecord, len(records))
	copy(sorted, records)
	sort.Slice(sorted, func(i, j int) bool {
		return sorted[i].FundingTime.Before(sorted[j].FundingTime)
	})

	d.Mu.Lock()
	defer d.Mu.Unlock()

	pos, exists := d.OpenPositions[symbol]
	if !exists || pos == nil || pos.Qty.LessThanOrEqual(decimal.Zero) {
		return 0
	}
	appliedCount := 0
	for _, rec := range sorted {
		if rec.FundingTime.IsZero() {
			continue
		}
		if !pos.OpenTime.IsZero() && !rec.FundingTime.After(pos.OpenTime) {
			continue
		}
		if !now.IsZero() && rec.FundingTime.After(now.Add(5*time.Second)) {
			continue
		}
		ep := (rec.FundingTime.UTC().UnixMilli() + 5000) / 1000 / intervalSec
		if ep <= 0 {
			continue
		}
		mp := rec.MarkPrice
		if mp <= 0 || math.IsNaN(mp) || math.IsInf(mp, 0) {
			mp = fallbackMarkPrice
		}
		if mp <= 0 && pos.LastMarkPrice.GreaterThan(decimal.Zero) {
			mp, _ = pos.LastMarkPrice.Float64()
		}
		if d.applyFundingSettlementLocked(pos, ep, mp, rec.FundingRate) {
			appliedCount++
		}
	}
	if appliedCount > 0 {
		d.enqueuePositionEvent(PositionEvent{
			Type: PositionEventSave,
			Pos:  *pos,
		})
	}
	return appliedCount
}

// ApplyFundingTick memproses settlement biaya pendanaan sesuai interval koin (1h/2h/4h/8h UTC).
func (d *DryRunBroker) ApplyFundingTick(symbol string, markPrice, fundingRate float64, now time.Time) {
	if markPrice <= 0 || math.IsNaN(markPrice) || math.IsNaN(fundingRate) || math.IsInf(fundingRate, 0) {
		return
	}
	intervalSec := d.fundingEpochIntervalSec(symbol)
	currEpoch := now.UTC().Unix() / intervalSec

	d.Mu.Lock()
	pos, exists := d.OpenPositions[symbol]
	if !exists || pos == nil || pos.Qty.LessThanOrEqual(decimal.Zero) {
		d.Mu.Unlock()
		return
	}
	if pos.LastFundingEpoch == 0 {
		pos.LastFundingEpoch = currEpoch
		d.Mu.Unlock()
		return
	}
	// Guard upgrade bila LastFundingEpoch tersimpan memakai pembagi interval lama (mis. 8h vs 4h/1h):
	// re-anchor ke epoch baru tanpa membebankan settlement palsu.
	if currEpoch-pos.LastFundingEpoch > 48 || currEpoch < pos.LastFundingEpoch {
		pos.LastFundingEpoch = currEpoch
		d.Mu.Unlock()
		return
	}
	if currEpoch == pos.LastFundingEpoch {
		d.Mu.Unlock()
		return
	}

	if currEpoch-pos.LastFundingEpoch == 1 {
		if d.applyFundingSettlementLocked(pos, currEpoch, markPrice, fundingRate) {
			d.enqueuePositionEvent(PositionEvent{
				Type: PositionEventSave,
				Pos:  *pos,
			})
		}
		d.Mu.Unlock()
		return
	}

	if d.fundingRecoveryInFlight == nil {
		d.fundingRecoveryInFlight = make(map[string]bool)
	}
	if d.fundingRecoveryInFlight[symbol] {
		d.Mu.Unlock()
		return
	}
	d.fundingRecoveryInFlight[symbol] = true
	prevEpoch := pos.LastFundingEpoch
	fetchFn := d.FetchFundingHistoryFn
	d.Mu.Unlock()

	defer func() {
		d.Mu.Lock()
		delete(d.fundingRecoveryInFlight, symbol)
		d.Mu.Unlock()
	}()

	if fetchFn != nil {
		startUTC := time.Unix((prevEpoch+1)*intervalSec, 0).UTC().Add(-time.Minute)
		if recs, err := fetchFn(symbol, startUTC, now.UTC()); err == nil && len(recs) > 0 {
			_ = d.ReconcileFundingHistory(symbol, recs, markPrice, now)
		}
	}

	d.Mu.Lock()
	pos, exists = d.OpenPositions[symbol]
	if !exists || pos == nil || pos.Qty.LessThanOrEqual(decimal.Zero) {
		d.Mu.Unlock()
		return
	}
	if currEpoch <= pos.LastFundingEpoch || currEpoch-pos.LastFundingEpoch > 48 {
		d.Mu.Unlock()
		return
	}
	applied := false
	for ep := pos.LastFundingEpoch + 1; ep <= currEpoch; ep++ {
		if d.applyFundingSettlementLocked(pos, ep, markPrice, fundingRate) {
			applied = true
		}
	}
	if applied {
		d.enqueuePositionEvent(PositionEvent{
			Type: PositionEventSave,
			Pos:  *pos,
		})
	}
	d.Mu.Unlock()
}

func (d *DryRunBroker) syncPartialFillToOpenPositionLocked(ord *VirtualPendingOrder, fillChunk, chunkFee decimal.Decimal, now time.Time) {
	if fillChunk.LessThanOrEqual(decimal.Zero) {
		return
	}
	pos, exists := d.OpenPositions[ord.Intent.Symbol]
	if exists && pos.IsTP1Hit {
		slog.Warn("dryrun: rejecting entry fill because position already reached TP1 milestone", "symbol", ord.Intent.Symbol)
		delete(d.PendingOrders, ord.Intent.Symbol)
		return
	}
	if !exists {
		pos = &VirtualOpenPosition{
			ClientOrderID:    ord.Intent.ClientOrderID,
			Symbol:           ord.Intent.Symbol,
			Side:             ord.Intent.Side,
			StrategyID:       normalizeBrokerStrategyID(ord.Intent.StrategyID),
			Qty:              fillChunk,
			InitialQty:       fillChunk,
			EntryPrice:       ord.Intent.LimitPrice,
			EntryFee:         chunkFee,
			CurrentSLPrice:   ord.Intent.SLPrice,
			InitialSLPrice:   ord.Intent.SLPrice,
			TPPrice:          ord.Intent.TPPrice,
			TP1Price:         ord.Intent.TP1Price,
			ATRAtEntry:       ord.Intent.ATRAtEntry,
			LastMarkPrice:    ord.Intent.LimitPrice,
			MarkUpdatedAt:    now,
			OpenTime:         now,
			IsBreakEvenMoved: false,
			SignalAuditID:    ord.Intent.SignalAuditID,
			PeakPrice:        ord.Intent.LimitPrice,
			LastFundingEpoch: now.UTC().Unix() / d.fundingEpochIntervalSec(ord.Intent.Symbol),
		}
		d.OpenPositions[ord.Intent.Symbol] = pos
	} else {
		// Posisi sudah ada (bisa jadi sebagian sudah di-close oleh TP1).
		// Tambahkan kuantitas chunk baru ke Qty & InitialQty secara inkremental tanpa menimpa status runner TP1.
		pos.Qty = pos.Qty.Add(fillChunk)
		pos.InitialQty = pos.InitialQty.Add(fillChunk)
		pos.EntryFee = pos.EntryFee.Add(chunkFee)
	}
	d.enqueuePositionEvent(PositionEvent{
		Type: PositionEventSave,
		Pos:  *pos,
	})
}

func (d *DryRunBroker) executePartialTP1Locked(pos *VirtualOpenPosition, exitPrice decimal.Decimal, feeRate float64, closedAt time.Time) {
	// Batalkan antrean pending entry yang masih tersisa agar tidak terisi setelah TP1 milestone tercapai
	if pending, exists := d.PendingOrders[pos.Symbol]; exists {
		slog.Info("dryrun: canceling remaining pending entry order upon TP1 hit", "symbol", pos.Symbol, "clientOrderID", pending.Intent.ClientOrderID)
		delete(d.PendingOrders, pos.Symbol)
	}

	var ef model.ExchangeFilter
	if d.GetExchangeFilterFn != nil {
		ef, _ = d.GetExchangeFilterFn(pos.Symbol)
	}
	splitPlan := protection.PlanPartialTP1Split(pos.InitialQty, pos.Qty, decimal.Zero, exitPrice, d.Cfg.PartialTP1Ratio, ef)
	if !splitPlan.SplitPossible {
		// Ukuran posisi terlalu kecil untuk dipecah (atau MinNotional < 5 USDT).
		// Anggap TP1 milestone tercapai: tandai IsTP1Hit, geser SL ke BE, biarkan 100% posisi berjalan sebagai runner.
		pos.IsTP1Hit = true
		newSL := protection.CalculateBreakEvenSL(pos.toSnapshot(ef.TickSize), d.toProtectionConfigFor(pos.StrategyID))
		if pos.Side == model.SideLong {
			if newSL.GreaterThan(pos.CurrentSLPrice) {
				pos.CurrentSLPrice = newSL
			}
		} else {
			if newSL.LessThan(pos.CurrentSLPrice) {
				pos.CurrentSLPrice = newSL
			}
		}
		pos.IsBreakEvenMoved = true
		if pos.ProtectionTier < 1 {
			pos.ProtectionTier = 1
		}

		slog.Info("dryrun: position notional too small for partial TP1 split (< 5 USDT); moving SL to BE and letting 100% position run as runner",
			"symbol", pos.Symbol, "qty", pos.Qty, "exitPrice", exitPrice, "newSL", pos.CurrentSLPrice)

		d.enqueuePositionEvent(PositionEvent{
			Type: PositionEventSave,
			Pos:  *pos,
		})
		return
	}
	closeQty := splitPlan.CloseQty

	var grossPnL decimal.Decimal
	if pos.Side == model.SideLong {
		grossPnL = exitPrice.Sub(pos.EntryPrice).Mul(closeQty)
	} else {
		grossPnL = pos.EntryPrice.Sub(exitPrice).Mul(closeQty)
	}
	exitFee := exitPrice.Mul(closeQty).Mul(decimal.NewFromFloat(feeRate))

	initQty := pos.InitialQty
	if initQty.IsZero() {
		initQty = pos.Qty
	}
	entryFeePortion := pos.EntryFee.Mul(closeQty).Div(initQty)

	var fundingLeg decimal.Decimal
	if pos.Qty.GreaterThan(decimal.Zero) && !pos.FundingPaid.IsZero() {
		fundingLeg = pos.FundingPaid.Mul(closeQty).Div(pos.Qty)
	}
	pos.FundingPaid = pos.FundingPaid.Sub(fundingLeg)

	netPnL := grossPnL.Sub(entryFeePortion).Sub(exitFee).Sub(fundingLeg)

	// Saldo akun saat entry sudah didebet pos.EntryFee (dan funding saat epoch), maka penambahan saat exit adalah: grossPnL - exitFee
	d.RealizedEquityUSDT = d.RealizedEquityUSDT.Add(grossPnL.Sub(exitFee))
	pos.Qty = pos.Qty.Sub(closeQty)
	pos.IsTP1Hit = true

	// Pindahkan SL ke Break-Even via Unified Protection Engine
	newSL := protection.CalculateBreakEvenSL(pos.toSnapshot(ef.TickSize), d.toProtectionConfigFor(pos.StrategyID))
	if pos.Side == model.SideLong {
		if newSL.GreaterThan(pos.CurrentSLPrice) {
			pos.CurrentSLPrice = newSL
		}
	} else {
		if newSL.LessThan(pos.CurrentSLPrice) {
			pos.CurrentSLPrice = newSL
		}
	}
	pos.IsBreakEvenMoved = true
	if pos.ProtectionTier < 1 {
		pos.ProtectionTier = 1
	}

	d.enqueuePositionEvent(PositionEvent{
		Type: PositionEventSave,
		Pos:  *pos,
	})

	if closedAt.IsZero() {
		closedAt = time.Now().UTC()
	}
	if d.OnTradeClosedFn != nil {
		slPriceTP1 := pos.InitialSLPrice
		if slPriceTP1.IsZero() {
			slPriceTP1 = pos.CurrentSLPrice
		}
		tpPriceTP1 := pos.TP1Price
		if tpPriceTP1.IsZero() {
			tpPriceTP1 = pos.TPPrice
		}
		tradeRec := TradeClosedRecord{
			ClientOrderID: fmt.Sprintf("%s_TP1", pos.ClientOrderID),
			Symbol:        pos.Symbol,
			Side:          string(pos.Side),
			StrategyID:    normalizeBrokerStrategyID(pos.StrategyID),
			Qty:           closeQty,
			EntryPrice:    pos.EntryPrice,
			ExitPrice:     exitPrice,
			SLPrice:       slPriceTP1,
			TPPrice:       tpPriceTP1,
			NetPnL:        netPnL,
			MAE:           pos.MaxMAE,
			MFE:           pos.MaxMFE,
			ExitReason:    "PARTIAL_TAKE_PROFIT",
			OpenedAt:      pos.OpenTime,
			ClosedAt:      closedAt,
			SignalAuditID: pos.SignalAuditID,
		}
		cb := d.OnTradeClosedFn
		d.goAsync(func() { cb(tradeRec) })
	}

	slog.Info("dryrun: TP1 Partial Take Profit filled",
		"symbol", pos.Symbol,
		"clientOrderID", pos.ClientOrderID,
		"closedQty", closeQty,
		"remainingQty", pos.Qty,
		"exitPrice", exitPrice,
		"netPnL", netPnL,
		"newSL", pos.CurrentSLPrice)
}

func (d *DryRunBroker) closePositionLocked(pos *VirtualOpenPosition, exitPrice decimal.Decimal, feeRate float64, reason string) TradeClosedRecord {
	return d.closePositionAtLocked(pos, exitPrice, feeRate, reason, time.Now().UTC())
}

func (d *DryRunBroker) closePositionAtLocked(pos *VirtualOpenPosition, exitPrice decimal.Decimal, feeRate float64, reason string, closedAt time.Time) TradeClosedRecord {
	var grossPnL decimal.Decimal
	if pos.Side == model.SideLong {
		grossPnL = exitPrice.Sub(pos.EntryPrice).Mul(pos.Qty)
	} else {
		grossPnL = pos.EntryPrice.Sub(exitPrice).Mul(pos.Qty)
	}
	exitFee := exitPrice.Mul(pos.Qty).Mul(decimal.NewFromFloat(feeRate))

	entryFeePortion := pos.EntryFee
	if !pos.InitialQty.IsZero() && pos.InitialQty.GreaterThan(pos.Qty) {
		entryFeePortion = pos.EntryFee.Mul(pos.Qty).Div(pos.InitialQty)
	}
	fundingLeg := pos.FundingPaid
	pos.FundingPaid = decimal.Zero

	// Round-Trip True Net PnL = Gross PnL - Entry Fee - Exit Fee - Funding Paid
	netPnL := grossPnL.Sub(entryFeePortion).Sub(exitFee).Sub(fundingLeg)
	// Saldo akun saat entry sudah didebet pos.EntryFee (dan funding saat epoch), maka penambahan saat exit adalah: grossPnL - exitFee
	d.RealizedEquityUSDT = d.RealizedEquityUSDT.Add(grossPnL.Sub(exitFee))

	if closedAt.IsZero() {
		closedAt = time.Now().UTC()
	}
	clientOrderID := pos.ClientOrderID
	if clientOrderID == "" {
		clientOrderID = fmt.Sprintf("SIM-%s-%d", pos.Symbol, pos.OpenTime.UnixNano())
	}

	slToLog := pos.InitialSLPrice
	if slToLog.IsZero() {
		slToLog = pos.CurrentSLPrice
	}

	rec := TradeClosedRecord{
		ClientOrderID: clientOrderID,
		Symbol:        pos.Symbol,
		Side:          string(pos.Side),
		StrategyID:    normalizeBrokerStrategyID(pos.StrategyID),
		Qty:           pos.Qty,
		EntryPrice:    pos.EntryPrice,
		ExitPrice:     exitPrice,
		SLPrice:       slToLog,
		TPPrice:       pos.TPPrice,
		NetPnL:        netPnL,
		MAE:           pos.MaxMAE,
		MFE:           pos.MaxMFE,
		ExitReason:    reason,
		OpenedAt:      pos.OpenTime,
		ClosedAt:      closedAt,
		SignalAuditID: pos.SignalAuditID,
	}

	d.emitExitSlippageLocked(pos, exitPrice, reason, clientOrderID, closedAt)
	if ord, hasPend := d.PendingOrders[pos.Symbol]; hasPend && ord != nil {
		d.emitPendingOrderTerminalLocked(ord, "CANCELED", "POSITION_CLOSED", closedAt)
		delete(d.PendingOrders, pos.Symbol)
	}

	delete(d.OpenPositions, pos.Symbol)
	delete(d.appliedFundingEpochs, pos.Symbol)
	_ = d.isPeakDrawdownBreachedLocked()
	_ = d.isDailyDrawdownBreachedLocked()

	if d.OnTradeCloseAtomicFn != nil {
		recCopy := rec
		d.enqueuePositionEvent(PositionEvent{
			Type:                  PositionEventAtomicClose,
			ClientOrderIDOrSymbol: clientOrderID,
			ClosedTrade:           &recCopy,
		})
	} else {
		d.enqueuePositionEvent(PositionEvent{
			Type:                  PositionEventDelete,
			ClientOrderIDOrSymbol: clientOrderID,
		})
		if d.OnTradeClosedFn != nil {
			cb := d.OnTradeClosedFn
			d.goAsync(func() { cb(rec) })
		}
	}
	return rec
}

func (d *DryRunBroker) calculateEffectiveEquityLocked() decimal.Decimal {
	unrealized := decimal.Zero
	for _, pos := range d.OpenPositions {
		if pos.LastMarkPrice.GreaterThan(decimal.Zero) {
			if pos.Side == model.SideLong {
				unrealized = unrealized.Add(pos.LastMarkPrice.Sub(pos.EntryPrice).Mul(pos.Qty))
			} else {
				unrealized = unrealized.Add(pos.EntryPrice.Sub(pos.LastMarkPrice).Mul(pos.Qty))
			}
		}
	}
	return d.RealizedEquityUSDT.Add(unrealized)
}

func (d *DryRunBroker) GetEffectiveTotalEquityUSDT() decimal.Decimal {
	d.Mu.Lock()
	defer d.Mu.Unlock()
	return d.calculateEffectiveEquityLocked()
}

// isSLAtOrBeyondBreakEven reports whether slPrice has reached or crossed entryPrice in favor of the position.
func isSLAtOrBeyondBreakEven(side model.Side, entryPrice, slPrice decimal.Decimal) bool {
	if entryPrice.LessThanOrEqual(decimal.Zero) || slPrice.LessThanOrEqual(decimal.Zero) {
		return false
	}
	if side == model.SideLong {
		return slPrice.GreaterThanOrEqual(entryPrice)
	}
	return slPrice.LessThanOrEqual(entryPrice)
}

func computeTrailActivatePrice(side model.Side, entryPrice, atrAtEntry decimal.Decimal, protCfg protection.ProtectionConfig) float64 {
	if !protCfg.TrailingEnabled || protCfg.ChandelierTrailing || protCfg.TrailingActivateATR <= 0 ||
		entryPrice.LessThanOrEqual(decimal.Zero) || atrAtEntry.LessThanOrEqual(decimal.Zero) {
		return 0
	}
	dist := atrAtEntry.Mul(decimal.NewFromFloat(protCfg.TrailingActivateATR))
	var target decimal.Decimal
	if side == model.SideLong {
		target = entryPrice.Add(dist)
	} else {
		target = entryPrice.Sub(dist)
	}
	if target.LessThanOrEqual(decimal.Zero) {
		return 0
	}
	v, _ := target.Float64()
	return v
}

// GetRealizedEquityUSDT mengembalikan realized equity saat ini di memory
func (d *DryRunBroker) GetRealizedEquityUSDT() decimal.Decimal {
	d.Mu.Lock()
	defer d.Mu.Unlock()
	return d.RealizedEquityUSDT
}

// GetPureRealizedEquityClosedTradesUSDT mengembalikan realized equity murni dari seluruh trade yang telah ditutup
// (RealizedEquityUSDT ditambah kembali entry fee dan funding posisi terbuka) agar tidak terjadi
// double-deduction saat state dipulihkan setelah restart.
func (d *DryRunBroker) GetPureRealizedEquityClosedTradesUSDT() decimal.Decimal {
	d.Mu.Lock()
	defer d.Mu.Unlock()
	pure := d.RealizedEquityUSDT
	for _, pos := range d.OpenPositions {
		entryFeeRem := pos.EntryFee
		if !pos.InitialQty.IsZero() && pos.InitialQty.GreaterThan(pos.Qty) {
			entryFeeRem = pos.EntryFee.Mul(pos.Qty).Div(pos.InitialQty)
		}
		pure = pure.Add(entryFeeRem).Add(pos.FundingPaid)
	}
	return pure
}

func (d *DryRunBroker) GetAvailableBalanceUSDT() decimal.Decimal {
	d.Mu.Lock()
	defer d.Mu.Unlock()

	usedMargin := decimal.Zero
	lev := decimal.NewFromFloat(d.Cfg.AccountLeverage)

	for _, pos := range d.OpenPositions {
		notional := pos.EntryPrice.Mul(pos.Qty)
		usedMargin = usedMargin.Add(notional.Div(lev))
	}
	for _, ord := range d.PendingOrders {
		remQty := ord.Intent.Qty.Sub(ord.FilledQty)
		if remQty.GreaterThan(decimal.Zero) {
			notional := ord.Intent.LimitPrice.Mul(remQty)
			usedMargin = usedMargin.Add(notional.Div(lev))
		}
	}

	effEquity := d.calculateEffectiveEquityLocked()
	avail := effEquity.Sub(usedMargin)
	if avail.LessThan(decimal.Zero) {
		return decimal.Zero
	}
	return avail
}

func (d *DryRunBroker) GetDailyTotalDrawdownPct() float64 {
	d.Mu.Lock()
	defer d.Mu.Unlock()

	if d.SessionStartEquity.LessThanOrEqual(decimal.Zero) {
		return 0.0
	}
	effEquity := d.calculateEffectiveEquityLocked()
	ddDec := effEquity.Sub(d.SessionStartEquity).Div(d.SessionStartEquity)
	ddFloat, _ := ddDec.Float64()
	return ddFloat
}

// SetPeakEffectiveEquityUSDT raises the dry-run high-water mark equity if peak is higher than current peak.
func (d *DryRunBroker) SetPeakEffectiveEquityUSDT(peak decimal.Decimal) {
	if peak.LessThanOrEqual(decimal.Zero) {
		return
	}
	d.Mu.Lock()
	defer d.Mu.Unlock()
	if peak.GreaterThan(d.PeakEffectiveEquityUSDT) {
		d.PeakEffectiveEquityUSDT = peak
	}
}

// GetDrawdownFromPeakPct returns non-negative drawdown fraction from running HWM equity.
func (d *DryRunBroker) GetDrawdownFromPeakPct() float64 {
	d.Mu.Lock()
	defer d.Mu.Unlock()
	_, peakChanged, trippedChanged := d.evaluatePeakStateLocked()
	d.notifyPeakStateChangedLocked(peakChanged, trippedChanged)
	_, dd := protection.UpdatePeakAndDrawdownPct(d.PeakEffectiveEquityUSDT, d.calculateEffectiveEquityLocked())
	return dd
}

// LatchRiskStateRecoveryFailure latches a monotonic fail-closed entry halt when startup drawdown/peak DB recovery fails.
func (d *DryRunBroker) LatchRiskStateRecoveryFailure(reason string) {
	if d == nil {
		return
	}
	trimmed := strings.TrimSpace(reason)
	d.Mu.Lock()
	defer d.Mu.Unlock()
	d.RiskStateRecoveryFailed = true
	if trimmed != "" {
		if d.RiskStateRecoveryReason == "" {
			d.RiskStateRecoveryReason = trimmed
		} else if !strings.Contains(d.RiskStateRecoveryReason, trimmed) {
			d.RiskStateRecoveryReason += "; " + trimmed
		}
	}
}

// IsRiskStateRecoveryFailed reports whether startup risk-state recovery failed and entries are halted fail-closed.
func (d *DryRunBroker) IsRiskStateRecoveryFailed() bool {
	if d == nil {
		return false
	}
	d.Mu.Lock()
	defer d.Mu.Unlock()
	return d.RiskStateRecoveryFailed
}

func (d *DryRunBroker) IsCircuitBreakerTripped() bool {
	d.Mu.Lock()
	defer d.Mu.Unlock()
	daily := d.isDailyDrawdownBreachedLocked()
	weekly := d.isWeeklyDrawdownBreachedLocked()
	peak := d.isPeakDrawdownBreachedLocked()
	return d.RiskStateRecoveryFailed || daily || weekly || peak
}

// GetWeeklyTotalDrawdownPct returns current equity return fraction vs Monday 00:00 UTC baseline.
func (d *DryRunBroker) GetWeeklyTotalDrawdownPct() float64 {
	d.Mu.Lock()
	defer d.Mu.Unlock()
	if d.WeekStartEquityUSDT.LessThanOrEqual(decimal.Zero) {
		return 0.0
	}
	_, ddFrac := protection.EvaluateWeeklyDrawdownBreach(false, d.WeekStartEquityUSDT, d.calculateEffectiveEquityLocked(), -1.0)
	return ddFrac
}

// GetActiveSideSlotCount counts unique active symbols (open positions + non-overlapping pending orders) on `side`.
func (d *DryRunBroker) GetActiveSideSlotCount(side model.Side) int {
	d.Mu.Lock()
	defer d.Mu.Unlock()
	activeSymbols := make(map[string]struct{})
	for sym, pos := range d.OpenPositions {
		if pos != nil && pos.Side == side {
			activeSymbols[sym] = struct{}{}
		}
	}
	for sym, ord := range d.PendingOrders {
		if _, hasOpen := d.OpenPositions[sym]; hasOpen {
			continue
		}
		if ord != nil && ord.Intent.Side == side {
			activeSymbols[sym] = struct{}{}
		}
	}
	return len(activeSymbols)
}

func (d *DryRunBroker) GetActiveSlotCount() int {
	d.Mu.Lock()
	defer d.Mu.Unlock()

	activeSymbols := make(map[string]struct{})
	for sym := range d.OpenPositions {
		activeSymbols[sym] = struct{}{}
	}
	for sym := range d.PendingOrders {
		activeSymbols[sym] = struct{}{}
	}
	return len(activeSymbols)
}

func (d *DryRunBroker) HasActiveOrderOrPosition(symbol string) bool {
	d.Mu.Lock()
	defer d.Mu.Unlock()
	_, hasOrd := d.PendingOrders[symbol]
	_, hasPos := d.OpenPositions[symbol]
	return hasOrd || hasPos
}

func (d *DryRunBroker) GetMonitoredSymbols() []string {
	d.Mu.Lock()
	defer d.Mu.Unlock()
	syms := make([]string, 0, len(d.OpenPositions)+len(d.PendingOrders))
	for sym := range d.OpenPositions {
		syms = append(syms, sym)
	}
	for sym := range d.PendingOrders {
		if !slices.Contains(syms, sym) {
			syms = append(syms, sym)
		}
	}
	return syms
}

func (d *DryRunBroker) CheckTimeouts(now time.Time) {
	var closedRecs []TradeClosedRecord
	d.Mu.Lock()
	defer func() {
		d.Mu.Unlock()
		if len(closedRecs) > 0 {
			for _, rec := range closedRecs {
				if d.OnStrategyCooldownRecordedFn != nil {
					d.OnStrategyCooldownRecordedFn(rec.Symbol, rec.StrategyID, rec.ClosedAt, rec.ExitReason)
				}
				if d.OnCooldownRecordedFn != nil {
					d.OnCooldownRecordedFn(rec.Symbol, rec.ClosedAt, rec.ExitReason)
				}
			}
		}
	}()

	daily := d.isDailyDrawdownBreachedLocked()
	weekly := d.isWeeklyDrawdownBreachedLocked()
	peak := d.isPeakDrawdownBreachedLocked()
	if (daily || weekly || peak) && len(d.PendingOrders) > 0 {
		reason := "CIRCUIT_BREAKER_BREACHED"
		if peak || d.PeakBreakerTripped {
			reason = "PEAK_DRAWDOWN_KILL_SWITCH"
		}
		d.cancelAllPendingOrdersLocked(reason)
	}

	for sym, ord := range d.PendingOrders {
		limitTimeout := resolveOrderLimitTimeout(ord.Intent.LimitTTL, d.Cfg.LimitOrderTimeout)
		if limitTimeout > 0 && now.Sub(ord.Intent.CreatedAt) > limitTimeout {
			slog.Warn("dryrun: pending limit order timed out via CheckTimeouts",
				"symbol", sym, "clientOrderID", ord.Intent.ClientOrderID,
				"limitPrice", ord.Intent.LimitPrice, "timeout", limitTimeout)
			termStatus := "EXPIRED"
			termReason := "TIMEOUT"
			if ord.FilledQty.GreaterThan(decimal.Zero) {
				termStatus = "FILLED"
				termReason = "PARTIAL_TIMEOUT"
				if pos, exists := d.OpenPositions[sym]; exists {
					pos.InitialQty = ord.FilledQty
					d.enqueuePositionEvent(PositionEvent{
						Type: PositionEventSave,
						Pos:  *pos,
					})
				}
			}
			d.emitPendingOrderTerminalLocked(ord, termStatus, termReason, now)
			delete(d.PendingOrders, sym)
		}
	}

	if d.Cfg.MaxHoldingDuration > 0 || d.Cfg.StaleLossExitDuration > 0 || len(d.Cfg.StrategyExitProfiles) > 0 {
		for sym, pos := range d.OpenPositions {
			markFresh := d.Cfg.MaxMarkStaleness <= 0 || pos.MarkUpdatedAt.IsZero() || now.Sub(pos.MarkUpdatedAt) <= d.Cfg.MaxMarkStaleness
			if !markFresh {
				continue
			}
			reason := ""
			maxHoldDur := protection.ResolveMaxHoldingDuration(d.Cfg.MaxHoldingDuration, d.Cfg.StrategyExitProfiles, pos.StrategyID)
			staleDur := protection.ResolveStaleLossExitDuration(d.Cfg.StaleLossExitDuration, d.Cfg.StrategyExitProfiles, pos.StrategyID)
			if protection.ShouldTriggerMaxHoldingExit(pos.OpenTime, now, maxHoldDur) {
				reason = "TIME_STOP_MAX_HOLDING"
			} else if staleDur > 0 {
				if protection.ShouldTriggerStaleLossExit(pos.Side, pos.EntryPrice, pos.LastMarkPrice, pos.OpenTime, now, staleDur) {
					reason = "TIME_STOP_STALE_LOSS"
				}
			}
			if reason != "" && pos.LastMarkPrice.GreaterThan(decimal.Zero) {
				exitPrice := d.applyMarketExitSlippage(pos.Side, pos.LastMarkPrice)
				closedRecs = append(closedRecs, d.closePositionAtLocked(pos, exitPrice, d.Cfg.TakerFeeRate, reason, now))
				delete(d.PendingOrders, sym)
			}
		}
	}

	// Sinkronisasi periodik MAE, MFE, dan Mark Price terkini ke SQLite setiap 5 detik
	if len(d.OpenPositions) > 0 {
		if d.lastPeriodicSync.IsZero() {
			d.lastPeriodicSync = now
		} else if now.Sub(d.lastPeriodicSync) >= 5*time.Second {
			d.lastPeriodicSync = now
			for _, pos := range d.OpenPositions {
				d.enqueuePositionEvent(PositionEvent{
					Type: PositionEventSave,
					Pos:  *pos,
				})
			}
		}
	}
}

func (d *DryRunBroker) GetActivePositions() []ActivePositionDTO {
	d.Mu.Lock()
	defer d.Mu.Unlock()

	now := time.Now().UTC()
	result := make([]ActivePositionDTO, 0, len(d.OpenPositions))
	for _, pos := range d.OpenPositions {
		entryF, _ := pos.EntryPrice.Float64()
		markF, _ := pos.LastMarkPrice.Float64()
		slF, _ := pos.CurrentSLPrice.Float64()
		tpF, _ := pos.TPPrice.Float64()

		var pnlF float64
		var roeF float64
		if pos.LastMarkPrice.GreaterThan(decimal.Zero) && pos.EntryPrice.GreaterThan(decimal.Zero) {
			if pos.Side == model.SideLong {
				pnlDec := pos.LastMarkPrice.Sub(pos.EntryPrice).Mul(pos.Qty)
				pnlF, _ = pnlDec.Float64()
				roeF = ((markF - entryF) / entryF) * d.Cfg.AccountLeverage * 100.0
			} else {
				pnlDec := pos.EntryPrice.Sub(pos.LastMarkPrice).Mul(pos.Qty)
				pnlF, _ = pnlDec.Float64()
				roeF = ((entryF - markF) / entryF) * d.Cfg.AccountLeverage * 100.0
			}
		}

		peakF, _ := pos.PeakPrice.Float64()
		protCfg := d.toProtectionConfigFor(pos.StrategyID)
		trailActF := computeTrailActivatePrice(pos.Side, pos.EntryPrice, pos.ATRAtEntry, protCfg)

		result = append(result, ActivePositionDTO{
			Symbol:             pos.Symbol,
			Side:               string(pos.Side),
			StrategyID:         normalizeBrokerStrategyID(pos.StrategyID),
			Qty:                pos.Qty.String(),
			EntryPrice:         entryF,
			MarkPrice:          markF,
			SLPrice:            slF,
			TPPrice:            tpF,
			UnrealizedPnL:      pnlF,
			UnrealizedROEPct:   roeF,
			OpenTimeUTC:        pos.OpenTime.Format(time.RFC3339),
			DurationSec:        int64(now.Sub(pos.OpenTime).Seconds()),
			IsBreakEven:        pos.IsBreakEvenMoved && (pos.ProtectionTier == 1 || pos.ProtectionTier == 2 || isSLAtOrBeyondBreakEven(pos.Side, pos.EntryPrice, pos.CurrentSLPrice)),
			ProtectionTier:     pos.ProtectionTier,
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
func (d *DryRunBroker) GetActiveSlotCountByFilter(match func(strategyID string) bool) int {
	if match == nil {
		return d.GetActiveSlotCount()
	}
	d.Mu.Lock()
	defer d.Mu.Unlock()
	activeSymbols := make(map[string]struct{})
	for sym, pos := range d.OpenPositions {
		if pos != nil && match(normalizeBrokerStrategyID(pos.StrategyID)) {
			activeSymbols[sym] = struct{}{}
		}
	}
	for sym, ord := range d.PendingOrders {
		if _, hasOpen := d.OpenPositions[sym]; hasOpen {
			continue
		}
		if ord != nil && match(normalizeBrokerStrategyID(ord.Intent.StrategyID)) {
			activeSymbols[sym] = struct{}{}
		}
	}
	return len(activeSymbols)
}

func (d *DryRunBroker) toProtectionConfigFor(strategyID string) protection.ProtectionConfig {
	return protection.ResolveProtectionConfig(d.toProtectionConfig(), d.Cfg.StrategyExitProfiles, normalizeBrokerStrategyID(strategyID))
}

func (d *DryRunBroker) toProtectionConfig() protection.ProtectionConfig {
	t1Long := d.Cfg.Tier1BETriggerLongATR
	if t1Long <= 0 {
		t1Long = d.Cfg.BreakEvenTriggerATR
	}
	t1Short := d.Cfg.Tier1BETriggerShortATR
	if t1Short <= 0 {
		t1Short = d.Cfg.BreakEvenTriggerATR
	}
	return protection.ProtectionConfig{
		Tier1BEEnabled:           d.Cfg.Tier1BEEnabled,
		Tier1BETriggerLongATR:    t1Long,
		Tier1BETriggerShortATR:   t1Short,
		Tier2ProfitLockEnabled:   d.Cfg.Tier2ProfitLockEnabled,
		Tier2ProfitLockATR:       d.Cfg.Tier2ProfitLockATR,
		Tier2ProfitLockOffsetATR: d.Cfg.Tier2ProfitLockOffsetATR,
		TrailingEnabled:          d.Cfg.TrailingEnabled,
		ChandelierTrailing:       d.Cfg.ChandelierTrailing,
		TrailingActivateATR:      d.Cfg.TrailingActivateATR,
		TrailingDistanceATR:      d.Cfg.TrailingDistanceATR,
		PartialTPEnabled:         d.Cfg.PartialTPEnabled,
		MinBreakEvenOffsetPct:    d.Cfg.MinBreakEvenOffsetPct,
		RunnerBECushionATR:       d.Cfg.RunnerBECushionATR,
		TakerFeeRate:             decimal.NewFromFloat(d.Cfg.TakerFeeRate),
		SlippageRate:             decimal.NewFromFloat(d.Cfg.SlippageRate),
	}
}

func resolveOrderLimitTimeout(intentTTL, cfgTimeout time.Duration) time.Duration {
	if intentTTL > 0 {
		return intentTTL
	}
	return cfgTimeout
}

func (pos *VirtualOpenPosition) toSnapshot(tickSize decimal.Decimal) protection.PositionSnapshot {
	return protection.PositionSnapshot{
		Symbol:         pos.Symbol,
		Side:           pos.Side,
		EntryPrice:     pos.EntryPrice,
		CurrentSLPrice: pos.CurrentSLPrice,
		InitialSLPrice: pos.InitialSLPrice,
		PeakPrice:      pos.PeakPrice,
		ATRAtEntry:     pos.ATRAtEntry,
		ProtectionTier: protection.ProtectionTier(pos.ProtectionTier),
		IsTP1Hit:       pos.IsTP1Hit,
		TickSize:       tickSize,
	}
}

// AttachSignalAuditID melampirkan signal_audit ID ke pending order atau posisi aktif setelah penulisan SQLite selesai paralel.
func (d *DryRunBroker) AttachSignalAuditID(symbol, clientOrderID string, signalAuditID int64) {
	if signalAuditID <= 0 {
		return
	}
	d.Mu.Lock()
	defer d.Mu.Unlock()

	if po, exists := d.PendingOrders[symbol]; exists && po != nil && po.Intent.SignalAuditID == 0 && matchesEntryClientID(po.Intent.ClientOrderID, clientOrderID) {
		po.Intent.SignalAuditID = signalAuditID
	}
	if pos, exists := d.OpenPositions[symbol]; exists && pos != nil && pos.SignalAuditID == 0 && matchesEntryClientID(pos.ClientOrderID, clientOrderID) {
		pos.SignalAuditID = signalAuditID
		d.enqueuePositionEvent(PositionEvent{
			Type: PositionEventSave,
			Pos:  *pos,
		})
	}
}

func quantizeAndCheckMonotonicSL(side model.Side, currentSL, candSL, currentPrice, markPrice, tickSize decimal.Decimal) (decimal.Decimal, bool) {
	if candSL.LessThanOrEqual(decimal.Zero) {
		return decimal.Zero, false
	}
	qSL := candSL
	if tickSize.GreaterThan(decimal.Zero) {
		q, err := model.QuantizePrice(candSL, tickSize, side == model.SideShort)
		if err != nil || !q.GreaterThan(decimal.Zero) {
			return decimal.Zero, false
		}
		qSL = q
	}
	if side == model.SideLong {
		if !qSL.GreaterThan(currentSL) {
			return decimal.Zero, false
		}
		if currentPrice.GreaterThan(decimal.Zero) && !qSL.LessThan(currentPrice) {
			return decimal.Zero, false
		}
		if markPrice.GreaterThan(decimal.Zero) && !qSL.LessThan(markPrice) {
			return decimal.Zero, false
		}
	} else {
		if !currentSL.IsZero() && !qSL.LessThan(currentSL) {
			return decimal.Zero, false
		}
		if currentPrice.GreaterThan(decimal.Zero) && !qSL.GreaterThan(currentPrice) {
			return decimal.Zero, false
		}
		if markPrice.GreaterThan(decimal.Zero) && !qSL.GreaterThan(markPrice) {
			return decimal.Zero, false
		}
	}
	return qSL, true
}

// ClosePositionByStrategy closes an open dry-run position matching strategyID at mark/fallback price with exit slippage.
func (d *DryRunBroker) ClosePositionByStrategy(symbol, strategyID, reason string, fallbackPrice decimal.Decimal, now time.Time) bool {
	if d == nil || symbol == "" || strings.TrimSpace(strategyID) == "" || strings.TrimSpace(reason) == "" {
		return false
	}
	d.Mu.Lock()
	pos, ok := d.OpenPositions[symbol]
	if !ok || pos == nil || !strings.EqualFold(normalizeBrokerStrategyID(pos.StrategyID), strings.TrimSpace(strategyID)) {
		d.Mu.Unlock()
		return false
	}
	refPrice := fallbackPrice
	if refPrice.LessThanOrEqual(decimal.Zero) {
		refPrice = pos.LastMarkPrice
	}
	if refPrice.LessThanOrEqual(decimal.Zero) {
		d.Mu.Unlock()
		return false
	}
	if now.IsZero() {
		now = time.Now().UTC()
	}
	exitPrice := d.applyMarketExitSlippage(pos.Side, refPrice)
	rec := d.closePositionAtLocked(pos, exitPrice, d.Cfg.TakerFeeRate, reason, now)
	delete(d.PendingOrders, symbol)
	d.Mu.Unlock()

	if d.OnStrategyCooldownRecordedFn != nil {
		d.OnStrategyCooldownRecordedFn(rec.Symbol, rec.StrategyID, rec.ClosedAt, rec.ExitReason)
	}
	if d.OnCooldownRecordedFn != nil {
		d.OnCooldownRecordedFn(rec.Symbol, rec.ClosedAt, rec.ExitReason)
	}
	return true
}

// UpdateStrategyTrailingSL monotonically tightens an open dry-run position's stop loss when owned by strategyID.
func (d *DryRunBroker) UpdateStrategyTrailingSL(symbol, strategyID string, candSL, currentPrice decimal.Decimal) bool {
	if d == nil || symbol == "" || strings.TrimSpace(strategyID) == "" || candSL.LessThanOrEqual(decimal.Zero) {
		return false
	}
	d.Mu.Lock()
	defer d.Mu.Unlock()
	pos, ok := d.OpenPositions[symbol]
	if !ok || pos == nil || !strings.EqualFold(normalizeBrokerStrategyID(pos.StrategyID), strings.TrimSpace(strategyID)) {
		return false
	}
	var tickSize decimal.Decimal
	if d.GetExchangeFilterFn != nil {
		if ef, okF := d.GetExchangeFilterFn(symbol); okF {
			tickSize = ef.TickSize
		}
	}
	qSL, okCheck := quantizeAndCheckMonotonicSL(pos.Side, pos.CurrentSLPrice, candSL, currentPrice, pos.LastMarkPrice, tickSize)
	if !okCheck {
		return false
	}
	pos.CurrentSLPrice = qSL
	if isSLAtOrBeyondBreakEven(pos.Side, pos.EntryPrice, qSL) {
		pos.ProtectionTier = 3
		pos.IsBreakEvenMoved = true
	}
	d.enqueuePositionEvent(PositionEvent{
		Type: PositionEventSave,
		Pos:  *pos,
	})
	return true
}
