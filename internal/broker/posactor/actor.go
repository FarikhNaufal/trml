package posactor

import (
	"context"
	"fmt"
	"log/slog"
	"math"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/shopspring/decimal"
	"trml/internal/broker/protection"
	"trml/internal/exchange"
	"trml/internal/model"
)

// Config configures the Position Owner Actor.
type Config struct {
	Mode                   string // "DRY_RUN", "LIVE", "LIVE_TESTNET"
	ConfigHash             string
	MaxSlots               int
	AccountLeverage        float64
	MaxDailyDrawdownPct    float64
	MaxWeeklyDrawdownPct   float64
	MaxPeakDrawdownPct     float64
	HardCaps               protection.HardRiskCaps
	MaxAccountStaleness    time.Duration
	LimitOrderTimeout      time.Duration
	MaxHoldingDuration     time.Duration
	StaleLossExitDuration  time.Duration
	MaxMarkStaleness       time.Duration
	MakerFeeRate           float64
	TakerFeeRate           float64
	SlippageRate           float64
	EntryOrderType         string
	MaxEntryRepegAttempts  int
	MaxEntryRepegDriftPct  float64
	TrailingEnabled        bool
	ChandelierTrailing     bool
	TrailingActivateATR    float64
	TrailingDistanceATR    float64
	MinBreakEvenOffsetPct  float64
	StrategyExitProfiles   map[string]protection.StrategyExitProfile
	OrphanPolicy           string // "PROTECT_ONLY", "CLOSE_IMMEDIATELY", "IGNORE"
	RequireBootReconcile   bool
	InitialEquity          decimal.Decimal
	NowFn                  func() time.Time
	GetExchangeFilterFn    func(symbol string) (model.ExchangeFilter, bool)
	GetBestQuoteFn         func(symbol string) (float64, float64, bool)
	GetFundingHoursFn      func(symbol string) float64
	OnTradeClosedFn        func(rec ClosedTradeEvent)
	OnCooldownRecordedFn   func(symbol, strategyID string, closedAt time.Time, exitReason string)
	OnPeakStateChangedFn   func(peakEquity decimal.Decimal, tripped bool)
	OnDailyOrderCountFn    func(epochDay int64, count int)
	OnProtectionIncidentFn func(symbol, reason string)
	// AsyncIO executes exchange RPCs asynchronously in production; tests may set SyncIO=true for deterministic execution.
	SyncIO bool
}

type actorMsg func(st *actorState)

type actorState struct {
	actor *Actor

	symbols map[string]*SymbolState

	sessionEpochDay    int64
	sessionStartEquity decimal.Decimal
	weekStartEpochDay  int64
	weekStartEquity    decimal.Decimal
	walletBalance      decimal.Decimal
	unrealizedPnL      decimal.Decimal
	availableBalance   decimal.Decimal
	peakEquity         decimal.Decimal
	lastAccountUpdate  time.Time

	dailyTripped   bool
	weeklyTripped  bool
	peakTripped    bool
	recoveryFailed bool
	recoveryReason string
	bootReconciled bool
	shuttingDown   bool

	dailyOrdersEpochDay   int64
	dailyOrdersCount      int
	accountRefreshSeq     uint64
	lastAppliedRefreshSeq uint64
	lastWSAccountTime     time.Time
	lastWSOrderTime       time.Time
	wsAccountSeq          uint64
	symbolMutationSeq     uint64

	nextStopPlanSeq uint64
}

func (st *actorState) markSymbolMutated(s *SymbolState) {
	if s != nil {
		s.StateVersion++
	}
	st.symbolMutationSeq++
}

// Actor is the single-goroutine Position Owner Actor implementing Stage 5 FSM rules.
type Actor struct {
	cfg     Config
	adapter ExchangeAdapter
	store   StateStore

	inbox     chan actorMsg
	doneCh    chan struct{}
	closeOnce sync.Once
	loopWg    sync.WaitGroup

	ioMu     sync.Mutex
	ioCond   *sync.Cond
	ioActive int
	ioClosed bool

	dbMu     sync.Mutex
	dbClosed bool
	dbCh     chan func()
	dbWg     sync.WaitGroup
}

// NewActor creates and starts a Position Owner Actor owning all mutable state on one goroutine.
func NewActor(cfg Config, adapter ExchangeAdapter, store StateStore) *Actor {
	cfg.HardCaps = protection.NormalizeHardRiskCaps(cfg.HardCaps)
	cfg.MaxPeakDrawdownPct = protection.NormalizePeakDrawdownLimit(cfg.MaxPeakDrawdownPct)
	if cfg.MaxSlots <= 0 {
		cfg.MaxSlots = 6
	}
	if cfg.AccountLeverage <= 0 {
		cfg.AccountLeverage = 5.0
	}
	if cfg.MaxAccountStaleness <= 0 {
		cfg.MaxAccountStaleness = 90 * time.Second
	}
	if cfg.NowFn == nil {
		cfg.NowFn = func() time.Time { return time.Now().UTC() }
	}
	if cfg.Mode == "" {
		if adapter != nil && adapter.IsSimulated() {
			cfg.Mode = "DRY_RUN"
		} else {
			cfg.Mode = "LIVE"
		}
	}
	cfg.OrphanPolicy = normalizeOrphanPolicy(cfg.OrphanPolicy)

	now := cfg.NowFn().UTC()
	initEq := cfg.InitialEquity
	if initEq.IsNegative() {
		initEq = decimal.Zero
	}
	st := &actorState{
		symbols:             make(map[string]*SymbolState),
		sessionEpochDay:     now.Unix() / 86400,
		sessionStartEquity:  initEq,
		weekStartEpochDay:   protection.UTCWeekStartEpochDay(now),
		weekStartEquity:     initEq,
		walletBalance:       initEq,
		availableBalance:    initEq,
		peakEquity:          initEq,
		dailyOrdersEpochDay: now.Unix() / 86400,
		bootReconciled:      !cfg.RequireBootReconcile,
	}
	if adapter != nil && adapter.IsSimulated() && initEq.GreaterThan(decimal.Zero) {
		st.lastAccountUpdate = now
	}

	a := &Actor{
		cfg:     cfg,
		adapter: adapter,
		store:   store,
		inbox:   make(chan actorMsg, 2048),
		doneCh:  make(chan struct{}),
		dbCh:    make(chan func(), 4096),
	}
	a.ioCond = sync.NewCond(&a.ioMu)
	st.actor = a

	a.dbWg.Add(1)
	go func() {
		defer a.dbWg.Done()
		for fn := range a.dbCh {
			if fn != nil {
				fn()
			}
		}
	}()

	a.loopWg.Add(1)
	go func() {
		defer a.loopWg.Done()
		a.runLoop(st)
	}()
	return a
}

func (a *Actor) runLoop(st *actorState) {
	for {
		select {
		case <-a.doneCh:
			return
		case msg := <-a.inbox:
			if msg != nil {
				msg(st)
			}
		}
	}
}

// Close stops the actor loop and waits for in-flight I/O and FIFO DB workers to terminate cleanly.
func (a *Actor) Close() {
	if a == nil {
		return
	}
	a.closeOnce.Do(func() {
		a.ioMu.Lock()
		a.ioClosed = true
		a.ioCond.Broadcast()
		a.ioMu.Unlock()
		close(a.doneCh)
	})
	a.loopWg.Wait()
	a.waitIO()
	a.dbMu.Lock()
	if !a.dbClosed {
		a.dbClosed = true
		close(a.dbCh)
	}
	a.dbMu.Unlock()
	a.dbWg.Wait()
}

func (a *Actor) enqueue(msg actorMsg) bool {
	if a == nil {
		return false
	}
	select {
	case <-a.doneCh:
		return false
	default:
	}
	select {
	case a.inbox <- msg:
		return true
	case <-a.doneCh:
		return false
	}
}

func (a *Actor) callSync(fn func(st *actorState)) bool {
	if a == nil {
		return false
	}
	done := make(chan struct{})
	wrapped := func(st *actorState) {
		defer close(done)
		fn(st)
	}
	if !a.enqueue(wrapped) {
		return false
	}
	select {
	case <-done:
		return true
	case <-a.doneCh:
		return false
	}
}

func (a *Actor) dispatchIO(fn func()) {
	if a == nil || fn == nil {
		return
	}
	a.ioMu.Lock()
	if a.ioClosed {
		a.ioMu.Unlock()
		return
	}
	a.ioActive++
	a.ioMu.Unlock()
	go func() {
		defer func() {
			a.ioMu.Lock()
			a.ioActive--
			if a.ioActive == 0 {
				a.ioCond.Broadcast()
			}
			a.ioMu.Unlock()
		}()
		fn()
	}()
}

func (a *Actor) waitIO() {
	if a == nil {
		return
	}
	a.ioMu.Lock()
	for a.ioActive > 0 {
		a.ioCond.Wait()
	}
	a.ioMu.Unlock()
}

// enqueueDB serializes all asynchronous StateStore mutations on a single FIFO writer goroutine,
// eliminating SavePosition vs DeletePosition reordering races.
func (a *Actor) enqueueDB(fn func()) {
	if a == nil || fn == nil {
		return
	}
	a.dbMu.Lock()
	if a.dbClosed {
		a.dbMu.Unlock()
		return
	}
	a.dbCh <- fn
	a.dbMu.Unlock()
}

func (a *Actor) flushDB() {
	if a == nil {
		return
	}
	done := make(chan struct{})
	a.dbMu.Lock()
	if a.dbClosed {
		a.dbMu.Unlock()
		return
	}
	a.dbCh <- func() { close(done) }
	a.dbMu.Unlock()
	<-done
}

// WaitIdle blocks until all currently queued actor messages, async I/O workers, and FIFO DB writes finish.
func (a *Actor) WaitIdle() {
	if a == nil {
		return
	}
	for i := 0; i < 4; i++ {
		a.waitIO()
		if !a.callSync(func(_ *actorState) {}) {
			break
		}
		a.flushDB()
	}
}

func (a *Actor) maybeWaitSync() {
	if a != nil && a.cfg.SyncIO {
		a.WaitIdle()
	}
}

func (a *Actor) now() time.Time {
	if a.cfg.NowFn != nil {
		return a.cfg.NowFn().UTC()
	}
	return time.Now().UTC()
}

func (st *actorState) sym(symbol string) *SymbolState {
	up := strings.ToUpper(strings.TrimSpace(symbol))
	s, ok := st.symbols[up]
	if !ok {
		s = newSymbolState(up)
		st.symbols[up] = s
	}
	return s
}

func (st *actorState) effectiveEquity() decimal.Decimal {
	return st.walletBalance.Add(st.unrealizedPnL)
}

func (st *actorState) recomputeUnrealizedPnL() {
	total := decimal.Zero
	for _, s := range st.symbols {
		if s.Position == nil || s.Position.Qty.LessThanOrEqual(decimal.Zero) {
			continue
		}
		if s.Position.LastMarkPrice.GreaterThan(decimal.Zero) && s.Position.EntryPrice.GreaterThan(decimal.Zero) {
			if s.Position.Side == model.SideLong {
				s.Position.UnrealizedPnL = s.Position.LastMarkPrice.Sub(s.Position.EntryPrice).Mul(s.Position.Qty)
			} else {
				s.Position.UnrealizedPnL = s.Position.EntryPrice.Sub(s.Position.LastMarkPrice).Mul(s.Position.Qty)
			}
		}
		total = total.Add(s.Position.UnrealizedPnL)
	}
	if st.bootReconciled || (st.actor.adapter != nil && st.actor.adapter.IsSimulated()) {
		st.unrealizedPnL = total
	}
}

func (st *actorState) pureRealizedEquity() decimal.Decimal {
	pure := st.walletBalance
	if st.actor.adapter != nil && st.actor.adapter.IsSimulated() {
		for _, s := range st.symbols {
			p := s.Position
			if p == nil || p.Qty.LessThanOrEqual(decimal.Zero) {
				continue
			}
			entryFeeRem := p.EntryFee
			if p.InitialQty.GreaterThan(p.Qty) && p.InitialQty.GreaterThan(decimal.Zero) {
				entryFeeRem = p.EntryFee.Mul(p.Qty).Div(p.InitialQty)
			}
			// Cashflow convention: FundingPaid < 0 means paid out of wallet, so subtracting adds it back.
			pure = pure.Add(entryFeeRem).Sub(p.FundingPaid)
		}
	}
	return pure
}

func (st *actorState) rollSessionIfNeeded(now time.Time) {
	day := now.UTC().Unix() / 86400
	week := protection.UTCWeekStartEpochDay(now)
	effEq := st.effectiveEquity()

	if st.sessionEpochDay != day {
		st.sessionEpochDay = day
		if effEq.GreaterThan(decimal.Zero) {
			st.sessionStartEquity = effEq
		}
		st.dailyTripped = false
	} else if st.sessionStartEquity.LessThanOrEqual(decimal.Zero) && effEq.GreaterThan(decimal.Zero) {
		st.sessionStartEquity = effEq
	}
	if st.dailyOrdersEpochDay != day {
		st.dailyOrdersEpochDay = day
		st.dailyOrdersCount = 0
	}
	if st.weekStartEpochDay != week {
		st.weekStartEpochDay = week
		if effEq.GreaterThan(decimal.Zero) {
			st.weekStartEquity = effEq
		}
		st.weeklyTripped = false
	} else if st.weekStartEquity.LessThanOrEqual(decimal.Zero) && effEq.GreaterThan(decimal.Zero) {
		st.weekStartEquity = effEq
	}
}

// evaluateAllBreakers evaluates daily, weekly, and peak drawdown breakers UNCONDITIONALLY
// so a tripped daily/weekly breaker can NEVER short-circuit peak HWM updates or -25% kill-switch latching.
func (st *actorState) evaluateAllBreakers(now time.Time) (dailyHit, weeklyHit, peakHit bool) {
	st.rollSessionIfNeeded(now)
	effEq := st.effectiveEquity()

	dailyHit = st.dailyTripped
	if breached, _ := protection.EvaluatePeriodDrawdownBreach(st.dailyTripped, st.sessionStartEquity, effEq, st.actor.cfg.MaxDailyDrawdownPct); breached {
		st.dailyTripped = true
		dailyHit = true
	}

	weeklyHit = st.weeklyTripped
	if breached, _ := protection.EvaluateWeeklyDrawdownBreach(st.weeklyTripped, st.weekStartEquity, effEq, st.actor.cfg.MaxWeeklyDrawdownPct); breached {
		st.weeklyTripped = true
		weeklyHit = true
	}

	peakChanged := false
	prevPeakTripped := st.peakTripped
	newPeak, ddFrac := protection.UpdatePeakAndDrawdownPct(st.peakEquity, effEq)
	if !newPeak.Equal(st.peakEquity) {
		st.peakEquity = newPeak
		peakChanged = true
	}
	peakHit = st.peakTripped
	if st.peakEquity.GreaterThan(decimal.Zero) && st.actor.cfg.MaxPeakDrawdownPct < 0 && -ddFrac <= st.actor.cfg.MaxPeakDrawdownPct {
		st.peakTripped = true
		peakHit = true
	}
	if peakChanged || st.peakTripped != prevPeakTripped {
		peakSnap := st.peakEquity
		tripSnap := st.peakTripped
		if st.actor.store != nil && !st.recoveryFailed {
			store := st.actor.store
			st.actor.enqueueDB(func() {
				_ = store.SavePeakState(context.Background(), peakSnap, tripSnap)
			})
		}
		if st.actor.cfg.OnPeakStateChangedFn != nil {
			cb := st.actor.cfg.OnPeakStateChangedFn
			st.actor.dispatchIO(func() { cb(peakSnap, tripSnap) })
		}
	}
	return dailyHit, weeklyHit, peakHit
}

func (st *actorState) checkEntryGate(now time.Time) error {
	if st.shuttingDown {
		return fmt.Errorf("actor shutting down")
	}
	if st.recoveryFailed {
		if st.recoveryReason != "" {
			return fmt.Errorf("risk state recovery failed (entries halted fail-closed): %s", st.recoveryReason)
		}
		return fmt.Errorf("risk state recovery failed (entries halted fail-closed)")
	}
	if !st.bootReconciled {
		return fmt.Errorf("boot reconciliation not complete (entries halted fail-closed)")
	}
	dailyHit, weeklyHit, peakHit := st.evaluateAllBreakers(now)
	if dailyHit {
		return fmt.Errorf("daily circuit breaker tripped")
	}
	if weeklyHit {
		return fmt.Errorf("weekly circuit breaker tripped")
	}
	if peakHit {
		return fmt.Errorf("peak drawdown kill-switch latched")
	}
	if st.actor.adapter != nil && !st.actor.adapter.IsSimulated() {
		if st.lastAccountUpdate.IsZero() || now.Sub(st.lastAccountUpdate) > st.actor.cfg.MaxAccountStaleness {
			return fmt.Errorf("account data is stale (> %v)", st.actor.cfg.MaxAccountStaleness)
		}
	}
	return nil
}

func (st *actorState) activeSlotCount() int {
	n := 0
	for _, s := range st.symbols {
		if s.isActiveOrPending() {
			n++
		}
	}
	return n
}

func (st *actorState) buildExposureSnapshot() protection.ExposureSnapshot {
	existing := make([]protection.PositionExposure, 0, len(st.symbols))
	for _, s := range st.symbols {
		if s.Position != nil && s.Position.Qty.GreaterThan(decimal.Zero) {
			existing = append(existing, protection.PositionExposure{
				Side:           s.Position.Side,
				Qty:            s.Position.Qty,
				EntryPrice:     s.Position.EntryPrice,
				SLPrice:        s.Position.CurrentSLPrice,
				IsOpen:         true,
				EntryOrderType: s.Position.EntryOrderType,
			})
		}
		if s.EntryOrder != nil && !s.EntryOrder.State.IsTerminal() {
			rem := s.EntryOrder.TargetQty.Sub(s.EntryOrder.FilledQty)
			if rem.GreaterThan(decimal.Zero) {
				existing = append(existing, protection.PositionExposure{
					Side:           s.EntryOrder.Side,
					Qty:            rem,
					EntryPrice:     s.EntryOrder.LimitPrice,
					SLPrice:        s.EntryOrder.SLPrice,
					IsOpen:         false,
					EntryOrderType: s.EntryOrder.EntryOrderType,
				})
			}
		}
	}
	heatEq := st.walletBalance
	if heatEq.LessThanOrEqual(decimal.Zero) {
		heatEq = st.effectiveEquity()
	}
	return protection.ExposureSnapshot{
		HeatEquityUSDT:       heatEq,
		NotionalEquityUSDT:   st.effectiveEquity(),
		MakerFeeRate:         decimal.NewFromFloat(st.actor.cfg.MakerFeeRate),
		TakerFeeRate:         decimal.NewFromFloat(st.actor.cfg.TakerFeeRate),
		SlippageRate:         decimal.NewFromFloat(st.actor.cfg.SlippageRate),
		Existing:             existing,
		DailyOrdersSubmitted: st.dailyOrdersCount,
	}
}

func (st *actorState) riskSnapshot() RiskStateSnapshot {
	return RiskStateSnapshot{
		EpochDay:             st.sessionEpochDay,
		SessionStartEquity:   st.sessionStartEquity,
		DailyBreakerTripped:  st.dailyTripped,
		WeekStartEpochDay:    st.weekStartEpochDay,
		WeekStartEquity:      st.weekStartEquity,
		WeeklyBreakerTripped: st.weeklyTripped,
		PeakEquity:           st.peakEquity,
		PeakBreakerTripped:   st.peakTripped,
		WalletBalance:        st.walletBalance,
		PureRealizedEquity:   st.pureRealizedEquity(),
		EffectiveEquity:      st.effectiveEquity(),
		AvailableBalance:     st.availableBalance,
		DailyOrdersEpochDay:  st.dailyOrdersEpochDay,
		DailyOrdersCount:     st.dailyOrdersCount,
		RecoveryFailed:       st.recoveryFailed,
		RecoveryReason:       st.recoveryReason,
		BootReconciled:       st.bootReconciled,
	}
}

func (st *actorState) persistPositionAsync(s *SymbolState) {
	if st.actor.store == nil || s == nil || s.Position == nil || s.Position.Qty.LessThanOrEqual(decimal.Zero) {
		return
	}
	p := s.Position
	var slID, tpID int64
	var slClientID string
	var protQty decimal.Decimal
	if s.StopPlan != nil {
		slID = s.StopPlan.AlgoID
		slClientID = s.StopPlan.ClientAlgoID
		protQty = s.StopPlan.ProtectedQty
	}
	var pendReason, pendStrat, pendCID string
	var pendSide model.Side
	if s.PendingExit != nil && s.PendingExit.Generation == s.Generation {
		pendReason = s.PendingExit.Reason
		pendStrat = s.PendingExit.StrategyID
		pendSide = s.PendingExit.Side
		pendCID = s.PendingExit.ClientOrderID
	}
	snap := PersistedPosition{
		Symbol:                   p.Symbol,
		ClientOrderID:            p.ClientOrderID,
		Side:                     p.Side,
		StrategyID:               p.StrategyID,
		EntryOrderType:           p.EntryOrderType,
		Qty:                      p.Qty,
		InitialQty:               p.InitialQty,
		ProtectedQty:             protQty,
		EntryPrice:               p.EntryPrice,
		EntryFee:                 p.EntryFee,
		SLOrderID:                slID,
		SLClientAlgoID:           slClientID,
		SLPrice:                  p.CurrentSLPrice,
		InitialSLPrice:           p.InitialSLPrice,
		TPOrderID:                tpID,
		TPPrice:                  p.TPPrice,
		ATRAtEntry:               p.ATRAtEntry,
		ProtectionTier:           p.ProtectionTier,
		SignalAuditID:            p.SignalAuditID,
		OpenTime:                 p.OpenTime,
		UpdatedAt:                st.actor.now(),
		LastMarkPrice:            p.LastMarkPrice,
		MarkUpdatedAt:            p.MarkUpdatedAt,
		MaxMAE:                   p.MaxMAE,
		MaxMFE:                   p.MaxMFE,
		PeakPrice:                p.PeakPrice,
		FundingPaid:              p.FundingPaid,
		LastFundingEpoch:         p.LastFundingEpoch,
		PendingExitReason:        pendReason,
		PendingExitStrategyID:    pendStrat,
		PendingExitSide:          pendSide,
		PendingExitClientOrderID: pendCID,
	}
	store := st.actor.store
	st.actor.enqueueDB(func() {
		if err := store.SavePosition(context.Background(), snap); err != nil {
			slog.Error("posactor: failed to persist position", "symbol", snap.Symbol, "err", err)
		}
	})
}

func (st *actorState) resetSymbolToIdle(s *SymbolState) {
	if s.State == PosStateClosing || s.State == PosStateProtected || s.State == PosStateOpenUnprotected {
		_ = s.transitionPosition(PosStateClosed)
	}
	if s.State == PosStateClosed || s.State == PosStateSubmitting {
		_ = s.transitionPosition(PosStateIdle)
	} else {
		s.State = PosStateIdle
	}
	s.EntryOrder = nil
	s.Position = nil
	s.StopPlan = nil
	s.PendingExit = nil
	s.Generation++
	st.markSymbolMutated(s)
}

// SubmitEntry validates breakers + single-door hard caps, applies GTX pre-repeg & -5022 retry,
// synchronously persists intent (Rule #1), and submits the entry order through ExchangeAdapter.
// dailyOrdersCount is incremented ONLY on accepted or uncertain (UNKNOWN) exchange outcomes.
func (a *Actor) SubmitEntry(intent model.OrderIntent) (bool, error) {
	now := intent.CreatedAt.UTC()
	if intent.CreatedAt.IsZero() {
		now = a.now()
		intent.CreatedAt = now
	}
	intent.Symbol = strings.ToUpper(strings.TrimSpace(intent.Symbol))
	intent.StrategyID = normalizeStrategyID(intent.StrategyID)
	intent.EntryOrderType = protection.NormalizeEntryOrderType(intent.EntryOrderType, a.cfg.EntryOrderType)
	origLimit := intent.LimitPrice

	// Pre-repeg crossing LIMIT orders when BBO and exchange filter are available.
	maxRepegAttempts := a.cfg.MaxEntryRepegAttempts
	maxRepegDriftPct := a.cfg.MaxEntryRepegDriftPct
	if maxRepegAttempts == 0 {
		maxRepegAttempts, maxRepegDriftPct = protection.ResolveEntryRepegSettings(0, maxRepegDriftPct)
	} else if maxRepegAttempts < 0 {
		maxRepegAttempts = 0
	} else if maxRepegDriftPct <= 0 {
		maxRepegDriftPct = protection.DefaultMaxEntryRepegDriftPct
	}
	attempt := 0
	if intent.EntryOrderType == "LIMIT" && a.cfg.GetBestQuoteFn != nil {
		if bid, ask, okQ := a.cfg.GetBestQuoteFn(intent.Symbol); okQ && bid > 0 && ask > 0 &&
			protection.WouldCrossMakerBook(intent.Side, intent.LimitPrice, bid, ask) {
			if maxRepegAttempts <= 0 {
				return false, fmt.Errorf("posactor: limit entry crossed spread before submit (bid=%v ask=%v limit=%s)", bid, ask, intent.LimitPrice)
			}
			if a.cfg.GetExchangeFilterFn != nil {
				if flt, okF := a.cfg.GetExchangeFilterFn(intent.Symbol); okF {
					repegged, okR, rReason := protection.RepegLimitEntryIntent(intent, origLimit, bid, ask, flt, maxRepegDriftPct)
					if !okR {
						return false, fmt.Errorf("gtx pre-repeg failed for %s: %s", intent.Symbol, rReason)
					}
					intent = repegged
					attempt = 1
				}
			}
		}
	}

	// Step 1: Validate & reserve slot + transition Idle -> Submitting / IntentSaved inside actor loop.
	var resErr error
	var gen uint64
	reserved := false
	ok := a.callSync(func(st *actorState) {
		if err := st.checkEntryGate(now); err != nil {
			resErr = err
			return
		}
		if intent.Symbol == "" || intent.Qty.LessThanOrEqual(decimal.Zero) || intent.LimitPrice.LessThanOrEqual(decimal.Zero) {
			resErr = fmt.Errorf("invalid entry intent for %s", intent.Symbol)
			return
		}
		s := st.sym(intent.Symbol)
		if s.IgnoredOrphan {
			resErr = fmt.Errorf("symbol %s is marked as ignored unmanaged orphan", intent.Symbol)
			return
		}
		if s.isOrderAlreadyClosed(intent.ClientOrderID, 0) {
			resErr = fmt.Errorf("order %s already closed", intent.ClientOrderID)
			return
		}
		if s.isActiveOrPending() || s.State != PosStateIdle {
			resErr = fmt.Errorf("symbol %s already active or pending (state=%s)", intent.Symbol, s.State)
			return
		}
		if st.activeSlotCount() >= a.cfg.MaxSlots {
			resErr = fmt.Errorf("max slots (%d) reached", a.cfg.MaxSlots)
			return
		}
		capDec := protection.EvaluateEntryHardCaps(intent, st.buildExposureSnapshot(), a.cfg.HardCaps)
		if !capDec.Allowed {
			resErr = &protection.EntryHardCapError{Code: capDec.ReasonCode, Detail: capDec.Detail}
			return
		}
		s.Generation++
		gen = s.Generation
		s.EntryOrder = &OrderRecord{
			ClientOrderID:  intent.ClientOrderID,
			Symbol:         intent.Symbol,
			Side:           intent.Side,
			StrategyID:     intent.StrategyID,
			EntryOrderType: intent.EntryOrderType,
			State:          OrderStateIntentSaved,
			Generation:     gen,
			TargetQty:      intent.Qty,
			LimitPrice:     intent.LimitPrice,
			RefPrice:       origLimit,
			SLPrice:        intent.SLPrice,
			InitialSLPrice: intent.SLPrice,
			TPPrice:        intent.TPPrice,
			ATRAtEntry:     intent.ATRAtEntry,
			LimitTTL:       intent.LimitTTL,
			SignalAuditID:  intent.SignalAuditID,
			CreatedAt:      now,
		}
		if err := s.transitionPosition(PosStateSubmitting); err != nil {
			s.EntryOrder = nil
			resErr = err
			return
		}
		st.markSymbolMutated(s)
		reserved = true
	})
	if !ok {
		return false, fmt.Errorf("actor closed")
	}
	if !reserved {
		return false, resErr
	}

	// Rule #1: Synchronously persist intent BEFORE calling exchange.
	if a.store != nil {
		if err := a.store.SaveEntryIntentSync(context.Background(), intent); err != nil {
			a.callSync(func(st *actorState) {
				s := st.sym(intent.Symbol)
				if s.Generation == gen && s.EntryOrder != nil && s.EntryOrder.ClientOrderID == intent.ClientOrderID {
					s.EntryOrder.State = OrderStateRejected
					st.resetSymbolToIdle(s)
				}
			})
			return false, fmt.Errorf("posactor: failed to persist entry intent before submit: %w", err)
		}
	}

	a.callSync(func(st *actorState) {
		s := st.sym(intent.Symbol)
		if s.Generation != gen || s.EntryOrder == nil {
			return
		}
		_ = s.transitionOrder(OrderStateSubmitted)
		st.markSymbolMutated(s)
	})

	if a.adapter == nil {
		return false, fmt.Errorf("posactor: exchange adapter not configured")
	}

	// Retry loop for definite Binance -5022 post-only rejections when BBO and filter allow repegging.
	maxTotalAttempts := 1
	if intent.EntryOrderType == "LIMIT" && maxRepegAttempts > 0 {
		maxTotalAttempts = maxRepegAttempts + 1
	}
	var placeRes PlaceEntryResult
	var placeErr error
	for {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		placeRes, placeErr = a.adapter.PlaceEntryOrder(ctx, intent)
		cancel()

		if placeErr != nil && !placeRes.Uncertain && intent.EntryOrderType == "LIMIT" &&
			exchange.IsGTXPostOnlyError(placeErr) && attempt+1 < maxTotalAttempts &&
			a.cfg.GetBestQuoteFn != nil && a.cfg.GetExchangeFilterFn != nil {
			bid, ask, okQ := a.cfg.GetBestQuoteFn(intent.Symbol)
			flt, okF := a.cfg.GetExchangeFilterFn(intent.Symbol)
			if okQ && okF {
				if repegged, okR, _ := protection.RepegLimitEntryAfterReject(intent, origLimit, bid, ask, flt, maxRepegDriftPct); okR {
					oldCID := intent.ClientOrderID
					repegged.ClientOrderID = model.FormatClientID("live_repeg", intent.Symbol, a.now())
					stillEligible := false
					a.callSync(func(st *actorState) {
						s := st.sym(intent.Symbol)
						stillEligible = s.Generation == gen && s.EntryOrder != nil && s.EntryOrder.ClientOrderID == oldCID && !s.EntryOrder.State.IsTerminal()
					})
					if !stillEligible {
						break
					}
					if a.store != nil {
						if sErr := a.store.SaveEntryIntentSync(context.Background(), repegged); sErr != nil {
							placeErr = fmt.Errorf("posactor: failed to persist repegged entry intent: %w", sErr)
							break
						}
					}
					canRetry := false
					a.callSync(func(st *actorState) {
						s := st.sym(intent.Symbol)
						if s.Generation != gen || s.EntryOrder == nil || s.EntryOrder.ClientOrderID != oldCID || s.EntryOrder.State.IsTerminal() {
							return
						}
						s.recordClosedOrder(oldCID, placeRes.ExchangeOrderID, a.now())
						s.EntryOrder.ClientOrderID = repegged.ClientOrderID
						s.EntryOrder.ExchangeOrderID = 0
						s.EntryOrder.LimitPrice = repegged.LimitPrice
						s.EntryOrder.RefPrice = repegged.LimitPrice
						s.EntryOrder.SLPrice = repegged.SLPrice
						s.EntryOrder.InitialSLPrice = repegged.SLPrice
						s.EntryOrder.TPPrice = repegged.TPPrice
						st.markSymbolMutated(s)
						canRetry = true
					})
					if !canRetry {
						if a.store != nil {
							store := a.store
							newCID := repegged.ClientOrderID
							a.enqueueDB(func() { _ = store.DeleteEntryIntent(context.Background(), newCID) })
						}
						break
					}
					if a.store != nil {
						store := a.store
						a.enqueueDB(func() { _ = store.DeleteEntryIntent(context.Background(), oldCID) })
					}
					attempt++
					intent = repegged
					continue
				}
			}
		}
		break
	}

	// Process exchange outcome strictly inside actor loop.
	var accepted bool
	var outErr error
	var needQueryImmediate bool
	var recordDailyCount bool
	var dailyCount int
	var epochDay int64
	a.callSync(func(st *actorState) {
		s := st.sym(intent.Symbol)
		if s.Generation != gen || s.EntryOrder == nil || s.EntryOrder.ClientOrderID != intent.ClientOrderID {
			// WS ORDER_TRADE_UPDATE may beat the HTTP PlaceEntryOrder return on fast fills.
			if s.Generation == gen && s.EntryOrder == nil &&
				((s.Position != nil && s.Position.ClientOrderID == intent.ClientOrderID) ||
					s.isOrderAlreadyClosed(intent.ClientOrderID, placeRes.ExchangeOrderID)) {
				st.dailyOrdersCount++
				dailyCount = st.dailyOrdersCount
				epochDay = st.dailyOrdersEpochDay
				recordDailyCount = true
				accepted = true
				outErr = nil
			}
			return
		}
		ord := s.EntryOrder
		if placeRes.ExchangeOrderID != 0 {
			ord.ExchangeOrderID = placeRes.ExchangeOrderID
		}
		if placeErr != nil {
			if placeRes.Uncertain {
				// Rule #2: Uncertain placement enters UNKNOWN and retains slot/heat/intent!
				_ = s.transitionOrder(OrderStateUnknown)
				ord.UncertainReason = placeErr.Error()
				st.markSymbolMutated(s)
				st.dailyOrdersCount++
				dailyCount = st.dailyOrdersCount
				epochDay = st.dailyOrdersEpochDay
				recordDailyCount = true
				accepted = false
				outErr = fmt.Errorf("entry placement uncertain (retained as UNKNOWN): %w", placeErr)
				return
			}
			// Definite rejection: do NOT burn dailyOrdersCount; emit REJECTED lifecycle and release slot.
			_ = s.transitionOrder(OrderStateRejected)
			st.emitOrderLifecycleAsync(ord, "REJECTED", placeErr.Error(), now)
			s.recordClosedOrder(ord.ClientOrderID, ord.ExchangeOrderID, now)
			st.resetSymbolToIdle(s)
			if a.store != nil {
				store := a.store
				cid := intent.ClientOrderID
				a.enqueueDB(func() { _ = store.DeleteEntryIntent(context.Background(), cid) })
			}
			accepted = false
			outErr = placeErr
			return
		}

		// Accepted / resting / filled / missing fill details -> count toward daily orders cap.
		st.dailyOrdersCount++
		dailyCount = st.dailyOrdersCount
		epochDay = st.dailyOrdersEpochDay
		recordDailyCount = true

		// A3: MARKET response missing avgPrice/executedQty -> keep UNKNOWN and immediately query order.
		if placeRes.MissingFillDetails {
			_ = s.transitionOrder(OrderStateUnknown)
			ord.UncertainReason = "market_missing_fill_details"
			st.markSymbolMutated(s)
			needQueryImmediate = true
			accepted = true
			return
		}

		if placeRes.ExecutedQty.GreaterThan(decimal.Zero) {
			st.applyEntryFill(s, ord, placeRes.ExecutedQty, placeRes.AvgPrice, placeRes.Fee, placeRes.IsMaker, orderLifecycleToFSM(placeRes.Status), now)
			accepted = true
			return
		}

		if err := s.transitionOrder(OrderStateActive); err == nil {
			st.emitOrderLifecycleAsync(ord, "SUBMITTED", "", now)
		}
		st.markSymbolMutated(s)
		accepted = true
	})

	if recordDailyCount {
		if a.store != nil {
			_ = a.store.SaveDailyOrderCount(context.Background(), epochDay, dailyCount)
		}
		if a.cfg.OnDailyOrderCountFn != nil {
			a.cfg.OnDailyOrderCountFn(epochDay, dailyCount)
		}
	}
	if needQueryImmediate {
		a.resolveUnknownOrder(intent.Symbol, gen, intent.ClientOrderID, placeRes.ExchangeOrderID)
	}
	a.maybeWaitSync()
	return accepted, outErr
}

// Helper utilities.
func normalizeOrphanPolicy(p string) string {
	switch strings.ToUpper(strings.TrimSpace(p)) {
	case "CLOSE", "CLOSE_IMMEDIATELY":
		return "CLOSE_IMMEDIATELY"
	case "IGNORE":
		return "IGNORE"
	default:
		return "PROTECT_ONLY"
	}
}

func fallbackStopPrice(side model.Side, entryPrice decimal.Decimal) decimal.Decimal {
	if entryPrice.LessThanOrEqual(decimal.Zero) {
		return decimal.Zero
	}
	dist := decimal.NewFromFloat(0.015)
	if side == model.SideLong {
		return entryPrice.Mul(decimal.NewFromInt(1).Sub(dist))
	}
	return entryPrice.Mul(decimal.NewFromInt(1).Add(dist))
}

func storedPositionMatches(sp PersistedPosition, actualSide model.Side, exQty, exEntry decimal.Decimal) (bool, string) {
	if sp.Side != "" && sp.Side != actualSide {
		return false, fmt.Sprintf("side mismatch (stored=%s exchange=%s)", sp.Side, actualSide)
	}
	if sp.Qty.LessThanOrEqual(decimal.Zero) || exQty.LessThanOrEqual(decimal.Zero) {
		return false, fmt.Sprintf("invalid quantity (stored=%s exchange=%s)", sp.Qty, exQty)
	}
	if sp.EntryPrice.LessThanOrEqual(decimal.Zero) || exEntry.LessThanOrEqual(decimal.Zero) {
		return false, fmt.Sprintf("missing entry price (stored=%s exchange=%s)", sp.EntryPrice, exEntry)
	}
	relDelta, _ := exEntry.Sub(sp.EntryPrice).Abs().Div(sp.EntryPrice).Float64()
	if relDelta > 0.001 {
		return false, fmt.Sprintf("entry price changed (stored=%s exchange=%s)", sp.EntryPrice, exEntry)
	}
	return true, ""
}

func isFinitePositive(v float64) bool {
	return v > 0 && !math.IsNaN(v) && !math.IsInf(v, 0)
}

func isTerminalLifecycleString(status string) bool {
	switch strings.ToUpper(strings.TrimSpace(status)) {
	case "FILLED", "CANCELED", "EXPIRED", "REJECTED":
		return true
	default:
		return false
	}
}

func (st *actorState) emitOrderLifecycleAsync(ord *OrderRecord, status, reason string, now time.Time) {
	if st.actor.store == nil || ord == nil {
		return
	}
	var terminalAt time.Time
	if isTerminalLifecycleString(status) {
		terminalAt = now
	}
	rec := model.ExecutionOrderLifecycle{
		ClientOrderID:  ord.ClientOrderID,
		Mode:           st.actor.cfg.Mode,
		Symbol:         ord.Symbol,
		Side:           string(ord.Side),
		StrategyID:     ord.StrategyID,
		Sleeve:         model.SleeveFromStrategyID(ord.StrategyID),
		OrderType:      ord.EntryOrderType,
		SignalPrice:    ord.RefPrice,
		LimitPrice:     ord.LimitPrice,
		SLPrice:        ord.SLPrice,
		TargetQty:      ord.TargetQty,
		FilledQty:      ord.FilledQty,
		AvgFillPrice:   ord.AvgFillPrice,
		Status:         status,
		TerminalReason: reason,
		SignalAuditID:  ord.SignalAuditID,
		SubmittedAt:    ord.CreatedAt,
		FirstFillAt:    ord.FirstFillAt,
		TerminalAt:     terminalAt,
	}
	store := st.actor.store
	st.actor.enqueueDB(func() {
		_ = store.UpsertOrderLifecycle(context.Background(), rec)
	})
}

func (st *actorState) emitSlippageAsync(
	symbol, clientOrderID string,
	exchangeOrderID int64,
	strategyID string,
	posSide model.Side,
	execSide, kind, exitReason, orderType, refSource string,
	refPrice, fillPrice, qty decimal.Decimal,
	now time.Time,
) {
	if st.actor.store == nil || refPrice.LessThanOrEqual(decimal.Zero) || fillPrice.LessThanOrEqual(decimal.Zero) {
		return
	}
	slipBps, ok := model.ComputeSlippageBps(execSide, refPrice, fillPrice)
	if !ok {
		return
	}
	rec := model.ExecutionSlippageRecord{
		Mode:            st.actor.cfg.Mode,
		ClientOrderID:   clientOrderID,
		ExchangeOrderID: exchangeOrderID,
		Symbol:          symbol,
		StrategyID:      strategyID,
		Sleeve:          model.SleeveFromStrategyID(strategyID),
		PositionSide:    string(posSide),
		ExecSide:        execSide,
		Kind:            kind,
		ExitReason:      exitReason,
		OrderType:       orderType,
		RefSource:       refSource,
		RefPrice:        refPrice,
		FillPrice:       fillPrice,
		Qty:             qty,
		NotionalUSDT:    fillPrice.Mul(qty),
		SlippageBps:     slipBps,
		ExecutedAt:      now,
	}
	store := st.actor.store
	st.actor.enqueueDB(func() {
		_ = store.RecordSlippage(context.Background(), rec)
	})
}

func (st *actorState) sortedSymbols() []string {
	out := make([]string, 0, len(st.symbols))
	for k := range st.symbols {
		out = append(out, k)
	}
	slices.Sort(out)
	return out
}
