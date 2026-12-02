package strategy

import (
	"sync"
	"time"

	"github.com/shopspring/decimal"
	"trml/internal/broker/protection"
	"trml/internal/model"
)

// UTCWeekStartEpochDay delegates to protection.UTCWeekStartEpochDay as SSOT.
func UTCWeekStartEpochDay(t time.Time) int64 {
	return protection.UTCWeekStartEpochDay(t)
}

// EvaluateWeeklyDrawdownBreach delegates to protection.EvaluateWeeklyDrawdownBreach as SSOT.
func EvaluateWeeklyDrawdownBreach(alreadyTripped bool, weekStartEquity, effectiveEquity decimal.Decimal, maxWeeklyDD float64) (bool, float64) {
	return protection.EvaluateWeeklyDrawdownBreach(alreadyTripped, weekStartEquity, effectiveEquity, maxWeeklyDD)
}

// IsDirectionalSlotCapReached reports whether adding a position on `side` would exceed `maxDirSlots`.
// Setting maxDirSlots <= 0 disables the directional cap.
func IsDirectionalSlotCapReached(side model.Side, activeLong, activeShort, maxDirSlots int) bool {
	if maxDirSlots <= 0 {
		return false
	}
	switch side {
	case model.SideLong:
		return activeLong >= maxDirSlots
	case model.SideShort:
		return activeShort >= maxDirSlots
	default:
		return false
	}
}

// IsSymbolMature verifies that a symbol has traded for at least minAgeDays before `now`.
// When onboardTime is zero (unknown), returns true so unit tests/mocked feeds without metadata still run.
func IsSymbolMature(now, onboardTime time.Time, minAgeDays int) bool {
	if minAgeDays <= 0 || onboardTime.IsZero() {
		return true
	}
	if now.Before(onboardTime) {
		return false
	}
	return int(now.Sub(onboardTime).Hours()/24.0) >= minAgeDays
}

// StoplossGuard implements Freqtrade-style rolling stop-loss circuit breaking:
// once `tradeLimit` stop-losses occur inside `lookback`, new entries pause for `stopDuration`.
type StoplossGuard struct {
	mu           sync.Mutex
	tradeLimit   int
	lookback     time.Duration
	stopDuration time.Duration
	slTimes      []time.Time
	pausedUntil  time.Time
}

// NewStoplossGuard constructs a StoplossGuard (disabled when tradeLimit <= 0).
func NewStoplossGuard(cfg StoplossGuardConfig) *StoplossGuard {
	return &StoplossGuard{
		tradeLimit:   cfg.TradeLimit,
		lookback:     cfg.Lookback,
		stopDuration: cfg.StopDuration,
	}
}

// RecordStopLoss records a stop-loss exit at `at` and activates the pause window if threshold is met.
func (g *StoplossGuard) RecordStopLoss(at time.Time) {
	if g == nil || g.tradeLimit <= 0 || g.lookback <= 0 || g.stopDuration <= 0 || at.IsZero() {
		return
	}
	g.mu.Lock()
	defer g.mu.Unlock()

	refTime := at
	for _, ts := range g.slTimes {
		if ts.After(refTime) {
			refTime = ts
		}
	}
	cutoff := refTime.Add(-g.lookback)
	kept := g.slTimes[:0]
	for _, ts := range g.slTimes {
		if ts.After(cutoff) {
			kept = append(kept, ts)
		}
	}
	g.slTimes = append(kept, at)

	if len(g.slTimes) >= g.tradeLimit {
		until := refTime.Add(g.stopDuration)
		if until.After(g.pausedUntil) {
			g.pausedUntil = until
		}
	}
}

// IsPaused reports whether StoplossGuard currently blocks new entries at `now`.
func (g *StoplossGuard) IsPaused(now time.Time) (bool, time.Time) {
	if g == nil || g.tradeLimit <= 0 {
		return false, time.Time{}
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	if !g.pausedUntil.IsZero() && now.Before(g.pausedUntil) {
		return true, g.pausedUntil
	}
	return false, time.Time{}
}
