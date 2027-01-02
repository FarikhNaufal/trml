package broker

import (
	"context"
	"strings"
	"time"

	"github.com/shopspring/decimal"
	"trml/internal/broker/posactor"
	"trml/internal/model"
)

// ActorBroker is the Strangler-Fig facade exposing posactor.Actor through TRML's ExecutionBroker
// and BotEngine helper interfaces.
type ActorBroker struct {
	Actor *posactor.Actor
	Sim   *posactor.SimExchangeAdapter
	Store *posactor.SQLiteStateStore
}

// NewActorBroker wraps an initialized posactor.Actor (and optional SimExchangeAdapter/SQLiteStateStore).
func NewActorBroker(actor *posactor.Actor, sim *posactor.SimExchangeAdapter, store *posactor.SQLiteStateStore) *ActorBroker {
	return &ActorBroker{Actor: actor, Sim: sim, Store: store}
}

func (b *ActorBroker) SubmitLimitEntry(intent model.OrderIntent) (bool, error) {
	return b.Actor.SubmitEntry(intent)
}

func (b *ActorBroker) OnRealtimeTick(symbol string, bestBid, bestAsk, markPrice, tradePrice, tradeQty float64, isBuyerMaker bool, now time.Time) {
	b.Actor.OnRealtimeTick(symbol, bestBid, bestAsk, markPrice, tradePrice, tradeQty, isBuyerMaker, now)
}

func (b *ActorBroker) GetEffectiveTotalEquityUSDT() decimal.Decimal {
	return b.Actor.GetEffectiveTotalEquityUSDT()
}

func (b *ActorBroker) GetAvailableBalanceUSDT() decimal.Decimal {
	return b.Actor.GetAvailableBalanceUSDT()
}

func (b *ActorBroker) GetDailyTotalDrawdownPct() float64 {
	return b.Actor.GetDailyTotalDrawdownPct()
}

func (b *ActorBroker) GetWeeklyTotalDrawdownPct() float64 {
	return b.Actor.GetWeeklyTotalDrawdownPct()
}

func (b *ActorBroker) GetPureRealizedEquityClosedTradesUSDT() decimal.Decimal {
	return b.Actor.GetPureRealizedEquityClosedTradesUSDT()
}

func (b *ActorBroker) GetDrawdownFromPeakPct() float64 {
	return b.Actor.GetDrawdownFromPeakPct()
}

func (b *ActorBroker) IsCircuitBreakerTripped() bool {
	return b.Actor.IsCircuitBreakerTripped()
}

func (b *ActorBroker) GetActiveSlotCount() int {
	return b.Actor.GetActiveSlotCount()
}

func (b *ActorBroker) GetActiveSlotCountByFilter(match func(strategyID string) bool) int {
	return b.Actor.GetActiveSlotCountByFilter(match)
}

func (b *ActorBroker) GetActiveSideSlotCount(side model.Side) int {
	return b.Actor.GetActiveSideSlotCount(side)
}

func (b *ActorBroker) HasActiveOrderOrPosition(symbol string) bool {
	return b.Actor.HasActiveOrderOrPosition(symbol)
}

func (b *ActorBroker) GetMonitoredSymbols() []string {
	return b.Actor.GetMonitoredSymbols()
}

func (b *ActorBroker) CheckTimeouts(now time.Time) {
	b.Actor.CheckTimeouts(now)
}

func (b *ActorBroker) GetActivePositions() []ActivePositionDTO {
	views := b.Actor.GetActivePositions()
	out := make([]ActivePositionDTO, 0, len(views))
	for _, v := range views {
		out = append(out, ActivePositionDTO{
			Symbol:             v.Symbol,
			Side:               v.Side,
			StrategyID:         v.StrategyID,
			Qty:                v.Qty,
			EntryPrice:         v.EntryPrice,
			MarkPrice:          v.MarkPrice,
			SLPrice:            v.SLPrice,
			TPPrice:            v.TPPrice,
			UnrealizedPnL:      v.UnrealizedPnL,
			UnrealizedROEPct:   v.UnrealizedROEPct,
			OpenTimeUTC:        v.OpenTimeUTC,
			DurationSec:        v.DurationSec,
			IsBreakEven:        v.IsBreakEven,
			ProtectionTier:     v.ProtectionTier,
			TrailActivatePrice: v.TrailActivatePrice,
			PeakPrice:          v.PeakPrice,
		})
	}
	return out
}

func (b *ActorBroker) ClosePositionByStrategy(symbol, strategyID, reason string, fallbackPrice decimal.Decimal, now time.Time) bool {
	return b.Actor.ClosePositionByStrategy(symbol, strategyID, reason, fallbackPrice, now)
}

func (b *ActorBroker) UpdateStrategyTrailingSL(symbol, strategyID string, candSL, currentPrice decimal.Decimal) bool {
	return b.Actor.UpdateStrategyTrailingSL(symbol, strategyID, candSL, currentPrice)
}

func (b *ActorBroker) UpdateLiquidationSafetySL(symbol string, safeSL decimal.Decimal) bool {
	return b.Actor.UpdateLiquidationSafetySL(symbol, safeSL)
}

func (b *ActorBroker) AttachSignalAuditID(symbol, clientOrderID string, sigID int64) {
	b.Actor.AttachSignalAuditID(symbol, clientOrderID, sigID)
}

func (b *ActorBroker) ApplyFundingTick(symbol string, markPrice, fundingRate float64, now time.Time) {
	b.Actor.ApplyFundingTick(symbol, markPrice, fundingRate, now)
}

func (b *ActorBroker) HandleUserDataOrderUpdateDetailed(evt model.OrderTradeUpdateEvent) {
	b.Actor.OnOrderUpdate(evt)
}

func (b *ActorBroker) HandleAccountUpdateEvent(evt model.AccountUpdateEvent) {
	positions := make(map[string]posactor.ExchangePosition, len(evt.Positions))
	for sym, p := range evt.Positions {
		positions[strings.ToUpper(sym)] = posactor.ExchangePosition{
			Symbol:        strings.ToUpper(sym),
			Side:          p.Side,
			Qty:           p.Qty,
			EntryPrice:    p.EntryPrice,
			UnrealizedPnL: p.UnrealizedPnL,
		}
	}
	exchTime := evt.ExchangeEventTime
	if exchTime.IsZero() {
		exchTime = evt.EventTime
	}
	b.Actor.OnAccountSnapshot(posactor.AccountSnapshot{
		WalletBalance:     evt.WalletBalance,
		AvailableBalance:  evt.AvailableBalance,
		UnrealizedPnL:     evt.UnrealizedPnL,
		Positions:         positions,
		EventTime:         evt.EventTime,
		ExchangeEventTime: exchTime,
		IsFullSnapshot:    evt.IsFullSnapshot,
	})
}

func (b *ActorBroker) HandleAlgoOrderUpdate(evt model.AlgoOrderUpdateEvent) {
	b.Actor.OnAlgoStopUpdate(evt)
}

func (b *ActorBroker) RefreshAccount(ctx context.Context) error {
	return b.Actor.RefreshAccount(ctx)
}

func (b *ActorBroker) VerifyProtections(ctx context.Context) {
	b.Actor.VerifyProtections(ctx)
}

func (b *ActorBroker) BootReconcile(ctx context.Context) error {
	return b.Actor.BootReconcile(ctx)
}

func (b *ActorBroker) CancelAllPendingEntries(ctx context.Context) {
	b.Actor.CancelAllPendingEntries(ctx)
}

func (b *ActorBroker) MarkShuttingDown() {
	b.Actor.MarkShuttingDown()
}

func (b *ActorBroker) LatchRiskStateRecoveryFailure(reason string) {
	b.Actor.LatchRiskStateRecoveryFailure(reason)
}

func (b *ActorBroker) IsRiskStateRecoveryFailed() bool {
	return b.Actor.IsRiskStateRecoveryFailed()
}

func (b *ActorBroker) IsAccountStale(now time.Time) bool {
	return b.Actor.IsAccountStale(now)
}

func (b *ActorBroker) SetPeakState(peakEquity decimal.Decimal, tripped bool) {
	b.Actor.SetPeakState(peakEquity, tripped)
}

func (b *ActorBroker) ResetPeakState() {
	b.Actor.ResetPeakState()
}

func (b *ActorBroker) SetDailyOrderCount(epochDay int64, count int) {
	b.Actor.SetDailyOrderCount(epochDay, count)
}

func (b *ActorBroker) RestoreDailyWeeklyState(epochDay int64, startEq decimal.Decimal, dailyHit bool, weekDay int64, weekEq decimal.Decimal, weeklyHit bool) {
	b.Actor.RestoreDailyWeeklyState(epochDay, startEq, dailyHit, weekDay, weekEq, weeklyHit)
}

func (b *ActorBroker) GetRiskStateSnapshot() posactor.RiskStateSnapshot {
	return b.Actor.GetRiskStateSnapshot()
}

func (b *ActorBroker) Close() {
	b.Actor.Close()
}
