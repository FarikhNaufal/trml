package posactor

import (
	"context"
	"strings"

	"github.com/shopspring/decimal"
	"trml/internal/broker/protection"
	"trml/internal/model"
	"trml/internal/storage"
)

// SQLiteStateStore adapts storage.Repository to posactor.StateStore using existing TRML SQLite tables.
// No new schema migrations are required.
type SQLiteStateStore struct {
	Repo   storage.Repository
	Mode   string // "DRY_RUN", "LIVE", "LIVE_TESTNET"
	DryRun bool
}

// NewSQLiteStateStore builds a StateStore for either dry-run or live mode.
func NewSQLiteStateStore(repo storage.Repository, mode string, dryRun bool) *SQLiteStateStore {
	if mode == "" {
		if dryRun {
			mode = "DRY_RUN"
		} else {
			mode = "LIVE"
		}
	}
	return &SQLiteStateStore{Repo: repo, Mode: mode, DryRun: dryRun}
}

func (s *SQLiteStateStore) SaveEntryIntentSync(ctx context.Context, intent model.OrderIntent) error {
	if s == nil || s.Repo == nil {
		return nil
	}
	return s.Repo.SaveLiveEntryIntent(ctx, storage.StoredLiveEntryIntent{
		ClientOrderID:  intent.ClientOrderID,
		Mode:           s.Mode,
		Symbol:         intent.Symbol,
		Side:           string(intent.Side),
		StrategyID:     intent.StrategyID,
		EntryOrderType: intent.EntryOrderType,
		Qty:            intent.Qty,
		LimitPrice:     intent.LimitPrice,
		SLPrice:        intent.SLPrice,
		TPPrice:        intent.TPPrice,
		ATRAtEntry:     intent.ATRAtEntry,
		SignalAuditID:  intent.SignalAuditID,
		CreatedAt:      intent.CreatedAt,
	})
}

func (s *SQLiteStateStore) DeleteEntryIntent(ctx context.Context, clientOrderID string) error {
	if s == nil || s.Repo == nil || strings.TrimSpace(clientOrderID) == "" {
		return nil
	}
	return s.Repo.DeleteLiveEntryIntent(ctx, clientOrderID)
}

func (s *SQLiteStateStore) LoadEntryIntents(ctx context.Context) ([]storage.StoredLiveEntryIntent, error) {
	if s == nil || s.Repo == nil {
		return nil, nil
	}
	return s.Repo.GetAllEntryIntentsForMode(ctx, s.Mode)
}

func (s *SQLiteStateStore) SavePosition(ctx context.Context, pos PersistedPosition) error {
	if s == nil || s.Repo == nil {
		return nil
	}
	if s.DryRun {
		return s.Repo.SaveDryRunPosition(ctx, storage.StoredDryRunPosition{
			Symbol:           pos.Symbol,
			ClientOrderID:    pos.ClientOrderID,
			Side:             string(pos.Side),
			StrategyID:       pos.StrategyID,
			Qty:              pos.Qty,
			InitialQty:       pos.InitialQty,
			EntryPrice:       pos.EntryPrice,
			EntryFee:         pos.EntryFee,
			CurrentSLPrice:   pos.SLPrice,
			InitialSLPrice:   pos.InitialSLPrice,
			TPPrice:          pos.TPPrice,
			ATRAtEntry:       pos.ATRAtEntry,
			LastMarkPrice:    pos.LastMarkPrice,
			MarkUpdatedAt:    pos.MarkUpdatedAt,
			OpenedAt:         pos.OpenTime,
			IsBreakEvenMoved: protection.IsPositionAtBreakEven(pos.Side, protection.ProtectionTier(pos.ProtectionTier), pos.EntryPrice, pos.SLPrice),
			ProtectionTier:   pos.ProtectionTier,
			SignalAuditID:    pos.SignalAuditID,
			MaxMAE:           pos.MaxMAE,
			MaxMFE:           pos.MaxMFE,
			PeakPrice:        pos.PeakPrice,
			FundingPaid:      pos.FundingPaid.Neg(),
			LastFundingEpoch: pos.LastFundingEpoch,
		})
	}
	return s.Repo.SaveLivePosition(ctx, storage.StoredLivePosition{
		Symbol:                   pos.Symbol,
		ClientOrderID:            pos.ClientOrderID,
		Side:                     string(pos.Side),
		StrategyID:               pos.StrategyID,
		Qty:                      pos.Qty,
		InitialQty:               pos.InitialQty,
		EntryPrice:               pos.EntryPrice,
		SLOrderID:                pos.SLOrderID,
		SLClientAlgoID:           pos.SLClientAlgoID,
		SLPrice:                  pos.SLPrice,
		InitialSLPrice:           pos.InitialSLPrice,
		TPOrderID:                pos.TPOrderID,
		TPClientAlgoID:           pos.TPClientAlgoID,
		TPPrice:                  pos.TPPrice,
		ATRAtEntry:               pos.ATRAtEntry,
		ProtectionTier:           pos.ProtectionTier,
		SignalAuditID:            pos.SignalAuditID,
		OpenedAt:                 pos.OpenTime,
		MaxMAE:                   pos.MaxMAE,
		MaxMFE:                   pos.MaxMFE,
		UpdatedAt:                pos.UpdatedAt,
		PeakPrice:                pos.PeakPrice,
		PendingExitReason:        pos.PendingExitReason,
		PendingExitStrategyID:    pos.PendingExitStrategyID,
		PendingExitSide:          string(pos.PendingExitSide),
		PendingExitClientOrderID: pos.PendingExitClientOrderID,
	})
}

func (s *SQLiteStateStore) DeletePosition(ctx context.Context, symbol string) error {
	if s == nil || s.Repo == nil {
		return nil
	}
	if s.DryRun {
		return s.Repo.DeleteDryRunPosition(ctx, symbol)
	}
	return s.Repo.DeleteLivePosition(ctx, symbol)
}

func (s *SQLiteStateStore) LoadPositions(ctx context.Context) ([]PersistedPosition, error) {
	if s == nil || s.Repo == nil {
		return nil, nil
	}
	if s.DryRun {
		raw, err := s.Repo.GetAllDryRunPositions(ctx)
		if err != nil {
			return nil, err
		}
		out := make([]PersistedPosition, 0, len(raw))
		for _, r := range raw {
			out = append(out, PersistedPosition{
				Symbol:           r.Symbol,
				ClientOrderID:    r.ClientOrderID,
				Side:             model.Side(r.Side),
				StrategyID:       r.StrategyID,
				Qty:              r.Qty,
				InitialQty:       r.InitialQty,
				ProtectedQty:     r.Qty,
				EntryPrice:       r.EntryPrice,
				EntryFee:         r.EntryFee,
				SLPrice:          r.CurrentSLPrice,
				InitialSLPrice:   r.InitialSLPrice,
				TPPrice:          r.TPPrice,
				ATRAtEntry:       r.ATRAtEntry,
				ProtectionTier:   r.ProtectionTier,
				SignalAuditID:    r.SignalAuditID,
				OpenTime:         r.OpenedAt,
				LastMarkPrice:    r.LastMarkPrice,
				MarkUpdatedAt:    r.MarkUpdatedAt,
				MaxMAE:           r.MaxMAE,
				MaxMFE:           r.MaxMFE,
				PeakPrice:        r.PeakPrice,
				FundingPaid:      r.FundingPaid.Neg(),
				LastFundingEpoch: r.LastFundingEpoch,
			})
		}
		return out, nil
	}
	raw, err := s.Repo.GetAllLivePositions(ctx)
	if err != nil {
		return nil, err
	}
	out := make([]PersistedPosition, 0, len(raw))
	for _, r := range raw {
		out = append(out, PersistedPosition{
			Symbol:                   r.Symbol,
			ClientOrderID:            r.ClientOrderID,
			Side:                     model.Side(r.Side),
			StrategyID:               r.StrategyID,
			Qty:                      r.Qty,
			InitialQty:               r.InitialQty,
			ProtectedQty:             r.Qty,
			EntryPrice:               r.EntryPrice,
			SLOrderID:                r.SLOrderID,
			SLClientAlgoID:           r.SLClientAlgoID,
			SLPrice:                  r.SLPrice,
			InitialSLPrice:           r.InitialSLPrice,
			TPOrderID:                r.TPOrderID,
			TPClientAlgoID:           r.TPClientAlgoID,
			TPPrice:                  r.TPPrice,
			ATRAtEntry:               r.ATRAtEntry,
			ProtectionTier:           r.ProtectionTier,
			SignalAuditID:            r.SignalAuditID,
			OpenTime:                 r.OpenedAt,
			UpdatedAt:                r.UpdatedAt,
			MaxMAE:                   r.MaxMAE,
			MaxMFE:                   r.MaxMFE,
			PeakPrice:                r.PeakPrice,
			PendingExitReason:        r.PendingExitReason,
			PendingExitStrategyID:    r.PendingExitStrategyID,
			PendingExitSide:          model.Side(r.PendingExitSide),
			PendingExitClientOrderID: r.PendingExitClientOrderID,
		})
	}
	return out, nil
}

func (s *SQLiteStateStore) RecordTradeClose(ctx context.Context, rec ClosedTradeEvent, risk RiskStateSnapshot) error {
	if s == nil || s.Repo == nil {
		return nil
	}
	if s.DryRun {
		return s.Repo.RecordDryRunTradeCloseTx(ctx, storage.DryRunTradeCloseParams{
			ClientOrderID:      rec.ClientOrderID,
			Symbol:             rec.Symbol,
			Side:               rec.Side,
			StrategyID:         rec.StrategyID,
			Qty:                rec.Qty,
			EntryPrice:         rec.EntryPrice,
			ExitPrice:          rec.ExitPrice,
			SLPrice:            rec.SLPrice,
			TPPrice:            rec.TPPrice,
			NetPnL:             rec.NetPnL,
			ExitReason:         rec.ExitReason,
			OpenedAt:           rec.OpenedAt,
			ClosedAt:           rec.ClosedAt,
			MAE:                rec.MAE,
			MFE:                rec.MFE,
			SignalAuditID:      rec.SignalAuditID,
			ConfigHash:         rec.ConfigHash,
			UpdateRiskStates:   !risk.RecoveryFailed,
			EpochDay:           risk.EpochDay,
			SessionStartEquity: risk.SessionStartEquity,
			PureRealizedEquity: risk.WalletBalance,
			DailyBreakerHit:    risk.DailyBreakerTripped,
			WeekStartEpochDay:  risk.WeekStartEpochDay,
			WeekStartEquity:    risk.WeekStartEquity,
			WeeklyBreakerHit:   risk.WeeklyBreakerTripped,
		})
	}
	return s.Repo.LogTradeRecord(ctx, storage.TradeLedgerRecord{
		Mode:          s.Mode,
		ClientOrderID: rec.ClientOrderID,
		Symbol:        rec.Symbol,
		Side:          rec.Side,
		StrategyID:    rec.StrategyID,
		ConfigHash:    rec.ConfigHash,
		Qty:           rec.Qty,
		EntryPrice:    rec.EntryPrice,
		ExitPrice:     rec.ExitPrice,
		SLPrice:       rec.SLPrice,
		TPPrice:       rec.TPPrice,
		NetPnL:        rec.NetPnL,
		ExitReason:    rec.ExitReason,
		OpenedAt:      rec.OpenedAt,
		ClosedAt:      rec.ClosedAt,
		MAE:           rec.MAE,
		MFE:           rec.MFE,
		SignalAuditID: rec.SignalAuditID,
	})
}

func (s *SQLiteStateStore) SaveDailyOrderCount(ctx context.Context, epochDay int64, count int) error {
	if s == nil || s.Repo == nil || epochDay <= 0 {
		return nil
	}
	return s.Repo.SaveDailyOrderCountForMode(ctx, s.Mode, epochDay, count)
}

func (s *SQLiteStateStore) SavePeakState(ctx context.Context, peakEquity decimal.Decimal, breakerTripped bool) error {
	if s == nil || s.Repo == nil {
		return nil
	}
	return s.Repo.SavePeakStateForMode(ctx, s.Mode, peakEquity, breakerTripped)
}

func (s *SQLiteStateStore) SaveDailyState(ctx context.Context, epochDay int64, startEq, realEq decimal.Decimal, tripped bool) error {
	if s == nil || s.Repo == nil || epochDay <= 0 || startEq.LessThanOrEqual(decimal.Zero) {
		return nil
	}
	return s.Repo.SaveDailyStateForMode(ctx, s.Mode, epochDay, startEq, realEq, tripped)
}

func (s *SQLiteStateStore) SaveWeeklyState(ctx context.Context, weekStartEpochDay int64, startEq, realEq decimal.Decimal, tripped bool) error {
	if s == nil || s.Repo == nil || weekStartEpochDay <= 0 || startEq.LessThanOrEqual(decimal.Zero) {
		return nil
	}
	return s.Repo.SaveWeeklyStateForMode(ctx, s.Mode, weekStartEpochDay, startEq, realEq, tripped)
}

func (s *SQLiteStateStore) RecordSlippage(ctx context.Context, rec model.ExecutionSlippageRecord) error {
	if s == nil || s.Repo == nil {
		return nil
	}
	rec.Mode = s.Mode
	return s.Repo.LogExecutionSlippage(ctx, rec)
}

func (s *SQLiteStateStore) UpsertOrderLifecycle(ctx context.Context, rec model.ExecutionOrderLifecycle) error {
	if s == nil || s.Repo == nil {
		return nil
	}
	rec.Mode = s.Mode
	return s.Repo.UpsertExecutionOrderLifecycle(ctx, rec)
}
