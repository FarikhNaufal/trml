package storage

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"math"
	"strings"
	"sync"
	"time"
	"trml/internal/model"

	"github.com/shopspring/decimal"
)

type StoredDryRunPosition struct {
	Symbol           string
	ClientOrderID    string
	Side             string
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
	OpenedAt         time.Time
	IsBreakEvenMoved bool
	ProtectionTier   int
	SignalAuditID    int64
	MaxMAE           float64
	MaxMFE           float64
	PeakPrice        decimal.Decimal
	FundingPaid      decimal.Decimal
	LastFundingEpoch int64
}

type StoredLivePosition struct {
	Mode                     string
	Symbol                   string
	ClientOrderID            string
	Side                     string
	StrategyID               string
	Qty                      decimal.Decimal
	InitialQty               decimal.Decimal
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
	OpenedAt                 time.Time
	MaxMAE                   float64
	MaxMFE                   float64
	UpdatedAt                time.Time
	PeakPrice                decimal.Decimal
	PendingExitReason        string
	PendingExitStrategyID    string
	PendingExitSide          string
	PendingExitClientOrderID string
}

type StoredLiveEntryIntent struct {
	ClientOrderID  string
	Mode           string
	Symbol         string
	Side           string
	StrategyID     string
	EntryOrderType string
	Qty            decimal.Decimal
	LimitPrice     decimal.Decimal
	SLPrice        decimal.Decimal
	TPPrice        decimal.Decimal
	ATRAtEntry     decimal.Decimal
	SignalAuditID  int64
	CreatedAt      time.Time
}

type RecentExitRecord struct {
	Symbol     string
	StrategyID string
	ClosedAt   time.Time
	ExitReason string
}

type DryRunTradeCloseParams struct {
	ClientOrderID      string
	Symbol             string
	Side               string
	StrategyID         string
	Qty                decimal.Decimal
	EntryPrice         decimal.Decimal
	ExitPrice          decimal.Decimal
	SLPrice            decimal.Decimal
	TPPrice            decimal.Decimal
	NetPnL             decimal.Decimal
	ExitReason         string
	OpenedAt           time.Time
	ClosedAt           time.Time
	MAE                float64
	MFE                float64
	SignalAuditID      int64
	ConfigHash         string
	UpdateRiskStates   bool
	EpochDay           int64
	SessionStartEquity decimal.Decimal
	PureRealizedEquity decimal.Decimal
	DailyBreakerHit    bool
	WeekStartEpochDay  int64
	WeekStartEquity    decimal.Decimal
	WeeklyBreakerHit   bool
}

// TradeLedgerRecord represents a single closed trade persisted in trade_ledger.
type TradeLedgerRecord struct {
	Mode          string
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

type Repository interface {
	SaveDailyState(ctx context.Context, epochDay int64, sessionStartEquity, realizedEquity decimal.Decimal, breakerTripped bool) error
	GetDailyState(ctx context.Context, epochDay int64) (sessionStartEquity, realizedEquity decimal.Decimal, breakerTripped bool, found bool, err error)
	GetLatestDailyState(ctx context.Context) (sessionStartEquity, realizedEquity decimal.Decimal, breakerTripped bool, epochDay int64, found bool, err error)
	SaveDailyStateForMode(ctx context.Context, mode string, epochDay int64, sessionStartEquity, realizedEquity decimal.Decimal, breakerTripped bool) error
	GetDailyStateForMode(ctx context.Context, mode string, epochDay int64) (sessionStartEquity, realizedEquity decimal.Decimal, breakerTripped bool, found bool, err error)
	GetLatestDailyStateForMode(ctx context.Context, mode string) (sessionStartEquity, realizedEquity decimal.Decimal, breakerTripped bool, epochDay int64, found bool, err error)
	SaveWeeklyStateForMode(ctx context.Context, mode string, weekStartEpochDay int64, weekStartEquity, realizedEquity decimal.Decimal, breakerTripped bool) error
	GetWeeklyStateForMode(ctx context.Context, mode string, weekStartEpochDay int64) (weekStartEquity, realizedEquity decimal.Decimal, breakerTripped bool, found bool, err error)
	SavePeakStateForMode(ctx context.Context, mode string, peakEquity decimal.Decimal, breakerTripped bool) error
	ResetPeakStateForMode(ctx context.Context, mode string) error
	GetPeakStateForMode(ctx context.Context, mode string) (peakEquity decimal.Decimal, breakerTripped bool, found bool, err error)
	SaveDailyOrderCountForMode(ctx context.Context, mode string, epochDay int64, count int) error
	GetDailyOrderCountForMode(ctx context.Context, mode string, epochDay int64) (int, error)
	GetEarliestDailyStartEquitySinceForMode(ctx context.Context, mode string, minEpochDay int64) (sessionStartEquity decimal.Decimal, found bool, err error)
	LogTrade(ctx context.Context, clientOrderID, symbol, side string, qty, entryPrice, exitPrice, slPrice, tpPrice, netPnL decimal.Decimal, exitReason string, openedAt, closedAt time.Time, mae, mfe float64, signalAuditID int64, strategyID ...string) error
	LogTradeForMode(ctx context.Context, mode, clientOrderID, symbol, side string, qty, entryPrice, exitPrice, slPrice, tpPrice, netPnL decimal.Decimal, exitReason string, openedAt, closedAt time.Time, mae, mfe float64, signalAuditID int64, strategyID ...string) error
	LogTradeRecord(ctx context.Context, rec TradeLedgerRecord) error
	RecordDryRunTradeCloseTx(ctx context.Context, p DryRunTradeCloseParams) error
	LogSignalAudit(ctx context.Context, candleOpenTime time.Time, symbol, side string, closePrice, ema200, sessionVwap, atr14, barDeltaZScore, oiDeltaPct, fundingRate, spreadPct, rvol, impulseATRMult, limitPrice, slPrice, tpPrice float64, decision, rejectReason, rejectSubReason string, strategyID ...string) (int64, error)
	LogSignalAuditForMode(ctx context.Context, mode string, candleOpenTime time.Time, symbol, side string, closePrice, ema200, sessionVwap, atr14, barDeltaZScore, oiDeltaPct, fundingRate, spreadPct, rvol, impulseATRMult, limitPrice, slPrice, tpPrice float64, decision, rejectReason, rejectSubReason string, strategyID ...string) (int64, error)
	PruneOldSignalAuditLogs(ctx context.Context, olderThanDays int) (int64, error)
	SaveDryRunPosition(ctx context.Context, pos StoredDryRunPosition) error
	DeleteDryRunPosition(ctx context.Context, symbol string) error
	GetAllDryRunPositions(ctx context.Context) ([]StoredDryRunPosition, error)
	SaveLivePosition(ctx context.Context, pos StoredLivePosition) error
	DeleteLivePosition(ctx context.Context, symbol string) error
	DeleteLivePositionForMode(ctx context.Context, mode, symbol string) error
	GetAllLivePositions(ctx context.Context) ([]StoredLivePosition, error)
	GetAllLivePositionsForMode(ctx context.Context, mode string) ([]StoredLivePosition, error)
	SaveLiveEntryIntent(ctx context.Context, intent StoredLiveEntryIntent) error
	DeleteLiveEntryIntent(ctx context.Context, clientOrderID string) error
	GetAllLiveEntryIntents(ctx context.Context) ([]StoredLiveEntryIntent, error)
	GetAllEntryIntentsForMode(ctx context.Context, mode string) ([]StoredLiveEntryIntent, error)
	GetRecentExits(ctx context.Context, since time.Time) (map[string]RecentExitRecord, error)
	GetRecentExitsForMode(ctx context.Context, mode string, since time.Time) (map[string]RecentExitRecord, error)
	GetRecentExitsByStrategyForMode(ctx context.Context, mode string, strategyID string, since time.Time) (map[string]RecentExitRecord, error)
	GetPeakEquityForMode(ctx context.Context, mode string) (decimal.Decimal, bool, error)
	GetRecentStopLossTimes(ctx context.Context, since time.Time) ([]time.Time, error)
	GetRecentStopLossTimesForMode(ctx context.Context, mode string, since time.Time) ([]time.Time, error)
	LogExecutionSlippage(ctx context.Context, rec model.ExecutionSlippageRecord) error
	GetExecutionSlippageLogs(ctx context.Context, mode string, limit int) ([]model.ExecutionSlippageRecord, error)
	UpsertExecutionOrderLifecycle(ctx context.Context, rec model.ExecutionOrderLifecycle) error
	UpdateExecutionOrderMarkouts(ctx context.Context, clientOrderID string, m1h, m4h, m24h *float64, updatedAt time.Time) error
	ListPendingMarkoutOrders(ctx context.Context, mode string, now time.Time, limit int) ([]model.ExecutionOrderLifecycle, error)
	GetExecutionOrderLifecycles(ctx context.Context, mode string, from, to time.Time) ([]model.ExecutionOrderLifecycle, error)
}

const sqliteTimeFormat = "2006-01-02T15:04:05.000000000Z"

func formatSQLiteTime(t time.Time) string {
	return t.UTC().Format(sqliteTimeFormat)
}

type SQLiteRepository struct {
	db     *DB
	peakMu sync.Mutex
}

func NewRepository(db *DB) *SQLiteRepository {
	return &SQLiteRepository{db: db}
}

func (r *SQLiteRepository) SaveDailyState(
	ctx context.Context,
	epochDay int64,
	sessionStartEquity, realizedEquity decimal.Decimal,
	breakerTripped bool,
) error {
	query := `
	INSERT INTO account_daily_state (
		epoch_day_utc, session_start_equity, realized_equity, circuit_breaker_hit, updated_at_utc
	) VALUES (?, ?, ?, ?, ?)
	ON CONFLICT(epoch_day_utc) DO UPDATE SET
		realized_equity = excluded.realized_equity,
		circuit_breaker_hit = MAX(account_daily_state.circuit_breaker_hit, excluded.circuit_breaker_hit),
		updated_at_utc = excluded.updated_at_utc;
	`
	breakerInt := 0
	if breakerTripped {
		breakerInt = 1
	}

	_, err := r.db.conn.ExecContext(
		ctx,
		query,
		epochDay,
		sessionStartEquity.String(),
		realizedEquity.String(),
		breakerInt,
		time.Now().UTC().Format(time.RFC3339Nano),
	)
	if err != nil {
		return fmt.Errorf("storage: failed to save daily state: %w", err)
	}
	return nil
}

func (r *SQLiteRepository) GetDailyState(
	ctx context.Context,
	epochDay int64,
) (sessionStartEquity, realizedEquity decimal.Decimal, breakerTripped bool, found bool, err error) {
	query := `
	SELECT session_start_equity, realized_equity, circuit_breaker_hit
	FROM account_daily_state
	WHERE epoch_day_utc = ?;
	`
	row := r.db.conn.QueryRowContext(ctx, query, epochDay)

	var startStr, realStr string
	var breakerInt int

	if err := row.Scan(&startStr, &realStr, &breakerInt); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return decimal.Zero, decimal.Zero, false, false, nil
		}
		return decimal.Zero, decimal.Zero, false, false, fmt.Errorf("storage: failed to query daily state: %w", err)
	}

	startDec, err := decimal.NewFromString(startStr)
	if err != nil {
		return decimal.Zero, decimal.Zero, false, false, fmt.Errorf("storage: corrupt start equity: %w", err)
	}
	realDec, err := decimal.NewFromString(realStr)
	if err != nil {
		return decimal.Zero, decimal.Zero, false, false, fmt.Errorf("storage: corrupt realized equity: %w", err)
	}

	return startDec, realDec, breakerInt == 1, true, nil
}

// GetLatestDailyState mengambil record account_daily_state terbaru untuk memulihkan ekuitas saat rollover (C-05)
func (r *SQLiteRepository) GetLatestDailyState(
	ctx context.Context,
) (sessionStartEquity, realizedEquity decimal.Decimal, breakerTripped bool, epochDay int64, found bool, err error) {
	query := `
	SELECT epoch_day_utc, session_start_equity, realized_equity, circuit_breaker_hit
	FROM account_daily_state
	ORDER BY epoch_day_utc DESC
	LIMIT 1;
	`
	row := r.db.conn.QueryRowContext(ctx, query)

	var startStr, realStr string
	var breakerInt int
	var epDay int64

	if err := row.Scan(&epDay, &startStr, &realStr, &breakerInt); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return decimal.Zero, decimal.Zero, false, 0, false, nil
		}
		return decimal.Zero, decimal.Zero, false, 0, false, fmt.Errorf("storage: failed to query latest daily state: %w", err)
	}

	startDec, err := decimal.NewFromString(startStr)
	if err != nil {
		return decimal.Zero, decimal.Zero, false, 0, false, fmt.Errorf("storage: corrupt start equity: %w", err)
	}
	realDec, err := decimal.NewFromString(realStr)
	if err != nil {
		return decimal.Zero, decimal.Zero, false, 0, false, fmt.Errorf("storage: corrupt realized equity: %w", err)
	}

	return startDec, realDec, breakerInt == 1, epDay, true, nil
}

func normalizeDailyStateMode(mode string) string {
	m := strings.ToUpper(strings.TrimSpace(mode))
	switch m {
	case "LIVE", "LIVE_MAINNET":
		return "LIVE"
	case "LIVE_TESTNET":
		return "LIVE_TESTNET"
	default:
		return "DRY_RUN"
	}
}

func (r *SQLiteRepository) SaveDailyStateForMode(
	ctx context.Context,
	mode string,
	epochDay int64,
	sessionStartEquity, realizedEquity decimal.Decimal,
	breakerTripped bool,
) error {
	normMode := normalizeDailyStateMode(mode)
	query := `
	INSERT INTO account_daily_state_by_mode (
		mode, epoch_day_utc, session_start_equity, realized_equity, circuit_breaker_hit, updated_at_utc
	) VALUES (?, ?, ?, ?, ?, ?)
	ON CONFLICT(mode, epoch_day_utc) DO UPDATE SET
		realized_equity = excluded.realized_equity,
		circuit_breaker_hit = MAX(account_daily_state_by_mode.circuit_breaker_hit, excluded.circuit_breaker_hit),
		updated_at_utc = excluded.updated_at_utc;
	`
	breakerInt := 0
	if breakerTripped {
		breakerInt = 1
	}

	_, err := r.db.conn.ExecContext(
		ctx,
		query,
		normMode,
		epochDay,
		sessionStartEquity.String(),
		realizedEquity.String(),
		breakerInt,
		time.Now().UTC().Format(time.RFC3339Nano),
	)
	if err != nil {
		return fmt.Errorf("storage: failed to save daily state for mode %s: %w", normMode, err)
	}
	if normMode == "DRY_RUN" {
		_ = r.SaveDailyState(ctx, epochDay, sessionStartEquity, realizedEquity, breakerTripped)
	}
	return nil
}

func (r *SQLiteRepository) GetDailyStateForMode(
	ctx context.Context,
	mode string,
	epochDay int64,
) (sessionStartEquity, realizedEquity decimal.Decimal, breakerTripped bool, found bool, err error) {
	normMode := normalizeDailyStateMode(mode)
	query := `
	SELECT session_start_equity, realized_equity, circuit_breaker_hit
	FROM account_daily_state_by_mode
	WHERE mode = ? AND epoch_day_utc = ?;
	`
	row := r.db.conn.QueryRowContext(ctx, query, normMode, epochDay)

	var startStr, realStr string
	var breakerInt int
	if err := row.Scan(&startStr, &realStr, &breakerInt); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			if normMode == "DRY_RUN" {
				return r.GetDailyState(ctx, epochDay)
			}
			return decimal.Zero, decimal.Zero, false, false, nil
		}
		return decimal.Zero, decimal.Zero, false, false, fmt.Errorf("storage: failed to query daily state for mode %s: %w", normMode, err)
	}

	startDec, err := decimal.NewFromString(startStr)
	if err != nil {
		return decimal.Zero, decimal.Zero, false, false, fmt.Errorf("storage: corrupt start equity: %w", err)
	}
	realDec, err := decimal.NewFromString(realStr)
	if err != nil {
		return decimal.Zero, decimal.Zero, false, false, fmt.Errorf("storage: corrupt realized equity: %w", err)
	}
	return startDec, realDec, breakerInt == 1, true, nil
}

// SavePeakStateForMode persists the running high-water mark equity and latched peak drawdown kill-switch state
// monotonically so stale out-of-order writers can never lower peak_equity or unlatch peak_breaker_hit.
func (r *SQLiteRepository) SavePeakStateForMode(
	ctx context.Context,
	mode string,
	peakEquity decimal.Decimal,
	breakerTripped bool,
) error {
	r.peakMu.Lock()
	defer r.peakMu.Unlock()

	normMode := normalizeDailyStateMode(mode)
	tx, err := r.db.conn.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("storage: failed to begin peak state tx for mode %s: %w", normMode, err)
	}
	defer func() { _ = tx.Rollback() }()

	finalPeak := peakEquity
	finalHit := breakerTripped

	var existingPeakStr string
	var existingHitInt int
	err = tx.QueryRowContext(
		ctx,
		`SELECT peak_equity, peak_breaker_hit FROM account_peak_state_by_mode WHERE mode = ?;`,
		normMode,
	).Scan(&existingPeakStr, &existingHitInt)
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return fmt.Errorf("storage: failed to query existing peak state for mode %s: %w", normMode, err)
	}
	if err == nil {
		if existingPeak, parseErr := decimal.NewFromString(existingPeakStr); parseErr == nil && existingPeak.GreaterThan(finalPeak) {
			finalPeak = existingPeak
		}
		if existingHitInt == 1 {
			finalHit = true
		}
	}

	breakerInt := 0
	if finalHit {
		breakerInt = 1
	}
	query := `
	INSERT INTO account_peak_state_by_mode (
		mode, peak_equity, peak_breaker_hit, updated_at_utc
	) VALUES (?, ?, ?, ?)
	ON CONFLICT(mode) DO UPDATE SET
		peak_equity = excluded.peak_equity,
		peak_breaker_hit = excluded.peak_breaker_hit,
		updated_at_utc = excluded.updated_at_utc;
	`
	if _, err := tx.ExecContext(
		ctx, query,
		normMode,
		finalPeak.String(),
		breakerInt,
		time.Now().UTC().Format(time.RFC3339Nano),
	); err != nil {
		return fmt.Errorf("storage: failed to save peak state for mode %s: %w", normMode, err)
	}
	if err := tx.Commit(); err != nil {
		return fmt.Errorf("storage: failed to commit peak state for mode %s: %w", normMode, err)
	}
	return nil
}

// ResetPeakStateForMode explicitly clears the persisted high-water mark equity and latched peak drawdown kill-switch
// (intended strictly for manual RESET_PEAK_EQUITY_ON_BOOT=true operator resets).
func (r *SQLiteRepository) ResetPeakStateForMode(ctx context.Context, mode string) error {
	r.peakMu.Lock()
	defer r.peakMu.Unlock()

	normMode := normalizeDailyStateMode(mode)
	query := `
	INSERT INTO account_peak_state_by_mode (
		mode, peak_equity, peak_breaker_hit, updated_at_utc
	) VALUES (?, ?, ?, ?)
	ON CONFLICT(mode) DO UPDATE SET
		peak_equity = excluded.peak_equity,
		peak_breaker_hit = excluded.peak_breaker_hit,
		updated_at_utc = excluded.updated_at_utc;
	`
	if _, err := r.db.conn.ExecContext(
		ctx, query,
		normMode,
		decimal.Zero.String(),
		0,
		time.Now().UTC().Format(time.RFC3339Nano),
	); err != nil {
		return fmt.Errorf("storage: failed to reset peak state for mode %s: %w", normMode, err)
	}
	return nil
}

// GetPeakStateForMode recovers the persisted high-water mark equity and latched peak kill-switch flag.
func (r *SQLiteRepository) GetPeakStateForMode(
	ctx context.Context,
	mode string,
) (peakEquity decimal.Decimal, breakerTripped bool, found bool, err error) {
	normMode := normalizeDailyStateMode(mode)
	query := `
	SELECT peak_equity, peak_breaker_hit
	FROM account_peak_state_by_mode
	WHERE mode = ?;
	`
	row := r.db.conn.QueryRowContext(ctx, query, normMode)
	var peakStr string
	var hitInt int
	if err := row.Scan(&peakStr, &hitInt); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return decimal.Zero, false, false, nil
		}
		return decimal.Zero, false, false, fmt.Errorf("storage: failed to query peak state for mode %s: %w", normMode, err)
	}
	peakDec, err := decimal.NewFromString(peakStr)
	if err != nil {
		return decimal.Zero, false, false, fmt.Errorf("storage: corrupt peak equity for mode %s: %w", normMode, err)
	}
	return peakDec, hitInt == 1, true, nil
}

func (r *SQLiteRepository) SaveWeeklyStateForMode(
	ctx context.Context,
	mode string,
	weekStartEpochDay int64,
	weekStartEquity, realizedEquity decimal.Decimal,
	breakerTripped bool,
) error {
	normMode := normalizeDailyStateMode(mode)
	query := `
	INSERT INTO account_weekly_state_by_mode (
		mode, week_start_epoch_day, week_start_equity, realized_equity, weekly_breaker_hit, updated_at_utc
	) VALUES (?, ?, ?, ?, ?, ?)
	ON CONFLICT(mode, week_start_epoch_day) DO UPDATE SET
		realized_equity = excluded.realized_equity,
		weekly_breaker_hit = MAX(account_weekly_state_by_mode.weekly_breaker_hit, excluded.weekly_breaker_hit),
		updated_at_utc = excluded.updated_at_utc;
	`
	breakerInt := 0
	if breakerTripped {
		breakerInt = 1
	}
	if _, err := r.db.conn.ExecContext(
		ctx,
		query,
		normMode,
		weekStartEpochDay,
		weekStartEquity.String(),
		realizedEquity.String(),
		breakerInt,
		time.Now().UTC().Format(time.RFC3339Nano),
	); err != nil {
		return fmt.Errorf("storage: failed to save weekly state for mode %s: %w", normMode, err)
	}
	return nil
}

func (r *SQLiteRepository) GetWeeklyStateForMode(
	ctx context.Context,
	mode string,
	weekStartEpochDay int64,
) (weekStartEquity, realizedEquity decimal.Decimal, breakerTripped bool, found bool, err error) {
	normMode := normalizeDailyStateMode(mode)
	query := `
	SELECT week_start_equity, realized_equity, weekly_breaker_hit
	FROM account_weekly_state_by_mode
	WHERE mode = ? AND week_start_epoch_day = ?;
	`
	row := r.db.conn.QueryRowContext(ctx, query, normMode, weekStartEpochDay)

	var startStr, realStr string
	var breakerInt int
	if err := row.Scan(&startStr, &realStr, &breakerInt); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return decimal.Zero, decimal.Zero, false, false, nil
		}
		return decimal.Zero, decimal.Zero, false, false, fmt.Errorf("storage: failed to query weekly state for mode %s: %w", normMode, err)
	}
	startDec, err := decimal.NewFromString(startStr)
	if err != nil {
		return decimal.Zero, decimal.Zero, false, false, fmt.Errorf("storage: corrupt weekly start equity: %w", err)
	}
	realDec, err := decimal.NewFromString(realStr)
	if err != nil {
		return decimal.Zero, decimal.Zero, false, false, fmt.Errorf("storage: corrupt weekly realized equity: %w", err)
	}
	return startDec, realDec, breakerInt == 1, true, nil
}

func (r *SQLiteRepository) GetEarliestDailyStartEquitySinceForMode(
	ctx context.Context,
	mode string,
	minEpochDay int64,
) (sessionStartEquity decimal.Decimal, found bool, err error) {
	normMode := normalizeDailyStateMode(mode)
	query := `
	SELECT session_start_equity
	FROM account_daily_state_by_mode
	WHERE mode = ? AND epoch_day_utc >= ?
	ORDER BY epoch_day_utc ASC
	LIMIT 1;
	`
	var startStr string
	if err := r.db.conn.QueryRowContext(ctx, query, normMode, minEpochDay).Scan(&startStr); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return decimal.Zero, false, nil
		}
		return decimal.Zero, false, fmt.Errorf("storage: failed earliest daily state for mode %s: %w", normMode, err)
	}
	startDec, err := decimal.NewFromString(startStr)
	if err != nil {
		return decimal.Zero, false, fmt.Errorf("storage: corrupt earliest daily equity: %w", err)
	}
	return startDec, true, nil
}

func (r *SQLiteRepository) GetLatestDailyStateForMode(
	ctx context.Context,
	mode string,
) (sessionStartEquity, realizedEquity decimal.Decimal, breakerTripped bool, epochDay int64, found bool, err error) {
	normMode := normalizeDailyStateMode(mode)
	query := `
	SELECT epoch_day_utc, session_start_equity, realized_equity, circuit_breaker_hit
	FROM account_daily_state_by_mode
	WHERE mode = ?
	ORDER BY epoch_day_utc DESC
	LIMIT 1;
	`
	row := r.db.conn.QueryRowContext(ctx, query, normMode)

	var startStr, realStr string
	var breakerInt int
	var epDay int64
	if err := row.Scan(&epDay, &startStr, &realStr, &breakerInt); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			if normMode == "DRY_RUN" {
				return r.GetLatestDailyState(ctx)
			}
			return decimal.Zero, decimal.Zero, false, 0, false, nil
		}
		return decimal.Zero, decimal.Zero, false, 0, false, fmt.Errorf("storage: failed to query latest daily state for mode %s: %w", normMode, err)
	}

	startDec, err := decimal.NewFromString(startStr)
	if err != nil {
		return decimal.Zero, decimal.Zero, false, 0, false, fmt.Errorf("storage: corrupt start equity: %w", err)
	}
	realDec, err := decimal.NewFromString(realStr)
	if err != nil {
		return decimal.Zero, decimal.Zero, false, 0, false, fmt.Errorf("storage: corrupt realized equity: %w", err)
	}
	return startDec, realDec, breakerInt == 1, epDay, true, nil
}

func resolveRepoStrategyID(strategyID ...string) string {
	if len(strategyID) > 0 {
		if trimmed := strings.TrimSpace(strategyID[0]); trimmed != "" {
			return trimmed
		}
	}
	return "UNKNOWN"
}

func (r *SQLiteRepository) LogTrade(
	ctx context.Context,
	clientOrderID, symbol, side string,
	qty, entryPrice, exitPrice, slPrice, tpPrice, netPnL decimal.Decimal,
	exitReason string,
	openedAt, closedAt time.Time,
	mae, mfe float64,
	signalAuditID int64,
	strategyID ...string,
) error {
	return r.LogTradeForMode(
		ctx, "", clientOrderID, symbol, side,
		qty, entryPrice, exitPrice, slPrice, tpPrice, netPnL,
		exitReason, openedAt, closedAt, mae, mfe, signalAuditID, strategyID...,
	)
}

// SaveDailyOrderCountForMode persists the UTC-day entry order counter monotonically per execution mode.
func (r *SQLiteRepository) SaveDailyOrderCountForMode(ctx context.Context, mode string, epochDay int64, count int) error {
	if epochDay <= 0 {
		return nil
	}
	if count < 0 {
		count = 0
	}
	normMode := normalizeDailyStateMode(mode)
	query := `
	INSERT INTO daily_order_counters_by_mode (
		mode, epoch_day_utc, orders_submitted, updated_at_utc
	) VALUES (?, ?, ?, ?)
	ON CONFLICT(mode, epoch_day_utc) DO UPDATE SET
		orders_submitted = MAX(daily_order_counters_by_mode.orders_submitted, excluded.orders_submitted),
		updated_at_utc = excluded.updated_at_utc;
	`
	if _, err := r.db.conn.ExecContext(ctx, query, normMode, epochDay, count, time.Now().UTC().Format(time.RFC3339Nano)); err != nil {
		return fmt.Errorf("storage: failed to save daily order count for mode %s: %w", normMode, err)
	}
	return nil
}

// GetDailyOrderCountForMode retrieves the persisted UTC-day entry order counter for mode.
func (r *SQLiteRepository) GetDailyOrderCountForMode(ctx context.Context, mode string, epochDay int64) (int, error) {
	if epochDay <= 0 {
		return 0, nil
	}
	normMode := normalizeDailyStateMode(mode)
	var count int
	err := r.db.conn.QueryRowContext(
		ctx,
		`SELECT orders_submitted FROM daily_order_counters_by_mode WHERE mode = ? AND epoch_day_utc = ?;`,
		normMode, epochDay,
	).Scan(&count)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return 0, nil
		}
		return 0, fmt.Errorf("storage: failed to query daily order count for mode %s: %w", normMode, err)
	}
	return count, nil
}

// LogTradeForMode records a closed trade tagged with its execution mode (DRY_RUN or LIVE) for mode-isolated lookups.
func (r *SQLiteRepository) LogTradeForMode(
	ctx context.Context,
	mode, clientOrderID, symbol, side string,
	qty, entryPrice, exitPrice, slPrice, tpPrice, netPnL decimal.Decimal,
	exitReason string,
	openedAt, closedAt time.Time,
	mae, mfe float64,
	signalAuditID int64,
	strategyID ...string,
) error {
	return r.LogTradeRecord(ctx, TradeLedgerRecord{
		Mode:          mode,
		ClientOrderID: clientOrderID,
		Symbol:        symbol,
		Side:          side,
		StrategyID:    resolveRepoStrategyID(strategyID...),
		Qty:           qty,
		EntryPrice:    entryPrice,
		ExitPrice:     exitPrice,
		SLPrice:       slPrice,
		TPPrice:       tpPrice,
		NetPnL:        netPnL,
		ExitReason:    exitReason,
		OpenedAt:      openedAt,
		ClosedAt:      closedAt,
		MAE:           mae,
		MFE:           mfe,
		SignalAuditID: signalAuditID,
	})
}

// LogTradeRecord persists a closed trade row including its SHA-256 strategy config fingerprint.
func (r *SQLiteRepository) LogTradeRecord(ctx context.Context, rec TradeLedgerRecord) error {
	normMode := ""
	if strings.TrimSpace(rec.Mode) != "" {
		normMode = normalizeDailyStateMode(rec.Mode)
	}
	stratID := resolveRepoStrategyID(rec.StrategyID)
	cfgHash := strings.TrimSpace(rec.ConfigHash)
	query := `
	INSERT INTO trade_ledger (
		client_order_id, mode, symbol, side, strategy_id, qty, entry_price, exit_price,
		sl_price_initial, tp_price_initial, net_pnl_usdt, mae_pct, mfe_pct,
		exit_reason, opened_at_utc, closed_at_utc, signal_audit_id, config_hash
	) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
	ON CONFLICT(client_order_id) DO UPDATE SET
		mode = CASE WHEN excluded.mode != '' THEN excluded.mode ELSE trade_ledger.mode END,
		strategy_id = CASE WHEN excluded.strategy_id != '' THEN excluded.strategy_id ELSE trade_ledger.strategy_id END,
		exit_price = excluded.exit_price,
		net_pnl_usdt = excluded.net_pnl_usdt,
		mae_pct = excluded.mae_pct,
		mfe_pct = excluded.mfe_pct,
		exit_reason = excluded.exit_reason,
		closed_at_utc = excluded.closed_at_utc,
		signal_audit_id = CASE WHEN trade_ledger.signal_audit_id = 0 THEN excluded.signal_audit_id ELSE trade_ledger.signal_audit_id END,
		config_hash = CASE WHEN excluded.config_hash != '' THEN excluded.config_hash ELSE trade_ledger.config_hash END;
	`
	_, err := r.db.conn.ExecContext(
		ctx,
		query,
		rec.ClientOrderID,
		normMode,
		rec.Symbol,
		rec.Side,
		stratID,
		rec.Qty.String(),
		rec.EntryPrice.String(),
		rec.ExitPrice.String(),
		rec.SLPrice.String(),
		rec.TPPrice.String(),
		rec.NetPnL.String(),
		rec.MAE,
		rec.MFE,
		rec.ExitReason,
		formatSQLiteTime(rec.OpenedAt),
		formatSQLiteTime(rec.ClosedAt),
		rec.SignalAuditID,
		cfgHash,
	)
	if err != nil {
		return fmt.Errorf("storage: failed to log trade: %w", err)
	}
	return nil
}

// RecordDryRunTradeCloseTx atomically records the closed trade ledger row, deletes the dry-run open position,
// and updates daily/weekly risk state inside one SQLite transaction.
func (r *SQLiteRepository) RecordDryRunTradeCloseTx(ctx context.Context, p DryRunTradeCloseParams) error {
	if strings.TrimSpace(p.ClientOrderID) == "" {
		return fmt.Errorf("storage: RecordDryRunTradeCloseTx requires non-empty clientOrderID")
	}
	tx, err := r.db.conn.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("storage: failed to begin dry-run close tx: %w", err)
	}
	defer func() { _ = tx.Rollback() }()

	stratID := resolveRepoStrategyID(p.StrategyID)
	ledgerSQL := `
	INSERT INTO trade_ledger (
		client_order_id, mode, symbol, side, strategy_id, qty, entry_price, exit_price,
		sl_price_initial, tp_price_initial, net_pnl_usdt, mae_pct, mfe_pct,
		exit_reason, opened_at_utc, closed_at_utc, signal_audit_id, config_hash
	) VALUES (?, 'DRY_RUN', ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
	ON CONFLICT(client_order_id) DO UPDATE SET
		mode = 'DRY_RUN',
		strategy_id = CASE WHEN excluded.strategy_id != '' THEN excluded.strategy_id ELSE trade_ledger.strategy_id END,
		exit_price = excluded.exit_price,
		net_pnl_usdt = excluded.net_pnl_usdt,
		mae_pct = excluded.mae_pct,
		mfe_pct = excluded.mfe_pct,
		exit_reason = excluded.exit_reason,
		closed_at_utc = excluded.closed_at_utc,
		signal_audit_id = CASE WHEN trade_ledger.signal_audit_id = 0 THEN excluded.signal_audit_id ELSE trade_ledger.signal_audit_id END,
		config_hash = CASE WHEN excluded.config_hash != '' THEN excluded.config_hash ELSE trade_ledger.config_hash END;
	`
	if _, err := tx.ExecContext(
		ctx, ledgerSQL,
		p.ClientOrderID, p.Symbol, p.Side, stratID,
		p.Qty.String(), p.EntryPrice.String(), p.ExitPrice.String(),
		p.SLPrice.String(), p.TPPrice.String(), p.NetPnL.String(),
		p.MAE, p.MFE, p.ExitReason,
		formatSQLiteTime(p.OpenedAt), formatSQLiteTime(p.ClosedAt), p.SignalAuditID, strings.TrimSpace(p.ConfigHash),
	); err != nil {
		return fmt.Errorf("storage: atomic close ledger upsert failed: %w", err)
	}

	if _, err := tx.ExecContext(
		ctx,
		`DELETE FROM dryrun_open_positions WHERE client_order_id = ? OR (symbol = ? AND client_order_id = '')`,
		p.ClientOrderID, p.Symbol,
	); err != nil {
		return fmt.Errorf("storage: atomic close delete open position failed: %w", err)
	}

	nowStr := time.Now().UTC().Format(time.RFC3339Nano)
	if p.UpdateRiskStates && p.EpochDay > 0 && p.SessionStartEquity.GreaterThan(decimal.Zero) {
		breakerInt := 0
		if p.DailyBreakerHit {
			breakerInt = 1
		}
		dailySQL := `
		INSERT INTO account_daily_state_by_mode (
			mode, epoch_day_utc, session_start_equity, realized_equity, circuit_breaker_hit, updated_at_utc
		) VALUES ('DRY_RUN', ?, ?, ?, ?, ?)
		ON CONFLICT(mode, epoch_day_utc) DO UPDATE SET
			realized_equity = excluded.realized_equity,
			circuit_breaker_hit = MAX(account_daily_state_by_mode.circuit_breaker_hit, excluded.circuit_breaker_hit),
			updated_at_utc = excluded.updated_at_utc;
		`
		if _, err := tx.ExecContext(ctx, dailySQL, p.EpochDay, p.SessionStartEquity.String(), p.PureRealizedEquity.String(), breakerInt, nowStr); err != nil {
			return fmt.Errorf("storage: atomic close daily state upsert failed: %w", err)
		}
	}

	if p.UpdateRiskStates && p.WeekStartEpochDay > 0 && p.WeekStartEquity.GreaterThan(decimal.Zero) {
		wBreakerInt := 0
		if p.WeeklyBreakerHit {
			wBreakerInt = 1
		}
		weeklySQL := `
		INSERT INTO account_weekly_state_by_mode (
			mode, week_start_epoch_day, week_start_equity, realized_equity, weekly_breaker_hit, updated_at_utc
		) VALUES ('DRY_RUN', ?, ?, ?, ?, ?)
		ON CONFLICT(mode, week_start_epoch_day) DO UPDATE SET
			realized_equity = excluded.realized_equity,
			weekly_breaker_hit = MAX(account_weekly_state_by_mode.weekly_breaker_hit, excluded.weekly_breaker_hit),
			updated_at_utc = excluded.updated_at_utc;
		`
		if _, err := tx.ExecContext(ctx, weeklySQL, p.WeekStartEpochDay, p.WeekStartEquity.String(), p.PureRealizedEquity.String(), wBreakerInt, nowStr); err != nil {
			return fmt.Errorf("storage: atomic close weekly state upsert failed: %w", err)
		}
	}

	if err := tx.Commit(); err != nil {
		return fmt.Errorf("storage: atomic close commit failed: %w", err)
	}
	return nil
}

// VacuumInto creates a consistent online SQLite backup snapshot at destPath using VACUUM INTO.
func (r *SQLiteRepository) VacuumInto(ctx context.Context, destPath string) error {
	trimmed := strings.TrimSpace(destPath)
	if trimmed == "" {
		return fmt.Errorf("storage: VacuumInto requires non-empty destPath")
	}
	escaped := strings.ReplaceAll(trimmed, "'", "''")
	if _, err := r.db.conn.ExecContext(ctx, fmt.Sprintf("VACUUM INTO '%s'", escaped)); err != nil {
		return fmt.Errorf("storage: VACUUM INTO %q failed: %w", trimmed, err)
	}
	return nil
}

func (r *SQLiteRepository) LogSignalAudit(
	ctx context.Context,
	candleOpenTime time.Time,
	symbol, side string,
	closePrice, ema200, sessionVwap, atr14, barDeltaZScore, oiDeltaPct, fundingRate, spreadPct, rvol, impulseATRMult, limitPrice, slPrice, tpPrice float64,
	decision, rejectReason, rejectSubReason string,
	strategyID ...string,
) (int64, error) {
	return r.LogSignalAuditForMode(
		ctx, "", candleOpenTime, symbol, side,
		closePrice, ema200, sessionVwap, atr14, barDeltaZScore, oiDeltaPct, fundingRate, spreadPct, rvol, impulseATRMult, limitPrice, slPrice, tpPrice,
		decision, rejectReason, rejectSubReason, strategyID...,
	)
}

// LogSignalAuditForMode records a signal evaluation tagged with its execution mode (DRY_RUN or LIVE).
func (r *SQLiteRepository) LogSignalAuditForMode(
	ctx context.Context,
	mode string,
	candleOpenTime time.Time,
	symbol, side string,
	closePrice, ema200, sessionVwap, atr14, barDeltaZScore, oiDeltaPct, fundingRate, spreadPct, rvol, impulseATRMult, limitPrice, slPrice, tpPrice float64,
	decision, rejectReason, rejectSubReason string,
	strategyID ...string,
) (int64, error) {
	normMode := ""
	if strings.TrimSpace(mode) != "" {
		normMode = normalizeDailyStateMode(mode)
	}
	stratID := resolveRepoStrategyID(strategyID...)
	query := `
	INSERT INTO signal_audit_log (
		mode, candle_open_time_utc, symbol, side, strategy_id, close_price, ema200, session_vwap,
		atr14, bar_delta_zscore, oi_delta_pct, funding_rate, spread_pct, rvol, impulse_atr_mult,
		limit_price, sl_price, tp_price, decision, reject_reason_code, reject_sub_reason, created_at_utc
	) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?);
	`
	res, err := r.db.conn.ExecContext(
		ctx,
		query,
		normMode,
		formatSQLiteTime(candleOpenTime),
		symbol,
		side,
		stratID,
		finiteOrZero(closePrice),
		finiteOrZero(ema200),
		finiteOrZero(sessionVwap),
		finiteOrZero(atr14),
		finiteOrZero(barDeltaZScore),
		finiteOrZero(oiDeltaPct),
		finiteOrZero(fundingRate),
		finiteOrZero(spreadPct),
		finiteOrZero(rvol),
		finiteOrZero(impulseATRMult),
		finiteOrZero(limitPrice),
		finiteOrZero(slPrice),
		finiteOrZero(tpPrice),
		decision,
		rejectReason,
		rejectSubReason,
		formatSQLiteTime(time.Now()),
	)
	if err != nil {
		return 0, fmt.Errorf("storage: failed to log signal audit: %w", err)
	}
	id, err := res.LastInsertId()
	if err != nil {
		return 0, nil
	}
	return id, nil
}

func finiteOrZero(v float64) float64 {
	if math.IsNaN(v) || math.IsInf(v, 0) {
		return 0
	}
	return v
}

// PruneOldSignalAuditLogs menghapus log sinyal REJECT yang lebih tua dari olderThanDays (default 7 hari).
// Sinyal APPROVE/APPROVED dan trade_ledger tidak pernah dihapus untuk menjaga integritas audit.
func (r *SQLiteRepository) PruneOldSignalAuditLogs(ctx context.Context, olderThanDays int) (int64, error) {
	if olderThanDays <= 0 {
		olderThanDays = 7
	}
	cutoff := formatSQLiteTime(time.Now().UTC().AddDate(0, 0, -olderThanDays))
	query := `
	DELETE FROM signal_audit_log
	WHERE decision IN ('REJECT', 'REJECTED')
	  AND created_at_utc < ?;
	`
	res, err := r.db.conn.ExecContext(ctx, query, cutoff)
	if err != nil {
		return 0, fmt.Errorf("storage: failed to prune old signal audit logs: %w", err)
	}
	rowsAffected, _ := res.RowsAffected()
	return rowsAffected, nil
}

// SaveDryRunPosition menyimpan atau memperbarui posisi virtual dry-run ke SQLite agar tahan restart
func (r *SQLiteRepository) SaveDryRunPosition(ctx context.Context, pos StoredDryRunPosition) error {
	stratID := resolveRepoStrategyID(pos.StrategyID)
	query := `
	INSERT INTO dryrun_open_positions (
		client_order_id, symbol, side, strategy_id, qty, initial_qty, entry_price, entry_fee,
		current_sl_price, initial_sl_price, tp_price, tp1_price, is_tp1_hit, atr_at_entry, last_mark_price,
		mark_updated_at_utc, opened_at_utc, is_breakeven_moved, protection_tier,
		signal_audit_id, max_mae, max_mfe, peak_price, funding_paid, last_funding_epoch
	) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
	ON CONFLICT(client_order_id) DO UPDATE SET
		strategy_id = excluded.strategy_id,
		qty = excluded.qty,
		initial_qty = excluded.initial_qty,
		entry_price = excluded.entry_price,
		entry_fee = excluded.entry_fee,
		tp1_price = excluded.tp1_price,
		is_tp1_hit = excluded.is_tp1_hit,
		current_sl_price = excluded.current_sl_price,
		initial_sl_price = CASE WHEN dryrun_open_positions.initial_sl_price = '' THEN excluded.initial_sl_price ELSE dryrun_open_positions.initial_sl_price END,
		last_mark_price = excluded.last_mark_price,
		mark_updated_at_utc = excluded.mark_updated_at_utc,
		is_breakeven_moved = excluded.is_breakeven_moved,
		protection_tier = excluded.protection_tier,
		signal_audit_id = CASE WHEN excluded.signal_audit_id > 0 THEN excluded.signal_audit_id ELSE dryrun_open_positions.signal_audit_id END,
		max_mae = excluded.max_mae,
		max_mfe = excluded.max_mfe,
		peak_price = excluded.peak_price,
		funding_paid = excluded.funding_paid,
		last_funding_epoch = excluded.last_funding_epoch;
	`
	beInt := 0
	if pos.IsBreakEvenMoved {
		beInt = 1
	}
	tpHitInt := 0
	if pos.IsTP1Hit {
		tpHitInt = 1
	}

	markTime := formatSQLiteTime(pos.MarkUpdatedAt)
	if pos.MarkUpdatedAt.IsZero() {
		markTime = formatSQLiteTime(time.Now())
	}
	openTime := formatSQLiteTime(pos.OpenedAt)
	if pos.OpenedAt.IsZero() {
		openTime = formatSQLiteTime(time.Now())
	}

	initQtyStr := pos.InitialQty.String()
	if pos.InitialQty.IsZero() {
		initQtyStr = pos.Qty.String()
	}

	initSLStr := pos.InitialSLPrice.String()
	if pos.InitialSLPrice.IsZero() {
		initSLStr = pos.CurrentSLPrice.String()
	}

	peakStr := pos.PeakPrice.String()
	if pos.PeakPrice.IsZero() {
		peakStr = pos.EntryPrice.String()
	}

	_, err := r.db.conn.ExecContext(
		ctx,
		query,
		pos.ClientOrderID,
		pos.Symbol,
		pos.Side,
		stratID,
		pos.Qty.String(),
		initQtyStr,
		pos.EntryPrice.String(),
		pos.EntryFee.String(),
		pos.CurrentSLPrice.String(),
		initSLStr,
		pos.TPPrice.String(),
		pos.TP1Price.String(),
		tpHitInt,
		pos.ATRAtEntry.String(),
		pos.LastMarkPrice.String(),
		markTime,
		openTime,
		beInt,
		pos.ProtectionTier,
		pos.SignalAuditID,
		pos.MaxMAE,
		pos.MaxMFE,
		peakStr,
		pos.FundingPaid.String(),
		pos.LastFundingEpoch,
	)
	if err != nil {
		return fmt.Errorf("storage: failed to save dry-run position %s (%s): %w", pos.Symbol, pos.ClientOrderID, err)
	}
	return nil
}

// DeleteDryRunPosition menghapus posisi virtual dry-run dari database setelah posisi ditutup
func (r *SQLiteRepository) DeleteDryRunPosition(ctx context.Context, clientOrderIDOrSymbol string) error {
	query := `DELETE FROM dryrun_open_positions WHERE client_order_id = ? OR symbol = ?;`
	_, err := r.db.conn.ExecContext(ctx, query, clientOrderIDOrSymbol, clientOrderIDOrSymbol)
	if err != nil {
		return fmt.Errorf("storage: failed to delete dry-run position %s: %w", clientOrderIDOrSymbol, err)
	}
	return nil
}

// GetAllDryRunPositions mengambil seluruh posisi terbuka yang tersimpan saat startup bot
func (r *SQLiteRepository) GetAllDryRunPositions(ctx context.Context) ([]StoredDryRunPosition, error) {
	query := `
	SELECT symbol, client_order_id, side, COALESCE(strategy_id, 'UNKNOWN'), qty, initial_qty, entry_price, entry_fee,
	       current_sl_price, initial_sl_price, tp_price, tp1_price, is_tp1_hit, atr_at_entry, last_mark_price,
	       mark_updated_at_utc, opened_at_utc, is_breakeven_moved, protection_tier,
	       signal_audit_id, max_mae, max_mfe, peak_price, funding_paid, last_funding_epoch
	FROM dryrun_open_positions;
	`
	rows, err := r.db.conn.QueryContext(ctx, query)
	if err != nil {
		return nil, fmt.Errorf("storage: failed to query dry-run positions: %w", err)
	}
	defer func() { _ = rows.Close() }()

	var results []StoredDryRunPosition
	for rows.Next() {
		var p StoredDryRunPosition
		var qtyStr, initQtyStr, entryStr, feeStr, slStr, initSLStr, tpStr, tp1Str, atrStr, markStr, peakStr, fundingStr string
		var markTimeStr, openTimeStr string
		var beInt, tpHitInt int

		err := rows.Scan(
			&p.Symbol,
			&p.ClientOrderID,
			&p.Side,
			&p.StrategyID,
			&qtyStr,
			&initQtyStr,
			&entryStr,
			&feeStr,
			&slStr,
			&initSLStr,
			&tpStr,
			&tp1Str,
			&tpHitInt,
			&atrStr,
			&markStr,
			&markTimeStr,
			&openTimeStr,
			&beInt,
			&p.ProtectionTier,
			&p.SignalAuditID,
			&p.MaxMAE,
			&p.MaxMFE,
			&peakStr,
			&fundingStr,
			&p.LastFundingEpoch,
		)
		if err != nil {
			return nil, fmt.Errorf("storage: failed to scan dry-run position: %w", err)
		}

		var parseErr error
		if p.Qty, parseErr = parseDecimalRequired(qtyStr, "Qty", p.Symbol); parseErr != nil {
			return nil, parseErr
		}
		if p.InitialQty, parseErr = parseDecimalOptional(initQtyStr, p.Qty, "InitialQty", p.Symbol); parseErr != nil {
			return nil, parseErr
		}
		if p.InitialQty.IsZero() {
			p.InitialQty = p.Qty
		}
		if p.EntryPrice, parseErr = parseDecimalRequired(entryStr, "EntryPrice", p.Symbol); parseErr != nil {
			return nil, parseErr
		}
		if p.EntryFee, parseErr = parseDecimalOptional(feeStr, decimal.Zero, "EntryFee", p.Symbol); parseErr != nil {
			return nil, parseErr
		}
		if p.CurrentSLPrice, parseErr = parseDecimalRequired(slStr, "CurrentSLPrice", p.Symbol); parseErr != nil {
			return nil, parseErr
		}
		if p.InitialSLPrice, parseErr = parseDecimalOptional(initSLStr, p.CurrentSLPrice, "InitialSLPrice", p.Symbol); parseErr != nil {
			return nil, parseErr
		}
		if p.InitialSLPrice.IsZero() {
			p.InitialSLPrice = p.CurrentSLPrice
		}
		if p.TPPrice, parseErr = parseDecimalOptional(tpStr, decimal.Zero, "TPPrice", p.Symbol); parseErr != nil {
			return nil, parseErr
		}
		if p.TP1Price, parseErr = parseDecimalOptional(tp1Str, decimal.Zero, "TP1Price", p.Symbol); parseErr != nil {
			return nil, parseErr
		}
		p.IsTP1Hit = (tpHitInt == 1)
		if p.ATRAtEntry, parseErr = parseDecimalOptional(atrStr, decimal.Zero, "ATRAtEntry", p.Symbol); parseErr != nil {
			return nil, parseErr
		}
		if p.LastMarkPrice, parseErr = parseDecimalOptional(markStr, p.EntryPrice, "LastMarkPrice", p.Symbol); parseErr != nil {
			return nil, parseErr
		}
		p.IsBreakEvenMoved = (beInt == 1)
		if p.PeakPrice, parseErr = parseDecimalOptional(peakStr, p.EntryPrice, "PeakPrice", p.Symbol); parseErr != nil {
			return nil, parseErr
		}
		if p.PeakPrice.IsZero() {
			p.PeakPrice = p.EntryPrice
		}
		if p.FundingPaid, parseErr = parseDecimalOptional(fundingStr, decimal.Zero, "FundingPaid", p.Symbol); parseErr != nil {
			return nil, parseErr
		}

		if t, err := time.Parse(time.RFC3339Nano, markTimeStr); err == nil {
			p.MarkUpdatedAt = t
		} else if t, err := time.Parse(time.RFC3339, markTimeStr); err == nil {
			p.MarkUpdatedAt = t
		}

		if t, err := time.Parse(time.RFC3339Nano, openTimeStr); err == nil {
			p.OpenedAt = t
		} else if t, err := time.Parse(time.RFC3339, openTimeStr); err == nil {
			p.OpenedAt = t
		}

		results = append(results, p)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("storage: error iterating dry-run positions: %w", err)
	}
	return results, nil
}

func parseDecimalRequired(valStr, fieldName, sym string) (decimal.Decimal, error) {
	if strings.TrimSpace(valStr) == "" {
		return decimal.Zero, fmt.Errorf("storage: empty required decimal %s for %s", fieldName, sym)
	}
	d, err := decimal.NewFromString(valStr)
	if err != nil {
		return decimal.Zero, fmt.Errorf("storage: corrupt decimal %s '%s' for %s: %w", fieldName, valStr, sym, err)
	}
	return d, nil
}

func parseDecimalOptional(valStr string, fallback decimal.Decimal, fieldName, sym string) (decimal.Decimal, error) {
	if strings.TrimSpace(valStr) == "" {
		return fallback, nil
	}
	d, err := decimal.NewFromString(valStr)
	if err != nil {
		return decimal.Zero, fmt.Errorf("storage: corrupt optional decimal %s '%s' for %s: %w", fieldName, valStr, sym, err)
	}
	return d, nil
}

// GetRecentExits mengambil record penutupan posisi terakhir untuk tiap simbol sejak waktu 'since'.
// Mengabaikan PARTIAL_TAKE_PROFIT agar hanya penutupan posisi penuh (SL, full TP, time stop, dsb) yang memicu cooldown.
func (r *SQLiteRepository) GetRecentExits(ctx context.Context, since time.Time) (map[string]RecentExitRecord, error) {
	return r.GetRecentExitsForMode(ctx, "", since)
}

// GetRecentExitsForMode mengambil record penutupan posisi terakhir untuk tiap simbol sejak waktu 'since',
// terisolasi ke mode ('DRY_RUN' / 'LIVE') bila diisi dan selalu mengabaikan baris PARTIAL_TAKE_PROFIT pada outer join.
func (r *SQLiteRepository) GetRecentExitsForMode(ctx context.Context, mode string, since time.Time) (map[string]RecentExitRecord, error) {
	return r.queryRecentExitsForMode(ctx, mode, "", since)
}

// GetRecentExitsByStrategyForMode returns the latest closed-position exit per symbol filtered strictly
// to strategyID when non-empty (keeping per-sleeve cooldown isolation cleanly across restarts).
func (r *SQLiteRepository) GetRecentExitsByStrategyForMode(ctx context.Context, mode string, strategyID string, since time.Time) (map[string]RecentExitRecord, error) {
	return r.queryRecentExitsForMode(ctx, mode, strings.TrimSpace(strategyID), since)
}

func (r *SQLiteRepository) queryRecentExitsForMode(ctx context.Context, mode string, strategyFilter string, since time.Time) (map[string]RecentExitRecord, error) {
	sinceStr := formatSQLiteTime(since)
	whereClauses := []string{"exit_reason != 'PARTIAL_TAKE_PROFIT'", "closed_at_utc >= ?"}
	outerClauses := []string{"t.exit_reason != 'PARTIAL_TAKE_PROFIT'"}
	var innerArgs []any
	innerArgs = append(innerArgs, sinceStr)
	var outerArgs []any

	if strings.TrimSpace(mode) != "" {
		normMode := normalizeDailyStateMode(mode)
		whereClauses = append(whereClauses, "mode = ?")
		outerClauses = append(outerClauses, "t.mode = ?")
		innerArgs = append(innerArgs, normMode)
		outerArgs = append(outerArgs, normMode)
	}
	if strategyFilter != "" {
		whereClauses = append(whereClauses, "strategy_id = ?")
		outerClauses = append(outerClauses, "t.strategy_id = ?")
		innerArgs = append(innerArgs, strategyFilter)
		outerArgs = append(outerArgs, strategyFilter)
	}

	query := fmt.Sprintf(`
		SELECT t.symbol, t.exit_reason, t.closed_at_utc, COALESCE(t.strategy_id, '')
		FROM trade_ledger t
		INNER JOIN (
			SELECT symbol, MAX(closed_at_utc) AS max_closed
			FROM trade_ledger
			WHERE %s
			GROUP BY symbol
		) latest ON t.symbol = latest.symbol AND t.closed_at_utc = latest.max_closed
		WHERE %s;
	`, strings.Join(whereClauses, " AND "), strings.Join(outerClauses, " AND "))

	args := append(innerArgs, outerArgs...)
	rows, err := r.db.conn.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("storage: failed to query recent exits: %w", err)
	}
	defer func() { _ = rows.Close() }()

	exits := make(map[string]RecentExitRecord)
	for rows.Next() {
		var sym, reason, closedAtStr, stratID string
		if err := rows.Scan(&sym, &reason, &closedAtStr, &stratID); err != nil {
			return nil, fmt.Errorf("storage: failed to scan recent exit row: %w", err)
		}
		t, err := time.Parse(time.RFC3339Nano, closedAtStr)
		if err != nil {
			t, err = time.Parse(time.RFC3339, closedAtStr)
		}
		if err == nil {
			exits[sym] = RecentExitRecord{
				Symbol:     sym,
				StrategyID: stratID,
				ClosedAt:   t.UTC(),
				ExitReason: reason,
			}
		}
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("storage: error iterating recent exits: %w", err)
	}
	return exits, nil
}

// GetPeakEquityForMode scans stored daily equity snapshots for mode and returns the highest recorded equity.
func (r *SQLiteRepository) GetPeakEquityForMode(ctx context.Context, mode string) (decimal.Decimal, bool, error) {
	normMode := normalizeDailyStateMode(mode)
	scanPeakRows := func(rows *sql.Rows) (decimal.Decimal, bool, error) {
		defer func() { _ = rows.Close() }()
		peak := decimal.Zero
		found := false
		for rows.Next() {
			var startStr, realStr string
			if err := rows.Scan(&startStr, &realStr); err != nil {
				return decimal.Zero, false, fmt.Errorf("storage: failed to scan peak equity row: %w", err)
			}
			for _, raw := range []string{startStr, realStr} {
				if v, err := decimal.NewFromString(strings.TrimSpace(raw)); err == nil && v.GreaterThan(peak) {
					peak = v
					found = true
				}
			}
		}
		if err := rows.Err(); err != nil {
			return decimal.Zero, false, fmt.Errorf("storage: error iterating peak equity rows: %w", err)
		}
		return peak, found, nil
	}

	rows, err := r.db.conn.QueryContext(
		ctx,
		`SELECT session_start_equity, realized_equity FROM account_daily_state_by_mode WHERE mode = ?;`,
		normMode,
	)
	if err != nil {
		return decimal.Zero, false, fmt.Errorf("storage: failed to query peak equity for mode %s: %w", normMode, err)
	}
	peak, found, err := scanPeakRows(rows)
	if err != nil || found {
		return peak, found, err
	}
	if normMode == "DRY_RUN" {
		legacyRows, legErr := r.db.conn.QueryContext(
			ctx,
			`SELECT session_start_equity, realized_equity FROM account_daily_state;`,
		)
		if legErr != nil {
			return decimal.Zero, false, fmt.Errorf("storage: failed to query legacy peak equity: %w", legErr)
		}
		return scanPeakRows(legacyRows)
	}
	return decimal.Zero, false, nil
}

// GetRecentStopLossTimes returns chronological UTC timestamps for STOP_LOSS exits since 'since'.
func (r *SQLiteRepository) GetRecentStopLossTimes(ctx context.Context, since time.Time) ([]time.Time, error) {
	return r.GetRecentStopLossTimesForMode(ctx, "", since)
}

// GetRecentStopLossTimesForMode returns chronological UTC timestamps for STOP_LOSS exits since 'since',
// scoped to mode (DRY_RUN / LIVE) when non-empty.
func (r *SQLiteRepository) GetRecentStopLossTimesForMode(ctx context.Context, mode string, since time.Time) ([]time.Time, error) {
	sinceStr := formatSQLiteTime(since)
	var rows *sql.Rows
	var err error
	if strings.TrimSpace(mode) != "" {
		normMode := normalizeDailyStateMode(mode)
		rows, err = r.db.conn.QueryContext(
			ctx,
			`SELECT closed_at_utc FROM trade_ledger WHERE exit_reason = 'STOP_LOSS' AND mode = ? AND closed_at_utc >= ? AND COALESCE(NULLIF(strategy_id, ''), '') IN ('SLV2_CTA4H_L_100M', 'SLV3_TREND2H_S', 'SLV4_CARRY4H_L', 'SLV5_PULLBACK1H_S', 'SLV6_H8TREND_L', 'SLV7_IDIO8H_S') ORDER BY closed_at_utc ASC;`,
			normMode, sinceStr,
		)
	} else {
		rows, err = r.db.conn.QueryContext(
			ctx,
			`SELECT closed_at_utc FROM trade_ledger WHERE exit_reason = 'STOP_LOSS' AND closed_at_utc >= ? AND COALESCE(NULLIF(strategy_id, ''), '') IN ('SLV2_CTA4H_L_100M', 'SLV3_TREND2H_S', 'SLV4_CARRY4H_L', 'SLV5_PULLBACK1H_S', 'SLV6_H8TREND_L', 'SLV7_IDIO8H_S') ORDER BY closed_at_utc ASC;`,
			sinceStr,
		)
	}
	if err != nil {
		return nil, fmt.Errorf("storage: failed to query recent stop losses: %w", err)
	}
	defer func() { _ = rows.Close() }()

	var out []time.Time
	for rows.Next() {
		var closedAtStr string
		if err := rows.Scan(&closedAtStr); err != nil {
			return nil, fmt.Errorf("storage: failed to scan recent stop loss timestamp: %w", err)
		}
		t, err := time.Parse(time.RFC3339Nano, closedAtStr)
		if err != nil {
			t, err = time.Parse(time.RFC3339, closedAtStr)
		}
		if err == nil {
			out = append(out, t.UTC())
		}
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("storage: error iterating recent stop losses: %w", err)
	}
	return out, nil
}

func normalizeLivePositionMode(mode string) string {
	m := strings.ToUpper(strings.TrimSpace(mode))
	switch m {
	case "", "LIVE", "LIVE_MAINNET":
		return "LIVE"
	case "LIVE_TESTNET":
		return "LIVE_TESTNET"
	default:
		return m
	}
}

// SaveLivePosition menyimpan atau memperbarui posisi live ke SQLite agar tahan restart (TD-01)
func (r *SQLiteRepository) SaveLivePosition(ctx context.Context, pos StoredLivePosition) error {
	mode := normalizeLivePositionMode(pos.Mode)
	stratID := resolveRepoStrategyID(pos.StrategyID)
	query := `
	INSERT INTO live_open_positions (
		mode, symbol, client_order_id, side, strategy_id, qty, initial_qty, entry_price, sl_order_id, sl_client_algo_id,
		sl_price, initial_sl_price, tp_order_id, tp_client_algo_id, tp_price, tp1_price,
		tp1_order_id, tp1_client_order_id, is_tp1_hit,
		atr_at_entry, protection_tier, signal_audit_id, opened_at_utc, max_mae, max_mfe, updated_at_utc, peak_price,
		pending_exit_reason, pending_exit_strategy_id, pending_exit_side, pending_exit_client_order_id
	) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
	ON CONFLICT(mode, symbol) DO UPDATE SET
		client_order_id = CASE WHEN excluded.client_order_id != '' THEN excluded.client_order_id ELSE live_open_positions.client_order_id END,
		side = excluded.side,
		strategy_id = excluded.strategy_id,
		qty = excluded.qty,
		initial_qty = excluded.initial_qty,
		entry_price = excluded.entry_price,
		sl_order_id = excluded.sl_order_id,
		sl_client_algo_id = excluded.sl_client_algo_id,
		sl_price = excluded.sl_price,
		initial_sl_price = excluded.initial_sl_price,
		tp_order_id = excluded.tp_order_id,
		tp_client_algo_id = excluded.tp_client_algo_id,
		tp_price = excluded.tp_price,
		tp1_price = excluded.tp1_price,
		tp1_order_id = excluded.tp1_order_id,
		tp1_client_order_id = excluded.tp1_client_order_id,
		is_tp1_hit = excluded.is_tp1_hit,
		atr_at_entry = excluded.atr_at_entry,
		protection_tier = excluded.protection_tier,
		signal_audit_id = excluded.signal_audit_id,
		opened_at_utc = excluded.opened_at_utc,
		max_mae = excluded.max_mae,
		max_mfe = excluded.max_mfe,
		updated_at_utc = excluded.updated_at_utc,
		peak_price = excluded.peak_price,
		pending_exit_reason = excluded.pending_exit_reason,
		pending_exit_strategy_id = excluded.pending_exit_strategy_id,
		pending_exit_side = excluded.pending_exit_side,
		pending_exit_client_order_id = excluded.pending_exit_client_order_id;
	`
	openTime := formatSQLiteTime(pos.OpenedAt)
	if pos.OpenedAt.IsZero() {
		openTime = formatSQLiteTime(time.Now())
	}
	updTime := formatSQLiteTime(pos.UpdatedAt)
	if pos.UpdatedAt.IsZero() {
		updTime = formatSQLiteTime(time.Now())
	}

	initQtyStr := pos.InitialQty.String()
	if pos.InitialQty.IsZero() {
		initQtyStr = pos.Qty.String()
	}
	initSLStr := pos.InitialSLPrice.String()
	if pos.InitialSLPrice.IsZero() {
		initSLStr = pos.SLPrice.String()
	}
	tpHitInt := 0
	if pos.IsTP1Hit {
		tpHitInt = 1
	}

	peakStr := pos.PeakPrice.String()
	if pos.PeakPrice.IsZero() {
		peakStr = pos.EntryPrice.String()
	}

	_, err := r.db.conn.ExecContext(
		ctx,
		query,
		mode,
		pos.Symbol,
		strings.TrimSpace(pos.ClientOrderID),
		pos.Side,
		stratID,
		pos.Qty.String(),
		initQtyStr,
		pos.EntryPrice.String(),
		pos.SLOrderID,
		pos.SLClientAlgoID,
		pos.SLPrice.String(),
		initSLStr,
		pos.TPOrderID,
		pos.TPClientAlgoID,
		pos.TPPrice.String(),
		pos.TP1Price.String(),
		pos.TP1OrderID,
		pos.TP1ClientOrderID,
		tpHitInt,
		pos.ATRAtEntry.String(),
		pos.ProtectionTier,
		pos.SignalAuditID,
		openTime,
		pos.MaxMAE,
		pos.MaxMFE,
		updTime,
		peakStr,
		strings.TrimSpace(pos.PendingExitReason),
		strings.TrimSpace(pos.PendingExitStrategyID),
		strings.TrimSpace(pos.PendingExitSide),
		strings.TrimSpace(pos.PendingExitClientOrderID),
	)
	if err != nil {
		return fmt.Errorf("storage: failed to save live position %s: %w", pos.Symbol, err)
	}
	return nil
}

// DeleteLivePosition menghapus posisi live mode LIVE dari database setelah posisi ditutup
func (r *SQLiteRepository) DeleteLivePosition(ctx context.Context, symbol string) error {
	return r.DeleteLivePositionForMode(ctx, "LIVE", symbol)
}

// DeleteLivePositionForMode menghapus posisi live strictly scoped to mode.
func (r *SQLiteRepository) DeleteLivePositionForMode(ctx context.Context, mode, symbol string) error {
	normMode := normalizeLivePositionMode(mode)
	query := `DELETE FROM live_open_positions WHERE mode = ? AND symbol = ?;`
	_, err := r.db.conn.ExecContext(ctx, query, normMode, symbol)
	if err != nil {
		return fmt.Errorf("storage: failed to delete live position %s (%s): %w", symbol, normMode, err)
	}
	return nil
}

// SaveLiveEntryIntent persists an order's SL/strategy/ATR plan synchronously before sending it to Binance.
func (r *SQLiteRepository) SaveLiveEntryIntent(ctx context.Context, intent StoredLiveEntryIntent) error {
	if strings.TrimSpace(intent.ClientOrderID) == "" {
		return fmt.Errorf("storage: SaveLiveEntryIntent requires non-empty clientOrderID")
	}
	createdAt := intent.CreatedAt
	if createdAt.IsZero() {
		createdAt = time.Now().UTC()
	}
	stratID := resolveRepoStrategyID(intent.StrategyID)
	mode := strings.ToUpper(strings.TrimSpace(intent.Mode))
	if mode == "" {
		mode = "LIVE"
	}
	query := `
	INSERT INTO live_entry_intents (
		client_order_id, mode, symbol, side, strategy_id, entry_order_type,
		qty, limit_price, sl_price, tp_price, atr_at_entry, signal_audit_id, created_at_utc
	) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
	ON CONFLICT(client_order_id) DO UPDATE SET
		mode = excluded.mode,
		symbol = excluded.symbol,
		side = excluded.side,
		strategy_id = excluded.strategy_id,
		entry_order_type = excluded.entry_order_type,
		qty = excluded.qty,
		limit_price = excluded.limit_price,
		sl_price = excluded.sl_price,
		tp_price = excluded.tp_price,
		atr_at_entry = excluded.atr_at_entry,
		signal_audit_id = excluded.signal_audit_id,
		created_at_utc = excluded.created_at_utc;
	`
	_, err := r.db.conn.ExecContext(
		ctx, query,
		intent.ClientOrderID, mode, intent.Symbol, intent.Side, stratID, intent.EntryOrderType,
		intent.Qty.String(), intent.LimitPrice.String(), intent.SLPrice.String(),
		intent.TPPrice.String(), intent.ATRAtEntry.String(), intent.SignalAuditID,
		formatSQLiteTime(createdAt),
	)
	if err != nil {
		return fmt.Errorf("storage: failed to save live entry intent %s: %w", intent.ClientOrderID, err)
	}
	return nil
}

// DeleteLiveEntryIntent removes a consumed, rejected, or expired live entry intent record.
func (r *SQLiteRepository) DeleteLiveEntryIntent(ctx context.Context, clientOrderID string) error {
	if strings.TrimSpace(clientOrderID) == "" {
		return nil
	}
	if _, err := r.db.conn.ExecContext(ctx, `DELETE FROM live_entry_intents WHERE client_order_id = ?;`, clientOrderID); err != nil {
		return fmt.Errorf("storage: failed to delete live entry intent %s: %w", clientOrderID, err)
	}
	return nil
}

// GetAllLiveEntryIntents returns all durable non-DRY_RUN entry intents ordered oldest to newest.
func (r *SQLiteRepository) GetAllLiveEntryIntents(ctx context.Context) ([]StoredLiveEntryIntent, error) {
	return r.queryEntryIntents(ctx, `
	SELECT client_order_id, COALESCE(mode, 'LIVE'), symbol, side, COALESCE(strategy_id, 'UNKNOWN'), COALESCE(entry_order_type, ''),
	       qty, limit_price, sl_price, COALESCE(tp_price, '0'), COALESCE(atr_at_entry, '0'),
	       COALESCE(signal_audit_id, 0), created_at_utc
	FROM live_entry_intents
	WHERE COALESCE(mode, 'LIVE') != 'DRY_RUN'
	ORDER BY created_at_utc ASC;
	`)
}

// GetAllEntryIntentsForMode returns durable entry intents strictly scoped to a single execution mode.
func (r *SQLiteRepository) GetAllEntryIntentsForMode(ctx context.Context, mode string) ([]StoredLiveEntryIntent, error) {
	norm := strings.ToUpper(strings.TrimSpace(mode))
	if norm == "" {
		norm = "LIVE"
	}
	return r.queryEntryIntents(ctx, `
	SELECT client_order_id, COALESCE(mode, 'LIVE'), symbol, side, COALESCE(strategy_id, 'UNKNOWN'), COALESCE(entry_order_type, ''),
	       qty, limit_price, sl_price, COALESCE(tp_price, '0'), COALESCE(atr_at_entry, '0'),
	       COALESCE(signal_audit_id, 0), created_at_utc
	FROM live_entry_intents
	WHERE COALESCE(mode, 'LIVE') = ?
	ORDER BY created_at_utc ASC;
	`, norm)
}

func (r *SQLiteRepository) queryEntryIntents(ctx context.Context, query string, args ...any) ([]StoredLiveEntryIntent, error) {
	rows, err := r.db.conn.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("storage: failed to query live entry intents: %w", err)
	}
	defer func() { _ = rows.Close() }()

	var results []StoredLiveEntryIntent
	for rows.Next() {
		var it StoredLiveEntryIntent
		var qtyStr, limStr, slStr, tpStr, atrStr, createdStr string
		if err := rows.Scan(
			&it.ClientOrderID, &it.Mode, &it.Symbol, &it.Side, &it.StrategyID, &it.EntryOrderType,
			&qtyStr, &limStr, &slStr, &tpStr, &atrStr, &it.SignalAuditID, &createdStr,
		); err != nil {
			return nil, fmt.Errorf("storage: failed to scan live entry intent: %w", err)
		}
		var pErr error
		if it.Qty, pErr = decimal.NewFromString(qtyStr); pErr != nil {
			return nil, fmt.Errorf("storage: invalid intent qty %q: %w", qtyStr, pErr)
		}
		if it.LimitPrice, pErr = decimal.NewFromString(limStr); pErr != nil {
			return nil, fmt.Errorf("storage: invalid intent limit_price %q: %w", limStr, pErr)
		}
		if it.SLPrice, pErr = decimal.NewFromString(slStr); pErr != nil {
			return nil, fmt.Errorf("storage: invalid intent sl_price %q: %w", slStr, pErr)
		}
		if it.TPPrice, pErr = decimal.NewFromString(tpStr); pErr != nil {
			return nil, fmt.Errorf("storage: invalid intent tp_price %q: %w", tpStr, pErr)
		}
		if it.ATRAtEntry, pErr = decimal.NewFromString(atrStr); pErr != nil {
			return nil, fmt.Errorf("storage: invalid intent atr_at_entry %q: %w", atrStr, pErr)
		}
		it.CreatedAt, _ = time.Parse(sqliteTimeFormat, createdStr)
		results = append(results, it)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("storage: live entry intent rows error: %w", err)
	}
	return results, nil
}

// GetAllLivePositions mengambil seluruh posisi live terbuka mode LIVE yang tersimpan saat startup bot
func (r *SQLiteRepository) GetAllLivePositions(ctx context.Context) ([]StoredLivePosition, error) {
	return r.GetAllLivePositionsForMode(ctx, "LIVE")
}

// GetAllLivePositionsForMode mengambil seluruh posisi live terbuka strictly scoped to mode.
func (r *SQLiteRepository) GetAllLivePositionsForMode(ctx context.Context, mode string) ([]StoredLivePosition, error) {
	normMode := normalizeLivePositionMode(mode)
	query := `
	SELECT COALESCE(NULLIF(mode, ''), 'LIVE'), symbol, COALESCE(client_order_id, ''), side, COALESCE(strategy_id, 'UNKNOWN'), qty, initial_qty, entry_price, sl_order_id, sl_client_algo_id,
	       sl_price, initial_sl_price, tp_order_id, tp_client_algo_id, tp_price, tp1_price,
	       COALESCE(tp1_order_id, 0), COALESCE(tp1_client_order_id, ''), is_tp1_hit,
	       atr_at_entry, protection_tier, signal_audit_id, opened_at_utc, max_mae, max_mfe, updated_at_utc, peak_price,
	       COALESCE(pending_exit_reason, ''), COALESCE(pending_exit_strategy_id, ''),
	       COALESCE(pending_exit_side, ''), COALESCE(pending_exit_client_order_id, '')
	FROM live_open_positions
	WHERE COALESCE(NULLIF(mode, ''), 'LIVE') = ?;
	`
	rows, err := r.db.conn.QueryContext(ctx, query, normMode)
	if err != nil {
		return nil, fmt.Errorf("storage: failed to query live positions (%s): %w", normMode, err)
	}
	defer func() { _ = rows.Close() }()

	var results []StoredLivePosition
	for rows.Next() {
		var p StoredLivePosition
		var qtyStr, initQtyStr, entryStr, slStr, initSLStr, tpStr, tp1Str, atrStr string
		var openTimeStr, updTimeStr, peakStr string
		var tpHitInt int
		err := rows.Scan(
			&p.Mode,
			&p.Symbol,
			&p.ClientOrderID,
			&p.Side,
			&p.StrategyID,
			&qtyStr,
			&initQtyStr,
			&entryStr,
			&p.SLOrderID,
			&p.SLClientAlgoID,
			&slStr,
			&initSLStr,
			&p.TPOrderID,
			&p.TPClientAlgoID,
			&tpStr,
			&tp1Str,
			&p.TP1OrderID,
			&p.TP1ClientOrderID,
			&tpHitInt,
			&atrStr,
			&p.ProtectionTier,
			&p.SignalAuditID,
			&openTimeStr,
			&p.MaxMAE,
			&p.MaxMFE,
			&updTimeStr,
			&peakStr,
			&p.PendingExitReason,
			&p.PendingExitStrategyID,
			&p.PendingExitSide,
			&p.PendingExitClientOrderID,
		)
		if err != nil {
			return nil, fmt.Errorf("storage: failed to scan live position: %w", err)
		}
		var parseErr error
		if p.Qty, parseErr = parseDecimalRequired(qtyStr, "Qty", p.Symbol); parseErr != nil {
			return nil, parseErr
		}
		if p.InitialQty, parseErr = parseDecimalOptional(initQtyStr, p.Qty, "InitialQty", p.Symbol); parseErr != nil {
			return nil, parseErr
		}
		if p.InitialQty.IsZero() {
			p.InitialQty = p.Qty
		}
		if p.EntryPrice, parseErr = parseDecimalRequired(entryStr, "EntryPrice", p.Symbol); parseErr != nil {
			return nil, parseErr
		}
		if p.SLPrice, parseErr = parseDecimalOptional(slStr, decimal.Zero, "SLPrice", p.Symbol); parseErr != nil {
			return nil, parseErr
		}
		if p.InitialSLPrice, parseErr = parseDecimalOptional(initSLStr, p.SLPrice, "InitialSLPrice", p.Symbol); parseErr != nil {
			return nil, parseErr
		}
		if p.InitialSLPrice.IsZero() {
			p.InitialSLPrice = p.SLPrice
		}
		if p.TPPrice, parseErr = parseDecimalOptional(tpStr, decimal.Zero, "TPPrice", p.Symbol); parseErr != nil {
			return nil, parseErr
		}
		if p.TP1Price, parseErr = parseDecimalOptional(tp1Str, decimal.Zero, "TP1Price", p.Symbol); parseErr != nil {
			return nil, parseErr
		}
		p.IsTP1Hit = (tpHitInt == 1)
		if p.ATRAtEntry, parseErr = parseDecimalOptional(atrStr, decimal.Zero, "ATRAtEntry", p.Symbol); parseErr != nil {
			return nil, parseErr
		}
		if p.PeakPrice, parseErr = parseDecimalOptional(peakStr, p.EntryPrice, "PeakPrice", p.Symbol); parseErr != nil {
			return nil, parseErr
		}
		if p.PeakPrice.IsZero() {
			p.PeakPrice = p.EntryPrice
		}
		if t, err := time.Parse(time.RFC3339Nano, openTimeStr); err == nil {
			p.OpenedAt = t
		} else if t, err := time.Parse(time.RFC3339, openTimeStr); err == nil {
			p.OpenedAt = t
		}
		if t, err := time.Parse(time.RFC3339Nano, updTimeStr); err == nil {
			p.UpdatedAt = t
		} else if t, err := time.Parse(time.RFC3339, updTimeStr); err == nil {
			p.UpdatedAt = t
		}
		results = append(results, p)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("storage: error iterating live positions: %w", err)
	}
	return results, nil
}

// LogExecutionSlippage inserts a single passive execution slippage telemetry row into execution_slippage_log.
func (r *SQLiteRepository) LogExecutionSlippage(ctx context.Context, rec model.ExecutionSlippageRecord) error {
	mode := normalizeDailyStateMode(rec.Mode)
	strategyID := strings.TrimSpace(rec.StrategyID)
	if strategyID == "" {
		strategyID = "UNKNOWN"
	}
	sleeve := strings.TrimSpace(rec.Sleeve)
	if sleeve == "" {
		sleeve = model.SleeveFromStrategyID(strategyID)
	}
	executedAt := rec.ExecutedAt
	if executedAt.IsZero() {
		executedAt = time.Now().UTC()
	}
	notional := rec.NotionalUSDT
	if notional.IsZero() && rec.FillPrice.GreaterThan(decimal.Zero) && rec.Qty.GreaterThan(decimal.Zero) {
		notional = rec.FillPrice.Mul(rec.Qty)
	}
	query := `
	INSERT INTO execution_slippage_log (
		mode, client_order_id, exchange_order_id, symbol, strategy_id, sleeve,
		position_side, exec_side, kind, exit_reason, order_type, ref_source,
		ref_price, fill_price, qty, notional_usdt, slippage_bps, executed_at_utc
	) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?);
	`
	_, err := r.db.conn.ExecContext(
		ctx, query,
		mode, rec.ClientOrderID, rec.ExchangeOrderID, rec.Symbol, strategyID, sleeve,
		rec.PositionSide, rec.ExecSide, rec.Kind, rec.ExitReason, rec.OrderType, rec.RefSource,
		rec.RefPrice.String(), rec.FillPrice.String(), rec.Qty.String(), notional.String(),
		rec.SlippageBps, formatSQLiteTime(executedAt),
	)
	if err != nil {
		return fmt.Errorf("storage: failed to insert execution slippage log: %w", err)
	}
	return nil
}

// GetExecutionSlippageLogs returns recent execution slippage records scoped by mode ordered newest first.
func (r *SQLiteRepository) GetExecutionSlippageLogs(ctx context.Context, mode string, limit int) ([]model.ExecutionSlippageRecord, error) {
	normMode := normalizeDailyStateMode(mode)
	if limit <= 0 {
		limit = 200
	}
	query := `
	SELECT id, mode, client_order_id, exchange_order_id, symbol, strategy_id, sleeve,
	       position_side, exec_side, kind, exit_reason, order_type, ref_source,
	       ref_price, fill_price, qty, notional_usdt, slippage_bps, executed_at_utc
	FROM execution_slippage_log
	WHERE mode = ?
	ORDER BY id DESC
	LIMIT ?;
	`
	rows, err := r.db.conn.QueryContext(ctx, query, normMode, limit)
	if err != nil {
		return nil, fmt.Errorf("storage: failed to query execution slippage logs: %w", err)
	}
	defer func() { _ = rows.Close() }()

	var out []model.ExecutionSlippageRecord
	for rows.Next() {
		var rec model.ExecutionSlippageRecord
		var refStr, fillStr, qtyStr, notionalStr, execAtStr string
		if err := rows.Scan(
			&rec.ID, &rec.Mode, &rec.ClientOrderID, &rec.ExchangeOrderID, &rec.Symbol, &rec.StrategyID, &rec.Sleeve,
			&rec.PositionSide, &rec.ExecSide, &rec.Kind, &rec.ExitReason, &rec.OrderType, &rec.RefSource,
			&refStr, &fillStr, &qtyStr, &notionalStr, &rec.SlippageBps, &execAtStr,
		); err != nil {
			return nil, fmt.Errorf("storage: failed to scan execution slippage row: %w", err)
		}
		var parseErr error
		if rec.RefPrice, parseErr = parseDecimalOptional(refStr, decimal.Zero, "RefPrice", rec.Symbol); parseErr != nil {
			return nil, parseErr
		}
		if rec.FillPrice, parseErr = parseDecimalOptional(fillStr, decimal.Zero, "FillPrice", rec.Symbol); parseErr != nil {
			return nil, parseErr
		}
		if rec.Qty, parseErr = parseDecimalOptional(qtyStr, decimal.Zero, "Qty", rec.Symbol); parseErr != nil {
			return nil, parseErr
		}
		if rec.NotionalUSDT, parseErr = parseDecimalOptional(notionalStr, decimal.Zero, "NotionalUSDT", rec.Symbol); parseErr != nil {
			return nil, parseErr
		}
		if t, err := time.Parse(time.RFC3339Nano, execAtStr); err == nil {
			rec.ExecutedAt = t
		} else if t, err := time.Parse(time.RFC3339, execAtStr); err == nil {
			rec.ExecutedAt = t
		}
		out = append(out, rec)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("storage: error iterating execution slippage rows: %w", err)
	}
	return out, nil
}

func formatOptionalSQLiteTime(t time.Time) string {
	if t.IsZero() {
		return ""
	}
	return formatSQLiteTime(t)
}

func parseOptionalSQLiteTime(s string) time.Time {
	trimmed := strings.TrimSpace(s)
	if trimmed == "" {
		return time.Time{}
	}
	if t, err := time.Parse(time.RFC3339Nano, trimmed); err == nil {
		return t.UTC()
	}
	if t, err := time.Parse(time.RFC3339, trimmed); err == nil {
		return t.UTC()
	}
	return time.Time{}
}

func nullableFloatArg(v *float64) any {
	if v == nil {
		return nil
	}
	return *v
}

func toFloatPtr(ns sql.NullFloat64) *float64 {
	if !ns.Valid {
		return nil
	}
	val := ns.Float64
	return &val
}

// UpsertExecutionOrderLifecycle inserts or updates an entry order lifecycle row idempotently by client_order_id.
func (r *SQLiteRepository) UpsertExecutionOrderLifecycle(ctx context.Context, rec model.ExecutionOrderLifecycle) error {
	cid := strings.TrimSpace(rec.ClientOrderID)
	if cid == "" {
		return fmt.Errorf("storage: execution order lifecycle requires client_order_id")
	}
	mode := normalizeDailyStateMode(rec.Mode)
	strategyID := strings.TrimSpace(rec.StrategyID)
	if strategyID == "" {
		strategyID = "UNKNOWN"
	}
	sleeve := strings.TrimSpace(rec.Sleeve)
	if sleeve == "" {
		sleeve = model.SleeveFromStrategyID(strategyID)
	}
	submittedAt := rec.SubmittedAt
	if submittedAt.IsZero() {
		submittedAt = time.Now().UTC()
	}
	query := `
	INSERT INTO execution_order_lifecycle (
		client_order_id, mode, symbol, side, strategy_id, sleeve, order_type,
		signal_price, limit_price, sl_price, target_qty, filled_qty, avg_fill_price,
		repeg_count, status, terminal_reason, signal_audit_id,
		submitted_at_utc, first_fill_at_utc, terminal_at_utc,
		markout_1h_bps, markout_4h_bps, markout_24h_bps, markout_updated_at
	) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
	ON CONFLICT(client_order_id) DO UPDATE SET
		mode = excluded.mode,
		symbol = excluded.symbol,
		side = excluded.side,
		strategy_id = CASE WHEN excluded.strategy_id != 'UNKNOWN' THEN excluded.strategy_id ELSE execution_order_lifecycle.strategy_id END,
		sleeve = CASE WHEN excluded.sleeve != 'UNKNOWN' THEN excluded.sleeve ELSE execution_order_lifecycle.sleeve END,
		order_type = CASE WHEN excluded.order_type != '' THEN excluded.order_type ELSE execution_order_lifecycle.order_type END,
		signal_price = CASE WHEN execution_order_lifecycle.signal_price IN ('', '0') THEN excluded.signal_price ELSE execution_order_lifecycle.signal_price END,
		limit_price = excluded.limit_price,
		sl_price = CASE WHEN excluded.sl_price != '' THEN excluded.sl_price ELSE execution_order_lifecycle.sl_price END,
		target_qty = excluded.target_qty,
		filled_qty = CASE WHEN excluded.status IN ('FILLED', 'EXPIRED', 'CANCELED', 'PARTIALLY_FILLED') OR execution_order_lifecycle.filled_qty IN ('', '0') THEN excluded.filled_qty ELSE execution_order_lifecycle.filled_qty END,
		avg_fill_price = CASE WHEN excluded.avg_fill_price NOT IN ('', '0') THEN excluded.avg_fill_price ELSE execution_order_lifecycle.avg_fill_price END,
		repeg_count = MAX(execution_order_lifecycle.repeg_count, excluded.repeg_count),
		status = CASE
			WHEN execution_order_lifecycle.status IN ('FILLED', 'EXPIRED', 'CANCELED', 'REJECTED') AND excluded.status IN ('NEW', 'SUBMITTED', 'PARTIALLY_FILLED') THEN execution_order_lifecycle.status
			WHEN execution_order_lifecycle.status = 'PARTIALLY_FILLED' AND excluded.status IN ('NEW', 'SUBMITTED') THEN execution_order_lifecycle.status
			ELSE excluded.status
		END,
		terminal_reason = CASE WHEN excluded.terminal_reason != '' THEN excluded.terminal_reason ELSE execution_order_lifecycle.terminal_reason END,
		signal_audit_id = CASE WHEN excluded.signal_audit_id > 0 THEN excluded.signal_audit_id ELSE execution_order_lifecycle.signal_audit_id END,
		first_fill_at_utc = CASE WHEN execution_order_lifecycle.first_fill_at_utc != '' THEN execution_order_lifecycle.first_fill_at_utc ELSE excluded.first_fill_at_utc END,
		terminal_at_utc = CASE WHEN excluded.terminal_at_utc != '' THEN excluded.terminal_at_utc ELSE execution_order_lifecycle.terminal_at_utc END,
		markout_1h_bps = COALESCE(execution_order_lifecycle.markout_1h_bps, excluded.markout_1h_bps),
		markout_4h_bps = COALESCE(execution_order_lifecycle.markout_4h_bps, excluded.markout_4h_bps),
		markout_24h_bps = COALESCE(execution_order_lifecycle.markout_24h_bps, excluded.markout_24h_bps),
		markout_updated_at = CASE WHEN excluded.markout_updated_at != '' THEN excluded.markout_updated_at ELSE execution_order_lifecycle.markout_updated_at END;
	`
	_, err := r.db.conn.ExecContext(
		ctx, query,
		cid, mode, rec.Symbol, rec.Side, strategyID, sleeve, rec.OrderType,
		rec.SignalPrice.String(), rec.LimitPrice.String(), rec.SLPrice.String(),
		rec.TargetQty.String(), rec.FilledQty.String(), rec.AvgFillPrice.String(),
		rec.RepegCount, rec.Status, rec.TerminalReason, rec.SignalAuditID,
		formatSQLiteTime(submittedAt), formatOptionalSQLiteTime(rec.FirstFillAt), formatOptionalSQLiteTime(rec.TerminalAt),
		nullableFloatArg(rec.Markout1hBps), nullableFloatArg(rec.Markout4hBps), nullableFloatArg(rec.Markout24hBps),
		formatOptionalSQLiteTime(rec.MarkoutUpdatedAt),
	)
	if err != nil {
		return fmt.Errorf("storage: failed to upsert execution order lifecycle: %w", err)
	}
	return nil
}

// UpdateExecutionOrderMarkouts fills any resolved markout horizons while preserving existing non-null horizons.
func (r *SQLiteRepository) UpdateExecutionOrderMarkouts(ctx context.Context, clientOrderID string, m1h, m4h, m24h *float64, updatedAt time.Time) error {
	cid := strings.TrimSpace(clientOrderID)
	if cid == "" {
		return fmt.Errorf("storage: UpdateExecutionOrderMarkouts requires client_order_id")
	}
	if updatedAt.IsZero() {
		updatedAt = time.Now().UTC()
	}
	query := `
	UPDATE execution_order_lifecycle
	SET markout_1h_bps = COALESCE(markout_1h_bps, ?),
	    markout_4h_bps = COALESCE(markout_4h_bps, ?),
	    markout_24h_bps = COALESCE(markout_24h_bps, ?),
	    markout_updated_at = ?
	WHERE client_order_id = ?;
	`
	_, err := r.db.conn.ExecContext(
		ctx, query,
		nullableFloatArg(m1h), nullableFloatArg(m4h), nullableFloatArg(m24h),
		formatSQLiteTime(updatedAt), cid,
	)
	if err != nil {
		return fmt.Errorf("storage: failed to update execution order markouts: %w", err)
	}
	return nil
}

func scanExecutionOrderLifecycleRows(rows *sql.Rows) ([]model.ExecutionOrderLifecycle, error) {
	var out []model.ExecutionOrderLifecycle
	for rows.Next() {
		var rec model.ExecutionOrderLifecycle
		var sigStr, limStr, slStr, tgtStr, fillStr, avgStr string
		var subStr, firstStr, termStr, updStr string
		var m1h, m4h, m24h sql.NullFloat64
		if err := rows.Scan(
			&rec.ClientOrderID, &rec.Mode, &rec.Symbol, &rec.Side, &rec.StrategyID, &rec.Sleeve, &rec.OrderType,
			&sigStr, &limStr, &slStr, &tgtStr, &fillStr, &avgStr,
			&rec.RepegCount, &rec.Status, &rec.TerminalReason, &rec.SignalAuditID,
			&subStr, &firstStr, &termStr, &m1h, &m4h, &m24h, &updStr,
		); err != nil {
			return nil, fmt.Errorf("storage: failed to scan execution order lifecycle row: %w", err)
		}
		var parseErr error
		if rec.SignalPrice, parseErr = parseDecimalOptional(sigStr, decimal.Zero, "SignalPrice", rec.Symbol); parseErr != nil {
			return nil, parseErr
		}
		if rec.LimitPrice, parseErr = parseDecimalOptional(limStr, decimal.Zero, "LimitPrice", rec.Symbol); parseErr != nil {
			return nil, parseErr
		}
		if rec.SLPrice, parseErr = parseDecimalOptional(slStr, decimal.Zero, "SLPrice", rec.Symbol); parseErr != nil {
			return nil, parseErr
		}
		if rec.TargetQty, parseErr = parseDecimalOptional(tgtStr, decimal.Zero, "TargetQty", rec.Symbol); parseErr != nil {
			return nil, parseErr
		}
		if rec.FilledQty, parseErr = parseDecimalOptional(fillStr, decimal.Zero, "FilledQty", rec.Symbol); parseErr != nil {
			return nil, parseErr
		}
		if rec.AvgFillPrice, parseErr = parseDecimalOptional(avgStr, decimal.Zero, "AvgFillPrice", rec.Symbol); parseErr != nil {
			return nil, parseErr
		}
		rec.SubmittedAt = parseOptionalSQLiteTime(subStr)
		rec.FirstFillAt = parseOptionalSQLiteTime(firstStr)
		rec.TerminalAt = parseOptionalSQLiteTime(termStr)
		rec.Markout1hBps = toFloatPtr(m1h)
		rec.Markout4hBps = toFloatPtr(m4h)
		rec.Markout24hBps = toFloatPtr(m24h)
		rec.MarkoutUpdatedAt = parseOptionalSQLiteTime(updStr)
		out = append(out, rec)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("storage: error iterating execution order lifecycle rows: %w", err)
	}
	return out, nil
}

// ListPendingMarkoutOrders returns recent orders (up to 30d old, at least 1h old) with at least one unresolved markout horizon.
func (r *SQLiteRepository) ListPendingMarkoutOrders(ctx context.Context, mode string, now time.Time, limit int) ([]model.ExecutionOrderLifecycle, error) {
	normMode := normalizeDailyStateMode(mode)
	if now.IsZero() {
		now = time.Now().UTC()
	}
	if limit <= 0 {
		limit = 200
	}
	cutoff1h := formatSQLiteTime(now.UTC().Add(-1 * time.Hour))
	minAge := formatSQLiteTime(now.UTC().Add(-30 * 24 * time.Hour))
	query := `
	SELECT client_order_id, mode, symbol, side, strategy_id, sleeve, order_type,
	       signal_price, limit_price, sl_price, target_qty, filled_qty, avg_fill_price,
	       repeg_count, status, terminal_reason, signal_audit_id,
	       submitted_at_utc, first_fill_at_utc, terminal_at_utc,
	       markout_1h_bps, markout_4h_bps, markout_24h_bps, markout_updated_at
	FROM execution_order_lifecycle
	WHERE mode = ?
	  AND submitted_at_utc >= ?
	  AND submitted_at_utc <= ?
	  AND (markout_1h_bps IS NULL OR markout_4h_bps IS NULL OR markout_24h_bps IS NULL)
	ORDER BY submitted_at_utc ASC
	LIMIT ?;
	`
	rows, err := r.db.conn.QueryContext(ctx, query, normMode, minAge, cutoff1h, limit)
	if err != nil {
		return nil, fmt.Errorf("storage: failed to list pending markout orders: %w", err)
	}
	defer func() { _ = rows.Close() }()
	return scanExecutionOrderLifecycleRows(rows)
}

// GetExecutionOrderLifecycles queries execution order lifecycle rows scoped by mode and optional submitted_at range.
func (r *SQLiteRepository) GetExecutionOrderLifecycles(ctx context.Context, mode string, from, to time.Time) ([]model.ExecutionOrderLifecycle, error) {
	normMode := normalizeDailyStateMode(mode)
	query := `
	SELECT client_order_id, mode, symbol, side, strategy_id, sleeve, order_type,
	       signal_price, limit_price, sl_price, target_qty, filled_qty, avg_fill_price,
	       repeg_count, status, terminal_reason, signal_audit_id,
	       submitted_at_utc, first_fill_at_utc, terminal_at_utc,
	       markout_1h_bps, markout_4h_bps, markout_24h_bps, markout_updated_at
	FROM execution_order_lifecycle
	WHERE mode = ?`
	args := []any{normMode}
	if !from.IsZero() {
		query += ` AND submitted_at_utc >= ?`
		args = append(args, formatSQLiteTime(from))
	}
	if !to.IsZero() {
		query += ` AND submitted_at_utc <= ?`
		args = append(args, formatSQLiteTime(to))
	}
	query += ` ORDER BY submitted_at_utc ASC;`
	rows, err := r.db.conn.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("storage: failed to query execution order lifecycles: %w", err)
	}
	defer func() { _ = rows.Close() }()
	return scanExecutionOrderLifecycleRows(rows)
}
