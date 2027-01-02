package storage

import (
	"context"
	"database/sql"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"
	"trml/internal/model"

	"github.com/shopspring/decimal"
)

func TestSQLiteVersionAboveCorruptionRange(t *testing.T) {
	db, err := OpenDB(":memory:")
	if err != nil {
		t.Fatalf("failed to open in-memory sqlite db: %v", err)
	}
	defer func() { _ = db.Close() }()

	var ver string
	if err := db.conn.QueryRow("SELECT sqlite_version()").Scan(&ver); err != nil {
		t.Fatalf("failed to query sqlite_version(): %v", err)
	}
	t.Logf("modernc.org/sqlite runtime sqlite_version() = %s", ver)
	parts := strings.Split(ver, ".")
	if len(parts) < 3 {
		t.Fatalf("unexpected sqlite_version format: %q", ver)
	}
	major, err1 := strconv.Atoi(parts[0])
	minor, err2 := strconv.Atoi(parts[1])
	patch, err3 := strconv.Atoi(parts[2])
	if err1 != nil || err2 != nil || err3 != nil {
		t.Fatalf("failed to parse sqlite_version %q", ver)
	}
	if major < 3 || (major == 3 && minor < 51) || (major == 3 && minor == 51 && patch < 3) {
		t.Fatalf("sqlite_version %s is below minimum safe version 3.51.3", ver)
	}
}

func TestSQLiteRepository(t *testing.T) {
	db, err := OpenDB(":memory:")
	if err != nil {
		t.Fatalf("failed to open in-memory sqlite db: %v", err)
	}
	defer func() { _ = db.Close() }()

	repo := NewRepository(db)
	ctx := context.Background()

	// 1. Test Save & Get Daily State
	epochDay := int64(20743)
	startEq := decimal.NewFromFloat(10000.0)
	realEq := decimal.NewFromFloat(9850.0)

	err = repo.SaveDailyState(ctx, epochDay, startEq, realEq, false)
	if err != nil {
		t.Fatalf("failed to save daily state: %v", err)
	}

	gotStart, gotReal, tripped, found, err := repo.GetDailyState(ctx, epochDay)
	if err != nil || !found {
		t.Fatalf("failed to get daily state: found=%v, err=%v", found, err)
	}
	if !gotStart.Equal(startEq) || !gotReal.Equal(realEq) || tripped {
		t.Errorf("mismatch in daily state: got start=%s real=%s tripped=%v", gotStart, gotReal, tripped)
	}

	// 1b. Test Upsert Conflict: session_start_equity must NOT be overwritten, but realized and breaker must update
	updatedRealEq := decimal.NewFromFloat(9500.0)
	differentStartAttempt := decimal.NewFromFloat(9500.0) // should be ignored by ON CONFLICT
	err = repo.SaveDailyState(ctx, epochDay, differentStartAttempt, updatedRealEq, true)
	if err != nil {
		t.Fatalf("failed to upsert daily state: %v", err)
	}
	gotStart2, gotReal2, tripped2, found2, err := repo.GetDailyState(ctx, epochDay)
	if err != nil || !found2 {
		t.Fatalf("failed to get daily state after upsert: %v", err)
	}
	if !gotStart2.Equal(startEq) {
		t.Fatalf("session_start_equity was wrongly overwritten on conflict: expected %s, got %s", startEq, gotStart2)
	}
	if !gotReal2.Equal(updatedRealEq) || !tripped2 {
		t.Fatalf("expected updated realEq=%s tripped=true, got realEq=%s tripped=%v", updatedRealEq, gotReal2, tripped2)
	}

	// 2. Test Log Trade
	now := time.Now().UTC()
	err = repo.LogTrade(
		ctx,
		"ORDER_BTC_1",
		"BTCUSDT",
		"LONG",
		decimal.NewFromFloat(1.5),
		decimal.NewFromFloat(65000.0),
		decimal.NewFromFloat(66500.0),
		decimal.NewFromFloat(64000.0),
		decimal.NewFromFloat(67000.0),
		decimal.NewFromFloat(2250.0),
		"TAKE_PROFIT",
		now.Add(-30*time.Minute),
		now,
		-0.005,
		0.023,
		101,
	)
	if err != nil {
		t.Fatalf("failed to log trade: %v", err)
	}

	var sigAuditID int64
	var tradeStratID string
	err = db.conn.QueryRowContext(ctx, "SELECT signal_audit_id, strategy_id FROM trade_ledger WHERE client_order_id = 'ORDER_BTC_1'").Scan(&sigAuditID, &tradeStratID)
	if err != nil || sigAuditID != 101 || tradeStratID != "UNKNOWN" {
		t.Fatalf("expected signal_audit_id=101 strategy_id=UNKNOWN, got %d %q, err=%v", sigAuditID, tradeStratID, err)
	}

	// Verify explicit strategy_id persistence on LogTrade
	err = repo.LogTrade(
		ctx,
		"ORDER_SWEEP_1",
		"AVAXUSDT",
		"SHORT",
		decimal.NewFromFloat(5.0),
		decimal.NewFromFloat(180.0),
		decimal.NewFromFloat(175.0),
		decimal.NewFromFloat(183.0),
		decimal.NewFromFloat(172.0),
		decimal.NewFromFloat(25.0),
		"TAKE_PROFIT",
		now.Add(-15*time.Minute),
		now,
		-0.002,
		0.028,
		102,
		"SLV3_TREND2H_S",
	)
	if err != nil {
		t.Fatalf("failed to log sweep trade: %v", err)
	}
	var sweepTradeStratID string
	err = db.conn.QueryRowContext(ctx, "SELECT strategy_id FROM trade_ledger WHERE client_order_id = 'ORDER_SWEEP_1'").Scan(&sweepTradeStratID)
	if err != nil || sweepTradeStratID != "SLV3_TREND2H_S" {
		t.Fatalf("expected SLV3 trade strategy_id=SLV3_TREND2H_S, got %q, err=%v", sweepTradeStratID, err)
	}

	// 3. Test Log Signal Audit
	sigID, err := repo.LogSignalAudit(
		ctx,
		now,
		"ETHUSDT",
		"LONG",
		3500.0,
		3450.0,
		3480.0,
		45.0,
		1.85,
		0.45,
		0.0001,
		0.025,
		1.45,
		1.20,
		3499.5,
		3432.5,
		3633.5,
		"EXECUTED_LONG",
		"NONE",
		"NONE",
	)
	if err != nil {
		t.Fatalf("failed to log signal audit: %v", err)
	}
	if sigID <= 0 {
		t.Fatalf("expected positive sigID, got %d", sigID)
	}

	var spreadPct, rvol, impulseATRMult, limitPrice, slPrice, tpPrice float64
	var sigStratID string
	err = db.conn.QueryRowContext(ctx, "SELECT spread_pct, rvol, impulse_atr_mult, limit_price, sl_price, tp_price, strategy_id FROM signal_audit_log WHERE id = ?", sigID).Scan(&spreadPct, &rvol, &impulseATRMult, &limitPrice, &slPrice, &tpPrice, &sigStratID)
	if err != nil {
		t.Fatalf("failed to query new columns: %v", err)
	}
	if spreadPct != 0.025 || rvol != 1.45 || impulseATRMult != 1.20 || limitPrice != 3499.5 || slPrice != 3432.5 || tpPrice != 3633.5 || sigStratID != "UNKNOWN" {
		t.Fatalf("unexpected values: spread=%.4f rvol=%.2f impulse=%.2f limit=%.2f sl=%.2f tp=%.2f strat=%q", spreadPct, rvol, impulseATRMult, limitPrice, slPrice, tpPrice, sigStratID)
	}

	sweepSigID, err := repo.LogSignalAudit(
		ctx,
		now,
		"SOLUSDT",
		"SHORT",
		180.0,
		185.0,
		182.0,
		1.5,
		-1.10,
		0.20,
		0.0001,
		0.02,
		1.25,
		0.0,
		179.9,
		182.0,
		175.0,
		"EXECUTED_SHORT",
		"SIGNAL_APPROVED",
		"SLV3_TREND2H_S",
		"SLV3_TREND2H_S",
	)
	if err != nil {
		t.Fatalf("failed to log sweep signal audit: %v", err)
	}
	var sweepSigStratID string
	err = db.conn.QueryRowContext(ctx, "SELECT strategy_id FROM signal_audit_log WHERE id = ?", sweepSigID).Scan(&sweepSigStratID)
	if err != nil || sweepSigStratID != "SLV3_TREND2H_S" {
		t.Fatalf("expected SLV3 signal strategy_id=SLV3_TREND2H_S, got %q, err=%v", sweepSigStratID, err)
	}

	// 4. Test PruneOldSignalAuditLogs
	// Insert 1 old REJECT (10 days ago), 1 old APPROVE (10 days ago), 1 recent REJECT (1 day ago)
	tenDaysAgo := time.Now().UTC().AddDate(0, 0, -10).Format(time.RFC3339Nano)
	oneDayAgo := time.Now().UTC().AddDate(0, 0, -1).Format(time.RFC3339Nano)

	_, _ = db.conn.ExecContext(ctx, `INSERT INTO signal_audit_log (candle_open_time_utc, symbol, close_price, ema200, session_vwap, atr14, bar_delta_zscore, oi_delta_pct, funding_rate, decision, reject_reason_code, created_at_utc) VALUES (?, 'BTCUSDT', 60000, 60000, 60000, 100, 0.5, 0.01, 0.0001, 'REJECT', 'SPREAD_EXCEEDED', ?)`, tenDaysAgo, tenDaysAgo)
	_, _ = db.conn.ExecContext(ctx, `INSERT INTO signal_audit_log (candle_open_time_utc, symbol, close_price, ema200, session_vwap, atr14, bar_delta_zscore, oi_delta_pct, funding_rate, decision, reject_reason_code, created_at_utc) VALUES (?, 'BTCUSDT', 60000, 60000, 60000, 100, 0.5, 0.01, 0.0001, 'APPROVE', 'SIGNAL_APPROVED', ?)`, tenDaysAgo, tenDaysAgo)
	_, _ = db.conn.ExecContext(ctx, `INSERT INTO signal_audit_log (candle_open_time_utc, symbol, close_price, ema200, session_vwap, atr14, bar_delta_zscore, oi_delta_pct, funding_rate, decision, reject_reason_code, created_at_utc) VALUES (?, 'BTCUSDT', 60000, 60000, 60000, 100, 0.5, 0.01, 0.0001, 'REJECT', 'SPREAD_EXCEEDED', ?)`, oneDayAgo, oneDayAgo)

	pruned, err := repo.PruneOldSignalAuditLogs(ctx, 7)
	if err != nil {
		t.Fatalf("failed to prune old signals: %v", err)
	}
	if pruned != 1 {
		t.Fatalf("expected 1 old reject pruned, got %d", pruned)
	}

	var countOldApprove int
	_ = db.conn.QueryRowContext(ctx, "SELECT COUNT(*) FROM signal_audit_log WHERE decision = 'APPROVE'").Scan(&countOldApprove)
	if countOldApprove != 1 {
		t.Fatalf("old APPROVE row should not have been pruned, count=%d", countOldApprove)
	}

	// 5. Test Dry-Run Position Persistence (Save, GetAll, Upsert, Delete)
	pos1 := StoredDryRunPosition{
		ClientOrderID:    "SIM-NEARUSDT-12345",
		Symbol:           "NEARUSDT",
		Side:             "SHORT",
		StrategyID:       "SLV3_TREND2H_S",
		Qty:              decimal.NewFromInt(39),
		EntryPrice:       decimal.NewFromFloat(4.4600),
		EntryFee:         decimal.NewFromFloat(0.08697),
		CurrentSLPrice:   decimal.NewFromFloat(4.5050),
		TPPrice:          decimal.NewFromFloat(4.3930),
		ATRAtEntry:       decimal.NewFromFloat(0.02967),
		LastMarkPrice:    decimal.NewFromFloat(4.4800),
		PeakPrice:        decimal.NewFromFloat(4.4200),
		MarkUpdatedAt:    now,
		OpenedAt:         now,
		IsBreakEvenMoved: false,
		SignalAuditID:    4369,
		MaxMAE:           0.45,
		MaxMFE:           0.10,
	}

	if err := repo.SaveDryRunPosition(ctx, pos1); err != nil {
		t.Fatalf("failed to save dry-run position: %v", err)
	}

	positions, err := repo.GetAllDryRunPositions(ctx)
	if err != nil {
		t.Fatalf("failed to get dry-run positions: %v", err)
	}
	if len(positions) != 1 {
		t.Fatalf("expected 1 position, got %d", len(positions))
	}
	if positions[0].Symbol != "NEARUSDT" || positions[0].ClientOrderID != "SIM-NEARUSDT-12345" || positions[0].SignalAuditID != 4369 || positions[0].StrategyID != "SLV3_TREND2H_S" {
		t.Fatalf("unexpected position data: %+v", positions[0])
	}
	if !positions[0].PeakPrice.Equal(decimal.NewFromFloat(4.4200)) {
		t.Fatalf("expected dryrun PeakPrice 4.4200, got %s", positions[0].PeakPrice)
	}

	// Update break-even, entry fee and price (e.g. after further fills)
	pos1.CurrentSLPrice = decimal.NewFromFloat(4.4550)
	pos1.IsBreakEvenMoved = true
	pos1.EntryFee = decimal.NewFromFloat(0.0450)
	pos1.EntryPrice = decimal.NewFromFloat(4.5100)
	if err := repo.SaveDryRunPosition(ctx, pos1); err != nil {
		t.Fatalf("failed to upsert dry-run position: %v", err)
	}

	positionsAfterUpdate, _ := repo.GetAllDryRunPositions(ctx)
	if len(positionsAfterUpdate) != 1 || !positionsAfterUpdate[0].IsBreakEvenMoved || !positionsAfterUpdate[0].CurrentSLPrice.Equal(decimal.NewFromFloat(4.4550)) {
		t.Fatalf("upsert failed: %+v", positionsAfterUpdate[0])
	}
	if !positionsAfterUpdate[0].EntryFee.Equal(decimal.NewFromFloat(0.0450)) || !positionsAfterUpdate[0].EntryPrice.Equal(decimal.NewFromFloat(4.5100)) {
		t.Fatalf("upsert entry_fee or entry_price failed: %+v", positionsAfterUpdate[0])
	}

	// Delete
	if err := repo.DeleteDryRunPosition(ctx, "SIM-NEARUSDT-12345"); err != nil {
		t.Fatalf("failed to delete dry-run position: %v", err)
	}
	positionsAfterDelete, _ := repo.GetAllDryRunPositions(ctx)
	if len(positionsAfterDelete) != 0 {
		t.Fatalf("expected 0 positions after delete, got %d", len(positionsAfterDelete))
	}

	// 6. Test Live Position Persistence (TD-01)
	livePos := StoredLivePosition{
		Symbol:         "BTCUSDT",
		Side:           "SHORT",
		StrategyID:     "SLV3_TREND2H_S",
		Qty:            decimal.NewFromFloat(0.05),
		EntryPrice:     decimal.NewFromFloat(81000.0),
		SLOrderID:      1234567,
		SLClientAlgoID: "ALGO_SL_BTCUSDT_1",
		SLPrice:        decimal.NewFromFloat(81500.0),
		TPOrderID:      7654321,
		TPClientAlgoID: "ALGO_TP_BTCUSDT_1",
		TPPrice:        decimal.NewFromFloat(80000.0),
		SignalAuditID:  9988,
		OpenedAt:       now,
		MaxMAE:         0.25,
		MaxMFE:         0.80,
		UpdatedAt:      now,
		PeakPrice:      decimal.NewFromFloat(80500.0),
	}

	if err := repo.SaveLivePosition(ctx, livePos); err != nil {
		t.Fatalf("failed to save live position: %v", err)
	}

	livePositions, err := repo.GetAllLivePositions(ctx)
	if err != nil {
		t.Fatalf("failed to get live positions: %v", err)
	}
	if len(livePositions) != 1 {
		t.Fatalf("expected 1 live position, got %d", len(livePositions))
	}
	if livePositions[0].Symbol != "BTCUSDT" || livePositions[0].SLOrderID != 1234567 || !livePositions[0].SLPrice.Equal(decimal.NewFromFloat(81500.0)) || livePositions[0].StrategyID != "SLV3_TREND2H_S" {
		t.Fatalf("unexpected live position data: %+v", livePositions[0])
	}
	if !livePositions[0].PeakPrice.Equal(decimal.NewFromFloat(80500.0)) {
		t.Fatalf("expected live PeakPrice 80500.0, got %s", livePositions[0].PeakPrice)
	}

	// 7. Test GetLatestDailyState (C-05)
	latestStart, latestReal, latestBreaker, latestEpoch, latestFound, err := repo.GetLatestDailyState(ctx)
	if err != nil || !latestFound {
		t.Fatalf("failed to get latest daily state: found=%v, err=%v", latestFound, err)
	}
	if latestEpoch != epochDay || !latestReal.Equal(updatedRealEq) || !latestBreaker {
		t.Fatalf("unexpected latest daily state: epoch=%d, realEq=%s, breaker=%v", latestEpoch, latestReal, latestBreaker)
	}
	_ = latestStart

	// Update live position (e.g. trailing SL move)
	livePos.SLPrice = decimal.NewFromFloat(80900.0)
	livePos.SLOrderID = 9999999
	if err := repo.SaveLivePosition(ctx, livePos); err != nil {
		t.Fatalf("failed to update live position: %v", err)
	}

	updatedLive, err := repo.GetAllLivePositions(ctx)
	if err != nil || len(updatedLive) != 1 {
		t.Fatalf("expected 1 updated live position, got %d, err=%v", len(updatedLive), err)
	}
	if !updatedLive[0].SLPrice.Equal(decimal.NewFromFloat(80900.0)) || updatedLive[0].SLOrderID != 9999999 {
		t.Fatalf("live position update failed: %+v", updatedLive[0])
	}

	// Delete live position
	if err := repo.DeleteLivePosition(ctx, "BTCUSDT"); err != nil {
		t.Fatalf("failed to delete live position: %v", err)
	}
	remainingLive, _ := repo.GetAllLivePositions(ctx)
	if len(remainingLive) != 0 {
		t.Fatalf("expected 0 live positions after delete, got %d", len(remainingLive))
	}

	// 8. Test GetRecentExits (anti-amnesia cooldown persistence across reboot)
	nowUTC := time.Now().UTC()
	// Trade 1: SOLUSDT full exit (STOP_LOSS) 5 mins ago -> should be returned
	_ = repo.LogTrade(ctx, "cid-sol-1", "SOLUSDT", "LONG", decimal.NewFromFloat(1), decimal.NewFromFloat(100), decimal.NewFromFloat(98), decimal.NewFromFloat(98), decimal.NewFromFloat(105), decimal.NewFromFloat(-2), "STOP_LOSS", nowUTC.Add(-10*time.Minute), nowUTC.Add(-5*time.Minute), 0.02, 0.0, 1)

	// Trade 2: ADAUSDT partial take profit 3 mins ago -> should NOT trigger full exit cooldown
	_ = repo.LogTrade(ctx, "cid-ada-tp1", "ADAUSDT", "LONG", decimal.NewFromFloat(1), decimal.NewFromFloat(1), decimal.NewFromFloat(1.05), decimal.NewFromFloat(0.95), decimal.NewFromFloat(1.10), decimal.NewFromFloat(0.05), "PARTIAL_TAKE_PROFIT", nowUTC.Add(-15*time.Minute), nowUTC.Add(-3*time.Minute), 0.0, 0.05, 2)

	// Trade 3: XRPUSDT exit 45 mins ago -> should be excluded by 30 min cutoff
	_ = repo.LogTrade(ctx, "cid-xrp-old", "XRPUSDT", "SHORT", decimal.NewFromFloat(1), decimal.NewFromFloat(0.5), decimal.NewFromFloat(0.52), decimal.NewFromFloat(0.52), decimal.NewFromFloat(0.46), decimal.NewFromFloat(-0.02), "STOP_LOSS", nowUTC.Add(-50*time.Minute), nowUTC.Add(-45*time.Minute), 0.04, 0.0, 3)

	cutoff := nowUTC.Add(-30 * time.Minute)
	recentExits, err := repo.GetRecentExits(ctx, cutoff)
	if err != nil {
		t.Fatalf("failed to query recent exits: %v", err)
	}
	if _, ok := recentExits["ADAUSDT"]; ok {
		t.Fatalf("expected ADAUSDT (PARTIAL_TAKE_PROFIT) to NOT be in recent exits, got: %+v", recentExits)
	}
	if _, ok := recentExits["XRPUSDT"]; ok {
		t.Fatalf("expected XRPUSDT (older than cutoff) to NOT be in recent exits, got: %+v", recentExits)
	}
	if solExit, ok := recentExits["SOLUSDT"]; !ok {
		t.Fatalf("expected SOLUSDT in recent exits, got: %+v", recentExits)
	} else if solExit.ClosedAt.Before(nowUTC.Add(-6*time.Minute)) || solExit.ClosedAt.After(nowUTC.Add(-4*time.Minute)) {
		t.Fatalf("unexpected SOLUSDT exit timestamp: %s", solExit.ClosedAt)
	} else if solExit.ExitReason != "STOP_LOSS" {
		t.Fatalf("expected SOLUSDT exit reason STOP_LOSS, got: %s", solExit.ExitReason)
	}
}

func TestCorruptDecimalFailClosed(t *testing.T) {
	db, err := OpenDB(":memory:")
	if err != nil {
		t.Fatalf("failed to open in-memory sqlite db: %v", err)
	}
	defer func() { _ = db.Close() }()

	repo := NewRepository(db)
	ctx := context.Background()

	// Insert row with corrupt tp_price
	_, err = db.conn.ExecContext(ctx, `
		INSERT INTO dryrun_open_positions (
			client_order_id, symbol, side, qty, initial_qty, entry_price, entry_fee,
			current_sl_price, initial_sl_price, tp_price, atr_at_entry, last_mark_price,
			is_tp1_hit, is_breakeven_moved, protection_tier, signal_audit_id,
			max_mae, max_mfe, peak_price, mark_updated_at_utc, opened_at_utc
		) VALUES (
			'ORDER_CORRUPT', 'ETHUSDT', 'LONG', '1.0', '1.0', '2000.0', '1.0',
			'1950.0', '1950.0', 'NOT_A_DECIMAL', '10.0', '2000.0',
			0, 0, 0, 0,
			0, 0, '2000.0', datetime('now'), datetime('now')
		)
	`)
	if err != nil {
		t.Fatalf("failed to insert test corrupt row: %v", err)
	}

	_, err = repo.GetAllDryRunPositions(ctx)
	if err == nil {
		t.Fatalf("expected error loading positions with corrupt optional decimal, got nil")
	}
}

func TestModeIsolatedDailyStateAndFundingPersistence(t *testing.T) {
	db, err := OpenDB(":memory:")
	if err != nil {
		t.Fatalf("failed to open db: %v", err)
	}
	defer func() { _ = db.Close() }()

	repo := NewRepository(db)
	ctx := context.Background()
	epochDay := int64(20800)

	// Legacy row written for DRY_RUN
	if err := repo.SaveDailyState(ctx, epochDay-1, decimal.NewFromFloat(140.0), decimal.NewFromFloat(145.0), false); err != nil {
		t.Fatalf("legacy SaveDailyState failed: %v", err)
	}

	// LIVE must NOT inherit legacy/DRY_RUN state
	if _, _, _, found, err := repo.GetDailyStateForMode(ctx, "LIVE", epochDay-1); err != nil || found {
		t.Fatalf("expected LIVE mode to stay isolated from legacy DRY_RUN row, got found=%v err=%v", found, err)
	}
	if _, _, _, _, found, err := repo.GetLatestDailyStateForMode(ctx, "LIVE"); err != nil || found {
		t.Fatalf("expected LIVE latest state to stay isolated from legacy DRY_RUN row, got found=%v err=%v", found, err)
	}

	// DRY_RUN should seamlessly fall back to legacy row
	startDR, realDR, _, foundDR, err := repo.GetDailyStateForMode(ctx, "DRY_RUN", epochDay-1)
	if err != nil || !foundDR || !startDR.Equal(decimal.NewFromFloat(140.0)) || !realDR.Equal(decimal.NewFromFloat(145.0)) {
		t.Fatalf("expected DRY_RUN legacy fallback 140/145, got start=%s real=%s found=%v err=%v", startDR, realDR, foundDR, err)
	}

	// Writing both modes for the same epochDay stays completely independent
	if err := repo.SaveDailyStateForMode(ctx, "DRY_RUN", epochDay, decimal.NewFromFloat(150.0), decimal.NewFromFloat(152.0), false); err != nil {
		t.Fatalf("SaveDailyStateForMode DRY_RUN failed: %v", err)
	}
	if err := repo.SaveDailyStateForMode(ctx, "LIVE", epochDay, decimal.NewFromFloat(500.0), decimal.NewFromFloat(490.0), true); err != nil {
		t.Fatalf("SaveDailyStateForMode LIVE failed: %v", err)
	}

	sDR, rDR, bDR, okDR, _ := repo.GetDailyStateForMode(ctx, "DRY_RUN", epochDay)
	sLV, rLV, bLV, okLV, _ := repo.GetDailyStateForMode(ctx, "LIVE", epochDay)
	if !okDR || !okLV || !sDR.Equal(decimal.NewFromFloat(150.0)) || !rDR.Equal(decimal.NewFromFloat(152.0)) || bDR {
		t.Fatalf("unexpected DRY_RUN state: start=%s real=%s breaker=%v ok=%v", sDR, rDR, bDR, okDR)
	}
	if !sLV.Equal(decimal.NewFromFloat(500.0)) || !rLV.Equal(decimal.NewFromFloat(490.0)) || !bLV {
		t.Fatalf("unexpected LIVE state: start=%s real=%s breaker=%v", sLV, rLV, bLV)
	}

	// Out-of-order SaveDailyStateForMode with breakerTripped=false on the SAME UTC day must NOT clear sticky breaker
	if err := repo.SaveDailyStateForMode(ctx, "LIVE", epochDay, decimal.NewFromFloat(500.0), decimal.NewFromFloat(492.0), false); err != nil {
		t.Fatalf("SaveDailyStateForMode LIVE sticky check failed: %v", err)
	}
	_, _, bLVAfter, _, _ := repo.GetDailyStateForMode(ctx, "LIVE", epochDay)
	if !bLVAfter {
		t.Fatalf("expected circuit_breaker_hit to remain sticky (true) on same UTC day after out-of-order false update")
	}

	// DryRun position funding round-trip
	now := time.Now().UTC()
	if err := repo.SaveDryRunPosition(ctx, StoredDryRunPosition{
		ClientOrderID:    "SIM-FUND-1",
		Symbol:           "SOLUSDT",
		Side:             "LONG",
		StrategyID:       "SLV2_CTA4H_L_100M",
		Qty:              decimal.NewFromFloat(2.0),
		InitialQty:       decimal.NewFromFloat(2.0),
		EntryPrice:       decimal.NewFromFloat(100.0),
		EntryFee:         decimal.NewFromFloat(0.04),
		CurrentSLPrice:   decimal.NewFromFloat(97.0),
		InitialSLPrice:   decimal.NewFromFloat(97.0),
		TPPrice:          decimal.NewFromFloat(106.0),
		ATRAtEntry:       decimal.NewFromFloat(1.5),
		LastMarkPrice:    decimal.NewFromFloat(101.0),
		PeakPrice:        decimal.NewFromFloat(101.5),
		MarkUpdatedAt:    now,
		OpenedAt:         now,
		FundingPaid:      decimal.NewFromFloat(0.1234),
		LastFundingEpoch: 60000,
	}); err != nil {
		t.Fatalf("SaveDryRunPosition failed: %v", err)
	}
	loaded, err := repo.GetAllDryRunPositions(ctx)
	if err != nil || len(loaded) != 1 {
		t.Fatalf("GetAllDryRunPositions failed: len=%d err=%v", len(loaded), err)
	}
	if !loaded[0].FundingPaid.Equal(decimal.NewFromFloat(0.1234)) || loaded[0].LastFundingEpoch != 60000 {
		t.Fatalf("funding persistence mismatch: got FundingPaid=%s LastFundingEpoch=%d", loaded[0].FundingPaid, loaded[0].LastFundingEpoch)
	}

	// Late SignalAuditID attachment on SaveDryRunPosition conflict update
	if err := repo.SaveDryRunPosition(ctx, StoredDryRunPosition{
		ClientOrderID:    "SIM-FUND-1",
		Symbol:           "SOLUSDT",
		Side:             "LONG",
		StrategyID:       "SLV2_CTA4H_L_100M",
		Qty:              decimal.NewFromFloat(2.0),
		InitialQty:       decimal.NewFromFloat(2.0),
		EntryPrice:       decimal.NewFromFloat(100.0),
		EntryFee:         decimal.NewFromFloat(0.04),
		CurrentSLPrice:   decimal.NewFromFloat(97.0),
		InitialSLPrice:   decimal.NewFromFloat(97.0),
		TPPrice:          decimal.NewFromFloat(106.0),
		ATRAtEntry:       decimal.NewFromFloat(1.5),
		LastMarkPrice:    decimal.NewFromFloat(101.0),
		PeakPrice:        decimal.NewFromFloat(101.5),
		MarkUpdatedAt:    now,
		OpenedAt:         now,
		SignalAuditID:    777,
		FundingPaid:      decimal.NewFromFloat(0.1234),
		LastFundingEpoch: 60000,
	}); err != nil {
		t.Fatalf("SaveDryRunPosition update SignalAuditID failed: %v", err)
	}
	loadedAfterAudit, _ := repo.GetAllDryRunPositions(ctx)
	if len(loadedAfterAudit) != 1 || loadedAfterAudit[0].SignalAuditID != 777 {
		t.Fatalf("expected updated SignalAuditID=777 persisted on conflict update, got %+v", loadedAfterAudit)
	}

	// Live position TP1OrderID / TP1ClientOrderID round-trip
	if err := repo.SaveLivePosition(ctx, StoredLivePosition{
		Symbol:           "ETHUSDT",
		Side:             "LONG",
		StrategyID:       "SLV2_CTA4H_L_100M",
		Qty:              decimal.NewFromFloat(1.5),
		InitialQty:       decimal.NewFromFloat(1.5),
		EntryPrice:       decimal.NewFromFloat(3000.0),
		SLOrderID:        1001,
		SLClientAlgoID:   "ALGO_SL_ETH",
		SLPrice:          decimal.NewFromFloat(2950.0),
		InitialSLPrice:   decimal.NewFromFloat(2950.0),
		TPPrice:          decimal.NewFromFloat(3100.0),
		TP1Price:         decimal.NewFromFloat(3050.0),
		TP1OrderID:       445566,
		TP1ClientOrderID: "ALGO_TP1_ETH_1",
		OpenedAt:         now,
		UpdatedAt:        now,
	}); err != nil {
		t.Fatalf("SaveLivePosition failed: %v", err)
	}
	liveLoaded, err := repo.GetAllLivePositions(ctx)
	if err != nil || len(liveLoaded) != 1 {
		t.Fatalf("GetAllLivePositions failed: len=%d err=%v", len(liveLoaded), err)
	}
	if liveLoaded[0].TP1OrderID != 445566 || liveLoaded[0].TP1ClientOrderID != "ALGO_TP1_ETH_1" {
		t.Fatalf("expected TP1OrderID=445566 TP1ClientOrderID=ALGO_TP1_ETH_1, got %+v", liveLoaded[0])
	}
}

func TestGetPeakEquityForMode_And_GetRecentStopLossTimes(t *testing.T) {
	db, err := OpenDB(":memory:")
	if err != nil {
		t.Fatalf("failed to open in-memory db: %v", err)
	}
	defer func() { _ = db.Close() }()
	repo := NewRepository(db)
	ctx := context.Background()

	_ = repo.SaveDailyStateForMode(ctx, "DRY_RUN", 20740, decimal.NewFromFloat(100.0), decimal.NewFromFloat(140.0), false)
	_ = repo.SaveDailyStateForMode(ctx, "DRY_RUN", 20741, decimal.NewFromFloat(140.0), decimal.NewFromFloat(120.0), false)
	_ = repo.SaveDailyStateForMode(ctx, "LIVE", 20740, decimal.NewFromFloat(500.0), decimal.NewFromFloat(480.0), false)

	dryPeak, foundDry, err := repo.GetPeakEquityForMode(ctx, "DRY_RUN")
	if err != nil || !foundDry || !dryPeak.Equal(decimal.NewFromFloat(140.0)) {
		t.Fatalf("expected DRY_RUN peak=140.0 found=true, got peak=%s found=%v err=%v", dryPeak, foundDry, err)
	}
	livePeak, foundLive, err := repo.GetPeakEquityForMode(ctx, "LIVE")
	if err != nil || !foundLive || !livePeak.Equal(decimal.NewFromFloat(500.0)) {
		t.Fatalf("expected LIVE peak=500.0 found=true, got peak=%s found=%v err=%v", livePeak, foundLive, err)
	}

	now := time.Date(2026, 11, 1, 12, 0, 0, 0, time.UTC)
	qtyOne := decimal.NewFromInt(1)
	_ = repo.LogTradeForMode(ctx, "LIVE", "T1", "BTCUSDT", "SHORT", qtyOne, decimal.NewFromFloat(100), decimal.NewFromFloat(95), decimal.NewFromFloat(105), decimal.NewFromFloat(90), decimal.NewFromFloat(5), "TAKE_PROFIT", now.Add(-50*time.Minute), now.Add(-20*time.Minute), 0, 0, 1)
	_ = repo.LogTradeForMode(ctx, "LIVE", "T2", "ETHUSDT", "SHORT", qtyOne, decimal.NewFromFloat(100), decimal.NewFromFloat(102), decimal.NewFromFloat(102), decimal.NewFromFloat(95), decimal.NewFromFloat(-2), "STOP_LOSS", now.Add(-55*time.Minute), now.Add(-40*time.Minute), 0, 0, 2, "SLV3_TREND2H_S")
	_ = repo.LogTradeForMode(ctx, "LIVE", "T3", "SOLUSDT", "LONG", qtyOne, decimal.NewFromFloat(100), decimal.NewFromFloat(98), decimal.NewFromFloat(98), decimal.NewFromFloat(105), decimal.NewFromFloat(-2), "STOP_LOSS", now.Add(-30*time.Minute), now.Add(-10*time.Minute), 0, 0, 3, "SLV2_CTA4H_L_100M")
	_ = repo.LogTradeForMode(ctx, "DRY_RUN", "T_DRY", "DOGEUSDT", "SHORT", qtyOne, decimal.NewFromFloat(100), decimal.NewFromFloat(102), decimal.NewFromFloat(102), decimal.NewFromFloat(95), decimal.NewFromFloat(-2), "STOP_LOSS", now.Add(-25*time.Minute), now.Add(-8*time.Minute), 0, 0, 5, "SLV3_TREND2H_S")
	_ = repo.LogTradeForMode(ctx, "LIVE", "T_SLV3_2", "ETHUSDT", "SHORT", qtyOne, decimal.NewFromFloat(100), decimal.NewFromFloat(104), decimal.NewFromFloat(104), decimal.Zero, decimal.NewFromFloat(-4), "STOP_LOSS", now.Add(-12*time.Minute), now.Add(-2*time.Minute), 0, 0, 8, "SLV3_TREND2H_S")
	_ = repo.LogTradeForMode(ctx, "LIVE", "T4", "XRPUSDT", "SHORT", qtyOne, decimal.NewFromFloat(100), decimal.NewFromFloat(99), decimal.NewFromFloat(102), decimal.NewFromFloat(95), decimal.NewFromFloat(1), "PARTIAL_TAKE_PROFIT", now.Add(-20*time.Minute), now.Add(-5*time.Minute), 0, 0, 4, "SLV3_TREND2H_S")

	slLive, err := repo.GetRecentStopLossTimesForMode(ctx, "LIVE", now.Add(-60*time.Minute))
	if err != nil {
		t.Fatalf("GetRecentStopLossTimesForMode(LIVE) failed: %v", err)
	}
	if len(slLive) != 3 || !slLive[0].Equal(now.Add(-40*time.Minute)) || !slLive[2].Equal(now.Add(-2*time.Minute)) {
		t.Fatalf("expected 3 LIVE STOP_LOSS timestamps ascending, got %v", slLive)
	}
	slv2Exits, err := repo.GetRecentExitsByStrategyForMode(ctx, "LIVE", "SLV2_CTA4H_L_100M", now.Add(-60*time.Minute))
	if err != nil || !slv2Exits["SOLUSDT"].ClosedAt.Equal(now.Add(-10*time.Minute)) || slv2Exits["SOLUSDT"].StrategyID != "SLV2_CTA4H_L_100M" {
		t.Fatalf("expected SLV2 exit for SOLUSDT at -10m, got %+v err=%v", slv2Exits["SOLUSDT"], err)
	}
	if _, leaked := slv2Exits["ETHUSDT"]; leaked {
		t.Fatalf("expected SLV3 ETHUSDT not in SLV2 exits, got %+v", slv2Exits)
	}
	slv3Exits, err := repo.GetRecentExitsByStrategyForMode(ctx, "LIVE", "SLV3_TREND2H_S", now.Add(-60*time.Minute))
	if err != nil || !slv3Exits["ETHUSDT"].ClosedAt.Equal(now.Add(-2*time.Minute)) || slv3Exits["ETHUSDT"].StrategyID != "SLV3_TREND2H_S" {
		t.Fatalf("expected SLV3 exit for ETHUSDT at -2m, got %+v err=%v", slv3Exits["ETHUSDT"], err)
	}
	if _, leaked := slv3Exits["BTCUSDT"]; leaked {
		t.Fatalf("expected BTCUSDT not in SLV3 exits, got %+v", slv3Exits)
	}
	slDry, err := repo.GetRecentStopLossTimesForMode(ctx, "DRY_RUN", now.Add(-60*time.Minute))
	if err != nil || len(slDry) != 1 || !slDry[0].Equal(now.Add(-8*time.Minute)) {
		t.Fatalf("expected 1 DRY_RUN STOP_LOSS (-8m), got %v err=%v", slDry, err)
	}

	// Weekly state persistence & sticky breaker per mode
	weekStart := int64(20737)
	if err := repo.SaveWeeklyStateForMode(ctx, "LIVE", weekStart, decimal.NewFromFloat(200.0), decimal.NewFromFloat(186.0), true); err != nil {
		t.Fatalf("SaveWeeklyStateForMode failed: %v", err)
	}
	if err := repo.SaveWeeklyStateForMode(ctx, "LIVE", weekStart, decimal.NewFromFloat(250.0), decimal.NewFromFloat(190.0), false); err != nil {
		t.Fatalf("SaveWeeklyStateForMode update failed: %v", err)
	}
	wStart, wReal, wTripped, wFound, err := repo.GetWeeklyStateForMode(ctx, "LIVE", weekStart)
	if err != nil || !wFound || !wTripped || !wStart.Equal(decimal.NewFromFloat(200.0)) || !wReal.Equal(decimal.NewFromFloat(190.0)) {
		t.Fatalf("unexpected weekly state: start=%s real=%s tripped=%v found=%v err=%v", wStart, wReal, wTripped, wFound, err)
	}
	earliest, okEarliest, err := repo.GetEarliestDailyStartEquitySinceForMode(ctx, "DRY_RUN", 20740)
	if err != nil || !okEarliest || !earliest.Equal(decimal.NewFromFloat(100.0)) {
		t.Fatalf("expected earliest DRY_RUN daily start=100, got %s found=%v err=%v", earliest, okEarliest, err)
	}
}

func TestSQLiteTimestampFixedWidthOrdering_ModeExits_AndLiveOpenedAtUpdate(t *testing.T) {
	db, err := OpenDB(":memory:")
	if err != nil {
		t.Fatalf("failed to open in-memory db: %v", err)
	}
	defer func() { _ = db.Close() }()
	repo := NewRepository(db)
	ctx := context.Background()

	// 1. Boundary second lexicographical ordering test: .000000000Z < .100000000Z < .199999999Z
	baseSec := time.Date(2026, 11, 25, 15, 0, 0, 0, time.UTC)
	t0 := baseSec                                  // 15:00:00.000000000Z
	t1 := baseSec.Add(100 * time.Millisecond)      // 15:00:00.100000000Z (RFC3339Nano ".1Z" used to sort AFTER .199Z!)
	t2 := baseSec.Add(199999999 * time.Nanosecond) // 15:00:00.199999999Z
	qtyOne := decimal.NewFromInt(1)

	_ = repo.LogTradeForMode(ctx, "LIVE", "E_EARLY", "ETHUSDT", "SHORT", qtyOne, decimal.NewFromInt(100), decimal.NewFromInt(102), decimal.NewFromInt(102), decimal.NewFromInt(95), decimal.NewFromInt(-2), "STOP_LOSS", t0.Add(-5*time.Minute), t1, 0, 0, 1, "SLV3_TREND2H_S")
	_ = repo.LogTradeForMode(ctx, "LIVE", "E_LATER", "ETHUSDT", "SHORT", qtyOne, decimal.NewFromInt(100), decimal.NewFromInt(95), decimal.NewFromInt(102), decimal.NewFromInt(95), decimal.NewFromInt(5), "TAKE_PROFIT", t0.Add(-4*time.Minute), t2, 0, 0, 2, "SLV3_TREND2H_S")
	// Same timestamp PARTIAL_TAKE_PROFIT + STOP_LOSS -> outer join must ignore PARTIAL_TAKE_PROFIT
	_ = repo.LogTradeForMode(ctx, "LIVE", "SOL_SL", "SOLUSDT", "SHORT", qtyOne, decimal.NewFromInt(100), decimal.NewFromInt(102), decimal.NewFromInt(102), decimal.NewFromInt(95), decimal.NewFromInt(-2), "STOP_LOSS", t0.Add(-5*time.Minute), t2, 0, 0, 3, "SLV3_TREND2H_S")
	_ = repo.LogTradeForMode(ctx, "LIVE", "SOL_SL_TP1", "SOLUSDT", "SHORT", qtyOne, decimal.NewFromInt(100), decimal.NewFromInt(98), decimal.NewFromInt(102), decimal.NewFromInt(95), decimal.NewFromInt(2), "PARTIAL_TAKE_PROFIT", t0.Add(-5*time.Minute), t2, 0, 0, 3, "SLV3_TREND2H_S")
	// Legacy/empty strategy STOP_LOSS must NEVER trip StoplossGuard for active SLV2/SLV3 sleeves
	_ = repo.LogTradeForMode(ctx, "LIVE", "LEG_SL_1", "BTCUSDT", "SHORT", qtyOne, decimal.NewFromInt(100), decimal.NewFromInt(102), decimal.NewFromInt(102), decimal.NewFromInt(95), decimal.NewFromInt(-2), "STOP_LOSS", t0.Add(-5*time.Minute), t2, 0, 0, 4, "OLD_LEGACY_STRAT")
	_ = repo.LogTradeForMode(ctx, "LIVE", "LEG_SL_2", "BNBUSDT", "SHORT", qtyOne, decimal.NewFromInt(100), decimal.NewFromInt(102), decimal.NewFromInt(102), decimal.NewFromInt(95), decimal.NewFromInt(-2), "STOP_LOSS", t0.Add(-5*time.Minute), t2, 0, 0, 5)
	// DRY_RUN exit must NOT leak into GetRecentExitsForMode(LIVE)
	_ = repo.LogTradeForMode(ctx, "DRY_RUN", "DRY_DOGE", "DOGEUSDT", "SHORT", qtyOne, decimal.NewFromInt(100), decimal.NewFromInt(102), decimal.NewFromInt(102), decimal.NewFromInt(95), decimal.NewFromInt(-2), "STOP_LOSS", t0.Add(-5*time.Minute), t2, 0, 0, 6, "SLV3_TREND2H_S")

	liveExits, err := repo.GetRecentExitsForMode(ctx, "LIVE", baseSec.Add(150*time.Millisecond))
	if err != nil {
		t.Fatalf("GetRecentExitsForMode(LIVE) failed: %v", err)
	}
	if _, leaked := liveExits["DOGEUSDT"]; leaked {
		t.Fatalf("expected DRY_RUN exit NOT to leak into LIVE exits, got %+v", liveExits)
	}
	if rec, ok := liveExits["ETHUSDT"]; !ok || rec.ExitReason != "TAKE_PROFIT" || !rec.ClosedAt.Equal(t2) {
		t.Fatalf("expected ETHUSDT latest exit at t2 TAKE_PROFIT, got %+v ok=%v", rec, ok)
	}
	if rec, ok := liveExits["SOLUSDT"]; !ok || rec.ExitReason != "STOP_LOSS" {
		t.Fatalf("expected SOLUSDT exit STOP_LOSS (ignoring same-ts PARTIAL_TAKE_PROFIT), got %+v ok=%v", rec, ok)
	}

	slTimes, err := repo.GetRecentStopLossTimesForMode(ctx, "LIVE", baseSec.Add(50*time.Millisecond))
	if err != nil || len(slTimes) != 2 || !slTimes[0].Equal(t1) || !slTimes[1].Equal(t2) {
		t.Fatalf("expected 2 SL timestamps ordered [t1, t2], got %v err=%v", slTimes, err)
	}

	// 2. SaveLivePosition ON CONFLICT DO UPDATE must update opened_at_utc
	oldOpen := baseSec.Add(-48 * time.Hour)
	newOpen := baseSec
	_ = repo.SaveLivePosition(ctx, StoredLivePosition{
		Symbol: "AVAXUSDT", Side: "LONG", Qty: qtyOne, EntryPrice: decimal.NewFromInt(20),
		SLPrice: decimal.NewFromInt(19), OpenedAt: oldOpen, UpdatedAt: oldOpen,
	})
	_ = repo.SaveLivePosition(ctx, StoredLivePosition{
		Symbol: "AVAXUSDT", Side: "LONG", Qty: qtyOne, EntryPrice: decimal.NewFromInt(21),
		SLPrice: decimal.NewFromInt(20), OpenedAt: newOpen, UpdatedAt: newOpen,
	})
	loaded, err := repo.GetAllLivePositions(ctx)
	if err != nil || len(loaded) != 1 || !loaded[0].OpenedAt.Equal(newOpen) {
		t.Fatalf("expected SaveLivePosition conflict update to update OpenedAt to %v, got %+v err=%v", newOpen, loaded, err)
	}

	// 3. GetRecentStopLossTimesForMode includes SLV6_H8TREND_L STOP_LOSS and scopes by mode
	slv6Open := baseSec.Add(4*time.Hour + 30*time.Minute)
	_ = repo.LogTradeForMode(ctx, "LIVE", "CID_SLV6_LIVE", "XRPUSDT", "LONG", qtyOne, decimal.NewFromInt(1), decimal.NewFromFloat(0.95), decimal.NewFromFloat(0.95), decimal.Zero, decimal.NewFromFloat(-1), "STOP_LOSS", slv6Open, slv6Open.Add(15*time.Minute), 0, 0, 14, "SLV6_H8TREND_L")
	_ = repo.LogTradeForMode(ctx, "LIVE", "CID_SLV7_LIVE", "DOGEUSDT", "SHORT", qtyOne, decimal.NewFromInt(1), decimal.NewFromFloat(1.05), decimal.NewFromFloat(1.05), decimal.Zero, decimal.NewFromFloat(-1), "STOP_LOSS", slv6Open, slv6Open.Add(20*time.Minute), 0, 0, 15, "SLV7_IDIO8H_S")
	slTimes, slErr := repo.GetRecentStopLossTimesForMode(ctx, "LIVE", slv6Open)
	if slErr != nil || len(slTimes) != 2 || !slTimes[0].Equal(slv6Open.Add(15*time.Minute)) || !slTimes[1].Equal(slv6Open.Add(20*time.Minute)) {
		t.Fatalf("expected SLV6 and SLV7 STOP_LOSS to be included in GetRecentStopLossTimesForMode, got %v err=%v", slTimes, slErr)
	}

	// 4. LogSignalAuditForMode persists isolated LIVE vs DRY_RUN rows
	if _, err := repo.LogSignalAuditForMode(ctx, "DRY_RUN", baseSec, "SOLUSDT", "SHORT", 100, 105, 102, 2, 0.3, 0, 0.0001, 0.02, 80, 1.0, 100, 104, 0, "APPROVE", "SIGNAL_APPROVED", "", "SLV5_PULLBACK1H_S"); err != nil {
		t.Fatalf("LogSignalAuditForMode DRY_RUN failed: %v", err)
	}
	if _, err := repo.LogSignalAuditForMode(ctx, "LIVE", baseSec, "BTCUSDT", "LONG", 60000, 58000, 59000, 500, 0.3, 0, 0.0001, 0.01, 500, 8.0, 60000, 58500, 0, "APPROVE", "SIGNAL_APPROVED", "", "SLV2_CTA4H_L_100M"); err != nil {
		t.Fatalf("LogSignalAuditForMode LIVE failed: %v", err)
	}
	var liveSigCnt, drySigCnt int
	_ = db.conn.QueryRowContext(ctx, `SELECT COUNT(*) FROM signal_audit_log WHERE mode = 'LIVE'`).Scan(&liveSigCnt)
	_ = db.conn.QueryRowContext(ctx, `SELECT COUNT(*) FROM signal_audit_log WHERE mode = 'DRY_RUN'`).Scan(&drySigCnt)
	if liveSigCnt != 1 || drySigCnt != 1 {
		t.Fatalf("expected 1 LIVE and 1 DRY_RUN signal_audit_log row, got live=%d dry=%d", liveSigCnt, drySigCnt)
	}

	// 5. LIVE_TESTNET stays completely isolated from LIVE (mainnet) and DRY_RUN
	_ = repo.SaveDailyStateForMode(ctx, "LIVE_TESTNET", 20750, decimal.NewFromFloat(1000.0), decimal.NewFromFloat(995.0), true)
	_ = repo.SaveWeeklyStateForMode(ctx, "LIVE_TESTNET", 20748, decimal.NewFromFloat(1000.0), decimal.NewFromFloat(995.0), true)
	_ = repo.LogTradeForMode(ctx, "LIVE_TESTNET", "TESTNET_1", "BTCUSDT", "LONG", qtyOne, decimal.NewFromInt(100), decimal.NewFromInt(95), decimal.NewFromInt(95), decimal.NewFromInt(110), decimal.NewFromInt(-5), "STOP_LOSS", baseSec, baseSec.Add(time.Minute), 0, 0, 13, "SLV2_CTA4H_L_100M")
	if _, _, _, foundMain, _ := repo.GetDailyStateForMode(ctx, "LIVE", 20750); foundMain {
		t.Fatalf("expected LIVE_TESTNET daily state isolated from LIVE")
	}
	if _, _, _, foundMainW, _ := repo.GetWeeklyStateForMode(ctx, "LIVE", 20748); foundMainW {
		t.Fatalf("expected LIVE_TESTNET weekly state isolated from LIVE")
	}
	tStart, _, tHit, foundTN, err := repo.GetDailyStateForMode(ctx, "LIVE_TESTNET", 20750)
	if err != nil || !foundTN || !tHit || !tStart.Equal(decimal.NewFromFloat(1000.0)) {
		t.Fatalf("expected isolated LIVE_TESTNET daily state recovered, found=%v hit=%v start=%s err=%v", foundTN, tHit, tStart, err)
	}
}

func TestStorage_ExecutionSlippageLogRoundTrip(t *testing.T) {
	db, err := OpenDB(":memory:")
	if err != nil {
		t.Fatalf("OpenDB failed: %v", err)
	}
	defer func() { _ = db.Close() }()

	repo := NewRepository(db)
	ctx := context.Background()
	execAt := time.Date(2026, 12, 9, 15, 0, 0, 0, time.UTC)

	in1 := model.ExecutionSlippageRecord{
		Mode:            "LIVE",
		ClientOrderID:   "LIVE_SLV2_BTC_1",
		ExchangeOrderID: 12345,
		Symbol:          "BTCUSDT",
		StrategyID:      "SLV2_CTA4H_L_100M",
		Sleeve:          "SLV2",
		PositionSide:    "LONG",
		ExecSide:        "BUY",
		Kind:            "ENTRY_MARKET",
		OrderType:       "MARKET",
		RefSource:       "MID_BBO",
		RefPrice:        decimal.NewFromFloat(50000.0),
		FillPrice:       decimal.NewFromFloat(50050.0),
		Qty:             decimal.NewFromFloat(0.01),
		NotionalUSDT:    decimal.NewFromFloat(500.5),
		SlippageBps:     10.0,
		ExecutedAt:      execAt,
	}
	in2 := model.ExecutionSlippageRecord{
		Mode:            "LIVE",
		ClientOrderID:   "LIVE_SLV3_SOL_2",
		ExchangeOrderID: 67890,
		Symbol:          "SOLUSDT",
		StrategyID:      "SLV3_TREND2H_S",
		Sleeve:          "SLV3",
		PositionSide:    "SHORT",
		ExecSide:        "BUY",
		Kind:            "EXIT_SL",
		ExitReason:      "STOP_LOSS",
		OrderType:       "STOP_MARKET",
		RefSource:       "STOP_TRIGGER",
		RefPrice:        decimal.NewFromFloat(100.0),
		FillPrice:       decimal.NewFromFloat(100.25),
		Qty:             decimal.NewFromFloat(1.5),
		SlippageBps:     25.0,
		ExecutedAt:      execAt.Add(time.Minute),
	}
	if err := repo.LogExecutionSlippage(ctx, in1); err != nil {
		t.Fatalf("LogExecutionSlippage in1 failed: %v", err)
	}
	if err := repo.LogExecutionSlippage(ctx, in2); err != nil {
		t.Fatalf("LogExecutionSlippage in2 failed: %v", err)
	}

	got, err := repo.GetExecutionSlippageLogs(ctx, "LIVE", 10)
	if err != nil {
		t.Fatalf("GetExecutionSlippageLogs failed: %v", err)
	}
	if len(got) != 2 {
		t.Fatalf("expected 2 slippage rows, got %d", len(got))
	}
	// Ordered newest first (in2 then in1)
	if got[0].Kind != "EXIT_SL" || got[0].Sleeve != "SLV3" || got[0].ExitReason != "STOP_LOSS" || got[0].SlippageBps != 25.0 {
		t.Fatalf("unexpected newest slippage row: %+v", got[0])
	}
	if !got[0].NotionalUSDT.Equal(decimal.NewFromFloat(150.375)) {
		t.Fatalf("expected auto-computed notional 150.375, got %s", got[0].NotionalUSDT)
	}
	if got[1].Kind != "ENTRY_MARKET" || got[1].Sleeve != "SLV2" || got[1].RefSource != "MID_BBO" || got[1].SlippageBps != 10.0 {
		t.Fatalf("unexpected older slippage row: %+v", got[1])
	}
	if !got[1].ExecutedAt.Equal(execAt) {
		t.Fatalf("expected ExecutedAt %v, got %v", execAt, got[1].ExecutedAt)
	}
}

func TestStorage_ExecutionOrderLifecycleRoundTripAndMarkouts(t *testing.T) {
	db, err := OpenDB(":memory:")
	if err != nil {
		t.Fatalf("OpenDB failed: %v", err)
	}
	defer func() { _ = db.Close() }()

	repo := NewRepository(db)
	ctx := context.Background()
	subAt := time.Date(2026, 12, 14, 12, 0, 0, 0, time.UTC)

	// 1. Insert SUBMITTED resting LIMIT order
	if err := repo.UpsertExecutionOrderLifecycle(ctx, model.ExecutionOrderLifecycle{
		ClientOrderID: "DRY_SLV2_ETH_1",
		Mode:          "DRY_RUN",
		Symbol:        "ETHUSDT",
		Side:          "LONG",
		StrategyID:    "SLV2_CTA4H_L_100M",
		OrderType:     "LIMIT",
		SignalPrice:   decimal.NewFromFloat(3000.0),
		LimitPrice:    decimal.NewFromFloat(2995.0),
		SLPrice:       decimal.NewFromFloat(2850.0),
		TargetQty:     decimal.NewFromFloat(0.1),
		FilledQty:     decimal.Zero,
		Status:        "SUBMITTED",
		SignalAuditID: 42,
		SubmittedAt:   subAt,
	}); err != nil {
		t.Fatalf("initial upsert failed: %v", err)
	}

	// 2. Partial fill sets FirstFillAt
	firstFillAt := subAt.Add(20 * time.Minute)
	if err := repo.UpsertExecutionOrderLifecycle(ctx, model.ExecutionOrderLifecycle{
		ClientOrderID: "DRY_SLV2_ETH_1",
		Mode:          "DRY_RUN",
		Symbol:        "ETHUSDT",
		Side:          "LONG",
		StrategyID:    "SLV2_CTA4H_L_100M",
		OrderType:     "LIMIT",
		SignalPrice:   decimal.NewFromFloat(3000.0),
		LimitPrice:    decimal.NewFromFloat(2995.0),
		TargetQty:     decimal.NewFromFloat(0.1),
		FilledQty:     decimal.NewFromFloat(0.05),
		AvgFillPrice:  decimal.NewFromFloat(2995.0),
		Status:        "PARTIALLY_FILLED",
		SubmittedAt:   subAt,
		FirstFillAt:   firstFillAt,
	}); err != nil {
		t.Fatalf("partial upsert failed: %v", err)
	}

	// 3. Subsequent FILLED preserves earliest FirstFillAt
	termAt := subAt.Add(35 * time.Minute)
	if err := repo.UpsertExecutionOrderLifecycle(ctx, model.ExecutionOrderLifecycle{
		ClientOrderID:  "DRY_SLV2_ETH_1",
		Mode:           "DRY_RUN",
		Symbol:         "ETHUSDT",
		Side:           "LONG",
		StrategyID:     "SLV2_CTA4H_L_100M",
		OrderType:      "LIMIT",
		SignalPrice:    decimal.NewFromFloat(3000.0),
		LimitPrice:     decimal.NewFromFloat(2995.0),
		TargetQty:      decimal.NewFromFloat(0.1),
		FilledQty:      decimal.NewFromFloat(0.1),
		AvgFillPrice:   decimal.NewFromFloat(2995.0),
		Status:         "FILLED",
		TerminalReason: "FILLED",
		SubmittedAt:    subAt,
		FirstFillAt:    termAt,
		TerminalAt:     termAt,
	}); err != nil {
		t.Fatalf("final upsert failed: %v", err)
	}

	// Verify ListPendingMarkoutOrders ignores orders < 1h old and returns once >= 1h old
	tooYoung, err := repo.ListPendingMarkoutOrders(ctx, "DRY_RUN", subAt.Add(59*time.Minute), 10)
	if err != nil || len(tooYoung) != 0 {
		t.Fatalf("expected 0 pending orders before 1h, got %d err=%v", len(tooYoung), err)
	}
	ready, err := repo.ListPendingMarkoutOrders(ctx, "DRY_RUN", subAt.Add(65*time.Minute), 10)
	if err != nil || len(ready) != 1 {
		t.Fatalf("expected 1 pending order after 1h, got %d err=%v", len(ready), err)
	}

	// Update 1h markout only, preserving NULL 4h and 24h
	m1 := 25.5
	if err := repo.UpdateExecutionOrderMarkouts(ctx, "DRY_SLV2_ETH_1", &m1, nil, nil, subAt.Add(65*time.Minute)); err != nil {
		t.Fatalf("UpdateExecutionOrderMarkouts 1h failed: %v", err)
	}
	// Resolve 4h & 24h while passing a new m1 value — existing non-null m1 must be preserved via COALESCE
	m1Alt := 999.0
	m4 := 80.0
	m24 := 140.0
	if err := repo.UpdateExecutionOrderMarkouts(ctx, "DRY_SLV2_ETH_1", &m1Alt, &m4, &m24, subAt.Add(25*time.Hour)); err != nil {
		t.Fatalf("UpdateExecutionOrderMarkouts 4h/24h failed: %v", err)
	}

	rem, err := repo.ListPendingMarkoutOrders(ctx, "DRY_RUN", subAt.Add(26*time.Hour), 10)
	if err != nil || len(rem) != 0 {
		t.Fatalf("expected 0 pending orders once all horizons resolved, got %d err=%v", len(rem), err)
	}

	gotAll, err := repo.GetExecutionOrderLifecycles(ctx, "DRY_RUN", subAt.Add(-time.Hour), subAt.Add(time.Hour))
	if err != nil || len(gotAll) != 1 {
		t.Fatalf("GetExecutionOrderLifecycles failed: got=%d err=%v", len(gotAll), err)
	}
	row := gotAll[0]
	if row.Sleeve != "SLV2" || row.Status != "FILLED" || !row.FirstFillAt.Equal(firstFillAt) || row.SignalAuditID != 42 {
		t.Fatalf("unexpected row fields: %+v", row)
	}
	if row.Markout1hBps == nil || *row.Markout1hBps != 25.5 || row.Markout4hBps == nil || *row.Markout4hBps != 80.0 || row.Markout24hBps == nil || *row.Markout24hBps != 140.0 {
		t.Fatalf("unexpected markouts: 1h=%v 4h=%v 24h=%v", row.Markout1hBps, row.Markout4hBps, row.Markout24hBps)
	}
}

func TestStorage_PeakStateRoundTrip(t *testing.T) {
	db, err := OpenDB(":memory:")
	if err != nil {
		t.Fatalf("OpenDB failed: %v", err)
	}
	defer func() { _ = db.Close() }()

	repo := NewRepository(db)
	ctx := context.Background()

	_, _, found, err := repo.GetPeakStateForMode(ctx, "LIVE")
	if err != nil || found {
		t.Fatalf("expected empty initial peak state, found=%v err=%v", found, err)
	}

	if err := repo.SavePeakStateForMode(ctx, "LIVE", decimal.NewFromFloat(250.5), false); err != nil {
		t.Fatalf("SavePeakStateForMode unlatched failed: %v", err)
	}
	peak, hit, found, err := repo.GetPeakStateForMode(ctx, "LIVE")
	if err != nil || !found || hit || !peak.Equal(decimal.NewFromFloat(250.5)) {
		t.Fatalf("unexpected unlatched peak state: peak=%s hit=%v found=%v err=%v", peak, hit, found, err)
	}

	if err := repo.SavePeakStateForMode(ctx, "LIVE", decimal.NewFromFloat(250.5), true); err != nil {
		t.Fatalf("SavePeakStateForMode latched failed: %v", err)
	}
	peak, hit, found, err = repo.GetPeakStateForMode(ctx, "LIVE")
	if err != nil || !found || !hit || !peak.Equal(decimal.NewFromFloat(250.5)) {
		t.Fatalf("expected latched peak state preserved, peak=%s hit=%v found=%v err=%v", peak, hit, found, err)
	}
}

func TestStorage_PeakStateMonotonicAndExplicitReset(t *testing.T) {
	db, err := OpenDB(":memory:")
	if err != nil {
		t.Fatalf("OpenDB failed: %v", err)
	}
	defer func() { _ = db.Close() }()

	repo := NewRepository(db)
	ctx := context.Background()

	if err := repo.SavePeakStateForMode(ctx, "LIVE", decimal.NewFromFloat(250.5), true); err != nil {
		t.Fatalf("initial SavePeakStateForMode failed: %v", err)
	}

	// Out-of-order stale downgrade attempt (lower peak & unlatched) must NEVER lower peak or unlatch breaker.
	if err := repo.SavePeakStateForMode(ctx, "LIVE", decimal.NewFromFloat(200.0), false); err != nil {
		t.Fatalf("stale downgrade SavePeakStateForMode failed: %v", err)
	}
	peak, hit, found, err := repo.GetPeakStateForMode(ctx, "LIVE")
	if err != nil || !found || !hit || !peak.Equal(decimal.NewFromFloat(250.5)) {
		t.Fatalf("expected monotonic guard to preserve peak=250.5 hit=true, got peak=%s hit=%v found=%v err=%v", peak, hit, found, err)
	}

	// Raising peak with breakerTripped=false must raise peak while still keeping hit=true latched.
	if err := repo.SavePeakStateForMode(ctx, "LIVE", decimal.NewFromFloat(300.0), false); err != nil {
		t.Fatalf("higher peak SavePeakStateForMode failed: %v", err)
	}
	peak, hit, found, err = repo.GetPeakStateForMode(ctx, "LIVE")
	if err != nil || !found || !hit || !peak.Equal(decimal.NewFromFloat(300.0)) {
		t.Fatalf("expected peak=300.0 hit=true, got peak=%s hit=%v found=%v err=%v", peak, hit, found, err)
	}

	// Concurrent writers under -race must end at max peak and latched=true.
	var wg sync.WaitGroup
	for i := 0; i < 16; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			p := decimal.NewFromFloat(280.0 + float64(idx)*5.0)
			_ = repo.SavePeakStateForMode(ctx, "LIVE", p, idx%2 == 0)
		}(i)
	}
	wg.Wait()
	expectedMax := decimal.NewFromFloat(280.0 + 15.0*5.0)
	peak, hit, found, err = repo.GetPeakStateForMode(ctx, "LIVE")
	if err != nil || !found || !hit || !peak.Equal(expectedMax) {
		t.Fatalf("expected concurrent writes peak=%s hit=true, got peak=%s hit=%v err=%v", expectedMax, peak, hit, err)
	}

	// Explicit ResetPeakStateForMode must clear both peak and latched flag.
	if err := repo.ResetPeakStateForMode(ctx, "LIVE"); err != nil {
		t.Fatalf("ResetPeakStateForMode failed: %v", err)
	}
	peak, hit, found, err = repo.GetPeakStateForMode(ctx, "LIVE")
	if err != nil || !found || hit || !peak.IsZero() {
		t.Fatalf("expected ResetPeakStateForMode to reset to 0/false, got peak=%s hit=%v found=%v err=%v", peak, hit, found, err)
	}
}

func TestStorage_SynchronousFullAndVacuumIntoAndAtomicDryRunClose(t *testing.T) {
	dir := t.TempDir()
	dbPath := dir + "/trml.db"
	db, err := OpenDB(dbPath)
	if err != nil {
		t.Fatalf("OpenDB failed: %v", err)
	}
	defer func() { _ = db.Close() }()

	var syncMode int
	if err := db.conn.QueryRow("PRAGMA synchronous;").Scan(&syncMode); err != nil {
		t.Fatalf("PRAGMA synchronous scan failed: %v", err)
	}
	if syncMode != 2 {
		t.Fatalf("expected PRAGMA synchronous = FULL (2), got %d", syncMode)
	}

	repo := NewRepository(db)
	ctx := context.Background()
	now := time.Date(2026, 12, 24, 12, 0, 0, 0, time.UTC)

	if err := repo.SaveDryRunPosition(ctx, StoredDryRunPosition{
		ClientOrderID:  "DRY_ATOM_1",
		Symbol:         "ETHUSDT",
		Side:           "LONG",
		StrategyID:     "SLV2_CTA4H_L_100M",
		Qty:            decimal.NewFromFloat(0.1),
		InitialQty:     decimal.NewFromFloat(0.1),
		EntryPrice:     decimal.NewFromFloat(3000),
		CurrentSLPrice: decimal.NewFromFloat(2900),
		InitialSLPrice: decimal.NewFromFloat(2900),
		OpenedAt:       now,
	}); err != nil {
		t.Fatalf("SaveDryRunPosition failed: %v", err)
	}

	// Empty clientOrderID must fail without deleting open position.
	if err := repo.RecordDryRunTradeCloseTx(ctx, DryRunTradeCloseParams{Symbol: "ETHUSDT"}); err == nil {
		t.Fatalf("expected error on empty clientOrderID")
	}
	openBefore, err := repo.GetAllDryRunPositions(ctx)
	if err != nil || len(openBefore) != 1 {
		t.Fatalf("expected open position untouched after failed tx, got len=%d err=%v", len(openBefore), err)
	}

	// Valid atomic close commits ledger + deletes open position + updates daily/weekly states.
	day := now.Unix() / 86400
	week := (day - 3) / 7 * 7
	if err := repo.RecordDryRunTradeCloseTx(ctx, DryRunTradeCloseParams{
		ClientOrderID:      "DRY_ATOM_1",
		Symbol:             "ETHUSDT",
		Side:               "LONG",
		StrategyID:         "SLV2_CTA4H_L_100M",
		Qty:                decimal.NewFromFloat(0.1),
		EntryPrice:         decimal.NewFromFloat(3000),
		ExitPrice:          decimal.NewFromFloat(3100),
		SLPrice:            decimal.NewFromFloat(2900),
		NetPnL:             decimal.NewFromFloat(9.5),
		ExitReason:         "TRAILING_STOP",
		OpenedAt:           now,
		ClosedAt:           now.Add(2 * time.Hour),
		UpdateRiskStates:   true,
		EpochDay:           day,
		SessionStartEquity: decimal.NewFromFloat(200),
		PureRealizedEquity: decimal.NewFromFloat(209.5),
		DailyBreakerHit:    false,
		WeekStartEpochDay:  week,
		WeekStartEquity:    decimal.NewFromFloat(200),
		WeeklyBreakerHit:   false,
	}); err != nil {
		t.Fatalf("RecordDryRunTradeCloseTx failed: %v", err)
	}

	openAfter, err := repo.GetAllDryRunPositions(ctx)
	if err != nil || len(openAfter) != 0 {
		t.Fatalf("expected 0 open dry-run positions after atomic close, got len=%d err=%v", len(openAfter), err)
	}
	var ledgerCount int
	if err := db.conn.QueryRow("SELECT COUNT(*) FROM trade_ledger WHERE client_order_id = 'DRY_ATOM_1'").Scan(&ledgerCount); err != nil || ledgerCount != 1 {
		t.Fatalf("expected 1 ledger row for DRY_ATOM_1, got %d err=%v", ledgerCount, err)
	}
	_, dEq, _, dFound, err := repo.GetDailyStateForMode(ctx, "DRY_RUN", day)
	if err != nil || !dFound || !dEq.Equal(decimal.NewFromFloat(209.5)) {
		t.Fatalf("expected daily realized=209.5, got %s found=%v err=%v", dEq, dFound, err)
	}
	_, wEq, _, wFound, err := repo.GetWeeklyStateForMode(ctx, "DRY_RUN", week)
	if err != nil || !wFound || !wEq.Equal(decimal.NewFromFloat(209.5)) {
		t.Fatalf("expected weekly realized=209.5, got %s found=%v err=%v", wEq, wFound, err)
	}

	// Online backup via VACUUM INTO must produce a readable snapshot with the ledger row.
	backupPath := dir + "/backup.db"
	if err := repo.VacuumInto(ctx, backupPath); err != nil {
		t.Fatalf("VacuumInto failed: %v", err)
	}
	bdb, err := OpenDB(backupPath)
	if err != nil {
		t.Fatalf("OpenDB(backup) failed: %v", err)
	}
	defer func() { _ = bdb.Close() }()
	var backupCount int
	if err := bdb.conn.QueryRow("SELECT COUNT(*) FROM trade_ledger WHERE client_order_id = 'DRY_ATOM_1'").Scan(&backupCount); err != nil || backupCount != 1 {
		t.Fatalf("expected backup DB to contain 1 ledger row, got %d err=%v", backupCount, err)
	}
}

func TestStorage_LiveEntryIntentsRoundTrip(t *testing.T) {
	db, err := OpenDB(":memory:")
	if err != nil {
		t.Fatalf("OpenDB failed: %v", err)
	}
	defer func() { _ = db.Close() }()
	repo := NewRepository(db)
	ctx := context.Background()
	now := time.Date(2026, 12, 24, 14, 0, 0, 0, time.UTC)

	if err := repo.SaveLiveEntryIntent(ctx, StoredLiveEntryIntent{
		ClientOrderID:  "INT_1",
		Symbol:         "SOLUSDT",
		Side:           "LONG",
		StrategyID:     "SLV2_CTA4H_L_100M",
		EntryOrderType: "LIMIT",
		Qty:            decimal.NewFromFloat(1.5),
		LimitPrice:     decimal.NewFromFloat(100),
		SLPrice:        decimal.NewFromFloat(95),
		TPPrice:        decimal.Zero,
		ATRAtEntry:     decimal.NewFromFloat(2.5),
		SignalAuditID:  99,
		CreatedAt:      now,
	}); err != nil {
		t.Fatalf("SaveLiveEntryIntent failed: %v", err)
	}
	got, err := repo.GetAllLiveEntryIntents(ctx)
	if err != nil || len(got) != 1 {
		t.Fatalf("expected 1 intent, got len=%d err=%v", len(got), err)
	}
	if got[0].ClientOrderID != "INT_1" || got[0].StrategyID != "SLV2_CTA4H_L_100M" || !got[0].SLPrice.Equal(decimal.NewFromFloat(95)) || !got[0].ATRAtEntry.Equal(decimal.NewFromFloat(2.5)) {
		t.Fatalf("unexpected intent round-trip: %+v", got[0])
	}
	if err := repo.DeleteLiveEntryIntent(ctx, "INT_1"); err != nil {
		t.Fatalf("DeleteLiveEntryIntent failed: %v", err)
	}
	got, err = repo.GetAllLiveEntryIntents(ctx)
	if err != nil || len(got) != 0 {
		t.Fatalf("expected 0 intents after delete, got len=%d err=%v", len(got), err)
	}
}

func TestStorage_DailyOrderCounterMonotonicAndModeIsolated(t *testing.T) {
	dbPath := filepath.Join(t.TempDir(), "order_counter.db")
	db, err := OpenDB(dbPath)
	if err != nil {
		t.Fatalf("OpenDB failed: %v", err)
	}
	repo := NewRepository(db)
	ctx := context.Background()
	day := int64(20811)

	if err := repo.SaveDailyOrderCountForMode(ctx, "DRY_RUN", day, 7); err != nil {
		t.Fatalf("SaveDailyOrderCountForMode DRY_RUN failed: %v", err)
	}
	// Stale lower write must never decrement persisted counter.
	if err := repo.SaveDailyOrderCountForMode(ctx, "DRY_RUN", day, 3); err != nil {
		t.Fatalf("stale SaveDailyOrderCountForMode failed: %v", err)
	}
	if err := repo.SaveDailyOrderCountForMode(ctx, "LIVE", day, 12); err != nil {
		t.Fatalf("SaveDailyOrderCountForMode LIVE failed: %v", err)
	}
	_ = db.Close()

	// Reopen DB to confirm restart persistence.
	db2, err := OpenDB(dbPath)
	if err != nil {
		t.Fatalf("reopen OpenDB failed: %v", err)
	}
	defer func() { _ = db2.Close() }()
	repo2 := NewRepository(db2)

	gotDry, err := repo2.GetDailyOrderCountForMode(ctx, "DRY_RUN", day)
	if err != nil || gotDry != 7 {
		t.Fatalf("expected DRY_RUN count=7 after reopen, got %d err=%v", gotDry, err)
	}
	gotLive, err := repo2.GetDailyOrderCountForMode(ctx, "LIVE", day)
	if err != nil || gotLive != 12 {
		t.Fatalf("expected LIVE count=12 after reopen, got %d err=%v", gotLive, err)
	}
	gotNext, err := repo2.GetDailyOrderCountForMode(ctx, "DRY_RUN", day+1)
	if err != nil || gotNext != 0 {
		t.Fatalf("expected next UTC day count=0, got %d err=%v", gotNext, err)
	}
}

func TestStorage_TradeLedgerConfigHashAndMigration(t *testing.T) {
	dbPath := filepath.Join(t.TempDir(), "legacy_hash.db")
	rawDB, err := sql.Open("sqlite", dbPath)
	if err != nil {
		t.Fatalf("sql.Open failed: %v", err)
	}
	// Create pre-Stage-4 trade_ledger without config_hash column.
	legacyDDL := `
	CREATE TABLE trade_ledger (
		client_order_id TEXT PRIMARY KEY,
		symbol TEXT NOT NULL,
		side TEXT NOT NULL,
		qty TEXT NOT NULL,
		entry_price TEXT NOT NULL,
		exit_price TEXT NOT NULL,
		sl_price_initial TEXT NOT NULL,
		tp_price_initial TEXT NOT NULL,
		net_pnl_usdt TEXT NOT NULL,
		mae_pct REAL NOT NULL DEFAULT 0.0,
		mfe_pct REAL NOT NULL DEFAULT 0.0,
		exit_reason TEXT NOT NULL,
		opened_at_utc TEXT NOT NULL,
		closed_at_utc TEXT NOT NULL
	);`
	if _, err := rawDB.Exec(legacyDDL); err != nil {
		t.Fatalf("create legacy table failed: %v", err)
	}
	_ = rawDB.Close()

	db, err := OpenDB(dbPath)
	if err != nil {
		t.Fatalf("OpenDB migration failed: %v", err)
	}
	defer func() { _ = db.Close() }()
	repo := NewRepository(db)
	ctx := context.Background()
	now := time.Date(2026, 12, 24, 15, 0, 0, 0, time.UTC)
	const wantHash = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"

	if err := repo.LogTradeRecord(ctx, TradeLedgerRecord{
		Mode:          "LIVE",
		ClientOrderID: "LIVE_HASH_1",
		Symbol:        "SOLUSDT",
		Side:          "LONG",
		StrategyID:    "SLV2_CTA4H_L_100M",
		ConfigHash:    wantHash,
		Qty:           decimal.NewFromInt(1),
		EntryPrice:    decimal.NewFromInt(100),
		ExitPrice:     decimal.NewFromInt(105),
		SLPrice:       decimal.NewFromInt(95),
		TPPrice:       decimal.Zero,
		NetPnL:        decimal.NewFromInt(5),
		ExitReason:    "TRAILING_STOP",
		OpenedAt:      now,
		ClosedAt:      now.Add(time.Hour),
	}); err != nil {
		t.Fatalf("LogTradeRecord failed: %v", err)
	}
	// Upsert with empty ConfigHash must preserve existing non-empty hash.
	if err := repo.LogTradeForMode(ctx, "LIVE", "LIVE_HASH_1", "SOLUSDT", "LONG",
		decimal.NewFromInt(1), decimal.NewFromInt(100), decimal.NewFromInt(105),
		decimal.NewFromInt(95), decimal.Zero, decimal.NewFromInt(5), "TRAILING_STOP",
		now, now.Add(time.Hour), 0, 0, 0, "SLV2_CTA4H_L_100M"); err != nil {
		t.Fatalf("LogTradeForMode conflict update failed: %v", err)
	}
	var gotHash string
	if err := db.conn.QueryRowContext(ctx, `SELECT config_hash FROM trade_ledger WHERE client_order_id = 'LIVE_HASH_1'`).Scan(&gotHash); err != nil {
		t.Fatalf("query live config_hash failed: %v", err)
	}
	if gotHash != wantHash {
		t.Fatalf("expected preserved config_hash %q, got %q", wantHash, gotHash)
	}

	if err := repo.RecordDryRunTradeCloseTx(ctx, DryRunTradeCloseParams{
		ClientOrderID: "DRY_HASH_1",
		Symbol:        "ADAUSDT",
		Side:          "SHORT",
		StrategyID:    "SLV3_TREND2H_S",
		ConfigHash:    wantHash,
		Qty:           decimal.NewFromInt(10),
		EntryPrice:    decimal.NewFromInt(1),
		ExitPrice:     decimal.NewFromFloat(0.9),
		SLPrice:       decimal.NewFromFloat(1.05),
		TPPrice:       decimal.Zero,
		NetPnL:        decimal.NewFromInt(1),
		ExitReason:    "TRAILING_STOP",
		OpenedAt:      now,
		ClosedAt:      now.Add(2 * time.Hour),
	}); err != nil {
		t.Fatalf("RecordDryRunTradeCloseTx failed: %v", err)
	}
	var gotDryHash string
	if err := db.conn.QueryRowContext(ctx, `SELECT config_hash FROM trade_ledger WHERE client_order_id = 'DRY_HASH_1'`).Scan(&gotDryHash); err != nil {
		t.Fatalf("query dry-run config_hash failed: %v", err)
	}
	if gotDryHash != wantHash {
		t.Fatalf("expected dry-run config_hash %q, got %q", wantHash, gotDryHash)
	}
}

func TestStorage_IntentModeIsolationLiveClientOrderIDAndLifecycleGuard(t *testing.T) {
	db, err := OpenDB(":memory:")
	if err != nil {
		t.Fatalf("OpenDB failed: %v", err)
	}
	defer func() { _ = db.Close() }()
	repo := NewRepository(db)
	ctx := context.Background()
	now := time.Now().UTC()

	// Save DRY_RUN and LIVE intents into shared table and verify strict mode isolation.
	if err := repo.SaveLiveEntryIntent(ctx, StoredLiveEntryIntent{
		ClientOrderID: "DRY_INT_1", Mode: "DRY_RUN", Symbol: "SOLUSDT", Side: "LONG",
		StrategyID: "SLV2", Qty: decimal.NewFromInt(1), LimitPrice: decimal.NewFromInt(100), SLPrice: decimal.NewFromInt(95), CreatedAt: now,
	}); err != nil {
		t.Fatalf("save dry intent: %v", err)
	}
	if err := repo.SaveLiveEntryIntent(ctx, StoredLiveEntryIntent{
		ClientOrderID: "LIVE_INT_1", Mode: "LIVE", Symbol: "ETHUSDT", Side: "SHORT",
		StrategyID: "SLV3", Qty: decimal.NewFromInt(1), LimitPrice: decimal.NewFromInt(2000), SLPrice: decimal.NewFromInt(2100), CreatedAt: now,
	}); err != nil {
		t.Fatalf("save live intent: %v", err)
	}
	liveIntents, err := repo.GetAllLiveEntryIntents(ctx)
	if err != nil || len(liveIntents) != 1 || liveIntents[0].ClientOrderID != "LIVE_INT_1" {
		t.Fatalf("expected only LIVE intent from GetAllLiveEntryIntents, got %+v err=%v", liveIntents, err)
	}
	dryIntents, err := repo.GetAllEntryIntentsForMode(ctx, "DRY_RUN")
	if err != nil || len(dryIntents) != 1 || dryIntents[0].ClientOrderID != "DRY_INT_1" {
		t.Fatalf("expected only DRY_RUN intent, got %+v err=%v", dryIntents, err)
	}

	// Verify live_open_positions persists client_order_id across restart.
	if err := repo.SaveLivePosition(ctx, StoredLivePosition{
		Symbol: "BTCUSDT", ClientOrderID: "BOT_BTC_L_99", Side: "LONG", StrategyID: "SLV6",
		Qty: decimal.NewFromFloat(0.1), EntryPrice: decimal.NewFromInt(60000), SLPrice: decimal.NewFromInt(58000), OpenedAt: now,
	}); err != nil {
		t.Fatalf("SaveLivePosition: %v", err)
	}
	livePos, err := repo.GetAllLivePositions(ctx)
	if err != nil || len(livePos) != 1 || livePos[0].ClientOrderID != "BOT_BTC_L_99" {
		t.Fatalf("expected persisted client_order_id BOT_BTC_L_99, got %+v err=%v", livePos, err)
	}

	// Verify delayed "NEW" lifecycle upsert cannot downgrade terminal "FILLED".
	if err := repo.UpsertExecutionOrderLifecycle(ctx, model.ExecutionOrderLifecycle{
		ClientOrderID: "LC_1", Mode: "LIVE", Symbol: "SOLUSDT", Side: "LONG",
		StrategyID: "SLV2", TargetQty: decimal.NewFromInt(1), FilledQty: decimal.NewFromInt(1),
		LimitPrice: decimal.NewFromInt(100), Status: "FILLED", SubmittedAt: now, TerminalAt: now,
	}); err != nil {
		t.Fatalf("upsert FILLED: %v", err)
	}
	if err := repo.UpsertExecutionOrderLifecycle(ctx, model.ExecutionOrderLifecycle{
		ClientOrderID: "LC_1", Mode: "LIVE", Symbol: "SOLUSDT", Side: "LONG",
		StrategyID: "SLV2", TargetQty: decimal.NewFromInt(1), FilledQty: decimal.Zero,
		LimitPrice: decimal.NewFromInt(100), Status: "NEW", SubmittedAt: now,
	}); err != nil {
		t.Fatalf("upsert delayed NEW: %v", err)
	}
	var gotStatus string
	if err := db.conn.QueryRowContext(ctx, `SELECT status FROM execution_order_lifecycle WHERE client_order_id = 'LC_1'`).Scan(&gotStatus); err != nil {
		t.Fatalf("query status: %v", err)
	}
	if gotStatus != "FILLED" {
		t.Fatalf("expected delayed NEW NOT to overwrite FILLED, got %s", gotStatus)
	}
}

func TestLiveOpenPositions_ModeIsolationAndLegacySchemaMigration(t *testing.T) {
	ctx := context.Background()
	now := time.Now().UTC()

	// 1. Fresh DB: same symbol coexists under LIVE and LIVE_TESTNET without collision.
	db, err := OpenDB(":memory:")
	if err != nil {
		t.Fatalf("OpenDB: %v", err)
	}
	defer func() { _ = db.Close() }()
	repo := NewRepository(db)

	if err := repo.SaveLivePosition(ctx, StoredLivePosition{
		Mode: "LIVE", Symbol: "SOLUSDT", Side: "LONG", StrategyID: "SLV2",
		Qty: decimal.NewFromInt(1), EntryPrice: decimal.NewFromInt(100), SLPrice: decimal.NewFromInt(95), OpenedAt: now,
	}); err != nil {
		t.Fatalf("Save LIVE: %v", err)
	}
	if err := repo.SaveLivePosition(ctx, StoredLivePosition{
		Mode: "LIVE_TESTNET", Symbol: "SOLUSDT", Side: "SHORT", StrategyID: "SLV3",
		Qty: decimal.NewFromInt(2), EntryPrice: decimal.NewFromInt(110), SLPrice: decimal.NewFromInt(115), OpenedAt: now,
	}); err != nil {
		t.Fatalf("Save LIVE_TESTNET: %v", err)
	}
	liveRows, err := repo.GetAllLivePositionsForMode(ctx, "LIVE")
	if err != nil || len(liveRows) != 1 || liveRows[0].Side != "LONG" || liveRows[0].Mode != "LIVE" {
		t.Fatalf("unexpected LIVE rows: %+v err=%v", liveRows, err)
	}
	testRows, err := repo.GetAllLivePositionsForMode(ctx, "LIVE_TESTNET")
	if err != nil || len(testRows) != 1 || testRows[0].Side != "SHORT" || testRows[0].Mode != "LIVE_TESTNET" {
		t.Fatalf("unexpected LIVE_TESTNET rows: %+v err=%v", testRows, err)
	}
	if err := repo.DeleteLivePositionForMode(ctx, "LIVE_TESTNET", "SOLUSDT"); err != nil {
		t.Fatalf("Delete LIVE_TESTNET: %v", err)
	}
	liveAfter, _ := repo.GetAllLivePositionsForMode(ctx, "LIVE")
	testAfter, _ := repo.GetAllLivePositionsForMode(ctx, "LIVE_TESTNET")
	if len(liveAfter) != 1 || len(testAfter) != 0 {
		t.Fatalf("mode delete leaked: live=%d testnet=%d", len(liveAfter), len(testAfter))
	}

	// 2. Legacy DB (symbol TEXT PRIMARY KEY without mode column) migrates cleanly preserving rows under LIVE.
	dbFile := t.TempDir() + "/legacy_live.db"
	rawConn, err := sql.Open("sqlite", dbFile)
	if err != nil {
		t.Fatalf("open legacy db: %v", err)
	}
	_, err = rawConn.Exec(`
		CREATE TABLE live_open_positions (
			symbol TEXT PRIMARY KEY,
			side TEXT NOT NULL,
			strategy_id TEXT NOT NULL DEFAULT 'UNKNOWN',
			qty TEXT NOT NULL,
			entry_price TEXT NOT NULL,
			sl_order_id INTEGER NOT NULL DEFAULT 0,
			sl_client_algo_id TEXT NOT NULL DEFAULT '',
			sl_price TEXT NOT NULL,
			tp_order_id INTEGER NOT NULL DEFAULT 0,
			tp_client_algo_id TEXT NOT NULL DEFAULT '',
			tp_price TEXT NOT NULL,
			signal_audit_id INTEGER NOT NULL DEFAULT 0,
			opened_at_utc TEXT NOT NULL,
			max_mae REAL NOT NULL DEFAULT 0.0,
			max_mfe REAL NOT NULL DEFAULT 0.0,
			updated_at_utc TEXT NOT NULL
		);
		INSERT INTO live_open_positions (symbol, side, strategy_id, qty, entry_price, sl_price, tp_price, opened_at_utc, updated_at_utc)
		VALUES ('ETHUSDT', 'LONG', 'SLV6', '0.5', '2500', '2400', '0', '2026-12-01T00:00:00Z', '2026-12-01T01:00:00Z');
	`)
	_ = rawConn.Close()
	if err != nil {
		t.Fatalf("seed legacy schema: %v", err)
	}
	migDB, err := OpenDB(dbFile)
	if err != nil {
		t.Fatalf("OpenDB migration failed: %v", err)
	}
	defer func() { _ = migDB.Close() }()
	migRepo := NewRepository(migDB)
	migrated, err := migRepo.GetAllLivePositionsForMode(ctx, "LIVE")
	if err != nil || len(migrated) != 1 || migrated[0].Symbol != "ETHUSDT" || migrated[0].StrategyID != "SLV6" {
		t.Fatalf("expected migrated ETHUSDT under LIVE, got %+v err=%v", migrated, err)
	}
	// Inserting same symbol under LIVE_TESTNET must now succeed.
	if err := migRepo.SaveLivePosition(ctx, StoredLivePosition{
		Mode: "LIVE_TESTNET", Symbol: "ETHUSDT", Side: "SHORT", StrategyID: "SLV3",
		Qty: decimal.NewFromFloat(1.0), EntryPrice: decimal.NewFromInt(2600), SLPrice: decimal.NewFromInt(2700), OpenedAt: now,
	}); err != nil {
		t.Fatalf("Save LIVE_TESTNET after migration failed: %v", err)
	}
	tRows, err := migRepo.GetAllLivePositionsForMode(ctx, "LIVE_TESTNET")
	if err != nil || len(tRows) != 1 || tRows[0].Side != "SHORT" {
		t.Fatalf("expected migrated LIVE_TESTNET ETHUSDT, got %+v err=%v", tRows, err)
	}
}
