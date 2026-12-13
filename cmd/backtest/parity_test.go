package main

import (
	"database/sql"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"trml/internal/backtest/metrics"
	"trml/internal/backtest/report"
)

func TestRunSignalAuditParity_MatchesAndDetectsDivergence(t *testing.T) {
	dir := t.TempDir()
	dbPath := filepath.Join(dir, "trml.db")
	db, err := sql.Open("sqlite", dbPath)
	if err != nil {
		t.Fatal(err)
	}
	_, err = db.Exec(`
		CREATE TABLE signal_audit_log (
			id INTEGER PRIMARY KEY AUTOINCREMENT,
			mode TEXT NOT NULL DEFAULT '',
			candle_open_time_utc TEXT NOT NULL,
			symbol TEXT NOT NULL,
			side TEXT NOT NULL DEFAULT 'NONE',
			strategy_id TEXT NOT NULL DEFAULT 'UNKNOWN',
			close_price REAL NOT NULL,
			ema200 REAL NOT NULL,
			session_vwap REAL NOT NULL,
			atr14 REAL NOT NULL,
			bar_delta_zscore REAL NOT NULL,
			oi_delta_pct REAL NOT NULL,
			funding_rate REAL NOT NULL,
			spread_pct REAL NOT NULL DEFAULT 0.0,
			rvol REAL NOT NULL DEFAULT 0.0,
			impulse_atr_mult REAL NOT NULL DEFAULT 0.0,
			limit_price REAL NOT NULL DEFAULT 0.0,
			sl_price REAL NOT NULL DEFAULT 0.0,
			tp_price REAL NOT NULL DEFAULT 0.0,
			decision TEXT NOT NULL,
			reject_reason_code TEXT NOT NULL,
			reject_sub_reason TEXT NOT NULL DEFAULT '',
			created_at_utc TEXT NOT NULL
		);
		INSERT INTO signal_audit_log (mode, candle_open_time_utc, symbol, side, strategy_id, close_price, ema200, session_vwap, atr14, bar_delta_zscore, oi_delta_pct, funding_rate, decision, reject_reason_code, created_at_utc)
		VALUES
			('DRY_RUN', '2026-06-01T04:00:00Z', 'SOLUSDT', 'LONG', 'DUO_SLV3_TREND', 150.0, 140.0, 149.0, 2.0, 0.1, 0.01, -0.0001, 'APPROVE', 'SIGNAL_APPROVED', '2026-06-01T08:00:00Z'),
			('DRY_RUN', '2026-06-01T08:00:00Z', 'DOGEUSDT', 'LONG', 'DUO_SLV4_CARRY4H_L', 0.25, 0.22, 0.24, 0.01, 0.1, 0.01, -0.00025, 'APPROVE', 'SIGNAL_APPROVED', '2026-06-01T12:00:00Z'),
			('DRY_RUN', '2026-06-01T12:00:00Z', 'ADAUSDT', 'SHORT', 'DUO_SLV2_TREND', 0.50, 0.55, 0.51, 0.02, -0.1, 0.0, 0.0001, 'REJECT', 'MAX_SLOTS_REACHED', '2026-06-01T16:00:00Z');
	`)
	if err != nil {
		t.Fatal(err)
	}
	_ = db.Close()

	setupsPath := filepath.Join(dir, "setups.csv")
	err = report.WriteSetupsCSV(setupsPath, []metrics.AggregatedTrade{
		{
			SetupID:    "S1",
			Symbol:     "SOLUSDT",
			Side:       "LONG",
			StrategyID: "DUO_SLV3_TREND",
			Sleeve:     "SLV3",
			SignalTime: time.Date(2026, 6, 1, 6, 0, 0, 0, time.UTC), // open 04:00 + 2h
			EntryTime:  time.Date(2026, 6, 1, 8, 0, 0, 0, time.UTC),
			ExitTime:   time.Date(2026, 6, 1, 10, 0, 0, 0, time.UTC),
			RMultiple:  1.4,
		},
		{
			SetupID:    "S2",
			Symbol:     "ETHUSDT",
			Side:       "LONG",
			StrategyID: "DUO_SLV3_TREND",
			Sleeve:     "SLV3",
			SignalTime: time.Date(2026, 6, 2, 0, 0, 0, 0, time.UTC),
			EntryTime:  time.Date(2026, 6, 2, 4, 0, 0, 0, time.UTC),
			ExitTime:   time.Date(2026, 6, 2, 6, 0, 0, 0, time.UTC),
			RMultiple:  -1.0,
		},
	})
	if err != nil {
		t.Fatal(err)
	}

	rep, err := runSignalAuditParity(dbPath, setupsPath, "DRY_RUN", time.Time{}, time.Time{})
	if err != nil {
		t.Fatalf("runSignalAuditParity failed: %v", err)
	}
	if rep.LiveRowsScanned != 3 || rep.LiveApprovals != 2 || rep.BacktestSetups != 2 || rep.ExactMatches != 1 {
		t.Fatalf("unexpected parity metrics: %+v", rep)
	}
	if len(rep.LiveOnlyApprovals) != 1 || rep.LiveOnlyApprovals[0].Symbol != "DOGEUSDT" {
		t.Fatalf("unexpected LiveOnlyApprovals: %+v", rep.LiveOnlyApprovals)
	}
	if len(rep.BacktestOnlySetups) != 1 || rep.BacktestOnlySetups[0].Symbol != "ETHUSDT" {
		t.Fatalf("unexpected BacktestOnlySetups: %+v", rep.BacktestOnlySetups)
	}
	md := formatParityAuditMarkdown(rep, dbPath, setupsPath, "DRY_RUN")
	if !strings.Contains(md, "Signal Agreement (Jaccard):** `33.3%`") || !strings.Contains(md, "DOGEUSDT") {
		t.Fatalf("unexpected parity markdown:\n%s", md)
	}
}

func TestRunSignalAuditParity_BarOpenToCloseOffsetAndEmptyMode(t *testing.T) {
	dir := t.TempDir()
	dbPath := filepath.Join(dir, "trml_offset.db")
	db, err := sql.Open("sqlite", dbPath)
	if err != nil {
		t.Fatal(err)
	}
	_, err = db.Exec(`
		CREATE TABLE signal_audit_log (
			id INTEGER PRIMARY KEY AUTOINCREMENT,
			mode TEXT NOT NULL DEFAULT '',
			candle_open_time_utc TEXT NOT NULL,
			symbol TEXT NOT NULL,
			side TEXT NOT NULL DEFAULT 'NONE',
			strategy_id TEXT NOT NULL DEFAULT 'UNKNOWN',
			close_price REAL NOT NULL,
			ema200 REAL NOT NULL,
			session_vwap REAL NOT NULL,
			atr14 REAL NOT NULL,
			bar_delta_zscore REAL NOT NULL,
			oi_delta_pct REAL NOT NULL,
			funding_rate REAL NOT NULL,
			spread_pct REAL NOT NULL DEFAULT 0.0,
			rvol REAL NOT NULL DEFAULT 0.0,
			impulse_atr_mult REAL NOT NULL DEFAULT 0.0,
			limit_price REAL NOT NULL DEFAULT 0.0,
			sl_price REAL NOT NULL DEFAULT 0.0,
			tp_price REAL NOT NULL DEFAULT 0.0,
			decision TEXT NOT NULL,
			reject_reason_code TEXT NOT NULL,
			reject_sub_reason TEXT NOT NULL DEFAULT '',
			created_at_utc TEXT NOT NULL
		);
		INSERT INTO signal_audit_log (mode, candle_open_time_utc, symbol, side, strategy_id, close_price, ema200, session_vwap, atr14, bar_delta_zscore, oi_delta_pct, funding_rate, decision, reject_reason_code, created_at_utc)
		VALUES
			('DRY_RUN', '2026-12-03T04:00:00Z', 'SOLUSDT', 'SHORT', 'SLV3_TREND2H_S', 70.5, 72.0, 71.0, 1.0, 0.3, 0.0, 0.0001, 'APPROVE', 'SIGNAL_APPROVED', '2026-12-03T06:00:05Z'),
			('DRY_RUN', '2026-12-03T04:00:00Z', 'BTCUSDT', 'LONG', 'SLV2_CTA4H_L_100M', 95000.0, 90000.0, 94000.0, 500.0, 0.3, 0.0, 0.0001, 'APPROVE', 'SIGNAL_APPROVED', '2026-12-03T08:00:05Z'),
			('DRY_RUN', '2026-12-04T08:00:00Z', 'XMRUSDT', 'SHORT', 'SLV5_PULLBACK1H_S', 340.0, 345.0, 341.0, 3.0, 0.3, 0.0, 0.0001, 'APPROVE', 'SIGNAL_APPROVED', '2026-12-04T09:00:05Z'),
			('', '2026-12-05T08:00:00Z', 'AVAXUSDT', 'LONG', 'SLV4_CARRY4H_L', 25.0, 24.0, 24.5, 0.5, 0.3, 0.0, -0.0002, 'APPROVE', 'SIGNAL_APPROVED', '2026-12-05T12:00:05Z');
	`)
	if err != nil {
		t.Fatal(err)
	}
	_ = db.Close()

	setupsPath := filepath.Join(dir, "setups.csv")
	err = report.WriteSetupsCSV(setupsPath, []metrics.AggregatedTrade{
		{
			SetupID:    "S_SLV3",
			Symbol:     "SOLUSDT",
			Side:       "SHORT",
			StrategyID: "SLV3_TREND2H_S",
			Sleeve:     "SLV3",
			SignalTime: time.Date(2026, 12, 3, 6, 0, 0, 0, time.UTC), // open 04:00 + 2h
			EntryTime:  time.Date(2026, 12, 3, 6, 15, 0, 0, time.UTC),
			ExitTime:   time.Date(2026, 12, 3, 12, 0, 0, 0, time.UTC),
			RMultiple:  1.2,
		},
		{
			SetupID:    "S_SLV2",
			Symbol:     "BTCUSDT",
			Side:       "LONG",
			StrategyID: "SLV2_CTA4H_L_100M",
			Sleeve:     "SLV2",
			SignalTime: time.Date(2026, 12, 3, 8, 0, 0, 0, time.UTC), // open 04:00 + 4h
			EntryTime:  time.Date(2026, 12, 3, 8, 15, 0, 0, time.UTC),
			ExitTime:   time.Date(2026, 12, 3, 16, 0, 0, 0, time.UTC),
			RMultiple:  0.8,
		},
		{
			SetupID:    "S_SLV5",
			Symbol:     "XMRUSDT",
			Side:       "SHORT",
			StrategyID: "SLV5_PULLBACK1H_S",
			Sleeve:     "SLV5",
			SignalTime: time.Date(2026, 12, 4, 9, 0, 0, 0, time.UTC), // open 08:00 + 1h
			EntryTime:  time.Date(2026, 12, 4, 9, 15, 0, 0, time.UTC),
			ExitTime:   time.Date(2026, 12, 4, 15, 0, 0, 0, time.UTC),
			RMultiple:  2.0,
		},
		{
			SetupID:    "S_SLV4",
			Symbol:     "AVAXUSDT",
			Side:       "LONG",
			StrategyID: "SLV4_CARRY4H_L",
			Sleeve:     "SLV4",
			SignalTime: time.Date(2026, 12, 5, 12, 0, 0, 0, time.UTC), // open 08:00 + 4h
			EntryTime:  time.Date(2026, 12, 5, 12, 15, 0, 0, time.UTC),
			ExitTime:   time.Date(2026, 12, 5, 20, 0, 0, 0, time.UTC),
			RMultiple:  0.5,
		},
	})
	if err != nil {
		t.Fatal(err)
	}

	// Default (--mode=DRY_RUN, includeEmptyMode=false): matches the 3 DRY_RUN rows via open+dur offset and reports 1 skipped empty-mode row.
	repStrict, err := runSignalAuditParityWithOpts(dbPath, setupsPath, "DRY_RUN", false, time.Time{}, time.Time{})
	if err != nil {
		t.Fatalf("runSignalAuditParityWithOpts strict failed: %v", err)
	}
	if repStrict.ExactMatches != 3 || repStrict.EmptyModeApprovalsSkipped != 1 || len(repStrict.BacktestOnlySetups) != 1 {
		t.Fatalf("unexpected strict parity report: %+v", repStrict)
	}
	mdStrict := formatParityAuditMarkdown(repStrict, dbPath, setupsPath, "DRY_RUN")
	if !strings.Contains(mdStrict, "mode=''") {
		t.Fatalf("expected skipped empty-mode note in markdown:\n%s", mdStrict)
	}

	// With --include-empty-mode=true: all 4 rows match 100%.
	repInc, err := runSignalAuditParityWithOpts(dbPath, setupsPath, "DRY_RUN", true, time.Time{}, time.Time{})
	if err != nil {
		t.Fatalf("runSignalAuditParityWithOpts include-empty failed: %v", err)
	}
	if repInc.ExactMatches != 4 || repInc.LiveApprovals != 4 || len(repInc.LiveOnlyApprovals) != 0 || len(repInc.BacktestOnlySetups) != 0 {
		t.Fatalf("expected 4/4 exact matches with includeEmptyMode=true, got %+v", repInc)
	}
}

func TestRunSignalAuditParity_RejectsOpenTimeVsPrevCloseFalseMatchAndChecksStages(t *testing.T) {
	dir := t.TempDir()
	dbPath := filepath.Join(dir, "trml_stage.db")
	db, err := sql.Open("sqlite", dbPath)
	if err != nil {
		t.Fatal(err)
	}
	_, err = db.Exec(`
		CREATE TABLE signal_audit_log (
			id INTEGER PRIMARY KEY AUTOINCREMENT,
			mode TEXT NOT NULL DEFAULT '',
			candle_open_time_utc TEXT NOT NULL,
			symbol TEXT NOT NULL,
			side TEXT NOT NULL DEFAULT 'NONE',
			strategy_id TEXT NOT NULL DEFAULT 'UNKNOWN',
			close_price REAL NOT NULL DEFAULT 0.0,
			ema200 REAL NOT NULL DEFAULT 0.0,
			session_vwap REAL NOT NULL DEFAULT 0.0,
			atr14 REAL NOT NULL DEFAULT 0.0,
			bar_delta_zscore REAL NOT NULL DEFAULT 0.0,
			oi_delta_pct REAL NOT NULL DEFAULT 0.0,
			funding_rate REAL NOT NULL DEFAULT 0.0,
			spread_pct REAL NOT NULL DEFAULT 0.0,
			rvol REAL NOT NULL DEFAULT 0.0,
			impulse_atr_mult REAL NOT NULL DEFAULT 0.0,
			limit_price REAL NOT NULL DEFAULT 0.0,
			sl_price REAL NOT NULL DEFAULT 0.0,
			tp_price REAL NOT NULL DEFAULT 0.0,
			decision TEXT NOT NULL,
			reject_reason_code TEXT NOT NULL,
			reject_sub_reason TEXT NOT NULL DEFAULT '',
			created_at_utc TEXT NOT NULL
		);
		CREATE TABLE trade_ledger (
			client_order_id TEXT PRIMARY KEY,
			mode TEXT NOT NULL DEFAULT '',
			symbol TEXT NOT NULL,
			signal_audit_id INTEGER NOT NULL DEFAULT 0
		);
		-- Case 1: SLV3 02:00-04:00 bar (open 02:00 -> normalized close 04:00) must NOT false-match replay close 02:00
		INSERT INTO signal_audit_log (id, mode, candle_open_time_utc, symbol, side, strategy_id, close_price, decision, reject_reason_code, created_at_utc)
		VALUES
			(1, 'DRY_RUN', '2026-12-03T02:00:00Z', 'SOLUSDT', 'SHORT', 'SLV3_TREND2H_S', 100.0, 'APPROVE', 'SIGNAL_APPROVED', '2026-12-03T04:00:05Z'),
			(2, 'DRY_RUN', '2026-12-02T22:00:00Z', 'ETHUSDT', 'SHORT', 'SLV3_TREND2H_S', 2000.0, 'APPROVE', 'SIGNAL_APPROVED', '2026-12-03T00:00:05Z'),
			(3, 'DRY_RUN', '2026-12-03T04:00:00Z', 'AVAXUSDT', 'LONG', 'SLV2_CTA4H_L_100M', 25.0, 'APPROVE', 'SIGNAL_APPROVED', '2026-12-03T08:00:05Z'),
			(4, 'DRY_RUN', '2026-12-03T08:00:00Z', 'XRPUSDT', 'LONG', 'SLV6_H8TREND_L', 2.5, 'APPROVE', 'SIGNAL_APPROVED', '2026-12-03T16:00:05Z');
		-- Only ETHUSDT (audit id 2) actually filled into trade_ledger; AVAXUSDT remained unfilled limit
		INSERT INTO trade_ledger (client_order_id, mode, symbol, signal_audit_id)
		VALUES ('CID_ETH', 'DRY_RUN', 'ETHUSDT', 2);
	`)
	if err != nil {
		t.Fatal(err)
	}
	_ = db.Close()

	// Replay has:
	// - SOLUSDT close=02:00 (00:00-02:00 bar) -> must NOT match live SOLUSDT (02:00-04:00 bar, close=04:00)
	// - ETHUSDT close=2026-12-03T00:00:00Z -> matches live ETHUSDT open=2026-12-02T22:00:00Z (+2h) under --from 2026-12-03!
	setupsPath := filepath.Join(dir, "setups_stage.csv")
	err = report.WriteSetupsCSV(setupsPath, []metrics.AggregatedTrade{
		{
			SetupID:    "S_SOL_PREV",
			Symbol:     "SOLUSDT",
			Side:       "SHORT",
			StrategyID: "SLV3_TREND2H_S",
			Sleeve:     "SLV3",
			SignalTime: time.Date(2026, 12, 3, 2, 0, 0, 0, time.UTC),
			EntryTime:  time.Date(2026, 12, 3, 2, 15, 0, 0, time.UTC),
			ExitTime:   time.Date(2026, 12, 3, 6, 0, 0, 0, time.UTC),
			RMultiple:  1.0,
		},
		{
			SetupID:    "S_ETH_MIDNIGHT",
			Symbol:     "ETHUSDT",
			Side:       "SHORT",
			StrategyID: "SLV3_TREND2H_S",
			Sleeve:     "SLV3",
			SignalTime: time.Date(2026, 12, 3, 0, 0, 0, 0, time.UTC),
			EntryTime:  time.Date(2026, 12, 3, 0, 15, 0, 0, time.UTC),
			ExitTime:   time.Date(2026, 12, 3, 3, 0, 0, 0, time.UTC),
			RMultiple:  0.8,
		},
		{
			SetupID:    "S_XRP_SLV6_1600",
			Symbol:     "XRPUSDT",
			Side:       "LONG",
			StrategyID: "SLV6_H8TREND_L",
			Sleeve:     "SLV6",
			SignalTime: time.Date(2026, 12, 3, 16, 0, 0, 0, time.UTC),
			EntryTime:  time.Date(2026, 12, 3, 16, 15, 0, 0, time.UTC),
			ExitTime:   time.Date(2026, 12, 4, 8, 0, 0, 0, time.UTC),
			RMultiple:  1.5,
		},
	})
	if err != nil {
		t.Fatal(err)
	}

	fromT := time.Date(2026, 12, 3, 0, 0, 0, 0, time.UTC)
	rep, err := runSignalAuditParityWithOpts(dbPath, setupsPath, "DRY_RUN", false, fromT, time.Time{})
	if err != nil {
		t.Fatalf("runSignalAuditParityWithOpts failed: %v", err)
	}
	if rep.LiveApprovals != 4 {
		t.Fatalf("expected normalized close-time --from to keep all 4 rows, got %d", rep.LiveApprovals)
	}
	// SOLUSDT 02:00-04:00 (close 04:00) must NOT match replay SOLUSDT (close 02:00); ETHUSDT (2h) + XRPUSDT (8h open=08:00->close=16:00) match!
	if rep.ExactMatches != 2 {
		t.Fatalf("expected ExactMatches == 2 (ETHUSDT + XRPUSDT SLV6, NOT SOLUSDT open=02:00 vs close=02:00), got %d", rep.ExactMatches)
	}
	if !rep.HasFillStageData || rep.LiveFilledCount != 1 || rep.LiveFilledMatches != 1 || rep.LiveApprovedUnfilled != 3 {
		t.Fatalf("unexpected stage breakdown: %+v", rep)
	}
	if d6 := sleeveBarDuration("SLV6_H8TREND_L"); d6 != 8*time.Hour {
		t.Fatalf("expected 8h sleeveBarDuration for SLV6_H8TREND_L, got %v", d6)
	}
}
