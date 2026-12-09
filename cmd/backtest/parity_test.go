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
			SignalTime: time.Date(2026, 6, 1, 4, 0, 0, 0, time.UTC),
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
