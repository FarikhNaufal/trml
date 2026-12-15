package main

import (
	"context"
	"database/sql"
	"fmt"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/shopspring/decimal"
	"trml/internal/backtest/metrics"
	"trml/internal/backtest/report"
	"trml/internal/model"
	"trml/internal/storage"
)

func TestRunForwardAudit_FullScorecardAndParity(t *testing.T) {
	tmp := t.TempDir()
	dbPath := filepath.Join(tmp, "trml.db")
	db, err := storage.OpenDB(dbPath)
	if err != nil {
		t.Fatalf("OpenDB failed: %v", err)
	}
	repo := storage.NewRepository(db)
	ctx := context.Background()

	t0 := time.Date(2026, 12, 14, 0, 0, 0, 0, time.UTC)

	// 1. Seed execution_order_lifecycle (SLV2 LIMIT filled + expired missed-winner, SLV3 filled, SLV6 market)
	m1f, m4f, m24f := 12.0, 45.0, 120.0
	m1e, m4e, m24e := 40.0, 95.0, 260.0
	entries := []model.ExecutionOrderLifecycle{
		{
			ClientOrderID:  "SLV2_FILL_1",
			Mode:           "DRY_RUN",
			Symbol:         "ETHUSDT",
			Side:           "LONG",
			StrategyID:     "SLV2_CTA4H_L_100M",
			OrderType:      "LIMIT",
			SignalPrice:    decimal.NewFromFloat(3000),
			LimitPrice:     decimal.NewFromFloat(2995),
			TargetQty:      decimal.NewFromFloat(0.1),
			FilledQty:      decimal.NewFromFloat(0.1),
			AvgFillPrice:   decimal.NewFromFloat(2995),
			RepegCount:     1,
			Status:         "FILLED",
			TerminalReason: "FILLED",
			SubmittedAt:    t0,
			Markout1hBps:   &m1f,
			Markout4hBps:   &m4f,
			Markout24hBps:  &m24f,
		},
		{
			ClientOrderID:  "SLV2_EXP_1",
			Mode:           "DRY_RUN",
			Symbol:         "SOLUSDT",
			Side:           "LONG",
			StrategyID:     "SLV2_CTA4H_L_100M",
			OrderType:      "LIMIT",
			SignalPrice:    decimal.NewFromFloat(100),
			LimitPrice:     decimal.NewFromFloat(99.5),
			TargetQty:      decimal.NewFromFloat(2.0),
			FilledQty:      decimal.Zero,
			Status:         "EXPIRED",
			TerminalReason: "TIMEOUT",
			SubmittedAt:    t0.Add(4 * time.Hour),
			Markout1hBps:   &m1e,
			Markout4hBps:   &m4e,
			Markout24hBps:  &m24e,
		},
		{
			ClientOrderID:  "SLV3_FILL_1",
			Mode:           "DRY_RUN",
			Symbol:         "XRPUSDT",
			Side:           "SHORT",
			StrategyID:     "SLV3_TREND2H_S",
			OrderType:      "LIMIT",
			SignalPrice:    decimal.NewFromFloat(0.78),
			LimitPrice:     decimal.NewFromFloat(0.782),
			TargetQty:      decimal.NewFromFloat(100),
			FilledQty:      decimal.NewFromFloat(100),
			AvgFillPrice:   decimal.NewFromFloat(0.782),
			Status:         "FILLED",
			TerminalReason: "FILLED",
			SubmittedAt:    t0.Add(2 * time.Hour),
		},
	}
	for _, ord := range entries {
		if err := repo.UpsertExecutionOrderLifecycle(ctx, ord); err != nil {
			t.Fatalf("UpsertExecutionOrderLifecycle failed: %v", err)
		}
	}

	// 2. Seed execution_slippage_log including 30 SLV6 ENTRY_MARKET fills > 18 bps to trigger kill-criteria alert
	for i := 0; i < 30; i++ {
		if err := repo.LogExecutionSlippage(ctx, model.ExecutionSlippageRecord{
			Mode:          "DRY_RUN",
			ClientOrderID: fmt.Sprintf("SLV6_MKT_%02d", i),
			Symbol:        "AVAXUSDT",
			StrategyID:    "SLV6_H8TREND_L",
			Sleeve:        "SLV6",
			PositionSide:  "LONG",
			ExecSide:      "BUY",
			Kind:          "ENTRY_MARKET",
			OrderType:     "MARKET",
			RefSource:     "SIGNAL_PRICE",
			RefPrice:      decimal.NewFromFloat(20.0),
			FillPrice:     decimal.NewFromFloat(20.05),
			Qty:           decimal.NewFromFloat(5.0),
			SlippageBps:   22.5,
			ExecutedAt:    t0.Add(time.Duration(i) * time.Minute),
		}); err != nil {
			t.Fatalf("LogExecutionSlippage failed: %v", err)
		}
	}

	// 3. Seed trade_ledger + signal_audit_log for parity integration
	auditID, err := repo.LogSignalAuditForMode(ctx, "DRY_RUN", t0, "XRPUSDT", "SHORT", 0.78, 0.80, 0, 0.01, 0, 0, 0.0001, 0.02, 1.5, 0, 0.782, 0.805, 0, "APPROVE", "SIGNAL_APPROVED", "2H_EMA_CROSS_SHORT_SCORE_9.0", "SLV3_TREND2H_S")
	if err != nil {
		t.Fatalf("LogSignalAuditForMode failed: %v", err)
	}
	if err := repo.LogTradeForMode(ctx, "DRY_RUN", "SLV3_FILL_1", "XRPUSDT", "SHORT", decimal.NewFromFloat(100), decimal.NewFromFloat(0.782), decimal.NewFromFloat(0.750), decimal.NewFromFloat(0.805), decimal.Zero, decimal.NewFromFloat(3.15), "TRAILING_STOP", t0.Add(2*time.Hour), t0.Add(14*time.Hour), 1.2, 5.1, auditID, "SLV3_TREND2H_S"); err != nil {
		t.Fatalf("LogTradeForMode failed: %v", err)
	}
	_ = db.Close()

	// Write minimal setups.csv matching the 2h close signal (open t0 -> close t0+2h)
	setupsPath := filepath.Join(tmp, "setups.csv")
	if err := report.WriteSetupsCSV(setupsPath, []metrics.AggregatedTrade{
		{
			SetupID:    "S1",
			Symbol:     "XRPUSDT",
			Side:       "SHORT",
			StrategyID: "SLV3_TREND2H_S",
			Sleeve:     "SLV3",
			SignalTime: t0.Add(2 * time.Hour),
			EntryTime:  t0.Add(2*time.Hour + 5*time.Minute),
			ExitTime:   t0.Add(14 * time.Hour),
			EntryPrice: 0.782,
			SLPrice:    0.805,
			RMultiple:  1.37,
			NetPnL:     3.15,
		},
	}); err != nil {
		t.Fatalf("WriteSetupsCSV failed: %v", err)
	}

	rep, err := runForwardAudit(dbPath, "DRY_RUN", setupsPath, false, time.Time{}, time.Time{})
	if err != nil {
		t.Fatalf("runForwardAudit failed: %v", err)
	}
	if len(rep.KillCriteriaAlerts) != 1 || !strings.Contains(rep.KillCriteriaAlerts[0], "SLV6 ENTRY_MARKET") {
		t.Fatalf("expected SLV6 kill-criteria alert, got %v", rep.KillCriteriaAlerts)
	}
	if !rep.HasParity || rep.Parity.ExactMatches != 1 {
		t.Fatalf("expected 1 parity match with setups.csv, got HasParity=%v matches=%d", rep.HasParity, rep.Parity.ExactMatches)
	}

	md := formatForwardAuditMarkdown(rep, dbPath, "DRY_RUN", setupsPath)
	for _, want := range []string{
		"SLV2 | 2 | 1 | 0 | 1 | 0 | 0 | 50.00% | 0.50",
		"[KILL-CRITERIA ALERT]",
		"| SLV2 | FILLED | 1 | +12.00 bps (`1`) | +45.00 bps (`1`) | +120.00 bps (`1`) |",
		"| SLV2 | UNFILLED/EXPIRED | 1 | +40.00 bps (`1`) | +95.00 bps (`1`) | +260.00 bps (`1`) |",
		"| SLV3 | 1 | 100.0% | +3.15 | 5.10% | 1.20% | TRAILING_STOP:1 |",
		"Exact Matches (Close-Time):** `1`",
	} {
		if !strings.Contains(md, want) {
			t.Fatalf("scorecard missing expected substring %q\nFull Markdown:\n%s", want, md)
		}
	}
}

func TestRunForwardAudit_LegacyDBMissingLifecycleTable(t *testing.T) {
	tmp := t.TempDir()
	dbPath := filepath.Join(tmp, "legacy.db")
	conn, err := sql.Open("sqlite", dbPath)
	if err != nil {
		t.Fatalf("sql.Open failed: %v", err)
	}
	_, err = conn.Exec(`CREATE TABLE trade_ledger (strategy_id TEXT, net_pnl_usdt TEXT, mae_pct REAL, mfe_pct REAL, exit_reason TEXT, closed_at_utc TEXT, mode TEXT);`)
	if err != nil {
		t.Fatalf("create legacy table failed: %v", err)
	}
	_ = conn.Close()

	rep, err := runForwardAudit(dbPath, "DRY_RUN", "", false, time.Time{}, time.Time{})
	if err != nil {
		t.Fatalf("expected legacy DB handled gracefully, got err=%v", err)
	}
	if rep.HasLifecycleTable || rep.HasSlippageTable || !rep.HasLedgerTable {
		t.Fatalf("unexpected table detection flags: %+v", rep)
	}
	md := formatForwardAuditMarkdown(rep, dbPath, "DRY_RUN", "")
	if !strings.Contains(md, "No order lifecycle records found.") {
		t.Fatalf("expected graceful empty lifecycle section, got:\n%s", md)
	}
}
