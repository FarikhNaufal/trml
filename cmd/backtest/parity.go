package main

import (
	"database/sql"
	"flag"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"time"

	_ "modernc.org/sqlite"
	"trml/internal/backtest/data"
	"trml/internal/backtest/metrics"
	"trml/internal/backtest/report"
)

type liveSignalRow struct {
	ID                 int64
	Mode               string
	CandleOpenTimeUTC  string
	SignalCloseTimeUTC string
	Symbol             string
	Side               string
	StrategyID         string
	FundingRate        float64
	ClosePrice         float64
	Decision           string
	RejectReason       string
}

type parityAuditReport struct {
	LiveRowsScanned           int
	LiveApprovals             int
	HasFillStageData          bool
	LiveFilledCount           int
	LiveFilledMatches         int
	LiveApprovedUnfilled      int
	EmptyModeApprovalsSkipped int
	BacktestSetups            int
	ExactMatches              int
	LiveOnlyApprovals         []liveSignalRow
	BacktestOnlySetups        []metrics.AggregatedTrade
}

func sleeveBarDuration(strategyID string) time.Duration {
	switch metrics.SleeveShortTag(strategyID) {
	case "SLV2", "SLV4":
		return 4 * time.Hour
	case "SLV3":
		return 2 * time.Hour
	case "SLV5":
		return time.Hour
	case "SLV6", "SLV7":
		return 8 * time.Hour
	default:
		return 0
	}
}

func handleAuditParityCommand(args []string) {
	fs := flag.NewFlagSet("audit-parity", flag.ExitOnError)
	liveDB := fs.String("live-db", filepath.Join("data", "trml.db"), "Path to local live/dry-run trml.db")
	setupsCSV := fs.String("setups", "", "Path to backtest setups.csv (or run dir containing setups.csv)")
	mode := fs.String("mode", "", "Filter signal_audit_log by mode (e.g. DRY_RUN or LIVE; empty = all)")
	includeEmptyMode := fs.Bool("include-empty-mode", false, "When --mode is set, also include legacy signal_audit_log rows with empty mode=''")
	fromStr := fs.String("from", "", "Optional start date filter (YYYY-MM-DD)")
	toStr := fs.String("to", "", "Optional end date filter (YYYY-MM-DD)")
	outMD := fs.String("out", "", "Optional Markdown parity report output path")
	_ = fs.Parse(args)

	if strings.TrimSpace(*setupsCSV) == "" {
		fmt.Fprintln(os.Stderr, "Usage: backtest audit-parity --live-db <trml.db> --setups <setups.csv|run_dir> [--mode DRY_RUN] [--include-empty-mode] [--from YYYY-MM-DD] [--to YYYY-MM-DD]")
		os.Exit(1)
	}
	setupsPath := *setupsCSV
	if st, err := os.Stat(setupsPath); err == nil && st.IsDir() {
		setupsPath = filepath.Join(setupsPath, "setups.csv")
	}

	var fromT, toT time.Time
	if strings.TrimSpace(*fromStr) != "" {
		t, err := time.Parse("2006-01-02", strings.TrimSpace(*fromStr))
		if err != nil {
			slog.Error("Invalid --from date", "err", err)
			os.Exit(1)
		}
		fromT = t.UTC()
	}
	if strings.TrimSpace(*toStr) != "" {
		t, err := time.Parse("2006-01-02", strings.TrimSpace(*toStr))
		if err != nil {
			slog.Error("Invalid --to date", "err", err)
			os.Exit(1)
		}
		toT = t.UTC().Add(24*time.Hour - time.Nanosecond)
	}

	rep, err := runSignalAuditParityWithOpts(*liveDB, setupsPath, strings.TrimSpace(*mode), *includeEmptyMode, fromT, toT)
	if err != nil {
		slog.Error("audit-parity failed", "err", err)
		os.Exit(1)
	}
	md := formatParityAuditMarkdown(rep, *liveDB, setupsPath, *mode)
	fmt.Println(md)
	if *outMD != "" {
		if err := os.MkdirAll(filepath.Dir(*outMD), 0755); err != nil {
			slog.Error("failed creating parity output dir", "err", err)
			os.Exit(1)
		}
		if err := data.WriteFileAtomic(*outMD, []byte(md), 0644); err != nil {
			slog.Error("failed writing parity report", "err", err)
			os.Exit(1)
		}
	}
}

func runSignalAuditParity(liveDBPath, setupsCSVPath, modeFilter string, from, to time.Time) (parityAuditReport, error) {
	return runSignalAuditParityWithOpts(liveDBPath, setupsCSVPath, modeFilter, false, from, to)
}

func runSignalAuditParityWithOpts(liveDBPath, setupsCSVPath, modeFilter string, includeEmptyMode bool, from, to time.Time) (parityAuditReport, error) {
	var rep parityAuditReport
	if _, err := os.Stat(liveDBPath); err != nil {
		return rep, fmt.Errorf("live db %s unavailable: %w", liveDBPath, err)
	}

	backtestTrades, err := report.ReadSetupsCSV(setupsCSVPath)
	if err != nil {
		return rep, fmt.Errorf("read setups %s: %w", setupsCSVPath, err)
	}
	var filteredBT []metrics.AggregatedTrade
	for _, tr := range backtestTrades {
		sig := tr.SignalTime
		if sig.IsZero() {
			sig = tr.EntryTime
		}
		if !from.IsZero() && sig.Before(from) {
			continue
		}
		if !to.IsZero() && sig.After(to) {
			continue
		}
		filteredBT = append(filteredBT, tr)
	}
	rep.BacktestSetups = len(filteredBT)

	dsn := fmt.Sprintf("file:%s?mode=ro&_busy_timeout=3000", liveDBPath)
	db, err := sql.Open("sqlite", dsn)
	if err != nil {
		return rep, err
	}
	defer func() { _ = db.Close() }()

	query := `SELECT id, mode, candle_open_time_utc, symbol, side, strategy_id, funding_rate, close_price, decision, reject_reason_code FROM signal_audit_log`
	var qArgs []any
	if modeFilter != "" {
		normMode := normalizeParityMode(modeFilter)
		if includeEmptyMode {
			query += ` WHERE (mode = ? OR mode = '')`
		} else {
			query += ` WHERE mode = ?`
		}
		qArgs = append(qArgs, normMode)
	}
	rows, err := db.Query(query, qArgs...)
	if err != nil {
		return rep, fmt.Errorf("query signal_audit_log: %w", err)
	}
	defer func() { _ = rows.Close() }()

	if modeFilter != "" && !includeEmptyMode {
		emptyRows, emptyErr := db.Query(`SELECT candle_open_time_utc, strategy_id, decision FROM signal_audit_log WHERE mode = ''`)
		if emptyErr == nil {
			for emptyRows.Next() {
				var tsRaw, stratRaw, decRaw string
				if scanErr := emptyRows.Scan(&tsRaw, &stratRaw, &decRaw); scanErr == nil && strings.EqualFold(decRaw, "APPROVE") {
					if ts, okTS := parseFlexibleUTC(tsRaw); okTS {
						normTS := ts
						if dur := sleeveBarDuration(stratRaw); dur > 0 {
							normTS = ts.Add(dur)
						}
						if !from.IsZero() && normTS.Before(from) {
							continue
						}
						if !to.IsZero() && normTS.After(to) {
							continue
						}
					}
					rep.EmptyModeApprovalsSkipped++
				}
			}
			_ = emptyRows.Close()
		}
	}

	var liveApprovals []liveSignalRow
	for rows.Next() {
		var r liveSignalRow
		if err := rows.Scan(&r.ID, &r.Mode, &r.CandleOpenTimeUTC, &r.Symbol, &r.Side, &r.StrategyID, &r.FundingRate, &r.ClosePrice, &r.Decision, &r.RejectReason); err != nil {
			return rep, err
		}
		ts, okTS := parseFlexibleUTC(r.CandleOpenTimeUTC)
		if okTS {
			r.CandleOpenTimeUTC = ts.Format(time.RFC3339)
			closeTS := ts
			if dur := sleeveBarDuration(r.StrategyID); dur > 0 {
				closeTS = ts.Add(dur)
			}
			r.SignalCloseTimeUTC = closeTS.Format(time.RFC3339)
			if !from.IsZero() && closeTS.Before(from) {
				continue
			}
			if !to.IsZero() && closeTS.After(to) {
				continue
			}
		} else {
			r.SignalCloseTimeUTC = strings.TrimSpace(r.CandleOpenTimeUTC)
		}
		rep.LiveRowsScanned++
		if strings.EqualFold(r.Decision, "APPROVE") {
			liveApprovals = append(liveApprovals, r)
		}
	}
	if err := rows.Err(); err != nil {
		return rep, err
	}
	rep.LiveApprovals = len(liveApprovals)

	filledAuditIDs, hasFillData := queryFilledSignalAuditIDs(db, modeFilter, includeEmptyMode)
	rep.HasFillStageData = hasFillData

	pairKey := func(sym, stratID, tsUTC string) string {
		return strings.ToUpper(strings.TrimSpace(sym)) + "|" +
			metrics.SleeveShortTag(stratID) + "|" +
			strings.TrimSpace(tsUTC)
	}

	btByKey := make(map[string]metrics.AggregatedTrade, len(filteredBT))
	for _, tr := range filteredBT {
		sig := tr.SignalTime
		if sig.IsZero() {
			sig = tr.EntryTime
		}
		btByKey[pairKey(tr.Symbol, tr.StrategyID, sig.UTC().Format(time.RFC3339))] = tr
	}

	matchedBT := make(map[string]bool, len(liveApprovals))
	for _, lr := range liveApprovals {
		kNorm := pairKey(lr.Symbol, lr.StrategyID, lr.SignalCloseTimeUTC)
		isMatch := false
		if _, ok := btByKey[kNorm]; ok && !matchedBT[kNorm] {
			isMatch = true
			rep.ExactMatches++
			matchedBT[kNorm] = true
		} else {
			rep.LiveOnlyApprovals = append(rep.LiveOnlyApprovals, lr)
		}
		if rep.HasFillStageData && lr.ID > 0 && filledAuditIDs[lr.ID] {
			rep.LiveFilledCount++
			if isMatch {
				rep.LiveFilledMatches++
			}
		}
	}
	if rep.HasFillStageData {
		rep.LiveApprovedUnfilled = rep.LiveApprovals - rep.LiveFilledCount
		if rep.LiveApprovedUnfilled < 0 {
			rep.LiveApprovedUnfilled = 0
		}
	}
	for _, tr := range filteredBT {
		sig := tr.SignalTime
		if sig.IsZero() {
			sig = tr.EntryTime
		}
		k := pairKey(tr.Symbol, tr.StrategyID, sig.UTC().Format(time.RFC3339))
		if !matchedBT[k] {
			rep.BacktestOnlySetups = append(rep.BacktestOnlySetups, tr)
		}
	}

	sort.Slice(rep.LiveOnlyApprovals, func(i, j int) bool {
		return rep.LiveOnlyApprovals[i].SignalCloseTimeUTC < rep.LiveOnlyApprovals[j].SignalCloseTimeUTC
	})
	sort.Slice(rep.BacktestOnlySetups, func(i, j int) bool {
		return rep.BacktestOnlySetups[i].SignalTime.Before(rep.BacktestOnlySetups[j].SignalTime)
	})
	return rep, nil
}

func normalizeParityMode(mode string) string {
	norm := strings.ToUpper(strings.TrimSpace(mode))
	if norm == "LIVE_MAINNET" {
		return "LIVE"
	}
	return norm
}

func sqliteHasColumn(db *sql.DB, tableName, colName string) bool {
	var cnt int
	err := db.QueryRow(`SELECT COUNT(*) FROM pragma_table_info(?) WHERE name = ?`, tableName, colName).Scan(&cnt)
	return err == nil && cnt > 0
}

func sqliteTableExists(db *sql.DB, tableName string) bool {
	var name string
	err := db.QueryRow(`SELECT name FROM sqlite_master WHERE type='table' AND name=?`, tableName).Scan(&name)
	return err == nil && name == tableName
}

func queryFilledSignalAuditIDs(db *sql.DB, modeFilter string, includeEmptyMode bool) (map[int64]bool, bool) {
	if !sqliteTableExists(db, "trade_ledger") {
		return nil, false
	}
	ids := make(map[int64]bool)

	qLedger := `SELECT signal_audit_id FROM trade_ledger WHERE signal_audit_id > 0`
	var args []any
	if modeFilter != "" {
		if includeEmptyMode {
			qLedger += ` AND (mode = ? OR mode = '')`
		} else {
			qLedger += ` AND mode = ?`
		}
		args = append(args, normalizeParityMode(modeFilter))
	}
	if rows, err := db.Query(qLedger, args...); err == nil {
		for rows.Next() {
			var aid int64
			if scanErr := rows.Scan(&aid); scanErr == nil && aid > 0 {
				ids[aid] = true
			}
		}
		_ = rows.Close()
	}

	if (modeFilter == "" || strings.EqualFold(modeFilter, "DRY_RUN")) && sqliteTableExists(db, "dryrun_open_positions") {
		if rows, err := db.Query(`SELECT signal_audit_id FROM dryrun_open_positions WHERE signal_audit_id > 0`); err == nil {
			for rows.Next() {
				var aid int64
				if scanErr := rows.Scan(&aid); scanErr == nil && aid > 0 {
					ids[aid] = true
				}
			}
			_ = rows.Close()
		}
	}

	if (modeFilter == "" || !strings.EqualFold(modeFilter, "DRY_RUN")) && sqliteTableExists(db, "live_open_positions") {
		query := `SELECT signal_audit_id FROM live_open_positions WHERE signal_audit_id > 0`
		var qArgs []any
		if modeFilter != "" && sqliteHasColumn(db, "live_open_positions", "mode") {
			query = `SELECT signal_audit_id FROM live_open_positions WHERE signal_audit_id > 0 AND COALESCE(NULLIF(mode, ''), 'LIVE') = ?`
			qArgs = append(qArgs, normalizeParityMode(modeFilter))
		}
		if rows, err := db.Query(query, qArgs...); err == nil {
			for rows.Next() {
				var aid int64
				if scanErr := rows.Scan(&aid); scanErr == nil && aid > 0 {
					ids[aid] = true
				}
			}
			_ = rows.Close()
		}
	}

	return ids, true
}

func parseFlexibleUTC(s string) (time.Time, bool) {
	s = strings.TrimSpace(s)
	if s == "" {
		return time.Time{}, false
	}
	for _, layout := range []string{time.RFC3339, time.RFC3339Nano, "2006-01-02 15:04:05", "2006-01-02T15:04:05"} {
		if t, err := time.Parse(layout, s); err == nil {
			return t.UTC(), true
		}
	}
	return time.Time{}, false
}

func formatParityAuditMarkdown(rep parityAuditReport, liveDBPath, setupsPath, mode string) string {
	var sb strings.Builder
	sb.WriteString("# Signal Audit Log vs Backtest Parity Report\n\n")
	fmt.Fprintf(&sb, "- **Live SQLite (`signal_audit_log`):** `%s` (mode filter: `%s`)\n", liveDBPath, mode)
	fmt.Fprintf(&sb, "- **Backtest Setups:** `%s`\n", setupsPath)
	fmt.Fprintf(&sb, "- **Live Rows Scanned:** `%d` | **Live Approved:** `%d` | **Backtest Setups:** `%d` | **Exact Matches (Close-Time):** `%d`\n",
		rep.LiveRowsScanned, rep.LiveApprovals, rep.BacktestSetups, rep.ExactMatches)
	if rep.HasFillStageData {
		fmt.Fprintf(&sb, "- **Stage Breakdown:** **Live Filled:** `%d` (Matches: `%d`) | **Live Approved Unfilled:** `%d`\n",
			rep.LiveFilledCount, rep.LiveFilledMatches, rep.LiveApprovedUnfilled)
	}
	if rep.EmptyModeApprovalsSkipped > 0 {
		fmt.Fprintf(&sb, "- **Note:** `%d` legacy `APPROVE` rows with `mode=''` were excluded by `--mode=%s` (pass `--include-empty-mode` to include them).\n",
			rep.EmptyModeApprovalsSkipped, mode)
	}

	union := rep.LiveApprovals + rep.BacktestSetups - rep.ExactMatches
	jaccard := 100.0
	if union > 0 {
		jaccard = (float64(rep.ExactMatches) / float64(union)) * 100.0
	}
	fmt.Fprintf(&sb, "- **Signal Agreement (Jaccard):** `%.1f%%`\n\n", jaccard)

	if len(rep.LiveOnlyApprovals) > 0 {
		sb.WriteString("## Live-Only Approvals (Absent in Backtest Setups)\n\n")
		sb.WriteString("| Signal Close UTC | Symbol | Sleeve | Side | Live Close | Live FundingRate |\n")
		sb.WriteString("|---|---|---|---|---|---|\n")
		for _, r := range rep.LiveOnlyApprovals {
			ts := r.SignalCloseTimeUTC
			if ts == "" {
				ts = r.CandleOpenTimeUTC
			}
			fmt.Fprintf(&sb, "| %s | %s | %s | %s | %.6f | %.6f |\n",
				ts, r.Symbol, metrics.SleeveShortTag(r.StrategyID), r.Side, r.ClosePrice, r.FundingRate)
		}
		sb.WriteString("\n")
	}

	if len(rep.BacktestOnlySetups) > 0 {
		sb.WriteString("## Backtest-Only Setups (Absent in Live Approved Log)\n\n")
		sb.WriteString("| Signal UTC | Symbol | Sleeve | Side | Entry Price | R-Multiple |\n")
		sb.WriteString("|---|---|---|---|---|---|\n")
		for _, tr := range rep.BacktestOnlySetups {
			fmt.Fprintf(&sb, "| %s | %s | %s | %s | %.6f | %+.2fR |\n",
				tr.SignalTime.UTC().Format(time.RFC3339), tr.Symbol, metrics.SleeveShortTag(tr.StrategyID), tr.Side, tr.EntryPrice, tr.RMultiple)
		}
	}
	return sb.String()
}
