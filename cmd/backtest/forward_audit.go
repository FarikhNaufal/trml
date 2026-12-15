package main

import (
	"database/sql"
	"flag"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"time"

	_ "modernc.org/sqlite"
	"trml/internal/backtest/data"
	"trml/internal/backtest/metrics"
	"trml/internal/model"
)

type forwardLifecycleSummary struct {
	Sleeve   string
	Total    int
	Filled   int
	Partial  int
	Expired  int
	Canceled int
	Rejected int
	Active   int
	FillRate float64
	AvgRepeg float64
	repegSum int
}

type forwardSlippageSummary struct {
	Sleeve        string
	Kind          string
	Count         int
	AvgBps        float64
	MedianBps     float64
	P90Bps        float64
	TotalNotional float64
	KillAlert     bool
	bpsValues     []float64
}

type forwardMarkoutSummary struct {
	Sleeve    string
	Cohort    string
	Orders    int
	N1h       int
	Avg1hBps  float64
	N4h       int
	Avg4hBps  float64
	N24h      int
	Avg24hBps float64
	sum1h     float64
	sum4h     float64
	sum24h    float64
}

type forwardLedgerSummary struct {
	Sleeve      string
	Trades      int
	Wins        int
	WinRatePct  float64
	NetPnL      float64
	AvgMFEPct   float64
	AvgMAEPct   float64
	ExitReasons map[string]int
	mfeSum      float64
	maeSum      float64
}

type forwardAuditReport struct {
	HasLifecycleTable  bool
	HasSlippageTable   bool
	HasLedgerTable     bool
	LifecycleRows      int
	SlippageRows       int
	LedgerRows         int
	Lifecycles         []forwardLifecycleSummary
	Slippages          []forwardSlippageSummary
	Markouts           []forwardMarkoutSummary
	Ledger             []forwardLedgerSummary
	HasParity          bool
	Parity             parityAuditReport
	KillCriteriaAlerts []string
}

func handleAuditForwardCommand(args []string) {
	fs := flag.NewFlagSet("audit-forward", flag.ExitOnError)
	liveDB := fs.String("live-db", filepath.Join("data", "trml.db"), "Path to live/dry-run trml.db")
	mode := fs.String("mode", "DRY_RUN", "Mode filter (e.g. DRY_RUN or LIVE; empty = all)")
	fromStr := fs.String("from", "", "Optional start date filter (YYYY-MM-DD)")
	toStr := fs.String("to", "", "Optional end date filter (YYYY-MM-DD)")
	setupsCSV := fs.String("setups", "", "Optional path to backtest setups.csv (or run dir) for integrated parity")
	includeEmptyMode := fs.Bool("include-empty-mode", false, "When --setups and --mode are set, include legacy signal_audit_log rows with empty mode=''")
	outMD := fs.String("out", "", "Optional Markdown scorecard output path")
	_ = fs.Parse(args)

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

	setupsPath := strings.TrimSpace(*setupsCSV)
	if setupsPath != "" {
		if st, err := os.Stat(setupsPath); err == nil && st.IsDir() {
			setupsPath = filepath.Join(setupsPath, "setups.csv")
		}
	}

	rep, err := runForwardAudit(*liveDB, strings.TrimSpace(*mode), setupsPath, *includeEmptyMode, fromT, toT)
	if err != nil {
		slog.Error("audit-forward failed", "err", err)
		os.Exit(1)
	}

	md := formatForwardAuditMarkdown(rep, *liveDB, strings.TrimSpace(*mode), setupsPath)
	fmt.Println(md)
	if strings.TrimSpace(*outMD) != "" {
		if err := os.MkdirAll(filepath.Dir(*outMD), 0755); err != nil {
			slog.Error("failed creating audit-forward output dir", "err", err)
			os.Exit(1)
		}
		if err := data.WriteFileAtomic(*outMD, []byte(md), 0644); err != nil {
			slog.Error("failed writing audit-forward report", "err", err)
			os.Exit(1)
		}
	}
}

func inTimeWindow(t time.Time, hasT bool, from, to time.Time) bool {
	if from.IsZero() && to.IsZero() {
		return true
	}
	if !hasT {
		return false
	}
	if !from.IsZero() && t.Before(from) {
		return false
	}
	if !to.IsZero() && t.After(to) {
		return false
	}
	return true
}

func sortedPercentile(sorted []float64, pct float64) float64 {
	n := len(sorted)
	if n == 0 {
		return 0
	}
	if n == 1 {
		return sorted[0]
	}
	idx := pct * float64(n-1)
	lo := int(idx)
	hi := lo + 1
	if hi >= n {
		return sorted[n-1]
	}
	frac := idx - float64(lo)
	return sorted[lo] + frac*(sorted[hi]-sorted[lo])
}

func runForwardAudit(liveDBPath, modeFilter, setupsPath string, includeEmptyMode bool, from, to time.Time) (forwardAuditReport, error) {
	var rep forwardAuditReport
	if _, err := os.Stat(liveDBPath); err != nil {
		return rep, fmt.Errorf("live db %s unavailable: %w", liveDBPath, err)
	}

	dsn := fmt.Sprintf("file:%s?mode=ro&_busy_timeout=3000", liveDBPath)
	db, err := sql.Open("sqlite", dsn)
	if err != nil {
		return rep, err
	}
	defer func() { _ = db.Close() }()

	normMode := strings.ToUpper(strings.TrimSpace(modeFilter))

	// 1. Order Lifecycle & Markout Cohort Aggregation
	rep.HasLifecycleTable = sqliteTableExists(db, "execution_order_lifecycle")
	if rep.HasLifecycleTable {
		q := `SELECT sleeve, strategy_id, status, filled_qty, repeg_count, submitted_at_utc, markout_1h_bps, markout_4h_bps, markout_24h_bps
		      FROM execution_order_lifecycle`
		var args []any
		if normMode != "" {
			q += ` WHERE UPPER(mode) = ?`
			args = append(args, normMode)
		}
		rows, qErr := db.Query(q, args...)
		if qErr != nil {
			return rep, fmt.Errorf("query execution_order_lifecycle: %w", qErr)
		}
		lifeMap := make(map[string]*forwardLifecycleSummary)
		mkMap := make(map[string]*forwardMarkoutSummary)
		for rows.Next() {
			var sleeve, stratID, status, filledStr, subStr string
			var repeg int
			var m1h, m4h, m24h sql.NullFloat64
			if err := rows.Scan(&sleeve, &stratID, &status, &filledStr, &repeg, &subStr, &m1h, &m4h, &m24h); err != nil {
				_ = rows.Close()
				return rep, fmt.Errorf("scan execution_order_lifecycle: %w", err)
			}
			subAt, hasSub := parseFlexibleUTC(subStr)
			if !inTimeWindow(subAt, hasSub, from, to) {
				continue
			}
			rep.LifecycleRows++
			slv := strings.TrimSpace(sleeve)
			if slv == "" || slv == "UNKNOWN" {
				slv = model.SleeveFromStrategyID(stratID)
			}
			ls := lifeMap[slv]
			if ls == nil {
				ls = &forwardLifecycleSummary{Sleeve: slv}
				lifeMap[slv] = ls
			}
			ls.Total++
			ls.repegSum += repeg
			stUp := strings.ToUpper(strings.TrimSpace(status))
			filledQty, _ := strconv.ParseFloat(strings.TrimSpace(filledStr), 64)
			switch stUp {
			case "FILLED":
				ls.Filled++
			case "PARTIALLY_FILLED":
				ls.Partial++
			case "EXPIRED":
				ls.Expired++
			case "CANCELED":
				ls.Canceled++
			case "REJECTED":
				ls.Rejected++
			default:
				ls.Active++
			}

			var cohort string
			switch {
			case stUp == "FILLED" || filledQty > 0:
				cohort = "FILLED"
			case stUp == "EXPIRED" || stUp == "CANCELED":
				cohort = "UNFILLED/EXPIRED"
			}
			if cohort != "" {
				mKey := slv + "|" + cohort
				ms := mkMap[mKey]
				if ms == nil {
					ms = &forwardMarkoutSummary{Sleeve: slv, Cohort: cohort}
					mkMap[mKey] = ms
				}
				ms.Orders++
				if m1h.Valid {
					ms.N1h++
					ms.sum1h += m1h.Float64
				}
				if m4h.Valid {
					ms.N4h++
					ms.sum4h += m4h.Float64
				}
				if m24h.Valid {
					ms.N24h++
					ms.sum24h += m24h.Float64
				}
			}
		}
		_ = rows.Close()

		for _, ls := range lifeMap {
			if ls.Total > 0 {
				ls.FillRate = (float64(ls.Filled) / float64(ls.Total)) * 100.0
				ls.AvgRepeg = float64(ls.repegSum) / float64(ls.Total)
			}
			rep.Lifecycles = append(rep.Lifecycles, *ls)
		}
		sort.Slice(rep.Lifecycles, func(i, j int) bool { return rep.Lifecycles[i].Sleeve < rep.Lifecycles[j].Sleeve })

		for _, ms := range mkMap {
			if ms.N1h > 0 {
				ms.Avg1hBps = ms.sum1h / float64(ms.N1h)
			}
			if ms.N4h > 0 {
				ms.Avg4hBps = ms.sum4h / float64(ms.N4h)
			}
			if ms.N24h > 0 {
				ms.Avg24hBps = ms.sum24h / float64(ms.N24h)
			}
			rep.Markouts = append(rep.Markouts, *ms)
		}
		sort.Slice(rep.Markouts, func(i, j int) bool {
			if rep.Markouts[i].Sleeve != rep.Markouts[j].Sleeve {
				return rep.Markouts[i].Sleeve < rep.Markouts[j].Sleeve
			}
			return rep.Markouts[i].Cohort < rep.Markouts[j].Cohort
		})
	}

	// 2. Execution Slippage Aggregation + Kill Criteria Check (>= 30 fills & > 18 bps)
	rep.HasSlippageTable = sqliteTableExists(db, "execution_slippage_log")
	if rep.HasSlippageTable {
		q := `SELECT sleeve, strategy_id, kind, notional_usdt, slippage_bps, executed_at_utc FROM execution_slippage_log`
		var args []any
		if normMode != "" {
			q += ` WHERE UPPER(mode) = ?`
			args = append(args, normMode)
		}
		rows, qErr := db.Query(q, args...)
		if qErr != nil {
			return rep, fmt.Errorf("query execution_slippage_log: %w", qErr)
		}
		slipMap := make(map[string]*forwardSlippageSummary)
		for rows.Next() {
			var sleeve, stratID, kind, notionalStr, execStr string
			var bps float64
			if err := rows.Scan(&sleeve, &stratID, &kind, &notionalStr, &bps, &execStr); err != nil {
				_ = rows.Close()
				return rep, fmt.Errorf("scan execution_slippage_log: %w", err)
			}
			execAt, hasExec := parseFlexibleUTC(execStr)
			if !inTimeWindow(execAt, hasExec, from, to) {
				continue
			}
			rep.SlippageRows++
			slv := strings.TrimSpace(sleeve)
			if slv == "" || slv == "UNKNOWN" {
				slv = model.SleeveFromStrategyID(stratID)
			}
			sKey := slv + "|" + kind
			ss := slipMap[sKey]
			if ss == nil {
				ss = &forwardSlippageSummary{Sleeve: slv, Kind: kind}
				slipMap[sKey] = ss
			}
			ss.Count++
			ss.AvgBps += bps
			ss.bpsValues = append(ss.bpsValues, bps)
			if nVal, pErr := strconv.ParseFloat(strings.TrimSpace(notionalStr), 64); pErr == nil {
				ss.TotalNotional += nVal
			}
		}
		_ = rows.Close()

		for _, ss := range slipMap {
			if ss.Count > 0 {
				ss.AvgBps /= float64(ss.Count)
				sort.Float64s(ss.bpsValues)
				ss.MedianBps = sortedPercentile(ss.bpsValues, 0.50)
				ss.P90Bps = sortedPercentile(ss.bpsValues, 0.90)
				if ss.Count >= 30 && ss.AvgBps > 18.0 {
					ss.KillAlert = true
					rep.KillCriteriaAlerts = append(rep.KillCriteriaAlerts,
						fmt.Sprintf("[KILL-CRITERIA ALERT] %s %s average slippage %.2f bps > 18.0 bps across %d fills", ss.Sleeve, ss.Kind, ss.AvgBps, ss.Count))
				}
			}
			rep.Slippages = append(rep.Slippages, *ss)
		}
		sort.Slice(rep.Slippages, func(i, j int) bool {
			if rep.Slippages[i].Sleeve != rep.Slippages[j].Sleeve {
				return rep.Slippages[i].Sleeve < rep.Slippages[j].Sleeve
			}
			return rep.Slippages[i].Kind < rep.Slippages[j].Kind
		})
		sort.Strings(rep.KillCriteriaAlerts)
	}

	// 3. Trade Ledger Summary
	rep.HasLedgerTable = sqliteTableExists(db, "trade_ledger")
	if rep.HasLedgerTable {
		q := `SELECT strategy_id, net_pnl_usdt, mae_pct, mfe_pct, exit_reason, closed_at_utc FROM trade_ledger`
		var args []any
		if normMode != "" {
			q += ` WHERE UPPER(mode) = ?`
			args = append(args, normMode)
		}
		rows, qErr := db.Query(q, args...)
		if qErr != nil {
			return rep, fmt.Errorf("query trade_ledger: %w", qErr)
		}
		ledMap := make(map[string]*forwardLedgerSummary)
		for rows.Next() {
			var stratID, pnlStr, reason, closedStr string
			var mae, mfe float64
			if err := rows.Scan(&stratID, &pnlStr, &mae, &mfe, &reason, &closedStr); err != nil {
				_ = rows.Close()
				return rep, fmt.Errorf("scan trade_ledger: %w", err)
			}
			closedAt, hasClosed := parseFlexibleUTC(closedStr)
			if !inTimeWindow(closedAt, hasClosed, from, to) {
				continue
			}
			rep.LedgerRows++
			slv := metrics.SleeveShortTag(stratID)
			ls := ledMap[slv]
			if ls == nil {
				ls = &forwardLedgerSummary{Sleeve: slv, ExitReasons: make(map[string]int)}
				ledMap[slv] = ls
			}
			ls.Trades++
			pnl, _ := strconv.ParseFloat(strings.TrimSpace(pnlStr), 64)
			if pnl > 0 {
				ls.Wins++
			}
			ls.NetPnL += pnl
			ls.mfeSum += mfe
			ls.maeSum += mae
			ls.ExitReasons[strings.TrimSpace(reason)]++
		}
		_ = rows.Close()

		for _, ls := range ledMap {
			if ls.Trades > 0 {
				ls.WinRatePct = (float64(ls.Wins) / float64(ls.Trades)) * 100.0
				ls.AvgMFEPct = ls.mfeSum / float64(ls.Trades)
				ls.AvgMAEPct = ls.maeSum / float64(ls.Trades)
			}
			rep.Ledger = append(rep.Ledger, *ls)
		}
		sort.Slice(rep.Ledger, func(i, j int) bool { return rep.Ledger[i].Sleeve < rep.Ledger[j].Sleeve })
	}

	// 4. Optional Integrated Parity Audit
	if setupsPath != "" {
		par, pErr := runSignalAuditParityWithOpts(liveDBPath, setupsPath, modeFilter, includeEmptyMode, from, to)
		if pErr != nil {
			return rep, fmt.Errorf("integrated audit-parity: %w", pErr)
		}
		rep.HasParity = true
		rep.Parity = par
	}

	return rep, nil
}

func formatMarkoutCell(n int, avg float64) string {
	if n == 0 {
		return "— (`0`)"
	}
	return fmt.Sprintf("%+.2f bps (`%d`)", avg, n)
}

func formatForwardAuditMarkdown(rep forwardAuditReport, liveDBPath, mode, setupsPath string) string {
	var sb strings.Builder
	sb.WriteString("# Forward Execution & Parity Scorecard\n\n")
	if mode == "" {
		mode = "ALL"
	}
	fmt.Fprintf(&sb, "- **SQLite DB:** `%s` (mode: `%s`)\n", liveDBPath, mode)
	fmt.Fprintf(&sb, "- **Records Scanned:** Lifecycle=`%d` (table=%v) | Slippage=`%d` (table=%v) | Ledger=`%d` (table=%v)\n\n",
		rep.LifecycleRows, rep.HasLifecycleTable, rep.SlippageRows, rep.HasSlippageTable, rep.LedgerRows, rep.HasLedgerTable)

	if len(rep.KillCriteriaAlerts) > 0 {
		for _, alert := range rep.KillCriteriaAlerts {
			fmt.Fprintf(&sb, "> **%s**\n\n", alert)
		}
	}

	sb.WriteString("## 1. Order Lifecycle & Fill Rate per Sleeve\n\n")
	if len(rep.Lifecycles) == 0 {
		sb.WriteString("_No order lifecycle records found._\n\n")
	} else {
		sb.WriteString("| Sleeve | Submitted | Filled | Partial | Expired | Canceled | Rejected | Fill Rate | Avg Repeg |\n")
		sb.WriteString("|---|---:|---:|---:|---:|---:|---:|---:|---:|\n")
		for _, r := range rep.Lifecycles {
			fmt.Fprintf(&sb, "| %s | %d | %d | %d | %d | %d | %d | %.2f%% | %.2f |\n",
				r.Sleeve, r.Total, r.Filled, r.Partial, r.Expired, r.Canceled, r.Rejected, r.FillRate, r.AvgRepeg)
		}
		sb.WriteString("\n")
	}

	sb.WriteString("## 2. Execution Slippage Quality\n\n")
	if len(rep.Slippages) == 0 {
		sb.WriteString("_No execution slippage records found._\n\n")
	} else {
		sb.WriteString("| Sleeve | Kind | Count | Avg bps | Median bps | P90 bps | Notional (USDT) | Status |\n")
		sb.WriteString("|---|---|---:|---:|---:|---:|---:|---|\n")
		for _, r := range rep.Slippages {
			status := "OK"
			if r.KillAlert {
				status = "[KILL-CRITERIA ALERT]"
			} else if r.Count < 30 {
				status = fmt.Sprintf("LOW_N (%d/30)", r.Count)
			}
			fmt.Fprintf(&sb, "| %s | %s | %d | %+.2f | %+.2f | %+.2f | %.2f | %s |\n",
				r.Sleeve, r.Kind, r.Count, r.AvgBps, r.MedianBps, r.P90Bps, r.TotalNotional, status)
		}
		sb.WriteString("\n")
	}

	sb.WriteString("## 3. Adverse Selection & Missed-Winner Markouts\n\n")
	if len(rep.Markouts) == 0 {
		sb.WriteString("_No cohort markout records found._\n\n")
	} else {
		sb.WriteString("| Sleeve | Cohort | Orders | 1h Markout (N) | 4h Markout (N) | 24h Markout (N) |\n")
		sb.WriteString("|---|---|---:|---:|---:|---:|\n")
		for _, r := range rep.Markouts {
			fmt.Fprintf(&sb, "| %s | %s | %d | %s | %s | %s |\n",
				r.Sleeve, r.Cohort, r.Orders,
				formatMarkoutCell(r.N1h, r.Avg1hBps),
				formatMarkoutCell(r.N4h, r.Avg4hBps),
				formatMarkoutCell(r.N24h, r.Avg24hBps))
		}
		sb.WriteString("\n")
	}

	sb.WriteString("## 4. Closed Trade Ledger Summary\n\n")
	if len(rep.Ledger) == 0 {
		sb.WriteString("_No closed trades found._\n\n")
	} else {
		sb.WriteString("| Sleeve | Trades | Win Rate | Net PnL (USDT) | Avg MFE | Avg MAE | Exit Reasons |\n")
		sb.WriteString("|---|---:|---:|---:|---:|---:|---|\n")
		for _, r := range rep.Ledger {
			reasons := make([]string, 0, len(r.ExitReasons))
			for k, v := range r.ExitReasons {
				reasons = append(reasons, fmt.Sprintf("%s:%d", k, v))
			}
			sort.Strings(reasons)
			fmt.Fprintf(&sb, "| %s | %d | %.1f%% | %+.2f | %.2f%% | %.2f%% | %s |\n",
				r.Sleeve, r.Trades, r.WinRatePct, r.NetPnL, r.AvgMFEPct, r.AvgMAEPct, strings.Join(reasons, ", "))
		}
		sb.WriteString("\n")
	}

	if rep.HasParity {
		sb.WriteString("---\n\n")
		sb.WriteString(formatParityAuditMarkdown(rep.Parity, liveDBPath, setupsPath, mode))
	}
	return sb.String()
}
