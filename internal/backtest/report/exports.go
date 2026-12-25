package report

import (
	"encoding/csv"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"time"

	"trml/internal/backtest/metrics"
)

// WriteSetupsCSV writes canonical setup-level records with stable TradeKey, Sleeve, Regime,
// SignalTime, SLPrice, RiskUSDT, and RMultiple sorted deterministically.
func WriteSetupsCSV(outPath string, trades []metrics.AggregatedTrade) error {
	if outPath == "" {
		return nil
	}
	if err := os.MkdirAll(filepath.Dir(outPath), 0755); err != nil {
		return err
	}
	f, err := os.Create(outPath)
	if err != nil {
		return err
	}
	defer func() { _ = f.Close() }()

	w := csv.NewWriter(f)
	defer w.Flush()

	header := []string{
		"trade_key",
		"setup_id",
		"symbol",
		"side",
		"strategy_id",
		"sleeve",
		"regime",
		"signal_time_utc",
		"entry_time_utc",
		"exit_time_utc",
		"entry_price",
		"initial_qty",
		"sl_price",
		"risk_usdt",
		"gross_pnl_usdt",
		"net_pnl_usdt",
		"total_fees_usdt",
		"funding_paid_usdt",
		"r_multiple",
		"atr_at_entry",
		"natr_pct",
		"holding_bars",
		"repeg_count",
		"entry_mode",
		"sl_distance_pct",
		"entry_funding_rate",
		"sub_reason",
		"exit_reasons",
		"config_hash",
	}
	if err := w.Write(header); err != nil {
		return err
	}

	sorted := make([]metrics.AggregatedTrade, len(trades))
	copy(sorted, trades)
	sort.Slice(sorted, func(i, j int) bool {
		if !sorted[i].EntryTime.Equal(sorted[j].EntryTime) {
			return sorted[i].EntryTime.Before(sorted[j].EntryTime)
		}
		if sorted[i].TradeKey != sorted[j].TradeKey {
			return sorted[i].TradeKey < sorted[j].TradeKey
		}
		return sorted[i].SetupID < sorted[j].SetupID
	})

	for _, tr := range sorted {
		key := strings.TrimSpace(tr.TradeKey)
		if key == "" {
			key = metrics.StableTradeKey(tr.Symbol, tr.Side, tr.StrategyID, tr.SignalTime, tr.EntryTime)
		}
		sleeve := strings.TrimSpace(tr.Sleeve)
		if sleeve == "" {
			sleeve = metrics.SleeveShortTag(tr.StrategyID)
		}
		regime := strings.TrimSpace(tr.Regime)
		if regime == "" {
			regime = metrics.RegimeUnknown
		}
		sigTime := tr.SignalTime
		if sigTime.IsZero() {
			sigTime = tr.EntryTime
		}
		row := []string{
			key,
			tr.SetupID,
			tr.Symbol,
			tr.Side,
			tr.StrategyID,
			sleeve,
			regime,
			sigTime.UTC().Format(time.RFC3339),
			tr.EntryTime.UTC().Format(time.RFC3339),
			tr.ExitTime.UTC().Format(time.RFC3339),
			strconv.FormatFloat(tr.EntryPrice, 'f', 6, 64),
			strconv.FormatFloat(tr.InitialQty, 'f', 6, 64),
			strconv.FormatFloat(tr.SLPrice, 'f', 6, 64),
			strconv.FormatFloat(tr.RiskUSDT, 'f', 4, 64),
			strconv.FormatFloat(tr.GrossPnL, 'f', 4, 64),
			strconv.FormatFloat(tr.NetPnL, 'f', 4, 64),
			strconv.FormatFloat(tr.TotalFees, 'f', 4, 64),
			strconv.FormatFloat(tr.FundingPaid, 'f', 4, 64),
			strconv.FormatFloat(tr.RMultiple, 'f', 4, 64),
			strconv.FormatFloat(tr.ATRAtEntry, 'f', 6, 64),
			strconv.FormatFloat(tr.NATRPct, 'f', 4, 64),
			strconv.Itoa(tr.HoldingBars),
			strconv.Itoa(tr.RepegCount),
			tr.EntryMode,
			strconv.FormatFloat(tr.SLDistancePct, 'f', 6, 64),
			strconv.FormatFloat(tr.EntryFundingRate, 'f', 6, 64),
			tr.SubReason,
			strings.Join(tr.ExitReasons, "+"),
			tr.ConfigHash,
		}
		if err := w.Write(row); err != nil {
			return err
		}
	}
	w.Flush()
	return w.Error()
}

// ReadSetupsCSV parses setups.csv into AggregatedTrade structs for run comparison tooling.
func ReadSetupsCSV(path string) ([]metrics.AggregatedTrade, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer func() { _ = f.Close() }()

	r := csv.NewReader(f)
	header, err := r.Read()
	if err != nil {
		return nil, fmt.Errorf("read setups csv header: %w", err)
	}
	colIdx := make(map[string]int, len(header))
	for i, h := range header {
		colIdx[strings.TrimSpace(h)] = i
	}
	field := func(row []string, name string) string {
		idx, ok := colIdx[name]
		if !ok || idx < 0 || idx >= len(row) {
			return ""
		}
		return strings.TrimSpace(row[idx])
	}
	parseF := func(s string) float64 {
		v, _ := strconv.ParseFloat(s, 64)
		return v
	}
	parseI := func(s string) int {
		v, _ := strconv.Atoi(s)
		return v
	}
	parseT := func(s string) time.Time {
		if s == "" {
			return time.Time{}
		}
		t, err := time.Parse(time.RFC3339, s)
		if err != nil {
			return time.Time{}
		}
		return t.UTC()
	}

	var out []metrics.AggregatedTrade
	for {
		row, err := r.Read()
		if err == io.EOF {
			break
		}
		if err != nil {
			return nil, err
		}
		reasonsRaw := field(row, "exit_reasons")
		var reasons []string
		if reasonsRaw != "" {
			reasons = strings.Split(reasonsRaw, "+")
		}
		stratID := field(row, "strategy_id")
		sleeve := field(row, "sleeve")
		if sleeve == "" {
			sleeve = metrics.SleeveShortTag(stratID)
		}
		tr := metrics.AggregatedTrade{
			TradeKey:         field(row, "trade_key"),
			SetupID:          field(row, "setup_id"),
			Symbol:           field(row, "symbol"),
			Side:             field(row, "side"),
			StrategyID:       stratID,
			Sleeve:           sleeve,
			Regime:           field(row, "regime"),
			SignalTime:       parseT(field(row, "signal_time_utc")),
			EntryTime:        parseT(field(row, "entry_time_utc")),
			ExitTime:         parseT(field(row, "exit_time_utc")),
			EntryPrice:       parseF(field(row, "entry_price")),
			InitialQty:       parseF(field(row, "initial_qty")),
			SLPrice:          parseF(field(row, "sl_price")),
			RiskUSDT:         parseF(field(row, "risk_usdt")),
			GrossPnL:         parseF(field(row, "gross_pnl_usdt")),
			NetPnL:           parseF(field(row, "net_pnl_usdt")),
			TotalFees:        parseF(field(row, "total_fees_usdt")),
			FundingPaid:      parseF(field(row, "funding_paid_usdt")),
			RMultiple:        parseF(field(row, "r_multiple")),
			ATRAtEntry:       parseF(field(row, "atr_at_entry")),
			NATRPct:          parseF(field(row, "natr_pct")),
			HoldingBars:      parseI(field(row, "holding_bars")),
			RepegCount:       parseI(field(row, "repeg_count")),
			EntryMode:        field(row, "entry_mode"),
			SLDistancePct:    parseF(field(row, "sl_distance_pct")),
			EntryFundingRate: parseF(field(row, "entry_funding_rate")),
			SubReason:        field(row, "sub_reason"),
			ExitReasons:      reasons,
			ConfigHash:       field(row, "config_hash"),
		}
		if tr.TradeKey == "" {
			tr.TradeKey = metrics.StableTradeKey(tr.Symbol, tr.Side, tr.StrategyID, tr.SignalTime, tr.EntryTime)
		}
		out = append(out, tr)
	}
	return out, nil
}

// WriteDailyCSV writes a continuous UTC calendar-day series of total and per-sleeve realized R & PnL.
func WriteDailyCSV(outPath string, trades []metrics.AggregatedTrade, from, to time.Time) error {
	if outPath == "" {
		return nil
	}
	if err := os.MkdirAll(filepath.Dir(outPath), 0755); err != nil {
		return err
	}

	type dayAgg struct {
		totalTrades int
		totalR      float64
		netPnL      float64
		slv2Trades  int
		slv2R       float64
		slv3Trades  int
		slv3R       float64
		slv4Trades  int
		slv4R       float64
		slv5Trades  int
		slv5R       float64
		slv6Trades  int
		slv6R       float64
		slv7Trades  int
		slv7R       float64
		otherTrades int
		otherR      float64
	}

	byDay := make(map[time.Time]*dayAgg)
	var minDay, maxDay time.Time
	hasDay := false

	normDay := func(t time.Time) time.Time {
		u := t.UTC()
		return time.Date(u.Year(), u.Month(), u.Day(), 0, 0, 0, 0, time.UTC)
	}
	expandBounds := func(d time.Time) {
		if !hasDay {
			minDay, maxDay = d, d
			hasDay = true
			return
		}
		if d.Before(minDay) {
			minDay = d
		}
		if d.After(maxDay) {
			maxDay = d
		}
	}

	if !from.IsZero() && !to.IsZero() {
		expandBounds(normDay(from))
		expandBounds(normDay(to))
	}

	for _, tr := range trades {
		ref := tr.ExitTime
		if ref.IsZero() {
			ref = tr.EntryTime
		}
		if ref.IsZero() {
			ref = tr.SignalTime
		}
		if ref.IsZero() {
			continue
		}
		d := normDay(ref)
		expandBounds(d)
		agg, ok := byDay[d]
		if !ok {
			agg = &dayAgg{}
			byDay[d] = agg
		}
		agg.totalTrades++
		agg.totalR += tr.RMultiple
		agg.netPnL += tr.NetPnL

		sleeve := tr.Sleeve
		if sleeve == "" {
			sleeve = metrics.SleeveShortTag(tr.StrategyID)
		}
		switch sleeve {
		case "SLV2":
			agg.slv2Trades++
			agg.slv2R += tr.RMultiple
		case "SLV3":
			agg.slv3Trades++
			agg.slv3R += tr.RMultiple
		case "SLV4":
			agg.slv4Trades++
			agg.slv4R += tr.RMultiple
		case "SLV5":
			agg.slv5Trades++
			agg.slv5R += tr.RMultiple
		case "SLV6":
			agg.slv6Trades++
			agg.slv6R += tr.RMultiple
		case "SLV7":
			agg.slv7Trades++
			agg.slv7R += tr.RMultiple
		default:
			agg.otherTrades++
			agg.otherR += tr.RMultiple
		}
	}

	f, err := os.Create(outPath)
	if err != nil {
		return err
	}
	defer func() { _ = f.Close() }()

	w := csv.NewWriter(f)
	defer w.Flush()

	header := []string{
		"date_utc", "total_trades", "total_r", "net_pnl_usdt",
		"slv2_trades", "slv2_r", "slv3_trades", "slv3_r",
		"slv4_trades", "slv4_r", "slv5_trades", "slv5_r",
		"slv6_trades", "slv6_r",
		"slv7_trades", "slv7_r",
		"other_trades", "other_r",
	}
	if err := w.Write(header); err != nil {
		return err
	}
	if !hasDay {
		w.Flush()
		return w.Error()
	}

	spanDays := int(maxDay.Sub(minDay)/(24*time.Hour)) + 1
	for i := 0; i < spanDays; i++ {
		d := minDay.Add(time.Duration(i) * 24 * time.Hour)
		agg := byDay[d]
		if agg == nil {
			agg = &dayAgg{}
		}
		row := []string{
			d.Format("2006-01-02"),
			strconv.Itoa(agg.totalTrades),
			strconv.FormatFloat(agg.totalR, 'f', 4, 64),
			strconv.FormatFloat(agg.netPnL, 'f', 4, 64),
			strconv.Itoa(agg.slv2Trades),
			strconv.FormatFloat(agg.slv2R, 'f', 4, 64),
			strconv.Itoa(agg.slv3Trades),
			strconv.FormatFloat(agg.slv3R, 'f', 4, 64),
			strconv.Itoa(agg.slv4Trades),
			strconv.FormatFloat(agg.slv4R, 'f', 4, 64),
			strconv.Itoa(agg.slv5Trades),
			strconv.FormatFloat(agg.slv5R, 'f', 4, 64),
			strconv.Itoa(agg.slv6Trades),
			strconv.FormatFloat(agg.slv6R, 'f', 4, 64),
			strconv.Itoa(agg.slv7Trades),
			strconv.FormatFloat(agg.slv7R, 'f', 4, 64),
			strconv.Itoa(agg.otherTrades),
			strconv.FormatFloat(agg.otherR, 'f', 4, 64),
		}
		if err := w.Write(row); err != nil {
			return err
		}
	}
	w.Flush()
	return w.Error()
}
