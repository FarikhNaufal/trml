package validation

import (
	"fmt"
	"math"
	"math/rand"
	"sort"
	"strings"
	"time"

	"trml/internal/backtest/metrics"
)

// CompareTrade normalizes a trade setup record from setups.csv or in-memory AggregatedTrade for run comparison.
type CompareTrade struct {
	TradeKey   string
	Symbol     string
	Side       string
	StrategyID string
	Sleeve     string
	Regime     string
	SignalTime time.Time
	EntryTime  time.Time
	ExitTime   time.Time
	NetPnL     float64
	RiskUSDT   float64
	RMultiple  float64
	ExitReason string
}

// CompareConfig configures a paired comparison between baseline run A and candidate run B.
type CompareConfig struct {
	LabelA              string
	LabelB              string
	TradesA             []CompareTrade
	TradesB             []CompareTrade
	ManifestA           map[string]any
	ManifestB           map[string]any
	BlockDays           int
	BootstrapIterations int
	Seed                int64
	ClusterThresholdR   float64
}

// ConfigDiffEntry captures one differing field between two run manifests/configs.
type ConfigDiffEntry struct {
	Key    string `json:"key"`
	ValueA string `json:"value_a"`
	ValueB string `json:"value_b"`
}

// SleeveCompareSummary decomposes TotalR delta into Common, Added (B-only), and Removed (A-only) setups.
type SleeveCompareSummary struct {
	Bucket       string  `json:"bucket"`
	CountA       int     `json:"count_a"`
	CountB       int     `json:"count_b"`
	TotalRA      float64 `json:"total_r_a"`
	TotalRB      float64 `json:"total_r_b"`
	DeltaR       float64 `json:"delta_r"`
	CommonCount  int     `json:"common_count"`
	CommonRA     float64 `json:"common_r_a"`
	CommonRB     float64 `json:"common_r_b"`
	CommonDeltaR float64 `json:"common_delta_r"`
	AddedCount   int     `json:"added_count"`
	AddedR       float64 `json:"added_r"`
	RemovedCount int     `json:"removed_count"`
	RemovedR     float64 `json:"removed_r"`
}

// DailyBlockBootstrapResult stores paired daily-R moving-block bootstrap statistics.
type DailyBlockBootstrapResult struct {
	Days            int     `json:"days"`
	BlockDays       int     `json:"block_days"`
	Iterations      int     `json:"iterations"`
	ObservedDeltaR  float64 `json:"observed_delta_r"`
	MeanDailyDeltaR float64 `json:"mean_daily_delta_r"`
	BootMeanDeltaR  float64 `json:"boot_mean_delta_r"`
	MedianDeltaR    float64 `json:"median_delta_r"`
	CI95LowTotalR   float64 `json:"ci95_low_total_r"`
	CI95HighTotalR  float64 `json:"ci95_high_total_r"`
	ProbBBeatsA     float64 `json:"prob_b_beats_a"`
	TwoSidedPValue  float64 `json:"two_sided_p_value"`
}

// ClusterTailStats measures clustered bad-day tail behavior (daily portfolio R <= threshold, e.g. -3.0R).
type ClusterTailStats struct {
	ThresholdR    float64 `json:"threshold_r"`
	DaysCountA    int     `json:"days_count_a"`
	DaysCountB    int     `json:"days_count_b"`
	BadDaysA      int     `json:"bad_days_a"`
	BadDaysB      int     `json:"bad_days_b"`
	BadDayPctA    float64 `json:"bad_day_pct_a"`
	BadDayPctB    float64 `json:"bad_day_pct_b"`
	WorstDayRA    float64 `json:"worst_day_r_a"`
	WorstDayRB    float64 `json:"worst_day_r_b"`
	WorstDayDateA string  `json:"worst_day_date_a"`
	WorstDayDateB string  `json:"worst_day_date_b"`
}

// TradePairDelta captures a single trade key where both A and B traded but R outcome differed.
type TradePairDelta struct {
	TradeKey   string  `json:"trade_key"`
	Sleeve     string  `json:"sleeve"`
	Regime     string  `json:"regime"`
	RA         float64 `json:"r_a"`
	RB         float64 `json:"r_b"`
	DeltaR     float64 `json:"delta_r"`
	ExitA      string  `json:"exit_a"`
	ExitB      string  `json:"exit_b"`
}

// CompareResult holds complete structured comparison output between run A and run B.
type CompareResult struct {
	LabelA         string                    `json:"label_a"`
	LabelB         string                    `json:"label_b"`
	ConfigDiffs    []ConfigDiffEntry         `json:"config_diffs,omitempty"`
	Overall        SleeveCompareSummary      `json:"overall"`
	BySleeve       []SleeveCompareSummary    `json:"by_sleeve"`
	ByRegime       []SleeveCompareSummary    `json:"by_regime"`
	PairedMBB      DailyBlockBootstrapResult `json:"paired_mbb"`
	ClusterTail    ClusterTailStats          `json:"cluster_tail"`
	AddedSamples   []CompareTrade            `json:"added_samples,omitempty"`
	RemovedSamples []CompareTrade            `json:"removed_samples,omitempty"`
	ChangedCommon  []TradePairDelta          `json:"changed_common,omitempty"`
}

// NormalizeCompareTrades converts metrics.AggregatedTrade records into CompareTrade slices.
func NormalizeCompareTrades(trades []metrics.AggregatedTrade) []CompareTrade {
	out := make([]CompareTrade, 0, len(trades))
	for _, tr := range trades {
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
		out = append(out, CompareTrade{
			TradeKey:   key,
			Symbol:     strings.ToUpper(strings.TrimSpace(tr.Symbol)),
			Side:       strings.ToUpper(strings.TrimSpace(tr.Side)),
			StrategyID: strings.TrimSpace(tr.StrategyID),
			Sleeve:     sleeve,
			Regime:     regime,
			SignalTime: sigTime.UTC(),
			EntryTime:  tr.EntryTime.UTC(),
			ExitTime:   tr.ExitTime.UTC(),
			NetPnL:     tr.NetPnL,
			RiskUSDT:   tr.RiskUSDT,
			RMultiple:  tr.RMultiple,
			ExitReason: strings.Join(tr.ExitReasons, "+"),
		})
	}
	return out
}

// CompareBacktestRuns compares baseline A against candidate B by stable TradeKey,
// paired calendar-day Moving-Block Bootstrap, cluster bad-day tail risk, and manifest diff.
func CompareBacktestRuns(cfg CompareConfig) CompareResult {
	labelA := strings.TrimSpace(cfg.LabelA)
	if labelA == "" {
		labelA = "RunA"
	}
	labelB := strings.TrimSpace(cfg.LabelB)
	if labelB == "" {
		labelB = "RunB"
	}
	blockDays := cfg.BlockDays
	if blockDays <= 0 {
		blockDays = 10
	}
	iters := cfg.BootstrapIterations
	if iters <= 0 {
		iters = 5000
	}
	seed := cfg.Seed
	if seed == 0 {
		seed = 42
	}
	threshR := cfg.ClusterThresholdR
	if threshR == 0 {
		threshR = -3.0
	}

	tradesA := normalizeInputTrades(cfg.TradesA)
	tradesB := normalizeInputTrades(cfg.TradesB)

	res := CompareResult{
		LabelA:      labelA,
		LabelB:      labelB,
		ConfigDiffs: DiffManifests(cfg.ManifestA, cfg.ManifestB),
	}

	mapA := indexByTradeKey(tradesA)
	mapB := indexByTradeKey(tradesB)
	allKeys := make([]string, 0, len(mapA)+len(mapB))
	seen := make(map[string]struct{}, len(mapA)+len(mapB))
	for k := range mapA {
		seen[k] = struct{}{}
		allKeys = append(allKeys, k)
	}
	for k := range mapB {
		if _, ok := seen[k]; !ok {
			allKeys = append(allKeys, k)
		}
	}
	sort.Strings(allKeys)

	overall := SleeveCompareSummary{Bucket: "ALL"}
	sleeveAgg := make(map[string]*SleeveCompareSummary)
	regimeAgg := make(map[string]*SleeveCompareSummary)

	getOrInit := func(m map[string]*SleeveCompareSummary, bucket string) *SleeveCompareSummary {
		if b, ok := m[bucket]; ok {
			return b
		}
		b := &SleeveCompareSummary{Bucket: bucket}
		m[bucket] = b
		return b
	}

	for _, k := range allKeys {
		a, hasA := mapA[k]
		b, hasB := mapB[k]

		var ref CompareTrade
		if hasB {
			ref = b
		} else {
			ref = a
		}
		sleeve := ref.Sleeve
		if sleeve == "" {
			sleeve = "UNKNOWN"
		}
		regime := ref.Regime
		if regime == "" {
			regime = metrics.RegimeUnknown
		}
		sb := getOrInit(sleeveAgg, sleeve)
		rb := getOrInit(regimeAgg, regime)

		switch {
		case hasA && hasB:
			delta := b.RMultiple - a.RMultiple
			for _, tgt := range []*SleeveCompareSummary{&overall, sb, rb} {
				tgt.CountA++
				tgt.CountB++
				tgt.TotalRA += a.RMultiple
				tgt.TotalRB += b.RMultiple
				tgt.CommonCount++
				tgt.CommonRA += a.RMultiple
				tgt.CommonRB += b.RMultiple
				tgt.CommonDeltaR += delta
			}
			if math.Abs(delta) > 1e-6 || a.ExitReason != b.ExitReason {
				res.ChangedCommon = append(res.ChangedCommon, TradePairDelta{
					TradeKey: k,
					Sleeve:   sleeve,
					Regime:   regime,
					RA:       a.RMultiple,
					RB:       b.RMultiple,
					DeltaR:   delta,
					ExitA:    a.ExitReason,
					ExitB:    b.ExitReason,
				})
			}
		case hasB && !hasA:
			for _, tgt := range []*SleeveCompareSummary{&overall, sb, rb} {
				tgt.CountB++
				tgt.TotalRB += b.RMultiple
				tgt.AddedCount++
				tgt.AddedR += b.RMultiple
			}
			res.AddedSamples = append(res.AddedSamples, b)
		case hasA && !hasB:
			for _, tgt := range []*SleeveCompareSummary{&overall, sb, rb} {
				tgt.CountA++
				tgt.TotalRA += a.RMultiple
				tgt.RemovedCount++
				tgt.RemovedR += a.RMultiple
			}
			res.RemovedSamples = append(res.RemovedSamples, a)
		}
	}

	finalize := func(s *SleeveCompareSummary) {
		s.DeltaR = s.TotalRB - s.TotalRA
	}
	finalize(&overall)
	res.Overall = overall

	for _, b := range sleeveAgg {
		finalize(b)
		res.BySleeve = append(res.BySleeve, *b)
	}
	sort.Slice(res.BySleeve, func(i, j int) bool { return res.BySleeve[i].Bucket < res.BySleeve[j].Bucket })

	for _, b := range regimeAgg {
		finalize(b)
		res.ByRegime = append(res.ByRegime, *b)
	}
	sort.Slice(res.ByRegime, func(i, j int) bool { return res.ByRegime[i].Bucket < res.ByRegime[j].Bucket })

	sort.Slice(res.ChangedCommon, func(i, j int) bool {
		di := math.Abs(res.ChangedCommon[i].DeltaR)
		dj := math.Abs(res.ChangedCommon[j].DeltaR)
		if di != dj {
			return di > dj
		}
		return res.ChangedCommon[i].TradeKey < res.ChangedCommon[j].TradeKey
	})
	sort.Slice(res.AddedSamples, func(i, j int) bool { return res.AddedSamples[i].SignalTime.Before(res.AddedSamples[j].SignalTime) })
	sort.Slice(res.RemovedSamples, func(i, j int) bool { return res.RemovedSamples[i].SignalTime.Before(res.RemovedSamples[j].SignalTime) })

	dailyA, dailyB, orderedDays := buildAlignedDailyRSeries(tradesA, tradesB)
	res.PairedMBB = computePairedDailyMBB(dailyA, dailyB, blockDays, iters, seed)
	res.ClusterTail = computeClusterTailStats(orderedDays, dailyA, dailyB, threshR)

	return res
}

func normalizeInputTrades(in []CompareTrade) []CompareTrade {
	out := make([]CompareTrade, len(in))
	for i, tr := range in {
		if strings.TrimSpace(tr.Sleeve) == "" {
			tr.Sleeve = metrics.SleeveShortTag(tr.StrategyID)
		}
		if strings.TrimSpace(tr.Regime) == "" {
			tr.Regime = metrics.RegimeUnknown
		}
		if strings.TrimSpace(tr.TradeKey) == "" {
			tr.TradeKey = metrics.StableTradeKey(tr.Symbol, tr.Side, tr.StrategyID, tr.SignalTime, tr.EntryTime)
		}
		out[i] = tr
	}
	return out
}

// indexByTradeKey resolves setup uniqueness by TradeKey, suffixing rare duplicate signal-bar fills deterministically.
func indexByTradeKey(trades []CompareTrade) map[string]CompareTrade {
	sorted := append([]CompareTrade(nil), trades...)
	sort.Slice(sorted, func(i, j int) bool {
		if sorted[i].TradeKey != sorted[j].TradeKey {
			return sorted[i].TradeKey < sorted[j].TradeKey
		}
		return sorted[i].EntryTime.Before(sorted[j].EntryTime)
	})
	m := make(map[string]CompareTrade, len(sorted))
	counts := make(map[string]int, len(sorted))
	for _, tr := range sorted {
		k := tr.TradeKey
		counts[k]++
		if counts[k] > 1 {
			k = fmt.Sprintf("%s#%d", k, counts[k])
		}
		m[k] = tr
	}
	return m
}

func tradeDayKey(tr CompareTrade) (time.Time, bool) {
	ref := tr.ExitTime.UTC()
	if ref.IsZero() {
		ref = tr.EntryTime.UTC()
	}
	if ref.IsZero() {
		ref = tr.SignalTime.UTC()
	}
	if ref.IsZero() {
		return time.Time{}, false
	}
	return time.Date(ref.Year(), ref.Month(), ref.Day(), 0, 0, 0, 0, time.UTC), true
}

func buildAlignedDailyRSeries(tradesA, tradesB []CompareTrade) ([]float64, []float64, []string) {
	sumA := make(map[time.Time]float64)
	sumB := make(map[time.Time]float64)
	var minDay, maxDay time.Time
	hasDay := false

	updateBounds := func(d time.Time) {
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

	for _, tr := range tradesA {
		if d, ok := tradeDayKey(tr); ok {
			sumA[d] += tr.RMultiple
			updateBounds(d)
		}
	}
	for _, tr := range tradesB {
		if d, ok := tradeDayKey(tr); ok {
			sumB[d] += tr.RMultiple
			updateBounds(d)
		}
	}
	if !hasDay {
		return nil, nil, nil
	}

	spanDays := int(maxDay.Sub(minDay)/(24*time.Hour)) + 1
	dailyA := make([]float64, spanDays)
	dailyB := make([]float64, spanDays)
	dayLabels := make([]string, spanDays)
	for i := 0; i < spanDays; i++ {
		d := minDay.Add(time.Duration(i) * 24 * time.Hour)
		dailyA[i] = sumA[d]
		dailyB[i] = sumB[d]
		dayLabels[i] = d.Format("2006-01-02")
	}
	return dailyA, dailyB, dayLabels
}

func computePairedDailyMBB(dailyA, dailyB []float64, blockDays, iterations int, seed int64) DailyBlockBootstrapResult {
	days := len(dailyA)
	res := DailyBlockBootstrapResult{
		Days:       days,
		BlockDays:  blockDays,
		Iterations: iterations,
	}
	if days == 0 || len(dailyB) != days || iterations <= 0 {
		return res
	}
	diffs := make([]float64, days)
	var obsTotal float64
	for i := 0; i < days; i++ {
		d := dailyB[i] - dailyA[i]
		diffs[i] = d
		obsTotal += d
	}
	obsMean := obsTotal / float64(days)
	res.ObservedDeltaR = obsTotal
	res.MeanDailyDeltaR = obsMean

	effBlock := blockDays
	if effBlock > days {
		effBlock = days
	}
	if effBlock < 1 {
		effBlock = 1
	}

	rng := rand.New(rand.NewSource(seed))
	bootTotals := make([]float64, iterations)
	var bootSum float64
	positiveCount := 0
	extremeNullCount := 0

	for it := 0; it < iterations; it++ {
		total := 0.0
		centeredTotal := 0.0
		covered := 0
		for covered < days {
			start := rng.Intn(days)
			for off := 0; off < effBlock && covered < days; off++ {
				d := diffs[(start+off)%days]
				total += d
				centeredTotal += d - obsMean
				covered++
			}
		}
		bootTotals[it] = total
		bootSum += total
		if total > 0 {
			positiveCount++
		}
		if math.Abs(centeredTotal) >= math.Abs(obsTotal)-1e-12 {
			extremeNullCount++
		}
	}

	sort.Float64s(bootTotals)
	res.BootMeanDeltaR = bootSum / float64(iterations)
	res.MedianDeltaR = percentileSorted(bootTotals, 0.50)
	res.CI95LowTotalR = percentileSorted(bootTotals, 0.025)
	res.CI95HighTotalR = percentileSorted(bootTotals, 0.975)
	res.ProbBBeatsA = (float64(positiveCount) / float64(iterations)) * 100.0
	res.TwoSidedPValue = float64(extremeNullCount) / float64(iterations)
	return res
}

func computeClusterTailStats(dayLabels []string, dailyA, dailyB []float64, threshR float64) ClusterTailStats {
	stats := ClusterTailStats{
		ThresholdR: threshR,
		DaysCountA: len(dailyA),
		DaysCountB: len(dailyB),
	}
	for i := range dailyA {
		if dailyA[i] <= threshR {
			stats.BadDaysA++
		}
		if i == 0 || dailyA[i] < stats.WorstDayRA {
			stats.WorstDayRA = dailyA[i]
			if i < len(dayLabels) {
				stats.WorstDayDateA = dayLabels[i]
			}
		}
	}
	for i := range dailyB {
		if dailyB[i] <= threshR {
			stats.BadDaysB++
		}
		if i == 0 || dailyB[i] < stats.WorstDayRB {
			stats.WorstDayRB = dailyB[i]
			if i < len(dayLabels) {
				stats.WorstDayDateB = dayLabels[i]
			}
		}
	}
	if stats.DaysCountA > 0 {
		stats.BadDayPctA = (float64(stats.BadDaysA) / float64(stats.DaysCountA)) * 100.0
	}
	if stats.DaysCountB > 0 {
		stats.BadDayPctB = (float64(stats.BadDaysB) / float64(stats.DaysCountB)) * 100.0
	}
	return stats
}

// DiffManifests computes a deterministic sorted field-by-field diff across flattened manifest maps.
func DiffManifests(a, b map[string]any) []ConfigDiffEntry {
	if len(a) == 0 && len(b) == 0 {
		return nil
	}
	flatA := make(map[string]string)
	flatB := make(map[string]string)
	flattenMap("", a, flatA)
	flattenMap("", b, flatB)

	keysMap := make(map[string]struct{}, len(flatA)+len(flatB))
	for k := range flatA {
		keysMap[k] = struct{}{}
	}
	for k := range flatB {
		keysMap[k] = struct{}{}
	}
	keys := make([]string, 0, len(keysMap))
	for k := range keysMap {
		keys = append(keys, k)
	}
	sort.Strings(keys)

	var diffs []ConfigDiffEntry
	for _, k := range keys {
		va := flatA[k]
		vb := flatB[k]
		if va != vb {
			diffs = append(diffs, ConfigDiffEntry{
				Key:    k,
				ValueA: va,
				ValueB: vb,
			})
		}
	}
	return diffs
}

func flattenMap(prefix string, m map[string]any, out map[string]string) {
	if m == nil {
		return
	}
	for k, v := range m {
		full := k
		if prefix != "" {
			full = prefix + "." + k
		}
		switch typed := v.(type) {
		case map[string]any:
			flattenMap(full, typed, out)
		default:
			out[full] = fmt.Sprintf("%v", typed)
		}
	}
}

// FormatCompareMarkdown renders a human/agent-readable paired comparison report.
func FormatCompareMarkdown(res CompareResult) string {
	var sb strings.Builder
	fmt.Fprintf(&sb, "# Backtest Compare: %s vs %s\n\n", res.LabelA, res.LabelB)

	sb.WriteString("## 1. Overall & Sleeve Decomposition (Paired by TradeKey)\n\n")
	sb.WriteString("| Bucket | Trades A | Trades B | Total R (A -> B) | Delta R | Common (N / dR) | Added B-only (N / R) | Removed A-only (N / R) |\n")
	sb.WriteString("|---|---|---|---|---|---|---|---|\n")
	writeRow := func(s SleeveCompareSummary) {
		fmt.Fprintf(&sb, "| %s | %d | %d | %+.2fR -> %+.2fR | %+.2fR | %d / %+.2fR | %d / %+.2fR | %d / %+.2fR |\n",
			s.Bucket, s.CountA, s.CountB, s.TotalRA, s.TotalRB, s.DeltaR,
			s.CommonCount, s.CommonDeltaR, s.AddedCount, s.AddedR, s.RemovedCount, s.RemovedR)
	}
	writeRow(res.Overall)
	for _, s := range res.BySleeve {
		writeRow(s)
	}

	if len(res.ByRegime) > 0 {
		sb.WriteString("\n## 2. Attribution by BTC Regime\n\n")
		sb.WriteString("| Regime | Trades A | Trades B | Total R (A -> B) | Delta R | Common dR | Added R | Removed R |\n")
		sb.WriteString("|---|---|---|---|---|---|---|---|\n")
		for _, r := range res.ByRegime {
			fmt.Fprintf(&sb, "| %s | %d | %d | %+.2fR -> %+.2fR | %+.2fR | %+.2fR | %+.2fR | %+.2fR |\n",
				r.Bucket, r.CountA, r.CountB, r.TotalRA, r.TotalRB, r.DeltaR, r.CommonDeltaR, r.AddedR, r.RemovedR)
		}
	}

	sb.WriteString("\n## 3. Paired Daily-R Moving-Block Bootstrap\n\n")
	m := res.PairedMBB
	fmt.Fprintf(&sb, "- **Calendar Days:** `%d` | **Block Size:** `%d days` | **Iterations:** `%d`\n", m.Days, m.BlockDays, m.Iterations)
	fmt.Fprintf(&sb, "- **Observed Delta R (B - A):** `%+.2fR` (`%+.4fR/day`)\n", m.ObservedDeltaR, m.MeanDailyDeltaR)
	fmt.Fprintf(&sb, "- **95%% Bootstrap CI (Total Delta R):** `[%+.2fR, %+.2fR]` (median `%+.2fR`)\n", m.CI95LowTotalR, m.CI95HighTotalR, m.MedianDeltaR)
	fmt.Fprintf(&sb, "- **P(B > A):** `%.1f%%` | **Two-Sided Centered MBB p-value:** `%.4f`\n", m.ProbBBeatsA, m.TwoSidedPValue)

	ct := res.ClusterTail
	sb.WriteString("\n## 4. Clustered Bad-Day Tail Risk (CB-R <= -3.0R)\n\n")
	fmt.Fprintf(&sb, "| Metric | %s | %s |\n", res.LabelA, res.LabelB)
	sb.WriteString("|---|---|---|\n")
	fmt.Fprintf(&sb, "| Bad Days (<= %.1fR) | %d / %d (%.2f%%) | %d / %d (%.2f%%) |\n",
		ct.ThresholdR, ct.BadDaysA, ct.DaysCountA, ct.BadDayPctA, ct.BadDaysB, ct.DaysCountB, ct.BadDayPctB)
	fmt.Fprintf(&sb, "| Worst Day R | %+.2fR (%s) | %+.2fR (%s) |\n",
		ct.WorstDayRA, ct.WorstDayDateA, ct.WorstDayRB, ct.WorstDayDateB)

	if len(res.ConfigDiffs) > 0 {
		sb.WriteString("\n## 5. Manifest & Config Diff\n\n")
		sb.WriteString("| Key | A | B |\n")
		sb.WriteString("|---|---|---|\n")
		limit := len(res.ConfigDiffs)
		if limit > 40 {
			limit = 40
		}
		for i := 0; i < limit; i++ {
			d := res.ConfigDiffs[i]
			fmt.Fprintf(&sb, "| `%s` | `%s` | `%s` |\n", d.Key, d.ValueA, d.ValueB)
		}
		if len(res.ConfigDiffs) > limit {
			fmt.Fprintf(&sb, "\n*(+%d more differing manifest fields omitted)*\n", len(res.ConfigDiffs)-limit)
		}
	}

	if len(res.ChangedCommon) > 0 {
		sb.WriteString("\n## 6. Top Changed Common Setups\n\n")
		limit := len(res.ChangedCommon)
		if limit > 15 {
			limit = 15
		}
		for i := 0; i < limit; i++ {
			c := res.ChangedCommon[i]
			fmt.Fprintf(&sb, "- `%s` (%s / %s): `%+.2fR -> %+.2fR` (`%+.2fR`, exits `%s` -> `%s`)\n",
				c.TradeKey, c.Sleeve, c.Regime, c.RA, c.RB, c.DeltaR, c.ExitA, c.ExitB)
		}
	}
	return sb.String()
}
