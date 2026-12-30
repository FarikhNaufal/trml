package runner

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"math"
	"os"
	"os/exec"
	"sort"
	"strings"
	"time"

	"trml/internal/backtest/data"
	"trml/internal/backtest/metrics"
	"trml/internal/backtest/report"
	"trml/internal/config"
	"trml/internal/strategy"
)

// HoldoutStartUTC defines the strict out-of-sample holdout boundary (2026-07-01 00:00:00 UTC).
// Runs whose [From, To] window reaches or exceeds this date are blocked unless UnlockHoldout is true.
var HoldoutStartUTC = time.Date(2026, 7, 1, 0, 0, 0, 0, time.UTC)

// TouchesHoldoutWindow reports whether the requested end timestamp enters the locked >= 2026-07-01 holdout.
func TouchesHoldoutWindow(to time.Time) bool {
	if to.IsZero() {
		return false
	}
	return !to.UTC().Before(HoldoutStartUTC)
}

// CheckHoldoutGuard blocks unintentional holdout contamination unless explicitly unlocked.
func CheckHoldoutGuard(from, to time.Time, unlockHoldout bool) error {
	if TouchesHoldoutWindow(to) && !unlockHoldout {
		return fmt.Errorf(
			"holdout guard blocked run window [%s -> %s]: end date reaches locked holdout >= %s (pass --unlock-holdout only for final OOS verification)",
			from.UTC().Format("2006-01-02"),
			to.UTC().Format("2006-01-02"),
			HoldoutStartUTC.Format("2006-01-02"),
		)
	}
	return nil
}

// CheckHoldoutVaults enforces registered LOCKED holdout vaults in backtest.db.
// If an overlapping vault is matched by unlockVault, that vault record is returned so callers
// can record its consumption after a persisted run completes.
func CheckHoldoutVaults(ctx context.Context, store *data.BacktestStore, from, to time.Time, unlockVault string) (*data.HoldoutVaultRecord, error) {
	if store == nil || from.IsZero() || to.IsZero() {
		return nil, nil
	}
	fromUTC := from.UTC().Format("2006-01-02")
	toUTC := to.UTC().Format("2006-01-02")
	vaults, err := store.FindOverlappingVaults(ctx, fromUTC, toUTC)
	if err != nil {
		return nil, err
	}
	unlock := strings.TrimSpace(unlockVault)
	var matched *data.HoldoutVaultRecord
	for i := range vaults {
		v := vaults[i]
		if !strings.EqualFold(v.Status, "LOCKED") {
			continue
		}
		if unlock == "" || v.VaultName != unlock {
			return nil, fmt.Errorf(
				"holdout vault %q [%s..%s] is LOCKED (%d/%d opens used); refusing window [%s..%s] (pass --unlock-vault=%s only for final one-shot OOS evaluation)",
				v.VaultName, v.FromUTC, v.ToUTC, v.OpenCount, v.MaxOpens, fromUTC, toUTC, v.VaultName,
			)
		}
		cp := v
		matched = &cp
	}
	return matched, nil
}

// SanitizedTradingConfig extracts every trading, risk, execution, and D1_DUO_PURE parameter
// without exporting API credentials, URLs, tokens, PINs, or private paths.
func SanitizedTradingConfig(appCfg *config.Config, interval, execTF, universeMode, oiMode string, honestMode, forceMarket, compounding, unconstrained, slGapFill, deductPending bool, warmupBars int, initialEquity float64) map[string]any {
	out := map[string]any{
		"runner": map[string]any{
			"interval":              interval,
			"exec_tf":               execTF,
			"universe_mode":         universeMode,
			"oi_mode":               oiMode,
			"honest_mode":           honestMode,
			"force_market":          forceMarket,
			"compounding":           compounding,
			"unconstrained":         unconstrained,
			"sl_gap_fill":           slGapFill,
			"deduct_pending_margin": deductPending,
			"warmup_bars":           warmupBars,
			"initial_equity_usdt":   initialEquity,
		},
	}
	if appCfg == nil {
		return out
	}

	sleeveMap := func(s config.DuoSleeveConfig) map[string]any {
		m := map[string]any{
			"enabled":                s.Enabled,
			"top_n":                  s.TopN,
			"min_volume_24h_usdt":    s.MinVolume24hUSDT,
			"min_er20":               s.MinER20,
			"ema_fast":               s.EMAFast,
			"ema_slow":               s.EMASlow,
			"ema_trend":              s.EMATrend,
			"block_btc_4h_bear":      s.BlockBTC4hBear,
			"sl_atr_mult":            s.SLATRMultiplier,
			"min_sl_distance_pct":    s.MinSLDistancePct.String(),
			"max_sl_distance_pct":    s.MaxSLDistancePct,
			"trailing_enabled":       s.TrailingEnabled,
			"chandelier_trailing":    s.ChandelierTrailing,
			"trailing_activate_atr":  s.TrailingActivateATR,
			"trailing_distance_atr":  s.TrailingDistanceATR,
			"max_holding_duration":   s.MaxHoldingDuration.String(),
			"limit_ttl":              s.LimitTTL.String(),
			"cooldown_minutes":       s.CooldownMinutes,
			"reentry_extreme_bars":   s.ReentryExtremeBars,
			"entry_order_type":       s.EntryOrderType,
			"max_long_funding_rate":  s.MaxLongFundingRate,
			"min_short_funding_rate": s.MinShortFundingRate,
			"high_lookback":          s.HighLookback,
			"exit_lookback":          s.ExitLookback,
			"max_min_notional_usdt":  s.MaxMinNotionalUSDT,
			"min_rvol20":             s.MinRVOL20,
			"risk_scale":             s.RiskScale,
			"max_own_slots":          s.MaxOwnSlots,
			"reserve_core_slots":     s.ReserveCoreSlots,
		}
		return m
	}

	out["execution"] = map[string]any{
		"env":                   string(appCfg.Env),
		"entry_order_type":      appCfg.EntryOrderType,
		"maker_fee_rate":        appCfg.MakerFeeRate.String(),
		"taker_fee_rate":        appCfg.TakerFeeRate.String(),
		"slippage_rate":         appCfg.SlippageRate.String(),
		"sl_gap_fill_cfg":       appCfg.SLGapFillEnabled,
		"deduct_pending_cfg":    appCfg.DeductPendingMargin,
		"limit_order_timeout":   appCfg.LimitOrderTimeout.String(),
		"max_holding_duration":  appCfg.MaxHoldingDuration.String(),
		"stale_loss_exit_dur":   appCfg.StaleLossExitDuration.String(),
		"entry_repeg_attempts":  appCfg.EntryRepegMaxAttempts,
		"entry_repeg_drift_pct": appCfg.EntryRepegMaxDriftPct,
		"max_spread_pct":        appCfg.MaxSpreadPct,
		"min_volume_24h_usdt":   appCfg.MinVolume24hUSDT,
		"timeframe":             appCfg.Timeframe,
		"candle_duration":       appCfg.CandleDuration.String(),
	}
	out["portfolio"] = map[string]any{
		"initial_equity":                 appCfg.InitialEquity.String(),
		"risk_per_trade_pct":             appCfg.RiskPerTradePct.String(),
		"max_daily_drawdown":             appCfg.MaxDailyDrawdown,
		"max_weekly_drawdown":            appCfg.MaxWeeklyDrawdown,
		"max_peak_drawdown_pct":          appCfg.MaxPeakDrawdownPct,
		"max_directional_heat_pct":       appCfg.MaxDirectionalHeatPct,
		"max_total_heat_pct":             appCfg.MaxTotalHeatPct,
		"max_gross_notional_equity_mult": appCfg.MaxGrossNotionalEquityMult,
		"max_single_order_notional_mult": appCfg.MaxSingleOrderNotionalMult,
		"max_orders_per_day":             appCfg.MaxOrdersPerDay,
		"max_slots":                      appCfg.MaxSlots,
		"max_directional_slots":          appCfg.MaxDirectionalSlots,
		"max_entries_per_cycle":          appCfg.MaxEntriesPerCycle,
		"max_slot_margin_frac":           appCfg.MaxSlotMarginFrac.String(),
		"max_margin_avail_frac":          appCfg.MaxMarginAvailFrac.String(),
		"account_leverage":               appCfg.Leverage,
		"equity_mode_compounding":        appCfg.EquityModeCompounding,
		"dd_throttle_thresh_pct":         appCfg.DDThrottleThresholdPct,
		"dd_throttle_risk_mult":          appCfg.DDThrottleRiskMult,
		"dd_throttle_t2_thresh_pct":      appCfg.DDThrottleTier2ThresholdPct,
		"dd_throttle_t2_risk_mult":       appCfg.DDThrottleTier2RiskMult,
		"max_effective_risk_pct":         appCfg.MaxEffectiveRiskPerTradePct,
		"sl_atr_multiplier_default":      appCfg.SLATRMultiplier,
		"tp_atr_multiplier_default":      appCfg.TPATRMultiplier,
		"min_sl_distance_pct":            appCfg.MinSLDistancePct.String(),
		"max_sl_distance_pct":            appCfg.MaxSLDistancePct,
		"trailing_enabled_default":       appCfg.TrailingEnabled,
		"chandelier_trailing":            appCfg.ChandelierTrailing,
		"trailing_activate_atr_dflt":     appCfg.TrailingActivateATR,
		"trailing_distance_atr_dflt":     appCfg.TrailingDistanceATR,
	}
	duoOut := map[string]any{
		"min_listing_age_days": appCfg.Duo.MinListingAgeDays,
		"stoploss_guard": map[string]any{
			"trade_limit":   appCfg.Duo.StoplossGuard.TradeLimit,
			"lookback":      appCfg.Duo.StoplossGuard.Lookback.String(),
			"stop_duration": appCfg.Duo.StoplossGuard.StopDuration.String(),
		},
	}
	for _, spec := range strategy.AllSleeveSpecs() {
		duoOut[strings.ToLower(spec.ShortTag)] = sleeveMap(spec.AppConfig(appCfg))
	}
	out["duo"] = duoOut
	return out
}

// HashConfigSnapshot deterministically marshals a config map (sorted keys) and returns (sha256Hex, jsonStr).
func HashConfigSnapshot(cfgMap map[string]any) (string, string) {
	raw, err := json.Marshal(cfgMap)
	if err != nil {
		return "", ""
	}
	sum := sha256.Sum256(raw)
	return hex.EncodeToString(sum[:]), string(raw)
}

// ComputeDatasetHash calculates a deterministic SHA-256 fingerprint over all loaded candles,
// optional 1m execution bars, and funding series in ds.
func ComputeDatasetHash(ds *LoadedDataset) string {
	if ds == nil {
		return ""
	}
	h := sha256.New()
	_, _ = fmt.Fprintf(h, "interval=%s|exec_tf=%s|syms=%d\n", ds.Interval, ds.ExecTF, len(ds.CandleMap))

	syms := make([]string, 0, len(ds.CandleMap))
	for sym := range ds.CandleMap {
		syms = append(syms, sym)
	}
	sort.Strings(syms)

	var buf [48]byte
	for _, sym := range syms {
		bars := ds.CandleMap[sym]
		subBars := ds.ExecCandles[sym]
		fundLen := ds.FundingMgr.FundingSampleCount(sym)
		_, _ = fmt.Fprintf(h, "%s|%d|%d|%d\n", sym, len(bars), len(subBars), fundLen)
		for _, b := range bars {
			binary.LittleEndian.PutUint64(buf[0:8], uint64(b.OpenTime.UTC().UnixMilli()))
			binary.LittleEndian.PutUint64(buf[8:16], math.Float64bits(b.Open))
			binary.LittleEndian.PutUint64(buf[16:24], math.Float64bits(b.High))
			binary.LittleEndian.PutUint64(buf[24:32], math.Float64bits(b.Low))
			binary.LittleEndian.PutUint64(buf[32:40], math.Float64bits(b.Close))
			binary.LittleEndian.PutUint64(buf[40:48], math.Float64bits(b.Volume))
			_, _ = h.Write(buf[:])
		}
		for _, sb := range subBars {
			binary.LittleEndian.PutUint64(buf[0:8], uint64(sb.OpenTime.UTC().UnixMilli()))
			binary.LittleEndian.PutUint64(buf[8:16], math.Float64bits(sb.Open))
			binary.LittleEndian.PutUint64(buf[16:24], math.Float64bits(sb.High))
			binary.LittleEndian.PutUint64(buf[24:32], math.Float64bits(sb.Low))
			binary.LittleEndian.PutUint64(buf[32:40], math.Float64bits(sb.Close))
			binary.LittleEndian.PutUint64(buf[40:48], math.Float64bits(sb.Volume))
			_, _ = h.Write(buf[:])
		}
	}
	return hex.EncodeToString(h.Sum(nil))
}

// ComputeTrialSignature produces a canonical hash identifying config + data + window + execution mode.
func ComputeTrialSignature(configHash, dataHash, fromUTC, toUTC, mode, execTF string) string {
	h := sha256.New()
	_, _ = fmt.Fprintf(h, "%s|%s|%s|%s|%s|%s", configHash, dataHash, fromUTC, toUTC, mode, execTF)
	return hex.EncodeToString(h.Sum(nil))
}

// DetectGitProvenance inspects HEAD short SHA and whether any worktree modifications exist.
func DetectGitProvenance(fallbackCommit string) (commit string, dirty bool) {
	commit = strings.TrimSpace(fallbackCommit)
	if out, err := exec.Command("git", "rev-parse", "--short", "HEAD").Output(); err == nil {
		if s := strings.TrimSpace(string(out)); s != "" {
			commit = s
		}
	}
	if commit == "" {
		commit = "unknown"
	}
	if out, err := exec.Command("git", "status", "--porcelain").Output(); err == nil {
		if len(strings.TrimSpace(string(out))) > 0 {
			dirty = true
		}
	}
	return commit, dirty
}

// DetectBinaryProvenance hashes the running executable binary for reproducibility provenance.
func DetectBinaryProvenance() (exePath string, shaHex string) {
	p, err := os.Executable()
	if err != nil {
		return "", ""
	}
	exePath = p
	f, err := os.Open(p)
	if err != nil {
		return exePath, ""
	}
	defer func() { _ = f.Close() }()

	h := sha256.New()
	if _, err := io.Copy(h, f); err != nil {
		return exePath, ""
	}
	return exePath, hex.EncodeToString(h.Sum(nil))
}

func resolveDSRTrials(ctx context.Context, store *data.BacktestStore, explicitN int, cfgHash string) (n int, source string) {
	if explicitN > 0 {
		return explicitN, "cli_override"
	}
	if store != nil {
		counts, err := store.CountExperimentTrials(ctx)
		if err == nil {
			floor, _, _ := store.GetExternalTrialFloor(ctx)
			n = floor + counts.DistinctConfigs
			seen, seenErr := store.HasConfigHashInLedger(ctx, cfgHash)
			if seenErr == nil && !seen && strings.TrimSpace(cfgHash) != "" {
				n++
			}
			if n < 1 {
				n = 1
			}
			if floor > 0 {
				return n, "experiment_ledger+external_floor"
			}
			return n, "experiment_ledger"
		}
	}
	return 1, "baseline_initial"
}

func buildRunManifest(
	ds *LoadedDataset,
	common CommonOptions,
	mode string,
	runID string,
	commitHash string,
	gitDirty bool,
	binPath string,
	binHash string,
	cfgHash string,
	cfgMap map[string]any,
	dataHash string,
	dsrN int,
	dsrSource string,
	dsrProbPct float64,
	savedToDB bool,
	summary *metrics.BacktestSummary,
) report.RunManifest {
	genAt := time.Now().UTC().Format(time.RFC3339)
	if common.Deterministic {
		genAt = "deterministic"
	}
	argv := common.Argv
	if len(argv) == 0 {
		argv = os.Args
	}

	var mSummary *report.ManifestSummary
	if summary != nil {
		totalR := 0.0
		for _, tr := range summary.Trades {
			totalR += tr.RMultiple
		}
		mSummary = &report.ManifestSummary{
			TotalTrades:           summary.TotalTrades,
			NetPnLUSDT:            summary.TotalNetPnL,
			TotalR:                totalR,
			NetProfitFactor:       summary.NetProfitFactor,
			GrossProfitFactor:     summary.ProfitFactor,
			MTMMaxDrawdownPct:     summary.MTMMaxDrawdownPct,
			SharpeRatio:           summary.SharpeRatio,
			DeflatedSharpeProbPct: dsrProbPct,
		}
	}

	stratCfgHash := ""
	if ds != nil && ds.AppCfg != nil {
		stratCfgHash, _ = ds.AppCfg.StrategyConfigFingerprint()
	}

	return report.RunManifest{
		SchemaVersion:  "trml-backtest-manifest/v1",
		RunID:          runID,
		Mode:           mode,
		GeneratedAtUTC: genAt,
		Git: report.ManifestGitInfo{
			CommitHash: commitHash,
			Dirty:      gitDirty,
		},
		Binary: report.ManifestBinaryInfo{
			Path:   binPath,
			SHA256: binHash,
		},
		Data: report.ManifestDataInfo{
			CacheDir:           common.CacheDir,
			Interval:           ds.Interval,
			ExecTF:             ds.ExecTF,
			UniverseMode:       common.UniverseMode,
			OIMode:             "none",
			FromUTC:            common.From.UTC().Format("2006-01-02"),
			ToUTC:              common.To.UTC().Format("2006-01-02"),
			BenchmarkSymbol:    ds.getBenchmarkSym(common.BenchmarkSym),
			SymbolsCount:       len(ds.Symbols),
			DataHash:           dataHash,
			HoldoutBoundaryUTC: HoldoutStartUTC.Format("2006-01-02"),
			TouchesHoldout:     TouchesHoldoutWindow(common.To),
			HoldoutUnlocked:    common.UnlockHoldout,
			SLV4FundingSource:  "vision_settled_10h_max_age (live_uses_settled_fundingRate_barEnd_minus_1ms)",
		},
		StatControl: report.ManifestStatControl{
			DSRTrials:     dsrN,
			DSRSource:     dsrSource,
			Deterministic: common.Deterministic,
			SavedToDB:     savedToDB,
			TrialNote:     common.TrialNote,
		},
		ConfigHash:         cfgHash,
		StrategyConfigHash: stratCfgHash,
		TradingConfig:      cfgMap,
		Argv:               append([]string(nil), argv...),
		Summary:            mSummary,
	}
}
