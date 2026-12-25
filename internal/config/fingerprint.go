package config

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
)

// CanonicalStrategyConfigMap returns a deterministic, secret-free map of every strategy,
// execution/friction, portfolio/risk-cap, and sleeve parameter shared identically between
// server (cmd/bot) and backtest (cmd/backtest).
//
// Deployment/environment/secret fields (Env, DryRun, APIKey, SecretKey, DatabasePath,
// HTTPPort, DashboardPIN, URLs, InitialEquity, ResetPeakEquityOnBoot, Staleness, etc.)
// are intentionally excluded so the SHA-256 fingerprint matches 1:1 across server and replay.
func CanonicalStrategyConfigMap(cfg *Config) map[string]any {
	if cfg == nil {
		return map[string]any{}
	}
	sleeveMap := func(s DuoSleeveConfig) map[string]any {
		return map[string]any{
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
	}

	return map[string]any{
		"schema": "trml-strategy-config/v1",
		"execution": map[string]any{
			"entry_order_type":      cfg.EntryOrderType,
			"maker_fee_rate":        cfg.MakerFeeRate.String(),
			"taker_fee_rate":        cfg.TakerFeeRate.String(),
			"slippage_rate":         cfg.SlippageRate.String(),
			"sl_gap_fill_enabled":   cfg.SLGapFillEnabled,
			"deduct_pending_margin": cfg.DeductPendingMargin,
			"limit_order_timeout":   cfg.LimitOrderTimeout.String(),
			"max_holding_duration":  cfg.MaxHoldingDuration.String(),
			"stale_loss_exit_dur":   cfg.StaleLossExitDuration.String(),
			"entry_repeg_attempts":  cfg.EntryRepegMaxAttempts,
			"entry_repeg_drift_pct": cfg.EntryRepegMaxDriftPct,
			"max_spread_pct":        cfg.MaxSpreadPct,
			"min_volume_24h_usdt":   cfg.MinVolume24hUSDT,
			"timeframe":             cfg.Timeframe,
			"candle_duration":       cfg.CandleDuration.String(),
		},
		"portfolio": map[string]any{
			"risk_per_trade_pct":             cfg.RiskPerTradePct.String(),
			"max_daily_drawdown_pct":         cfg.MaxDailyDrawdown,
			"max_weekly_drawdown_pct":        cfg.MaxWeeklyDrawdown,
			"max_peak_drawdown_pct":          cfg.MaxPeakDrawdownPct,
			"max_directional_heat_pct":       cfg.MaxDirectionalHeatPct,
			"max_total_heat_pct":             cfg.MaxTotalHeatPct,
			"max_gross_notional_equity_mult": cfg.MaxGrossNotionalEquityMult,
			"max_single_order_notional_mult": cfg.MaxSingleOrderNotionalMult,
			"max_orders_per_day":             cfg.MaxOrdersPerDay,
			"max_slots":                      cfg.MaxSlots,
			"max_directional_slots":          cfg.MaxDirectionalSlots,
			"max_entries_per_cycle":          cfg.MaxEntriesPerCycle,
			"max_slot_margin_frac":           cfg.MaxSlotMarginFrac.String(),
			"max_margin_avail_frac":          cfg.MaxMarginAvailFrac.String(),
			"account_leverage":               cfg.Leverage,
			"equity_mode_compounding":        cfg.EquityModeCompounding,
			"dd_throttle_thresh_pct":         cfg.DDThrottleThresholdPct,
			"dd_throttle_risk_mult":          cfg.DDThrottleRiskMult,
			"dd_throttle_t2_thresh_pct":      cfg.DDThrottleTier2ThresholdPct,
			"dd_throttle_t2_risk_mult":       cfg.DDThrottleTier2RiskMult,
			"max_effective_risk_pct":         cfg.MaxEffectiveRiskPerTradePct,
			"sl_atr_multiplier_default":      cfg.SLATRMultiplier,
			"tp_atr_multiplier_default":      cfg.TPATRMultiplier,
			"min_sl_distance_pct":            cfg.MinSLDistancePct.String(),
			"max_sl_distance_pct":            cfg.MaxSLDistancePct,
			"trailing_enabled_default":       cfg.TrailingEnabled,
			"chandelier_trailing":            cfg.ChandelierTrailing,
			"trailing_activate_atr_default":  cfg.TrailingActivateATR,
			"trailing_distance_atr_default":  cfg.TrailingDistanceATR,
		},
		"duo": map[string]any{
			"min_listing_age_days": cfg.Duo.MinListingAgeDays,
			"stoploss_guard": map[string]any{
				"trade_limit":   cfg.Duo.StoplossGuard.TradeLimit,
				"lookback":      cfg.Duo.StoplossGuard.Lookback.String(),
				"stop_duration": cfg.Duo.StoplossGuard.StopDuration.String(),
			},
			"slv2": sleeveMap(cfg.Duo.SLV2),
			"slv3": sleeveMap(cfg.Duo.SLV3),
			"slv6": sleeveMap(cfg.Duo.SLV6),
			"slv7": sleeveMap(cfg.Duo.SLV7),
		},
	}
}

// StrategyConfigFingerprint computes the canonical SHA-256 hex digest and JSON representation
// of the shared strategy/risk configuration.
func (c *Config) StrategyConfigFingerprint() (string, string) {
	if c == nil {
		return "", ""
	}
	raw, err := json.Marshal(CanonicalStrategyConfigMap(c))
	if err != nil {
		return "", ""
	}
	sum := sha256.Sum256(raw)
	return hex.EncodeToString(sum[:]), string(raw)
}
