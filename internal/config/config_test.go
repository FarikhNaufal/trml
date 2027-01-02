package config

import (
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestLoadConfigDefaults(t *testing.T) {
	t.Setenv("BINANCE_ENV", "testnet")
	t.Setenv("DRY_RUN_MODE", "true")

	cfg, err := LoadConfigFile("")
	if err != nil {
		t.Fatalf("unexpected error loading defaults: %v", err)
	}

	if cfg.Env != EnvTestnet || !cfg.DryRun {
		t.Fatalf("expected testnet + dry-run defaults, got env=%s dry=%v", cfg.Env, cfg.DryRun)
	}
	if cfg.MaxSlots != 6 {
		t.Errorf("expected MaxSlots=6, got %d", cfg.MaxSlots)
	}
	if cfg.MaxDailyDrawdown != -0.03 {
		t.Errorf("expected MaxDailyDrawdown=-0.03, got %f", cfg.MaxDailyDrawdown)
	}
	if cfg.MaxPeakDrawdownPct != -0.25 {
		t.Errorf("expected MaxPeakDrawdownPct=-0.25, got %f", cfg.MaxPeakDrawdownPct)
	}
	if cfg.MaxDirectionalHeatPct != 0.03 || cfg.MaxTotalHeatPct != 0.04 ||
		cfg.MaxGrossNotionalEquityMult != 4.0 || cfg.MaxSingleOrderNotionalMult != 1.5 ||
		cfg.MaxOrdersPerDay != 15 {
		t.Errorf("unexpected Stage 4 hard ceiling defaults: dir=%.4f tot=%.4f gross=%.2f single=%.2f orders=%d",
			cfg.MaxDirectionalHeatPct, cfg.MaxTotalHeatPct, cfg.MaxGrossNotionalEquityMult, cfg.MaxSingleOrderNotionalMult, cfg.MaxOrdersPerDay)
	}
	if cfg.Duo.MinListingAgeDays != 180 {
		t.Errorf("expected MinListingAgeDays=180, got %d", cfg.Duo.MinListingAgeDays)
	}
	if !cfg.Duo.SLV2.Enabled || !cfg.Duo.SLV3.Enabled {
		t.Errorf("expected both D1_DUO_PURE sleeves enabled by default")
	}
	if cfg.Duo.SLV2.MinVolume24hUSDT != 100_000_000 || cfg.Duo.SLV2.MinER20 != 0.20 || cfg.Duo.SLV2.EntryOrderType != "MARKET" {
		t.Errorf("unexpected SLV2 defaults: %+v", cfg.Duo.SLV2)
	}
	if cfg.Duo.SLV3.MinVolume24hUSDT != 25_000_000 || cfg.Duo.SLV3.MinER20 != 0.25 || cfg.Duo.SLV3.EntryOrderType != "LIMIT" {
		t.Errorf("unexpected SLV3 defaults: %+v", cfg.Duo.SLV3)
	}
	if cfg.Duo.SLV2.MaxSLDistancePct != 0.08 || cfg.Duo.SLV3.MaxSLDistancePct != 0.08 {
		t.Errorf("expected MaxSLDistancePct=0.08 guard on both sleeves")
	}
}

func TestLoadConfigMainnet(t *testing.T) {
	t.Setenv("BINANCE_ENV", "mainnet")
	t.Setenv("DRY_RUN_MODE", "true")

	cfg, err := LoadConfigFile("")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if cfg.Env != EnvMainnet {
		t.Errorf("expected mainnet, got %s", cfg.Env)
	}
	if cfg.RestBaseURL != "https://fapi.binance.com" {
		t.Errorf("unexpected REST URL: %s", cfg.RestBaseURL)
	}
	if cfg.WSPublicURL != "wss://fstream.binance.com/public/stream" {
		t.Errorf("unexpected WS URL: %s", cfg.WSPublicURL)
	}
}

func TestValidationErrors(t *testing.T) {
	t.Setenv("DRY_RUN_MODE", "invalid_typo")
	if _, err := LoadConfigFile(""); err == nil {
		t.Errorf("expected error for invalid DRY_RUN_MODE")
	}

	t.Setenv("DRY_RUN_MODE", "true")
	t.Setenv("MAX_DAILY_DRAWDOWN_PCT", "0.05")
	if _, err := LoadConfigFile(""); err == nil {
		t.Errorf("expected error for positive drawdown")
	}
	_ = os.Unsetenv("MAX_DAILY_DRAWDOWN_PCT")

	t.Setenv("DRY_RUN_MODE", "false")
	t.Setenv("BINANCE_API_KEY", "")
	if _, err := LoadConfigFile(""); err == nil {
		t.Errorf("expected error for live mode without API key")
	}
	t.Setenv("DRY_RUN_MODE", "true")

	t.Setenv("RECV_WINDOW_MS", "500")
	if _, err := LoadConfigFile(""); err == nil {
		t.Errorf("expected error for RECV_WINDOW_MS < 1000")
	}
	_ = os.Unsetenv("RECV_WINDOW_MS")

	t.Setenv("SLV2_ENTRY_ORDER_TYPE", "IOC")
	if _, err := LoadConfigFile(""); err == nil {
		t.Errorf("expected error for invalid SLV2_ENTRY_ORDER_TYPE")
	}
	_ = os.Unsetenv("SLV2_ENTRY_ORDER_TYPE")
}

func TestMaxDailyDrawdownDryRunAndLiveClamping(t *testing.T) {
	t.Setenv("BINANCE_API_KEY", "dummy_key")
	t.Setenv("BINANCE_SECRET_KEY", "dummy_secret")

	t.Setenv("DRY_RUN_MODE", "true")
	t.Setenv("MAX_DAILY_DRAWDOWN_PCT", "-1.0")
	cfgDry, err := LoadConfigFile("")
	if err != nil {
		t.Fatalf("unexpected error in dry-run: %v", err)
	}
	if cfgDry.MaxDailyDrawdown != -1.0 {
		t.Errorf("expected -1.0 in dry-run, got %f", cfgDry.MaxDailyDrawdown)
	}

	t.Setenv("DRY_RUN_MODE", "false")
	t.Setenv("MAX_DAILY_DRAWDOWN_PCT", "-0.03")
	cfgLiveOK, err := LoadConfigFile("")
	if err != nil {
		t.Fatalf("unexpected error in live mode: %v", err)
	}
	if cfgLiveOK.MaxDailyDrawdown != -0.03 {
		t.Errorf("expected -0.03 preserved in live mode, got %f", cfgLiveOK.MaxDailyDrawdown)
	}

	t.Setenv("MAX_DAILY_DRAWDOWN_PCT", "-1.0")
	cfgLiveClamped, err := LoadConfigFile("")
	if err != nil {
		t.Fatalf("unexpected error in live mode clamping: %v", err)
	}
	if cfgLiveClamped.MaxDailyDrawdown != -0.10 {
		t.Errorf("expected -1.0 clamped to -0.10 in live mode, got %f", cfgLiveClamped.MaxDailyDrawdown)
	}
}

func TestParseTimeframeToDuration(t *testing.T) {
	if d, err := ParseTimeframeToDuration("2h"); err != nil || d != 2*time.Hour {
		t.Errorf("expected 2h, got %v (err=%v)", d, err)
	}
	if d, err := ParseTimeframeToDuration("4h"); err != nil || d != 4*time.Hour {
		t.Errorf("expected 4h, got %v (err=%v)", d, err)
	}
	if _, err := ParseTimeframeToDuration("99m"); err == nil {
		t.Errorf("expected error for invalid timeframe")
	}
}

func TestLoadUnifiedStrategyConfigFile(t *testing.T) {
	savedEnv := os.Environ()
	t.Cleanup(func() {
		os.Clearenv()
		for _, kv := range savedEnv {
			if k, v, ok := strings.Cut(kv, "="); ok {
				_ = os.Setenv(k, v)
			}
		}
	})
	strategyEnv := filepath.Join("..", "..", DefaultStrategyConfigPath)
	cfg, err := LoadConfigFile(strategyEnv)
	if err != nil {
		t.Fatalf("failed loading %s: %v", DefaultStrategyConfigPath, err)
	}
	if cfg.MaxSlots != 8 || cfg.MaxDailyDrawdown != -0.03 {
		t.Errorf("expected D1_DUO_PURE slots=8 & breaker=-0.03, got slots=%d dd=%f", cfg.MaxSlots, cfg.MaxDailyDrawdown)
	}
	if !cfg.Duo.SLV2.Enabled || !cfg.Duo.SLV3.Enabled || !cfg.Duo.SLV6.Enabled || !cfg.Duo.SLV7.Enabled {
		t.Errorf("expected SLV2, SLV3, SLV6, and SLV7 enabled in %s", DefaultStrategyConfigPath)
	}
	if cfg.Duo.SLV2.EntryOrderType != "LIMIT" || cfg.Duo.SLV3.EntryOrderType != "LIMIT" || cfg.Duo.SLV6.EntryOrderType != "MARKET" || cfg.Duo.SLV7.EntryOrderType != "LIMIT" || cfg.Duo.SLV7.LimitTTL != 4*time.Hour {
		t.Errorf("unexpected C5_I2_LIM4H order types in %s: slv2=%s slv3=%s slv6=%s slv7=%s ttl=%s",
			DefaultStrategyConfigPath, cfg.Duo.SLV2.EntryOrderType, cfg.Duo.SLV3.EntryOrderType, cfg.Duo.SLV6.EntryOrderType, cfg.Duo.SLV7.EntryOrderType, cfg.Duo.SLV7.LimitTTL)
	}
	if cfg.MaxPeakDrawdownPct != -0.25 || cfg.MaxDirectionalHeatPct != 0.03 || cfg.MaxTotalHeatPct != 0.04 ||
		cfg.MaxGrossNotionalEquityMult != 4.0 || cfg.MaxOrdersPerDay != 15 {
		t.Errorf("unexpected Stage 4 risk rules in %s: peak=%v dir=%v tot=%v gross=%v orders=%d",
			DefaultStrategyConfigPath, cfg.MaxPeakDrawdownPct, cfg.MaxDirectionalHeatPct, cfg.MaxTotalHeatPct,
			cfg.MaxGrossNotionalEquityMult, cfg.MaxOrdersPerDay)
	}
	if cfg.MaxDirectionalSlots != 6 || cfg.MaxEntriesPerCycle != 3 || cfg.MaxWeeklyDrawdown != -0.10 {
		t.Errorf("expected MaxDirectionalSlots=6, MaxEntriesPerCycle=3, and MaxWeeklyDrawdown=-0.10 in %s, got dir=%d cycle=%d weekly=%f",
			DefaultStrategyConfigPath, cfg.MaxDirectionalSlots, cfg.MaxEntriesPerCycle, cfg.MaxWeeklyDrawdown)
	}
}

func TestConfig_LegacyAliasesDDThrottleFractionAndLimitTTL(t *testing.T) {
	t.Setenv("DRY_RUN_MODE", "true")
	t.Setenv("ORPHAN_POSITION_POLICY", "CLOSE")
	t.Setenv("MAX_SLOTS", "")
	t.Setenv("MAX_CONCURRENT_SLOTS", "3")
	t.Setenv("MAX_MARGIN_AVAILABLE_FRACTION", "")
	t.Setenv("MAX_MARGIN_AVAIL_FRAC", "0.75")
	t.Setenv("SL_GAP_FILL_ENABLED", "")
	t.Setenv("FLAG_SL_GAP_FILL", "false")
	t.Setenv("DEDUCT_PENDING_MARGIN", "")
	t.Setenv("FLAG_DEDUCT_PENDING_MARGIN", "false")
	t.Setenv("DD_THROTTLE_THRESHOLD_PCT", "0.05")
	t.Setenv("SLV2_LIMIT_TTL", "2h")
	t.Setenv("SLV3_LIMIT_TTL", "6h")

	cfg, err := LoadConfigFile("")
	if err != nil {
		t.Fatalf("unexpected error loading legacy aliases: %v", err)
	}
	if cfg.OrphanPositionPolicy != "CLOSE_IMMEDIATELY" {
		t.Errorf("expected CLOSE normalized to CLOSE_IMMEDIATELY, got %s", cfg.OrphanPositionPolicy)
	}
	if cfg.MaxSlots != 3 || !cfg.MaxMarginAvailFrac.Equal(cfg.MaxMarginAvailFrac) {
		t.Errorf("expected MaxSlots=3 from MAX_CONCURRENT_SLOTS, got %d", cfg.MaxSlots)
	}
	if cfg.MaxMarginAvailFrac.InexactFloat64() != 0.75 || cfg.SLGapFillEnabled || cfg.DeductPendingMargin {
		t.Errorf("expected legacy margin/gap/pending aliases applied, got avail=%s gap=%v pending=%v",
			cfg.MaxMarginAvailFrac, cfg.SLGapFillEnabled, cfg.DeductPendingMargin)
	}
	if cfg.DDThrottleThresholdPct != 0.05 {
		t.Errorf("expected DDThrottleThresholdPct=0.05, got %f", cfg.DDThrottleThresholdPct)
	}
	if cfg.Duo.SLV2.LimitTTL != 2*time.Hour || cfg.Duo.SLV3.LimitTTL != 6*time.Hour {
		t.Errorf("expected SLV2=2h SLV3=6h LimitTTL, got %v / %v", cfg.Duo.SLV2.LimitTTL, cfg.Duo.SLV3.LimitTTL)
	}

	t.Setenv("ORPHAN_POSITION_POLICY", "ADOPT")
	cfgAdopt, err := LoadConfigFile("")
	if err != nil || cfgAdopt.OrphanPositionPolicy != "PROTECT_ONLY" {
		t.Errorf("expected ADOPT normalized to PROTECT_ONLY, got %v err=%v", cfgAdopt, err)
	}

	t.Setenv("DD_THROTTLE_THRESHOLD_PCT", "5.0")
	if _, err := LoadConfigFile(""); err == nil {
		t.Errorf("expected percentage-scale DD_THROTTLE_THRESHOLD_PCT=5.0 (>=0.90) to be rejected")
	}
	_ = os.Unsetenv("DD_THROTTLE_THRESHOLD_PCT")
}

func TestPortfolioProtectionConfig(t *testing.T) {
	t.Setenv("DRY_RUN_MODE", "true")
	cfgDef, err := LoadConfigFile("")
	if err != nil {
		t.Fatalf("unexpected default load error: %v", err)
	}
	if cfgDef.MaxDirectionalSlots != 0 || cfgDef.MaxWeeklyDrawdown != 0 {
		t.Fatalf("expected Gate 0 defaults (MaxDir=0, MaxWeeklyDD=0), got dir=%d weekly=%f",
			cfgDef.MaxDirectionalSlots, cfgDef.MaxWeeklyDrawdown)
	}

	t.Setenv("MAX_DIRECTIONAL_SLOTS", "4")
	t.Setenv("MAX_WEEKLY_DRAWDOWN_PCT", "-0.06")
	cfgOn, err := LoadConfigFile("")
	if err != nil {
		t.Fatalf("unexpected override load error: %v", err)
	}
	if cfgOn.MaxDirectionalSlots != 4 || cfgOn.MaxWeeklyDrawdown != -0.06 {
		t.Fatalf("unexpected overrides: dir=%d weekly=%f",
			cfgOn.MaxDirectionalSlots, cfgOn.MaxWeeklyDrawdown)
	}

	t.Setenv("MAX_WEEKLY_DRAWDOWN_PCT", "0.05")
	if _, err := LoadConfigFile(""); err == nil {
		t.Fatalf("expected positive MAX_WEEKLY_DRAWDOWN_PCT to be rejected")
	}
	_ = os.Unsetenv("MAX_WEEKLY_DRAWDOWN_PCT")

	t.Setenv("MAX_DIRECTIONAL_SLOTS", "99")
	if _, err := LoadConfigFile(""); err == nil {
		t.Fatalf("expected MAX_DIRECTIONAL_SLOTS > MAX_SLOTS to be rejected")
	}
	_ = os.Unsetenv("MAX_DIRECTIONAL_SLOTS")

	t.Setenv("MAX_ENTRIES_PER_CYCLE", "-1")
	if _, err := LoadConfigFile(""); err == nil {
		t.Fatalf("expected negative MAX_ENTRIES_PER_CYCLE to be rejected")
	}
}

func TestConfig_RejectsUnknownEnvKeysAndValidatesRepoPresets(t *testing.T) {
	savedEnv := os.Environ()
	t.Cleanup(func() {
		os.Clearenv()
		for _, kv := range savedEnv {
			if k, v, ok := strings.Cut(kv, "="); ok {
				_ = os.Setenv(k, v)
			}
		}
	})

	for _, preset := range []string{DefaultStrategyConfigPath, ".env.example"} {
		os.Clearenv()
		p := filepath.Join("..", "..", preset)
		if _, err := LoadConfigFile(p); err != nil {
			t.Fatalf("expected %s to pass unknown-key validation cleanly, got: %v", preset, err)
		}
	}

	tmpDir := t.TempDir()
	badEnv := filepath.Join(tmpDir, "bad.env")
	content := strings.Join([]string{
		"DRY_RUN_MODE=true",
		"RISK_PER_TRADE_TYPO=0.01",
		"OVERFLOW_RISK_SCALE=0.5",
	}, "\n") + "\n"
	if err := os.WriteFile(badEnv, []byte(content), 0600); err != nil {
		t.Fatal(err)
	}
	os.Clearenv()
	_, err := LoadConfigFile(badEnv)
	if err == nil {
		t.Fatalf("expected LoadConfigFile to fail on unknown env keys")
	}
	if !strings.Contains(err.Error(), "OVERFLOW_RISK_SCALE") || !strings.Contains(err.Error(), "RISK_PER_TRADE_TYPO") {
		t.Fatalf("expected error to name both unknown keys, got: %v", err)
	}
}

func TestSLV6CompanionConfigDefaultsOverridesAndValidation(t *testing.T) {
	savedEnv := os.Environ()
	t.Cleanup(func() {
		os.Clearenv()
		for _, kv := range savedEnv {
			if k, v, ok := strings.Cut(kv, "="); ok {
				_ = os.Setenv(k, v)
			}
		}
	})

	os.Clearenv()
	_ = os.Setenv("DRY_RUN_MODE", "true")
	cfgDef, err := LoadConfigFile("")
	if err != nil {
		t.Fatalf("LoadConfigFile defaults failed: %v", err)
	}
	s6 := cfgDef.Duo.SLV6
	if s6.Enabled || s6.TopN != 40 || s6.MinVolume24hUSDT != 25_000_000 || s6.MaxMinNotionalUSDT != 10.0 ||
		s6.MinER20 != 0.25 || s6.EMAFast != 20 || s6.EMASlow != 50 || s6.EMATrend != 200 ||
		s6.HighLookback != 20 || s6.ExitLookback != 10 || s6.SLATRMultiplier != 2.0 ||
		s6.MinSLDistancePct.String() != "0.025" || s6.MaxSLDistancePct != 0.10 ||
		s6.TrailingEnabled || s6.ChandelierTrailing || s6.TrailingDistanceATR != 3.0 ||
		s6.MaxHoldingDuration != 504*time.Hour || s6.CooldownMinutes != 1440 ||
		s6.EntryOrderType != "MARKET" || s6.RiskScale != 0.50 || s6.MaxOwnSlots != 2 || s6.ReserveCoreSlots != 1 {
		t.Fatalf("unexpected SLV6 defaults: %+v", s6)
	}

	t.Setenv("SLV6_ENABLED", "true")
	t.Setenv("SLV6_TOP_N", "35")
	t.Setenv("SLV6_EXIT_LOOKBACK", "12")
	t.Setenv("SLV6_MAX_MIN_NOTIONAL_USDT", "15")
	t.Setenv("SLV6_RESERVE_CORE_SLOTS", "2")
	cfgOn, err := LoadConfigFile("")
	if err != nil {
		t.Fatalf("LoadConfigFile SLV6 overrides failed: %v", err)
	}
	if !cfgOn.Duo.SLV6.Enabled || cfgOn.Duo.SLV6.TopN != 35 || cfgOn.Duo.SLV6.ExitLookback != 12 ||
		cfgOn.Duo.SLV6.MaxMinNotionalUSDT != 15.0 || cfgOn.Duo.SLV6.ReserveCoreSlots != 2 || !cfgOn.Duo.IsEnabled() {
		t.Fatalf("unexpected SLV6 overrides: %+v", cfgOn.Duo.SLV6)
	}

	for k, bad := range map[string]string{
		"SLV6_EXIT_LOOKBACK":         "-1",
		"SLV6_MAX_MIN_NOTIONAL_USDT": "-5",
		"SLV6_RESERVE_CORE_SLOTS":    "-1",
	} {
		t.Setenv(k, bad)
		if _, err := LoadConfigFile(""); err == nil {
			t.Fatalf("expected %s=%s to be rejected", k, bad)
		}
		_ = os.Unsetenv(k)
	}

	if d, err := ParseTimeframeToDuration("8h"); err != nil || d != 8*time.Hour {
		t.Fatalf("expected 8h timeframe to parse as 8h, got d=%v err=%v", d, err)
	}

	s7 := cfgDef.Duo.SLV7
	if s7.Enabled || s7.TopN != 80 || s7.MinVolume24hUSDT != 25_000_000 || s7.MaxMinNotionalUSDT != 10.0 ||
		s7.MinER20 != 0.25 || s7.EMAFast != 20 || s7.EMASlow != 50 || s7.HighLookback != 20 || s7.ExitLookback != 10 ||
		s7.SLATRMultiplier != 2.0 || s7.MinSLDistancePct.String() != "0.025" || s7.MaxSLDistancePct != 0.10 ||
		s7.TrailingEnabled || s7.ChandelierTrailing || s7.TrailingDistanceATR != 3.0 ||
		s7.MaxHoldingDuration != 504*time.Hour || s7.CooldownMinutes != 1440 ||
		s7.EntryOrderType != "MARKET" || s7.MinShortFundingRate != -0.0005 ||
		s7.RiskScale != 0.50 || s7.MaxOwnSlots != 2 || s7.ReserveCoreSlots != 2 {
		t.Fatalf("unexpected SLV7 defaults: %+v", s7)
	}
}

func TestDockerDeploySyncEnv_PreservesRiskAndHostOverrides(t *testing.T) {
	savedEnv := os.Environ()
	t.Cleanup(func() {
		os.Clearenv()
		for _, kv := range savedEnv {
			if k, v, ok := strings.Cut(kv, "="); ok {
				_ = os.Setenv(k, v)
			}
		}
	})

	tmpDir := t.TempDir()
	exampleSrc, err := os.ReadFile(filepath.Join("..", "..", ".env.example"))
	if err != nil {
		t.Fatalf("ReadFile(.env.example): %v", err)
	}
	if err := os.WriteFile(filepath.Join(tmpDir, ".env.example"), exampleSrc, 0644); err != nil {
		t.Fatalf("WriteFile(.env.example): %v", err)
	}
	scriptAbs, err := filepath.Abs(filepath.Join("..", "..", "docker-deploy.sh"))
	if err != nil {
		t.Fatalf("Abs(docker-deploy.sh): %v", err)
	}

	existingEnv := strings.Join([]string{
		"DRY_RUN_MODE=false",
		"BINANCE_ENV=mainnet",
		"BINANCE_API_KEY=super_secret_test_key",
		"BINANCE_SECRET_KEY=super_secret_val",
		"DASHBOARD_PIN=test_pin_1234",
		"ACCOUNT_LEVERAGE=2.0",
		"RISK_PER_TRADE_PCT=0.005",
		"MAX_SLOT_MARGIN_FRACTION=0.15",
		"MAX_MARGIN_AVAILABLE_FRACTION=0.50",
		"STOPLOSS_GUARD_TRADE_LIMIT=3",
		"ORPHAN_POSITION_POLICY=CLOSE_IMMEDIATELY",
		"TRUST_PROXY_HEADERS=false",
		"MAX_DAILY_DRAWDOWN_PCT=-0.02",
		"MAX_PEAK_DRAWDOWN_PCT=-0.22",
		"DD_THROTTLE_THRESHOLD_PCT=0.10",
		"DD_THROTTLE_RISK_MULT=0.75",
		"WEB_BIND_HOST=127.0.0.1",
		"SLV2_ENABLED=true",
		"SLV3_ENABLED=true",
		"db_password=my_secret_pw",
		"TRML_WEBHOOK_URL=https://hooks.example/secret123",
		// Omit SLV6_ENABLED deliberately to verify migration defaults new sleeve to false.
	}, "\n") + "\n"
	envPath := filepath.Join(tmpDir, ".env")
	if err := os.WriteFile(envPath, []byte(existingEnv), 0600); err != nil {
		t.Fatalf("WriteFile(.env): %v", err)
	}

	cmd := exec.Command("bash", scriptAbs, "--no-pull", "--sync-env", "--prep-only")
	cmd.Dir = tmpDir
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("docker-deploy.sh --sync-env failed: %v\noutput:\n%s", err, string(out))
	}
	outStr := string(out)
	for _, secret := range []string{"super_secret_test_key", "super_secret_val", "test_pin_1234", "my_secret_pw", "https://hooks.example/secret123"} {
		if strings.Contains(outStr, secret) {
			t.Fatalf("expected secret %q redacted in sync output, got:\n%s", secret, outStr)
		}
	}

	envInfo, err := os.Stat(envPath)
	if err != nil || envInfo.Mode().Perm() != 0600 {
		t.Fatalf("expected synced .env mode 0600, got %v err=%v", envInfo.Mode().Perm(), err)
	}

	os.Clearenv()
	cfg, err := LoadConfigFile(envPath)
	if err != nil {
		t.Fatalf("synced .env failed LoadConfigFile validation: %v", err)
	}
	if cfg.DryRun {
		t.Fatalf("expected DRY_RUN_MODE=false preserved")
	}
	if cfg.Leverage != 2.0 || cfg.MaxSlotMarginFrac.String() != "0.15" || cfg.MaxMarginAvailFrac.String() != "0.5" ||
		cfg.Duo.StoplossGuard.TradeLimit != 3 || cfg.OrphanPositionPolicy != "CLOSE_IMMEDIATELY" || cfg.TrustProxyHeaders {
		t.Fatalf("expected operational/risk overrides preserved verbatim, got lev=%v slotMargin=%s availFrac=%s slGuard=%d orphan=%s trustProxy=%v",
			cfg.Leverage, cfg.MaxSlotMarginFrac.String(), cfg.MaxMarginAvailFrac.String(), cfg.Duo.StoplossGuard.TradeLimit, cfg.OrphanPositionPolicy, cfg.TrustProxyHeaders)
	}
	if cfg.RiskPerTradePct.String() != "0.005" {
		t.Fatalf("expected RISK_PER_TRADE_PCT=0.005 preserved, got %s", cfg.RiskPerTradePct.String())
	}
	if cfg.MaxDailyDrawdown != -0.02 || cfg.MaxPeakDrawdownPct != -0.22 {
		t.Fatalf("expected drawdown limits (-0.02/-0.22) preserved, got daily=%v peak=%v", cfg.MaxDailyDrawdown, cfg.MaxPeakDrawdownPct)
	}
	if cfg.DDThrottleThresholdPct != 0.10 || cfg.DDThrottleRiskMult != 0.75 {
		t.Fatalf("expected DD throttle (0.10/0.75) preserved, got %v/%v", cfg.DDThrottleThresholdPct, cfg.DDThrottleRiskMult)
	}
	syncedRaw, err := os.ReadFile(envPath)
	if err != nil {
		t.Fatalf("ReadFile(synced .env): %v", err)
	}
	for _, wantLine := range []string{"WEB_BIND_HOST=127.0.0.1", "TRUST_PROXY_HEADERS=false"} {
		if !strings.Contains(string(syncedRaw), wantLine) {
			t.Fatalf("expected %s preserved in synced .env", wantLine)
		}
	}
	if cfg.Duo.SLV6.Enabled {
		t.Fatalf("expected newly introduced SLV6_ENABLED to default false when migrating existing .env without SLV6_ENABLED")
	}
}

func TestDockerDeploySyncEnv_PreservesAllValidOverridesAndMigratesAliases(t *testing.T) {
	savedEnv := os.Environ()
	t.Cleanup(func() {
		os.Clearenv()
		for _, kv := range savedEnv {
			if k, v, ok := strings.Cut(kv, "="); ok {
				_ = os.Setenv(k, v)
			}
		}
	})

	tmpDir := t.TempDir()
	exampleSrc, err := os.ReadFile(filepath.Join("..", "..", ".env.example"))
	if err != nil {
		t.Fatalf("ReadFile(.env.example): %v", err)
	}
	if err := os.WriteFile(filepath.Join(tmpDir, ".env.example"), exampleSrc, 0600); err != nil {
		t.Fatalf("WriteFile(.env.example): %v", err)
	}
	scriptAbs, err := filepath.Abs(filepath.Join("..", "..", "docker-deploy.sh"))
	if err != nil {
		t.Fatalf("Abs(docker-deploy.sh): %v", err)
	}

	envPath := filepath.Join(tmpDir, ".env")
	raw := strings.Join([]string{
		"DRY_RUN_MODE=true",
		"SLV2_ENABLED=true",
		"SLV3_ENABLED=true",
		"SLV2_RISK_SCALE=0.5",
		"SLV3_RISK_SCALE=0.6",
		"MAX_MARGIN_AVAIL_FRAC=0.50",
		"MAX_CONCURRENT_SLOTS=4",
		"MAX_DIRECTIONAL_SLOTS=3",
		"FLAG_SL_GAP_FILL=false",
		"FLAG_DEDUCT_PENDING_MARGIN=false",
		"RESET_PEAK_EQUITY_ON_BOOT=true",
	}, "\n") + "\n"
	if err := os.WriteFile(envPath, []byte(raw), 0600); err != nil {
		t.Fatalf("WriteFile(.env): %v", err)
	}

	bashPath, err := exec.LookPath("bash")
	if err != nil {
		t.Fatalf("LookPath(bash): %v", err)
	}

	os.Clearenv()
	before, err := LoadConfigFile(envPath)
	if err != nil {
		t.Fatalf("before LoadConfigFile: %v", err)
	}

	rawWithForeign := raw + "db_password=CANARY_1\nTRML_WEBHOOK_URL=CANARY_2\n"
	if err := os.WriteFile(envPath, []byte(rawWithForeign), 0600); err != nil {
		t.Fatalf("WriteFile(.env with foreign keys): %v", err)
	}

	cmd := exec.Command(bashPath, scriptAbs, "--no-pull", "--sync-env", "--prep-only")
	cmd.Dir = tmpDir
	cmd.Env = []string{"PATH=/usr/local/bin:/usr/bin:/bin:/usr/sbin:/sbin"}
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("sync failed: %v\n%s", err, out)
	}
	outStr := string(out)
	for _, secret := range []string{"CANARY_1", "CANARY_2"} {
		if strings.Contains(outStr, secret) {
			t.Fatalf("expected foreign secret %q redacted, got:\n%s", secret, outStr)
		}
	}

	info, err := os.Stat(envPath)
	if err != nil || info.Mode().Perm() != 0600 {
		t.Fatalf("expected mode 0600, got %v err=%v", info.Mode().Perm(), err)
	}

	os.Clearenv()
	after, err := LoadConfigFile(envPath)
	if err != nil {
		t.Fatalf("after LoadConfigFile: %v", err)
	}

	if after.Duo.SLV2.RiskScale != before.Duo.SLV2.RiskScale ||
		after.Duo.SLV3.RiskScale != before.Duo.SLV3.RiskScale ||
		after.MaxSlots != before.MaxSlots ||
		after.MaxDirectionalSlots != before.MaxDirectionalSlots ||
		!after.MaxMarginAvailFrac.Equal(before.MaxMarginAvailFrac) ||
		after.SLGapFillEnabled != before.SLGapFillEnabled ||
		after.DeductPendingMargin != before.DeductPendingMargin {
		t.Fatalf("risk/slot/flag mismatch after sync: before=%+v after=%+v", before, after)
	}
	if after.ResetPeakEquityOnBoot {
		t.Fatalf("expected one-shot RESET_PEAK_EQUITY_ON_BOOT reset to false after sync")
	}

	syncedBytes, err := os.ReadFile(envPath)
	if err != nil {
		t.Fatalf("ReadFile(synced .env): %v", err)
	}
	synced := string(syncedBytes)
	for _, forbidden := range []string{"MAX_CONCURRENT_SLOTS=", "MAX_MARGIN_AVAIL_FRAC=", "FLAG_SL_GAP_FILL=", "FLAG_DEDUCT_PENDING_MARGIN=", "db_password=", "TRML_WEBHOOK_URL=", "RESET_PEAK_EQUITY_ON_BOOT=true"} {
		if strings.Contains(synced, forbidden) {
			t.Fatalf("unexpected key %q remained in synced .env", forbidden)
		}
	}
}

func TestDockerDeploySyncEnv_SchemaMatchesConfigGo(t *testing.T) {
	tmpDir := t.TempDir()
	exampleSrc, err := os.ReadFile(filepath.Join("..", "..", ".env.example"))
	if err != nil {
		t.Fatalf("ReadFile(.env.example): %v", err)
	}
	if err := os.WriteFile(filepath.Join(tmpDir, ".env.example"), exampleSrc, 0600); err != nil {
		t.Fatalf("WriteFile(.env.example): %v", err)
	}
	scriptAbs, err := filepath.Abs(filepath.Join("..", "..", "docker-deploy.sh"))
	if err != nil {
		t.Fatalf("Abs(docker-deploy.sh): %v", err)
	}

	legacyOrOneShot := map[string]bool{
		"MAX_CONCURRENT_SLOTS":       true,
		"MAX_MARGIN_AVAIL_FRAC":      true,
		"FLAG_SL_GAP_FILL":           true,
		"FLAG_DEDUCT_PENDING_MARGIN": true,
		"RESET_PEAK_EQUITY_ON_BOOT":  true,
	}

	expected := make(map[string]string)
	var lines []string
	i := 0
	for k := range knownDirectEnvKeys {
		if legacyOrOneShot[k] {
			continue
		}
		i++
		val := strings.Join([]string{"VAL", strings.ToLower(k)}, "_")
		expected[k] = val
		lines = append(lines, k+"="+val)
	}
	for _, p := range []string{"SLV2_", "SLV3_", "SLV6_", "SLV7_"} {
		for sfx := range knownSleeveEnvSuffixes {
			k := p + sfx
			val := "SVAL_" + k
			expected[k] = val
			lines = append(lines, k+"="+val)
		}
	}

	envPath := filepath.Join(tmpDir, ".env")
	if err := os.WriteFile(envPath, []byte(strings.Join(lines, "\n")+"\n"), 0600); err != nil {
		t.Fatalf("WriteFile(.env): %v", err)
	}

	cmd := exec.Command("bash", scriptAbs, "--no-pull", "--sync-env", "--prep-only")
	cmd.Dir = tmpDir
	cmd.Env = []string{"PATH=/usr/local/bin:/usr/bin:/bin:/usr/sbin:/sbin"}
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("sync failed: %v\n%s", err, out)
	}

	syncedBytes, err := os.ReadFile(envPath)
	if err != nil {
		t.Fatalf("ReadFile(synced .env): %v", err)
	}
	got := make(map[string]string)
	for _, line := range strings.Split(string(syncedBytes), "\n") {
		line = strings.TrimSpace(line)
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		if k, v, ok := strings.Cut(line, "="); ok {
			got[strings.TrimSpace(k)] = v
		}
	}
	for k, want := range expected {
		if got[k] != want {
			t.Fatalf("schema parity mismatch for key %s: want %q, got %q", k, want, got[k])
		}
	}
}

func TestLoadConfig_TrustProxyHeadersDefaultsFalse(t *testing.T) {
	t.Setenv("BINANCE_ENV", "testnet")
	t.Setenv("DRY_RUN_MODE", "true")
	_ = os.Unsetenv("TRUST_PROXY_HEADERS")

	cfg, err := LoadConfigFile("")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if cfg.TrustProxyHeaders {
		t.Fatalf("expected TRUST_PROXY_HEADERS default false, got true")
	}
}

func TestLoadConfig_RejectsContainerProcessEnvTypoWithoutDotEnvFile(t *testing.T) {
	dir := t.TempDir()
	wd, err := os.Getwd()
	if err != nil {
		t.Fatal(err)
	}
	if err := os.Chdir(dir); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.Chdir(wd) })

	// Generic OS / proxy env vars must never trigger false rejections.
	t.Setenv("HTTP_PROXY", "http://127.0.0.1:8888")
	t.Setenv("DRY_RUN_MODE", "true")
	t.Setenv("MAX_WEEKLY_DRAWDOWN_PCTT", "-0.10")
	if _, err := LoadConfig(); err == nil || !strings.Contains(err.Error(), "MAX_WEEKLY_DRAWDOWN_PCTT") {
		t.Fatalf("expected typo MAX_WEEKLY_DRAWDOWN_PCTT rejected without .env file, got err=%v", err)
	}
	_ = os.Unsetenv("MAX_WEEKLY_DRAWDOWN_PCTT")

	t.Setenv("OVERFLOW_RISK_PCT", "0.01")
	if _, err := LoadConfig(); err == nil || !strings.Contains(err.Error(), "OVERFLOW_RISK_PCT") {
		t.Fatalf("expected unknown OVERFLOW_RISK_PCT rejected without .env file, got err=%v", err)
	}
}

func TestConfig_ImmutableHardCeilingsRejectLooseningAndAllowTightening(t *testing.T) {
	savedEnv := os.Environ()
	t.Cleanup(func() {
		os.Clearenv()
		for _, kv := range savedEnv {
			if k, v, ok := strings.Cut(kv, "="); ok {
				_ = os.Setenv(k, v)
			}
		}
	})

	rejectCases := []struct {
		key string
		val string
	}{
		{"MAX_PEAK_DRAWDOWN_PCT", "0"},
		{"MAX_PEAK_DRAWDOWN_PCT", "-0.30"},
		{"MAX_DIRECTIONAL_HEAT_PCT", "0.035"},
		{"MAX_DIRECTIONAL_HEAT_PCT", "0"},
		{"MAX_TOTAL_HEAT_PCT", "0.05"},
		{"MAX_GROSS_NOTIONAL_EQUITY_MULT", "5.0"},
		{"MAX_SINGLE_ORDER_NOTIONAL_MULT", "2.0"},
		{"MAX_ORDERS_PER_DAY", "16"},
		{"MAX_ORDERS_PER_DAY", "0"},
	}
	for _, tc := range rejectCases {
		os.Clearenv()
		_ = os.Setenv("DRY_RUN_MODE", "true")
		_ = os.Setenv(tc.key, tc.val)
		if _, err := LoadConfigFile(""); err == nil {
			t.Errorf("expected %s=%s to be rejected by immutable ceiling", tc.key, tc.val)
		}
	}

	// Tighter values MUST be accepted.
	os.Clearenv()
	_ = os.Setenv("DRY_RUN_MODE", "true")
	_ = os.Setenv("MAX_PEAK_DRAWDOWN_PCT", "-0.15")
	_ = os.Setenv("MAX_DIRECTIONAL_HEAT_PCT", "0.02")
	_ = os.Setenv("MAX_TOTAL_HEAT_PCT", "0.03")
	_ = os.Setenv("MAX_GROSS_NOTIONAL_EQUITY_MULT", "2.5")
	_ = os.Setenv("MAX_SINGLE_ORDER_NOTIONAL_MULT", "1.0")
	_ = os.Setenv("MAX_ORDERS_PER_DAY", "10")
	cfg, err := LoadConfigFile("")
	if err != nil {
		t.Fatalf("expected tightened limits accepted, got err=%v", err)
	}
	if cfg.MaxPeakDrawdownPct != -0.15 || cfg.MaxDirectionalHeatPct != 0.02 || cfg.MaxTotalHeatPct != 0.03 ||
		cfg.MaxGrossNotionalEquityMult != 2.5 || cfg.MaxSingleOrderNotionalMult != 1.0 || cfg.MaxOrdersPerDay != 10 {
		t.Fatalf("unexpected tightened config values: %+v", cfg)
	}
}

func TestConfig_ServerAndBacktestShareIdenticalSHA256Fingerprint(t *testing.T) {
	savedEnv := os.Environ()
	t.Cleanup(func() {
		os.Clearenv()
		for _, kv := range savedEnv {
			if k, v, ok := strings.Cut(kv, "="); ok {
				_ = os.Setenv(k, v)
			}
		}
	})

	strategyPath := filepath.Join("..", "..", DefaultStrategyConfigPath)
	tmpDir := t.TempDir()
	secretsPath := filepath.Join(tmpDir, ".env")
	secrets := strings.Join([]string{
		"BINANCE_ENV=testnet",
		"BINANCE_API_KEY=CANARY_SECRET_API_KEY_123",
		"BINANCE_SECRET_KEY=CANARY_SECRET_HMAC_456",
		"DRY_RUN_MODE=true",
		"SQLITE_DB_PATH=/tmp/custom_server.db",
		"HTTP_PORT=9090",
		"DASHBOARD_PIN=CANARY_PIN_789",
		"ALERT_WEBHOOK_URL=https://hooks.example/CANARY_HOOK",
	}, "\n") + "\n"
	if err := os.WriteFile(secretsPath, []byte(secrets), 0600); err != nil {
		t.Fatal(err)
	}

	os.Clearenv()
	btCfg, err := LoadConfigFile(strategyPath)
	if err != nil {
		t.Fatalf("LoadConfigFile(strategy.env): %v", err)
	}
	btHash, btJSON := btCfg.StrategyConfigFingerprint()

	os.Clearenv()
	srvCfg, err := LoadLayeredConfig(strategyPath, secretsPath)
	if err != nil {
		t.Fatalf("LoadLayeredConfig(strategy.env, .env): %v", err)
	}
	srvHash, srvJSON := srvCfg.StrategyConfigFingerprint()

	if len(btHash) != 64 || btHash != srvHash {
		t.Fatalf("expected identical 64-char SHA-256 fingerprint between backtest and server:\nbt =%s\nsrv=%s\nbtJSON =%s\nsrvJSON=%s", btHash, srvHash, btJSON, srvJSON)
	}
	for _, canary := range []string{"CANARY_SECRET", "CANARY_PIN", "CANARY_HOOK", "/tmp/custom_server.db", "9090"} {
		if strings.Contains(srvJSON, canary) {
			t.Fatalf("secret/deployment canary %q leaked into StrategyConfigFingerprint JSON", canary)
		}
	}

	// Mutating any risk/strategy parameter MUST alter the fingerprint.
	srvCfg.MaxOrdersPerDay = 12
	mutHash, _ := srvCfg.StrategyConfigFingerprint()
	if mutHash == btHash {
		t.Fatalf("expected mutating MaxOrdersPerDay to change StrategyConfigFingerprint")
	}
}

func TestConfig_RejectsStage4AndDrawdownTyposInProcessEnv(t *testing.T) {
	for _, badKey := range []string{"MAX_TOTAL_HEAT_PT", "MAX_ORDERS_DAY", "MAX_WEEKLY_DRWDOWN_PCT", "STRATEGY_CONFIG_PTH"} {
		t.Run(badKey, func(t *testing.T) {
			t.Setenv(badKey, "0.02")
			if err := validateProcessEnvKeys(); err == nil {
				t.Fatalf("expected validateProcessEnvKeys to reject typo %s", badKey)
			}
		})
	}
}

func TestConfig_Batch3PrecedenceNoBleedAndDockerQuotes(t *testing.T) {
	savedEnv := os.Environ()
	t.Cleanup(func() {
		os.Clearenv()
		for _, kv := range savedEnv {
			if k, v, ok := strings.Cut(kv, "="); ok {
				_ = os.Setenv(k, v)
			}
		}
	})

	tmpDir := t.TempDir()
	fileA := filepath.Join(tmpDir, "a.env")
	if err := os.WriteFile(fileA, []byte(strings.Join([]string{
		`DRY_RUN_MODE="true"`,
		`RISK_PER_TRADE_PCT='0.02'`,
		`MAX_SLOTS=9`,
		`WEB_BIND_HOST="0.0.0.0"`,
		`BINANCE_API_KEY="quoted_key_#123"`,
	}, "\n")+"\n"), 0600); err != nil {
		t.Fatal(err)
	}

	// Process env MUST win over fileA, and fileA MUST NOT bleed into os.Environ().
	os.Clearenv()
	_ = os.Setenv("RISK_PER_TRADE_PCT", "0.005")
	_ = os.Setenv("MAX_SLOTS", "4")
	cfgA, err := LoadConfigFile(fileA)
	if err != nil {
		t.Fatalf("LoadConfigFile(fileA): %v", err)
	}
	if cfgA.RiskPerTradePct.String() != "0.005" || cfgA.MaxSlots != 4 {
		t.Fatalf("expected process env precedence risk=0.005 slots=4, got risk=%s slots=%d", cfgA.RiskPerTradePct, cfgA.MaxSlots)
	}
	if !cfgA.DryRun || cfgA.WebBindHost != "0.0.0.0" || cfgA.APIKey != "quoted_key_#123" {
		t.Fatalf("unexpected Docker-quote parsing: dry=%v bind=%q apiKey=%q", cfgA.DryRun, cfgA.WebBindHost, cfgA.APIKey)
	}
	if got := os.Getenv("WEB_BIND_HOST"); got != "" {
		t.Fatalf("expected zero os.Setenv bleed from LoadConfigFile, got WEB_BIND_HOST=%q", got)
	}

	// Process env Docker-quoted values parse cleanly too.
	os.Clearenv()
	_ = os.Setenv("DRY_RUN_MODE", `"true"`)
	_ = os.Setenv("RISK_PER_TRADE_PCT", `'0.0075'`)
	_ = os.Setenv("WEB_BIND_HOST", `"127.0.0.1"`)
	_ = os.Setenv("BINANCE_API_KEY", `"env_key_#999"`)
	cfgProc, err := LoadConfigFile("")
	if err != nil {
		t.Fatalf("LoadConfigFile with quoted process env: %v", err)
	}
	if !cfgProc.DryRun || cfgProc.RiskPerTradePct.String() != "0.0075" || cfgProc.WebBindHost != "127.0.0.1" || cfgProc.APIKey != "env_key_#999" {
		t.Fatalf("unexpected quoted process env parse: dry=%v risk=%s bind=%q key=%q", cfgProc.DryRun, cfgProc.RiskPerTradePct, cfgProc.WebBindHost, cfgProc.APIKey)
	}
}

func TestBatch4_QuotedHashWithTrailingCommentAndEmptySecretOverride(t *testing.T) {
	savedEnv := os.Environ()
	t.Cleanup(func() {
		os.Clearenv()
		for _, kv := range savedEnv {
			if k, v, ok := strings.Cut(kv, "="); ok {
				_ = os.Setenv(k, v)
			}
		}
	})

	tmp := t.TempDir()
	envPath := filepath.Join(tmp, "b4.env")
	if err := os.WriteFile(envPath, []byte(strings.Join([]string{
		`DRY_RUN_MODE="true"`,
		`BINANCE_SECRET_KEY="abc#def" # prod key comment`,
		`ALERT_WEBHOOK_URL='https://hook/a#b' # alert comment`,
		`DASHBOARD_PIN="pin#1" # rotated`,
	}, "\n")+"\n"), 0600); err != nil {
		t.Fatal(err)
	}

	os.Clearenv()
	cfg, err := LoadConfigFile(envPath)
	if err != nil {
		t.Fatalf("LoadConfigFile: %v", err)
	}
	if cfg.SecretKey != "abc#def" || cfg.AlertWebhookURL != "https://hook/a#b" || cfg.DashboardPIN != "pin#1" {
		t.Fatalf("expected quoted '#' preserved with trailing comment, got secret=%q hook=%q pin=%q",
			cfg.SecretKey, cfg.AlertWebhookURL, cfg.DashboardPIN)
	}

	// Explicitly empty process env for clearable secret MUST override file value instead of falling through.
	_ = os.Setenv("DASHBOARD_PIN", "")
	cfgCleared, err := LoadConfigFile(envPath)
	if err != nil {
		t.Fatalf("LoadConfigFile with cleared DASHBOARD_PIN: %v", err)
	}
	if cfgCleared.DashboardPIN != "" {
		t.Fatalf("expected empty process env DASHBOARD_PIN to clear file value, got %q", cfgCleared.DashboardPIN)
	}
}
