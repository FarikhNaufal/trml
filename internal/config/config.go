package config

import (
	"bufio"
	"fmt"
	"log/slog"
	"math"
	"os"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/shopspring/decimal"
	"trml/internal/broker/protection"
)

type Environment string

const (
	EnvTestnet Environment = "testnet"
	EnvMainnet Environment = "mainnet"
)

// DefaultStrategyConfigPath is the single git-tracked strategy and risk config shared by bot and backtest.
const DefaultStrategyConfigPath = "config/strategy.env"

// DuoSleeveConfig configures a single directional sleeve inside D1_DUO_PURE.
type DuoSleeveConfig struct {
	Enabled             bool
	TopN                int
	MinVolume24hUSDT    float64
	MinER20             float64
	EMAFast             int
	EMASlow             int
	EMATrend            int
	BlockBTC4hBear      bool
	SLATRMultiplier     float64
	MinSLDistancePct    decimal.Decimal
	MaxSLDistancePct    float64
	TrailingEnabled     bool
	ChandelierTrailing  bool
	TrailingActivateATR float64
	TrailingDistanceATR float64
	MaxHoldingDuration  time.Duration
	LimitTTL            time.Duration
	CooldownMinutes     int
	ReentryExtremeBars  int
	EntryOrderType      string
	MaxLongFundingRate  float64
	MinShortFundingRate float64
	HighLookback        int
	ExitLookback        int
	MaxMinNotionalUSDT  float64
	ReserveCoreSlots    int
	MinRVOL20           float64
	RiskScale           float64
	MaxOwnSlots         int
}

// StoplossGuardConfig mirrors Freqtrade's StoplossGuard protection (paused when TradeLimit <= 0).
type StoplossGuardConfig struct {
	TradeLimit   int
	Lookback     time.Duration
	StopDuration time.Duration
}

// DuoStrategyConfig holds all parameters for the D1_DUO_PURE trend + carry sleeve portfolio.
type DuoStrategyConfig struct {
	SLV2              DuoSleeveConfig
	SLV3              DuoSleeveConfig
	SLV6              DuoSleeveConfig
	SLV7              DuoSleeveConfig
	MinListingAgeDays int
	StoplossGuard     StoplossGuardConfig
}

// IsEnabled reports whether at least one Duo sleeve is enabled.
func (d DuoStrategyConfig) IsEnabled() bool {
	return d.SLV2.Enabled || d.SLV3.Enabled || d.SLV6.Enabled || d.SLV7.Enabled
}

// Config holds validated runtime, risk, exchange, protection, WebTUI, and D1_DUO_PURE settings.
type Config struct {
	Env          Environment
	APIKey       string
	SecretKey    string
	DryRun       bool
	DatabasePath string
	LogLevel     string
	HTTPPort     string

	// Binance URLs
	RestBaseURL      string
	WSPublicURL      string
	WSMarketURL      string
	WSPrivateBaseURL string
	WSAPIOrderURL    string

	// Execution & Friction
	EntryOrderType      string
	PositionEngine      string
	MakerFeeRate        decimal.Decimal
	TakerFeeRate        decimal.Decimal
	SlippageRate        decimal.Decimal
	SLGapFillEnabled    bool
	DeductPendingMargin bool

	// Portfolio Risk & Sizing
	InitialEquity               decimal.Decimal
	RiskPerTradePct             decimal.Decimal
	MaxDailyDrawdown            float64
	MaxWeeklyDrawdown           float64
	MaxPeakDrawdownPct          float64
	MaxDirectionalHeatPct       float64
	MaxTotalHeatPct             float64
	MaxGrossNotionalEquityMult  float64
	MaxSingleOrderNotionalMult  float64
	MaxOrdersPerDay             int
	MaxSlots                    int
	MaxDirectionalSlots         int
	MaxEntriesPerCycle          int
	MaxSlotMarginFrac           decimal.Decimal
	MaxMarginAvailFrac          decimal.Decimal
	Leverage                    float64
	EquityModeCompounding       bool
	DDThrottleThresholdPct      float64
	DDThrottleRiskMult          float64
	DDThrottleTier2ThresholdPct float64
	DDThrottleTier2RiskMult     float64
	MaxEffectiveRiskPerTradePct float64
	ResetPeakEquityOnBoot       bool

	// Operational Timeframe, Universe & Guard Limits
	Timeframe             string
	CandleDuration        time.Duration
	ScannerInterval       time.Duration
	MinVolume24hUSDT      float64
	MaxSpreadPct          float64
	MaxBookStaleness      time.Duration
	MaxMarkStaleness      time.Duration
	MaxDataStaleness      time.Duration
	MaxAccountStale       time.Duration
	LimitOrderTimeout     time.Duration
	MaxHoldingDuration    time.Duration
	StaleLossExitDuration time.Duration
	EntryRepegMaxAttempts int
	EntryRepegMaxDriftPct float64
	OrphanPositionPolicy  string
	RecvWindowMS          int64

	// Base Protection Defaults (overridden per sleeve via DuoExitProfiles)
	SLATRMultiplier     float64
	TPATRMultiplier     float64
	MinSLDistancePct    decimal.Decimal
	MaxSLDistancePct    float64
	TrailingEnabled     bool
	ChandelierTrailing  bool
	TrailingActivateATR float64
	TrailingDistanceATR float64

	// Dashboard & Alerting
	DashboardPIN      string
	WebBindHost       string
	TrustProxyHeaders bool
	AlertWebhookURL   string
	HeartbeatPingURL  string

	// D1_DUO_PURE Strategy Configuration
	Duo DuoStrategyConfig
}

var knownDirectEnvKeys = map[string]bool{
	"ACCOUNT_LEVERAGE":                 true,
	"ALERT_WEBHOOK_URL":                true,
	"BINANCE_API_KEY":                  true,
	"BINANCE_ENV":                      true,
	"BINANCE_SECRET_KEY":               true,
	"CHANDELIER_TRAILING":              true,
	"DASHBOARD_PIN":                    true,
	"DD_THROTTLE_RISK_MULT":            true,
	"DD_THROTTLE_THRESHOLD_PCT":        true,
	"DD_THROTTLE_TIER2_RISK_MULT":      true,
	"DD_THROTTLE_TIER2_THRESHOLD_PCT":  true,
	"DEDUCT_PENDING_MARGIN":            true,
	"DRY_RUN_MODE":                     true,
	"ENTRY_ORDER_TYPE":                 true,
	"ENTRY_REPEG_MAX_ATTEMPTS":         true,
	"ENTRY_REPEG_MAX_DRIFT_PCT":        true,
	"EQUITY_MODE_COMPOUNDING":          true,
	"FLAG_DEDUCT_PENDING_MARGIN":       true,
	"FLAG_SL_GAP_FILL":                 true,
	"HEARTBEAT_PING_URL":               true,
	"HTTP_PORT":                        true,
	"INITIAL_EQUITY":                   true,
	"LIMIT_ORDER_TIMEOUT":              true,
	"LOG_LEVEL":                        true,
	"MAKER_FEE_RATE":                   true,
	"MAX_ACCOUNT_STALENESS":            true,
	"MAX_BOOK_STALENESS":               true,
	"MAX_CONCURRENT_SLOTS":             true,
	"MAX_DAILY_DRAWDOWN_PCT":           true,
	"MAX_DATA_STALENESS":               true,
	"MAX_DIRECTIONAL_HEAT_PCT":         true,
	"MAX_DIRECTIONAL_SLOTS":            true,
	"MAX_EFFECTIVE_RISK_PER_TRADE_PCT": true,
	"MAX_ENTRIES_PER_CYCLE":            true,
	"MAX_GROSS_NOTIONAL_EQUITY_MULT":   true,
	"MAX_HOLDING_DURATION":             true,
	"MAX_MARGIN_AVAILABLE_FRACTION":    true,
	"MAX_MARGIN_AVAIL_FRAC":            true,
	"MAX_MARK_STALENESS":               true,
	"MAX_ORDERS_PER_DAY":               true,
	"MAX_PEAK_DRAWDOWN_PCT":            true,
	"MAX_SINGLE_ORDER_NOTIONAL_MULT":   true,
	"MAX_SLOTS":                        true,
	"MAX_SLOT_MARGIN_FRACTION":         true,
	"MAX_SL_DISTANCE_PCT":              true,
	"MAX_SPREAD_PCT":                   true,
	"MAX_TOTAL_HEAT_PCT":               true,
	"MAX_WEEKLY_DRAWDOWN_PCT":          true,
	"MIN_LISTING_AGE_DAYS":             true,
	"MIN_SL_DISTANCE_PCT":              true,
	"MIN_VOLUME_24H_USDT":              true,
	"ORPHAN_POSITION_POLICY":           true,
	"POSITION_ENGINE":                  true,
	"RECV_WINDOW_MS":                   true,
	"RESET_PEAK_EQUITY_ON_BOOT":        true,
	"RISK_PER_TRADE_PCT":               true,
	"SCANNER_INTERVAL":                 true,
	"SLIPPAGE_RATE":                    true,
	"SL_ATR_MULTIPLIER":                true,
	"SL_GAP_FILL_ENABLED":              true,
	"SQLITE_DB_PATH":                   true,
	"STALE_LOSS_EXIT_DURATION":         true,
	"STOPLOSS_GUARD_LOOKBACK":          true,
	"STOPLOSS_GUARD_STOP_DURATION":     true,
	"STOPLOSS_GUARD_TRADE_LIMIT":       true,
	"STRATEGY_CONFIG_PATH":             true,
	"TAKER_FEE_RATE":                   true,
	"TIMEFRAME":                        true,
	"TP_ATR_MULTIPLIER":                true,
	"TRAILING_ACTIVATE_ATR":            true,
	"TRAILING_DISTANCE_ATR":            true,
	"TRAILING_ENABLED":                 true,
	"TRUST_PROXY_HEADERS":              true,
	"WEB_BIND_HOST":                    true,
}

var knownSleeveEnvSuffixes = map[string]bool{
	"BLOCK_BTC_4H_BEAR":      true,
	"CHANDELIER_TRAILING":    true,
	"COOLDOWN_MINUTES":       true,
	"EMA_FAST":               true,
	"EMA_SLOW":               true,
	"EMA_TREND":              true,
	"ENABLED":                true,
	"ENTRY_ORDER_TYPE":       true,
	"EXIT_LOOKBACK":          true,
	"HIGH_LOOKBACK":          true,
	"LIMIT_TTL":              true,
	"LONG_MAX_FUNDING_RATE":  true,
	"MAX_HOLDING_DURATION":   true,
	"MAX_MIN_NOTIONAL_USDT":  true,
	"MAX_OWN_SLOTS":          true,
	"MAX_SL_DISTANCE_PCT":    true,
	"MIN_ER20":               true,
	"MIN_RVOL20":             true,
	"MIN_SL_DISTANCE_PCT":    true,
	"MIN_VOLUME_24H_USDT":    true,
	"REENTRY_EXTREME_BARS":   true,
	"RESERVE_CORE_SLOTS":     true,
	"RISK_SCALE":             true,
	"SHORT_MIN_FUNDING_RATE": true,
	"SL_ATR_MULTIPLIER":      true,
	"TOP_N":                  true,
	"TRAILING_ACTIVATE_ATR":  true,
	"TRAILING_DISTANCE_ATR":  true,
	"TRAILING_ENABLED":       true,
}

func isKnownEnvKey(key string) bool {
	if knownDirectEnvKeys[key] {
		return true
	}
	for _, p := range []string{"SLV2_", "SLV3_", "SLV6_", "SLV7_"} {
		if strings.HasPrefix(key, p) {
			return knownSleeveEnvSuffixes[strings.TrimPrefix(key, p)]
		}
	}
	return false
}

var trmlOwnedEnvPrefixes = []string{
	"SLV2_", "SLV3_", "SLV4_", "SLV5_", "SLV6_", "SLV7_",
	"BINANCE_", "DRY_RUN_", "INITIAL_EQUITY",
	"RISK_PER_TRADE", "MAX_EFFECTIVE_RISK",
	"MAX_DAILY_", "MAX_WEEKLY_", "MAX_PEAK_",
	"MAX_DIRECTIONAL_HEAT", "MAX_TOTAL_HEAT", "MAX_GROSS_NOTIONAL", "MAX_SINGLE_ORDER_", "MAX_ORDERS_",
	"STRATEGY_CONFIG_",
	"MAX_SLOTS", "MAX_CONCURRENT_SLOTS", "MAX_DIRECTIONAL_SLOTS", "MAX_ENTRIES_PER_CYCLE",
	"MAX_SLOT_MARGIN", "MAX_MARGIN_AVAIL",
	"MAX_SPREAD_", "MAX_BOOK_", "MAX_MARK_", "MAX_DATA_", "MAX_ACCOUNT_", "MAX_HOLDING_",
	"MAX_SL_DISTANCE", "MIN_SL_DISTANCE", "MIN_LISTING_", "MIN_VOLUME_",
	"ACCOUNT_LEVERAGE", "EQUITY_MODE_", "ENTRY_ORDER_", "ENTRY_REPEG_", "LIMIT_ORDER_",
	"MAKER_FEE_", "TAKER_FEE_", "SLIPPAGE_", "SL_ATR_", "SL_GAP_", "TP_ATR_",
	"TRAILING_", "CHANDELIER_", "STALE_LOSS_", "STOPLOSS_GUARD_", "ORPHAN_POSITION_",
	"DEDUCT_PENDING_", "FLAG_DEDUCT_", "FLAG_SL_", "DD_THROTTLE_", "RESET_PEAK_", "POSITION_ENGINE",
	"RECV_WINDOW_", "SQLITE_DB_", "SCANNER_INTERVAL",
	"DASHBOARD_PIN", "TRUST_PROXY_", "WEB_BIND_HOST",
	"GEMINI_", "AI_RATE_LIMIT_", "ALERT_WEBHOOK_", "HEARTBEAT_PING_",
	"OVERFLOW_RISK_",
}

func hasTRMLOwnedEnvPrefix(key string) bool {
	for _, p := range trmlOwnedEnvPrefixes {
		if strings.HasPrefix(key, p) {
			return true
		}
	}
	return false
}

func validateProcessEnvKeys() error {
	unknownSet := make(map[string]bool)
	for _, kv := range os.Environ() {
		key, _, ok := strings.Cut(kv, "=")
		if !ok || key == "" {
			continue
		}
		if hasTRMLOwnedEnvPrefix(key) && !isKnownEnvKey(key) {
			unknownSet[key] = true
		}
	}
	if len(unknownSet) > 0 {
		unknown := make([]string, 0, len(unknownSet))
		for k := range unknownSet {
			unknown = append(unknown, k)
		}
		sort.Strings(unknown)
		return fmt.Errorf("config: unknown TRML process environment key(s): %s", strings.Join(unknown, ", "))
	}
	return nil
}

// stripEnvQuotes removes a single pair of matching outer double or single quotes.
func stripEnvQuotes(val string) string {
	if len(val) >= 2 {
		if (val[0] == '"' && val[len(val)-1] == '"') || (val[0] == '\'' && val[len(val)-1] == '\'') {
			return val[1 : len(val)-1]
		}
	}
	return val
}

// parseEnvValue trims whitespace, strips matching outer quotes (preserving '#' inside quotes
// even when followed by an inline comment), and strips inline '#' comments on unquoted values.
func parseEnvValue(raw string) string {
	val := strings.TrimSpace(raw)
	if len(val) >= 2 && (val[0] == '"' || val[0] == '\'') {
		if closeIdx := strings.IndexByte(val[1:], val[0]); closeIdx >= 0 {
			rem := strings.TrimSpace(val[closeIdx+2:])
			if rem == "" || strings.HasPrefix(rem, "#") {
				return val[1 : 1+closeIdx]
			}
		}
	}
	if idx := strings.Index(val, "#"); idx != -1 {
		val = strings.TrimSpace(val[:idx])
	}
	return stripEnvQuotes(val)
}

// envResolver performs side-effect-free layered env lookups with strict precedence:
// process env > earlier layers (e.g. .env) > later layers (e.g. config/strategy.env) > defaults.
// For clearable string/secret keys (getRawEnv), an explicitly set empty process env overrides lower layers;
// for numeric/bool/enum/alias keys (lookupCleanEnv), empty strings fall through as unset.
type envResolver struct {
	layers []map[string]string
}

func parseDotEnvFile(path string) (map[string]string, error) {
	file, err := os.Open(path)
	if err != nil {
		if os.IsNotExist(err) {
			return nil, nil
		}
		return nil, fmt.Errorf("config: failed to open env file %s: %w", path, err)
	}
	defer func() { _ = file.Close() }()

	out := make(map[string]string)
	unknownSet := make(map[string]bool)
	scanner := bufio.NewScanner(file)
	for scanner.Scan() {
		line := strings.TrimSpace(scanner.Text())
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		parts := strings.SplitN(line, "=", 2)
		if len(parts) != 2 {
			continue
		}
		key := strings.TrimSpace(parts[0])
		if key == "" {
			continue
		}
		if !isKnownEnvKey(key) {
			unknownSet[key] = true
			continue
		}
		out[key] = parseEnvValue(parts[1])
	}
	if err := scanner.Err(); err != nil {
		return nil, fmt.Errorf("config: failed reading env file %s: %w", path, err)
	}
	if len(unknownSet) > 0 {
		unknown := make([]string, 0, len(unknownSet))
		for k := range unknownSet {
			unknown = append(unknown, k)
		}
		sort.Strings(unknown)
		return nil, fmt.Errorf("config: unknown environment key(s) in %s: %s", path, strings.Join(unknown, ", "))
	}
	return out, nil
}

// LoadConfig loads layered configuration with precedence:
// process env > .env (secrets/overrides) > STRATEGY_CONFIG_PATH or config/strategy.env > code defaults.
func LoadConfig() (*Config, error) {
	stratPath := parseEnvValue(os.Getenv("STRATEGY_CONFIG_PATH"))
	if stratPath == "" {
		if envVal := peekDotEnvValue(".env", "STRATEGY_CONFIG_PATH"); envVal != "" {
			stratPath = envVal
		}
	}
	if stratPath != "" {
		if _, err := os.Stat(stratPath); err != nil {
			return nil, fmt.Errorf("config: STRATEGY_CONFIG_PATH %q not found: %w", stratPath, err)
		}
	} else if _, err := os.Stat(DefaultStrategyConfigPath); err == nil {
		stratPath = DefaultStrategyConfigPath
	}
	return LoadLayeredConfig(stratPath, ".env")
}

func peekDotEnvValue(filePath, targetKey string) string {
	data, err := os.ReadFile(filePath)
	if err != nil {
		return ""
	}
	var out string
	for _, rawLine := range strings.Split(string(data), "\n") {
		line := strings.TrimSpace(rawLine)
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		k, v, ok := strings.Cut(line, "=")
		if !ok {
			continue
		}
		if strings.TrimSpace(k) == targetKey {
			out = parseEnvValue(v)
		}
	}
	return out
}

// LoadLayeredConfig validates and loads secretEnvPath (higher precedence) over strategyPath (canonical defaults)
// without mutating process environment variables. Process environment always takes highest precedence.
func LoadLayeredConfig(strategyPath, secretEnvPath string) (*Config, error) {
	if err := validateProcessEnvKeys(); err != nil {
		return nil, err
	}
	var layers []map[string]string
	if secretEnvPath != "" {
		m, err := parseDotEnvFile(secretEnvPath)
		if err != nil {
			return nil, err
		}
		if len(m) > 0 {
			layers = append(layers, m)
		}
	}
	if strategyPath != "" {
		m, err := parseDotEnvFile(strategyPath)
		if err != nil {
			return nil, err
		}
		if len(m) > 0 {
			layers = append(layers, m)
		}
	}
	return parseLoadedConfig(envResolver{layers: layers})
}

func LoadConfigFile(envPath string) (*Config, error) {
	if err := validateProcessEnvKeys(); err != nil {
		return nil, err
	}
	var layers []map[string]string
	if envPath != "" {
		m, err := parseDotEnvFile(envPath)
		if err != nil {
			return nil, err
		}
		if len(m) > 0 {
			layers = append(layers, m)
		}
	}
	return parseLoadedConfig(envResolver{layers: layers})
}

func parseLoadedConfig(er envResolver) (*Config, error) {

	envStr := strings.ToLower(er.getEnv("BINANCE_ENV", "testnet"))
	var env Environment
	var restURL, wsPublic, wsMarket, wsPrivate, wsAPI string
	switch envStr {
	case "mainnet", "prod", "production":
		env = EnvMainnet
		restURL = "https://fapi.binance.com"
		wsPublic = "wss://fstream.binance.com/public/stream"
		wsMarket = "wss://fstream.binance.com/market/stream"
		wsPrivate = "wss://fstream.binance.com/private/ws"
		wsAPI = "wss://ws-fapi.binance.com/ws-fapi/v1"
	default:
		env = EnvTestnet
		restURL = "https://testnet.binancefuture.com"
		wsPublic = "wss://stream.binancefuture.com/stream"
		wsMarket = "wss://stream.binancefuture.com/stream"
		wsPrivate = "wss://stream.binancefuture.com/ws"
		wsAPI = ""
	}

	dryRun, err := er.parseBoolEnvStrict("DRY_RUN_MODE", er.getEnv("DRY_RUN_MODE", "true"))
	if err != nil {
		return nil, err
	}

	apiKey := strings.TrimSpace(er.getRawEnv("BINANCE_API_KEY", ""))
	secretKey := strings.TrimSpace(er.getRawEnv("BINANCE_SECRET_KEY", ""))
	if !dryRun {
		if apiKey == "" || secretKey == "" || strings.Contains(apiKey, "your_binance_api_key") {
			return nil, fmt.Errorf("config CRITICAL: DRY_RUN_MODE=false (live money) requires valid BINANCE_API_KEY and BINANCE_SECRET_KEY")
		}
	}

	makerFee, err := er.parseDecimalEnv("MAKER_FEE_RATE", "0.0002")
	if err != nil {
		return nil, err
	}
	takerFee, err := er.parseDecimalEnv("TAKER_FEE_RATE", "0.0005")
	if err != nil {
		return nil, err
	}
	slippage, err := er.parseDecimalEnv("SLIPPAGE_RATE", "0.0002")
	if err != nil {
		return nil, err
	}
	if makerFee.IsNegative() || takerFee.IsNegative() || slippage.IsNegative() {
		return nil, fmt.Errorf("config: fee and slippage rates cannot be negative")
	}

	initEq, err := er.parseDecimalEnv("INITIAL_EQUITY", "125.0")
	if err != nil || initEq.LessThanOrEqual(decimal.Zero) {
		return nil, fmt.Errorf("config: INITIAL_EQUITY must be > 0")
	}
	riskPct, err := er.parseDecimalEnv("RISK_PER_TRADE_PCT", "0.01")
	if err != nil || riskPct.LessThanOrEqual(decimal.Zero) || riskPct.GreaterThan(decimal.NewFromFloat(0.10)) {
		return nil, fmt.Errorf("config: RISK_PER_TRADE_PCT must be between (0, 0.10]")
	}
	maxDD, err := er.parseFloatEnvStrict("MAX_DAILY_DRAWDOWN_PCT", -0.03)
	if err != nil {
		return nil, err
	}
	if maxDD >= 0 || maxDD < -1.0 {
		return nil, fmt.Errorf("config: MAX_DAILY_DRAWDOWN_PCT must be between [-1.0, 0)")
	}
	if !dryRun && maxDD < -0.10 {
		slog.Warn("clamping excessive MAX_DAILY_DRAWDOWN_PCT in live mode to -10%", "configured", maxDD)
		maxDD = -0.10
	}
	maxWeeklyDD, err := er.parseFloatEnvStrict("MAX_WEEKLY_DRAWDOWN_PCT", 0.0)
	if err != nil {
		return nil, err
	}
	if maxWeeklyDD > 0 || maxWeeklyDD < -1.0 {
		return nil, fmt.Errorf("config: MAX_WEEKLY_DRAWDOWN_PCT must be between [-1.0, 0]")
	}
	if !dryRun && maxWeeklyDD < -0.25 {
		slog.Warn("clamping excessive MAX_WEEKLY_DRAWDOWN_PCT in live mode to -25%", "configured", maxWeeklyDD)
		maxWeeklyDD = -0.25
	}
	maxPeakDD, err := er.parseFloatEnvStrict("MAX_PEAK_DRAWDOWN_PCT", protection.HardCeilingMaxPeakDrawdownPct)
	if err != nil {
		return nil, err
	}
	if maxPeakDD >= 0 || maxPeakDD < protection.HardCeilingMaxPeakDrawdownPct {
		return nil, fmt.Errorf("config: MAX_PEAK_DRAWDOWN_PCT must be within [%.2f, 0) (immutable ceiling %.2f)",
			protection.HardCeilingMaxPeakDrawdownPct, protection.HardCeilingMaxPeakDrawdownPct)
	}
	maxDirHeat, err := er.parseFloatEnvStrict("MAX_DIRECTIONAL_HEAT_PCT", protection.HardCeilingDirectionalHeatPct)
	if err != nil {
		return nil, err
	}
	if maxDirHeat <= 0 || maxDirHeat > protection.HardCeilingDirectionalHeatPct {
		return nil, fmt.Errorf("config: MAX_DIRECTIONAL_HEAT_PCT must be in (0, %.4f] (immutable ceiling)", protection.HardCeilingDirectionalHeatPct)
	}
	maxTotalHeat, err := er.parseFloatEnvStrict("MAX_TOTAL_HEAT_PCT", protection.HardCeilingTotalHeatPct)
	if err != nil {
		return nil, err
	}
	if maxTotalHeat <= 0 || maxTotalHeat > protection.HardCeilingTotalHeatPct {
		return nil, fmt.Errorf("config: MAX_TOTAL_HEAT_PCT must be in (0, %.4f] (immutable ceiling)", protection.HardCeilingTotalHeatPct)
	}
	if maxTotalHeat < maxDirHeat {
		return nil, fmt.Errorf("config: MAX_TOTAL_HEAT_PCT (%.4f) must be >= MAX_DIRECTIONAL_HEAT_PCT (%.4f)", maxTotalHeat, maxDirHeat)
	}
	maxGrossMult, err := er.parseFloatEnvStrict("MAX_GROSS_NOTIONAL_EQUITY_MULT", protection.HardCeilingGrossNotionalEquityMult)
	if err != nil {
		return nil, err
	}
	if maxGrossMult <= 0 || maxGrossMult > protection.HardCeilingGrossNotionalEquityMult {
		return nil, fmt.Errorf("config: MAX_GROSS_NOTIONAL_EQUITY_MULT must be in (0, %.2f] (immutable ceiling)", protection.HardCeilingGrossNotionalEquityMult)
	}
	maxSingleMult, err := er.parseFloatEnvStrict("MAX_SINGLE_ORDER_NOTIONAL_MULT", protection.HardCeilingSingleOrderNotionalMult)
	if err != nil {
		return nil, err
	}
	if maxSingleMult <= 0 || maxSingleMult > protection.HardCeilingSingleOrderNotionalMult {
		return nil, fmt.Errorf("config: MAX_SINGLE_ORDER_NOTIONAL_MULT must be in (0, %.2f] (immutable ceiling)", protection.HardCeilingSingleOrderNotionalMult)
	}
	if maxSingleMult > maxGrossMult {
		return nil, fmt.Errorf("config: MAX_SINGLE_ORDER_NOTIONAL_MULT (%.2f) must be <= MAX_GROSS_NOTIONAL_EQUITY_MULT (%.2f)", maxSingleMult, maxGrossMult)
	}
	maxOrdersPerDay, err := er.parseIntEnvStrict("MAX_ORDERS_PER_DAY", protection.HardCeilingMaxOrdersPerDay)
	if err != nil {
		return nil, err
	}
	if maxOrdersPerDay < 1 || maxOrdersPerDay > protection.HardCeilingMaxOrdersPerDay {
		return nil, fmt.Errorf("config: MAX_ORDERS_PER_DAY must be in [1, %d] (immutable ceiling)", protection.HardCeilingMaxOrdersPerDay)
	}

	maxSlots, err := er.parseIntEnvStrictWithAlias("MAX_SLOTS", "MAX_CONCURRENT_SLOTS", 6)
	if err != nil || maxSlots < 1 || maxSlots > 20 {
		return nil, fmt.Errorf("config: MAX_SLOTS must be between 1 and 20")
	}
	maxDirSlots, err := er.parseIntEnvStrict("MAX_DIRECTIONAL_SLOTS", 0)
	if err != nil || maxDirSlots < 0 || maxDirSlots > maxSlots {
		return nil, fmt.Errorf("config: MAX_DIRECTIONAL_SLOTS must be between 0 and MAX_SLOTS")
	}
	maxEntriesPerCycle, err := er.parseIntEnvStrict("MAX_ENTRIES_PER_CYCLE", 0)
	if err != nil || maxEntriesPerCycle < 0 || maxEntriesPerCycle > 20 {
		return nil, fmt.Errorf("config: MAX_ENTRIES_PER_CYCLE must be between 0 and 20")
	}
	maxSlotMargin, err := er.parseDecimalEnv("MAX_SLOT_MARGIN_FRACTION", "0.30")
	if err != nil || maxSlotMargin.LessThanOrEqual(decimal.Zero) || maxSlotMargin.GreaterThan(decimal.NewFromFloat(1.0)) {
		return nil, fmt.Errorf("config: MAX_SLOT_MARGIN_FRACTION must be in (0, 1.0]")
	}
	maxAvailMargin, err := er.parseDecimalEnvWithAlias("MAX_MARGIN_AVAILABLE_FRACTION", "MAX_MARGIN_AVAIL_FRAC", "0.90")
	if err != nil || maxAvailMargin.LessThanOrEqual(decimal.Zero) || maxAvailMargin.GreaterThan(decimal.NewFromFloat(1.0)) {
		return nil, fmt.Errorf("config: MAX_MARGIN_AVAILABLE_FRACTION must be in (0, 1.0]")
	}
	leverage, err := er.parseFloatEnvStrict("ACCOUNT_LEVERAGE", 8.0)
	if err != nil || leverage < 1.0 || leverage > 25.0 {
		return nil, fmt.Errorf("config: ACCOUNT_LEVERAGE must be between 1.0 and 25.0")
	}
	eqCompounding, err := er.parseBoolEnvStrict("EQUITY_MODE_COMPOUNDING", er.getEnv("EQUITY_MODE_COMPOUNDING", "true"))
	if err != nil {
		return nil, err
	}

	slGapFill, err := er.parseBoolEnvStrict("SL_GAP_FILL_ENABLED", er.getEnvWithAlias("SL_GAP_FILL_ENABLED", "FLAG_SL_GAP_FILL", "true"))
	if err != nil {
		return nil, err
	}
	deductPending, err := er.parseBoolEnvStrict("DEDUCT_PENDING_MARGIN", er.getEnvWithAlias("DEDUCT_PENDING_MARGIN", "FLAG_DEDUCT_PENDING_MARGIN", "true"))
	if err != nil {
		return nil, err
	}
	resetPeakOnBoot, err := er.parseBoolEnvStrict("RESET_PEAK_EQUITY_ON_BOOT", er.getEnv("RESET_PEAK_EQUITY_ON_BOOT", "false"))
	if err != nil {
		return nil, err
	}

	ddThresh, err := er.parseFloatEnvStrict("DD_THROTTLE_THRESHOLD_PCT", 0.0)
	if err != nil || ddThresh < 0 || ddThresh >= 0.90 {
		return nil, fmt.Errorf("config: DD_THROTTLE_THRESHOLD_PCT must be a fraction in [0, 0.90) (e.g. 0.05 for 5%%)")
	}
	ddMult, err := er.parseFloatEnvStrict("DD_THROTTLE_RISK_MULT", 1.0)
	if err != nil || ddMult <= 0 || ddMult > 1.0 {
		return nil, fmt.Errorf("config: DD_THROTTLE_RISK_MULT must be in (0, 1.0]")
	}
	ddTier2Thresh, err := er.parseFloatEnvStrict("DD_THROTTLE_TIER2_THRESHOLD_PCT", 0.0)
	if err != nil || ddTier2Thresh < 0 || ddTier2Thresh >= 0.90 {
		return nil, fmt.Errorf("config: DD_THROTTLE_TIER2_THRESHOLD_PCT must be a fraction in [0, 0.90) (e.g. 0.10 for 10%%)")
	}
	ddTier2Mult, err := er.parseFloatEnvStrict("DD_THROTTLE_TIER2_RISK_MULT", 1.0)
	if err != nil || ddTier2Mult <= 0 || ddTier2Mult > 1.0 {
		return nil, fmt.Errorf("config: DD_THROTTLE_TIER2_RISK_MULT must be in (0, 1.0]")
	}
	maxEffRisk, err := er.parseFloatEnvStrict("MAX_EFFECTIVE_RISK_PER_TRADE_PCT", 0.015)
	if err != nil || maxEffRisk < 0 || maxEffRisk > 0.10 {
		return nil, fmt.Errorf("config: MAX_EFFECTIVE_RISK_PER_TRADE_PCT must be in [0, 0.10]")
	}

	minVol, err := er.parseFloatEnvStrict("MIN_VOLUME_24H_USDT", 25_000_000)
	if err != nil || minVol < 0 {
		return nil, fmt.Errorf("config: invalid MIN_VOLUME_24H_USDT")
	}
	maxSpread, err := er.parseFloatEnvStrict("MAX_SPREAD_PCT", 0.15)
	if err != nil || maxSpread <= 0 {
		return nil, fmt.Errorf("config: MAX_SPREAD_PCT must be > 0")
	}

	timeframe := strings.ToLower(er.getEnv("TIMEFRAME", "15m"))
	candleDur, err := ParseTimeframeToDuration(timeframe)
	if err != nil {
		return nil, fmt.Errorf("config: %w", err)
	}
	scannerInterval, err := er.parseDurationEnvStrict("SCANNER_INTERVAL", 15*time.Minute)
	if err != nil || scannerInterval < time.Minute {
		return nil, fmt.Errorf("config: invalid SCANNER_INTERVAL")
	}
	maxBookStale, err := er.parseDurationEnvStrict("MAX_BOOK_STALENESS", 30*time.Second)
	if err != nil {
		return nil, err
	}
	maxMarkStale, err := er.parseDurationEnvStrict("MAX_MARK_STALENESS", 15*time.Second)
	if err != nil {
		return nil, err
	}
	maxDataStale, err := er.parseDurationEnvStrict("MAX_DATA_STALENESS", 25*time.Minute)
	if err != nil {
		return nil, err
	}
	maxAcctStale, err := er.parseDurationEnvStrict("MAX_ACCOUNT_STALENESS", 60*time.Second)
	if err != nil {
		return nil, err
	}
	limitTimeout, err := er.parseDurationEnvStrict("LIMIT_ORDER_TIMEOUT", 4*time.Hour)
	if err != nil {
		return nil, err
	}
	maxHold, err := er.parseDurationEnvStrict("MAX_HOLDING_DURATION", 168*time.Hour)
	if err != nil {
		return nil, err
	}
	staleLoss, err := er.parseDurationEnvStrict("STALE_LOSS_EXIT_DURATION", 0)
	if err != nil || staleLoss < 0 {
		return nil, fmt.Errorf("config: STALE_LOSS_EXIT_DURATION must be >= 0")
	}

	repegAttempts, err := er.parseIntEnvStrict("ENTRY_REPEG_MAX_ATTEMPTS", 2)
	if err != nil || repegAttempts < 0 || repegAttempts > 10 {
		return nil, fmt.Errorf("config: ENTRY_REPEG_MAX_ATTEMPTS must be in [0, 10]")
	}
	repegDrift, err := er.parseFloatEnvStrict("ENTRY_REPEG_MAX_DRIFT_PCT", 0.005)
	if err != nil || repegDrift < 0 || repegDrift > 0.05 {
		return nil, fmt.Errorf("config: ENTRY_REPEG_MAX_DRIFT_PCT must be in [0, 0.05]")
	}

	orphanPolicy := strings.ToUpper(er.getEnv("ORPHAN_POSITION_POLICY", "PROTECT_ONLY"))
	switch orphanPolicy {
	case "PROTECT_ONLY", "CLOSE_IMMEDIATELY", "IGNORE":
	case "ADOPT":
		slog.Warn("config: ORPHAN_POSITION_POLICY=ADOPT is deprecated; normalizing to PROTECT_ONLY")
		orphanPolicy = "PROTECT_ONLY"
	case "CLOSE":
		slog.Warn("config: ORPHAN_POSITION_POLICY=CLOSE is deprecated; normalizing to CLOSE_IMMEDIATELY")
		orphanPolicy = "CLOSE_IMMEDIATELY"
	default:
		return nil, fmt.Errorf("config: invalid ORPHAN_POSITION_POLICY '%s'", orphanPolicy)
	}

	recvWin, err := er.parseInt64EnvStrict("RECV_WINDOW_MS", 5000)
	if err != nil || recvWin < 1000 || recvWin > 60000 {
		return nil, fmt.Errorf("config: RECV_WINDOW_MS must be in [1000, 60000]")
	}

	entryOrderType := strings.ToUpper(er.getEnv("ENTRY_ORDER_TYPE", "LIMIT"))
	if entryOrderType != "LIMIT" && entryOrderType != "MARKET" {
		return nil, fmt.Errorf("config: invalid ENTRY_ORDER_TYPE '%s' (must be LIMIT or MARKET)", entryOrderType)
	}
	positionEngine := strings.ToLower(strings.TrimSpace(er.getEnv("POSITION_ENGINE", "actor")))
	if positionEngine != "actor" && positionEngine != "legacy" {
		return nil, fmt.Errorf("config: invalid POSITION_ENGINE '%s' (must be actor or legacy)", positionEngine)
	}

	slMult, err := er.parseFloatEnvStrict("SL_ATR_MULTIPLIER", 2.8)
	if err != nil || slMult <= 0 {
		return nil, fmt.Errorf("config: SL_ATR_MULTIPLIER must be > 0")
	}
	tpMult, err := er.parseFloatEnvStrict("TP_ATR_MULTIPLIER", 0.0)
	if err != nil || tpMult < 0 {
		return nil, fmt.Errorf("config: TP_ATR_MULTIPLIER must be >= 0")
	}
	minSLPct, err := er.parseDecimalEnv("MIN_SL_DISTANCE_PCT", "0.018")
	if err != nil || minSLPct.IsNegative() {
		return nil, fmt.Errorf("config: MIN_SL_DISTANCE_PCT must be >= 0")
	}
	maxSLPct, err := er.parseFloatEnvStrict("MAX_SL_DISTANCE_PCT", 0.08)
	if err != nil || maxSLPct <= 0 || maxSLPct > 0.25 {
		return nil, fmt.Errorf("config: MAX_SL_DISTANCE_PCT must be in (0, 0.25]")
	}
	trailEnabled, err := er.parseBoolEnvStrict("TRAILING_ENABLED", er.getEnv("TRAILING_ENABLED", "true"))
	if err != nil {
		return nil, err
	}
	chandelier, err := er.parseBoolEnvStrict("CHANDELIER_TRAILING", er.getEnv("CHANDELIER_TRAILING", "true"))
	if err != nil {
		return nil, err
	}
	trailAct, err := er.parseFloatEnvStrict("TRAILING_ACTIVATE_ATR", 0.0)
	if err != nil || trailAct < 0 {
		return nil, fmt.Errorf("config: TRAILING_ACTIVATE_ATR must be >= 0")
	}
	trailDist, err := er.parseFloatEnvStrict("TRAILING_DISTANCE_ATR", 2.8)
	if err != nil || trailDist <= 0 {
		return nil, fmt.Errorf("config: TRAILING_DISTANCE_ATR must be > 0")
	}

	trustProxy, err := er.parseBoolEnvStrict("TRUST_PROXY_HEADERS", er.getEnv("TRUST_PROXY_HEADERS", "false"))
	if err != nil {
		return nil, err
	}

	duo, err := er.loadDuoConfig(trailEnabled, chandelier, trailAct)
	if err != nil {
		return nil, err
	}

	return &Config{
		Env:                         env,
		APIKey:                      apiKey,
		SecretKey:                   secretKey,
		DryRun:                      dryRun,
		DatabasePath:                er.getRawEnv("SQLITE_DB_PATH", "./data/trml.db"),
		LogLevel:                    strings.ToUpper(er.getEnv("LOG_LEVEL", "INFO")),
		HTTPPort:                    er.getEnv("HTTP_PORT", "2020"),
		RestBaseURL:                 restURL,
		WSPublicURL:                 wsPublic,
		WSMarketURL:                 wsMarket,
		WSPrivateBaseURL:            wsPrivate,
		WSAPIOrderURL:               wsAPI,
		EntryOrderType:              entryOrderType,
		PositionEngine:              positionEngine,
		MakerFeeRate:                makerFee,
		TakerFeeRate:                takerFee,
		SlippageRate:                slippage,
		SLGapFillEnabled:            slGapFill,
		DeductPendingMargin:         deductPending,
		InitialEquity:               initEq,
		RiskPerTradePct:             riskPct,
		MaxDailyDrawdown:            maxDD,
		MaxWeeklyDrawdown:           maxWeeklyDD,
		MaxPeakDrawdownPct:          maxPeakDD,
		MaxDirectionalHeatPct:       maxDirHeat,
		MaxTotalHeatPct:             maxTotalHeat,
		MaxGrossNotionalEquityMult:  maxGrossMult,
		MaxSingleOrderNotionalMult:  maxSingleMult,
		MaxOrdersPerDay:             maxOrdersPerDay,
		MaxSlots:                    maxSlots,
		MaxDirectionalSlots:         maxDirSlots,
		MaxEntriesPerCycle:          maxEntriesPerCycle,
		MaxSlotMarginFrac:           maxSlotMargin,
		MaxMarginAvailFrac:          maxAvailMargin,
		Leverage:                    leverage,
		EquityModeCompounding:       eqCompounding,
		DDThrottleThresholdPct:      ddThresh,
		DDThrottleRiskMult:          ddMult,
		DDThrottleTier2ThresholdPct: ddTier2Thresh,
		DDThrottleTier2RiskMult:     ddTier2Mult,
		MaxEffectiveRiskPerTradePct: maxEffRisk,
		ResetPeakEquityOnBoot:       resetPeakOnBoot,
		Timeframe:                   timeframe,
		CandleDuration:              candleDur,
		ScannerInterval:             scannerInterval,
		MinVolume24hUSDT:            minVol,
		MaxSpreadPct:                maxSpread,
		MaxBookStaleness:            maxBookStale,
		MaxMarkStaleness:            maxMarkStale,
		MaxDataStaleness:            maxDataStale,
		MaxAccountStale:             maxAcctStale,
		LimitOrderTimeout:           limitTimeout,
		MaxHoldingDuration:          maxHold,
		StaleLossExitDuration:       staleLoss,
		EntryRepegMaxAttempts:       repegAttempts,
		EntryRepegMaxDriftPct:       repegDrift,
		OrphanPositionPolicy:        orphanPolicy,
		RecvWindowMS:                recvWin,
		SLATRMultiplier:             slMult,
		TPATRMultiplier:             tpMult,
		MinSLDistancePct:            minSLPct,
		MaxSLDistancePct:            maxSLPct,
		TrailingEnabled:             trailEnabled,
		ChandelierTrailing:          chandelier,
		TrailingActivateATR:         trailAct,
		TrailingDistanceATR:         trailDist,
		DashboardPIN:                er.getRawEnv("DASHBOARD_PIN", ""),
		WebBindHost:                 strings.TrimSpace(er.getEnv("WEB_BIND_HOST", "")),
		TrustProxyHeaders:           trustProxy,
		AlertWebhookURL:             strings.TrimSpace(er.getRawEnv("ALERT_WEBHOOK_URL", "")),
		HeartbeatPingURL:            strings.TrimSpace(er.getRawEnv("HEARTBEAT_PING_URL", "")),
		Duo:                         duo,
	}, nil
}

func (er envResolver) loadDuoConfig(defaultTrailingEnabled, defaultChandelier bool, defaultTrailActivateATR float64) (DuoStrategyConfig, error) {
	minAge, err := er.parseIntEnvStrict("MIN_LISTING_AGE_DAYS", 180)
	if err != nil || minAge < 0 {
		return DuoStrategyConfig{}, fmt.Errorf("config: MIN_LISTING_AGE_DAYS must be >= 0")
	}
	slGuardLimit, err := er.parseIntEnvStrict("STOPLOSS_GUARD_TRADE_LIMIT", 0)
	if err != nil || slGuardLimit < 0 {
		return DuoStrategyConfig{}, fmt.Errorf("config: STOPLOSS_GUARD_TRADE_LIMIT must be >= 0")
	}
	slGuardLookback, err := er.parseDurationEnvStrict("STOPLOSS_GUARD_LOOKBACK", 24*time.Hour)
	if err != nil || slGuardLookback <= 0 {
		return DuoStrategyConfig{}, fmt.Errorf("config: STOPLOSS_GUARD_LOOKBACK must be > 0")
	}
	slGuardStopDur, err := er.parseDurationEnvStrict("STOPLOSS_GUARD_STOP_DURATION", 12*time.Hour)
	if err != nil || slGuardStopDur <= 0 {
		return DuoStrategyConfig{}, fmt.Errorf("config: STOPLOSS_GUARD_STOP_DURATION must be > 0")
	}

	slv2, err := er.parseSleeveEnv("SLV2", DuoSleeveConfig{
		Enabled:             true,
		TopN:                60,
		MinVolume24hUSDT:    100_000_000,
		MinER20:             0.20,
		EMAFast:             12,
		EMASlow:             36,
		EMATrend:            200,
		BlockBTC4hBear:      true,
		SLATRMultiplier:     2.8,
		MinSLDistancePct:    decimal.NewFromFloat(0.020),
		MaxSLDistancePct:    0.08,
		TrailingEnabled:     defaultTrailingEnabled,
		ChandelierTrailing:  defaultChandelier,
		TrailingActivateATR: defaultTrailActivateATR,
		TrailingDistanceATR: 2.8,
		MaxHoldingDuration:  168 * time.Hour,
		LimitTTL:            0,
		CooldownMinutes:     480,
		EntryOrderType:      "MARKET",
		MaxLongFundingRate:  0.99,
		MinShortFundingRate: -0.99,
	})
	if err != nil {
		return DuoStrategyConfig{}, err
	}

	slv3, err := er.parseSleeveEnv("SLV3", DuoSleeveConfig{
		Enabled:             true,
		TopN:                250,
		MinVolume24hUSDT:    25_000_000,
		MinER20:             0.25,
		EMAFast:             12,
		EMASlow:             36,
		EMATrend:            200,
		BlockBTC4hBear:      false,
		SLATRMultiplier:     2.8,
		MinSLDistancePct:    decimal.NewFromFloat(0.018),
		MaxSLDistancePct:    0.08,
		TrailingEnabled:     defaultTrailingEnabled,
		ChandelierTrailing:  defaultChandelier,
		TrailingActivateATR: defaultTrailActivateATR,
		TrailingDistanceATR: 2.8,
		MaxHoldingDuration:  144 * time.Hour,
		LimitTTL:            4 * time.Hour,
		CooldownMinutes:     360,
		EntryOrderType:      "LIMIT",
		MaxLongFundingRate:  0.99,
		MinShortFundingRate: -0.99,
	})
	if err != nil {
		return DuoStrategyConfig{}, err
	}

	slv6, err := er.parseSleeveEnv("SLV6", DuoSleeveConfig{
		Enabled:             false,
		TopN:                40,
		MinVolume24hUSDT:    25_000_000,
		MaxMinNotionalUSDT:  10.0,
		MinER20:             0.25,
		EMAFast:             20,
		EMASlow:             50,
		EMATrend:            200,
		BlockBTC4hBear:      false,
		SLATRMultiplier:     2.0,
		MinSLDistancePct:    decimal.NewFromFloat(0.025),
		MaxSLDistancePct:    0.10,
		TrailingEnabled:     false,
		ChandelierTrailing:  false,
		TrailingActivateATR: 0.0,
		TrailingDistanceATR: 3.0,
		MaxHoldingDuration:  504 * time.Hour,
		LimitTTL:            0,
		CooldownMinutes:     1440,
		EntryOrderType:      "MARKET",
		MaxLongFundingRate:  0.99,
		MinShortFundingRate: -0.99,
		HighLookback:        20,
		ExitLookback:        10,
		RiskScale:           0.50,
		MaxOwnSlots:         2,
		ReserveCoreSlots:    1,
	})
	if err != nil {
		return DuoStrategyConfig{}, err
	}

	slv7, err := er.parseSleeveEnv("SLV7", DuoSleeveConfig{
		Enabled:             false,
		TopN:                80,
		MinVolume24hUSDT:    25_000_000,
		MaxMinNotionalUSDT:  10.0,
		MinER20:             0.25,
		EMAFast:             20,
		EMASlow:             50,
		EMATrend:            200,
		BlockBTC4hBear:      false,
		SLATRMultiplier:     2.0,
		MinSLDistancePct:    decimal.NewFromFloat(0.025),
		MaxSLDistancePct:    0.10,
		TrailingEnabled:     false,
		ChandelierTrailing:  false,
		TrailingActivateATR: 0.0,
		TrailingDistanceATR: 3.0,
		MaxHoldingDuration:  504 * time.Hour,
		LimitTTL:            0,
		CooldownMinutes:     1440,
		EntryOrderType:      "MARKET",
		MaxLongFundingRate:  0.99,
		MinShortFundingRate: -0.0005,
		HighLookback:        20,
		ExitLookback:        10,
		RiskScale:           0.50,
		MaxOwnSlots:         2,
		ReserveCoreSlots:    2,
	})
	if err != nil {
		return DuoStrategyConfig{}, err
	}

	return DuoStrategyConfig{
		SLV2:              slv2,
		SLV3:              slv3,
		SLV6:              slv6,
		SLV7:              slv7,
		MinListingAgeDays: minAge,
		StoplossGuard: StoplossGuardConfig{
			TradeLimit:   slGuardLimit,
			Lookback:     slGuardLookback,
			StopDuration: slGuardStopDur,
		},
	}, nil
}

func (er envResolver) parseSleeveEnv(prefix string, def DuoSleeveConfig) (DuoSleeveConfig, error) {
	out := def
	var err error
	if out.Enabled, err = er.parseBoolEnvStrict(prefix+"_ENABLED", er.getEnv(prefix+"_ENABLED", strconv.FormatBool(def.Enabled))); err != nil {
		return out, err
	}
	if out.TopN, err = er.parseIntEnvStrict(prefix+"_TOP_N", def.TopN); err != nil || out.TopN < 1 {
		return out, fmt.Errorf("config: %s_TOP_N must be >= 1", prefix)
	}
	if out.MinVolume24hUSDT, err = er.parseFloatEnvStrict(prefix+"_MIN_VOLUME_24H_USDT", def.MinVolume24hUSDT); err != nil || out.MinVolume24hUSDT < 0 {
		return out, fmt.Errorf("config: invalid %s_MIN_VOLUME_24H_USDT", prefix)
	}
	if out.MinER20, err = er.parseFloatEnvStrict(prefix+"_MIN_ER20", def.MinER20); err != nil || out.MinER20 < 0 || out.MinER20 > 1.0 {
		return out, fmt.Errorf("config: %s_MIN_ER20 must be in [0, 1.0]", prefix)
	}
	if out.EMAFast, err = er.parseIntEnvStrict(prefix+"_EMA_FAST", def.EMAFast); err != nil || out.EMAFast < 2 {
		return out, fmt.Errorf("config: invalid %s_EMA_FAST", prefix)
	}
	if out.EMASlow, err = er.parseIntEnvStrict(prefix+"_EMA_SLOW", def.EMASlow); err != nil || out.EMASlow <= out.EMAFast {
		return out, fmt.Errorf("config: %s_EMA_SLOW must be > EMA_FAST", prefix)
	}
	if out.EMATrend, err = er.parseIntEnvStrict(prefix+"_EMA_TREND", def.EMATrend); err != nil || out.EMATrend <= out.EMASlow {
		return out, fmt.Errorf("config: %s_EMA_TREND must be > EMA_SLOW", prefix)
	}
	if out.BlockBTC4hBear, err = er.parseBoolEnvStrict(prefix+"_BLOCK_BTC_4H_BEAR", er.getEnv(prefix+"_BLOCK_BTC_4H_BEAR", strconv.FormatBool(def.BlockBTC4hBear))); err != nil {
		return out, err
	}
	if out.SLATRMultiplier, err = er.parseFloatEnvStrict(prefix+"_SL_ATR_MULTIPLIER", def.SLATRMultiplier); err != nil || out.SLATRMultiplier <= 0 {
		return out, fmt.Errorf("config: %s_SL_ATR_MULTIPLIER must be > 0", prefix)
	}
	if out.MinSLDistancePct, err = er.parseDecimalEnv(prefix+"_MIN_SL_DISTANCE_PCT", def.MinSLDistancePct.String()); err != nil || out.MinSLDistancePct.IsNegative() {
		return out, fmt.Errorf("config: %s_MIN_SL_DISTANCE_PCT must be >= 0", prefix)
	}
	if out.MaxSLDistancePct, err = er.parseFloatEnvStrict(prefix+"_MAX_SL_DISTANCE_PCT", def.MaxSLDistancePct); err != nil || out.MaxSLDistancePct <= 0 || out.MaxSLDistancePct > 0.25 {
		return out, fmt.Errorf("config: %s_MAX_SL_DISTANCE_PCT must be in (0, 0.25]", prefix)
	}
	if out.TrailingEnabled, err = er.parseBoolEnvStrict(prefix+"_TRAILING_ENABLED", er.getEnv(prefix+"_TRAILING_ENABLED", strconv.FormatBool(def.TrailingEnabled))); err != nil {
		return out, err
	}
	if out.ChandelierTrailing, err = er.parseBoolEnvStrict(prefix+"_CHANDELIER_TRAILING", er.getEnv(prefix+"_CHANDELIER_TRAILING", strconv.FormatBool(def.ChandelierTrailing))); err != nil {
		return out, err
	}
	if out.TrailingActivateATR, err = er.parseFloatEnvStrict(prefix+"_TRAILING_ACTIVATE_ATR", def.TrailingActivateATR); err != nil || out.TrailingActivateATR < 0 {
		return out, fmt.Errorf("config: %s_TRAILING_ACTIVATE_ATR must be >= 0", prefix)
	}
	if out.TrailingDistanceATR, err = er.parseFloatEnvStrict(prefix+"_TRAILING_DISTANCE_ATR", def.TrailingDistanceATR); err != nil || out.TrailingDistanceATR <= 0 {
		return out, fmt.Errorf("config: %s_TRAILING_DISTANCE_ATR must be > 0", prefix)
	}
	if out.MaxHoldingDuration, err = er.parseDurationEnvStrict(prefix+"_MAX_HOLDING_DURATION", def.MaxHoldingDuration); err != nil || out.MaxHoldingDuration <= 0 {
		return out, fmt.Errorf("config: %s_MAX_HOLDING_DURATION must be > 0", prefix)
	}
	if out.LimitTTL, err = er.parseDurationEnvStrict(prefix+"_LIMIT_TTL", def.LimitTTL); err != nil || out.LimitTTL < 0 {
		return out, fmt.Errorf("config: %s_LIMIT_TTL must be >= 0", prefix)
	}
	if out.CooldownMinutes, err = er.parseIntEnvStrict(prefix+"_COOLDOWN_MINUTES", def.CooldownMinutes); err != nil || out.CooldownMinutes < 0 {
		return out, fmt.Errorf("config: %s_COOLDOWN_MINUTES must be >= 0", prefix)
	}
	out.EntryOrderType = strings.ToUpper(er.getEnv(prefix+"_ENTRY_ORDER_TYPE", def.EntryOrderType))
	if out.EntryOrderType != "MARKET" && out.EntryOrderType != "LIMIT" {
		return out, fmt.Errorf("config: invalid %s_ENTRY_ORDER_TYPE '%s'", prefix, out.EntryOrderType)
	}
	if out.MaxLongFundingRate, err = er.parseFloatEnvStrict(prefix+"_LONG_MAX_FUNDING_RATE", def.MaxLongFundingRate); err != nil {
		return out, err
	}
	if out.MinShortFundingRate, err = er.parseFloatEnvStrict(prefix+"_SHORT_MIN_FUNDING_RATE", def.MinShortFundingRate); err != nil {
		return out, err
	}
	if out.HighLookback, err = er.parseIntEnvStrict(prefix+"_HIGH_LOOKBACK", def.HighLookback); err != nil || out.HighLookback < 0 {
		return out, fmt.Errorf("config: invalid %s_HIGH_LOOKBACK", prefix)
	}
	if out.ExitLookback, err = er.parseIntEnvStrict(prefix+"_EXIT_LOOKBACK", def.ExitLookback); err != nil || out.ExitLookback < 0 {
		return out, fmt.Errorf("config: invalid %s_EXIT_LOOKBACK", prefix)
	}
	if out.MaxMinNotionalUSDT, err = er.parseFloatEnvStrict(prefix+"_MAX_MIN_NOTIONAL_USDT", def.MaxMinNotionalUSDT); err != nil || out.MaxMinNotionalUSDT < 0 {
		return out, fmt.Errorf("config: invalid %s_MAX_MIN_NOTIONAL_USDT", prefix)
	}
	if out.ReserveCoreSlots, err = er.parseIntEnvStrict(prefix+"_RESERVE_CORE_SLOTS", def.ReserveCoreSlots); err != nil || out.ReserveCoreSlots < 0 {
		return out, fmt.Errorf("config: %s_RESERVE_CORE_SLOTS must be >= 0", prefix)
	}
	if out.MinRVOL20, err = er.parseFloatEnvStrict(prefix+"_MIN_RVOL20", def.MinRVOL20); err != nil || out.MinRVOL20 < 0 {
		return out, fmt.Errorf("config: invalid %s_MIN_RVOL20", prefix)
	}
	defRiskScale := def.RiskScale
	if defRiskScale <= 0 {
		defRiskScale = 1.0
	}
	if out.RiskScale, err = er.parseFloatEnvStrict(prefix+"_RISK_SCALE", defRiskScale); err != nil || out.RiskScale <= 0 || out.RiskScale > 2.0 {
		return out, fmt.Errorf("config: %s_RISK_SCALE must be in (0, 2.0]", prefix)
	}
	if out.ReentryExtremeBars, err = er.parseIntEnvStrict(prefix+"_REENTRY_EXTREME_BARS", def.ReentryExtremeBars); err != nil || out.ReentryExtremeBars < 0 {
		return out, fmt.Errorf("config: %s_REENTRY_EXTREME_BARS must be >= 0", prefix)
	}
	if out.MaxOwnSlots, err = er.parseIntEnvStrict(prefix+"_MAX_OWN_SLOTS", def.MaxOwnSlots); err != nil || out.MaxOwnSlots < 0 {
		return out, fmt.Errorf("config: %s_MAX_OWN_SLOTS must be >= 0", prefix)
	}
	return out, nil
}

func (er envResolver) getRawEnv(key, defaultVal string) string {
	if val, exists := os.LookupEnv(key); exists {
		if t := stripEnvQuotes(strings.TrimSpace(val)); t != "" {
			return t
		}
		return defaultVal
	}
	for _, layer := range er.layers {
		if val, ok := layer[key]; ok {
			if t := strings.TrimSpace(val); t != "" {
				return t
			}
			return defaultVal
		}
	}
	return defaultVal
}

func (er envResolver) lookupCleanEnv(key string) (string, bool) {
	if raw, exists := os.LookupEnv(key); exists {
		if clean := parseEnvValue(raw); clean != "" {
			return clean, true
		}
	}
	for _, layer := range er.layers {
		if raw, ok := layer[key]; ok {
			if clean := strings.TrimSpace(raw); clean != "" {
				return clean, true
			}
		}
	}
	return "", false
}

func (er envResolver) getEnv(key, defaultVal string) string {
	if val, ok := er.lookupCleanEnv(key); ok {
		return val
	}
	return defaultVal
}

func (er envResolver) getEnvWithAlias(primary, alias, defaultVal string) string {
	if val, ok := er.lookupCleanEnv(primary); ok {
		return val
	}
	if alias != "" {
		if val, ok := er.lookupCleanEnv(alias); ok {
			slog.Warn("config: legacy env var is deprecated; please rename to canonical key", "legacy", alias, "canonical", primary)
			return val
		}
	}
	return defaultVal
}

func (er envResolver) parseIntEnvStrictWithAlias(primary, alias string, def int) (int, error) {
	raw, ok := er.lookupCleanEnv(primary)
	keyUsed := primary
	if !ok && alias != "" {
		if aliasVal, okAlias := er.lookupCleanEnv(alias); okAlias {
			slog.Warn("config: legacy env var is deprecated; please rename to canonical key", "legacy", alias, "canonical", primary)
			raw = aliasVal
			ok = true
			keyUsed = alias
		}
	}
	if !ok {
		return def, nil
	}
	v, err := strconv.Atoi(raw)
	if err != nil {
		return 0, fmt.Errorf("config: invalid int for %s '%s'", keyUsed, raw)
	}
	return v, nil
}

func (er envResolver) parseDecimalEnvWithAlias(primary, alias, def string) (decimal.Decimal, error) {
	raw := er.getEnvWithAlias(primary, alias, def)
	d, err := decimal.NewFromString(strings.TrimSpace(raw))
	if err != nil {
		return decimal.Zero, fmt.Errorf("config: invalid decimal for %s '%s'", primary, raw)
	}
	return d, nil
}

func (er envResolver) parseBoolEnvStrict(key, val string) (bool, error) {
	switch strings.ToLower(strings.TrimSpace(val)) {
	case "true", "1", "yes", "y":
		return true, nil
	case "false", "0", "no", "n":
		return false, nil
	default:
		return false, fmt.Errorf("config: invalid boolean for %s '%s' (expected true/false)", key, val)
	}
}

func (er envResolver) parseFloatEnvStrict(key string, def float64) (float64, error) {
	raw, ok := er.lookupCleanEnv(key)
	if !ok {
		return def, nil
	}
	v, err := strconv.ParseFloat(raw, 64)
	if err != nil || math.IsNaN(v) || math.IsInf(v, 0) {
		return 0, fmt.Errorf("config: invalid float for %s '%s'", key, raw)
	}
	return v, nil
}

func (er envResolver) parseIntEnvStrict(key string, def int) (int, error) {
	raw, ok := er.lookupCleanEnv(key)
	if !ok {
		return def, nil
	}
	v, err := strconv.Atoi(raw)
	if err != nil {
		return 0, fmt.Errorf("config: invalid integer for %s '%s'", key, raw)
	}
	return v, nil
}

func (er envResolver) parseInt64EnvStrict(key string, def int64) (int64, error) {
	raw, ok := er.lookupCleanEnv(key)
	if !ok {
		return def, nil
	}
	v, err := strconv.ParseInt(raw, 10, 64)
	if err != nil {
		return 0, fmt.Errorf("config: invalid int64 for %s '%s'", key, raw)
	}
	return v, nil
}

func (er envResolver) parseDecimalEnv(key, def string) (decimal.Decimal, error) {
	v, err := decimal.NewFromString(er.getEnv(key, def))
	if err != nil {
		return decimal.Zero, fmt.Errorf("config: invalid decimal for %s", key)
	}
	return v, nil
}

func (er envResolver) parseDurationEnvStrict(key string, def time.Duration) (time.Duration, error) {
	raw, ok := er.lookupCleanEnv(key)
	if !ok {
		return def, nil
	}
	d, err := time.ParseDuration(raw)
	if err != nil {
		return 0, fmt.Errorf("config: invalid duration for %s '%s'", key, raw)
	}
	return d, nil
}

// ParseTimeframeToDuration converts a Binance interval string into a time.Duration.
func ParseTimeframeToDuration(tf string) (time.Duration, error) {
	switch strings.ToLower(strings.TrimSpace(tf)) {
	case "1m":
		return 1 * time.Minute, nil
	case "3m":
		return 3 * time.Minute, nil
	case "5m":
		return 5 * time.Minute, nil
	case "15m":
		return 15 * time.Minute, nil
	case "30m":
		return 30 * time.Minute, nil
	case "1h":
		return 1 * time.Hour, nil
	case "2h":
		return 2 * time.Hour, nil
	case "4h":
		return 4 * time.Hour, nil
	case "8h":
		return 8 * time.Hour, nil
	case "1d":
		return 24 * time.Hour, nil
	default:
		return 0, fmt.Errorf("invalid TIMEFRAME '%s' (allowed: 1m, 3m, 5m, 15m, 30m, 1h, 2h, 4h, 8h, 1d)", tf)
	}
}
