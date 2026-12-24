package report

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"

	"trml/internal/backtest/data"
)

// RunManifest captures deterministic provenance, hashes, CLI arguments, holdout status,
// and sanitized trading parameters for every backtest execution.
type RunManifest struct {
	SchemaVersion      string              `json:"schema_version"`
	RunID              string              `json:"run_id"`
	Mode               string              `json:"mode"`
	GeneratedAtUTC     string              `json:"generated_at_utc,omitempty"`
	Git                ManifestGitInfo     `json:"git"`
	Binary             ManifestBinaryInfo  `json:"binary"`
	Data               ManifestDataInfo    `json:"data"`
	StatControl        ManifestStatControl `json:"stat_control"`
	ConfigHash         string              `json:"config_hash"`
	StrategyConfigHash string              `json:"strategy_config_hash,omitempty"`
	TradingConfig      map[string]any      `json:"trading_config"`
	Argv               []string            `json:"argv"`
	Summary            *ManifestSummary    `json:"summary,omitempty"`
}

// ManifestGitInfo records commit identity and dirty worktree flag.
type ManifestGitInfo struct {
	CommitHash string `json:"commit_hash"`
	Dirty      bool   `json:"dirty"`
}

// ManifestBinaryInfo records executable path and SHA-256 checksum.
type ManifestBinaryInfo struct {
	Path   string `json:"path,omitempty"`
	SHA256 string `json:"sha256,omitempty"`
}

// ManifestDataInfo records dataset hashes, universe mode, date window, and holdout gate metadata.
type ManifestDataInfo struct {
	CacheDir           string `json:"cache_dir"`
	Interval           string `json:"interval"`
	ExecTF             string `json:"exec_tf"`
	UniverseMode       string `json:"universe_mode"`
	OIMode             string `json:"oi_mode"`
	FromUTC            string `json:"from_utc"`
	ToUTC              string `json:"to_utc"`
	BenchmarkSymbol    string `json:"benchmark_symbol"`
	SymbolsCount       int    `json:"symbols_count"`
	DataHash           string `json:"data_hash"`
	HoldoutBoundaryUTC string `json:"holdout_boundary_utc"`
	TouchesHoldout     bool   `json:"touches_holdout"`
	HoldoutUnlocked    bool   `json:"holdout_unlocked"`
	SLV4FundingSource  string `json:"slv4_funding_source,omitempty"`
}

// ManifestStatControl documents DSR multiplicity trial accounting and determinism flags.
type ManifestStatControl struct {
	DSRTrials     int    `json:"dsr_trials"`
	DSRSource     string `json:"dsr_source"`
	Deterministic bool   `json:"deterministic"`
	SavedToDB     bool   `json:"saved_to_db"`
	TrialNote     string `json:"trial_note,omitempty"`
}

// ManifestSummary stores key headline metrics alongside the config/data fingerprint.
type ManifestSummary struct {
	TotalTrades           int     `json:"total_trades"`
	NetPnLUSDT            float64 `json:"net_pnl_usdt"`
	TotalR                float64 `json:"total_r"`
	NetProfitFactor       float64 `json:"net_profit_factor"`
	GrossProfitFactor     float64 `json:"gross_profit_factor"`
	MTMMaxDrawdownPct     float64 `json:"mtm_max_dd_pct"`
	SharpeRatio           float64 `json:"sharpe_ratio"`
	DeflatedSharpeProbPct float64 `json:"deflated_sharpe_prob_pct"`
}

// WriteManifestJSON atomically writes manifest.json to disk.
func WriteManifestJSON(outPath string, manifest RunManifest) error {
	if outPath == "" {
		return fmt.Errorf("manifest output path cannot be empty")
	}
	if err := os.MkdirAll(filepath.Dir(outPath), 0755); err != nil {
		return err
	}
	if manifest.SchemaVersion == "" {
		manifest.SchemaVersion = "trml-backtest-manifest/v1"
	}
	encoded, err := json.MarshalIndent(manifest, "", "  ")
	if err != nil {
		return err
	}
	return data.WriteFileAtomic(outPath, append(encoded, '\n'), 0644)
}

// ReadManifestMap parses a saved manifest.json file as a generic map for run comparison diffs.
func ReadManifestMap(path string) (map[string]any, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	var out map[string]any
	if err := json.Unmarshal(raw, &out); err != nil {
		return nil, err
	}
	return out, nil
}
