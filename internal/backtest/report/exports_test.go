package report

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"trml/internal/backtest/metrics"
)

func TestSetupsDailyAndManifestExports_Deterministic(t *testing.T) {
	dir := t.TempDir()
	t0 := time.Date(2026, 4, 1, 8, 0, 0, 0, time.UTC)

	trades := []metrics.AggregatedTrade{
		{
			SetupID:     "S2",
			TradeKey:    "ETHUSDT|SHORT|DUO_SLV2|2026-04-03T04:00:00Z",
			Symbol:      "ETHUSDT",
			Side:        "SHORT",
			StrategyID:  "DUO_SLV2",
			Sleeve:      "SLV2",
			Regime:      metrics.RegimeBTCChopVol,
			SignalTime:  t0.Add(44 * time.Hour),
			EntryTime:   t0.Add(45 * time.Hour),
			ExitTime:    t0.Add(48 * time.Hour),
			EntryPrice:  2000,
			InitialQty:  1,
			SLPrice:     2050,
			RiskUSDT:    50,
			GrossPnL:    105,
			NetPnL:      100,
			TotalFees:   5,
			RMultiple:   2.0,
			ExitReasons: []string{"TRAILING_STOP"},
		},
		{
			SetupID:     "S1",
			TradeKey:    "SOLUSDT|LONG|DUO_SLV3|2026-04-01T08:00:00Z",
			Symbol:      "SOLUSDT",
			Side:        "LONG",
			StrategyID:  "DUO_SLV3",
			Sleeve:      "SLV3",
			Regime:      metrics.RegimeBTCBull,
			SignalTime:  t0,
			EntryTime:   t0.Add(15 * time.Minute),
			ExitTime:    t0.Add(2 * time.Hour),
			EntryPrice:  100,
			InitialQty:  2,
			SLPrice:     95,
			RiskUSDT:    10,
			GrossPnL:    -9.5,
			NetPnL:      -10,
			TotalFees:   0.5,
			RMultiple:   -1.0,
			ExitReasons: []string{"STOP_LOSS"},
		},
	}

	setupsPath := filepath.Join(dir, "setups.csv")
	if err := WriteSetupsCSV(setupsPath, trades); err != nil {
		t.Fatalf("WriteSetupsCSV failed: %v", err)
	}
	parsed, err := ReadSetupsCSV(setupsPath)
	if err != nil {
		t.Fatalf("ReadSetupsCSV failed: %v", err)
	}
	if len(parsed) != 2 || parsed[0].SetupID != "S1" || parsed[1].SetupID != "S2" {
		t.Fatalf("expected deterministic EntryTime order [S1, S2], got %+v", parsed)
	}
	if parsed[0].TradeKey != trades[1].TradeKey || parsed[0].Sleeve != "SLV3" {
		t.Fatalf("unexpected parsed setup fields: %+v", parsed[0])
	}

	dailyPath := filepath.Join(dir, "daily.csv")
	if err := WriteDailyCSV(dailyPath, trades, t0, t0.Add(48*time.Hour)); err != nil {
		t.Fatalf("WriteDailyCSV failed: %v", err)
	}
	dailyBytes, err := os.ReadFile(dailyPath)
	if err != nil {
		t.Fatalf("read daily.csv failed: %v", err)
	}
	lines := strings.Split(strings.TrimSpace(string(dailyBytes)), "\n")
	// Header + 3 calendar days (Apr 1, Apr 2 idle, Apr 3)
	if len(lines) != 4 || !strings.Contains(lines[2], "2026-04-02,0,0.0000") || !strings.Contains(lines[3], "2026-04-03,1,2.0000") {
		t.Fatalf("unexpected daily.csv lines:\n%s", string(dailyBytes))
	}

	manifestPath := filepath.Join(dir, "manifest.json")
	if err := WriteManifestJSON(manifestPath, RunManifest{
		RunID:      "r1",
		Mode:       "run",
		ConfigHash: "cfg123",
		Git:        ManifestGitInfo{CommitHash: "deadbeef", Dirty: false},
		TradingConfig: map[string]any{
			"account_leverage": 5.0,
		},
	}); err != nil {
		t.Fatalf("WriteManifestJSON failed: %v", err)
	}
	mMap, err := ReadManifestMap(manifestPath)
	if err != nil || mMap["config_hash"] != "cfg123" {
		t.Fatalf("ReadManifestMap failed: %+v err=%v", mMap, err)
	}
}
