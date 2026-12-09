package runner

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/shopspring/decimal"
	"trml/internal/config"
)

func TestCheckHoldoutGuard(t *testing.T) {
	from := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	safeTo := time.Date(2026, 6, 30, 23, 59, 59, 0, time.UTC)
	if err := CheckHoldoutGuard(from, safeTo, false); err != nil {
		t.Fatalf("expected 2026-06-30 to be allowed without unlock, got %v", err)
	}

	holdoutBoundary := time.Date(2026, 7, 1, 0, 0, 0, 0, time.UTC)
	if err := CheckHoldoutGuard(from, holdoutBoundary, false); err == nil {
		t.Fatalf("expected 2026-07-01 to be blocked by holdout guard")
	}
	if err := CheckHoldoutGuard(from, holdoutBoundary, true); err != nil {
		t.Fatalf("expected --unlock-holdout to allow holdout boundary, got %v", err)
	}

	if _, err := PrepareDataset(context.Background(), CommonOptions{
		From: from, To: time.Date(2026, 10, 31, 0, 0, 0, 0, time.UTC),
	}); err == nil {
		t.Fatalf("expected PrepareDataset to block locked holdout before data load")
	}
}

func TestSanitizedTradingConfig_NoSecretLeakageAndCanonicalHash(t *testing.T) {
	cfg := &config.Config{
		Env:             config.EnvMainnet,
		APIKey:          "SUPER_SECRET_BINANCE_KEY_999",
		SecretKey:       "SUPER_SECRET_HMAC_888",
		DashboardPIN:    "998877",
		GeminiAPIKey:    "AIzaSy_DO_NOT_EXPORT",
		RestBaseURL:     "https://private.internal.endpoint",
		DatabasePath:    "/root/private/trml.db",
		EntryOrderType:  "GTX_LIMIT",
		Leverage:        5.0,
		MaxSlots:        6,
		RiskPerTradePct: decimal.NewFromFloat(0.015),
		Duo: config.DuoStrategyConfig{
			SLV3: config.DuoSleeveConfig{
				Enabled:          true,
				MaxSLDistancePct: 0.08,
			},
		},
	}

	m1 := SanitizedTradingConfig(cfg, "15m", "15m", "pit", "none", false, false, true, false, false, false, 200, 200)
	m2 := SanitizedTradingConfig(cfg, "15m", "15m", "pit", "none", false, false, true, false, false, false, 200, 200)

	h1, j1 := HashConfigSnapshot(m1)
	h2, _ := HashConfigSnapshot(m2)
	if h1 == "" || h1 != h2 {
		t.Fatalf("expected stable canonical config hash, got %q vs %q", h1, h2)
	}
	for _, secret := range []string{"SUPER_SECRET", "998877", "AIzaSy", "private.internal.endpoint", "/root/private/trml.db"} {
		if strings.Contains(j1, secret) {
			t.Fatalf("secret canary %q leaked into sanitized config JSON: %s", secret, j1)
		}
	}

	cfg.Duo.SLV3.MaxSLDistancePct = 0.10
	m3 := SanitizedTradingConfig(cfg, "15m", "15m", "pit", "none", false, false, true, false, false, false, 200, 200)
	h3, _ := HashConfigSnapshot(m3)
	if h3 == h1 {
		t.Fatalf("expected strategy parameter change to change config hash")
	}
}

func TestResolveOutputPaths_OutDirAndSiblings(t *testing.T) {
	dirOpts := resolveOutputPaths(CommonOptions{OutDir: "/tmp/exp1"})
	if dirOpts.OutManifest != "/tmp/exp1/manifest.json" ||
		dirOpts.OutSetupsCSV != "/tmp/exp1/setups.csv" ||
		dirOpts.OutDailyCSV != "/tmp/exp1/daily.csv" ||
		dirOpts.OutMarkdown != "/tmp/exp1/report.md" {
		t.Fatalf("unexpected --out-dir resolution: %+v", dirOpts)
	}

	fileOpts := resolveOutputPaths(CommonOptions{OutMarkdown: "/tmp/reports/e0.md"})
	if fileOpts.OutManifest != "/tmp/reports/e0_manifest.json" ||
		fileOpts.OutSetupsCSV != "/tmp/reports/e0_setups.csv" ||
		fileOpts.OutDailyCSV != "/tmp/reports/e0_daily.csv" {
		t.Fatalf("unexpected sibling resolution: %+v", fileOpts)
	}
}
