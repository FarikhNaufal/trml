package strategy

import (
	"testing"
	"time"

	"github.com/shopspring/decimal"
	"trml/internal/config"
	"trml/internal/model"
)

func TestSleeveRegistry_LookupTimeframesAndSafetyInvariants(t *testing.T) {
	specs := AllSleeveSpecs()
	if len(specs) != 4 {
		t.Fatalf("expected 4 canonical sleeve specs, got %d", len(specs))
	}

	// Mutating returned slice must not mutate registry.
	specs[0].ID = "TAMPERED"
	if s2, ok := LookupSleeveSpec(StrategyIDSLV2CTA4hLong); !ok || s2.ID != StrategyIDSLV2CTA4hLong {
		t.Fatalf("registry mutated by caller slice edit: ok=%v spec=%+v", ok, s2)
	}

	cases := []struct {
		id              string
		wantOK          bool
		wantTag         string
		wantSide        model.Side
		wantTrig        time.Duration
		wantDefaultType string
		wantCompanion   bool
	}{
		{StrategyIDSLV2CTA4hLong, true, "SLV2", model.SideLong, 4 * time.Hour, "MARKET", false},
		{"  slv3_trend2h_s ", true, "SLV3", model.SideShort, 2 * time.Hour, "LIMIT", false},
		{" slv6_h8trend_l ", true, "SLV6", model.SideLong, 8 * time.Hour, "MARKET", true},
		{" slv7_idio8h_s ", true, "SLV7", model.SideShort, 8 * time.Hour, "MARKET", true},
		{"", false, "", "", 0, "", false},
		{"UNKNOWN_ID", false, "", "", 0, "", false},
	}

	for _, tc := range cases {
		spec, ok := LookupSleeveSpec(tc.id)
		if ok != tc.wantOK {
			t.Fatalf("LookupSleeveSpec(%q) ok=%v, want %v", tc.id, ok, tc.wantOK)
		}
		if !ok {
			continue
		}
		if spec.ShortTag != tc.wantTag ||
			spec.Side != tc.wantSide ||
			spec.TriggerDuration != tc.wantTrig ||
			spec.DefaultEntryOrderType != tc.wantDefaultType ||
			spec.IsCompanion != tc.wantCompanion {
			t.Fatalf("LookupSleeveSpec(%q) mismatch: %+v", tc.id, spec)
		}
	}

	// Verify disabled sleeves keep exit profiles and unknown ID fails closed during sizing.
	appCfg, err := config.LoadConfigFile("")
	if err != nil {
		t.Fatalf("LoadConfigFile: %v", err)
	}
	appCfg.Duo.SLV2.Enabled = false
	appCfg.Duo.SLV3.Enabled = false
	profiles := BuildDuoExitProfiles(appCfg)
	if len(profiles) != 4 {
		t.Fatalf("expected 4 exit profiles when sleeves disabled, got %d", len(profiles))
	}
	if p6 := profiles[StrategyIDSLV6H8TrendLong]; !p6.HasOverride || p6.TrailingEnabled || p6.ChandelierTrailing || p6.MaxHoldingDuration != 504*time.Hour {
		t.Fatalf("unexpected SLV6 exit profile: %+v", p6)
	}
	if p7 := profiles[StrategyIDSLV7Idio8hShort]; !p7.HasOverride || p7.TrailingEnabled || p7.ChandelierTrailing || p7.MaxHoldingDuration != 504*time.Hour {
		t.Fatalf("unexpected SLV7 exit profile: %+v", p7)
	}

	evalCfg := FromAppConfig(*appCfg)
	evalCfg.Sizing.RiskPerTradePct = decimal.NewFromFloat(0.01)
	evalCfg.SLV3.SLATRMultiplier = 3.25
	evalCfg.SLV3.EntryOrderType = "LIMIT"
	snap := makeReadySnap("BTCUSDT", time.Date(2026, 6, 10, 12, 0, 0, 0, time.UTC), 100.0)
	_, okIntent, reason, sub := BuildDuoOrderIntentDetailed(DuoCandidate{
		Symbol:     "BTCUSDT",
		Side:       model.SideLong,
		StrategyID: "UNKNOWN_ID",
		Close:      100.0,
		ATR14:      1.0,
		Approved:   true,
	}, snap, decimal.NewFromFloat(500.0), decimal.NewFromFloat(500.0), evalCfg)
	if okIntent || reason != "UNKNOWN_STRATEGY_ID" || sub != "UNKNOWN_ID" {
		t.Fatalf("expected unknown ID sizing to fail closed with UNKNOWN_STRATEGY_ID, ok=%v reason=%s sub=%s", okIntent, reason, sub)
	}

	if !IsBaseDuoStrategy(StrategyIDSLV2CTA4hLong) || !IsBaseDuoStrategy("  slv3_trend2h_s ") ||
		IsBaseDuoStrategy(StrategyIDSLV6H8TrendLong) || IsBaseDuoStrategy(StrategyIDSLV7Idio8hShort) || IsBaseDuoStrategy("") || IsBaseDuoStrategy("UNKNOWN_ID") {
		t.Fatalf("unexpected IsBaseDuoStrategy predicate results")
	}
	if !IsDuoStrategy(StrategyIDSLV2CTA4hLong) || !IsDuoStrategy(StrategyIDSLV3Trend2hShort) || !IsDuoStrategy(StrategyIDSLV6H8TrendLong) || !IsDuoStrategy(StrategyIDSLV7Idio8hShort) || IsDuoStrategy("") || IsDuoStrategy("UNKNOWN_ID") {
		t.Fatalf("unexpected IsDuoStrategy predicate results")
	}
}
