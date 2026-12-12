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
		wantTrig        time.Duration
		wantSupport     time.Duration
		wantBTC         bool
		wantSettledFund bool
		wantStandby     bool
	}{
		{StrategyIDSLV2CTA4hLong, true, "SLV2", 4 * time.Hour, 0, true, false, false},
		{"  slv3_trend2h_s ", true, "SLV3", 2 * time.Hour, 0, false, false, false},
		{StrategyIDSLV4Carry4hLong, true, "SLV4", 4 * time.Hour, 0, true, true, false},
		{StrategyIDSLV5Pullback1hShort, true, "SLV5", 1 * time.Hour, 4 * time.Hour, true, false, true},
		{"", false, "", 0, 0, false, false, false},
		{"UNKNOWN_ID", false, "", 0, 0, false, false, false},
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
			spec.TriggerDuration != tc.wantTrig ||
			spec.SupportingDuration != tc.wantSupport ||
			spec.UsesBTCRegime != tc.wantBTC ||
			spec.UsesSettledFunding != tc.wantSettledFund ||
			spec.IsStandby != tc.wantStandby {
			t.Fatalf("LookupSleeveSpec(%q) mismatch: %+v", tc.id, spec)
		}
	}

	// Verify disabled sleeves keep exit profiles and unknown ID preserves legacy SLV3 sizing fallback.
	appCfg, err := config.LoadConfigFile("")
	if err != nil {
		t.Fatalf("LoadConfigFile: %v", err)
	}
	appCfg.Duo.SLV2.Enabled = false
	appCfg.Duo.SLV3.Enabled = false
	appCfg.Duo.SLV4.Enabled = false
	appCfg.Duo.SLV5.Enabled = false
	profiles := BuildDuoExitProfiles(appCfg)
	if len(profiles) != 4 {
		t.Fatalf("expected 4 exit profiles when sleeves disabled, got %d", len(profiles))
	}

	evalCfg := FromAppConfig(*appCfg)
	evalCfg.Sizing.RiskPerTradePct = decimal.NewFromFloat(0.01)
	evalCfg.SLV3.SLATRMultiplier = 3.25
	evalCfg.SLV3.EntryOrderType = "LIMIT"
	snap := makeReadySnap("BTCUSDT", time.Date(2026, 6, 10, 12, 0, 0, 0, time.UTC), 100.0)
	intent, okIntent, reason, _ := BuildDuoOrderIntentDetailed(DuoCandidate{
		Symbol:     "BTCUSDT",
		Side:       model.SideLong,
		StrategyID: "UNKNOWN_ID",
		Close:      100.0,
		ATR14:      1.0,
		Approved:   true,
	}, snap, decimal.NewFromFloat(500.0), decimal.NewFromFloat(500.0), evalCfg)
	if !okIntent || intent.EntryOrderType != "LIMIT" {
		t.Fatalf("expected unknown ID fallback to preserve SLV3 LIMIT behavior, ok=%v type=%s reason=%s", okIntent, intent.EntryOrderType, reason)
	}

	if !IsBaseDuoStrategy(StrategyIDSLV2CTA4hLong) || !IsBaseDuoStrategy("  slv3_trend2h_s ") || !IsBaseDuoStrategy(StrategyIDSLV4Carry4hLong) ||
		IsBaseDuoStrategy(StrategyIDSLV5Pullback1hShort) || IsBaseDuoStrategy("") || IsBaseDuoStrategy("UNKNOWN_ID") {
		t.Fatalf("unexpected IsBaseDuoStrategy predicate results")
	}
	if !IsDuoStrategy(StrategyIDSLV2CTA4hLong) || !IsDuoStrategy(StrategyIDSLV5Pullback1hShort) || IsDuoStrategy("") || IsDuoStrategy("UNKNOWN_ID") {
		t.Fatalf("unexpected IsDuoStrategy predicate results")
	}
}
