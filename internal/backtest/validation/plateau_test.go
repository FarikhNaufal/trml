package validation

import (
	"math"
	"testing"

	"trml/internal/backtest/simbroker"
	"trml/internal/broker/protection"
	"trml/internal/strategy"
)

func TestBuildPlateauNeighborsBoundsAndExitProfileSync(t *testing.T) {
	evalCfg := strategy.EvaluatorConfig{
		SLV2: strategy.DuoSleeveConfig{
			Enabled:             true,
			EMAFast:             12,
			EMASlow:             14, // close pair to check EMAFast < EMASlow guard
			MinER20:             0.20,
			SLATRMultiplier:     2.8,
			TrailingDistanceATR: 2.8,
		},
		SLV6: strategy.DuoSleeveConfig{
			Enabled:             true,
			HighLookback:        20,
			EMATrend:            50,
			MinER20:             0.20,
			SLATRMultiplier:     2.5,
			TrailingDistanceATR: 3.0,
		},
	}
	brokerCfg := simbroker.SimBrokerConfig{
		StrategyExitProfiles: map[string]protection.StrategyExitProfile{
			strategy.StrategyIDSLV2CTA4hLong:   {TrailingDistanceATR: 2.8},
			strategy.StrategyIDSLV6H8TrendLong: {TrailingDistanceATR: 3.0},
		},
	}

	specs := buildPlateauNeighbors(evalCfg, brokerCfg, 20.0, "all")
	if len(specs) == 0 {
		t.Fatalf("expected non-empty neighbor specs")
	}

	sawSLV2Trail := false
	sawSLV6Trail := false
	for _, sp := range specs {
		if sp.sleeve == "SLV2" && sp.evalCfg.SLV2.EMAFast >= sp.evalCfg.SLV2.EMASlow {
			t.Fatalf("invalid EMA pair for %s %s: fast=%d slow=%d", sp.param, sp.direction, sp.evalCfg.SLV2.EMAFast, sp.evalCfg.SLV2.EMASlow)
		}
		if sp.sleeve == "SLV2" && sp.param == "TrailingDistanceATR" {
			sawSLV2Trail = true
			prof := sp.brokerCfg.StrategyExitProfiles[strategy.StrategyIDSLV2CTA4hLong]
			if math.Abs(prof.TrailingDistanceATR-sp.evalCfg.SLV2.TrailingDistanceATR) > 1e-12 {
				t.Fatalf("SLV2 StrategyExitProfiles out of sync: prof=%v eval=%v", prof.TrailingDistanceATR, sp.evalCfg.SLV2.TrailingDistanceATR)
			}
		}
		if sp.sleeve == "SLV6" && sp.param == "TrailingDistanceATR" {
			sawSLV6Trail = true
			prof := sp.brokerCfg.StrategyExitProfiles[strategy.StrategyIDSLV6H8TrendLong]
			if math.Abs(prof.TrailingDistanceATR-sp.evalCfg.SLV6.TrailingDistanceATR) > 1e-12 {
				t.Fatalf("SLV6 StrategyExitProfiles out of sync: prof=%v eval=%v", prof.TrailingDistanceATR, sp.evalCfg.SLV6.TrailingDistanceATR)
			}
		}
	}
	if !sawSLV2Trail || !sawSLV6Trail {
		t.Fatalf("expected trailing neighbors for both SLV2 and SLV6")
	}
	if brokerCfg.StrategyExitProfiles[strategy.StrategyIDSLV2CTA4hLong].TrailingDistanceATR != 2.8 {
		t.Fatalf("original StrategyExitProfiles map was mutated")
	}

	filtered := buildPlateauNeighbors(evalCfg, brokerCfg, 20.0, "SLV6")
	if len(filtered) == 0 {
		t.Fatalf("expected SLV6-filtered neighbors")
	}
	for _, sp := range filtered {
		if sp.sleeve != "SLV6" {
			t.Fatalf("expected only SLV6 neighbors, got %s", sp.sleeve)
		}
	}
}

func TestClassifyPlateauVerdict(t *testing.T) {
	if got := classifyPlateauVerdict(-5, 90, 95); got != "BASELINE_NEGATIVE" {
		t.Fatalf("got %s want BASELINE_NEGATIVE", got)
	}
	if got := classifyPlateauVerdict(100, 80, 90); got != "PLATEAU" {
		t.Fatalf("got %s want PLATEAU", got)
	}
	if got := classifyPlateauVerdict(100, 70, 70); got != "NARROW_RIDGE" {
		t.Fatalf("got %s want NARROW_RIDGE", got)
	}
	if got := classifyPlateauVerdict(100, 20, 40); got != "SPIKE_OVERFIT" {
		t.Fatalf("got %s want SPIKE_OVERFIT", got)
	}
}
