package validation

import (
	"math"
	"math/rand"
	"testing"
)

func genNoiseMatrix(k, t int, driftFirst float64, seed int64) [][]float64 {
	rng := rand.New(rand.NewSource(seed))
	out := make([][]float64, k)
	for i := 0; i < k; i++ {
		series := make([]float64, t)
		drift := 0.0
		if i == 0 {
			drift = driftFirst
		}
		for j := 0; j < t; j++ {
			series[j] = drift + rng.NormFloat64()*0.01
		}
		out[i] = series
	}
	return out
}

func TestCPCVPBONoiseVsAlpha(t *testing.T) {
	noise := genNoiseMatrix(20, 400, 0.0, 101)
	pboNoise, err := CalculateCPCVPBO(CPCVConfig{
		DailyReturns:   noise,
		NumBlocks:      10,
		PurgePeriods:   3,
		EmbargoPeriods: 2,
	})
	if err != nil {
		t.Fatalf("noise CPCV failed: %v", err)
	}
	if pboNoise.NumSplits != 252 {
		t.Fatalf("expected C(10,5)=252 splits, got %d", pboNoise.NumSplits)
	}
	if pboNoise.PBO < 0.25 || pboNoise.PBO > 0.85 {
		t.Fatalf("expected high PBO for pure noise strategies, got %.3f", pboNoise.PBO)
	}
	if pboNoise.BurnedDataWarning == "" {
		t.Fatalf("expected BurnedDataWarning to be populated")
	}

	alpha := genNoiseMatrix(10, 400, 0.004, 202)
	pboAlpha, err := CalculateCPCVPBO(CPCVConfig{
		DailyReturns:   alpha,
		NumBlocks:      10,
		PurgePeriods:   3,
		EmbargoPeriods: 2,
	})
	if err != nil {
		t.Fatalf("alpha CPCV failed: %v", err)
	}
	if pboAlpha.PBO > 0.10 {
		t.Fatalf("expected low PBO (<0.10) for strong true alpha, got %.3f", pboAlpha.PBO)
	}
}

func TestHansenSPAOrderingAndPower(t *testing.T) {
	noise := genNoiseMatrix(15, 500, 0.0, 303)
	resNoise, err := CalculateHansenSPA(SPAConfig{
		CandidateReturns:    noise,
		BootstrapIterations: 1500,
		AvgBlockLen:         5.0,
		Seed:                42,
	})
	if err != nil {
		t.Fatalf("noise SPA failed: %v", err)
	}
	if !(resNoise.PValueLower <= resNoise.PValueConsistent+1e-12 && resNoise.PValueConsistent <= resNoise.PValueUpper+1e-12) {
		t.Fatalf("SPA ordering violated on noise: l=%.4f c=%.4f u=%.4f", resNoise.PValueLower, resNoise.PValueConsistent, resNoise.PValueUpper)
	}
	if resNoise.SignificantAt05 {
		t.Fatalf("expected pure noise not significant at 0.05, got p_c=%.4f", resNoise.PValueConsistent)
	}

	alpha := genNoiseMatrix(10, 500, 0.0035, 404)
	resAlpha, err := CalculateHansenSPA(SPAConfig{
		CandidateReturns:    alpha,
		BootstrapIterations: 1500,
		AvgBlockLen:         5.0,
		Seed:                42,
	})
	if err != nil {
		t.Fatalf("alpha SPA failed: %v", err)
	}
	if !(resAlpha.PValueLower <= resAlpha.PValueConsistent+1e-12 && resAlpha.PValueConsistent <= resAlpha.PValueUpper+1e-12) {
		t.Fatalf("SPA ordering violated on alpha: l=%.4f c=%.4f u=%.4f", resAlpha.PValueLower, resAlpha.PValueConsistent, resAlpha.PValueUpper)
	}
	if resAlpha.BestCandidateIdx != 0 || resAlpha.PValueConsistent >= 0.01 {
		t.Fatalf("expected candidate 0 p_c < 0.01, got idx=%d p_c=%.4f", resAlpha.BestCandidateIdx, resAlpha.PValueConsistent)
	}
}

func TestPurgeAndEmbargoMasks(t *testing.T) {
	bounds := partitionContiguousBlocks(40, 4) // [0,10), [10,20), [20,30), [30,40)
	trainMask, testMask := buildPurgedEmbargoedMasks(40, bounds, []int{1}, 3, 2)

	for i := 0; i < 40; i++ {
		wantTest := i >= 10 && i < 20
		if testMask[i] != wantTest {
			t.Fatalf("idx %d testMask=%v want=%v", i, testMask[i], wantTest)
		}
		wantTrain := (i < 7) || (i >= 22)
		if trainMask[i] != wantTrain {
			t.Fatalf("idx %d trainMask=%v want=%v", i, trainMask[i], wantTrain)
		}
	}
}

func TestSingleStrategyCPCVCounts(t *testing.T) {
	rets := make([]float64, 240)
	for i := range rets {
		rets[i] = 0.001 + math.Sin(float64(i)/7.0)*0.005
	}
	rep, err := CalculateSingleStrategyCPCV(rets, 8, 2, 3, 2)
	if err != nil {
		t.Fatalf("single CPCV failed: %v", err)
	}
	if rep.NumSplits != 28 {
		t.Fatalf("expected C(8,2)=28 splits, got %d", rep.NumSplits)
	}
	if rep.CompletePathsCount != 7 {
		t.Fatalf("expected 2*28/8=7 paths, got %d", rep.CompletePathsCount)
	}
	if rep.PositiveOOSSplitsPct < 50 {
		t.Fatalf("expected positive OOS splits on positive drift series, got %.1f%%", rep.PositiveOOSSplitsPct)
	}
}
