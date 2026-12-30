package validation

import (
	"fmt"
	"math"
	"math/rand"
	"sort"
)

const burnedDataNotice = "WARNING: Retroactive CPCV/PBO/SPA on burned historical windows (2020-2026) is diagnostic only and does NOT constitute clean out-of-sample evidence (research-protocol §3B)."

// CPCVConfig configures Combinatorially Purged Cross-Validation / CSCV PBO evaluation.
type CPCVConfig struct {
	CandidateLabels     []string
	DailyReturns        [][]float64 // shape K x T aligned chronologically
	NumBlocks           int         // even >= 4, <= 14 (default 10)
	PurgePeriods        int         // observations purged before each test block start (default 3)
	EmbargoPeriods      int         // observations embargoed after each test block end (default 2)
	AnnualizationFactor float64     // default sqrt(365)
}

// CPCVPBOResult holds CSCV/CPCV Probability of Backtest Overfitting statistics.
type CPCVPBOResult struct {
	NumCandidates     int     `json:"num_candidates"`
	NumObservations   int     `json:"num_observations"`
	NumBlocks         int     `json:"num_blocks"`
	NumSplits         int     `json:"num_splits"`
	PurgePeriods      int     `json:"purge_periods"`
	EmbargoPeriods    int     `json:"embargo_periods"`
	PBO               float64 `json:"pbo"`
	PBOPct            float64 `json:"pbo_pct"`
	ProbOOSLoss       float64 `json:"prob_oos_loss"`
	ProbOOSLossPct    float64 `json:"prob_oos_loss_pct"`
	MeanOOSRankPct    float64 `json:"mean_oos_rank_pct"`
	MedianLogit       float64 `json:"median_logit"`
	P10Logit          float64 `json:"p10_logit"`
	P90Logit          float64 `json:"p90_logit"`
	MeanISSharpe      float64 `json:"mean_is_sharpe"`
	MeanOOSSharpe     float64 `json:"mean_oos_sharpe"`
	DegradationSlope  float64 `json:"degradation_slope"`
	BurnedDataWarning string  `json:"burned_data_warning"`
}

// SingleCPCVReport holds single-strategy purged-embargoed CPCV stability statistics.
type SingleCPCVReport struct {
	NumObservations      int        `json:"num_observations"`
	NumGroups            int        `json:"num_groups"`
	TestGroups           int        `json:"test_groups"`
	NumSplits            int        `json:"num_splits"`
	CompletePathsCount   int        `json:"complete_paths_count"`
	PurgePeriods         int        `json:"purge_periods"`
	EmbargoPeriods       int        `json:"embargo_periods"`
	FullSampleSharpe     float64    `json:"full_sample_sharpe"`
	MeanISSharpe         float64    `json:"mean_is_sharpe"`
	MeanOOSSharpe        float64    `json:"mean_oos_sharpe"`
	MedianOOSSharpe      float64    `json:"median_oos_sharpe"`
	P10OOSSharpe         float64    `json:"p10_oos_sharpe"`
	PositiveOOSSplitsPct float64    `json:"positive_oos_splits_pct"`
	MedianDegradationPct float64    `json:"median_degradation_pct"`
	SPA                  *SPAResult `json:"spa,omitempty"`
	BurnedDataWarning    string     `json:"burned_data_warning"`
}

// SPAConfig configures Hansen's (2005) Superior Predictive Ability test.
type SPAConfig struct {
	CandidateLabels     []string
	CandidateReturns    [][]float64 // shape K x T aligned chronologically
	BenchmarkReturns    []float64   // length T; nil/empty means zero benchmark (0.0)
	BootstrapIterations int         // default 2000
	AvgBlockLen         float64     // geometric stationary bootstrap expected block length (default 5.0)
	Seed                int64       // default 42
}

// SPAResult holds Hansen's (2005) SPA test statistics and stationary bootstrap p-values.
type SPAResult struct {
	NumCandidates       int     `json:"num_candidates"`
	NumObservations     int     `json:"num_observations"`
	BootstrapIterations int     `json:"bootstrap_iterations"`
	AvgBlockLen         float64 `json:"avg_block_len"`
	BestCandidateIdx    int     `json:"best_candidate_idx"`
	BestCandidateLabel  string  `json:"best_candidate_label"`
	BestMeanDiffBps     float64 `json:"best_mean_diff_bps"`
	BestTStat           float64 `json:"best_t_stat"`
	PValueLower         float64 `json:"p_value_lower"`
	PValueConsistent    float64 `json:"p_value_consistent"`
	PValueUpper         float64 `json:"p_value_upper"`
	SignificantAt05     bool    `json:"significant_at_05"`
}

type blockBounds struct {
	start int
	end   int // exclusive
}

func partitionContiguousBlocks(T, numBlocks int) []blockBounds {
	bounds := make([]blockBounds, numBlocks)
	base := T / numBlocks
	rem := T % numBlocks
	cur := 0
	for b := 0; b < numBlocks; b++ {
		sz := base
		if b < rem {
			sz++
		}
		bounds[b] = blockBounds{start: cur, end: cur + sz}
		cur += sz
	}
	return bounds
}

func generateCombinations(n, k int) [][]int {
	var out [][]int
	cur := make([]int, 0, k)
	var dfs func(start, left int)
	dfs = func(start, left int) {
		if left == 0 {
			cp := make([]int, len(cur))
			copy(cp, cur)
			out = append(out, cp)
			return
		}
		for i := start; i <= n-left; i++ {
			cur = append(cur, i)
			dfs(i+1, left-1)
			cur = cur[:len(cur)-1]
		}
	}
	dfs(0, k)
	return out
}

func buildPurgedEmbargoedMasks(T int, bounds []blockBounds, testIdx []int, purge, embargo int) (trainMask, testMask []bool) {
	trainMask = make([]bool, T)
	testMask = make([]bool, T)
	for i := 0; i < T; i++ {
		trainMask[i] = true
	}

	inTest := make([]bool, len(bounds))
	for _, bi := range testIdx {
		inTest[bi] = true
		bd := bounds[bi]
		for t := bd.start; t < bd.end; t++ {
			testMask[t] = true
			trainMask[t] = false
		}
	}

	for bi, isTest := range inTest {
		if !isTest {
			continue
		}
		bd := bounds[bi]
		if purge > 0 {
			pStart := max(0, bd.start-purge)
			for t := pStart; t < bd.start; t++ {
				if !testMask[t] {
					trainMask[t] = false
				}
			}
		}
		if embargo > 0 {
			eEnd := min(T, bd.end+embargo)
			for t := bd.end; t < eEnd; t++ {
				if !testMask[t] {
					trainMask[t] = false
				}
			}
		}
	}
	return trainMask, testMask
}

func maskedSharpe(rets []float64, mask []bool, annScale float64) float64 {
	var n int
	var sum float64
	for i, r := range rets {
		if mask != nil && !mask[i] {
			continue
		}
		sum += r
		n++
	}
	if n < 2 {
		return 0
	}
	mean := sum / float64(n)
	var sumSq float64
	for i, r := range rets {
		if mask != nil && !mask[i] {
			continue
		}
		d := r - mean
		sumSq += d * d
	}
	std := math.Sqrt(sumSq / float64(n-1))
	if std <= 1e-12 || math.IsNaN(std) || math.IsInf(std, 0) {
		return 0
	}
	return (mean / std) * annScale
}

// averageTieRank returns the 1-based rank of target in values using average rank for ties.
func averageTieRank(values []float64, target float64) float64 {
	less := 0
	equal := 0
	for _, v := range values {
		if v < target {
			less++
		} else if v == target {
			equal++
		}
	}
	return float64(less) + (float64(equal)+1.0)/2.0
}

func olsSlope(xs, ys []float64) float64 {
	n := len(xs)
	if n < 2 || len(ys) != n {
		return 0
	}
	var sx, sy float64
	for i := 0; i < n; i++ {
		sx += xs[i]
		sy += ys[i]
	}
	mx := sx / float64(n)
	my := sy / float64(n)
	var cov, varX float64
	for i := 0; i < n; i++ {
		dx := xs[i] - mx
		cov += dx * (ys[i] - my)
		varX += dx * dx
	}
	if varX <= 1e-12 {
		return 0
	}
	return cov / varX
}

// CalculateCPCVPBO computes CSCV/CPCV Probability of Backtest Overfitting across K candidates
// with boundary purging and embargoing on every combinatorial split.
func CalculateCPCVPBO(cfg CPCVConfig) (CPCVPBOResult, error) {
	K := len(cfg.DailyReturns)
	if K < 2 {
		return CPCVPBOResult{}, fmt.Errorf("CPCV PBO requires at least 2 candidates, got %d", K)
	}
	T := len(cfg.DailyReturns[0])
	for i := 1; i < K; i++ {
		if len(cfg.DailyReturns[i]) != T {
			return CPCVPBOResult{}, fmt.Errorf("candidate %d length %d != %d", i, len(cfg.DailyReturns[i]), T)
		}
	}

	numBlocks := cfg.NumBlocks
	if numBlocks == 0 {
		numBlocks = 10
	}
	if numBlocks < 4 || numBlocks > 14 || numBlocks%2 != 0 {
		return CPCVPBOResult{}, fmt.Errorf("NumBlocks must be even between 4 and 14, got %d", numBlocks)
	}
	if T < numBlocks*4 {
		return CPCVPBOResult{}, fmt.Errorf("insufficient observations T=%d for NumBlocks=%d", T, numBlocks)
	}
	purge := max(0, cfg.PurgePeriods)
	embargo := max(0, cfg.EmbargoPeriods)
	annScale := cfg.AnnualizationFactor
	if annScale <= 0 {
		annScale = math.Sqrt(365.0)
	}

	bounds := partitionContiguousBlocks(T, numBlocks)
	combos := generateCombinations(numBlocks, numBlocks/2)

	logits := make([]float64, 0, len(combos))
	isWinners := make([]float64, 0, len(combos))
	oosWinners := make([]float64, 0, len(combos))
	var sumRankPct, sumIS, sumOOS float64
	var pboCount, lossCount int

	isSharpes := make([]float64, K)
	oosSharpes := make([]float64, K)

	for _, testIdx := range combos {
		trainMask, testMask := buildPurgedEmbargoedMasks(T, bounds, testIdx, purge, embargo)
		bestM := 0
		bestIS := math.Inf(-1)
		for m := 0; m < K; m++ {
			srIS := maskedSharpe(cfg.DailyReturns[m], trainMask, annScale)
			srOOS := maskedSharpe(cfg.DailyReturns[m], testMask, annScale)
			isSharpes[m] = srIS
			oosSharpes[m] = srOOS
			if srIS > bestIS {
				bestIS = srIS
				bestM = m
			}
		}

		winOOS := oosSharpes[bestM]
		rank := averageTieRank(oosSharpes, winOOS)
		w := clampFloat(rank/float64(K+1), 1e-9, 1.0-1e-9)
		logit := math.Log(w / (1.0 - w))
		logits = append(logits, logit)
		isWinners = append(isWinners, bestIS)
		oosWinners = append(oosWinners, winOOS)
		sumRankPct += w * 100.0
		sumIS += bestIS
		sumOOS += winOOS
		if logit <= 0 {
			pboCount++
		}
		if winOOS <= 0 {
			lossCount++
		}
	}

	sort.Float64s(logits)
	nSplits := len(combos)
	pbo := float64(pboCount) / float64(nSplits)
	probLoss := float64(lossCount) / float64(nSplits)

	return CPCVPBOResult{
		NumCandidates:     K,
		NumObservations:   T,
		NumBlocks:         numBlocks,
		NumSplits:         nSplits,
		PurgePeriods:      purge,
		EmbargoPeriods:    embargo,
		PBO:               pbo,
		PBOPct:            pbo * 100.0,
		ProbOOSLoss:       probLoss,
		ProbOOSLossPct:    probLoss * 100.0,
		MeanOOSRankPct:    sumRankPct / float64(nSplits),
		MedianLogit:       percentileSorted(logits, 0.50),
		P10Logit:          percentileSorted(logits, 0.10),
		P90Logit:          percentileSorted(logits, 0.90),
		MeanISSharpe:      sumIS / float64(nSplits),
		MeanOOSSharpe:     sumOOS / float64(nSplits),
		DegradationSlope:  olsSlope(isWinners, oosWinners),
		BurnedDataWarning: burnedDataNotice,
	}, nil
}

// CalculateSingleStrategyCPCV evaluates a single strategy's daily return series across all
// C(numGroups, testGroups) purged-and-embargoed combinatorial splits.
func CalculateSingleStrategyCPCV(dailyReturns []float64, numGroups, testGroups, purgePeriods, embargoPeriods int) (SingleCPCVReport, error) {
	if numGroups == 0 {
		numGroups = 8
	}
	if testGroups == 0 {
		testGroups = 2
	}
	if numGroups < 4 || numGroups > 14 {
		return SingleCPCVReport{}, fmt.Errorf("numGroups must be between 4 and 14, got %d", numGroups)
	}
	if testGroups < 1 || testGroups >= numGroups {
		return SingleCPCVReport{}, fmt.Errorf("testGroups must satisfy 1 <= k < N (got k=%d, N=%d)", testGroups, numGroups)
	}
	T := len(dailyReturns)
	if T < numGroups*4 {
		return SingleCPCVReport{}, fmt.Errorf("insufficient observations T=%d for numGroups=%d", T, numGroups)
	}
	purge := max(0, purgePeriods)
	embargo := max(0, embargoPeriods)
	annScale := math.Sqrt(365.0)

	bounds := partitionContiguousBlocks(T, numGroups)
	combos := generateCombinations(numGroups, testGroups)

	oosSharpes := make([]float64, 0, len(combos))
	degrads := make([]float64, 0, len(combos))
	var sumIS, sumOOS float64
	posSplits := 0

	for _, testIdx := range combos {
		trainMask, testMask := buildPurgedEmbargoedMasks(T, bounds, testIdx, purge, embargo)
		srIS := maskedSharpe(dailyReturns, trainMask, annScale)
		srOOS := maskedSharpe(dailyReturns, testMask, annScale)
		sumIS += srIS
		sumOOS += srOOS
		oosSharpes = append(oosSharpes, srOOS)
		if srOOS > 0 {
			posSplits++
		}
		if srIS > 1e-6 {
			degrads = append(degrads, ((srIS-srOOS)/srIS)*100.0)
		}
	}
	sort.Float64s(oosSharpes)
	sort.Float64s(degrads)

	nSplits := len(combos)
	completePaths := (testGroups * nSplits) / numGroups
	medDegrad := 0.0
	if len(degrads) > 0 {
		medDegrad = percentileSorted(degrads, 0.50)
	}

	return SingleCPCVReport{
		NumObservations:      T,
		NumGroups:            numGroups,
		TestGroups:           testGroups,
		NumSplits:            nSplits,
		CompletePathsCount:   completePaths,
		PurgePeriods:         purge,
		EmbargoPeriods:       embargo,
		FullSampleSharpe:     maskedSharpe(dailyReturns, nil, annScale),
		MeanISSharpe:         sumIS / float64(nSplits),
		MeanOOSSharpe:        sumOOS / float64(nSplits),
		MedianOOSSharpe:      percentileSorted(oosSharpes, 0.50),
		P10OOSSharpe:         percentileSorted(oosSharpes, 0.10),
		PositiveOOSSplitsPct: (float64(posSplits) / float64(nSplits)) * 100.0,
		MedianDegradationPct: medDegrad,
		BurnedDataWarning:    burnedDataNotice,
	}, nil
}

func neweyWestLongRunStd(diffs []float64, mean float64, maxLag int) float64 {
	T := len(diffs)
	if T < 2 {
		return 0
	}
	var gamma0 float64
	for _, d := range diffs {
		c := d - mean
		gamma0 += c * c
	}
	gamma0 /= float64(T)

	omega2 := gamma0
	for h := 1; h <= maxLag; h++ {
		var gh float64
		for t := h; t < T; t++ {
			gh += (diffs[t] - mean) * (diffs[t-h] - mean)
		}
		gh /= float64(T)
		w := 1.0 - float64(h)/float64(maxLag+1)
		omega2 += 2.0 * w * gh
	}
	if omega2 < gamma0*0.1 {
		omega2 = gamma0
	}
	if omega2 <= 1e-18 || math.IsNaN(omega2) || math.IsInf(omega2, 0) {
		return 0
	}
	return math.Sqrt(omega2)
}

// CalculateHansenSPA implements Hansen's (2005, JBES) Superior Predictive Ability test
// using Politis-Romano stationary bootstrap and Newey-West HAC variance estimation.
// Guarantees exact mathematical ordering: PValueLower <= PValueConsistent <= PValueUpper.
func CalculateHansenSPA(cfg SPAConfig) (SPAResult, error) {
	K := len(cfg.CandidateReturns)
	if K < 1 {
		return SPAResult{}, fmt.Errorf("SPA requires at least 1 candidate")
	}
	T := len(cfg.CandidateReturns[0])
	if T < 10 {
		return SPAResult{}, fmt.Errorf("SPA requires at least 10 observations, got %d", T)
	}
	for k := 1; k < K; k++ {
		if len(cfg.CandidateReturns[k]) != T {
			return SPAResult{}, fmt.Errorf("candidate %d length %d != %d", k, len(cfg.CandidateReturns[k]), T)
		}
	}
	if len(cfg.BenchmarkReturns) > 0 && len(cfg.BenchmarkReturns) != T {
		return SPAResult{}, fmt.Errorf("benchmark length %d != %d", len(cfg.BenchmarkReturns), T)
	}

	iters := cfg.BootstrapIterations
	if iters <= 0 {
		iters = 2000
	}
	avgBlock := cfg.AvgBlockLen
	if avgBlock < 1.0 {
		avgBlock = 5.0
	}
	seed := cfg.Seed
	if seed == 0 {
		seed = 42
	}

	maxLag := int(math.Floor(4.0 * math.Pow(float64(T)/100.0, 2.0/9.0)))
	maxLag = max(1, min(T/4, maxLag))

	diffs := make([][]float64, K)
	dbar := make([]float64, K)
	omega := make([]float64, K)
	tStat := make([]float64, K)
	sqrtT := math.Sqrt(float64(T))

	bestIdx := 0
	bestT := math.Inf(-1)
	for k := 0; k < K; k++ {
		dk := make([]float64, T)
		var sum float64
		for t := 0; t < T; t++ {
			b := 0.0
			if len(cfg.BenchmarkReturns) > 0 {
				b = cfg.BenchmarkReturns[t]
			}
			v := cfg.CandidateReturns[k][t] - b
			dk[t] = v
			sum += v
		}
		diffs[k] = dk
		mean := sum / float64(T)
		dbar[k] = mean
		std := neweyWestLongRunStd(dk, mean, maxLag)
		omega[k] = std
		if std > 0 {
			tStat[k] = (sqrtT * mean) / std
		} else {
			tStat[k] = 0
		}
		if tStat[k] > bestT {
			bestT = tStat[k]
			bestIdx = k
		}
	}

	tObs := math.Max(0.0, bestT)
	bestLabel := fmt.Sprintf("candidate_%d", bestIdx)
	if bestIdx < len(cfg.CandidateLabels) && cfg.CandidateLabels[bestIdx] != "" {
		bestLabel = cfg.CandidateLabels[bestIdx]
	}

	res := SPAResult{
		NumCandidates:       K,
		NumObservations:     T,
		BootstrapIterations: iters,
		AvgBlockLen:         avgBlock,
		BestCandidateIdx:    bestIdx,
		BestCandidateLabel:  bestLabel,
		BestMeanDiffBps:     dbar[bestIdx] * 10000.0,
		BestTStat:           bestT,
	}

	if tObs <= 0 {
		res.PValueLower = 1.0
		res.PValueConsistent = 1.0
		res.PValueUpper = 1.0
		return res, nil
	}

	// Hansen (2005) recentering: mu_l <= mu_c <= mu_u (= 0)
	// guarantees PValueLower <= PValueConsistent <= PValueUpper pointwise.
	thresh := -math.Sqrt(2.0 * math.Log(math.Max(math.E, math.Log(math.Max(math.E, float64(T))))))
	muL := make([]float64, K)
	muC := make([]float64, K)
	for k := 0; k < K; k++ {
		if dbar[k] < 0 {
			muL[k] = dbar[k]
		}
		if tStat[k] < thresh {
			muC[k] = dbar[k]
		}
	}

	rng := rand.New(rand.NewSource(seed))
	q := 1.0 / avgBlock
	indices := make([]int, T)
	var cntL, cntC, cntU int

	for b := 0; b < iters; b++ {
		pos := rng.Intn(T)
		indices[0] = pos
		for t := 1; t < T; t++ {
			if rng.Float64() < q {
				pos = rng.Intn(T)
			} else {
				pos++
				if pos >= T {
					pos = 0
				}
			}
			indices[t] = pos
		}

		maxL, maxC, maxU := 0.0, 0.0, 0.0
		for k := 0; k < K; k++ {
			if omega[k] <= 0 {
				continue
			}
			dk := diffs[k]
			var s float64
			for _, idx := range indices {
				s += dk[idx]
			}
			dStar := s / float64(T)
			centered := dStar - dbar[k]
			scale := sqrtT / omega[k]

			if tl := (centered + muL[k]) * scale; tl > maxL {
				maxL = tl
			}
			if tc := (centered + muC[k]) * scale; tc > maxC {
				maxC = tc
			}
			if tu := centered * scale; tu > maxU {
				maxU = tu
			}
		}

		if maxL >= tObs {
			cntL++
		}
		if maxC >= tObs {
			cntC++
		}
		if maxU >= tObs {
			cntU++
		}
	}

	res.PValueLower = float64(cntL) / float64(iters)
	res.PValueConsistent = float64(cntC) / float64(iters)
	res.PValueUpper = float64(cntU) / float64(iters)
	res.SignificantAt05 = res.PValueConsistent < 0.05
	return res, nil
}
