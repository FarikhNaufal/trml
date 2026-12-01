package validation

import (
	"math"
	"sort"

	"trml/internal/backtest/simbroker"
)

// DeflatedSharpeResult holds Bailey & López de Prado (2014) Deflated Sharpe Ratio statistics.
type DeflatedSharpeResult struct {
	ObservedSharpeAnn  float64 `json:"observed_sharpe_ann"`
	BenchmarkSharpeAnn float64 `json:"benchmark_sharpe_ann"`
	DSR                float64 `json:"dsr"`
	DSRPct             float64 `json:"dsr_pct"`
	PSR                float64 `json:"psr"`
	PSRPct             float64 `json:"psr_pct"`
	Trials             int     `json:"trials"`
	Observations       int     `json:"observations"`
	Skewness           float64 `json:"skewness"`
	Kurtosis           float64 `json:"kurtosis"`
}

// CalculateDeflatedSharpe computes the Probabilistic & Deflated Sharpe Ratio on daily UTC equity returns.
// Uses exact daily EOD aggregation parity with metrics.applyEquityCurveMetrics (365d annualized crypto).
func CalculateDeflatedSharpe(curve []simbroker.EquityPoint, initialEquity float64, trials int) DeflatedSharpeResult {
	if trials < 1 {
		trials = 1
	}
	res := DeflatedSharpeResult{Trials: trials}
	if len(curve) == 0 || initialEquity <= 0 {
		return res
	}

	dailyEq := make(map[string]float64)
	var dailyOrder []string
	for _, pt := range curve {
		eq := pt.EffectiveEquity
		if eq < 0 {
			eq = 0
		}
		day := pt.Time.UTC().Format("2006-01-02")
		if _, seen := dailyEq[day]; !seen {
			dailyOrder = append(dailyOrder, day)
		}
		dailyEq[day] = eq
	}
	sort.Strings(dailyOrder)
	if len(dailyOrder) < 2 {
		return res
	}

	rets := make([]float64, 0, len(dailyOrder))
	prev := initialEquity
	for _, day := range dailyOrder {
		cur := dailyEq[day]
		if prev > 0 {
			rets = append(rets, (cur-prev)/prev)
		}
		prev = cur
	}

	T := len(rets)
	res.Observations = T
	if T < 2 {
		return res
	}

	mean := 0.0
	for _, r := range rets {
		mean += r
	}
	mean /= float64(T)

	var sumSq float64
	for _, r := range rets {
		d := r - mean
		sumSq += d * d
	}
	std := math.Sqrt(sumSq / float64(T-1))
	if std <= 0 {
		return res
	}

	sr := mean / std
	annScale := math.Sqrt(365.0)
	res.ObservedSharpeAnn = sr * annScale

	var m3, m4 float64
	for _, r := range rets {
		z := (r - mean) / std
		z2 := z * z
		m3 += z * z2
		m4 += z2 * z2
	}
	skew := m3 / float64(T)
	kurt := m4 / float64(T)
	if math.IsNaN(skew) || math.IsInf(skew, 0) {
		skew = 0.0
	}
	if math.IsNaN(kurt) || math.IsInf(kurt, 0) || kurt < 1.0 {
		kurt = 3.0
	}
	res.Skewness = skew
	res.Kurtosis = kurt

	denom := 1.0 - skew*sr + ((kurt-1.0)/4.0)*sr*sr
	if denom < 1e-12 || math.IsNaN(denom) || math.IsInf(denom, 0) {
		denom = 1e-12
	}
	srStd := math.Sqrt(denom / float64(T-1))
	if srStd <= 0 {
		return res
	}

	psr := normCDF(sr / srStd)
	res.PSR = psr
	res.PSRPct = psr * 100.0

	var sr0 float64
	if trials > 1 {
		const eulerGamma = 0.5772156649015329
		z1 := normInvCDF(1.0 - 1.0/float64(trials))
		z2 := normInvCDF(1.0 - 1.0/(float64(trials)*math.E))
		zMax := (1.0-eulerGamma)*z1 + eulerGamma*z2
		sr0 = zMax / math.Sqrt(float64(T-1))
	}
	res.BenchmarkSharpeAnn = sr0 * annScale

	dsr := normCDF((sr - sr0) / srStd)
	res.DSR = dsr
	res.DSRPct = dsr * 100.0
	return res
}

func normCDF(x float64) float64 {
	return 0.5 * math.Erfc(-x/math.Sqrt2)
}

// Acklam's rational approximation for the inverse standard normal CDF.
func normInvCDF(p float64) float64 {
	if p < 1e-12 {
		p = 1e-12
	} else if p > 1.0-1e-12 {
		p = 1.0 - 1e-12
	}

	const (
		a1 = -3.969683028665376e+01
		a2 = 2.209460984245205e+02
		a3 = -2.759285104469687e+02
		a4 = 1.383577518672690e+02
		a5 = -3.066479806614716e+01
		a6 = 2.506628277459239e+00

		b1 = -5.447609879822406e+01
		b2 = 1.615858368580409e+02
		b3 = -1.556989798598866e+02
		b4 = 6.680131188771972e+01
		b5 = -1.328068155288572e+01

		c1 = -7.784894002430293e-03
		c2 = -3.223964580411365e-01
		c3 = -2.400758277161838e+00
		c4 = -2.549732539343734e+00
		c5 = 4.374664141464968e+00
		c6 = 2.938163982698783e+00

		d1 = 7.784695709041462e-03
		d2 = 3.224671290700398e-01
		d3 = 2.445134137142996e+00
		d4 = 3.754408661907416e+00

		pLow  = 0.02425
		pHigh = 1.0 - pLow
	)

	if p < pLow {
		q := math.Sqrt(-2.0 * math.Log(p))
		return (((((c1*q+c2)*q+c3)*q+c4)*q+c5)*q + c6) / ((((d1*q+d2)*q+d3)*q+d4)*q + 1.0)
	}
	if p <= pHigh {
		q := p - 0.5
		r := q * q
		return (((((a1*r+a2)*r+a3)*r+a4)*r+a5)*r + a6) * q / (((((b1*r+b2)*r+b3)*r+b4)*r+b5)*r + 1.0)
	}
	q := math.Sqrt(-2.0 * math.Log(1.0-p))
	return -(((((c1*q+c2)*q+c3)*q+c4)*q+c5)*q + c6) / ((((d1*q+d2)*q+d3)*q+d4)*q + 1.0)
}
