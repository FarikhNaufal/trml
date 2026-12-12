package strategy

import (
	"fmt"
	"math"
	"time"

	"trml/internal/indicator"
	"trml/internal/model"
)

// EvaluateSLV4Carry4hLongCandidate evaluates Sleeve 3 (SLV4_CARRY4H_L):
// 4h Negative-Carry Short-Squeeze Breakout: Close > EMA50, Close > High(N prev bars), RVOL20 >= 1.2,
// NormalizeFundingRateTo8h scales a per-settlement funding rate to an 8-hour equivalent.
// When intervalHours is unset (<= 0), the standard 8-hour settlement interval is assumed.
func NormalizeFundingRateTo8h(fundingRate, intervalHours float64) float64 {
	if intervalHours <= 0 || intervalHours == 8.0 {
		return fundingRate
	}
	return fundingRate * (8.0 / intervalHours)
}

// EvaluateSLV4Carry4hLongCandidate evaluates Pod 4 (4h Trend Breakout + Negative Funding Squeeze Long):
// 4h Close > 4h EMA_50, 4h Close > Max(High[-20:-1]), RVOL_20 >= 1.20, Volume24h >= $25M,
// 8h-equivalent funding carry (NormalizeFundingRateTo8h <= MaxLongFundingRate, e.g. -0.0001), Age >= 180d.
func EvaluateSLV4Carry4hLongCandidate(
	snap model.MarketSnapshot,
	candles4h []model.Candle,
	btcRegime BTC4hRegime,
	btcRegimeValid bool,
	listingTime time.Time,
	hasActiveSymbol, isDailyBreached bool,
	cfg EvaluatorConfig,
) DuoCandidate {
	slv := cfg.SLV4
	fr8h := NormalizeFundingRateTo8h(snap.FundingRate, snap.FundingIntervalHours)
	cand := DuoCandidate{
		Symbol:      snap.Symbol,
		Side:        model.SideLong,
		StrategyID:  StrategyIDSLV4Carry4hLong,
		FundingRate: fr8h,
	}
	if !slv.Enabled {
		cand.Reason = "SLV4_DISABLED"
		return cand
	}
	sym4h := candles4h
	if len(sym4h) == 0 {
		sym4h = ResampleCompleted4HourlyStrict(snap.ClosedCandles, cfg.CandleDuration)
	}
	populateCandidateBarMeta(&cand, sym4h)
	if ok, r, sub := evaluateDuoPreGuards(snap, hasActiveSymbol, isDailyBreached, listingTime, cfg.MinListingAgeDays, slv.CooldownMinutes, cfg); !ok {
		cand.Reason = r
		cand.SubReason = sub
		return cand
	}
	if slv.BlockBTC4hBear {
		if !btcRegimeValid {
			cand.Reason = "BTC_4H_REGIME_UNAVAILABLE"
			return cand
		}
		if btcRegime == BTCRegimeBear {
			cand.Reason = "BTC_4H_BEAR_BLOCKED"
			return cand
		}
	}

	hiLook := slv.HighLookback
	if hiLook <= 0 {
		hiLook = 20
	}
	minBars := max(slv.EMATrend+1, max(hiLook+2, 42))
	if len(sym4h) < minBars {
		cand.Reason = "INSUFFICIENT_4H_HISTORY"
		cand.SubReason = fmt.Sprintf("4H_BARS_%d_LT_%d", len(sym4h), minBars)
		return cand
	}

	vol24 := RollingQuoteVolumeUSDT(sym4h, 6)
	cand.Vol24hUSDT = vol24
	if slv.MinVolume24hUSDT > 0 && vol24 < slv.MinVolume24hUSDT {
		cand.Reason = "SLV4_LOW_24H_VOLUME"
		return cand
	}

	rvol20 := indicator.CalculateVolumeRatio(sym4h, 20)
	if slv.MinRVOL20 > 0 && rvol20 < slv.MinRVOL20 {
		cand.Reason = "SLV4_LOW_RVOL20"
		return cand
	}

	last := len(sym4h) - 1

	atr14, okATR := indicator.CalculateATRSafe(sym4h, 14)
	if !okATR || !isFinitePositive(atr14) {
		cand.Reason = "INVALID_4H_ATR"
		return cand
	}
	eTrend, okTrend := indicator.CalculateEMASafe(sym4h, slv.EMATrend)
	if !okTrend || !isFinitePositive(eTrend) {
		cand.Reason = "INVALID_4H_EMA"
		return cand
	}
	cand.ATR14 = atr14
	cand.EMATrend = eTrend

	if cand.Close <= eTrend {
		cand.Reason = "SLV4_BELOW_EMA_TREND"
		return cand
	}
	prevHi := 0.0
	for k := last - hiLook; k < last; k++ {
		if sym4h[k].High > prevHi {
			prevHi = sym4h[k].High
		}
	}
	if prevHi <= 0 || cand.Close <= prevHi {
		cand.Reason = "SLV4_NO_HIGH_BREAK"
		return cand
	}
	if !isFiniteFloat(fr8h) {
		cand.Reason = "INVALID_FUNDING_RATE"
		return cand
	}
	if fr8h > slv.MaxLongFundingRate {
		cand.Reason = "SLV4_FUNDING_NOT_NEGATIVE_ENOUGH"
		return cand
	}

	carryBps := math.Max(0.0, -fr8h*10000.0)
	carryBonus := carryBps * 1.5
	if carryBps > 8.0 {
		carryBonus = 12.0 + (carryBps-8.0)*0.25
	}
	cand.Score = (7.5 + carryBonus) * math.Max(1.0, rvol20)
	cand.Approved = true
	cand.Reason = "SIGNAL_APPROVED"
	cand.SubReason = fmt.Sprintf("4H_CARRY_SQUEEZE_FR8H_%.5f_SCORE_%.2f", fr8h, cand.Score)
	return cand
}
