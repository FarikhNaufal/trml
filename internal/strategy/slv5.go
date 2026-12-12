package strategy

import (
	"fmt"
	"math"
	"time"

	"trml/internal/indicator"
	"trml/internal/model"
)

// CanEvaluateStandbySleeve reports whether a conditional standby sleeve (SLV5) is permitted to run
// in the current cycle based on active base positions and idle hours since last base entry.
func CanEvaluateStandbySleeve(
	slv DuoSleeveConfig,
	activeBaseSlots int,
	lastBaseEntryTime, now time.Time,
) (allowed bool, reason string) {
	if !slv.Enabled {
		return false, "SLV5_DISABLED"
	}
	if activeBaseSlots > slv.StandbyMaxBaseSlots {
		return false, "STANDBY_BASE_SLOTS_BUSY"
	}
	if slv.StandbyMinIdle > 0 && !lastBaseEntryTime.IsZero() && now.Sub(lastBaseEntryTime) < slv.StandbyMinIdle {
		return false, "STANDBY_IDLE_WINDOW_NOT_MET"
	}
	return true, ""
}

// EvaluateSLV5Pullback1hShortCandidate evaluates Sleeve 4 (SLV5_PULLBACK1H_S):
// 4H downtrend filter (EMA20 < EMA50, ER20 >= 0.22, non-BULL BTC) + 1H EMA20 pullback rejection SHORT.
func EvaluateSLV5Pullback1hShortCandidate(
	snap model.MarketSnapshot,
	candles1h, candles4h []model.Candle,
	btcRegime BTC4hRegime,
	btcRegimeValid bool,
	listingTime time.Time,
	hasActiveSymbol, isDailyBreached bool,
	cfg EvaluatorConfig,
) DuoCandidate {
	slv := cfg.SLV5
	cand := DuoCandidate{
		Symbol:      snap.Symbol,
		Side:        model.SideShort,
		StrategyID:  StrategyIDSLV5Pullback1hShort,
		FundingRate: snap.FundingRate,
	}
	if !slv.Enabled {
		cand.Reason = "SLV5_DISABLED"
		return cand
	}
	sym1h := candles1h
	if len(sym1h) == 0 {
		sym1h = ResampleCompleted1HourlyStrict(snap.ClosedCandles, cfg.CandleDuration)
	}
	sym4h := candles4h
	if len(sym4h) == 0 {
		sym4h = ResampleCompleted4HourlyStrict(snap.ClosedCandles, cfg.CandleDuration)
	}
	populateCandidateBarMeta(&cand, sym1h)
	if ok, r, sub := evaluateDuoPreGuards(snap, hasActiveSymbol, isDailyBreached, listingTime, cfg.MinListingAgeDays, slv.CooldownMinutes, cfg); !ok {
		cand.Reason = r
		cand.SubReason = sub
		return cand
	}
	if !isFiniteFloat(snap.FundingRate) {
		cand.Reason = "INVALID_FUNDING_RATE"
		return cand
	}
	if !btcRegimeValid {
		cand.Reason = "BTC_4H_REGIME_UNAVAILABLE"
		return cand
	}
	if btcRegime == BTCRegimeBull {
		cand.Reason = "SLV5_BTC_4H_BULL_BLOCKED"
		return cand
	}

	if len(sym4h) < 60 {
		cand.Reason = "INSUFFICIENT_4H_HISTORY"
		return cand
	}
	er20_4h, okER4 := indicator.CalculateEfficiencyRatio(sym4h, 20)
	cand.ER20 = er20_4h
	minER4 := slv.MinER20
	if minER4 <= 0 {
		minER4 = 0.22
	}
	if !okER4 || er20_4h < minER4 {
		cand.Reason = "SLV5_LOW_4H_ER20"
		cand.SubReason = fmt.Sprintf("ER20_4H_%.3f_LT_%.3f", er20_4h, minER4)
		return cand
	}
	e20_4h, okE20_4 := indicator.CalculateEMASafe(sym4h, 20)
	e50_4h, okE50_4 := indicator.CalculateEMASafe(sym4h, 50)
	if !okE20_4 || !okE50_4 || !isFinitePositive(e20_4h) || !isFinitePositive(e50_4h) {
		cand.Reason = "INVALID_4H_EMA"
		return cand
	}
	if e20_4h >= e50_4h || sym4h[len(sym4h)-1].Close >= e20_4h {
		cand.Reason = "SLV5_NO_4H_DOWNTREND"
		return cand
	}

	min1hBars := max(slv.EMATrend+1, max(slv.EMASlow+4, 60))
	if len(sym1h) < min1hBars {
		cand.Reason = "INSUFFICIENT_1H_HISTORY"
		cand.SubReason = fmt.Sprintf("1H_BARS_%d_LT_%d", len(sym1h), min1hBars)
		return cand
	}

	vol24 := RollingQuoteVolumeUSDT(sym1h, 24)
	cand.Vol24hUSDT = vol24
	if slv.MinVolume24hUSDT > 0 && vol24 < slv.MinVolume24hUSDT {
		cand.Reason = "SLV5_LOW_24H_VOLUME"
		cand.SubReason = fmt.Sprintf("VOL24_%.0f_LT_%.0f", vol24, slv.MinVolume24hUSDT)
		return cand
	}

	last := len(sym1h) - 1
	b := sym1h[last]
	pb := sym1h[last-1]

	atr14, okATR := indicator.CalculateATRSafe(sym1h, 14)
	if !okATR || !isFinitePositive(atr14) || !isFinitePositive(b.Close) {
		cand.Reason = "INVALID_1H_ATR"
		return cand
	}
	natr := atr14 / b.Close
	if natr < 0.004 || natr > 0.055 {
		cand.Reason = "SLV5_NATR_OUT_OF_RANGE"
		cand.SubReason = fmt.Sprintf("NATR_%.4f", natr)
		return cand
	}

	rvol20 := indicator.CalculateVolumeRatio(sym1h, 20)
	if slv.MinRVOL20 > 0 && rvol20 < slv.MinRVOL20 {
		cand.Reason = "SLV5_LOW_RVOL20"
		cand.SubReason = fmt.Sprintf("RVOL20_%.2f_LT_%.2f", rvol20, slv.MinRVOL20)
		return cand
	}

	ema20Tail, ok20 := calculateEMASeriesTail(sym1h, slv.EMAFast, 4)
	ema50Tail, ok50 := calculateEMASeriesTail(sym1h, slv.EMASlow, 4)
	if !ok20 || !ok50 {
		cand.Reason = "INVALID_1H_EMA"
		return cand
	}
	cand.ATR14 = atr14
	cand.EMAFast = ema20Tail[3]
	cand.EMASlow = ema50Tail[3]
	cand.EMATrend = e50_4h

	if ema20Tail[3] >= ema50Tail[3] {
		cand.Reason = "SLV5_NO_1H_DOWNTREND"
		return cand
	}

	touched := false
	held50 := true
	maxHi := b.High
	for i := 0; i < 3; i++ {
		barK := sym1h[last-3+i]
		if barK.High >= ema20Tail[i]*0.998 {
			touched = true
		}
		if barK.Close > ema50Tail[i] {
			held50 = false
		}
		if barK.High > maxHi {
			maxHi = barK.High
		}
	}
	if !(touched && held50 && b.Close < pb.Low && b.Close < ema20Tail[3] && b.Close < b.Open) {
		cand.Reason = "SLV5_NO_1H_PULLBACK_BREAK"
		return cand
	}

	slFloorATR := slv.SLATRMultiplier
	if slFloorATR <= 0 {
		slFloorATR = 1.3
	}
	slDist := math.Max(slFloorATR*atr14, math.Min(3.0*atr14, (maxHi-b.Close)+0.4*atr14))
	cand.SLATRMultiplierOverride = slDist / atr14
	cand.Score = er20_4h * rvol20
	cand.Approved = true
	cand.Reason = "SIGNAL_APPROVED"
	cand.SubReason = fmt.Sprintf("1H_PULLBACK_SHORT_ER4_%.2f_RVOL_%.2f", er20_4h, rvol20)
	return cand
}
