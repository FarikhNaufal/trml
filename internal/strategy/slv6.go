package strategy

import (
	"fmt"
	"math"
	"time"

	"github.com/shopspring/decimal"
	"trml/internal/indicator"
	"trml/internal/model"
)

// SLV6BarAction identifies the causal 8h bar-close management action for an open SLV6_H8TREND_L position.
type SLV6BarAction int

const (
	// SLV6ActionNone keeps the open SLV6 position untouched at this 8h close.
	SLV6ActionNone SLV6BarAction = iota
	// SLV6ActionExit schedules/triggers an immediate exit due to 8h Donchian-10 low or EMA50 breakdown.
	SLV6ActionExit
	// SLV6ActionTrailSL tightens the protective stop monotonically toward Close - 3.0 * ATR14(8h).
	SLV6ActionTrailSL
)

// SLV6BarManagementDecision is the deterministic output of EvaluateSLV6BarManagement.
type SLV6BarManagementDecision struct {
	Action      SLV6BarAction
	ExitReason  string
	CandidateSL float64
}

// EvaluateSLV6H8TrendLongCandidate evaluates Companion Sleeve 5 (SLV6_H8TREND_L):
// 8h Long slow-trend breakout (EMA20 > EMA50, Close > Donchian20High, ER20 >= 0.25, Vol24h >= $25M,
// MinNotional <= $10, BTC 1d Close > EMA50_1d, Market entry, 2.0*ATR14 SL clamped [2.5%, 10.0%]).
func EvaluateSLV6H8TrendLongCandidate(
	snap model.MarketSnapshot,
	candles8h []model.Candle,
	btc1dBull, btc1dValid bool,
	btc1dEMA50 float64,
	listingTime time.Time,
	hasActiveSymbol, isDailyBreached bool,
	cfg EvaluatorConfig,
) DuoCandidate {
	slv := cfg.SLV6
	cand := DuoCandidate{
		Symbol:      snap.Symbol,
		Side:        model.SideLong,
		StrategyID:  StrategyIDSLV6H8TrendLong,
		FundingRate: snap.FundingRate,
	}
	if !slv.Enabled {
		cand.Reason = "SLV6_DISABLED"
		return cand
	}

	sym8h := candles8h
	if len(sym8h) == 0 {
		sym8h = ResampleCompleted8HourlyStrict(snap.ClosedCandles, cfg.CandleDuration)
	}
	populateCandidateBarMeta(&cand, sym8h)

	if ok, r, sub := evaluateDuoPreGuards(snap, hasActiveSymbol, isDailyBreached, listingTime, cfg.MinListingAgeDays, slv.CooldownMinutes, cfg); !ok {
		cand.Reason = r
		cand.SubReason = sub
		return cand
	}

	if slv.MaxMinNotionalUSDT > 0 && snap.Filter.MinNotional.GreaterThan(decimal.NewFromFloat(slv.MaxMinNotionalUSDT)) {
		cand.Reason = "SLV6_MIN_NOTIONAL_EXCEEDED"
		cand.SubReason = fmt.Sprintf("MIN_NOTIONAL_%s_GT_%.2f", snap.Filter.MinNotional.String(), slv.MaxMinNotionalUSDT)
		return cand
	}

	if !btc1dValid {
		cand.Reason = "BTC_1D_TREND_UNAVAILABLE"
		return cand
	}
	if !btc1dBull {
		cand.Reason = "SLV6_BTC_1D_BELOW_EMA50"
		return cand
	}

	emaFastPeriod := slv.EMAFast
	if emaFastPeriod <= 0 {
		emaFastPeriod = 20
	}
	emaSlowPeriod := slv.EMASlow
	if emaSlowPeriod <= emaFastPeriod {
		emaSlowPeriod = 50
	}
	hiLook := slv.HighLookback
	if hiLook <= 0 {
		hiLook = 20
	}
	minBars := max(emaSlowPeriod+1, hiLook+1)
	if len(sym8h) < minBars {
		cand.Reason = "INSUFFICIENT_8H_HISTORY"
		cand.SubReason = fmt.Sprintf("8H_BARS_%d_LT_%d", len(sym8h), minBars)
		return cand
	}

	last := len(sym8h) - 1
	cur := sym8h[last]
	if cur.OpenTime.Sub(sym8h[last-hiLook].OpenTime) != time.Duration(hiLook)*8*time.Hour {
		cand.Reason = "INSUFFICIENT_8H_CONTIGUOUS_HISTORY"
		return cand
	}

	vol24 := RollingQuoteVolumeUSDT(sym8h, 3)
	cand.Vol24hUSDT = vol24
	if slv.MinVolume24hUSDT > 0 && vol24 < slv.MinVolume24hUSDT {
		cand.Reason = "SLV6_LOW_24H_VOLUME"
		cand.SubReason = fmt.Sprintf("VOL24_%.0f_LT_%.0f", vol24, slv.MinVolume24hUSDT)
		return cand
	}

	er20, okER := indicator.CalculateEfficiencyRatio(sym8h, 20)
	cand.ER20 = er20
	if !okER || er20 < slv.MinER20 {
		cand.Reason = "SLV6_LOW_ER20"
		cand.SubReason = fmt.Sprintf("ER20_%.3f_LT_%.3f", er20, slv.MinER20)
		return cand
	}

	emaFast, okFast := indicator.CalculateEMASafe(sym8h, emaFastPeriod)
	emaSlow, okSlow := indicator.CalculateEMASafe(sym8h, emaSlowPeriod)
	if !okFast || !okSlow || !isFinitePositive(emaFast) || !isFinitePositive(emaSlow) {
		cand.Reason = "INVALID_8H_EMA"
		return cand
	}
	atr14, okATR := indicator.CalculateATRSafe(sym8h, 14)
	if !okATR || !isFinitePositive(atr14) {
		cand.Reason = "INVALID_8H_ATR"
		return cand
	}
	cand.EMAFast = emaFast
	cand.EMASlow = emaSlow
	cand.ATR14 = atr14
	cand.EMATrend = btc1dEMA50

	if emaFast <= emaSlow {
		cand.Reason = "SLV6_NO_8H_UPTREND"
		return cand
	}

	donchHigh := sym8h[last-hiLook].High
	for k := last - hiLook + 1; k < last; k++ {
		if sym8h[k].High > donchHigh {
			donchHigh = sym8h[k].High
		}
	}
	if !isFinitePositive(donchHigh) || cur.Close <= donchHigh {
		cand.Reason = "SLV6_NO_HIGH_BREAK"
		return cand
	}

	if !isFiniteFloat(snap.FundingRate) {
		cand.Reason = "INVALID_FUNDING_RATE"
		return cand
	}
	if slv.MaxLongFundingRate > 0 && slv.MaxLongFundingRate < 0.9 && snap.FundingRate > slv.MaxLongFundingRate {
		cand.Reason = "SLV6_LONG_FUNDING_CAPPED"
		return cand
	}

	score := cur.Close/emaSlow - 1.0
	if math.IsNaN(score) || math.IsInf(score, 0) {
		cand.Reason = "INVALID_8H_SCORE"
		return cand
	}
	cand.Score = score
	cand.Approved = true
	cand.Reason = "SIGNAL_APPROVED"
	cand.SubReason = fmt.Sprintf("H8L_ER_%.2f_EXT_%.3f", er20, score)
	return cand
}

// EvaluateSLV6BarManagement evaluates causal 8h bar-close exit and trailing stop updates for an active SLV6 position.
// Priority order (Long): 1) Close < Donch10Low -> H8_DONCH10_EXIT, 2) Close < EMA50 -> H8_EMA50_EXIT,
// 3) Trailing SL toward Close - 3.0*ATR14 when strictly tighter than currentSL.
func EvaluateSLV6BarManagement(
	side model.Side,
	currentSL float64,
	bars8h []model.Candle,
	expectedBarOpen time.Time,
	slv DuoSleeveConfig,
) SLV6BarManagementDecision {
	if side != model.SideLong {
		return SLV6BarManagementDecision{Action: SLV6ActionNone}
	}
	exitLook := slv.ExitLookback
	if exitLook <= 0 {
		exitLook = 10
	}
	emaExitPeriod := slv.EMASlow
	if emaExitPeriod <= 0 {
		emaExitPeriod = 50
	}
	minBars := max(emaExitPeriod+1, exitLook+1)
	if len(bars8h) < minBars {
		return SLV6BarManagementDecision{Action: SLV6ActionNone}
	}
	last := len(bars8h) - 1
	cur := bars8h[last]
	if !expectedBarOpen.IsZero() && !cur.OpenTime.Equal(expectedBarOpen) {
		return SLV6BarManagementDecision{Action: SLV6ActionNone}
	}
	if cur.OpenTime.Sub(bars8h[last-exitLook].OpenTime) != time.Duration(exitLook)*8*time.Hour {
		return SLV6BarManagementDecision{Action: SLV6ActionNone}
	}

	donchLow := bars8h[last-exitLook].Low
	for k := last - exitLook + 1; k < last; k++ {
		if bars8h[k].Low < donchLow {
			donchLow = bars8h[k].Low
		}
	}
	if isFinitePositive(donchLow) && cur.Close < donchLow {
		return SLV6BarManagementDecision{
			Action:     SLV6ActionExit,
			ExitReason: "H8_DONCH10_EXIT",
		}
	}

	ema50, ok50 := indicator.CalculateEMASafe(bars8h, emaExitPeriod)
	if ok50 && isFinitePositive(ema50) && cur.Close < ema50 {
		return SLV6BarManagementDecision{
			Action:     SLV6ActionExit,
			ExitReason: "H8_EMA50_EXIT",
		}
	}

	trailMult := slv.TrailingDistanceATR
	if trailMult <= 0 {
		trailMult = 3.0
	}
	atr14, okATR := indicator.CalculateATRSafe(bars8h, 14)
	if okATR && isFinitePositive(atr14) {
		candSL := cur.Close - trailMult*atr14
		if isFinitePositive(candSL) && candSL < cur.Close && candSL > currentSL {
			return SLV6BarManagementDecision{
				Action:      SLV6ActionTrailSL,
				CandidateSL: candSL,
			}
		}
	}
	return SLV6BarManagementDecision{Action: SLV6ActionNone}
}
