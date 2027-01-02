package strategy

import (
	"fmt"
	"math"
	"time"

	"github.com/shopspring/decimal"
	"trml/internal/indicator"
	"trml/internal/model"
)

// SLV7BarAction identifies the causal 8h bar-close management action for an open SLV7_IDIO8H_S position.
type SLV7BarAction int

const (
	// SLV7ActionNone keeps the open SLV7 position untouched at this 8h close.
	SLV7ActionNone SLV7BarAction = iota
	// SLV7ActionExit schedules/triggers an immediate exit due to ALT/BTC ratio or USD EMA50 breakdown invalidation.
	SLV7ActionExit
	// SLV7ActionTrailSL tightens the protective stop monotonically downward toward Close + 3.0 * ATR14(8h).
	SLV7ActionTrailSL
)

// SLV7BarManagementDecision is the deterministic output of EvaluateSLV7BarManagement.
type SLV7BarManagementDecision struct {
	Action      SLV7BarAction
	ExitReason  string
	CandidateSL float64
}

// IndexCandlesByOpen maps candle OpenTime (UnixMilli) to candle for O(1) cross-symbol ratio alignment.
func IndexCandlesByOpen(bars []model.Candle) map[int64]model.Candle {
	m := make(map[int64]model.Candle, len(bars))
	for _, b := range bars {
		if b.Close > 0 {
			m[b.OpenTime.UnixMilli()] = b
		}
	}
	return m
}

// BuildAlignedRatioCandlesMap constructs ALT/BTC ratio candles aligned strictly on bar OpenTime
// using a precomputed benchmark index map.
func BuildAlignedRatioCandlesMap(altBars []model.Candle, btcByOpen map[int64]model.Candle) []model.Candle {
	if len(altBars) == 0 || len(btcByOpen) == 0 {
		return nil
	}
	out := make([]model.Candle, 0, len(altBars))
	for _, a := range altBars {
		if a.Close <= 0 {
			continue
		}
		b, ok := btcByOpen[a.OpenTime.UnixMilli()]
		if !ok || b.Close <= 0 {
			continue
		}
		rc := a.Close / b.Close
		ro := rc
		if a.Open > 0 && b.Open > 0 {
			ro = a.Open / b.Open
		}
		out = append(out, model.Candle{
			OpenTime:        a.OpenTime,
			CloseTime:       a.CloseTime,
			Open:            ro,
			High:            rc,
			Low:             rc,
			Close:           rc,
			VolumeBase:      a.VolumeBase,
			QuoteVolumeUSDT: a.QuoteVolumeUSDT,
		})
	}
	return out
}

// BuildAlignedRatioCandles constructs ALT/BTC ratio candles aligned strictly on bar OpenTime.
func BuildAlignedRatioCandles(altBars, btcBars []model.Candle) []model.Candle {
	return BuildAlignedRatioCandlesMap(altBars, IndexCandlesByOpen(btcBars))
}

// EvaluateSLV7Idio8hShortCandidate evaluates Companion Sleeve SLV7_IDIO8H_S:
// 8h Short idiosyncratic ALT/BTC relative-weakness breakdown
// (EMA20_ratio < EMA50_ratio, Close_ratio < Donch20Low_ratio, ER20_ratio >= 0.25,
// Close_USD < EMA20_USD, Vol24h >= $25M, MinNotional <= $10, Funding >= -0.0005,
// 2.0*ATR14 SL clamped [2.5%, 10.0%]).
func EvaluateSLV7Idio8hShortCandidate(
	snap model.MarketSnapshot,
	candles8h, btcCandles8h []model.Candle,
	btc8hByOpen map[int64]model.Candle,
	listingTime time.Time,
	hasActiveSymbol, isDailyBreached bool,
	cfg EvaluatorConfig,
) DuoCandidate {
	slv := cfg.SLV7
	cand := DuoCandidate{
		Symbol:      snap.Symbol,
		Side:        model.SideShort,
		StrategyID:  StrategyIDSLV7Idio8hShort,
		FundingRate: snap.FundingRate,
	}
	if !slv.Enabled {
		cand.Reason = "SLV7_DISABLED"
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
		cand.Reason = "SLV7_MIN_NOTIONAL_EXCEEDED"
		cand.SubReason = fmt.Sprintf("MIN_NOTIONAL_%s_GT_%.2f", snap.Filter.MinNotional.String(), slv.MaxMinNotionalUSDT)
		return cand
	}

	if len(btcCandles8h) == 0 {
		cand.Reason = "SLV7_BTC_8H_UNAVAILABLE"
		return cand
	}
	if btc8hByOpen == nil {
		btc8hByOpen = IndexCandlesByOpen(btcCandles8h)
	}

	emaFastPeriod := slv.EMAFast
	if emaFastPeriod <= 0 {
		emaFastPeriod = 20
	}
	emaSlowPeriod := slv.EMASlow
	if emaSlowPeriod <= emaFastPeriod {
		emaSlowPeriod = 50
	}
	lookback := slv.HighLookback
	if lookback <= 0 {
		lookback = 20
	}
	minBars := max(emaSlowPeriod+1, lookback+1)
	if len(sym8h) < minBars {
		cand.Reason = "INSUFFICIENT_8H_HISTORY"
		cand.SubReason = fmt.Sprintf("8H_BARS_%d_LT_%d", len(sym8h), minBars)
		return cand
	}

	lastAlt := sym8h[len(sym8h)-1]
	lastBTC := btcCandles8h[len(btcCandles8h)-1]
	if !lastAlt.OpenTime.Equal(lastBTC.OpenTime) || !isFinitePositive(lastAlt.Close) {
		cand.Reason = "SLV7_UNALIGNED_BTC_8H_BAR"
		return cand
	}

	vol24 := RollingQuoteVolumeUSDT(sym8h, 3)
	cand.Vol24hUSDT = vol24
	if slv.MinVolume24hUSDT > 0 && vol24 < slv.MinVolume24hUSDT {
		cand.Reason = "SLV7_LOW_24H_VOLUME"
		cand.SubReason = fmt.Sprintf("VOL24_%.0f_LT_%.0f", vol24, slv.MinVolume24hUSDT)
		return cand
	}

	ratioBars := BuildAlignedRatioCandlesMap(sym8h, btc8hByOpen)
	if len(ratioBars) < minBars {
		cand.Reason = "SLV7_INSUFFICIENT_RATIO_BARS"
		cand.SubReason = fmt.Sprintf("RATIO_BARS_%d_LT_%d", len(ratioBars), minBars)
		return cand
	}
	lastR := len(ratioBars) - 1
	if ratioBars[lastR].OpenTime.Sub(ratioBars[lastR-lookback].OpenTime) != time.Duration(lookback)*8*time.Hour {
		cand.Reason = "SLV7_NONCONTIGUOUS_RATIO"
		return cand
	}

	er20R, okER := indicator.CalculateEfficiencyRatio(ratioBars, 20)
	cand.ER20 = er20R
	if !okER || er20R < slv.MinER20 {
		cand.Reason = "SLV7_LOW_ER20_RATIO"
		cand.SubReason = fmt.Sprintf("ER20R_%.3f_LT_%.3f", er20R, slv.MinER20)
		return cand
	}

	emaFastR, okFR := indicator.CalculateEMASafe(ratioBars, emaFastPeriod)
	emaSlowR, okSR := indicator.CalculateEMASafe(ratioBars, emaSlowPeriod)
	if !okFR || !okSR || !isFinitePositive(emaFastR) || !isFinitePositive(emaSlowR) {
		cand.Reason = "SLV7_INVALID_RATIO_EMA"
		return cand
	}
	ema20USD, okU20 := indicator.CalculateEMASafe(sym8h, emaFastPeriod)
	ema50USD, okU50 := indicator.CalculateEMASafe(sym8h, emaSlowPeriod)
	if !okU20 || !isFinitePositive(ema20USD) {
		cand.Reason = "SLV7_INVALID_USD_EMA"
		return cand
	}
	atr14, okATR := indicator.CalculateATRSafe(sym8h, 14)
	if !okATR || !isFinitePositive(atr14) {
		cand.Reason = "INVALID_8H_ATR"
		return cand
	}
	cand.EMAFast = ema20USD
	if okU50 && isFinitePositive(ema50USD) {
		cand.EMASlow = ema50USD
	}
	cand.EMATrend = ema20USD
	cand.ATR14 = atr14

	if emaFastR >= emaSlowR {
		cand.Reason = "SLV7_NO_RATIO_DOWNTREND"
		return cand
	}

	curR := ratioBars[lastR].Close
	loR := ratioBars[lastR-lookback].Close
	for k := lastR - lookback + 1; k < lastR; k++ {
		if ratioBars[k].Close < loR {
			loR = ratioBars[k].Close
		}
	}
	if !isFinitePositive(loR) || curR >= loR {
		cand.Reason = "SLV7_NO_RATIO_LOW_BREAK"
		return cand
	}

	if lastAlt.Close >= ema20USD {
		cand.Reason = "SLV7_NO_USD_EMA20_CONFIRM"
		return cand
	}

	if !isFiniteFloat(snap.FundingRate) {
		cand.Reason = "INVALID_FUNDING_RATE"
		return cand
	}
	if slv.MinShortFundingRate < 0 && slv.MinShortFundingRate > -0.9 && snap.FundingRate < slv.MinShortFundingRate {
		cand.Reason = "SLV7_SHORT_FUNDING_TOO_NEG"
		return cand
	}

	extR := math.Abs(curR/emaSlowR - 1.0)
	score := extR * er20R
	if math.IsNaN(score) || math.IsInf(score, 0) {
		cand.Reason = "INVALID_8H_SCORE"
		return cand
	}
	cand.Score = score
	cand.Approved = true
	cand.Reason = "SIGNAL_APPROVED"
	cand.SubReason = fmt.Sprintf("I8S_ER_%.2f_EXT_%.3f", er20R, extR)
	return cand
}

// EvaluateSLV7BarManagement evaluates causal 8h bar-close exit and monotonic trailing stop updates
// for an active SLV7_IDIO8H_S short position.
// Priority order:
// 1) Close_ratio > Donch10High_ratio -> IDIO8H_RATIO_DONCH10_EXIT
// 2) Close_ratio > EMA50_ratio       -> IDIO8H_RATIO_EMA50_EXIT
// 3) Close_USD   > EMA50_USD         -> IDIO8H_USD_EMA50_EXIT
// 4) Trailing SL toward Close_USD + 3.0*ATR14 when strictly tighter (< currentSL).
func EvaluateSLV7BarManagement(
	side model.Side,
	currentSL float64,
	altBars8h, btcBars8h []model.Candle,
	btc8hByOpen map[int64]model.Candle,
	expectedBarOpen time.Time,
	slv DuoSleeveConfig,
) SLV7BarManagementDecision {
	if side != model.SideShort {
		return SLV7BarManagementDecision{Action: SLV7ActionNone}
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
	if len(altBars8h) < minBars || len(btcBars8h) < minBars {
		return SLV7BarManagementDecision{Action: SLV7ActionNone}
	}
	lastAlt := altBars8h[len(altBars8h)-1]
	lastBTC := btcBars8h[len(btcBars8h)-1]
	if !expectedBarOpen.IsZero() && (!lastAlt.OpenTime.Equal(expectedBarOpen) || !lastBTC.OpenTime.Equal(expectedBarOpen)) {
		return SLV7BarManagementDecision{Action: SLV7ActionNone}
	}
	if btc8hByOpen == nil {
		btc8hByOpen = IndexCandlesByOpen(btcBars8h)
	}
	ratioBars := BuildAlignedRatioCandlesMap(altBars8h, btc8hByOpen)
	if len(ratioBars) < minBars {
		return SLV7BarManagementDecision{Action: SLV7ActionNone}
	}
	lastR := len(ratioBars) - 1
	if ratioBars[lastR].OpenTime.Sub(ratioBars[lastR-exitLook].OpenTime) != time.Duration(exitLook)*8*time.Hour {
		return SLV7BarManagementDecision{Action: SLV7ActionNone}
	}

	curR := ratioBars[lastR].Close
	hiR := ratioBars[lastR-exitLook].Close
	for k := lastR - exitLook + 1; k < lastR; k++ {
		if ratioBars[k].Close > hiR {
			hiR = ratioBars[k].Close
		}
	}
	if isFinitePositive(hiR) && curR > hiR {
		return SLV7BarManagementDecision{
			Action:     SLV7ActionExit,
			ExitReason: "IDIO8H_RATIO_DONCH10_EXIT",
		}
	}

	ema50R, ok50R := indicator.CalculateEMASafe(ratioBars, emaExitPeriod)
	if ok50R && isFinitePositive(ema50R) && curR > ema50R {
		return SLV7BarManagementDecision{
			Action:     SLV7ActionExit,
			ExitReason: "IDIO8H_RATIO_EMA50_EXIT",
		}
	}

	ema50U, ok50U := indicator.CalculateEMASafe(altBars8h, emaExitPeriod)
	if ok50U && isFinitePositive(ema50U) && lastAlt.Close > ema50U {
		return SLV7BarManagementDecision{
			Action:     SLV7ActionExit,
			ExitReason: "IDIO8H_USD_EMA50_EXIT",
		}
	}

	trailMult := slv.TrailingDistanceATR
	if trailMult <= 0 {
		trailMult = 3.0
	}
	atr14, okATR := indicator.CalculateATRSafe(altBars8h, 14)
	if okATR && isFinitePositive(atr14) {
		candSL := lastAlt.Close + trailMult*atr14
		if isFinitePositive(candSL) && candSL > lastAlt.Close && (currentSL <= 0 || candSL < currentSL) {
			return SLV7BarManagementDecision{
				Action:      SLV7ActionTrailSL,
				CandidateSL: candSL,
			}
		}
	}
	return SLV7BarManagementDecision{Action: SLV7ActionNone}
}
