package strategy

import (
	"fmt"
	"math"
	"time"

	"trml/internal/indicator"
	"trml/internal/model"
)

// EvaluateSLV3ShortCandidate evaluates Sleeve 2 (SLV3_TREND2H_S): 2h Short EMA12/36 cross below EMA200,
// $25M+ 24h volume, 180d+ listing age, ER20 >= 0.25, no BTC block, Limit@Close TTL 4h, and SL <= 8% guard.
func EvaluateSLV3ShortCandidate(
	snap model.MarketSnapshot,
	candles2h []model.Candle,
	listingTime time.Time,
	hasActiveSymbol, isDailyBreached bool,
	cfg EvaluatorConfig,
) DuoCandidate {
	slv := cfg.SLV3
	cand := DuoCandidate{
		Symbol:      snap.Symbol,
		Side:        model.SideShort,
		StrategyID:  StrategyIDSLV3Trend2hShort,
		FundingRate: snap.FundingRate,
	}
	if !slv.Enabled {
		cand.Reason = "SLV3_DISABLED"
		return cand
	}
	sym2h := candles2h
	if len(sym2h) == 0 {
		sym2h = ResampleCompleted2HourlyStrict(snap.ClosedCandles, cfg.CandleDuration)
	}
	populateCandidateBarMeta(&cand, sym2h)
	if ok, r, sub := evaluateDuoPreGuards(snap, hasActiveSymbol, isDailyBreached, listingTime, cfg.MinListingAgeDays, slv.CooldownMinutes, cfg); !ok {
		cand.Reason = r
		cand.SubReason = sub
		return cand
	}

	minBars := max(slv.EMATrend+1, max(slv.EMASlow+2, 42))
	if len(sym2h) < minBars {
		cand.Reason = "INSUFFICIENT_2H_HISTORY"
		cand.SubReason = fmt.Sprintf("2H_BARS_%d_LT_%d", len(sym2h), minBars)
		return cand
	}

	vol24 := RollingQuoteVolumeUSDT(sym2h, 12)
	cand.Vol24hUSDT = vol24
	if slv.MinVolume24hUSDT > 0 && vol24 < slv.MinVolume24hUSDT {
		cand.Reason = "SLV3_LOW_24H_VOLUME"
		cand.SubReason = fmt.Sprintf("VOL24_%.0f_LT_%.0f", vol24, slv.MinVolume24hUSDT)
		return cand
	}

	er20, okER := indicator.CalculateEfficiencyRatio(sym2h, 20)
	cand.ER20 = er20
	if !okER || er20 < slv.MinER20 {
		cand.Reason = "SLV3_LOW_ER20"
		cand.SubReason = fmt.Sprintf("ER20_%.3f_LT_%.3f", er20, slv.MinER20)
		return cand
	}

	atr14, okATR := indicator.CalculateATRSafe(sym2h, 14)
	if !okATR || !isFinitePositive(atr14) {
		cand.Reason = "INVALID_2H_ATR"
		return cand
	}
	prevF, currF, okF := calculateEMALastTwo(sym2h, slv.EMAFast)
	prevS, currS, okS := calculateEMALastTwo(sym2h, slv.EMASlow)
	e200, ok200 := indicator.CalculateEMASafe(sym2h, slv.EMATrend)
	if !okF || !okS || !ok200 || !isFinitePositive(e200) {
		cand.Reason = "INVALID_2H_EMA"
		return cand
	}
	cand.ATR14 = atr14
	cand.EMAFast = currF
	cand.EMASlow = currS
	cand.EMATrend = e200

	crossed := prevF >= prevS && currF < currS && cand.Close < e200
	isReentry := false
	if !crossed {
		last := len(sym2h) - 1
		if slv.ReentryExtremeBars > 0 && last >= slv.ReentryExtremeBars && currF < currS && cand.Close < e200 && !snap.LastExitTime.IsZero() {
			if epStart, okEp := findCurrentEMAEpisodeOpenTime(sym2h, slv.EMAFast, slv.EMASlow, false); okEp && !snap.LastExitTime.Before(epStart) {
				prevLo := math.Inf(1)
				for k := last - slv.ReentryExtremeBars; k < last; k++ {
					if sym2h[k].Low > 0 && sym2h[k].Low < prevLo {
						prevLo = sym2h[k].Low
					}
				}
				if !math.IsInf(prevLo, 1) && cand.Close < prevLo {
					isReentry = true
				}
			}
		}
		if !isReentry {
			cand.Reason = "SLV3_NO_2H_EMA_CROSS"
			return cand
		}
	}
	if !isFiniteFloat(snap.FundingRate) {
		cand.Reason = "INVALID_FUNDING_RATE"
		return cand
	}
	if slv.MinShortFundingRate < 0 && slv.MinShortFundingRate > -0.9 && snap.FundingRate < slv.MinShortFundingRate {
		cand.Reason = "SLV3_SHORT_FUNDING_TOO_NEGATIVE"
		return cand
	}

	rvol20 := indicator.CalculateVolumeRatio(sym2h, 20)
	cand.Score = math.Log10(math.Max(1.0, vol24)) * math.Max(1.0, rvol20)
	cand.Approved = true
	cand.Reason = "SIGNAL_APPROVED"
	if isReentry {
		cand.SubReason = fmt.Sprintf("2H_REENTRY_LOW%d_SCORE_%.2f", slv.ReentryExtremeBars, cand.Score)
	} else {
		cand.SubReason = fmt.Sprintf("2H_EMA_CROSS_SHORT_SCORE_%.2f", cand.Score)
	}
	return cand
}
