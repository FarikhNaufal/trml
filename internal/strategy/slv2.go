package strategy

import (
	"fmt"
	"math"
	"time"

	"trml/internal/indicator"
	"trml/internal/model"
)

// EvaluateSLV2LongCandidate evaluates Sleeve 1 (SLV2_CTA4H_L_100M): 4h Long EMA12/36 cross above EMA200,
// $100M+ 24h volume, 180d+ listing age, ER20 >= 0.20, non-BEAR BTC 4h regime, and SL <= 8% guard.
func EvaluateSLV2LongCandidate(
	snap model.MarketSnapshot,
	candles4h []model.Candle,
	btcRegime BTC4hRegime,
	btcRegimeValid bool,
	listingTime time.Time,
	hasActiveSymbol, isDailyBreached bool,
	cfg EvaluatorConfig,
) DuoCandidate {
	slv := cfg.SLV2
	cand := DuoCandidate{
		Symbol:      snap.Symbol,
		Side:        model.SideLong,
		StrategyID:  StrategyIDSLV2CTA4hLong,
		FundingRate: snap.FundingRate,
	}
	if !slv.Enabled {
		cand.Reason = "SLV2_DISABLED"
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

	minBars := max(slv.EMATrend+1, max(slv.EMASlow+2, 42))
	if len(sym4h) < minBars {
		cand.Reason = "INSUFFICIENT_4H_HISTORY"
		cand.SubReason = fmt.Sprintf("4H_BARS_%d_LT_%d", len(sym4h), minBars)
		return cand
	}

	vol24 := RollingQuoteVolumeUSDT(sym4h, 6)
	cand.Vol24hUSDT = vol24
	if slv.MinVolume24hUSDT > 0 && vol24 < slv.MinVolume24hUSDT {
		cand.Reason = "SLV2_LOW_24H_VOLUME"
		cand.SubReason = fmt.Sprintf("VOL24_%.0f_LT_%.0f", vol24, slv.MinVolume24hUSDT)
		return cand
	}

	er20, okER := indicator.CalculateEfficiencyRatio(sym4h, 20)
	cand.ER20 = er20
	if !okER || er20 < slv.MinER20 {
		cand.Reason = "SLV2_LOW_ER20"
		cand.SubReason = fmt.Sprintf("ER20_%.3f_LT_%.3f", er20, slv.MinER20)
		return cand
	}

	atr14, okATR := indicator.CalculateATRSafe(sym4h, 14)
	if !okATR || !isFinitePositive(atr14) {
		cand.Reason = "INVALID_4H_ATR"
		return cand
	}
	prevF, currF, okF := calculateEMALastTwo(sym4h, slv.EMAFast)
	prevS, currS, okS := calculateEMALastTwo(sym4h, slv.EMASlow)
	e200, ok200 := indicator.CalculateEMASafe(sym4h, slv.EMATrend)
	if !okF || !okS || !ok200 || !isFinitePositive(e200) {
		cand.Reason = "INVALID_4H_EMA"
		return cand
	}
	cand.ATR14 = atr14
	cand.EMAFast = currF
	cand.EMASlow = currS
	cand.EMATrend = e200

	crossed := prevF <= prevS && currF > currS && cand.Close > e200
	isReentry := false
	if !crossed {
		last := len(sym4h) - 1
		if slv.ReentryExtremeBars > 0 && last >= slv.ReentryExtremeBars && currF > currS && cand.Close > e200 && !snap.LastExitTime.IsZero() {
			if epStart, okEp := findCurrentEMAEpisodeOpenTime(sym4h, slv.EMAFast, slv.EMASlow, true); okEp && !snap.LastExitTime.Before(epStart) {
				prevHi := 0.0
				for k := last - slv.ReentryExtremeBars; k < last; k++ {
					if sym4h[k].High > prevHi {
						prevHi = sym4h[k].High
					}
				}
				if prevHi > 0 && cand.Close > prevHi {
					isReentry = true
				}
			}
		}
		if !isReentry {
			cand.Reason = "SLV2_NO_4H_EMA_CROSS"
			return cand
		}
	}
	if !isFiniteFloat(snap.FundingRate) {
		cand.Reason = "INVALID_FUNDING_RATE"
		return cand
	}
	if slv.MaxLongFundingRate > 0 && slv.MaxLongFundingRate < 0.9 && snap.FundingRate > slv.MaxLongFundingRate {
		cand.Reason = "SLV2_LONG_FUNDING_CAPPED"
		return cand
	}

	rvol20 := indicator.CalculateVolumeRatio(sym4h, 20)
	cand.Score = math.Log10(math.Max(1.0, vol24)) * math.Max(1.0, rvol20)
	cand.Approved = true
	cand.Reason = "SIGNAL_APPROVED"
	if isReentry {
		cand.SubReason = fmt.Sprintf("4H_REENTRY_HIGH%d_SCORE_%.2f", slv.ReentryExtremeBars, cand.Score)
	} else {
		cand.SubReason = fmt.Sprintf("4H_EMA_CROSS_LONG_SCORE_%.2f", cand.Score)
	}
	return cand
}
