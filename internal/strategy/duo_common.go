package strategy

import (
	"fmt"
	"time"

	"github.com/shopspring/decimal"
	"trml/internal/model"
)

const (
	// SLV2HistoryCap retains 600 completed 4h bars (100 days) so 4h EMA200 converges cleanly.
	SLV2HistoryCap = 600
	// SLV3HistoryCap retains 600 completed 2h bars (50 days) so 2h EMA200 converges cleanly.
	SLV3HistoryCap = 600
	// SLV5HistoryCap retains 600 completed 1h bars (25 days) so 1h EMA/ATR/RVOL converge cleanly.
	SLV5HistoryCap = 600
	// SLV6HistoryCap retains 200 completed 8h bars (~66 days) so 8h EMA50/ER20/Donch20/ATR14 converge cleanly.
	SLV6HistoryCap = 200
	// SLV6BTC1dHistoryCap retains 120 completed 1d bars so daily BTC EMA50 converges cleanly.
	SLV6BTC1dHistoryCap = 120
)

// DuoCandidate holds the deterministic causal signal output for SLV2 (4h Long) or SLV3 (2h Short).
type DuoCandidate struct {
	Symbol                  string
	Side                    model.Side
	StrategyID              string
	Score                   float64
	Close                   float64
	ATR14                   float64
	EMAFast                 float64
	EMASlow                 float64
	EMATrend                float64
	ER20                    float64
	Vol24hUSDT              float64
	FundingRate             float64
	SLATRMultiplierOverride float64
	BarOpenUTC              time.Time
	Approved                bool
	Reason                  string
	SubReason               string
}

func evaluateDuoPreGuards(
	snap model.MarketSnapshot,
	hasActiveSymbol, isDailyBreached bool,
	listingTime time.Time,
	minAgeDays, cooldownMinutes int,
	cfg EvaluatorConfig,
) (ok bool, reason, subReason string) {
	if isDailyBreached {
		return false, "CIRCUIT_BREAKER_ACTIVE", ""
	}
	if hasActiveSymbol {
		return false, "SYMBOL_ALREADY_ACTIVE", ""
	}
	if !IsSymbolMature(snap.Now, listingTime, minAgeDays) {
		return false, "SYMBOL_IMMATURE_LISTING", fmt.Sprintf("LISTED_%s_MIN_%dD", listingTime.Format("2006-01-02"), minAgeDays)
	}
	if cooldownMinutes > 0 && !snap.LastExitTime.IsZero() {
		cdDur := time.Duration(cooldownMinutes) * time.Minute
		if snap.Now.Sub(snap.LastExitTime) < cdDur {
			remSec := int(cdDur.Seconds() - snap.Now.Sub(snap.LastExitTime).Seconds())
			return false, "SYMBOL_IN_COOLDOWN", fmt.Sprintf("COOLDOWN_ACTIVE_%ds_REMAINING", remSec)
		}
	}
	if snap.BookUpdatedAt.IsZero() || (cfg.MaxBookStaleness > 0 && snap.Now.Sub(snap.BookUpdatedAt) > cfg.MaxBookStaleness) {
		return false, "STALE_BBO_FEED", ""
	}
	if snap.MarkPriceUpdatedAt.IsZero() || (cfg.MaxMarkStaleness > 0 && snap.Now.Sub(snap.MarkPriceUpdatedAt) > cfg.MaxMarkStaleness) {
		return false, "STALE_MARK_PRICE_FEED", ""
	}
	if snap.FundingUpdatedAt.IsZero() || (cfg.MaxDataStaleness > 0 && snap.Now.Sub(snap.FundingUpdatedAt) > cfg.MaxDataStaleness) {
		return false, "STALE_FUNDING_FEED", ""
	}
	if !isFinitePositive(snap.BestBid) || !isFinitePositive(snap.BestAsk) || snap.BestAsk <= snap.BestBid {
		return false, "INVALID_BID_ASK", ""
	}
	spreadPct := ((snap.BestAsk - snap.BestBid) / snap.BestBid) * 100.0
	if !isFiniteFloat(spreadPct) || (cfg.MaxSpreadPct > 0 && spreadPct > cfg.MaxSpreadPct) {
		return false, "SPREAD_EXCEEDED", fmt.Sprintf("SPREAD_%.3f%%_MAX_%.3f%%", spreadPct, cfg.MaxSpreadPct)
	}
	return true, "", ""
}

// EffectiveSleeveRiskPct computes the exact per-trade equity risk fraction used by order sizing,
// applying DD throttling, MaxEffectiveRiskPerTradePct cap, and per-sleeve RiskScale consistently.
func EffectiveSleeveRiskPct(baseRisk decimal.Decimal, portfolioDDPct float64, slv DuoSleeveConfig, cfg EvaluatorConfig) decimal.Decimal {
	snap := model.MarketSnapshot{PortfolioDrawdownPct: portfolioDDPct}
	riskPct := applyPortfolioDDThrottleAndCap(baseRisk, snap, cfg)
	if slv.RiskScale > 0 && slv.RiskScale != 1.0 {
		riskPct = riskPct.Mul(decimal.NewFromFloat(slv.RiskScale))
		if isFinitePositive(cfg.MaxEffectiveRiskPerTradePct) {
			maxEff := decimal.NewFromFloat(cfg.MaxEffectiveRiskPerTradePct)
			if riskPct.GreaterThan(maxEff) {
				riskPct = maxEff
			}
		}
	}
	return riskPct
}

func applyPortfolioDDThrottleAndCap(riskPct decimal.Decimal, snap model.MarketSnapshot, cfg EvaluatorConfig) decimal.Decimal {
	if cfg.DDThrottleTier2ThresholdPct > 0 && isFinitePositive(cfg.DDThrottleTier2RiskMult) && cfg.DDThrottleTier2RiskMult < 1.0 &&
		snap.PortfolioDrawdownPct >= cfg.DDThrottleTier2ThresholdPct {
		riskPct = riskPct.Mul(decimal.NewFromFloat(cfg.DDThrottleTier2RiskMult))
	} else if cfg.DDThrottleThresholdPct > 0 && isFinitePositive(cfg.DDThrottleRiskMult) && cfg.DDThrottleRiskMult < 1.0 &&
		snap.PortfolioDrawdownPct >= cfg.DDThrottleThresholdPct {
		riskPct = riskPct.Mul(decimal.NewFromFloat(cfg.DDThrottleRiskMult))
	}
	if isFinitePositive(cfg.MaxEffectiveRiskPerTradePct) {
		capDec := decimal.NewFromFloat(cfg.MaxEffectiveRiskPerTradePct)
		if riskPct.GreaterThan(capDec) {
			riskPct = capDec
		}
	}
	return riskPct
}

func calculateEMALastTwo(candles []model.Candle, period int) (prev, curr float64, ok bool) {
	if period <= 0 || len(candles) < period+1 {
		return 0, 0, false
	}
	sum := 0.0
	for i := 0; i < period; i++ {
		c := candles[i].Close
		if !isFinitePositive(c) {
			return 0, 0, false
		}
		sum += c
	}
	ema := sum / float64(period)
	if !isFinitePositive(ema) {
		return 0, 0, false
	}
	k := 2.0 / float64(period+1)
	lastIdx := len(candles) - 1
	for i := period; i <= lastIdx; i++ {
		if i == lastIdx {
			prev = ema
		}
		c := candles[i].Close
		if !isFinitePositive(c) {
			return 0, 0, false
		}
		ema = (c-ema)*k + ema
	}
	if !isFinitePositive(prev) || !isFinitePositive(ema) {
		return 0, 0, false
	}
	return prev, ema, true
}

func calculateEMASeriesTail(candles []model.Candle, period, tail int) ([]float64, bool) {
	if period <= 0 || tail <= 0 || len(candles) < period+tail-1 {
		return nil, false
	}
	sum := 0.0
	for i := 0; i < period; i++ {
		c := candles[i].Close
		if !isFinitePositive(c) {
			return nil, false
		}
		sum += c
	}
	ema := sum / float64(period)
	if !isFinitePositive(ema) {
		return nil, false
	}
	k := 2.0 / float64(period+1)
	tailStart := len(candles) - tail
	out := make([]float64, tail)
	if period-1 >= tailStart {
		out[period-1-tailStart] = ema
	}
	for i := period; i < len(candles); i++ {
		c := candles[i].Close
		if !isFinitePositive(c) {
			return nil, false
		}
		ema = (c-ema)*k + ema
		if !isFinitePositive(ema) {
			return nil, false
		}
		if i >= tailStart {
			out[i-tailStart] = ema
		}
	}
	return out, true
}

func findCurrentEMAEpisodeOpenTime(candles []model.Candle, fastPeriod, slowPeriod int, bullish bool) (time.Time, bool) {
	if fastPeriod <= 0 || slowPeriod <= fastPeriod || len(candles) <= slowPeriod {
		return time.Time{}, false
	}
	sumFast := 0.0
	for i := 0; i < fastPeriod; i++ {
		c := candles[i].Close
		if !isFinitePositive(c) {
			return time.Time{}, false
		}
		sumFast += c
	}
	emaFast := sumFast / float64(fastPeriod)
	kFast := 2.0 / float64(fastPeriod+1)
	sumSlow := sumFast
	for i := fastPeriod; i < slowPeriod; i++ {
		c := candles[i].Close
		if !isFinitePositive(c) {
			return time.Time{}, false
		}
		emaFast = (c-emaFast)*kFast + emaFast
		sumSlow += c
	}
	emaSlow := sumSlow / float64(slowPeriod)
	kSlow := 2.0 / float64(slowPeriod+1)

	var epStart time.Time
	hasEpisode := false
	for i := slowPeriod; i < len(candles); i++ {
		prevAligned := (bullish && emaFast > emaSlow) || (!bullish && emaFast < emaSlow)
		c := candles[i].Close
		if !isFinitePositive(c) {
			return time.Time{}, false
		}
		emaFast = (c-emaFast)*kFast + emaFast
		emaSlow = (c-emaSlow)*kSlow + emaSlow
		currAligned := (bullish && emaFast > emaSlow) || (!bullish && emaFast < emaSlow)
		if !currAligned {
			hasEpisode = false
			epStart = time.Time{}
		} else if !prevAligned {
			hasEpisode = true
			epStart = candles[i].OpenTime
		}
	}
	if !hasEpisode {
		return time.Time{}, false
	}
	return epStart, true
}

func populateCandidateBarMeta(cand *DuoCandidate, bars []model.Candle) {
	if cand == nil || len(bars) == 0 {
		return
	}
	last := bars[len(bars)-1]
	cand.BarOpenUTC = last.OpenTime
	cand.Close = last.Close
}
