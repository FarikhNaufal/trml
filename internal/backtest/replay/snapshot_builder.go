package replay

import (
	"math"
	"time"

	"github.com/shopspring/decimal"
	"trml/internal/indicator"
	"trml/internal/model"
	"trml/internal/strategy"
)

// effectiveEvalTime normalizes Binance kline CloseTime (...59.999) by +1ms to the exact UTC boundary.
func effectiveEvalTime(t time.Time) time.Time {
	if t.UnixMilli()%1000 == 999 {
		return t.Add(time.Millisecond)
	}
	return t
}

// BuildSymbolSnapshot builds the strategy evaluation MarketSnapshot for sym at simTime.
func BuildSymbolSnapshot(
	sym string,
	simTime time.Time,
	cList []model.Candle,
	filter model.ExchangeFilter,
	exitInfo lastExitInfo,
	baseSpreadPct float64,
	fundingRate float64,
	evalCfg strategy.EvaluatorConfig,
) (model.MarketSnapshot, bool) {
	if len(cList) == 0 {
		return model.MarketSnapshot{}, false
	}
	lastC := cList[len(cList)-1]
	if lastC.Close <= 0 {
		return model.MarketSnapshot{}, false
	}

	if filter.TickSize.LessThanOrEqual(decimal.Zero) {
		filter = model.ExchangeFilter{
			TickSize:    decimal.NewFromFloat(0.01),
			StepSize:    decimal.NewFromFloat(0.1),
			MinNotional: decimal.NewFromFloat(5.0),
		}
	}

	evalTime := effectiveEvalTime(simTime)
	dynSpread := calculateDynamicSpread(cList, lastC.Close, baseSpreadPct)
	snap := model.MarketSnapshot{
		Symbol:             sym,
		Filter:             filter,
		Now:                evalTime,
		BestBid:            lastC.Close * (1.0 - dynSpread/2.0),
		BestAsk:            lastC.Close * (1.0 + dynSpread/2.0),
		BookUpdatedAt:      evalTime,
		MarkPrice:          lastC.Close,
		MarkPriceUpdatedAt: evalTime,
		FundingRate:        fundingRate,
		FundingUpdatedAt:   evalTime,
		ClosedCandles:      cList,
		LastExitTime:       exitInfo.time,
		LastExitReason:     exitInfo.reason,
	}
	_ = evalCfg
	return snap, true
}

// calculateDynamicSpread estimates bid-ask spread dynamically from short-window NATR
// combined with intrabar high-low range stress to capture wick volatility slippage.
func calculateDynamicSpread(cList []model.Candle, lastClose float64, fallbackSpread float64) float64 {
	if len(cList) < 14 || lastClose <= 0 {
		if fallbackSpread > 0 {
			return fallbackSpread
		}
		return 0.0002
	}
	atr := indicator.CalculateATR(cList, 14)
	natrPct := atr / lastClose
	lastBar := cList[len(cList)-1]
	wickRangePct := 0.0
	if lastBar.High > lastBar.Low {
		wickRangePct = (lastBar.High - lastBar.Low) / lastClose
	}
	return math.Max(0.0001, math.Min(0.0008, 0.00012+natrPct*0.02+wickRangePct*0.005))
}
