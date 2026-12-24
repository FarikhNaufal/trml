package posactor

import (
	"context"
	"errors"
	"net"
	"strings"
	"time"

	"github.com/shopspring/decimal"
	"trml/internal/exchange"
	"trml/internal/model"
)

// BinanceExchangeAdapter is the thin ExchangeAdapter wrapping *exchange.Client.
type BinanceExchangeAdapter struct {
	Client *exchange.Client
	NowFn  func() time.Time
}

func (b *BinanceExchangeAdapter) now() time.Time {
	if b != nil && b.NowFn != nil {
		return b.NowFn().UTC()
	}
	return time.Now().UTC()
}

// NewBinanceExchangeAdapter creates a live Binance exchange adapter.
func NewBinanceExchangeAdapter(client *exchange.Client) *BinanceExchangeAdapter {
	return &BinanceExchangeAdapter{Client: client}
}

func (b *BinanceExchangeAdapter) Name() string      { return "binance_usdm" }
func (b *BinanceExchangeAdapter) IsSimulated() bool { return false }

func (b *BinanceExchangeAdapter) PlaceEntryOrder(ctx context.Context, intent model.OrderIntent) (PlaceEntryResult, error) {
	effType := effectiveOrderType(intent.EntryOrderType, "LIMIT")
	if effType == "MARKET" {
		oid, avgPrice, execQty, status, err := b.Client.PlaceMarketEntryWithResult(ctx, intent)
		if err != nil {
			uncertain := isUncertainExchangeError(err) || isOrderNotFoundError(err)
			return PlaceEntryResult{Uncertain: uncertain}, err
		}
		missingFill := oid != 0 && (execQty.LessThanOrEqual(decimal.Zero) || avgPrice.LessThanOrEqual(decimal.Zero))
		return PlaceEntryResult{
			ExchangeOrderID:    oid,
			Status:             status,
			AvgPrice:           avgPrice,
			ExecutedQty:        execQty,
			IsMaker:            false,
			MissingFillDetails: missingFill,
		}, nil
	}

	oid, err := b.Client.PlaceLimitEntry(ctx, intent)
	if err != nil {
		return PlaceEntryResult{Uncertain: isUncertainExchangeError(err)}, err
	}
	return PlaceEntryResult{
		ExchangeOrderID: oid,
		Status:          model.StatusNew,
		IsMaker:         true,
	}, nil
}

func (b *BinanceExchangeAdapter) CancelOrder(ctx context.Context, symbol string, exchangeOrderID int64, clientOrderID string) (OrderQueryResult, error) {
	rec, err := b.Client.CancelOrderWithResult(ctx, symbol, exchangeOrderID, clientOrderID)
	if err != nil {
		// On -2011 or ambiguous cancel failure, immediately query order status rather than assuming dead.
		if clientOrderID != "" {
			if qRec, qErr := b.Client.QueryOrder(ctx, symbol, clientOrderID); qErr == nil && qRec != nil {
				return liveRecToQueryResult(qRec), nil
			} else if qErr != nil && isOrderNotFoundError(qErr) && !isUncertainExchangeError(qErr) {
				return OrderQueryResult{
					Found:           false,
					ExchangeOrderID: exchangeOrderID,
					ClientOrderID:   clientOrderID,
					Uncertain:       false,
				}, nil
			}
		}
		return OrderQueryResult{
			Found:           false,
			ExchangeOrderID: exchangeOrderID,
			ClientOrderID:   clientOrderID,
			Uncertain:       true,
		}, err
	}
	if rec == nil {
		return OrderQueryResult{
			Found:           false,
			ExchangeOrderID: exchangeOrderID,
			ClientOrderID:   clientOrderID,
			Uncertain:       true,
		}, nil
	}
	return liveRecToQueryResult(rec), nil
}

func (b *BinanceExchangeAdapter) QueryOrder(ctx context.Context, symbol string, exchangeOrderID int64, clientOrderID string) (OrderQueryResult, error) {
	rec, err := b.Client.QueryOrder(ctx, symbol, clientOrderID)
	if err != nil {
		uncertain := !isOrderNotFoundError(err) || isUncertainExchangeError(err)
		return OrderQueryResult{
			Found:           false,
			ExchangeOrderID: exchangeOrderID,
			ClientOrderID:   clientOrderID,
			Uncertain:       uncertain,
		}, err
	}
	if rec == nil {
		return OrderQueryResult{Found: false, ClientOrderID: clientOrderID, ExchangeOrderID: exchangeOrderID, Uncertain: true}, nil
	}
	return liveRecToQueryResult(rec), nil
}

func (b *BinanceExchangeAdapter) PlaceStopOrder(ctx context.Context, req StopOrderRequest) (StopOrderResult, error) {
	algoID, err := b.Client.PlaceAlgoOrder(ctx, req.Symbol, req.ExitSide, "STOP_MARKET", req.Qty, req.StopPrice, req.ClientAlgoID)
	if err != nil {
		if isImmediateTriggerErr(err) {
			return StopOrderResult{ClientAlgoID: req.ClientAlgoID, ImmediateTrigger: true}, err
		}
		return StopOrderResult{
			ClientAlgoID: req.ClientAlgoID,
			Uncertain:    isUncertainExchangeError(err),
		}, err
	}
	return StopOrderResult{
		AlgoID:       algoID,
		ClientAlgoID: req.ClientAlgoID,
	}, nil
}

func (b *BinanceExchangeAdapter) CancelStopOrder(ctx context.Context, symbol string, algoID int64, _ string) error {
	if algoID == 0 {
		return nil
	}
	return b.Client.CancelAlgoOrder(ctx, symbol, algoID)
}

func (b *BinanceExchangeAdapter) MarketClose(ctx context.Context, req MarketCloseRequest) (MarketCloseResult, error) {
	exitSide := model.OppositeSide(req.PositionSide)
	cid := req.ClientOrderID
	if cid == "" {
		cid = model.FormatClientID("live_emg", req.Symbol, b.now())
	}
	oid, avgPrice, execQty, err := b.Client.PlaceMarketClose(ctx, req.Symbol, exitSide, req.Qty, cid)
	if err != nil {
		return MarketCloseResult{Uncertain: isUncertainExchangeError(err)}, err
	}
	return MarketCloseResult{
		OrderID:     oid,
		AvgPrice:    avgPrice,
		ExecutedQty: execQty,
	}, nil
}

func (b *BinanceExchangeAdapter) FetchAccountSnapshot(ctx context.Context) (AccountSnapshot, error) {
	wb, upnl, ab, positions, err := b.Client.FetchAccountBalance(ctx)
	if err != nil {
		return AccountSnapshot{}, err
	}
	out := make(map[string]ExchangePosition, len(positions))
	for sym, p := range positions {
		out[sym] = ExchangePosition{
			Symbol:        sym,
			Side:          p.Side,
			Qty:           p.Qty,
			EntryPrice:    p.EntryPrice,
			UnrealizedPnL: p.UnrealizedPnL,
		}
	}
	return AccountSnapshot{
		WalletBalance:    wb,
		AvailableBalance: ab,
		UnrealizedPnL:    upnl,
		Positions:        out,
		EventTime:        b.now(),
		IsFullSnapshot:   true,
	}, nil
}

func (b *BinanceExchangeAdapter) FetchOpenOrders(ctx context.Context, symbol string) ([]OpenOrderInfo, error) {
	raw, err := b.Client.GetOpenOrders(ctx, symbol)
	if err != nil {
		return nil, err
	}
	out := make([]OpenOrderInfo, 0, len(raw))
	for _, r := range raw {
		side := model.SideLong
		if strings.EqualFold(r.Side, "SELL") {
			side = model.SideShort
		}
		origQty, _ := decimal.NewFromString(strings.TrimSpace(r.OrigQty))
		execQty, _ := decimal.NewFromString(strings.TrimSpace(r.ExecutedQty))
		price, _ := decimal.NewFromString(strings.TrimSpace(r.Price))
		status := model.StatusNew
		switch strings.ToUpper(strings.TrimSpace(r.Status)) {
		case "PARTIALLY_FILLED":
			status = model.StatusPartiallyFilled
		case "FILLED":
			status = model.StatusFilled
		case "CANCELED":
			status = model.StatusCanceled
		case "EXPIRED", "EXPIRED_IN_MATCH":
			status = model.StatusExpired
		case "REJECTED":
			status = model.StatusRejected
		}
		out = append(out, OpenOrderInfo{
			OrderID:       r.OrderID,
			ClientOrderID: r.ClientOrderID,
			Symbol:        r.Symbol,
			Side:          side,
			Type:          r.Type,
			Status:        status,
			OrigQty:       origQty,
			ExecutedQty:   execQty,
			Price:         price,
			ReduceOnly:    r.ReduceOnly,
			CreatedAt:     time.UnixMilli(r.Time).UTC(),
		})
	}
	return out, nil
}

func (b *BinanceExchangeAdapter) FetchOpenStops(ctx context.Context, symbol string) ([]OpenStopInfo, error) {
	raw, err := b.Client.GetOpenAlgoOrders(ctx, symbol)
	if err != nil {
		return nil, err
	}
	out := make([]OpenStopInfo, 0, len(raw))
	for _, ao := range raw {
		if !isStopLossOrderType(ao.OrderType) {
			continue
		}
		side := model.SideLong
		if strings.EqualFold(ao.Side, "SELL") {
			side = model.SideShort
		}
		qty, _ := decimal.NewFromString(strings.TrimSpace(ao.Quantity))
		trig, _ := decimal.NewFromString(strings.TrimSpace(ao.TriggerPrice))
		out = append(out, OpenStopInfo{
			AlgoID:        ao.AlgoID,
			ClientAlgoID:  ao.ClientAlgoID,
			Symbol:        ao.Symbol,
			Side:          side,
			OrderType:     ao.OrderType,
			Qty:           qty,
			TriggerPrice:  trig,
			ClosePosition: ao.ClosePosition,
			ReduceOnly:    ao.ReduceOnly,
		})
	}
	return out, nil
}

func (b *BinanceExchangeAdapter) ConfirmPositionZero(ctx context.Context, symbol string) (bool, error) {
	if b.Client == nil {
		return false, nil
	}
	upSym := strings.ToUpper(strings.TrimSpace(symbol))
	risks, err := b.Client.GetPositionRisk(ctx, upSym)
	if err != nil {
		return false, err
	}
	for _, r := range risks {
		if strings.EqualFold(r.Symbol, upSym) && !r.PositionAmt.IsZero() {
			return false, nil
		}
	}
	return true, nil
}

func (b *BinanceExchangeAdapter) FetchClosedTradePnL(ctx context.Context, req ClosedTradeLookupRequest) (*ClosedTradeFillSummary, error) {
	if b.Client == nil || req.Symbol == "" || req.OpenTime.IsZero() {
		return nil, nil
	}
	endUTC := req.ClosedAt
	if endUTC.IsZero() {
		endUTC = b.now()
	}
	fundingPnL, fErr := b.Client.FetchFundingIncome(ctx, req.Symbol, req.OpenTime, endUTC)
	if fErr != nil {
		fundingPnL = decimal.Zero
	}
	trades, tErr := b.Client.FetchSymbolUserTrades(ctx, req.Symbol, req.OpenTime.Add(-time.Minute), 1000)
	if tErr != nil || len(trades) == 0 {
		// Fall back to returning funding enrichment alone if trades fetch failed.
		if !fundingPnL.IsZero() {
			return &ClosedTradeFillSummary{
				FundingPnL: fundingPnL,
				ClosedAt:   endUTC,
			}, nil
		}
		return nil, tErr
	}

	exitExecSide := model.ExecSideForExit(req.Side)
	upperBound := endUTC.Add(5 * time.Second)
	var exitQty, exitNotional, exitRealized, exitFee, entryFee decimal.Decimal
	var lastExitTime time.Time
	takerRate := decimal.NewFromFloat(req.TakerFeeRate)
	for _, tr := range trades {
		if tr.Time.Before(req.OpenTime.Add(-2 * time.Second)) {
			continue
		}
		if tr.Time.After(upperBound) {
			continue
		}
		isUSDTFee := tr.CommissionAsset == "" || strings.EqualFold(tr.CommissionAsset, "USDT")
		if strings.EqualFold(tr.Side, exitExecSide) {
			tradeQty := tr.Qty
			scale := decimal.NewFromInt(1)
			if req.Qty.GreaterThan(decimal.Zero) {
				rem := req.Qty.Sub(exitQty)
				if rem.LessThanOrEqual(decimal.Zero) {
					continue
				}
				if tradeQty.GreaterThan(rem) {
					scale = rem.Div(tradeQty)
					tradeQty = rem
				}
			}
			exitQty = exitQty.Add(tradeQty)
			exitNotional = exitNotional.Add(tr.Price.Mul(tradeQty))
			exitRealized = exitRealized.Add(tr.RealizedPnL.Mul(scale))
			if isUSDTFee {
				exitFee = exitFee.Add(tr.Commission.Mul(scale))
			} else if takerRate.GreaterThan(decimal.Zero) {
				exitFee = exitFee.Add(tr.Price.Mul(tradeQty).Mul(takerRate))
			}
			if tr.Time.After(lastExitTime) {
				lastExitTime = tr.Time
			}
		} else {
			if isUSDTFee {
				entryFee = entryFee.Add(tr.Commission)
			} else if takerRate.GreaterThan(decimal.Zero) {
				entryFee = entryFee.Add(tr.Price.Mul(tr.Qty).Mul(takerRate))
			}
		}
	}
	if exitQty.LessThanOrEqual(decimal.Zero) {
		return &ClosedTradeFillSummary{
			FundingPnL: fundingPnL,
			ClosedAt:   endUTC,
		}, nil
	}
	avgExit := exitNotional.Div(exitQty)
	if lastExitTime.IsZero() {
		lastExitTime = endUTC
	}
	netPnL := exitRealized.Sub(exitFee).Sub(entryFee).Add(fundingPnL)
	return &ClosedTradeFillSummary{
		ExitPrice:  avgExit,
		NetPnL:     netPnL,
		HasNetPnL:  true,
		ExitReason: req.ExitReason,
		ClosedAt:   lastExitTime,
		FundingPnL: fundingPnL,
	}, nil
}

func liveRecToQueryResult(rec *model.LiveOrderRecord) OrderQueryResult {
	return OrderQueryResult{
		Found:           rec.ExchangeOrderID != 0 || rec.ClientOrderID != "",
		ExchangeOrderID: rec.ExchangeOrderID,
		ClientOrderID:   rec.ClientOrderID,
		Side:            rec.Side,
		Status:          rec.Status,
		OrigQty:         rec.TargetQty,
		ExecutedQty:     rec.CumulativeFilledQty,
		AvgPrice:        rec.AvgPrice,
	}
}

func isUncertainExchangeError(err error) bool {
	if err == nil {
		return false
	}
	if errors.Is(err, context.DeadlineExceeded) || errors.Is(err, context.Canceled) {
		return true
	}
	var netErr net.Error
	if errors.As(err, &netErr) {
		return true
	}
	var apiErr *exchange.APIError
	if errors.As(err, &apiErr) {
		if apiErr.HTTPStatusCode == 503 || apiErr.HTTPStatusCode == 502 || apiErr.HTTPStatusCode == 504 || apiErr.HTTPStatusCode == 500 || apiErr.HTTPStatusCode == 408 {
			return true
		}
		if apiErr.Code == -1007 || apiErr.Code == -1006 || apiErr.Code == -1001 || apiErr.Code == -1021 {
			return true
		}
		if apiErr.HTTPStatusCode >= 400 && apiErr.HTTPStatusCode < 500 {
			return false
		}
	}
	msg := strings.ToLower(err.Error())
	return strings.Contains(msg, "timeout") ||
		strings.Contains(msg, "http 503") ||
		strings.Contains(msg, "http 502") ||
		strings.Contains(msg, "http 504") ||
		strings.Contains(msg, "connection reset") ||
		strings.Contains(msg, "eof") ||
		strings.Contains(msg, "unknown status")
}

func isOrderNotFoundError(err error) bool {
	if err == nil {
		return false
	}
	var apiErr *exchange.APIError
	if errors.As(err, &apiErr) {
		return apiErr.Code == -2013 || apiErr.Code == -2011
	}
	msg := err.Error()
	return strings.Contains(msg, "-2013") || strings.Contains(msg, "Order does not exist")
}

func isImmediateTriggerErr(err error) bool {
	if err == nil {
		return false
	}
	var apiErr *exchange.APIError
	if errors.As(err, &apiErr) && apiErr.Code == -2021 {
		return true
	}
	msg := strings.ToLower(err.Error())
	return strings.Contains(msg, "-2021") || strings.Contains(msg, "would immediately trigger")
}
