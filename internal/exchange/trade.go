package exchange

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/bytedance/sonic"
	"github.com/shopspring/decimal"
	"trml/internal/model"
)

type OrderResponse struct {
	OrderID       int64  `json:"orderId"`
	ClientOrderID string `json:"clientOrderId"`
	Status        string `json:"status"`
	AvgPrice      string `json:"avgPrice"`
	ExecutedQty   string `json:"executedQty"`
	CumQuote      string `json:"cumQuote"`
}

type QueryOrderResponse struct {
	ClientOrderID string `json:"clientOrderId"`
	OrderID       int64  `json:"orderId"`
	Symbol        string `json:"symbol"`
	Side          string `json:"side"`
	Status        string `json:"status"`
	Type          string `json:"type"`
	OrigQty       string `json:"origQty"`
	ExecutedQty   string `json:"executedQty"`
	ReduceOnly    bool   `json:"reduceOnly"`
	ClosePosition bool   `json:"closePosition"`
	Price         string `json:"price"`
	AvgPrice      string `json:"avgPrice"`
	StopPrice     string `json:"stopPrice"`
	CumQuote      string `json:"cumQuote"`
	Time          int64  `json:"time"`
}

type AlgoOrderResponse struct {
	AlgoID       int64  `json:"algoId"`
	ClientAlgoID string `json:"clientAlgoId"`
	Code         int    `json:"code"`
	Msg          string `json:"msg"`
}

type QueryAlgoOrderResponse struct {
	AlgoID        int64  `json:"algoId"`
	ClientAlgoID  string `json:"clientAlgoId"`
	AlgoType      string `json:"algoType"`
	OrderType     string `json:"orderType"`
	Symbol        string `json:"symbol"`
	Side          string `json:"side"`
	Quantity      string `json:"quantity"`
	AlgoStatus    string `json:"algoStatus"`
	TriggerPrice  string `json:"triggerPrice"`
	Price         string `json:"price"`
	ReduceOnly    bool   `json:"reduceOnly"`
	ClosePosition bool   `json:"closePosition"`
}

type DualSidePositionResponse struct {
	DualSidePosition bool `json:"dualSidePosition"`
}

// PlaceLimitEntry mengirimkan order LIMIT GTX ke Binance Futures (POST /fapi/v1/order)
func (c *Client) PlaceLimitEntry(ctx context.Context, intent model.OrderIntent) (int64, error) {
	params := url.Values{}
	params.Set("symbol", intent.Symbol)
	if intent.Side == model.SideLong {
		params.Set("side", "BUY")
	} else {
		params.Set("side", "SELL")
	}
	params.Set("type", "LIMIT")
	params.Set("timeInForce", "GTX") // Post-Only
	params.Set("quantity", intent.Qty.String())
	params.Set("price", intent.LimitPrice.String())
	params.Set("newClientOrderId", intent.ClientOrderID)

	respBytes, err := c.DoRequest(ctx, http.MethodPost, "/fapi/v1/order", params, true)
	if err != nil {
		return 0, fmt.Errorf("place entry: %w (body: %s)", err, string(respBytes))
	}

	var resp OrderResponse
	if err := sonic.Unmarshal(respBytes, &resp); err != nil {
		return 0, fmt.Errorf("place entry: failed to decode response: %w", err)
	}

	return resp.OrderID, nil
}

// PlaceMarketEntry mengirimkan order MARKET ke Binance Futures (POST /fapi/v1/order)
func (c *Client) PlaceMarketEntry(ctx context.Context, intent model.OrderIntent) (int64, error) {
	orderID, _, _, _, err := c.PlaceMarketEntryWithResult(ctx, intent)
	return orderID, err
}

// PlaceMarketEntryWithResult mengirimkan order MARKET dengan newOrderRespType=RESULT
// agar broker dapat langsung memproses fill dan memasang SL/TP tanpa menunggu User Data WS.
func (c *Client) PlaceMarketEntryWithResult(ctx context.Context, intent model.OrderIntent) (int64, decimal.Decimal, decimal.Decimal, model.OrderLifecycleStatus, error) {
	params := url.Values{}
	params.Set("symbol", intent.Symbol)
	if intent.Side == model.SideLong {
		params.Set("side", "BUY")
	} else {
		params.Set("side", "SELL")
	}
	params.Set("type", "MARKET")
	params.Set("newOrderRespType", "RESULT")
	params.Set("quantity", intent.Qty.String())
	params.Set("newClientOrderId", intent.ClientOrderID)

	respBytes, err := c.DoRequest(ctx, http.MethodPost, "/fapi/v1/order", params, true)
	if err != nil {
		return 0, decimal.Zero, decimal.Zero, "", fmt.Errorf("place market entry: %w (body: %s)", err, string(respBytes))
	}

	var resp OrderResponse
	if err := sonic.Unmarshal(respBytes, &resp); err != nil {
		return 0, decimal.Zero, decimal.Zero, "", fmt.Errorf("place market entry: failed to decode response: %w", err)
	}

	avgPrice, _ := decimal.NewFromString(resp.AvgPrice)
	executedQty, _ := decimal.NewFromString(resp.ExecutedQty)
	rawStatus := strings.ToUpper(strings.TrimSpace(resp.Status))
	var status model.OrderLifecycleStatus
	if rawStatus != "" {
		status = mapExchangeOrderStatus(rawStatus)
	} else if executedQty.GreaterThan(decimal.Zero) {
		status = model.StatusFilled
	}
	return resp.OrderID, avgPrice, executedQty, status, nil
}

// PlaceAlgoOrder mengirimkan order proteksi STOP_MARKET atau TAKE_PROFIT_MARKET (POST /fapi/v1/algoOrder)
func (c *Client) PlaceAlgoOrder(
	ctx context.Context,
	symbol string,
	side model.Side,
	orderType string,
	qty, triggerPrice decimal.Decimal,
	clientAlgoID string,
) (int64, error) {
	params := url.Values{}
	params.Set("symbol", symbol)
	if side == model.SideLong {
		params.Set("side", "BUY")
	} else {
		params.Set("side", "SELL")
	}
	params.Set("algoType", "CONDITIONAL")
	params.Set("type", orderType) // STOP_MARKET / TAKE_PROFIT_MARKET
	params.Set("triggerPrice", triggerPrice.String())
	params.Set("quantity", qty.String())
	workingType := "MARK_PRICE"
	if orderType == "TAKE_PROFIT_MARKET" {
		workingType = "CONTRACT_PRICE"
	}
	params.Set("workingType", workingType)
	params.Set("reduceOnly", "true")
	if clientAlgoID != "" {
		if len(clientAlgoID) > model.MaxBinanceClientOrderIDLen {
			return 0, fmt.Errorf("place algo order: clientAlgoId exceeds %d chars (%d: %s)", model.MaxBinanceClientOrderIDLen, len(clientAlgoID), clientAlgoID)
		}
		params.Set("clientAlgoId", clientAlgoID)
	}

	respBytes, err := c.DoRequest(ctx, http.MethodPost, "/fapi/v1/algoOrder", params, true)
	if err != nil {
		return 0, fmt.Errorf("place algo order: %w (body: %s)", err, string(respBytes))
	}

	var resp AlgoOrderResponse
	if err := sonic.Unmarshal(respBytes, &resp); err != nil {
		return 0, fmt.Errorf("place algo order: failed to decode response: %w", err)
	}

	if resp.AlgoID == 0 && resp.Code != 0 {
		return 0, fmt.Errorf("place algo order rejected by exchange: code=%d msg=%s", resp.Code, resp.Msg)
	}

	return resp.AlgoID, nil
}

func mapExchangeOrderStatus(raw string) model.OrderLifecycleStatus {
	switch raw {
	case "NEW":
		return model.StatusNew
	case "PARTIALLY_FILLED":
		return model.StatusPartiallyFilled
	case "FILLED":
		return model.StatusFilled
	case "CANCELED":
		return model.StatusCanceled
	case "REJECTED":
		return model.StatusRejected
	case "EXPIRED", "EXPIRED_IN_MATCH":
		return model.StatusExpired
	default:
		slog.Warn("exchange: unknown order status encountered, defaulting to EXPIRED", "rawStatus", raw)
		return model.StatusExpired
	}
}

// CancelOrderWithResult membatalkan pesanan reguler (DELETE /fapi/v1/order) dan mengembalikan status serta executedQty terkini.
func (c *Client) CancelOrderWithResult(ctx context.Context, symbol string, exchangeOrderID int64, clientOrderID string) (*model.LiveOrderRecord, error) {
	params := url.Values{}
	params.Set("symbol", symbol)
	if exchangeOrderID != 0 {
		params.Set("orderId", strconv.FormatInt(exchangeOrderID, 10))
	} else if clientOrderID != "" {
		params.Set("origClientOrderId", clientOrderID)
	}

	respBytes, err := c.DoRequest(ctx, http.MethodDelete, "/fapi/v1/order", params, true)
	if err != nil {
		return nil, fmt.Errorf("cancel order: %w", err)
	}
	if len(bytes.TrimSpace(respBytes)) == 0 {
		return nil, nil
	}

	var resp OrderResponse
	if err := sonic.Unmarshal(respBytes, &resp); err != nil {
		return nil, fmt.Errorf("cancel order decode: %w", err)
	}

	cumQty, _ := decimal.NewFromString(strings.TrimSpace(resp.ExecutedQty))
	avgP, _ := decimal.NewFromString(strings.TrimSpace(resp.AvgPrice))
	cid := strings.TrimSpace(resp.ClientOrderID)
	if cid == "" {
		cid = clientOrderID
	}
	oid := resp.OrderID
	if oid == 0 {
		oid = exchangeOrderID
	}
	status := model.StatusCanceled
	if strings.TrimSpace(resp.Status) != "" {
		status = mapExchangeOrderStatus(resp.Status)
	}

	return &model.LiveOrderRecord{
		ClientOrderID:       cid,
		ExchangeOrderID:     oid,
		Symbol:              symbol,
		IsEntry:             true,
		Status:              status,
		CumulativeFilledQty: cumQty,
		AvgPrice:            avgP,
	}, nil
}

// CancelOrder membatalkan pesanan reguler (DELETE /fapi/v1/order)
func (c *Client) CancelOrder(ctx context.Context, symbol string, exchangeOrderID int64, clientOrderID string) error {
	_, err := c.CancelOrderWithResult(ctx, symbol, exchangeOrderID, clientOrderID)
	return err
}

// CancelAlgoOrder membatalkan pesanan algo conditional (DELETE /fapi/v1/algoOrder)
func (c *Client) CancelAlgoOrder(ctx context.Context, symbol string, algoID int64) error {
	params := url.Values{}
	params.Set("symbol", symbol)
	params.Set("algoId", strconv.FormatInt(algoID, 10))

	_, err := c.DoRequest(ctx, http.MethodDelete, "/fapi/v1/algoOrder", params, true)
	if err != nil {
		return fmt.Errorf("cancel algo order: %w", err)
	}
	return nil
}

// EmergencyMarketClose mengeksekusi penutupan posisi darurat dengan order MARKET reduceOnly.
// Menerima positionSide (SideLong untuk posisi beli, SideShort untuk posisi jual).
// Untuk menutup posisi LONG, bursa menerima order SELL.
// Untuk menutup posisi SHORT, bursa menerima order BUY.
func (c *Client) EmergencyMarketClose(ctx context.Context, symbol string, positionSide model.Side, qty decimal.Decimal) error {
	if positionSide != model.SideLong && positionSide != model.SideShort {
		return fmt.Errorf("emergency market close: invalid positionSide %q for %s", positionSide, symbol)
	}
	if qty.LessThanOrEqual(decimal.Zero) {
		return fmt.Errorf("emergency market close: non-positive qty %s for %s", qty, symbol)
	}
	params := url.Values{}
	params.Set("symbol", symbol)
	if positionSide == model.SideLong {
		params.Set("side", "SELL")
	} else {
		params.Set("side", "BUY")
	}
	params.Set("type", "MARKET")
	params.Set("reduceOnly", "true")
	params.Set("newOrderRespType", "RESULT")
	params.Set("quantity", qty.String())
	params.Set("newClientOrderId", model.FormatClientID("live_emg", symbol, time.Now().UTC()))

	respBytes, err := c.DoRequest(ctx, http.MethodPost, "/fapi/v1/order", params, true)
	if err != nil {
		return fmt.Errorf("emergency market close: %w (body: %s)", err, string(respBytes))
	}
	var resp OrderResponse
	if err := sonic.Unmarshal(respBytes, &resp); err != nil {
		return fmt.Errorf("emergency market close: failed to decode response: %w", err)
	}
	execQty, _ := decimal.NewFromString(strings.TrimSpace(resp.ExecutedQty))
	rawStatus := strings.ToUpper(strings.TrimSpace(resp.Status))
	if rawStatus != "" {
		st := mapExchangeOrderStatus(rawStatus)
		if st == model.StatusExpired || st == model.StatusRejected || st == model.StatusCanceled {
			return fmt.Errorf("emergency market close unfilled (status=%s executedQty=%s)", rawStatus, resp.ExecutedQty)
		}
		if st == model.StatusFilled && execQty.LessThanOrEqual(decimal.Zero) {
			return fmt.Errorf("emergency market close reported FILLED with zero executedQty")
		}
	} else if resp.OrderID == 0 && execQty.LessThanOrEqual(decimal.Zero) {
		return fmt.Errorf("emergency market close returned empty order response")
	}
	return nil
}

// PlaceMarketClose mengirimkan order MARKET penutupan parsial/penuh dengan reduceOnly=true (POST /fapi/v1/order)
func (c *Client) PlaceMarketClose(ctx context.Context, symbol string, side model.Side, qty decimal.Decimal, clientOrderID string) (int64, decimal.Decimal, decimal.Decimal, error) {
	params := url.Values{}
	params.Set("symbol", symbol)
	if side == model.SideLong {
		params.Set("side", "BUY")
	} else {
		params.Set("side", "SELL")
	}
	params.Set("type", "MARKET")
	params.Set("reduceOnly", "true")
	params.Set("newOrderRespType", "RESULT")
	params.Set("quantity", qty.String())
	if clientOrderID != "" {
		params.Set("newClientOrderId", clientOrderID)
	}

	respBytes, err := c.DoRequest(ctx, http.MethodPost, "/fapi/v1/order", params, true)
	if err != nil {
		return 0, decimal.Zero, decimal.Zero, fmt.Errorf("place market close: %w (body: %s)", err, string(respBytes))
	}

	var resp OrderResponse
	if err := sonic.Unmarshal(respBytes, &resp); err != nil {
		return 0, decimal.Zero, decimal.Zero, fmt.Errorf("place market close: failed to decode response: %w", err)
	}

	avgPrice, _ := decimal.NewFromString(resp.AvgPrice)
	executedQty, _ := decimal.NewFromString(resp.ExecutedQty)
	return resp.OrderID, avgPrice, executedQty, nil
}

// PlaceLimitClose mengirimkan order LIMIT (Post-Only GTX atau fallback GTC reduceOnly) untuk penutupan parsial/TP (POST /fapi/v1/order)
// dan mengembalikan (orderID, actualClientOrderID, err) agar fallback GTC tetap terlacak di broker.
func (c *Client) PlaceLimitClose(ctx context.Context, symbol string, side model.Side, qty, price decimal.Decimal, clientOrderID string) (int64, string, error) {
	params := url.Values{}
	params.Set("symbol", symbol)
	if side == model.SideLong {
		params.Set("side", "BUY")
	} else {
		params.Set("side", "SELL")
	}
	params.Set("type", "LIMIT")
	params.Set("timeInForce", "GTX") // Post-Only (Maker)
	params.Set("reduceOnly", "true")
	params.Set("quantity", qty.String())
	params.Set("price", price.String())
	usedClientOrderID := clientOrderID
	if usedClientOrderID != "" {
		params.Set("newClientOrderId", usedClientOrderID)
	}

	respBytes, err := c.DoRequest(ctx, http.MethodPost, "/fapi/v1/order", params, true)
	if err != nil {
		// Jika GTX ditolak karena harga sudah melintasi spread (-5022 Post Only), fallback ke GTC reduceOnly
		if IsGTXPostOnlyError(err) || strings.Contains(string(respBytes), "-5022") || strings.Contains(string(respBytes), "Post Only") {
			params.Set("timeInForce", "GTC")
			if clientOrderID != "" {
				usedClientOrderID = model.FormatClientID("ALGO_TP1", symbol, time.Now().UTC())
				params.Set("newClientOrderId", usedClientOrderID)
			}
			respBytes, err = c.DoRequest(ctx, http.MethodPost, "/fapi/v1/order", params, true)
		}
		if err != nil {
			return 0, "", fmt.Errorf("place limit close: %w (body: %s)", err, string(respBytes))
		}
	}

	var resp OrderResponse
	if err := sonic.Unmarshal(respBytes, &resp); err != nil {
		return 0, "", fmt.Errorf("place limit close: failed to decode response: %w", err)
	}
	if strings.TrimSpace(resp.ClientOrderID) != "" {
		usedClientOrderID = strings.TrimSpace(resp.ClientOrderID)
	}

	return resp.OrderID, usedClientOrderID, nil
}

// EnsureOneWayMode memastikan akun futures berjalan dalam One-Way Mode (bukan Hedge Mode).
// Dipanggil terpisah sekali di level akun agar loop verifikasi simbol tidak menghabiskan IP weight (30/call).
func (c *Client) EnsureOneWayMode(ctx context.Context) error {
	dualRespBytes, err := c.DoRequest(ctx, http.MethodGet, "/fapi/v1/positionSide/dual", nil, true)
	if err != nil {
		return fmt.Errorf("failed to query position mode: %w", err)
	}
	var dualResp DualSidePositionResponse
	if err := sonic.Unmarshal(dualRespBytes, &dualResp); err != nil {
		return fmt.Errorf("failed to decode position mode response: %w", err)
	}
	if dualResp.DualSidePosition {
		// Jika Hedge Mode aktif, coba ubah ke One-Way Mode
		changeParams := url.Values{}
		changeParams.Set("dualSidePosition", "false")
		if _, err := c.DoRequest(ctx, http.MethodPost, "/fapi/v1/positionSide/dual", changeParams, true); err != nil {
			return fmt.Errorf("strategy requires One-Way Mode; failed to disable dualSidePosition: %w", err)
		}
	}
	return nil
}

// SetSymbolMarginAndLeverage mengatur tipe margin ISOLATED (abaikan -4046) dan leverage untuk satu simbol.
func (c *Client) SetSymbolMarginAndLeverage(ctx context.Context, symbol string, leverage int) error {
	marginParams := url.Values{}
	marginParams.Set("symbol", symbol)
	marginParams.Set("marginType", "ISOLATED")
	_, err := c.DoRequest(ctx, http.MethodPost, "/fapi/v1/marginType", marginParams, true)
	if err != nil {
		var apiErr *APIError
		isAlreadyIsolated := errors.As(err, &apiErr) && apiErr.Code == -4046
		if !isAlreadyIsolated && !strings.Contains(err.Error(), "-4046") && !strings.Contains(err.Error(), "No need to change") {
			return fmt.Errorf("failed to set margin type to ISOLATED: %w", err)
		}
	}

	levParams := url.Values{}
	levParams.Set("symbol", symbol)
	levParams.Set("leverage", strconv.Itoa(leverage))
	if _, err := c.DoRequest(ctx, http.MethodPost, "/fapi/v1/leverage", levParams, true); err != nil {
		return fmt.Errorf("failed to set leverage: %w", err)
	}
	return nil
}

// InitAndVerifySymbolMarginAndLeverage memverifikasi isolasi margin dan leverage untuk satu simbol (tanpa GET positionSide/dual).
func (c *Client) InitAndVerifySymbolMarginAndLeverage(ctx context.Context, symbol string, leverage int) (bool, error) {
	if err := c.SetSymbolMarginAndLeverage(ctx, symbol, leverage); err != nil {
		return false, err
	}

	// 3. Verifikasi final state simbol di bursa (fail-closed)
	posRisks, err := c.GetPositionRisk(ctx, symbol)
	if err != nil {
		return false, fmt.Errorf("failed to verify symbol risk configuration: %w", err)
	}
	verified := false
	for _, pr := range posRisks {
		if pr.Symbol != symbol {
			continue
		}
		if pr.MarginType != "" && !strings.EqualFold(pr.MarginType, "isolated") {
			return false, fmt.Errorf("symbol %s marginType expected isolated, got %s", symbol, pr.MarginType)
		}
		if pr.Leverage != "" {
			if actualLev, convErr := strconv.Atoi(strings.TrimSpace(pr.Leverage)); convErr != nil || actualLev != leverage {
				return false, fmt.Errorf("symbol %s leverage expected %d, got %s", symbol, leverage, pr.Leverage)
			}
		}
		verified = true
	}
	if !verified {
		return false, fmt.Errorf("symbol %s missing from positionRisk response", symbol)
	}

	return true, nil
}

// InitAndVerifySymbol memverifikasi One-Way mode, isolasi margin, dan leverage (Solusi P0-5 & P0-7)
func (c *Client) InitAndVerifySymbol(ctx context.Context, symbol string, leverage int) (bool, error) {
	if err := c.EnsureOneWayMode(ctx); err != nil {
		return false, err
	}
	return c.InitAndVerifySymbolMarginAndLeverage(ctx, symbol, leverage)
}

// QueryOrder mengambil status order terkini dari bursa (GET /fapi/v1/order)
func (c *Client) QueryOrder(ctx context.Context, symbol, clientOrderID string) (*model.LiveOrderRecord, error) {
	if strings.TrimSpace(symbol) == "" || strings.TrimSpace(clientOrderID) == "" {
		return nil, fmt.Errorf("query order: symbol and origClientOrderId are required")
	}
	params := url.Values{}
	params.Set("symbol", symbol)
	params.Set("origClientOrderId", clientOrderID)

	respBytes, err := c.DoRequest(ctx, http.MethodGet, "/fapi/v1/order", params, true)
	if err != nil {
		return nil, fmt.Errorf("query order %s: %w", clientOrderID, err)
	}

	var resp QueryOrderResponse
	if err := sonic.Unmarshal(respBytes, &resp); err != nil {
		return nil, fmt.Errorf("query order decode: %w", err)
	}

	var side model.Side
	switch resp.Side {
	case "BUY":
		side = model.SideLong
	case "SELL":
		side = model.SideShort
	}

	status := mapExchangeOrderStatus(resp.Status)

	origQty, _ := decimal.NewFromString(resp.OrigQty)
	cumQty, _ := decimal.NewFromString(resp.ExecutedQty)
	lPrice, _ := decimal.NewFromString(resp.Price)
	avgP, _ := decimal.NewFromString(resp.AvgPrice)

	createdAt := time.Now().UTC()
	if resp.Time > 0 {
		createdAt = time.UnixMilli(resp.Time).UTC()
	}

	return &model.LiveOrderRecord{
		ClientOrderID:       resp.ClientOrderID,
		ExchangeOrderID:     resp.OrderID,
		Symbol:              resp.Symbol,
		Side:                side,
		IsEntry:             !resp.ReduceOnly,
		IsAlgo:              false,
		Status:              status,
		TargetQty:           origQty,
		CumulativeFilledQty: cumQty,
		LimitPrice:          lPrice,
		AvgPrice:            avgP,
		CreatedAt:           createdAt,
	}, nil
}

type PositionRiskResponse struct {
	Symbol           string          `json:"symbol"`
	PositionAmt      decimal.Decimal `json:"positionAmt"`
	EntryPrice       decimal.Decimal `json:"entryPrice"`
	MarkPrice        decimal.Decimal `json:"markPrice"`
	UnrealizedProfit decimal.Decimal `json:"unRealizedProfit"`
	LiquidationPrice decimal.Decimal `json:"liquidationPrice"`
	Leverage         string          `json:"leverage"`
	MarginType       string          `json:"marginType"`
	IsolatedMargin   string          `json:"isolatedMargin"`
	PositionSide     string          `json:"positionSide"`
	UpdateTime       int64           `json:"updateTime"`
}

// GetPositionRisk mengambil posisi risiko akun dari GET /fapi/v2/positionRisk (TD-02)
func (c *Client) GetPositionRisk(ctx context.Context, symbol string) ([]PositionRiskResponse, error) {
	params := url.Values{}
	if symbol != "" {
		params.Set("symbol", symbol)
	}

	respBytes, err := c.DoRequest(ctx, http.MethodGet, "/fapi/v2/positionRisk", params, true)
	if err != nil {
		return nil, fmt.Errorf("get position risk: %w", err)
	}

	var resp []PositionRiskResponse
	if err := sonic.Unmarshal(respBytes, &resp); err != nil {
		return nil, fmt.Errorf("get position risk decode: %w", err)
	}

	return resp, nil
}

// GetOpenAlgoOrders mengambil semua pesanan algo/conditional terbuka dari GET /fapi/v1/openAlgoOrders
func (c *Client) GetOpenAlgoOrders(ctx context.Context, symbol string) ([]QueryAlgoOrderResponse, error) {
	params := url.Values{}
	if symbol != "" {
		params.Set("symbol", symbol)
	}

	respBytes, err := c.DoRequest(ctx, http.MethodGet, "/fapi/v1/openAlgoOrders", params, true)
	if err != nil {
		return nil, fmt.Errorf("get open algo orders: %w", err)
	}

	var resp []QueryAlgoOrderResponse
	if err := sonic.Unmarshal(respBytes, &resp); err != nil {
		return nil, fmt.Errorf("get open algo orders decode: %w", err)
	}

	return resp, nil
}

// GetOpenOrders mengambil semua pesanan terbuka (termasuk algo/conditional) dari GET /fapi/v1/openOrders (TD-02)
func (c *Client) GetOpenOrders(ctx context.Context, symbol string) ([]QueryOrderResponse, error) {
	params := url.Values{}
	if symbol != "" {
		params.Set("symbol", symbol)
	}

	respBytes, err := c.DoRequest(ctx, http.MethodGet, "/fapi/v1/openOrders", params, true)
	if err != nil {
		return nil, fmt.Errorf("get open orders: %w", err)
	}

	var resp []QueryOrderResponse
	if err := sonic.Unmarshal(respBytes, &resp); err != nil {
		return nil, fmt.Errorf("get open orders decode: %w", err)
	}

	return resp, nil
}

type accountPositionEntry struct {
	Symbol           string `json:"symbol"`
	PositionAmt      string `json:"positionAmt"`
	EntryPrice       string `json:"entryPrice"`
	UnrealizedProfit string `json:"unrealizedProfit"`
	PositionSide     string `json:"positionSide"`
}

type BinanceAccountResponse struct {
	FeeTier               int    `json:"feeTier"`
	CanTrade              bool   `json:"canTrade"`
	TotalWalletBalance    string `json:"totalWalletBalance"`
	TotalUnrealizedProfit string `json:"totalUnrealizedProfit"`
	AvailableBalance      string `json:"availableBalance"`
	Assets                []struct {
		Asset            string `json:"asset"`
		WalletBalance    string `json:"walletBalance"`
		UnrealizedProfit string `json:"unrealizedProfit"`
		AvailableBalance string `json:"availableBalance"`
	} `json:"assets"`
	Positions json.RawMessage `json:"positions"`
}

// FetchAccountBalance mengambil informasi saldo dompet riil, margin tersedia, unrealized PnL,
// dan posisi terbuka langsung dari REST API Binance (GET /fapi/v2/account).
// Solusi P0 untuk mencegah "account data is stale" saat market sepi dan WebSocket idle.
func (c *Client) FetchAccountBalance(ctx context.Context) (walletBal, unrealizedPnL, availBal decimal.Decimal, positions map[string]model.LivePosition, err error) {
	respBytes, err := c.DoRequest(ctx, http.MethodGet, "/fapi/v2/account", nil, true)
	if err != nil {
		return decimal.Zero, decimal.Zero, decimal.Zero, nil, fmt.Errorf("fetch account: %w", err)
	}

	var resp BinanceAccountResponse
	if err := sonic.Unmarshal(respBytes, &resp); err != nil {
		return decimal.Zero, decimal.Zero, decimal.Zero, nil, fmt.Errorf("fetch account decode: %w (body: %s)", err, string(respBytes))
	}

	rawPositions := bytes.TrimSpace(resp.Positions)
	if len(rawPositions) == 0 || bytes.Equal(rawPositions, []byte("null")) {
		return decimal.Zero, decimal.Zero, decimal.Zero, nil, fmt.Errorf("fetch account: missing or null positions field in exchange response")
	}
	var parsedPositions []accountPositionEntry
	if err := sonic.Unmarshal(rawPositions, &parsedPositions); err != nil {
		return decimal.Zero, decimal.Zero, decimal.Zero, nil, fmt.Errorf("fetch account: decode positions: %w", err)
	}
	if len(resp.Assets) == 0 && strings.TrimSpace(resp.TotalWalletBalance) == "" {
		return decimal.Zero, decimal.Zero, decimal.Zero, nil, fmt.Errorf("fetch account: incomplete account balance payload")
	}

	// 1. Utamakan basis aset USDT agar selaras dengan ACCOUNT_UPDATE WebSocket (cegah fake drawdown jika ada saldo BNB/lainnya)
	foundUSDT := false
	for _, a := range resp.Assets {
		if strings.EqualFold(a.Asset, "USDT") {
			foundUSDT = true
			if wb, err := decimal.NewFromString(a.WalletBalance); err == nil {
				walletBal = wb
			}
			if up, err := decimal.NewFromString(a.UnrealizedProfit); err == nil {
				unrealizedPnL = up
			}
			if ab, err := decimal.NewFromString(a.AvailableBalance); err == nil {
				availBal = ab
			}
			break
		}
	}
	// Fallback ke saldo agregat hanya bila entri aset USDT tidak ditemukan
	if !foundUSDT {
		if wb, err := decimal.NewFromString(resp.TotalWalletBalance); err == nil {
			walletBal = wb
		}
		if up, err := decimal.NewFromString(resp.TotalUnrealizedProfit); err == nil {
			unrealizedPnL = up
		}
		if ab, err := decimal.NewFromString(resp.AvailableBalance); err == nil {
			availBal = ab
		}
	}

	// 2. Ekstrak posisi terbuka aktif (non-zero positionAmt) secara fail-closed
	positions = make(map[string]model.LivePosition)
	for _, p := range parsedPositions {
		sym := strings.TrimSpace(p.Symbol)
		if sym == "" {
			return decimal.Zero, decimal.Zero, decimal.Zero, nil, fmt.Errorf("fetch account: empty symbol in positions entry")
		}
		amt, amtErr := decimal.NewFromString(strings.TrimSpace(p.PositionAmt))
		if amtErr != nil {
			return decimal.Zero, decimal.Zero, decimal.Zero, nil, fmt.Errorf("fetch account: invalid positionAmt %q for %s: %w", p.PositionAmt, sym, amtErr)
		}
		if amt.IsZero() {
			continue
		}
		var side model.Side
		if amt.GreaterThan(decimal.Zero) {
			side = model.SideLong
		} else {
			side = model.SideShort
		}

		var ep, up decimal.Decimal
		if pEp, err := decimal.NewFromString(p.EntryPrice); err == nil {
			ep = pEp
		}
		if pUp, err := decimal.NewFromString(p.UnrealizedProfit); err == nil {
			up = pUp
		}

		positions[sym] = model.LivePosition{
			Symbol:        sym,
			Side:          side,
			Qty:           amt.Abs(),
			EntryPrice:    ep,
			UnrealizedPnL: up,
		}
	}

	return walletBal, unrealizedPnL, availBal, positions, nil
}

// CommissionRateResponse represents Binance USD-M Futures GET /fapi/v1/commissionRate output.
type CommissionRateResponse struct {
	Symbol              string          `json:"symbol"`
	MakerCommissionRate decimal.Decimal `json:"makerCommissionRate"`
	TakerCommissionRate decimal.Decimal `json:"takerCommissionRate"`
}

// GetCommissionRate fetches the authenticated account's maker/taker commission rates via GET /fapi/v1/commissionRate.
func (c *Client) GetCommissionRate(ctx context.Context, symbol string) (CommissionRateResponse, error) {
	sym := strings.ToUpper(strings.TrimSpace(symbol))
	if sym == "" {
		sym = "BTCUSDT"
	}
	params := url.Values{}
	params.Set("symbol", sym)

	respBytes, err := c.DoRequest(ctx, http.MethodGet, "/fapi/v1/commissionRate", params, true)
	if err != nil {
		return CommissionRateResponse{}, fmt.Errorf("get commission rate: %w", err)
	}

	var resp CommissionRateResponse
	if err := sonic.Unmarshal(respBytes, &resp); err != nil {
		return CommissionRateResponse{}, fmt.Errorf("get commission rate decode: %w", err)
	}
	if resp.Symbol == "" {
		resp.Symbol = sym
	}
	return resp, nil
}

type rawUserTrade struct {
	ID              int64  `json:"id"`
	OrderID         int64  `json:"orderId"`
	Symbol          string `json:"symbol"`
	Side            string `json:"side"`
	Price           string `json:"price"`
	Qty             string `json:"qty"`
	RealizedPnL     string `json:"realizedPnl"`
	Commission      string `json:"commission"`
	CommissionAsset string `json:"commissionAsset"`
	Time            int64  `json:"time"`
	Buyer           bool   `json:"buyer"`
	Maker           bool   `json:"maker"`
}

// FetchSymbolUserTrades retrieves recent authenticated Futures trade fills for a symbol via GET /fapi/v1/userTrades.
func (c *Client) FetchSymbolUserTrades(ctx context.Context, symbol string, startTime time.Time, limit int) ([]model.LiveUserTrade, error) {
	sym := strings.ToUpper(strings.TrimSpace(symbol))
	if sym == "" {
		return nil, fmt.Errorf("fetch userTrades: symbol is required")
	}
	if limit <= 0 {
		limit = 50
	} else if limit > 1000 {
		limit = 1000
	}
	params := url.Values{}
	params.Set("symbol", sym)
	params.Set("limit", strconv.Itoa(limit))
	if !startTime.IsZero() {
		params.Set("startTime", strconv.FormatInt(startTime.UTC().UnixMilli(), 10))
	}

	respBytes, err := c.DoRequest(ctx, http.MethodGet, "/fapi/v1/userTrades", params, true)
	if err != nil {
		return nil, fmt.Errorf("fetch userTrades: %w", err)
	}

	var raw []rawUserTrade
	if err := sonic.Unmarshal(respBytes, &raw); err != nil {
		return nil, fmt.Errorf("fetch userTrades decode: %w", err)
	}

	trades := make([]model.LiveUserTrade, 0, len(raw))
	for _, r := range raw {
		price, err := decimal.NewFromString(strings.TrimSpace(r.Price))
		if err != nil {
			continue
		}
		qty, err := decimal.NewFromString(strings.TrimSpace(r.Qty))
		if err != nil {
			continue
		}
		realized, _ := decimal.NewFromString(strings.TrimSpace(r.RealizedPnL))
		comm, _ := decimal.NewFromString(strings.TrimSpace(r.Commission))
		t := model.LiveUserTrade{
			ID:              r.ID,
			OrderID:         r.OrderID,
			Symbol:          strings.ToUpper(strings.TrimSpace(r.Symbol)),
			Side:            strings.ToUpper(strings.TrimSpace(r.Side)),
			Price:           price,
			Qty:             qty,
			RealizedPnL:     realized,
			Commission:      comm,
			CommissionAsset: strings.ToUpper(strings.TrimSpace(r.CommissionAsset)),
			Time:            time.UnixMilli(r.Time).UTC(),
			Buyer:           r.Buyer,
			Maker:           r.Maker,
		}
		if t.Symbol == "" {
			t.Symbol = sym
		}
		trades = append(trades, t)
	}
	slices.SortFunc(trades, func(a, b model.LiveUserTrade) int {
		if !a.Time.Equal(b.Time) {
			if a.Time.Before(b.Time) {
				return -1
			}
			return 1
		}
		if a.ID < b.ID {
			return -1
		}
		if a.ID > b.ID {
			return 1
		}
		return 0
	})
	return trades, nil
}

type rawIncomeRecord struct {
	Symbol     string `json:"symbol"`
	IncomeType string `json:"incomeType"`
	Income     string `json:"income"`
	Asset      string `json:"asset"`
	Time       int64  `json:"time"`
	TranID     int64  `json:"tranId"`
}

func isUSDFundingAsset(asset string) bool {
	switch strings.ToUpper(strings.TrimSpace(asset)) {
	case "", "USDT", "USDC", "BUSD", "FDUSD", "BFUSD", "USD":
		return true
	default:
		return false
	}
}

// FetchFundingIncome queries signed GET /fapi/v1/income for FUNDING_FEE records in [startTime, endTime].
// Binance removed the legacy `page` parameter on 2026-10-16, so pagination advances strictly via startTime.
// Signed sum matches Binance convention: negative = paid, positive = received (callers add it to NetPnL).
func (c *Client) FetchFundingIncome(ctx context.Context, symbol string, startTime, endTime time.Time) (decimal.Decimal, error) {
	sym := strings.ToUpper(strings.TrimSpace(symbol))
	if sym == "" {
		return decimal.Zero, fmt.Errorf("fetch funding income: symbol is required")
	}
	if startTime.IsZero() {
		return decimal.Zero, fmt.Errorf("fetch funding income: startTime is required")
	}
	if endTime.IsZero() {
		endTime = time.Now().UTC()
	}
	curStart := startTime.UTC().UnixMilli()
	endMs := endTime.UTC().UnixMilli()
	if curStart > endMs {
		return decimal.Zero, nil
	}

	const pageLimit = 1000
	const maxPages = 10
	seenTranID := make(map[int64]bool)
	total := decimal.Zero

	for pageCount := 0; pageCount < maxPages && curStart <= endMs; pageCount++ {
		params := url.Values{}
		params.Set("symbol", sym)
		params.Set("incomeType", "FUNDING_FEE")
		params.Set("limit", strconv.Itoa(pageLimit))
		params.Set("startTime", strconv.FormatInt(curStart, 10))
		params.Set("endTime", strconv.FormatInt(endMs, 10))

		respBytes, err := c.DoRequest(ctx, http.MethodGet, "/fapi/v1/income", params, true)
		if err != nil {
			return decimal.Zero, fmt.Errorf("fetch funding income: %w", err)
		}

		var rows []rawIncomeRecord
		if err := sonic.Unmarshal(respBytes, &rows); err != nil {
			return decimal.Zero, fmt.Errorf("fetch funding income decode: %w", err)
		}

		var maxTime int64
		for _, row := range rows {
			if row.Time > maxTime {
				maxTime = row.Time
			}
			if row.TranID != 0 {
				if seenTranID[row.TranID] {
					continue
				}
				seenTranID[row.TranID] = true
			}
			if !strings.EqualFold(strings.TrimSpace(row.IncomeType), "FUNDING_FEE") {
				continue
			}
			if !isUSDFundingAsset(row.Asset) {
				continue
			}
			inc, err := decimal.NewFromString(strings.TrimSpace(row.Income))
			if err != nil {
				continue
			}
			total = total.Add(inc)
		}

		if len(rows) < pageLimit || maxTime < curStart {
			break
		}
		curStart = maxTime + 1
	}

	return total, nil
}

// APIKeyPermissions captures the security-critical flags returned by Binance GET /sapi/v1/account/apiRestrictions.
type APIKeyPermissions struct {
	IPRestrict               bool `json:"ipRestrict"`
	EnableWithdrawals        bool `json:"enableWithdrawals"`
	EnableInternalTransfer   bool `json:"enableInternalTransfer"`
	PermitsUniversalTransfer bool `json:"permitsUniversalTransfer"`
	EnableFutures            bool `json:"enableFutures"`
}

// GetAPIKeyPermissions queries signed GET {SpotBaseURL}/sapi/v1/account/apiRestrictions.
func (c *Client) GetAPIKeyPermissions(ctx context.Context) (APIKeyPermissions, error) {
	if strings.TrimSpace(c.SpotBaseURL) == "" {
		return APIKeyPermissions{}, fmt.Errorf("get api key permissions: SpotBaseURL is not configured")
	}
	respBytes, err := c.doSignedRequestAtBaseURL(ctx, c.SpotBaseURL, http.MethodGet, "/sapi/v1/account/apiRestrictions", nil)
	if err != nil {
		return APIKeyPermissions{}, fmt.Errorf("get api key permissions: %w", err)
	}
	var perms APIKeyPermissions
	if err := sonic.Unmarshal(respBytes, &perms); err != nil {
		return APIKeyPermissions{}, fmt.Errorf("get api key permissions decode: %w", err)
	}
	return perms, nil
}

// ValidateLiveAPIKeyPermissions enforces least-privilege mainnet API key settings.
func ValidateLiveAPIKeyPermissions(perms APIKeyPermissions) error {
	var violations []string
	if perms.EnableWithdrawals {
		violations = append(violations, "enableWithdrawals=true")
	}
	if perms.EnableInternalTransfer {
		violations = append(violations, "enableInternalTransfer=true")
	}
	if perms.PermitsUniversalTransfer {
		violations = append(violations, "permitsUniversalTransfer=true")
	}
	if !perms.IPRestrict {
		violations = append(violations, "ipRestrict=false")
	}
	if !perms.EnableFutures {
		violations = append(violations, "enableFutures=false")
	}
	if len(violations) > 0 {
		return fmt.Errorf("exchange CRITICAL: unsafe live API key permissions (%s)", strings.Join(violations, ", "))
	}
	return nil
}

// GetDualSidePosition queries signed GET /fapi/v1/positionSide/dual to verify One-Way vs Hedge mode.
func (c *Client) GetDualSidePosition(ctx context.Context) (bool, error) {
	respBytes, err := c.DoRequest(ctx, http.MethodGet, "/fapi/v1/positionSide/dual", nil, true)
	if err != nil {
		return false, fmt.Errorf("get dualSidePosition: %w", err)
	}
	var resp struct {
		DualSidePosition *bool `json:"dualSidePosition"`
	}
	if err := sonic.Unmarshal(respBytes, &resp); err != nil {
		return false, fmt.Errorf("get dualSidePosition decode: %w", err)
	}
	if resp.DualSidePosition == nil {
		return false, fmt.Errorf("get dualSidePosition: missing dualSidePosition field")
	}
	return *resp.DualSidePosition, nil
}
