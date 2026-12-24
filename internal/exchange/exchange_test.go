package exchange

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/shopspring/decimal"
	"trml/internal/model"
)

func TestClientSignatureAndAuth(t *testing.T) {
	var receivedKey, receivedSig, receivedTimestamp string

	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		receivedKey = r.Header.Get("X-MBX-APIKEY")
		_ = r.ParseForm()
		receivedSig = r.Form.Get("signature")
		receivedTimestamp = r.Form.Get("timestamp")

		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"orderId": 1234567, "status": "NEW"}`))
	}))
	defer ts.Close()

	client := NewClient(ts.URL, "TEST_API_KEY", "TEST_SECRET_KEY")
	params := url.Values{}
	params.Set("symbol", "BTCUSDT")

	resp, err := client.DoRequest(context.Background(), http.MethodPost, "/fapi/v1/order", params, true)
	if err != nil {
		t.Fatalf("unexpected request error: %v (resp: %s)", err, string(resp))
	}

	if receivedKey != "TEST_API_KEY" {
		t.Errorf("expected X-MBX-APIKEY 'TEST_API_KEY', got: %s", receivedKey)
	}
	if receivedSig == "" {
		t.Errorf("expected non-empty HMAC signature")
	}
	if receivedTimestamp == "" {
		t.Errorf("expected non-empty timestamp")
	}
}

func TestMarketDataEndpoints(t *testing.T) {
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/fapi/v1/exchangeInfo":
			_, _ = w.Write([]byte(`{
				"symbols": [{
					"symbol": "BTCUSDT",
					"contractType": "PERPETUAL",
					"status": "TRADING",
					"filters": [
						{"filterType": "PRICE_FILTER", "tickSize": "0.10"},
						{"filterType": "LOT_SIZE", "stepSize": "0.001", "minQty": "0.001"},
						{"filterType": "MIN_NOTIONAL", "notional": "5.0"}
					]
				}]
			}`))
		case "/fapi/v1/ticker/24hr":
			_, _ = w.Write([]byte(`[{"symbol": "BTCUSDT", "quoteVolume": "125000000.50"}]`))
		case "/fapi/v1/ticker/bookTicker":
			_, _ = w.Write([]byte(`[{"symbol": "BTCUSDT", "bidPrice": "65000.10", "askPrice": "65000.20"}]`))
		case "/fapi/v1/klines":
			_, _ = w.Write([]byte(`[
				[1700000000000, "65000.0", "65100.0", "64900.0", "65050.0", "100.0", 1700000299999, "6500000.0", 500, "60.0", "3900000.0", "0"]
			]`))
		case "/fapi/v1/openInterest":
			_, _ = w.Write([]byte(`{"symbol": "BTCUSDT", "openInterest": "25000.5", "time": 1700000000000}`))
		case "/futures/data/openInterestHist":
			_, _ = w.Write([]byte(`[
				{"symbol": "BTCUSDT", "sumOpenInterest": "24950.0", "timestamp": 1699999700000},
				{"symbol": "BTCUSDT", "sumOpenInterest": "25000.5", "timestamp": 1700000000000}
			]`))
		case "/fapi/v1/listenKey":
			if r.Method == http.MethodPost {
				_, _ = w.Write([]byte(`{"listenKey": "test_listen_key_12345"}`))
			} else {
				w.WriteHeader(http.StatusOK)
			}
		case "/fapi/v1/order":
			if r.Method == http.MethodGet {
				_, _ = w.Write([]byte(`{
					"clientOrderId": "ENTRY_BTC_123",
					"orderId": 888999,
					"symbol": "BTCUSDT",
					"side": "BUY",
					"status": "FILLED",
					"origQty": "0.5",
					"executedQty": "0.5",
					"reduceOnly": false,
					"time": 1700000000000
				}`))
			} else {
				w.WriteHeader(http.StatusOK)
			}
		case "/fapi/v2/positionRisk":
			_, _ = w.Write([]byte(`[
				{
					"symbol": "BTCUSDT",
					"positionAmt": "-0.050",
					"entryPrice": "81000.0",
					"markPrice": "80850.0",
					"unRealizedProfit": "7.500",
					"liquidationPrice": "95000.0",
					"leverage": "8",
					"marginType": "isolated",
					"positionSide": "BOTH"
				}
			]`))
		case "/fapi/v1/commissionRate":
			if r.URL.Query().Get("symbol") != "BTCUSDT" || r.URL.Query().Get("signature") == "" {
				w.WriteHeader(http.StatusBadRequest)
				return
			}
			_, _ = w.Write([]byte(`{"symbol":"BTCUSDT","makerCommissionRate":"0.0002","takerCommissionRate":"0.0005"}`))
		case "/fapi/v1/openOrders":
			_, _ = w.Write([]byte(`[
				{
					"clientOrderId": "ALGO_SL_BTCUSDT_1",
					"orderId": 991122,
					"symbol": "BTCUSDT",
					"side": "BUY",
					"status": "NEW",
					"origQty": "0.050",
					"price": "0",
					"stopPrice": "81500.0",
					"reduceOnly": true
				}
			]`))
		case "/fapi/v1/openAlgoOrders":
			_, _ = w.Write([]byte(`[
				{
					"algoId": 881122,
					"clientAlgoId": "ALGO_SL_BTCUSDT_2",
					"algoType": "CONDITIONAL",
					"orderType": "STOP_MARKET",
					"symbol": "BTCUSDT",
					"side": "SELL",
					"quantity": "0.100",
					"algoStatus": "NEW",
					"triggerPrice": "81000.0",
					"reduceOnly": true
				}
			]`))
		case "/fapi/v2/account":
			_, _ = w.Write([]byte(`{
				"feeTier": 0,
				"canTrade": true,
				"totalWalletBalance": "1500.50",
				"totalUnrealizedProfit": "25.30",
				"availableBalance": "1200.00",
				"assets": [
					{
						"asset": "USDT",
						"walletBalance": "1500.50",
						"unrealizedProfit": "25.30",
						"availableBalance": "1200.00"
					}
				],
				"positions": [
					{
						"symbol": "BTCUSDT",
						"positionAmt": "0.100",
						"entryPrice": "65000.00",
						"unrealizedProfit": "25.30",
						"positionSide": "BOTH"
					}
				]
			}`))
		default:
			http.NotFound(w, r)
		}
	}))
	defer ts.Close()

	client := NewClient(ts.URL, "KEY", "SECRET")
	ctx := context.Background()

	// 1. ExchangeInfo
	filters, err := client.FetchExchangeInfo(ctx)
	if err != nil || len(filters) == 0 {
		t.Fatalf("fetch exchange info failed: %v", err)
	}
	btcFilter, ok := filters["BTCUSDT"]
	if !ok || btcFilter.TickSize.String() != "0.1" {
		t.Errorf("expected BTCUSDT tickSize 0.1, got %v", btcFilter)
	}

	// 2. 24h Tickers
	volMap, err := client.Fetch24hTickers(ctx)
	if err != nil || volMap["BTCUSDT"] <= 100000000.0 {
		t.Fatalf("fetch 24h tickers failed: %v, vol: %f", err, volMap["BTCUSDT"])
	}

	// 3. Book Tickers
	bookMap, err := client.FetchBookTickers(ctx)
	if err != nil || bookMap["BTCUSDT"].BestBid != 65000.10 {
		t.Fatalf("fetch book tickers failed: %v, book: %+v", err, bookMap["BTCUSDT"])
	}

	// 4. Klines
	klines, err := client.FetchKlines(ctx, "BTCUSDT", "5m", 1)
	if err != nil || len(klines) != 1 || klines[0].Close != 65050.0 {
		t.Fatalf("fetch klines failed: %v", err)
	}

	// 5. Open Interest
	oi, err := client.FetchOpenInterest(ctx, "BTCUSDT")
	if err != nil || oi != 25000.5 {
		t.Fatalf("fetch open interest failed: %v, oi: %f", err, oi)
	}

	// 5b. Open Interest History (Bootstrap)
	hist, err := client.FetchOpenInterestHist(ctx, "BTCUSDT", 2)
	if err != nil || len(hist) != 2 || hist[0].SumOpenInterest != "24950.0" {
		t.Fatalf("fetch open interest hist failed: %v, hist: %+v", err, hist)
	}

	// 6. ListenKey
	lKey, err := client.CreateListenKey(ctx)
	if err != nil || lKey != "test_listen_key_12345" {
		t.Fatalf("create listenKey failed: %v", err)
	}
	err = client.KeepAliveListenKey(ctx)
	if err != nil {
		t.Fatalf("keepalive listenKey failed: %v", err)
	}

	// 7. QueryOrder
	ordRec, err := client.QueryOrder(ctx, "BTCUSDT", "ENTRY_BTC_123")
	if err != nil {
		t.Fatalf("query order failed: %v", err)
	}
	if ordRec.ExchangeOrderID != 888999 || ordRec.Status != model.StatusFilled || !ordRec.IsEntry {
		t.Errorf("unexpected query order result: %+v", ordRec)
	}

	// 8. GetPositionRisk (TD-02)
	posRisk, err := client.GetPositionRisk(ctx, "BTCUSDT")
	if err != nil || len(posRisk) != 1 || posRisk[0].Symbol != "BTCUSDT" {
		t.Fatalf("get position risk failed: %v, pos: %+v", err, posRisk)
	}

	// 9. GetOpenOrders (TD-02)
	openOrds, err := client.GetOpenOrders(ctx, "BTCUSDT")
	if err != nil || len(openOrds) != 1 || openOrds[0].OrderID != 991122 || openOrds[0].ClientOrderID != "ALGO_SL_BTCUSDT_1" {
		t.Fatalf("get open orders failed: %v, orders: %+v", err, openOrds)
	}

	// 9b. GetOpenAlgoOrders
	openAlgoOrds, err := client.GetOpenAlgoOrders(ctx, "BTCUSDT")
	if err != nil || len(openAlgoOrds) != 1 || openAlgoOrds[0].AlgoID != 881122 || openAlgoOrds[0].TriggerPrice != "81000.0" {
		t.Fatalf("get open algo orders failed: %v, orders: %+v", err, openAlgoOrds)
	}

	// 10. FetchAccountBalance (P0-2 Anti-Staleness)
	wb, up, ab, pos, err := client.FetchAccountBalance(ctx)
	if err != nil {
		t.Fatalf("fetch account balance failed: %v", err)
	}
	if !wb.Equal(decimal.RequireFromString("1500.50")) {
		t.Errorf("expected wallet balance 1500.50, got %s", wb)
	}
	if !up.Equal(decimal.RequireFromString("25.30")) {
		t.Errorf("expected unrealized PnL 25.30, got %s", up)
	}
	if !ab.Equal(decimal.RequireFromString("1200.00")) {
		t.Errorf("expected available balance 1200.00, got %s", ab)
	}
	if p, ok := pos["BTCUSDT"]; !ok || p.Side != model.SideLong || !p.Qty.Equal(decimal.RequireFromString("0.100")) {
		t.Errorf("unexpected position map: %+v", pos)
	}

	// 11. GetCommissionRate preflight
	comm, err := client.GetCommissionRate(ctx, "BTCUSDT")
	if err != nil {
		t.Fatalf("get commission rate failed: %v", err)
	}
	if comm.Symbol != "BTCUSDT" || !comm.MakerCommissionRate.Equal(decimal.RequireFromString("0.0002")) || !comm.TakerCommissionRate.Equal(decimal.RequireFromString("0.0005")) {
		t.Errorf("unexpected commission rate response: %+v", comm)
	}
}

func TestCircuitBreakerHTTP418(t *testing.T) {
	reqCount := 0
	futureBanMs := time.Now().Add(10 * time.Minute).UnixMilli()

	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		reqCount++
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(418)
		_, _ = w.Write([]byte(fmt.Sprintf(`{"code":-1003,"msg":"IP: 202.154.12.9 is banned until %d. Please use the Binance UI or webhooks to perform this action."}`, futureBanMs)))
	}))
	defer ts.Close()

	client := NewClient(ts.URL, "KEY", "SECRET")

	// Panggilan pertama: harus menerima HTTP 418 dan TIDAK melakukan retry
	_, err := client.DoRequest(context.Background(), http.MethodGet, "/fapi/v1/openInterest", nil, false)
	if err == nil {
		t.Fatalf("expected error from 418, got nil")
	}

	if reqCount != 1 {
		t.Errorf("expected exactly 1 request (no retry on 418), got %d", reqCount)
	}

	banned, until := client.IsIPBanned()
	if !banned {
		t.Fatalf("expected client to be flagged as IP banned")
	}
	if until.UnixMilli() != futureBanMs {
		t.Errorf("expected ban until %d, got %d", futureBanMs, until.UnixMilli())
	}

	// Panggilan kedua: harus langsung ditolak oleh circuit breaker TANPA memanggil HTTP server
	_, err2 := client.DoRequest(context.Background(), http.MethodGet, "/fapi/v1/openInterest", nil, false)
	if err2 == nil {
		t.Fatalf("expected circuit breaker error on second request, got nil")
	}
	if !strings.Contains(err2.Error(), "outgoing requests paused due to active Binance IP ban") {
		t.Errorf("unexpected error message: %v", err2)
	}

	if reqCount != 1 {
		t.Errorf("expected reqCount to remain 1 after second request, got %d", reqCount)
	}
}

func TestPlaceAlgoOrder_IdempotencyOpenAlgoOrders(t *testing.T) {
	var postAlgoAttempts int
	var openAlgoQueries int
	var regularOrderQueries int

	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/fapi/v1/algoOrder":
			postAlgoAttempts++
			w.WriteHeader(http.StatusInternalServerError)
			_, _ = w.Write([]byte(`{"code":-1000,"msg":"internal error"}`))
		case "/fapi/v1/openAlgoOrders":
			openAlgoQueries++
			_, _ = w.Write([]byte(`[
				{"algoId":778899,"clientAlgoId":"ALGO_SL_BTC_1","symbol":"BTCUSDT","algoStatus":"NEW"}
			]`))
		case "/fapi/v1/order":
			regularOrderQueries++
			http.NotFound(w, r)
		default:
			http.NotFound(w, r)
		}
	}))
	defer ts.Close()

	client := NewClient(ts.URL, "KEY", "SECRET")
	algoID, err := client.PlaceAlgoOrder(context.Background(), "BTCUSDT", model.SideShort, "STOP_MARKET", decimal.NewFromFloat(0.1), decimal.NewFromFloat(85000), "ALGO_SL_BTC_1")
	if err != nil {
		t.Fatalf("expected algo idempotency recovery without error, got: %v", err)
	}
	if algoID != 778899 {
		t.Fatalf("expected recovered algoId 778899, got %d", algoID)
	}
	if postAlgoAttempts != 1 || openAlgoQueries != 1 {
		t.Fatalf("expected 1 algo POST and 1 openAlgoOrders query, got post=%d openAlgo=%d", postAlgoAttempts, openAlgoQueries)
	}
	if regularOrderQueries != 0 {
		t.Fatalf("expected 0 /fapi/v1/order queries for algo idempotency, got %d", regularOrderQueries)
	}
}

func TestPlaceAlgoOrder_RejectsClientAlgoIDExceeding36Chars(t *testing.T) {
	client := NewClient("http://127.0.0.1:0", "KEY", "SECRET")
	tooLongID := strings.Repeat("A", 37)
	_, err := client.PlaceAlgoOrder(context.Background(), "1000PEPEUSDT", model.SideShort, "STOP_MARKET", decimal.NewFromFloat(10), decimal.NewFromFloat(0.01), tooLongID)
	if err == nil || !strings.Contains(err.Error(), "exceeds 36 chars") {
		t.Fatalf("expected error rejecting clientAlgoId > 36 chars, got: %v", err)
	}
}

func TestInitAndVerifySymbol_FailClosedOnInvalidDualSideJSON(t *testing.T) {
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/fapi/v1/positionSide/dual" {
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(`{invalid_json`))
			return
		}
		http.NotFound(w, r)
	}))
	defer ts.Close()

	client := NewClient(ts.URL, "KEY", "SECRET")
	ok, err := client.InitAndVerifySymbol(context.Background(), "BTCUSDT", 8)
	if ok || err == nil || !strings.Contains(err.Error(), "decode position mode") {
		t.Fatalf("expected fail-closed JSON decode error, got ok=%v err=%v", ok, err)
	}
}

func TestInitAndVerifySymbol_VerifiesAndFailsClosedOnRiskMismatch(t *testing.T) {
	marginType := "CROSSED"
	lev := "8"
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/fapi/v1/positionSide/dual":
			_, _ = w.Write([]byte(`{"dualSidePosition":false}`))
		case "/fapi/v1/marginType", "/fapi/v1/leverage":
			_, _ = w.Write([]byte(`{"code":200,"msg":"success"}`))
		case "/fapi/v2/positionRisk":
			_, _ = w.Write([]byte(fmt.Sprintf(`[{"symbol":"BTCUSDT","positionAmt":"0","marginType":"%s","leverage":"%s"}]`, marginType, lev)))
		default:
			http.NotFound(w, r)
		}
	}))
	defer ts.Close()

	client := NewClient(ts.URL, "KEY", "SECRET")
	if ok, err := client.InitAndVerifySymbol(context.Background(), "BTCUSDT", 8); ok || err == nil || !strings.Contains(err.Error(), "marginType") {
		t.Fatalf("expected mismatch marginType error, got ok=%v err=%v", ok, err)
	}

	marginType = "isolated"
	lev = "10"
	if ok, err := client.InitAndVerifySymbol(context.Background(), "BTCUSDT", 8); ok || err == nil || !strings.Contains(err.Error(), "leverage") {
		t.Fatalf("expected mismatch leverage error, got ok=%v err=%v", ok, err)
	}

	lev = "8"
	if ok, err := client.InitAndVerifySymbol(context.Background(), "BTCUSDT", 8); !ok || err != nil {
		t.Fatalf("expected InitAndVerifySymbol success when verified isolated & 8x, got ok=%v err=%v", ok, err)
	}
}

func TestExchangeSignaturePlacement_AlgoType_1021_And_USDTBasis(t *testing.T) {
	var lastAlgoBody, lastMarketBody, lastGetQuery string
	var orderAttempts atomic.Int32
	var timeSynced atomic.Bool

	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		bodyBytes, _ := io.ReadAll(r.Body)
		rawBody := string(bodyBytes)
		switch r.URL.Path {
		case "/fapi/v1/time":
			timeSynced.Store(true)
			_, _ = w.Write([]byte(fmt.Sprintf(`{"serverTime":%d}`, time.Now().UnixMilli())))
		case "/fapi/v1/algoOrder":
			lastAlgoBody = rawBody
			_, _ = w.Write([]byte(`{"algoId":778899,"clientAlgoId":"ALGO_SL_1"}`))
		case "/fapi/v1/order":
			if r.Method == http.MethodGet {
				lastGetQuery = r.URL.RawQuery
				_, _ = w.Write([]byte(`{"orderId":10,"clientOrderId":"IDEMP_EXP","status":"EXPIRED","executedQty":"0"}`))
				return
			}
			parsedForm, _ := url.ParseQuery(rawBody)
			if parsedForm.Get("newClientOrderId") == "RETRY_1021" && orderAttempts.Add(1) == 1 {
				w.WriteHeader(http.StatusBadRequest)
				_, _ = w.Write([]byte(`{"code":-1021,"msg":"Timestamp for this request is outside of the recvWindow."}`))
				return
			}
			lastMarketBody = rawBody
			_, _ = w.Write([]byte(`{"orderId":555,"status":"FILLED","avgPrice":"100.0","executedQty":"1.0"}`))
		case "/fapi/v2/account":
			// TotalWalletBalance includes $15 BNB, while USDT asset is $125.00
			_, _ = w.Write([]byte(`{
				"totalWalletBalance":"140.00",
				"totalUnrealizedProfit":"2.00",
				"availableBalance":"135.00",
				"assets":[
					{"asset":"BNB","walletBalance":"0.025"},
					{"asset":"USDT","walletBalance":"125.00","unrealizedProfit":"2.00","availableBalance":"120.00"}
				],
				"positions":[]
			}`))
		case "/fapi/v1/positionSide/dual":
			_, _ = w.Write([]byte(`{"dualSidePosition":false}`))
		case "/fapi/v1/marginType", "/fapi/v1/leverage":
			_, _ = w.Write([]byte(`{"code":200}`))
		case "/fapi/v2/positionRisk":
			_, _ = w.Write([]byte(`[]`))
		default:
			http.NotFound(w, r)
		}
	}))
	defer ts.Close()

	client := NewClient(ts.URL, "KEY", "SECRET")
	ctx := context.Background()

	// 1. PlaceAlgoOrder uses type=STOP_MARKET (not orderType) and signature= at very end
	algoID, err := client.PlaceAlgoOrder(ctx, "BTCUSDT", model.SideShort, "STOP_MARKET", decimal.NewFromFloat(0.1), decimal.NewFromFloat(60000), "ALGO_SL_1")
	if err != nil || algoID != 778899 {
		t.Fatalf("PlaceAlgoOrder failed: algoID=%d err=%v", algoID, err)
	}
	parsedAlgo, _ := url.ParseQuery(lastAlgoBody)
	if parsedAlgo.Get("type") != "STOP_MARKET" || parsedAlgo.Get("orderType") != "" {
		t.Fatalf("expected type=STOP_MARKET and no orderType param, got body=%s", lastAlgoBody)
	}
	if !strings.Contains(lastAlgoBody, "&signature=") || strings.Contains(strings.Split(lastAlgoBody, "&signature=")[1], "&") {
		t.Fatalf("expected &signature=<hex> strictly at end of algoOrder body, got: %s", lastAlgoBody)
	}

	// 2. -1021 triggers SyncServerTime and retries successfully + PlaceMarketClose sends newOrderRespType=RESULT
	_, _, _, err = client.PlaceMarketClose(ctx, "ETHUSDT", model.SideShort, decimal.NewFromFloat(1.0), "RETRY_1021")
	if err != nil || !timeSynced.Load() || orderAttempts.Load() != 2 {
		t.Fatalf("expected -1021 auto resync and retry success, synced=%v attempts=%d err=%v", timeSynced.Load(), orderAttempts.Load(), err)
	}
	if !strings.Contains(lastMarketBody, "newOrderRespType=RESULT") || strings.Contains(strings.Split(lastMarketBody, "&signature=")[1], "&") {
		t.Fatalf("expected newOrderRespType=RESULT and trailing signature, got: %s", lastMarketBody)
	}

	// 3. FetchAccountBalance uses USDT asset balance (125.00), ignoring TotalWalletBalance (140.00 w/ BNB)
	wb, up, ab, _, err := client.FetchAccountBalance(ctx)
	if err != nil || !wb.Equal(decimal.NewFromFloat(125.0)) || !up.Equal(decimal.NewFromFloat(2.0)) || !ab.Equal(decimal.NewFromFloat(120.0)) {
		t.Fatalf("expected USDT basis 125/2/120, got wb=%s up=%s ab=%s err=%v", wb, up, ab, err)
	}

	// 4. InitAndVerifySymbol fails closed when positionRisk omits symbol
	if ok, err := client.InitAndVerifySymbol(ctx, "BTCUSDT", 8); ok || err == nil || !strings.Contains(err.Error(), "missing from positionRisk") {
		t.Fatalf("expected fail-closed missing symbol error, got ok=%v err=%v", ok, err)
	}

	// 5. verifyPostOrderIdempotency rejects EXPIRED zero-fill orders and keeps trailing signature on GET query
	idempParams := url.Values{}
	idempParams.Set("symbol", "BTCUSDT")
	idempParams.Set("newClientOrderId", "IDEMP_EXP")
	if _, ok := client.verifyPostOrderIdempotency(ctx, "/fapi/v1/order", idempParams); ok {
		t.Fatalf("expected verifyPostOrderIdempotency to reject EXPIRED zero-fill order")
	}
	if !strings.Contains(lastGetQuery, "&signature=") || strings.Contains(strings.Split(lastGetQuery, "&signature=")[1], "&") {
		t.Fatalf("expected GET query trailing signature, got: %s", lastGetQuery)
	}
}

func TestDoRequest_PostOrderFailClosedOnAmbiguousNetworkAnd5xx(t *testing.T) {
	var postOrderAttempts atomic.Int32
	var postAlgoAttempts atomic.Int32
	var getOrderMode atomic.Int32 // 0: 502 error (ambiguous), 1: -2013 not found, 2: FILLED exists

	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/fapi/v1/order":
			if r.Method == http.MethodPost {
				n := postOrderAttempts.Add(1)
				if getOrderMode.Load() == 1 && n == 2 {
					_, _ = w.Write([]byte(`{"orderId":9001,"clientOrderId":"CID_1","status":"FILLED","avgPrice":"100","executedQty":"1"}`))
					return
				}
				w.WriteHeader(http.StatusBadGateway)
				_, _ = w.Write([]byte(`{"code":0,"msg":"bad gateway"}`))
				return
			}
			// GET /fapi/v1/order idempotency check
			switch getOrderMode.Load() {
			case 0:
				w.WriteHeader(http.StatusServiceUnavailable)
				_, _ = w.Write([]byte(`upstream unavailable`))
			case 1:
				w.WriteHeader(http.StatusBadRequest)
				_, _ = w.Write([]byte(`{"code":-2013,"msg":"Order does not exist."}`))
			case 2:
				_, _ = w.Write([]byte(`{"orderId":9002,"clientOrderId":"CID_2","status":"FILLED","avgPrice":"100","executedQty":"1"}`))
			}
		case "/fapi/v1/algoOrder":
			if r.Method == http.MethodPost {
				postAlgoAttempts.Add(1)
				w.WriteHeader(http.StatusGatewayTimeout)
				_, _ = w.Write([]byte(`timeout`))
				return
			}
		case "/fapi/v1/openAlgoOrders":
			// Even empty array or error must not fail-open retry POST /algoOrder
			_, _ = w.Write([]byte(`[]`))
		default:
			http.NotFound(w, r)
		}
	}))
	defer ts.Close()

	client := NewClient(ts.URL, "KEY", "SECRET")
	ctx := context.Background()

	// 1. Ambiguous 502 + GET 503 -> MUST abort after 1 POST attempt (fail closed!)
	params := url.Values{}
	params.Set("symbol", "BTCUSDT")
	params.Set("newClientOrderId", "CID_AMB")
	if _, err := client.DoRequest(ctx, http.MethodPost, "/fapi/v1/order", params, true); err == nil {
		t.Fatalf("expected error on ambiguous POST /order 502")
	}
	if postOrderAttempts.Load() != 1 {
		t.Fatalf("expected fail-closed 1 POST /order attempt on ambiguous verify error, got %d", postOrderAttempts.Load())
	}

	// 2. Explicit -2013 -> allowed to retry once and succeed
	postOrderAttempts.Store(0)
	getOrderMode.Store(1)
	if _, err := client.DoRequest(ctx, http.MethodPost, "/fapi/v1/order", params, true); err != nil {
		t.Fatalf("expected retry to succeed after explicit -2013 not found, got %v", err)
	}
	if postOrderAttempts.Load() != 2 {
		t.Fatalf("expected 2 POST /order attempts after -2013, got %d", postOrderAttempts.Load())
	}

	// 3. Confirmed exists in GET -> returns existing body without retrying POST
	postOrderAttempts.Store(0)
	getOrderMode.Store(2)
	body, err := client.DoRequest(ctx, http.MethodPost, "/fapi/v1/order", params, true)
	if err != nil || !strings.Contains(string(body), "9002") || postOrderAttempts.Load() != 1 {
		t.Fatalf("expected existing order body with 1 POST attempt, body=%s err=%v attempts=%d", string(body), err, postOrderAttempts.Load())
	}

	// 4. POST /algoOrder ambiguous 504 -> MUST abort after 1 attempt
	algoParams := url.Values{}
	algoParams.Set("symbol", "BTCUSDT")
	algoParams.Set("clientAlgoId", "ALGO_AMB")
	if _, err := client.DoRequest(ctx, http.MethodPost, "/fapi/v1/algoOrder", algoParams, true); err == nil {
		t.Fatalf("expected error on ambiguous POST /algoOrder 504")
	}
	if postAlgoAttempts.Load() != 1 {
		t.Fatalf("expected fail-closed 1 POST /algoOrder attempt, got %d", postAlgoAttempts.Load())
	}

	// 5. POST /order type=MARKET with -2013 after 502 -> MUST NOT retry MARKET order (prevents double entry/close)
	postOrderAttempts.Store(0)
	getOrderMode.Store(1)
	mktParams := url.Values{}
	mktParams.Set("symbol", "BTCUSDT")
	mktParams.Set("type", "MARKET")
	mktParams.Set("newClientOrderId", "MKT_AMB")
	if _, err := client.DoRequest(ctx, http.MethodPost, "/fapi/v1/order", mktParams, true); err == nil {
		t.Fatalf("expected MARKET POST /order 502 + -2013 to abort fail-closed")
	}
	if postOrderAttempts.Load() != 1 {
		t.Fatalf("expected fail-closed 1 attempt for MARKET POST /order even on -2013, got %d", postOrderAttempts.Load())
	}
}

func TestPlaceLimitClose_GTXFallsBackToGTCAndReturnsActualClientOrderID(t *testing.T) {
	var attempts atomic.Int32
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if r.URL.Path == "/fapi/v1/order" && r.Method == http.MethodPost {
			n := attempts.Add(1)
			rawBody := make([]byte, 4096)
			readN, _ := r.Body.Read(rawBody)
			vals, _ := url.ParseQuery(string(rawBody[:readN]))
			if n == 1 {
				if vals.Get("timeInForce") != "GTX" {
					t.Fatalf("expected first attempt GTX, got %s", vals.Get("timeInForce"))
				}
				w.WriteHeader(http.StatusBadRequest)
				_, _ = w.Write([]byte(`{"code":-5022,"msg":"Post Only order will be rejected"}`))
				return
			}
			if vals.Get("timeInForce") != "GTC" {
				t.Fatalf("expected fallback attempt GTC, got %s", vals.Get("timeInForce"))
			}
			cid := vals.Get("newClientOrderId")
			_, _ = w.Write([]byte(fmt.Sprintf(`{"orderId":55123,"clientOrderId":%q,"status":"NEW"}`, cid)))
		}
	}))
	defer ts.Close()

	client := NewClient(ts.URL, "KEY", "SECRET")
	oid, actualCID, err := client.PlaceLimitClose(context.Background(), "ETHUSDT", model.SideLong, decimal.NewFromFloat(1.0), decimal.NewFromFloat(2500), "ORIG_TP1_CID")
	if err != nil || oid != 55123 {
		t.Fatalf("PlaceLimitClose fallback failed: oid=%d actualCID=%q err=%v", oid, actualCID, err)
	}
	if actualCID == "" || actualCID == "ORIG_TP1_CID" || !strings.HasPrefix(actualCID, "ALGO_TP1_") {
		t.Fatalf("expected actual regenerated ALGO_TP1 clientOrderId returned, got %q", actualCID)
	}
}

func TestEnsureOneWayMode_And_InitAndVerifySymbolMarginAndLeverage(t *testing.T) {
	var dualCalls atomic.Int32
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/fapi/v1/positionSide/dual":
			dualCalls.Add(1)
			_, _ = w.Write([]byte(`{"dualSidePosition":false}`))
		case "/fapi/v1/marginType", "/fapi/v1/leverage":
			_, _ = w.Write([]byte(`{"code":200}`))
		case "/fapi/v2/positionRisk":
			_, _ = w.Write([]byte(`[{"symbol":"SOLUSDT","marginType":"isolated","leverage":"8"}]`))
		default:
			http.NotFound(w, r)
		}
	}))
	defer ts.Close()

	client := NewClient(ts.URL, "KEY", "SECRET")
	ctx := context.Background()
	if err := client.EnsureOneWayMode(ctx); err != nil {
		t.Fatalf("EnsureOneWayMode failed: %v", err)
	}
	if dualCalls.Load() != 1 {
		t.Fatalf("expected 1 dual position check, got %d", dualCalls.Load())
	}
	ok, err := client.InitAndVerifySymbolMarginAndLeverage(ctx, "SOLUSDT", 8)
	if err != nil || !ok {
		t.Fatalf("InitAndVerifySymbolMarginAndLeverage failed: ok=%v err=%v", ok, err)
	}
	if dualCalls.Load() != 1 {
		t.Fatalf("expected InitAndVerifySymbolMarginAndLeverage NOT to call /positionSide/dual, total dual calls=%d", dualCalls.Load())
	}
}

func TestFetchExchangeInfo_ParsesMarketLotSizeAndMaxQty(t *testing.T) {
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte(`{
			"symbols": [{
				"symbol": "DOGEUSDT",
				"contractType": "PERPETUAL",
				"status": "TRADING",
				"filters": [
					{"filterType": "PRICE_FILTER", "tickSize": "0.0001"},
					{"filterType": "LOT_SIZE", "stepSize": "1", "minQty": "1", "maxQty": "10000000"},
					{"filterType": "MARKET_LOT_SIZE", "stepSize": "10", "minQty": "5", "maxQty": "250000"},
					{"filterType": "MIN_NOTIONAL", "notional": "5.0"}
				]
			}]
		}`))
	}))
	defer ts.Close()

	client := NewClient(ts.URL, "", "")
	filters, err := client.FetchExchangeInfo(context.Background())
	if err != nil {
		t.Fatalf("FetchExchangeInfo failed: %v", err)
	}
	ef, ok := filters["DOGEUSDT"]
	if !ok {
		t.Fatalf("expected DOGEUSDT in filters")
	}
	if !ef.MaxQty.Equal(decimal.NewFromInt(10000000)) ||
		!ef.MarketStepSize.Equal(decimal.NewFromInt(10)) ||
		!ef.MarketMinQty.Equal(decimal.NewFromInt(5)) ||
		!ef.MarketMaxQty.Equal(decimal.NewFromInt(250000)) {
		t.Fatalf("unexpected parsed MARKET_LOT_SIZE / MaxQty fields: %+v", ef)
	}
}

func TestFetchKlines_PaginatesBeyond1500(t *testing.T) {
	base := time.Date(2026, 11, 1, 0, 0, 0, 0, time.UTC)
	totalBars := 2200
	step := 5 * time.Minute
	var pageCalls atomic.Int32

	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/fapi/v1/klines" {
			http.NotFound(w, r)
			return
		}
		pageCalls.Add(1)
		lim, _ := strconv.Atoi(r.URL.Query().Get("limit"))
		endMsStr := r.URL.Query().Get("endTime")
		endIdx := totalBars
		if endMsStr != "" {
			endMs, _ := strconv.ParseInt(endMsStr, 10, 64)
			for idx := totalBars - 1; idx >= 0; idx-- {
				otMs := base.Add(time.Duration(idx) * step).UnixMilli()
				if otMs <= endMs {
					endIdx = idx + 1
					break
				}
			}
		}
		startIdx := endIdx - lim
		if startIdx < 0 {
			startIdx = 0
		}
		var sb strings.Builder
		sb.WriteByte('[')
		for i := startIdx; i < endIdx; i++ {
			if i > startIdx {
				sb.WriteByte(',')
			}
			ot := base.Add(time.Duration(i) * step)
			ct := ot.Add(step - time.Millisecond)
			fmt.Fprintf(&sb, `[%d,"100.0","101.0","99.0","100.5","10",%d,"1000.0",5,"5","500.0","0"]`, ot.UnixMilli(), ct.UnixMilli())
		}
		sb.WriteByte(']')
		_, _ = w.Write([]byte(sb.String()))
	}))
	defer ts.Close()

	client := NewClient(ts.URL, "", "")
	candles, err := client.FetchKlines(context.Background(), "ETHUSDT", "5m", 2000)
	if err != nil {
		t.Fatalf("FetchKlines pagination failed: %v", err)
	}
	if pageCalls.Load() != 2 || len(candles) != 2000 {
		t.Fatalf("expected 2 page calls and 2000 candles, got pages=%d len=%d", pageCalls.Load(), len(candles))
	}
	for i := 1; i < len(candles); i++ {
		if candles[i].OpenTime.Sub(candles[i-1].OpenTime) != step {
			t.Fatalf("non-contiguous candle at %d: prev=%v cur=%v", i, candles[i-1].OpenTime, candles[i].OpenTime)
		}
	}
}

func TestFetchOpenInterestHistWithPeriod_AndResolvePeriod(t *testing.T) {
	if ResolveOIStatsPeriod("1m") != "5m" || ResolveOIStatsPeriod("5m") != "5m" || ResolveOIStatsPeriod("15m") != "15m" || ResolveOIStatsPeriod("1h") != "1h" {
		t.Fatalf("unexpected ResolveOIStatsPeriod mappings")
	}
	var gotPeriod string
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotPeriod = r.URL.Query().Get("period")
		_, _ = w.Write([]byte(`[{"symbol":"BTCUSDT","sumOpenInterest":"12345.0","timestamp":1700000000000}]`))
	}))
	defer ts.Close()

	client := NewClient(ts.URL, "", "")
	res, err := client.FetchOpenInterestHistWithPeriod(context.Background(), "BTCUSDT", "15m", 4)
	if err != nil || len(res) != 1 || gotPeriod != "15m" {
		t.Fatalf("expected period=15m and 1 item, got period=%q len=%d err=%v", gotPeriod, len(res), err)
	}
}

func TestFetchAccountBalance_RejectsMissingOrCorruptPositions(t *testing.T) {
	var body string
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(body))
	}))
	defer ts.Close()

	client := NewClient(ts.URL, "KEY", "SECRET")
	ctx := context.Background()

	// 1. Missing positions key -> error
	body = `{"totalWalletBalance":"1000","availableBalance":"900","assets":[{"asset":"USDT","walletBalance":"1000","unrealizedProfit":"0","availableBalance":"900"}]}`
	if _, _, _, _, err := client.FetchAccountBalance(ctx); err == nil {
		t.Fatalf("expected error when positions field is missing")
	}

	// 2. Null positions -> error
	body = `{"totalWalletBalance":"1000","availableBalance":"900","assets":[{"asset":"USDT","walletBalance":"1000","unrealizedProfit":"0","availableBalance":"900"}],"positions":null}`
	if _, _, _, _, err := client.FetchAccountBalance(ctx); err == nil {
		t.Fatalf("expected error when positions field is null")
	}

	// 3. Corrupt positionAmt string -> error (must NOT silently skip!)
	body = `{"totalWalletBalance":"1000","availableBalance":"900","assets":[{"asset":"USDT","walletBalance":"1000","unrealizedProfit":"0","availableBalance":"900"}],"positions":[{"symbol":"SOLUSDT","positionAmt":"not-a-number"}]}`
	if _, _, _, _, err := client.FetchAccountBalance(ctx); err == nil {
		t.Fatalf("expected error when positionAmt is unparseable")
	}

	// 4. Valid empty positions array -> succeeds cleanly
	body = `{"totalWalletBalance":"1000","availableBalance":"900","assets":[{"asset":"USDT","walletBalance":"1000","unrealizedProfit":"0","availableBalance":"900"}],"positions":[]}`
	wb, _, ab, pos, err := client.FetchAccountBalance(ctx)
	if err != nil || !wb.Equal(decimal.RequireFromString("1000")) || !ab.Equal(decimal.RequireFromString("900")) || len(pos) != 0 {
		t.Fatalf("expected valid empty positions parse, got err=%v wb=%s ab=%s pos=%v", err, wb, ab, pos)
	}
}

func TestCancelOrderWithResult_ParsesExecutedQtyAndAvgPrice(t *testing.T) {
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodDelete || r.URL.Path != "/fapi/v1/order" {
			http.NotFound(w, r)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{
			"orderId": 445566,
			"clientOrderId": "ENTRY_SOL_1",
			"status": "CANCELED",
			"executedQty": "4.0",
			"avgPrice": "100.5"
		}`))
	}))
	defer ts.Close()

	client := NewClient(ts.URL, "KEY", "SECRET")
	rec, err := client.CancelOrderWithResult(context.Background(), "SOLUSDT", 445566, "ENTRY_SOL_1")
	if err != nil {
		t.Fatalf("CancelOrderWithResult failed: %v", err)
	}
	if rec == nil || rec.Status != model.StatusCanceled || !rec.CumulativeFilledQty.Equal(decimal.RequireFromString("4.0")) || !rec.AvgPrice.Equal(decimal.RequireFromString("100.5")) {
		t.Fatalf("unexpected CancelOrderWithResult record: %+v", rec)
	}
}

func TestFetchPremiumIndexMap_ParsesQuotesAndSkipsInvalid(t *testing.T) {
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet || r.URL.Path != "/fapi/v1/premiumIndex" {
			http.NotFound(w, r)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`[
			{"symbol":"btcusdt","markPrice":"90123.4","indexPrice":"90100.0","lastFundingRate":"-0.00015","nextFundingTime":1764000000000},
			{"symbol":"BADUSDT","markPrice":"0","indexPrice":"10","lastFundingRate":"0.0001","nextFundingTime":0},
			{"symbol":"ETHUSDT","markPrice":"3200.5","indexPrice":"bad","lastFundingRate":"0.00025","nextFundingTime":1764000000000}
		]`))
	}))
	defer ts.Close()

	client := NewClient(ts.URL, "", "")
	m, err := client.FetchPremiumIndexMap(context.Background())
	if err != nil {
		t.Fatalf("FetchPremiumIndexMap failed: %v", err)
	}
	if len(m) != 2 {
		t.Fatalf("expected 2 valid premium index entries, got %d: %+v", len(m), m)
	}
	btc := m["BTCUSDT"]
	if btc.MarkPrice != 90123.4 || btc.IndexPrice != 90100.0 || btc.LastFundingRate != -0.00015 || btc.NextFundingTime.IsZero() {
		t.Fatalf("unexpected BTCUSDT quote: %+v", btc)
	}
	eth := m["ETHUSDT"]
	if eth.MarkPrice != 3200.5 || eth.IndexPrice != 0 || eth.LastFundingRate != 0.00025 {
		t.Fatalf("unexpected ETHUSDT quote: %+v", eth)
	}
}

func TestFetchFundingIntervals_ParsesIntervalsAndSkipsInvalid(t *testing.T) {
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet || r.URL.Path != "/fapi/v1/fundingInfo" {
			http.NotFound(w, r)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`[
			{"symbol":"solusdt","fundingIntervalHours":4},
			{"symbol":"dogeusdt","fundingIntervalHours":1},
			{"symbol":"BADUSDT","fundingIntervalHours":0}
		]`))
	}))
	defer ts.Close()

	client := NewClient(ts.URL, "", "")
	intervals, err := client.FetchFundingIntervals(context.Background())
	if err != nil {
		t.Fatalf("FetchFundingIntervals failed: %v", err)
	}
	if len(intervals) != 2 || intervals["SOLUSDT"] != 4 || intervals["DOGEUSDT"] != 1 {
		t.Fatalf("unexpected intervals: %+v", intervals)
	}
}

func TestEmergencyMarketClose_RejectsExpiredInMatchAndInvalidSide(t *testing.T) {
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"orderId":12345,"symbol":"BTCUSDT","status":"EXPIRED_IN_MATCH","executedQty":"0","avgPrice":"0"}`))
	}))
	defer ts.Close()

	client := NewClient(ts.URL, "KEY", "SECRET")
	if err := client.EmergencyMarketClose(context.Background(), "BTCUSDT", model.Side(""), decimal.NewFromFloat(1.0)); err == nil {
		t.Fatalf("expected error on invalid empty positionSide")
	}
	if err := client.EmergencyMarketClose(context.Background(), "BTCUSDT", model.SideLong, decimal.NewFromFloat(1.0)); err == nil {
		t.Fatalf("expected EmergencyMarketClose error when Binance returns EXPIRED_IN_MATCH / executedQty=0")
	}
}

func TestFetchSymbolUserTrades(t *testing.T) {
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/fapi/v1/userTrades" {
			http.NotFound(w, r)
			return
		}
		if r.URL.Query().Get("symbol") != "SOLUSDT" {
			t.Fatalf("expected symbol=SOLUSDT, got %q", r.URL.Query().Get("symbol"))
		}
		if r.URL.Query().Get("startTime") == "" {
			t.Fatalf("expected startTime query param")
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`[
			{"id":20,"orderId":200,"symbol":"SOLUSDT","side":"SELL","price":"102.5","qty":"2.0","realizedPnl":"5.0","commission":"0.1025","commissionAsset":"USDT","time":1700000060000,"buyer":false,"maker":false},
			{"id":10,"orderId":100,"symbol":"SOLUSDT","side":"BUY","price":"100.0","qty":"2.0","realizedPnl":"0","commission":"0.04","commissionAsset":"USDT","time":1700000000000,"buyer":true,"maker":true}
		]`))
	}))
	defer ts.Close()

	client := NewClient(ts.URL, "KEY", "SECRET")
	trades, err := client.FetchSymbolUserTrades(context.Background(), "solusdt", time.UnixMilli(1699999900000).UTC(), 25)
	if err != nil {
		t.Fatalf("FetchSymbolUserTrades failed: %v", err)
	}
	if len(trades) != 2 || trades[0].ID != 10 || trades[1].ID != 20 {
		t.Fatalf("expected sorted user trades [10, 20], got %+v", trades)
	}
	if !trades[1].RealizedPnL.Equal(decimal.NewFromFloat(5.0)) || !trades[1].Commission.Equal(decimal.NewFromFloat(0.1025)) {
		t.Fatalf("unexpected decoded trade fields: %+v", trades[1])
	}
}

func TestWeightBudgetAndRateLimitPrioritizeSLProtection(t *testing.T) {
	var klineHits, algoHits, reduceOnlyHits int
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/fapi/v1/klines":
			klineHits++
			if klineHits == 1 {
				w.Header().Set("X-MBX-USED-WEIGHT-1M", "1850")
				_, _ = w.Write([]byte(`[]`))
				return
			}
			w.WriteHeader(http.StatusTooManyRequests)
			_, _ = w.Write([]byte(`{"code":-1003,"msg":"Too many requests; please wait"}`))
		case "/fapi/v1/algoOrder":
			algoHits++
			_, _ = w.Write([]byte(`{"algoId":999111}`))
		case "/fapi/v1/order":
			reduceOnlyHits++
			_, _ = w.Write([]byte(`{"orderId":888222,"status":"FILLED","executedQty":"1.0","avgPrice":"100.0"}`))
		default:
			http.NotFound(w, r)
		}
	}))
	defer ts.Close()

	client := NewClient(ts.URL, "KEY", "SECRET")

	// 1. First klines call succeeds and reports X-MBX-USED-WEIGHT-1M = 1850 (>= 1800 budget)
	if _, err := client.DoRequest(context.Background(), http.MethodGet, "/fapi/v1/klines", nil, false); err != nil {
		t.Fatalf("first klines call failed: %v", err)
	}
	if client.UsedWeight1M() != 1850 {
		t.Fatalf("expected UsedWeight1M=1850, got %d", client.UsedWeight1M())
	}

	// 2. Non-critical klines call must now be blocked by weight guard without hitting server
	if _, err := client.DoRequest(context.Background(), http.MethodGet, "/fapi/v1/klines", nil, false); err == nil || !strings.Contains(err.Error(), "SL protection prioritized") {
		t.Fatalf("expected non-critical klines blocked by weight guard, got err=%v", err)
	}
	if klineHits != 1 {
		t.Fatalf("expected second klines call not to reach server, got klineHits=%d", klineHits)
	}

	// 3. Critical SL algo placement AND reduceOnly emergency close MUST still be allowed!
	if _, err := client.PlaceAlgoOrder(context.Background(), "BTCUSDT", model.SideShort, "STOP_MARKET", decimal.NewFromFloat(1.0), decimal.NewFromFloat(50000), "SL_CRIT_1"); err != nil {
		t.Fatalf("expected critical SL PlaceAlgoOrder allowed under high weight, got %v", err)
	}
	if _, _, _, err := client.PlaceMarketClose(context.Background(), "BTCUSDT", model.SideShort, decimal.NewFromFloat(1.0), "EMG_CRIT_1"); err != nil {
		t.Fatalf("expected critical reduceOnly close allowed under high weight, got %v", err)
	}
	if algoHits != 1 || reduceOnlyHits != 1 {
		t.Fatalf("expected algoHits=1 and reduceOnlyHits=1, got %d / %d", algoHits, reduceOnlyHits)
	}

	// 4. Simulate 429 -1003 soft throttle -> blocks non-critical while allowing critical SL/reduceOnly
	client.setSoftThrottleUntil(0)
	atomic.StoreInt64(&client.usedWeight1M, 0)
	if _, err := client.DoRequest(context.Background(), http.MethodGet, "/fapi/v1/klines", nil, false); err == nil {
		t.Fatalf("expected 429 -1003 error on klines")
	}
	if throttled, _ := client.IsNonCriticalThrottled(); !throttled {
		t.Fatalf("expected IsNonCriticalThrottled=true after 429 -1003")
	}
	if banned, _ := client.IsIPBanned(); banned {
		t.Fatalf("expected 429 -1003 NOT to trigger hard IsIPBanned")
	}
	if _, err := client.DoRequest(context.Background(), http.MethodGet, "/fapi/v1/klines", nil, false); err == nil || !strings.Contains(err.Error(), "SL protection prioritized") {
		t.Fatalf("expected non-critical call blocked after 429 -1003, got %v", err)
	}
	if _, err := client.PlaceAlgoOrder(context.Background(), "BTCUSDT", model.SideShort, "STOP_MARKET", decimal.NewFromFloat(1.0), decimal.NewFromFloat(50000), "SL_CRIT_2"); err != nil {
		t.Fatalf("expected critical SL still allowed after 429 -1003, got %v", err)
	}
}

func TestFetchLatestSettledFundingRate(t *testing.T) {
	barEnd := time.Date(2026, 12, 9, 16, 0, 0, 0, time.UTC)
	var scenario string
	var gotEndTime string

	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/fapi/v1/fundingRate" {
			http.NotFound(w, r)
			return
		}
		gotEndTime = r.URL.Query().Get("endTime")
		w.Header().Set("Content-Type", "application/json")
		switch scenario {
		case "allo_dec9_boundary_excluded":
			tPrev8h := barEnd.Add(-8 * time.Hour).UnixMilli()
			tPrev4h := barEnd.Add(-4 * time.Hour).UnixMilli()
			tBoundaryPostClose := barEnd.Add(2 * time.Millisecond).UnixMilli()
			_, _ = fmt.Fprintf(w, `[
				{"symbol":"ALLOUSDT","fundingTime":%d,"fundingRate":"0.00005000"},
				{"symbol":"ALLOUSDT","fundingTime":%d,"fundingRate":"0.00005000"},
				{"symbol":"ALLOUSDT","fundingTime":%d,"fundingRate":"-0.00023553"}
			]`, tPrev8h, tPrev4h, tBoundaryPostClose)
		case "1h_interval":
			tPrev := barEnd.Add(-2 * time.Hour).UnixMilli()
			tLatest := barEnd.Add(-1 * time.Hour).UnixMilli()
			_, _ = fmt.Fprintf(w, `[
				{"symbol":"HYPEUSDT","fundingTime":%d,"fundingRate":"-0.0002"},
				{"symbol":"HYPEUSDT","fundingTime":%d,"fundingRate":"-0.0003"}
			]`, tPrev, tLatest)
		case "empty":
			_, _ = w.Write([]byte(`[]`))
		default:
			tPrev := barEnd.Add(-12 * time.Hour).UnixMilli()
			tLatest := barEnd.Add(-4 * time.Hour).UnixMilli()
			_, _ = fmt.Fprintf(w, `[
				{"symbol":"ETHUSDT","fundingTime":%d,"fundingRate":"0.00010"},
				{"symbol":"ETHUSDT","fundingTime":%d,"fundingRate":"-0.00025"}
			]`, tPrev, tLatest)
		}
	}))
	defer ts.Close()

	client := NewClient(ts.URL, "KEY", "SECRET")

	// 1. Exact ALLOUSDT Dec 9 16:00 UTC case: 16:00:00.002 (-0.00023553) MUST be excluded; 12:00:00 (+0.000050, 4h) returned.
	scenario = "allo_dec9_boundary_excluded"
	got, ok, err := client.FetchLatestSettledFundingRate(context.Background(), "ALLOUSDT", barEnd)
	if err != nil || !ok {
		t.Fatalf("expected settled funding ok, got ok=%v err=%v", ok, err)
	}
	expectedEndMs := strconv.FormatInt(barEnd.Add(-time.Millisecond).UnixMilli(), 10)
	if gotEndTime != expectedEndMs {
		t.Fatalf("expected endTime=%s (barEnd - 1ms matching replay), got %s", expectedEndMs, gotEndTime)
	}
	if got.FundingRate != 0.00005 || got.IntervalHours != 4.0 || !got.FundingTime.Equal(barEnd.Add(-4*time.Hour)) {
		t.Fatalf("expected rate=+0.00005 at 12:00 UTC interval=4h, got %+v", got)
	}

	// 2. 1h interval inference
	scenario = "1h_interval"
	got1h, ok1h, err1h := client.FetchLatestSettledFundingRate(context.Background(), "HYPEUSDT", barEnd)
	if err1h != nil || !ok1h || got1h.IntervalHours != 1.0 || got1h.FundingRate != -0.0003 {
		t.Fatalf("expected 1h rate=-0.0003 interval=1h, got ok=%v err=%v %+v", ok1h, err1h, got1h)
	}

	// 3. 8h interval inference
	scenario = "8h"
	got8h, ok8h, err8h := client.FetchLatestSettledFundingRate(context.Background(), "ETHUSDT", barEnd)
	if err8h != nil || !ok8h || got8h.IntervalHours != 8.0 || got8h.FundingRate != -0.00025 {
		t.Fatalf("expected 8h rate=-0.00025 interval=8h, got ok=%v err=%v %+v", ok8h, err8h, got8h)
	}

	// 4. Empty response returns (zero, false, nil)
	scenario = "empty"
	if _, okEmpty, errEmpty := client.FetchLatestSettledFundingRate(context.Background(), "NEWUSDT", barEnd); errEmpty != nil || okEmpty {
		t.Fatalf("expected empty response -> ok=false err=nil, got ok=%v err=%v", okEmpty, errEmpty)
	}
}

func TestFetchSettledFundingHistory(t *testing.T) {
	t0 := time.Date(2026, 12, 11, 8, 0, 0, 0, time.UTC)
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/fapi/v1/fundingRate" {
			http.NotFound(w, r)
			return
		}
		// Unsorted + one out-of-window record
		_ = json.NewEncoder(w).Encode([]map[string]any{
			{"symbol": "ETHUSDT", "fundingTime": t0.Add(16 * time.Hour).UnixMilli(), "fundingRate": "0.0003"},
			{"symbol": "ETHUSDT", "fundingTime": t0.Add(8 * time.Hour).UnixMilli(), "fundingRate": "0.0002"},
			{"symbol": "ETHUSDT", "fundingTime": t0.Add(-time.Hour).UnixMilli(), "fundingRate": "0.0009"},
			{"symbol": "ETHUSDT", "fundingTime": t0.UnixMilli(), "fundingRate": "0.0001"},
		})
	}))
	defer ts.Close()

	client := NewClient(ts.URL, "", "")
	hist, err := client.FetchSettledFundingHistory(context.Background(), "ETHUSDT", t0, t0.Add(12*time.Hour))
	if err != nil {
		t.Fatalf("FetchSettledFundingHistory failed: %v", err)
	}
	if len(hist) != 2 {
		t.Fatalf("expected 2 records inside [08:00, 20:00], got %d (%+v)", len(hist), hist)
	}
	if !hist[0].FundingTime.Equal(t0) || hist[0].FundingRate != 0.0001 ||
		!hist[1].FundingTime.Equal(t0.Add(8*time.Hour)) || hist[1].FundingRate != 0.0002 {
		t.Fatalf("expected chronologically sorted filtered history, got %+v", hist)
	}
}

func TestCheckRequestGate_PrioritizesPositionRiskV2DuringThrottle(t *testing.T) {
	c := NewClient("https://example.invalid", "k", "s")
	c.setSoftThrottleUntil(time.Now().Add(time.Minute).UnixMilli())

	if err := c.checkRequestGate(http.MethodGet, "/fapi/v2/positionRisk", nil); err != nil {
		t.Fatalf("expected /fapi/v2/positionRisk allowed during non-critical throttle, got %v", err)
	}
	if err := c.checkRequestGate(http.MethodGet, "/fapi/v1/ticker/24hr", nil); err == nil {
		t.Fatalf("expected non-critical ticker endpoint paused during throttle")
	}
}

func TestFetchFundingIncome(t *testing.T) {
	t0 := time.Date(2026, 12, 10, 0, 0, 0, 0, time.UTC)
	tEnd := t0.Add(24 * time.Hour)
	var reqCount atomic.Int32
	var sawPageParam atomic.Bool

	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/fapi/v1/income" {
			http.NotFound(w, r)
			return
		}
		q := r.URL.Query()
		if q.Has("page") {
			sawPageParam.Store(true)
		}
		if q.Get("symbol") != "SOLUSDT" || q.Get("incomeType") != "FUNDING_FEE" || q.Get("limit") != "1000" {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		n := reqCount.Add(1)
		if n == 1 {
			rows := make([]map[string]any, 1000)
			for i := 0; i < 998; i++ {
				rows[i] = map[string]any{
					"symbol":     "SOLUSDT",
					"incomeType": "FUNDING_FEE",
					"income":     "0",
					"asset":      "USDT",
					"time":       t0.Add(time.Duration(i) * time.Second).UnixMilli(),
					"tranId":     int64(1000 + i),
				}
			}
			// Include negative paid, positive received, and duplicate boundary tranId
			rows[998] = map[string]any{
				"symbol":     "SOLUSDT",
				"incomeType": "FUNDING_FEE",
				"income":     "-0.1500",
				"asset":      "USDT",
				"time":       t0.Add(2 * time.Hour).UnixMilli(),
				"tranId":     int64(2001),
			}
			rows[999] = map[string]any{
				"symbol":     "SOLUSDT",
				"incomeType": "FUNDING_FEE",
				"income":     "0.0500",
				"asset":      "USDT",
				"time":       t0.Add(3 * time.Hour).UnixMilli(),
				"tranId":     int64(2002),
			}
			_ = json.NewEncoder(w).Encode(rows)
			return
		}
		// Page 2: duplicate tranId 2002 + new valid row + ignored non-FUNDING_FEE + ignored non-USD asset
		rows := []map[string]any{
			{"symbol": "SOLUSDT", "incomeType": "FUNDING_FEE", "income": "0.0500", "asset": "USDT", "time": t0.Add(3 * time.Hour).UnixMilli(), "tranId": int64(2002)},
			{"symbol": "SOLUSDT", "incomeType": "FUNDING_FEE", "income": "-0.0250", "asset": "USDC", "time": t0.Add(4 * time.Hour).UnixMilli(), "tranId": int64(2003)},
			{"symbol": "SOLUSDT", "incomeType": "REALIZED_PNL", "income": "10.0000", "asset": "USDT", "time": t0.Add(4 * time.Hour).UnixMilli(), "tranId": int64(2004)},
			{"symbol": "SOLUSDT", "incomeType": "FUNDING_FEE", "income": "1.0000", "asset": "BNB", "time": t0.Add(4 * time.Hour).UnixMilli(), "tranId": int64(2005)},
		}
		_ = json.NewEncoder(w).Encode(rows)
	}))
	defer ts.Close()

	c := NewClient(ts.URL, "KEY", "SECRET")
	got, err := c.FetchFundingIncome(context.Background(), "solusdt", t0, tEnd)
	if err != nil {
		t.Fatalf("FetchFundingIncome failed: %v", err)
	}
	if sawPageParam.Load() {
		t.Fatalf("FetchFundingIncome must NOT send removed `page` query parameter")
	}
	if reqCount.Load() != 2 {
		t.Fatalf("expected 2 paginated requests, got %d", reqCount.Load())
	}
	want := decimal.RequireFromString("-0.125")
	if !got.Equal(want) {
		t.Fatalf("expected funding sum %s, got %s", want, got)
	}
}

func TestGetAPIKeyPermissionsAndValidate(t *testing.T) {
	var body string
	var status int
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/sapi/v1/account/apiRestrictions" {
			http.NotFound(w, r)
			return
		}
		if r.Header.Get("X-MBX-APIKEY") != "KEY" || !strings.Contains(r.URL.RawQuery, "signature=") {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(status)
		_, _ = w.Write([]byte(body))
	}))
	defer ts.Close()

	c := NewClient("https://fapi.binance.com", "KEY", "SECRET")
	if c.SpotBaseURL != "https://api.binance.com" {
		t.Fatalf("expected default SpotBaseURL https://api.binance.com for mainnet futures, got %q", c.SpotBaseURL)
	}
	c.SpotBaseURL = ts.URL

	// Valid least-privilege key
	status = http.StatusOK
	body = `{"ipRestrict":true,"enableWithdrawals":false,"enableInternalTransfer":false,"permitsUniversalTransfer":false,"enableFutures":true}`
	perms, err := c.GetAPIKeyPermissions(context.Background())
	if err != nil {
		t.Fatalf("GetAPIKeyPermissions failed: %v", err)
	}
	if err := ValidateLiveAPIKeyPermissions(perms); err != nil {
		t.Fatalf("expected valid permissions to pass, got %v", err)
	}

	// Each unsafe flag must fail
	unsafeCases := []struct {
		name string
		p    APIKeyPermissions
	}{
		{"withdrawals", APIKeyPermissions{IPRestrict: true, EnableFutures: true, EnableWithdrawals: true}},
		{"internalTransfer", APIKeyPermissions{IPRestrict: true, EnableFutures: true, EnableInternalTransfer: true}},
		{"universalTransfer", APIKeyPermissions{IPRestrict: true, EnableFutures: true, PermitsUniversalTransfer: true}},
		{"noIPRestrict", APIKeyPermissions{IPRestrict: false, EnableFutures: true}},
		{"noFutures", APIKeyPermissions{IPRestrict: true, EnableFutures: false}},
	}
	for _, tc := range unsafeCases {
		if err := ValidateLiveAPIKeyPermissions(tc.p); err == nil {
			t.Fatalf("case %s: expected ValidateLiveAPIKeyPermissions error", tc.name)
		}
	}

	// Malformed JSON and HTTP error fail closed
	body = `{not-json`
	if _, err := c.GetAPIKeyPermissions(context.Background()); err == nil {
		t.Fatalf("expected malformed JSON error")
	}
	status = http.StatusForbidden
	body = `{"code":-2015,"msg":"Invalid API-key"}`
	if _, err := c.GetAPIKeyPermissions(context.Background()); err == nil {
		t.Fatalf("expected HTTP 403 error")
	}
}

func TestGetDualSidePosition(t *testing.T) {
	var body string
	var status int
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/fapi/v1/positionSide/dual" {
			http.NotFound(w, r)
			return
		}
		w.WriteHeader(status)
		_, _ = w.Write([]byte(body))
	}))
	defer ts.Close()

	c := NewClient(ts.URL, "KEY", "SECRET")

	status = http.StatusOK
	body = `{"dualSidePosition":false}`
	dual, err := c.GetDualSidePosition(context.Background())
	if err != nil || dual {
		t.Fatalf("expected false,nil; got %v,%v", dual, err)
	}

	body = `{"dualSidePosition":true}`
	dual, err = c.GetDualSidePosition(context.Background())
	if err != nil || !dual {
		t.Fatalf("expected true,nil; got %v,%v", dual, err)
	}

	body = `{}`
	if _, err := c.GetDualSidePosition(context.Background()); err == nil {
		t.Fatalf("expected error on missing dualSidePosition field")
	}

	status = http.StatusInternalServerError
	body = `{"code":-1001,"msg":"internal error"}`
	if _, err := c.GetDualSidePosition(context.Background()); err == nil {
		t.Fatalf("expected error on HTTP 500")
	}
}
