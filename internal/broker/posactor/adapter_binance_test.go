package posactor

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/shopspring/decimal"
	"trml/internal/exchange"
	"trml/internal/model"
)

func newMockBinanceAdapter(t *testing.T, handler http.HandlerFunc) (*BinanceExchangeAdapter, *httptest.Server) {
	t.Helper()
	srv := httptest.NewServer(handler)
	t.Cleanup(srv.Close)
	cli := exchange.NewClient(srv.URL, "test-key", "test-secret")
	adapter := NewBinanceExchangeAdapter(cli)
	adapter.NowFn = func() time.Time { return time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC) }
	return adapter, srv
}

func writeJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(v)
}

func TestBinanceExchangeAdapter_PlaceEntryOrder(t *testing.T) {
	var mu sync.Mutex
	mode := "limit_ok"
	adapter, _ := newMockBinanceAdapter(t, func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		m := mode
		mu.Unlock()
		switch {
		case r.Method == http.MethodPost && r.URL.Path == "/fapi/v1/order":
			switch m {
			case "limit_ok":
				writeJSON(w, 200, map[string]any{"orderId": 101, "status": "NEW"})
			case "market_ok":
				writeJSON(w, 200, map[string]any{"orderId": 102, "status": "FILLED", "avgPrice": "100.5", "executedQty": "2"})
			case "market_missing":
				writeJSON(w, 200, map[string]any{"orderId": 103, "status": "NEW", "avgPrice": "0", "executedQty": "0"})
			case "http_503":
				writeJSON(w, 503, map[string]any{"code": -1001, "msg": "Service unavailable"})
			case "reject_5022":
				writeJSON(w, 400, map[string]any{"code": -5022, "msg": "Order would immediately match and take"})
			}
		case r.Method == http.MethodGet && r.URL.Path == "/fapi/v1/order":
			// PlaceLimitEntry may double-check uncertain responses via QueryOrder; return -2013 for 503 test.
			writeJSON(w, 400, map[string]any{"code": -2013, "msg": "Order does not exist"})
		default:
			writeJSON(w, 404, map[string]any{"msg": "unexpected " + r.URL.Path})
		}
	})

	ctx := context.Background()
	limitIntent := model.OrderIntent{
		ClientOrderID: "BOT_L_1", Symbol: "SOLUSDT", Side: model.SideLong,
		EntryOrderType: "LIMIT", Qty: decimal.NewFromInt(2), LimitPrice: decimal.NewFromInt(100),
	}
	res, err := adapter.PlaceEntryOrder(ctx, limitIntent)
	if err != nil || res.ExchangeOrderID != 101 || !res.IsMaker {
		t.Fatalf("limit_ok failed: res=%+v err=%v", res, err)
	}

	mu.Lock()
	mode = "market_ok"
	mu.Unlock()
	mktIntent := limitIntent
	mktIntent.EntryOrderType = "MARKET"
	res, err = adapter.PlaceEntryOrder(ctx, mktIntent)
	if err != nil || res.ExchangeOrderID != 102 || !res.ExecutedQty.Equal(decimal.NewFromInt(2)) || !res.AvgPrice.Equal(decimal.NewFromFloat(100.5)) {
		t.Fatalf("market_ok failed: res=%+v err=%v", res, err)
	}

	mu.Lock()
	mode = "market_missing"
	mu.Unlock()
	res, err = adapter.PlaceEntryOrder(ctx, mktIntent)
	if err != nil || !res.MissingFillDetails {
		t.Fatalf("market_missing expected MissingFillDetails=true, got res=%+v err=%v", res, err)
	}

	mu.Lock()
	mode = "http_503"
	mu.Unlock()
	res, err = adapter.PlaceEntryOrder(ctx, limitIntent)
	if err == nil || !res.Uncertain {
		t.Fatalf("http_503 expected Uncertain=true, got res=%+v err=%v", res, err)
	}

	mu.Lock()
	mode = "reject_5022"
	mu.Unlock()
	res, err = adapter.PlaceEntryOrder(ctx, limitIntent)
	if err == nil || res.Uncertain || !strings.Contains(err.Error(), "-5022") {
		t.Fatalf("reject_5022 expected definite reject, got res=%+v err=%v", res, err)
	}
}

func TestBinanceExchangeAdapter_CancelOrder_FollowUpQuery(t *testing.T) {
	queryStatus := "NEW"
	adapter, _ := newMockBinanceAdapter(t, func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodDelete && r.URL.Path == "/fapi/v1/order":
			writeJSON(w, 400, map[string]any{"code": -2011, "msg": "Unknown order sent"})
		case r.Method == http.MethodGet && r.URL.Path == "/fapi/v1/order":
			if queryStatus == "NOT_FOUND" {
				writeJSON(w, 400, map[string]any{"code": -2013, "msg": "Order does not exist"})
				return
			}
			writeJSON(w, 200, map[string]any{
				"orderId": 777, "clientOrderId": "BOT_C_1", "symbol": "SOLUSDT",
				"side": "BUY", "status": queryStatus, "origQty": "2", "executedQty": "0", "avgPrice": "0",
			})
		}
	})

	// -2011 cancel followed by QueryOrder returning NEW must keep order alive (Found=true, Status=NEW).
	res, err := adapter.CancelOrder(context.Background(), "SOLUSDT", 777, "BOT_C_1")
	if err != nil || !res.Found || res.Status != model.StatusNew || res.Uncertain {
		t.Fatalf("expected alive NEW order from follow-up query, got res=%+v err=%v", res, err)
	}

	// -2011 cancel followed by QueryOrder returning -2013 must return Found=false, Uncertain=false, err=nil.
	queryStatus = "NOT_FOUND"
	res, err = adapter.CancelOrder(context.Background(), "SOLUSDT", 777, "BOT_C_1")
	if err != nil || res.Found || res.Uncertain {
		t.Fatalf("expected definite not-found cleanup result, got res=%+v err=%v", res, err)
	}
}

func TestBinanceExchangeAdapter_PlaceStopAndFetchOpenStops(t *testing.T) {
	var mu sync.Mutex
	mode := "ok"
	adapter, _ := newMockBinanceAdapter(t, func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		m := mode
		mu.Unlock()
		switch {
		case r.Method == http.MethodPost && r.URL.Path == "/fapi/v1/algoOrder":
			switch m {
			case "ok":
				writeJSON(w, 200, map[string]any{"algoId": 555, "clientAlgoId": "ALGO_SL_1"})
			case "imm":
				writeJSON(w, 400, map[string]any{"code": -2021, "msg": "Order would immediately trigger."})
			case "503":
				writeJSON(w, 503, map[string]any{"code": -1001, "msg": "Service unavailable"})
			}
		case r.Method == http.MethodGet && r.URL.Path == "/fapi/v1/openAlgoOrders":
			if m == "503" {
				writeJSON(w, 503, map[string]any{"code": -1001, "msg": "Service unavailable"})
				return
			}
			writeJSON(w, 200, []map[string]any{
				{"algoId": 1, "clientAlgoId": "ALGO_SL_1", "symbol": "SOLUSDT", "side": "SELL", "orderType": "STOP_MARKET", "quantity": "2", "triggerPrice": "95", "reduceOnly": true},
				{"algoId": 2, "clientAlgoId": "ALGO_TP_1", "symbol": "SOLUSDT", "side": "SELL", "orderType": "TAKE_PROFIT_MARKET", "quantity": "2", "triggerPrice": "120", "reduceOnly": true},
				{"algoId": 3, "clientAlgoId": "ALGO_SL_2", "symbol": "SOLUSDT", "side": "SELL", "orderType": "STOP", "quantity": "1", "triggerPrice": "94", "reduceOnly": true},
			})
		}
	})

	req := StopOrderRequest{Symbol: "SOLUSDT", ExitSide: model.SideShort, Qty: decimal.NewFromInt(2), StopPrice: decimal.NewFromInt(95), ClientAlgoID: "ALGO_SL_1"}
	res, err := adapter.PlaceStopOrder(context.Background(), req)
	if err != nil || res.AlgoID != 555 {
		t.Fatalf("PlaceStopOrder ok failed: res=%+v err=%v", res, err)
	}

	mu.Lock()
	mode = "imm"
	mu.Unlock()
	res, err = adapter.PlaceStopOrder(context.Background(), req)
	if err == nil || !res.ImmediateTrigger {
		t.Fatalf("expected ImmediateTrigger=true on -2021, got res=%+v err=%v", res, err)
	}

	mu.Lock()
	mode = "503"
	mu.Unlock()
	res, err = adapter.PlaceStopOrder(context.Background(), req)
	if err == nil || !res.Uncertain {
		t.Fatalf("expected Uncertain=true on 503, got res=%+v err=%v", res, err)
	}

	// FetchOpenStops must exclude TAKE_PROFIT_MARKET and keep STOP_MARKET & STOP.
	mu.Lock()
	mode = "ok"
	mu.Unlock()
	stops, err := adapter.FetchOpenStops(context.Background(), "SOLUSDT")
	if err != nil || len(stops) != 2 || stops[0].AlgoID != 1 || stops[1].AlgoID != 3 {
		t.Fatalf("expected 2 stop orders (no TP), got stops=%+v err=%v", stops, err)
	}
}

func TestBinanceExchangeAdapter_ConfirmPositionZero(t *testing.T) {
	posAmt := "1.5"
	fail := false
	adapter, _ := newMockBinanceAdapter(t, func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/fapi/v2/positionRisk" {
			if fail {
				writeJSON(w, 503, map[string]any{"code": -1001, "msg": "down"})
				return
			}
			writeJSON(w, 200, []map[string]any{
				{"symbol": "SOLUSDT", "positionAmt": posAmt, "entryPrice": "100"},
			})
		}
	})

	zero, err := adapter.ConfirmPositionZero(context.Background(), "SOLUSDT")
	if err != nil || zero {
		t.Fatalf("expected non-zero position, got zero=%v err=%v", zero, err)
	}
	posAmt = "0"
	zero, err = adapter.ConfirmPositionZero(context.Background(), "SOLUSDT")
	if err != nil || !zero {
		t.Fatalf("expected zero position, got zero=%v err=%v", zero, err)
	}
	fail = true
	zero, err = adapter.ConfirmPositionZero(context.Background(), "SOLUSDT")
	if err == nil || zero {
		t.Fatalf("expected error on 503, got zero=%v err=%v", zero, err)
	}
}

func TestBinanceExchangeAdapter_FetchClosedTradePnL_BoundsCapBNBFeeAndBreakeven(t *testing.T) {
	openT := time.Date(2026, 6, 1, 10, 0, 0, 0, time.UTC)
	closeT := time.Date(2026, 6, 1, 11, 0, 0, 0, time.UTC)

	t.Run("BoundsCapAndBNBFee", func(t *testing.T) {
		adapter, _ := newMockBinanceAdapter(t, func(w http.ResponseWriter, r *http.Request) {
			switch r.URL.Path {
			case "/fapi/v1/income":
				writeJSON(w, 200, []map[string]any{
					{"symbol": "SOLUSDT", "incomeType": "FUNDING_FEE", "income": "-0.10", "asset": "USDT", "tranId": 1, "time": openT.Add(30 * time.Minute).UnixMilli()},
				})
			case "/fapi/v1/userTrades":
				writeJSON(w, 200, []map[string]any{
					// Entry BUY paid in BNB (fallback to req.TakerFeeRate = 0.0005 -> 100 * 2 * 0.0005 = 0.10).
					{"id": 1, "symbol": "SOLUSDT", "side": "BUY", "price": "100", "qty": "2", "realizedPnl": "0", "commission": "0.001", "commissionAsset": "BNB", "time": openT.UnixMilli()},
					// First exit SELL qty 1.5 @ 110 (+15 realized, USDT fee 0.05).
					{"id": 2, "symbol": "SOLUSDT", "side": "SELL", "price": "110", "qty": "1.5", "realizedPnl": "15", "commission": "0.05", "commissionAsset": "USDT", "time": closeT.Add(-1 * time.Second).UnixMilli()},
					// Second exit SELL qty 1.0 @ 110 (+10 realized, USDT fee 0.10) — capped to remaining 0.5 (+5 realized, 0.05 fee)!
					{"id": 3, "symbol": "SOLUSDT", "side": "SELL", "price": "110", "qty": "1.0", "realizedPnl": "10", "commission": "0.10", "commissionAsset": "USDT", "time": closeT.UnixMilli()},
					// Future trade 30s later (different position) — MUST be ignored by endUTC+5s bound!
					{"id": 4, "symbol": "SOLUSDT", "side": "SELL", "price": "200", "qty": "5.0", "realizedPnl": "500", "commission": "1.0", "commissionAsset": "USDT", "time": closeT.Add(30 * time.Second).UnixMilli()},
				})
			}
		})
		sum, err := adapter.FetchClosedTradePnL(context.Background(), ClosedTradeLookupRequest{
			Symbol: "SOLUSDT", Side: model.SideLong, Qty: decimal.NewFromInt(2),
			OpenTime: openT, ClosedAt: closeT, TakerFeeRate: 0.0005, ExitReason: "STOP_LOSS",
		})
		if err != nil || sum == nil {
			t.Fatalf("FetchClosedTradePnL failed: sum=%+v err=%v", sum, err)
		}
		// Net = (15 + 5) - (0.05 + 0.05) - 0.10 (BNB fallback) - 0.10 (funding) = 19.70
		if !sum.HasNetPnL || !sum.NetPnL.Equal(decimal.NewFromFloat(19.70)) {
			t.Fatalf("expected HasNetPnL=true NetPnL=19.70, got HasNetPnL=%v NetPnL=%s", sum.HasNetPnL, sum.NetPnL)
		}
		if !sum.ExitPrice.Equal(decimal.NewFromInt(110)) {
			t.Fatalf("expected ExitPrice=110, got %s", sum.ExitPrice)
		}
	})

	t.Run("ExactBreakevenSetsHasNetPnL", func(t *testing.T) {
		adapter, _ := newMockBinanceAdapter(t, func(w http.ResponseWriter, r *http.Request) {
			switch r.URL.Path {
			case "/fapi/v1/income":
				writeJSON(w, 200, []map[string]any{})
			case "/fapi/v1/userTrades":
				writeJSON(w, 200, []map[string]any{
					{"id": 1, "symbol": "SOLUSDT", "side": "SELL", "price": "100", "qty": "1", "realizedPnl": "0", "commission": "0", "commissionAsset": "USDT", "time": closeT.UnixMilli()},
				})
			}
		})
		sum, err := adapter.FetchClosedTradePnL(context.Background(), ClosedTradeLookupRequest{
			Symbol: "SOLUSDT", Side: model.SideLong, Qty: decimal.NewFromInt(1),
			OpenTime: openT, ClosedAt: closeT, TakerFeeRate: 0.0005,
		})
		if err != nil || sum == nil || !sum.HasNetPnL || !sum.NetPnL.IsZero() {
			t.Fatalf("expected HasNetPnL=true with NetPnL=0, got sum=%+v err=%v", sum, err)
		}
	})
}
