package broker

import (
	"context"
	"errors"
	"fmt"
	"math"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/shopspring/decimal"
	"trml/internal/broker/protection"
	"trml/internal/exchange"
	"trml/internal/model"
	"trml/internal/strategy"
)

func TestDryRunBrokerAggressorMatching(t *testing.T) {
	cfg := DryRunConfig{
		MaxSlots:            3,
		MaxDailyDrawdownPct: -0.03,
		AccountLeverage:     5.0,
		LimitOrderTimeout:   45 * time.Second,
		MaxHoldingDuration:  8 * time.Hour,
		MakerFeeRate:        0.0002,
		TakerFeeRate:        0.0005,
		SlippageRate:        0.0002,
	}
	broker := NewDryRunBroker(decimal.NewFromFloat(10000.0), cfg)
	now := time.Now().UTC()

	intent := model.OrderIntent{
		ClientOrderID: "TEST_BUY_LIMIT",
		Symbol:        "BTCUSDT",
		Side:          model.SideLong,
		Qty:           decimal.NewFromFloat(1.0),
		LimitPrice:    decimal.NewFromFloat(100.0),
		SLPrice:       decimal.NewFromFloat(95.0),
		TPPrice:       decimal.NewFromFloat(110.0),
		ATRAtEntry:    decimal.NewFromFloat(2.0),
		CreatedAt:     now,
	}

	ok, err := broker.SubmitLimitEntry(intent)
	if !ok || err != nil {
		t.Fatalf("failed to submit limit entry: %v", err)
	}

	// 1. isBuyerMaker == false: maker adalah seller (agresor adalah buyer). Order limit BUY di bid TIDAK boleh terisi!
	broker.OnRealtimeTick("BTCUSDT", 100.0, 100.1, 100.0, 100.0, 0.5, false, now)

	broker.Mu.Lock()
	ord := broker.PendingOrders["BTCUSDT"]
	if !ord.FilledQty.IsZero() {
		t.Errorf("expected 0 filled when isBuyerMaker == false, got: %s", ord.FilledQty)
	}
	broker.Mu.Unlock()

	// 2. isBuyerMaker == true: maker adalah buyer (agresor adalah seller menyapu bid). Order limit BUY di bid HARUS terisi!
	broker.OnRealtimeTick("BTCUSDT", 100.0, 100.1, 100.0, 100.0, 0.5, true, now)

	broker.Mu.Lock()
	ord = broker.PendingOrders["BTCUSDT"]
	if !ord.FilledQty.Equal(decimal.NewFromFloat(0.5)) {
		t.Errorf("expected 0.5 filled, got: %s", ord.FilledQty)
	}
	// Pastikan posisi virtual terbuka seketika untuk partial fill
	pos, hasPos := broker.OpenPositions["BTCUSDT"]
	if !hasPos || !pos.Qty.Equal(decimal.NewFromFloat(0.5)) {
		t.Errorf("expected active open position with 0.5 qty, got pos: %+v", pos)
	}
	broker.Mu.Unlock()
}

func TestLiveBrokerTwoPhaseAndSafeSL(t *testing.T) {
	cfg := LiveBrokerConfig{
		MaxSlots:            3,
		MaxDailyDrawdownPct: -0.03,
		MaxAccountStaleness: 60 * time.Second,
		LimitOrderTimeout:   45 * time.Second,
	}
	broker := NewBinanceLiveBroker(cfg)
	now := time.Now().UTC()

	broker.HandleAccountUpdate(
		decimal.NewFromFloat(10000.0),
		decimal.Zero,
		decimal.NewFromFloat(10000.0),
		nil,
		now,
	)

	var entryPlaced int32
	broker.PlaceEntryFn = func(ctx context.Context, intent model.OrderIntent) (int64, error) {
		atomic.AddInt32(&entryPlaced, 1)
		return 999001, nil
	}

	var slPlaced int32
	var oldSLCancelled int32
	broker.PlaceAlgoOrderFn = func(ctx context.Context, symbol string, side model.Side, orderType string, qty, triggerPrice decimal.Decimal, clientAlgoID string) (int64, error) {
		if orderType == "STOP_MARKET" {
			atomic.AddInt32(&slPlaced, 1)
			return 888001, nil
		}
		return 888002, nil
	}

	broker.CancelAlgoOrderFn = func(ctx context.Context, symbol string, algoID int64) error {
		if algoID == 888001 {
			atomic.AddInt32(&oldSLCancelled, 1)
		}
		return nil
	}

	intent := model.OrderIntent{
		ClientOrderID: "LIVE_ORDER_1",
		Symbol:        "SOLUSDT",
		Side:          model.SideLong,
		Qty:           decimal.NewFromFloat(5.0),
		LimitPrice:    decimal.NewFromFloat(150.0),
		SLPrice:       decimal.NewFromFloat(145.0),
		TPPrice:       decimal.NewFromFloat(160.0),
		ATRAtEntry:    decimal.NewFromFloat(3.0),
		CreatedAt:     now,
	}

	ok, err := broker.SubmitLimitEntry(intent)
	if !ok || err != nil {
		t.Fatalf("expected successful live limit entry submission: %v", err)
	}

	if atomic.LoadInt32(&entryPlaced) != 1 {
		t.Errorf("expected PlaceEntryFn called exactly once")
	}

	// Simulasi fill event
	broker.HandleUserDataOrderUpdate("LIVE_ORDER_1", 999001, "SOLUSDT", model.StatusFilled, decimal.NewFromFloat(5.0), decimal.NewFromFloat(150.0), decimal.Zero)

	time.Sleep(100 * time.Millisecond)

	broker.Mu.Lock()
	prot, hasProt := broker.Protections["SOLUSDT"]
	if !hasProt {
		t.Fatalf("expected protection plan recorded for SOLUSDT")
	}
	if prot.SLStatus != model.ProtectionAcked || prot.SLOrderID != 888001 {
		t.Errorf("expected SL ACKED with ID 888001, got %+v", prot)
	}
	broker.Mu.Unlock()
}

func TestDryRunPartialFillStopLossTrigger(t *testing.T) {
	broker := NewDryRunBroker(decimal.NewFromFloat(10000.0), DryRunConfig{})
	now := time.Now().UTC()

	intent := model.OrderIntent{
		ClientOrderID: "TEST_PARTIAL_SL",
		Symbol:        "ETHUSDT",
		Side:          model.SideLong,
		Qty:           decimal.NewFromFloat(10.0),
		LimitPrice:    decimal.NewFromFloat(2000.0),
		SLPrice:       decimal.NewFromFloat(1950.0),
		TPPrice:       decimal.NewFromFloat(2100.0),
		ATRAtEntry:    decimal.NewFromFloat(20.0),
		CreatedAt:     now,
	}

	_, _ = broker.SubmitLimitEntry(intent)

	// Partial fill 3 unit
	broker.OnRealtimeTick("ETHUSDT", 2000.0, 2000.5, 2000.0, 2000.0, 3.0, true, now)

	broker.Mu.Lock()
	if _, exists := broker.OpenPositions["ETHUSDT"]; !exists {
		t.Fatalf("expected OpenPosition immediately created for partial fill")
	}
	broker.Mu.Unlock()

	// Harga jatuh menyentuh SL (1940 <= 1950) sebelum timeout 45 detik
	broker.OnRealtimeTick("ETHUSDT", 1940.0, 1940.5, 1940.0, 0, 0, false, now.Add(10*time.Second))

	broker.Mu.Lock()
	defer broker.Mu.Unlock()

	if _, exists := broker.OpenPositions["ETHUSDT"]; exists {
		t.Errorf("expected position closed by SL trigger")
	}
	if _, exists := broker.PendingOrders["ETHUSDT"]; exists {
		t.Errorf("expected remaining pending order cancelled after position SL exit")
	}
}

func TestLiveBrokerExitSiblingCancellation(t *testing.T) {
	broker := NewBinanceLiveBroker(LiveBrokerConfig{})
	now := time.Now().UTC()

	broker.HandleAccountUpdate(decimal.NewFromFloat(10000.0), decimal.Zero, decimal.NewFromFloat(10000.0), nil, now)

	var cancelledAlgoID int64
	broker.CancelAlgoOrderFn = func(ctx context.Context, symbol string, algoID int64) error {
		cancelledAlgoID = algoID
		return nil
	}

	broker.Mu.Lock()
	broker.ActivePositions["BNBUSDT"] = decimal.NewFromFloat(2.0)
	broker.Protections["BNBUSDT"] = &model.LivePositionProtection{
		Symbol:         "BNBUSDT",
		Side:           model.SideLong,
		ProtectedQty:   decimal.NewFromFloat(2.0),
		SLOrderID:      777001,
		SLClientAlgoID: "ALGO_SL_BNB",
		SLStatus:       model.ProtectionAcked,
		TPOrderID:      777002,
		TPClientAlgoID: "ALGO_TP_BNB",
		TPStatus:       model.ProtectionAcked,
	}
	broker.OrdersByClient["ALGO_SL_BNB"] = &model.LiveOrderRecord{
		ClientOrderID:   "ALGO_SL_BNB",
		ExchangeOrderID: 777001,
		Symbol:          "BNBUSDT",
		IsEntry:         false,
		Status:          model.StatusNew,
	}
	broker.OrdersByExchangeID[777001] = broker.OrdersByClient["ALGO_SL_BNB"]

	broker.OrdersByClient["ALGO_TP_BNB"] = &model.LiveOrderRecord{
		ClientOrderID:   "ALGO_TP_BNB",
		ExchangeOrderID: 777002,
		Symbol:          "BNBUSDT",
		IsEntry:         false,
		Status:          model.StatusNew,
	}
	broker.OrdersByExchangeID[777002] = broker.OrdersByClient["ALGO_TP_BNB"]
	broker.Mu.Unlock()

	// Simulasikan event WebSocket: SL terisi (FILLED)
	broker.HandleUserDataOrderUpdate("ALGO_SL_BNB", 777001, "BNBUSDT", model.StatusFilled, decimal.NewFromFloat(2.0), decimal.NewFromFloat(290.0), decimal.NewFromFloat(-20.0))

	if cancelledAlgoID != 777002 {
		t.Errorf("expected sibling TP algo order (777002) cancelled upon SL fill, got: %d", cancelledAlgoID)
	}

	broker.Mu.Lock()
	defer broker.Mu.Unlock()
	if _, exists := broker.ActivePositions["BNBUSDT"]; exists {
		t.Errorf("expected active position cleared after exit fill")
	}
	if _, exists := broker.Protections["BNBUSDT"]; exists {
		t.Errorf("expected protection record cleared after exit fill")
	}
}

func TestLiveBrokerEntryTimeoutCancellation(t *testing.T) {
	broker := NewBinanceLiveBroker(LiveBrokerConfig{LimitOrderTimeout: 45 * time.Second})
	now := time.Now().UTC()

	var cancelledExchangeID int64
	broker.CancelOrderFn = func(ctx context.Context, symbol string, exchangeOrderID int64, clientOrderID string) error {
		cancelledExchangeID = exchangeOrderID
		return nil
	}

	broker.Mu.Lock()
	broker.OrdersByClient["EXPIRED_ENTRY"] = &model.LiveOrderRecord{
		ClientOrderID:       "EXPIRED_ENTRY",
		ExchangeOrderID:     555123,
		Symbol:              "AVAXUSDT",
		Side:                model.SideLong,
		IsEntry:             true,
		Status:              model.StatusNew,
		TargetQty:           decimal.NewFromFloat(10.0),
		CumulativeFilledQty: decimal.Zero,
		CreatedAt:           now.Add(-50 * time.Second),
	}
	broker.OrdersByExchangeID[555123] = broker.OrdersByClient["EXPIRED_ENTRY"]
	broker.Mu.Unlock()

	broker.CheckPendingEntryTimeouts(now)

	if cancelledExchangeID != 555123 {
		t.Errorf("expected order 555123 cancelled due to 45s timeout, got: %d", cancelledExchangeID)
	}
}

func TestLiveBrokerTimeStopHolding(t *testing.T) {
	broker := NewBinanceLiveBroker(LiveBrokerConfig{
		MaxHoldingDuration: 4 * time.Hour,
	})
	now := time.Now().UTC()

	var emergencyCloseSymbol string
	var emergencyCloseReason string
	broker.EmergencyMarketCloseFn = func(ctx context.Context, symbol string, side model.Side, qty decimal.Decimal, reason string) error {
		emergencyCloseSymbol = symbol
		emergencyCloseReason = reason
		return nil
	}

	// Simulasikan posisi terbuka 4 jam 5 menit yang lalu
	broker.HandleAccountUpdate(
		decimal.NewFromFloat(1000),
		decimal.Zero,
		decimal.NewFromFloat(1000),
		map[string]model.LivePosition{
			"SOLUSDT": {
				Symbol:        "SOLUSDT",
				Side:          model.SideLong,
				Qty:           decimal.NewFromFloat(5.0),
				EntryPrice:    decimal.NewFromFloat(150.0),
				UnrealizedPnL: decimal.Zero,
			},
		},
		now.Add(-4*time.Hour-5*time.Minute),
	)

	broker.CheckMaxHoldingTimeouts(now)
	waitLiveBrokerAsync(broker)

	if emergencyCloseSymbol != "SOLUSDT" {
		t.Errorf("expected emergency close for SOLUSDT, got '%s'", emergencyCloseSymbol)
	}
	if emergencyCloseReason != "TIME_STOP_MAX_HOLDING" {
		t.Errorf("expected reason TIME_STOP_MAX_HOLDING, got '%s'", emergencyCloseReason)
	}
}

func TestSlotCountNoDoubleCount(t *testing.T) {
	broker := NewBinanceLiveBroker(LiveBrokerConfig{MaxSlots: 3})
	now := time.Now().UTC()

	broker.Mu.Lock()
	// Simulasikan partial fill: ADAUSDT ada di OrdersByClient dan di ActivePositions
	broker.OrdersByClient["ENTRY_ADA"] = &model.LiveOrderRecord{
		ClientOrderID:       "ENTRY_ADA",
		Symbol:              "ADAUSDT",
		IsEntry:             true,
		Status:              model.StatusPartiallyFilled,
		TargetQty:           decimal.NewFromFloat(1000),
		CumulativeFilledQty: decimal.NewFromFloat(500),
		CreatedAt:           now,
	}
	broker.ActivePositions["ADAUSDT"] = decimal.NewFromFloat(500)
	broker.Mu.Unlock()

	slots := broker.GetActiveSlotCount()
	if slots != 1 {
		t.Errorf("expected 1 slot for partially filled position, got %d", slots)
	}
}

func TestCheckTimeoutsWatchdog(t *testing.T) {
	now := time.Now().UTC()

	// 1. Test DryRunBroker CheckTimeouts
	dryBroker := NewDryRunBroker(decimal.NewFromFloat(1000), DryRunConfig{
		LimitOrderTimeout:  45 * time.Second,
		MaxHoldingDuration: 4 * time.Hour,
	})

	dryBroker.Mu.Lock()
	dryBroker.PendingOrders["BTCUSDT"] = &VirtualPendingOrder{
		Intent: model.OrderIntent{
			Symbol:    "BTCUSDT",
			CreatedAt: now.Add(-50 * time.Second), // Expired
		},
	}
	dryBroker.OpenPositions["ETHUSDT"] = &VirtualOpenPosition{
		Symbol:        "ETHUSDT",
		OpenTime:      now.Add(-5 * time.Hour), // Expired
		LastMarkPrice: decimal.NewFromFloat(2000),
	}
	dryBroker.Mu.Unlock()

	dryBroker.CheckTimeouts(now)

	dryBroker.Mu.Lock()
	if _, pendingExists := dryBroker.PendingOrders["BTCUSDT"]; pendingExists {
		t.Errorf("expected pending BTCUSDT order to be purged by timeout watchdog")
	}
	if _, posExists := dryBroker.OpenPositions["ETHUSDT"]; posExists {
		t.Errorf("expected expired ETHUSDT position to be closed by timeout watchdog")
	}
	dryBroker.Mu.Unlock()

	// 2. Test BinanceLiveBroker CheckTimeouts
	var emergencyCloseCalled bool
	liveBroker := NewBinanceLiveBroker(LiveBrokerConfig{
		MaxHoldingDuration: 4 * time.Hour,
	})
	liveBroker.EmergencyMarketCloseFn = func(ctx context.Context, symbol string, side model.Side, qty decimal.Decimal, reason string) error {
		if symbol == "SOLUSDT" && reason == "TIME_STOP_MAX_HOLDING" {
			emergencyCloseCalled = true
		}
		return nil
	}

	liveBroker.Mu.Lock()
	liveBroker.ActivePositions["SOLUSDT"] = decimal.NewFromFloat(10)
	liveBroker.PositionSides["SOLUSDT"] = model.SideLong
	liveBroker.PositionOpenTimes["SOLUSDT"] = now.Add(-5 * time.Hour)
	liveBroker.Mu.Unlock()

	liveBroker.CheckTimeouts(now)
	waitLiveBrokerAsync(liveBroker)

	if !emergencyCloseCalled {
		t.Errorf("expected emergency close to be triggered by live broker CheckTimeouts watchdog")
	}
}

func TestCheckMaxHoldingTimeoutsAntiPanicAndRetry(t *testing.T) {
	now := time.Now().UTC()
	broker := NewBinanceLiveBroker(LiveBrokerConfig{
		MaxHoldingDuration: 4 * time.Hour,
	})

	var attempts int
	broker.EmergencyMarketCloseFn = func(ctx context.Context, symbol string, side model.Side, qty decimal.Decimal, reason string) error {
		attempts++
		if attempts < 2 {
			return fmt.Errorf("transient connection timeout")
		}
		return nil
	}

	// Skenario 1: Posisi kadaluarsa tapi PositionSides kosong -> TIDAK BOLEH PANIC (C2 FIX)
	broker.Mu.Lock()
	broker.ActivePositions["ORPHAN"] = decimal.NewFromFloat(5)
	broker.PositionOpenTimes["ORPHAN"] = now.Add(-5 * time.Hour)
	// Sengaja tidak mengisi broker.PositionSides["ORPHAN"]
	broker.Mu.Unlock()

	defer func() {
		if r := recover(); r != nil {
			t.Fatalf("CheckMaxHoldingTimeouts panicked on missing PositionSide: %v", r)
		}
	}()

	broker.CheckMaxHoldingTimeouts(now)
	waitLiveBrokerAsync(broker)

	// Skenario 2: Posisi dengan side valid gagal pada attempt 1, sukses pada attempt 2 (H1 FIX)
	broker.Mu.Lock()
	broker.ActivePositions["RETRY_COIN"] = decimal.NewFromFloat(10)
	broker.PositionSides["RETRY_COIN"] = model.SideLong
	broker.PositionOpenTimes["RETRY_COIN"] = now.Add(-5 * time.Hour)
	broker.Mu.Unlock()

	broker.CheckMaxHoldingTimeouts(now)
	waitLiveBrokerAsync(broker)

	if attempts < 2 {
		t.Errorf("expected at least 2 attempts due to retry, got %d", attempts)
	}
}

func TestLiveBrokerDailyStateRecoveryAndBreaker(t *testing.T) {
	broker := NewBinanceLiveBroker(LiveBrokerConfig{
		MaxDailyDrawdownPct: -0.03, // -3% limit
	})

	now := time.Date(2026, 10, 17, 10, 0, 0, 0, time.UTC)
	epochDay := now.Unix() / 86400

	// Simulasikan state yang di-recover dari SQLite saat bot nyala ulang
	broker.Mu.Lock()
	broker.SessionStartEpochDay = epochDay
	broker.SessionStartEquityUSDT = decimal.NewFromFloat(10000.0)
	broker.CircuitBreakerTripped = false
	broker.Mu.Unlock()

	// Datang ACCOUNT_UPDATE pertama pada hari yang sama dengan saldo turun ke 9600 (-4%)
	broker.HandleAccountUpdate(
		decimal.NewFromFloat(9600.0),
		decimal.Zero,
		decimal.NewFromFloat(9600.0),
		nil,
		now.Add(10*time.Minute),
	)

	broker.Mu.Lock()
	defer broker.Mu.Unlock()

	// Pastikan baseline SessionStartEquityUSDT TIDAK terhapus/ditimpa menjadi 9600
	if !broker.SessionStartEquityUSDT.Equal(decimal.NewFromFloat(10000.0)) {
		t.Fatalf("expected SessionStartEquityUSDT to remain 10000.0, got: %s", broker.SessionStartEquityUSDT)
	}
	// Pastikan circuit breaker langsung aktif karena -4% <= -3%
	if !broker.CircuitBreakerTripped {
		t.Fatalf("expected CircuitBreakerTripped to be true for -4%% drawdown against recovered baseline")
	}
}

func TestCheckMaxHoldingTimeoutsInFlightGuard(t *testing.T) {
	now := time.Now().UTC()
	broker := NewBinanceLiveBroker(LiveBrokerConfig{
		MaxHoldingDuration: 4 * time.Hour,
	})

	startedClose := make(chan struct{})
	continueClose := make(chan struct{})
	var closeCalls int32

	broker.EmergencyMarketCloseFn = func(ctx context.Context, symbol string, side model.Side, qty decimal.Decimal, reason string) error {
		atomic.AddInt32(&closeCalls, 1)
		close(startedClose)
		<-continueClose
		return nil
	}

	broker.Mu.Lock()
	broker.ActivePositions["ETHUSDT"] = decimal.NewFromFloat(1.0)
	broker.PositionSides["ETHUSDT"] = model.SideLong
	broker.PositionOpenTimes["ETHUSDT"] = now.Add(-5 * time.Hour)
	broker.Mu.Unlock()

	// Panggilan pertama berjalan di goroutine terpisah dan sedang in-flight di EmergencyMarketCloseFn
	go broker.CheckMaxHoldingTimeouts(now)

	// Tunggu sampai panggilan pertama benar-benar in-flight
	<-startedClose

	// Panggilan kedua saat panggilan pertama masih in-flight TIDAK boleh memicu close kedua
	broker.CheckMaxHoldingTimeouts(now)
	if calls := atomic.LoadInt32(&closeCalls); calls != 1 {
		t.Fatalf("expected InFlight guard to prevent concurrent close, got %d calls", calls)
	}

	// Lepaskan panggilan pertama agar selesai bersih
	close(continueClose)
}

func TestRepairFailedProtectionsSuccess(t *testing.T) {
	now := time.Now().UTC()
	broker := NewBinanceLiveBroker(LiveBrokerConfig{})

	var placedAlgoType string
	var placedAlgoPrice decimal.Decimal
	var placedCount int32

	broker.PlaceAlgoOrderFn = func(ctx context.Context, symbol string, side model.Side, orderType string, qty, triggerPrice decimal.Decimal, clientAlgoID string) (int64, error) {
		atomic.AddInt32(&placedCount, 1)
		placedAlgoType = orderType
		placedAlgoPrice = triggerPrice
		return 88888, nil
	}

	broker.Mu.Lock()
	broker.ActivePositions["BTCUSDT"] = decimal.NewFromFloat(1.0)
	broker.PositionSides["BTCUSDT"] = model.SideLong
	broker.Protections["BTCUSDT"] = &model.LivePositionProtection{
		Symbol:         "BTCUSDT",
		Side:           model.SideLong,
		PlanGeneration: 1,
		SLOrderID:      11111,
		SLStatus:       model.ProtectionAcked,
		TPStatus:       model.ProtectionFailed,
		TPPrice:        decimal.NewFromFloat(65000.0),
		LastError:      "initial network timeout",
	}
	broker.Mu.Unlock()

	// Panggil CheckTimeouts -> harus memicu RepairFailedProtections
	broker.CheckTimeouts(now)

	if count := atomic.LoadInt32(&placedCount); count != 1 {
		t.Fatalf("expected 1 TP repair attempt, got %d", count)
	}
	if placedAlgoType != "TAKE_PROFIT_MARKET" {
		t.Errorf("expected TAKE_PROFIT_MARKET, got %s", placedAlgoType)
	}
	if !placedAlgoPrice.Equal(decimal.NewFromFloat(65000.0)) {
		t.Errorf("expected trigger price 65000.0, got %s", placedAlgoPrice)
	}

	broker.Mu.Lock()
	prot := broker.Protections["BTCUSDT"]
	if prot.TPStatus != model.ProtectionAcked || prot.TPOrderID != 88888 {
		t.Errorf("expected TPStatus=ProtectionAcked and TPOrderID=88888, got status=%v id=%d", prot.TPStatus, prot.TPOrderID)
	}
	ord, hasOrd := broker.OrdersByExchangeID[88888]
	if !hasOrd || ord.Status != model.StatusNew {
		t.Errorf("expected order record indexed by exchange id 88888")
	}
	broker.Mu.Unlock()

	// Panggilan kedua sesaat kemudian TIDAK boleh memicu repair lagi karena TPStatus sudah ProtectionAcked
	broker.CheckTimeouts(now.Add(1 * time.Second))
	if count := atomic.LoadInt32(&placedCount); count != 1 {
		t.Fatalf("expected still 1 call, got %d", count)
	}
}

func TestRepairFailedProtectionsGhostOrder(t *testing.T) {
	now := time.Now().UTC()
	broker := NewBinanceLiveBroker(LiveBrokerConfig{})

	canceledChan := make(chan int64, 1)
	broker.CancelAlgoOrderFn = func(ctx context.Context, symbol string, algoID int64) error {
		canceledChan <- algoID
		return nil
	}

	startedRepair := make(chan struct{})
	continueRepair := make(chan struct{})

	broker.PlaceAlgoOrderFn = func(ctx context.Context, symbol string, side model.Side, orderType string, qty, triggerPrice decimal.Decimal, clientAlgoID string) (int64, error) {
		close(startedRepair)
		<-continueRepair
		return 99999, nil
	}

	broker.Mu.Lock()
	broker.ActivePositions["ETHUSDT"] = decimal.NewFromFloat(2.0)
	broker.PositionSides["ETHUSDT"] = model.SideLong
	broker.Protections["ETHUSDT"] = &model.LivePositionProtection{
		Symbol:         "ETHUSDT",
		Side:           model.SideLong,
		PlanGeneration: 1,
		TPStatus:       model.ProtectionFailed,
		TPPrice:        decimal.NewFromFloat(3500.0),
	}
	broker.Mu.Unlock()

	go broker.CheckTimeouts(now)

	<-startedRepair
	// Posisi ditutup (misal kena SL) saat order TP repair sedang terbang
	broker.Mu.Lock()
	delete(bActivePositions(broker), "ETHUSDT")
	broker.Mu.Unlock()

	close(continueRepair)

	select {
	case id := <-canceledChan:
		if id != 99999 {
			t.Errorf("expected ghost TP order 99999 to be canceled immediately, got canceled id=%d", id)
		}
	case <-time.After(2 * time.Second):
		t.Fatalf("timed out waiting for ghost TP order cancellation")
	}
}

func bActivePositions(b *BinanceLiveBroker) map[string]decimal.Decimal {
	return b.ActivePositions
}

func TestDryRunMarketEntryInstantFill(t *testing.T) {
	cfg := DryRunConfig{
		MaxSlots:            3,
		MaxDailyDrawdownPct: -0.03,
		AccountLeverage:     5.0,
		TakerFeeRate:        0.0005,
		EntryOrderType:      "MARKET",
	}
	initialEquity := decimal.NewFromFloat(1000.0)
	broker := NewDryRunBroker(initialEquity, cfg)
	now := time.Now().UTC()

	intent := model.OrderIntent{
		ClientOrderID: "TEST_MKT_BUY",
		Symbol:        "AAVEUSDT",
		Side:          model.SideLong,
		Qty:           decimal.NewFromFloat(2.0),
		LimitPrice:    decimal.NewFromFloat(153.0),
		SLPrice:       decimal.NewFromFloat(148.0),
		TPPrice:       decimal.NewFromFloat(163.0),
		ATRAtEntry:    decimal.NewFromFloat(3.0),
		CreatedAt:     now,
		SignalAuditID: 44,
	}

	ok, err := broker.SubmitLimitEntry(intent)
	if !ok || err != nil {
		t.Fatalf("expected market order submitted successfully, err: %v", err)
	}

	broker.Mu.Lock()
	defer broker.Mu.Unlock()

	// Pastikan TIDAK masuk ke PendingOrders
	if _, pending := broker.PendingOrders["AAVEUSDT"]; pending {
		t.Errorf("expected no pending order in MARKET mode")
	}

	// Pastikan LANGSUNG masuk ke OpenPositions
	pos, exists := broker.OpenPositions["AAVEUSDT"]
	if !exists {
		t.Fatalf("expected OpenPosition to be created immediately in MARKET mode")
	}
	if !pos.Qty.Equal(decimal.NewFromFloat(2.0)) {
		t.Errorf("expected pos Qty 2.0, got %s", pos.Qty)
	}
	if !pos.EntryPrice.Equal(decimal.NewFromFloat(153.0)) {
		t.Errorf("expected pos EntryPrice 153.0, got %s", pos.EntryPrice)
	}
	if pos.SignalAuditID != 44 {
		t.Errorf("expected SignalAuditID 44, got %d", pos.SignalAuditID)
	}

	// Taker fee: 153.0 * 2.0 * 0.0005 = 0.153 USDT
	expectedFee := decimal.NewFromFloat(153.0 * 2.0 * 0.0005)
	expectedEquity := initialEquity.Sub(expectedFee)
	if !broker.RealizedEquityUSDT.Equal(expectedEquity) {
		t.Errorf("expected RealizedEquityUSDT %s, got %s", expectedEquity, broker.RealizedEquityUSDT)
	}
}

func TestDryRunMAEMFETrackingAndClientOrderID(t *testing.T) {
	cfg := DryRunConfig{
		MaxSlots:            3,
		MaxDailyDrawdownPct: -0.03,
		AccountLeverage:     5.0,
		TakerFeeRate:        0.0005,
		EntryOrderType:      "MARKET",
	}
	broker := NewDryRunBroker(decimal.NewFromFloat(10000.0), cfg)
	now := time.Now().UTC()

	var closedRec TradeClosedRecord
	closedChan := make(chan struct{}, 1)
	broker.OnTradeClosedFn = func(rec TradeClosedRecord) {
		closedRec = rec
		closedChan <- struct{}{}
	}

	origCID := "ORIG_INTENT_CID_999888"
	intent := model.OrderIntent{
		ClientOrderID: origCID,
		Symbol:        "BTCUSDT",
		Side:          model.SideLong,
		Qty:           decimal.NewFromFloat(1.0),
		LimitPrice:    decimal.NewFromFloat(100.0), // Entry = 100
		SLPrice:       decimal.NewFromFloat(95.0),
		TPPrice:       decimal.NewFromFloat(110.0),
		ATRAtEntry:    decimal.NewFromFloat(2.0),
		CreatedAt:     now,
		SignalAuditID: 77,
	}

	ok, err := broker.SubmitLimitEntry(intent)
	if !ok || err != nil {
		t.Fatalf("failed to submit limit entry: %v", err)
	}

	// 1. Tick at 98.0: Adverse move = (100 - 98) / 100 = 2.0%
	broker.OnRealtimeTick("BTCUSDT", 97.9, 98.1, 98.0, 98.0, 0.1, false, now.Add(1*time.Second))

	// 2. Tick at 105.0: Favorable move = (105 - 100) / 100 = 5.0%
	broker.OnRealtimeTick("BTCUSDT", 104.9, 105.1, 105.0, 105.0, 0.1, false, now.Add(2*time.Second))

	// 3. Tick at 110.0: Hits Take Profit -> Favorable move = 10.0%
	broker.OnRealtimeTick("BTCUSDT", 109.9, 110.1, 110.0, 110.0, 0.1, false, now.Add(3*time.Second))

	select {
	case <-closedChan:
	case <-time.After(2 * time.Second):
		t.Fatalf("timed out waiting for trade closed notification")
	}

	// Verify original ClientOrderID was preserved
	if closedRec.ClientOrderID != origCID {
		t.Errorf("expected preserved ClientOrderID %s, got %s", origCID, closedRec.ClientOrderID)
	}

	// Verify MAE and MFE
	if closedRec.MAE < 1.99 || closedRec.MAE > 2.01 {
		t.Errorf("expected MAE around 2.0%%, got %.4f%%", closedRec.MAE)
	}
	if closedRec.MFE < 9.99 || closedRec.MFE > 10.01 {
		t.Errorf("expected MFE around 10.0%%, got %.4f%%", closedRec.MFE)
	}
	if closedRec.ExitReason != "TAKE_PROFIT" {
		t.Errorf("expected ExitReason TAKE_PROFIT, got %s", closedRec.ExitReason)
	}
	if closedRec.SignalAuditID != 77 {
		t.Errorf("expected SignalAuditID 77, got %d", closedRec.SignalAuditID)
	}
}

func TestLiveBrokerEntryAndExitPriceAndPnLCapture(t *testing.T) {
	liveBroker := NewBinanceLiveBroker(LiveBrokerConfig{
		MaxSlots:            3,
		MaxDailyDrawdownPct: -0.03,
		MaxAccountStaleness: 60 * time.Second,
		LimitOrderTimeout:   45 * time.Second,
	})
	now := time.Now().UTC()

	var closedRec TradeClosedRecord
	closedChan := make(chan struct{}, 1)
	liveBroker.OnTradeClosedFn = func(rec TradeClosedRecord) {
		closedRec = rec
		closedChan <- struct{}{}
	}

	liveBroker.PlaceEntryFn = func(ctx context.Context, intent model.OrderIntent) (int64, error) {
		return 111222, nil
	}
	liveBroker.PlaceAlgoOrderFn = func(ctx context.Context, symbol string, side model.Side, orderType string, qty, triggerPrice decimal.Decimal, clientAlgoID string) (int64, error) {
		if orderType == "STOP_MARKET" {
			return 333444, nil
		}
		return 555666, nil
	}
	liveBroker.CancelAlgoOrderFn = func(ctx context.Context, symbol string, algoID int64) error {
		return nil
	}

	// 1. Account update awal
	liveBroker.HandleAccountUpdate(decimal.NewFromFloat(10000.0), decimal.Zero, decimal.NewFromFloat(10000.0), nil, now)

	// 2. Submit Entry order
	intent := model.OrderIntent{
		ClientOrderID: "LIVE_ENTRY_BTC",
		Symbol:        "BTCUSDT",
		Side:          model.SideLong,
		Qty:           decimal.NewFromFloat(1.0),
		LimitPrice:    decimal.NewFromFloat(60000.0),
		SLPrice:       decimal.NewFromFloat(58000.0),
		TPPrice:       decimal.NewFromFloat(64000.0),
		ATRAtEntry:    decimal.NewFromFloat(1000.0),
		CreatedAt:     now,
		SignalAuditID: 88,
	}
	ok, err := liveBroker.SubmitLimitEntry(intent)
	if !ok || err != nil {
		t.Fatalf("failed to submit entry: %v", err)
	}

	// 3. Entry filled at avgPrice = 60050.0
	liveBroker.HandleUserDataOrderUpdate("LIVE_ENTRY_BTC", 111222, "BTCUSDT", model.StatusFilled, decimal.NewFromFloat(1.0), decimal.NewFromFloat(60050.0), decimal.Zero)
	time.Sleep(50 * time.Millisecond)

	// Verify PositionEntryPrices was stored
	liveBroker.Mu.Lock()
	entryP, hasEP := liveBroker.PositionEntryPrices["BTCUSDT"]
	liveBroker.Mu.Unlock()
	if !hasEP || !entryP.Equal(decimal.NewFromFloat(60050.0)) {
		t.Fatalf("expected PositionEntryPrices to be 60050.0, got %s", entryP)
	}

	// 4. Exit via TP filled at avgPrice = 64100.0 with realizedProfit = 4050.0
	liveBroker.HandleUserDataOrderUpdate("TP_ALGO_BTC", 555666, "BTCUSDT", model.StatusFilled, decimal.NewFromFloat(1.0), decimal.NewFromFloat(64100.0), decimal.NewFromFloat(4050.0))

	select {
	case <-closedChan:
	case <-time.After(2 * time.Second):
		t.Fatalf("timed out waiting for OnTradeClosedFn")
	}

	// Verify EntryPrice, ExitPrice, and NetPnL were correctly recorded
	if !closedRec.EntryPrice.Equal(decimal.NewFromFloat(60050.0)) {
		t.Errorf("expected EntryPrice 60050.0, got %s", closedRec.EntryPrice)
	}
	if !closedRec.ExitPrice.Equal(decimal.NewFromFloat(64100.0)) {
		t.Errorf("expected ExitPrice 64100.0, got %s", closedRec.ExitPrice)
	}
	if !closedRec.NetPnL.Equal(decimal.NewFromFloat(4050.0)) {
		t.Errorf("expected NetPnL 4050.0, got %s", closedRec.NetPnL)
	}
	if closedRec.ExitReason != "TAKE_PROFIT" {
		t.Errorf("expected ExitReason TAKE_PROFIT, got %s", closedRec.ExitReason)
	}
	if closedRec.SignalAuditID != 88 {
		t.Errorf("expected SignalAuditID 88, got %d", closedRec.SignalAuditID)
	}
}

func TestDryRunBrokerPersistence_FIFOOrdering(t *testing.T) {
	cfg := DryRunConfig{
		MaxSlots:            3,
		AccountLeverage:     5.0,
		EntryOrderType:      "MARKET",
		Tier1BEEnabled:      true,
		BreakEvenTriggerATR: 1.0,
		TakerFeeRate:        0.0005,
	}
	b := NewDryRunBroker(decimal.NewFromFloat(1000.0), cfg)
	defer b.Close()

	events := make([]PositionEvent, 0)
	doneChan := make(chan struct{}, 10)

	b.OnPositionSavedFn = func(pos VirtualOpenPosition) {
		events = append(events, PositionEvent{Type: PositionEventSave, Pos: pos})
		doneChan <- struct{}{}
	}
	b.OnPositionDeletedFn = func(idOrSym string) {
		events = append(events, PositionEvent{Type: PositionEventDelete, ClientOrderIDOrSymbol: idOrSym})
		doneChan <- struct{}{}
	}

	now := time.Now().UTC()
	intent := model.OrderIntent{
		ClientOrderID: "ORDER_FIFO_1",
		Symbol:        "NEARUSDT",
		Side:          model.SideLong,
		Qty:           decimal.NewFromInt(10),
		LimitPrice:    decimal.NewFromFloat(5.0),
		SLPrice:       decimal.NewFromFloat(4.5),
		TPPrice:       decimal.NewFromFloat(6.0),
		ATRAtEntry:    decimal.NewFromFloat(0.5),
		CreatedAt:     now,
		SignalAuditID: 4369,
	}

	// 1. Submit Market Entry -> triggers PositionEventSave
	ok, err := b.SubmitLimitEntry(intent)
	if !ok || err != nil {
		t.Fatalf("submit market entry failed: %v", err)
	}

	// Wait for event 1
	select {
	case <-doneChan:
	case <-time.After(time.Second):
		t.Fatalf("timeout waiting for save event")
	}

	// 2. Trigger Break-Even -> triggers PositionEventSave (update)
	// Entry 5.0, ATR 0.5, BreakEvenTrigger 1.0 -> trigger dist 0.5 -> markPrice 5.6 triggers BE
	b.OnRealtimeTick("NEARUSDT", 5.6, 5.61, 5.6, 5.6, 1.0, true, now.Add(time.Second))

	select {
	case <-doneChan:
	case <-time.After(time.Second):
		t.Fatalf("timeout waiting for break-even save event")
	}

	// 3. Trigger Take Profit -> triggers PositionEventDelete
	b.OnRealtimeTick("NEARUSDT", 6.0, 6.01, 6.0, 6.0, 1.0, true, now.Add(2*time.Second))

	select {
	case <-doneChan:
	case <-time.After(time.Second):
		t.Fatalf("timeout waiting for delete event")
	}

	// Verify exact FIFO event sequence: [Save (open), Save (be moved), Delete (tp hit)]
	if len(events) != 3 {
		t.Fatalf("expected 3 events, got %d", len(events))
	}
	if events[0].Type != PositionEventSave || events[0].Pos.ClientOrderID != "ORDER_FIFO_1" || events[0].Pos.IsBreakEvenMoved {
		t.Errorf("event 0 mismatch: %+v", events[0])
	}
	if events[1].Type != PositionEventSave || !events[1].Pos.IsBreakEvenMoved {
		t.Errorf("event 1 mismatch: expected break-even true, got %+v", events[1])
	}
	if events[2].Type != PositionEventDelete || events[2].ClientOrderIDOrSymbol != "ORDER_FIFO_1" {
		t.Errorf("event 2 mismatch: expected delete ORDER_FIFO_1, got %+v", events[2])
	}
}

func TestDryRunBrokerPersistence_RestoreAccounting(t *testing.T) {
	cfg := DryRunConfig{
		MaxSlots:        3,
		AccountLeverage: 5.0,
		TakerFeeRate:    0.0005,
	}
	b := NewDryRunBroker(decimal.NewFromFloat(100.0), cfg)
	defer b.Close()

	now := time.Now().UTC()
	pos := &VirtualOpenPosition{
		ClientOrderID:    "ORDER_RESTORE_ACCT",
		Symbol:           "NEARUSDT",
		Side:             model.SideLong,
		Qty:              decimal.NewFromInt(10),
		EntryPrice:       decimal.NewFromFloat(10.0), // notional = 100
		EntryFee:         decimal.NewFromFloat(0.05), // entryFee = 0.05
		CurrentSLPrice:   decimal.NewFromFloat(9.0),
		TPPrice:          decimal.NewFromFloat(12.0),
		ATRAtEntry:       decimal.NewFromFloat(0.5),
		LastMarkPrice:    decimal.NewFromFloat(10.0),
		MarkUpdatedAt:    now,
		OpenTime:         now,
		IsBreakEvenMoved: false,
		SignalAuditID:    100,
	}

	// Restore position: RealizedEquityUSDT must be debited by pos.EntryFee ($0.05)
	b.RestoreOpenPosition(pos)
	if !b.RealizedEquityUSDT.Equal(decimal.NewFromFloat(99.95)) {
		t.Errorf("expected RealizedEquity 99.95, got %s", b.RealizedEquityUSDT)
	}

	// Idempotent test: calling RestoreOpenPosition again for same symbol must NOT double-deduct
	b.RestoreOpenPosition(pos)
	if !b.RealizedEquityUSDT.Equal(decimal.NewFromFloat(99.95)) {
		t.Errorf("expected RealizedEquity to remain 99.95 on duplicate restore, got %s", b.RealizedEquityUSDT)
	}

	// Close position with TP at 12.0 (Gross PnL = (12 - 10) * 10 = $20, Exit Fee = 12 * 10 * 0.0005 = $0.06)
	// Addition to RealizedEquity = grossPnL - exitFee = $20 - $0.06 = $19.94
	// Final RealizedEquity = $99.95 + $19.94 = $119.89
	// Net PnL = $20 - $0.05 - $0.06 = $19.89
	// Start Equity $100 + Net PnL $19.89 = $119.89!
	b.closePositionLocked(pos, decimal.NewFromFloat(12.0), 0.0005, "TAKE_PROFIT")

	if !b.RealizedEquityUSDT.Equal(decimal.NewFromFloat(119.89)) {
		t.Errorf("accounting discrepancy: expected 119.89, got %s", b.RealizedEquityUSDT)
	}
}

func TestDryRunBrokerPersistence_PeriodicCheckpoint(t *testing.T) {
	cfg := DryRunConfig{
		MaxSlots:       3,
		EntryOrderType: "MARKET",
	}
	b := NewDryRunBroker(decimal.NewFromFloat(500.0), cfg)
	defer b.Close()

	savedPositions := make([]VirtualOpenPosition, 0)
	saveChan := make(chan struct{}, 10)

	b.OnPositionSavedFn = func(pos VirtualOpenPosition) {
		savedPositions = append(savedPositions, pos)
		saveChan <- struct{}{}
	}

	now := time.Now().UTC()
	intent := model.OrderIntent{
		ClientOrderID: "ORDER_CHECKPOINT",
		Symbol:        "NEARUSDT",
		Side:          model.SideShort,
		Qty:           decimal.NewFromInt(10),
		LimitPrice:    decimal.NewFromFloat(5.0),
		SLPrice:       decimal.NewFromFloat(5.5),
		TPPrice:       decimal.NewFromFloat(4.0),
		ATRAtEntry:    decimal.NewFromFloat(0.2),
		CreatedAt:     now,
	}

	_, _ = b.SubmitLimitEntry(intent)

	// Consume initial save event
	select {
	case <-saveChan:
	case <-time.After(time.Second):
		t.Fatalf("timeout waiting for initial save")
	}

	// Price moves in our favor to 4.80 (MFE = (5 - 4.8)/5 * 100 = 4%)
	b.OnRealtimeTick("NEARUSDT", 4.79, 4.80, 4.80, 4.80, 1.0, true, now.Add(time.Second))

	// Calling CheckTimeouts within 1s should NOT trigger periodic checkpoint yet (interval 5s)
	b.CheckTimeouts(now.Add(time.Second))
	select {
	case <-saveChan:
		t.Fatalf("unexpected save event before 5s checkpoint interval")
	case <-time.After(100 * time.Millisecond):
	}

	// Calling CheckTimeouts after 6s SHOULD trigger periodic checkpoint
	b.CheckTimeouts(now.Add(6 * time.Second))
	select {
	case <-saveChan:
	case <-time.After(time.Second):
		t.Fatalf("timeout waiting for periodic checkpoint save event")
	}

	lastSaved := savedPositions[len(savedPositions)-1]
	if !lastSaved.LastMarkPrice.Equal(decimal.NewFromFloat(4.80)) {
		t.Errorf("expected LastMarkPrice 4.80, got %s", lastSaved.LastMarkPrice)
	}
	if lastSaved.MaxMFE <= 0 {
		t.Errorf("expected positive MaxMFE, got %f", lastSaved.MaxMFE)
	}
}

func TestLiveBrokerPersistence_RestoreAndCallbacks(t *testing.T) {
	cfg := LiveBrokerConfig{
		MaxSlots:            3,
		MaxDailyDrawdownPct: -0.05,
		MaxAccountStaleness: 10 * time.Second,
	}
	broker := NewBinanceLiveBroker(cfg)

	// 1. Test RestoreOpenPosition
	now := time.Now().UTC()
	posToRestore := &LiveOpenPosition{
		Symbol:         "ETHUSDT",
		Side:           model.SideShort,
		Qty:            decimal.NewFromFloat(1.5),
		EntryPrice:     decimal.NewFromFloat(3000.0),
		SLOrderID:      111222,
		SLClientAlgoID: "ALGO_SL_ETHUSDT_1",
		SLPrice:        decimal.NewFromFloat(3050.0),
		TPOrderID:      333444,
		TPClientAlgoID: "ALGO_TP_ETHUSDT_1",
		TPPrice:        decimal.NewFromFloat(2900.0),
		SignalAuditID:  555,
		OpenTime:       now,
		MaxMAE:         0.15,
		MaxMFE:         0.45,
		UpdatedAt:      now,
	}

	broker.RestoreOpenPosition(posToRestore)

	dtos := broker.GetActivePositions()
	if len(dtos) != 1 {
		t.Fatalf("expected 1 restored position in DTO, got %d", len(dtos))
	}
	if dtos[0].Symbol != "ETHUSDT" || dtos[0].Side != "SHORT" || dtos[0].EntryPrice != 3000.0 {
		t.Fatalf("unexpected DTO: %+v", dtos[0])
	}

	// 2. Test OnPositionDeletedFn callback on trade close
	deletedChan := make(chan string, 1)
	broker.OnPositionDeletedFn = func(sym string) {
		deletedChan <- sym
	}

	// Simulate SL execution report
	broker.HandleUserDataOrderUpdate(
		"ALGO_SL_ETHUSDT_1",
		111222,
		"ETHUSDT",
		model.StatusFilled,
		decimal.NewFromFloat(1.5),
		decimal.NewFromFloat(3050.0),
		decimal.NewFromFloat(-75.0),
	)

	select {
	case deletedSym := <-deletedChan:
		if deletedSym != "ETHUSDT" {
			t.Fatalf("expected deleted symbol ETHUSDT, got %s", deletedSym)
		}
	case <-time.After(time.Second):
		t.Fatalf("timeout waiting for OnPositionDeletedFn callback")
	}

	// Verify position is removed from in-memory maps
	if len(broker.GetActivePositions()) != 0 {
		t.Fatalf("expected 0 positions after close, got %d", len(broker.GetActivePositions()))
	}
}

func TestDryRunBroker_TieredDynamicBreakEvenAndProfitLock(t *testing.T) {
	cfg := DryRunConfig{
		MaxSlots:                 3,
		AccountLeverage:          5.0,
		EntryOrderType:           "MARKET",
		Tier1BEEnabled:           true,
		Tier1BETriggerLongATR:    0.70,
		Tier1BETriggerShortATR:   0.90,
		Tier2ProfitLockEnabled:   true,
		Tier2ProfitLockATR:       1.40,
		Tier2ProfitLockOffsetATR: 0.70,
		MinBreakEvenOffsetPct:    0.0010,
		MakerFeeRate:             0.0002,
		TakerFeeRate:             0.0005,
		SlippageRate:             0.0,
	}

	now := time.Now().UTC()

	// 1. UJI TIER 1 BREAK-EVEN (LONG)
	b1 := NewDryRunBroker(decimal.NewFromFloat(1000.0), cfg)
	defer b1.Close()

	closedChan1 := make(chan string, 1)
	b1.OnTradeClosedFn = func(rec TradeClosedRecord) {
		closedChan1 <- rec.ExitReason
	}

	intentLong := model.OrderIntent{
		ClientOrderID: "ORDER_T1_LONG",
		Symbol:        "SOLUSDT",
		Side:          model.SideLong,
		Qty:           decimal.NewFromFloat(1.0),
		LimitPrice:    decimal.NewFromFloat(100.0),
		SLPrice:       decimal.NewFromFloat(97.0),
		TPPrice:       decimal.NewFromFloat(106.0),
		ATRAtEntry:    decimal.NewFromFloat(2.0),
	}
	_, _ = b1.SubmitLimitEntry(intentLong)

	// Price naik ke 101.40 (+1.40 = +0.70x ATR) -> Memicu Tier 1 Break-Even
	b1.OnRealtimeTick("SOLUSDT", 101.40, 101.41, 101.40, 101.40, 1.0, true, now.Add(time.Second))

	b1.Mu.Lock()
	pos1 := b1.OpenPositions["SOLUSDT"]
	if pos1.ProtectionTier != 1 || !pos1.IsBreakEvenMoved {
		t.Fatalf("expected ProtectionTier=1 and IsBreakEvenMoved=true, got tier=%d moved=%v", pos1.ProtectionTier, pos1.IsBreakEvenMoved)
	}
	// SL harus berada di atas entry: 100 * (1 + 0.0010) = 100.10
	if pos1.CurrentSLPrice.LessThan(decimal.NewFromFloat(100.0)) {
		t.Fatalf("expected CurrentSLPrice > 100.0, got %s", pos1.CurrentSLPrice)
	}
	b1.Mu.Unlock()

	// Price berbalik turun menyentuh SL 100.10
	b1.OnRealtimeTick("SOLUSDT", 100.05, 100.06, 100.05, 100.05, 1.0, true, now.Add(2*time.Second))
	select {
	case exitReason1 := <-closedChan1:
		if exitReason1 != "BREAK_EVEN" {
			t.Fatalf("expected exitReason BREAK_EVEN, got %s", exitReason1)
		}
	case <-time.After(time.Second):
		t.Fatalf("timeout waiting for trade closed callback")
	}

	// 2. UJI TIER 2 PROFIT LOCK (LONG)
	b2 := NewDryRunBroker(decimal.NewFromFloat(1000.0), cfg)
	defer b2.Close()

	closedChan2 := make(chan string, 1)
	b2.OnTradeClosedFn = func(rec TradeClosedRecord) {
		closedChan2 <- rec.ExitReason
	}

	intentLong2 := model.OrderIntent{
		ClientOrderID: "ORDER_T2_LONG",
		Symbol:        "AVAXUSDT",
		Side:          model.SideLong,
		Qty:           decimal.NewFromFloat(1.0),
		LimitPrice:    decimal.NewFromFloat(100.0),
		SLPrice:       decimal.NewFromFloat(97.0),
		TPPrice:       decimal.NewFromFloat(106.0),
		ATRAtEntry:    decimal.NewFromFloat(2.0),
	}
	_, _ = b2.SubmitLimitEntry(intentLong2)

	// Price naik ke 102.85 (>= 100 + 1.40*2.0 = 102.80) -> Memicu Tier 2 Profit Lock
	b2.OnRealtimeTick("AVAXUSDT", 102.85, 102.86, 102.85, 102.85, 1.0, true, now.Add(time.Second))

	b2.Mu.Lock()
	pos2 := b2.OpenPositions["AVAXUSDT"]
	if pos2.ProtectionTier != 2 {
		t.Fatalf("expected ProtectionTier=2, got %d", pos2.ProtectionTier)
	}
	// SL harus terkunci di Entry + 0.70x ATR = 100.0 + 1.40 = 101.40
	expectedSL := decimal.NewFromFloat(101.40)
	if !pos2.CurrentSLPrice.Equal(expectedSL) {
		t.Fatalf("expected CurrentSLPrice=%s, got %s", expectedSL, pos2.CurrentSLPrice)
	}
	b2.Mu.Unlock()

	// Price berbalik turun menyentuh Profit Lock 101.40
	b2.OnRealtimeTick("AVAXUSDT", 101.35, 101.36, 101.35, 101.35, 1.0, true, now.Add(2*time.Second))
	select {
	case exitReason2 := <-closedChan2:
		if exitReason2 != "PROFIT_LOCK" {
			t.Fatalf("expected exitReason PROFIT_LOCK, got %s", exitReason2)
		}
	case <-time.After(time.Second):
		t.Fatalf("timeout waiting for trade closed callback")
	}

	// 3. UJI TIER 2 PROFIT LOCK (SHORT)
	b3 := NewDryRunBroker(decimal.NewFromFloat(1000.0), cfg)
	defer b3.Close()

	closedChan3 := make(chan string, 1)
	b3.OnTradeClosedFn = func(rec TradeClosedRecord) {
		closedChan3 <- rec.ExitReason
	}

	intentShort := model.OrderIntent{
		ClientOrderID: "ORDER_T2_SHORT",
		Symbol:        "LINKUSDT",
		Side:          model.SideShort,
		Qty:           decimal.NewFromFloat(1.0),
		LimitPrice:    decimal.NewFromFloat(100.0),
		SLPrice:       decimal.NewFromFloat(103.0),
		TPPrice:       decimal.NewFromFloat(94.0),
		ATRAtEntry:    decimal.NewFromFloat(2.0),
	}
	_, _ = b3.SubmitLimitEntry(intentShort)

	// Price turun ke 97.10 (<= 100 - 1.40*2.0 = 97.20) -> Memicu Tier 2 Profit Lock
	b3.OnRealtimeTick("LINKUSDT", 97.10, 97.11, 97.10, 97.10, 1.0, true, now.Add(time.Second))

	b3.Mu.Lock()
	pos3 := b3.OpenPositions["LINKUSDT"]
	if pos3.ProtectionTier != 2 {
		t.Fatalf("expected ProtectionTier=2, got %d", pos3.ProtectionTier)
	}
	// SL harus terkunci di Entry - 0.70x ATR = 100.0 - 1.40 = 98.60
	expectedSLShort := decimal.NewFromFloat(98.60)
	if !pos3.CurrentSLPrice.Equal(expectedSLShort) {
		t.Fatalf("expected CurrentSLPrice=%s, got %s", expectedSLShort, pos3.CurrentSLPrice)
	}
	b3.Mu.Unlock()

	// Price memantul naik menyentuh Profit Lock 98.60
	b3.OnRealtimeTick("LINKUSDT", 98.65, 98.66, 98.65, 98.65, 1.0, true, now.Add(2*time.Second))
	select {
	case exitReason3 := <-closedChan3:
		if exitReason3 != "PROFIT_LOCK" {
			t.Fatalf("expected exitReason PROFIT_LOCK, got %s", exitReason3)
		}
	case <-time.After(time.Second):
		t.Fatalf("timeout waiting for trade closed callback")
	}
}

func TestDryRunBroker_PartialTakeProfit_ScaleOut(t *testing.T) {
	now := time.Now().UTC()
	broker := NewDryRunBroker(decimal.NewFromFloat(1000.0), DryRunConfig{
		MaxSlots:              3,
		AccountLeverage:       5.0,
		PartialTPEnabled:      true,
		PartialTP1Ratio:       0.50,
		PartialTP1ATRMult:     1.20,
		MinBreakEvenOffsetPct: 0.0010,
		EntryOrderType:        "MARKET",
		TakerFeeRate:          0.0005,
		MakerFeeRate:          0.0002,
		SlippageRate:          0.0001,
	})
	defer broker.Close()

	closedTrades := make(chan TradeClosedRecord, 5)
	broker.OnTradeClosedFn = func(rec TradeClosedRecord) {
		closedTrades <- rec
	}

	intent := model.OrderIntent{
		ClientOrderID: "TEST-SCALE-OUT-001",
		Symbol:        "ADAUSDT",
		Side:          model.SideLong,
		Qty:           decimal.NewFromFloat(100.0),
		LimitPrice:    decimal.NewFromFloat(1.00),
		SLPrice:       decimal.NewFromFloat(0.985),  // SL 1.5%
		TP1Price:      decimal.NewFromFloat(1.012),  // TP1 +1.2%
		TPPrice:       decimal.NewFromFloat(1.0225), // TP2 +2.25%
		ATRAtEntry:    decimal.NewFromFloat(0.010),
		CreatedAt:     now,
	}

	ok, err := broker.SubmitLimitEntry(intent)
	if !ok || err != nil {
		t.Fatalf("expected entry to succeed, got ok=%v, err=%v", ok, err)
	}

	// 1. Harga naik menyentuh TP1 (1.0125 >= 1.012)
	broker.OnRealtimeTick("ADAUSDT", 1.0124, 1.0126, 1.0125, 1.0125, 50.0, false, now.Add(1*time.Minute))

	// Verifikasi trade partial take profit
	select {
	case tp1Rec := <-closedTrades:
		if tp1Rec.ExitReason != "PARTIAL_TAKE_PROFIT" {
			t.Errorf("expected exit reason PARTIAL_TAKE_PROFIT, got %s", tp1Rec.ExitReason)
		}
		if !tp1Rec.Qty.Equal(decimal.NewFromFloat(50.0)) {
			t.Errorf("expected closed qty 50.0, got %s", tp1Rec.Qty)
		}
		if tp1Rec.NetPnL.LessThanOrEqual(decimal.Zero) {
			t.Errorf("expected positive netPnL on TP1, got %s", tp1Rec.NetPnL)
		}
	case <-time.After(2 * time.Second):
		t.Fatalf("timeout waiting for TP1 partial trade closed record")
	}

	// Verifikasi state posisi in-memory: kuantitas tersisa separuh dan SL sudah di Break-Even
	broker.Mu.Lock()
	pos, exists := broker.OpenPositions["ADAUSDT"]
	if !exists {
		broker.Mu.Unlock()
		t.Fatalf("expected position to still exist with remaining runner")
	}
	if !pos.Qty.Equal(decimal.NewFromFloat(50.0)) {
		t.Errorf("expected remaining qty 50.0, got %s", pos.Qty)
	}
	if !pos.IsTP1Hit {
		t.Errorf("expected pos.IsTP1Hit to be true")
	}
	// SL harus sudah dipindahkan ke Break-Even: EntryPrice * (1 + 0.0011 fee buffer)
	expectedBESL := pos.EntryPrice.Mul(decimal.NewFromFloat(1.0011))
	if !pos.CurrentSLPrice.Equal(expectedBESL) {
		t.Errorf("expected BE SL %s, got %s", expectedBESL, pos.CurrentSLPrice)
	}
	broker.Mu.Unlock()

	// 2. Harga retrace tajam turun ke 1.0005 (menyentuh SL Break-Even 1.0010)
	broker.OnRealtimeTick("ADAUSDT", 1.0004, 1.0006, 1.0005, 1.0005, 50.0, false, now.Add(2*time.Minute))

	// Verifikasi sisa posisi ditutup dengan BREAK_EVEN
	select {
	case beRec := <-closedTrades:
		if beRec.ExitReason != "BREAK_EVEN" {
			t.Errorf("expected exit reason BREAK_EVEN for runner retrace, got %s", beRec.ExitReason)
		}
		if !beRec.Qty.Equal(decimal.NewFromFloat(50.0)) {
			t.Errorf("expected closed runner qty 50.0, got %s", beRec.Qty)
		}
	case <-time.After(2 * time.Second):
		t.Fatalf("timeout waiting for runner trade closed record")
	}

	// Posisi sekarang harus sudah sepenuhnya tertutup
	broker.Mu.Lock()
	if len(broker.OpenPositions) != 0 {
		t.Errorf("expected 0 open positions, got %d", len(broker.OpenPositions))
	}
	// Total realized equity harus lebih besar dari initial equity ($1000) karena TP1 cuan riil!
	if broker.RealizedEquityUSDT.LessThanOrEqual(decimal.NewFromFloat(1000.0)) {
		t.Errorf("expected total realized equity > 1000.0, got %s", broker.RealizedEquityUSDT)
	}
	broker.Mu.Unlock()
}

func TestDryRunBroker_PartialTP1_MinNotionalFallback(t *testing.T) {
	now := time.Now().UTC()
	broker := NewDryRunBroker(decimal.NewFromFloat(100.0), DryRunConfig{
		MaxSlots:              3,
		AccountLeverage:       5.0,
		PartialTPEnabled:      true,
		PartialTP1Ratio:       0.50,
		PartialTP1ATRMult:     1.20,
		MinBreakEvenOffsetPct: 0.0010,
		EntryOrderType:        "MARKET",
		TakerFeeRate:          0.0005,
		MakerFeeRate:          0.0002,
		SlippageRate:          0.0001,
	})
	defer broker.Close()

	closedTrades := make(chan TradeClosedRecord, 5)
	broker.OnTradeClosedFn = func(rec TradeClosedRecord) {
		closedTrades <- rec
	}

	// Posisi kecil: Qty = 4.0 @ $1.00 = 4.0 USDT notional (< 5 USDT MinNotional)
	intent := model.OrderIntent{
		ClientOrderID: "TEST-SMALL-NOTIONAL-001",
		Symbol:        "ADAUSDT",
		Side:          model.SideLong,
		Qty:           decimal.NewFromFloat(4.0),
		LimitPrice:    decimal.NewFromFloat(1.00),
		SLPrice:       decimal.NewFromFloat(0.985),
		TP1Price:      decimal.NewFromFloat(1.012),
		TPPrice:       decimal.NewFromFloat(1.0225),
		ATRAtEntry:    decimal.NewFromFloat(0.010),
		CreatedAt:     now,
	}

	ok, err := broker.SubmitLimitEntry(intent)
	if !ok || err != nil {
		t.Fatalf("expected entry to succeed, got ok=%v, err=%v", ok, err)
	}

	// Harga naik menyentuh TP1 (1.0125 >= 1.012)
	broker.OnRealtimeTick("ADAUSDT", 1.0124, 1.0126, 1.0125, 1.0125, 50.0, false, now.Add(1*time.Minute))

	// Tidak boleh ada penutupan parsial di closedTrades karena nilai < 5 USDT
	select {
	case rec := <-closedTrades:
		t.Fatalf("unexpected trade closed record: %+v", rec)
	default:
	}

	// Verifikasi: pos.IsTP1Hit harus TRUE, SL digeser ke BE, dan Qty tetap 100% (4.0)
	broker.Mu.Lock()
	pos, exists := broker.OpenPositions["ADAUSDT"]
	if !exists {
		broker.Mu.Unlock()
		t.Fatalf("expected position to exist")
	}
	if !pos.IsTP1Hit {
		t.Errorf("expected pos.IsTP1Hit to be true")
	}
	if !pos.IsBreakEvenMoved {
		t.Errorf("expected pos.IsBreakEvenMoved to be true")
	}
	if pos.ProtectionTier != 1 {
		t.Errorf("expected pos.ProtectionTier to be 1, got %d", pos.ProtectionTier)
	}
	if !pos.Qty.Equal(decimal.NewFromFloat(4.0)) {
		t.Errorf("expected 100%% qty preserved (4.0), got %s", pos.Qty)
	}
	if pos.CurrentSLPrice.LessThanOrEqual(decimal.NewFromFloat(1.00)) {
		t.Errorf("expected CurrentSLPrice to be moved above entry price (1.00), got %s", pos.CurrentSLPrice)
	}
	broker.Mu.Unlock()

	// Tick kedua: tidak boleh looping atau merusak state
	broker.OnRealtimeTick("ADAUSDT", 1.0130, 1.0132, 1.0131, 1.0131, 50.0, false, now.Add(2*time.Minute))
	select {
	case rec := <-closedTrades:
		t.Fatalf("unexpected trade closed on second tick: %+v", rec)
	default:
	}
}

func TestDryRunBrokerRunnerTrailingStop(t *testing.T) {
	cfg := DryRunConfig{
		MaxSlots:                 3,
		MaxDailyDrawdownPct:      -0.03,
		AccountLeverage:          5.0,
		PartialTPEnabled:         true,
		PartialTP1Ratio:          0.50,
		PartialTP1ATRMult:        1.20,
		TrailingEnabled:          true,
		TrailingActivateATR:      2.00,
		TrailingDistanceATR:      0.80,
		Tier2ProfitLockATR:       1.80,
		Tier2ProfitLockOffsetATR: 0.90,
		Tier1BEEnabled:           false,
		MinBreakEvenOffsetPct:    0.0010,
		EntryOrderType:           "MARKET",
		MakerFeeRate:             0.0002,
		TakerFeeRate:             0.0005,
		SlippageRate:             0.0001,
	}
	broker := NewDryRunBroker(decimal.NewFromFloat(10000.0), cfg)
	defer broker.Close()

	closedTrades := make(chan TradeClosedRecord, 10)
	broker.OnTradeClosedFn = func(rec TradeClosedRecord) {
		closedTrades <- rec
	}

	now := time.Now().UTC()

	// 1. Long Entry di 100.0, ATR = 10.0
	// TP1 = 100 + 1.20*10 = 112.0
	// Fixed TP = 100 + 2.25*10 = 122.5
	// Trailing Activate at Peak >= 100 + 2.0*10 = 120.0
	// Trailing Distance = 0.80*10 = 8.0
	intent := model.OrderIntent{
		ClientOrderID: "TEST_TRAIL_LONG",
		Symbol:        "SOLUSDT",
		Side:          model.SideLong,
		Qty:           decimal.NewFromFloat(10.0),
		LimitPrice:    decimal.NewFromFloat(100.0),
		SLPrice:       decimal.NewFromFloat(90.0),
		TPPrice:       decimal.NewFromFloat(122.5),
		TP1Price:      decimal.NewFromFloat(112.0),
		ATRAtEntry:    decimal.NewFromFloat(10.0),
		CreatedAt:     now,
	}

	ok, err := broker.SubmitLimitEntry(intent)
	if !ok || err != nil {
		t.Fatalf("failed to submit market entry: %v", err)
	}

	// 2. Harga naik menyentuh TP1 (112.0)
	broker.OnRealtimeTick("SOLUSDT", 112.0, 112.1, 112.0, 112.0, 5.0, false, now.Add(1*time.Minute))

	select {
	case tp1Rec := <-closedTrades:
		if tp1Rec.ExitReason != "PARTIAL_TAKE_PROFIT" {
			t.Errorf("expected exit reason PARTIAL_TAKE_PROFIT, got %s", tp1Rec.ExitReason)
		}
		if !tp1Rec.Qty.Equal(decimal.NewFromFloat(5.0)) {
			t.Errorf("expected closed qty 5.0, got %s", tp1Rec.Qty)
		}
	case <-time.After(2 * time.Second):
		t.Fatalf("timeout waiting for TP1 record")
	}

	// 3. Harga melesat melampaui fixed TP2 (122.5) menuju 130.0!
	// Dengan TrailingEnabled=true, runner TIDAK tertutup di 122.5, melainkan terus berjalan!
	broker.OnRealtimeTick("SOLUSDT", 130.0, 130.1, 130.0, 130.0, 5.0, false, now.Add(2*time.Minute))

	broker.Mu.Lock()
	pos, exists := broker.OpenPositions["SOLUSDT"]
	if !exists {
		broker.Mu.Unlock()
		t.Fatalf("expected runner to stay open beyond fixed TP2")
	}
	// SL harus sudah trailing: Peak = 130.0 -> SL = 130.0 - 8.0 = 122.0
	expectedSL := decimal.NewFromFloat(122.0)
	if !pos.CurrentSLPrice.Equal(expectedSL) {
		t.Errorf("expected trailing SL %s, got %s", expectedSL, pos.CurrentSLPrice)
	}
	if pos.ProtectionTier != 3 {
		t.Errorf("expected ProtectionTier 3 (TRAILING), got %d", pos.ProtectionTier)
	}
	broker.Mu.Unlock()

	// 4. Harga melesat lagi ke 140.0 (+4.0 ATR extension)
	broker.OnRealtimeTick("SOLUSDT", 140.0, 140.1, 140.0, 140.0, 5.0, false, now.Add(3*time.Minute))

	broker.Mu.Lock()
	pos = broker.OpenPositions["SOLUSDT"]
	// New SL = 140.0 - 8.0 = 132.0
	expectedSL2 := decimal.NewFromFloat(132.0)
	if !pos.CurrentSLPrice.Equal(expectedSL2) {
		t.Errorf("expected trailing SL %s, got %s", expectedSL2, pos.CurrentSLPrice)
	}
	broker.Mu.Unlock()

	// 5. Harga retrace dari peak 140.0 turun ke 131.9 (menembus SL 132.0)
	broker.OnRealtimeTick("SOLUSDT", 131.8, 132.0, 131.9, 131.9, 5.0, false, now.Add(4*time.Minute))

	select {
	case trailRec := <-closedTrades:
		if trailRec.ExitReason != "TRAILING_STOP" {
			t.Errorf("expected exit reason TRAILING_STOP, got %s", trailRec.ExitReason)
		}
		if !trailRec.Qty.Equal(decimal.NewFromFloat(5.0)) {
			t.Errorf("expected closed runner qty 5.0, got %s", trailRec.Qty)
		}
		// Exit price harus di sekitar 132.0 (minus slippage)
		if trailRec.ExitPrice.LessThan(decimal.NewFromFloat(131.0)) {
			t.Errorf("expected exit price near 132.0, got %s", trailRec.ExitPrice)
		}
	case <-time.After(2 * time.Second):
		t.Fatalf("timeout waiting for TRAILING_STOP record")
	}

	broker.Mu.Lock()
	if len(broker.OpenPositions) != 0 {
		t.Errorf("expected 0 open positions, got %d", len(broker.OpenPositions))
	}
	broker.Mu.Unlock()
}

func TestDryRunBrokerChandelierBreakEvenAndExitReason(t *testing.T) {
	cfg := DryRunConfig{
		MaxSlots:            3,
		MaxDailyDrawdownPct: -0.25,
		AccountLeverage:     5.0,
		EntryOrderType:      "MARKET",
		MakerFeeRate:        0.0002,
		TakerFeeRate:        0.0005,
		SlippageRate:        0.0,
		StrategyExitProfiles: map[string]protection.StrategyExitProfile{
			"SLV3_TREND2H_S": {
				HasOverride:         true,
				TrailingEnabled:     true,
				ChandelierTrailing:  true,
				TrailingActivateATR: 0,
				TrailingDistanceATR: 3.0,
			},
		},
	}
	b := NewDryRunBroker(decimal.NewFromFloat(1000.0), cfg)
	defer b.Close()

	closedTrades := make(chan TradeClosedRecord, 10)
	b.OnTradeClosedFn = func(rec TradeClosedRecord) {
		closedTrades <- rec
	}

	now := time.Now().UTC()
	// 1. Short entry at 100.0, ATR=2.0, SL=106.0 (loss side). Tick slightly down to 99.5 -> Chandelier SL ratchets to 105.5 (still > entry 100.0).
	ok, err := b.SubmitLimitEntry(model.OrderIntent{
		ClientOrderID: "CTA_LOSS_TRAIL",
		Symbol:        "XRPUSDT",
		StrategyID:    "SLV3_TREND2H_S",
		Side:          model.SideShort,
		Qty:           decimal.NewFromFloat(10.0),
		LimitPrice:    decimal.NewFromFloat(100.0),
		SLPrice:       decimal.NewFromFloat(106.0),
		ATRAtEntry:    decimal.NewFromFloat(2.0),
		CreatedAt:     now,
	})
	if !ok || err != nil {
		t.Fatalf("submit CTA_LOSS_TRAIL: %v", err)
	}

	b.OnRealtimeTick("XRPUSDT", 99.5, 99.6, 99.5, 99.5, 10.0, false, now.Add(time.Minute))
	b.Mu.Lock()
	pos := b.OpenPositions["XRPUSDT"]
	if pos == nil || pos.ProtectionTier != 3 || !pos.CurrentSLPrice.Equal(decimal.NewFromFloat(105.5)) {
		b.Mu.Unlock()
		t.Fatalf("expected tier=3 Chandelier SL 105.5, got %+v", pos)
	}
	if pos.IsBreakEvenMoved {
		b.Mu.Unlock()
		t.Fatalf("expected IsBreakEvenMoved=false while SL 105.5 is still on loss side of entry 100.0")
	}
	b.Mu.Unlock()

	for _, dto := range b.GetActivePositions() {
		if dto.Symbol == "XRPUSDT" {
			if dto.IsBreakEven {
				t.Fatalf("expected ActivePositionDTO.IsBreakEven=false while SL 105.5 > entry 100.0")
			}
			if dto.TrailActivatePrice != 0 || math.Abs(dto.PeakPrice-99.5) > 1e-6 {
				t.Fatalf("expected immediate Chandelier TrailActivatePrice=0 and PeakPrice=99.5, got trig=%f peak=%f", dto.TrailActivatePrice, dto.PeakPrice)
			}
		}
	}

	// Verify standard default position exposes non-zero TrailActivatePrice (entry - 2.5*ATR) and PeakPrice
	b.Cfg.TrailingEnabled = true
	b.Cfg.TrailingActivateATR = 2.5
	b.Cfg.TrailingDistanceATR = 1.0
	okVWAP, errVWAP := b.SubmitLimitEntry(model.OrderIntent{
		ClientOrderID: "VWAP_TRIG_DTO",
		Symbol:        "BLESSUSDT",
		StrategyID:    "DEFAULT_BASE",
		Side:          model.SideShort,
		Qty:           decimal.NewFromFloat(2.0),
		LimitPrice:    decimal.NewFromFloat(100.0),
		SLPrice:       decimal.NewFromFloat(104.0),
		TPPrice:       decimal.NewFromFloat(90.0),
		ATRAtEntry:    decimal.NewFromFloat(2.0),
		CreatedAt:     now.Add(10 * time.Second),
	})
	if !okVWAP || errVWAP != nil {
		t.Fatalf("submit VWAP_TRIG_DTO: %v", errVWAP)
	}
	b.OnRealtimeTick("BLESSUSDT", 99.0, 99.1, 99.0, 99.0, 2.0, false, now.Add(20*time.Second))
	for _, dto := range b.GetActivePositions() {
		if dto.Symbol == "BLESSUSDT" {
			if math.Abs(dto.TrailActivatePrice-95.0) > 1e-6 || math.Abs(dto.PeakPrice-99.0) > 1e-6 {
				t.Fatalf("expected BLESSUSDT TrailActivatePrice=95.0 and PeakPrice=99.0, got trig=%f peak=%f", dto.TrailActivatePrice, dto.PeakPrice)
			}
		}
	}

	// Hit loss-side Chandelier SL 105.5 -> must record STOP_LOSS, not TRAILING_STOP
	b.OnRealtimeTick("XRPUSDT", 105.6, 105.7, 105.6, 105.6, 10.0, false, now.Add(2*time.Minute))
	select {
	case rec := <-closedTrades:
		if rec.ExitReason != "STOP_LOSS" {
			t.Fatalf("expected STOP_LOSS when losing Chandelier SL hit, got %s", rec.ExitReason)
		}
	case <-time.After(2 * time.Second):
		t.Fatalf("timeout waiting for loss-side CTA close")
	}

	// 2. Profit-side Chandelier SL: Short entry 100.0, tick down to 92.0 -> SL ratchets to 98.0 (<= 100.0)
	ok, err = b.SubmitLimitEntry(model.OrderIntent{
		ClientOrderID: "CTA_WIN_TRAIL",
		Symbol:        "SOLUSDT",
		StrategyID:    "SLV3_TREND2H_S",
		Side:          model.SideShort,
		Qty:           decimal.NewFromFloat(5.0),
		LimitPrice:    decimal.NewFromFloat(100.0),
		SLPrice:       decimal.NewFromFloat(106.0),
		ATRAtEntry:    decimal.NewFromFloat(2.0),
		CreatedAt:     now.Add(3 * time.Minute),
	})
	if !ok || err != nil {
		t.Fatalf("submit CTA_WIN_TRAIL: %v", err)
	}
	b.OnRealtimeTick("SOLUSDT", 92.0, 92.1, 92.0, 92.0, 5.0, false, now.Add(4*time.Minute))
	b.Mu.Lock()
	posWin := b.OpenPositions["SOLUSDT"]
	if posWin == nil || !posWin.IsBreakEvenMoved || !posWin.CurrentSLPrice.Equal(decimal.NewFromFloat(98.0)) {
		b.Mu.Unlock()
		t.Fatalf("expected IsBreakEvenMoved=true and SL=98.0 once in profit, got %+v", posWin)
	}
	b.Mu.Unlock()

	b.OnRealtimeTick("SOLUSDT", 98.1, 98.2, 98.1, 98.1, 5.0, false, now.Add(5*time.Minute))
	select {
	case rec := <-closedTrades:
		if rec.ExitReason != "TRAILING_STOP" {
			t.Fatalf("expected TRAILING_STOP when profitable Chandelier SL hit, got %s", rec.ExitReason)
		}
	case <-time.After(2 * time.Second):
		t.Fatalf("timeout waiting for profit-side CTA close")
	}
}

func TestDryRunBrokerRunnerTrailingStop_Short(t *testing.T) {
	cfg := DryRunConfig{
		MaxSlots:                 3,
		MaxDailyDrawdownPct:      -0.03,
		AccountLeverage:          5.0,
		PartialTPEnabled:         true,
		PartialTP1Ratio:          0.50,
		PartialTP1ATRMult:        1.20,
		TrailingEnabled:          true,
		TrailingActivateATR:      2.00,
		TrailingDistanceATR:      0.80,
		Tier2ProfitLockATR:       1.80,
		Tier2ProfitLockOffsetATR: 0.90,
		Tier1BEEnabled:           false,
		MinBreakEvenOffsetPct:    0.0010,
		EntryOrderType:           "MARKET",
		MakerFeeRate:             0.0002,
		TakerFeeRate:             0.0005,
		SlippageRate:             0.0001,
	}
	broker := NewDryRunBroker(decimal.NewFromFloat(10000.0), cfg)
	defer broker.Close()

	closedTrades := make(chan TradeClosedRecord, 10)
	broker.OnTradeClosedFn = func(rec TradeClosedRecord) {
		closedTrades <- rec
	}

	now := time.Now().UTC()

	// Short Entry di 100.0, ATR = 10.0
	// TP1 = 100 - 1.20*10 = 88.0
	// Fixed TP = 100 - 2.25*10 = 77.5
	// Trailing Activate at Peak <= 100 - 2.0*10 = 80.0
	// Trailing Distance = 0.80*10 = 8.0
	intent := model.OrderIntent{
		ClientOrderID: "TEST_TRAIL_SHORT",
		Symbol:        "BNBUSDT",
		Side:          model.SideShort,
		Qty:           decimal.NewFromFloat(10.0),
		LimitPrice:    decimal.NewFromFloat(100.0),
		SLPrice:       decimal.NewFromFloat(110.0),
		TPPrice:       decimal.NewFromFloat(77.5),
		TP1Price:      decimal.NewFromFloat(88.0),
		ATRAtEntry:    decimal.NewFromFloat(10.0),
		CreatedAt:     now,
	}

	ok, err := broker.SubmitLimitEntry(intent)
	if !ok || err != nil {
		t.Fatalf("failed to submit short market entry: %v", err)
	}

	// 1. Harga turun menyentuh TP1 (88.0)
	broker.OnRealtimeTick("BNBUSDT", 87.9, 88.0, 88.0, 88.0, 5.0, false, now.Add(1*time.Minute))

	select {
	case tp1Rec := <-closedTrades:
		if tp1Rec.ExitReason != "PARTIAL_TAKE_PROFIT" {
			t.Errorf("expected exit reason PARTIAL_TAKE_PROFIT, got %s", tp1Rec.ExitReason)
		}
		if !tp1Rec.Qty.Equal(decimal.NewFromFloat(5.0)) {
			t.Errorf("expected closed qty 5.0, got %s", tp1Rec.Qty)
		}
	case <-time.After(2 * time.Second):
		t.Fatalf("timeout waiting for TP1 record")
	}

	// 2. Harga dump melampaui fixed TP2 (77.5) menuju 70.0!
	broker.OnRealtimeTick("BNBUSDT", 69.9, 70.1, 70.0, 70.0, 5.0, false, now.Add(2*time.Minute))

	broker.Mu.Lock()
	pos, exists := broker.OpenPositions["BNBUSDT"]
	if !exists {
		broker.Mu.Unlock()
		t.Fatalf("expected short runner to stay open beyond fixed TP2")
	}
	// SL harus sudah trailing: Peak = 70.0 -> SL = 70.0 + 8.0 = 78.0
	expectedSL := decimal.NewFromFloat(78.0)
	if !pos.CurrentSLPrice.Equal(expectedSL) {
		t.Errorf("expected trailing SL %s, got %s", expectedSL, pos.CurrentSLPrice)
	}
	if pos.ProtectionTier != 3 {
		t.Errorf("expected ProtectionTier 3 (TRAILING), got %d", pos.ProtectionTier)
	}
	broker.Mu.Unlock()

	// 3. Harga dump lagi ke 60.0 (-4.0 ATR extension) -> New SL = 60.0 + 8.0 = 68.0
	broker.OnRealtimeTick("BNBUSDT", 59.9, 60.1, 60.0, 60.0, 5.0, false, now.Add(3*time.Minute))

	broker.Mu.Lock()
	pos = broker.OpenPositions["BNBUSDT"]
	expectedSL2 := decimal.NewFromFloat(68.0)
	if !pos.CurrentSLPrice.Equal(expectedSL2) {
		t.Errorf("expected trailing SL %s, got %s", expectedSL2, pos.CurrentSLPrice)
	}
	broker.Mu.Unlock()

	// 4. Harga pullback bounce dari 60.0 naik ke 68.1 (menembus SL 68.0)
	broker.OnRealtimeTick("BNBUSDT", 68.0, 68.2, 68.1, 68.1, 5.0, false, now.Add(4*time.Minute))

	select {
	case trailRec := <-closedTrades:
		if trailRec.ExitReason != "TRAILING_STOP" {
			t.Errorf("expected exit reason TRAILING_STOP, got %s", trailRec.ExitReason)
		}
		if !trailRec.Qty.Equal(decimal.NewFromFloat(5.0)) {
			t.Errorf("expected closed runner qty 5.0, got %s", trailRec.Qty)
		}
		if trailRec.ExitPrice.GreaterThan(decimal.NewFromFloat(69.0)) {
			t.Errorf("expected exit price near 68.0, got %s", trailRec.ExitPrice)
		}
	case <-time.After(2 * time.Second):
		t.Fatalf("timeout waiting for TRAILING_STOP record")
	}

	broker.Mu.Lock()
	if len(broker.OpenPositions) != 0 {
		t.Errorf("expected 0 open positions, got %d", len(broker.OpenPositions))
	}
	broker.Mu.Unlock()
}

func TestLiveBrokerPartialTP1AndBE(t *testing.T) {
	cfg := LiveBrokerConfig{
		MaxSlots:              3,
		MaxDailyDrawdownPct:   -0.05,
		MaxAccountStaleness:   60 * time.Second,
		PartialTPEnabled:      true,
		PartialTP1Ratio:       0.50,
		Tier1BEEnabled:        true,
		MinBreakEvenOffsetPct: 0.0010,
	}
	b := NewBinanceLiveBroker(cfg)
	now := time.Now().UTC()

	b.HandleAccountUpdate(
		decimal.NewFromFloat(10000.0),
		decimal.Zero,
		decimal.NewFromFloat(10000.0),
		nil,
		now,
	)

	filter := model.ExchangeFilter{
		TickSize: decimal.NewFromFloat(0.01),
		StepSize: decimal.NewFromFloat(0.1),
	}
	b.GetExchangeFilterFn = func(symbol string) (model.ExchangeFilter, bool) {
		return filter, true
	}

	var marketCloseQty decimal.Decimal
	var marketCloseSide model.Side
	var marketCloseCount int32
	b.MarketCloseFn = func(ctx context.Context, symbol string, side model.Side, qty decimal.Decimal, clientOrderID string) (int64, decimal.Decimal, decimal.Decimal, error) {
		atomic.AddInt32(&marketCloseCount, 1)
		marketCloseSide = side
		marketCloseQty = qty
		return 777001, decimal.Zero, qty, nil
	}

	var slMu sync.Mutex
	var slTriggerPrice decimal.Decimal
	var slOrderQty decimal.Decimal
	var slAlgoCount int32
	b.PlaceAlgoOrderFn = func(ctx context.Context, symbol string, side model.Side, orderType string, qty, triggerPrice decimal.Decimal, clientAlgoID string) (int64, error) {
		if orderType == "STOP_MARKET" {
			slMu.Lock()
			atomic.AddInt32(&slAlgoCount, 1)
			slTriggerPrice = triggerPrice
			slOrderQty = qty
			slMu.Unlock()
			return 888001, nil
		}
		return 0, nil
	}

	closedTrades := make(chan TradeClosedRecord, 5)
	b.OnTradeClosedFn = func(rec TradeClosedRecord) {
		closedTrades <- rec
	}

	intent := model.OrderIntent{
		ClientOrderID: "TEST_LIVE_TP1_LONG",
		Symbol:        "BTCUSDT",
		Side:          model.SideLong,
		Qty:           decimal.NewFromFloat(2.0),
		LimitPrice:    decimal.NewFromFloat(100.0),
		SLPrice:       decimal.NewFromFloat(95.0),
		TPPrice:       decimal.NewFromFloat(110.0),
		TP1Price:      decimal.NewFromFloat(103.0),
		ATRAtEntry:    decimal.NewFromFloat(2.0),
		CreatedAt:     now,
	}

	ok, err := b.ReserveEntryIntent(intent)
	if !ok || err != nil {
		t.Fatalf("failed to reserve intent: %v", err)
	}

	// Simulasi fill entry
	b.HandleUserDataOrderUpdate("TEST_LIVE_TP1_LONG", 111001, "BTCUSDT", model.StatusFilled, decimal.NewFromFloat(2.0), decimal.NewFromFloat(100.0), decimal.Zero)

	// Wait for initial entry SL placement to complete and be acked
	for i := 0; i < 50; i++ {
		if atomic.LoadInt32(&slAlgoCount) >= 1 {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if atomic.LoadInt32(&slAlgoCount) != 1 {
		t.Fatalf("expected initial SL placement count 1, got %d", atomic.LoadInt32(&slAlgoCount))
	}

	// Price ticks below TP1 -> TP1 should NOT trigger
	b.OnRealtimeTick("BTCUSDT", 101.0, 101.1, 101.0, 101.0, 1.0, true, now)
	if atomic.LoadInt32(&marketCloseCount) != 0 {
		t.Fatalf("expected no market close at price 101")
	}

	// Price ticks at or above TP1 (103.0) -> TP1 should trigger!
	b.OnRealtimeTick("BTCUSDT", 103.0, 103.1, 103.0, 103.0, 1.0, true, now)

	// Wait for async market close goroutine
	for i := 0; i < 50; i++ {
		if atomic.LoadInt32(&marketCloseCount) > 0 && atomic.LoadInt32(&slAlgoCount) >= 2 {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}

	if atomic.LoadInt32(&marketCloseCount) != 1 {
		t.Fatalf("expected 1 market close call, got %d", atomic.LoadInt32(&marketCloseCount))
	}
	if !marketCloseQty.Equal(decimal.NewFromFloat(1.0)) {
		t.Errorf("expected 1.0 close qty (50%% of 2.0), got %s", marketCloseQty)
	}
	if marketCloseSide != model.SideShort {
		t.Errorf("expected close side SHORT for long position, got %s", marketCloseSide)
	}

	select {
	case rec := <-closedTrades:
		if rec.ExitReason != "PARTIAL_TAKE_PROFIT" {
			t.Errorf("expected exit reason PARTIAL_TAKE_PROFIT, got %s", rec.ExitReason)
		}
		if !rec.Qty.Equal(decimal.NewFromFloat(1.0)) {
			t.Errorf("expected 1.0 qty, got %s", rec.Qty)
		}
		if !rec.SLPrice.Equal(decimal.NewFromFloat(95.0)) {
			t.Errorf("expected initial SL price 95.0, got %s", rec.SLPrice)
		}
	case <-time.After(1 * time.Second):
		t.Fatalf("timeout waiting for partial TP1 trade record")
	}

	// Wait for the asynchronous BE SL order placement to complete
	deadline := time.Now().Add(1 * time.Second)
	for time.Now().Before(deadline) {
		if atomic.LoadInt32(&slAlgoCount) >= 2 {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if atomic.LoadInt32(&slAlgoCount) < 2 {
		t.Fatalf("timeout waiting for BE SL algo order placement, count=%d", atomic.LoadInt32(&slAlgoCount))
	}

	// Verify that remaining qty is 1.0, tier is 1 (BE), and BE SL was placed
	b.Mu.Lock()
	if !b.ActivePositions["BTCUSDT"].Equal(decimal.NewFromFloat(1.0)) {
		t.Errorf("expected remaining active position 1.0, got %s", b.ActivePositions["BTCUSDT"])
	}
	if b.ProtectionTiers["BTCUSDT"] != 1 {
		t.Errorf("expected protection tier 1, got %d", b.ProtectionTiers["BTCUSDT"])
	}
	b.Mu.Unlock()

	slMu.Lock()
	finalSLQty := slOrderQty
	finalSLPrice := slTriggerPrice
	slMu.Unlock()

	if !finalSLQty.Equal(decimal.NewFromFloat(1.0)) {
		t.Errorf("expected BE SL order for remaining 1.0 qty, got %s", finalSLQty)
	}
	if finalSLPrice.LessThan(decimal.NewFromFloat(100.0)) {
		t.Errorf("expected BE SL >= entry price (100.0), got %s", finalSLPrice)
	}
}

func TestLiveBrokerTickSizeQuantization(t *testing.T) {
	cfg := LiveBrokerConfig{
		MaxSlots:            3,
		MaxDailyDrawdownPct: -0.05,
		MaxAccountStaleness: 60 * time.Second,
		TrailingEnabled:     true,
		TrailingActivateATR: 1.0,
		TrailingDistanceATR: 0.5,
	}
	b := NewBinanceLiveBroker(cfg)
	now := time.Now().UTC()

	b.HandleAccountUpdate(decimal.NewFromFloat(10000.0), decimal.Zero, decimal.NewFromFloat(10000.0), nil, now)

	// Tick size 0.005 -> any price must be multiple of 0.005!
	b.GetExchangeFilterFn = func(symbol string) (model.ExchangeFilter, bool) {
		return model.ExchangeFilter{
			TickSize: decimal.NewFromFloat(0.005),
			StepSize: decimal.NewFromFloat(1.0),
		}, true
	}

	var slMu sync.Mutex
	var lastSLPrice decimal.Decimal
	b.PlaceAlgoOrderFn = func(ctx context.Context, symbol string, side model.Side, orderType string, qty, triggerPrice decimal.Decimal, clientAlgoID string) (int64, error) {
		slMu.Lock()
		lastSLPrice = triggerPrice
		slMu.Unlock()
		return 999123, nil
	}

	intent := model.OrderIntent{
		ClientOrderID: "TEST_TICK_QUANT",
		Symbol:        "DOGEUSDT",
		Side:          model.SideLong,
		Qty:           decimal.NewFromFloat(100.0),
		LimitPrice:    decimal.NewFromFloat(0.123456),
		SLPrice:       decimal.NewFromFloat(0.111111),
		TPPrice:       decimal.NewFromFloat(0.150000),
		ATRAtEntry:    decimal.NewFromFloat(0.012345),
		CreatedAt:     now,
	}

	_, _ = b.ReserveEntryIntent(intent)
	b.HandleUserDataOrderUpdate("TEST_TICK_QUANT", 112233, "DOGEUSDT", model.StatusFilled, decimal.NewFromFloat(100.0), decimal.NewFromFloat(0.123456), decimal.Zero)

	time.Sleep(50 * time.Millisecond)

	// Initial SL should be quantized to 0.005 step
	slMu.Lock()
	initialSL := lastSLPrice
	slMu.Unlock()

	rem := initialSL.Mod(decimal.NewFromFloat(0.005))
	if !rem.IsZero() {
		t.Errorf("initial SL %s is not multiple of tickSize 0.005 (rem: %s)", initialSL, rem)
	}

	// Trigger trailing stop with an arbitrary mark price
	b.OnRealtimeTick("DOGEUSDT", 0.150000, 0.150005, 0.150000, 0.150000, 10.0, true, now)
	time.Sleep(50 * time.Millisecond)

	b.Mu.Lock()
	prot := b.Protections["DOGEUSDT"]
	trailSL := prot.SLPrice
	b.Mu.Unlock()

	remTrail := trailSL.Mod(decimal.NewFromFloat(0.005))
	if !remTrail.IsZero() {
		t.Errorf("trailing SL %s is not multiple of tickSize 0.005 (rem: %s)", trailSL, remTrail)
	}
}

func TestLiveBrokerTrailingThrottling(t *testing.T) {
	cfg := LiveBrokerConfig{
		MaxSlots:            3,
		MaxDailyDrawdownPct: -0.05,
		MaxAccountStaleness: 60 * time.Second,
		TrailingEnabled:     true,
		TrailingActivateATR: 1.0,
		TrailingDistanceATR: 0.5,
	}
	b := NewBinanceLiveBroker(cfg)
	now := time.Now().UTC()

	b.HandleAccountUpdate(decimal.NewFromFloat(10000.0), decimal.Zero, decimal.NewFromFloat(10000.0), nil, now)
	b.GetExchangeFilterFn = func(symbol string) (model.ExchangeFilter, bool) {
		return model.ExchangeFilter{
			TickSize: decimal.NewFromFloat(0.1),
			StepSize: decimal.NewFromFloat(1.0),
		}, true
	}

	var algoCallCount int32
	b.PlaceAlgoOrderFn = func(ctx context.Context, symbol string, side model.Side, orderType string, qty, triggerPrice decimal.Decimal, clientAlgoID string) (int64, error) {
		atomic.AddInt32(&algoCallCount, 1)
		return int64(1000 + atomic.LoadInt32(&algoCallCount)), nil
	}

	intent := model.OrderIntent{
		ClientOrderID: "TEST_THROTTLE",
		Symbol:        "SOLUSDT",
		Side:          model.SideLong,
		Qty:           decimal.NewFromFloat(10.0),
		LimitPrice:    decimal.NewFromFloat(100.0),
		SLPrice:       decimal.NewFromFloat(95.0),
		TPPrice:       decimal.NewFromFloat(120.0),
		ATRAtEntry:    decimal.NewFromFloat(5.0),
		CreatedAt:     now,
	}
	_, _ = b.ReserveEntryIntent(intent)
	b.HandleUserDataOrderUpdate("TEST_THROTTLE", 445566, "SOLUSDT", model.StatusFilled, decimal.NewFromFloat(10.0), decimal.NewFromFloat(100.0), decimal.Zero)
	time.Sleep(50 * time.Millisecond)

	initialCalls := atomic.LoadInt32(&algoCallCount) // Initial SL call

	// Send rapid ticks that activate trailing stop
	b.OnRealtimeTick("SOLUSDT", 110.0, 110.1, 110.0, 110.0, 1.0, true, now)
	time.Sleep(50 * time.Millisecond)
	afterFirstTrail := atomic.LoadInt32(&algoCallCount)
	if afterFirstTrail <= initialCalls {
		t.Fatalf("expected trailing SL to be placed, calls: %d", afterFirstTrail)
	}

	// Send another tick immediately (within 3 seconds) with tiny movement
	b.OnRealtimeTick("SOLUSDT", 110.2, 110.3, 110.2, 110.2, 1.0, true, now.Add(100*time.Millisecond))
	time.Sleep(50 * time.Millisecond)

	// Call count should NOT have increased because of 3-second throttle!
	if atomic.LoadInt32(&algoCallCount) != afterFirstTrail {
		t.Errorf("expected throttled update within 3s, but got new call! count=%d", atomic.LoadInt32(&algoCallCount))
	}
}

func TestLiveBrokerInitialSLPricePreservation(t *testing.T) {
	cfg := LiveBrokerConfig{
		MaxSlots:            3,
		MaxDailyDrawdownPct: -0.05,
		MaxAccountStaleness: 60 * time.Second,
		TrailingEnabled:     true,
		TrailingActivateATR: 1.0,
		TrailingDistanceATR: 0.5,
	}
	b := NewBinanceLiveBroker(cfg)
	now := time.Now().UTC()

	b.HandleAccountUpdate(decimal.NewFromFloat(10000.0), decimal.Zero, decimal.NewFromFloat(10000.0), nil, now)

	var slAlgoID int64 = 555001
	b.PlaceAlgoOrderFn = func(ctx context.Context, symbol string, side model.Side, orderType string, qty, triggerPrice decimal.Decimal, clientAlgoID string) (int64, error) {
		return slAlgoID, nil
	}

	closedTrades := make(chan TradeClosedRecord, 5)
	b.OnTradeClosedFn = func(rec TradeClosedRecord) {
		closedTrades <- rec
	}

	intent := model.OrderIntent{
		ClientOrderID: "TEST_INITIAL_SL_PRESERVE",
		Symbol:        "ETHUSDT",
		Side:          model.SideLong,
		Qty:           decimal.NewFromFloat(1.0),
		LimitPrice:    decimal.NewFromFloat(2000.0),
		SLPrice:       decimal.NewFromFloat(1950.0),
		TPPrice:       decimal.NewFromFloat(2200.0),
		ATRAtEntry:    decimal.NewFromFloat(40.0),
		CreatedAt:     now,
	}
	_, _ = b.ReserveEntryIntent(intent)
	b.HandleUserDataOrderUpdate("TEST_INITIAL_SL_PRESERVE", 778899, "ETHUSDT", model.StatusFilled, decimal.NewFromFloat(1.0), decimal.NewFromFloat(2000.0), decimal.Zero)
	time.Sleep(50 * time.Millisecond)

	// Move trailing SL up to ~2060
	b.OnRealtimeTick("ETHUSDT", 2080.0, 2080.5, 2080.0, 2080.0, 1.0, true, now)
	time.Sleep(50 * time.Millisecond)

	// Now Stop Loss fills at the trailing price
	b.HandleUserDataOrderUpdate("live_sl_ETHUSDT", slAlgoID, "ETHUSDT", model.StatusFilled, decimal.NewFromFloat(1.0), decimal.NewFromFloat(2060.0), decimal.NewFromFloat(60.0))

	select {
	case rec := <-closedTrades:
		// SLPrice MUST be the initial SL (1950.0), not the trailing price (2060.0)!
		if !rec.SLPrice.Equal(decimal.NewFromFloat(1950.0)) {
			t.Errorf("expected preserved initial SL 1950.0, got %s", rec.SLPrice)
		}
		if rec.ExitReason != "TRAILING_STOP" {
			t.Errorf("expected exit reason TRAILING_STOP, got %s", rec.ExitReason)
		}
	case <-time.After(1 * time.Second):
		t.Fatalf("timeout waiting for closed trade record")
	}
}

func TestLiveBrokerHandleUserDataOrderUpdate_ALGO_TP1(t *testing.T) {
	cfg := LiveBrokerConfig{
		MaxSlots:            3,
		MaxDailyDrawdownPct: -0.05,
		MaxAccountStaleness: 60 * time.Second,
	}
	b := NewBinanceLiveBroker(cfg)
	now := time.Now().UTC()
	b.HandleAccountUpdate(decimal.NewFromFloat(10000.0), decimal.Zero, decimal.NewFromFloat(10000.0), nil, now)

	// Set active position
	b.ActivePositions["BTCUSDT"] = decimal.NewFromFloat(2.0)
	b.PositionSides["BTCUSDT"] = model.SideLong
	b.PositionEntryPrices["BTCUSDT"] = decimal.NewFromFloat(50000.0)
	b.Protections["BTCUSDT"] = &model.LivePositionProtection{
		Symbol:       "BTCUSDT",
		Side:         model.SideLong,
		ProtectedQty: decimal.NewFromFloat(2.0),
		SLPrice:      decimal.NewFromFloat(49000.0),
		TPPrice:      decimal.NewFromFloat(52000.0),
	}

	// Simulasi event WebSocket fill untuk partial TP1 ("ALGO_TP1_...")
	b.HandleUserDataOrderUpdate("ALGO_TP1_BTCUSDT_179319999", 887766, "BTCUSDT", model.StatusFilled, decimal.NewFromFloat(1.0), decimal.NewFromFloat(51000.0), decimal.NewFromFloat(10.0))

	// MISS #1 FIX: Posisi aktif dan proteksi TIDAK BOLEH dihapus!
	b.Mu.Lock()
	defer b.Mu.Unlock()
	qty, exists := b.ActivePositions["BTCUSDT"]
	if !exists {
		t.Fatalf("expected BTCUSDT active position to be preserved, but it was deleted!")
	}
	if !qty.Equal(decimal.NewFromFloat(1.0)) {
		t.Errorf("expected remaining runner qty 1.0 after TP1 fill, got %s", qty)
	}
	if _, hasProt := b.Protections["BTCUSDT"]; !hasProt {
		t.Fatalf("expected protections to be preserved for runner")
	}
}

func TestLiveBrokerDynamicSL_RetryOnFailure(t *testing.T) {
	cfg := LiveBrokerConfig{
		MaxSlots:            3,
		MaxDailyDrawdownPct: -0.05,
		MaxAccountStaleness: 60 * time.Second,
		TrailingEnabled:     true,
		TrailingActivateATR: 1.0,
		TrailingDistanceATR: 0.5,
	}
	b := NewBinanceLiveBroker(cfg)
	now := time.Now().UTC()
	b.HandleAccountUpdate(decimal.NewFromFloat(10000.0), decimal.Zero, decimal.NewFromFloat(10000.0), nil, now)

	var shouldFail atomic.Bool
	var callCount atomic.Int32

	b.PlaceAlgoOrderFn = func(ctx context.Context, symbol string, side model.Side, orderType string, qty, triggerPrice decimal.Decimal, clientAlgoID string) (int64, error) {
		callCount.Add(1)
		if shouldFail.Load() {
			return 0, fmt.Errorf("transient network error")
		}
		return 999123, nil
	}

	intent := model.OrderIntent{
		ClientOrderID: "TEST_RETRY_FAIL",
		Symbol:        "SOLUSDT",
		Side:          model.SideLong,
		Qty:           decimal.NewFromFloat(1.0),
		LimitPrice:    decimal.NewFromFloat(100.0),
		SLPrice:       decimal.NewFromFloat(95.0),
		TPPrice:       decimal.NewFromFloat(115.0),
		ATRAtEntry:    decimal.NewFromFloat(5.0),
		CreatedAt:     now,
	}
	_, _ = b.ReserveEntryIntent(intent)
	b.HandleUserDataOrderUpdate("TEST_RETRY_FAIL", 123456, "SOLUSDT", model.StatusFilled, decimal.NewFromFloat(1.0), decimal.NewFromFloat(100.0), decimal.Zero)
	time.Sleep(50 * time.Millisecond)

	// Sekarang aktifkan kegagalan API khusus saat update dynamic SL pertama
	shouldFail.Store(true)

	// Tick 1: trigger trailing, tapi API Binance gagal
	b.OnRealtimeTick("SOLUSDT", 108.0, 108.5, 108.0, 108.0, 1.0, true, now)
	time.Sleep(50 * time.Millisecond)

	b.Mu.Lock()
	prot := b.Protections["SOLUSDT"]
	// MISS #2.2 FIX: Karena API gagal, SLPrice tidak boleh bermutasi optimistik ke trailing price!
	if !prot.SLPrice.Equal(decimal.NewFromFloat(95.0)) {
		t.Errorf("expected SLPrice to remain 95.0 after failure, got %s", prot.SLPrice)
	}
	if b.ProtectionTiers["SOLUSDT"] != 0 {
		t.Errorf("expected ProtectionTier to remain 0 after failure, got %d", b.ProtectionTiers["SOLUSDT"])
	}
	b.Mu.Unlock()

	// Sekarang perbaiki API Binance (sukses)
	shouldFail.Store(false)

	// Tick 2 (setelah jeda throttle): harus bisa me-retry karena SLPrice lama belum terupdate
	later := now.Add(4 * time.Second)
	b.OnRealtimeTick("SOLUSDT", 109.0, 109.5, 109.0, 109.0, 1.0, true, later)
	time.Sleep(50 * time.Millisecond)

	b.Mu.Lock()
	if b.ProtectionTiers["SOLUSDT"] != 3 {
		t.Errorf("expected ProtectionTier to become 3 after retry success, got %d", b.ProtectionTiers["SOLUSDT"])
	}
	if !b.Protections["SOLUSDT"].SLPrice.GreaterThan(decimal.NewFromFloat(100.0)) {
		t.Errorf("expected SLPrice to be updated > 100.0 after successful retry, got %s", b.Protections["SOLUSDT"].SLPrice)
	}
	b.Mu.Unlock()
}

func TestLiveBrokerRestorePositionWithATR(t *testing.T) {
	cfg := LiveBrokerConfig{
		MaxSlots:            3,
		MaxDailyDrawdownPct: -0.05,
		MaxAccountStaleness: 60 * time.Second,
	}
	b := NewBinanceLiveBroker(cfg)
	now := time.Now().UTC()

	pos := &LiveOpenPosition{
		Symbol:         "AVAXUSDT",
		Side:           model.SideShort,
		Qty:            decimal.NewFromFloat(5.0),
		InitialQty:     decimal.NewFromFloat(10.0),
		EntryPrice:     decimal.NewFromFloat(30.0),
		SLOrderID:      112233,
		SLPrice:        decimal.NewFromFloat(31.0),
		InitialSLPrice: decimal.NewFromFloat(32.0),
		TP1Price:       decimal.NewFromFloat(28.5),
		IsTP1Hit:       true,
		ATRAtEntry:     decimal.NewFromFloat(1.5),
		ProtectionTier: 1,
		OpenTime:       now,
	}
	b.RestoreOpenPosition(pos)

	b.Mu.Lock()
	defer b.Mu.Unlock()

	// MISS #3 FIX: Pastikan semua field pulih ke memory
	if !b.ATRAtEntry["AVAXUSDT"].Equal(decimal.NewFromFloat(1.5)) {
		t.Errorf("expected ATRAtEntry 1.5, got %s", b.ATRAtEntry["AVAXUSDT"])
	}
	if !b.InitialQtys["AVAXUSDT"].Equal(decimal.NewFromFloat(10.0)) {
		t.Errorf("expected InitialQtys 10.0, got %s", b.InitialQtys["AVAXUSDT"])
	}
	if !b.InitialSLPrices["AVAXUSDT"].Equal(decimal.NewFromFloat(32.0)) {
		t.Errorf("expected InitialSLPrices 32.0, got %s", b.InitialSLPrices["AVAXUSDT"])
	}
	if !b.TP1Prices["AVAXUSDT"].Equal(decimal.NewFromFloat(28.5)) {
		t.Errorf("expected TP1Prices 28.5, got %s", b.TP1Prices["AVAXUSDT"])
	}
	if !b.IsTP1Hits["AVAXUSDT"] {
		t.Errorf("expected IsTP1Hit true")
	}
}

func TestDryRunBroker_PartialTP1_CushionedBE(t *testing.T) {
	now := time.Now().UTC()
	broker := NewDryRunBroker(decimal.NewFromFloat(100.0), DryRunConfig{
		MaxSlots:              3,
		AccountLeverage:       5.0,
		PartialTPEnabled:      true,
		PartialTP1Ratio:       0.50,
		PartialTP1ATRMult:     1.00,
		RunnerBECushionATR:    0.35,
		MinBreakEvenOffsetPct: 0.0010,
		EntryOrderType:        "MARKET",
		TakerFeeRate:          0.0005,
		MakerFeeRate:          0.0002,
		SlippageRate:          0.0001,
	})
	defer broker.Close()

	intent := model.OrderIntent{
		ClientOrderID: "TEST-CUSHION-LONG",
		Symbol:        "SOLUSDT",
		Side:          model.SideLong,
		Qty:           decimal.NewFromFloat(10.0),
		LimitPrice:    decimal.NewFromFloat(100.0),
		SLPrice:       decimal.NewFromFloat(96.5),  // Initial SL 3.5 ATR
		TP1Price:      decimal.NewFromFloat(102.0), // TP1 +2.0 (1.0x ATR)
		TPPrice:       decimal.NewFromFloat(105.0),
		ATRAtEntry:    decimal.NewFromFloat(2.0),
		CreatedAt:     now,
	}

	ok, err := broker.SubmitLimitEntry(intent)
	if !ok || err != nil {
		t.Fatalf("expected entry to succeed, got ok=%v, err=%v", ok, err)
	}

	// Trigger TP1 at 102.0
	broker.OnRealtimeTick("SOLUSDT", 102.0, 102.1, 102.05, 102.05, 5.0, false, now.Add(1*time.Minute))

	broker.Mu.Lock()
	defer broker.Mu.Unlock()
	pos, exists := broker.OpenPositions["SOLUSDT"]
	if !exists {
		t.Fatalf("expected position to still exist")
	}
	if !pos.IsTP1Hit {
		t.Errorf("expected IsTP1Hit true")
	}
	// Expected Cushioned SL = EntryPrice - Cushion (2.0 * 0.35 = 0.70)
	expectedSL := pos.EntryPrice.Sub(decimal.NewFromFloat(0.70))
	if !pos.CurrentSLPrice.Equal(expectedSL) {
		t.Errorf("expected Cushioned SL %s, got %s", expectedSL, pos.CurrentSLPrice)
	}
}

func TestLiveBrokerPartialTP1AndCushionedBE(t *testing.T) {
	cfg := LiveBrokerConfig{
		MaxSlots:              3,
		MaxDailyDrawdownPct:   -0.05,
		MaxAccountStaleness:   60 * time.Second,
		PartialTPEnabled:      true,
		PartialTP1Ratio:       0.50,
		RunnerBECushionATR:    0.35,
		MinBreakEvenOffsetPct: 0.0010,
	}
	b := NewBinanceLiveBroker(cfg)
	now := time.Now().UTC()

	b.HandleAccountUpdate(
		decimal.NewFromFloat(10000.0),
		decimal.Zero,
		decimal.NewFromFloat(10000.0),
		nil,
		now,
	)

	filter := model.ExchangeFilter{
		TickSize: decimal.NewFromFloat(0.01),
		StepSize: decimal.NewFromFloat(0.1),
	}
	b.GetExchangeFilterFn = func(symbol string) (model.ExchangeFilter, bool) {
		return filter, true
	}

	b.MarketCloseFn = func(ctx context.Context, symbol string, side model.Side, qty decimal.Decimal, clientOrderID string) (int64, decimal.Decimal, decimal.Decimal, error) {
		return 777002, decimal.Zero, qty, nil
	}

	var slMu sync.Mutex
	var placedAlgoSL decimal.Decimal
	var slOrderCount int32
	b.PlaceAlgoOrderFn = func(ctx context.Context, symbol string, side model.Side, orderType string, qty, triggerPrice decimal.Decimal, clientAlgoID string) (int64, error) {
		if orderType == "STOP_MARKET" {
			slMu.Lock()
			placedAlgoSL = triggerPrice
			atomic.AddInt32(&slOrderCount, 1)
			slMu.Unlock()
			return 888002, nil
		}
		return 0, nil
	}

	intent := model.OrderIntent{
		ClientOrderID: "TEST_LIVE_CUSHION_SHORT",
		Symbol:        "ETHUSDT",
		Side:          model.SideShort,
		Qty:           decimal.NewFromFloat(2.0),
		LimitPrice:    decimal.NewFromFloat(2000.0),
		SLPrice:       decimal.NewFromFloat(2070.0),
		TPPrice:       decimal.NewFromFloat(1900.0),
		TP1Price:      decimal.NewFromFloat(1960.0),
		ATRAtEntry:    decimal.NewFromFloat(40.0), // 40 * 0.35 = 14.0 cushion
		CreatedAt:     now,
	}

	ok, err := b.ReserveEntryIntent(intent)
	if !ok || err != nil {
		t.Fatalf("failed to reserve intent: %v", err)
	}

	b.HandleUserDataOrderUpdate("TEST_LIVE_CUSHION_SHORT", 111002, "ETHUSDT", model.StatusFilled, decimal.NewFromFloat(2.0), decimal.NewFromFloat(2000.0), decimal.Zero)

	// Wait for initial SL
	for i := 0; i < 50; i++ {
		if atomic.LoadInt32(&slOrderCount) >= 1 {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}

	// Trigger TP1 at 1960.0 (Short hits markPrice <= 1960.0)
	b.OnRealtimeTick("ETHUSDT", 1959.0, 1960.0, 1959.5, 1959.5, 1.0, true, now)

	// Wait for async runner SL placement
	for i := 0; i < 50; i++ {
		if atomic.LoadInt32(&slOrderCount) >= 2 {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}

	slMu.Lock()
	finalSL := placedAlgoSL
	slMu.Unlock()

	// Short Cushioned SL = Entry (2000.0) + Cushion (40.0 * 0.35 = 14.0) = 2014.0
	expectedLiveSL := decimal.NewFromFloat(2014.0)
	if !finalLiveSLMatches(finalSL, expectedLiveSL) {
		t.Errorf("expected Live Cushioned SL %s, got %s", expectedLiveSL, finalSL)
	}
}

func finalLiveSLMatches(actual, expected decimal.Decimal) bool {
	return actual.Equal(expected)
}

func TestLiveBrokerAccountAntiStalenessAndRefresh(t *testing.T) {
	cfg := LiveBrokerConfig{
		MaxSlots:            3,
		MaxAccountStaleness: 60 * time.Second,
		MaxDailyDrawdownPct: -0.03,
	}
	b := NewBinanceLiveBroker(cfg)

	intent := model.OrderIntent{
		ClientOrderID: "INTENT_STALE_TEST_1",
		Symbol:        "BTCUSDT",
		Side:          model.SideLong,
		Qty:           decimal.NewFromFloat(0.1),
		LimitPrice:    decimal.NewFromFloat(65000),
		SLPrice:       decimal.NewFromFloat(64000),
		TPPrice:       decimal.NewFromFloat(67000),
		ATRAtEntry:    decimal.NewFromFloat(100),
		SignalAuditID: 999111,
	}

	// 1. Awal boot: LastAccountUpdateTime masih zero -> ReserveEntryIntent harus gagal (stale)
	ok, err := b.ReserveEntryIntent(intent)
	if ok || err == nil || !strings.Contains(err.Error(), "stale") {
		t.Fatalf("expected stale error on boot, got ok=%v, err=%v", ok, err)
	}

	// 2. Setup mock FetchAccountFn
	fetchCalled := 0
	b.FetchAccountFn = func(ctx context.Context) (decimal.Decimal, decimal.Decimal, decimal.Decimal, map[string]model.LivePosition, error) {
		fetchCalled++
		return decimal.NewFromFloat(1000.0), decimal.Zero, decimal.NewFromFloat(1000.0), make(map[string]model.LivePosition), nil
	}

	// 3. Panggil RefreshAccount secara eksplisit
	if err := b.RefreshAccount(context.Background()); err != nil {
		t.Fatalf("RefreshAccount failed: %v", err)
	}
	if b.WalletBalanceUSDT.String() != "1000" {
		t.Fatalf("expected wallet balance 1000, got %s", b.WalletBalanceUSDT)
	}
	if b.LastAccountUpdateTime.IsZero() {
		t.Fatalf("expected LastAccountUpdateTime updated")
	}

	// 4. Sekarang data segar, ReserveEntryIntent harus sukses
	ok, err = b.ReserveEntryIntent(intent)
	if !ok || err != nil {
		t.Fatalf("expected reserve success after refresh, got ok=%v, err=%v", ok, err)
	}

	// Bersihkan untuk tes SubmitLimitEntry on-demand refresh
	b.Mu.Lock()
	delete(b.OrdersByClient, intent.ClientOrderID)
	// Simulasi staleness: buat LastAccountUpdateTime 70 detik yang lalu
	b.LastAccountUpdateTime = time.Now().UTC().Add(-70 * time.Second)
	b.Mu.Unlock()

	b.PlaceEntryFn = func(ctx context.Context, intent model.OrderIntent) (int64, error) {
		return 888777, nil
	}

	initialFetchCount := fetchCalled
	intent2 := model.OrderIntent{
		ClientOrderID: "INTENT_STALE_TEST_2",
		Symbol:        "ETHUSDT",
		Side:          model.SideLong,
		Qty:           decimal.NewFromFloat(1.0),
		LimitPrice:    decimal.NewFromFloat(2000),
		SLPrice:       decimal.NewFromFloat(1900),
		TPPrice:       decimal.NewFromFloat(2200),
		ATRAtEntry:    decimal.NewFromFloat(20),
		SignalAuditID: 999222,
	}

	// SubmitLimitEntry harus otomatis refresh on-demand sebelum reserve dan berhasil pasang order
	placed, err := b.SubmitLimitEntry(intent2)
	if !placed || err != nil {
		t.Fatalf("expected SubmitLimitEntry success via auto-refresh, got placed=%v, err=%v", placed, err)
	}
	if fetchCalled <= initialFetchCount {
		t.Fatalf("expected FetchAccountFn to be called on-demand when stale, got fetchCalled=%d", fetchCalled)
	}
}

func TestDryRunPartialLimitFill_TP1_ThenMoreFills(t *testing.T) {
	cfg := DryRunConfig{
		MaxSlots:              3,
		MaxDailyDrawdownPct:   -0.05,
		AccountLeverage:       5.0,
		BreakEvenTriggerATR:   1.0,
		PartialTPEnabled:      true,
		PartialTP1Ratio:       0.50,
		PartialTP1ATRMult:     0.60,
		RunnerBECushionATR:    0.35,
		MinBreakEvenOffsetPct: 0.0010,
		MakerFeeRate:          0.0002,
		TakerFeeRate:          0.0005,
		SlippageRate:          0.0001,
		EntryOrderType:        "LIMIT",
	}
	broker := NewDryRunBroker(decimal.NewFromFloat(1000.0), cfg)
	defer broker.Close()

	now := time.Now().UTC()
	intent := model.OrderIntent{
		ClientOrderID: "TEST-CHUNKED-LIMIT",
		Symbol:        "SOLUSDT",
		Side:          model.SideLong,
		Qty:           decimal.NewFromFloat(10.0),
		LimitPrice:    decimal.NewFromFloat(100.0),
		SLPrice:       decimal.NewFromFloat(95.0),
		TPPrice:       decimal.NewFromFloat(120.0),
		TP1Price:      decimal.NewFromFloat(105.0),
		ATRAtEntry:    decimal.NewFromFloat(5.0),
		CreatedAt:     now,
	}

	ok, err := broker.SubmitLimitEntry(intent)
	if !ok || err != nil {
		t.Fatalf("expected submit limit to succeed, got %v, %v", ok, err)
	}

	// Chunk 1: terisi 5 units (50%)
	broker.OnRealtimeTick("SOLUSDT", 99.9, 100.1, 100.0, 100.0, 5.0, true, now)

	broker.Mu.Lock()
	pos, exists := broker.OpenPositions["SOLUSDT"]
	if !exists {
		broker.Mu.Unlock()
		t.Fatalf("expected position to exist after chunk 1")
	}
	if !pos.Qty.Equal(decimal.NewFromFloat(5.0)) || !pos.InitialQty.Equal(decimal.NewFromFloat(5.0)) {
		broker.Mu.Unlock()
		t.Fatalf("expected Qty 5 and InitialQty 5 after chunk 1, got Qty=%s InitialQty=%s", pos.Qty, pos.InitialQty)
	}
	broker.Mu.Unlock()

	// Harga naik menyentuh TP1 (105.0) -> close 50% dari 5 unit = 2.5 unit, dan sisa limit order dibatalkan
	broker.OnRealtimeTick("SOLUSDT", 105.0, 105.2, 105.0, 105.0, 1.0, false, now.Add(time.Second))

	broker.Mu.Lock()
	pos = broker.OpenPositions["SOLUSDT"]
	if !pos.IsTP1Hit || !pos.Qty.Equal(decimal.NewFromFloat(2.5)) {
		broker.Mu.Unlock()
		t.Fatalf("expected TP1 hit and Qty 2.5, got IsTP1Hit=%v Qty=%s", pos.IsTP1Hit, pos.Qty)
	}
	if _, pendingExists := broker.PendingOrders["SOLUSDT"]; pendingExists {
		broker.Mu.Unlock()
		t.Fatalf("expected remaining pending order to be cancelled upon TP1 hit")
	}
	broker.Mu.Unlock()

	// Chunk 2: Percobaan fill limit order setelah TP1 harus DITOLAK
	broker.OnRealtimeTick("SOLUSDT", 99.9, 100.1, 100.0, 100.0, 2.0, true, now.Add(2*time.Second))

	broker.Mu.Lock()
	pos = broker.OpenPositions["SOLUSDT"]
	// Qty harus tetap 2.5 (runner murni), sisa order tidak boleh menambah ke runner
	expectedQty := decimal.NewFromFloat(2.5)
	if !pos.Qty.Equal(expectedQty) {
		broker.Mu.Unlock()
		t.Fatalf("BUG: Qty changed after TP1! expected %s, got %s", expectedQty, pos.Qty)
	}
	broker.Mu.Unlock()
}

func TestBrokerGracefulShutdownDrainsEvents(t *testing.T) {
	// 1. DryRunBroker: Enqueue many events, close broker, verify all events are dispatched and processed
	db := NewDryRunBroker(decimal.NewFromInt(1000), DryRunConfig{})
	var drySavedCount int32
	db.OnPositionSavedFn = func(pos VirtualOpenPosition) {
		atomic.AddInt32(&drySavedCount, 1)
	}

	for i := 0; i < 50; i++ {
		db.enqueuePositionEvent(PositionEvent{
			Type: PositionEventSave,
			Pos:  VirtualOpenPosition{Symbol: fmt.Sprintf("COIN%dUSDT", i)},
		})
	}
	db.Close()

	if atomic.LoadInt32(&drySavedCount) != 50 {
		t.Fatalf("expected 50 saved events after dryrun Close(), got %d", atomic.LoadInt32(&drySavedCount))
	}

	// 2. BinanceLiveBroker: Enqueue many events, close broker, verify all events are dispatched and processed
	lb := NewBinanceLiveBroker(LiveBrokerConfig{})
	var liveSavedCount int32
	lb.OnPositionSavedFn = func(pos LiveOpenPosition) {
		atomic.AddInt32(&liveSavedCount, 1)
	}

	for i := 0; i < 50; i++ {
		lb.enqueuePositionEvent(LivePositionEvent{
			Type: LivePositionEventSave,
			Pos:  LiveOpenPosition{Symbol: fmt.Sprintf("COIN%dUSDT", i)},
		})
	}
	lb.Close()

	if atomic.LoadInt32(&liveSavedCount) != 50 {
		t.Fatalf("expected 50 saved events after live Close(), got %d", atomic.LoadInt32(&liveSavedCount))
	}
}

func TestLiveBrokerRestorePositionSLVerificationAndRepair(t *testing.T) {
	broker := NewBinanceLiveBroker(LiveBrokerConfig{})
	defer broker.Close()

	// Simulasi VerifyAlgoOrderFn: kembalikan slAlive = false (SL sudah cancel/expired di exchange)
	broker.VerifyAlgoOrderFn = func(ctx context.Context, symbol string, slAlgoID, tpAlgoID int64, clientSLID, clientTPID string) (bool, bool, error) {
		return false, false, nil // Keduanya mati di bursa
	}

	var slRepairedID int64
	broker.PlaceAlgoOrderFn = func(ctx context.Context, symbol string, side model.Side, orderType string, qty, triggerPrice decimal.Decimal, clientAlgoID string) (int64, error) {
		if orderType == "STOP_MARKET" {
			slRepairedID = 999111
			return 999111, nil
		}
		return 888222, nil
	}

	now := time.Now().UTC()
	broker.RestoreOpenPosition(&LiveOpenPosition{
		Symbol:         "BTCUSDT",
		Side:           model.SideLong,
		Qty:            decimal.NewFromFloat(1.0),
		EntryPrice:     decimal.NewFromFloat(60000.0),
		SLOrderID:      12345, // ID di DB, tapi sudah mati di bursa
		SLPrice:        decimal.NewFromFloat(59000.0),
		InitialSLPrice: decimal.NewFromFloat(59000.0),
		TPPrice:        decimal.NewFromFloat(62000.0),
		OpenTime:       now.Add(-10 * time.Minute),
		UpdatedAt:      now,
	})

	broker.Mu.Lock()
	prot, exists := broker.Protections["BTCUSDT"]
	if !exists {
		broker.Mu.Unlock()
		t.Fatalf("expected protection record to exist")
	}
	// Karena VerifyAlgoOrderFn mengembalikan false, SLStatus harus ProtectionFailed (bukan ProtectionAcked!)
	if prot.SLStatus != model.ProtectionFailed || prot.SLOrderID != 0 {
		broker.Mu.Unlock()
		t.Fatalf("expected SLStatus to be ProtectionFailed with SLOrderID=0, got status=%v id=%d", prot.SLStatus, prot.SLOrderID)
	}
	broker.Mu.Unlock()

	// Jalankan RepairFailedProtections: harus memasang Stop Loss baru di Binance
	broker.RepairFailedProtections(now)

	broker.Mu.Lock()
	prot = broker.Protections["BTCUSDT"]
	if prot.SLStatus != model.ProtectionAcked || prot.SLOrderID != 999111 || slRepairedID != 999111 {
		broker.Mu.Unlock()
		t.Fatalf("expected SL to be repaired to ProtectionAcked with new ID 999111, got status=%v id=%d", prot.SLStatus, prot.SLOrderID)
	}
	broker.Mu.Unlock()
}

func TestLiveBrokerAdoptPendingEntry(t *testing.T) {
	broker := NewBinanceLiveBroker(LiveBrokerConfig{})
	defer broker.Close()

	rec := &model.LiveOrderRecord{
		ClientOrderID:   "ENTRY_RECONCILED_1",
		ExchangeOrderID: 777666,
		Symbol:          "ETHUSDT",
		Side:            model.SideLong,
		TargetQty:       decimal.NewFromFloat(2.5),
		LimitPrice:      decimal.NewFromFloat(3000.0),
		Status:          model.StatusNew,
	}

	broker.AdoptPendingEntryRecord(rec)

	broker.Mu.Lock()
	adoptedByClient, hasClient := broker.OrdersByClient["ENTRY_RECONCILED_1"]
	adoptedByExchange, hasExchange := broker.OrdersByExchangeID[777666]
	broker.Mu.Unlock()

	if !hasClient || !hasExchange || adoptedByClient != rec || adoptedByExchange != rec {
		t.Fatalf("failed to adopt pending entry order into broker records")
	}
	if !adoptedByClient.IsEntry {
		t.Fatalf("expected adopted record to have IsEntry=true")
	}
}

func TestLiveBrokerTimeStopEmergencyClose_GhostOrderAndExitReason(t *testing.T) {
	broker := NewBinanceLiveBroker(LiveBrokerConfig{
		MaxSlots:            3,
		MaxDailyDrawdownPct: -0.05,
		MaxHoldingDuration:  4 * time.Hour,
		MaxAccountStaleness: 60 * time.Second,
	})
	defer broker.Close()
	now := time.Now().UTC()
	broker.HandleAccountUpdate(decimal.NewFromFloat(10000.0), decimal.Zero, decimal.NewFromFloat(10000.0), nil, now)

	var cancelledAlgoIDs []int64
	var cancelMu sync.Mutex
	broker.CancelAlgoOrderFn = func(ctx context.Context, symbol string, algoOrderID int64) error {
		cancelMu.Lock()
		cancelledAlgoIDs = append(cancelledAlgoIDs, algoOrderID)
		cancelMu.Unlock()
		return nil
	}

	var closedRec *TradeClosedRecord
	var closeMu sync.Mutex
	broker.OnTradeClosedFn = func(rec TradeClosedRecord) {
		closeMu.Lock()
		closedRec = &rec
		closeMu.Unlock()
	}

	var emgClientOrderID string
	broker.EmergencyMarketCloseFn = func(ctx context.Context, symbol string, side model.Side, qty decimal.Decimal, reason string) error {
		emgClientOrderID = fmt.Sprintf("live_emg_%s_%d", symbol, time.Now().UnixNano())
		return nil
	}

	broker.PlaceAlgoOrderFn = func(ctx context.Context, symbol string, side model.Side, orderType string, qty, triggerPrice decimal.Decimal, clientAlgoID string) (int64, error) {
		if orderType == "STOP_MARKET" {
			return 2001, nil
		}
		return 2002, nil
	}

	// 1. Setup entry and initial position
	origClientOrderID := "BOT_ADAUSDT_LONG_1234567890_001"
	intent := model.OrderIntent{
		ClientOrderID: origClientOrderID,
		Symbol:        "ADAUSDT",
		Side:          model.SideLong,
		Qty:           decimal.NewFromFloat(100.0),
		LimitPrice:    decimal.NewFromFloat(0.50),
		SLPrice:       decimal.NewFromFloat(0.48),
		TPPrice:       decimal.NewFromFloat(0.55),
		CreatedAt:     now.Add(-5 * time.Hour),
		SignalAuditID: 777,
	}
	resOk, resErr := broker.ReserveEntryIntent(intent)
	if !resOk || resErr != nil {
		t.Fatalf("ReserveEntryIntent failed: %v", resErr)
	}

	// Simulate entry fill
	broker.HandleUserDataOrderUpdate(origClientOrderID, 1001, "ADAUSDT", model.StatusFilled, decimal.NewFromFloat(100.0), decimal.NewFromFloat(0.50), decimal.Zero)

	// Wait until async protection orders (SL/TP) are placed
	deadlinePlace := time.Now().Add(500 * time.Millisecond)
	for time.Now().Before(deadlinePlace) {
		broker.Mu.Lock()
		prot, hasProt := broker.Protections["ADAUSDT"]
		placed := hasProt && prot != nil && prot.SLOrderID > 0 && prot.TPOrderID > 0
		broker.Mu.Unlock()
		if placed {
			break
		}
		time.Sleep(5 * time.Millisecond)
	}

	// Backdate PositionOpenTimes beyond MaxHoldingDuration
	broker.Mu.Lock()
	broker.PositionOpenTimes["ADAUSDT"] = now.Add(-4*time.Hour - 10*time.Minute)
	broker.Mu.Unlock()

	// 2. Trigger CheckMaxHoldingTimeouts
	broker.CheckMaxHoldingTimeouts(now)
	waitLiveBrokerAsync(broker)

	if emgClientOrderID == "" {
		t.Fatalf("expected EmergencyMarketCloseFn to be invoked")
	}

	// 3. Simulate emergency exit fill on Binance
	broker.HandleUserDataOrderUpdate(emgClientOrderID, 9999, "ADAUSDT", model.StatusFilled, decimal.NewFromFloat(100.0), decimal.NewFromFloat(0.49), decimal.NewFromFloat(-1.0))

	// Wait up to 500ms for async cancellations to complete
	deadline := time.Now().Add(500 * time.Millisecond)
	for time.Now().Before(deadline) {
		cancelMu.Lock()
		count := len(cancelledAlgoIDs)
		cancelMu.Unlock()
		if count >= 2 {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}

	// 4. Assert: BOTH SL and TP algo orders were cancelled (Bug 1 Fix: No Ghost Orders)
	cancelMu.Lock()
	defer cancelMu.Unlock()
	if len(cancelledAlgoIDs) != 2 {
		t.Fatalf("expected 2 algo orders cancelled (SL & TP), got %d: %v", len(cancelledAlgoIDs), cancelledAlgoIDs)
	}
	hasSL := false
	hasTP := false
	for _, id := range cancelledAlgoIDs {
		if id == 2001 {
			hasSL = true
		}
		if id == 2002 {
			hasTP = true
		}
	}
	if !hasSL || !hasTP {
		t.Errorf("expected SL(2001) and TP(2002) to be cancelled, got %v", cancelledAlgoIDs)
	}

	// 5. Assert: Trade record exit reason is TIME_STOP_MAX_HOLDING (NOT TAKE_PROFIT)
	deadlineClose := time.Now().Add(500 * time.Millisecond)
	for time.Now().Before(deadlineClose) {
		closeMu.Lock()
		rec := closedRec
		closeMu.Unlock()
		if rec != nil {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}

	closeMu.Lock()
	defer closeMu.Unlock()
	if closedRec == nil {
		t.Fatalf("expected OnTradeClosedFn to be called")
	}
	if closedRec.ExitReason != "TIME_STOP_MAX_HOLDING" {
		t.Errorf("expected ExitReason 'TIME_STOP_MAX_HOLDING', got '%s'", closedRec.ExitReason)
	}
	if closedRec.ClientOrderID != origClientOrderID {
		t.Errorf("expected preserved ClientOrderID '%s', got '%s'", origClientOrderID, closedRec.ClientOrderID)
	}
	if closedRec.SignalAuditID != 777 {
		t.Errorf("expected SignalAuditID 777, got %d", closedRec.SignalAuditID)
	}
}

func TestBrokerIsCircuitBreakerTrippedParity(t *testing.T) {
	now := time.Now().UTC()

	// 1. DryRunBroker parity
	dry := NewDryRunBroker(decimal.NewFromFloat(1000.0), DryRunConfig{
		MaxDailyDrawdownPct: -0.05,
	})
	if dry.IsCircuitBreakerTripped() {
		t.Errorf("expected initial circuit breaker not tripped in dry-run")
	}

	// Cause -6% drawdown in dryrun
	dry.Mu.Lock()
	dry.SessionStartEquity = decimal.NewFromFloat(1000.0)
	dry.RealizedEquityUSDT = decimal.NewFromFloat(940.0) // -6%
	dry.Mu.Unlock()

	if !dry.IsCircuitBreakerTripped() {
		t.Errorf("expected circuit breaker tripped after -6%% drawdown")
	}

	// Bounce equity to -4% drawdown; breaker should remain tripped (latched)
	dry.Mu.Lock()
	dry.RealizedEquityUSDT = decimal.NewFromFloat(960.0) // -4%
	dry.Mu.Unlock()

	if !dry.IsCircuitBreakerTripped() {
		t.Errorf("expected circuit breaker to remain tripped after rebound")
	}

	// 2. BinanceLiveBroker parity
	live := NewBinanceLiveBroker(LiveBrokerConfig{
		MaxDailyDrawdownPct: -0.05,
	})
	defer live.Close()

	live.HandleAccountUpdate(decimal.NewFromFloat(1000.0), decimal.Zero, decimal.NewFromFloat(1000.0), nil, now)
	if live.IsCircuitBreakerTripped() {
		t.Errorf("expected initial circuit breaker not tripped in live")
	}

	// Cause -6% drawdown in live
	live.HandleAccountUpdate(decimal.NewFromFloat(940.0), decimal.Zero, decimal.NewFromFloat(940.0), nil, now)
	if !live.IsCircuitBreakerTripped() {
		t.Errorf("expected live circuit breaker tripped after -6%% drawdown")
	}

	// Bounce equity to -4% drawdown; breaker should remain tripped
	live.HandleAccountUpdate(decimal.NewFromFloat(960.0), decimal.Zero, decimal.NewFromFloat(960.0), nil, now)
	if !live.IsCircuitBreakerTripped() {
		t.Errorf("expected live circuit breaker to remain tripped after rebound")
	}
}

func TestLiveBrokerRepairProtectionsTickSizeQuantization(t *testing.T) {
	b := NewBinanceLiveBroker(LiveBrokerConfig{
		MaxSlots:            3,
		MaxDailyDrawdownPct: -0.05,
	})
	defer b.Close()
	now := time.Now().UTC()

	b.HandleAccountUpdate(decimal.NewFromFloat(10000.0), decimal.Zero, decimal.NewFromFloat(10000.0), nil, now)

	// TickSize = 0.005
	b.GetExchangeFilterFn = func(symbol string) (model.ExchangeFilter, bool) {
		return model.ExchangeFilter{
			TickSize: decimal.NewFromFloat(0.005),
			StepSize: decimal.NewFromFloat(1.0),
		}, true
	}

	var placedSLPrice decimal.Decimal
	var placedTPPrice decimal.Decimal
	var mu sync.Mutex
	b.PlaceAlgoOrderFn = func(ctx context.Context, symbol string, side model.Side, orderType string, qty, triggerPrice decimal.Decimal, clientAlgoID string) (int64, error) {
		mu.Lock()
		switch orderType {
		case "STOP_MARKET":
			placedSLPrice = triggerPrice
		case "TAKE_PROFIT_MARKET":
			placedTPPrice = triggerPrice
		}
		mu.Unlock()
		return 888111, nil
	}

	b.Mu.Lock()
	b.ActivePositions["XRPUSDT"] = decimal.NewFromFloat(100)
	b.PositionSides["XRPUSDT"] = model.SideLong
	b.Protections["XRPUSDT"] = &model.LivePositionProtection{
		Symbol:         "XRPUSDT",
		Side:           model.SideLong,
		ProtectedQty:   decimal.NewFromFloat(100),
		InitialQty:     decimal.NewFromFloat(100),
		SLPrice:        decimal.NewFromFloat(0.481234), // Not a multiple of 0.005
		TPPrice:        decimal.NewFromFloat(0.612345), // Not a multiple of 0.005
		SLStatus:       model.ProtectionFailed,
		TPStatus:       model.ProtectionPending,
		SLRetryCount:   0,
		TPRetryCount:   0,
		PlanGeneration: 1,
	}
	b.Mu.Unlock()

	b.RepairFailedProtections(now)

	mu.Lock()
	sl := placedSLPrice
	tp := placedTPPrice
	mu.Unlock()

	remSL := sl.Mod(decimal.NewFromFloat(0.005))
	if !remSL.IsZero() {
		t.Errorf("repaired SL price %s is not multiple of 0.005 (remainder: %s)", sl, remSL)
	}

	remTP := tp.Mod(decimal.NewFromFloat(0.005))
	if !remTP.IsZero() {
		t.Errorf("repaired TP price %s is not multiple of 0.005 (remainder: %s)", tp, remTP)
	}
}

func TestLiveBrokerTP1FormattingAndReaderStats(t *testing.T) {
	b := NewBinanceLiveBroker(LiveBrokerConfig{
		MaxSlots:            3,
		MaxDailyDrawdownPct: -0.05,
		MaxAccountStaleness: 60 * time.Second,
		TakerFeeRate:        0.0005,
		PartialTPEnabled:    true,
		PartialTP1Ratio:     0.50,
	})
	defer b.Close()
	now := time.Now().UTC()

	b.PlaceAlgoOrderFn = func(ctx context.Context, symbol string, side model.Side, orderType string, qty, triggerPrice decimal.Decimal, clientAlgoID string) (int64, error) {
		return 112233, nil
	}

	b.GetExchangeFilterFn = func(symbol string) (model.ExchangeFilter, bool) {
		return model.ExchangeFilter{
			TickSize:    decimal.NewFromFloat(0.01),
			StepSize:    decimal.NewFromFloat(0.1),
			MinNotional: decimal.NewFromFloat(5.0),
		}, true
	}

	b.HandleAccountUpdate(decimal.NewFromFloat(10000.0), decimal.Zero, decimal.NewFromFloat(10000.0), nil, now)

	origCID := "BOT_ETHUSDT_LONG_1700000000_001"
	intent := model.OrderIntent{
		ClientOrderID: origCID,
		Symbol:        "ETHUSDT",
		Side:          model.SideLong,
		Qty:           decimal.NewFromFloat(2.0),
		LimitPrice:    decimal.NewFromFloat(3000.0),
		SLPrice:       decimal.NewFromFloat(2900.0),
		TPPrice:       decimal.NewFromFloat(3300.0),
		TP1Price:      decimal.NewFromFloat(3100.0),
		CreatedAt:     now,
	}
	_, _ = b.ReserveEntryIntent(intent)
	b.HandleUserDataOrderUpdate(origCID, 1001, "ETHUSDT", model.StatusFilled, decimal.NewFromFloat(2.0), decimal.NewFromFloat(3000.0), decimal.Zero)

	var closedClientOrderID string
	var closeMu sync.Mutex
	b.OnTradeClosedFn = func(rec TradeClosedRecord) {
		closeMu.Lock()
		closedClientOrderID = rec.ClientOrderID
		closeMu.Unlock()
	}

	b.MarketCloseFn = func(ctx context.Context, symbol string, side model.Side, qty decimal.Decimal, clientOrderID string) (int64, decimal.Decimal, decimal.Decimal, error) {
		return 555666, decimal.NewFromFloat(3100.0), decimal.NewFromFloat(1.0), nil
	}

	// Trigger tick to hit TP1 (price >= 3100)
	b.OnRealtimeTick("ETHUSDT", 3105.0, 3105.0, 3105.0, 3105.0, 10.0, true, now)

	time.Sleep(50 * time.Millisecond)

	closeMu.Lock()
	tp1CID := closedClientOrderID
	closeMu.Unlock()

	expectedTP1CID := origCID + "_TP1"
	if tp1CID != expectedTP1CID {
		t.Errorf("expected TP1 client order ID '%s', got '%s'", expectedTP1CID, tp1CID)
	}
}

func TestLiveBrokerLimitMakerTP1AndGhostCancellation(t *testing.T) {
	b := NewBinanceLiveBroker(LiveBrokerConfig{
		MaxSlots:            3,
		MaxDailyDrawdownPct: -0.05,
		MaxAccountStaleness: 60 * time.Second,
		PartialTPEnabled:    true,
		PartialTP1Ratio:     0.50,
		MakerFeeRate:        0.0002,
		TakerFeeRate:        0.0005,
	})
	defer b.Close()
	now := time.Now().UTC()

	var placedLimitCloseSymbol string
	var placedLimitCloseSide model.Side
	var placedLimitCloseQty decimal.Decimal
	var placedLimitClosePrice decimal.Decimal
	var placedLimitCloseCID string
	var limitCloseMu sync.Mutex

	b.PlaceLimitCloseFn = func(ctx context.Context, symbol string, side model.Side, qty, price decimal.Decimal, clientOrderID string) (int64, string, error) {
		limitCloseMu.Lock()
		placedLimitCloseSymbol = symbol
		placedLimitCloseSide = side
		placedLimitCloseQty = qty
		placedLimitClosePrice = price
		placedLimitCloseCID = clientOrderID
		limitCloseMu.Unlock()
		return 888777, clientOrderID, nil
	}

	var placedSLAlgoSide model.Side
	var placedSLAlgoPrice decimal.Decimal
	var placedSLAlgoQty decimal.Decimal
	var slMu sync.Mutex
	b.PlaceAlgoOrderFn = func(ctx context.Context, symbol string, side model.Side, orderType string, qty, triggerPrice decimal.Decimal, clientAlgoID string) (int64, error) {
		slMu.Lock()
		placedSLAlgoSide = side
		placedSLAlgoPrice = triggerPrice
		placedSLAlgoQty = qty
		slMu.Unlock()
		return 112233, nil
	}

	var canceledExchangeOrderID int64
	var canceledClientOrderID string
	var cancelMu sync.Mutex
	b.CancelOrderFn = func(ctx context.Context, symbol string, exchangeOrderID int64, clientOrderID string) error {
		cancelMu.Lock()
		canceledExchangeOrderID = exchangeOrderID
		canceledClientOrderID = clientOrderID
		cancelMu.Unlock()
		return nil
	}

	b.GetExchangeFilterFn = func(symbol string) (model.ExchangeFilter, bool) {
		return model.ExchangeFilter{
			TickSize:    decimal.NewFromFloat(0.1),
			StepSize:    decimal.NewFromFloat(0.001),
			MinNotional: decimal.NewFromFloat(5.0),
		}, true
	}

	b.HandleAccountUpdate(decimal.NewFromFloat(10000.0), decimal.Zero, decimal.NewFromFloat(10000.0), nil, now)

	// Step 1: Entry SHORT 1.0 BTC @ 50,000, SL @ 51,000, TP1 @ 49,000
	origCID := "BOT_SHORT_BTC_001"
	intent := model.OrderIntent{
		ClientOrderID: origCID,
		Symbol:        "BTCUSDT",
		Side:          model.SideShort,
		Qty:           decimal.NewFromFloat(1.0),
		LimitPrice:    decimal.NewFromFloat(50000.0),
		SLPrice:       decimal.NewFromFloat(51000.0),
		TPPrice:       decimal.NewFromFloat(48000.0),
		TP1Price:      decimal.NewFromFloat(49000.0),
		ATRAtEntry:    decimal.NewFromFloat(500.0),
		CreatedAt:     now,
	}
	reserved, err := b.ReserveEntryIntent(intent)
	if !reserved || err != nil {
		t.Fatalf("failed to reserve intent: %v", err)
	}

	// Trigger Entry Fill
	b.HandleUserDataOrderUpdate(origCID, 1001, "BTCUSDT", model.StatusFilled, decimal.NewFromFloat(1.0), decimal.NewFromFloat(50000.0), decimal.Zero)

	time.Sleep(100 * time.Millisecond)

	// Verifikasi resting Limit Maker TP1 terpasang via PlaceLimitCloseFn
	limitCloseMu.Lock()
	if placedLimitCloseSymbol != "BTCUSDT" {
		t.Errorf("expected placedLimitCloseSymbol BTCUSDT, got %s", placedLimitCloseSymbol)
	}
	if placedLimitCloseSide != model.SideLong {
		t.Errorf("expected exit side LONG to close SHORT, got %s", placedLimitCloseSide)
	}
	if !placedLimitCloseQty.Equal(decimal.NewFromFloat(0.5)) {
		t.Errorf("expected TP1 qty 0.5, got %s", placedLimitCloseQty)
	}
	if !placedLimitClosePrice.Equal(decimal.NewFromFloat(49000.0)) {
		t.Errorf("expected TP1 price 49000.0, got %s", placedLimitClosePrice)
	}
	tp1CID := placedLimitCloseCID
	limitCloseMu.Unlock()

	b.Mu.Lock()
	prot, hasProt := b.Protections["BTCUSDT"]
	if !hasProt || prot.TP1OrderID != 888777 {
		t.Fatalf("expected TP1OrderID 888777 stored in protection, got %v", prot)
	}
	b.Mu.Unlock()

	// Step 2: Simulasikan fill resting Limit Maker TP1 di bursa via WebSocket ORDER_TRADE_UPDATE
	var tradeRec TradeClosedRecord
	var tradeClosedMu sync.Mutex
	b.OnTradeClosedFn = func(rec TradeClosedRecord) {
		tradeClosedMu.Lock()
		tradeRec = rec
		tradeClosedMu.Unlock()
	}

	b.HandleUserDataOrderUpdate(tp1CID, 888777, "BTCUSDT", model.StatusFilled, decimal.NewFromFloat(0.5), decimal.NewFromFloat(49000.0), decimal.Zero)

	time.Sleep(150 * time.Millisecond)

	// Verifikasi record trade parsial
	tradeClosedMu.Lock()
	if tradeRec.ExitReason != "PARTIAL_TAKE_PROFIT" {
		t.Errorf("expected exit reason PARTIAL_TAKE_PROFIT, got %s", tradeRec.ExitReason)
	}
	if !tradeRec.Qty.Equal(decimal.NewFromFloat(0.5)) {
		t.Errorf("expected closed qty 0.5, got %s", tradeRec.Qty)
	}
	// Periksa PnL: Gross = (50000 - 49000) * 0.5 = 500. Entry fee = 50000*0.5*0.0005 = 12.5. Exit fee (Maker) = 49000*0.5*0.0002 = 4.9. Net PnL = 500 - 12.5 - 4.9 = 482.6
	expectedNetPnL := decimal.NewFromFloat(482.6)
	if !tradeRec.NetPnL.Equal(expectedNetPnL) {
		t.Errorf("expected NetPnL %s with Maker fee, got %s", expectedNetPnL, tradeRec.NetPnL)
	}
	tradeClosedMu.Unlock()

	// Verifikasi posisi berkurang menjadi 0.5 dan SL dipindahkan ke BE
	b.Mu.Lock()
	remQty := b.ActivePositions["BTCUSDT"]
	if !remQty.Equal(decimal.NewFromFloat(0.5)) {
		t.Errorf("expected active position remaining 0.5, got %s", remQty)
	}
	if !b.IsTP1Hits["BTCUSDT"] {
		t.Errorf("expected IsTP1Hits true")
	}
	b.Mu.Unlock()

	slMu.Lock()
	if placedSLAlgoSide != model.SideLong {
		t.Errorf("expected new SL exit side LONG, got %s", placedSLAlgoSide)
	}
	if !placedSLAlgoQty.Equal(decimal.NewFromFloat(0.5)) {
		t.Errorf("expected new SL qty 0.5, got %s", placedSLAlgoQty)
	}
	if !placedSLAlgoPrice.LessThan(decimal.NewFromFloat(50000.0)) {
		t.Errorf("expected new BE SL price < 50000.0, got %s", placedSLAlgoPrice)
	}
	slMu.Unlock()

	// Step 3: Test skenario ghost order cancellation bila SL tersentuh sebelum TP1 terisi pada posisi lain
	origCID2 := "BOT_SHORT_ETH_002"
	intent2 := model.OrderIntent{
		ClientOrderID: origCID2,
		Symbol:        "ETHUSDT",
		Side:          model.SideShort,
		Qty:           decimal.NewFromFloat(10.0),
		LimitPrice:    decimal.NewFromFloat(3000.0),
		SLPrice:       decimal.NewFromFloat(3100.0),
		TPPrice:       decimal.NewFromFloat(2800.0),
		TP1Price:      decimal.NewFromFloat(2900.0),
		ATRAtEntry:    decimal.NewFromFloat(50.0),
		CreatedAt:     now,
	}
	_, _ = b.ReserveEntryIntent(intent2)
	b.HandleUserDataOrderUpdate(origCID2, 2002, "ETHUSDT", model.StatusFilled, decimal.NewFromFloat(10.0), decimal.NewFromFloat(3000.0), decimal.Zero)
	time.Sleep(100 * time.Millisecond)

	b.Mu.Lock()
	ethProt := b.Protections["ETHUSDT"]
	if ethProt == nil || ethProt.TP1OrderID == 0 {
		t.Fatalf("expected ETH TP1 order to be active")
	}
	ethTP1ID := ethProt.TP1OrderID
	ethTP1CID := ethProt.TP1ClientOrderID
	ethSLID := ethProt.SLOrderID
	b.Mu.Unlock()

	// Simulasikan SL terisi penuh sebelum TP1 tercapai
	cancelMu.Lock()
	canceledExchangeOrderID = 0
	cancelMu.Unlock()

	b.HandleUserDataOrderUpdate("ALGOSL_ETH", ethSLID, "ETHUSDT", model.StatusFilled, decimal.NewFromFloat(10.0), decimal.NewFromFloat(3100.0), decimal.NewFromFloat(-1000.0))
	time.Sleep(100 * time.Millisecond)

	// Verifikasi resting Limit Maker order di ETHUSDT dibatalkan via CancelOrderFn agar tidak jadi ghost order
	cancelMu.Lock()
	if canceledExchangeOrderID != ethTP1ID || canceledClientOrderID != ethTP1CID {
		t.Errorf("expected resting TP1 order %d (%s) canceled on SL hit, got %d (%s)", ethTP1ID, ethTP1CID, canceledExchangeOrderID, canceledClientOrderID)
	}
	cancelMu.Unlock()
}

func TestLiveBrokerHandleUserDataOrderUpdate_EntryAfterTP1NoDeadlock(t *testing.T) {
	b := NewBinanceLiveBroker(LiveBrokerConfig{MaxSlots: 3})
	now := time.Now().UTC()
	b.HandleAccountUpdate(decimal.NewFromFloat(1000.0), decimal.Zero, decimal.NewFromFloat(1000.0), nil, now)

	b.Mu.Lock()
	b.OrdersByClient["ENTRY_LATE_1"] = &model.LiveOrderRecord{
		ClientOrderID: "ENTRY_LATE_1",
		Symbol:        "SOLUSDT",
		Side:          model.SideShort,
		IsEntry:       true,
		Status:        model.StatusNew,
	}
	b.ActivePositions["SOLUSDT"] = decimal.NewFromFloat(5.0)
	b.PositionSides["SOLUSDT"] = model.SideShort
	b.PositionEntryPrices["SOLUSDT"] = decimal.NewFromFloat(100.0)
	b.IsTP1Hits["SOLUSDT"] = true
	b.Mu.Unlock()

	// Panggil update entry terlambat pasca-TP1: sebelumnya memicu return tanpa Unlock (deadlock)
	b.HandleUserDataOrderUpdate("ENTRY_LATE_1", 999111, "SOLUSDT", model.StatusFilled, decimal.NewFromFloat(5.0), decimal.NewFromFloat(100.0), decimal.Zero)

	done := make(chan struct{})
	go func() {
		b.OnRealtimeTick("SOLUSDT", 99.0, 99.1, 99.0, 99.0, 1.0, false, now)
		_ = b.GetActiveSlotCount()
		close(done)
	}()

	select {
	case <-done:
	case <-time.After(1 * time.Second):
		t.Fatalf("deadlock detected after post-TP1 entry update")
	}
}

func TestLiveBrokerHandleUserDataOrderUpdate_TP1_PartialFillsThenFilled(t *testing.T) {
	var slMu sync.Mutex
	var beSLQty decimal.Decimal
	var closedTradesMu sync.Mutex
	var closed []TradeClosedRecord

	b := NewBinanceLiveBroker(LiveBrokerConfig{
		MaxSlots:         3,
		PartialTPEnabled: true,
		PartialTP1Ratio:  0.50,
		MakerFeeRate:     0.0002,
		TakerFeeRate:     0.0005,
	})
	b.PlaceAlgoOrderFn = func(ctx context.Context, symbol string, side model.Side, orderType string, qty, triggerPrice decimal.Decimal, clientAlgoID string) (int64, error) {
		if len(clientAlgoID) > model.MaxBinanceClientOrderIDLen {
			return 0, fmt.Errorf("clientAlgoId too long: %d", len(clientAlgoID))
		}
		slMu.Lock()
		beSLQty = qty
		slMu.Unlock()
		return 556677, nil
	}
	b.OnTradeClosedFn = func(rec TradeClosedRecord) {
		closedTradesMu.Lock()
		closed = append(closed, rec)
		closedTradesMu.Unlock()
	}

	now := time.Now().UTC()
	b.HandleAccountUpdate(decimal.NewFromFloat(1000.0), decimal.Zero, decimal.NewFromFloat(1000.0), nil, now)

	b.Mu.Lock()
	b.ActivePositions["1000PEPEUSDT"] = decimal.NewFromFloat(10.0)
	b.InitialQtys["1000PEPEUSDT"] = decimal.NewFromFloat(10.0)
	b.PositionSides["1000PEPEUSDT"] = model.SideShort
	b.PositionEntryPrices["1000PEPEUSDT"] = decimal.NewFromFloat(1.0)
	b.InitialSLPrices["1000PEPEUSDT"] = decimal.NewFromFloat(1.05)
	b.TP1Prices["1000PEPEUSDT"] = decimal.NewFromFloat(0.95)
	b.ATRAtEntry["1000PEPEUSDT"] = decimal.NewFromFloat(0.02)
	b.Protections["1000PEPEUSDT"] = &model.LivePositionProtection{
		Symbol:           "1000PEPEUSDT",
		Side:             model.SideShort,
		PlanGeneration:   1,
		ProtectedQty:     decimal.NewFromFloat(10.0),
		SLOrderID:        111,
		SLPrice:          decimal.NewFromFloat(1.05),
		SLStatus:         model.ProtectionAcked,
		TP1OrderID:       222,
		TP1ClientOrderID: "ALGO_TP1_1000PEPE_1",
	}
	b.Mu.Unlock()

	// Chunk 1: PARTIALLY_FILLED 2.0 dari 5.0
	b.HandleUserDataOrderUpdate("ALGO_TP1_1000PEPE_1", 222, "1000PEPEUSDT", model.StatusPartiallyFilled, decimal.NewFromFloat(2.0), decimal.NewFromFloat(0.95), decimal.Zero)

	b.Mu.Lock()
	if !b.ActivePositions["1000PEPEUSDT"].Equal(decimal.NewFromFloat(8.0)) {
		t.Fatalf("expected active qty 8.0 after TP1 chunk 1, got %s", b.ActivePositions["1000PEPEUSDT"])
	}
	if b.IsTP1Hits["1000PEPEUSDT"] {
		t.Fatalf("expected IsTP1Hits false before final StatusFilled")
	}
	b.Mu.Unlock()

	// Chunk 2 (Final): FILLED kumulatif 5.0 -> sisa runner harus 5.0 (bukan 8.0 - 5.0 = 3.0!)
	b.HandleUserDataOrderUpdate("ALGO_TP1_1000PEPE_1", 222, "1000PEPEUSDT", model.StatusFilled, decimal.NewFromFloat(5.0), decimal.NewFromFloat(0.95), decimal.Zero)

	b.Mu.Lock()
	if !b.ActivePositions["1000PEPEUSDT"].Equal(decimal.NewFromFloat(5.0)) {
		t.Fatalf("expected final runner qty 5.0 after full TP1 fill, got %s", b.ActivePositions["1000PEPEUSDT"])
	}
	if !b.IsTP1Hits["1000PEPEUSDT"] {
		t.Fatalf("expected IsTP1Hits true after StatusFilled")
	}
	b.Mu.Unlock()

	deadline := time.Now().Add(1 * time.Second)
	for time.Now().Before(deadline) {
		slMu.Lock()
		gotSLQty := beSLQty
		slMu.Unlock()
		closedTradesMu.Lock()
		nClosed := len(closed)
		closedTradesMu.Unlock()
		if nClosed == 1 && !gotSLQty.IsZero() {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}

	closedTradesMu.Lock()
	if len(closed) != 1 || !closed[0].Qty.Equal(decimal.NewFromFloat(5.0)) {
		t.Fatalf("expected 1 TP1 TradeClosedRecord with Qty 5.0, got %+v", closed)
	}
	closedTradesMu.Unlock()

	slMu.Lock()
	if !beSLQty.Equal(decimal.NewFromFloat(5.0)) {
		t.Fatalf("expected BE SL placed for remaining 5.0 qty, got %s", beSLQty)
	}
	slMu.Unlock()
}

func TestLiveBrokerRestoreOpenPosition_PartialTPEnabledSkipsTPRepair(t *testing.T) {
	var tpRepairCalls atomic.Int32
	b := NewBinanceLiveBroker(LiveBrokerConfig{
		MaxSlots:         3,
		PartialTPEnabled: true,
		TrailingEnabled:  true,
	})
	b.PlaceAlgoOrderFn = func(ctx context.Context, symbol string, side model.Side, orderType string, qty, triggerPrice decimal.Decimal, clientAlgoID string) (int64, error) {
		if orderType == "TAKE_PROFIT_MARKET" {
			tpRepairCalls.Add(1)
		}
		return 99123, nil
	}

	pos := &LiveOpenPosition{
		Symbol:         "1000SHIBUSDT",
		Side:           model.SideShort,
		Qty:            decimal.NewFromFloat(100.0),
		InitialQty:     decimal.NewFromFloat(100.0),
		EntryPrice:     decimal.NewFromFloat(0.020),
		SLOrderID:      12345,
		SLClientAlgoID: "ALGO_SL_1000SHIB_1",
		SLPrice:        decimal.NewFromFloat(0.021),
		TPOrderID:      0, // Sengaja 0 saat PartialTPEnabled=true
		TPPrice:        decimal.NewFromFloat(0.018),
		TP1Price:       decimal.NewFromFloat(0.019),
	}
	b.RestoreOpenPosition(pos)

	b.Mu.Lock()
	prot := b.Protections["1000SHIBUSDT"]
	if prot == nil || prot.TPStatus != model.ProtectionAcked {
		t.Fatalf("expected TPStatus ProtectionAcked under PartialTPEnabled=true, got %+v", prot)
	}
	b.Mu.Unlock()

	b.RepairFailedProtections(time.Now().UTC())
	if tpRepairCalls.Load() != 0 {
		t.Fatalf("expected 0 TAKE_PROFIT_MARKET repair calls under PartialTPEnabled=true, got %d", tpRepairCalls.Load())
	}
}

func TestDryRunBroker_RestingOrderNotCancelledOnLaterBookTick_AndFills(t *testing.T) {
	cfg := DryRunConfig{
		MaxSlots:          3,
		AccountLeverage:   8.0,
		LimitOrderTimeout: 0, // Harus default ke 90s
		MakerFeeRate:      0.0002,
		TakerFeeRate:      0.0005,
		SlippageRate:      0.0002,
	}
	b := NewDryRunBroker(decimal.NewFromFloat(1000.0), cfg)
	defer b.Close()

	if b.Cfg.LimitOrderTimeout != 150*time.Second {
		t.Fatalf("expected default LimitOrderTimeout 150s, got %s", b.Cfg.LimitOrderTimeout)
	}

	b.GetExchangeFilterFn = func(symbol string) (model.ExchangeFilter, bool) {
		return model.ExchangeFilter{
			TickSize: decimal.NewFromFloat(0.001),
			StepSize: decimal.NewFromFloat(1),
		}, true
	}

	now := time.Now().UTC()
	intent := model.OrderIntent{
		ClientOrderID: "SIM_ZRO_SHORT",
		Symbol:        "ZROUSDT",
		Side:          model.SideShort,
		Qty:           decimal.NewFromFloat(20),
		LimitPrice:    decimal.NewFromFloat(1.000),
		SLPrice:       decimal.NewFromFloat(1.030),
		TPPrice:       decimal.NewFromFloat(0.940),
		TP1Price:      decimal.NewFromFloat(0.970),
		ATRAtEntry:    decimal.NewFromFloat(0.020),
		CreatedAt:     now,
	}

	ok, err := b.SubmitLimitEntry(intent)
	if !ok || err != nil {
		t.Fatalf("SubmitLimitEntry failed: ok=%v err=%v", ok, err)
	}

	// Tick 1: BBO awal valid untuk maker SELL di 1.000 (bid < 1.000) -> GTXValidated menjadi true
	b.OnRealtimeTick("ZROUSDT", 0.998, 1.000, 0.999, 0, 0, false, now.Add(50*time.Millisecond))

	// Tick 2: bestBid naik melewati LimitPrice 1.000 (skenario ZROUSDT/ONEUSDT dulu).
	// Karena order sudah resting GTXValidated=true, order TIDAK boleh dibatalkan oleh ticker BBO berikutnya.
	b.OnRealtimeTick("ZROUSDT", 1.001, 1.002, 1.001, 0, 0, false, now.Add(2*time.Second))

	b.Mu.Lock()
	_, stillPending := b.PendingOrders["ZROUSDT"]
	gtxValidated := stillPending && b.PendingOrders["ZROUSDT"].GTXValidated
	b.Mu.Unlock()
	if !stillPending || !gtxValidated {
		t.Fatalf("expected resting pending order to stay alive with GTXValidated=true, pending=%v gtx=%v", stillPending, gtxValidated)
	}

	// Timeout check pada +120s (skenario WLDUSDT menit ke-2) tidak boleh membatalkan karena timeout sekarang 150s
	b.CheckTimeouts(now.Add(120 * time.Second))
	if !b.HasActiveOrderOrPosition("ZROUSDT") {
		t.Fatalf("expected ZROUSDT order to remain active at +120s under 150s timeout")
	}

	// AggTrade buy (isBuyerMaker=false) di >= LimitPrice mengisi order SHORT
	b.OnRealtimeTick("ZROUSDT", 1.000, 1.001, 1.000, 1.000, 25, false, now.Add(121*time.Second))
	b.Mu.Lock()
	pos := b.OpenPositions["ZROUSDT"]
	b.Mu.Unlock()
	if pos == nil || !pos.EntryPrice.Equal(decimal.NewFromFloat(1.000)) {
		t.Fatalf("expected SHORT position opened at 1.000, got %+v", pos)
	}
}

func TestDryRunBroker_PreSubmitAndFirstTickRepegGTX(t *testing.T) {
	now := time.Now().UTC()

	t.Run("pre-submit repeg via GetBestQuoteFn within drift budget", func(t *testing.T) {
		b := NewDryRunBroker(decimal.NewFromFloat(1000.0), DryRunConfig{
			MaxSlots:              3,
			AccountLeverage:       8.0,
			MaxEntryRepegAttempts: 3,
			MaxEntryRepegDriftPct: 0.0005,
		})
		defer b.Close()

		b.GetExchangeFilterFn = func(symbol string) (model.ExchangeFilter, bool) {
			return model.ExchangeFilter{
				TickSize: decimal.NewFromFloat(0.0001),
				StepSize: decimal.NewFromFloat(1),
			}, true
		}
		b.GetBestQuoteFn = func(symbol string) (float64, float64, bool) {
			return 1.0002, 1.0003, true // +0.03% dari 1.0000 (masih <= 0.05%)
		}

		intent := model.OrderIntent{
			ClientOrderID: "REPEG_PRE_1",
			Symbol:        "SYM1USDT",
			Side:          model.SideShort,
			Qty:           decimal.NewFromFloat(10),
			LimitPrice:    decimal.NewFromFloat(1.0000),
			SLPrice:       decimal.NewFromFloat(1.0200),
			TPPrice:       decimal.NewFromFloat(0.9600),
			TP1Price:      decimal.NewFromFloat(0.9800),
			ATRAtEntry:    decimal.NewFromFloat(0.015),
			CreatedAt:     now,
		}
		ok, err := b.SubmitLimitEntry(intent)
		if !ok || err != nil {
			t.Fatalf("expected pre-repeg submit success, got ok=%v err=%v", ok, err)
		}

		b.Mu.Lock()
		ord := b.PendingOrders["SYM1USDT"]
		b.Mu.Unlock()
		if ord == nil || !ord.GTXValidated || ord.RepegAttempts != 1 {
			t.Fatalf("expected GTXValidated=true RepegAttempts=1, got %+v", ord)
		}
		if !ord.Intent.LimitPrice.Equal(decimal.NewFromFloat(1.0003)) {
			t.Fatalf("expected repegged limit 1.0003, got %s", ord.Intent.LimitPrice)
		}
		if !ord.Intent.SLPrice.Equal(decimal.NewFromFloat(1.0203)) || !ord.Intent.TPPrice.Equal(decimal.NewFromFloat(0.9603)) {
			t.Fatalf("expected shifted brackets SL=1.0203 TP=0.9603, got SL=%s TP=%s", ord.Intent.SLPrice, ord.Intent.TPPrice)
		}
	})

	t.Run("first-tick repeg when GetBestQuoteFn unavailable", func(t *testing.T) {
		b := NewDryRunBroker(decimal.NewFromFloat(1000.0), DryRunConfig{
			MaxSlots:        3,
			AccountLeverage: 8.0,
		})
		defer b.Close()
		b.GetExchangeFilterFn = func(symbol string) (model.ExchangeFilter, bool) {
			return model.ExchangeFilter{
				TickSize: decimal.NewFromFloat(0.0001),
				StepSize: decimal.NewFromFloat(1),
			}, true
		}

		intent := model.OrderIntent{
			ClientOrderID: "REPEG_TICK_1",
			Symbol:        "SYM2USDT",
			Side:          model.SideShort,
			Qty:           decimal.NewFromFloat(10),
			LimitPrice:    decimal.NewFromFloat(1.0000),
			SLPrice:       decimal.NewFromFloat(1.0200),
			TPPrice:       decimal.NewFromFloat(0.9600),
			ATRAtEntry:    decimal.NewFromFloat(0.015),
			CreatedAt:     now,
		}
		ok, err := b.SubmitLimitEntry(intent)
		if !ok || err != nil {
			t.Fatalf("SubmitLimitEntry failed: %v", err)
		}

		b.OnRealtimeTick("SYM2USDT", 1.0001, 1.0002, 1.0001, 0, 0, false, now.Add(20*time.Millisecond))

		b.Mu.Lock()
		ord := b.PendingOrders["SYM2USDT"]
		b.Mu.Unlock()
		if ord == nil || !ord.GTXValidated || !ord.Intent.LimitPrice.Equal(decimal.NewFromFloat(1.0002)) {
			t.Fatalf("expected first-tick repeg to 1.0002 with GTXValidated=true, got %+v", ord)
		}
	})

	t.Run("excessive drift rejected cleanly without holding slot", func(t *testing.T) {
		b := NewDryRunBroker(decimal.NewFromFloat(1000.0), DryRunConfig{
			MaxSlots:              3,
			AccountLeverage:       8.0,
			MaxEntryRepegAttempts: 3,
			MaxEntryRepegDriftPct: 0.0005,
		})
		defer b.Close()
		b.GetExchangeFilterFn = func(symbol string) (model.ExchangeFilter, bool) {
			return model.ExchangeFilter{
				TickSize: decimal.NewFromFloat(0.0001),
				StepSize: decimal.NewFromFloat(1),
			}, true
		}
		b.GetBestQuoteFn = func(symbol string) (float64, float64, bool) {
			return 0.9960, 0.9962, true // LONG target bid=0.9960 -> -0.40% jauh di atas 0.05%
		}

		intent := model.OrderIntent{
			ClientOrderID: "REPEG_DRIFT_REJECT",
			Symbol:        "SYM3USDT",
			Side:          model.SideLong,
			Qty:           decimal.NewFromFloat(10),
			LimitPrice:    decimal.NewFromFloat(1.0000),
			SLPrice:       decimal.NewFromFloat(0.9800),
			TPPrice:       decimal.NewFromFloat(1.0400),
			ATRAtEntry:    decimal.NewFromFloat(0.015),
			CreatedAt:     now,
		}
		ok, err := b.SubmitLimitEntry(intent)
		if ok || err == nil {
			t.Fatalf("expected drift rejection, got ok=%v err=%v", ok, err)
		}
		if b.GetActiveSlotCount() != 0 || b.HasActiveOrderOrPosition("SYM3USDT") {
			t.Fatalf("expected 0 active slots after rejected entry")
		}
	})
}

func TestDryRunBroker_AttachSignalAuditID(t *testing.T) {
	b := NewDryRunBroker(decimal.NewFromFloat(1000.0), DryRunConfig{
		MaxSlots:        3,
		AccountLeverage: 8.0,
	})
	defer b.Close()

	now := time.Now().UTC()
	intent := model.OrderIntent{
		ClientOrderID: "CID_AUDIT_DRY",
		Symbol:        "ADAUSDT",
		Side:          model.SideLong,
		Qty:           decimal.NewFromFloat(10),
		LimitPrice:    decimal.NewFromFloat(1.000),
		SLPrice:       decimal.NewFromFloat(0.980),
		TPPrice:       decimal.NewFromFloat(1.040),
		ATRAtEntry:    decimal.NewFromFloat(0.015),
		CreatedAt:     now,
	}
	if ok, err := b.SubmitLimitEntry(intent); !ok || err != nil {
		t.Fatalf("SubmitLimitEntry failed: %v", err)
	}

	b.OnRealtimeTick("ADAUSDT", 1.000, 1.001, 1.000, 0, 0, false, now.Add(10*time.Millisecond))
	b.AttachSignalAuditID("ADAUSDT", "CID_AUDIT_DRY", 777)

	// Fill posisi -> SignalAuditID harus terbawa ke OpenPosition
	b.OnRealtimeTick("ADAUSDT", 1.000, 1.001, 1.000, 1.000, 15, true, now.Add(1*time.Second))
	b.Mu.Lock()
	pos := b.OpenPositions["ADAUSDT"]
	b.Mu.Unlock()
	if pos == nil || pos.SignalAuditID != 777 {
		t.Fatalf("expected opened position to inherit SignalAuditID=777, got %+v", pos)
	}
}

func TestLiveBroker_PreRepegAndGTX5022RetryWithAttachAuditID(t *testing.T) {
	b := NewBinanceLiveBroker(LiveBrokerConfig{
		MaxSlots:            3,
		MaxDailyDrawdownPct: -0.05,
		MaxAccountStaleness: 60 * time.Second,
	})
	defer b.Close()

	if b.Cfg.LimitOrderTimeout != 150*time.Second {
		t.Fatalf("expected LiveBroker default LimitOrderTimeout 150s, got %s", b.Cfg.LimitOrderTimeout)
	}

	now := time.Now().UTC()
	b.HandleAccountUpdate(decimal.NewFromFloat(1000.0), decimal.Zero, decimal.NewFromFloat(1000.0), nil, now)
	b.GetExchangeFilterFn = func(symbol string) (model.ExchangeFilter, bool) {
		return model.ExchangeFilter{
			TickSize: decimal.NewFromFloat(0.0001),
			StepSize: decimal.NewFromFloat(1),
		}, true
	}

	var quoteCalls atomic.Int32
	b.GetBestQuoteFn = func(symbol string) (float64, float64, bool) {
		if quoteCalls.Add(1) == 1 {
			return 0.9999, 1.0001, true // Pre-submit aman (limit=1.0000 > bid=0.9999)
		}
		return 1.0002, 1.0003, true // Saat retry -5022, ask naik ke 1.0003 (+0.03% <= 0.05%)
	}

	var attempts atomic.Int32
	var seenClientIDs []string
	var seenLimits []decimal.Decimal
	b.PlaceEntryFn = func(ctx context.Context, intent model.OrderIntent) (int64, error) {
		n := attempts.Add(1)
		seenClientIDs = append(seenClientIDs, intent.ClientOrderID)
		seenLimits = append(seenLimits, intent.LimitPrice)
		if n == 1 {
			return 0, fmt.Errorf("binance API error: code=-5022 msg=Due to the order could not be executed as maker, the Post Only order will be rejected.")
		}
		return 555111, nil
	}

	intent := model.OrderIntent{
		ClientOrderID: "LIVE_GTX_1",
		Symbol:        "SOLUSDT",
		Side:          model.SideShort,
		Qty:           decimal.NewFromFloat(10),
		LimitPrice:    decimal.NewFromFloat(1.0000),
		SLPrice:       decimal.NewFromFloat(1.0200),
		TPPrice:       decimal.NewFromFloat(0.9600),
		TP1Price:      decimal.NewFromFloat(0.9800),
		ATRAtEntry:    decimal.NewFromFloat(0.015),
		CreatedAt:     now,
	}

	ok, err := b.SubmitLimitEntry(intent)
	if !ok || err != nil {
		t.Fatalf("expected live GTX retry to succeed, got ok=%v err=%v", ok, err)
	}
	if len(seenClientIDs) != 2 || seenClientIDs[0] != "LIVE_GTX_1" || !strings.HasPrefix(seenClientIDs[1], "live_repeg_SOLUSDT_") {
		t.Fatalf("unexpected retry ClientOrderIDs: %v", seenClientIDs)
	}
	if !seenLimits[1].Equal(decimal.NewFromFloat(1.0003)) {
		t.Fatalf("expected retry LimitPrice 1.0003, got %s", seenLimits[1])
	}

	b.AttachSignalAuditID("SOLUSDT", "LIVE_GTX_1", 888)

	b.Mu.Lock()
	defer b.Mu.Unlock()
	if _, leaked := b.OrdersByClient["LIVE_GTX_1"]; leaked {
		t.Fatalf("old clientOrderID LIVE_GTX_1 should be removed after re-peg swap")
	}
	newCID := seenClientIDs[1]
	rec := b.OrdersByClient[newCID]
	if rec == nil || rec.ExchangeOrderID != 555111 || !rec.SLPrice.Equal(decimal.NewFromFloat(1.0203)) || rec.SignalAuditID != 888 {
		t.Fatalf("unexpected live order record after repeg+audit: %+v", rec)
	}
	if b.PositionClientOrderIDs["SOLUSDT"] != newCID {
		t.Fatalf("expected PositionClientOrderIDs updated to %s, got %q", newCID, b.PositionClientOrderIDs["SOLUSDT"])
	}
}

func TestLiveBroker_PreRepegExceedsMaxDriftAbortsCleanly(t *testing.T) {
	b := NewBinanceLiveBroker(LiveBrokerConfig{
		MaxSlots:              3,
		MaxDailyDrawdownPct:   -0.05,
		MaxAccountStaleness:   60 * time.Second,
		MaxEntryRepegAttempts: 3,
		MaxEntryRepegDriftPct: 0.0005,
	})
	defer b.Close()

	now := time.Now().UTC()
	b.HandleAccountUpdate(decimal.NewFromFloat(1000.0), decimal.Zero, decimal.NewFromFloat(1000.0), nil, now)
	b.GetExchangeFilterFn = func(symbol string) (model.ExchangeFilter, bool) {
		return model.ExchangeFilter{
			TickSize: decimal.NewFromFloat(0.0001),
			StepSize: decimal.NewFromFloat(1),
		}, true
	}
	b.GetBestQuoteFn = func(symbol string) (float64, float64, bool) {
		return 1.0050, 1.0060, true // +0.60% jauh melampaui batas 0.05%
	}
	var placeCalls atomic.Int32
	b.PlaceEntryFn = func(ctx context.Context, intent model.OrderIntent) (int64, error) {
		placeCalls.Add(1)
		return 1, nil
	}

	intent := model.OrderIntent{
		ClientOrderID: "LIVE_DRIFT_ABORT",
		Symbol:        "DOGEUSDT",
		Side:          model.SideShort,
		Qty:           decimal.NewFromFloat(10),
		LimitPrice:    decimal.NewFromFloat(1.0000),
		SLPrice:       decimal.NewFromFloat(1.0200),
		TPPrice:       decimal.NewFromFloat(0.9600),
		ATRAtEntry:    decimal.NewFromFloat(0.015),
		CreatedAt:     now,
	}

	ok, err := b.SubmitLimitEntry(intent)
	if ok || err == nil || !strings.Contains(err.Error(), "drift_") {
		t.Fatalf("expected pre-repeg drift rejection, got ok=%v err=%v", ok, err)
	}
	if placeCalls.Load() != 0 {
		t.Fatalf("expected 0 PlaceEntryFn calls when pre-repeg aborts, got %d", placeCalls.Load())
	}
	if b.GetActiveSlotCount() != 0 || b.HasActiveOrderOrPosition("DOGEUSDT") {
		t.Fatalf("expected 0 reserved slots after abort")
	}
}

func TestLiveBroker_OfflineReconciliation_MissedFill_And_OfflineClose(t *testing.T) {
	t.Run("timeout -2011 checks QueryOrderFn and arms SL/TP if filled during offline outage", func(t *testing.T) {
		b := NewBinanceLiveBroker(LiveBrokerConfig{
			MaxSlots:            3,
			MaxDailyDrawdownPct: -0.05,
			MaxAccountStaleness: 60 * time.Second,
			LimitOrderTimeout:   150 * time.Second,
		})
		defer b.Close()

		t0 := time.Now().UTC().Add(-200 * time.Second)
		b.HandleAccountUpdate(decimal.NewFromFloat(1000.0), decimal.Zero, decimal.NewFromFloat(1000.0), nil, time.Now().UTC())

		b.PlaceEntryFn = func(ctx context.Context, intent model.OrderIntent) (int64, error) {
			return 444111, nil
		}
		b.CancelOrderFn = func(ctx context.Context, symbol string, orderID int64, clientOrderID string) error {
			return fmt.Errorf("binance error code=-2011 Unknown order sent")
		}
		b.QueryOrderFn = func(ctx context.Context, symbol, clientOrderID string) (*model.LiveOrderRecord, error) {
			return &model.LiveOrderRecord{
				ClientOrderID:       clientOrderID,
				ExchangeOrderID:     444111,
				Symbol:              symbol,
				Side:                model.SideShort,
				IsEntry:             true,
				Status:              model.StatusFilled,
				TargetQty:           decimal.NewFromFloat(5),
				CumulativeFilledQty: decimal.NewFromFloat(5),
				AvgPrice:            decimal.NewFromFloat(100.0),
			}, nil
		}
		b.FetchAccountFn = func(ctx context.Context) (decimal.Decimal, decimal.Decimal, decimal.Decimal, map[string]model.LivePosition, error) {
			return decimal.NewFromFloat(1000.0), decimal.Zero, decimal.NewFromFloat(950.0), map[string]model.LivePosition{
				"SOLUSDT": {Symbol: "SOLUSDT", Side: model.SideShort, Qty: decimal.NewFromFloat(5), EntryPrice: decimal.NewFromFloat(100.0)},
			}, nil
		}

		var slPlaced, tpPlaced atomic.Int32
		b.PlaceAlgoOrderFn = func(ctx context.Context, symbol string, side model.Side, orderType string, qty, triggerPrice decimal.Decimal, clientAlgoID string) (int64, error) {
			if orderType == "STOP_MARKET" {
				slPlaced.Add(1)
				return 801, nil
			}
			tpPlaced.Add(1)
			return 802, nil
		}

		ok, err := b.SubmitLimitEntry(model.OrderIntent{
			ClientOrderID: "OFFLINE_FILL_SOL",
			Symbol:        "SOLUSDT",
			Side:          model.SideShort,
			Qty:           decimal.NewFromFloat(5),
			LimitPrice:    decimal.NewFromFloat(100.0),
			SLPrice:       decimal.NewFromFloat(103.0),
			TPPrice:       decimal.NewFromFloat(94.0),
			ATRAtEntry:    decimal.NewFromFloat(2.0),
			CreatedAt:     t0,
		})
		if !ok || err != nil {
			t.Fatalf("SubmitLimitEntry failed: ok=%v err=%v", ok, err)
		}
		b.Mu.Lock()
		b.OrdersByClient["OFFLINE_FILL_SOL"].CreatedAt = t0
		b.Mu.Unlock()

		// Simulasikan internet pulih setelah 200 detik dan Worker 4 mengecek timeout
		b.CheckPendingEntryTimeouts(time.Now().UTC())

		deadline := time.Now().Add(5 * time.Second)
		var protAcked bool
		for time.Now().Before(deadline) {
			b.Mu.Lock()
			prot := b.Protections["SOLUSDT"]
			protAcked = prot != nil && prot.SLStatus == model.ProtectionAcked
			b.Mu.Unlock()
			if slPlaced.Load() > 0 && tpPlaced.Load() > 0 && protAcked {
				break
			}
			time.Sleep(10 * time.Millisecond)
		}
		if slPlaced.Load() != 1 || tpPlaced.Load() != 1 {
			t.Fatalf("expected SL & TP algo orders armed after -2011 QueryOrder recovery, got SL=%d TP=%d", slPlaced.Load(), tpPlaced.Load())
		}
		if !protAcked {
			t.Fatalf("expected ProtectionAcked on SOLUSDT")
		}
	})

	t.Run("RefreshAccount cleans offline-closed position and cancels orphan algo orders", func(t *testing.T) {
		b := NewBinanceLiveBroker(LiveBrokerConfig{
			MaxSlots:            3,
			MaxDailyDrawdownPct: -0.05,
			MaxAccountStaleness: 60 * time.Second,
		})
		defer b.Close()

		deletedCh := make(chan string, 2)
		b.OnPositionDeletedFn = func(sym string) { deletedCh <- sym }

		var canceledAlgos []int64
		var mu sync.Mutex
		b.CancelAlgoOrderFn = func(ctx context.Context, symbol string, algoID int64) error {
			mu.Lock()
			canceledAlgos = append(canceledAlgos, algoID)
			mu.Unlock()
			return nil
		}
		var canceledTP1 int64
		b.CancelOrderFn = func(ctx context.Context, symbol string, orderID int64, clientOrderID string) error {
			canceledTP1 = orderID
			return nil
		}

		// Posisi BTCUSDT aktif & terproteksi sejak 5 menit lalu (> grace 15s)
		b.RestoreOpenPosition(&LiveOpenPosition{
			Symbol:         "BTCUSDT",
			Side:           model.SideShort,
			Qty:            decimal.NewFromFloat(0.5),
			InitialQty:     decimal.NewFromFloat(0.5),
			EntryPrice:     decimal.NewFromFloat(65000.0),
			SLOrderID:      701,
			SLClientAlgoID: "ALGO_SL_701",
			SLPrice:        decimal.NewFromFloat(66000.0),
			TPOrderID:      702,
			TPClientAlgoID: "ALGO_TP_702",
			TPPrice:        decimal.NewFromFloat(63000.0),
			TP1OrderID:     703,
			TP1Price:       decimal.NewFromFloat(64000.0),
			ATRAtEntry:     decimal.NewFromFloat(500.0),
			OpenTime:       time.Now().UTC().Add(-5 * time.Minute),
		})

		// Snapshot REST Binance mengembalikan positions kosong (sudah tutup SL/TP di bursa saat offline)
		b.FetchAccountFn = func(ctx context.Context) (decimal.Decimal, decimal.Decimal, decimal.Decimal, map[string]model.LivePosition, error) {
			return decimal.NewFromFloat(990.0), decimal.Zero, decimal.NewFromFloat(990.0), map[string]model.LivePosition{}, nil
		}

		if err := b.RefreshAccount(context.Background()); err != nil {
			t.Fatalf("RefreshAccount failed: %v", err)
		}

		b.Mu.Lock()
		_, stillActive := b.ActivePositions["BTCUSDT"]
		_, stillProt := b.Protections["BTCUSDT"]
		b.Mu.Unlock()
		if stillActive || stillProt {
			t.Fatalf("expected stale BTCUSDT position and protection cleared, active=%v prot=%v", stillActive, stillProt)
		}
		select {
		case deletedSym := <-deletedCh:
			if deletedSym != "BTCUSDT" {
				t.Fatalf("expected OnPositionDeletedFn('BTCUSDT'), got %q", deletedSym)
			}
		case <-time.After(1 * time.Second):
			t.Fatalf("timeout waiting for OnPositionDeletedFn('BTCUSDT')")
		}
		mu.Lock()
		gotAlgos := append([]int64(nil), canceledAlgos...)
		mu.Unlock()
		if len(gotAlgos) != 2 || canceledTP1 != 703 {
			t.Fatalf("expected orphan SL/TP algos (701,702) and TP1 (703) canceled, got algos=%v tp1=%d", gotAlgos, canceledTP1)
		}
	})

	t.Run("timeout -2011 checks QueryOrderFn alone even when FetchAccountFn nil", func(t *testing.T) {
		b := NewBinanceLiveBroker(LiveBrokerConfig{
			MaxSlots:            3,
			MaxDailyDrawdownPct: -0.05,
			MaxAccountStaleness: 60 * time.Second,
			LimitOrderTimeout:   150 * time.Second,
		})
		defer b.Close()

		t0 := time.Now().UTC().Add(-200 * time.Second)
		b.HandleAccountUpdate(decimal.NewFromFloat(1000.0), decimal.Zero, decimal.NewFromFloat(1000.0), nil, time.Now().UTC())
		b.PlaceEntryFn = func(ctx context.Context, intent model.OrderIntent) (int64, error) {
			return 444222, nil
		}
		b.CancelOrderFn = func(ctx context.Context, symbol string, orderID int64, clientOrderID string) error {
			return fmt.Errorf("binance API error code=-2011 msg=Unknown order sent")
		}
		b.QueryOrderFn = func(ctx context.Context, symbol, clientOrderID string) (*model.LiveOrderRecord, error) {
			return &model.LiveOrderRecord{
				ClientOrderID:       clientOrderID,
				ExchangeOrderID:     444222,
				Symbol:              symbol,
				Side:                model.SideShort,
				IsEntry:             true,
				Status:              model.StatusFilled,
				TargetQty:           decimal.NewFromFloat(2),
				CumulativeFilledQty: decimal.NewFromFloat(2),
				AvgPrice:            decimal.NewFromFloat(2000.0),
			}, nil
		}
		var slPlaced atomic.Int32
		b.PlaceAlgoOrderFn = func(ctx context.Context, symbol string, side model.Side, orderType string, qty, triggerPrice decimal.Decimal, clientAlgoID string) (int64, error) {
			if orderType == "STOP_MARKET" {
				slPlaced.Add(1)
			}
			return 901, nil
		}

		if ok, err := b.SubmitLimitEntry(model.OrderIntent{
			ClientOrderID: "OFFLINE_ETH_2011",
			Symbol:        "ETHUSDT",
			Side:          model.SideShort,
			Qty:           decimal.NewFromFloat(2),
			LimitPrice:    decimal.NewFromFloat(2000.0),
			SLPrice:       decimal.NewFromFloat(2060.0),
			TPPrice:       decimal.NewFromFloat(1880.0),
			ATRAtEntry:    decimal.NewFromFloat(40.0),
			CreatedAt:     t0,
		}); !ok || err != nil {
			t.Fatalf("SubmitLimitEntry failed: %v", err)
		}
		b.Mu.Lock()
		b.OrdersByClient["OFFLINE_ETH_2011"].CreatedAt = t0
		b.Mu.Unlock()

		b.CheckPendingEntryTimeouts(time.Now().UTC())
		deadline := time.Now().Add(2 * time.Second)
		for time.Now().Before(deadline) {
			if slPlaced.Load() > 0 {
				break
			}
			time.Sleep(10 * time.Millisecond)
		}
		if slPlaced.Load() != 1 {
			t.Fatalf("expected SL algo order placed via QueryOrderFn fallback, got %d", slPlaced.Load())
		}
	})
}

func TestDryRunBroker_CircuitBreakerCancelsPendingOrders(t *testing.T) {
	b := NewDryRunBroker(decimal.NewFromFloat(1000.0), DryRunConfig{
		MaxSlots:            3,
		MaxDailyDrawdownPct: -0.03,
		AccountLeverage:     5.0,
		LimitOrderTimeout:   150 * time.Second,
	})
	defer b.Close()

	now := time.Now().UTC()
	b.Mu.Lock()
	b.SessionDayEpochUTC = now.Unix() / 86400
	b.SessionStartEquity = decimal.NewFromFloat(1000.0)
	b.Mu.Unlock()

	ok, err := b.SubmitLimitEntry(model.OrderIntent{
		ClientOrderID: "CB_PENDING_1",
		Symbol:        "ETHUSDT",
		Side:          model.SideShort,
		Qty:           decimal.NewFromFloat(1),
		LimitPrice:    decimal.NewFromFloat(2000.0),
		SLPrice:       decimal.NewFromFloat(2050.0),
		TPPrice:       decimal.NewFromFloat(1900.0),
		ATRAtEntry:    decimal.NewFromFloat(25.0),
		CreatedAt:     now,
	})
	if !ok || err != nil {
		t.Fatalf("SubmitLimitEntry failed: ok=%v err=%v", ok, err)
	}

	// Turunkan realized equity menembus -3% drawdown (-40 USDT -> -4%)
	b.Mu.Lock()
	b.RealizedEquityUSDT = decimal.NewFromFloat(960.0)
	b.Mu.Unlock()

	// Tick aggTrade yang seharusnya mengisi order tidak boleh mengisi karena CB harus membatalkan PendingOrders
	b.OnRealtimeTick("ETHUSDT", 1999.0, 2000.0, 1999.5, 2000.0, 5.0, false, now.Add(1*time.Second))

	b.Mu.Lock()
	pendingCount := len(b.PendingOrders)
	openCount := len(b.OpenPositions)
	tripped := b.CircuitBreakerTripped
	b.Mu.Unlock()
	if !tripped || pendingCount != 0 || openCount != 0 {
		t.Fatalf("expected CB tripped and all pending orders canceled without filling, tripped=%v pending=%d open=%d", tripped, pendingCount, openCount)
	}
}

func TestLiveBroker_ReserveEntryIntent_NoPartialFillDoubleCount(t *testing.T) {
	b := NewBinanceLiveBroker(LiveBrokerConfig{
		MaxSlots:            2,
		MaxDailyDrawdownPct: -0.05,
		MaxAccountStaleness: 60 * time.Second,
	})
	defer b.Close()

	now := time.Now().UTC()
	b.HandleAccountUpdate(decimal.NewFromFloat(1000.0), decimal.Zero, decimal.NewFromFloat(1000.0), nil, now)

	// Simulasikan BTCUSDT sudah partial fill (ada di ActivePositions DAN OrdersByClient StatusPartiallyFilled) -> harus tetap 1 slot
	b.Mu.Lock()
	b.ActivePositions["BTCUSDT"] = decimal.NewFromFloat(0.2)
	b.OrdersByClient["BTC_PARTIAL"] = &model.LiveOrderRecord{
		ClientOrderID:       "BTC_PARTIAL",
		ExchangeOrderID:     101,
		Symbol:              "BTCUSDT",
		Side:                model.SideShort,
		IsEntry:             true,
		Status:              model.StatusPartiallyFilled,
		TargetQty:           decimal.NewFromFloat(1.0),
		CumulativeFilledQty: decimal.NewFromFloat(0.2),
		CreatedAt:           now,
	}
	b.Mu.Unlock()

	// Slot ke-2 (ETHUSDT) wajib berhasil direservasi (tidak kena double-count 2 >= 2)
	ok, err := b.ReserveEntryIntent(model.OrderIntent{
		ClientOrderID: "ETH_SLOT_2",
		Symbol:        "ETHUSDT",
		Side:          model.SideShort,
		Qty:           decimal.NewFromFloat(1.0),
		LimitPrice:    decimal.NewFromFloat(2000.0),
		SLPrice:       decimal.NewFromFloat(2050.0),
		TPPrice:       decimal.NewFromFloat(1900.0),
		ATRAtEntry:    decimal.NewFromFloat(25.0),
		CreatedAt:     now,
	})
	if !ok || err != nil {
		t.Fatalf("expected 2nd distinct slot ETHUSDT reserved when BTCUSDT is partially filled, got ok=%v err=%v", ok, err)
	}
}

func TestLiveBroker_CheckPendingEntryTimeouts_PartialFillAndOfflineCloseCleanup(t *testing.T) {
	t.Run("cancels StatusPartiallyFilled remainder and updates InitialQtys", func(t *testing.T) {
		b := NewBinanceLiveBroker(LiveBrokerConfig{
			MaxSlots:            3,
			MaxDailyDrawdownPct: -0.05,
			MaxAccountStaleness: 60 * time.Second,
			LimitOrderTimeout:   150 * time.Second,
		})
		defer b.Close()

		t0 := time.Now().UTC().Add(-200 * time.Second)
		var cancelCalls atomic.Int32
		b.CancelOrderFn = func(ctx context.Context, symbol string, orderID int64, clientOrderID string) error {
			cancelCalls.Add(1)
			return nil
		}

		b.Mu.Lock()
		b.ActivePositions["SOLUSDT"] = decimal.NewFromFloat(4.0)
		b.InitialQtys["SOLUSDT"] = decimal.NewFromFloat(10.0)
		b.OrdersByClient["SOL_PARTIAL"] = &model.LiveOrderRecord{
			ClientOrderID:       "SOL_PARTIAL",
			ExchangeOrderID:     505,
			Symbol:              "SOLUSDT",
			Side:                model.SideShort,
			IsEntry:             true,
			Status:              model.StatusPartiallyFilled,
			TargetQty:           decimal.NewFromFloat(10.0),
			CumulativeFilledQty: decimal.NewFromFloat(4.0),
			CreatedAt:           t0,
		}
		b.OrdersByExchangeID[505] = b.OrdersByClient["SOL_PARTIAL"]
		b.Mu.Unlock()

		b.CheckPendingEntryTimeouts(time.Now().UTC())
		if cancelCalls.Load() != 1 {
			t.Fatalf("expected 1 CancelOrderFn call for timed-out StatusPartiallyFilled order, got %d", cancelCalls.Load())
		}
		b.Mu.Lock()
		_, stillInMap := b.OrdersByClient["SOL_PARTIAL"]
		initQty := b.InitialQtys["SOLUSDT"]
		b.Mu.Unlock()
		if stillInMap || !initQty.Equal(decimal.NewFromFloat(4.0)) {
			t.Fatalf("expected partial order deleted and InitialQtys updated to 4.0, stillInMap=%v initQty=%s", stillInMap, initQty)
		}
	})

	t.Run("-2011 filled and already closed offline cleans up order without infinite loop", func(t *testing.T) {
		b := NewBinanceLiveBroker(LiveBrokerConfig{
			MaxSlots:            3,
			MaxDailyDrawdownPct: -0.05,
			MaxAccountStaleness: 60 * time.Second,
			LimitOrderTimeout:   150 * time.Second,
		})
		defer b.Close()

		t0 := time.Now().UTC().Add(-200 * time.Second)
		var cancelCalls atomic.Int32
		b.CancelOrderFn = func(ctx context.Context, symbol string, orderID int64, clientOrderID string) error {
			cancelCalls.Add(1)
			return fmt.Errorf("binance error code=-2011 Unknown order sent")
		}
		b.QueryOrderFn = func(ctx context.Context, symbol, clientOrderID string) (*model.LiveOrderRecord, error) {
			return &model.LiveOrderRecord{
				ClientOrderID:       clientOrderID,
				ExchangeOrderID:     606,
				Symbol:              symbol,
				Side:                model.SideShort,
				IsEntry:             true,
				Status:              model.StatusFilled,
				TargetQty:           decimal.NewFromFloat(5),
				CumulativeFilledQty: decimal.NewFromFloat(5),
				AvgPrice:            decimal.NewFromFloat(100.0),
			}, nil
		}
		b.FetchAccountFn = func(ctx context.Context) (decimal.Decimal, decimal.Decimal, decimal.Decimal, map[string]model.LivePosition, error) {
			return decimal.NewFromFloat(1000.0), decimal.Zero, decimal.NewFromFloat(1000.0), map[string]model.LivePosition{}, nil
		}

		b.Mu.Lock()
		b.OrdersByClient["OFFLINE_CLOSED_XRP"] = &model.LiveOrderRecord{
			ClientOrderID:   "OFFLINE_CLOSED_XRP",
			ExchangeOrderID: 606,
			Symbol:          "XRPUSDT",
			Side:            model.SideShort,
			IsEntry:         true,
			Status:          model.StatusNew,
			TargetQty:       decimal.NewFromFloat(5),
			CreatedAt:       t0,
		}
		b.OrdersByExchangeID[606] = b.OrdersByClient["OFFLINE_CLOSED_XRP"]
		b.Mu.Unlock()

		b.CheckPendingEntryTimeouts(time.Now().UTC())
		// Panggilan ke-2 tidak boleh lagi memanggil CancelOrderFn (tidak infinite loop)
		b.CheckPendingEntryTimeouts(time.Now().UTC())

		if cancelCalls.Load() != 1 {
			t.Fatalf("expected exactly 1 CancelOrderFn call (cleaned up after offline close), got %d", cancelCalls.Load())
		}
		if b.GetActiveSlotCount() != 0 {
			t.Fatalf("expected 0 active slots after offline-closed cleanup, got %d", b.GetActiveSlotCount())
		}
	})
}

func TestLiveBroker_ExecuteProtectionPlan_GhostOrderGuardOnStaleGeneration(t *testing.T) {
	b := NewBinanceLiveBroker(LiveBrokerConfig{
		MaxSlots:            3,
		MaxDailyDrawdownPct: -0.05,
	})
	defer b.Close()

	var mu sync.Mutex
	var canceledAlgos []int64
	b.PlaceAlgoOrderFn = func(ctx context.Context, symbol string, side model.Side, orderType string, qty, triggerPrice decimal.Decimal, clientAlgoID string) (int64, error) {
		// Simulasikan PlanGeneration sudah naik ke 2 saat order baru sedang dikirim
		b.Mu.Lock()
		if p := b.Protections[symbol]; p != nil {
			p.PlanGeneration = 2
		}
		b.Mu.Unlock()
		return 9001, nil
	}
	b.CancelAlgoOrderFn = func(ctx context.Context, symbol string, algoID int64) error {
		mu.Lock()
		canceledAlgos = append(canceledAlgos, algoID)
		mu.Unlock()
		return nil
	}

	b.Mu.Lock()
	b.Protections["ADAUSDT"] = &model.LivePositionProtection{
		Symbol:         "ADAUSDT",
		Side:           model.SideShort,
		PlanGeneration: 1,
		SLOrderID:      1001,
		SLStatus:       model.ProtectionAcked,
	}
	b.Mu.Unlock()

	b.executeProtectionPlan(model.ProtectionPlanAction{
		Symbol:         "ADAUSDT",
		Generation:     1,
		CancelSLID:     1001,
		NeedNewSL:      true,
		ExitSide:       model.SideLong,
		TargetQty:      decimal.NewFromFloat(100),
		SLPrice:        decimal.NewFromFloat(0.55),
		ClientSLAlgoID: "ALGO_SL_ADA_STALE",
	})

	mu.Lock()
	got := append([]int64(nil), canceledAlgos...)
	mu.Unlock()
	// Wajib membatalkan orphan baru (9001) dan TIDAK boleh membatalkan SL lama (1001)
	if len(got) != 1 || got[0] != 9001 {
		t.Fatalf("expected only orphan new SL 9001 canceled (and old SL 1001 preserved), got %v", got)
	}
}

func TestLiveBroker_ToProtectionConfigUsesConfiguredFeesAndSlippage(t *testing.T) {
	b := NewBinanceLiveBroker(LiveBrokerConfig{
		MaxSlots:     3,
		TakerFeeRate: 0.0003,
		SlippageRate: 0.0001,
	})
	defer b.Close()

	pc := b.toProtectionConfig()
	if !pc.TakerFeeRate.Equal(decimal.NewFromFloat(0.0003)) || !pc.SlippageRate.Equal(decimal.NewFromFloat(0.0001)) {
		t.Fatalf("expected TakerFeeRate=0.0003 SlippageRate=0.0001, got taker=%s slip=%s", pc.TakerFeeRate, pc.SlippageRate)
	}
}

func TestLiveBroker_ProcessTP1Executed_FullCloseCleansUpAndCancelsSiblings(t *testing.T) {
	b := NewBinanceLiveBroker(LiveBrokerConfig{
		MaxSlots:            3,
		MaxDailyDrawdownPct: -0.05,
		PartialTPEnabled:    true,
		PartialTP1Ratio:     0.50,
	})
	defer b.Close()

	var mu sync.Mutex
	var canceledAlgos []int64
	var canceledOrders []string
	var closedRec TradeClosedRecord
	var cooldownSym, cooldownReason string
	closedCh := make(chan struct{}, 1)

	b.CancelAlgoOrderFn = func(ctx context.Context, symbol string, algoID int64) error {
		mu.Lock()
		canceledAlgos = append(canceledAlgos, algoID)
		mu.Unlock()
		return nil
	}
	b.CancelOrderFn = func(ctx context.Context, symbol string, orderID int64, clientOrderID string) error {
		mu.Lock()
		canceledOrders = append(canceledOrders, clientOrderID)
		mu.Unlock()
		return nil
	}
	b.OnCooldownRecordedFn = func(symbol string, closedAt time.Time, exitReason string) {
		mu.Lock()
		cooldownSym = symbol
		cooldownReason = exitReason
		mu.Unlock()
	}
	b.OnTradeClosedFn = func(rec TradeClosedRecord) {
		mu.Lock()
		closedRec = rec
		mu.Unlock()
		closedCh <- struct{}{}
	}

	b.Mu.Lock()
	b.ActivePositions["DOGEUSDT"] = decimal.NewFromFloat(100)
	b.PositionSides["DOGEUSDT"] = model.SideShort
	b.PositionEntryPrices["DOGEUSDT"] = decimal.NewFromFloat(0.20)
	b.PositionOpenTimes["DOGEUSDT"] = time.Now().UTC().Add(-10 * time.Minute)
	b.Protections["DOGEUSDT"] = &model.LivePositionProtection{
		Symbol:    "DOGEUSDT",
		Side:      model.SideShort,
		SLOrderID: 5501,
		TPOrderID: 5502,
		SLPrice:   decimal.NewFromFloat(0.21),
		TPPrice:   decimal.NewFromFloat(0.18),
	}
	b.OrdersByClient["DOGE_PENDING_ENTRY"] = &model.LiveOrderRecord{
		ClientOrderID:   "DOGE_PENDING_ENTRY",
		ExchangeOrderID: 5509,
		Symbol:          "DOGEUSDT",
		IsEntry:         true,
		Status:          model.StatusNew,
	}
	b.Mu.Unlock()

	// TP1 menutup 100% sisa posisi (100 qty) -> wajib bersihkan semua map & batalkan sibling SL/TP & pending entry
	b.processTP1Executed("DOGEUSDT", decimal.NewFromFloat(100), decimal.NewFromFloat(0.19), "ALGO_TP1_DOGE", true)

	select {
	case <-closedCh:
	case <-time.After(2 * time.Second):
		t.Fatalf("timed out waiting for OnTradeClosedFn")
	}

	mu.Lock()
	defer mu.Unlock()
	if cooldownSym != "DOGEUSDT" || cooldownReason != "TAKE_PROFIT" {
		t.Fatalf("expected TAKE_PROFIT cooldown recorded synchronously, got sym=%s reason=%s", cooldownSym, cooldownReason)
	}
	if closedRec.ExitReason != "TAKE_PROFIT" || !closedRec.Qty.Equal(decimal.NewFromFloat(100)) {
		t.Fatalf("unexpected trade closed record: %+v", closedRec)
	}
	if len(canceledAlgos) != 2 {
		t.Fatalf("expected both sibling SL & TP algo orders canceled, got %v", canceledAlgos)
	}
	if len(canceledOrders) != 1 || canceledOrders[0] != "DOGE_PENDING_ENTRY" {
		t.Fatalf("expected pending entry order canceled, got %v", canceledOrders)
	}
	if b.HasActiveOrderOrPosition("DOGEUSDT") {
		t.Fatalf("expected DOGEUSDT completely cleared from active positions/orders")
	}
}

func TestLiveBroker_ReconcileAfterAccountSnapshot_PartialFillStaysPartiallyFilled(t *testing.T) {
	b := NewBinanceLiveBroker(LiveBrokerConfig{
		MaxSlots:            3,
		MaxDailyDrawdownPct: -0.05,
		MaxAccountStaleness: 60 * time.Second,
		LimitOrderTimeout:   150 * time.Second,
	})
	defer b.Close()

	var cancelCalls atomic.Int32
	b.CancelOrderFn = func(ctx context.Context, symbol string, orderID int64, clientOrderID string) error {
		cancelCalls.Add(1)
		return nil
	}

	now := time.Now().UTC()
	b.HandleAccountUpdate(decimal.NewFromFloat(1000.0), decimal.Zero, decimal.NewFromFloat(1000.0), nil, now)
	b.Mu.Lock()
	b.OrdersByClient["ENTRY_PARTIAL_MISS"] = &model.LiveOrderRecord{
		ClientOrderID:   "ENTRY_PARTIAL_MISS",
		ExchangeOrderID: 8001,
		Symbol:          "SOLUSDT",
		Side:            model.SideShort,
		IsEntry:         true,
		Status:          model.StatusNew,
		TargetQty:       decimal.NewFromFloat(10),
		LimitPrice:      decimal.NewFromFloat(150),
		SLPrice:         decimal.NewFromFloat(155),
		TPPrice:         decimal.NewFromFloat(140),
		ATRAtEntry:      decimal.NewFromFloat(3.0),
		CreatedAt:       now.Add(-200 * time.Second),
	}
	b.Mu.Unlock()

	// Snapshot menunjukkan baru terisi 4 dari 10 -> harus tetap StatusPartiallyFilled sehingga timeout membatalkan sisa 6
	b.reconcileAfterAccountSnapshot(map[string]model.LivePosition{
		"SOLUSDT": {
			Symbol:     "SOLUSDT",
			Side:       model.SideShort,
			Qty:        decimal.NewFromFloat(4),
			EntryPrice: decimal.NewFromFloat(150),
		},
	}, now)

	b.Mu.Lock()
	st := b.OrdersByClient["ENTRY_PARTIAL_MISS"].Status
	b.Mu.Unlock()
	if st != model.StatusPartiallyFilled {
		t.Fatalf("expected StatusPartiallyFilled after partial snapshot reconcile, got %s", st)
	}

	b.CheckPendingEntryTimeouts(now)
	if cancelCalls.Load() != 1 {
		t.Fatalf("expected CheckPendingEntryTimeouts to cancel remaining partial order, got %d", cancelCalls.Load())
	}
}

func TestLiveBroker_SubmitLimitEntry_QueryRecoveryIgnoresTerminalZeroFill(t *testing.T) {
	b := NewBinanceLiveBroker(LiveBrokerConfig{
		MaxSlots:            2,
		MaxDailyDrawdownPct: -0.05,
		MaxAccountStaleness: 60 * time.Second,
		EntryOrderType:      "LIMIT",
	})
	defer b.Close()

	now := time.Now().UTC()
	b.HandleAccountUpdate(decimal.NewFromFloat(1000), decimal.Zero, decimal.NewFromFloat(1000), nil, now)
	b.PlaceEntryFn = func(ctx context.Context, intent model.OrderIntent) (int64, error) {
		return 0, fmt.Errorf("request timeout")
	}
	b.QueryOrderFn = func(ctx context.Context, symbol, clientOrderID string) (*model.LiveOrderRecord, error) {
		return &model.LiveOrderRecord{
			ClientOrderID:       clientOrderID,
			ExchangeOrderID:     9011,
			Symbol:              symbol,
			Status:              model.StatusCanceled,
			CumulativeFilledQty: decimal.Zero,
		}, nil
	}

	ok, err := b.SubmitLimitEntry(model.OrderIntent{
		ClientOrderID: "ENTRY_CANCELED_ZERO",
		Symbol:        "ETHUSDT",
		Side:          model.SideShort,
		Qty:           decimal.NewFromFloat(1),
		LimitPrice:    decimal.NewFromFloat(2000),
		SLPrice:       decimal.NewFromFloat(2050),
		TPPrice:       decimal.NewFromFloat(1900),
		ATRAtEntry:    decimal.NewFromFloat(25),
		CreatedAt:     now,
	})
	if ok || err == nil {
		t.Fatalf("expected terminal zero-fill order to rollback cleanly, got ok=%v err=%v", ok, err)
	}
	if b.GetActiveSlotCount() != 0 {
		t.Fatalf("expected 0 active slots after terminal zero-fill rollback, got %d", b.GetActiveSlotCount())
	}
}

func TestRepegLimitEntryIntent_RejectsBelowMinNotional(t *testing.T) {
	intent := model.OrderIntent{
		ClientOrderID: "REPEG_MIN_NOTIONAL",
		Symbol:        "ADAUSDT",
		Side:          model.SideLong,
		Qty:           decimal.NewFromFloat(5.01),
		LimitPrice:    decimal.NewFromFloat(1.000),
		SLPrice:       decimal.NewFromFloat(0.950),
		TPPrice:       decimal.NewFromFloat(1.100),
		TP1Price:      decimal.NewFromFloat(1.040),
		ATRAtEntry:    decimal.NewFromFloat(0.050),
	}
	ef := model.ExchangeFilter{
		TickSize:    decimal.NewFromFloat(0.001),
		StepSize:    decimal.NewFromFloat(0.01),
		MinNotional: decimal.NewFromFloat(5.0),
	}
	// bestBid=0.997, bestAsk=1.001 -> repeg LONG memindahkan LimitPrice turun ke 0.997 -> notional = 5.01*0.997 = 4.99497 < 5.0
	_, ok, reason := repegLimitEntryIntent(intent, intent.LimitPrice, 0.997, 1.001, ef, 0.005)
	if ok || !strings.Contains(reason, "below_min") {
		t.Fatalf("expected repeg rejected below MinNotional, got ok=%v reason=%s", ok, reason)
	}
}

func TestLiveBroker_WSAccountUpdatePartialDoesNotClobberUPnLOrAvailBal(t *testing.T) {
	b := NewBinanceLiveBroker(LiveBrokerConfig{
		MaxSlots:        3,
		AccountLeverage: 8.0,
	})

	var restCalls atomic.Int32
	gate := make(chan struct{})
	b.FetchAccountFn = func(ctx context.Context) (decimal.Decimal, decimal.Decimal, decimal.Decimal, map[string]model.LivePosition, error) {
		restCalls.Add(1)
		<-gate
		return decimal.NewFromFloat(1000.0), decimal.NewFromFloat(21.0), decimal.NewFromFloat(800.0), map[string]model.LivePosition{
			"BTCUSDT": {Symbol: "BTCUSDT", Side: model.SideLong, Qty: decimal.NewFromFloat(1.0), EntryPrice: decimal.NewFromFloat(100.0), UnrealizedPnL: decimal.NewFromFloat(25.0)},
			"ETHUSDT": {Symbol: "ETHUSDT", Side: model.SideLong, Qty: decimal.NewFromFloat(1.0), EntryPrice: decimal.NewFromFloat(50.0), UnrealizedPnL: decimal.NewFromFloat(-4.0)},
		}, nil
	}

	t0 := time.Date(2026, 11, 20, 10, 0, 0, 0, time.UTC)
	b.HandleAccountUpdateEvent(model.AccountUpdateEvent{
		WalletBalance:    decimal.NewFromFloat(1000.0),
		AvailableBalance: decimal.NewFromFloat(850.0),
		UnrealizedPnL:    decimal.NewFromFloat(6.0),
		EventTime:        t0,
		IsFullSnapshot:   true,
		Positions: map[string]model.LivePosition{
			"BTCUSDT": {Symbol: "BTCUSDT", Side: model.SideLong, Qty: decimal.NewFromFloat(1.0), EntryPrice: decimal.NewFromFloat(100.0), UnrealizedPnL: decimal.NewFromFloat(10.0)},
			"ETHUSDT": {Symbol: "ETHUSDT", Side: model.SideLong, Qty: decimal.NewFromFloat(1.0), EntryPrice: decimal.NewFromFloat(50.0), UnrealizedPnL: decimal.NewFromFloat(-4.0)},
		},
	})

	b.Mu.Lock()
	b.ReservedEntryMargins["PEND_SOL"] = decimal.NewFromFloat(50.0)
	b.Mu.Unlock()

	// Partial WS ACCOUNT_UPDATE: only BTCUSDT changed, AvailableBalance=0 (not authoritative on WS delta)
	b.HandleAccountUpdateEvent(model.AccountUpdateEvent{
		WalletBalance:    decimal.NewFromFloat(1000.0),
		AvailableBalance: decimal.Zero,
		UnrealizedPnL:    decimal.Zero,
		EventTime:        t0.Add(2 * time.Second),
		IsFullSnapshot:   false,
		Positions: map[string]model.LivePosition{
			"BTCUSDT": {Symbol: "BTCUSDT", Side: model.SideLong, Qty: decimal.NewFromFloat(1.0), EntryPrice: decimal.NewFromFloat(100.0), UnrealizedPnL: decimal.NewFromFloat(25.0)},
		},
	})

	b.Mu.Lock()
	totalUPnL := b.UnrealizedPnLUSDT
	ethUPnL := b.PositionUnrealizedPnLs["ETHUSDT"]
	rawAvail := b.AvailableBalanceUSDT
	b.Mu.Unlock()

	if !totalUPnL.Equal(decimal.NewFromFloat(21.0)) {
		t.Fatalf("expected combined uPnL 21.0 (25 + (-4)), got %s", totalUPnL)
	}
	if !ethUPnL.Equal(decimal.NewFromFloat(-4.0)) {
		t.Fatalf("expected ETHUSDT uPnL -4.0 preserved, got %s", ethUPnL)
	}
	if rawAvail.LessThanOrEqual(decimal.Zero) {
		t.Fatalf("expected AvailableBalanceUSDT NOT overwritten to 0 by partial WS delta, got %s", rawAvail)
	}
	effAvail := b.GetAvailableBalanceUSDT()
	if effAvail.GreaterThan(rawAvail.Sub(decimal.NewFromFloat(50.0))) {
		t.Fatalf("expected GetAvailableBalanceUSDT (%s) to deduct ReservedEntryMargins 50.0 from %s", effAvail, rawAvail)
	}

	close(gate)
	b.Close()
	if restCalls.Load() != 1 {
		t.Fatalf("expected 1 debounced background RefreshAccount call, got %d", restCalls.Load())
	}
}

func TestLiveBroker_ExactNetPnLWithCommissionsAndMakerTP1(t *testing.T) {
	b := NewBinanceLiveBroker(LiveBrokerConfig{
		MaxSlots:         3,
		AccountLeverage:  8.0,
		EntryOrderType:   "LIMIT",
		PartialTPEnabled: true,
		PartialTP1Ratio:  0.5,
		MakerFeeRate:     0.0002,
		TakerFeeRate:     0.0005,
	})
	b.GetExchangeFilterFn = func(symbol string) (model.ExchangeFilter, bool) {
		return model.ExchangeFilter{
			TickSize:    decimal.NewFromFloat(0.01),
			StepSize:    decimal.NewFromFloat(0.01),
			MinNotional: decimal.NewFromFloat(5.0),
		}, true
	}

	b.HandleAccountUpdateEvent(model.AccountUpdateEvent{
		WalletBalance:    decimal.NewFromFloat(1000.0),
		AvailableBalance: decimal.NewFromFloat(1000.0),
		EventTime:        time.Now().UTC(),
		IsFullSnapshot:   true,
	})

	b.PlaceEntryFn = func(ctx context.Context, intent model.OrderIntent) (int64, error) {
		return 1001, nil
	}
	tp1ClientCh := make(chan string, 1)
	var tpAlgoClientID string
	var protMu sync.Mutex
	b.PlaceAlgoOrderFn = func(ctx context.Context, symbol string, side model.Side, orderType string, qty, triggerPrice decimal.Decimal, clientAlgoID string) (int64, error) {
		protMu.Lock()
		defer protMu.Unlock()
		if orderType == "STOP_MARKET" {
			return 2001, nil
		}
		tpAlgoClientID = clientAlgoID
		return 2002, nil
	}
	b.PlaceLimitCloseFn = func(ctx context.Context, symbol string, side model.Side, qty, price decimal.Decimal, clientOrderID string) (int64, string, error) {
		tp1ClientCh <- clientOrderID
		return 3001, clientOrderID, nil
	}
	b.CancelAlgoOrderFn = func(ctx context.Context, symbol string, algoID int64) error { return nil }
	b.CancelOrderFn = func(ctx context.Context, symbol string, exchangeOrderID int64, clientOrderID string) error {
		return nil
	}

	var recMu sync.Mutex
	var closed []TradeClosedRecord
	b.OnTradeClosedFn = func(rec TradeClosedRecord) {
		recMu.Lock()
		closed = append(closed, rec)
		recMu.Unlock()
	}

	intent := model.OrderIntent{
		ClientOrderID: "COMM_ENTRY_1",
		Symbol:        "ETHUSDT",
		Side:          model.SideLong,
		Qty:           decimal.NewFromFloat(2.0),
		LimitPrice:    decimal.NewFromFloat(100.0),
		SLPrice:       decimal.NewFromFloat(90.0),
		TPPrice:       decimal.NewFromFloat(120.0),
		TP1Price:      decimal.NewFromFloat(110.0),
		ATRAtEntry:    decimal.NewFromFloat(5.0),
		CreatedAt:     time.Now().UTC(),
	}
	ok, err := b.SubmitLimitEntry(intent)
	if !ok || err != nil {
		t.Fatalf("SubmitLimitEntry failed: ok=%v err=%v", ok, err)
	}

	// Maker LIMIT entry filled: actual commission = 0.40 USDT
	b.HandleUserDataOrderUpdateDetailed(model.OrderTradeUpdateEvent{
		ClientOrderID:   "COMM_ENTRY_1",
		ExchangeOrderID: 1001,
		Symbol:          "ETHUSDT",
		Status:          model.StatusFilled,
		CumFilledQty:    decimal.NewFromFloat(2.0),
		LastFilledQty:   decimal.NewFromFloat(2.0),
		AvgPrice:        decimal.NewFromFloat(100.0),
		Commission:      decimal.NewFromFloat(0.40),
		CommissionAsset: "USDT",
		IsMaker:         true,
		HasFillMeta:     true,
	})

	var tp1ClientID string
	select {
	case tp1ClientID = <-tp1ClientCh:
	case <-time.After(2 * time.Second):
		t.Fatalf("timed out waiting for TP1 limit order placement")
	}

	// Wait briefly until TP algo order ID is also registered
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		protMu.Lock()
		gotTP := tpAlgoClientID
		protMu.Unlock()
		b.Mu.Lock()
		p := b.Protections["ETHUSDT"]
		hasBoth := p != nil && p.TPOrderID == 2002 && p.TP1OrderID == 3001
		b.Mu.Unlock()
		if gotTP != "" && hasBoth {
			break
		}
		time.Sleep(5 * time.Millisecond)
	}

	// Maker TP1 fill (1.0 of 2.0): gross = (110-100)*1 = 10.0, pro-rated entryFee = 0.20, exitFee = 0.25 -> Net = 9.55
	b.HandleUserDataOrderUpdateDetailed(model.OrderTradeUpdateEvent{
		ClientOrderID:   tp1ClientID,
		ExchangeOrderID: 3001,
		Symbol:          "ETHUSDT",
		Status:          model.StatusFilled,
		CumFilledQty:    decimal.NewFromFloat(1.0),
		LastFilledQty:   decimal.NewFromFloat(1.0),
		AvgPrice:        decimal.NewFromFloat(110.0),
		Commission:      decimal.NewFromFloat(0.25),
		CommissionAsset: "USDT",
		IsMaker:         true,
		HasFillMeta:     true,
	})

	// Runner TP full close (1.0 of 2.0): RealizedProfit = 20.0, pro-rated entryFee = 0.20, exitFee = 0.50 -> Net = 19.30
	protMu.Lock()
	tpClient := tpAlgoClientID
	protMu.Unlock()
	b.HandleUserDataOrderUpdateDetailed(model.OrderTradeUpdateEvent{
		ClientOrderID:   tpClient,
		ExchangeOrderID: 2002,
		Symbol:          "ETHUSDT",
		Status:          model.StatusFilled,
		CumFilledQty:    decimal.NewFromFloat(1.0),
		LastFilledQty:   decimal.NewFromFloat(1.0),
		AvgPrice:        decimal.NewFromFloat(120.0),
		RealizedProfit:  decimal.NewFromFloat(20.0),
		Commission:      decimal.NewFromFloat(0.50),
		CommissionAsset: "USDT",
		IsMaker:         false,
		HasFillMeta:     true,
	})

	b.Close()
	recMu.Lock()
	defer recMu.Unlock()
	if len(closed) != 2 {
		t.Fatalf("expected 2 closed trade records (TP1 + runner), got %d: %+v", len(closed), closed)
	}
	var gotTP1, gotRunner *TradeClosedRecord
	for i := range closed {
		if closed[i].ExitReason == "PARTIAL_TAKE_PROFIT" {
			gotTP1 = &closed[i]
		} else if closed[i].ExitReason == "TAKE_PROFIT" {
			gotRunner = &closed[i]
		}
	}
	if gotTP1 == nil || !gotTP1.NetPnL.Equal(decimal.NewFromFloat(9.55)) {
		t.Fatalf("expected TP1 NetPnL 9.55, got %+v", gotTP1)
	}
	if gotRunner == nil || !gotRunner.NetPnL.Equal(decimal.NewFromFloat(19.30)) {
		t.Fatalf("expected Runner NetPnL 19.30, got %+v", gotRunner)
	}
}

func TestLiveBroker_ClosePositionZeroMapLeakReflection(t *testing.T) {
	assertAllBrokerMapsEmpty := func(t *testing.T, label string, b *BinanceLiveBroker) {
		t.Helper()
		v := reflect.ValueOf(b).Elem()
		vt := v.Type()
		for i := 0; i < v.NumField(); i++ {
			f := v.Field(i)
			if f.Kind() == reflect.Map && f.Len() != 0 {
				t.Fatalf("%s: map field %s leaked %d entries: %v", label, vt.Field(i).Name, f.Len(), f.Interface())
			}
		}
	}

	// Subcase A: normal SL full close
	b1 := NewBinanceLiveBroker(LiveBrokerConfig{MaxSlots: 3, AccountLeverage: 8.0, EntryOrderType: "LIMIT"})
	b1.HandleAccountUpdateEvent(model.AccountUpdateEvent{
		WalletBalance: decimal.NewFromFloat(1000.0), AvailableBalance: decimal.NewFromFloat(1000.0),
		EventTime: time.Now().UTC(), IsFullSnapshot: true,
	})
	slCh := make(chan string, 1)
	b1.PlaceEntryFn = func(ctx context.Context, intent model.OrderIntent) (int64, error) { return 4001, nil }
	b1.PlaceAlgoOrderFn = func(ctx context.Context, symbol string, side model.Side, orderType string, qty, triggerPrice decimal.Decimal, clientAlgoID string) (int64, error) {
		if orderType == "STOP_MARKET" {
			slCh <- clientAlgoID
			return 5001, nil
		}
		return 5002, nil
	}
	b1.CancelAlgoOrderFn = func(ctx context.Context, symbol string, algoID int64) error { return nil }
	b1.CancelOrderFn = func(ctx context.Context, symbol string, exchangeOrderID int64, clientOrderID string) error {
		return nil
	}

	_, err := b1.SubmitLimitEntry(model.OrderIntent{
		ClientOrderID: "LEAK_A", Symbol: "SOLUSDT", Side: model.SideLong,
		Qty: decimal.NewFromFloat(1.0), LimitPrice: decimal.NewFromFloat(100.0),
		SLPrice: decimal.NewFromFloat(95.0), TPPrice: decimal.NewFromFloat(115.0),
		ATRAtEntry: decimal.NewFromFloat(2.0), CreatedAt: time.Now().UTC(),
	})
	if err != nil {
		t.Fatalf("SubmitLimitEntry A failed: %v", err)
	}
	b1.HandleUserDataOrderUpdateDetailed(model.OrderTradeUpdateEvent{
		ClientOrderID: "LEAK_A", ExchangeOrderID: 4001, Symbol: "SOLUSDT",
		Status: model.StatusFilled, CumFilledQty: decimal.NewFromFloat(1.0), LastFilledQty: decimal.NewFromFloat(1.0),
		AvgPrice: decimal.NewFromFloat(100.0), Commission: decimal.NewFromFloat(0.02), CommissionAsset: "USDT", IsMaker: true, HasFillMeta: true,
	})
	slID := <-slCh
	// Ensure TP algo order is also stored before closing
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		b1.Mu.Lock()
		p := b1.Protections["SOLUSDT"]
		ready := p != nil && p.TPOrderID == 5002
		b1.Mu.Unlock()
		if ready {
			break
		}
		time.Sleep(5 * time.Millisecond)
	}
	b1.OnRealtimeTick("SOLUSDT", 94.9, 95.1, 95.0, 0, 0, false, time.Now().UTC())
	b1.HandleUserDataOrderUpdateDetailed(model.OrderTradeUpdateEvent{
		ClientOrderID: slID, ExchangeOrderID: 5001, Symbol: "SOLUSDT",
		Status: model.StatusFilled, CumFilledQty: decimal.NewFromFloat(1.0), LastFilledQty: decimal.NewFromFloat(1.0),
		AvgPrice: decimal.NewFromFloat(95.0), RealizedProfit: decimal.NewFromFloat(-5.0), Commission: decimal.NewFromFloat(0.05), CommissionAsset: "USDT", IsMaker: false, HasFillMeta: true,
	})
	b1.Close()
	assertAllBrokerMapsEmpty(t, "normal SL close", b1)

	// Subcase B: offline close reconciled via full snapshot
	b2 := NewBinanceLiveBroker(LiveBrokerConfig{MaxSlots: 3, AccountLeverage: 8.0, EntryOrderType: "LIMIT"})
	b2.HandleAccountUpdateEvent(model.AccountUpdateEvent{
		WalletBalance: decimal.NewFromFloat(1000.0), AvailableBalance: decimal.NewFromFloat(1000.0),
		EventTime: time.Now().UTC(), IsFullSnapshot: true,
	})
	b2.PlaceEntryFn = func(ctx context.Context, intent model.OrderIntent) (int64, error) { return 6001, nil }
	b2.PlaceAlgoOrderFn = func(ctx context.Context, symbol string, side model.Side, orderType string, qty, triggerPrice decimal.Decimal, clientAlgoID string) (int64, error) {
		if orderType == "STOP_MARKET" {
			return 7001, nil
		}
		return 7002, nil
	}
	b2.CancelAlgoOrderFn = func(ctx context.Context, symbol string, algoID int64) error { return nil }
	b2.CancelOrderFn = func(ctx context.Context, symbol string, exchangeOrderID int64, clientOrderID string) error {
		return nil
	}
	_, err = b2.SubmitLimitEntry(model.OrderIntent{
		ClientOrderID: "LEAK_B", Symbol: "ADAUSDT", Side: model.SideShort,
		Qty: decimal.NewFromFloat(10.0), LimitPrice: decimal.NewFromFloat(1.0),
		SLPrice: decimal.NewFromFloat(1.1), TPPrice: decimal.NewFromFloat(0.8),
		ATRAtEntry: decimal.NewFromFloat(0.05), CreatedAt: time.Now().UTC(),
	})
	if err != nil {
		t.Fatalf("SubmitLimitEntry B failed: %v", err)
	}
	b2.HandleUserDataOrderUpdateDetailed(model.OrderTradeUpdateEvent{
		ClientOrderID: "LEAK_B", ExchangeOrderID: 6001, Symbol: "ADAUSDT",
		Status: model.StatusFilled, CumFilledQty: decimal.NewFromFloat(10.0), LastFilledQty: decimal.NewFromFloat(10.0),
		AvgPrice: decimal.NewFromFloat(1.0), Commission: decimal.NewFromFloat(0.01), CommissionAsset: "USDT", IsMaker: true, HasFillMeta: true,
	})
	deadline = time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		b2.Mu.Lock()
		p := b2.Protections["ADAUSDT"]
		ready := p != nil && p.SLOrderID == 7001 && p.TPOrderID == 7002
		b2.Mu.Unlock()
		if ready {
			break
		}
		time.Sleep(5 * time.Millisecond)
	}
	b2.OnRealtimeTick("ADAUSDT", 0.99, 1.01, 1.0, 0, 0, false, time.Now().UTC())
	// Backdate openTime past offlineReconcileGrace (15s) and simulate REST full-snapshot reconciliation with 0 positions
	b2.Mu.Lock()
	b2.PositionOpenTimes["ADAUSDT"] = time.Now().UTC().Add(-1 * time.Minute)
	b2.Mu.Unlock()
	b2.FetchAccountFn = func(ctx context.Context) (decimal.Decimal, decimal.Decimal, decimal.Decimal, map[string]model.LivePosition, error) {
		return decimal.NewFromFloat(1002.0), decimal.Zero, decimal.NewFromFloat(1002.0), map[string]model.LivePosition{}, nil
	}
	if err := b2.RefreshAccount(context.Background()); err != nil {
		t.Fatalf("RefreshAccount B failed: %v", err)
	}
	b2.Close()
	assertAllBrokerMapsEmpty(t, "offline snapshot close", b2)
}

func TestLiveBroker_GetActivePositionsIncludesMarkAndUPnL(t *testing.T) {
	b := NewBinanceLiveBroker(LiveBrokerConfig{
		MaxSlots:        3,
		AccountLeverage: 8.0,
	})
	now := time.Now().UTC()
	b.Mu.Lock()
	b.ActivePositions["BTCUSDT"] = decimal.NewFromFloat(2.0)
	b.PositionSides["BTCUSDT"] = model.SideLong
	b.PositionEntryPrices["BTCUSDT"] = decimal.NewFromFloat(100.0)
	b.PositionOpenTimes["BTCUSDT"] = now.Add(-10 * time.Minute)
	b.Protections["BTCUSDT"] = &model.LivePositionProtection{
		Symbol:  "BTCUSDT",
		SLPrice: decimal.NewFromFloat(95.0),
		TPPrice: decimal.NewFromFloat(120.0),
	}
	b.Mu.Unlock()

	// Without WS PositionUnrealizedPnLs, computes from LastMarkPrices updated by OnRealtimeTick
	b.OnRealtimeTick("BTCUSDT", 104.9, 105.1, 105.0, 0, 0, false, now)
	list := b.GetActivePositions()
	if len(list) != 1 {
		t.Fatalf("expected 1 active position, got %d", len(list))
	}
	if list[0].MarkPrice != 105.0 || list[0].UnrealizedPnL != 10.0 || list[0].UnrealizedROEPct != 40.0 {
		t.Fatalf("unexpected mark/uPnL/ROE from tick: %+v", list[0])
	}

	// When WS/REST PositionUnrealizedPnLs is populated, GetActivePositions prefers authoritative uPnL
	b.Mu.Lock()
	b.PositionUnrealizedPnLs["BTCUSDT"] = decimal.NewFromFloat(12.5)
	b.Mu.Unlock()
	list = b.GetActivePositions()
	if len(list) != 1 || list[0].MarkPrice != 105.0 || list[0].UnrealizedPnL != 12.5 {
		t.Fatalf("expected authoritative PositionUnrealizedPnL 12.5 with mark 105.0, got %+v", list[0])
	}
}

func TestDryRunBroker_FundingSettlement8hAndRestartPersistence(t *testing.T) {
	t0755 := time.Date(2026, 11, 20, 7, 55, 0, 0, time.UTC)
	d := NewDryRunBroker(decimal.NewFromFloat(1000.0), DryRunConfig{
		MaxSlots:         3,
		AccountLeverage:  8.0,
		MakerFeeRate:     0.0002,
		TakerFeeRate:     0.0005,
		SlippageRate:     0.0,
		PartialTPEnabled: false,
	})
	var savedMu sync.Mutex
	var lastSaved *VirtualOpenPosition
	d.OnPositionSavedFn = func(pos VirtualOpenPosition) {
		savedMu.Lock()
		cp := pos
		lastSaved = &cp
		savedMu.Unlock()
	}

	_, err := d.SubmitLimitEntry(model.OrderIntent{
		ClientOrderID: "FUND_DRY_1", Symbol: "BTCUSDT", Side: model.SideLong,
		Qty: decimal.NewFromFloat(1.0), LimitPrice: decimal.NewFromFloat(1000.0),
		SLPrice: decimal.NewFromFloat(900.0), TPPrice: decimal.NewFromFloat(1200.0),
		CreatedAt: t0755,
	})
	if err != nil {
		t.Fatalf("SubmitLimitEntry failed: %v", err)
	}
	// Passive Maker fill (LimitPrice 1000.0 < bestAsk 1000.1, tradePrice 999.9 <= LimitPrice)
	d.OnRealtimeTick("BTCUSDT", 999.9, 1000.1, 1000.0, 999.9, 2.0, true, t0755)
	// Seed funding epoch before boundary then cross 08:00 UTC boundary
	t0800 := time.Date(2026, 11, 20, 8, 0, 0, 0, time.UTC)
	d.ApplyFundingTick("BTCUSDT", 1000.0, 0.0001, t0800)
	// Repeat inside same 8h epoch -> idempotent
	d.ApplyFundingTick("BTCUSDT", 1000.0, 0.0001, t0800.Add(5*time.Minute))

	d.Mu.Lock()
	pos := d.OpenPositions["BTCUSDT"]
	if pos == nil {
		d.Mu.Unlock()
		t.Fatalf("expected open position")
	}
	gotFunding := pos.FundingPaid
	gotEpoch := pos.LastFundingEpoch
	gotRealEq := d.RealizedEquityUSDT
	d.Mu.Unlock()

	expectedEpoch := t0800.Unix() / 28800
	if !gotFunding.Equal(decimal.NewFromFloat(0.10)) || gotEpoch != expectedEpoch {
		t.Fatalf("expected FundingPaid=0.10 LastFundingEpoch=%d, got FundingPaid=%s epoch=%d", expectedEpoch, gotFunding, gotEpoch)
	}
	if !gotRealEq.Equal(decimal.NewFromFloat(999.70)) { // 1000 - 0.20 entryFee - 0.10 funding
		t.Fatalf("expected RealizedEquityUSDT=999.70, got %s", gotRealEq)
	}
	d.Close()

	savedMu.Lock()
	restoredInput := lastSaved
	savedMu.Unlock()
	if restoredInput == nil || !restoredInput.FundingPaid.Equal(decimal.NewFromFloat(0.10)) {
		t.Fatalf("expected OnPositionSavedFn to persist FundingPaid=0.10, got %+v", restoredInput)
	}

	// Simulate restart: restore pure closed-trade equity (1000.0) and open position
	d2 := NewDryRunBroker(decimal.NewFromFloat(1000.0), DryRunConfig{
		MaxSlots:         3,
		AccountLeverage:  8.0,
		MakerFeeRate:     0.0002,
		TakerFeeRate:     0.0005,
		SlippageRate:     0.0,
		PartialTPEnabled: false,
	})
	var closedRecs []TradeClosedRecord
	d2.OnTradeClosedFn = func(rec TradeClosedRecord) {
		closedRecs = append(closedRecs, rec)
	}
	restoredCopy := *restoredInput
	d2.RestoreOpenPosition(&restoredCopy)
	if pure := d2.GetPureRealizedEquityClosedTradesUSDT(); !pure.Equal(decimal.NewFromFloat(1000.0)) {
		t.Fatalf("expected pure realized equity 1000.0 after restore, got %s", pure)
	}

	// Trigger full TP close at 1200.0: exitFee = 1200 * 1 * 0.0005 = 0.60, entryFee = 0.20, funding = 0.10 -> NetPnL = 199.10
	d2.OnRealtimeTick("BTCUSDT", 1200.0, 1200.1, 1200.0, 1200.0, 1.0, false, t0800.Add(10*time.Minute))
	d2.Close()

	if len(closedRecs) != 1 || !closedRecs[0].NetPnL.Equal(decimal.NewFromFloat(199.10)) {
		t.Fatalf("expected closed NetPnL 199.10 after deducting FundingPaid once, got %+v", closedRecs)
	}
	if pure := d2.GetPureRealizedEquityClosedTradesUSDT(); !pure.Equal(decimal.NewFromFloat(1199.10)) {
		t.Fatalf("expected final pure realized equity 1199.10, got %s", pure)
	}
}

func TestDryRunBroker_SLGapFillAndTimeStopSlippageAndSLFirstOrder(t *testing.T) {
	// Case A & B: SLGapFillEnabled + SL-first precedence over TP/TP1
	now := time.Date(2026, 11, 20, 12, 0, 0, 0, time.UTC)
	d := NewDryRunBroker(decimal.NewFromFloat(1000.0), DryRunConfig{
		MaxSlots:         3,
		AccountLeverage:  8.0,
		MakerFeeRate:     0.0,
		TakerFeeRate:     0.0,
		SlippageRate:     0.001,
		SLGapFillEnabled: true,
		PartialTPEnabled: true,
		PartialTP1Ratio:  0.5,
	})
	var recs []TradeClosedRecord
	var mu sync.Mutex
	d.OnTradeClosedFn = func(rec TradeClosedRecord) {
		mu.Lock()
		recs = append(recs, rec)
		mu.Unlock()
	}
	_, err := d.SubmitLimitEntry(model.OrderIntent{
		ClientOrderID: "GAP_SL_1", Symbol: "ETHUSDT", Side: model.SideLong,
		Qty: decimal.NewFromFloat(1.0), LimitPrice: decimal.NewFromFloat(100.0),
		SLPrice: decimal.NewFromFloat(95.0), TPPrice: decimal.NewFromFloat(110.0), TP1Price: decimal.NewFromFloat(105.0),
		ATRAtEntry: decimal.NewFromFloat(5.0), CreatedAt: now,
	})
	if err != nil {
		t.Fatalf("SubmitLimitEntry failed: %v", err)
	}
	d.OnRealtimeTick("ETHUSDT", 99.9, 100.1, 100.0, 99.9, 5.0, true, now)
	// Deliver conflicting tick: mark gaps down to 90.0 (below SL 95.0) while tradePrice=115.0 (>= TP1/TP)
	d.OnRealtimeTick("ETHUSDT", 89.9, 90.1, 90.0, 115.0, 1.0, false, now.Add(5*time.Second))
	d.Close()

	mu.Lock()
	if len(recs) != 1 || recs[0].ExitReason != "STOP_LOSS" || !recs[0].ExitPrice.Equal(decimal.NewFromFloat(89.91)) {
		mu.Unlock()
		t.Fatalf("expected single STOP_LOSS at gap-filled+slippage 89.91, got %+v", recs)
	}
	mu.Unlock()

	// Case C: CheckTimeouts (TIME_STOP_MAX_HOLDING) applies adverse SlippageRate
	d2 := NewDryRunBroker(decimal.NewFromFloat(1000.0), DryRunConfig{
		MaxSlots:           3,
		AccountLeverage:    8.0,
		MakerFeeRate:       0.0,
		TakerFeeRate:       0.0,
		SlippageRate:       0.002,
		MaxHoldingDuration: 1 * time.Hour,
	})
	var tsRecs []TradeClosedRecord
	d2.OnTradeClosedFn = func(rec TradeClosedRecord) {
		tsRecs = append(tsRecs, rec)
	}
	_, _ = d2.SubmitLimitEntry(model.OrderIntent{
		ClientOrderID: "TS_1", Symbol: "SOLUSDT", Side: model.SideLong,
		Qty: decimal.NewFromFloat(1.0), LimitPrice: decimal.NewFromFloat(100.0),
		SLPrice: decimal.NewFromFloat(90.0), TPPrice: decimal.NewFromFloat(120.0),
		CreatedAt: now,
	})
	d2.OnRealtimeTick("SOLUSDT", 99.9, 100.1, 100.0, 99.9, 5.0, true, now)
	d2.OnRealtimeTick("SOLUSDT", 99.9, 100.1, 100.0, 0, 0, false, now.Add(61*time.Minute))
	d2.CheckTimeouts(now.Add(61 * time.Minute))
	d2.Close()

	if len(tsRecs) != 1 || tsRecs[0].ExitReason != "TIME_STOP_MAX_HOLDING" || !tsRecs[0].ExitPrice.Equal(decimal.NewFromFloat(99.8)) {
		t.Fatalf("expected TIME_STOP_MAX_HOLDING at 99.8 with 20bps slippage, got %+v", tsRecs)
	}
}

func TestBroker_GracefulCloseDrainsAsyncGoroutines(t *testing.T) {
	now := time.Now().UTC()

	// 1. DryRunBroker Close() drains async OnTradeClosedFn
	d := NewDryRunBroker(decimal.NewFromFloat(1000.0), DryRunConfig{
		MaxSlots: 3, AccountLeverage: 8.0,
	})
	var dryDone atomic.Bool
	d.OnTradeClosedFn = func(rec TradeClosedRecord) {
		time.Sleep(40 * time.Millisecond)
		dryDone.Store(true)
	}
	_, _ = d.SubmitLimitEntry(model.OrderIntent{
		ClientOrderID: "DRAIN_DRY", Symbol: "BTCUSDT", Side: model.SideLong,
		Qty: decimal.NewFromFloat(1.0), LimitPrice: decimal.NewFromFloat(100.0),
		SLPrice: decimal.NewFromFloat(95.0), TPPrice: decimal.NewFromFloat(110.0),
		CreatedAt: now,
	})
	d.OnRealtimeTick("BTCUSDT", 99.9, 100.1, 100.0, 99.9, 5.0, true, now)
	d.OnRealtimeTick("BTCUSDT", 94.9, 95.1, 95.0, 0, 0, false, now.Add(time.Second))
	d.Close()
	if !dryDone.Load() {
		t.Fatalf("expected DryRunBroker.Close() to wait for async OnTradeClosedFn completion")
	}

	// 2. BinanceLiveBroker Close() drains async OnTradeClosedFn
	b := NewBinanceLiveBroker(LiveBrokerConfig{
		MaxSlots: 3, AccountLeverage: 8.0, EntryOrderType: "LIMIT",
	})
	b.HandleAccountUpdateEvent(model.AccountUpdateEvent{
		WalletBalance: decimal.NewFromFloat(1000.0), AvailableBalance: decimal.NewFromFloat(1000.0),
		EventTime: now, IsFullSnapshot: true,
	})
	slCh := make(chan string, 1)
	b.PlaceEntryFn = func(ctx context.Context, intent model.OrderIntent) (int64, error) { return 8001, nil }
	b.PlaceAlgoOrderFn = func(ctx context.Context, symbol string, side model.Side, orderType string, qty, triggerPrice decimal.Decimal, clientAlgoID string) (int64, error) {
		if orderType == "STOP_MARKET" {
			slCh <- clientAlgoID
			return 9001, nil
		}
		return 9002, nil
	}
	b.CancelAlgoOrderFn = func(ctx context.Context, symbol string, algoID int64) error { return nil }
	b.CancelOrderFn = func(ctx context.Context, symbol string, exchangeOrderID int64, clientOrderID string) error {
		return nil
	}
	var liveDone atomic.Bool
	b.OnTradeClosedFn = func(rec TradeClosedRecord) {
		time.Sleep(40 * time.Millisecond)
		liveDone.Store(true)
	}
	_, _ = b.SubmitLimitEntry(model.OrderIntent{
		ClientOrderID: "DRAIN_LIVE", Symbol: "ETHUSDT", Side: model.SideLong,
		Qty: decimal.NewFromFloat(1.0), LimitPrice: decimal.NewFromFloat(100.0),
		SLPrice: decimal.NewFromFloat(95.0), TPPrice: decimal.NewFromFloat(110.0),
		ATRAtEntry: decimal.NewFromFloat(2.0), CreatedAt: now,
	})
	b.HandleUserDataOrderUpdateDetailed(model.OrderTradeUpdateEvent{
		ClientOrderID: "DRAIN_LIVE", ExchangeOrderID: 8001, Symbol: "ETHUSDT",
		Status: model.StatusFilled, CumFilledQty: decimal.NewFromFloat(1.0), LastFilledQty: decimal.NewFromFloat(1.0),
		AvgPrice: decimal.NewFromFloat(100.0), HasFillMeta: true, IsMaker: true,
	})
	slID := <-slCh
	b.HandleUserDataOrderUpdateDetailed(model.OrderTradeUpdateEvent{
		ClientOrderID: slID, ExchangeOrderID: 9001, Symbol: "ETHUSDT",
		Status: model.StatusFilled, CumFilledQty: decimal.NewFromFloat(1.0), LastFilledQty: decimal.NewFromFloat(1.0),
		AvgPrice: decimal.NewFromFloat(95.0), RealizedProfit: decimal.NewFromFloat(-5.0), HasFillMeta: true,
	})
	b.Close()
	if !liveDone.Load() {
		t.Fatalf("expected BinanceLiveBroker.Close() to wait for async OnTradeClosedFn completion")
	}
}

func TestLiveBroker_TP1AccountUpdateBeforeOrderUpdateDoesNotCancelSL(t *testing.T) {
	b := NewBinanceLiveBroker(LiveBrokerConfig{
		MaxSlots:         3,
		AccountLeverage:  8.0,
		EntryOrderType:   "LIMIT",
		PartialTPEnabled: true,
		PartialTP1Ratio:  0.50,
	})
	b.HandleAccountUpdateEvent(model.AccountUpdateEvent{
		WalletBalance: decimal.NewFromFloat(1000.0), AvailableBalance: decimal.NewFromFloat(1000.0),
		EventTime: time.Now().UTC(), IsFullSnapshot: true,
	})

	var mu sync.Mutex
	var canceledAlgos []int64
	var placedSLQtys []decimal.Decimal
	tp1ClientCh := make(chan string, 1)
	b.PlaceEntryFn = func(ctx context.Context, intent model.OrderIntent) (int64, error) { return 1001, nil }
	b.PlaceAlgoOrderFn = func(ctx context.Context, symbol string, side model.Side, orderType string, qty, triggerPrice decimal.Decimal, clientAlgoID string) (int64, error) {
		if orderType == "STOP_MARKET" {
			mu.Lock()
			placedSLQtys = append(placedSLQtys, qty)
			idx := len(placedSLQtys)
			mu.Unlock()
			return int64(2000 + idx), nil
		}
		return 2099, nil
	}
	b.PlaceLimitCloseFn = func(ctx context.Context, symbol string, side model.Side, qty, price decimal.Decimal, clientOrderID string) (int64, string, error) {
		tp1ClientCh <- clientOrderID
		return 3001, clientOrderID, nil
	}
	b.CancelAlgoOrderFn = func(ctx context.Context, symbol string, algoID int64) error {
		mu.Lock()
		canceledAlgos = append(canceledAlgos, algoID)
		mu.Unlock()
		return nil
	}
	b.CancelOrderFn = func(ctx context.Context, symbol string, exchangeOrderID int64, clientOrderID string) error {
		return nil
	}

	_, err := b.SubmitLimitEntry(model.OrderIntent{
		ClientOrderID: "TP1_RACE_ENTRY", Symbol: "ETHUSDT", Side: model.SideLong,
		Qty: decimal.NewFromFloat(1.0), LimitPrice: decimal.NewFromFloat(100.0),
		SLPrice: decimal.NewFromFloat(95.0), TPPrice: decimal.NewFromFloat(120.0),
		TP1Price: decimal.NewFromFloat(110.0), ATRAtEntry: decimal.NewFromFloat(5.0),
		CreatedAt: time.Now().UTC(),
	})
	if err != nil {
		t.Fatalf("SubmitLimitEntry failed: %v", err)
	}
	b.HandleUserDataOrderUpdateDetailed(model.OrderTradeUpdateEvent{
		ClientOrderID: "TP1_RACE_ENTRY", ExchangeOrderID: 1001, Symbol: "ETHUSDT",
		Status: model.StatusFilled, CumFilledQty: decimal.NewFromFloat(1.0), LastFilledQty: decimal.NewFromFloat(1.0),
		AvgPrice: decimal.NewFromFloat(100.0), HasFillMeta: true, IsMaker: true,
	})
	tp1ClientID := <-tp1ClientCh
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		b.Mu.Lock()
		p := b.Protections["ETHUSDT"]
		ready := p != nil && p.SLOrderID != 0 && p.TP1OrderID == 3001
		b.Mu.Unlock()
		if ready {
			break
		}
		time.Sleep(5 * time.Millisecond)
	}

	// Binance delivers ACCOUNT_UPDATE (qty reduced to 0.50) BEFORE ORDER_TRADE_UPDATE (FILLED 0.50)
	b.HandleAccountUpdateEvent(model.AccountUpdateEvent{
		WalletBalance: decimal.NewFromFloat(1005.0), EventTime: time.Now().UTC(), IsFullSnapshot: false,
		Positions: map[string]model.LivePosition{
			"ETHUSDT": {Symbol: "ETHUSDT", Side: model.SideLong, Qty: decimal.NewFromFloat(0.5), EntryPrice: decimal.NewFromFloat(100.0), UnrealizedPnL: decimal.NewFromFloat(5.0)},
		},
	})
	// Deliver as 2-chunk taker TP1 fill (0.25 + 0.50) to verify both C3 & H6
	b.HandleUserDataOrderUpdateDetailed(model.OrderTradeUpdateEvent{
		ClientOrderID: tp1ClientID, ExchangeOrderID: 3001, Symbol: "ETHUSDT",
		Status: model.StatusPartiallyFilled, CumFilledQty: decimal.NewFromFloat(0.25), LastFilledQty: decimal.NewFromFloat(0.25),
		AvgPrice: decimal.NewFromFloat(110.0), HasFillMeta: true, IsMaker: false,
	})
	b.HandleUserDataOrderUpdateDetailed(model.OrderTradeUpdateEvent{
		ClientOrderID: tp1ClientID, ExchangeOrderID: 3001, Symbol: "ETHUSDT",
		Status: model.StatusFilled, CumFilledQty: decimal.NewFromFloat(0.50), LastFilledQty: decimal.NewFromFloat(0.25),
		AvgPrice: decimal.NewFromFloat(110.0), HasFillMeta: true, IsMaker: false,
	})
	b.Close()

	b.Mu.Lock()
	remQty := b.ActivePositions["ETHUSDT"]
	prot := b.Protections["ETHUSDT"]
	b.Mu.Unlock()

	if !remQty.Equal(decimal.NewFromFloat(0.50)) || prot == nil || !prot.ProtectedQty.Equal(decimal.NewFromFloat(0.50)) {
		t.Fatalf("expected runner qty 0.50 preserved with active SL protection, got remQty=%s prot=%+v", remQty, prot)
	}
	mu.Lock()
	defer mu.Unlock()
	if len(placedSLQtys) < 2 || !placedSLQtys[len(placedSLQtys)-1].Equal(decimal.NewFromFloat(0.50)) {
		t.Fatalf("expected BE SL placed for remaining 0.50 qty, got placedSLQtys=%v", placedSLQtys)
	}
	for _, cid := range canceledAlgos {
		if cid == placedSLQtys[len(placedSLQtys)-1].IntPart() {
			t.Fatalf("unexpected cancellation of active runner SL")
		}
	}
}

func TestLiveBroker_TP1MarketFallbackAbortsWhenCancelSaysAlreadyFilled(t *testing.T) {
	b := NewBinanceLiveBroker(LiveBrokerConfig{
		MaxSlots:         3,
		AccountLeverage:  8.0,
		PartialTPEnabled: true,
		PartialTP1Ratio:  0.50,
	})
	now := time.Now().UTC()
	b.Mu.Lock()
	b.ActivePositions["SOLUSDT"] = decimal.NewFromFloat(2.0)
	b.InitialQtys["SOLUSDT"] = decimal.NewFromFloat(2.0)
	b.PositionSides["SOLUSDT"] = model.SideLong
	b.PositionEntryPrices["SOLUSDT"] = decimal.NewFromFloat(100.0)
	b.PositionOpenTimes["SOLUSDT"] = now.Add(-5 * time.Minute)
	b.ATRAtEntry["SOLUSDT"] = decimal.NewFromFloat(2.0)
	b.TP1Prices["SOLUSDT"] = decimal.NewFromFloat(105.0)
	b.Protections["SOLUSDT"] = &model.LivePositionProtection{
		Symbol:           "SOLUSDT",
		Side:             model.SideLong,
		PlanGeneration:   1,
		ProtectedQty:     decimal.NewFromFloat(2.0),
		SLOrderID:        2001,
		SLStatus:         model.ProtectionAcked,
		SLPrice:          decimal.NewFromFloat(95.0),
		TP1OrderID:       3001,
		TP1ClientOrderID: "ALGO_TP1_SOL",
		TP1Price:         decimal.NewFromFloat(105.0),
	}
	b.Mu.Unlock()

	var marketCloseCalls atomic.Int32
	b.CancelOrderFn = func(ctx context.Context, symbol string, exchangeOrderID int64, clientOrderID string) error {
		return fmt.Errorf("exchange: API returned HTTP 400 (code=-2011, msg=Unknown order sent.)")
	}
	b.QueryOrderFn = func(ctx context.Context, symbol, clientOrderID string) (*model.LiveOrderRecord, error) {
		return &model.LiveOrderRecord{
			ClientOrderID:       clientOrderID,
			ExchangeOrderID:     3001,
			Symbol:              symbol,
			Status:              model.StatusFilled,
			CumulativeFilledQty: decimal.NewFromFloat(1.0),
			AvgPrice:            decimal.NewFromFloat(105.0),
		}, nil
	}
	b.MarketCloseFn = func(ctx context.Context, symbol string, side model.Side, qty decimal.Decimal, clientOrderID string) (int64, decimal.Decimal, decimal.Decimal, error) {
		marketCloseCalls.Add(1)
		return 4001, decimal.NewFromFloat(106.5), qty, nil
	}
	b.CancelAlgoOrderFn = func(ctx context.Context, symbol string, algoID int64) error { return nil }

	// Tick crosses tp1Price + 0.5*ATR (105 + 1.0 = 106.0)
	b.OnRealtimeTick("SOLUSDT", 106.4, 106.6, 106.5, 0, 0, false, now)
	b.Close()

	if marketCloseCalls.Load() != 0 {
		t.Fatalf("expected MarketCloseFn aborted when resting TP1 cancel failed as already filled, got calls=%d", marketCloseCalls.Load())
	}
	b.Mu.Lock()
	rem := b.ActivePositions["SOLUSDT"]
	hit := b.IsTP1Hits["SOLUSDT"]
	b.Mu.Unlock()
	if !rem.Equal(decimal.NewFromFloat(1.0)) || !hit {
		t.Fatalf("expected remaining qty 1.0 and IsTP1Hits=true reconciled from QueryOrder, got rem=%s hit=%v", rem, hit)
	}
}

func TestLiveBroker_AlgoUpdateCanceledMarksSLFailedForRepair(t *testing.T) {
	b := NewBinanceLiveBroker(LiveBrokerConfig{MaxSlots: 3, AccountLeverage: 8.0})
	now := time.Now().UTC()
	b.Mu.Lock()
	b.ActivePositions["ADAUSDT"] = decimal.NewFromFloat(10.0)
	b.PositionSides["ADAUSDT"] = model.SideLong
	b.PositionEntryPrices["ADAUSDT"] = decimal.NewFromFloat(1.0)
	b.PositionOpenTimes["ADAUSDT"] = now.Add(-1 * time.Minute)
	b.Protections["ADAUSDT"] = &model.LivePositionProtection{
		Symbol:         "ADAUSDT",
		Side:           model.SideLong,
		PlanGeneration: 1,
		ProtectedQty:   decimal.NewFromFloat(10.0),
		SLOrderID:      5001,
		SLClientAlgoID: "ALGO_SL_ADA",
		SLStatus:       model.ProtectionAcked,
		SLPrice:        decimal.NewFromFloat(0.95),
	}
	b.Mu.Unlock()

	var repaired atomic.Bool
	b.PlaceAlgoOrderFn = func(ctx context.Context, symbol string, side model.Side, orderType string, qty, triggerPrice decimal.Decimal, clientAlgoID string) (int64, error) {
		repaired.Store(true)
		return 5002, nil
	}

	b.HandleAlgoOrderUpdate(model.AlgoOrderUpdateEvent{
		Symbol: "ADAUSDT", AlgoID: 5001, ClientAlgoID: "ALGO_SL_ADA",
		OrderType: "STOP_MARKET", AlgoStatus: "CANCELED", TriggerPrice: decimal.NewFromFloat(0.95),
	})

	b.Mu.Lock()
	prot := b.Protections["ADAUSDT"]
	statusAfterEvt := prot.SLStatus
	idAfterEvt := prot.SLOrderID
	b.Mu.Unlock()
	if statusAfterEvt != model.ProtectionFailed || idAfterEvt != 0 {
		t.Fatalf("expected ProtectionFailed and SLOrderID=0 after ALGO_UPDATE CANCELED, got status=%s id=%d", statusAfterEvt, idAfterEvt)
	}

	b.RepairFailedProtections(now)
	b.Mu.Lock()
	statusAfterRepair := b.Protections["ADAUSDT"].SLStatus
	idAfterRepair := b.Protections["ADAUSDT"].SLOrderID
	b.Mu.Unlock()
	if !repaired.Load() || statusAfterRepair != model.ProtectionAcked || idAfterRepair != 5002 {
		t.Fatalf("expected RepairFailedProtections to restore SL 5002, got repaired=%v status=%s id=%d", repaired.Load(), statusAfterRepair, idAfterRepair)
	}
}

func TestLiveBroker_ReserveEntryIntentAndSubmitReservedEntry(t *testing.T) {
	b := NewBinanceLiveBroker(LiveBrokerConfig{
		MaxSlots:        3,
		AccountLeverage: 8.0,
		EntryOrderType:  "MARKET",
	})
	b.HandleAccountUpdateEvent(model.AccountUpdateEvent{
		WalletBalance: decimal.NewFromFloat(1000.0), AvailableBalance: decimal.NewFromFloat(1000.0),
		EventTime: time.Now().UTC(), IsFullSnapshot: true,
	})
	b.PlaceAlgoOrderFn = func(ctx context.Context, symbol string, side model.Side, orderType string, qty, triggerPrice decimal.Decimal, clientAlgoID string) (int64, error) {
		return 7777, nil
	}
	b.PlaceEntryFn = func(ctx context.Context, intent model.OrderIntent) (int64, error) {
		// Simulate fast MARKET fill WS update arriving BEFORE PlaceEntryFn returns
		b.HandleUserDataOrderUpdateDetailed(model.OrderTradeUpdateEvent{
			ClientOrderID: intent.ClientOrderID, ExchangeOrderID: 6001, Symbol: intent.Symbol,
			Status: model.StatusFilled, CumFilledQty: intent.Qty, LastFilledQty: intent.Qty,
			AvgPrice: intent.LimitPrice, HasFillMeta: true, IsMaker: false,
		})
		return 6001, nil
	}

	intent := model.OrderIntent{
		ClientOrderID: "RSV_MKT_1", Symbol: "BTCUSDT", Side: model.SideLong,
		Qty: decimal.NewFromFloat(1.0), LimitPrice: decimal.NewFromFloat(800.0),
		SLPrice: decimal.NewFromFloat(760.0), TPPrice: decimal.NewFromFloat(880.0),
		ATRAtEntry: decimal.NewFromFloat(10.0), CreatedAt: time.Now().UTC(),
	}
	prep, err := b.PreparePreSubmitIntent(intent)
	if err != nil {
		t.Fatalf("PreparePreSubmitIntent failed: %v", err)
	}
	ok, err := b.ReserveEntryIntent(prep)
	if !ok || err != nil {
		t.Fatalf("ReserveEntryIntent failed: ok=%v err=%v", ok, err)
	}

	b.Mu.Lock()
	rec := b.OrdersByClient["RSV_MKT_1"]
	rsvMargin := b.ReservedEntryMargins["RSV_MKT_1"]
	b.Mu.Unlock()
	if rec == nil || !rec.LimitPrice.Equal(decimal.NewFromFloat(800.0)) || !rsvMargin.Equal(decimal.NewFromFloat(100.0)) {
		t.Fatalf("expected LimitPrice=800 and reserved margin=100 immediately on reserve, got rec=%+v rsv=%s", rec, rsvMargin)
	}

	okSub, errSub := b.SubmitReservedEntry(prep)
	if !okSub || errSub != nil {
		t.Fatalf("SubmitReservedEntry failed: ok=%v err=%v", okSub, errSub)
	}
	b.Close()

	b.Mu.Lock()
	leakedMargin := len(b.ReservedEntryMargins)
	b.Mu.Unlock()
	if leakedMargin != 0 {
		t.Fatalf("expected ReservedEntryMargins empty when WS FILLED raced PlaceEntryFn, got %d entries", leakedMargin)
	}
}

func TestLiveBroker_DynamicSLFailThrottleAndImmediateTrigger2021(t *testing.T) {
	// Subcase A: H5 throttle after dynamic SL failure prevents @bookTicker API storm
	b1 := NewBinanceLiveBroker(LiveBrokerConfig{
		MaxSlots:              3,
		AccountLeverage:       8.0,
		Tier1BEEnabled:        true,
		Tier1BETriggerLongATR: 0.70,
		MinBreakEvenOffsetPct: 0.0010,
	})
	now := time.Now().UTC()
	b1.Mu.Lock()
	b1.ActivePositions["BTCUSDT"] = decimal.NewFromFloat(1.0)
	b1.PositionSides["BTCUSDT"] = model.SideLong
	b1.PositionEntryPrices["BTCUSDT"] = decimal.NewFromFloat(100.0)
	b1.PositionOpenTimes["BTCUSDT"] = now.Add(-1 * time.Minute)
	b1.ATRAtEntry["BTCUSDT"] = decimal.NewFromFloat(2.0)
	b1.Protections["BTCUSDT"] = &model.LivePositionProtection{
		Symbol: "BTCUSDT", Side: model.SideLong, PlanGeneration: 1,
		ProtectedQty: decimal.NewFromFloat(1.0), SLOrderID: 8001, SLClientAlgoID: "SL_INIT",
		SLStatus: model.ProtectionAcked, SLPrice: decimal.NewFromFloat(95.0),
	}
	b1.Mu.Unlock()

	var slCalls1 atomic.Int32
	b1.PlaceAlgoOrderFn = func(ctx context.Context, symbol string, side model.Side, orderType string, qty, triggerPrice decimal.Decimal, clientAlgoID string) (int64, error) {
		slCalls1.Add(1)
		return 0, fmt.Errorf("exchange: API returned HTTP 400 (code=-2021, msg=Order would immediately trigger.)")
	}
	for i := 0; i < 5; i++ {
		b1.OnRealtimeTick("BTCUSDT", 101.9, 102.1, 102.0, 0, 0, false, now.Add(time.Duration(i)*time.Millisecond))
		time.Sleep(10 * time.Millisecond)
	}
	b1.Close()
	if slCalls1.Load() != 1 {
		t.Fatalf("expected 5s cooldown after failed dynamic SL upgrade to limit calls to 1, got %d", slCalls1.Load())
	}

	// Subcase B: H13 -2021 on BE SL breaks immediately and preserves old SLPrice
	b2 := NewBinanceLiveBroker(LiveBrokerConfig{
		MaxSlots:              3,
		AccountLeverage:       8.0,
		PartialTPEnabled:      true,
		PartialTP1Ratio:       0.50,
		MinBreakEvenOffsetPct: 0.0010,
	})
	b2.Mu.Lock()
	b2.ActivePositions["ETHUSDT"] = decimal.NewFromFloat(2.0)
	b2.InitialQtys["ETHUSDT"] = decimal.NewFromFloat(2.0)
	b2.PositionSides["ETHUSDT"] = model.SideLong
	b2.PositionEntryPrices["ETHUSDT"] = decimal.NewFromFloat(100.0)
	b2.PositionOpenTimes["ETHUSDT"] = now.Add(-1 * time.Minute)
	b2.ATRAtEntry["ETHUSDT"] = decimal.NewFromFloat(2.0)
	b2.TP1Prices["ETHUSDT"] = decimal.NewFromFloat(105.0)
	b2.Protections["ETHUSDT"] = &model.LivePositionProtection{
		Symbol: "ETHUSDT", Side: model.SideLong, PlanGeneration: 1,
		ProtectedQty: decimal.NewFromFloat(2.0), SLOrderID: 9001, SLClientAlgoID: "SL_INIT_ETH",
		SLStatus: model.ProtectionAcked, SLPrice: decimal.NewFromFloat(95.0),
	}
	b2.Mu.Unlock()

	var slCalls2 atomic.Int32
	b2.PlaceAlgoOrderFn = func(ctx context.Context, symbol string, side model.Side, orderType string, qty, triggerPrice decimal.Decimal, clientAlgoID string) (int64, error) {
		slCalls2.Add(1)
		return 0, fmt.Errorf("exchange: API returned HTTP 400 (code=-2021, msg=Order would immediately trigger.)")
	}
	b2.processTP1Executed("ETHUSDT", decimal.NewFromFloat(1.0), decimal.NewFromFloat(105.0), "ALGO_TP1_ETH", true)
	b2.Close()

	if slCalls2.Load() != 1 {
		t.Fatalf("expected -2021 immediate trigger to break out of retries after 1 attempt, got %d", slCalls2.Load())
	}
	b2.Mu.Lock()
	retainedProt := b2.Protections["ETHUSDT"]
	b2.Mu.Unlock()
	if retainedProt == nil || retainedProt.SLOrderID != 9001 || !retainedProt.SLPrice.Equal(decimal.NewFromFloat(95.0)) || retainedProt.SLStatus != model.ProtectionAcked {
		t.Fatalf("expected old SL 9001 @ 95.0 retained on -2021 BE SL failure, got %+v", retainedProt)
	}
}

func TestDryRunBroker_PartialFillMargin_PureEquityAfterTP1_And_LiveDashboardDTO(t *testing.T) {
	// 1. DryRun partial fill margin & pure realized equity after TP1
	d := NewDryRunBroker(decimal.NewFromFloat(1000.0), DryRunConfig{
		MaxSlots:            3,
		AccountLeverage:     10.0,
		MakerFeeRate:        0.0002,
		TakerFeeRate:        0.0005,
		PartialTPEnabled:    true,
		PartialTP1Ratio:     0.50,
		MaxDailyDrawdownPct: -0.05,
	})
	defer d.Close()

	now := time.Now().UTC()
	d.Mu.Lock()
	// Simulate partially filled pending order: Qty=2.0, FilledQty=1.0 @ 100.0 (notional=100, margin=10)
	// OpenPosition holds the filled 1.0 @ 100.0 (margin=10); PendingOrder holds remaining 1.0 @ 100.0 (margin=10)
	d.OpenPositions["BTCUSDT"] = &VirtualOpenPosition{
		ClientOrderID:  "DR_PART_1",
		Symbol:         "BTCUSDT",
		Side:           model.SideLong,
		Qty:            decimal.NewFromFloat(1.0),
		InitialQty:     decimal.NewFromFloat(1.0),
		EntryPrice:     decimal.NewFromFloat(100.0),
		EntryFee:       decimal.NewFromFloat(0.02),
		CurrentSLPrice: decimal.NewFromFloat(95.0),
		InitialSLPrice: decimal.NewFromFloat(95.0),
		TPPrice:        decimal.NewFromFloat(110.0),
		TP1Price:       decimal.NewFromFloat(105.0),
		LastMarkPrice:  decimal.NewFromFloat(100.0),
		OpenTime:       now,
	}
	d.PendingOrders["BTCUSDT"] = &VirtualPendingOrder{
		Intent: model.OrderIntent{
			ClientOrderID: "DR_PART_1",
			Symbol:        "BTCUSDT",
			Side:          model.SideLong,
			Qty:           decimal.NewFromFloat(2.0),
			LimitPrice:    decimal.NewFromFloat(100.0),
		},
		FilledQty: decimal.NewFromFloat(1.0),
	}
	d.Mu.Unlock()

	// Total used margin should be 10 (open 1.0) + 10 (remaining pending 1.0) = 20, NOT 10 + 20 = 30
	avail := d.GetAvailableBalanceUSDT()
	if !avail.Equal(decimal.NewFromFloat(980.0)) {
		t.Fatalf("expected available balance 980.0 (no double-counted partial fill margin), got %s", avail)
	}

	// Simulate position of Qty=2.0 where TP1 closed 1.0 (half), leaving Qty=1.0, InitialQty=2.0, EntryFee=0.04
	d.Mu.Lock()
	delete(d.PendingOrders, "BTCUSDT")
	// Suppose initial equity was 1000.0, EntryFee=0.04 was deducted -> RealizedEquity=999.96.
	// Then TP1 closed half for +5.00 gross - 0.01 exit fee = +4.99 -> RealizedEquity=1004.95.
	// Closed trade net PnL for TP1 = 5.00 - 0.02 (half entry fee) - 0.01 = +4.97 -> pure closed equity = 1004.97.
	d.RealizedEquityUSDT = decimal.NewFromFloat(1004.95)
	d.OpenPositions["BTCUSDT"].InitialQty = decimal.NewFromFloat(2.0)
	d.OpenPositions["BTCUSDT"].Qty = decimal.NewFromFloat(1.0)
	d.OpenPositions["BTCUSDT"].EntryFee = decimal.NewFromFloat(0.04)
	d.Mu.Unlock()

	pureEq := d.GetPureRealizedEquityClosedTradesUSDT()
	if !pureEq.Equal(decimal.NewFromFloat(1004.97)) {
		t.Fatalf("expected pure realized equity 1004.97 (adding back only remaining runner half of entry fee 0.02), got %s", pureEq)
	}

	// 2. Live GetActivePositions mark-based uPnL/ROE consistency and ProtectionTier>=1 IsBreakEven badge
	lb := NewBinanceLiveBroker(LiveBrokerConfig{
		MaxSlots:        3,
		AccountLeverage: 8.0,
	})
	defer lb.Close()
	lb.Mu.Lock()
	lb.ActivePositions["SOLUSDT"] = decimal.NewFromFloat(10.0)
	lb.PositionSides["SOLUSDT"] = model.SideLong
	lb.PositionEntryPrices["SOLUSDT"] = decimal.NewFromFloat(100.0)
	lb.PositionOpenTimes["SOLUSDT"] = now.Add(-2 * time.Minute)
	// Stale WS uPnL says -5.0, while live mark price is 101.0 (+10.0 uPnL, +8.0% ROE)
	lb.PositionUnrealizedPnLs["SOLUSDT"] = decimal.NewFromFloat(-5.0)
	lb.LastMarkPrices["SOLUSDT"] = decimal.NewFromFloat(101.0)
	// Post-TP1 cushion BE: ProtectionTier=1, SL slightly below entry (99.80) due to RUNNER_BE_CUSHION_ATR
	lb.ProtectionTiers["SOLUSDT"] = 1
	lb.Protections["SOLUSDT"] = &model.LivePositionProtection{
		Symbol:  "SOLUSDT",
		Side:    model.SideLong,
		SLPrice: decimal.NewFromFloat(99.80),
		TPPrice: decimal.NewFromFloat(108.00),
	}
	lb.Mu.Unlock()

	dtos := lb.GetActivePositions()
	if len(dtos) != 1 {
		t.Fatalf("expected 1 active position DTO, got %d", len(dtos))
	}
	if dtos[0].UnrealizedPnL != 10.0 || dtos[0].UnrealizedROEPct <= 0 {
		t.Fatalf("expected consistent positive UnrealizedPnL=10.0 and ROE>0 from live MarkPrice=101, got pnl=%f roe=%f", dtos[0].UnrealizedPnL, dtos[0].UnrealizedROEPct)
	}
	if !dtos[0].IsBreakEven {
		t.Fatalf("expected IsBreakEven=true when ProtectionTier >= 1 (even with cushion BE SL < Entry)")
	}
}

func TestDryRunBroker_StaleLossExit_And_PeakDrawdown(t *testing.T) {
	d := NewDryRunBroker(decimal.NewFromFloat(100.0), DryRunConfig{
		MaxSlots:              5,
		MaxDailyDrawdownPct:   -0.50,
		AccountLeverage:       10.0,
		EntryOrderType:        "LIMIT",
		StaleLossExitDuration: 6 * time.Hour,
		MaxHoldingDuration:    18 * time.Hour,
		MakerFeeRate:          0.0002,
		TakerFeeRate:          0.0005,
		SlippageRate:          0.0002,
	})

	var closedMu sync.Mutex
	closedReasons := make(map[string]string)
	d.OnTradeClosedFn = func(rec TradeClosedRecord) {
		closedMu.Lock()
		closedReasons[rec.Symbol] = rec.ExitReason
		closedMu.Unlock()
	}

	t0 := time.Date(2026, 11, 1, 0, 0, 0, 0, time.UTC)
	for _, sym := range []string{"LOSSUSDT", "WINUSDT"} {
		ok, err := d.SubmitLimitEntry(model.OrderIntent{
			ClientOrderID:  "MKT_" + sym,
			Symbol:         sym,
			Side:           model.SideShort,
			StrategyID:     "SLV3_TREND2H_S",
			EntryOrderType: "MARKET", // overrides default LIMIT
			Qty:            decimal.NewFromFloat(1.0),
			LimitPrice:     decimal.NewFromFloat(100.0),
			SLPrice:        decimal.NewFromFloat(105.0),
			TPPrice:        decimal.NewFromFloat(90.0),
			CreatedAt:      t0,
		})
		if !ok || err != nil {
			t.Fatalf("SubmitLimitEntry MARKET override failed for %s: ok=%v err=%v", sym, ok, err)
		}
	}

	// Mark-to-market at t0 + 6h: LOSSUSDT underwater (102 > 100), WINUSDT profitable (98 < 100)
	d.Mu.Lock()
	d.OpenPositions["LOSSUSDT"].LastMarkPrice = decimal.NewFromFloat(102.0)
	d.OpenPositions["LOSSUSDT"].MarkUpdatedAt = t0.Add(6 * time.Hour)
	d.OpenPositions["WINUSDT"].LastMarkPrice = decimal.NewFromFloat(98.0)
	d.OpenPositions["WINUSDT"].MarkUpdatedAt = t0.Add(6 * time.Hour)
	d.Mu.Unlock()

	d.CheckTimeouts(t0.Add(6 * time.Hour))

	d.Mu.Lock()
	_, lossStillOpen := d.OpenPositions["LOSSUSDT"]
	_, winStillOpen := d.OpenPositions["WINUSDT"]
	d.Mu.Unlock()
	if lossStillOpen || !winStillOpen {
		t.Fatalf("expected LOSSUSDT closed by stale-loss and WINUSDT open, got lossOpen=%v winOpen=%v", lossStillOpen, winStillOpen)
	}

	d.SetPeakEffectiveEquityUSDT(decimal.NewFromFloat(200.0))
	dd := d.GetDrawdownFromPeakPct()
	if dd < 0.45 || dd > 0.55 {
		t.Fatalf("expected drawdown near 0.50 from hydrated peak 200.0, got %f", dd)
	}
	d.Close()

	closedMu.Lock()
	reason := closedReasons["LOSSUSDT"]
	closedMu.Unlock()
	if reason != "TIME_STOP_STALE_LOSS" {
		t.Fatalf("expected LOSSUSDT closed reason TIME_STOP_STALE_LOSS, got %q", reason)
	}
}

func TestBinanceLiveBroker_StaleLossExit_And_PeakDrawdown(t *testing.T) {
	b := NewBinanceLiveBroker(LiveBrokerConfig{
		MaxSlots:              5,
		AccountLeverage:       10.0,
		EntryOrderType:        "LIMIT",
		StaleLossExitDuration: 6 * time.Hour,
		MaxHoldingDuration:    18 * time.Hour,
	})
	defer b.Close()

	var marketCalls, limitCalls atomic.Int32
	b.PlaceEntryFn = func(ctx context.Context, intent model.OrderIntent) (int64, error) {
		limitCalls.Add(1)
		return 100, nil
	}
	b.PlaceMarketEntryFn = func(ctx context.Context, intent model.OrderIntent) (int64, error) {
		marketCalls.Add(1)
		return 101, nil
	}

	t0 := time.Now().UTC().Add(-8 * time.Hour)
	b.HandleAccountUpdateEvent(model.AccountUpdateEvent{
		WalletBalance:    decimal.NewFromFloat(160.0),
		AvailableBalance: decimal.NewFromFloat(160.0),
		EventTime:        time.Now().UTC(),
		IsFullSnapshot:   true,
	})
	if ok, err := b.SubmitLimitEntry(model.OrderIntent{
		ClientOrderID:  "BO_MKT_1",
		Symbol:         "MKTUSDT",
		Side:           model.SideShort,
		EntryOrderType: "MARKET",
		Qty:            decimal.NewFromFloat(1.0),
		LimitPrice:     decimal.NewFromFloat(10.0),
		SLPrice:        decimal.NewFromFloat(11.0),
		TPPrice:        decimal.NewFromFloat(8.0),
	}); !ok || err != nil {
		t.Fatalf("SubmitLimitEntry MARKET override failed: ok=%v err=%v", ok, err)
	}
	if marketCalls.Load() != 1 || limitCalls.Load() != 0 {
		t.Fatalf("expected PlaceMarketEntryFn called once for per-intent MARKET override, got market=%d limit=%d", marketCalls.Load(), limitCalls.Load())
	}

	b.SetPeakEffectiveEquityUSDT(decimal.NewFromFloat(200.0))
	if dd := b.GetDrawdownFromPeakPct(); dd < 0.1999 || dd > 0.2001 {
		t.Fatalf("expected drawdown 0.20 (160 from peak 200), got %f", dd)
	}

	b.Mu.Lock()
	b.ActivePositions["LOSSUSDT"] = decimal.NewFromFloat(2.0)
	b.PositionSides["LOSSUSDT"] = model.SideShort
	b.PositionEntryPrices["LOSSUSDT"] = decimal.NewFromFloat(100.0)
	b.LastMarkPrices["LOSSUSDT"] = decimal.NewFromFloat(103.0)
	b.LastMarkUpdatedAt["LOSSUSDT"] = t0.Add(6 * time.Hour)
	b.PositionOpenTimes["LOSSUSDT"] = t0
	b.ActivePositions["STALEUSDT"] = decimal.NewFromFloat(2.0)
	b.PositionSides["STALEUSDT"] = model.SideShort
	b.PositionEntryPrices["STALEUSDT"] = decimal.NewFromFloat(100.0)
	b.LastMarkPrices["STALEUSDT"] = decimal.NewFromFloat(103.0)
	b.LastMarkUpdatedAt["STALEUSDT"] = t0.Add(5 * time.Hour) // > 15s stale at t0+6h!
	b.PositionOpenTimes["STALEUSDT"] = t0
	b.ActivePositions["WINUSDT"] = decimal.NewFromFloat(2.0)
	b.PositionSides["WINUSDT"] = model.SideShort
	b.PositionEntryPrices["WINUSDT"] = decimal.NewFromFloat(100.0)
	b.LastMarkPrices["WINUSDT"] = decimal.NewFromFloat(97.0)
	b.LastMarkUpdatedAt["WINUSDT"] = t0.Add(6 * time.Hour)
	b.PositionOpenTimes["WINUSDT"] = t0
	b.Mu.Unlock()

	// estimateAvailableBalanceLocked must stay side-effect-free on PeakEffectiveEquityUSDT
	b.Mu.Lock()
	b.WalletBalanceUSDT = decimal.NewFromFloat(250.0)
	_ = b.estimateAvailableBalanceLocked()
	peakAfterEst := b.PeakEffectiveEquityUSDT
	b.Mu.Unlock()
	if !peakAfterEst.Equal(decimal.NewFromFloat(200.0)) {
		t.Fatalf("expected estimateAvailableBalanceLocked not to mutate PeakEffectiveEquityUSDT=200.0, got %s", peakAfterEst)
	}

	// Per-intent MARKET override without HasFillMeta must record EntryWasMaker=false (taker)
	b.HandleUserDataOrderUpdateDetailed(model.OrderTradeUpdateEvent{
		ClientOrderID:   "BO_MKT_1",
		ExchangeOrderID: 101,
		Symbol:          "MKTUSDT",
		Status:          model.StatusFilled,
		CumFilledQty:    decimal.NewFromFloat(1.0),
		AvgPrice:        decimal.NewFromFloat(10.0),
		HasFillMeta:     false,
	})
	b.Mu.Lock()
	mktWasMaker, mktTracked := b.EntryWasMaker["MKTUSDT"]
	b.Mu.Unlock()
	if mktTracked && mktWasMaker {
		t.Fatalf("expected per-intent MARKET EntryWasMaker=false when HasFillMeta=false")
	}

	var failOnce atomic.Bool
	failOnce.Store(true)
	var closedMu sync.Mutex
	closedMap := make(map[string]string)
	b.EmergencyMarketCloseFn = func(ctx context.Context, symbol string, side model.Side, qty decimal.Decimal, reason string) error {
		if failOnce.Load() {
			return fmt.Errorf("transient error")
		}
		closedMu.Lock()
		closedMap[symbol] = reason
		closedMu.Unlock()
		return nil
	}

	// Failure must clear ClosingReason
	b.CheckMaxHoldingTimeouts(t0.Add(6 * time.Hour))
	waitLiveBrokerAsync(b)
	b.Mu.Lock()
	staleReason := b.ClosingReason["LOSSUSDT"]
	b.Mu.Unlock()
	if staleReason != "" {
		t.Fatalf("expected ClosingReason cleared after EmergencyMarketClose failure, got %q", staleReason)
	}

	// Success triggers TIME_STOP_STALE_LOSS ONLY for fresh underwater LOSSUSDT (ignores stale STALEUSDT and profitable WINUSDT)
	failOnce.Store(false)
	b.CheckMaxHoldingTimeouts(t0.Add(6 * time.Hour))
	waitLiveBrokerAsync(b)
	closedMu.Lock()
	defer closedMu.Unlock()
	if closedMap["LOSSUSDT"] != "TIME_STOP_STALE_LOSS" || closedMap["STALEUSDT"] != "" || closedMap["WINUSDT"] != "" {
		t.Fatalf("expected only fresh LOSSUSDT closed with TIME_STOP_STALE_LOSS, got %+v", closedMap)
	}
}

func TestLiveBroker_RestingTP1AndPartialEntrySafety(t *testing.T) {
	b := NewBinanceLiveBroker(LiveBrokerConfig{
		MaxSlots:         3,
		AccountLeverage:  8.0,
		EntryOrderType:   "LIMIT",
		PartialTPEnabled: true,
		PartialTP1Ratio:  0.50,
		TrailingEnabled:  true,
	})
	defer b.Close()

	var canceledEntries []string
	var mu sync.Mutex
	tp1PlacedCh := make(chan struct{}, 2)
	b.PlaceEntryFn = func(ctx context.Context, intent model.OrderIntent) (int64, error) { return 1001, nil }
	b.PlaceAlgoOrderFn = func(ctx context.Context, symbol string, side model.Side, orderType string, qty, triggerPrice decimal.Decimal, clientAlgoID string) (int64, error) {
		return time.Now().UnixNano(), nil
	}
	b.PlaceLimitCloseFn = func(ctx context.Context, symbol string, side model.Side, qty, price decimal.Decimal, clientOrderID string) (int64, string, error) {
		select {
		case tp1PlacedCh <- struct{}{}:
		default:
		}
		return 3001, clientOrderID, nil
	}
	b.CancelOrderFn = func(ctx context.Context, symbol string, exchangeOrderID int64, clientOrderID string) error {
		mu.Lock()
		canceledEntries = append(canceledEntries, clientOrderID)
		mu.Unlock()
		return nil
	}
	b.CancelAlgoOrderFn = func(ctx context.Context, symbol string, algoID int64) error { return nil }
	b.HandleAccountUpdate(decimal.NewFromInt(1000), decimal.Zero, decimal.NewFromInt(1000), nil, time.Now().UTC())

	ok, err := b.SubmitLimitEntry(model.OrderIntent{
		ClientOrderID: "ENTRY_PART_1", Symbol: "SOLUSDT", Side: model.SideLong,
		Qty: decimal.NewFromFloat(10.0), LimitPrice: decimal.NewFromFloat(100.0),
		SLPrice: decimal.NewFromFloat(98.0), TPPrice: decimal.NewFromFloat(106.0), TP1Price: decimal.NewFromFloat(102.0),
		ATRAtEntry: decimal.NewFromFloat(1.0),
	})
	if !ok || err != nil {
		t.Fatalf("SubmitLimitEntry failed: ok=%v err=%v", ok, err)
	}

	// Verify ReserveEntryIntent did NOT pre-populate InitialQtys with 10.0
	b.Mu.Lock()
	initPreFill := b.InitialQtys["SOLUSDT"]
	b.Mu.Unlock()
	if !initPreFill.IsZero() {
		t.Fatalf("expected InitialQtys zero before first fill, got %s", initPreFill)
	}

	// Partial entry fill: 6 of 10 filled
	b.HandleUserDataOrderUpdate("ENTRY_PART_1", 1001, "SOLUSDT", model.StatusPartiallyFilled, decimal.NewFromFloat(6.0), decimal.NewFromFloat(100.0), decimal.Zero)
	<-tp1PlacedCh // Wait for gen=1 protection & resting TP1 placement to finish cleanly
	b.Mu.Lock()
	initAfterPart := b.InitialQtys["SOLUSDT"]
	b.Mu.Unlock()
	if !initAfterPart.Equal(decimal.NewFromFloat(6.0)) {
		t.Fatalf("expected InitialQtys=6.0 after partial entry fill, got %s", initAfterPart)
	}

	// Wait briefly for replaceStopLossAsync inside processTP1ExecutedWithFee too if needed, and verify ENTRY_PART_1 canceled
	b.processTP1ExecutedWithFee("SOLUSDT", decimal.NewFromFloat(3.0), decimal.NewFromFloat(102.0), "ALGO_TP1_SOL", true, decimal.Zero, "USDT")

	b.Mu.Lock()
	remQty := b.ActivePositions["SOLUSDT"]
	_, stillPending := b.OrdersByClient["ENTRY_PART_1"]
	b.Mu.Unlock()
	if !remQty.Equal(decimal.NewFromFloat(3.0)) {
		t.Fatalf("expected ActivePositions=3.0 after TP1 on partial fill, got %s", remQty)
	}
	if stillPending {
		t.Fatalf("expected partially filled entry removed on resting TP1 fill")
	}

	// Wait briefly for async cancel call
	deadline := time.Now().Add(time.Second)
	for time.Now().Before(deadline) {
		mu.Lock()
		n := len(canceledEntries)
		mu.Unlock()
		if n > 0 {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	mu.Lock()
	if len(canceledEntries) != 1 || canceledEntries[0] != "ENTRY_PART_1" {
		t.Fatalf("expected ENTRY_PART_1 canceled upon resting TP1 fill, got %v", canceledEntries)
	}
	mu.Unlock()
}

func TestLiveBroker_TP1CanceledAfterAccountUpdate_NoDoubleDeductionOrFalseClose(t *testing.T) {
	b := NewBinanceLiveBroker(LiveBrokerConfig{MaxSlots: 3, PartialTPEnabled: true, PartialTP1Ratio: 0.50})
	defer b.Close()

	var slCanceled atomic.Int32
	b.CancelAlgoOrderFn = func(ctx context.Context, symbol string, algoID int64) error {
		slCanceled.Add(1)
		return nil
	}

	t0 := time.Now().UTC()
	b.Mu.Lock()
	b.ActivePositions["ETHUSDT"] = decimal.NewFromFloat(5.0) // Already reduced from 10->5 by ACCOUNT_UPDATE!
	b.InitialQtys["ETHUSDT"] = decimal.NewFromFloat(10.0)
	b.PositionSides["ETHUSDT"] = model.SideLong
	b.PositionEntryPrices["ETHUSDT"] = decimal.NewFromFloat(2000.0)
	b.PositionOpenTimes["ETHUSDT"] = t0
	b.Protections["ETHUSDT"] = &model.LivePositionProtection{
		Symbol: "ETHUSDT", Side: model.SideLong, SLOrderID: 9991, SLClientAlgoID: "ALGO_SL_ETH",
		SLPrice: decimal.NewFromFloat(1950), SLStatus: model.ProtectionAcked, ProtectedQty: decimal.NewFromFloat(10.0),
		TP1OrderID: 3331, TP1ClientOrderID: "ALGO_TP1_ETH",
	}
	b.Mu.Unlock()

	// Resting TP1 CANCELED with CumFilledQty=5.0 after ACCOUNT_UPDATE already updated ActivePositions=5.0
	b.HandleUserDataOrderUpdateDetailed(model.OrderTradeUpdateEvent{
		ClientOrderID: "ALGO_TP1_ETH", ExchangeOrderID: 3331, Symbol: "ETHUSDT",
		Status: model.StatusCanceled, CumFilledQty: decimal.NewFromFloat(5.0), AvgPrice: decimal.NewFromFloat(2050.0),
	})

	b.Mu.Lock()
	rem := b.ActivePositions["ETHUSDT"]
	_, hasProt := b.Protections["ETHUSDT"]
	committed := b.TP1CommittedQtys["ETHUSDT"]
	b.Mu.Unlock()
	if !rem.Equal(decimal.NewFromFloat(5.0)) || !hasProt || !committed.Equal(decimal.NewFromFloat(5.0)) {
		t.Fatalf("expected 5.0 runner and SL intact without double deduction, rem=%s hasProt=%v committed=%s", rem, hasProt, committed)
	}
	if slCanceled.Load() != 0 {
		t.Fatalf("expected live SL NOT canceled when runner remains open")
	}
}

func TestLiveBroker_ExecuteProtectionPlan_CommitsNewIDsBeforeCancel_AndRepairFixes(t *testing.T) {
	b := NewBinanceLiveBroker(LiveBrokerConfig{MaxSlots: 3, PartialTPEnabled: false, TrailingEnabled: false})
	defer b.Close()

	var slCancelCh = make(chan struct{})
	b.PlaceAlgoOrderFn = func(ctx context.Context, symbol string, side model.Side, orderType string, qty, triggerPrice decimal.Decimal, clientAlgoID string) (int64, error) {
		if orderType == "STOP_MARKET" {
			return 20002, nil
		}
		return 30002, nil
	}
	b.CancelAlgoOrderFn = func(ctx context.Context, symbol string, algoID int64) error {
		if algoID == 10001 {
			// Simulate Binance WS ALGO_UPDATE(CANCELED) for old SL arriving during cancel!
			b.HandleAlgoOrderUpdate(model.AlgoOrderUpdateEvent{
				Symbol: "BTCUSDT", AlgoID: 10001, ClientAlgoID: "OLD_SL_CID", OrderType: "STOP_MARKET", AlgoStatus: "CANCELED",
			})
			close(slCancelCh)
		}
		return nil
	}

	b.Mu.Lock()
	b.ActivePositions["BTCUSDT"] = decimal.NewFromFloat(1.0)
	b.PositionSides["BTCUSDT"] = model.SideLong
	b.PositionEntryPrices["BTCUSDT"] = decimal.NewFromFloat(60000.0)
	b.Protections["BTCUSDT"] = &model.LivePositionProtection{
		Symbol: "BTCUSDT", Side: model.SideLong, PlanGeneration: 1, SLOrderID: 10001, SLClientAlgoID: "OLD_SL_CID", SLStatus: model.ProtectionAcked,
	}
	b.Mu.Unlock()

	rec := &model.LiveOrderRecord{
		ClientOrderID: "ENT_BTC", Symbol: "BTCUSDT", Side: model.SideLong, IsEntry: true, Status: model.StatusFilled,
		CumulativeFilledQty: decimal.NewFromFloat(1.0), SLPrice: decimal.NewFromFloat(59000), TPPrice: decimal.NewFromFloat(62000),
	}
	b.Mu.Lock()
	plan, need := b.planProtectionSyncLocked(rec)
	b.Mu.Unlock()
	if !need {
		t.Fatalf("expected protection plan needed")
	}
	b.executeProtectionPlan(plan)
	<-slCancelCh

	b.Mu.Lock()
	prot := b.Protections["BTCUSDT"]
	slCID := prot.SLClientAlgoID
	slStatus := prot.SLStatus
	protQty := prot.ProtectedQty
	b.Mu.Unlock()
	if slCID != plan.ClientSLAlgoID || slStatus != model.ProtectionAcked || !protQty.Equal(decimal.NewFromFloat(1.0)) {
		t.Fatalf("expected new SLClientAlgoID=%q & ACKED preserved across old ALGO_UPDATE race, got cid=%q status=%v qty=%s",
			plan.ClientSLAlgoID, slCID, slStatus, protQty)
	}

	// Verify RepairFailedProtections cancels old SL, sets ProtectedQty, resets retries, and updates TPClientAlgoID
	var canceledOlds []int64
	var mu sync.Mutex
	b2 := NewBinanceLiveBroker(LiveBrokerConfig{MaxSlots: 3, PartialTPEnabled: false, TrailingEnabled: false})
	defer b2.Close()
	b2.PlaceAlgoOrderFn = func(ctx context.Context, symbol string, side model.Side, orderType string, qty, triggerPrice decimal.Decimal, clientAlgoID string) (int64, error) {
		if orderType == "STOP_MARKET" {
			return 55501, nil
		}
		return 55502, nil
	}
	b2.CancelAlgoOrderFn = func(ctx context.Context, symbol string, algoID int64) error {
		mu.Lock()
		canceledOlds = append(canceledOlds, algoID)
		mu.Unlock()
		return nil
	}
	b2.Mu.Lock()
	b2.ActivePositions["ETHUSDT"] = decimal.NewFromFloat(2.0)
	b2.PositionSides["ETHUSDT"] = model.SideLong
	b2.PositionEntryPrices["ETHUSDT"] = decimal.NewFromFloat(2000)
	b2.Protections["ETHUSDT"] = &model.LivePositionProtection{
		Symbol: "ETHUSDT", Side: model.SideLong, PlanGeneration: 2,
		SLOrderID: 44401, SLClientAlgoID: "OLD_R_SL", SLStatus: model.ProtectionFailed, SLPrice: decimal.NewFromFloat(1950), SLRetryCount: 2,
		TPOrderID: 44402, TPClientAlgoID: "OLD_R_TP", TPStatus: model.ProtectionFailed, TPPrice: decimal.NewFromFloat(2100), TPRetryCount: 3,
		ProtectedQty: decimal.Zero,
	}
	b2.Mu.Unlock()

	b2.RepairFailedProtections(time.Now().UTC().Add(time.Minute))
	b2.Mu.Lock()
	p2 := b2.Protections["ETHUSDT"]
	b2.Mu.Unlock()
	if !p2.ProtectedQty.Equal(decimal.NewFromFloat(2.0)) || p2.SLRetryCount != 0 || p2.TPRetryCount != 0 || p2.TPClientAlgoID == "" || p2.TPClientAlgoID == "OLD_R_TP" {
		t.Fatalf("unexpected repair state: %+v", p2)
	}
	mu.Lock()
	if len(canceledOlds) != 2 {
		t.Fatalf("expected old SL & old TP canceled on repair, got %v", canceledOlds)
	}
	mu.Unlock()
}

func TestLiveAndDryRunBroker_CloseDrainsAsyncAndFIFOWithoutResurrection(t *testing.T) {
	// DryRunBroker FIFO Close order + RestoreOpenPosition pro-rated fee
	d := NewDryRunBroker(decimal.NewFromInt(1000), DryRunConfig{MaxSlots: 3, PartialTPEnabled: true, PartialTP1Ratio: 0.50})
	var events []string
	var evMu sync.Mutex
	d.OnPositionSavedFn = func(pos VirtualOpenPosition) {
		evMu.Lock()
		events = append(events, "save:"+pos.Symbol)
		evMu.Unlock()
	}
	d.OnPositionDeletedFn = func(id string) {
		evMu.Lock()
		events = append(events, "delete:"+id)
		evMu.Unlock()
	}

	d.Mu.Lock()
	pos := &VirtualOpenPosition{
		ClientOrderID: "DRY_FIFO", Symbol: "SOLUSDT", Side: model.SideLong,
		Qty: decimal.NewFromInt(5), InitialQty: decimal.NewFromInt(10),
		EntryPrice: decimal.NewFromInt(100), EntryFee: decimal.NewFromInt(10),
		CurrentSLPrice: decimal.NewFromInt(95), TPPrice: decimal.NewFromInt(110),
	}
	d.enqueuePositionEvent(PositionEvent{Type: PositionEventSave, Pos: *pos})
	d.enqueuePositionEvent(PositionEvent{Type: PositionEventDelete, ClientOrderIDOrSymbol: "DRY_FIFO"})
	d.Mu.Unlock()
	d.Close()

	evMu.Lock()
	if len(events) != 2 || events[0] != "save:SOLUSDT" || events[1] != "delete:DRY_FIFO" {
		t.Fatalf("expected strict FIFO [save, delete], got %v", events)
	}
	evMu.Unlock()

	// RestoreOpenPosition post-TP1 fee parity with GetPureRealizedEquityClosedTradesUSDT
	d2 := NewDryRunBroker(decimal.NewFromInt(1043), DryRunConfig{MaxSlots: 3})
	defer d2.Close()
	d2.RestoreOpenPosition(&VirtualOpenPosition{
		ClientOrderID: "DRY_RST", Symbol: "SOLUSDT", Side: model.SideLong,
		Qty: decimal.NewFromInt(5), InitialQty: decimal.NewFromInt(10),
		EntryPrice: decimal.NewFromInt(100), EntryFee: decimal.NewFromInt(10),
		CurrentSLPrice: decimal.NewFromInt(100),
	})
	if !d2.GetRealizedEquityUSDT().Equal(decimal.NewFromInt(1038)) {
		t.Fatalf("expected prorated entryFeeRem=5 subtracted (1043-5=1038), got %s", d2.GetRealizedEquityUSDT())
	}
}

func TestLiveBroker_TP1MarketFallback_AmbiguousError_IsTrackedGuards_AndTierNeverDowngrades(t *testing.T) {
	// 1. TP1 Market Fallback: when cancel fails and resting TP1 is still PARTIALLY_FILLED, do NOT double subtract or send MarketClose
	b := NewBinanceLiveBroker(LiveBrokerConfig{
		MaxSlots:         3,
		PartialTPEnabled: true,
		PartialTP1Ratio:  0.50,
		TrailingEnabled:  true,
	})
	defer b.Close()

	var marketCloseCalls atomic.Int32
	doneQuery := make(chan struct{})
	b.CancelOrderFn = func(ctx context.Context, symbol string, exchangeOrderID int64, clientOrderID string) error {
		return fmt.Errorf("transient cancel error")
	}
	b.QueryOrderFn = func(ctx context.Context, symbol, clientOrderID string) (*model.LiveOrderRecord, error) {
		defer close(doneQuery)
		return &model.LiveOrderRecord{
			ClientOrderID: clientOrderID, ExchangeOrderID: 8801, Symbol: symbol,
			Status: model.StatusPartiallyFilled, CumulativeFilledQty: decimal.NewFromFloat(3.0),
			AvgPrice: decimal.NewFromFloat(102.0),
		}, nil
	}
	b.MarketCloseFn = func(ctx context.Context, symbol string, side model.Side, qty decimal.Decimal, clientOrderID string) (int64, decimal.Decimal, decimal.Decimal, error) {
		marketCloseCalls.Add(1)
		return 9901, decimal.NewFromFloat(103), qty, nil
	}

	t0 := time.Now().UTC()
	b.Mu.Lock()
	b.ActivePositions["SOLUSDT"] = decimal.NewFromFloat(8.0) // 10 - 2 already filled
	b.InitialQtys["SOLUSDT"] = decimal.NewFromFloat(10.0)
	b.TP1FilledQtys["SOLUSDT"] = decimal.NewFromFloat(2.0)
	b.PositionSides["SOLUSDT"] = model.SideLong
	b.PositionEntryPrices["SOLUSDT"] = decimal.NewFromFloat(100.0)
	b.PositionOpenTimes["SOLUSDT"] = t0
	b.ATRAtEntry["SOLUSDT"] = decimal.NewFromFloat(1.0)
	b.TP1Prices["SOLUSDT"] = decimal.NewFromFloat(102.0)
	b.Protections["SOLUSDT"] = &model.LivePositionProtection{
		Symbol: "SOLUSDT", Side: model.SideLong, PlanGeneration: 1,
		TP1OrderID: 8801, TP1ClientOrderID: "ALGO_TP1_SOL",
	}
	b.Mu.Unlock()

	b.OnRealtimeTick("SOLUSDT", 103.0, 103.1, 103.0, 103.0, 1.0, false, t0.Add(time.Second))
	<-doneQuery
	b.Close() // Wait async goroutine finish

	if marketCloseCalls.Load() != 0 {
		t.Fatalf("expected 0 MarketClose calls while resting TP1 is still PARTIALLY_FILLED, got %d", marketCloseCalls.Load())
	}
	b.Mu.Lock()
	if b.IsTP1Hits["SOLUSDT"] || b.Protections["SOLUSDT"].TP1OrderID != 8801 || !b.ActivePositions["SOLUSDT"].Equal(decimal.NewFromFloat(7.0)) {
		t.Fatalf("expected resting TP1 ID restored and 1.0 delta applied (8->7), hit=%v prot=%+v qty=%s",
			b.IsTP1Hits["SOLUSDT"], b.Protections["SOLUSDT"], b.ActivePositions["SOLUSDT"])
	}
	b.Mu.Unlock()

	// 2. Ambiguous PlaceEntry + QueryOrder failure preserves OrdersByClient & SL metadata
	b2 := NewBinanceLiveBroker(LiveBrokerConfig{MaxSlots: 3, AccountLeverage: 8.0, EntryOrderType: "LIMIT"})
	defer b2.Close()
	b2.PlaceEntryFn = func(ctx context.Context, intent model.OrderIntent) (int64, error) {
		return 0, fmt.Errorf("context deadline exceeded")
	}
	b2.QueryOrderFn = func(ctx context.Context, symbol, clientOrderID string) (*model.LiveOrderRecord, error) {
		return nil, fmt.Errorf("i/o timeout")
	}
	b2.HandleAccountUpdate(decimal.NewFromInt(1000), decimal.Zero, decimal.NewFromInt(1000), nil, t0)
	_, _ = b2.SubmitLimitEntry(model.OrderIntent{
		ClientOrderID: "AMB_1", Symbol: "ADAUSDT", Side: model.SideLong,
		Qty: decimal.NewFromFloat(100), LimitPrice: decimal.NewFromFloat(1.0),
		SLPrice: decimal.NewFromFloat(0.95), TPPrice: decimal.NewFromFloat(1.10), ATRAtEntry: decimal.NewFromFloat(0.02),
	})
	b2.Mu.Lock()
	ambRec := b2.OrdersByClient["AMB_1"]
	b2.Mu.Unlock()
	if ambRec == nil || !ambRec.SLPrice.Equal(decimal.NewFromFloat(0.95)) {
		t.Fatalf("expected ambiguous failure to preserve OrdersByClient & SLPrice, got %+v", ambRec)
	}

	// 3. Empty/zero isTrackedSL/isTrackedTP must NOT match MANUAL_CLOSE as STOP_LOSS or TAKE_PROFIT
	b3 := NewBinanceLiveBroker(LiveBrokerConfig{MaxSlots: 3})
	defer b3.Close()
	var closedReason string
	doneTrade := make(chan struct{})
	b3.OnTradeClosedFn = func(rec TradeClosedRecord) {
		closedReason = rec.ExitReason
		close(doneTrade)
	}
	b3.Mu.Lock()
	b3.ActivePositions["DOGEUSDT"] = decimal.NewFromFloat(100)
	b3.PositionSides["DOGEUSDT"] = model.SideLong
	b3.PositionEntryPrices["DOGEUSDT"] = decimal.NewFromFloat(0.10)
	b3.PositionOpenTimes["DOGEUSDT"] = t0
	b3.Protections["DOGEUSDT"] = &model.LivePositionProtection{
		Symbol: "DOGEUSDT", Side: model.SideLong,
		SLOrderID: 12345, SLClientAlgoID: "REAL_SL",
		TPOrderID: 0, TPClientAlgoID: "", // Empty TP tracking (e.g. Partial+Trailing)
	}
	b3.Mu.Unlock()
	b3.HandleUserDataOrderUpdateDetailed(model.OrderTradeUpdateEvent{
		ClientOrderID: "", ExchangeOrderID: 0, Symbol: "DOGEUSDT",
		Status: model.StatusFilled, CumFilledQty: decimal.NewFromFloat(100), AvgPrice: decimal.NewFromFloat(0.11),
	})
	<-doneTrade
	if closedReason != "MANUAL_CLOSE" {
		t.Fatalf("expected MANUAL_CLOSE when clientOrderID=='' and exchangeOrderID==0, got %q", closedReason)
	}

	// 4. replaceStopLossAsync must NOT downgrade ProtectionTier from 2 to 1
	b4 := NewBinanceLiveBroker(LiveBrokerConfig{MaxSlots: 3})
	b4.PlaceAlgoOrderFn = func(ctx context.Context, symbol string, side model.Side, orderType string, qty, triggerPrice decimal.Decimal, clientAlgoID string) (int64, error) {
		return 77701, nil
	}
	b4.Mu.Lock()
	b4.Protections["AVAXUSDT"] = &model.LivePositionProtection{Symbol: "AVAXUSDT", PlanGeneration: 1}
	b4.ProtectionTiers["AVAXUSDT"] = 2
	b4.Mu.Unlock()
	doneReplace := make(chan struct{})
	b4.replaceStopLossAsync(slReplaceRequest{
		symbol: "AVAXUSDT", exitSide: model.SideShort, targetQty: decimal.NewFromFloat(1),
		targetSL: decimal.NewFromFloat(20), clientSLAlgoID: "SL_TIER1", generation: 1,
		targetTier: 1, maxAttempts: 1, onDone: func() { close(doneReplace) },
	})
	<-doneReplace
	b4.Close()
	b4.Mu.Lock()
	tier := b4.ProtectionTiers["AVAXUSDT"]
	b4.Mu.Unlock()
	if tier != 2 {
		t.Fatalf("expected ProtectionTier NOT downgraded from 2 to 1, got %d", tier)
	}
}

func TestDryRunBroker_FullTPRequiresContractPriceNotMarkPrice(t *testing.T) {
	now := time.Now().UTC()
	d := NewDryRunBroker(decimal.NewFromFloat(10000), DryRunConfig{
		MaxSlots:            3,
		MaxDailyDrawdownPct: -0.05,
		AccountLeverage:     5.0,
		EntryOrderType:      "MARKET",
		TakerFeeRate:        0.0005,
	})
	defer d.Close()

	closedCh := make(chan TradeClosedRecord, 4)
	d.OnTradeClosedFn = func(rec TradeClosedRecord) {
		closedCh <- rec
	}

	// Long position: entry 100, TP 110. Mark hits 110.5 while BestBid stays at 109.5 -> must NOT close.
	ok, err := d.SubmitLimitEntry(model.OrderIntent{
		ClientOrderID: "DRY_TP_LONG",
		Symbol:        "ETHUSDT",
		Side:          model.SideLong,
		Qty:           decimal.NewFromFloat(1.0),
		LimitPrice:    decimal.NewFromFloat(100.0),
		SLPrice:       decimal.NewFromFloat(95.0),
		TPPrice:       decimal.NewFromFloat(110.0),
		CreatedAt:     now,
	})
	if !ok || err != nil {
		t.Fatalf("SubmitLimitEntry long failed: %v", err)
	}
	d.OnRealtimeTick("ETHUSDT", 109.5, 109.6, 110.5, 0, 0, false, now.Add(time.Second))
	d.Mu.Lock()
	_, stillOpenLong := d.OpenPositions["ETHUSDT"]
	d.Mu.Unlock()
	if !stillOpenLong {
		t.Fatalf("expected LONG position NOT to trigger full TP on markPrice=110.5 while bestBid=109.5")
	}

	// Trade/contract price reaches 110.0 -> triggers TAKE_PROFIT.
	d.OnRealtimeTick("ETHUSDT", 110.0, 110.1, 110.0, 110.0, 0.5, false, now.Add(2*time.Second))
	select {
	case rec := <-closedCh:
		if rec.ExitReason != "TAKE_PROFIT" {
			t.Fatalf("expected TAKE_PROFIT for long, got %s", rec.ExitReason)
		}
	case <-time.After(2 * time.Second):
		t.Fatalf("timeout waiting for long TAKE_PROFIT")
	}

	// Short position: entry 100, TP 90. Mark hits 89.5 while BestAsk stays at 90.5 -> must NOT close.
	ok, err = d.SubmitLimitEntry(model.OrderIntent{
		ClientOrderID: "DRY_TP_SHORT",
		Symbol:        "SOLUSDT",
		Side:          model.SideShort,
		Qty:           decimal.NewFromFloat(1.0),
		LimitPrice:    decimal.NewFromFloat(100.0),
		SLPrice:       decimal.NewFromFloat(105.0),
		TPPrice:       decimal.NewFromFloat(90.0),
		CreatedAt:     now.Add(3 * time.Second),
	})
	if !ok || err != nil {
		t.Fatalf("SubmitLimitEntry short failed: %v", err)
	}
	d.OnRealtimeTick("SOLUSDT", 90.4, 90.5, 89.5, 0, 0, false, now.Add(4*time.Second))
	d.Mu.Lock()
	_, stillOpenShort := d.OpenPositions["SOLUSDT"]
	d.Mu.Unlock()
	if !stillOpenShort {
		t.Fatalf("expected SHORT position NOT to trigger full TP on markPrice=89.5 while bestAsk=90.5")
	}
	d.OnRealtimeTick("SOLUSDT", 89.9, 90.0, 90.0, 90.0, 0.5, true, now.Add(5*time.Second))
	select {
	case rec := <-closedCh:
		if rec.ExitReason != "TAKE_PROFIT" {
			t.Fatalf("expected TAKE_PROFIT for short, got %s", rec.ExitReason)
		}
	case <-time.After(2 * time.Second):
		t.Fatalf("timeout waiting for short TAKE_PROFIT")
	}
}

func TestDryRunBroker_PartialFillTimeoutEvaluatesSLOnSameTick(t *testing.T) {
	now := time.Now().UTC()
	d := NewDryRunBroker(decimal.NewFromFloat(10000), DryRunConfig{
		MaxSlots:            3,
		MaxDailyDrawdownPct: -0.05,
		AccountLeverage:     5.0,
		EntryOrderType:      "LIMIT",
		LimitOrderTimeout:   10 * time.Second,
		MakerFeeRate:        0.0002,
		TakerFeeRate:        0.0005,
	})
	defer d.Close()

	closedCh := make(chan TradeClosedRecord, 2)
	d.OnTradeClosedFn = func(rec TradeClosedRecord) {
		closedCh <- rec
	}

	ok, err := d.SubmitLimitEntry(model.OrderIntent{
		ClientOrderID: "DRY_PARTIAL_TO",
		Symbol:        "BTCUSDT",
		Side:          model.SideLong,
		Qty:           decimal.NewFromFloat(10.0),
		LimitPrice:    decimal.NewFromFloat(100.0),
		SLPrice:       decimal.NewFromFloat(95.0),
		TPPrice:       decimal.NewFromFloat(110.0),
		CreatedAt:     now,
	})
	if !ok || err != nil {
		t.Fatalf("SubmitLimitEntry failed: %v", err)
	}

	// Partial fill of 4 out of 10 at t+1s.
	d.OnRealtimeTick("BTCUSDT", 100.0, 100.1, 100.0, 100.0, 4.0, true, now.Add(1*time.Second))

	// At t+15s (past 10s LimitOrderTimeout), a sell trade at 100 arrives simultaneously with mark breaching SL (94.5).
	// Expired order MUST NOT fill the remaining 6, AND SL MUST evaluate and close the 4-unit position on this exact tick.
	d.OnRealtimeTick("BTCUSDT", 94.4, 94.6, 94.5, 100.0, 6.0, true, now.Add(15*time.Second))

	d.Mu.Lock()
	_, hasPending := d.PendingOrders["BTCUSDT"]
	_, hasPos := d.OpenPositions["BTCUSDT"]
	d.Mu.Unlock()
	if hasPending || hasPos {
		t.Fatalf("expected pending order purged and open position closed by SL on same timeout tick (hasPending=%v hasPos=%v)", hasPending, hasPos)
	}

	select {
	case rec := <-closedCh:
		if rec.ExitReason != "STOP_LOSS" || !rec.Qty.Equal(decimal.NewFromFloat(4.0)) {
			t.Fatalf("expected STOP_LOSS with qty=4, got reason=%s qty=%s", rec.ExitReason, rec.Qty)
		}
	case <-time.After(2 * time.Second):
		t.Fatalf("timeout waiting for STOP_LOSS trade closed record")
	}
}

func TestDryRunBroker_MaxHoldingRespectsMarkFreshness(t *testing.T) {
	now := time.Now().UTC()
	d := NewDryRunBroker(decimal.NewFromFloat(10000), DryRunConfig{
		MaxSlots:            3,
		MaxDailyDrawdownPct: -0.05,
		AccountLeverage:     5.0,
		EntryOrderType:      "MARKET",
		MaxHoldingDuration:  1 * time.Hour,
		MaxMarkStaleness:    30 * time.Second,
		TakerFeeRate:        0.0005,
	})
	defer d.Close()

	closedCh := make(chan TradeClosedRecord, 2)
	d.OnTradeClosedFn = func(rec TradeClosedRecord) {
		closedCh <- rec
	}

	ok, err := d.SubmitLimitEntry(model.OrderIntent{
		ClientOrderID: "DRY_STALE_MAXHOLD",
		Symbol:        "ETHUSDT",
		Side:          model.SideLong,
		Qty:           decimal.NewFromFloat(1.0),
		LimitPrice:    decimal.NewFromFloat(100.0),
		SLPrice:       decimal.NewFromFloat(90.0),
		TPPrice:       decimal.NewFromFloat(120.0),
		CreatedAt:     now,
	})
	if !ok || err != nil {
		t.Fatalf("SubmitLimitEntry failed: %v", err)
	}

	// Mark price updated at t+1m, then feed goes silent for ~2h.
	d.OnRealtimeTick("ETHUSDT", 99.9, 100.1, 100.0, 0, 0, false, now.Add(1*time.Minute))
	d.CheckTimeouts(now.Add(2 * time.Hour))

	d.Mu.Lock()
	_, stillOpen := d.OpenPositions["ETHUSDT"]
	d.Mu.Unlock()
	if !stillOpen {
		t.Fatalf("expected position NOT closed by TIME_STOP_MAX_HOLDING when mark price is stale > MaxMarkStaleness")
	}

	// Fresh mark arrives -> next CheckTimeouts closes with TIME_STOP_MAX_HOLDING.
	tFresh := now.Add(2*time.Hour + 1*time.Second)
	d.OnRealtimeTick("ETHUSDT", 99.9, 100.1, 100.0, 0, 0, false, tFresh)
	d.CheckTimeouts(tFresh.Add(1 * time.Second))

	select {
	case rec := <-closedCh:
		if rec.ExitReason != "TIME_STOP_MAX_HOLDING" {
			t.Fatalf("expected TIME_STOP_MAX_HOLDING once mark is fresh, got %s", rec.ExitReason)
		}
	case <-time.After(2 * time.Second):
		t.Fatalf("timeout waiting for TIME_STOP_MAX_HOLDING close")
	}
}

func TestLiveBroker_ReconcileOfflineCloseAbortedWhenPositionRiskNonZeroOrErrored(t *testing.T) {
	now := time.Now().UTC()
	setup := func() (*BinanceLiveBroker, *atomic.Int32) {
		b := NewBinanceLiveBroker(LiveBrokerConfig{
			MaxSlots:         3,
			PartialTPEnabled: true,
			TrailingEnabled:  true,
		})
		var canceledAlgos atomic.Int32
		b.CancelAlgoOrderFn = func(ctx context.Context, symbol string, algoID int64) error {
			canceledAlgos.Add(1)
			return nil
		}
		b.Mu.Lock()
		b.ActivePositions["SOLUSDT"] = decimal.NewFromFloat(5)
		b.PositionSides["SOLUSDT"] = model.SideShort
		b.PositionOpenTimes["SOLUSDT"] = now.Add(-2 * time.Minute) // past 15s grace
		b.Protections["SOLUSDT"] = &model.LivePositionProtection{
			Symbol:         "SOLUSDT",
			Side:           model.SideShort,
			SLOrderID:      9001,
			SLClientAlgoID: "ALGO_SL_SOL",
			SLStatus:       model.ProtectionAcked,
			ProtectedQty:   decimal.NewFromFloat(5),
		}
		b.Mu.Unlock()
		return b, &canceledAlgos
	}

	// 1. ConfirmPositionZeroFn returns (false, nil) -> position STILL open -> must NOT delete state or cancel SL.
	b1, canceled1 := setup()
	b1.ConfirmPositionZeroFn = func(ctx context.Context, symbol string) (bool, error) {
		return false, nil
	}
	b1.reconcileAfterAccountSnapshot(map[string]model.LivePosition{}, now)
	b1.Close()
	if canceled1.Load() != 0 || !b1.HasActiveOrderOrPosition("SOLUSDT") {
		t.Fatalf("expected state & SL preserved when ConfirmPositionZeroFn reports position non-zero (canceled=%d)", canceled1.Load())
	}

	// 2. ConfirmPositionZeroFn returns error -> fail-closed -> must NOT delete state or cancel SL.
	b2, canceled2 := setup()
	b2.ConfirmPositionZeroFn = func(ctx context.Context, symbol string) (bool, error) {
		return false, fmt.Errorf("api timeout")
	}
	b2.reconcileAfterAccountSnapshot(map[string]model.LivePosition{}, now)
	b2.Close()
	if canceled2.Load() != 0 || !b2.HasActiveOrderOrPosition("SOLUSDT") {
		t.Fatalf("expected state & SL preserved when ConfirmPositionZeroFn errors (canceled=%d)", canceled2.Load())
	}

	// 3. ConfirmPositionZeroFn confirms zero (true, nil) -> cleans up and cancels leftover SL.
	b3, canceled3 := setup()
	b3.ConfirmPositionZeroFn = func(ctx context.Context, symbol string) (bool, error) {
		return true, nil
	}
	b3.reconcileAfterAccountSnapshot(map[string]model.LivePosition{}, now)
	b3.Close()
	if canceled3.Load() != 1 || b3.HasActiveOrderOrPosition("SOLUSDT") {
		t.Fatalf("expected state cleaned up & SL canceled when ConfirmPositionZeroFn confirms zero (canceled=%d)", canceled3.Load())
	}
}

func TestLiveBroker_RestoreOpenPosition_UndersizedSLTriggersUpgradeWithoutNakedWindow(t *testing.T) {
	now := time.Now().UTC()
	b := NewBinanceLiveBroker(LiveBrokerConfig{
		MaxSlots:         3,
		PartialTPEnabled: true,
		TrailingEnabled:  true,
	})
	defer b.Close()

	// Undersized SL exists on exchange (qty 4 while live position grew to qty 10).
	b.VerifyAlgoOrderDetailsFn = func(ctx context.Context, symbol string, slAlgoID, tpAlgoID int64, clientSLID, clientTPID string) (AlgoOrderVerifyResult, error) {
		return AlgoOrderVerifyResult{
			SLAlive:         true,
			SLQty:           decimal.NewFromFloat(4),
			SLClosePosition: false,
		}, nil
	}

	var mu sync.Mutex
	var events []string
	var newSLQty decimal.Decimal
	b.PlaceAlgoOrderFn = func(ctx context.Context, symbol string, side model.Side, orderType string, qty, triggerPrice decimal.Decimal, clientAlgoID string) (int64, error) {
		mu.Lock()
		events = append(events, fmt.Sprintf("place:%s", qty.String()))
		newSLQty = qty
		mu.Unlock()
		return 7777, nil
	}
	b.CancelAlgoOrderFn = func(ctx context.Context, symbol string, algoID int64) error {
		mu.Lock()
		events = append(events, fmt.Sprintf("cancel:%d", algoID))
		mu.Unlock()
		return nil
	}

	b.RestoreOpenPosition(&LiveOpenPosition{
		Symbol:         "SOLUSDT",
		Side:           model.SideShort,
		Qty:            decimal.NewFromFloat(10),
		InitialQty:     decimal.NewFromFloat(4),
		ProtectedQty:   decimal.NewFromFloat(4),
		EntryPrice:     decimal.NewFromFloat(100),
		SLOrderID:      5555,
		SLClientAlgoID: "ALGO_SL_OLD",
		SLPrice:        decimal.NewFromFloat(105),
		InitialSLPrice: decimal.NewFromFloat(105),
		OpenTime:       now.Add(-2 * time.Minute),
		UpdatedAt:      now,
	})

	b.Mu.Lock()
	prot := b.Protections["SOLUSDT"]
	b.Mu.Unlock()
	if prot == nil || prot.SLStatus != model.ProtectionFailed || prot.SLOrderID != 5555 || !prot.ProtectedQty.Equal(decimal.NewFromFloat(4)) {
		t.Fatalf("expected ProtectionFailed with retained SLOrderID=5555 and ProtectedQty=4, got %+v", prot)
	}

	b.RepairFailedProtections(now)

	mu.Lock()
	gotEvents := append([]string(nil), events...)
	mu.Unlock()
	if len(gotEvents) != 2 || gotEvents[0] != "place:10" || gotEvents[1] != "cancel:5555" {
		t.Fatalf("expected anti-naked order [place:10 cancel:5555], got %v", gotEvents)
	}
	b.Mu.Lock()
	protAfter := b.Protections["SOLUSDT"]
	b.Mu.Unlock()
	if !newSLQty.Equal(decimal.NewFromFloat(10)) || protAfter.SLStatus != model.ProtectionAcked || !protAfter.ProtectedQty.Equal(decimal.NewFromFloat(10)) {
		t.Fatalf("expected upgraded SL ProtectedQty=10 and ProtectionAcked, got %+v", protAfter)
	}
}

func TestLiveBroker_CheckPendingEntryTimeouts_CancelWithMissedPartialFillArmsSL(t *testing.T) {
	now := time.Now().UTC()
	b := NewBinanceLiveBroker(LiveBrokerConfig{
		MaxSlots:          3,
		LimitOrderTimeout: 30 * time.Second,
		PartialTPEnabled:  true,
		TrailingEnabled:   true,
	})
	defer b.Close()

	// Local record still has CumulativeFilledQty == 0 due to WS disconnect,
	// while CancelOrderWithResultFn reveals executedQty == 4.
	b.CancelOrderWithResultFn = func(ctx context.Context, symbol string, exchangeOrderID int64, clientOrderID string) (*model.LiveOrderRecord, error) {
		return &model.LiveOrderRecord{
			ClientOrderID:       clientOrderID,
			ExchangeOrderID:     exchangeOrderID,
			Symbol:              symbol,
			Status:              model.StatusCanceled,
			CumulativeFilledQty: decimal.NewFromFloat(4),
			AvgPrice:            decimal.NewFromFloat(100),
		}, nil
	}

	slPlacedCh := make(chan decimal.Decimal, 1)
	var placedSLPrice decimal.Decimal
	b.PlaceAlgoOrderFn = func(ctx context.Context, symbol string, side model.Side, orderType string, qty, triggerPrice decimal.Decimal, clientAlgoID string) (int64, error) {
		if orderType == "STOP_MARKET" {
			placedSLPrice = triggerPrice
			slPlacedCh <- qty
		}
		return 8888, nil
	}

	b.Mu.Lock()
	b.InitialSLPrices["SOLUSDT"] = decimal.NewFromFloat(95)
	b.OrdersByClient["MISS_PARTIAL"] = &model.LiveOrderRecord{
		ClientOrderID:       "MISS_PARTIAL",
		ExchangeOrderID:     701,
		Symbol:              "SOLUSDT",
		Side:                model.SideLong,
		IsEntry:             true,
		Status:              model.StatusNew,
		TargetQty:           decimal.NewFromFloat(10),
		CumulativeFilledQty: decimal.Zero,
		LimitPrice:          decimal.NewFromFloat(100),
		SLPrice:             decimal.NewFromFloat(95),
		InitialSLPrice:      decimal.NewFromFloat(95),
		CreatedAt:           now.Add(-1 * time.Minute),
	}
	b.OrdersByExchangeID[701] = b.OrdersByClient["MISS_PARTIAL"]
	b.Mu.Unlock()

	b.CheckPendingEntryTimeouts(now)

	select {
	case slQty := <-slPlacedCh:
		if !slQty.Equal(decimal.NewFromFloat(4)) || !placedSLPrice.Equal(decimal.NewFromFloat(95)) {
			t.Fatalf("expected STOP_MARKET SL qty=4 price=95, got qty=%s price=%s", slQty, placedSLPrice)
		}
	case <-time.After(2 * time.Second):
		t.Fatalf("timed out waiting for SL placement on missed partial fill")
	}

	b.Mu.Lock()
	_, orderStillPending := b.OrdersByClient["MISS_PARTIAL"]
	posQty := b.ActivePositions["SOLUSDT"]
	initQty := b.InitialQtys["SOLUSDT"]
	b.Mu.Unlock()
	if orderStillPending || !posQty.Equal(decimal.NewFromFloat(4)) || !initQty.Equal(decimal.NewFromFloat(4)) {
		t.Fatalf("expected order cleared and position qty=4 preserved, pending=%v pos=%s init=%s", orderStillPending, posQty, initQty)
	}
}

func TestLiveBroker_CheckPendingEntryTimeouts_2011RefreshFailureRetainsOrderForRetry(t *testing.T) {
	now := time.Now().UTC()
	b := NewBinanceLiveBroker(LiveBrokerConfig{
		MaxSlots:          3,
		LimitOrderTimeout: 30 * time.Second,
		PartialTPEnabled:  true,
		TrailingEnabled:   true,
	})
	defer b.Close()

	b.CancelOrderFn = func(ctx context.Context, symbol string, exchangeOrderID int64, clientOrderID string) error {
		return fmt.Errorf("binance error code=-2011 Unknown order sent")
	}
	b.QueryOrderFn = func(ctx context.Context, symbol, clientOrderID string) (*model.LiveOrderRecord, error) {
		return &model.LiveOrderRecord{
			ClientOrderID:       clientOrderID,
			ExchangeOrderID:     802,
			Symbol:              symbol,
			Side:                model.SideLong,
			IsEntry:             true,
			Status:              model.StatusFilled,
			TargetQty:           decimal.NewFromFloat(5),
			CumulativeFilledQty: decimal.NewFromFloat(5),
			AvgPrice:            decimal.NewFromFloat(100),
		}, nil
	}

	var failRefresh atomic.Bool
	failRefresh.Store(true)
	b.FetchAccountFn = func(ctx context.Context) (decimal.Decimal, decimal.Decimal, decimal.Decimal, map[string]model.LivePosition, error) {
		if failRefresh.Load() {
			return decimal.Zero, decimal.Zero, decimal.Zero, nil, fmt.Errorf("temporary network error")
		}
		return decimal.NewFromFloat(1000), decimal.Zero, decimal.NewFromFloat(900), map[string]model.LivePosition{
			"SOLUSDT": {Symbol: "SOLUSDT", Side: model.SideLong, Qty: decimal.NewFromFloat(5), EntryPrice: decimal.NewFromFloat(100)},
		}, nil
	}
	slPlacedCh := make(chan decimal.Decimal, 1)
	b.PlaceAlgoOrderFn = func(ctx context.Context, symbol string, side model.Side, orderType string, qty, triggerPrice decimal.Decimal, clientAlgoID string) (int64, error) {
		if orderType == "STOP_MARKET" {
			slPlacedCh <- qty
		}
		return 9090, nil
	}

	b.Mu.Lock()
	b.OrdersByClient["RETRY_2011"] = &model.LiveOrderRecord{
		ClientOrderID:   "RETRY_2011",
		ExchangeOrderID: 802,
		Symbol:          "SOLUSDT",
		Side:            model.SideLong,
		IsEntry:         true,
		Status:          model.StatusNew,
		TargetQty:       decimal.NewFromFloat(5),
		LimitPrice:      decimal.NewFromFloat(100),
		SLPrice:         decimal.NewFromFloat(95),
		InitialSLPrice:  decimal.NewFromFloat(95),
		CreatedAt:       now.Add(-1 * time.Minute),
	}
	b.OrdersByExchangeID[802] = b.OrdersByClient["RETRY_2011"]
	b.Mu.Unlock()

	// 1. RefreshAccount fails -> order record MUST be retained for retry!
	b.CheckPendingEntryTimeouts(now)
	b.Mu.Lock()
	_, retained := b.OrdersByClient["RETRY_2011"]
	b.Mu.Unlock()
	if !retained {
		t.Fatalf("expected RETRY_2011 retained in OrdersByClient when RefreshAccount fails")
	}

	// 2. RefreshAccount recovers on next tick -> position & SL armed with qty=5!
	failRefresh.Store(false)
	b.CheckPendingEntryTimeouts(now.Add(2 * time.Second))
	select {
	case slQty := <-slPlacedCh:
		if !slQty.Equal(decimal.NewFromFloat(5)) {
			t.Fatalf("expected SL qty=5 after RefreshAccount recovery, got %s", slQty)
		}
	case <-time.After(2 * time.Second):
		t.Fatalf("timed out waiting for SL placement after RefreshAccount recovery")
	}
}

func TestLiveBroker_ManualPartialCloseOver50PctAccountUpdateFirstPreservesSL(t *testing.T) {
	now := time.Now().UTC()

	// Case 1: Manual partial close >50% (close 6 of 10), ACCOUNT_UPDATE arrives BEFORE ORDER_TRADE_UPDATE.
	b := NewBinanceLiveBroker(LiveBrokerConfig{
		MaxSlots:         3,
		PartialTPEnabled: true,
		TrailingEnabled:  true,
	})
	var slCanceled atomic.Int32
	b.CancelAlgoOrderFn = func(ctx context.Context, symbol string, algoID int64) error {
		slCanceled.Add(1)
		return nil
	}
	b.Mu.Lock()
	b.ActivePositions["SOLUSDT"] = decimal.NewFromFloat(10)
	b.PositionSides["SOLUSDT"] = model.SideLong
	b.PositionEntryPrices["SOLUSDT"] = decimal.NewFromFloat(100)
	b.PositionOpenTimes["SOLUSDT"] = now.Add(-1 * time.Minute)
	b.Protections["SOLUSDT"] = &model.LivePositionProtection{
		Symbol: "SOLUSDT", Side: model.SideLong,
		SLOrderID: 1111, SLClientAlgoID: "ALGO_SL_SOL", SLStatus: model.ProtectionAcked,
		ProtectedQty: decimal.NewFromFloat(10),
	}
	b.Mu.Unlock()

	b.HandleAccountUpdateEvent(model.AccountUpdateEvent{
		WalletBalance: decimal.NewFromFloat(1000),
		Positions: map[string]model.LivePosition{
			"SOLUSDT": {Symbol: "SOLUSDT", Side: model.SideLong, Qty: decimal.NewFromFloat(4), EntryPrice: decimal.NewFromFloat(100)},
		},
		EventTime: now, IsFullSnapshot: false,
	})
	b.HandleUserDataOrderUpdateDetailed(model.OrderTradeUpdateEvent{
		ClientOrderID: "web_manual_6", ExchangeOrderID: 9901, Symbol: "SOLUSDT",
		Status: model.StatusFilled, CumFilledQty: decimal.NewFromFloat(6), AvgPrice: decimal.NewFromFloat(102),
	})
	b.Close()

	b.Mu.Lock()
	remQty := b.ActivePositions["SOLUSDT"]
	prot1 := b.Protections["SOLUSDT"]
	b.Mu.Unlock()
	if slCanceled.Load() != 0 || prot1 == nil || !remQty.Equal(decimal.NewFromFloat(4)) {
		t.Fatalf("expected remaining qty=4 and SL preserved (canceled=%d prot=%+v qty=%s)", slCanceled.Load(), prot1, remQty)
	}

	// Case 2: Manual partial close <=50% (close 4 of 10), ACCOUNT_UPDATE(6) arrives BEFORE ORDER_TRADE_UPDATE(4) -> NO double deduction!
	b2 := NewBinanceLiveBroker(LiveBrokerConfig{MaxSlots: 3, PartialTPEnabled: true, TrailingEnabled: true})
	var slCanceled2 atomic.Int32
	b2.CancelAlgoOrderFn = func(ctx context.Context, symbol string, algoID int64) error {
		slCanceled2.Add(1)
		return nil
	}
	b2.Mu.Lock()
	b2.ActivePositions["ETHUSDT"] = decimal.NewFromFloat(10)
	b2.PositionSides["ETHUSDT"] = model.SideLong
	b2.PositionEntryPrices["ETHUSDT"] = decimal.NewFromFloat(2000)
	b2.PositionOpenTimes["ETHUSDT"] = now.Add(-1 * time.Minute)
	b2.Protections["ETHUSDT"] = &model.LivePositionProtection{
		Symbol: "ETHUSDT", Side: model.SideLong,
		SLOrderID: 2222, SLClientAlgoID: "ALGO_SL_ETH", SLStatus: model.ProtectionAcked,
		ProtectedQty: decimal.NewFromFloat(10),
	}
	b2.Mu.Unlock()

	b2.HandleAccountUpdateEvent(model.AccountUpdateEvent{
		WalletBalance: decimal.NewFromFloat(1000),
		Positions: map[string]model.LivePosition{
			"ETHUSDT": {Symbol: "ETHUSDT", Side: model.SideLong, Qty: decimal.NewFromFloat(6), EntryPrice: decimal.NewFromFloat(2000)},
		},
		EventTime: now, IsFullSnapshot: false,
	})
	b2.HandleUserDataOrderUpdateDetailed(model.OrderTradeUpdateEvent{
		ClientOrderID: "web_manual_4", ExchangeOrderID: 9902, Symbol: "ETHUSDT",
		Status: model.StatusFilled, CumFilledQty: decimal.NewFromFloat(4), AvgPrice: decimal.NewFromFloat(2010),
	})
	b2.Close()

	b2.Mu.Lock()
	remQty2 := b2.ActivePositions["ETHUSDT"]
	b2.Mu.Unlock()
	if slCanceled2.Load() != 0 || !remQty2.Equal(decimal.NewFromFloat(6)) {
		t.Fatalf("expected no double-deduction (qty=6) and SL preserved, got qty=%s canceled=%d", remQty2, slCanceled2.Load())
	}

	// Case 3: Full manual close (ACCOUNT_UPDATE(0) arrives BEFORE ORDER_TRADE_UPDATE(10)) still cancels SL cleanly!
	b3 := NewBinanceLiveBroker(LiveBrokerConfig{MaxSlots: 3, PartialTPEnabled: true, TrailingEnabled: true})
	var slCanceled3 atomic.Int32
	b3.CancelAlgoOrderFn = func(ctx context.Context, symbol string, algoID int64) error {
		slCanceled3.Add(1)
		return nil
	}
	b3.Mu.Lock()
	b3.ActivePositions["BTCUSDT"] = decimal.NewFromFloat(10)
	b3.PositionSides["BTCUSDT"] = model.SideLong
	b3.PositionEntryPrices["BTCUSDT"] = decimal.NewFromFloat(50000)
	b3.PositionOpenTimes["BTCUSDT"] = now.Add(-1 * time.Minute)
	b3.Protections["BTCUSDT"] = &model.LivePositionProtection{
		Symbol: "BTCUSDT", Side: model.SideLong,
		SLOrderID: 3333, SLClientAlgoID: "ALGO_SL_BTC", SLStatus: model.ProtectionAcked,
		ProtectedQty: decimal.NewFromFloat(10),
	}
	b3.Mu.Unlock()

	b3.HandleAccountUpdateEvent(model.AccountUpdateEvent{
		WalletBalance: decimal.NewFromFloat(1000),
		Positions: map[string]model.LivePosition{
			"BTCUSDT": {Symbol: "BTCUSDT", Side: model.SideLong, Qty: decimal.Zero},
		},
		EventTime: now, IsFullSnapshot: false,
	})
	b3.HandleUserDataOrderUpdateDetailed(model.OrderTradeUpdateEvent{
		ClientOrderID: "web_manual_full", ExchangeOrderID: 9903, Symbol: "BTCUSDT",
		Status: model.StatusFilled, CumFilledQty: decimal.NewFromFloat(10), AvgPrice: decimal.NewFromFloat(51000),
	})
	b3.Close()

	if slCanceled3.Load() != 1 || b3.HasActiveOrderOrPosition("BTCUSDT") {
		t.Fatalf("expected full manual close to cancel SL (1) and clear BTCUSDT state, got canceled=%d active=%v", slCanceled3.Load(), b3.HasActiveOrderOrPosition("BTCUSDT"))
	}
}

func TestDryRunBroker_StrategyExitProfilesAndFilteredSlots(t *testing.T) {
	t0 := time.Date(2026, 10, 1, 0, 0, 0, 0, time.UTC)
	d := NewDryRunBroker(decimal.NewFromFloat(1000.0), DryRunConfig{
		MaxSlots:              9,
		AccountLeverage:       10.0,
		EntryOrderType:        "MARKET",
		StaleLossExitDuration: 6 * time.Hour,
		MaxHoldingDuration:    18 * time.Hour,
		MaxMarkStaleness:      15 * time.Second,
		StrategyExitProfiles: map[string]protection.StrategyExitProfile{
			"SLV2_CTA4H_L_100M": {
				HasOverride:           true,
				TrailingEnabled:       true,
				TrailingActivateATR:   2.5,
				TrailingDistanceATR:   1.2,
				StaleLossExitDuration: 0,
				MaxHoldingDuration:    48 * time.Hour,
			},
		},
	})
	defer d.Close()

	_, err := d.SubmitLimitEntry(model.OrderIntent{
		ClientOrderID: "ALT_VWAP_1", Symbol: "ALTUSDT", Side: model.SideShort, StrategyID: "DEFAULT_BASE",
		Qty: decimal.NewFromFloat(1), LimitPrice: decimal.NewFromFloat(100), SLPrice: decimal.NewFromFloat(110),
		TPPrice: decimal.NewFromFloat(80), ATRAtEntry: decimal.NewFromFloat(2), CreatedAt: t0,
	})
	if err != nil {
		t.Fatalf("ALT submit err: %v", err)
	}
	_, err = d.SubmitLimitEntry(model.OrderIntent{
		ClientOrderID: "SOL_MAJ_1", Symbol: "SOLUSDT", Side: model.SideLong, StrategyID: "SLV2_CTA4H_L_100M",
		Qty: decimal.NewFromFloat(1), LimitPrice: decimal.NewFromFloat(100), SLPrice: decimal.NewFromFloat(90),
		TPPrice: decimal.NewFromFloat(120), ATRAtEntry: decimal.NewFromFloat(2), CreatedAt: t0,
	})
	if err != nil {
		t.Fatalf("SOL submit err: %v", err)
	}

	if majSlots := d.GetActiveSlotCountByFilter(func(s string) bool { return s == "SLV2_CTA4H_L_100M" }); majSlots != 1 {
		t.Fatalf("expected 1 SLV2_CTA4H_L_100M slot, got %d", majSlots)
	}
	if nonMaj := d.GetActiveSlotCountByFilter(func(s string) bool { return s != "SLV2_CTA4H_L_100M" }); nonMaj != 1 {
		t.Fatalf("expected 1 non-major slot, got %d", nonMaj)
	}

	// At t0+7h underwater: ALTUSDT closes on 6h stale-loss, SOLUSDT ignores 6h stale-loss
	t7 := t0.Add(7 * time.Hour)
	d.OnRealtimeTick("ALTUSDT", 100.9, 101.1, 101.0, 101.0, 1, false, t7)
	d.OnRealtimeTick("SOLUSDT", 98.9, 99.1, 99.0, 99.0, 1, false, t7)
	if d.HasActiveOrderOrPosition("ALTUSDT") {
		t.Fatalf("expected ALTUSDT closed after 6h stale-loss")
	}
	if !d.HasActiveOrderOrPosition("SOLUSDT") {
		t.Fatalf("expected SOLUSDT to remain open past 6h stale-loss")
	}

	// At t0+20h profitable (past 18h QMAX max hold): SOLUSDT STILL remains open (< 48h)
	t20 := t0.Add(20 * time.Hour)
	d.OnRealtimeTick("SOLUSDT", 101.9, 102.1, 102.0, 102.0, 1, false, t20)
	if !d.HasActiveOrderOrPosition("SOLUSDT") {
		t.Fatalf("expected SOLUSDT to remain open at 20h (< 48h)")
	}

	// At t0+49h: SOLUSDT closes on 48h max holding
	t49 := t0.Add(49 * time.Hour)
	d.OnRealtimeTick("SOLUSDT", 101.9, 102.1, 102.0, 102.0, 1, false, t49)
	if d.HasActiveOrderOrPosition("SOLUSDT") {
		t.Fatalf("expected SOLUSDT closed at 49h (> 48h)")
	}
}

func TestBinanceLiveBroker_MarketEntryWithResultArmsProtectionSynchronously(t *testing.T) {
	now := time.Now().UTC()
	b := NewBinanceLiveBroker(LiveBrokerConfig{
		MaxSlots:        9,
		AccountLeverage: 10.0,
		EntryOrderType:  "LIMIT", // QMAX default LIMIT, MajorPod overrides per-intent to MARKET
		SlippageRate:    0.0002,
		TakerFeeRate:    0.0005,
		MakerFeeRate:    0.0002,
		StrategyExitProfiles: map[string]protection.StrategyExitProfile{
			"SLV2_CTA4H_L_100M": {
				HasOverride:           true,
				TrailingEnabled:       true,
				TrailingActivateATR:   2.5,
				TrailingDistanceATR:   1.2,
				StaleLossExitDuration: 0,
				MaxHoldingDuration:    48 * time.Hour,
			},
		},
	})
	b.AvailableBalanceUSDT = decimal.NewFromFloat(500)
	b.WalletBalanceUSDT = decimal.NewFromFloat(500)
	b.LastAccountUpdateTime = now
	b.GetExchangeFilterFn = func(sym string) (model.ExchangeFilter, bool) {
		return model.ExchangeFilter{
			TickSize:    decimal.NewFromFloat(0.01),
			StepSize:    decimal.NewFromFloat(0.1),
			MinQty:      decimal.NewFromFloat(0.1),
			MinNotional: decimal.NewFromFloat(5.0),
		}, true
	}

	// Verify fail-closed if MARKET intent submitted without MARKET adapters on LIMIT-default broker
	if okFail, failErr := b.SubmitLimitEntry(model.OrderIntent{
		ClientOrderID:  "SOL_MKT_FAIL",
		Symbol:         "SOLUSDT",
		Side:           model.SideLong,
		StrategyID:     "SLV2_CTA4H_L_100M",
		EntryOrderType: "MARKET",
		Qty:            decimal.NewFromFloat(1.0),
		LimitPrice:     decimal.NewFromFloat(100.0),
		SLPrice:        decimal.NewFromFloat(96.0),
		TPPrice:        decimal.NewFromFloat(112.0),
		ATRAtEntry:     decimal.NewFromFloat(2.0),
		CreatedAt:      now,
	}); okFail || failErr == nil {
		b.Close()
		t.Fatalf("expected fail-closed error when MARKET adapters missing, got ok=%v err=%v", okFail, failErr)
	}

	var algoMu sync.Mutex
	var algoTypes []string
	var algoSides []model.Side
	var algoIDSeq atomic.Int64
	algoIDSeq.Store(5000)

	var savedPosMu sync.Mutex
	var savedPositions []LiveOpenPosition

	b.PlaceEntryFn = func(ctx context.Context, intent model.OrderIntent) (int64, error) {
		t.Fatalf("LIMIT PlaceEntryFn must not be called for MARKET MajorPod intent")
		return 0, nil
	}
	b.PlaceMarketEntryWithResultFn = func(ctx context.Context, intent model.OrderIntent) (int64, decimal.Decimal, decimal.Decimal, model.OrderLifecycleStatus, error) {
		return 88001, decimal.NewFromFloat(100.20), intent.Qty, model.StatusFilled, nil
	}
	b.PlaceAlgoOrderFn = func(ctx context.Context, symbol string, side model.Side, orderType string, qty, triggerPrice decimal.Decimal, clientAlgoID string) (int64, error) {
		algoMu.Lock()
		algoTypes = append(algoTypes, orderType)
		algoSides = append(algoSides, side)
		algoMu.Unlock()
		return algoIDSeq.Add(1), nil
	}
	b.OnPositionSavedFn = func(pos LiveOpenPosition) {
		savedPosMu.Lock()
		savedPositions = append(savedPositions, pos)
		savedPosMu.Unlock()
	}

	okSub, err := b.SubmitLimitEntry(model.OrderIntent{
		ClientOrderID:  "SOL_MKT_SYNC",
		Symbol:         "SOLUSDT",
		Side:           model.SideLong,
		StrategyID:     "SLV2_CTA4H_L_100M",
		EntryOrderType: "MARKET",
		Qty:            decimal.NewFromFloat(1.5),
		LimitPrice:     decimal.NewFromFloat(100.10),
		SLPrice:        decimal.NewFromFloat(96.00),
		TPPrice:        decimal.NewFromFloat(112.00),
		ATRAtEntry:     decimal.NewFromFloat(2.00),
		CreatedAt:      now,
	})
	if err != nil || !okSub {
		b.Close()
		t.Fatalf("SubmitLimitEntry MARKET failed: ok=%v err=%v", okSub, err)
	}

	// Duplicate User Data WS ORDER_TRADE_UPDATE must stay idempotent (no duplicate SL/TP algo orders)
	b.HandleUserDataOrderUpdate("SOL_MKT_SYNC", 88001, "SOLUSDT", model.StatusFilled, decimal.NewFromFloat(1.5), decimal.NewFromFloat(100.20), decimal.Zero)
	b.Close()

	algoMu.Lock()
	defer algoMu.Unlock()
	if len(algoTypes) != 2 {
		t.Fatalf("expected exactly 2 synchronous algo orders (STOP_MARKET + TAKE_PROFIT_MARKET), got %d: %v", len(algoTypes), algoTypes)
	}
	if algoSides[0] != model.SideShort || algoSides[1] != model.SideShort {
		t.Fatalf("expected SELL/SHORT exit algo sides for LONG entry, got %v", algoSides)
	}

	savedPosMu.Lock()
	defer savedPosMu.Unlock()
	if len(savedPositions) == 0 {
		t.Fatalf("expected OnPositionSavedFn invoked synchronously after MARKET fill")
	}
	lastSaved := savedPositions[len(savedPositions)-1]
	if lastSaved.StrategyID != "SLV2_CTA4H_L_100M" || !lastSaved.ATRAtEntry.Equal(decimal.NewFromFloat(2.00)) {
		t.Fatalf("expected persisted StrategyID=SLV2_CTA4H_L_100M and ATRAtEntry=2.00, got %+v", lastSaved)
	}
}

func TestLiveBroker_ChandelierNoTP_SkipsTPAlgoAndRestoresCleanly(t *testing.T) {
	cfg := LiveBrokerConfig{
		MaxSlots:            3,
		MaxDailyDrawdownPct: -0.03,
		MaxAccountStaleness: 60 * time.Second,
		LimitOrderTimeout:   45 * time.Second,
		StrategyExitProfiles: map[string]protection.StrategyExitProfile{
			"SLV3_TREND2H_S": {
				HasOverride:         true,
				TrailingEnabled:     true,
				ChandelierTrailing:  true,
				TrailingActivateATR: 0.0,
				TrailingDistanceATR: 3.0,
				MaxHoldingDuration:  240 * time.Hour,
			},
		},
	}
	b := NewBinanceLiveBroker(cfg)
	now := time.Now().UTC()
	b.HandleAccountUpdate(decimal.NewFromFloat(10000), decimal.Zero, decimal.NewFromFloat(10000), nil, now)
	b.GetExchangeFilterFn = func(symbol string) (model.ExchangeFilter, bool) {
		return model.ExchangeFilter{
			TickSize:    decimal.NewFromFloat(0.01),
			StepSize:    decimal.NewFromFloat(0.1),
			MinQty:      decimal.NewFromFloat(0.1),
			MinNotional: decimal.NewFromFloat(5.0),
		}, true
	}

	var algoMu sync.Mutex
	var algoTypes []string
	var algoIDSeq atomic.Int64
	algoIDSeq.Store(7000)

	b.PlaceMarketEntryWithResultFn = func(ctx context.Context, intent model.OrderIntent) (int64, decimal.Decimal, decimal.Decimal, model.OrderLifecycleStatus, error) {
		return 99001, decimal.NewFromFloat(100.00), intent.Qty, model.StatusFilled, nil
	}
	b.PlaceAlgoOrderFn = func(ctx context.Context, symbol string, side model.Side, orderType string, qty, triggerPrice decimal.Decimal, clientAlgoID string) (int64, error) {
		algoMu.Lock()
		algoTypes = append(algoTypes, orderType)
		algoMu.Unlock()
		return algoIDSeq.Add(1), nil
	}

	okSub, err := b.SubmitLimitEntry(model.OrderIntent{
		ClientOrderID:  "CTA_SHORT_NOTP",
		Symbol:         "LINKUSDT",
		Side:           model.SideShort,
		StrategyID:     "SLV3_TREND2H_S",
		EntryOrderType: "MARKET",
		Qty:            decimal.NewFromFloat(2.0),
		LimitPrice:     decimal.NewFromFloat(100.00),
		SLPrice:        decimal.NewFromFloat(106.00),
		TPPrice:        decimal.Zero,
		ATRAtEntry:     decimal.NewFromFloat(2.00),
		CreatedAt:      now,
	})
	if err != nil || !okSub {
		b.Close()
		t.Fatalf("SubmitLimitEntry CTA MARKET failed: ok=%v err=%v", okSub, err)
	}
	b.Close()

	algoMu.Lock()
	if len(algoTypes) != 1 || algoTypes[0] != "STOP_MARKET" {
		algoMu.Unlock()
		t.Fatalf("expected only STOP_MARKET algo order when Chandelier TPPrice=0, got %v", algoTypes)
	}
	algoMu.Unlock()

	// Verify RestoreOpenPosition marks TPStatus Acked (not Failed) when Chandelier TPPrice=0
	b2 := NewBinanceLiveBroker(cfg)
	defer b2.Close()
	b2.RestoreOpenPosition(&LiveOpenPosition{
		Symbol:         "LINKUSDT",
		Side:           model.SideShort,
		StrategyID:     "SLV3_TREND2H_S",
		Qty:            decimal.NewFromFloat(2.0),
		ProtectedQty:   decimal.NewFromFloat(2.0),
		EntryPrice:     decimal.NewFromFloat(100.00),
		SLOrderID:      7001,
		SLClientAlgoID: "ALGO_SL_TEST",
		SLPrice:        decimal.NewFromFloat(106.00),
		InitialSLPrice: decimal.NewFromFloat(106.00),
		TPOrderID:      0,
		TPPrice:        decimal.Zero,
		ATRAtEntry:     decimal.NewFromFloat(2.00),
	})
	b2.Mu.Lock()
	prot := b2.Protections["LINKUSDT"]
	b2.Mu.Unlock()
	if prot == nil || prot.SLStatus != model.ProtectionAcked || prot.TPStatus != model.ProtectionAcked {
		t.Fatalf("expected SLStatus=Acked and TPStatus=Acked after restore of Chandelier no-TP position, got %+v", prot)
	}
}

func TestBrokers_LimitTTLAndZeroTPAndChandelierWiring(t *testing.T) {
	// 1. DryRunBroker honors intent.LimitTTL over LimitOrderTimeout and wires ChandelierTrailing
	now := time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC)
	dry := NewDryRunBroker(decimal.NewFromFloat(1000.0), DryRunConfig{
		MaxSlots:            2,
		MaxDailyDrawdownPct: -0.25,
		AccountLeverage:     5.0,
		EntryOrderType:      "LIMIT",
		LimitOrderTimeout:   45 * time.Second,
		TrailingEnabled:     true,
		ChandelierTrailing:  true,
		TrailingActivateATR: 0.0,
		TrailingDistanceATR: 3.0,
	})
	defer dry.Close()
	if !dry.toProtectionConfig().ChandelierTrailing {
		t.Fatalf("expected DryRunBroker toProtectionConfig().ChandelierTrailing == true")
	}
	ok, err := dry.SubmitLimitEntry(model.OrderIntent{
		ClientOrderID: "DRY_TTL_TEST",
		Symbol:        "SOLUSDT", Side: model.SideShort, StrategyID: "SLV3_TREND2H_S",
		Qty: decimal.NewFromFloat(1.0), LimitPrice: decimal.NewFromFloat(100.0),
		LimitTTL: 2 * time.Hour,
		SLPrice:  decimal.NewFromFloat(106.0), TPPrice: decimal.Zero,
		ATRAtEntry: decimal.NewFromFloat(2.0), CreatedAt: now,
	})
	if !ok || err != nil {
		t.Fatalf("dry SubmitLimitEntry failed: ok=%v err=%v", ok, err)
	}
	// At +5m (> 45s default, < 2h LimitTTL), pending order MUST remain alive
	dry.CheckTimeouts(now.Add(5 * time.Minute))
	dry.Mu.Lock()
	_, stillPending := dry.PendingOrders["SOLUSDT"]
	dry.Mu.Unlock()
	if !stillPending {
		t.Fatalf("expected pending order with LimitTTL=2h to survive past 45s LimitOrderTimeout")
	}
	// At +2h1s (> 2h LimitTTL), pending order MUST time out
	dry.CheckTimeouts(now.Add(2*time.Hour + time.Second))
	dry.Mu.Lock()
	_, afterTTL := dry.PendingOrders["SOLUSDT"]
	dry.Mu.Unlock()
	if afterTTL {
		t.Fatalf("expected pending order with LimitTTL=2h to expire after 2h1s")
	}

	// 2. LiveBroker propagates intent.LimitTTL in ReserveEntryIntent, wires ChandelierTrailing,
	// and never fails/places TP on SubmitLimitEntry/RestoreOpenPosition when TPPrice <= 0.
	live := NewBinanceLiveBroker(LiveBrokerConfig{
		MaxSlots:            2,
		MaxDailyDrawdownPct: -0.25,
		AccountLeverage:     5.0,
		MaxAccountStaleness: 60 * time.Second,
		LimitOrderTimeout:   45 * time.Second,
		TrailingEnabled:     false,
		ChandelierTrailing:  false,
	})
	defer live.Close()
	if live.toProtectionConfig().ChandelierTrailing {
		t.Fatalf("expected ChandelierTrailing=false when configured false")
	}
	liveNow := time.Now().UTC()
	live.HandleAccountUpdate(decimal.NewFromFloat(10000), decimal.Zero, decimal.NewFromFloat(10000), nil, liveNow)
	live.GetExchangeFilterFn = func(symbol string) (model.ExchangeFilter, bool) {
		return model.ExchangeFilter{
			TickSize:    decimal.NewFromFloat(0.01),
			StepSize:    decimal.NewFromFloat(0.1),
			MinQty:      decimal.NewFromFloat(0.1),
			MinNotional: decimal.NewFromFloat(5.0),
		}, true
	}
	reserved, err := live.ReserveEntryIntent(model.OrderIntent{
		ClientOrderID: "ENTRY_TTL_TEST",
		Symbol:        "ETHUSDT",
		Side:          model.SideLong,
		StrategyID:    "SLV2_CTA4H_L_100M",
		Qty:           decimal.NewFromFloat(0.1),
		LimitPrice:    decimal.NewFromFloat(2000.0),
		LimitTTL:      4 * time.Hour,
		SLPrice:       decimal.NewFromFloat(1800.0),
		TPPrice:       decimal.Zero,
	})
	if !reserved || err != nil {
		t.Fatalf("ReserveEntryIntent failed: reserved=%v err=%v", reserved, err)
	}
	live.Mu.Lock()
	rec := live.OrdersByClient["ENTRY_TTL_TEST"]
	rec.Status = model.StatusNew
	rec.CreatedAt = liveNow
	limitTTL := rec.LimitTTL
	live.Mu.Unlock()
	if limitTTL != 4*time.Hour {
		t.Fatalf("expected reserved LiveOrderRecord.LimitTTL=4h, got %s", limitTTL)
	}

	// CheckPendingEntryTimeouts with liveNow+5m must NOT expire 4h LimitTTL entry (no REST client cancel attempted)
	live.CheckPendingEntryTimeouts(liveNow.Add(5 * time.Minute))
	live.Mu.Lock()
	stillPresent := live.OrdersByClient["ENTRY_TTL_TEST"] != nil
	live.Mu.Unlock()
	if !stillPresent {
		t.Fatalf("expected 4h LimitTTL entry to remain tracked at +5m")
	}

	// Filled MARKET entry with TPPrice=0 even with ChandelierTrailing=false must place ONLY STOP_MARKET algo order
	var algoMu sync.Mutex
	var algoTypes []string
	var algoSeq atomic.Int64
	algoSeq.Store(8000)
	live.PlaceMarketEntryWithResultFn = func(ctx context.Context, intent model.OrderIntent) (int64, decimal.Decimal, decimal.Decimal, model.OrderLifecycleStatus, error) {
		return 99100, decimal.NewFromFloat(150.0), intent.Qty, model.StatusFilled, nil
	}
	live.PlaceAlgoOrderFn = func(ctx context.Context, symbol string, side model.Side, orderType string, qty, triggerPrice decimal.Decimal, clientAlgoID string) (int64, error) {
		algoMu.Lock()
		algoTypes = append(algoTypes, orderType)
		algoMu.Unlock()
		return algoSeq.Add(1), nil
	}
	okMkt, errMkt := live.SubmitLimitEntry(model.OrderIntent{
		ClientOrderID:  "MKT_ZERO_TP",
		Symbol:         "SOLUSDT",
		Side:           model.SideShort,
		StrategyID:     "SLV3_TREND2H_S",
		EntryOrderType: "MARKET",
		Qty:            decimal.NewFromFloat(1.0),
		LimitPrice:     decimal.NewFromFloat(150.0),
		SLPrice:        decimal.NewFromFloat(160.0),
		TPPrice:        decimal.Zero,
		ATRAtEntry:     decimal.NewFromFloat(3.0),
		CreatedAt:      liveNow,
	})
	if !okMkt || errMkt != nil {
		t.Fatalf("SubmitLimitEntry MARKET zero-TP failed: ok=%v err=%v", okMkt, errMkt)
	}
	live.Close()
	algoMu.Lock()
	if len(algoTypes) != 1 || algoTypes[0] != "STOP_MARKET" {
		algoMu.Unlock()
		t.Fatalf("expected only STOP_MARKET when TPPrice=0, got %v", algoTypes)
	}
	algoMu.Unlock()

	live2 := NewBinanceLiveBroker(LiveBrokerConfig{
		MaxSlots:            2,
		MaxDailyDrawdownPct: -0.25,
		AccountLeverage:     5.0,
		MaxAccountStaleness: 60 * time.Second,
		LimitOrderTimeout:   45 * time.Second,
		TrailingEnabled:     false,
		ChandelierTrailing:  false,
	})
	defer live2.Close()
	live2.RestoreOpenPosition(&LiveOpenPosition{
		Symbol: "ETHUSDT", Side: model.SideLong, StrategyID: "SLV2_CTA4H_L_100M",
		Qty: decimal.NewFromFloat(0.1), ProtectedQty: decimal.NewFromFloat(0.1),
		EntryPrice: decimal.NewFromFloat(2000.0), SLOrderID: 1234, SLClientAlgoID: "ALGO_SL_ETH",
		SLPrice: decimal.NewFromFloat(1800.0), InitialSLPrice: decimal.NewFromFloat(1800.0),
		TPOrderID: 0, TPPrice: decimal.Zero, ATRAtEntry: decimal.NewFromFloat(50.0),
	})
	live2.Mu.Lock()
	restoredProt := live2.Protections["ETHUSDT"]
	live2.Mu.Unlock()
	if restoredProt == nil || restoredProt.TPStatus != model.ProtectionAcked {
		t.Fatalf("expected TPStatus=Acked when restoring TPPrice=0 position, got %+v", restoredProt)
	}
}

func TestDryRunAndLiveWeeklyBreakerAndSideSlotCounts(t *testing.T) {
	dry := NewDryRunBroker(decimal.NewFromFloat(200.0), DryRunConfig{
		MaxSlots:             6,
		MaxDailyDrawdownPct:  -0.25,
		MaxWeeklyDrawdownPct: -0.06,
		AccountLeverage:      8.0,
		LimitOrderTimeout:    4 * time.Hour,
		MaxHoldingDuration:   96 * time.Hour,
		MaxMarkStaleness:     15 * time.Second,
		EntryOrderType:       "MARKET",
	})
	defer dry.Close()

	mon := time.Date(2026, 11, 2, 12, 0, 0, 0, time.UTC)
	ok, err := dry.SubmitLimitEntry(model.OrderIntent{
		Symbol: "ENAUSDT", Side: model.SideLong, StrategyID: "SLV4_CARRY4H_L",
		Qty: decimal.NewFromFloat(10), LimitPrice: decimal.NewFromFloat(1.0),
		SLPrice: decimal.NewFromFloat(0.9), CreatedAt: mon, EntryOrderType: "LIMIT",
	})
	if err != nil || !ok {
		t.Fatalf("dry SubmitLimitEntry failed: ok=%v err=%v", ok, err)
	}
	if dry.GetActiveSideSlotCount(model.SideLong) != 1 || dry.GetActiveSideSlotCount(model.SideShort) != 0 {
		t.Fatalf("expected dry 1 LONG / 0 SHORT slot, got L=%d S=%d", dry.GetActiveSideSlotCount(model.SideLong), dry.GetActiveSideSlotCount(model.SideShort))
	}

	dry.Mu.Lock()
	dry.WeekStartEpochDayUTC = protection.UTCWeekStartEpochDay(mon)
	dry.WeekStartEquityUSDT = decimal.NewFromFloat(200.0)
	dry.RealizedEquityUSDT = decimal.NewFromFloat(185.0) // -7.5% <= -6%
	dry.Mu.Unlock()
	if !dry.IsCircuitBreakerTripped() {
		t.Fatalf("expected dryrun weekly loss guard tripped at -7.5%%")
	}

	// Verify live broker weekly breaker + side slot count
	live := NewBinanceLiveBroker(LiveBrokerConfig{
		MaxSlots:             6,
		MaxDailyDrawdownPct:  -0.25,
		MaxWeeklyDrawdownPct: -0.06,
		AccountLeverage:      8.0,
		MaxAccountStaleness:  time.Minute,
	})
	defer live.Close()
	live.HandleAccountUpdate(decimal.NewFromFloat(200.0), decimal.Zero, decimal.NewFromFloat(200.0), nil, mon)
	if live.IsCircuitBreakerTripped() {
		t.Fatalf("unexpected weekly breaker trip at start equity")
	}
	live.HandleAccountUpdate(decimal.NewFromFloat(186.0), decimal.Zero, decimal.NewFromFloat(186.0), nil, mon.Add(24*time.Hour))
	if !live.IsCircuitBreakerTripped() {
		t.Fatalf("expected live weekly breaker tripped at -7%%")
	}
	// Next Monday 00:00 UTC resets weekly breaker cleanly
	nextMon := mon.AddDate(0, 0, 7)
	live.HandleAccountUpdate(decimal.NewFromFloat(186.0), decimal.Zero, decimal.NewFromFloat(186.0), nil, nextMon)
	if live.IsCircuitBreakerTripped() {
		t.Fatalf("expected live weekly breaker reset on next Monday UTC")
	}
}

func TestLiveBroker_MarketResultPreservesWSCommission(t *testing.T) {
	b := NewBinanceLiveBroker(LiveBrokerConfig{
		MaxSlots:            3,
		MaxDailyDrawdownPct: -0.05,
		AccountLeverage:     8.0,
		TakerFeeRate:        0.0005,
	})
	defer b.Close()
	b.PlaceMarketEntryWithResultFn = func(ctx context.Context, intent model.OrderIntent) (int64, decimal.Decimal, decimal.Decimal, model.OrderLifecycleStatus, error) {
		return 7001, decimal.NewFromFloat(100.0), decimal.NewFromFloat(10.0), model.StatusFilled, nil
	}
	b.PlaceAlgoOrderFn = func(ctx context.Context, symbol string, side model.Side, orderType string, qty, triggerPrice decimal.Decimal, clientAlgoID string) (int64, error) {
		return 8001, nil
	}
	b.HandleAccountUpdate(decimal.NewFromInt(1000), decimal.Zero, decimal.NewFromInt(1000), nil, time.Now().UTC())

	ok, err := b.SubmitLimitEntry(model.OrderIntent{
		ClientOrderID:  "MKT_COMM_1",
		Symbol:         "SOLUSDT",
		Side:           model.SideLong,
		StrategyID:     "SLV2_CTA4H_L_100M",
		EntryOrderType: "MARKET",
		Qty:            decimal.NewFromFloat(10.0),
		LimitPrice:     decimal.NewFromFloat(100.0),
		SLPrice:        decimal.NewFromFloat(95.0),
	})
	if !ok || err != nil {
		t.Fatalf("SubmitLimitEntry MARKET failed: ok=%v err=%v", ok, err)
	}

	// WS ORDER_TRADE_UPDATE arrives milliseconds later with actual commission (cumFilledQty == marketExecQty)
	b.HandleUserDataOrderUpdateDetailed(model.OrderTradeUpdateEvent{
		ClientOrderID:   "MKT_COMM_1",
		ExchangeOrderID: 7001,
		Symbol:          "SOLUSDT",
		Status:          model.StatusFilled,
		CumFilledQty:    decimal.NewFromFloat(10.0),
		LastFilledQty:   decimal.NewFromFloat(10.0),
		AvgPrice:        decimal.NewFromFloat(100.0),
		Commission:      decimal.NewFromFloat(0.45),
		CommissionAsset: "USDT",
		IsMaker:         false,
		HasFillMeta:     true,
	})

	b.Mu.Lock()
	fee := b.EntryFeesUSDT["SOLUSDT"]
	b.Mu.Unlock()
	if !fee.Equal(decimal.NewFromFloat(0.45)) {
		t.Fatalf("expected WS commission 0.45 preserved after REST RESULT fill, got %s", fee)
	}
}

func TestLiveBroker_PartialFillShrinksReservedMargin(t *testing.T) {
	b := NewBinanceLiveBroker(LiveBrokerConfig{
		MaxSlots:            3,
		MaxDailyDrawdownPct: -0.05,
		AccountLeverage:     10.0,
		EntryOrderType:      "LIMIT",
	})
	defer b.Close()
	b.PlaceEntryFn = func(ctx context.Context, intent model.OrderIntent) (int64, error) {
		return 7101, nil
	}
	b.HandleAccountUpdate(decimal.NewFromInt(1000), decimal.Zero, decimal.NewFromInt(1000), nil, time.Now().UTC())

	ok, err := b.SubmitLimitEntry(model.OrderIntent{
		ClientOrderID:  "PART_MARG_1",
		Symbol:         "ADAUSDT",
		Side:           model.SideShort,
		StrategyID:     "SLV3_TREND2H_S",
		EntryOrderType: "LIMIT",
		Qty:            decimal.NewFromFloat(10.0),
		LimitPrice:     decimal.NewFromFloat(100.0),
		SLPrice:        decimal.NewFromFloat(105.0),
	})
	if !ok || err != nil {
		t.Fatalf("SubmitLimitEntry LIMIT failed: ok=%v err=%v", ok, err)
	}

	b.HandleUserDataOrderUpdate("PART_MARG_1", 7101, "ADAUSDT", model.StatusPartiallyFilled, decimal.NewFromFloat(4.0), decimal.NewFromFloat(100.0), decimal.Zero)
	b.Mu.Lock()
	remMargin := b.ReservedEntryMargins["PART_MARG_1"]
	b.Mu.Unlock()
	// Remaining 6 qty @ 100 / 10x lev = 60 USDT (not full 100 USDT)
	if !remMargin.Equal(decimal.NewFromFloat(60.0)) {
		t.Fatalf("expected remaining reserved margin 60.0 after 40%% partial fill, got %s", remMargin)
	}
}

func TestLiveBroker_VerifyLiveProtections_FlagsMissingSLAndOfflineGrace(t *testing.T) {
	b := NewBinanceLiveBroker(LiveBrokerConfig{
		MaxSlots:            3,
		MaxDailyDrawdownPct: -0.05,
		AccountLeverage:     8.0,
	})
	defer b.Close()

	now := time.Now().UTC()
	b.Mu.Lock()
	b.ActivePositions["ETHUSDT"] = decimal.NewFromFloat(1.0)
	b.PositionEntryPrices["ETHUSDT"] = decimal.NewFromFloat(2000.0)
	b.PositionSides["ETHUSDT"] = model.SideShort
	b.PositionOpenTimes["ETHUSDT"] = now.Add(-1 * time.Hour)
	b.Protections["ETHUSDT"] = &model.LivePositionProtection{
		Symbol:         "ETHUSDT",
		Side:           model.SideShort,
		SLOrderID:      9001,
		SLClientAlgoID: "ALGO_SL_ETH",
		SLStatus:       model.ProtectionAcked,
		ProtectedQty:   decimal.NewFromFloat(1.0),
	}
	b.Mu.Unlock()

	b.VerifyAlgoOrderDetailsFn = func(ctx context.Context, symbol string, slAlgoID, tpAlgoID int64, clientSLID, clientTPID string) (AlgoOrderVerifyResult, error) {
		return AlgoOrderVerifyResult{SLAlive: false}, nil
	}
	b.VerifyLiveProtections(context.Background())

	b.Mu.Lock()
	slStatus := b.Protections["ETHUSDT"].SLStatus
	b.Mu.Unlock()
	if slStatus != model.ProtectionFailed {
		t.Fatalf("expected missing exchange SL flagged as ProtectionFailed, got %s", slStatus)
	}

	// WS ACCOUNT_UPDATE pa=0 must grant offlineReconcileGrace before reconcileAfterAccountSnapshot wipes Protections
	b.HandleAccountUpdateEvent(model.AccountUpdateEvent{
		WalletBalance: decimal.NewFromFloat(1000.0),
		Positions: map[string]model.LivePosition{
			"ETHUSDT": {Symbol: "ETHUSDT", Qty: decimal.Zero},
		},
		EventTime:      now,
		IsFullSnapshot: false,
	})
	confirmCalled := 0
	b.ConfirmPositionZeroFn = func(ctx context.Context, symbol string) (bool, error) {
		confirmCalled++
		return true, nil
	}
	b.reconcileAfterAccountSnapshot(map[string]model.LivePosition{}, now.Add(500*time.Millisecond))
	b.Mu.Lock()
	_, stillProtected := b.Protections["ETHUSDT"]
	b.Mu.Unlock()
	if !stillProtected || confirmCalled != 0 {
		t.Fatalf("expected Protections retained during WS close grace window, stillProtected=%v confirmCalled=%d", stillProtected, confirmCalled)
	}
}

func TestDryRunBroker_ApplyFundingTick_CustomInterval(t *testing.T) {
	dry := NewDryRunBroker(decimal.NewFromFloat(1000), DryRunConfig{MaxSlots: 3})
	defer dry.Close()
	dry.GetFundingIntervalHoursFn = func(symbol string) float64 {
		if symbol == "FOURHUSDT" {
			return 4.0
		}
		return 8.0
	}

	t0 := time.Date(2026, 12, 3, 2, 0, 0, 0, time.UTC)
	dry.RestoreOpenPosition(&VirtualOpenPosition{
		ClientOrderID: "DRY_4H_1",
		Symbol:        "FOURHUSDT",
		Side:          model.SideLong,
		Qty:           decimal.NewFromFloat(10.0),
		InitialQty:    decimal.NewFromFloat(10.0),
		EntryPrice:    decimal.NewFromFloat(100.0),
		OpenTime:      t0,
	})
	dry.ApplyFundingTick("FOURHUSDT", 100.0, 0.001, t0.Add(time.Minute))
	// 04:00 UTC crosses a 4h funding boundary (even though < 08:00 UTC) -> must settle 1.0 USDT funding
	dry.ApplyFundingTick("FOURHUSDT", 100.0, 0.001, time.Date(2026, 12, 3, 4, 0, 5, 0, time.UTC))

	dry.Mu.Lock()
	paid := dry.OpenPositions["FOURHUSDT"].FundingPaid
	dry.Mu.Unlock()
	if !paid.Equal(decimal.NewFromFloat(1.0)) {
		t.Fatalf("expected 4h funding boundary settlement of 1.0 USDT, got %s", paid)
	}
}

func TestLiveBroker_PreventsPrematureReentryWhileProtectionPending(t *testing.T) {
	b := NewBinanceLiveBroker(LiveBrokerConfig{MaxSlots: 1, AccountLeverage: 8.0})
	defer b.Close()

	now := time.Now().UTC()
	b.Mu.Lock()
	b.ActivePositions["SOLUSDT"] = decimal.NewFromFloat(1.0)
	b.PositionSides["SOLUSDT"] = model.SideShort
	b.PositionStrategyIDs["SOLUSDT"] = "SLV3_TREND2H_S"
	b.Protections["SOLUSDT"] = &model.LivePositionProtection{
		Symbol: "SOLUSDT", Side: model.SideShort, SLOrderID: 99, SLStatus: model.ProtectionAcked,
	}
	b.Mu.Unlock()

	// ACCOUNT_UPDATE pa=0 arrives before ORDER_TRADE_UPDATE
	b.HandleAccountUpdateEvent(model.AccountUpdateEvent{
		WalletBalance: decimal.NewFromInt(1000),
		Positions:     map[string]model.LivePosition{"SOLUSDT": {Symbol: "SOLUSDT", Qty: decimal.Zero}},
		EventTime:     now,
	})

	if !b.HasActiveOrderOrPosition("SOLUSDT") {
		t.Fatalf("expected HasActiveOrderOrPosition true while Protections[SOLUSDT] still pending exit ORDER_TRADE_UPDATE")
	}
	if b.GetActiveSlotCount() != 1 {
		t.Fatalf("expected GetActiveSlotCount=1 while close pending, got %d", b.GetActiveSlotCount())
	}
	if ok, _ := b.ReserveEntryIntent(model.OrderIntent{
		ClientOrderID: "REENTER_SOL", Symbol: "SOLUSDT", Side: model.SideShort, Qty: decimal.NewFromFloat(1), LimitPrice: decimal.NewFromFloat(70),
	}); ok {
		t.Fatalf("expected premature re-entry blocked while Protections[SOLUSDT] still pending")
	}
}

func TestLiveBroker_AccountUpdateZeroPreservesPendingLimitEntry(t *testing.T) {
	b := NewBinanceLiveBroker(LiveBrokerConfig{MaxSlots: 3, AccountLeverage: 8.0, EntryOrderType: "LIMIT"})
	defer b.Close()
	b.PlaceEntryFn = func(ctx context.Context, intent model.OrderIntent) (int64, error) { return 4242, nil }
	b.HandleAccountUpdate(decimal.NewFromInt(1000), decimal.Zero, decimal.NewFromInt(1000), nil, time.Now().UTC())

	if ok, err := b.SubmitLimitEntry(model.OrderIntent{
		ClientOrderID: "PEND_LIM_1", Symbol: "ADAUSDT", Side: model.SideShort, StrategyID: "SLV3_TREND2H_S",
		EntryOrderType: "LIMIT", Qty: decimal.NewFromFloat(100), LimitPrice: decimal.NewFromFloat(0.2), SLPrice: decimal.NewFromFloat(0.22),
	}); !ok || err != nil {
		t.Fatalf("SubmitLimitEntry failed: %v", err)
	}

	// WS ACCOUNT_UPDATE reports pa="0" while limit entry is resting unfilled
	b.HandleAccountUpdateEvent(model.AccountUpdateEvent{
		WalletBalance: decimal.NewFromInt(1000),
		Positions:     map[string]model.LivePosition{"ADAUSDT": {Symbol: "ADAUSDT", Qty: decimal.Zero}},
		EventTime:     time.Now().UTC(),
	})

	b.Mu.Lock()
	_, stillTracked := b.OrdersByClient["PEND_LIM_1"]
	strat := b.PositionStrategyIDs["ADAUSDT"]
	b.Mu.Unlock()
	if !stillTracked || strat != "SLV3_TREND2H_S" {
		t.Fatalf("expected unfilled pending entry preserved across pa=0 ACCOUNT_UPDATE, tracked=%v strat=%q", stillTracked, strat)
	}
}

func TestLiveBroker_RecentlyClosedBlocksPhantomReplayAndCancelOnShutdown(t *testing.T) {
	b := NewBinanceLiveBroker(LiveBrokerConfig{MaxSlots: 3, AccountLeverage: 8.0, EntryOrderType: "LIMIT"})
	defer b.Close()
	b.HandleAccountUpdate(decimal.NewFromInt(1000), decimal.Zero, decimal.NewFromInt(1000), nil, time.Now().UTC())

	var canceled []string
	b.PlaceEntryFn = func(ctx context.Context, intent model.OrderIntent) (int64, error) { return 5501, nil }
	b.CancelOrderWithResultFn = func(ctx context.Context, symbol string, exchangeOrderID int64, clientOrderID string) (*model.LiveOrderRecord, error) {
		canceled = append(canceled, clientOrderID)
		return &model.LiveOrderRecord{ClientOrderID: clientOrderID, Status: model.StatusCanceled}, nil
	}

	if ok, err := b.SubmitLimitEntry(model.OrderIntent{
		ClientOrderID: "SHUTDOWN_LIM_1", Symbol: "LINKUSDT", Side: model.SideShort, StrategyID: "SLV3_TREND2H_S",
		EntryOrderType: "LIMIT", Qty: decimal.NewFromFloat(5), LimitPrice: decimal.NewFromFloat(10), SLPrice: decimal.NewFromFloat(11),
	}); !ok || err != nil {
		t.Fatalf("SubmitLimitEntry failed: %v", err)
	}
	b.CancelAllPendingEntries(context.Background())
	if len(canceled) != 1 || canceled[0] != "SHUTDOWN_LIM_1" {
		t.Fatalf("expected SHUTDOWN_LIM_1 canceled on shutdown, got %v", canceled)
	}

	// Simulate normal close recording ClientOrderID in recentlyClosedClientIDs, then late WS replay
	b.Mu.Lock()
	b.PositionClientOrderIDs["ETHUSDT"] = "OLD_CLOSED_CID"
	b.cleanupClosedPositionLocked("ETHUSDT")
	b.Mu.Unlock()

	queryCalled := 0
	b.QueryOrderFn = func(ctx context.Context, symbol, clientOrderID string) (*model.LiveOrderRecord, error) {
		queryCalled++
		return &model.LiveOrderRecord{ClientOrderID: clientOrderID, ExchangeOrderID: 99, Symbol: symbol, IsEntry: true, Status: model.StatusFilled, CumulativeFilledQty: decimal.NewFromFloat(1), AvgPrice: decimal.NewFromFloat(2000)}, nil
	}
	b.HandleUserDataOrderUpdate("OLD_CLOSED_CID", 99, "ETHUSDT", model.StatusFilled, decimal.NewFromFloat(1), decimal.NewFromFloat(2000), decimal.Zero)
	if queryCalled != 0 || b.HasActiveOrderOrPosition("ETHUSDT") {
		t.Fatalf("expected late replay of closed entry blocked without phantom position (queryCalled=%d active=%v)", queryCalled, b.HasActiveOrderOrPosition("ETHUSDT"))
	}
}

func TestLiveBroker_VerifyLiveProtections_FlagsUnderSizedSL(t *testing.T) {
	b := NewBinanceLiveBroker(LiveBrokerConfig{MaxSlots: 3, AccountLeverage: 8.0})
	defer b.Close()

	b.Mu.Lock()
	b.ActivePositions["SOLUSDT"] = decimal.NewFromFloat(2.0)
	b.PositionSides["SOLUSDT"] = model.SideShort
	b.Protections["SOLUSDT"] = &model.LivePositionProtection{
		Symbol: "SOLUSDT", Side: model.SideShort, SLOrderID: 777, SLClientAlgoID: "ALGO_SL_SOL", SLStatus: model.ProtectionAcked, ProtectedQty: decimal.NewFromFloat(2.0),
	}
	b.Mu.Unlock()

	b.VerifyAlgoOrderDetailsFn = func(ctx context.Context, symbol string, slAlgoID, tpAlgoID int64, clientSLID, clientTPID string) (AlgoOrderVerifyResult, error) {
		return AlgoOrderVerifyResult{SLAlive: true, SLQty: decimal.NewFromFloat(1.0), SLClosePosition: false}, nil
	}
	b.VerifyLiveProtections(context.Background())

	b.Mu.Lock()
	st := b.Protections["SOLUSDT"].SLStatus
	pQty := b.Protections["SOLUSDT"].ProtectedQty
	b.Mu.Unlock()
	if st != model.ProtectionFailed || !pQty.Equal(decimal.NewFromFloat(1.0)) {
		t.Fatalf("expected under-sized SL flagged ProtectionFailed with ProtectedQty=1.0, got status=%s qty=%s", st, pQty)
	}
}

func TestDryRunBroker_SLV5MaxHolding48hOverrideAndFreshMark(t *testing.T) {
	b := NewDryRunBroker(decimal.NewFromInt(200), DryRunConfig{
		MaxSlots:              6,
		MaxDailyDrawdownPct:   -0.05,
		AccountLeverage:       8.0,
		MaxMarkStaleness:      15 * time.Second,
		MaxHoldingDuration:    168 * time.Hour,
		StaleLossExitDuration: 2 * time.Hour,
		StrategyExitProfiles: map[string]protection.StrategyExitProfile{
			"SLV5_PULLBACK1H_S": {
				HasOverride:           true,
				MaxHoldingDuration:    48 * time.Hour,
				StaleLossExitDuration: 0,
			},
		},
	})
	defer b.Close()

	now := time.Now().UTC()
	b.Mu.Lock()
	b.OpenPositions["PUMPUSDT"] = &VirtualOpenPosition{
		ClientOrderID:  "SLV5_MAXHOLD_1",
		Symbol:         "PUMPUSDT",
		Side:           model.SideShort,
		StrategyID:     "SLV5_PULLBACK1H_S",
		Qty:            decimal.NewFromFloat(100),
		InitialQty:     decimal.NewFromFloat(100),
		EntryPrice:     decimal.NewFromFloat(1.0),
		CurrentSLPrice: decimal.NewFromFloat(1.05),
		LastMarkPrice:  decimal.NewFromFloat(0.99),
		MarkUpdatedAt:  now,
		OpenTime:       now.Add(-49 * time.Hour),
	}
	b.OpenPositions["ETHUSDT"] = &VirtualOpenPosition{
		ClientOrderID:  "SLV2_MAXHOLD_2",
		Symbol:         "ETHUSDT",
		Side:           model.SideLong,
		StrategyID:     "SLV2_CTA4H_L_100M",
		Qty:            decimal.NewFromFloat(1),
		InitialQty:     decimal.NewFromFloat(1),
		EntryPrice:     decimal.NewFromFloat(2000),
		CurrentSLPrice: decimal.NewFromFloat(1900),
		LastMarkPrice:  decimal.NewFromFloat(2010),
		MarkUpdatedAt:  now,
		OpenTime:       now.Add(-49 * time.Hour),
	}
	b.Mu.Unlock()

	b.CheckTimeouts(now)

	b.Mu.Lock()
	_, pumpStillOpen := b.OpenPositions["PUMPUSDT"]
	_, ethStillOpen := b.OpenPositions["ETHUSDT"]
	b.Mu.Unlock()
	if pumpStillOpen {
		t.Fatalf("expected PUMPUSDT SLV5 >48h to close on TIME_STOP_MAX_HOLDING")
	}
	if !ethStillOpen {
		t.Fatalf("expected ETHUSDT SLV2 (168h default) NOT to close at 49h")
	}
}

func TestLiveBroker_AmbiguousMarketEntryExpiresIn15sAndCleansUpOnReject(t *testing.T) {
	b := NewBinanceLiveBroker(LiveBrokerConfig{
		MaxSlots:          3,
		AccountLeverage:   8.0,
		LimitOrderTimeout: 4 * time.Hour,
		EntryOrderType:    "MARKET",
	})
	defer b.Close()

	b.PlaceMarketEntryWithResultFn = func(ctx context.Context, intent model.OrderIntent) (int64, decimal.Decimal, decimal.Decimal, model.OrderLifecycleStatus, error) {
		return 0, decimal.Zero, decimal.Zero, "", fmt.Errorf("504 gateway timeout")
	}
	var queryErr error = fmt.Errorf("503 service unavailable")
	b.QueryOrderFn = func(ctx context.Context, symbol, clientOrderID string) (*model.LiveOrderRecord, error) {
		return nil, queryErr
	}
	b.HandleAccountUpdate(decimal.NewFromInt(1000), decimal.Zero, decimal.NewFromInt(1000), nil, time.Now().UTC())

	ok, err := b.SubmitLimitEntry(model.OrderIntent{
		ClientOrderID:  "MKT_AMBIG_1",
		Symbol:         "SUIUSDT",
		Side:           model.SideShort,
		StrategyID:     "SLV5_PULLBACK1H_S",
		EntryOrderType: "MARKET",
		Qty:            decimal.NewFromFloat(50),
		LimitPrice:     decimal.NewFromFloat(2.0),
		SLPrice:        decimal.NewFromFloat(2.1),
	})
	if ok || err == nil {
		t.Fatalf("expected ambiguous MARKET failure, got ok=%v err=%v", ok, err)
	}
	b.Mu.Lock()
	ord := b.OrdersByClient["MKT_AMBIG_1"]
	var createdAt time.Time
	if ord != nil {
		createdAt = ord.CreatedAt
	}
	marg := b.ReservedEntryMargins["MKT_AMBIG_1"]
	b.Mu.Unlock()
	if ord == nil || ord.Status != model.StatusPendingNew || marg.LessThanOrEqual(decimal.Zero) {
		t.Fatalf("expected ambiguous MARKET entry reserved pending reconciliation, got ord=%+v marg=%s", ord, marg)
	}

	// At +5s (<15s) order remains pending; at +16s (<4h) definitive -2013 reject clears reservation.
	b.CheckPendingEntryTimeouts(createdAt.Add(5 * time.Second))
	if b.GetActiveSlotCount() != 1 {
		t.Fatalf("expected ambiguous MARKET slot preserved at +5s, got %d", b.GetActiveSlotCount())
	}
	queryErr = fmt.Errorf("API error (-2013): Order does not exist.")
	b.CheckPendingEntryTimeouts(createdAt.Add(16 * time.Second))
	if b.GetActiveSlotCount() != 0 {
		t.Fatalf("expected rejected ambiguous MARKET entry cleaned up after 15s (not 4h), got slots=%d", b.GetActiveSlotCount())
	}
	b.Mu.Lock()
	_, hasOrd := b.OrdersByClient["MKT_AMBIG_1"]
	_, hasMarg := b.ReservedEntryMargins["MKT_AMBIG_1"]
	b.Mu.Unlock()
	if hasOrd || hasMarg {
		t.Fatalf("expected OrdersByClient & ReservedEntryMargins cleared after definitive missing MARKET order")
	}
}

func TestLiveBroker_EmergencyFailBackoffAndLiqGuardInFlight(t *testing.T) {
	b := NewBinanceLiveBroker(LiveBrokerConfig{
		MaxSlots:        3,
		AccountLeverage: 8.0,
	})
	defer b.Close()

	baseNow := time.Date(2026, 12, 5, 1, 0, 0, 0, time.UTC)
	b.Mu.Lock()
	b.ActivePositions["SOLUSDT"] = decimal.NewFromFloat(5.0)
	b.PositionSides["SOLUSDT"] = model.SideShort
	b.Protections["SOLUSDT"] = &model.LivePositionProtection{
		Symbol:       "SOLUSDT",
		Side:         model.SideShort,
		SLStatus:     model.ProtectionFailed,
		SLRetryCount: 3,
	}
	b.Mu.Unlock()

	var closeInvocations atomic.Int32
	b.PlaceAlgoOrderFn = func(ctx context.Context, symbol string, side model.Side, orderType string, qty, triggerPrice decimal.Decimal, clientAlgoID string) (int64, error) {
		return 1, nil
	}
	b.EmergencyMarketCloseFn = func(ctx context.Context, symbol string, posSide model.Side, qty decimal.Decimal, reason string) error {
		closeInvocations.Add(1)
		return fmt.Errorf("exchange busy")
	}

	b.RepairFailedProtections(baseNow)
	b.asyncWg.Wait()
	if got := closeInvocations.Load(); got != 3 {
		t.Fatalf("expected 3 initial emergency close attempts, got %d", got)
	}

	// Within 10s backoff window: must NOT fire another storm of 3 calls.
	b.RepairFailedProtections(baseNow.Add(2 * time.Second))
	b.asyncWg.Wait()
	if got := closeInvocations.Load(); got != 3 {
		t.Fatalf("expected emergencyFailBackoff to block retry at +2s, got calls=%d", got)
	}

	// Past 10s backoff window: retry fires.
	b.RepairFailedProtections(baseNow.Add(11 * time.Second))
	b.asyncWg.Wait()
	if got := closeInvocations.Load(); got != 6 {
		t.Fatalf("expected emergency close retry after 10s backoff, got calls=%d", got)
	}

	// Verify UpdateLiquidationSafetySL holds AlgoUpdateInFlight until PlaceAlgoOrderFn actually finishes.
	b.Mu.Lock()
	b.ActivePositions["ETHUSDT"] = decimal.NewFromFloat(1.0)
	b.PositionSides["ETHUSDT"] = model.SideLong
	b.Protections["ETHUSDT"] = &model.LivePositionProtection{
		Symbol:         "ETHUSDT",
		Side:           model.SideLong,
		SLPrice:        decimal.NewFromFloat(1900),
		SLOrderID:      501,
		SLClientAlgoID: "OLD_SL",
		SLStatus:       model.ProtectionAcked,
	}
	b.Mu.Unlock()

	startedCh := make(chan struct{})
	releaseCh := make(chan struct{})
	b.PlaceAlgoOrderFn = func(ctx context.Context, symbol string, side model.Side, orderType string, qty, triggerPrice decimal.Decimal, clientAlgoID string) (int64, error) {
		close(startedCh)
		<-releaseCh
		return 502, nil
	}
	if ok := b.UpdateLiquidationSafetySL("ETHUSDT", decimal.NewFromFloat(1950)); !ok {
		t.Fatalf("expected UpdateLiquidationSafetySL to start async replacement")
	}
	<-startedCh
	b.Mu.Lock()
	inFlightDuringPlace := b.AlgoUpdateInFlight["ETHUSDT"]
	b.Mu.Unlock()
	if !inFlightDuringPlace {
		t.Fatalf("expected AlgoUpdateInFlight=true while PlaceAlgoOrderFn is in-flight")
	}
	close(releaseCh)
	b.asyncWg.Wait()
	b.Mu.Lock()
	inFlightAfter := b.AlgoUpdateInFlight["ETHUSDT"]
	b.Mu.Unlock()
	if inFlightAfter {
		t.Fatalf("expected AlgoUpdateInFlight cleared after PlaceAlgoOrderFn completed")
	}
}

func TestLiveBroker_DynamicProtection2021ImmediateEmergencyClose(t *testing.T) {
	b := NewBinanceLiveBroker(LiveBrokerConfig{
		MaxSlots:              3,
		AccountLeverage:       8.0,
		Tier1BEEnabled:        true,
		Tier1BETriggerLongATR: 0.70,
		TrailingEnabled:       true,
		TrailingActivateATR:   1.5,
		TrailingDistanceATR:   1.0,
		MinBreakEvenOffsetPct: 0.0010,
	})
	now := time.Now().UTC()
	b.Mu.Lock()
	b.ActivePositions["SOLUSDT"] = decimal.NewFromFloat(2.0)
	b.PositionSides["SOLUSDT"] = model.SideLong
	b.PositionEntryPrices["SOLUSDT"] = decimal.NewFromFloat(100.0)
	b.PositionOpenTimes["SOLUSDT"] = now.Add(-10 * time.Minute)
	b.ATRAtEntry["SOLUSDT"] = decimal.NewFromFloat(2.0)
	b.PeakPrices["SOLUSDT"] = decimal.NewFromFloat(105.0)
	b.ProtectionTiers["SOLUSDT"] = 2
	b.Protections["SOLUSDT"] = &model.LivePositionProtection{
		Symbol: "SOLUSDT", Side: model.SideLong, PlanGeneration: 1,
		ProtectedQty: decimal.NewFromFloat(2.0), SLOrderID: 8101, SLClientAlgoID: "SL_INIT",
		SLStatus: model.ProtectionAcked, SLPrice: decimal.NewFromFloat(101.0),
	}
	b.Mu.Unlock()

	var slPlaceCalls atomic.Int32
	b.PlaceAlgoOrderFn = func(ctx context.Context, symbol string, side model.Side, orderType string, qty, triggerPrice decimal.Decimal, clientAlgoID string) (int64, error) {
		slPlaceCalls.Add(1)
		return 0, fmt.Errorf("exchange: API returned HTTP 400 (code=-2021, msg=Order would immediately trigger.)")
	}
	var emgCalls atomic.Int32
	var recordedReason string
	b.EmergencyMarketCloseFn = func(ctx context.Context, symbol string, side model.Side, qty decimal.Decimal, reason string) error {
		emgCalls.Add(1)
		b.Mu.Lock()
		recordedReason = b.ClosingReason[symbol]
		b.Mu.Unlock()
		return nil
	}

	b.OnRealtimeTick("SOLUSDT", 104.9, 105.1, 105.0, 0, 0, false, now)
	b.Close()

	if slPlaceCalls.Load() != 1 {
		t.Fatalf("expected 1 PlaceAlgoOrder call, got %d", slPlaceCalls.Load())
	}
	if emgCalls.Load() != 1 {
		t.Fatalf("expected immediate emergency market close on trailing -2021, got %d calls", emgCalls.Load())
	}
	if recordedReason != "TRAILING_STOP" {
		t.Fatalf("expected ClosingReason=TRAILING_STOP when targetSL >= entry, got %q", recordedReason)
	}
}

func TestLiveBroker_RepairSL2021ImmediateEmergencyClose(t *testing.T) {
	b := NewBinanceLiveBroker(LiveBrokerConfig{
		MaxSlots:        3,
		AccountLeverage: 8.0,
	})
	now := time.Now().UTC()
	b.Mu.Lock()
	b.ActivePositions["ADAUSDT"] = decimal.NewFromFloat(100.0)
	b.PositionSides["ADAUSDT"] = model.SideLong
	b.PositionEntryPrices["ADAUSDT"] = decimal.NewFromFloat(1.0)
	b.PositionOpenTimes["ADAUSDT"] = now.Add(-5 * time.Minute)
	b.Protections["ADAUSDT"] = &model.LivePositionProtection{
		Symbol: "ADAUSDT", Side: model.SideLong, PlanGeneration: 1,
		ProtectedQty: decimal.NewFromFloat(100.0), SLPrice: decimal.NewFromFloat(0.95),
		SLStatus: model.ProtectionFailed, SLRetryCount: 0,
	}
	b.Mu.Unlock()

	b.PlaceAlgoOrderFn = func(ctx context.Context, symbol string, side model.Side, orderType string, qty, triggerPrice decimal.Decimal, clientAlgoID string) (int64, error) {
		return 0, fmt.Errorf("exchange: API returned HTTP 400 (code=-2021, msg=Order would immediately trigger.)")
	}
	var emgCalls atomic.Int32
	b.EmergencyMarketCloseFn = func(ctx context.Context, symbol string, side model.Side, qty decimal.Decimal, reason string) error {
		emgCalls.Add(1)
		return nil
	}

	b.RepairFailedProtections(now)
	b.Close()

	if emgCalls.Load() != 1 {
		t.Fatalf("expected RepairFailedProtections to immediately dispatch emergency close on -2021, got %d calls", emgCalls.Load())
	}
}

func TestLiveBroker_OfflineClosedRecoversTradeLedgerAndStoplossCooldown(t *testing.T) {
	b := NewBinanceLiveBroker(LiveBrokerConfig{
		MaxSlots:        3,
		AccountLeverage: 8.0,
		TakerFeeRate:    0.0005,
	})
	openAt := time.Now().UTC().Add(-2 * time.Hour)
	closeAt := openAt.Add(30 * time.Minute)

	b.Mu.Lock()
	b.ActivePositions["BTCUSDT"] = decimal.NewFromFloat(0.5)
	b.InitialQtys["BTCUSDT"] = decimal.NewFromFloat(0.5)
	b.PositionSides["BTCUSDT"] = model.SideLong
	b.PositionStrategyIDs["BTCUSDT"] = "SLV3_TREND2H_S"
	b.PositionClientOrderIDs["BTCUSDT"] = "BOT_BTCUSDT_LONG_1"
	b.PositionEntryPrices["BTCUSDT"] = decimal.NewFromFloat(100.0)
	b.InitialSLPrices["BTCUSDT"] = decimal.NewFromFloat(95.0)
	b.PositionOpenTimes["BTCUSDT"] = openAt
	b.EntryFeesUSDT["BTCUSDT"] = decimal.NewFromFloat(0.025)
	b.Protections["BTCUSDT"] = &model.LivePositionProtection{
		Symbol: "BTCUSDT", Side: model.SideLong, PlanGeneration: 1,
		SLOrderID: 111, SLPrice: decimal.NewFromFloat(95.0), TPPrice: decimal.NewFromFloat(110.0),
		SLStatus: model.ProtectionAcked, TPStatus: model.ProtectionAcked,
	}
	b.Mu.Unlock()

	b.FetchUserTradesFn = func(ctx context.Context, symbol string, startTime time.Time, limit int) ([]model.LiveUserTrade, error) {
		return []model.LiveUserTrade{
			{
				ID: 1, Symbol: "BTCUSDT", Side: "BUY",
				Price: decimal.NewFromFloat(100.0), Qty: decimal.NewFromFloat(0.5),
				Commission: decimal.NewFromFloat(0.025), CommissionAsset: "USDT",
				Time: openAt,
			},
			{
				ID: 2, Symbol: "BTCUSDT", Side: "SELL",
				Price: decimal.NewFromFloat(94.9), Qty: decimal.NewFromFloat(0.5),
				RealizedPnL: decimal.NewFromFloat(-2.55), Commission: decimal.NewFromFloat(0.023725), CommissionAsset: "USDT",
				Time: closeAt,
			},
		}, nil
	}

	var gotRecs []TradeClosedRecord
	var gotCooldownReason string
	var cbMu sync.Mutex
	b.OnTradeClosedFn = func(rec TradeClosedRecord) {
		cbMu.Lock()
		gotRecs = append(gotRecs, rec)
		cbMu.Unlock()
	}
	b.OnStrategyCooldownRecordedFn = func(symbol, strategyID string, closedAt time.Time, exitReason string) {
		cbMu.Lock()
		gotCooldownReason = exitReason
		cbMu.Unlock()
	}

	b.reconcileAfterAccountSnapshot(map[string]model.LivePosition{}, time.Now().UTC())
	b.Close()

	cbMu.Lock()
	defer cbMu.Unlock()
	if len(gotRecs) != 1 {
		t.Fatalf("expected 1 recovered TradeClosedRecord, got %d", len(gotRecs))
	}
	if gotRecs[0].ExitReason != "STOP_LOSS" || !gotRecs[0].ExitPrice.Equal(decimal.NewFromFloat(94.9)) {
		t.Fatalf("unexpected recovered trade record: %+v", gotRecs[0])
	}
	if gotCooldownReason != "STOP_LOSS" {
		t.Fatalf("expected cooldown reason=STOP_LOSS for StoplossGuard feed, got %q", gotCooldownReason)
	}
}

func TestLiveBroker_PartialSystemSLFillPreservesRemainingPositionAndRearmsSL(t *testing.T) {
	b := NewBinanceLiveBroker(LiveBrokerConfig{
		MaxSlots:        3,
		AccountLeverage: 8.0,
		TakerFeeRate:    0.0005,
	})
	defer b.Close()

	now := time.Now().UTC()
	b.Mu.Lock()
	b.ActivePositions["SOLUSDT"] = decimal.NewFromFloat(2.5)
	b.InitialQtys["SOLUSDT"] = decimal.NewFromFloat(2.5)
	b.PositionSides["SOLUSDT"] = model.SideLong
	b.PositionStrategyIDs["SOLUSDT"] = "SLV2_CTA4H_L_100M"
	b.PositionClientOrderIDs["SOLUSDT"] = "BOT_SOLUSDT_LONG_1"
	b.PositionEntryPrices["SOLUSDT"] = decimal.NewFromFloat(100.0)
	b.PositionOpenTimes["SOLUSDT"] = now.Add(-5 * time.Minute)
	b.Protections["SOLUSDT"] = &model.LivePositionProtection{
		Symbol: "SOLUSDT", Side: model.SideLong, PlanGeneration: 2,
		ProtectedQty: decimal.NewFromFloat(2.5),
		SLOrderID:    9001, SLClientAlgoID: "ALGO_SL_SOLUSDT_1",
		SLPrice: decimal.NewFromFloat(95.0), InitialSLPrice: decimal.NewFromFloat(95.0),
		SLStatus: model.ProtectionAcked,
	}
	b.OrdersByClient["ALGO_SL_SOLUSDT_1"] = &model.LiveOrderRecord{
		ClientOrderID: "ALGO_SL_SOLUSDT_1", ExchangeOrderID: 9001,
		Symbol: "SOLUSDT", Side: model.SideShort, TargetQty: decimal.NewFromFloat(1.0),
		SLPrice: decimal.NewFromFloat(95.0), Status: model.StatusNew, IsAlgo: true,
	}
	b.OrdersByExchangeID[9001] = b.OrdersByClient["ALGO_SL_SOLUSDT_1"]
	b.Mu.Unlock()

	var slReplacedQty decimal.Decimal
	var canceledAlgoCalls atomic.Int32
	b.CancelAlgoOrderFn = func(ctx context.Context, symbol string, algoID int64) error {
		canceledAlgoCalls.Add(1)
		return nil
	}
	b.PlaceAlgoOrderFn = func(ctx context.Context, symbol string, side model.Side, orderType string, qty, triggerPrice decimal.Decimal, clientAlgoID string) (int64, error) {
		slReplacedQty = qty
		return 9002, nil
	}
	var closedCalled atomic.Int32
	b.OnTradeClosedFn = func(rec TradeClosedRecord) {
		closedCalled.Add(1)
	}

	// Simulate old/smaller SL (1.0 out of 2.5) filling while 1.5 remains open
	b.HandleUserDataOrderUpdateDetailed(model.OrderTradeUpdateEvent{
		ClientOrderID: "ALGO_SL_SOLUSDT_1", ExchangeOrderID: 9001,
		Symbol: "SOLUSDT", Status: model.StatusFilled,
		CumFilledQty: decimal.NewFromFloat(1.0), AvgPrice: decimal.NewFromFloat(95.0),
		RealizedProfit: decimal.NewFromFloat(-5.0), HasFillMeta: true,
	})

	b.Mu.Lock()
	remQty := b.ActivePositions["SOLUSDT"]
	prot := b.Protections["SOLUSDT"]
	b.Mu.Unlock()

	if !remQty.Equal(decimal.NewFromFloat(1.5)) {
		t.Fatalf("expected remaining active position 1.5 after partial SL fill, got %s", remQty)
	}
	if prot == nil || prot.SLStatus != model.ProtectionFailed || !prot.ProtectedQty.Equal(decimal.NewFromFloat(1.5)) {
		t.Fatalf("expected protection retained & flagged ProtectionFailed for repair, got %+v", prot)
	}
	if closedCalled.Load() != 0 || canceledAlgoCalls.Load() != 0 {
		t.Fatalf("expected no full close or algo cancel on partial SL fill, closed=%d canceled=%d", closedCalled.Load(), canceledAlgoCalls.Load())
	}

	// Watchdog RepairFailedProtections arms new SL for remaining 1.5 immediately
	b.RepairFailedProtections(now.Add(1 * time.Second))
	b.Mu.Lock()
	repairedProt := b.Protections["SOLUSDT"]
	b.Mu.Unlock()
	if !slReplacedQty.Equal(decimal.NewFromFloat(1.5)) || repairedProt.SLStatus != model.ProtectionAcked || repairedProt.SLOrderID != 9002 {
		t.Fatalf("expected repaired SL 9002 for remaining qty 1.5, got qty=%s prot=%+v", slReplacedQty, repairedProt)
	}
}

func TestLiveBroker_RuntimeReconcileAdoptsUnprotectedPositionWithoutEntryRec(t *testing.T) {
	b := NewBinanceLiveBroker(LiveBrokerConfig{
		MaxSlots:        3,
		AccountLeverage: 8.0,
	})
	defer b.Close()

	var placedSLSym string
	var placedSLQty decimal.Decimal
	b.PlaceAlgoOrderFn = func(ctx context.Context, symbol string, side model.Side, orderType string, qty, triggerPrice decimal.Decimal, clientAlgoID string) (int64, error) {
		placedSLSym = symbol
		placedSLQty = qty
		return 7001, nil
	}

	now := time.Now().UTC()
	b.reconcileAfterAccountSnapshot(map[string]model.LivePosition{
		"ETHUSDT": {
			Symbol:     "ETHUSDT",
			Side:       model.SideLong,
			Qty:        decimal.NewFromFloat(1.2),
			EntryPrice: decimal.NewFromFloat(2500.0),
		},
	}, now)

	b.Mu.Lock()
	prot := b.Protections["ETHUSDT"]
	qty := b.ActivePositions["ETHUSDT"]
	b.Mu.Unlock()

	if !qty.Equal(decimal.NewFromFloat(1.2)) || prot == nil || prot.SLStatus != model.ProtectionFailed {
		t.Fatalf("expected runtime reconcile to adopt ETHUSDT into ProtectionFailed, qty=%s prot=%+v", qty, prot)
	}

	b.RepairFailedProtections(now.Add(time.Second))
	if placedSLSym != "ETHUSDT" || !placedSLQty.Equal(decimal.NewFromFloat(1.2)) {
		t.Fatalf("expected RepairFailedProtections to arm SL for adopted ETHUSDT 1.2, got sym=%s qty=%s", placedSLSym, placedSLQty)
	}
}

func TestLiveBroker_ShutdownCancelQueriesFilledEntryAndIdempotentAlgoRetry(t *testing.T) {
	// 1. Shutdown CancelAllPendingEntries queries failed -2011 cancel and arms protective SL
	b1 := NewBinanceLiveBroker(LiveBrokerConfig{
		MaxSlots:        3,
		AccountLeverage: 8.0,
	})
	now := time.Now().UTC()
	b1.Mu.Lock()
	b1.OrdersByClient["PEND_RACE_1"] = &model.LiveOrderRecord{
		ClientOrderID: "PEND_RACE_1", ExchangeOrderID: 3001, Symbol: "AVAXUSDT",
		Side: model.SideLong, StrategyID: "SLV3_TREND2H_S", TargetQty: decimal.NewFromFloat(5.0),
		LimitPrice: decimal.NewFromFloat(25.0), SLPrice: decimal.NewFromFloat(23.0),
		Status: model.StatusNew, IsEntry: true, CreatedAt: now,
	}
	b1.Mu.Unlock()

	b1.CancelOrderWithResultFn = func(ctx context.Context, symbol string, exchangeOrderID int64, clientOrderID string) (*model.LiveOrderRecord, error) {
		return nil, fmt.Errorf("code=-2011 msg=Unknown order sent.")
	}
	b1.QueryOrderFn = func(ctx context.Context, symbol string, clientOrderID string) (*model.LiveOrderRecord, error) {
		return &model.LiveOrderRecord{
			ClientOrderID: clientOrderID, ExchangeOrderID: 3001, Symbol: symbol,
			Status: model.StatusFilled, CumulativeFilledQty: decimal.NewFromFloat(5.0), AvgPrice: decimal.NewFromFloat(25.0),
		}, nil
	}
	var armedSL atomic.Int32
	b1.PlaceAlgoOrderFn = func(ctx context.Context, symbol string, side model.Side, orderType string, qty, triggerPrice decimal.Decimal, clientAlgoID string) (int64, error) {
		armedSL.Add(1)
		return 8801, nil
	}

	b1.CancelAllPendingEntries(context.Background())
	b1.Close()

	if armedSL.Load() != 1 {
		t.Fatalf("expected failed shutdown cancel to query filled order and arm 1 protective SL, got %d", armedSL.Load())
	}

	// 2. executeProtectionPlan retry verifies existing algo order by clientSLAlgoID before re-placing
	b2 := NewBinanceLiveBroker(LiveBrokerConfig{
		MaxSlots:        3,
		AccountLeverage: 8.0,
	})
	var slPlaceCalls atomic.Int32
	b2.PlaceAlgoOrderFn = func(ctx context.Context, symbol string, side model.Side, orderType string, qty, triggerPrice decimal.Decimal, clientAlgoID string) (int64, error) {
		slPlaceCalls.Add(1)
		return 0, context.DeadlineExceeded
	}
	b2.VerifyAlgoOrderDetailsFn = func(ctx context.Context, symbol string, slAlgoID, tpAlgoID int64, clientSLID, clientTPID string) (AlgoOrderVerifyResult, error) {
		return AlgoOrderVerifyResult{SLAlive: true, SLAlgoID: 777999}, nil
	}
	b2.Mu.Lock()
	b2.ActivePositions["NEARUSDT"] = decimal.NewFromFloat(10.0)
	b2.PositionSides["NEARUSDT"] = model.SideLong
	b2.Protections["NEARUSDT"] = &model.LivePositionProtection{
		Symbol: "NEARUSDT", Side: model.SideLong, PlanGeneration: 1,
		SLClientAlgoID: "ALGO_SL_NEAR_1", SLStatus: model.ProtectionPending, SLPrice: decimal.NewFromFloat(4.5),
	}
	b2.Mu.Unlock()

	b2.executeProtectionPlan(model.ProtectionPlanAction{
		Symbol: "NEARUSDT", ExitSide: model.SideShort, TargetQty: decimal.NewFromFloat(10.0),
		SLPrice: decimal.NewFromFloat(4.5), ClientSLAlgoID: "ALGO_SL_NEAR_1", Generation: 1, NeedNewSL: true,
	})
	b2.Close()

	if slPlaceCalls.Load() != 1 {
		t.Fatalf("expected executeProtectionPlan retry to stop via VerifyAlgoOrderDetails after 1 ambiguous attempt, got %d", slPlaceCalls.Load())
	}
	b2.Mu.Lock()
	prot := b2.Protections["NEARUSDT"]
	b2.Mu.Unlock()
	if prot.SLStatus != model.ProtectionAcked || prot.SLOrderID != 777999 {
		t.Fatalf("expected SL acked with recovered algoID 777999, got %+v", prot)
	}
}

func TestLiveBroker_ExecutionSlippageTelemetry(t *testing.T) {
	now := time.Now().UTC()
	approxEqual := func(got, want float64) bool {
		diff := got - want
		if diff < 0 {
			diff = -diff
		}
		return diff < 1e-4
	}

	b := NewBinanceLiveBroker(LiveBrokerConfig{
		MaxSlots:        6,
		AccountLeverage: 5.0,
		EntryOrderType:  "LIMIT",
	})
	b.HandleAccountUpdateEvent(model.AccountUpdateEvent{
		WalletBalance: decimal.NewFromFloat(1000.0), AvailableBalance: decimal.NewFromFloat(1000.0),
		EventTime: now, IsFullSnapshot: true,
	})

	var mu sync.Mutex
	var slLogs []model.ExecutionSlippageRecord
	b.OnSlippageRecordedFn = func(rec model.ExecutionSlippageRecord) {
		mu.Lock()
		slLogs = append(slLogs, rec)
		mu.Unlock()
	}

	var nextAlgoID atomic.Int64
	slBySym := make(map[string]string)
	b.GetBestQuoteFn = func(symbol string) (float64, float64, bool) {
		switch symbol {
		case "BTCUSDT":
			return 99.95, 100.05, true // mid = 100.00
		case "SOLUSDT":
			return 199.90, 200.10, true // mid = 200.00
		default:
			return 0, 0, false
		}
	}
	b.PlaceMarketEntryWithResultFn = func(ctx context.Context, intent model.OrderIntent) (int64, decimal.Decimal, decimal.Decimal, model.OrderLifecycleStatus, error) {
		if intent.Symbol == "BTCUSDT" {
			// LONG adverse: mid=100.00, fill=100.10 => +10.0 bps
			return 1001, decimal.NewFromFloat(100.10), intent.Qty, model.StatusFilled, nil
		}
		// SHORT favorable: mid=200.00, fill=200.20 => (200.20-200.00)/200*10000 = -10.0 bps? Wait: SELL higher is favorable => (200.00 - 200.20)/200*10000 = -10.0 bps!
		return 1002, decimal.NewFromFloat(200.20), intent.Qty, model.StatusFilled, nil
	}
	b.PlaceEntryFn = func(ctx context.Context, intent model.OrderIntent) (int64, error) {
		return 1003, nil
	}
	b.PlaceAlgoOrderFn = func(ctx context.Context, symbol string, side model.Side, orderType string, qty, triggerPrice decimal.Decimal, clientAlgoID string) (int64, error) {
		id := 5000 + nextAlgoID.Add(1)
		if orderType == "STOP_MARKET" {
			mu.Lock()
			slBySym[symbol] = clientAlgoID
			mu.Unlock()
		}
		return id, nil
	}
	b.CancelAlgoOrderFn = func(ctx context.Context, symbol string, algoID int64) error { return nil }
	b.CancelOrderFn = func(ctx context.Context, symbol string, exchangeOrderID int64, clientOrderID string) error {
		return nil
	}

	// 1. ENTRY_MARKET LONG (SLV2) via REST RESULT + duplicate WS FILLED -> should emit ONLY ONCE (+10.0 bps)
	if ok, err := b.SubmitLimitEntry(model.OrderIntent{
		ClientOrderID:  "MKT_LONG_1",
		Symbol:         "BTCUSDT",
		Side:           model.SideLong,
		StrategyID:     "SLV2_CTA4H_L_100M",
		EntryOrderType: "MARKET",
		Qty:            decimal.NewFromFloat(1.0),
		LimitPrice:     decimal.NewFromFloat(100.0),
		SLPrice:        decimal.NewFromFloat(95.0),
		ATRAtEntry:     decimal.NewFromFloat(1.5),
		CreatedAt:      now,
	}); !ok || err != nil {
		t.Fatalf("SubmitLimitEntry BTCUSDT failed: ok=%v err=%v", ok, err)
	}
	// Duplicate WS FILLED arrives after REST RESULT: must NOT emit a second entry slippage log.
	b.HandleUserDataOrderUpdateDetailed(model.OrderTradeUpdateEvent{
		ClientOrderID: "MKT_LONG_1", ExchangeOrderID: 1001, Symbol: "BTCUSDT",
		Status: model.StatusFilled, CumFilledQty: decimal.NewFromFloat(1.0),
		AvgPrice: decimal.NewFromFloat(100.10), HasFillMeta: true, IsMaker: false,
	})

	// Wait briefly for SL algo placement
	deadline := time.Now().Add(2 * time.Second)
	var btcSLCID string
	for time.Now().Before(deadline) {
		mu.Lock()
		btcSLCID = slBySym["BTCUSDT"]
		mu.Unlock()
		if btcSLCID != "" {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if btcSLCID == "" {
		t.Fatalf("timed out waiting for BTCUSDT SL algo placement")
	}

	// 2. EXIT_SL LONG (BTCUSDT): SL trigger = 95.0, fill = 94.81 =>SELL below 95.0 = (95.0-94.81)/95.0*10000 = +20.0 bps
	b.HandleUserDataOrderUpdateDetailed(model.OrderTradeUpdateEvent{
		ClientOrderID: btcSLCID, Symbol: "BTCUSDT", Status: model.StatusFilled,
		CumFilledQty: decimal.NewFromFloat(1.0), AvgPrice: decimal.NewFromFloat(94.81),
		RealizedProfit: decimal.NewFromFloat(-5.29), HasFillMeta: true, IsMaker: false,
	})

	// 3. ENTRY_MARKET SHORT favorable (SLV5): mid = 200.00, fill = 200.20 => -10.0 bps, followed by EXIT_TRAILING SHORT
	if ok, err := b.SubmitLimitEntry(model.OrderIntent{
		ClientOrderID:  "MKT_SHORT_1",
		Symbol:         "SOLUSDT",
		Side:           model.SideShort,
		StrategyID:     "SLV5_PULLBACK1H_S",
		EntryOrderType: "MARKET",
		Qty:            decimal.NewFromFloat(1.0),
		LimitPrice:     decimal.NewFromFloat(200.0),
		SLPrice:        decimal.NewFromFloat(208.0),
		ATRAtEntry:     decimal.NewFromFloat(2.0),
		CreatedAt:      now,
	}); !ok || err != nil {
		t.Fatalf("SubmitLimitEntry SOLUSDT failed: ok=%v err=%v", ok, err)
	}
	var solSLCID string
	deadline = time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		mu.Lock()
		solSLCID = slBySym["SOLUSDT"]
		mu.Unlock()
		if solSLCID != "" {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if solSLCID == "" {
		t.Fatalf("timed out waiting for SOLUSDT SL algo placement")
	}
	// Mark position as trailing tier 3 with moved SL = 195.0, fill = 195.39 => BUY above 195.0 = +20.0 bps
	b.Mu.Lock()
	b.ProtectionTiers["SOLUSDT"] = 3
	b.Protections["SOLUSDT"].SLPrice = decimal.NewFromFloat(195.0)
	b.Mu.Unlock()
	b.HandleUserDataOrderUpdateDetailed(model.OrderTradeUpdateEvent{
		ClientOrderID: solSLCID, Symbol: "SOLUSDT", Status: model.StatusFilled,
		CumFilledQty: decimal.NewFromFloat(1.0), AvgPrice: decimal.NewFromFloat(195.39),
		RealizedProfit: decimal.NewFromFloat(4.81), HasFillMeta: true, IsMaker: false,
	})

	// 4. ENTRY_LIMIT SHORT (SLV3): LimitPrice = 50.0, fill = 50.0 => 0.0 bps, then avgPrice == 0 exit -> NO exit slippage logged
	if ok, err := b.SubmitLimitEntry(model.OrderIntent{
		ClientOrderID:  "LMT_SHORT_1",
		Symbol:         "ETHUSDT",
		Side:           model.SideShort,
		StrategyID:     "SLV3_TREND2H_S",
		EntryOrderType: "LIMIT",
		Qty:            decimal.NewFromFloat(2.0),
		LimitPrice:     decimal.NewFromFloat(50.0),
		SLPrice:        decimal.NewFromFloat(53.0),
		ATRAtEntry:     decimal.NewFromFloat(1.0),
		CreatedAt:      now,
	}); !ok || err != nil {
		t.Fatalf("SubmitLimitEntry ETHUSDT failed: ok=%v err=%v", ok, err)
	}
	b.HandleUserDataOrderUpdateDetailed(model.OrderTradeUpdateEvent{
		ClientOrderID: "LMT_SHORT_1", ExchangeOrderID: 1003, Symbol: "ETHUSDT",
		Status: model.StatusFilled, CumFilledQty: decimal.NewFromFloat(2.0),
		AvgPrice: decimal.NewFromFloat(50.0), HasFillMeta: true, IsMaker: true,
	})
	var ethSLCID string
	deadline = time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		mu.Lock()
		ethSLCID = slBySym["ETHUSDT"]
		mu.Unlock()
		if ethSLCID != "" {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	// Exit with avgPrice == 0: must NOT emit a synthetic 0-bps EXIT_SL log!
	b.HandleUserDataOrderUpdateDetailed(model.OrderTradeUpdateEvent{
		ClientOrderID: ethSLCID, Symbol: "ETHUSDT", Status: model.StatusFilled,
		CumFilledQty: decimal.NewFromFloat(2.0), AvgPrice: decimal.Zero,
	})

	b.Close()

	// Expect exactly 5 records:
	// 1) BTC ENTRY_MARKET (+10 bps, SLV2)
	// 2) BTC EXIT_SL (+20 bps, SLV2)
	// 3) SOL ENTRY_MARKET (-10 bps, SLV5)
	// 4) SOL EXIT_TRAILING (+20 bps, SLV5)
	// 5) ETH ENTRY_LIMIT (0 bps, SLV3) -- and NO exit record for ETH because avgPrice == 0
	if len(slLogs) != 5 {
		t.Fatalf("expected exactly 5 slippage records, got %d: %+v", len(slLogs), slLogs)
	}
	byKey := make(map[string]model.ExecutionSlippageRecord)
	for _, r := range slLogs {
		byKey[r.Symbol+"_"+r.Kind] = r
	}
	btcIn, ok := byKey["BTCUSDT_ENTRY_MARKET"]
	if !ok || btcIn.Sleeve != "SLV2" || btcIn.RefSource != "MID_BBO" || btcIn.ExecSide != "BUY" || !approxEqual(btcIn.SlippageBps, 10.0) {
		t.Fatalf("unexpected BTC ENTRY_MARKET slippage: %+v", btcIn)
	}
	btcOut, ok := byKey["BTCUSDT_EXIT_SL"]
	if !ok || btcOut.Sleeve != "SLV2" || btcOut.RefSource != "STOP_TRIGGER" || btcOut.ExecSide != "SELL" || !approxEqual(btcOut.SlippageBps, 20.0) {
		t.Fatalf("unexpected BTC EXIT_SL slippage: %+v", btcOut)
	}
	solIn, ok := byKey["SOLUSDT_ENTRY_MARKET"]
	if !ok || solIn.Sleeve != "SLV5" || solIn.RefSource != "MID_BBO" || solIn.ExecSide != "SELL" || !approxEqual(solIn.SlippageBps, -10.0) {
		t.Fatalf("unexpected SOL ENTRY_MARKET slippage: %+v", solIn)
	}
	solOut, ok := byKey["SOLUSDT_EXIT_TRAILING"]
	if !ok || solOut.Sleeve != "SLV5" || solOut.RefSource != "STOP_TRIGGER" || solOut.ExecSide != "BUY" || !approxEqual(solOut.SlippageBps, 20.0) {
		t.Fatalf("unexpected SOL EXIT_TRAILING slippage: %+v", solOut)
	}
	ethIn, ok := byKey["ETHUSDT_ENTRY_LIMIT"]
	if !ok || ethIn.Sleeve != "SLV3" || ethIn.RefSource != "LIMIT_PRICE" || ethIn.ExecSide != "SELL" || !approxEqual(ethIn.SlippageBps, 0.0) {
		t.Fatalf("unexpected ETH ENTRY_LIMIT slippage: %+v", ethIn)
	}
	if _, hasEthOut := byKey["ETHUSDT_EXIT_SL"]; hasEthOut {
		t.Fatalf("expected no EXIT_SL record when avgPrice == 0")
	}
}

func TestLiveBroker_LatchedPeakDrawdownKillSwitch(t *testing.T) {
	now := time.Now().UTC()
	b := NewBinanceLiveBroker(LiveBrokerConfig{
		MaxSlots:             6,
		AccountLeverage:      5.0,
		MaxDailyDrawdownPct:  -0.50,
		MaxWeeklyDrawdownPct: -0.50,
		MaxPeakDrawdownPct:   -0.15, // -15% from HWM
		EntryOrderType:       "MARKET",
	})

	var mu sync.Mutex
	var savedPeaks []decimal.Decimal
	var savedHits []bool
	b.OnPeakStateChangedFn = func(peakEquity decimal.Decimal, breakerTripped bool) {
		mu.Lock()
		savedPeaks = append(savedPeaks, peakEquity)
		savedHits = append(savedHits, breakerTripped)
		mu.Unlock()
	}

	// 1. Track peak up to $200
	b.HandleAccountUpdateEvent(model.AccountUpdateEvent{
		WalletBalance: decimal.NewFromFloat(200.0), AvailableBalance: decimal.NewFromFloat(200.0),
		EventTime: now, IsFullSnapshot: true,
	})
	if b.IsCircuitBreakerTripped() {
		t.Fatalf("expected breaker false at peak $200")
	}

	// 2. Mild pullback (-10% = $180): not breached
	b.HandleAccountUpdateEvent(model.AccountUpdateEvent{
		WalletBalance: decimal.NewFromFloat(180.0), AvailableBalance: decimal.NewFromFloat(180.0),
		EventTime: now.Add(time.Minute), IsFullSnapshot: true,
	})
	if b.IsCircuitBreakerTripped() || b.PeakBreakerTripped {
		t.Fatalf("expected -10%% pullback not to latch -15%% kill-switch")
	}

	// 3. Drawdown hits -15% ($170 from $200): kill-switch latches!
	b.HandleAccountUpdateEvent(model.AccountUpdateEvent{
		WalletBalance: decimal.NewFromFloat(170.0), AvailableBalance: decimal.NewFromFloat(170.0),
		EventTime: now.Add(2 * time.Minute), IsFullSnapshot: true,
	})
	if !b.PeakBreakerTripped || !b.IsCircuitBreakerTripped() {
		t.Fatalf("expected peak drawdown kill-switch to latch at -15%%")
	}

	// 4. Even if equity rebounds to $195 (-2.5% from peak), breaker MUST remain latched!
	b.HandleAccountUpdateEvent(model.AccountUpdateEvent{
		WalletBalance: decimal.NewFromFloat(195.0), AvailableBalance: decimal.NewFromFloat(195.0),
		EventTime: now.Add(3 * time.Minute), IsFullSnapshot: true,
	})
	if !b.PeakBreakerTripped || !b.IsCircuitBreakerTripped() {
		t.Fatalf("expected latched peak kill-switch NOT to auto-reset on equity rebound")
	}

	// 5. New entries must be blocked with clear error
	ok, err := b.ReserveEntryIntent(model.OrderIntent{
		ClientOrderID: "BLOCKED_PEAK_1", Symbol: "BTCUSDT", Side: model.SideLong,
		Qty: decimal.NewFromFloat(0.01), LimitPrice: decimal.NewFromFloat(50000),
		SLPrice: decimal.NewFromFloat(48000), CreatedAt: now.Add(3 * time.Minute),
	})
	if ok || err == nil || !strings.Contains(err.Error(), "peak drawdown kill-switch") {
		t.Fatalf("expected ReserveEntryIntent blocked by peak kill-switch, got ok=%v err=%v", ok, err)
	}

	b.Close()
	mu.Lock()
	defer mu.Unlock()
	if len(savedHits) < 2 || !savedHits[len(savedHits)-1] || !savedPeaks[len(savedPeaks)-1].Equal(decimal.NewFromFloat(200.0)) {
		t.Fatalf("expected OnPeakStateChangedFn persisted peak=200 & hit=true, got peaks=%v hits=%v", savedPeaks, savedHits)
	}
}

func TestLiveBroker_PeakStatePersistsFromDailyDDAndStaysMonotonic(t *testing.T) {
	b := NewBinanceLiveBroker(LiveBrokerConfig{
		MaxSlots:             6,
		AccountLeverage:      5.0,
		MaxDailyDrawdownPct:  -0.50,
		MaxWeeklyDrawdownPct: -0.50,
		MaxPeakDrawdownPct:   -0.15,
		EntryOrderType:       "MARKET",
	})

	var mu sync.Mutex
	type obs struct {
		peak decimal.Decimal
		hit  bool
	}
	var events []obs
	b.OnPeakStateChangedFn = func(peakEquity decimal.Decimal, breakerTripped bool) {
		time.Sleep(15 * time.Millisecond)
		mu.Lock()
		events = append(events, obs{peak: peakEquity, hit: breakerTripped})
		mu.Unlock()
	}

	b.Mu.Lock()
	b.SessionStartEquityUSDT = decimal.NewFromFloat(200.0)
	b.WalletBalanceUSDT = decimal.NewFromFloat(220.0)
	b.AvailableBalanceUSDT = decimal.NewFromFloat(220.0)
	b.PeakEffectiveEquityUSDT = decimal.NewFromFloat(200.0)
	b.Mu.Unlock()

	// Calling GetDailyTotalDrawdownPct raises peak from 200 -> 220 and MUST trigger OnPeakStateChangedFn.
	_ = b.GetDailyTotalDrawdownPct()

	// Immediately crash wallet to 180 (-18.18% from 220) and check IsCircuitBreakerTripped to latch kill-switch.
	b.Mu.Lock()
	b.WalletBalanceUSDT = decimal.NewFromFloat(180.0)
	b.AvailableBalanceUSDT = decimal.NewFromFloat(180.0)
	b.Mu.Unlock()
	if !b.IsCircuitBreakerTripped() || !b.PeakBreakerTripped {
		t.Fatalf("expected -18.18%% drawdown from peak 220 to latch peak breaker")
	}

	b.Close()
	mu.Lock()
	defer mu.Unlock()
	if len(events) == 0 {
		t.Fatalf("expected OnPeakStateChangedFn callbacks from GetDailyTotalDrawdownPct/IsCircuitBreakerTripped")
	}
	seenHit := false
	for i, ev := range events {
		if i > 0 && ev.peak.LessThan(events[i-1].peak) {
			t.Fatalf("observed non-monotonic peak regression at idx %d: %s < %s", i, ev.peak, events[i-1].peak)
		}
		if seenHit && !ev.hit {
			t.Fatalf("observed regressed breaker=false after breaker=true at idx %d", i)
		}
		if ev.hit {
			seenHit = true
		}
	}
	last := events[len(events)-1]
	if !last.peak.Equal(decimal.NewFromFloat(220.0)) || !last.hit {
		t.Fatalf("expected final persisted event peak=220 hit=true, got peak=%s hit=%v", last.peak, last.hit)
	}
}

func TestLiveBroker_DispatchReservedEntryAbortsWhenBreakerTripsAfterReservation(t *testing.T) {
	t.Run("peak_breaker_trips_between_reserve_and_dispatch", func(t *testing.T) {
		now := time.Now().UTC()
		b := NewBinanceLiveBroker(LiveBrokerConfig{
			MaxSlots:             6,
			AccountLeverage:      5.0,
			MaxAccountStaleness:  time.Minute,
			MaxDailyDrawdownPct:  -0.50,
			MaxWeeklyDrawdownPct: -0.50,
			MaxPeakDrawdownPct:   -0.15,
			EntryOrderType:       "MARKET",
		})
		defer b.Close()

		b.HandleAccountUpdate(decimal.NewFromFloat(200), decimal.Zero, decimal.NewFromFloat(200), nil, now)

		var placeCalls atomic.Int32
		b.PlaceMarketEntryWithResultFn = func(ctx context.Context, intent model.OrderIntent) (int64, decimal.Decimal, decimal.Decimal, model.OrderLifecycleStatus, error) {
			placeCalls.Add(1)
			return 1001, intent.LimitPrice, intent.Qty, model.StatusFilled, nil
		}

		intent := model.OrderIntent{
			ClientOrderID:  "BOT_ETHUSDT_LONG_1760000000_001",
			Symbol:         "ETHUSDT",
			Side:           model.SideLong,
			StrategyID:     "SLV2_CTA4H_L_100M",
			EntryOrderType: "MARKET",
			Qty:            decimal.NewFromFloat(0.1),
			LimitPrice:     decimal.NewFromFloat(2000),
			SLPrice:        decimal.NewFromFloat(1900),
		}
		reserved, err := b.ReserveEntryIntent(intent)
		if !reserved || err != nil {
			t.Fatalf("expected reservation to succeed at $200 equity, got reserved=%v err=%v", reserved, err)
		}

		// Equity falls from $200 peak to $160 (-20% <= -15% peak limit) before dispatch runs.
		b.HandleAccountUpdate(decimal.NewFromFloat(160), decimal.Zero, decimal.NewFromFloat(160), nil, now.Add(time.Second))

		accepted, dispErr := b.SubmitReservedEntry(intent)
		if accepted || dispErr == nil {
			t.Fatalf("expected SubmitReservedEntry to abort when peak breaker tripped after reservation, got accepted=%v err=%v", accepted, dispErr)
		}
		if placeCalls.Load() != 0 {
			t.Fatalf("expected 0 exchange place calls after breaker trip, got %d", placeCalls.Load())
		}
		if b.HasActiveOrderOrPosition("ETHUSDT") {
			t.Fatalf("expected aborted reservation for ETHUSDT to be rolled back cleanly")
		}
	})

	t.Run("breaker_trips_before_gtx_repeg_retry", func(t *testing.T) {
		now := time.Now().UTC()
		b := NewBinanceLiveBroker(LiveBrokerConfig{
			MaxSlots:              6,
			AccountLeverage:       5.0,
			MaxAccountStaleness:   time.Minute,
			MaxDailyDrawdownPct:   -0.50,
			MaxWeeklyDrawdownPct:  -0.50,
			MaxPeakDrawdownPct:    -0.15,
			EntryOrderType:        "LIMIT",
			MaxEntryRepegAttempts: 2,
			MaxEntryRepegDriftPct: 0.01,
		})
		defer b.Close()

		b.HandleAccountUpdate(decimal.NewFromFloat(200), decimal.Zero, decimal.NewFromFloat(200), nil, now)
		b.GetExchangeFilterFn = func(symbol string) (model.ExchangeFilter, bool) {
			return model.ExchangeFilter{
				TickSize:    decimal.NewFromFloat(0.01),
				StepSize:    decimal.NewFromFloat(0.1),
				MinNotional: decimal.NewFromFloat(5.0),
			}, true
		}
		b.GetBestQuoteFn = func(symbol string) (float64, float64, bool) {
			return 100.00, 100.05, true
		}

		var placeCalls atomic.Int32
		b.PlaceEntryFn = func(ctx context.Context, intent model.OrderIntent) (int64, error) {
			call := placeCalls.Add(1)
			if call == 1 {
				// While first GTX attempt fails with -5022, an account update breaches the -15% peak breaker.
				b.HandleAccountUpdate(decimal.NewFromFloat(160), decimal.Zero, decimal.NewFromFloat(160), nil, now.Add(2*time.Second))
				return 0, fmt.Errorf("Binance API Error (-5022): Post Only order will be rejected")
			}
			return 2002, nil
		}

		intent := model.OrderIntent{
			ClientOrderID:  "BOT_SOLUSDT_SHORT_1760000000_002",
			Symbol:         "SOLUSDT",
			Side:           model.SideShort,
			StrategyID:     "SLV3_TREND2H_S",
			EntryOrderType: "LIMIT",
			Qty:            decimal.NewFromFloat(1.0),
			LimitPrice:     decimal.NewFromFloat(100.05),
			SLPrice:        decimal.NewFromFloat(105.0),
		}
		reserved, err := b.ReserveEntryIntent(intent)
		if !reserved || err != nil {
			t.Fatalf("expected reservation to succeed, got reserved=%v err=%v", reserved, err)
		}

		accepted, dispErr := b.SubmitReservedEntry(intent)
		if accepted || dispErr == nil {
			t.Fatalf("expected GTX repeg retry to abort when breaker tripped, got accepted=%v err=%v", accepted, dispErr)
		}
		if placeCalls.Load() != 1 {
			t.Fatalf("expected exactly 1 place call (repeg retry aborted before dispatch), got %d", placeCalls.Load())
		}
		if b.HasActiveOrderOrPosition("SOLUSDT") {
			t.Fatalf("expected aborted repeg reservation for SOLUSDT to be rolled back cleanly")
		}
	})
}

func TestLiveBroker_RefreshAccountRejectsStaleOverlappingRESTAndWS(t *testing.T) {
	t.Run("overlapping_rest_older_completes_later", func(t *testing.T) {
		b := NewBinanceLiveBroker(LiveBrokerConfig{
			MaxSlots:             6,
			AccountLeverage:      5.0,
			MaxAccountStaleness:  time.Minute,
			MaxDailyDrawdownPct:  -0.50,
			MaxWeeklyDrawdownPct: -0.50,
		})
		defer b.Close()

		req1Started := make(chan struct{})
		releaseReq1 := make(chan struct{})
		var reqNum atomic.Int32

		b.FetchAccountFn = func(ctx context.Context) (decimal.Decimal, decimal.Decimal, decimal.Decimal, map[string]model.LivePosition, error) {
			n := reqNum.Add(1)
			if n == 1 {
				close(req1Started)
				<-releaseReq1
				return decimal.NewFromFloat(1000), decimal.Zero, decimal.NewFromFloat(1000), nil, nil
			}
			return decimal.NewFromFloat(900), decimal.Zero, decimal.NewFromFloat(900), nil, nil
		}

		errCh1 := make(chan error, 1)
		go func() {
			errCh1 <- b.RefreshAccount(context.Background())
		}()
		<-req1Started

		if err := b.RefreshAccount(context.Background()); err != nil {
			t.Fatalf("req2 RefreshAccount failed: %v", err)
		}
		b.Mu.Lock()
		tsAfterReq2 := b.LastAccountUpdateTime
		b.Mu.Unlock()

		// Let req1 return AFTER req2 completed (sleep slightly so req1's wall-clock finish time > tsAfterReq2).
		time.Sleep(15 * time.Millisecond)
		close(releaseReq1)
		if err := <-errCh1; err != nil {
			t.Fatalf("req1 RefreshAccount returned unexpected error: %v", err)
		}

		b.Mu.Lock()
		wallet := b.WalletBalanceUSDT
		avail := b.AvailableBalanceUSDT
		lastTS := b.LastAccountUpdateTime
		b.Mu.Unlock()

		if !wallet.Equal(decimal.NewFromFloat(900)) || !avail.Equal(decimal.NewFromFloat(900)) {
			t.Fatalf("expected req2 equity $900 preserved against stale req1 ($1000), got wallet=%s avail=%s", wallet, avail)
		}
		if !lastTS.Equal(tsAfterReq2) {
			t.Fatalf("expected LastAccountUpdateTime=%v preserved, got %v", tsAfterReq2, lastTS)
		}
	})

	t.Run("inflight_rest_superseded_by_ws_account_update", func(t *testing.T) {
		b := NewBinanceLiveBroker(LiveBrokerConfig{
			MaxSlots:             6,
			AccountLeverage:      5.0,
			MaxAccountStaleness:  time.Minute,
			MaxDailyDrawdownPct:  -0.50,
			MaxWeeklyDrawdownPct: -0.50,
		})
		defer b.Close()

		reqStarted := make(chan struct{})
		releaseReq := make(chan struct{})
		t0 := time.Now().UTC()

		// Seed initial ETHUSDT position matching REST in-flight view.
		b.HandleAccountUpdate(decimal.NewFromFloat(1000), decimal.Zero, decimal.NewFromFloat(950), map[string]model.LivePosition{
			"ETHUSDT": {Symbol: "ETHUSDT", Side: model.SideLong, Qty: decimal.NewFromFloat(1.0), EntryPrice: decimal.NewFromFloat(2000)},
		}, t0)

		var callN atomic.Int32
		b.FetchAccountFn = func(ctx context.Context) (decimal.Decimal, decimal.Decimal, decimal.Decimal, map[string]model.LivePosition, error) {
			if callN.Add(1) == 1 {
				close(reqStarted)
				<-releaseReq
				return decimal.NewFromFloat(1000), decimal.Zero, decimal.NewFromFloat(950), map[string]model.LivePosition{
					"ETHUSDT": {Symbol: "ETHUSDT", Side: model.SideLong, Qty: decimal.NewFromFloat(1.0), EntryPrice: decimal.NewFromFloat(2000)},
				}, nil
			}
			return decimal.NewFromFloat(900), decimal.Zero, decimal.NewFromFloat(900), nil, nil
		}

		errCh := make(chan error, 1)
		go func() {
			errCh <- b.RefreshAccount(context.Background())
		}()
		<-reqStarted

		// While REST is in-flight, WS delivers newer ACCOUNT_UPDATE closing ETHUSDT and updating wallet to $900.
		wsTime := time.Now().UTC().Add(20 * time.Millisecond)
		b.HandleAccountUpdateEvent(model.AccountUpdateEvent{
			WalletBalance: decimal.NewFromFloat(900),
			Positions: map[string]model.LivePosition{
				"ETHUSDT": {Symbol: "ETHUSDT", Side: model.SideLong, Qty: decimal.Zero},
			},
			EventTime:      wsTime,
			IsFullSnapshot: false,
		})

		close(releaseReq)
		if err := <-errCh; err != nil {
			t.Fatalf("RefreshAccount returned unexpected error: %v", err)
		}

		b.Mu.Lock()
		wallet := b.WalletBalanceUSDT
		ethQty := b.ActivePositions["ETHUSDT"]
		b.Mu.Unlock()

		if !wallet.Equal(decimal.NewFromFloat(900)) {
			t.Fatalf("expected WS wallet $900 preserved over stale REST ($1000), got %s", wallet)
		}
		if ethQty.GreaterThan(decimal.Zero) {
			t.Fatalf("expected ETHUSDT closed qty=0 from WS preserved, got %s", ethQty)
		}
	})
}

func TestDryRunBroker_ApplyFundingTickRecoversSkippedSettlementsWithDedup(t *testing.T) {
	openLong := func(t *testing.T, d *DryRunBroker, openAt time.Time) {
		t.Helper()
		ok, err := d.SubmitLimitEntry(model.OrderIntent{
			ClientOrderID:  "BOT_ETHUSDT_LONG_FUND_1",
			Symbol:         "ETHUSDT",
			Side:           model.SideLong,
			StrategyID:     "SLV2_CTA4H_L_100M",
			EntryOrderType: "MARKET",
			Qty:            decimal.NewFromFloat(1.0),
			LimitPrice:     decimal.NewFromFloat(1000.0),
			SLPrice:        decimal.NewFromFloat(900.0),
			CreatedAt:      openAt,
		})
		if !ok || err != nil {
			t.Fatalf("SubmitLimitEntry failed: ok=%v err=%v", ok, err)
		}
	}

	// Open at 01:00 UTC (epoch 0), 8h funding interval -> settlements at 08:00 (epoch 1) and 16:00 (epoch 2).
	// Qty=1.0, Mark=1000, Rate=+0.0001 -> $0.10 debit per settlement ($0.20 across 2 settlements).
	openAt := time.Date(2026, 12, 11, 1, 0, 0, 0, time.UTC)
	epoch1At := time.Date(2026, 12, 11, 8, 0, 5, 0, time.UTC)
	epoch2At := time.Date(2026, 12, 11, 16, 0, 5, 0, time.UTC)

	t.Run("continuous_two_settlements", func(t *testing.T) {
		d := NewDryRunBroker(decimal.NewFromFloat(1000), DryRunConfig{MaxSlots: 6, AccountLeverage: 5.0, EntryOrderType: "MARKET"})
		defer d.Close()
		openLong(t, d, openAt)

		d.ApplyFundingTick("ETHUSDT", 1000.0, 0.0001, epoch1At)
		d.ApplyFundingTick("ETHUSDT", 1000.0, 0.0001, epoch2At)

		d.Mu.Lock()
		paid := d.OpenPositions["ETHUSDT"].FundingPaid
		d.Mu.Unlock()
		if !paid.Equal(decimal.NewFromFloat(0.20)) {
			t.Fatalf("expected continuous two settlements debit $0.20, got %s", paid)
		}
	})

	t.Run("reconnect_skips_first_recovers_via_history_with_dedup", func(t *testing.T) {
		d := NewDryRunBroker(decimal.NewFromFloat(1000), DryRunConfig{MaxSlots: 6, AccountLeverage: 5.0, EntryOrderType: "MARKET"})
		defer d.Close()
		openLong(t, d, openAt)

		s1 := time.Date(2026, 12, 11, 8, 0, 0, 0, time.UTC)
		s2 := time.Date(2026, 12, 11, 16, 0, 0, 0, time.UTC)
		d.FetchFundingHistoryFn = func(symbol string, startUTC, endUTC time.Time) ([]FundingSettlementRecord, error) {
			return []FundingSettlementRecord{
				{FundingTime: s1, FundingRate: 0.0001, MarkPrice: 1000.0},
				{FundingTime: s1, FundingRate: 0.0001, MarkPrice: 1000.0}, // duplicate must be deduped
				{FundingTime: s2, FundingRate: 0.0001, MarkPrice: 1000.0},
			}, nil
		}

		// Jump straight to epoch 2 (skipping epoch 1 during WS outage), then duplicate ticks.
		d.ApplyFundingTick("ETHUSDT", 1000.0, 0.0001, epoch2At)
		d.ApplyFundingTick("ETHUSDT", 1000.0, 0.0001, epoch2At.Add(10*time.Second))
		_ = d.ReconcileFundingHistory("ETHUSDT", []FundingSettlementRecord{
			{FundingTime: s1, FundingRate: 0.0001, MarkPrice: 1000.0},
			{FundingTime: s2, FundingRate: 0.0001, MarkPrice: 1000.0},
		}, 1000.0, epoch2At)

		d.Mu.Lock()
		paid := d.OpenPositions["ETHUSDT"].FundingPaid
		d.Mu.Unlock()
		if !paid.Equal(decimal.NewFromFloat(0.20)) {
			t.Fatalf("expected recovered funding debit $0.20 with zero duplication, got %s", paid)
		}
	})

	t.Run("offline_fallback_without_history_recovers_missed_epochs", func(t *testing.T) {
		d := NewDryRunBroker(decimal.NewFromFloat(1000), DryRunConfig{MaxSlots: 6, AccountLeverage: 5.0, EntryOrderType: "MARKET"})
		defer d.Close()
		openLong(t, d, openAt)

		d.ApplyFundingTick("ETHUSDT", 1000.0, 0.0001, epoch2At)
		d.ApplyFundingTick("ETHUSDT", 1000.0, 0.0001, epoch2At.Add(30*time.Second))

		d.Mu.Lock()
		paid := d.OpenPositions["ETHUSDT"].FundingPaid
		d.Mu.Unlock()
		if !paid.Equal(decimal.NewFromFloat(0.20)) {
			t.Fatalf("expected offline fallback recovery debit $0.20, got %s", paid)
		}
	})
}

func TestLiveBroker_RiskStateRecoveryFailed_FailClosedBlocksEntriesKeepsProtection(t *testing.T) {
	b := NewBinanceLiveBroker(LiveBrokerConfig{
		MaxSlots:             3,
		MaxDailyDrawdownPct:  -0.03,
		MaxWeeklyDrawdownPct: -0.05,
		MaxPeakDrawdownPct:   -0.10,
		MaxAccountStaleness:  time.Minute,
		AccountLeverage:      8.0,
		TakerFeeRate:         0.0005,
	})
	defer b.Close()

	now := time.Now().UTC()
	var canceledOrders []string
	var placeCalls atomic.Int32
	var placedSLSym string
	var placedSLQty decimal.Decimal

	b.CancelOrderFn = func(ctx context.Context, symbol string, exchangeOrderID int64, clientOrderID string) error {
		canceledOrders = append(canceledOrders, clientOrderID)
		return nil
	}
	b.PlaceEntryFn = func(ctx context.Context, intent model.OrderIntent) (int64, error) {
		placeCalls.Add(1)
		return 1001, nil
	}
	b.PlaceMarketEntryWithResultFn = func(ctx context.Context, intent model.OrderIntent) (int64, decimal.Decimal, decimal.Decimal, model.OrderLifecycleStatus, error) {
		placeCalls.Add(1)
		return 1002, intent.LimitPrice, intent.Qty, model.StatusFilled, nil
	}
	b.PlaceAlgoOrderFn = func(ctx context.Context, symbol string, side model.Side, orderType string, qty, triggerPrice decimal.Decimal, clientAlgoID string) (int64, error) {
		placedSLSym = symbol
		placedSLQty = qty
		return 8801, nil
	}
	b.FetchAccountFn = func(ctx context.Context) (decimal.Decimal, decimal.Decimal, decimal.Decimal, map[string]model.LivePosition, error) {
		return decimal.NewFromFloat(190), decimal.Zero, decimal.NewFromFloat(180), map[string]model.LivePosition{
			"ETHUSDT": {
				Symbol:     "ETHUSDT",
				Side:       model.SideLong,
				Qty:        decimal.NewFromFloat(0.25),
				EntryPrice: decimal.NewFromFloat(2000),
			},
		}, nil
	}

	// Seed an existing unprotected open position and a pending entry order before recovery failure triggers.
	b.Mu.Lock()
	b.ActivePositions["ETHUSDT"] = decimal.NewFromFloat(0.25)
	b.InitialQtys["ETHUSDT"] = decimal.NewFromFloat(0.25)
	b.PositionSides["ETHUSDT"] = model.SideLong
	b.PositionStrategyIDs["ETHUSDT"] = "SLV2_CTA4H_L_100M"
	b.PositionEntryPrices["ETHUSDT"] = decimal.NewFromFloat(2000)
	b.PositionOpenTimes["ETHUSDT"] = now.Add(-10 * time.Minute)
	b.Protections["ETHUSDT"] = &model.LivePositionProtection{
		Symbol:     "ETHUSDT",
		Side:       model.SideLong,
		SLPrice:    decimal.NewFromFloat(1920),
		SLStatus:   model.ProtectionFailed,
		InitialQty: decimal.NewFromFloat(0.25),
	}
	b.OrdersByClient["PENDING_ENTRY_1"] = &model.LiveOrderRecord{
		ClientOrderID:   "PENDING_ENTRY_1",
		ExchangeOrderID: 5001,
		Symbol:          "BTCUSDT",
		Side:            model.SideLong,
		IsEntry:         true,
		Status:          model.StatusNew,
	}
	b.Mu.Unlock()

	b.LatchRiskStateRecoveryFailure("daily_state: db offline")
	if !b.IsRiskStateRecoveryFailed() || !b.IsCircuitBreakerTripped() {
		t.Fatalf("expected latched risk recovery failure to trip IsCircuitBreakerTripped")
	}

	// RefreshAccount must still update balance & active positions WITHOUT fabricating SessionStartEquityUSDT or unlatching.
	if err := b.RefreshAccount(context.Background()); err != nil {
		t.Fatalf("RefreshAccount failed: %v", err)
	}
	b.Mu.Lock()
	wallet := b.WalletBalanceUSDT
	startEq := b.SessionStartEquityUSDT
	weekStartEq := b.WeekStartEquityUSDT
	lastUpd := b.LastAccountUpdateTime
	b.Mu.Unlock()
	if !wallet.Equal(decimal.NewFromFloat(190)) || lastUpd.IsZero() {
		t.Fatalf("expected RefreshAccount to update wallet=$190 and LastAccountUpdateTime, got wallet=%s upd=%v", wallet, lastUpd)
	}
	if !startEq.IsZero() || !weekStartEq.IsZero() {
		t.Fatalf("expected SessionStartEquityUSDT & WeekStartEquityUSDT NOT fabricated while recovery failed, got daily=%s weekly=%s", startEq, weekStartEq)
	}
	if !b.IsRiskStateRecoveryFailed() || !b.IsCircuitBreakerTripped() {
		t.Fatalf("expected recovery failure latch to survive RefreshAccount")
	}
	if len(canceledOrders) != 1 || canceledOrders[0] != "PENDING_ENTRY_1" {
		t.Fatalf("expected pending entry order canceled when recovery failed, got %v", canceledOrders)
	}

	// New reservations must fail closed.
	okRes, errRes := b.ReserveEntryIntent(model.OrderIntent{
		ClientOrderID:  "BOT_NEW_ENTRY_1",
		Symbol:         "SOLUSDT",
		Side:           model.SideShort,
		StrategyID:     "SLV3_TREND2H_S",
		EntryOrderType: "LIMIT",
		Qty:            decimal.NewFromFloat(1),
		LimitPrice:     decimal.NewFromFloat(100),
		SLPrice:        decimal.NewFromFloat(105),
		CreatedAt:      now,
	})
	if okRes || errRes == nil || !strings.Contains(errRes.Error(), "risk state recovery failed") {
		t.Fatalf("expected ReserveEntryIntent rejected fail-closed, ok=%v err=%v", okRes, errRes)
	}

	// Even a pre-reserved entry reaching SubmitLimitEntry must abort & roll back before exchange dispatch.
	b.Mu.Lock()
	b.OrdersByClient["PRE_RESERVED_1"] = &model.LiveOrderRecord{
		ClientOrderID: "PRE_RESERVED_1",
		Symbol:        "AVAXUSDT",
		Side:          model.SideShort,
		IsEntry:       true,
		Status:        model.StatusPendingNew,
	}
	b.PositionClientOrderIDs["AVAXUSDT"] = "PRE_RESERVED_1"
	b.PositionStrategyIDs["AVAXUSDT"] = "SLV3_TREND2H_S"
	b.Mu.Unlock()

	okSub, errSub := b.SubmitReservedEntry(model.OrderIntent{
		ClientOrderID:  "PRE_RESERVED_1",
		Symbol:         "AVAXUSDT",
		Side:           model.SideShort,
		StrategyID:     "SLV3_TREND2H_S",
		EntryOrderType: "LIMIT",
		Qty:            decimal.NewFromFloat(1),
		LimitPrice:     decimal.NewFromFloat(30),
		SLPrice:        decimal.NewFromFloat(32),
	})
	if okSub || errSub == nil || !strings.Contains(errSub.Error(), "aborted before dispatch") || placeCalls.Load() != 0 {
		t.Fatalf("expected pre-reserved SubmitReservedEntry aborted fail-closed with 0 exchange calls, ok=%v err=%v calls=%d", okSub, errSub, placeCalls.Load())
	}
	b.Mu.Lock()
	_, stillReserved := b.OrdersByClient["PRE_RESERVED_1"]
	b.Mu.Unlock()
	if stillReserved {
		t.Fatalf("expected rolled back PRE_RESERVED_1 order record to be removed")
	}

	// Protection repair for existing open positions must keep working.
	b.RepairFailedProtections(now.Add(2 * time.Second))
	if placedSLSym != "ETHUSDT" || !placedSLQty.Equal(decimal.NewFromFloat(0.25)) {
		t.Fatalf("expected RepairFailedProtections to arm SL on ETHUSDT while entries halted, got sym=%s qty=%s", placedSLSym, placedSLQty)
	}
}

func TestDryRunBroker_RiskStateRecoveryFailed_FailClosedBlocksEntries(t *testing.T) {
	d := NewDryRunBroker(decimal.NewFromFloat(500), DryRunConfig{
		MaxSlots:             3,
		MaxDailyDrawdownPct:  -0.05,
		MaxWeeklyDrawdownPct: -0.10,
		EntryOrderType:       "LIMIT",
	})
	defer d.Close()

	t0 := time.Date(2026, 12, 12, 23, 59, 0, 0, time.UTC)
	d.Mu.Lock()
	d.SessionDayEpochUTC = t0.Unix() / 86400
	d.WeekStartEpochDayUTC = protection.UTCWeekStartEpochDay(t0)
	d.PendingOrders["ETHUSDT"] = &VirtualPendingOrder{
		Intent: model.OrderIntent{
			ClientOrderID: "DRY_PEND_1",
			Symbol:        "ETHUSDT",
			Side:          model.SideLong,
			StrategyID:    "SLV2_CTA4H_L_100M",
			Qty:           decimal.NewFromFloat(0.1),
			LimitPrice:    decimal.NewFromFloat(2000),
			SLPrice:       decimal.NewFromFloat(1900),
			CreatedAt:     t0,
		},
	}
	d.Mu.Unlock()

	d.LatchRiskStateRecoveryFailure("dryrun_daily_state: db corrupted")
	if !d.IsRiskStateRecoveryFailed() || !d.IsCircuitBreakerTripped() {
		t.Fatalf("expected DryRunBroker risk recovery latch to trip IsCircuitBreakerTripped")
	}

	// Advance across day & week boundary (Sunday -> Monday UTC): latch must NOT reset, pending order must cancel.
	nextWeek := t0.Add(48 * time.Hour)
	d.OnRealtimeTick("ETHUSDT", 1999.5, 2000.5, 2000, 0, 0, false, nextWeek)

	d.Mu.Lock()
	pendingCount := len(d.PendingOrders)
	sessDay := d.SessionDayEpochUTC
	d.Mu.Unlock()
	if pendingCount != 0 {
		t.Fatalf("expected pending orders canceled when recovery failed, got %d", pendingCount)
	}
	if sessDay != t0.Unix()/86400 {
		t.Fatalf("expected SessionDayEpochUTC not reset while recovery failed")
	}
	if !d.IsCircuitBreakerTripped() {
		t.Fatalf("expected IsCircuitBreakerTripped to stay true across day/week rollover")
	}

	ok, err := d.SubmitLimitEntry(model.OrderIntent{
		ClientOrderID:  "DRY_NEW_1",
		Symbol:         "BTCUSDT",
		Side:           model.SideLong,
		StrategyID:     "SLV2_CTA4H_L_100M",
		EntryOrderType: "MARKET",
		Qty:            decimal.NewFromFloat(0.01),
		LimitPrice:     decimal.NewFromFloat(50000),
		SLPrice:        decimal.NewFromFloat(48000),
		CreatedAt:      nextWeek,
	})
	if ok || err == nil || !strings.Contains(err.Error(), "risk state recovery failed") {
		t.Fatalf("expected SubmitLimitEntry blocked fail-closed, ok=%v err=%v", ok, err)
	}
}

func TestLiveBroker_BaseEntryFillTime_WSOrderingAndSLV5Standby(t *testing.T) {
	newBroker := func() *BinanceLiveBroker {
		b := NewBinanceLiveBroker(LiveBrokerConfig{
			MaxSlots:            3,
			MaxAccountStaleness: time.Minute,
			AccountLeverage:     8.0,
			TakerFeeRate:        0.0005,
			MakerFeeRate:        0.0002,
		})
		b.PlaceAlgoOrderFn = func(ctx context.Context, symbol string, side model.Side, orderType string, qty, triggerPrice decimal.Decimal, clientAlgoID string) (int64, error) {
			return 6001, nil
		}
		b.Mu.Lock()
		b.LastAccountUpdateTime = time.Now().UTC()
		b.WalletBalanceUSDT = decimal.NewFromFloat(1000)
		b.AvailableBalanceUSDT = decimal.NewFromFloat(1000)
		b.Mu.Unlock()
		return b
	}

	slv5Cfg := strategy.DuoSleeveConfig{
		Enabled:             true,
		StandbyMaxBaseSlots: 1,
		StandbyMinIdle:      18 * time.Hour,
	}

	reserveSLV3 := func(t *testing.T, b *BinanceLiveBroker, clID, stratID string, createdAt time.Time) {
		t.Helper()
		ok, err := b.ReserveEntryIntent(model.OrderIntent{
			ClientOrderID:  clID,
			Symbol:         "ETHUSDT",
			Side:           model.SideShort,
			StrategyID:     stratID,
			EntryOrderType: "LIMIT",
			Qty:            decimal.NewFromFloat(1.0),
			LimitPrice:     decimal.NewFromFloat(2000),
			SLPrice:        decimal.NewFromFloat(2100),
			CreatedAt:      createdAt,
		})
		if !ok || err != nil {
			t.Fatalf("ReserveEntryIntent failed: ok=%v err=%v", ok, err)
		}
	}

	t.Run("FILLED_then_ACCOUNT_UPDATE", func(t *testing.T) {
		b := newBroker()
		defer b.Close()
		tFill := time.Now().UTC().Add(-time.Minute)
		reserveSLV3(t, b, "BOT_ORD_1", strategy.StrategyIDSLV3Trend2hShort, tFill)

		b.HandleUserDataOrderUpdateDetailed(model.OrderTradeUpdateEvent{
			ClientOrderID:   "BOT_ORD_1",
			ExchangeOrderID: 101,
			Symbol:          "ETHUSDT",
			Status:          model.StatusFilled,
			CumFilledQty:    decimal.NewFromFloat(1.0),
			AvgPrice:        decimal.NewFromFloat(2000),
			HasFillMeta:     true,
		})
		b.HandleAccountUpdateEvent(model.AccountUpdateEvent{
			WalletBalance:    decimal.NewFromFloat(1000),
			AvailableBalance: decimal.NewFromFloat(750),
			EventTime:        tFill.Add(50 * time.Millisecond),
			Positions: map[string]model.LivePosition{
				"ETHUSDT": {Symbol: "ETHUSDT", Side: model.SideShort, Qty: decimal.NewFromFloat(1.0), EntryPrice: decimal.NewFromFloat(2000)},
			},
		})

		lastFill := b.GetLastBaseEntryFillTime()
		if lastFill.IsZero() {
			t.Fatalf("expected LastBaseEntryFillTime stamped on FILLED -> ACCOUNT_UPDATE")
		}
		allowed, reason := strategy.CanEvaluateStandbySleeve(slv5Cfg, 0, lastFill, lastFill.Add(time.Hour))
		if allowed || reason != "STANDBY_IDLE_WINDOW_NOT_MET" {
			t.Fatalf("expected SLV5 standby blocked after 1h idle, allowed=%v reason=%s", allowed, reason)
		}
	})

	t.Run("ACCOUNT_UPDATE_then_FILLED", func(t *testing.T) {
		b := newBroker()
		defer b.Close()
		tFill := time.Now().UTC().Add(-2 * time.Second).Truncate(time.Millisecond)
		reserveSLV3(t, b, "BOT_ORD_2", strategy.StrategyIDSLV3Trend2hShort, tFill)

		// ACCOUNT_UPDATE arrives BEFORE ORDER_TRADE_UPDATE(FILLED), pre-populating PositionOpenTimes["ETHUSDT"].
		b.HandleAccountUpdateEvent(model.AccountUpdateEvent{
			WalletBalance:    decimal.NewFromFloat(1000),
			AvailableBalance: decimal.NewFromFloat(750),
			EventTime:        tFill,
			Positions: map[string]model.LivePosition{
				"ETHUSDT": {Symbol: "ETHUSDT", Side: model.SideShort, Qty: decimal.NewFromFloat(1.0), EntryPrice: decimal.NewFromFloat(2000)},
			},
		})
		b.HandleUserDataOrderUpdateDetailed(model.OrderTradeUpdateEvent{
			ClientOrderID:   "BOT_ORD_2",
			ExchangeOrderID: 102,
			Symbol:          "ETHUSDT",
			Status:          model.StatusFilled,
			CumFilledQty:    decimal.NewFromFloat(1.0),
			AvgPrice:        decimal.NewFromFloat(2000),
			HasFillMeta:     true,
		})

		lastFill := b.GetLastBaseEntryFillTime()
		if !lastFill.Equal(tFill) {
			t.Fatalf("expected LastBaseEntryFillTime=%v even when ACCOUNT_UPDATE precedes FILLED, got %v", tFill, lastFill)
		}
		allowed, reason := strategy.CanEvaluateStandbySleeve(slv5Cfg, 0, lastFill, tFill.Add(time.Hour))
		if allowed || reason != "STANDBY_IDLE_WINDOW_NOT_MET" {
			t.Fatalf("expected SLV5 standby blocked 1h later, allowed=%v reason=%s", allowed, reason)
		}
	})

	t.Run("ACCOUNT_UPDATE_zero_event_time_then_FILLED", func(t *testing.T) {
		b := newBroker()
		defer b.Close()
		tFill := time.Now().UTC().Add(-2 * time.Second)
		reserveSLV3(t, b, "BOT_ORD_3", strategy.StrategyIDSLV3Trend2hShort, tFill)

		b.HandleAccountUpdateEvent(model.AccountUpdateEvent{
			WalletBalance:    decimal.NewFromFloat(1000),
			AvailableBalance: decimal.NewFromFloat(750),
			EventTime:        time.Time{},
			Positions: map[string]model.LivePosition{
				"ETHUSDT": {Symbol: "ETHUSDT", Side: model.SideShort, Qty: decimal.NewFromFloat(1.0), EntryPrice: decimal.NewFromFloat(2000)},
			},
		})
		b.HandleUserDataOrderUpdateDetailed(model.OrderTradeUpdateEvent{
			ClientOrderID:   "BOT_ORD_3",
			ExchangeOrderID: 103,
			Symbol:          "ETHUSDT",
			Status:          model.StatusFilled,
			CumFilledQty:    decimal.NewFromFloat(1.0),
			AvgPrice:        decimal.NewFromFloat(2000),
			HasFillMeta:     true,
		})

		lastFill := b.GetLastBaseEntryFillTime()
		if lastFill.IsZero() {
			t.Fatalf("expected zero EventTime repaired to non-zero fill time")
		}
		allowed, reason := strategy.CanEvaluateStandbySleeve(slv5Cfg, 0, lastFill, lastFill.Add(time.Hour))
		if allowed || reason != "STANDBY_IDLE_WINDOW_NOT_MET" {
			t.Fatalf("expected SLV5 standby blocked 1h later, allowed=%v reason=%s", allowed, reason)
		}
	})

	t.Run("partial_fill_idempotency", func(t *testing.T) {
		b := newBroker()
		defer b.Close()
		tOpen := time.Date(2026, 12, 12, 10, 0, 0, 0, time.UTC)
		rec := &model.LiveOrderRecord{
			ClientOrderID:   "BOT_ORD_PARTIAL",
			ExchangeOrderID: 104,
			Symbol:          "ETHUSDT",
			Side:            model.SideShort,
			StrategyID:      strategy.StrategyIDSLV3Trend2hShort,
			TargetQty:       decimal.NewFromFloat(2.0),
			SLPrice:         decimal.NewFromFloat(2100),
			IsEntry:         true,
		}

		b.Mu.Lock()
		b.applyEntryFillLocked(rec, decimal.NewFromFloat(1.0), decimal.NewFromFloat(2000), tOpen)
		firstFill := b.LastBaseEntryFillTime
		// Second partial fill at a later timestamp must NOT advance LastBaseEntryFillTime past initial PositionOpenTimes.
		b.applyEntryFillLocked(rec, decimal.NewFromFloat(2.0), decimal.NewFromFloat(2001), tOpen.Add(3*time.Minute))
		secondFill := b.LastBaseEntryFillTime
		b.Mu.Unlock()

		if !firstFill.Equal(tOpen) || !secondFill.Equal(tOpen) {
			t.Fatalf("expected LastBaseEntryFillTime anchored to first open=%v across partial fills, got first=%v second=%v", tOpen, firstFill, secondFill)
		}
	})

	t.Run("SLV5_fill_does_not_stamp_base_fill_time", func(t *testing.T) {
		b := newBroker()
		defer b.Close()
		tFill := time.Now().UTC().Add(-2 * time.Second).Truncate(time.Millisecond)
		reserveSLV3(t, b, "BOT_ORD_SLV5", strategy.StrategyIDSLV5Pullback1hShort, tFill)

		b.HandleAccountUpdateEvent(model.AccountUpdateEvent{
			WalletBalance:    decimal.NewFromFloat(1000),
			AvailableBalance: decimal.NewFromFloat(750),
			EventTime:        tFill,
			Positions: map[string]model.LivePosition{
				"ETHUSDT": {Symbol: "ETHUSDT", Side: model.SideShort, Qty: decimal.NewFromFloat(1.0), EntryPrice: decimal.NewFromFloat(2000)},
			},
		})
		b.HandleUserDataOrderUpdateDetailed(model.OrderTradeUpdateEvent{
			ClientOrderID:   "BOT_ORD_SLV5",
			ExchangeOrderID: 105,
			Symbol:          "ETHUSDT",
			Status:          model.StatusFilled,
			CumFilledQty:    decimal.NewFromFloat(1.0),
			AvgPrice:        decimal.NewFromFloat(2000),
			HasFillMeta:     true,
		})

		if !b.GetLastBaseEntryFillTime().IsZero() {
			t.Fatalf("expected SLV5 standby fill NOT to stamp LastBaseEntryFillTime, got %v", b.GetLastBaseEntryFillTime())
		}
	})
}

func TestLiveBroker_CheckMaxHoldingTimeouts_CaseInsensitiveStrategyID(t *testing.T) {
	b := NewBinanceLiveBroker(LiveBrokerConfig{
		MaxSlots:           3,
		AccountLeverage:    5.0,
		MaxHoldingDuration: 168 * time.Hour,
		StrategyExitProfiles: map[string]protection.StrategyExitProfile{
			strategy.StrategyIDSLV5Pullback1hShort: {
				HasOverride:        true,
				MaxHoldingDuration: 48 * time.Hour,
			},
		},
	})
	defer b.Close()

	now := time.Now().UTC()
	var closedSym string
	var closedReason string
	b.EmergencyMarketCloseFn = func(ctx context.Context, symbol string, positionSide model.Side, qty decimal.Decimal, reason string) error {
		closedSym = symbol
		closedReason = reason
		return nil
	}

	b.Mu.Lock()
	b.ActivePositions["SOLUSDT"] = decimal.NewFromFloat(2.0)
	b.PositionSides["SOLUSDT"] = model.SideShort
	b.PositionEntryPrices["SOLUSDT"] = decimal.NewFromFloat(100.0)
	b.PositionStrategyIDs["SOLUSDT"] = "slv5_pullback1h_s"
	b.PositionOpenTimes["SOLUSDT"] = now.Add(-49 * time.Hour)
	b.Mu.Unlock()

	b.CheckMaxHoldingTimeouts(now)
	waitLiveBrokerAsync(b)
	if closedSym != "SOLUSDT" || closedReason == "" {
		t.Fatalf("expected 49h-old lowercase slv5_pullback1h_s position to trigger 48h max holding exit, got sym=%q reason=%q", closedSym, closedReason)
	}
}

func TestDryRunBroker_StrategyTrailingAndCloseByStrategy(t *testing.T) {
	d := NewDryRunBroker(decimal.NewFromInt(200), DryRunConfig{
		AccountLeverage: 5.0,
		MakerFeeRate:    0.0002,
		TakerFeeRate:    0.0005,
		SlippageRate:    0.0002,
	})
	defer d.Close()

	d.GetExchangeFilterFn = func(sym string) (model.ExchangeFilter, bool) {
		return model.ExchangeFilter{TickSize: decimal.NewFromFloat(0.01)}, true
	}

	var cooldownStrat, cooldownReason string
	d.OnStrategyCooldownRecordedFn = func(symbol, strategyID string, closedAt time.Time, exitReason string) {
		cooldownStrat = strategyID
		cooldownReason = exitReason
	}

	now := time.Now().UTC()
	d.RestoreOpenPosition(&VirtualOpenPosition{
		ClientOrderID:  "SLV6_CID_1",
		Symbol:         "XRPUSDT",
		Side:           model.SideLong,
		StrategyID:     strategy.StrategyIDSLV6H8TrendLong,
		Qty:            decimal.NewFromInt(10),
		InitialQty:     decimal.NewFromInt(10),
		EntryPrice:     decimal.NewFromFloat(1.00),
		CurrentSLPrice: decimal.NewFromFloat(0.92),
		InitialSLPrice: decimal.NewFromFloat(0.92),
		LastMarkPrice:  decimal.NewFromFloat(1.15),
		OpenTime:       now.Add(-8 * time.Hour),
	})

	// Strategy mismatch must be rejected
	if d.UpdateStrategyTrailingSL("XRPUSDT", strategy.StrategyIDSLV2CTA4hLong, decimal.NewFromFloat(1.02), decimal.NewFromFloat(1.15)) {
		t.Fatalf("expected strategy mismatch to reject trailing SL update")
	}
	if d.ClosePositionByStrategy("XRPUSDT", strategy.StrategyIDSLV2CTA4hLong, "H8_DONCH10_EXIT", decimal.NewFromFloat(1.15), now) {
		t.Fatalf("expected strategy mismatch to reject close")
	}

	// Non-monotonic SL rejected
	if d.UpdateStrategyTrailingSL("XRPUSDT", strategy.StrategyIDSLV6H8TrendLong, decimal.NewFromFloat(0.90), decimal.NewFromFloat(1.15)) {
		t.Fatalf("expected looser SL to be rejected")
	}
	// Mark-crossing SL rejected
	if d.UpdateStrategyTrailingSL("XRPUSDT", strategy.StrategyIDSLV6H8TrendLong, decimal.NewFromFloat(1.16), decimal.NewFromFloat(1.15)) {
		t.Fatalf("expected SL >= mark to be rejected")
	}

	// Valid tightening above entry promotes ProtectionTier to 3 and IsBreakEvenMoved=true
	if !d.UpdateStrategyTrailingSL("XRPUSDT", strategy.StrategyIDSLV6H8TrendLong, decimal.NewFromFloat(1.034), decimal.NewFromFloat(1.15)) {
		t.Fatalf("expected valid SLV6 trailing SL update to succeed")
	}
	d.Mu.Lock()
	pos := d.OpenPositions["XRPUSDT"]
	if !pos.CurrentSLPrice.Equal(decimal.NewFromFloat(1.03)) || pos.ProtectionTier != 3 || !pos.IsBreakEvenMoved {
		d.Mu.Unlock()
		t.Fatalf("expected quantized SL=1.03 tier=3 BE=true, got %+v", pos)
	}
	d.Mu.Unlock()

	if !d.ClosePositionByStrategy("XRPUSDT", strategy.StrategyIDSLV6H8TrendLong, "H8_DONCH10_EXIT", decimal.NewFromFloat(1.15), now) {
		t.Fatalf("expected ClosePositionByStrategy to close XRPUSDT")
	}
	if cooldownStrat != strategy.StrategyIDSLV6H8TrendLong || cooldownReason != "H8_DONCH10_EXIT" {
		t.Fatalf("expected cooldown callback for H8_DONCH10_EXIT, got strat=%q reason=%q", cooldownStrat, cooldownReason)
	}
}

func TestLiveBroker_StrategyTrailingAndCloseByStrategy(t *testing.T) {
	b := NewBinanceLiveBroker(LiveBrokerConfig{MaxSlots: 3, AccountLeverage: 5.0})
	defer b.Close()

	b.GetExchangeFilterFn = func(sym string) (model.ExchangeFilter, bool) {
		return model.ExchangeFilter{TickSize: decimal.NewFromFloat(0.01)}, true
	}

	replacedCh := make(chan decimal.Decimal, 1)
	b.PlaceAlgoOrderFn = func(ctx context.Context, symbol string, side model.Side, orderType string, qty, stopPrice decimal.Decimal, clientAlgoID string) (int64, error) {
		replacedCh <- stopPrice
		return 777, nil
	}
	b.CancelAlgoOrderFn = func(ctx context.Context, symbol string, algoID int64) error {
		return nil
	}
	closedCh := make(chan string, 1)
	b.EmergencyMarketCloseFn = func(ctx context.Context, symbol string, positionSide model.Side, qty decimal.Decimal, reason string) error {
		closedCh <- reason
		return nil
	}

	b.Mu.Lock()
	b.ActivePositions["SOLUSDT"] = decimal.NewFromFloat(2.0)
	b.PositionSides["SOLUSDT"] = model.SideLong
	b.PositionEntryPrices["SOLUSDT"] = decimal.NewFromFloat(100.0)
	b.PositionStrategyIDs["SOLUSDT"] = strategy.StrategyIDSLV6H8TrendLong
	b.LastMarkPrices["SOLUSDT"] = decimal.NewFromFloat(115.0)
	b.Protections["SOLUSDT"] = &model.LivePositionProtection{
		Symbol:       "SOLUSDT",
		Side:         model.SideLong,
		SLOrderID:    111,
		SLPrice:      decimal.NewFromFloat(95.0),
		SLStatus:     model.ProtectionAcked,
		ProtectedQty: decimal.NewFromFloat(2.0),
	}
	b.Mu.Unlock()

	if b.UpdateStrategyTrailingSL("SOLUSDT", strategy.StrategyIDSLV2CTA4hLong, decimal.NewFromFloat(102.0), decimal.NewFromFloat(115.0)) {
		t.Fatalf("expected strategy mismatch to reject live trailing update")
	}
	if b.UpdateStrategyTrailingSL("SOLUSDT", strategy.StrategyIDSLV6H8TrendLong, decimal.NewFromFloat(115.5), decimal.NewFromFloat(115.0)) {
		t.Fatalf("expected live mark-crossing trailing SL to be rejected")
	}
	if !b.UpdateStrategyTrailingSL("SOLUSDT", strategy.StrategyIDSLV6H8TrendLong, decimal.NewFromFloat(104.29), decimal.NewFromFloat(115.0)) {
		t.Fatalf("expected valid live SLV6 trailing SL update")
	}

	select {
	case sl := <-replacedCh:
		if !sl.Equal(decimal.NewFromFloat(104.29)) {
			t.Fatalf("expected replaced SL 104.29, got %s", sl)
		}
	case <-time.After(2 * time.Second):
		t.Fatalf("timed out waiting for async SL replacement")
	}

	// Wait until AlgoUpdateInFlight clears
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		b.Mu.Lock()
		inFlight := b.AlgoUpdateInFlight["SOLUSDT"]
		tier := b.ProtectionTiers["SOLUSDT"]
		b.Mu.Unlock()
		if !inFlight && tier == 3 {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}

	if !b.ClosePositionByStrategy("SOLUSDT", strategy.StrategyIDSLV6H8TrendLong, "H8_EMA50_EXIT", decimal.NewFromFloat(115.0), time.Now().UTC()) {
		t.Fatalf("expected live ClosePositionByStrategy to dispatch")
	}
	select {
	case reason := <-closedCh:
		if reason != "H8_EMA50_EXIT" {
			t.Fatalf("expected close reason H8_EMA50_EXIT, got %q", reason)
		}
	case <-time.After(2 * time.Second):
		t.Fatalf("timed out waiting for async emergency close")
	}
}

func waitLiveBrokerAsync(b *BinanceLiveBroker) {
	b.asyncWg.Wait()
}

func TestLiveBroker_SLV6TrailingAndRepairSerializedNoRollback(t *testing.T) {
	b := NewBinanceLiveBroker(LiveBrokerConfig{MaxSlots: 3, AccountLeverage: 5.0})
	defer b.Close()

	// 1. Trailing MUST be rejected when SLStatus != ProtectionAcked or ProtectedQty < position qty
	b.Mu.Lock()
	b.ActivePositions["SOLUSDT"] = decimal.NewFromFloat(2.0)
	b.PositionSides["SOLUSDT"] = model.SideLong
	b.PositionEntryPrices["SOLUSDT"] = decimal.NewFromFloat(100.0)
	b.PositionStrategyIDs["SOLUSDT"] = strategy.StrategyIDSLV6H8TrendLong
	b.LastMarkPrices["SOLUSDT"] = decimal.NewFromFloat(115.0)
	b.Protections["SOLUSDT"] = &model.LivePositionProtection{
		Symbol:         "SOLUSDT",
		Side:           model.SideLong,
		SLOrderID:      0,
		SLPrice:        decimal.NewFromFloat(90.0),
		SLStatus:       model.ProtectionFailed,
		ProtectedQty:   decimal.NewFromFloat(2.0),
		PlanGeneration: 1,
	}
	b.Mu.Unlock()

	repairEntered := make(chan struct{})
	releaseRepair := make(chan struct{})
	var canceledIDs []int64
	var cancelMu sync.Mutex

	b.PlaceAlgoOrderFn = func(ctx context.Context, symbol string, side model.Side, orderType string, qty, triggerPrice decimal.Decimal, clientAlgoID string) (int64, error) {
		if strings.HasPrefix(clientAlgoID, "ALGOSL_R") {
			close(repairEntered)
			<-releaseRepair
			return 111, nil
		}
		return 222, nil
	}
	b.CancelAlgoOrderFn = func(ctx context.Context, symbol string, algoID int64) error {
		cancelMu.Lock()
		canceledIDs = append(canceledIDs, algoID)
		cancelMu.Unlock()
		return nil
	}

	if b.UpdateStrategyTrailingSL("SOLUSDT", strategy.StrategyIDSLV6H8TrendLong, decimal.NewFromFloat(101.0), decimal.NewFromFloat(115.0)) {
		t.Fatalf("expected UpdateStrategyTrailingSL rejected when SLStatus=ProtectionFailed")
	}

	// 2. While RepairFailedProtections is in flight, trailing is serialized out; and if SL becomes ACKed at 101 concurrently, repair cannot roll SL back to 90.
	repairDone := make(chan struct{})
	go func() {
		b.RepairFailedProtections(time.Now().UTC())
		close(repairDone)
	}()

	<-repairEntered
	if b.UpdateStrategyTrailingSL("SOLUSDT", strategy.StrategyIDSLV6H8TrendLong, decimal.NewFromFloat(101.0), decimal.NewFromFloat(115.0)) {
		t.Fatalf("expected UpdateStrategyTrailingSL rejected while repair is in flight")
	}

	// Simulate an ACKed tighter SL=101 (id=222) superseding repair generation before slow repair response returns.
	b.Mu.Lock()
	prot := b.Protections["SOLUSDT"]
	prot.PlanGeneration++
	prot.SLStatus = model.ProtectionAcked
	prot.SLOrderID = 222
	prot.SLPrice = decimal.NewFromFloat(101.0)
	prot.ProtectedQty = decimal.NewFromFloat(2.0)
	b.LastSentSLPrices["SOLUSDT"] = decimal.NewFromFloat(101.0)
	b.Mu.Unlock()

	close(releaseRepair)
	<-repairDone

	b.Mu.Lock()
	finalSL := b.Protections["SOLUSDT"].SLPrice
	finalID := b.Protections["SOLUSDT"].SLOrderID
	lastSent := b.LastSentSLPrices["SOLUSDT"]
	inFlight := b.AlgoUpdateInFlight["SOLUSDT"]
	b.Mu.Unlock()

	if !finalSL.Equal(decimal.NewFromFloat(101.0)) || finalID != 222 || !lastSent.Equal(decimal.NewFromFloat(101.0)) || inFlight {
		t.Fatalf("SL rolled back or state corrupted: SL=%s id=%d lastSent=%s inFlight=%v", finalSL, finalID, lastSent, inFlight)
	}
	cancelMu.Lock()
	hasOrphanCancel := len(canceledIDs) == 1 && canceledIDs[0] == 111
	cancelMu.Unlock()
	if !hasOrphanCancel {
		t.Fatalf("expected superseded repair SL order 111 canceled as orphan, got %v", canceledIDs)
	}
}

func TestLiveBroker_SLV6StructuralExitPersistsAfter3TimeoutsAndPartialFill(t *testing.T) {
	b := NewBinanceLiveBroker(LiveBrokerConfig{MaxSlots: 3, AccountLeverage: 5.0})
	defer b.Close()

	var closeMu sync.Mutex
	var attemptQtys []decimal.Decimal
	var attemptReasons []string
	failFirstThree := true
	partialMode := false
	reconciledQty := decimal.NewFromFloat(4.0)

	b.FetchAccountFn = func(ctx context.Context) (decimal.Decimal, decimal.Decimal, decimal.Decimal, map[string]model.LivePosition, error) {
		closeMu.Lock()
		rq := reconciledQty
		closeMu.Unlock()
		posMap := map[string]model.LivePosition{}
		if rq.GreaterThan(decimal.Zero) {
			posMap["XRPUSDT"] = model.LivePosition{
				Symbol:        "XRPUSDT",
				Side:          model.SideLong,
				Qty:           rq,
				EntryPrice:    decimal.NewFromFloat(1.0),
				UnrealizedPnL: decimal.Zero,
			}
		}
		return decimal.NewFromFloat(200), decimal.Zero, decimal.NewFromFloat(190), posMap, nil
	}
	b.EmergencyMarketCloseFn = func(ctx context.Context, symbol string, side model.Side, qty decimal.Decimal, reason string) error {
		closeMu.Lock()
		attemptQtys = append(attemptQtys, qty)
		attemptReasons = append(attemptReasons, reason)
		shouldFail := failFirstThree
		isPartial := partialMode
		if !shouldFail {
			if isPartial {
				reconciledQty = decimal.NewFromFloat(1.0)
			} else {
				reconciledQty = decimal.Zero
			}
		}
		closeMu.Unlock()
		if shouldFail {
			return context.DeadlineExceeded
		}
		if isPartial {
			b.Mu.Lock()
			b.ActivePositions["XRPUSDT"] = decimal.NewFromFloat(1.0)
			b.Mu.Unlock()
			return nil
		}
		b.Mu.Lock()
		delete(b.ActivePositions, "XRPUSDT")
		b.Mu.Unlock()
		return nil
	}

	t0 := time.Now().UTC()
	b.Mu.Lock()
	b.LastAccountUpdateTime = t0
	b.ActivePositions["XRPUSDT"] = decimal.NewFromFloat(10.0)
	b.PositionSides["XRPUSDT"] = model.SideLong
	b.PositionEntryPrices["XRPUSDT"] = decimal.NewFromFloat(1.0)
	b.PositionClientOrderIDs["XRPUSDT"] = "CID_SLV6_1"
	b.PositionOpenTimes["XRPUSDT"] = t0.Add(-24 * time.Hour)
	b.PositionStrategyIDs["XRPUSDT"] = strategy.StrategyIDSLV6H8TrendLong
	b.Mu.Unlock()

	if !b.ClosePositionByStrategy("XRPUSDT", strategy.StrategyIDSLV6H8TrendLong, "H8_EMA50_EXIT", decimal.NewFromFloat(0.95), t0) {
		t.Fatalf("expected ClosePositionByStrategy to latch exit")
	}
	waitLiveBrokerAsync(b)

	closeMu.Lock()
	if len(attemptQtys) != 3 {
		closeMu.Unlock()
		t.Fatalf("expected 3 initial close attempts before backoff, got %d", len(attemptQtys))
	}
	closeMu.Unlock()

	b.Mu.Lock()
	pend := b.ops.pendingStrategyExits["XRPUSDT"]
	b.Mu.Unlock()
	if pend == nil || pend.reason != "H8_EMA50_EXIT" {
		t.Fatalf("expected durable pendingStrategyExits latched with H8_EMA50_EXIT, got %+v", pend)
	}

	// Retry inside 10s backoff must be skipped; once past backoff, FetchAccountFn reconciles remaining qty (4) & partial fill leaves qty (1)
	b.CheckTimeouts(t0.Add(5 * time.Second))
	waitLiveBrokerAsync(b)
	closeMu.Lock()
	if len(attemptQtys) != 3 {
		closeMu.Unlock()
		t.Fatalf("expected no retry inside 10s backoff, got %d attempts", len(attemptQtys))
	}
	failFirstThree = false
	partialMode = true
	closeMu.Unlock()

	b.CheckTimeouts(t0.Add(15 * time.Second))
	waitLiveBrokerAsync(b)
	closeMu.Lock()
	if len(attemptQtys) != 4 || !attemptQtys[3].Equal(decimal.NewFromFloat(4.0)) || attemptReasons[3] != "H8_EMA50_EXIT" {
		closeMu.Unlock()
		t.Fatalf("expected retry #4 with reconciled qty=4.0 reason=H8_EMA50_EXIT, got qtys=%v reasons=%v", attemptQtys, attemptReasons)
	}
	partialMode = false
	closeMu.Unlock()

	// Partial close succeeded, position still has qty=1 -> next CheckTimeouts after 10s closes remaining qty=1 to flat
	b.CheckTimeouts(t0.Add(30 * time.Second))
	waitLiveBrokerAsync(b)
	closeMu.Lock()
	if len(attemptQtys) != 5 || !attemptQtys[4].Equal(decimal.NewFromFloat(1.0)) || attemptReasons[4] != "H8_EMA50_EXIT" {
		closeMu.Unlock()
		t.Fatalf("expected final close attempt with remaining qty=1.0 reason=H8_EMA50_EXIT, got qtys=%v reasons=%v", attemptQtys, attemptReasons)
	}
	closeMu.Unlock()

	// Verify flat clears pending exit and a newly opened position does NOT inherit stale exit
	b.CheckTimeouts(t0.Add(35 * time.Second))
	b.Mu.Lock()
	if b.ops.pendingStrategyExits["XRPUSDT"] != nil {
		b.Mu.Unlock()
		t.Fatalf("expected pendingStrategyExits cleared after flat")
	}
	b.ActivePositions["XRPUSDT"] = decimal.NewFromFloat(5.0)
	b.PositionClientOrderIDs["XRPUSDT"] = "CID_SLV6_2"
	b.PositionOpenTimes["XRPUSDT"] = t0.Add(1 * time.Minute)
	b.Mu.Unlock()
	b.CheckTimeouts(t0.Add(60 * time.Second))
	waitLiveBrokerAsync(b)
	closeMu.Lock()
	if len(attemptQtys) != 5 {
		closeMu.Unlock()
		t.Fatalf("new position must not inherit old exit, got attempts=%d", len(attemptQtys))
	}
	closeMu.Unlock()
}

func TestLiveBroker_SLV6TrailingImmediateTrigger2021ClosesAtMarket(t *testing.T) {
	t.Run("2021_triggers_emergency_market_close", func(t *testing.T) {
		b := NewBinanceLiveBroker(LiveBrokerConfig{MaxSlots: 3, AccountLeverage: 5.0})
		defer b.Close()

		b.GetExchangeFilterFn = func(sym string) (model.ExchangeFilter, bool) {
			return model.ExchangeFilter{TickSize: decimal.NewFromFloat(0.01)}, true
		}
		b.PlaceAlgoOrderFn = func(ctx context.Context, symbol string, side model.Side, orderType string, qty, triggerPrice decimal.Decimal, clientAlgoID string) (int64, error) {
			return 0, fmt.Errorf("binance error -2021: Order would immediately trigger")
		}
		closedCh := make(chan string, 1)
		b.EmergencyMarketCloseFn = func(ctx context.Context, symbol string, side model.Side, qty decimal.Decimal, reason string) error {
			select {
			case closedCh <- reason:
			default:
			}
			return nil
		}

		b.Mu.Lock()
		b.ActivePositions["SOLUSDT"] = decimal.NewFromFloat(2.0)
		b.PositionSides["SOLUSDT"] = model.SideLong
		b.PositionEntryPrices["SOLUSDT"] = decimal.NewFromFloat(100.0)
		b.PositionStrategyIDs["SOLUSDT"] = strategy.StrategyIDSLV6H8TrendLong
		b.LastMarkPrices["SOLUSDT"] = decimal.NewFromFloat(105.0)
		b.Protections["SOLUSDT"] = &model.LivePositionProtection{
			Symbol:         "SOLUSDT",
			Side:           model.SideLong,
			SLOrderID:      111,
			SLPrice:        decimal.NewFromFloat(90.0),
			SLStatus:       model.ProtectionAcked,
			ProtectedQty:   decimal.NewFromFloat(2.0),
			PlanGeneration: 1,
		}
		b.Mu.Unlock()

		if !b.UpdateStrategyTrailingSL("SOLUSDT", strategy.StrategyIDSLV6H8TrendLong, decimal.NewFromFloat(101.0), decimal.NewFromFloat(105.0)) {
			t.Fatalf("expected UpdateStrategyTrailingSL dispatch")
		}
		select {
		case reason := <-closedCh:
			if !strings.Contains(reason, "slv6_trail") {
				t.Fatalf("expected slv6_trail emergency close detail, got %q", reason)
			}
		case <-time.After(2 * time.Second):
			t.Fatalf("expected -2021 on slv6_trail to invoke EmergencyMarketCloseFn immediately")
		}
	})

	t.Run("transient_error_preserves_acked_sl", func(t *testing.T) {
		b := NewBinanceLiveBroker(LiveBrokerConfig{MaxSlots: 3, AccountLeverage: 5.0})
		defer b.Close()

		b.GetExchangeFilterFn = func(sym string) (model.ExchangeFilter, bool) {
			return model.ExchangeFilter{TickSize: decimal.NewFromFloat(0.01)}, true
		}
		b.PlaceAlgoOrderFn = func(ctx context.Context, symbol string, side model.Side, orderType string, qty, triggerPrice decimal.Decimal, clientAlgoID string) (int64, error) {
			return 0, context.DeadlineExceeded
		}
		var emgCalled atomic.Int32
		b.EmergencyMarketCloseFn = func(ctx context.Context, symbol string, side model.Side, qty decimal.Decimal, reason string) error {
			emgCalled.Add(1)
			return nil
		}

		b.Mu.Lock()
		b.ActivePositions["SOLUSDT"] = decimal.NewFromFloat(2.0)
		b.PositionSides["SOLUSDT"] = model.SideLong
		b.PositionEntryPrices["SOLUSDT"] = decimal.NewFromFloat(100.0)
		b.PositionStrategyIDs["SOLUSDT"] = strategy.StrategyIDSLV6H8TrendLong
		b.LastMarkPrices["SOLUSDT"] = decimal.NewFromFloat(105.0)
		b.Protections["SOLUSDT"] = &model.LivePositionProtection{
			Symbol:         "SOLUSDT",
			Side:           model.SideLong,
			SLOrderID:      111,
			SLPrice:        decimal.NewFromFloat(90.0),
			SLStatus:       model.ProtectionAcked,
			ProtectedQty:   decimal.NewFromFloat(2.0),
			PlanGeneration: 1,
		}
		b.Mu.Unlock()

		if !b.UpdateStrategyTrailingSL("SOLUSDT", strategy.StrategyIDSLV6H8TrendLong, decimal.NewFromFloat(96.0), decimal.NewFromFloat(105.0)) {
			t.Fatalf("expected UpdateStrategyTrailingSL dispatch")
		}
		waitLiveBrokerAsync(b)
		b.Mu.Lock()
		p := b.Protections["SOLUSDT"]
		st, sl, id := p.SLStatus, p.SLPrice, p.SLOrderID
		b.Mu.Unlock()
		if st != model.ProtectionAcked || !sl.Equal(decimal.NewFromFloat(90.0)) || id != 111 || emgCalled.Load() != 0 {
			t.Fatalf("expected existing ACKed SL=90 preserved without emergency close, got status=%s sl=%s id=%d emg=%d", st, sl, id, emgCalled.Load())
		}
	})
}

func TestDryRunBroker_ClosePositionByStrategyPrefersFreshReferencePrice(t *testing.T) {
	now := time.Now().UTC()
	d := NewDryRunBroker(decimal.NewFromFloat(200), DryRunConfig{MaxSlots: 6, AccountLeverage: 5.0})
	defer d.Close()

	exitCh := make(chan decimal.Decimal, 1)
	d.OnTradeClosedFn = func(rec TradeClosedRecord) {
		select {
		case exitCh <- rec.ExitPrice:
		default:
		}
	}
	d.RestoreOpenPosition(&VirtualOpenPosition{
		ClientOrderID:  "SLV6_CID_FRESH",
		Symbol:         "XRPUSDT",
		Side:           model.SideLong,
		StrategyID:     strategy.StrategyIDSLV6H8TrendLong,
		Qty:            decimal.NewFromInt(10),
		InitialQty:     decimal.NewFromInt(10),
		EntryPrice:     decimal.NewFromFloat(100.0),
		CurrentSLPrice: decimal.NewFromFloat(90.0),
		InitialSLPrice: decimal.NewFromFloat(90.0),
		LastMarkPrice:  decimal.NewFromFloat(102.0), // stale mark
		OpenTime:       now.Add(-8 * time.Hour),
	})

	if !d.ClosePositionByStrategy("XRPUSDT", strategy.StrategyIDSLV6H8TrendLong, "H8_DONCH10_EXIT", decimal.NewFromFloat(94.0), now) {
		t.Fatalf("expected ClosePositionByStrategy to succeed")
	}
	select {
	case exitPrice := <-exitCh:
		if !exitPrice.Equal(decimal.NewFromFloat(94.0)) {
			t.Fatalf("expected exit fill to prefer fresh fallbackPrice 94.0 over stale LastMarkPrice 102.0, got %s", exitPrice)
		}
	case <-time.After(2 * time.Second):
		t.Fatalf("timed out waiting for OnTradeClosedFn")
	}
}

func TestLiveBroker_PendingStrategyExitDoesNotCloseFlippedOrReplacedPosition(t *testing.T) {
	now := time.Now().UTC()

	t.Run("side_flip_clears_stale_pending_exit", func(t *testing.T) {
		b := NewBinanceLiveBroker(LiveBrokerConfig{MaxSlots: 3, AccountLeverage: 5.0})
		defer b.Close()

		var closeSides []model.Side
		var mu sync.Mutex
		b.EmergencyMarketCloseFn = func(ctx context.Context, symbol string, side model.Side, qty decimal.Decimal, reason string) error {
			mu.Lock()
			closeSides = append(closeSides, side)
			mu.Unlock()
			return errors.New("network timeout")
		}
		flipped := false
		b.FetchAccountFn = func(ctx context.Context) (decimal.Decimal, decimal.Decimal, decimal.Decimal, map[string]model.LivePosition, error) {
			eq := decimal.NewFromFloat(200)
			if !flipped {
				return eq, decimal.Zero, eq, map[string]model.LivePosition{
					"SOLUSDT": {Symbol: "SOLUSDT", Side: model.SideLong, Qty: decimal.NewFromFloat(2.0), EntryPrice: decimal.NewFromFloat(100)},
				}, nil
			}
			// Flipped directly to SHORT without a flat snapshot.
			return eq, decimal.Zero, eq, map[string]model.LivePosition{
				"SOLUSDT": {Symbol: "SOLUSDT", Side: model.SideShort, Qty: decimal.NewFromFloat(2.0), EntryPrice: decimal.NewFromFloat(105)},
			}, nil
		}

		b.Mu.Lock()
		b.ActivePositions["SOLUSDT"] = decimal.NewFromFloat(2.0)
		b.PositionSides["SOLUSDT"] = model.SideLong
		b.PositionEntryPrices["SOLUSDT"] = decimal.NewFromFloat(100.0)
		b.PositionStrategyIDs["SOLUSDT"] = strategy.StrategyIDSLV6H8TrendLong
		b.PositionClientOrderIDs["SOLUSDT"] = "SLV6_LONG_CID"
		b.PositionOpenTimes["SOLUSDT"] = now.Add(-16 * time.Hour)
		b.Mu.Unlock()

		if !b.ClosePositionByStrategy("SOLUSDT", strategy.StrategyIDSLV6H8TrendLong, "H8_EMA50_EXIT", decimal.NewFromFloat(100), now) {
			t.Fatalf("expected initial ClosePositionByStrategy dispatch")
		}
		waitLiveBrokerAsync(b)
		mu.Lock()
		initialCount := len(closeSides)
		mu.Unlock()
		if initialCount == 0 {
			t.Fatalf("expected at least one initial LONG close attempt")
		}

		// Flip account position to SHORT before retry runs.
		flipped = true
		b.ProcessPendingStrategyExits(now.Add(25 * time.Second))
		waitLiveBrokerAsync(b)

		mu.Lock()
		sides := append([]model.Side(nil), closeSides...)
		mu.Unlock()
		if len(sides) != initialCount {
			t.Fatalf("expected NO retry close after position flipped to SHORT (initial=%d, got total=%d sides=%v)", initialCount, len(sides), sides)
		}
		for _, s := range sides {
			if s != model.SideLong {
				t.Fatalf("stale LONG exit sent unexpected close for side=%s (all=%v)", s, sides)
			}
		}
		b.Mu.Lock()
		_, stillPending := b.ops.pendingStrategyExits["SOLUSDT"]
		b.Mu.Unlock()
		if stillPending {
			t.Fatalf("expected stale pending exit deleted after position flipped to SHORT")
		}
	})

	t.Run("refresh_account_error_delays_retry_without_mutation", func(t *testing.T) {
		b := NewBinanceLiveBroker(LiveBrokerConfig{MaxSlots: 3, AccountLeverage: 5.0})
		defer b.Close()

		var closeCalls atomic.Int32
		b.EmergencyMarketCloseFn = func(ctx context.Context, symbol string, side model.Side, qty decimal.Decimal, reason string) error {
			closeCalls.Add(1)
			return errors.New("timeout")
		}
		b.FetchAccountFn = func(ctx context.Context) (decimal.Decimal, decimal.Decimal, decimal.Decimal, map[string]model.LivePosition, error) {
			return decimal.Zero, decimal.Zero, decimal.Zero, nil, errors.New("503 service unavailable")
		}

		b.Mu.Lock()
		b.ActivePositions["SOLUSDT"] = decimal.NewFromFloat(2.0)
		b.PositionSides["SOLUSDT"] = model.SideLong
		b.PositionStrategyIDs["SOLUSDT"] = strategy.StrategyIDSLV6H8TrendLong
		b.Mu.Unlock()

		if !b.ClosePositionByStrategy("SOLUSDT", strategy.StrategyIDSLV6H8TrendLong, "H8_DONCH10_EXIT", decimal.NewFromFloat(98), now) {
			t.Fatalf("expected ClosePositionByStrategy dispatch")
		}
		waitLiveBrokerAsync(b)
		beforeRetry := closeCalls.Load()
		if beforeRetry == 0 {
			t.Fatalf("expected initial close attempt before retry")
		}

		b.ProcessPendingStrategyExits(now.Add(25 * time.Second))
		waitLiveBrokerAsync(b)
		if closeCalls.Load() != beforeRetry {
			t.Fatalf("expected RefreshAccount error to abort retry instead of guessing side, before=%d after=%d", beforeRetry, closeCalls.Load())
		}
		b.Mu.Lock()
		_, stillPending := b.ops.pendingStrategyExits["SOLUSDT"]
		b.Mu.Unlock()
		if !stillPending {
			t.Fatalf("expected pending strategy exit preserved while RefreshAccount fails")
		}
	})
}

func TestLiveBroker_PendingLimitOrderRetainedOnActiveQueryAndAmbiguousHTTP400(t *testing.T) {
	now := time.Now().UTC()

	t.Run("cancel_2011_with_NEW_query_retains_tracking", func(t *testing.T) {
		b := NewBinanceLiveBroker(LiveBrokerConfig{MaxSlots: 3, AccountLeverage: 5.0, EntryOrderType: "LIMIT", LimitOrderTimeout: time.Hour})
		defer b.Close()

		b.CancelOrderFn = func(ctx context.Context, symbol string, exchangeOrderID int64, clientOrderID string) error {
			return fmt.Errorf("API error -2011: Unknown order sent")
		}
		b.QueryOrderFn = func(ctx context.Context, symbol, clientOrderID string) (*model.LiveOrderRecord, error) {
			return &model.LiveOrderRecord{
				ClientOrderID:   clientOrderID,
				ExchangeOrderID: 9001,
				Symbol:          symbol,
				Status:          model.StatusNew,
			}, nil
		}

		cid := "TRML_SLV2_NEW_RETAIN"
		b.Mu.Lock()
		b.OrdersByClient[cid] = &model.LiveOrderRecord{
			ClientOrderID:   cid,
			ExchangeOrderID: 9001,
			Symbol:          "ETHUSDT",
			Side:            model.SideLong,
			StrategyID:      strategy.StrategyIDSLV2CTA4hLong,
			IsEntry:         true,
			Status:          model.StatusNew,
			LimitPrice:      decimal.NewFromFloat(2000),
			TargetQty:       decimal.NewFromFloat(0.1),
			CreatedAt:       now.Add(-2 * time.Hour),
			LimitTTL:        time.Hour,
		}
		b.OrdersByExchangeID[9001] = b.OrdersByClient[cid]
		b.Mu.Unlock()

		b.CheckPendingEntryTimeouts(now)
		b.Mu.Lock()
		rec, exists := b.OrdersByClient[cid]
		b.Mu.Unlock()
		if !exists || rec.Status != model.StatusNew {
			t.Fatalf("expected active NEW order retained after -2011 cancel, exists=%v rec=%+v", exists, rec)
		}
	})

	t.Run("ambiguous_placement_and_HTTP400_query_retain_until_definitive_2013", func(t *testing.T) {
		b := NewBinanceLiveBroker(LiveBrokerConfig{MaxSlots: 3, AccountLeverage: 5.0, EntryOrderType: "LIMIT", LimitOrderTimeout: 4 * time.Hour, MaxAccountStaleness: time.Minute})
		defer b.Close()

		b.Mu.Lock()
		b.WalletBalanceUSDT = decimal.NewFromFloat(200)
		b.AvailableBalanceUSDT = decimal.NewFromFloat(200)
		b.LastAccountUpdateTime = now
		b.Mu.Unlock()

		b.PlaceEntryFn = func(ctx context.Context, intent model.OrderIntent) (int64, error) {
			return 0, context.DeadlineExceeded
		}
		b.QueryOrderFn = func(ctx context.Context, symbol, clientOrderID string) (*model.LiveOrderRecord, error) {
			return nil, fmt.Errorf("API returned HTTP 400 (code=-1021): Timestamp for this request is outside of the recvWindow")
		}

		intent := model.OrderIntent{
			ClientOrderID:  "TRML_SLV2_AMBIG_400",
			Symbol:         "ETHUSDT",
			Side:           model.SideLong,
			StrategyID:     strategy.StrategyIDSLV2CTA4hLong,
			EntryOrderType: "LIMIT",
			LimitTTL:       4 * time.Hour,
			Qty:            decimal.NewFromFloat(0.1),
			LimitPrice:     decimal.NewFromFloat(2000),
			SLPrice:        decimal.NewFromFloat(1900),
			CreatedAt:      now,
		}
		if ok, err := b.ReserveEntryIntent(intent); !ok {
			t.Fatalf("ReserveEntryIntent failed: %v", err)
		}
		if _, err := b.SubmitReservedEntry(intent); err == nil {
			t.Fatalf("expected placement timeout error")
		}

		b.Mu.Lock()
		_, retained := b.OrdersByClient[intent.ClientOrderID]
		b.Mu.Unlock()
		if !retained {
			t.Fatalf("expected ambiguous HTTP 400 -1021 query error to retain OrdersByClient metadata")
		}

		// Now test definitive -2013 ("Order does not exist") releases tracking cleanly.
		b2 := NewBinanceLiveBroker(LiveBrokerConfig{MaxSlots: 3, AccountLeverage: 5.0, EntryOrderType: "LIMIT", LimitOrderTimeout: 4 * time.Hour})
		defer b2.Close()
		b2.Mu.Lock()
		b2.WalletBalanceUSDT = decimal.NewFromFloat(200)
		b2.AvailableBalanceUSDT = decimal.NewFromFloat(200)
		b2.LastAccountUpdateTime = now
		b2.Mu.Unlock()
		b2.PlaceEntryFn = func(ctx context.Context, intent model.OrderIntent) (int64, error) {
			return 0, context.DeadlineExceeded
		}
		b2.QueryOrderFn = func(ctx context.Context, symbol, clientOrderID string) (*model.LiveOrderRecord, error) {
			return nil, fmt.Errorf("API returned HTTP 400 (code=-2013): Order does not exist")
		}
		intent2 := intent
		intent2.ClientOrderID = "TRML_SLV2_NOT_EXIST_2013"
		if ok, err := b2.ReserveEntryIntent(intent2); !ok {
			t.Fatalf("ReserveEntryIntent failed: %v", err)
		}
		if _, err := b2.SubmitReservedEntry(intent2); err == nil {
			t.Fatalf("expected placement timeout error")
		}
		b2.Mu.Lock()
		_, exists2 := b2.OrdersByClient[intent2.ClientOrderID]
		b2.Mu.Unlock()
		if exists2 {
			t.Fatalf("expected definitive -2013 response to clear OrdersByClient")
		}
	})
}

func TestLiveBroker_PendingStrategyExitPersistAndRestore(t *testing.T) {
	now := time.Now().UTC()
	b := NewBinanceLiveBroker(LiveBrokerConfig{MaxSlots: 3, AccountLeverage: 5.0})
	defer b.Close()

	savedCh := make(chan LiveOpenPosition, 8)
	b.OnPositionSavedFn = func(pos LiveOpenPosition) {
		savedCh <- pos
	}
	b.EmergencyMarketCloseFn = func(ctx context.Context, symbol string, side model.Side, qty decimal.Decimal, reason string) error {
		return errors.New("timeout")
	}

	b.Mu.Lock()
	b.ActivePositions["SOLUSDT"] = decimal.NewFromFloat(2.0)
	b.PositionSides["SOLUSDT"] = model.SideLong
	b.PositionEntryPrices["SOLUSDT"] = decimal.NewFromFloat(100)
	b.PositionStrategyIDs["SOLUSDT"] = strategy.StrategyIDSLV6H8TrendLong
	b.PositionClientOrderIDs["SOLUSDT"] = "SLV6_PERSIST_CID"
	b.PositionOpenTimes["SOLUSDT"] = now.Add(-12 * time.Hour)
	b.Protections["SOLUSDT"] = &model.LivePositionProtection{
		Symbol:       "SOLUSDT",
		Side:         model.SideLong,
		SLOrderID:    111,
		SLPrice:      decimal.NewFromFloat(90),
		SLStatus:     model.ProtectionAcked,
		ProtectedQty: decimal.NewFromFloat(2.0),
	}
	b.Mu.Unlock()

	if !b.ClosePositionByStrategy("SOLUSDT", strategy.StrategyIDSLV6H8TrendLong, "H8_EMA50_EXIT", decimal.NewFromFloat(99), now) {
		t.Fatalf("expected ClosePositionByStrategy dispatch")
	}
	var savedPos LiveOpenPosition
	select {
	case savedPos = <-savedCh:
	case <-time.After(2 * time.Second):
		t.Fatalf("timed out waiting for OnPositionSavedFn")
	}
	if savedPos.PendingExitReason != "H8_EMA50_EXIT" || savedPos.PendingExitSide != model.SideLong ||
		savedPos.PendingExitStrategyID != strategy.StrategyIDSLV6H8TrendLong || savedPos.PendingExitClientOrderID != "SLV6_PERSIST_CID" {
		t.Fatalf("unexpected persisted PendingExit metadata: %+v", savedPos)
	}
	waitLiveBrokerAsync(b)

	// Matching side restores pendingStrategyExit.
	bMatch := NewBinanceLiveBroker(LiveBrokerConfig{MaxSlots: 3, AccountLeverage: 5.0})
	defer bMatch.Close()
	bMatch.RestoreOpenPosition(&savedPos)
	bMatch.Mu.Lock()
	restored, ok := bMatch.ops.pendingStrategyExits["SOLUSDT"]
	bMatch.Mu.Unlock()
	if !ok || restored.reason != "H8_EMA50_EXIT" || restored.side != model.SideLong || restored.clientOrderID != "SLV6_PERSIST_CID" {
		t.Fatalf("expected matching-side pending exit restored, ok=%v restored=%+v", ok, restored)
	}

	// Mismatched side discards stale pending exit instead of arming wrong-direction close.
	mismatch := savedPos
	mismatch.Side = model.SideShort
	mismatch.PendingExitSide = model.SideLong
	bMismatch := NewBinanceLiveBroker(LiveBrokerConfig{MaxSlots: 3, AccountLeverage: 5.0})
	defer bMismatch.Close()
	bMismatch.RestoreOpenPosition(&mismatch)
	bMismatch.Mu.Lock()
	_, okMismatch := bMismatch.ops.pendingStrategyExits["SOLUSDT"]
	bMismatch.Mu.Unlock()
	if okMismatch {
		t.Fatalf("expected mismatched PendingExitSide discarded on RestoreLivePosition")
	}
}

func TestLiveBroker_HandleOrderUpdate_TP1OrderIDAndCanceledPartialPaths(t *testing.T) {
	t.Run("tp1_matched_by_order_id_canceled_partial_runner", func(t *testing.T) {
		b := NewBinanceLiveBroker(LiveBrokerConfig{MaxSlots: 3, AccountLeverage: 5.0})
		defer b.Close()

		closedCh := make(chan TradeClosedRecord, 2)
		b.OnTradeClosedFn = func(rec TradeClosedRecord) {
			closedCh <- rec
		}

		b.Mu.Lock()
		b.ActivePositions["BTCUSDT"] = decimal.NewFromFloat(1.0)
		b.InitialQtys["BTCUSDT"] = decimal.NewFromFloat(1.0)
		b.PositionSides["BTCUSDT"] = model.SideLong
		b.PositionEntryPrices["BTCUSDT"] = decimal.NewFromFloat(100.0)
		b.PositionStrategyIDs["BTCUSDT"] = strategy.StrategyIDSLV2CTA4hLong
		b.TP1Prices["BTCUSDT"] = decimal.NewFromFloat(110.0)
		b.Protections["BTCUSDT"] = &model.LivePositionProtection{
			Symbol:       "BTCUSDT",
			Side:         model.SideLong,
			SLOrderID:    111,
			SLPrice:      decimal.NewFromFloat(90.0),
			TP1OrderID:   55501,
			TPPrice:      decimal.NewFromFloat(120.0),
			SLStatus:     model.ProtectionAcked,
			ProtectedQty: decimal.NewFromFloat(1.0),
		}
		b.Mu.Unlock()

		b.HandleUserDataOrderUpdateDetailed(model.OrderTradeUpdateEvent{
			ClientOrderID:   "CUSTOM_TP1_ID",
			ExchangeOrderID: 55501,
			Symbol:          "BTCUSDT",
			Status:          model.StatusCanceled,
			CumFilledQty:    decimal.NewFromFloat(0.4),
			AvgPrice:        decimal.Zero,
			HasFillMeta:     true,
			IsMaker:         true,
			Commission:      decimal.NewFromFloat(0.02),
			CommissionAsset: "USDT",
		})

		select {
		case rec := <-closedCh:
			wantPnL := decimal.NewFromFloat(3.96) // (110-100)*0.4 - 0.02 est entry taker fee - 0.02 USD exit commission
			if !rec.ExitPrice.Equal(decimal.NewFromFloat(110.0)) || !rec.Qty.Equal(decimal.NewFromFloat(0.4)) || !rec.NetPnL.Equal(wantPnL) {
				t.Fatalf("expected TP1 canceled partial close qty=0.4 price=110 netPnL=3.96, got %+v", rec)
			}
		case <-time.After(2 * time.Second):
			t.Fatalf("timed out waiting for TP1 partial close callback")
		}

		b.Mu.Lock()
		rem := b.ActivePositions["BTCUSDT"]
		committed := b.TP1CommittedQtys["BTCUSDT"]
		_, feeLeft := b.TP1FeesUSDT["BTCUSDT"]
		tp1ID := b.Protections["BTCUSDT"].TP1OrderID
		b.Mu.Unlock()
		if !rem.Equal(decimal.NewFromFloat(0.6)) || !committed.Equal(decimal.NewFromFloat(0.4)) || feeLeft || tp1ID != 0 {
			t.Fatalf("unexpected TP1 partial state: rem=%s committed=%s feeLeft=%v tp1ID=%d", rem, committed, feeLeft, tp1ID)
		}
	})

	t.Run("tp1_canceled_full_close_drains_runner", func(t *testing.T) {
		b := NewBinanceLiveBroker(LiveBrokerConfig{MaxSlots: 3, AccountLeverage: 5.0})
		defer b.Close()

		closedCh := make(chan TradeClosedRecord, 2)
		b.OnTradeClosedFn = func(rec TradeClosedRecord) {
			closedCh <- rec
		}
		var canceledAlgo atomic.Int64
		b.CancelAlgoOrderFn = func(ctx context.Context, symbol string, algoID int64) error {
			canceledAlgo.Store(algoID)
			return nil
		}

		b.Mu.Lock()
		b.ActivePositions["BTCUSDT"] = decimal.NewFromFloat(0.5)
		b.InitialQtys["BTCUSDT"] = decimal.NewFromFloat(0.5)
		b.PositionSides["BTCUSDT"] = model.SideLong
		b.PositionEntryPrices["BTCUSDT"] = decimal.NewFromFloat(100.0)
		b.PositionStrategyIDs["BTCUSDT"] = strategy.StrategyIDSLV2CTA4hLong
		b.TP1LastFillPrices["BTCUSDT"] = decimal.NewFromFloat(112.0)
		b.Protections["BTCUSDT"] = &model.LivePositionProtection{
			Symbol:           "BTCUSDT",
			Side:             model.SideLong,
			SLOrderID:        222,
			SLPrice:          decimal.NewFromFloat(90.0),
			TP1OrderID:       55502,
			TP1ClientOrderID: "ALGO_TP1_FULL",
			SLStatus:         model.ProtectionAcked,
			ProtectedQty:     decimal.NewFromFloat(0.5),
		}
		b.Mu.Unlock()

		b.HandleUserDataOrderUpdateDetailed(model.OrderTradeUpdateEvent{
			ClientOrderID:   "ALGO_TP1_FULL",
			ExchangeOrderID: 55502,
			Symbol:          "BTCUSDT",
			Status:          model.StatusCanceled,
			CumFilledQty:    decimal.NewFromFloat(0.5),
			AvgPrice:        decimal.Zero,
			HasFillMeta:     true,
			IsMaker:         true,
		})

		select {
		case rec := <-closedCh:
			if !rec.ExitPrice.Equal(decimal.NewFromFloat(112.0)) || !rec.Qty.Equal(decimal.NewFromFloat(0.5)) {
				t.Fatalf("expected TP1 canceled full close qty=0.5 price=112, got %+v", rec)
			}
		case <-time.After(2 * time.Second):
			t.Fatalf("timed out waiting for TP1 full close callback")
		}
		waitLiveBrokerAsync(b)
		if canceledAlgo.Load() != 222 {
			t.Fatalf("expected sibling SL algo 222 canceled on TP1 full close, got %d", canceledAlgo.Load())
		}
	})
}

func TestLiveBroker_HandleOrderUpdate_MissingOrderHydrationAndEntryEdgeCases(t *testing.T) {
	t.Run("missing_order_rest_recovery_hydrates_entry_meta_and_noop", func(t *testing.T) {
		b := NewBinanceLiveBroker(LiveBrokerConfig{MaxSlots: 3, AccountLeverage: 5.0})
		defer b.Close()
		b.GetExchangeFilterFn = func(sym string) (model.ExchangeFilter, bool) {
			return model.ExchangeFilter{TickSize: decimal.NewFromFloat(0.01)}, true
		}
		b.PlaceAlgoOrderFn = func(ctx context.Context, symbol string, side model.Side, orderType string, qty, triggerPrice decimal.Decimal, clientAlgoID string) (int64, error) {
			return 7701, nil
		}
		b.QueryOrderFn = func(ctx context.Context, symbol, clientOrderID string) (*model.LiveOrderRecord, error) {
			if clientOrderID == "REC_NOOP" {
				return nil, nil
			}
			return &model.LiveOrderRecord{
				ClientOrderID:       clientOrderID,
				ExchangeOrderID:     8801,
				Symbol:              symbol,
				Side:                model.SideLong,
				EntryOrderType:      "MARKET",
				IsEntry:             true,
				TargetQty:           decimal.NewFromFloat(0.2),
				CumulativeFilledQty: decimal.NewFromFloat(0.2),
			}, nil
		}

		// No-op when QueryOrderFn returns nil without open position.
		b.HandleUserDataOrderUpdateDetailed(model.OrderTradeUpdateEvent{
			ClientOrderID:   "REC_NOOP",
			ExchangeOrderID: 8800,
			Symbol:          "ETHUSDT",
			Status:          model.StatusNew,
		})

		b.Mu.Lock()
		b.InitialSLPrices["ETHUSDT"] = decimal.NewFromFloat(1900.0)
		b.TP1Prices["ETHUSDT"] = decimal.NewFromFloat(2100.0)
		b.ATRAtEntry["ETHUSDT"] = decimal.NewFromFloat(50.0)
		b.PositionStrategyIDs["ETHUSDT"] = strategy.StrategyIDSLV2CTA4hLong
		b.Protections["ETHUSDT"] = &model.LivePositionProtection{
			TPPrice:       decimal.NewFromFloat(2200.0),
			SignalAuditID: 99,
		}
		b.Mu.Unlock()

		b.HandleUserDataOrderUpdateDetailed(model.OrderTradeUpdateEvent{
			ClientOrderID:   "REC_HYDRATE",
			ExchangeOrderID: 8801,
			Symbol:          "ETHUSDT",
			Status:          model.StatusFilled,
			CumFilledQty:    decimal.NewFromFloat(0.2),
			AvgPrice:        decimal.NewFromFloat(2000.0),
			HasFillMeta:     true,
			IsMaker:         false,
		})
		waitLiveBrokerAsync(b)

		b.Mu.Lock()
		rec := b.OrdersByClient["REC_HYDRATE"]
		posQty := b.ActivePositions["ETHUSDT"]
		b.Mu.Unlock()
		if rec == nil || !rec.SLPrice.Equal(decimal.NewFromFloat(1900.0)) || !rec.TPPrice.Equal(decimal.NewFromFloat(2200.0)) ||
			!rec.TP1Price.Equal(decimal.NewFromFloat(2100.0)) || !rec.ATRAtEntry.Equal(decimal.NewFromFloat(50.0)) ||
			rec.SignalAuditID != 99 || rec.StrategyID != strategy.StrategyIDSLV2CTA4hLong || !posQty.Equal(decimal.NewFromFloat(0.2)) {
			t.Fatalf("expected hydrated entry record and active qty=0.2, got rec=%+v posQty=%s", rec, posQty)
		}
	})

	t.Run("entry_partial_mark_slippage_canceled_fill_and_rejected", func(t *testing.T) {
		b := NewBinanceLiveBroker(LiveBrokerConfig{MaxSlots: 3, AccountLeverage: 0, EntryOrderType: "MARKET"})
		defer b.Close()
		b.GetExchangeFilterFn = func(sym string) (model.ExchangeFilter, bool) {
			return model.ExchangeFilter{TickSize: decimal.NewFromFloat(0.01)}, true
		}
		var slPlaced atomic.Int32
		b.PlaceAlgoOrderFn = func(ctx context.Context, symbol string, side model.Side, orderType string, qty, triggerPrice decimal.Decimal, clientAlgoID string) (int64, error) {
			slPlaced.Add(1)
			return int64(700 + slPlaced.Load()), nil
		}
		slipCh := make(chan model.ExecutionSlippageRecord, 4)
		b.OnSlippageRecordedFn = func(rec model.ExecutionSlippageRecord) {
			slipCh <- rec
		}

		b.Mu.Lock()
		b.LastMarkPrices["SOLUSDT"] = decimal.NewFromFloat(100.0)
		b.OrdersByClient["MKT_PART"] = &model.LiveOrderRecord{
			ClientOrderID:  "MKT_PART",
			Symbol:         "SOLUSDT",
			Side:           model.SideLong,
			StrategyID:     strategy.StrategyIDSLV2CTA4hLong,
			EntryOrderType: "MARKET",
			IsEntry:        true,
			TargetQty:      decimal.NewFromFloat(1.0),
			SLPrice:        decimal.NewFromFloat(95.0),
			LimitPrice:     decimal.Zero,
			Status:         model.StatusNew,
		}
		b.OrdersByClient["CANC_PART"] = &model.LiveOrderRecord{
			ClientOrderID:   "CANC_PART",
			ExchangeOrderID: 9102,
			Symbol:          "BTCUSDT",
			Side:            model.SideLong,
			StrategyID:      strategy.StrategyIDSLV2CTA4hLong,
			EntryOrderType:  "LIMIT",
			IsEntry:         true,
			TargetQty:       decimal.NewFromFloat(1.0),
			LimitPrice:      decimal.NewFromFloat(100.0),
			SLPrice:         decimal.NewFromFloat(95.0),
			Status:          model.StatusNew,
		}
		b.OrdersByExchangeID[9102] = b.OrdersByClient["CANC_PART"]
		b.OrdersByClient["REJ_ZERO"] = &model.LiveOrderRecord{
			ClientOrderID:   "REJ_ZERO",
			ExchangeOrderID: 9103,
			Symbol:          "AVAXUSDT",
			Side:            model.SideLong,
			StrategyID:      strategy.StrategyIDSLV2CTA4hLong,
			IsEntry:         true,
			TargetQty:       decimal.NewFromFloat(1.0),
			Status:          model.StatusNew,
		}
		b.OrdersByExchangeID[9103] = b.OrdersByClient["REJ_ZERO"]
		b.ReservedEntryMargins["REJ_ZERO"] = decimal.NewFromFloat(20.0)
		b.Mu.Unlock()

		// Partial fill using LimitPrice==0 -> avgPrice fallback and AccountLeverage<=0 -> 8.0 fallback.
		b.HandleUserDataOrderUpdateDetailed(model.OrderTradeUpdateEvent{
			ClientOrderID:   "MKT_PART",
			ExchangeOrderID: 9101,
			Symbol:          "SOLUSDT",
			Status:          model.StatusPartiallyFilled,
			CumFilledQty:    decimal.NewFromFloat(0.5),
			AvgPrice:        decimal.NewFromFloat(100.5),
			HasFillMeta:     true,
			IsMaker:         false,
			CommissionAsset: "BNB",
		})
		b.Mu.Lock()
		partRes := b.ReservedEntryMargins["MKT_PART"]
		b.Mu.Unlock()
		if !partRes.GreaterThan(decimal.Zero) {
			t.Fatalf("expected non-zero reserved margin after partial fill, got %s", partRes)
		}

		// Subsequent full fill emits slippage referencing LastMarkPrices.
		b.HandleUserDataOrderUpdateDetailed(model.OrderTradeUpdateEvent{
			ClientOrderID:   "MKT_PART",
			ExchangeOrderID: 9101,
			Symbol:          "SOLUSDT",
			Status:          model.StatusFilled,
			CumFilledQty:    decimal.NewFromFloat(1.0),
			AvgPrice:        decimal.NewFromFloat(100.5),
			HasFillMeta:     true,
			IsMaker:         false,
			CommissionAsset: "USDT",
			Commission:      decimal.NewFromFloat(0.05),
		})
		select {
		case sr := <-slipCh:
			if sr.RefSource != "MARK" || !sr.RefPrice.Equal(decimal.NewFromFloat(100.0)) {
				t.Fatalf("expected RefSource=MARK RefPrice=100, got %+v", sr)
			}
		case <-time.After(2 * time.Second):
			t.Fatalf("timed out waiting for entry slippage callback")
		}

		// Canceled LIMIT entry with partial fill records InitialQtys and arms SL.
		b.HandleUserDataOrderUpdateDetailed(model.OrderTradeUpdateEvent{
			ClientOrderID:   "CANC_PART",
			ExchangeOrderID: 9102,
			Symbol:          "BTCUSDT",
			Status:          model.StatusCanceled,
			CumFilledQty:    decimal.NewFromFloat(0.4),
			AvgPrice:        decimal.NewFromFloat(100.0),
		})
		// Rejected entry with zero fill rolls back tracking.
		b.HandleUserDataOrderUpdateDetailed(model.OrderTradeUpdateEvent{
			ClientOrderID:   "REJ_ZERO",
			ExchangeOrderID: 9103,
			Symbol:          "AVAXUSDT",
			Status:          model.StatusRejected,
		})
		waitLiveBrokerAsync(b)

		b.Mu.Lock()
		btcInit := b.InitialQtys["BTCUSDT"]
		_, rejClient := b.OrdersByClient["REJ_ZERO"]
		_, rejExch := b.OrdersByExchangeID[9103]
		b.Mu.Unlock()
		if !btcInit.Equal(decimal.NewFromFloat(0.4)) || rejClient || rejExch {
			t.Fatalf("unexpected canceled/rejected state: btcInit=%s rejClient=%v rejExch=%v", btcInit, rejClient, rejExch)
		}
	})
}

func TestLiveBroker_HandleOrderUpdate_ExitPartialZeroConfirmAndTiers(t *testing.T) {
	t.Run("exit_partial_chunk_and_tp_partial_reset", func(t *testing.T) {
		b := NewBinanceLiveBroker(LiveBrokerConfig{MaxSlots: 3, AccountLeverage: 5.0})
		defer b.Close()

		b.Mu.Lock()
		b.ActivePositions["SOLUSDT"] = decimal.NewFromFloat(1.0)
		b.PositionSides["SOLUSDT"] = model.SideLong
		b.PositionEntryPrices["SOLUSDT"] = decimal.NewFromFloat(100.0)
		b.Protections["SOLUSDT"] = &model.LivePositionProtection{
			Symbol:         "SOLUSDT",
			Side:           model.SideLong,
			SLOrderID:      101,
			SLStatus:       model.ProtectionAcked,
			TPOrderID:      202,
			TPClientAlgoID: "ALGO_TP_1",
			TPPrice:        decimal.NewFromFloat(120.0),
			TPStatus:       model.ProtectionAcked,
			ProtectedQty:   decimal.NewFromFloat(1.0),
		}
		b.OrdersByClient["ALGO_TP_1"] = &model.LiveOrderRecord{
			ClientOrderID: "ALGO_TP_1",
			Symbol:        "SOLUSDT",
			IsEntry:       false,
			TargetQty:     decimal.NewFromFloat(1.0),
		}
		b.Mu.Unlock()

		b.HandleUserDataOrderUpdateDetailed(model.OrderTradeUpdateEvent{
			ClientOrderID:   "ALGO_TP_1",
			ExchangeOrderID: 202,
			Symbol:          "SOLUSDT",
			Status:          model.StatusPartiallyFilled,
			CumFilledQty:    decimal.NewFromFloat(0.3),
			AvgPrice:        decimal.NewFromFloat(120.0),
			RealizedProfit:  decimal.NewFromFloat(6.0),
			HasFillMeta:     true,
			IsMaker:         false,
			CommissionAsset: "BNB",
		})
		b.HandleUserDataOrderUpdateDetailed(model.OrderTradeUpdateEvent{
			ClientOrderID:   "ALGO_TP_1",
			ExchangeOrderID: 202,
			Symbol:          "SOLUSDT",
			Status:          model.StatusFilled,
			CumFilledQty:    decimal.NewFromFloat(0.5),
			AvgPrice:        decimal.NewFromFloat(120.0),
			RealizedProfit:  decimal.NewFromFloat(4.0),
			HasFillMeta:     true,
			IsMaker:         false,
			CommissionAsset: "USDT",
			Commission:      decimal.NewFromFloat(0.01),
		})

		b.Mu.Lock()
		rem := b.ActivePositions["SOLUSDT"]
		prot := b.Protections["SOLUSDT"]
		rp := b.ExitRealizedProfits["SOLUSDT"]
		b.Mu.Unlock()
		if !rem.Equal(decimal.NewFromFloat(0.5)) || prot.TPStatus != model.ProtectionFailed || prot.TPOrderID != 0 || !rp.Equal(decimal.NewFromFloat(10.0)) {
			t.Fatalf("unexpected partial TP reset state: rem=%s tpStatus=%s tpID=%d rp=%s", rem, prot.TPStatus, prot.TPOrderID, rp)
		}
	})

	t.Run("oversized_exit_confirm_zero_false_retains_sl_and_true_closes", func(t *testing.T) {
		b := NewBinanceLiveBroker(LiveBrokerConfig{MaxSlots: 3, AccountLeverage: 5.0})
		defer b.Close()

		refreshCh := make(chan struct{}, 2)
		b.FetchAccountFn = func(ctx context.Context) (decimal.Decimal, decimal.Decimal, decimal.Decimal, map[string]model.LivePosition, error) {
			refreshCh <- struct{}{}
			return decimal.NewFromFloat(200), decimal.Zero, decimal.NewFromFloat(200), map[string]model.LivePosition{
				"ADAUSDT": {Symbol: "ADAUSDT", Side: model.SideLong, Qty: decimal.NewFromFloat(5.0), EntryPrice: decimal.NewFromFloat(1.0)},
			}, nil
		}
		isZeroVal := false
		b.ConfirmPositionZeroFn = func(ctx context.Context, symbol string) (bool, error) {
			return isZeroVal, nil
		}

		b.Mu.Lock()
		b.ActivePositions["ADAUSDT"] = decimal.NewFromFloat(5.0)
		b.PositionSides["ADAUSDT"] = model.SideLong
		b.PositionEntryPrices["ADAUSDT"] = decimal.NewFromFloat(1.0)
		b.Protections["ADAUSDT"] = &model.LivePositionProtection{
			Symbol:         "ADAUSDT",
			Side:           model.SideLong,
			SLOrderID:      301,
			SLClientAlgoID: "ALGO_SL_301",
			SLPrice:        decimal.NewFromFloat(0.9),
			SLStatus:       model.ProtectionAcked,
			ProtectedQty:   decimal.NewFromFloat(5.0),
		}
		b.Mu.Unlock()

		b.HandleUserDataOrderUpdateDetailed(model.OrderTradeUpdateEvent{
			ClientOrderID:   "ALGO_SL_301",
			ExchangeOrderID: 301,
			Symbol:          "ADAUSDT",
			Status:          model.StatusFilled,
			CumFilledQty:    decimal.NewFromFloat(10.0),
			AvgPrice:        decimal.NewFromFloat(0.9),
		})
		select {
		case <-refreshCh:
		case <-time.After(2 * time.Second):
			t.Fatalf("timed out waiting for async RefreshAccount after unconfirmed oversized exit")
		}
		waitLiveBrokerAsync(b)

		b.Mu.Lock()
		posRem := b.ActivePositions["ADAUSDT"]
		slSt := b.Protections["ADAUSDT"].SLStatus
		b.Mu.Unlock()
		if !posRem.Equal(decimal.NewFromFloat(5.0)) || slSt != model.ProtectionFailed {
			t.Fatalf("expected ADAUSDT retained with SL ProtectionFailed, got pos=%s status=%s", posRem, slSt)
		}

		// Now ConfirmPositionZero returns true -> closes cleanly.
		closedCh := make(chan TradeClosedRecord, 2)
		b.OnTradeClosedFn = func(rec TradeClosedRecord) {
			closedCh <- rec
		}
		isZeroVal = true
		b.Mu.Lock()
		b.Protections["ADAUSDT"].SLOrderID = 302
		b.Protections["ADAUSDT"].SLClientAlgoID = "ALGO_SL_302"
		b.Mu.Unlock()
		b.HandleUserDataOrderUpdateDetailed(model.OrderTradeUpdateEvent{
			ClientOrderID:   "ALGO_SL_302",
			ExchangeOrderID: 302,
			Symbol:          "ADAUSDT",
			Status:          model.StatusFilled,
			CumFilledQty:    decimal.NewFromFloat(10.0),
			AvgPrice:        decimal.NewFromFloat(0.9),
		})
		select {
		case <-closedCh:
		case <-time.After(2 * time.Second):
			t.Fatalf("timed out waiting for close callback after ConfirmPositionZero=true")
		}
	})

	t.Run("exit_tier_reasons_stale_sl_race_bnb_fee_and_fallback_close", func(t *testing.T) {
		runSLTier := func(tier int, slPrice float64, wantReason string) {
			t.Helper()
			b := NewBinanceLiveBroker(LiveBrokerConfig{MaxSlots: 3, AccountLeverage: 5.0})
			defer b.Close()
			closedCh := make(chan TradeClosedRecord, 2)
			b.OnTradeClosedFn = func(rec TradeClosedRecord) { closedCh <- rec }
			var canceledIDs []int64
			b.CancelAlgoOrderFn = func(ctx context.Context, symbol string, algoID int64) error {
				canceledIDs = append(canceledIDs, algoID)
				return nil
			}
			b.Mu.Lock()
			b.ActivePositions["SOLUSDT"] = decimal.NewFromFloat(1.0)
			b.InitialQtys["SOLUSDT"] = decimal.NewFromFloat(0.5) // ratio > 1 clamp check
			b.EntryFeesUSDT["SOLUSDT"] = decimal.NewFromFloat(0.05)
			b.ExitFeesUSDT["SOLUSDT"] = decimal.NewFromFloat(0.01)
			b.PositionSides["SOLUSDT"] = model.SideLong
			b.PositionEntryPrices["SOLUSDT"] = decimal.NewFromFloat(100.0)
			b.ProtectionTiers["SOLUSDT"] = tier
			b.Protections["SOLUSDT"] = &model.LivePositionProtection{
				Symbol:         "SOLUSDT",
				Side:           model.SideLong,
				SLOrderID:      888, // newer SL id than 777 -> race test
				SLClientAlgoID: "ALGO_SL_888",
				SLPrice:        decimal.NewFromFloat(slPrice),
				SLStatus:       model.ProtectionAcked,
				ProtectedQty:   decimal.NewFromFloat(1.0),
			}
			b.OrdersByClient["ALGO_SL_777"] = &model.LiveOrderRecord{
				ClientOrderID:   "ALGO_SL_777",
				ExchangeOrderID: 777,
				Symbol:          "SOLUSDT",
				Side:            model.SideShort,
				IsEntry:         false,
				SLPrice:         decimal.NewFromFloat(slPrice),
				TargetQty:       decimal.NewFromFloat(1.0),
				Status:          model.StatusNew,
			}
			b.OrdersByExchangeID[777] = b.OrdersByClient["ALGO_SL_777"]
			b.Mu.Unlock()

			b.HandleUserDataOrderUpdateDetailed(model.OrderTradeUpdateEvent{
				ClientOrderID:   "ALGO_SL_777",
				ExchangeOrderID: 777,
				Symbol:          "SOLUSDT",
				Status:          model.StatusFilled,
				CumFilledQty:    decimal.NewFromFloat(1.0),
				AvgPrice:        decimal.NewFromFloat(slPrice),
				HasFillMeta:     true,
				IsMaker:         false,
				CommissionAsset: "BNB",
			})
			select {
			case rec := <-closedCh:
				if rec.ExitReason != wantReason {
					t.Fatalf("tier=%d sl=%v: got ExitReason=%s, want %s", tier, slPrice, rec.ExitReason, wantReason)
				}
			case <-time.After(2 * time.Second):
				t.Fatalf("timed out waiting for tier=%d close callback", tier)
			}
			if len(canceledIDs) == 0 || canceledIDs[0] != 888 {
				t.Fatalf("expected stale SL race to cancel replacement algo 888, got %v", canceledIDs)
			}
		}

		runSLTier(1, 100.1, "BREAK_EVEN")
		runSLTier(2, 102.0, "PROFIT_LOCK")
		runSLTier(3, 95.0, "STOP_LOSS")

		// Tracked TP close without AvgPrice (falls back to prot.TPPrice) + live_emg_ TIME_STOP_MAX_HOLDING fallback.
		bTP := NewBinanceLiveBroker(LiveBrokerConfig{MaxSlots: 3, AccountLeverage: 5.0})
		defer bTP.Close()
		tpCh := make(chan TradeClosedRecord, 2)
		bTP.OnTradeClosedFn = func(rec TradeClosedRecord) { tpCh <- rec }
		var tpCanceledSL atomic.Int64
		bTP.CancelAlgoOrderFn = func(ctx context.Context, symbol string, algoID int64) error {
			tpCanceledSL.Store(algoID)
			return nil
		}
		bTP.Mu.Lock()
		bTP.ActivePositions["ETHUSDT"] = decimal.NewFromFloat(1.0)
		bTP.PositionSides["ETHUSDT"] = model.SideLong
		bTP.PositionEntryPrices["ETHUSDT"] = decimal.NewFromFloat(2000.0)
		bTP.Protections["ETHUSDT"] = &model.LivePositionProtection{
			Symbol:         "ETHUSDT",
			Side:           model.SideLong,
			SLOrderID:      501,
			TPOrderID:      601,
			TPClientAlgoID: "ALGO_TP_601",
			TPPrice:        decimal.NewFromFloat(2200.0),
			TPStatus:       model.ProtectionAcked,
			ProtectedQty:   decimal.NewFromFloat(1.0),
		}
		bTP.Mu.Unlock()
		bTP.HandleUserDataOrderUpdateDetailed(model.OrderTradeUpdateEvent{
			ClientOrderID:   "ALGO_TP_601",
			ExchangeOrderID: 601,
			Symbol:          "ETHUSDT",
			Status:          model.StatusFilled,
			CumFilledQty:    decimal.NewFromFloat(1.0),
			AvgPrice:        decimal.Zero,
		})
		select {
		case rec := <-tpCh:
			if rec.ExitReason != "TAKE_PROFIT" || !rec.ExitPrice.Equal(decimal.NewFromFloat(2200.0)) {
				t.Fatalf("expected TAKE_PROFIT exit at 2200, got %+v", rec)
			}
		case <-time.After(2 * time.Second):
			t.Fatalf("timed out waiting for TAKE_PROFIT close callback")
		}
		if tpCanceledSL.Load() != 501 {
			t.Fatalf("expected sibling SL 501 canceled on TP fill, got %d", tpCanceledSL.Load())
		}

		bEmg := NewBinanceLiveBroker(LiveBrokerConfig{MaxSlots: 3, AccountLeverage: 5.0})
		defer bEmg.Close()
		emgCh := make(chan TradeClosedRecord, 2)
		bEmg.OnTradeClosedFn = func(rec TradeClosedRecord) { emgCh <- rec }
		bEmg.Mu.Lock()
		bEmg.ActivePositions["LINKUSDT"] = decimal.NewFromFloat(2.0)
		bEmg.PositionSides["LINKUSDT"] = model.SideLong
		bEmg.PositionEntryPrices["LINKUSDT"] = decimal.NewFromFloat(10.0)
		bEmg.Protections["LINKUSDT"] = &model.LivePositionProtection{
			Symbol:       "LINKUSDT",
			Side:         model.SideLong,
			SLOrderID:    701,
			TPOrderID:    702,
			SLPrice:      decimal.NewFromFloat(9.0),
			TPPrice:      decimal.NewFromFloat(12.0),
			ProtectedQty: decimal.NewFromFloat(2.0),
		}
		bEmg.Mu.Unlock()
		bEmg.HandleUserDataOrderUpdateDetailed(model.OrderTradeUpdateEvent{
			ClientOrderID:   "live_emg_LINKUSDT_1",
			ExchangeOrderID: 7771,
			Symbol:          "LINKUSDT",
			Status:          model.StatusFilled,
			CumFilledQty:    decimal.NewFromFloat(2.0),
			AvgPrice:        decimal.Zero,
		})
		select {
		case rec := <-emgCh:
			if rec.ExitReason != "TIME_STOP_MAX_HOLDING" || !rec.ExitPrice.Equal(decimal.NewFromFloat(10.0)) {
				t.Fatalf("expected TIME_STOP_MAX_HOLDING fallback entry price 10.0, got %+v", rec)
			}
		case <-time.After(2 * time.Second):
			t.Fatalf("timed out waiting for live_emg close callback")
		}

		// Fallback close without Protections + leftover entry order cancellation + cooldown callbacks.
		b := NewBinanceLiveBroker(LiveBrokerConfig{MaxSlots: 3, AccountLeverage: 5.0})
		defer b.Close()
		var canceledEntry string
		b.CancelOrderFn = func(ctx context.Context, symbol string, exchangeOrderID int64, clientOrderID string) error {
			canceledEntry = clientOrderID
			return nil
		}
		delCh := make(chan string, 2)
		b.OnPositionDeletedFn = func(sym string) { delCh <- sym }
		var stratCDReason, symCDReason string
		b.OnStrategyCooldownRecordedFn = func(sym, stratID string, closedAt time.Time, exitReason string) {
			stratCDReason = exitReason
		}
		b.OnCooldownRecordedFn = func(sym string, closedAt time.Time, exitReason string) {
			symCDReason = exitReason
		}
		b.Mu.Lock()
		b.ActivePositions["DOGEUSDT"] = decimal.NewFromFloat(10.0)
		b.PositionSides["DOGEUSDT"] = model.SideShort
		b.PositionStrategyIDs["DOGEUSDT"] = strategy.StrategyIDSLV3Trend2hShort
		b.OrdersByClient["DOGE_LEFT_ENTRY"] = &model.LiveOrderRecord{
			ClientOrderID:   "DOGE_LEFT_ENTRY",
			ExchangeOrderID: 4444,
			Symbol:          "DOGEUSDT",
			IsEntry:         true,
			Status:          model.StatusNew,
		}
		b.Mu.Unlock()

		b.HandleUserDataOrderUpdateDetailed(model.OrderTradeUpdateEvent{
			ClientOrderID:   "MANUAL_DOGE_CLOSE",
			ExchangeOrderID: 5555,
			Symbol:          "DOGEUSDT",
			Status:          model.StatusFilled,
			CumFilledQty:    decimal.NewFromFloat(10.0),
			AvgPrice:        decimal.NewFromFloat(0.10),
		})
		select {
		case sym := <-delCh:
			if sym != "DOGEUSDT" {
				t.Fatalf("expected DOGEUSDT deleted notification, got %s", sym)
			}
		case <-time.After(2 * time.Second):
			t.Fatalf("timed out waiting for fallback delete callback")
		}
		if stratCDReason != "EXCHANGE_CLOSED" || symCDReason != "EXCHANGE_CLOSED" || canceledEntry != "DOGE_LEFT_ENTRY" {
			t.Fatalf("unexpected fallback close state: stratCD=%q symCD=%q canceledEntry=%q", stratCDReason, symCDReason, canceledEntry)
		}
	})
}

func TestLiveBroker_WSOldExitAfterFlipDoesNotDeleteNewPositionOrCancelNewSL(t *testing.T) {
	now := time.Now().UTC()

	t.Run("tracked_and_untracked_old_exit_after_flip_ignored", func(t *testing.T) {
		b := NewBinanceLiveBroker(LiveBrokerConfig{MaxSlots: 3, AccountLeverage: 5.0})
		defer b.Close()

		var canceledSLs []int64
		var mu sync.Mutex
		b.CancelAlgoOrderFn = func(ctx context.Context, symbol string, algoID int64) error {
			mu.Lock()
			canceledSLs = append(canceledSLs, algoID)
			mu.Unlock()
			return nil
		}

		// Initial LONG 1 position with SL 400.
		b.Mu.Lock()
		b.ActivePositions["SOLUSDT"] = decimal.NewFromFloat(1.0)
		b.PositionSides["SOLUSDT"] = model.SideLong
		b.PositionEntryPrices["SOLUSDT"] = decimal.NewFromFloat(100.0)
		b.Protections["SOLUSDT"] = &model.LivePositionProtection{
			Symbol:         "SOLUSDT",
			Side:           model.SideLong,
			SLOrderID:      400,
			SLClientAlgoID: "ALGO_SL_OLD_400",
			SLPrice:        decimal.NewFromFloat(95.0),
			SLStatus:       model.ProtectionAcked,
			ProtectedQty:   decimal.NewFromFloat(1.0),
		}
		b.OrdersByClient["ALGO_SL_OLD_400"] = &model.LiveOrderRecord{
			ClientOrderID:   "ALGO_SL_OLD_400",
			ExchangeOrderID: 400,
			Symbol:          "SOLUSDT",
			Side:            model.SideShort,
			IsEntry:         false,
			IsAlgo:          true,
			SLPrice:         decimal.NewFromFloat(95.0),
			TargetQty:       decimal.NewFromFloat(1.0),
			Status:          model.StatusNew,
			PositionSide:    model.SideLong,
		}
		b.OrdersByExchangeID[400] = b.OrdersByClient["ALGO_SL_OLD_400"]
		b.Mu.Unlock()

		// Position flips LONG 1 -> SHORT 1 without flat snapshot, then new SL 500 is installed.
		b.HandleAccountUpdateEvent(model.AccountUpdateEvent{
			WalletBalance:    decimal.NewFromFloat(200),
			AvailableBalance: decimal.NewFromFloat(180),
			EventTime:        now,
			Positions: map[string]model.LivePosition{
				"SOLUSDT": {Symbol: "SOLUSDT", Side: model.SideShort, Qty: decimal.NewFromFloat(1.0), EntryPrice: decimal.NewFromFloat(105.0)},
			},
		})
		b.Mu.Lock()
		genShort := b.currentPositionGenerationLocked("SOLUSDT")
		b.Protections["SOLUSDT"] = &model.LivePositionProtection{
			Symbol:         "SOLUSDT",
			Side:           model.SideShort,
			SLOrderID:      500,
			SLClientAlgoID: "ALGO_SL_NEW_500",
			SLPrice:        decimal.NewFromFloat(110.0),
			SLStatus:       model.ProtectionAcked,
			ProtectedQty:   decimal.NewFromFloat(1.0),
		}
		b.OrdersByClient["ALGO_SL_NEW_500"] = &model.LiveOrderRecord{
			ClientOrderID:      "ALGO_SL_NEW_500",
			ExchangeOrderID:    500,
			Symbol:             "SOLUSDT",
			Side:               model.SideLong,
			IsEntry:            false,
			IsAlgo:             true,
			SLPrice:            decimal.NewFromFloat(110.0),
			TargetQty:          decimal.NewFromFloat(1.0),
			Status:             model.StatusNew,
			PositionGeneration: genShort,
			PositionSide:       model.SideShort,
		}
		b.OrdersByExchangeID[500] = b.OrdersByClient["ALGO_SL_NEW_500"]
		b.Mu.Unlock()

		// Late FILLED event for old LONG exit SL 400 AND untracked ALGO_SL_OLD_399 arrive.
		b.HandleUserDataOrderUpdateDetailed(model.OrderTradeUpdateEvent{
			ClientOrderID:   "ALGO_SL_OLD_400",
			ExchangeOrderID: 400,
			Symbol:          "SOLUSDT",
			OrderSide:       model.SideShort,
			Status:          model.StatusFilled,
			CumFilledQty:    decimal.NewFromFloat(1.0),
			AvgPrice:        decimal.NewFromFloat(95.0),
		})
		b.HandleUserDataOrderUpdateDetailed(model.OrderTradeUpdateEvent{
			ClientOrderID:   "ALGO_SL_OLD_399",
			ExchangeOrderID: 399,
			Symbol:          "SOLUSDT",
			OrderSide:       model.SideShort,
			Status:          model.StatusFilled,
			CumFilledQty:    decimal.NewFromFloat(1.0),
			AvgPrice:        decimal.NewFromFloat(95.0),
		})

		b.Mu.Lock()
		qty := b.ActivePositions["SOLUSDT"]
		side := b.PositionSides["SOLUSDT"]
		prot := b.Protections["SOLUSDT"]
		b.Mu.Unlock()
		mu.Lock()
		canceled := append([]int64(nil), canceledSLs...)
		mu.Unlock()
		if !qty.Equal(decimal.NewFromFloat(1.0)) || side != model.SideShort || prot == nil || prot.SLOrderID != 500 || len(canceled) != 0 {
			t.Fatalf("new SHORT position/protection clobbered: qty=%s side=%s prot=%+v canceled=%v", qty, side, prot, canceled)
		}
	})

	t.Run("flip_during_ConfirmPositionZeroFn_aborts_stale_close", func(t *testing.T) {
		b := NewBinanceLiveBroker(LiveBrokerConfig{MaxSlots: 3, AccountLeverage: 5.0})
		defer b.Close()

		var canceledSLs []int64
		var mu sync.Mutex
		b.CancelAlgoOrderFn = func(ctx context.Context, symbol string, algoID int64) error {
			mu.Lock()
			canceledSLs = append(canceledSLs, algoID)
			mu.Unlock()
			return nil
		}
		b.ConfirmPositionZeroFn = func(ctx context.Context, symbol string) (bool, error) {
			// Flip to SHORT 1 and install SL 500 while REST confirm is in flight!
			b.HandleAccountUpdateEvent(model.AccountUpdateEvent{
				WalletBalance:    decimal.NewFromFloat(200),
				AvailableBalance: decimal.NewFromFloat(180),
				EventTime:        now.Add(time.Second),
				Positions: map[string]model.LivePosition{
					"SOLUSDT": {Symbol: "SOLUSDT", Side: model.SideShort, Qty: decimal.NewFromFloat(1.0), EntryPrice: decimal.NewFromFloat(105.0)},
				},
			})
			b.Mu.Lock()
			b.Protections["SOLUSDT"] = &model.LivePositionProtection{
				Symbol:         "SOLUSDT",
				Side:           model.SideShort,
				SLOrderID:      500,
				SLClientAlgoID: "ALGO_SL_NEW_500",
				SLPrice:        decimal.NewFromFloat(110.0),
				SLStatus:       model.ProtectionAcked,
				ProtectedQty:   decimal.NewFromFloat(1.0),
			}
			b.Mu.Unlock()
			return true, nil
		}

		b.Mu.Lock()
		b.ActivePositions["SOLUSDT"] = decimal.NewFromFloat(1.0)
		b.PositionSides["SOLUSDT"] = model.SideLong
		b.PositionEntryPrices["SOLUSDT"] = decimal.NewFromFloat(100.0)
		b.Protections["SOLUSDT"] = &model.LivePositionProtection{
			Symbol:         "SOLUSDT",
			Side:           model.SideLong,
			SLOrderID:      400,
			SLClientAlgoID: "ALGO_SL_OLD_400",
			SLPrice:        decimal.NewFromFloat(95.0),
			SLStatus:       model.ProtectionAcked,
			ProtectedQty:   decimal.NewFromFloat(1.0),
		}
		b.OrdersByClient["ALGO_SL_OLD_400"] = &model.LiveOrderRecord{
			ClientOrderID:   "ALGO_SL_OLD_400",
			ExchangeOrderID: 400,
			Symbol:          "SOLUSDT",
			Side:            model.SideShort,
			IsEntry:         false,
			IsAlgo:          true,
			SLPrice:         decimal.NewFromFloat(95.0),
			TargetQty:       decimal.NewFromFloat(2.0),
			Status:          model.StatusNew,
			PositionSide:    model.SideLong,
		}
		b.OrdersByExchangeID[400] = b.OrdersByClient["ALGO_SL_OLD_400"]
		b.Mu.Unlock()

		// Oversized old exit triggers ConfirmPositionZeroFn.
		b.HandleUserDataOrderUpdateDetailed(model.OrderTradeUpdateEvent{
			ClientOrderID:   "ALGO_SL_OLD_400",
			ExchangeOrderID: 400,
			Symbol:          "SOLUSDT",
			Status:          model.StatusFilled,
			CumFilledQty:    decimal.NewFromFloat(2.0),
			AvgPrice:        decimal.NewFromFloat(95.0),
		})

		b.Mu.Lock()
		qty := b.ActivePositions["SOLUSDT"]
		side := b.PositionSides["SOLUSDT"]
		prot := b.Protections["SOLUSDT"]
		b.Mu.Unlock()
		mu.Lock()
		canceled := append([]int64(nil), canceledSLs...)
		mu.Unlock()
		if !qty.Equal(decimal.NewFromFloat(1.0)) || side != model.SideShort || prot == nil || prot.SLOrderID != 500 || len(canceled) != 0 {
			t.Fatalf("new SHORT position/protection clobbered during REST confirm: qty=%s side=%s prot=%+v canceled=%v", qty, side, prot, canceled)
		}
	})
}

func TestLiveBroker_WSExitPartialCumulativeAccounting(t *testing.T) {
	t.Run("partial_0_3_then_filled_1_0_closes_to_zero_without_account_update", func(t *testing.T) {
		b := NewBinanceLiveBroker(LiveBrokerConfig{MaxSlots: 3, AccountLeverage: 5.0})
		defer b.Close()

		closedCh := make(chan TradeClosedRecord, 2)
		b.OnTradeClosedFn = func(rec TradeClosedRecord) { closedCh <- rec }

		b.Mu.Lock()
		b.ActivePositions["SOLUSDT"] = decimal.NewFromFloat(1.0)
		b.InitialQtys["SOLUSDT"] = decimal.NewFromFloat(1.0)
		b.PositionSides["SOLUSDT"] = model.SideLong
		b.PositionEntryPrices["SOLUSDT"] = decimal.NewFromFloat(100.0)
		b.Protections["SOLUSDT"] = &model.LivePositionProtection{
			Symbol:         "SOLUSDT",
			Side:           model.SideLong,
			SLOrderID:      901,
			SLClientAlgoID: "ALGO_SL_901",
			SLPrice:        decimal.NewFromFloat(95.0),
			SLStatus:       model.ProtectionAcked,
			ProtectedQty:   decimal.NewFromFloat(1.0),
		}
		b.OrdersByClient["ALGO_SL_901"] = &model.LiveOrderRecord{
			ClientOrderID:   "ALGO_SL_901",
			ExchangeOrderID: 901,
			Symbol:          "SOLUSDT",
			Side:            model.SideShort,
			IsEntry:         false,
			SLPrice:         decimal.NewFromFloat(95.0),
			TargetQty:       decimal.NewFromFloat(1.0),
			Status:          model.StatusNew,
			PositionSide:    model.SideLong,
		}
		b.OrdersByExchangeID[901] = b.OrdersByClient["ALGO_SL_901"]
		b.Mu.Unlock()

		b.HandleUserDataOrderUpdateDetailed(model.OrderTradeUpdateEvent{
			ClientOrderID:   "ALGO_SL_901",
			ExchangeOrderID: 901,
			Symbol:          "SOLUSDT",
			Status:          model.StatusPartiallyFilled,
			CumFilledQty:    decimal.NewFromFloat(0.3),
			LastFilledQty:   decimal.NewFromFloat(0.3),
			AvgPrice:        decimal.NewFromFloat(95.0),
			RealizedProfit:  decimal.NewFromFloat(-1.5),
		})
		b.Mu.Lock()
		midQty := b.ActivePositions["SOLUSDT"]
		b.Mu.Unlock()
		if !midQty.Equal(decimal.NewFromFloat(0.7)) {
			t.Fatalf("expected active qty=0.7 after PARTIALLY_FILLED 0.3, got %s", midQty)
		}

		// Duplicate 0.3 and out-of-order 0.2 must NOT double-deduct position or realized PnL.
		b.HandleUserDataOrderUpdateDetailed(model.OrderTradeUpdateEvent{
			ClientOrderID:   "ALGO_SL_901",
			ExchangeOrderID: 901,
			Symbol:          "SOLUSDT",
			Status:          model.StatusPartiallyFilled,
			CumFilledQty:    decimal.NewFromFloat(0.3),
			AvgPrice:        decimal.NewFromFloat(95.0),
			RealizedProfit:  decimal.NewFromFloat(-1.5),
		})
		b.HandleUserDataOrderUpdateDetailed(model.OrderTradeUpdateEvent{
			ClientOrderID:   "ALGO_SL_901",
			ExchangeOrderID: 901,
			Symbol:          "SOLUSDT",
			Status:          model.StatusPartiallyFilled,
			CumFilledQty:    decimal.NewFromFloat(0.2),
			AvgPrice:        decimal.NewFromFloat(95.0),
			RealizedProfit:  decimal.NewFromFloat(-1.0),
		})
		b.Mu.Lock()
		midQtyAfterDup := b.ActivePositions["SOLUSDT"]
		b.Mu.Unlock()
		if !midQtyAfterDup.Equal(decimal.NewFromFloat(0.7)) {
			t.Fatalf("expected duplicate/out-of-order frames NOT to mutate qty, got %s", midQtyAfterDup)
		}

		b.HandleUserDataOrderUpdateDetailed(model.OrderTradeUpdateEvent{
			ClientOrderID:   "ALGO_SL_901",
			ExchangeOrderID: 901,
			Symbol:          "SOLUSDT",
			Status:          model.StatusFilled,
			CumFilledQty:    decimal.NewFromFloat(1.0),
			LastFilledQty:   decimal.NewFromFloat(0.7),
			AvgPrice:        decimal.NewFromFloat(95.0),
			RealizedProfit:  decimal.NewFromFloat(-3.5),
		})
		select {
		case rec := <-closedCh:
			if !rec.Qty.Equal(decimal.NewFromFloat(1.0)) {
				t.Fatalf("expected full closed qty=1.0, got %+v", rec)
			}
		case <-time.After(2 * time.Second):
			t.Fatalf("timed out waiting for full close callback")
		}
		b.Mu.Lock()
		finalQty, stillOpen := b.ActivePositions["SOLUSDT"]
		b.Mu.Unlock()
		if stillOpen || !finalQty.IsZero() {
			t.Fatalf("expected SOLUSDT flat (0) after FILLED 1.0, got stillOpen=%v qty=%s", stillOpen, finalQty)
		}
	})

	t.Run("account_update_first_then_partially_filled_then_filled_no_double_deduct", func(t *testing.T) {
		now := time.Now().UTC()
		b := NewBinanceLiveBroker(LiveBrokerConfig{MaxSlots: 3, AccountLeverage: 5.0})
		defer b.Close()

		closedCh := make(chan TradeClosedRecord, 2)
		b.OnTradeClosedFn = func(rec TradeClosedRecord) { closedCh <- rec }

		b.Mu.Lock()
		b.ActivePositions["ETHUSDT"] = decimal.NewFromFloat(1.0)
		b.InitialQtys["ETHUSDT"] = decimal.NewFromFloat(1.0)
		b.PositionSides["ETHUSDT"] = model.SideLong
		b.PositionEntryPrices["ETHUSDT"] = decimal.NewFromFloat(2000.0)
		b.Protections["ETHUSDT"] = &model.LivePositionProtection{
			Symbol:         "ETHUSDT",
			Side:           model.SideLong,
			TPOrderID:      902,
			TPClientAlgoID: "ALGO_TP_902",
			TPPrice:        decimal.NewFromFloat(2200.0),
			TPStatus:       model.ProtectionAcked,
			ProtectedQty:   decimal.NewFromFloat(1.0),
		}
		b.OrdersByClient["ALGO_TP_902"] = &model.LiveOrderRecord{
			ClientOrderID:   "ALGO_TP_902",
			ExchangeOrderID: 902,
			Symbol:          "ETHUSDT",
			Side:            model.SideShort,
			IsEntry:         false,
			TPPrice:         decimal.NewFromFloat(2200.0),
			TargetQty:       decimal.NewFromFloat(1.0),
			Status:          model.StatusNew,
			PositionSide:    model.SideLong,
		}
		b.OrdersByExchangeID[902] = b.OrdersByClient["ALGO_TP_902"]
		b.Mu.Unlock()

		// 1) ACCOUNT_UPDATE arrives FIRST shrinking pos to 0.7 (LastAccountPosPrevQty = 1.0).
		b.HandleAccountUpdateEvent(model.AccountUpdateEvent{
			WalletBalance:    decimal.NewFromFloat(260),
			AvailableBalance: decimal.NewFromFloat(200),
			EventTime:        now,
			Positions: map[string]model.LivePosition{
				"ETHUSDT": {Symbol: "ETHUSDT", Side: model.SideLong, Qty: decimal.NewFromFloat(0.7), EntryPrice: decimal.NewFromFloat(2000.0)},
			},
		})
		// 2) PARTIALLY_FILLED 0.3 arrives after ACCOUNT_UPDATE -> must stay 0.7 (not 0.4!).
		b.HandleUserDataOrderUpdateDetailed(model.OrderTradeUpdateEvent{
			ClientOrderID:   "ALGO_TP_902",
			ExchangeOrderID: 902,
			Symbol:          "ETHUSDT",
			Status:          model.StatusPartiallyFilled,
			CumFilledQty:    decimal.NewFromFloat(0.3),
			AvgPrice:        decimal.NewFromFloat(2200.0),
			RealizedProfit:  decimal.NewFromFloat(60.0),
		})
		b.Mu.Lock()
		midQty := b.ActivePositions["ETHUSDT"]
		b.Mu.Unlock()
		if !midQty.Equal(decimal.NewFromFloat(0.7)) {
			t.Fatalf("expected ETHUSDT qty=0.7 without double-deduction, got %s", midQty)
		}

		// 3) Final FILLED 1.0 arrives -> closes cleanly to 0.
		b.HandleUserDataOrderUpdateDetailed(model.OrderTradeUpdateEvent{
			ClientOrderID:   "ALGO_TP_902",
			ExchangeOrderID: 902,
			Symbol:          "ETHUSDT",
			Status:          model.StatusFilled,
			CumFilledQty:    decimal.NewFromFloat(1.0),
			AvgPrice:        decimal.NewFromFloat(2200.0),
			RealizedProfit:  decimal.NewFromFloat(140.0),
		})
		select {
		case rec := <-closedCh:
			if !rec.Qty.Equal(decimal.NewFromFloat(1.0)) {
				t.Fatalf("expected closed qty=1.0, got %+v", rec)
			}
		case <-time.After(2 * time.Second):
			t.Fatalf("timed out waiting for ETHUSDT close callback")
		}
		b.Mu.Lock()
		finalQty, stillOpen := b.ActivePositions["ETHUSDT"]
		b.Mu.Unlock()
		if stillOpen || !finalQty.IsZero() {
			t.Fatalf("expected ETHUSDT flat after FILLED 1.0, got stillOpen=%v qty=%s", stillOpen, finalQty)
		}
	})
}

func TestLiveBroker_UntrackedOldEmergencyHTTP_DoesNotCloseNewPositionOrCancelSL(t *testing.T) {
	now := time.Now().UTC().Truncate(time.Millisecond)
	sym := "SOLUSDT"
	oldTime := now.Add(-time.Minute)
	cid := model.FormatClientID("live_emg", sym, oldTime)

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/fapi/v1/order" || r.URL.Query().Get("origClientOrderId") != cid {
			http.NotFound(w, r)
			return
		}
		fmt.Fprintf(w, `{"symbol":"SOLUSDT","orderId":399,"clientOrderId":"%s","side":"SELL","reduceOnly":true,"status":"FILLED","origQty":"1","executedQty":"1","price":"0","avgPrice":"92","time":%d,"updateTime":%d}`, cid, oldTime.UnixMilli(), oldTime.UnixMilli())
	}))
	defer srv.Close()

	b := NewBinanceLiveBroker(LiveBrokerConfig{MaxSlots: 6, AccountLeverage: 5})
	defer b.Close()

	b.HandleAccountUpdateEvent(model.AccountUpdateEvent{
		EventTime:        now,
		WalletBalance:    decimal.NewFromInt(200),
		AvailableBalance: decimal.NewFromInt(180),
		Positions: map[string]model.LivePosition{
			sym: {Symbol: sym, Side: model.SideLong, Qty: decimal.NewFromInt(1), EntryPrice: decimal.NewFromInt(120)},
		},
	})
	b.RestoreOpenPosition(&LiveOpenPosition{
		Symbol:         sym,
		Side:           model.SideLong,
		Qty:            decimal.NewFromInt(1),
		InitialQty:     decimal.NewFromInt(1),
		EntryPrice:     decimal.NewFromInt(120),
		SLOrderID:      500,
		SLClientAlgoID: "ALGO_SL_FRESH",
		SLPrice:        decimal.NewFromInt(110),
		OpenTime:       now,
		StrategyID:     strategy.StrategyIDSLV6H8TrendLong,
	})

	client := exchange.NewClient(srv.URL, "synthetic", "fake")
	b.QueryOrderFn = client.QueryOrder
	var cancelID int64
	b.CancelAlgoOrderFn = func(ctx context.Context, s string, id int64) error {
		cancelID = id
		return nil
	}

	b.HandleUserDataOrderUpdateDetailed(model.OrderTradeUpdateEvent{
		ClientOrderID:   cid,
		ExchangeOrderID: 399,
		Symbol:          sym,
		OrderSide:       model.SideShort,
		Status:          model.StatusFilled,
		CumFilledQty:    decimal.NewFromInt(1),
		AvgPrice:        decimal.NewFromInt(92),
	})

	b.Mu.Lock()
	defer b.Mu.Unlock()
	if b.Protections[sym] == nil || cancelID != 0 || !b.ActivePositions[sym].Equal(decimal.NewFromInt(1)) {
		t.Fatalf("stale historical live_emg must not close new LONG or cancel SL: qty=%s prot=%v cancel=%d",
			b.ActivePositions[sym], b.Protections[sym], cancelID)
	}
}

func TestLiveBroker_DuplicatePartialPositionExitHTTP_IsIdempotent(t *testing.T) {
	now := time.Now().UTC().Truncate(time.Millisecond)
	sym := "SOLUSDT"
	emgTime := now.Add(time.Second)
	cid := model.FormatClientID("live_emg", sym, emgTime)

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/fapi/v1/order" || r.URL.Query().Get("origClientOrderId") != cid {
			http.NotFound(w, r)
			return
		}
		fmt.Fprintf(w, `{"symbol":"SOLUSDT","orderId":399,"clientOrderId":"%s","side":"SELL","reduceOnly":true,"status":"FILLED","origQty":"0.5","executedQty":"0.5","price":"0","avgPrice":"92","time":%d,"updateTime":%d}`, cid, emgTime.UnixMilli(), emgTime.UnixMilli())
	}))
	defer srv.Close()

	b := NewBinanceLiveBroker(LiveBrokerConfig{MaxSlots: 6, AccountLeverage: 5})
	defer b.Close()

	b.HandleAccountUpdateEvent(model.AccountUpdateEvent{
		EventTime:        now,
		WalletBalance:    decimal.NewFromInt(200),
		AvailableBalance: decimal.NewFromInt(180),
		Positions: map[string]model.LivePosition{
			sym: {Symbol: sym, Side: model.SideLong, Qty: decimal.NewFromInt(1), EntryPrice: decimal.NewFromInt(120)},
		},
	})
	b.RestoreOpenPosition(&LiveOpenPosition{
		Symbol:         sym,
		Side:           model.SideLong,
		Qty:            decimal.NewFromInt(1),
		InitialQty:     decimal.NewFromInt(1),
		EntryPrice:     decimal.NewFromInt(120),
		SLOrderID:      500,
		SLClientAlgoID: "ALGO_SL_FRESH",
		SLPrice:        decimal.NewFromInt(110),
		OpenTime:       now,
		StrategyID:     strategy.StrategyIDSLV6H8TrendLong,
	})

	client := exchange.NewClient(srv.URL, "synthetic", "fake")
	b.QueryOrderFn = client.QueryOrder
	var cancelID int64
	b.CancelAlgoOrderFn = func(ctx context.Context, s string, id int64) error {
		cancelID = id
		return nil
	}
	b.ConfirmPositionZeroFn = func(context.Context, string) (bool, error) { return false, nil }

	evt := model.OrderTradeUpdateEvent{
		ClientOrderID:   cid,
		ExchangeOrderID: 399,
		Symbol:          sym,
		OrderSide:       model.SideShort,
		Status:          model.StatusFilled,
		CumFilledQty:    decimal.NewFromFloat(0.5),
		AvgPrice:        decimal.NewFromInt(92),
	}
	b.HandleUserDataOrderUpdateDetailed(evt)
	b.Mu.Lock()
	firstRem := b.ActivePositions[sym]
	b.Mu.Unlock()
	if !firstRem.Equal(decimal.NewFromFloat(0.5)) {
		t.Fatalf("expected 0.5 remaining after first partial exit fill, got %s", firstRem)
	}

	b.HandleUserDataOrderUpdateDetailed(evt)
	b.Mu.Lock()
	defer b.Mu.Unlock()
	if b.Protections[sym] == nil || cancelID != 0 || !b.ActivePositions[sym].Equal(decimal.NewFromFloat(0.5)) {
		t.Fatalf("duplicate 0.5 exit fill must be idempotent: qty=%s prot=%v cancel=%d",
			b.ActivePositions[sym], b.Protections[sym], cancelID)
	}
}

func TestLiveBroker_StaleSameSideReopenedDuringQueryOrder_AndTP1WrongSide(t *testing.T) {
	cases := []string{
		"missing_old_emergency_rest_success",
		"missing_old_emergency_rest_failed",
		"reopened_during_query",
		"tp1_wrong_side",
		"tp1_mismatched_active_id",
	}
	for _, tc := range cases {
		t.Run(tc, func(t *testing.T) {
			b := NewBinanceLiveBroker(LiveBrokerConfig{MaxSlots: 6, AccountLeverage: 5})
			defer b.Close()
			now := time.Now().UTC()
			seed := func() {
				b.Mu.Lock()
				defer b.Mu.Unlock()
				b.bumpPositionGenerationLocked("SOLUSDT")
				b.PositionOpenTimes["SOLUSDT"] = now
				b.PositionSides["SOLUSDT"] = model.SideLong
				b.ActivePositions["SOLUSDT"] = decimal.NewFromInt(1)
				b.PositionEntryPrices["SOLUSDT"] = decimal.NewFromInt(120)
				b.InitialQtys["SOLUSDT"] = decimal.NewFromInt(1)
				b.Protections["SOLUSDT"] = &model.LivePositionProtection{
					Symbol:           "SOLUSDT",
					Side:             model.SideLong,
					SLOrderID:        500,
					SLClientAlgoID:   "ALGOSL_FRESH",
					SLPrice:          decimal.NewFromInt(110),
					SLStatus:         model.ProtectionAcked,
					ProtectedQty:     decimal.NewFromInt(1),
					TP1OrderID:       888,
					TP1ClientOrderID: "ALGO_TP1_ACTIVE",
				}
			}
			seed()

			var cancelID int64
			b.CancelAlgoOrderFn = func(ctx context.Context, s string, id int64) error {
				cancelID = id
				return nil
			}
			evt := model.OrderTradeUpdateEvent{
				ClientOrderID:   "live_emg_old123",
				ExchangeOrderID: 399,
				Symbol:          "SOLUSDT",
				OrderSide:       model.SideShort,
				Status:          model.StatusFilled,
				CumFilledQty:    decimal.NewFromInt(1),
				AvgPrice:        decimal.NewFromInt(92),
			}
			if tc == "tp1_wrong_side" {
				evt.ClientOrderID = "ALGO_TP1_OLD"
				evt.OrderSide = model.SideLong
			} else if tc == "tp1_mismatched_active_id" {
				evt.ClientOrderID = "ALGO_TP1_OLD"
				evt.OrderSide = model.SideShort
				evt.ExchangeOrderID = 777
			}
			b.QueryOrderFn = func(ctx context.Context, s, c string) (*model.LiveOrderRecord, error) {
				if tc == "missing_old_emergency_rest_failed" {
					return nil, context.DeadlineExceeded
				}
				if tc == "reopened_during_query" {
					b.ClearSymbolState("SOLUSDT")
					seed()
					return &model.LiveOrderRecord{
						ClientOrderID:       c,
						ExchangeOrderID:     399,
						Symbol:              s,
						Side:                model.SideShort,
						IsEntry:             false,
						Status:              model.StatusFilled,
						CumulativeFilledQty: decimal.NewFromInt(1),
						TargetQty:           decimal.NewFromInt(1),
						AvgPrice:            decimal.NewFromInt(92),
						CreatedAt:           now.Add(time.Second),
					}, nil
				}
				return &model.LiveOrderRecord{
					ClientOrderID:       c,
					ExchangeOrderID:     399,
					Symbol:              s,
					Side:                model.SideShort,
					IsEntry:             false,
					Status:              model.StatusFilled,
					CumulativeFilledQty: decimal.NewFromInt(1),
					TargetQty:           decimal.NewFromInt(1),
					AvgPrice:            decimal.NewFromInt(92),
					CreatedAt:           now.Add(-time.Minute),
				}, nil
			}

			b.HandleUserDataOrderUpdateDetailed(evt)
			b.Mu.Lock()
			defer b.Mu.Unlock()
			if b.Protections["SOLUSDT"] == nil || cancelID != 0 || !b.ActivePositions["SOLUSDT"].Equal(decimal.NewFromInt(1)) {
				t.Fatalf("%s: expected position 1@120 & SL 500 preserved, got qty=%s prot=%v cancel=%d",
					tc, b.ActivePositions["SOLUSDT"], b.Protections["SOLUSDT"], cancelID)
			}
		})
	}
}

func TestLiveBroker_PendingStrategyExitRetry_GuardsExposureIncreaseAndAllowsPartialClose(t *testing.T) {
	now := time.Now().UTC()
	seed := func(b *BinanceLiveBroker) {
		b.Mu.Lock()
		b.ActivePositions["SOLUSDT"] = decimal.NewFromInt(1)
		b.PositionSides["SOLUSDT"] = model.SideLong
		b.PositionEntryPrices["SOLUSDT"] = decimal.NewFromInt(100)
		b.PositionStrategyIDs["SOLUSDT"] = strategy.StrategyIDSLV6H8TrendLong
		b.PositionClientOrderIDs["SOLUSDT"] = "CID_1"
		b.PositionOpenTimes["SOLUSDT"] = now.Add(-time.Hour)
		b.Protections["SOLUSDT"] = &model.LivePositionProtection{
			Symbol:       "SOLUSDT",
			Side:         model.SideLong,
			SLOrderID:    500,
			SLPrice:      decimal.NewFromInt(94),
			SLStatus:     model.ProtectionAcked,
			ProtectedQty: decimal.NewFromInt(1),
		}
		b.latchPendingStrategyExitLocked("SOLUSDT", strategy.StrategyIDSLV6H8TrendLong, "H8_EMA50_EXIT", model.SideLong, now.Add(-time.Minute))
		b.Mu.Unlock()
	}

	t.Run("rejects_when_refresh_increases_qty_or_changes_entry", func(t *testing.T) {
		b := NewBinanceLiveBroker(LiveBrokerConfig{MaxSlots: 6, AccountLeverage: 5})
		defer b.Close()
		seed(b)
		var closes atomic.Int32
		b.EmergencyMarketCloseFn = func(ctx context.Context, sym string, side model.Side, qty decimal.Decimal, reason string) error {
			closes.Add(1)
			return nil
		}
		b.FetchAccountFn = func(ctx context.Context) (decimal.Decimal, decimal.Decimal, decimal.Decimal, map[string]model.LivePosition, error) {
			return decimal.NewFromInt(200), decimal.Zero, decimal.NewFromInt(100), map[string]model.LivePosition{
				"SOLUSDT": {Symbol: "SOLUSDT", Side: model.SideLong, Qty: decimal.NewFromInt(2), EntryPrice: decimal.NewFromInt(130)},
			}, nil
		}
		b.ProcessPendingStrategyExits(now)
		waitLiveBrokerAsync(b)
		if closes.Load() != 0 {
			t.Fatalf("expected stale pending exit NOT dispatched after exposure change, got %d", closes.Load())
		}
	})

	t.Run("allows_verified_partial_reduction_same_entry", func(t *testing.T) {
		b := NewBinanceLiveBroker(LiveBrokerConfig{MaxSlots: 6, AccountLeverage: 5})
		defer b.Close()
		seed(b)
		var closedQty decimal.Decimal
		var mu sync.Mutex
		b.EmergencyMarketCloseFn = func(ctx context.Context, sym string, side model.Side, qty decimal.Decimal, reason string) error {
			mu.Lock()
			closedQty = qty
			mu.Unlock()
			return nil
		}
		b.FetchAccountFn = func(ctx context.Context) (decimal.Decimal, decimal.Decimal, decimal.Decimal, map[string]model.LivePosition, error) {
			return decimal.NewFromInt(200), decimal.Zero, decimal.NewFromInt(150), map[string]model.LivePosition{
				"SOLUSDT": {Symbol: "SOLUSDT", Side: model.SideLong, Qty: decimal.NewFromFloat(0.4), EntryPrice: decimal.NewFromInt(100)},
			}, nil
		}
		b.ProcessPendingStrategyExits(now)
		waitLiveBrokerAsync(b)
		mu.Lock()
		got := closedQty
		mu.Unlock()
		if !got.Equal(decimal.NewFromFloat(0.4)) {
			t.Fatalf("expected partial close retry for remaining 0.4, got %s", got)
		}
	})
}

func TestLiveBroker_PartialExitAccountUpdateOverlap(t *testing.T) {
	cases := []string{
		"duplicate_final_after_partial_position_exit",
		"snapshot_reduced_before_missing_chunk",
		"duplicate_partial_before_full",
		"partial_chunk_overlap_triggers_reconcile",
	}
	for _, tc := range cases {
		t.Run(tc, func(t *testing.T) {
			b := NewBinanceLiveBroker(LiveBrokerConfig{MaxSlots: 3, AccountLeverage: 5})
			defer b.Close()

			b.Mu.Lock()
			b.PositionSides["SOLUSDT"] = model.SideLong
			b.PositionEntryPrices["SOLUSDT"] = decimal.NewFromInt(100)
			b.ActivePositions["SOLUSDT"] = decimal.NewFromInt(1)
			b.InitialQtys["SOLUSDT"] = decimal.NewFromInt(1)
			b.Protections["SOLUSDT"] = &model.LivePositionProtection{
				Symbol:         "SOLUSDT",
				Side:           model.SideLong,
				SLOrderID:      101,
				SLClientAlgoID: "ALGO_SL_OLD",
				SLPrice:        decimal.NewFromInt(95),
				SLStatus:       model.ProtectionAcked,
				ProtectedQty:   decimal.NewFromInt(1),
			}
			b.OrdersByClient["ALGO_SL_OLD"] = &model.LiveOrderRecord{
				ClientOrderID:   "ALGO_SL_OLD",
				ExchangeOrderID: 101,
				Symbol:          "SOLUSDT",
				Side:            model.SideShort,
				IsEntry:         false,
				IsAlgo:          true,
				SLPrice:         decimal.NewFromInt(95),
				Status:          model.StatusNew,
				TargetQty:       decimal.NewFromFloat(0.5),
				PositionSide:    model.SideLong,
			}
			b.OrdersByExchangeID[101] = b.OrdersByClient["ALGO_SL_OLD"]
			b.Mu.Unlock()

			b.QueryOrderFn = func(ctx context.Context, s, c string) (*model.LiveOrderRecord, error) {
				return &model.LiveOrderRecord{
					ClientOrderID:       c,
					ExchangeOrderID:     101,
					Symbol:              s,
					Side:                model.SideShort,
					IsEntry:             false,
					Status:              model.StatusFilled,
					TargetQty:           decimal.NewFromFloat(0.5),
					CumulativeFilledQty: decimal.NewFromFloat(0.5),
					AvgPrice:            decimal.NewFromInt(99),
				}, nil
			}
			var refreshes atomic.Int32
			var fetchMu sync.Mutex
			fetchQty := decimal.NewFromFloat(0.5)
			setFetchQty := func(q float64) {
				fetchMu.Lock()
				fetchQty = decimal.NewFromFloat(q)
				fetchMu.Unlock()
			}
			b.FetchAccountFn = func(ctx context.Context) (decimal.Decimal, decimal.Decimal, decimal.Decimal, map[string]model.LivePosition, error) {
				refreshes.Add(1)
				fetchMu.Lock()
				q := fetchQty
				fetchMu.Unlock()
				return decimal.NewFromInt(200), decimal.Zero, decimal.NewFromInt(190), map[string]model.LivePosition{
					"SOLUSDT": {Symbol: "SOLUSDT", Side: model.SideLong, EntryPrice: decimal.NewFromInt(100), Qty: q},
				}, nil
			}

			finalEvt := model.OrderTradeUpdateEvent{
				ClientOrderID:   "ALGO_SL_OLD",
				ExchangeOrderID: 101,
				Symbol:          "SOLUSDT",
				OrderSide:       model.SideShort,
				Status:          model.StatusFilled,
				CumFilledQty:    decimal.NewFromFloat(0.5),
				AvgPrice:        decimal.NewFromInt(99),
			}

			switch tc {
			case "duplicate_final_after_partial_position_exit":
				b.HandleUserDataOrderUpdateDetailed(finalEvt)
			case "snapshot_reduced_before_missing_chunk":
				b.HandleAccountUpdateEvent(model.AccountUpdateEvent{
					EventTime:     time.Now().UTC(),
					WalletBalance: decimal.NewFromInt(200),
					Positions: map[string]model.LivePosition{
						"SOLUSDT": {Symbol: "SOLUSDT", Side: model.SideLong, EntryPrice: decimal.NewFromInt(100), Qty: decimal.NewFromFloat(0.7)},
					},
				})
			case "duplicate_partial_before_full":
				part := finalEvt
				part.Status = model.StatusPartiallyFilled
				part.CumFilledQty = decimal.NewFromFloat(0.3)
				b.HandleUserDataOrderUpdateDetailed(part)
				b.HandleUserDataOrderUpdateDetailed(part)
			case "partial_chunk_overlap_triggers_reconcile":
				setFetchQty(0.8)
				b.HandleAccountUpdateEvent(model.AccountUpdateEvent{
					EventTime:     time.Now().UTC(),
					WalletBalance: decimal.NewFromInt(200),
					Positions: map[string]model.LivePosition{
						"SOLUSDT": {Symbol: "SOLUSDT", Side: model.SideLong, EntryPrice: decimal.NewFromInt(100), Qty: decimal.NewFromFloat(0.8)},
					},
				})
				waitLiveBrokerAsync(b)
				refreshes.Store(0)
				setFetchQty(0.6)
				part := finalEvt
				part.Status = model.StatusPartiallyFilled
				part.CumFilledQty = decimal.NewFromFloat(0.4)
				b.HandleUserDataOrderUpdateDetailed(part)
				waitLiveBrokerAsync(b)
				b.Mu.Lock()
				midQty := b.ActivePositions["SOLUSDT"]
				b.Mu.Unlock()
				if !midQty.Equal(decimal.NewFromFloat(0.6)) {
					t.Fatalf("partial overlap after 0.8 snapshot and 0.4 cumFill: want 0.6, got %s", midQty)
				}
				if refreshes.Load() == 0 {
					t.Fatalf("expected PARTIALLY_FILLED overlap to trigger async RefreshAccount reconcile")
				}
				setFetchQty(0.5)
			}

			b.HandleUserDataOrderUpdateDetailed(finalEvt)
			waitLiveBrokerAsync(b)

			b.Mu.Lock()
			defer b.Mu.Unlock()
			if !b.ActivePositions["SOLUSDT"].Equal(decimal.NewFromFloat(0.5)) || b.Protections["SOLUSDT"] == nil {
				t.Fatalf("%s: expected qty=0.5 & protection kept, got qty=%s prot=%v",
					tc, b.ActivePositions["SOLUSDT"], b.Protections["SOLUSDT"])
			}
			if (tc == "snapshot_reduced_before_missing_chunk" || tc == "partial_chunk_overlap_triggers_reconcile") && refreshes.Load() == 0 {
				t.Fatalf("%s: expected partial overlap to trigger async RefreshAccount reconcile", tc)
			}
		})
	}
}

func TestDryRunBroker_SlippageAndOrderLifecycleTelemetry(t *testing.T) {
	b := NewDryRunBroker(decimal.NewFromFloat(200), DryRunConfig{
		MaxSlots:        6,
		AccountLeverage: 5,
		MakerFeeRate:    0.0002,
		TakerFeeRate:    0.0005,
		SlippageRate:    0.0002,
		EntryOrderType:  "LIMIT",
		TrailingEnabled: false,
	})
	defer b.Close()

	var mu sync.Mutex
	var slipLogs []model.ExecutionSlippageRecord
	lifeByID := make(map[string][]model.ExecutionOrderLifecycle)
	b.OnSlippageRecordedFn = func(rec model.ExecutionSlippageRecord) {
		mu.Lock()
		slipLogs = append(slipLogs, rec)
		mu.Unlock()
	}
	b.OnOrderLifecycleFn = func(rec model.ExecutionOrderLifecycle) {
		mu.Lock()
		lifeByID[rec.ClientOrderID] = append(lifeByID[rec.ClientOrderID], rec)
		mu.Unlock()
	}

	t0 := time.Date(2026, 12, 15, 0, 0, 0, 0, time.UTC)

	// 1. SLV2 LIMIT filled -> closed by STOP_LOSS (logs ENTRY_LIMIT + EXIT_SL + SUBMITTED -> FILLED)
	ok, err := b.SubmitLimitEntry(model.OrderIntent{
		ClientOrderID:  "DRY_SLV2_FILL",
		Symbol:         "ETHUSDT",
		Side:           model.SideLong,
		StrategyID:     "SLV2_CTA4H_L_100M",
		EntryOrderType: "LIMIT",
		LimitPrice:     decimal.NewFromFloat(100.0),
		SLPrice:        decimal.NewFromFloat(95.0),
		Qty:            decimal.NewFromFloat(0.2),
		LimitTTL:       4 * time.Hour,
		CreatedAt:      t0,
	})
	if !ok || err != nil {
		t.Fatalf("SubmitLimitEntry fill case failed: ok=%v err=%v", ok, err)
	}
	b.OnRealtimeTick("ETHUSDT", 99.8, 100.2, 100.0, 99.9, 1.0, true, t0.Add(5*time.Minute))
	b.OnRealtimeTick("ETHUSDT", 94.8, 95.0, 94.9, 94.9, 1.0, true, t0.Add(15*time.Minute))

	// 2. SLV2 LIMIT expired unfiltered (timeout) -> logs SUBMITTED -> EXPIRED (TIMEOUT)
	ok, err = b.SubmitLimitEntry(model.OrderIntent{
		ClientOrderID:  "DRY_SLV2_EXP",
		Symbol:         "SOLUSDT",
		Side:           model.SideLong,
		StrategyID:     "SLV2_CTA4H_L_100M",
		EntryOrderType: "LIMIT",
		LimitPrice:     decimal.NewFromFloat(50.0),
		SLPrice:        decimal.NewFromFloat(47.0),
		Qty:            decimal.NewFromFloat(0.5),
		LimitTTL:       4 * time.Hour,
		CreatedAt:      t0.Add(20 * time.Minute),
	})
	if !ok || err != nil {
		t.Fatalf("SubmitLimitEntry expired case failed: ok=%v err=%v", ok, err)
	}
	b.CheckTimeouts(t0.Add(5 * time.Hour))

	// 3. SLV6 MARKET entry -> logs ENTRY_MARKET + FILLED
	ok, err = b.SubmitLimitEntry(model.OrderIntent{
		ClientOrderID:  "DRY_SLV6_MKT",
		Symbol:         "XRPUSDT",
		Side:           model.SideLong,
		StrategyID:     "SLV6_H8TREND_L",
		EntryOrderType: "MARKET",
		LimitPrice:     decimal.NewFromFloat(2.0),
		SLPrice:        decimal.NewFromFloat(1.85),
		Qty:            decimal.NewFromFloat(10.0),
		CreatedAt:      t0.Add(6 * time.Hour),
	})
	if !ok || err != nil {
		t.Fatalf("SubmitLimitEntry market case failed: ok=%v err=%v", ok, err)
	}

	b.Close()

	mu.Lock()
	defer mu.Unlock()

	if len(slipLogs) != 3 {
		t.Fatalf("expected 3 slippage records (ENTRY_LIMIT, EXIT_SL, ENTRY_MARKET), got %d: %+v", len(slipLogs), slipLogs)
	}
	kinds := map[string]model.ExecutionSlippageRecord{}
	for _, s := range slipLogs {
		if s.Mode != "DRY_RUN" {
			t.Fatalf("expected DRY_RUN mode on slippage record, got %+v", s)
		}
		kinds[s.Kind] = s
	}
	for _, reqKind := range []string{"ENTRY_LIMIT", "EXIT_SL", "ENTRY_MARKET"} {
		if _, exists := kinds[reqKind]; !exists {
			t.Fatalf("missing slippage kind %s in %+v", reqKind, slipLogs)
		}
	}
	if kinds["ENTRY_MARKET"].Sleeve != "SLV6" || kinds["ENTRY_MARKET"].SlippageBps <= 0 {
		t.Fatalf("expected positive ENTRY_MARKET slippage for SLV6, got %+v", kinds["ENTRY_MARKET"])
	}

	fillEvents := lifeByID["DRY_SLV2_FILL"]
	if len(fillEvents) != 2 || fillEvents[0].Status != "SUBMITTED" || fillEvents[1].Status != "FILLED" {
		t.Fatalf("expected SUBMITTED -> FILLED for DRY_SLV2_FILL, got %+v", fillEvents)
	}
	expEvents := lifeByID["DRY_SLV2_EXP"]
	if len(expEvents) != 2 || expEvents[0].Status != "SUBMITTED" || expEvents[1].Status != "EXPIRED" || expEvents[1].TerminalReason != "TIMEOUT" {
		t.Fatalf("expected SUBMITTED -> EXPIRED(TIMEOUT) for DRY_SLV2_EXP, got %+v", expEvents)
	}
	mktEvents := lifeByID["DRY_SLV6_MKT"]
	if len(mktEvents) != 1 || mktEvents[0].Status != "FILLED" || mktEvents[0].OrderType != "MARKET" {
		t.Fatalf("expected single FILLED lifecycle for MARKET order, got %+v", mktEvents)
	}
}

func TestDryRunBroker_AtomicCloseSerializesAfterSaveAndSkipsLegacyCallbacks(t *testing.T) {
	b := NewDryRunBroker(decimal.NewFromFloat(200), DryRunConfig{
		MaxSlots:        3,
		AccountLeverage: 5,
		EntryOrderType:  "MARKET",
		TrailingEnabled: false,
	})
	var mu sync.Mutex
	var events []string
	b.OnPositionSavedFn = func(pos VirtualOpenPosition) {
		mu.Lock()
		events = append(events, "SAVE:"+pos.Symbol)
		mu.Unlock()
	}
	b.OnPositionDeletedFn = func(id string) {
		mu.Lock()
		events = append(events, "DELETE:"+id)
		mu.Unlock()
	}
	b.OnTradeClosedFn = func(rec TradeClosedRecord) {
		mu.Lock()
		events = append(events, "LEGACY_CLOSE:"+rec.ClientOrderID)
		mu.Unlock()
	}
	b.OnTradeCloseAtomicFn = func(rec TradeClosedRecord) error {
		mu.Lock()
		events = append(events, "ATOMIC_CLOSE:"+rec.ClientOrderID)
		mu.Unlock()
		return nil
	}

	t0 := time.Date(2026, 12, 24, 12, 0, 0, 0, time.UTC)
	ok, err := b.SubmitLimitEntry(model.OrderIntent{
		ClientOrderID:  "DRY_ATOM_SERIAL",
		Symbol:         "SOLUSDT",
		Side:           model.SideLong,
		StrategyID:     "SLV6_H8TREND_L",
		EntryOrderType: "MARKET",
		LimitPrice:     decimal.NewFromFloat(100),
		SLPrice:        decimal.NewFromFloat(95),
		Qty:            decimal.NewFromFloat(0.2),
		CreatedAt:      t0,
	})
	if !ok || err != nil {
		t.Fatalf("SubmitLimitEntry failed: ok=%v err=%v", ok, err)
	}
	b.OnRealtimeTick("SOLUSDT", 94.5, 94.6, 94.5, 94.5, 1, true, t0.Add(time.Minute))
	b.Close()

	mu.Lock()
	defer mu.Unlock()
	if len(events) < 2 || events[0] != "SAVE:SOLUSDT" || events[len(events)-1] != "ATOMIC_CLOSE:DRY_ATOM_SERIAL" {
		t.Fatalf("expected FIFO SAVE -> ATOMIC_CLOSE, got %v", events)
	}
	for _, ev := range events {
		if strings.HasPrefix(ev, "DELETE:") || strings.HasPrefix(ev, "LEGACY_CLOSE:") {
			t.Fatalf("expected legacy delete/close callbacks skipped when OnTradeCloseAtomicFn wired, got %v", events)
		}
	}
}

func TestLiveBroker_DiscardsAccountUpdateWithOlderExchangeEventTime(t *testing.T) {
	b := NewBinanceLiveBroker(LiveBrokerConfig{MaxSlots: 3, AccountLeverage: 5, MaxDailyDrawdownPct: -0.05})
	defer b.Close()

	base := time.Date(2026, 12, 24, 12, 0, 0, 0, time.UTC)
	b.HandleAccountUpdateEvent(model.AccountUpdateEvent{
		WalletBalance:     decimal.NewFromFloat(250),
		EventTime:         base,
		ExchangeEventTime: base.Add(10 * time.Second),
		IsFullSnapshot:    false,
	})
	// Arrives later locally (+5s), but carries an older exchange timestamp (+2s < +10s) -> must be ignored.
	b.HandleAccountUpdateEvent(model.AccountUpdateEvent{
		WalletBalance:     decimal.NewFromFloat(100),
		EventTime:         base.Add(5 * time.Second),
		ExchangeEventTime: base.Add(2 * time.Second),
		IsFullSnapshot:    false,
	})

	b.Mu.Lock()
	defer b.Mu.Unlock()
	if !b.WalletBalanceUSDT.Equal(decimal.NewFromFloat(250)) {
		t.Fatalf("expected older ExchangeEventTime update discarded and balance=250 kept, got %s", b.WalletBalanceUSDT)
	}
}

func TestLiveBroker_SecondPartialFillDoesNotLoosenTrailedSL(t *testing.T) {
	d := decimal.NewFromFloat
	b := NewBinanceLiveBroker(LiveBrokerConfig{
		MaxSlots: 3, MaxDailyDrawdownPct: -0.05, AccountLeverage: 5, EntryOrderType: "LIMIT",
		TrailingEnabled: true, ChandelierTrailing: true, TrailingDistanceATR: 2.0,
	})
	defer b.Close()

	type liveSL struct {
		qty   decimal.Decimal
		price decimal.Decimal
	}
	var mu sync.Mutex
	live := map[int64]liveSL{}
	var nextID int64 = 100
	b.PlaceEntryFn = func(ctx context.Context, in model.OrderIntent) (int64, error) { return 1, nil }
	b.PlaceAlgoOrderFn = func(ctx context.Context, s string, side model.Side, typ string, q, p decimal.Decimal, c string) (int64, error) {
		mu.Lock()
		defer mu.Unlock()
		nextID++
		live[nextID] = liveSL{qty: q, price: p}
		return nextID, nil
	}
	b.CancelAlgoOrderFn = func(ctx context.Context, s string, id int64) error {
		mu.Lock()
		defer mu.Unlock()
		delete(live, id)
		return nil
	}
	b.HandleAccountUpdate(d(1000), decimal.Zero, d(1000), nil, time.Now().UTC())
	sym := "AAAUSDT"
	ok, err := b.SubmitLimitEntry(model.OrderIntent{
		ClientOrderID: "BOT_X1", Symbol: sym, Side: model.SideLong, StrategyID: "SLV2",
		EntryOrderType: "LIMIT", Qty: d(10), LimitPrice: d(100), SLPrice: d(96), ATRAtEntry: d(2),
	})
	if !ok || err != nil {
		t.Fatalf("SubmitLimitEntry failed: ok=%v err=%v", ok, err)
	}
	waitFor := func(desc string, fn func() bool) {
		t.Helper()
		deadline := time.Now().Add(4 * time.Second)
		for time.Now().Before(deadline) {
			if fn() {
				return
			}
			time.Sleep(10 * time.Millisecond)
		}
		t.Fatalf("timeout waiting for %s", desc)
	}
	ackedQty := func(q float64) func() bool {
		return func() bool {
			b.Mu.Lock()
			defer b.Mu.Unlock()
			p := b.Protections[sym]
			return p != nil && p.SLStatus == model.ProtectionAcked && p.ProtectedQty.Equal(d(q))
		}
	}
	b.HandleUserDataOrderUpdate("BOT_X1", 1, sym, model.StatusPartiallyFilled, d(4), d(100), decimal.Zero)
	waitFor("first SL", ackedQty(4))
	b.Mu.Lock()
	b.PositionEntryPrices[sym] = d(100)
	b.ActivePositions[sym] = d(4)
	b.PositionSides[sym] = model.SideLong
	b.Mu.Unlock()

	now := time.Now().UTC().Add(5 * time.Second)
	b.OnRealtimeTick(sym, 101.5, 101.51, 101.5, 101.5, 1, false, now)
	waitFor("trailed SL > 96", func() bool {
		b.Mu.Lock()
		defer b.Mu.Unlock()
		return b.Protections[sym].SLPrice.Equal(d(97.5)) && !b.AlgoUpdateInFlight[sym]
	})

	b.HandleUserDataOrderUpdate("BOT_X1", 1, sym, model.StatusFilled, d(10), d(100), decimal.Zero)
	waitFor("second SL qty=10", ackedQty(10))
	b.OnRealtimeTick(sym, 101.5, 101.51, 101.5, 101.5, 1, false, now.Add(10*time.Second))
	waitLiveBrokerAsync(b)

	b.Mu.Lock()
	gotSL := b.Protections[sym].SLPrice
	gotInit := b.Protections[sym].InitialSLPrice
	gotLastSent := b.LastSentSLPrices[sym]
	b.Mu.Unlock()
	if !gotSL.Equal(d(97.5)) || !gotLastSent.Equal(d(97.5)) || !gotInit.Equal(d(96)) {
		t.Fatalf("expected SL=97.5 lastSent=97.5 initialSL=96, got SL=%s lastSent=%s initialSL=%s", gotSL, gotLastSent, gotInit)
	}
	mu.Lock()
	defer mu.Unlock()
	if len(live) != 1 {
		t.Fatalf("expected 1 live stop, got %d (%+v)", len(live), live)
	}
	for _, s := range live {
		if !s.qty.Equal(d(10)) || !s.price.Equal(d(97.5)) {
			t.Fatalf("expected live stop qty=10 price=97.5, got qty=%s price=%s", s.qty, s.price)
		}
	}
}

func TestLiveBroker_MarketMinus2013PropagationPreservesPlannedStopAndStrategy(t *testing.T) {
	d := decimal.NewFromFloat
	b := NewBinanceLiveBroker(LiveBrokerConfig{
		MaxSlots: 1, MaxDailyDrawdownPct: -0.05, AccountLeverage: 5, EntryOrderType: "MARKET",
		TrailingEnabled: true, ChandelierTrailing: true, TrailingDistanceATR: 2.0,
	})
	defer b.Close()
	b.PlaceEntryFn = func(ctx context.Context, in model.OrderIntent) (int64, error) {
		return 0, errors.New("connection reset by peer")
	}
	b.PlaceAlgoOrderFn = func(ctx context.Context, s string, side model.Side, typ string, q, p decimal.Decimal, c string) (int64, error) {
		return 200, nil
	}
	var queries atomic.Int32
	b.QueryOrderFn = func(ctx context.Context, sym, cid string) (*model.LiveOrderRecord, error) {
		if queries.Add(1) > 1 {
			return &model.LiveOrderRecord{
				ClientOrderID: cid, ExchangeOrderID: 9, Symbol: sym, Side: model.SideLong, IsEntry: true,
				Status: model.StatusFilled, CumulativeFilledQty: d(10), TargetQty: d(10), LimitPrice: d(100),
			}, nil
		}
		return nil, errors.New("binance api error code=-2013 msg=Order does not exist.")
	}
	b.HandleAccountUpdate(d(1000), decimal.Zero, d(1000), nil, time.Now().UTC())
	sym := "AAAUSDT"
	_, _ = b.SubmitLimitEntry(model.OrderIntent{
		ClientOrderID: "BOT_M1", Symbol: sym, Side: model.SideLong, StrategyID: "SLV4",
		EntryOrderType: "MARKET", Qty: d(10), LimitPrice: d(100), SLPrice: d(95), ATRAtEntry: d(2),
	})
	if !b.HasActiveOrderOrPosition(sym) {
		t.Fatalf("expected ambiguous MARKET -2013 to keep reservation tracked")
	}
	b.HandleUserDataOrderUpdate("BOT_M1", 9, sym, model.StatusFilled, d(10), d(100), decimal.Zero)
	waitLiveBrokerAsync(b)

	b.Mu.Lock()
	defer b.Mu.Unlock()
	p := b.Protections[sym]
	if p == nil || !p.SLPrice.Equal(d(95)) || p.SLStatus != model.ProtectionAcked {
		t.Fatalf("expected planned SL=95 ACKED after late fill, got %+v", p)
	}
	if b.PositionStrategyIDs[sym] != "SLV4" || !b.ATRAtEntry[sym].Equal(d(2)) {
		t.Fatalf("expected strategy=SLV4 atr=2 preserved, got strategy=%q atr=%s", b.PositionStrategyIDs[sym], b.ATRAtEntry[sym])
	}
}

func TestLiveBroker_MarketPostEmptyAvgOrQtyRecoversViaQueryOrder(t *testing.T) {
	d := decimal.NewFromFloat
	for _, tc := range []struct {
		name string
		avg  decimal.Decimal
		exec decimal.Decimal
		st   model.OrderLifecycleStatus
	}{
		{name: "empty_avg_only", avg: decimal.Zero, exec: d(10), st: model.StatusFilled},
		{name: "empty_avg_and_qty", avg: decimal.Zero, exec: decimal.Zero, st: model.StatusNew},
	} {
		t.Run(tc.name, func(t *testing.T) {
			b := NewBinanceLiveBroker(LiveBrokerConfig{
				MaxSlots: 3, MaxDailyDrawdownPct: -0.05, AccountLeverage: 5, EntryOrderType: "MARKET",
				TrailingEnabled: true, ChandelierTrailing: true, TrailingDistanceATR: 2.0,
			})
			defer b.Close()
			b.PlaceMarketEntryWithResultFn = func(ctx context.Context, in model.OrderIntent) (int64, decimal.Decimal, decimal.Decimal, model.OrderLifecycleStatus, error) {
				return 77, tc.avg, tc.exec, tc.st, nil
			}
			b.QueryOrderFn = func(ctx context.Context, sym, cid string) (*model.LiveOrderRecord, error) {
				return &model.LiveOrderRecord{
					ClientOrderID: cid, ExchangeOrderID: 77, Symbol: sym, Side: model.SideLong, IsEntry: true,
					Status: model.StatusFilled, CumulativeFilledQty: d(10), AvgPrice: d(100.2), TargetQty: d(10),
				}, nil
			}
			b.PlaceAlgoOrderFn = func(ctx context.Context, s string, side model.Side, typ string, q, p decimal.Decimal, c string) (int64, error) {
				return 501, nil
			}
			b.HandleAccountUpdate(d(1000), decimal.Zero, d(1000), nil, time.Now().UTC())
			ok, err := b.SubmitLimitEntry(model.OrderIntent{
				ClientOrderID: "BOT_Q1", Symbol: "AAAUSDT", Side: model.SideLong, StrategyID: "SLV6_H8TREND_L",
				EntryOrderType: "MARKET", Qty: d(10), LimitPrice: d(100), SLPrice: d(96), ATRAtEntry: d(2),
			})
			if !ok || err != nil {
				t.Fatalf("SubmitLimitEntry failed: ok=%v err=%v", ok, err)
			}
			waitLiveBrokerAsync(b)

			b.Mu.Lock()
			defer b.Mu.Unlock()
			p := b.Protections["AAAUSDT"]
			if !b.PositionEntryPrices["AAAUSDT"].Equal(d(100.2)) || !b.ActivePositions["AAAUSDT"].Equal(d(10)) {
				t.Fatalf("expected entry=100.2 qty=10 recovered synchronously, got entry=%s qty=%s",
					b.PositionEntryPrices["AAAUSDT"], b.ActivePositions["AAAUSDT"])
			}
			if p == nil || p.SLStatus != model.ProtectionAcked || !p.SLPrice.Equal(d(96)) {
				t.Fatalf("expected SL=96 ACKED immediately, got %+v", p)
			}
		})
	}
}

func TestLiveBroker_RepairLostReplyReusesClientIDAndAvoidsOrphanSL(t *testing.T) {
	d := decimal.NewFromFloat
	b := NewBinanceLiveBroker(LiveBrokerConfig{MaxSlots: 3, MaxDailyDrawdownPct: -0.05, AccountLeverage: 5})
	defer b.Close()

	type mockAlgo struct {
		id  int64
		qty decimal.Decimal
	}
	var mu sync.Mutex
	liveByCID := map[string]mockAlgo{}
	var next int64 = 500
	b.PlaceAlgoOrderFn = func(ctx context.Context, s string, side model.Side, typ string, q, p decimal.Decimal, c string) (int64, error) {
		mu.Lock()
		defer mu.Unlock()
		next++
		liveByCID[c] = mockAlgo{id: next, qty: q}
		if next == 501 {
			return 0, errors.New("context deadline exceeded")
		}
		return next, nil
	}
	b.CancelAlgoOrderFn = func(ctx context.Context, s string, id int64) error {
		mu.Lock()
		defer mu.Unlock()
		for k, v := range liveByCID {
			if v.id == id {
				delete(liveByCID, k)
			}
		}
		return nil
	}
	b.VerifyAlgoOrderDetailsFn = func(ctx context.Context, symbol string, slID, tpID int64, cs, ct string) (AlgoOrderVerifyResult, error) {
		mu.Lock()
		defer mu.Unlock()
		for cid, v := range liveByCID {
			if (cs != "" && cid == cs) || (slID != 0 && v.id == slID) {
				return AlgoOrderVerifyResult{SLAlive: true, SLAlgoID: v.id, SLQty: v.qty, TPAlive: true}, nil
			}
		}
		return AlgoOrderVerifyResult{SLAlive: false, TPAlive: true}, nil
	}

	sym := "AAAUSDT"
	now := time.Now().UTC()
	b.Mu.Lock()
	b.ActivePositions[sym] = d(1)
	b.PositionSides[sym] = model.SideLong
	b.PositionEntryPrices[sym] = d(100)
	b.PositionOpenTimes[sym] = now.Add(-time.Hour)
	b.Protections[sym] = &model.LivePositionProtection{Symbol: sym, Side: model.SideLong, SLPrice: d(95), SLStatus: model.ProtectionFailed}
	b.Mu.Unlock()

	b.RepairFailedProtections(now)
	b.RepairFailedProtections(now.Add(20 * time.Second))
	b.VerifyLiveProtections(context.Background())

	b.Mu.Lock()
	prot := b.Protections[sym]
	b.Mu.Unlock()
	if prot == nil || prot.SLStatus != model.ProtectionAcked || prot.SLOrderID != 501 {
		t.Fatalf("expected repair to adopt SL id=501 ACKED, got %+v", prot)
	}
	mu.Lock()
	defer mu.Unlock()
	if len(liveByCID) != 1 {
		t.Fatalf("expected exactly 1 stop on exchange (no orphan duplicate), got %d (%+v)", len(liveByCID), liveByCID)
	}
}

func TestLiveBroker_EntryIntentSyncPersistFailClosedAndDeleteOnReject(t *testing.T) {
	d := decimal.NewFromFloat
	b := NewBinanceLiveBroker(LiveBrokerConfig{MaxSlots: 3, MaxDailyDrawdownPct: -0.05, AccountLeverage: 5, EntryOrderType: "LIMIT"})
	defer b.Close()

	placed := false
	b.PlaceEntryFn = func(ctx context.Context, in model.OrderIntent) (int64, error) {
		placed = true
		return 0, errors.New("binance api error code=-2010 msg=insufficient margin")
	}
	var deleted []string
	var mu sync.Mutex
	b.OnEntryIntentDeleteFn = func(cid string) {
		mu.Lock()
		deleted = append(deleted, cid)
		mu.Unlock()
	}
	b.HandleAccountUpdate(d(1000), decimal.Zero, d(1000), nil, time.Now().UTC())

	// Persist error must abort before sending order to exchange.
	b.OnEntryIntentPersistSyncFn = func(intent model.OrderIntent) error {
		return errors.New("disk full")
	}
	ok, err := b.SubmitLimitEntry(model.OrderIntent{
		ClientOrderID: "INTENT_FAIL", Symbol: "AAAUSDT", Side: model.SideLong, StrategyID: "SLV2",
		EntryOrderType: "LIMIT", Qty: d(1), LimitPrice: d(100), SLPrice: d(95),
	})
	if ok || err == nil || placed {
		t.Fatalf("expected persist failure to fail closed before PlaceEntryFn, got ok=%v err=%v placed=%v", ok, err, placed)
	}

	// Succeeding persist followed by definitive reject must delete intent.
	b.OnEntryIntentPersistSyncFn = func(intent model.OrderIntent) error { return nil }
	ok, err = b.SubmitLimitEntry(model.OrderIntent{
		ClientOrderID: "INTENT_REJ", Symbol: "AAAUSDT", Side: model.SideLong, StrategyID: "SLV2",
		EntryOrderType: "LIMIT", Qty: d(1), LimitPrice: d(100), SLPrice: d(95),
	})
	waitLiveBrokerAsync(b)
	if ok || err == nil {
		t.Fatalf("expected rejected order error, got ok=%v err=%v", ok, err)
	}
	mu.Lock()
	defer mu.Unlock()
	if len(deleted) != 1 || deleted[0] != "INTENT_REJ" {
		t.Fatalf("expected INTENT_REJ deleted after reject, got %v", deleted)
	}
}

func TestLiveBroker_AsyncTimeStopDoesNotBlockSLRepair(t *testing.T) {
	d := decimal.NewFromFloat
	b := NewBinanceLiveBroker(LiveBrokerConfig{MaxSlots: 3, MaxDailyDrawdownPct: -0.05, AccountLeverage: 5, MaxHoldingDuration: time.Hour})
	defer b.Close()

	closeStarted := make(chan struct{})
	releaseClose := make(chan struct{})
	b.EmergencyMarketCloseFn = func(ctx context.Context, symbol string, positionSide model.Side, qty decimal.Decimal, reason string) error {
		close(closeStarted)
		<-releaseClose
		return nil
	}
	b.PlaceAlgoOrderFn = func(ctx context.Context, s string, side model.Side, typ string, q, p decimal.Decimal, c string) (int64, error) {
		return 888, nil
	}

	now := time.Now().UTC()
	b.Mu.Lock()
	b.ActivePositions["SLOWUSDT"] = d(1)
	b.PositionSides["SLOWUSDT"] = model.SideLong
	b.PositionOpenTimes["SLOWUSDT"] = now.Add(-2 * time.Hour)
	b.ActivePositions["UNPROTUSDT"] = d(1)
	b.PositionSides["UNPROTUSDT"] = model.SideLong
	b.PositionEntryPrices["UNPROTUSDT"] = d(100)
	b.PositionOpenTimes["UNPROTUSDT"] = now.Add(-5 * time.Minute)
	b.Protections["UNPROTUSDT"] = &model.LivePositionProtection{Symbol: "UNPROTUSDT", Side: model.SideLong, SLPrice: d(95), SLStatus: model.ProtectionFailed}
	b.Mu.Unlock()

	done := make(chan struct{})
	go func() {
		b.CheckMaxHoldingTimeouts(now)
		close(done)
	}()
	<-closeStarted
	select {
	case <-done:
	case <-time.After(time.Second):
		close(releaseClose)
		t.Fatalf("CheckMaxHoldingTimeouts blocked waiting for slow EmergencyMarketCloseFn")
	}

	b.RepairFailedProtections(now)
	b.Mu.Lock()
	prot := b.Protections["UNPROTUSDT"]
	b.Mu.Unlock()
	close(releaseClose)
	waitLiveBrokerAsync(b)
	if prot == nil || prot.SLStatus != model.ProtectionAcked || prot.SLOrderID != 888 {
		t.Fatalf("expected UNPROTUSDT SL repaired while SLOWUSDT close still blocked, got %+v", prot)
	}
}

func TestLiveBroker_NonSplitTP1DoesNotDoubleUnlock(t *testing.T) {
	d := decimal.NewFromFloat
	b := NewBinanceLiveBroker(LiveBrokerConfig{PartialTPEnabled: true, PartialTP1Ratio: 0.5})
	defer b.Close()

	placed := make(chan int64, 1)
	b.PlaceAlgoOrderFn = func(ctx context.Context, s string, side model.Side, typ string, q, p decimal.Decimal, c string) (int64, error) {
		placed <- 77
		return 77, nil
	}
	sym := "AAAUSDT"
	now := time.Now().UTC()
	b.Mu.Lock()
	b.ActivePositions[sym] = d(1)
	b.InitialQtys[sym] = d(1)
	b.PositionSides[sym] = model.SideLong
	b.PositionEntryPrices[sym] = d(5)
	b.PositionOpenTimes[sym] = now
	b.TP1Prices[sym] = d(5.5)
	b.ATRAtEntry[sym] = d(0.2)
	b.Protections[sym] = &model.LivePositionProtection{
		Symbol: sym, Side: model.SideLong, SLOrderID: 1, SLPrice: d(4.8), SLStatus: model.ProtectionAcked, ProtectedQty: d(1),
	}
	b.Mu.Unlock()

	b.OnRealtimeTick(sym, 5.6, 5.61, 5.6, 0, 0, false, now)
	select {
	case id := <-placed:
		if id != 77 {
			t.Fatalf("unexpected algo ID %d", id)
		}
	case <-time.After(2 * time.Second):
		t.Fatalf("expected BE SL placement after non-split TP1")
	}
	waitLiveBrokerAsync(b)
}

func TestLiveBroker_FundingEnrichment_WSAndOfflineAndError(t *testing.T) {
	d := decimal.RequireFromString
	tOpen := time.Date(2026, 12, 10, 0, 0, 0, 0, time.UTC)
	tClose := tOpen.Add(16 * time.Hour)

	// 1. WS exit close path enriches NetPnL with signed negative funding (paid)
	b1 := NewBinanceLiveBroker(LiveBrokerConfig{MaxSlots: 3, AccountLeverage: 5, MakerFeeRate: 0.0002, TakerFeeRate: 0.0005})
	defer b1.Close()
	gotCh := make(chan TradeClosedRecord, 1)
	b1.OnTradeClosedFn = func(rec TradeClosedRecord) { gotCh <- rec }
	b1.FetchFundingIncomeFn = func(ctx context.Context, symbol string, startTime, endTime time.Time) (decimal.Decimal, error) {
		if symbol != "SOLUSDT" || !startTime.Equal(tOpen) || !endTime.Equal(tClose) {
			t.Errorf("unexpected funding query args: %s %v %v", symbol, startTime, endTime)
		}
		return d("-0.25"), nil
	}
	b1.dispatchExitCloseSideEffects(exitCloseSideEffects{
		tradeRec: &TradeClosedRecord{
			ClientOrderID: "ENTRY_SOL_1",
			Symbol:        "SOLUSDT",
			Side:          string(model.SideLong),
			NetPnL:        d("2.00"),
			OpenedAt:      tOpen,
			ClosedAt:      tClose,
		},
	})
	select {
	case rec := <-gotCh:
		if !rec.NetPnL.Equal(d("1.75")) {
			t.Fatalf("WS close funding enrichment: expected NetPnL 1.75, got %s", rec.NetPnL)
		}
	case <-time.After(2 * time.Second):
		t.Fatalf("timed out waiting for WS close callback")
	}

	// 2. Offline recovery path enriches NetPnL with signed positive funding (received)
	b2 := NewBinanceLiveBroker(LiveBrokerConfig{MaxSlots: 3, AccountLeverage: 5, MakerFeeRate: 0.0002, TakerFeeRate: 0.0005})
	defer b2.Close()
	offCh := make(chan TradeClosedRecord, 1)
	b2.OnTradeClosedFn = func(rec TradeClosedRecord) { offCh <- rec }
	b2.FetchUserTradesFn = func(ctx context.Context, symbol string, startTime time.Time, limit int) ([]model.LiveUserTrade, error) {
		return []model.LiveUserTrade{{
			Symbol:      "ETHUSDT",
			Side:        "SELL",
			Price:       d("110"),
			Qty:         d("1"),
			RealizedPnL: d("10"),
			Commission:  d("0.055"),
			Time:        tClose,
		}}, nil
	}
	b2.FetchFundingIncomeFn = func(ctx context.Context, symbol string, startTime, endTime time.Time) (decimal.Decimal, error) {
		return d("0.30"), nil
	}
	b2.Mu.Lock()
	b2.ActivePositions["ETHUSDT"] = d("1")
	b2.PositionSides["ETHUSDT"] = model.SideLong
	b2.PositionEntryPrices["ETHUSDT"] = d("100")
	b2.PositionOpenTimes["ETHUSDT"] = tOpen
	b2.EntryFeesUSDT["ETHUSDT"] = d("0.05")
	b2.PositionClientOrderIDs["ETHUSDT"] = "ENTRY_ETH_1"
	b2.Protections["ETHUSDT"] = &model.LivePositionProtection{Symbol: "ETHUSDT", Side: model.SideLong, SLPrice: d("95"), SLStatus: model.ProtectionAcked, ProtectedQty: d("1")}
	b2.Mu.Unlock()

	b2.reconcileAfterAccountSnapshot(map[string]model.LivePosition{}, tClose.Add(time.Minute))
	select {
	case rec := <-offCh:
		// gross 10 - entryFee 0.05 - exitFee 0.055 + funding 0.30 = 10.195
		if !rec.NetPnL.Equal(d("10.195")) {
			t.Fatalf("offline recovery funding enrichment: expected NetPnL 10.195, got %s", rec.NetPnL)
		}
	case <-time.After(2 * time.Second):
		t.Fatalf("timed out waiting for offline recovery callback")
	}

	// 3. Funding fetch error logs warning and keeps trade record unmodified
	b3 := NewBinanceLiveBroker(LiveBrokerConfig{MaxSlots: 3, AccountLeverage: 5, MakerFeeRate: 0.0002, TakerFeeRate: 0.0005})
	defer b3.Close()
	errCh := make(chan TradeClosedRecord, 1)
	b3.OnTradeClosedFn = func(rec TradeClosedRecord) { errCh <- rec }
	b3.FetchFundingIncomeFn = func(ctx context.Context, symbol string, startTime, endTime time.Time) (decimal.Decimal, error) {
		return decimal.Zero, context.DeadlineExceeded
	}
	b3.dispatchExitCloseSideEffects(exitCloseSideEffects{
		tradeRec: &TradeClosedRecord{
			ClientOrderID: "ENTRY_BTC_ERR",
			Symbol:        "BTCUSDT",
			Side:          string(model.SideShort),
			NetPnL:        d("-1.25"),
			OpenedAt:      tOpen,
			ClosedAt:      tClose,
		},
	})
	select {
	case rec := <-errCh:
		if !rec.NetPnL.Equal(d("-1.25")) {
			t.Fatalf("funding error fallback: expected unmodified NetPnL -1.25, got %s", rec.NetPnL)
		}
	case <-time.After(2 * time.Second):
		t.Fatalf("timed out waiting for error-fallback callback")
	}
}
