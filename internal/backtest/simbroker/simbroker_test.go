package simbroker

import (
	"errors"
	"fmt"
	"math"
	"testing"
	"time"

	"github.com/shopspring/decimal"
	"trml/internal/backtest/data"
	"trml/internal/broker/protection"
	"trml/internal/model"
)

func TestSimBroker_LimitPenetrationAndFill(t *testing.T) {
	cfg := SimBrokerConfig{
		InitialEquityUSDT: decimal.NewFromFloat(1000.0),
		PenetrationTicks:  1,
		SignalDelayBars:   1,
		LimitTimeoutBars:  2,
		Unconstrained:     true,
	}
	broker := NewSimBroker(cfg)
	broker.SetExchangeFilter("BTCUSDT", model.ExchangeFilter{
		TickSize: decimal.NewFromFloat(0.10),
		StepSize: decimal.NewFromFloat(0.001),
	})

	now := time.Date(2026, 1, 1, 10, 0, 0, 0, time.UTC)

	intent := model.OrderIntent{
		ClientOrderID: "TEST_BUY_1",
		Symbol:        "BTCUSDT",
		Side:          model.SideLong,
		Qty:           decimal.NewFromFloat(0.1),
		LimitPrice:    decimal.NewFromFloat(40000.0),
		SLPrice:       decimal.NewFromFloat(39500.0),
		TPPrice:       decimal.NewFromFloat(41000.0),
		TP1Price:      decimal.NewFromFloat(40500.0),
		CreatedAt:     now,
	}

	ok, err := broker.SubmitLimitEntry(intent)
	if !ok || err != nil {
		t.Fatalf("failed submit limit: %v", err)
	}

	// Candle 1 (t=10:00..10:05): Low hits 40000.0 exactly (Touch only, NO penetration)
	// Must NOT fill because PenetrationTicks = 1 requires Low <= 40000.0 - 0.10 = 39999.90
	c1 := data.HistoricalCandle{
		OpenTime:  now,
		CloseTime: now.Add(5*time.Minute - time.Millisecond),
		Symbol:    "BTCUSDT",
		Open:      40100.0,
		High:      40150.0,
		Low:       40000.0, // Touch only
		Close:     40050.0,
	}
	broker.ProcessCandle(c1, 1)

	if broker.HasActiveOrderOrPosition("BTCUSDT") == false {
		t.Fatalf("expected order or position active")
	}
	broker.Mu.Lock()
	_, hasPos := broker.OpenPositions["BTCUSDT"]
	broker.Mu.Unlock()
	if hasPos {
		t.Fatalf("order should not have filled on mere price touch")
	}

	// Candle 2 (t=10:05..10:10): Low penetrates to 39999.0 (below 39999.90)
	// MUST fill!
	c2 := data.HistoricalCandle{
		OpenTime:  now.Add(5 * time.Minute),
		CloseTime: now.Add(10*time.Minute - time.Millisecond),
		Symbol:    "BTCUSDT",
		Open:      40050.0,
		High:      40080.0,
		Low:       39999.0, // Penetration!
		Close:     40020.0,
	}
	broker.ProcessCandle(c2, 2)

	broker.Mu.Lock()
	pos, hasPos := broker.OpenPositions["BTCUSDT"]
	broker.Mu.Unlock()
	if !hasPos || pos == nil {
		t.Fatalf("order should have filled upon 1-tick penetration")
	}
	if !pos.EntryPrice.Equal(decimal.NewFromFloat(40000.0)) {
		t.Errorf("expected entry price 40000.0, got %s", pos.EntryPrice)
	}
}

func TestSimBroker_PessimisticIntrabarConflictSLFirst(t *testing.T) {
	cfg := SimBrokerConfig{
		InitialEquityUSDT:       decimal.NewFromFloat(1000.0),
		IntrabarConflictSLFirst: true,
	}
	broker := NewSimBroker(cfg)
	broker.SetExchangeFilter("ETHUSDT", model.ExchangeFilter{
		TickSize: decimal.NewFromFloat(0.01),
		StepSize: decimal.NewFromFloat(0.01),
	})

	now := time.Date(2026, 1, 1, 10, 0, 0, 0, time.UTC)

	// Manually open position: Long at 2000, SL at 1900, TP at 2200
	broker.Mu.Lock()
	broker.OpenPositions["ETHUSDT"] = &SimPosition{
		Symbol:         "ETHUSDT",
		Side:           model.SideLong,
		Qty:            decimal.NewFromFloat(1.0),
		InitialQty:     decimal.NewFromFloat(1.0),
		EntryPrice:     decimal.NewFromFloat(2000.0),
		CurrentSLPrice: decimal.NewFromFloat(1900.0),
		InitialSLPrice: decimal.NewFromFloat(1900.0),
		TPPrice:        decimal.NewFromFloat(2200.0),
		TP1Price:       decimal.NewFromFloat(2100.0),
		PeakPrice:      decimal.NewFromFloat(2000.0),
		OpenTime:       now,
	}
	broker.Mu.Unlock()

	// Wild candle: Low is 1850 (touches SL), High is 2250 (touches TP)
	// Pesimistis: SL harus kena duluan!
	cWild := data.HistoricalCandle{
		OpenTime:  now.Add(5 * time.Minute),
		CloseTime: now.Add(10*time.Minute - time.Millisecond),
		Symbol:    "ETHUSDT",
		Open:      2000.0,
		High:      2250.0, // touches TP
		Low:       1850.0, // touches SL
		Close:     2150.0,
	}
	broker.ProcessCandle(cWild, 1)

	broker.Mu.Lock()
	trades := broker.ClosedTrades
	broker.Mu.Unlock()

	if len(trades) != 1 {
		t.Fatalf("expected 1 closed trade, got %d", len(trades))
	}
	if trades[0].ExitReason != "STOP_LOSS" {
		t.Errorf("expected exit reason 'STOP_LOSS' due to pessimistic rule, got '%s'", trades[0].ExitReason)
	}
}

func TestSimBroker_PartialTP1AndTrailing(t *testing.T) {
	cfg := SimBrokerConfig{
		InitialEquityUSDT:   decimal.NewFromFloat(1000.0),
		PartialTPEnabled:    true,
		PartialTP1Ratio:     0.50,
		TrailingEnabled:     true,
		TrailingActivateATR: 1.0,
		TrailingDistanceATR: 0.5,
	}
	broker := NewSimBroker(cfg)
	broker.SetExchangeFilter("SOLUSDT", model.ExchangeFilter{
		TickSize: decimal.NewFromFloat(0.01),
		StepSize: decimal.NewFromFloat(0.1),
	})

	now := time.Date(2026, 1, 1, 10, 0, 0, 0, time.UTC)

	// Long SOL at 100, SL at 95, TP1 at 105, TP at 115, ATR at Entry = 5.0
	broker.Mu.Lock()
	broker.OpenPositions["SOLUSDT"] = &SimPosition{
		Symbol:         "SOLUSDT",
		Side:           model.SideLong,
		Qty:            decimal.NewFromFloat(10.0),
		InitialQty:     decimal.NewFromFloat(10.0),
		EntryPrice:     decimal.NewFromFloat(100.0),
		CurrentSLPrice: decimal.NewFromFloat(95.0),
		InitialSLPrice: decimal.NewFromFloat(95.0),
		TPPrice:        decimal.NewFromFloat(115.0),
		TP1Price:       decimal.NewFromFloat(105.0),
		ATRAtEntry:     decimal.NewFromFloat(5.0),
		PeakPrice:      decimal.NewFromFloat(100.0),
		OpenTime:       now,
	}
	broker.Mu.Unlock()

	// Bar 1: Price touches 106.0 -> Hits TP1!
	c1 := data.HistoricalCandle{
		OpenTime:  now.Add(5 * time.Minute),
		CloseTime: now.Add(10*time.Minute - time.Millisecond),
		Symbol:    "SOLUSDT",
		Open:      101.0,
		High:      106.0,
		Low:       100.5,
		Close:     105.5,
	}
	broker.ProcessCandle(c1, 1)

	broker.Mu.Lock()
	pos := broker.OpenPositions["SOLUSDT"]
	trades := broker.ClosedTrades
	broker.Mu.Unlock()

	if len(trades) != 1 || trades[0].ExitReason != "PARTIAL_TAKE_PROFIT" {
		t.Fatalf("expected 1 PARTIAL_TAKE_PROFIT trade, got %+v", trades)
	}
	if !pos.Qty.Equal(decimal.NewFromFloat(5.0)) {
		t.Errorf("expected 5.0 remaining lot, got %s", pos.Qty)
	}
	// SL should be moved to BE (> 100.0)
	if !pos.CurrentSLPrice.GreaterThanOrEqual(decimal.NewFromFloat(100.0)) {
		t.Errorf("expected SL at least BE (>= 100.0), got %s", pos.CurrentSLPrice)
	}

	// Bar 2: Price pushes to 110.0 -> Trailing Stop ratchets!
	// Peak = 110.0, Peak - Entry = 10.0 >= 1.0 ATR (5.0).
	// New SL = Peak (110.0) - 0.5 ATR (2.5) = 107.50!
	c2 := data.HistoricalCandle{
		OpenTime:  now.Add(10 * time.Minute),
		CloseTime: now.Add(15*time.Minute - time.Millisecond),
		Symbol:    "SOLUSDT",
		Open:      105.5,
		High:      110.0,
		Low:       105.0,
		Close:     109.0,
	}
	broker.ProcessCandle(c2, 2)

	broker.Mu.Lock()
	pos = broker.OpenPositions["SOLUSDT"]
	broker.Mu.Unlock()

	if !pos.CurrentSLPrice.Equal(decimal.NewFromFloat(107.50)) {
		t.Errorf("expected ratcheted trailing SL at 107.50, got %s", pos.CurrentSLPrice)
	}
}

func TestSimBroker_Tier2ProfitLock(t *testing.T) {
	cfg := SimBrokerConfig{
		InitialEquityUSDT:        decimal.NewFromFloat(1000.0),
		MakerFeeRate:             decimal.NewFromFloat(0.0002),
		TakerFeeRate:             decimal.NewFromFloat(0.0005),
		SlippageRate:             decimal.NewFromFloat(0.0002),
		SignalDelayBars:          1,
		LimitTimeoutBars:         1,
		PenetrationTicks:         1,
		PartialTPEnabled:         false, // runner lock tanpa TP1
		Tier2ProfitLockEnabled:   true,
		Tier2ProfitLockATR:       1.80,
		Tier2ProfitLockOffsetATR: 0.90,
		TrailingEnabled:          false,
	}

	broker := NewSimBroker(cfg)
	broker.ExchangeFilters["SOLUSDT"] = model.ExchangeFilter{
		TickSize:    decimal.NewFromFloat(0.01),
		StepSize:    decimal.NewFromFloat(0.1),
		MinNotional: decimal.NewFromFloat(5.0),
		MinQty:      decimal.NewFromFloat(0.1),
	}

	now := time.Now().UTC()
	intent := model.OrderIntent{
		ClientOrderID: "SOL_TEST_T2",
		Symbol:        "SOLUSDT",
		Side:          model.SideLong,
		LimitPrice:    decimal.NewFromFloat(100.0),
		Qty:           decimal.NewFromFloat(1.0),
		SLPrice:       decimal.NewFromFloat(95.0),
		TPPrice:       decimal.NewFromFloat(120.0),
		ATRAtEntry:    decimal.NewFromFloat(5.0), // 1 ATR = 5.0 -> 1.8 ATR = 9.0 (target 109.0)
		CreatedAt:     now,
	}
	broker.SubmitLimitEntry(intent)

	// Bar 0: Fill order
	c0 := data.HistoricalCandle{
		OpenTime:  now,
		CloseTime: now.Add(5*time.Minute - time.Millisecond),
		Symbol:    "SOLUSDT",
		Open:      100.2,
		High:      100.3,
		Low:       99.98,
		Close:     100.0,
	}
	broker.ProcessCandle(c0, 0)

	// Bar 1: Price climbs to 109.5 (current >= 100 + 1.8 * 5 = 109.0). Tier 2 activates!
	// Target SL = 100 + 0.9 * 5 = 104.50
	c1 := data.HistoricalCandle{
		OpenTime:  now.Add(5 * time.Minute),
		CloseTime: now.Add(10*time.Minute - time.Millisecond),
		Symbol:    "SOLUSDT",
		Open:      100.0,
		High:      109.5,
		Low:       100.0,
		Close:     109.2,
	}
	broker.ProcessCandle(c1, 1)

	broker.Mu.Lock()
	pos := broker.OpenPositions["SOLUSDT"]
	broker.Mu.Unlock()

	if pos == nil {
		t.Fatalf("expected open position, got nil")
	}
	if pos.ProtectionTier != 2 {
		t.Errorf("expected ProtectionTier = 2, got %d", pos.ProtectionTier)
	}
	if !pos.CurrentSLPrice.Equal(decimal.NewFromFloat(104.50)) {
		t.Errorf("expected SL at 104.50, got %s", pos.CurrentSLPrice)
	}

	// Bar 2: Price drops to 104.0, hitting the Tier 2 locked SL
	c2 := data.HistoricalCandle{
		OpenTime:  now.Add(10 * time.Minute),
		CloseTime: now.Add(15*time.Minute - time.Millisecond),
		Symbol:    "SOLUSDT",
		Open:      109.0,
		High:      109.0,
		Low:       104.0,
		Close:     104.2,
	}
	broker.ProcessCandle(c2, 2)

	broker.Mu.Lock()
	closed := broker.ClosedTrades
	broker.Mu.Unlock()

	if len(closed) != 1 {
		t.Fatalf("expected 1 closed trade, got %d", len(closed))
	}
	if closed[0].ExitReason != "PROFIT_LOCK" {
		t.Errorf("expected exit reason PROFIT_LOCK, got %s", closed[0].ExitReason)
	}
	if closed[0].NetPnL.LessThanOrEqual(decimal.Zero) {
		t.Errorf("expected positive NetPnL for profit lock, got %s", closed[0].NetPnL)
	}
}

func TestSimBroker_FundingSettlement(t *testing.T) {
	cfg := SimBrokerConfig{
		InitialEquityUSDT: decimal.NewFromFloat(1000.0),
		MakerFeeRate:      decimal.NewFromFloat(0.0002),
		TakerFeeRate:      decimal.NewFromFloat(0.0005),
		Unconstrained:     true,
	}
	broker := NewSimBroker(cfg)
	broker.SetExchangeFilter("SOLUSDT", model.ExchangeFilter{
		TickSize: decimal.NewFromFloat(0.01),
		StepSize: decimal.NewFromFloat(0.1),
	})

	now := time.Date(2026, 1, 1, 7, 55, 0, 0, time.UTC)

	// Submit Long: 10 SOL at 100.0 (Notional $1000)
	intent := model.OrderIntent{
		Symbol:     "SOLUSDT",
		Side:       model.SideLong,
		Qty:        decimal.NewFromFloat(10.0),
		LimitPrice: decimal.NewFromFloat(100.0),
		SLPrice:    decimal.NewFromFloat(95.0),
		TPPrice:    decimal.NewFromFloat(110.0),
		CreatedAt:  now,
	}
	_, _ = broker.SubmitLimitEntry(intent)

	// Fill order at 100.0 (Low penetrates to 99.5)
	c1 := data.HistoricalCandle{
		OpenTime:  now,
		CloseTime: now.Add(5*time.Minute - time.Millisecond),
		Symbol:    "SOLUSDT",
		Open:      100.5,
		High:      100.5,
		Low:       99.5,
		Close:     100.0,
	}
	broker.ProcessCandle(c1, 1)

	// Initial Equity: 1000 - EntryFee (1000 * 0.0002 = 0.20) = 999.80
	if !broker.RealizedEquityUSDT.Equal(decimal.NewFromFloat(999.80)) {
		t.Fatalf("expected realized equity 999.80, got %s", broker.RealizedEquityUSDT)
	}

	// At 08:00 UTC, funding rate = 0.0001 (0.01% positive)
	// Long pays 1000 * 0.0001 = $0.10
	broker.ApplyFundingSettlement("SOLUSDT", decimal.NewFromFloat(100.0), decimal.NewFromFloat(0.0001))

	// Equity should now be 999.80 - 0.10 = 999.70
	if !broker.RealizedEquityUSDT.Equal(decimal.NewFromFloat(999.70)) {
		t.Fatalf("expected realized equity 999.70 after funding, got %s", broker.RealizedEquityUSDT)
	}

	// Exit at TP 110.0
	c2 := data.HistoricalCandle{
		OpenTime:  now.Add(10 * time.Minute),
		CloseTime: now.Add(15*time.Minute - time.Millisecond),
		Symbol:    "SOLUSDT",
		Open:      105.0,
		High:      111.0,
		Low:       104.0,
		Close:     110.0,
	}
	broker.ProcessCandle(c2, 2)

	broker.Mu.Lock()
	trades := broker.ClosedTrades
	broker.Mu.Unlock()

	if len(trades) != 1 {
		t.Fatalf("expected 1 closed trade, got %d", len(trades))
	}
	tr := trades[0]

	// Gross PnL: (110 - 100) * 10 = +$100.00
	// Exit fee: 1100 * 0.0005 = $0.55
	// Entry fee: $0.20
	// Total fee: $0.75
	// Funding paid: $0.10
	// Net PnL: 100 - 0.75 - 0.10 = $99.15
	if !tr.FundingTotal.Equal(decimal.NewFromFloat(0.10)) {
		t.Errorf("expected trade funding total $0.10, got %s", tr.FundingTotal)
	}
	if !tr.NetPnL.Equal(decimal.NewFromFloat(99.15)) {
		t.Errorf("expected trade net PnL $99.15, got %s", tr.NetPnL)
	}

	// Final Realized Equity: 1000 + 99.15 = 1099.15
	if !broker.RealizedEquityUSDT.Equal(decimal.NewFromFloat(1099.15)) {
		t.Errorf("expected final realized equity 1099.15, got %s", broker.RealizedEquityUSDT)
	}
	if broker.Stats.FundingSettlements != 1 {
		t.Errorf("expected FundingSettlements=1, got %d", broker.Stats.FundingSettlements)
	}
}

func TestSimBroker_CircuitBreakerDrawdownParity(t *testing.T) {
	cfg := SimBrokerConfig{
		InitialEquityUSDT:     decimal.NewFromFloat(1000.0),
		EquityModeCompounding: false,
		MaxDailyDrawdownPct:   -0.05, // -5% breaker
		AccountLeverage:       5.0,
		MaxSlots:              1,
		PenetrationTicks:      1,
		SignalDelayBars:       0,
		Unconstrained:         true,
	}
	broker := NewSimBroker(cfg)
	broker.SetExchangeFilter("BTCUSDT", model.ExchangeFilter{
		TickSize: decimal.NewFromFloat(1.0),
		StepSize: decimal.NewFromFloat(0.01),
	})

	now := time.Date(2026, 1, 1, 1, 0, 0, 0, time.UTC)

	// Inisialisasi awal: Breaker tidak aktif
	if broker.IsCircuitBreakerTripped() {
		t.Fatalf("expected circuit breaker not tripped initially")
	}

	// Submit posisi LONG BTCUSDT: Qty = 0.1, Entry = 10000
	intent := model.OrderIntent{
		ClientOrderID: "ORD1",
		Symbol:        "BTCUSDT",
		Side:          model.SideLong,
		Qty:           decimal.NewFromFloat(0.1),
		LimitPrice:    decimal.NewFromFloat(10000.0),
		SLPrice:       decimal.NewFromFloat(9000.0),
		TPPrice:       decimal.NewFromFloat(12000.0),
		TP1Price:      decimal.NewFromFloat(11000.0),
		CreatedAt:     now,
	}
	ok, err := broker.SubmitLimitEntry(intent)
	if !ok || err != nil {
		t.Fatalf("failed to submit limit entry: %v", err)
	}

	// Candle 1: Terisi di 10000 (Low menembus ke 9990)
	c1 := data.HistoricalCandle{
		OpenTime:  now,
		CloseTime: now.Add(5 * time.Minute),
		Symbol:    "BTCUSDT",
		Open:      10000.0,
		High:      10050.0,
		Low:       9990.0,
		Close:     10000.0,
	}
	broker.ProcessCandle(c1, 1)

	if !broker.HasActiveOrderOrPosition("BTCUSDT") {
		t.Fatalf("expected active position for BTCUSDT")
	}

	// Floating loss belum mencapai 5%: Close = 9700 -> Unrealized = (9700 - 10000)*0.1 = -30 USDT (-3%)
	c2 := data.HistoricalCandle{
		OpenTime:  now.Add(5 * time.Minute),
		CloseTime: now.Add(10 * time.Minute),
		Symbol:    "BTCUSDT",
		Open:      10000.0,
		High:      10000.0,
		Low:       9650.0,
		Close:     9700.0,
	}
	broker.ProcessCandle(c2, 2)

	if broker.IsCircuitBreakerTripped() {
		t.Fatalf("expected breaker NOT tripped at -3%% floating drawdown")
	}

	// Floating loss menembus 5%: Close = 9400 -> Unrealized = (9400 - 10000)*0.1 = -60 USDT (-6%)
	c3 := data.HistoricalCandle{
		OpenTime:  now.Add(10 * time.Minute),
		CloseTime: now.Add(15 * time.Minute),
		Symbol:    "BTCUSDT",
		Open:      9700.0,
		High:      9700.0,
		Low:       9350.0,
		Close:     9400.0,
	}
	broker.ProcessCandle(c3, 3)

	if !broker.IsCircuitBreakerTripped() {
		t.Fatalf("expected breaker TRIPPED at -6%% floating drawdown")
	}

	// Pastikan order baru ditolak saat circuit breaker aktif
	intent2 := model.OrderIntent{
		ClientOrderID: "ORD2",
		Symbol:        "ETHUSDT",
		Side:          model.SideLong,
		Qty:           decimal.NewFromFloat(1.0),
		LimitPrice:    decimal.NewFromFloat(2000.0),
		CreatedAt:     now.Add(15 * time.Minute),
	}
	ok2, err2 := broker.SubmitLimitEntry(intent2)
	if ok2 || err2 == nil {
		t.Fatalf("expected order submission to be rejected when circuit breaker is active")
	}

	// Rollover hari berikutnya (00:00 UTC): Breaker harus reset
	nextDay := now.Add(24 * time.Hour)
	cNextDay := data.HistoricalCandle{
		OpenTime:  nextDay,
		CloseTime: nextDay.Add(5 * time.Minute),
		Symbol:    "BTCUSDT",
		Open:      9400.0,
		High:      9500.0,
		Low:       9390.0,
		Close:     9450.0,
	}
	broker.ProcessCandle(cNextDay, 100)

	if broker.IsCircuitBreakerTripped() {
		t.Fatalf("expected breaker to reset on new UTC day rollover")
	}
}

func TestSimBroker_GapOpenStopLoss(t *testing.T) {
	cfg := SimBrokerConfig{
		InitialEquityUSDT: decimal.NewFromFloat(1000.0),
		MakerFeeRate:      decimal.Zero,
		TakerFeeRate:      decimal.Zero,
		SlippageRate:      decimal.Zero,
		SignalDelayBars:   1,
		LimitTimeoutBars:  1,
		PenetrationTicks:  1,
		SLGapFillEnabled:  true,
	}
	broker := NewSimBroker(cfg)
	broker.ExchangeFilters["BTCUSDT"] = model.ExchangeFilter{
		TickSize: decimal.NewFromFloat(0.1),
		StepSize: decimal.NewFromFloat(0.001),
	}

	now := time.Now().UTC()
	intent := model.OrderIntent{
		ClientOrderID: "GAP_TEST",
		Symbol:        "BTCUSDT",
		Side:          model.SideLong,
		LimitPrice:    decimal.NewFromFloat(100.0),
		Qty:           decimal.NewFromFloat(1.0),
		SLPrice:       decimal.NewFromFloat(95.0),
		TPPrice:       decimal.NewFromFloat(120.0),
		CreatedAt:     now,
	}
	broker.SubmitLimitEntry(intent)

	// Bar 0: Fill order at 100.0
	c0 := data.HistoricalCandle{
		OpenTime:  now,
		CloseTime: now.Add(5 * time.Minute),
		Symbol:    "BTCUSDT",
		Open:      100.0,
		High:      100.5,
		Low:       99.0, // Tembus 1 tick
		Close:     99.5,
	}
	broker.ProcessCandle(c0, 0)

	// Bar 1: Flash crash gap down. Candle opens at 90.0 (below SL 95.0)!
	c1 := data.HistoricalCandle{
		OpenTime:  now.Add(5 * time.Minute),
		CloseTime: now.Add(10 * time.Minute),
		Symbol:    "BTCUSDT",
		Open:      90.0, // Gap down melompati SL 95.0
		High:      91.0,
		Low:       88.0,
		Close:     89.0,
	}
	broker.ProcessCandle(c1, 1)

	if len(broker.ClosedTrades) != 1 {
		t.Fatalf("expected 1 closed trade, got %d", len(broker.ClosedTrades))
	}
	tr := broker.ClosedTrades[0]
	// Exit price harus terisi pada Open bar yang gap (90.0) dengan penalti slippage, bukan 95.0
	expectedExit := decimal.NewFromFloat(90.0).Mul(decimal.NewFromFloat(1.0).Sub(broker.Cfg.SlippageRate))
	if !tr.ExitPrice.Equal(expectedExit) {
		t.Fatalf("expected gap-down fill with slippage %s, got %s", expectedExit, tr.ExitPrice)
	}
}

func TestSimBroker_MultiLegFundingAccounting(t *testing.T) {
	cfg := SimBrokerConfig{
		InitialEquityUSDT: decimal.NewFromFloat(1000.0),
		MakerFeeRate:      decimal.Zero,
		TakerFeeRate:      decimal.Zero,
		SlippageRate:      decimal.Zero,
		PartialTPEnabled:  true,
		PartialTP1Ratio:   0.50,
		PartialTP1ATRMult: 1.0,
	}
	broker := NewSimBroker(cfg)
	broker.ExchangeFilters["BTCUSDT"] = model.ExchangeFilter{
		TickSize: decimal.NewFromFloat(0.1),
		StepSize: decimal.NewFromFloat(0.001),
	}

	now := time.Now().UTC()
	intent := model.OrderIntent{
		ClientOrderID: "FUNDING_TEST",
		Symbol:        "BTCUSDT",
		Side:          model.SideLong,
		LimitPrice:    decimal.NewFromFloat(100.0),
		Qty:           decimal.NewFromFloat(2.0), // 2.0 BTC
		SLPrice:       decimal.NewFromFloat(90.0),
		TPPrice:       decimal.NewFromFloat(130.0),
		TP1Price:      decimal.NewFromFloat(110.0),
		ATRAtEntry:    decimal.NewFromFloat(10.0),
		CreatedAt:     now,
	}
	broker.SubmitLimitEntry(intent)

	// Fill order at 100.0
	c0 := data.HistoricalCandle{
		OpenTime:  now,
		CloseTime: now.Add(5 * time.Minute),
		Symbol:    "BTCUSDT",
		Open:      100.0,
		High:      100.5,
		Low:       99.0,
		Close:     100.0,
	}
	broker.ProcessCandle(c0, 0)

	// Simulasikan funding payment pra-TP1 ($10.0 funding fee dibayar)
	pos := broker.OpenPositions["BTCUSDT"]
	pos.FundingPaid = decimal.NewFromFloat(10.0)

	// Bar 1: Sentuh TP1 (110.0), scale out 50% = 1.0 BTC
	c1 := data.HistoricalCandle{
		OpenTime:  now.Add(5 * time.Minute),
		CloseTime: now.Add(10 * time.Minute),
		Symbol:    "BTCUSDT",
		Open:      105.0,
		High:      111.0,
		Low:       104.0,
		Close:     110.0,
	}
	broker.ProcessCandle(c1, 1)

	if len(broker.ClosedTrades) != 1 {
		t.Fatalf("expected 1 trade for TP1 leg, got %d", len(broker.ClosedTrades))
	}
	tp1Trade := broker.ClosedTrades[0]
	// Separuh funding ($5.0) harus diatribusikan ke TP1
	if !tp1Trade.FundingTotal.Equal(decimal.NewFromFloat(5.0)) {
		t.Fatalf("expected TP1 funding fee 5.0, got %s", tp1Trade.FundingTotal)
	}

	// Sisa funding di posisi harus tinggal $5.0 dan InitialQty tetap utuh (2.0), sementara pos.Qty sisa 1.0
	if !pos.FundingPaid.Equal(decimal.NewFromFloat(5.0)) {
		t.Fatalf("expected remaining FundingPaid 5.0, got %s", pos.FundingPaid)
	}
	if !pos.Qty.Equal(decimal.NewFromFloat(1.0)) {
		t.Fatalf("expected remaining Qty 1.0, got %s", pos.Qty)
	}
	if !pos.InitialQty.Equal(decimal.NewFromFloat(2.0)) {
		t.Fatalf("expected immutable InitialQty 2.0, got %s", pos.InitialQty)
	}
	if !tp1Trade.InitialQty.Equal(decimal.NewFromFloat(2.0)) {
		t.Fatalf("expected TP1 trade record InitialQty 2.0, got %s", tp1Trade.InitialQty)
	}

	// Bar 2: Runner kena full TP at 130.0
	c2 := data.HistoricalCandle{
		OpenTime:  now.Add(10 * time.Minute),
		CloseTime: now.Add(15 * time.Minute),
		Symbol:    "BTCUSDT",
		Open:      115.0,
		High:      131.0,
		Low:       114.0,
		Close:     130.0,
	}
	broker.ProcessCandle(c2, 2)

	if len(broker.ClosedTrades) != 2 {
		t.Fatalf("expected 2 closed trades total, got %d", len(broker.ClosedTrades))
	}
	runnerTrade := broker.ClosedTrades[1]
	// Sisa funding ($5.0) harus diatribusikan 100% ke runner trade
	if !runnerTrade.FundingTotal.Equal(decimal.NewFromFloat(5.0)) {
		t.Fatalf("expected runner funding fee 5.0, got %s", runnerTrade.FundingTotal)
	}
}

func TestSimBroker_PartialTP1_UnsplittableMovesToBERunner(t *testing.T) {
	cfg := SimBrokerConfig{
		InitialEquityUSDT:       decimal.NewFromFloat(100.0),
		MaxSlots:                3,
		MaxDailyDrawdownPct:     -0.05,
		AccountLeverage:         8.0,
		MakerFeeRate:            decimal.NewFromFloat(0.0002),
		TakerFeeRate:            decimal.NewFromFloat(0.0005),
		SlippageRate:            decimal.NewFromFloat(0.0002),
		SignalDelayBars:         1,
		LimitTimeoutBars:        1,
		PenetrationTicks:        1,
		IntrabarConflictSLFirst: true,
		PartialTPEnabled:        true,
		PartialTP1Ratio:         0.35,
		TrailingEnabled:         true,
		TrailingActivateATR:     1.50,
		TrailingDistanceATR:     0.35,
	}
	b := NewSimBroker(cfg)
	b.SetExchangeFilter("ADAUSDT", model.ExchangeFilter{
		TickSize:    decimal.NewFromFloat(0.001),
		StepSize:    decimal.NewFromFloat(1.0),
		MinQty:      decimal.NewFromFloat(1.0),
		MinNotional: decimal.NewFromFloat(5.0),
	})

	now := time.Date(2026, 5, 1, 10, 0, 0, 0, time.UTC)
	// Total notional ~8 USDT -> 35% = 2.8 USDT < MinNotional 5 USDT (unsplittable)
	_, _ = b.SubmitLimitEntry(model.OrderIntent{
		ClientOrderID: "SMALL_TP1",
		Symbol:        "ADAUSDT",
		Side:          model.SideShort,
		Qty:           decimal.NewFromFloat(8.0),
		LimitPrice:    decimal.NewFromFloat(1.000),
		SLPrice:       decimal.NewFromFloat(1.020),
		TPPrice:       decimal.NewFromFloat(0.950),
		TP1Price:      decimal.NewFromFloat(0.985),
		ATRAtEntry:    decimal.NewFromFloat(0.012),
		CreatedAt:     now,
	})
	b.ProcessCandle(data.HistoricalCandle{
		OpenTime: now, CloseTime: now.Add(5 * time.Minute),
		Symbol: "ADAUSDT", Open: 1.000, High: 1.005, Low: 0.995, Close: 0.998,
	}, 0)
	b.ProcessCandle(data.HistoricalCandle{
		OpenTime: now.Add(5 * time.Minute), CloseTime: now.Add(10 * time.Minute),
		Symbol: "ADAUSDT", Open: 0.998, High: 1.000, Low: 0.984, Close: 0.984,
	}, 1)

	pos := b.OpenPositions["ADAUSDT"]
	if pos == nil || !pos.IsTP1Hit || !pos.Qty.Equal(decimal.NewFromFloat(8.0)) {
		t.Fatalf("expected unsplittable position to keep full qty 8.0 and mark IsTP1Hit=true, got %+v", pos)
	}
	if !pos.CurrentSLPrice.LessThan(pos.EntryPrice) || pos.ProtectionTier != 1 {
		t.Fatalf("expected SL moved to BE (< 1.000) and ProtectionTier=1, got SL=%s tier=%d", pos.CurrentSLPrice, pos.ProtectionTier)
	}
	if len(b.ClosedTrades) != 0 {
		t.Fatalf("expected 0 partial closed trades when below MinNotional, got %d", len(b.ClosedTrades))
	}
}

func TestSimBroker_MarketEntryUsesTakerFeeAndOpenSlippage(t *testing.T) {
	cfg := SimBrokerConfig{
		InitialEquityUSDT: decimal.NewFromFloat(1000.0),
		EntryOrderType:    "MARKET",
		MakerFeeRate:      decimal.NewFromFloat(0.0002),
		TakerFeeRate:      decimal.NewFromFloat(0.0005),
		SlippageRate:      decimal.NewFromFloat(0.0010), // 10 bps
	}
	b := NewSimBroker(cfg)
	b.SetExchangeFilter("ETHUSDT", model.ExchangeFilter{
		TickSize: decimal.NewFromFloat(0.1),
		StepSize: decimal.NewFromFloat(0.01),
	})

	now := time.Date(2026, 6, 1, 0, 0, 0, 0, time.UTC)
	ok, reason := b.SubmitLimitEntry(model.OrderIntent{
		ClientOrderID: "MKT_1",
		Symbol:        "ETHUSDT",
		Side:          model.SideLong,
		LimitPrice:    decimal.NewFromFloat(100.0),
		Qty:           decimal.NewFromFloat(1.0),
		SLPrice:       decimal.NewFromFloat(90.0),
		TPPrice:       decimal.NewFromFloat(120.0),
		CreatedAt:     now,
	})
	if !ok {
		t.Fatalf("expected submit ok, got %s", reason)
	}

	b.ProcessCandle(data.HistoricalCandle{
		OpenTime: now, CloseTime: now.Add(5 * time.Minute),
		Symbol: "ETHUSDT", Open: 100.0, High: 101.0, Low: 99.5, Close: 100.5,
	}, 0)

	pos := b.OpenPositions["ETHUSDT"]
	if pos == nil {
		t.Fatalf("expected open position")
	}
	expectedEntry := decimal.NewFromFloat(100.1) // 100.0 * (1 + 0.001)
	if !pos.EntryPrice.Equal(expectedEntry) {
		t.Fatalf("expected market fill at %s, got %s", expectedEntry, pos.EntryPrice)
	}
	if pos.EntryWasMaker {
		t.Fatalf("expected EntryWasMaker=false for MARKET order")
	}
	expectedFee := expectedEntry.Mul(cfg.TakerFeeRate)
	if !pos.EntryFee.Equal(expectedFee) {
		t.Fatalf("expected taker entry fee %s, got %s", expectedFee, pos.EntryFee)
	}
	if b.Stats.MarketFilled != 1 || b.Stats.Filled != 1 {
		t.Fatalf("expected MarketFilled=1 Filled=1, got %+v", b.Stats)
	}
}

func TestSimBroker_GTXRepegAndDriftAbort(t *testing.T) {
	cfg := SimBrokerConfig{
		InitialEquityUSDT:     decimal.NewFromFloat(1000.0),
		MakerFeeRate:          decimal.NewFromFloat(0.0002),
		TakerFeeRate:          decimal.NewFromFloat(0.0005),
		SlippageRate:          decimal.Zero,
		PenetrationTicks:      1,
		MaxEntryRepegAttempts: 2,
		MaxEntryRepegDriftPct: 0.01, // 1%
		LimitOrderTimeout:     15 * time.Minute,
	}
	b := NewSimBroker(cfg)
	b.SetExchangeFilter("SOLUSDT", model.ExchangeFilter{
		TickSize: decimal.NewFromFloat(0.01),
		StepSize: decimal.NewFromFloat(0.1),
	})

	now := time.Date(2026, 6, 1, 0, 0, 0, 0, time.UTC)
	// Case 1: LONG limit 100.00, bar gaps DOWN to 99.50 (-0.5% <= 1% drift -> crosses spread!)
	// Repeg shifts bid down to 99.49; Low drops to 99.40 -> fills at 99.49!
	_, _ = b.SubmitLimitEntry(model.OrderIntent{
		ClientOrderID: "REPEG_LONG_CROSS",
		Symbol:        "SOLUSDT",
		Side:          model.SideLong,
		LimitPrice:    decimal.NewFromFloat(100.0),
		Qty:           decimal.NewFromFloat(2.0),
		SLPrice:       decimal.NewFromFloat(95.0),
		TPPrice:       decimal.NewFromFloat(110.0),
		CreatedAt:     now,
	})
	b.ProcessCandle(data.HistoricalCandle{
		OpenTime: now, CloseTime: now.Add(5 * time.Minute),
		Symbol: "SOLUSDT", Open: 99.50, High: 99.90, Low: 99.40, Close: 99.70,
	}, 0)

	if b.Stats.Repegged != 1 {
		t.Fatalf("expected Repegged=1, got %+v", b.Stats)
	}
	pos := b.OpenPositions["SOLUSDT"]
	if pos == nil {
		t.Fatalf("expected repegged LONG order to fill on bar 0")
	}
	if !pos.EntryPrice.Equal(decimal.NewFromFloat(99.49)) {
		t.Fatalf("expected repegged limit 99.49, got %s", pos.EntryPrice)
	}

	// Case 2: LONG limit 100.00, bar gaps DOWN deeply to 97.00 (-3% > 1% drift) -> RepegAborted
	b.ForceClosePosition("SOLUSDT", decimal.NewFromFloat(99.50), "CLEANUP", now.Add(5*time.Minute), 1)
	_, _ = b.SubmitLimitEntry(model.OrderIntent{
		ClientOrderID: "REPEG_ABORT",
		Symbol:        "SOLUSDT",
		Side:          model.SideLong,
		LimitPrice:    decimal.NewFromFloat(100.0),
		Qty:           decimal.NewFromFloat(2.0),
		SLPrice:       decimal.NewFromFloat(95.0),
		TPPrice:       decimal.NewFromFloat(110.0),
		CreatedAt:     now.Add(5 * time.Minute),
	})
	b.ProcessCandle(data.HistoricalCandle{
		OpenTime: now.Add(5 * time.Minute), CloseTime: now.Add(10 * time.Minute),
		Symbol: "SOLUSDT", Open: 97.00, High: 97.50, Low: 96.50, Close: 97.00,
	}, 1)

	if b.Stats.RepegAborted != 1 {
		t.Fatalf("expected RepegAborted=1, got %+v", b.Stats)
	}
	if _, stillPending := b.PendingOrders["SOLUSDT"]; stillPending {
		t.Fatalf("expected pending order cancelled on drift abort")
	}

	// Case 3: LONG limit 100.00, bar opens HIGHER at 103.00 -> passive order (no cross), remains resting until pullback!
	_, _ = b.SubmitLimitEntry(model.OrderIntent{
		ClientOrderID: "PASSIVE_RESTING",
		Symbol:        "SOLUSDT",
		Side:          model.SideLong,
		LimitPrice:    decimal.NewFromFloat(100.0),
		Qty:           decimal.NewFromFloat(2.0),
		SLPrice:       decimal.NewFromFloat(95.0),
		TPPrice:       decimal.NewFromFloat(110.0),
		CreatedAt:     now.Add(10 * time.Minute),
	})
	b.ProcessCandle(data.HistoricalCandle{
		OpenTime: now.Add(10 * time.Minute), CloseTime: now.Add(15 * time.Minute),
		Symbol: "SOLUSDT", Open: 103.00, High: 103.50, Low: 100.50, Close: 102.00,
	}, 2)
	if b.Stats.RepegAborted != 1 {
		t.Fatalf("expected passive LONG order NOT aborted when open moves higher, got RepegAborted=%d", b.Stats.RepegAborted)
	}
	if _, stillPending := b.PendingOrders["SOLUSDT"]; !stillPending {
		t.Fatalf("expected passive LONG order to keep resting until timeout or pullback")
	}

	// Case 4: SHORT limit 100.00, bar opens HIGHER at 100.50 (+0.5% <= 1% -> crosses bid!) -> repegs UP to 100.51 and fills
	_, _ = b.SubmitLimitEntry(model.OrderIntent{
		ClientOrderID: "REPEG_SHORT_CROSS",
		Symbol:        "ETHUSDT",
		Side:          model.SideShort,
		LimitPrice:    decimal.NewFromFloat(100.0),
		Qty:           decimal.NewFromFloat(2.0),
		SLPrice:       decimal.NewFromFloat(105.0),
		TPPrice:       decimal.NewFromFloat(90.0),
		CreatedAt:     now.Add(15 * time.Minute),
	})
	b.ProcessCandle(data.HistoricalCandle{
		OpenTime: now.Add(15 * time.Minute), CloseTime: now.Add(20 * time.Minute),
		Symbol: "ETHUSDT", Open: 100.50, High: 100.60, Low: 100.10, Close: 100.20,
	}, 3)
	if b.Stats.Repegged != 2 {
		t.Fatalf("expected Repegged=2 after SHORT cross, got %+v", b.Stats)
	}
	if ethPos := b.OpenPositions["ETHUSDT"]; ethPos == nil || !ethPos.EntryPrice.Equal(decimal.NewFromFloat(100.51)) {
		t.Fatalf("expected SHORT repegged fill at 100.51, got %+v", ethPos)
	}
}

func TestSimBroker_LimitTimeoutSecondsAndTimelineEquityAndDelistSettle(t *testing.T) {
	cfg := SimBrokerConfig{
		InitialEquityUSDT:      decimal.NewFromFloat(1000.0),
		AccountLeverage:        5.0,
		MakerFeeRate:           decimal.NewFromFloat(0.0002),
		TakerFeeRate:           decimal.NewFromFloat(0.0005),
		SlippageRate:           decimal.NewFromFloat(0.0005),
		LimitOrderTimeout:      150 * time.Second,
		PenetrationTicks:       1,
		Tier1BETriggerLongATR:  0.60,
		Tier1BETriggerShortATR: 0.90,
		Tier1BEEnabled:         true,
		MinBreakEvenOffsetPct:  0.001,
	}
	b := NewSimBroker(cfg)
	b.SetExchangeFilter("BTCUSDT", model.ExchangeFilter{
		TickSize: decimal.NewFromFloat(0.1),
		StepSize: decimal.NewFromFloat(0.01),
	})

	t0 := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)
	_, _ = b.SubmitLimitEntry(model.OrderIntent{
		ClientOrderID: "TIMEOUT_1",
		Symbol:        "BTCUSDT",
		Side:          model.SideLong,
		LimitPrice:    decimal.NewFromFloat(90.0),
		Qty:           decimal.NewFromFloat(1.0),
		SLPrice:       decimal.NewFromFloat(85.0),
		TPPrice:       decimal.NewFromFloat(110.0),
		CreatedAt:     t0,
	})

	// 1m bars: after 3rd minute (t0+3m = 180s > 150s), pending order should time out before filling.
	for i := 0; i < 4; i++ {
		cOpen := t0.Add(time.Duration(i) * time.Minute)
		b.ProcessCandle(data.HistoricalCandle{
			OpenTime: cOpen, CloseTime: cOpen.Add(time.Minute),
			Symbol: "BTCUSDT", Open: 95.0, High: 95.5, Low: 94.5, Close: 95.0,
		}, int64(i))
	}
	if b.Stats.TimedOut != 1 {
		t.Fatalf("expected 150s LimitOrderTimeout to expire pending order, stats=%+v", b.Stats)
	}

	// Now fill an entry, test custom Tier1BETriggerLongATR (0.60 * ATR 10 = +6.0 -> triggers BE), RecordTimelineEquity, and ForceClosePosition
	t1 := t0.Add(10 * time.Minute)
	_, _ = b.SubmitLimitEntry(model.OrderIntent{
		ClientOrderID: "BE_DELIST",
		Symbol:        "BTCUSDT",
		Side:          model.SideLong,
		LimitPrice:    decimal.NewFromFloat(100.0),
		Qty:           decimal.NewFromFloat(2.0),
		SLPrice:       decimal.NewFromFloat(90.0),
		TPPrice:       decimal.NewFromFloat(130.0),
		ATRAtEntry:    decimal.NewFromFloat(10.0),
		CreatedAt:     t1,
	})
	b.ProcessCandle(data.HistoricalCandle{
		OpenTime: t1, CloseTime: t1.Add(time.Minute),
		Symbol: "BTCUSDT", Open: 100.0, High: 100.5, Low: 99.8, Close: 100.0,
	}, 10)
	b.ProcessCandle(data.HistoricalCandle{
		OpenTime: t1.Add(time.Minute), CloseTime: t1.Add(2 * time.Minute),
		Symbol: "BTCUSDT", Open: 100.0, High: 106.5, Low: 100.0, Close: 106.2,
	}, 11)

	pos := b.OpenPositions["BTCUSDT"]
	if pos == nil || pos.ProtectionTier < 1 || !pos.CurrentSLPrice.GreaterThan(pos.EntryPrice) {
		t.Fatalf("expected Tier1BETriggerLongATR=0.60 to promote SL above entry, got %+v", pos)
	}

	b.RecordTimelineEquity(t1.Add(2 * time.Minute))
	if len(b.EquityCurve) != 1 || b.EquityCurve[0].OpenPositions != 1 || b.EquityCurve[0].UsedMargin <= 0 {
		t.Fatalf("unexpected EquityCurve sample: %+v", b.EquityCurve)
	}

	closed := b.ForceClosePosition("BTCUSDT", decimal.NewFromFloat(105.0), "DELIST_OR_DATA_END_SETTLE", t1.Add(2*time.Hour), 35)
	if !closed || len(b.OpenPositions) != 0 || b.Stats.DelistSettled != 1 {
		t.Fatalf("expected delist settle close, closed=%v stats=%+v", closed, b.Stats)
	}
}

func TestSimBroker_NoSameBarTP1LookAheadOnEntryFill(t *testing.T) {
	b := NewSimBroker(SimBrokerConfig{
		InitialEquityUSDT:       decimal.NewFromFloat(1000.0),
		MaxSlots:                3,
		AccountLeverage:         8.0,
		MakerFeeRate:            decimal.NewFromFloat(0.0002),
		TakerFeeRate:            decimal.NewFromFloat(0.0005),
		PenetrationTicks:        1,
		PartialTPEnabled:        true,
		PartialTP1Ratio:         0.50,
		IntrabarConflictSLFirst: true,
	})
	b.SetExchangeFilter("SOLUSDT", model.ExchangeFilter{
		TickSize:    decimal.NewFromFloat(0.01),
		StepSize:    decimal.NewFromFloat(0.1),
		MinNotional: decimal.NewFromFloat(5.0),
	})

	now := time.Date(2026, 7, 1, 10, 0, 0, 0, time.UTC)
	_, _ = b.SubmitLimitEntry(model.OrderIntent{
		ClientOrderID: "NO_LOOKAHEAD_1",
		Symbol:        "SOLUSDT",
		Side:          model.SideLong,
		LimitPrice:    decimal.NewFromFloat(100.0),
		Qty:           decimal.NewFromFloat(2.0),
		SLPrice:       decimal.NewFromFloat(95.0),
		TP1Price:      decimal.NewFromFloat(102.0),
		TPPrice:       decimal.NewFromFloat(106.0),
		ATRAtEntry:    decimal.NewFromFloat(2.0),
		CreatedAt:     now,
	})

	// Entry bar: High reaches 102.50 (above TP1 102.0) BEFORE/DURING the bar while Low dips to 99.90 (filling limit 100.0) and closes at 100.20.
	// Must NOT trigger TP1 or ratify PeakPrice=102.50 on the entry bar itself!
	b.ProcessCandle(data.HistoricalCandle{
		OpenTime:  now,
		CloseTime: now.Add(5 * time.Minute),
		Symbol:    "SOLUSDT",
		Open:      101.0,
		High:      102.5,
		Low:       99.9,
		Close:     100.2,
	}, 1)

	pos := b.OpenPositions["SOLUSDT"]
	if pos == nil {
		t.Fatalf("expected position to fill on entry bar")
	}
	if pos.IsTP1Hit || len(b.ClosedTrades) != 0 {
		t.Fatalf("expected TP1 NOT to trigger on the same bar as entry fill (no pre-fill wick look-ahead), got IsTP1Hit=%v trades=%d", pos.IsTP1Hit, len(b.ClosedTrades))
	}
	if !pos.PeakPrice.Equal(decimal.NewFromFloat(100.2)) {
		t.Fatalf("expected entry-bar PeakPrice capped at post-fill Close (100.2), got %s", pos.PeakPrice)
	}
}

func TestSimBroker_StaleLossExitDuration(t *testing.T) {
	b := NewSimBroker(SimBrokerConfig{
		InitialEquityUSDT:       decimal.NewFromFloat(1000.0),
		MaxSlots:                3,
		AccountLeverage:         5.0,
		EntryOrderType:          "MARKET",
		MakerFeeRate:            decimal.NewFromFloat(0.0002),
		TakerFeeRate:            decimal.NewFromFloat(0.0005),
		SlippageRate:            decimal.NewFromFloat(0.0),
		StaleLossExitDuration:   6 * time.Hour,
		MaxHoldingDuration:      18 * time.Hour,
		IntrabarConflictSLFirst: true,
	})
	f := model.ExchangeFilter{TickSize: decimal.NewFromFloat(0.01), StepSize: decimal.NewFromFloat(0.1), MinNotional: decimal.NewFromFloat(5)}
	b.SetExchangeFilter("LOSSUSDT", f)
	b.SetExchangeFilter("WINUSDT", f)

	t0 := time.Date(2026, 7, 1, 0, 0, 0, 0, time.UTC)
	_, _ = b.SubmitLimitEntry(model.OrderIntent{
		ClientOrderID: "STALE_LOSS",
		Symbol:        "LOSSUSDT",
		Side:          model.SideShort,
		LimitPrice:    decimal.NewFromFloat(100.0),
		Qty:           decimal.NewFromFloat(1.0),
		SLPrice:       decimal.NewFromFloat(110.0),
		TPPrice:       decimal.NewFromFloat(85.0),
		CreatedAt:     t0,
	})
	_, _ = b.SubmitLimitEntry(model.OrderIntent{
		ClientOrderID: "STALE_WIN",
		Symbol:        "WINUSDT",
		Side:          model.SideShort,
		LimitPrice:    decimal.NewFromFloat(100.0),
		Qty:           decimal.NewFromFloat(1.0),
		SLPrice:       decimal.NewFromFloat(110.0),
		TPPrice:       decimal.NewFromFloat(85.0),
		CreatedAt:     t0,
	})

	// Entry bar at t0..t0+15m
	b.ProcessCandle(data.HistoricalCandle{OpenTime: t0, CloseTime: t0.Add(15 * time.Minute), Symbol: "LOSSUSDT", Open: 100.0, High: 100.5, Low: 99.5, Close: 100.0}, 1)
	b.ProcessCandle(data.HistoricalCandle{OpenTime: t0, CloseTime: t0.Add(15 * time.Minute), Symbol: "WINUSDT", Open: 100.0, High: 100.5, Low: 99.5, Close: 100.0}, 1)

	// At t0+6h15m: LOSSUSDT closes underwater (101.0 > 100.0) -> must exit via TIME_STOP_STALE_LOSS;
	// WINUSDT closes in profit (98.0 < 100.0) -> must stay open!
	laterOpen := t0.Add(6 * time.Hour)
	b.ProcessCandle(data.HistoricalCandle{OpenTime: laterOpen, CloseTime: laterOpen.Add(15 * time.Minute), Symbol: "LOSSUSDT", Open: 100.8, High: 101.2, Low: 100.5, Close: 101.0}, 25)
	b.ProcessCandle(data.HistoricalCandle{OpenTime: laterOpen, CloseTime: laterOpen.Add(15 * time.Minute), Symbol: "WINUSDT", Open: 98.5, High: 98.8, Low: 97.8, Close: 98.0}, 25)

	if b.OpenPositions["LOSSUSDT"] != nil {
		t.Fatalf("expected underwater LOSSUSDT closed at StaleLossExitDuration")
	}
	if b.OpenPositions["WINUSDT"] == nil {
		t.Fatalf("expected profitable WINUSDT to remain open past StaleLossExitDuration")
	}
	if len(b.ClosedTrades) != 1 || b.ClosedTrades[0].ExitReason != "TIME_STOP_STALE_LOSS" {
		t.Fatalf("expected 1 TIME_STOP_STALE_LOSS trade, got %+v", b.ClosedTrades)
	}
}

func TestSimBroker_GetDrawdownFromPeakPct(t *testing.T) {
	b := NewSimBroker(SimBrokerConfig{
		InitialEquityUSDT: decimal.NewFromFloat(1000.0),
		MaxSlots:          3,
		AccountLeverage:   5.0,
	})
	if dd := b.GetDrawdownFromPeakPct(); dd != 0.0 {
		t.Fatalf("expected initial drawdown 0, got %.4f", dd)
	}
	// Simulate realized drop to 900 -> 10% DD from 1000 peak
	b.Mu.Lock()
	b.RealizedEquityUSDT = decimal.NewFromFloat(900.0)
	b.Mu.Unlock()
	if dd := b.GetDrawdownFromPeakPct(); dd < 0.099 || dd > 0.101 {
		t.Fatalf("expected 10%% DD from 1000 peak, got %.4f", dd)
	}
	// New peak at 1100 -> DD resets to 0, then drop to 1045 -> 5% DD
	b.Mu.Lock()
	b.RealizedEquityUSDT = decimal.NewFromFloat(1100.0)
	b.Mu.Unlock()
	if dd := b.GetDrawdownFromPeakPct(); dd != 0.0 {
		t.Fatalf("expected 0%% DD at new peak 1100, got %.4f", dd)
	}
	b.Mu.Lock()
	b.RealizedEquityUSDT = decimal.NewFromFloat(1045.0)
	b.Mu.Unlock()
	if dd := b.GetDrawdownFromPeakPct(); dd < 0.049 || dd > 0.051 {
		t.Fatalf("expected 5%% DD from new peak 1100, got %.4f", dd)
	}
}

func TestSimBroker_CrossMarginLiquidationAndDepletedEquity(t *testing.T) {
	b := NewSimBroker(SimBrokerConfig{
		InitialEquityUSDT: decimal.NewFromFloat(100.0),
		MaxSlots:          3,
		AccountLeverage:   10.0,
		MakerFeeRate:      decimal.Zero,
		TakerFeeRate:      decimal.Zero,
		SlippageRate:      decimal.NewFromFloat(0.0002),
		PenetrationTicks:  1,
		LimitOrderTimeout: 15 * time.Minute,
		Unconstrained:     true,
	})
	filter := model.ExchangeFilter{
		TickSize:    decimal.NewFromFloat(0.01),
		StepSize:    decimal.NewFromFloat(0.1),
		MinQty:      decimal.NewFromFloat(0.1),
		MinNotional: decimal.NewFromFloat(5.0),
	}
	b.SetExchangeFilter("BTCUSDT", filter)
	b.SetExchangeFilter("ETHUSDT", filter)

	t0 := time.Date(2026, 5, 1, 0, 0, 0, 0, time.UTC)
	ok, err := b.SubmitLimitEntry(model.OrderIntent{
		Symbol:     "BTCUSDT",
		Side:       model.SideShort,
		Qty:        decimal.NewFromFloat(9.0),
		LimitPrice: decimal.NewFromFloat(100.0),
		SLPrice:    decimal.NewFromFloat(150.0),
		TPPrice:    decimal.NewFromFloat(50.0),
		ATRAtEntry: decimal.NewFromFloat(5.0),
		CreatedAt:  t0,
	})
	if !ok || err != nil {
		t.Fatalf("expected entry submit ok, got ok=%v err=%v", ok, err)
	}

	// Bar 1: filled at 100.0 (Notional = 900 USDT, Equity = 100 USDT)
	b.ProcessCandle(data.HistoricalCandle{
		OpenTime:  t0,
		CloseTime: t0.Add(15 * time.Minute),
		Symbol:    "BTCUSDT",
		Open:      100.0,
		High:      100.5,
		Low:       99.5,
		Close:     100.0,
	}, 1)

	if b.CheckCrossMarginLiquidation(0.005, t0.Add(15*time.Minute), 1) {
		t.Fatalf("did not expect liquidation at entry equity=100, notional=900")
	}

	// Submit a pending order on ETHUSDT to ensure liquidation clears all pending orders too
	okPend, errPend := b.SubmitLimitEntry(model.OrderIntent{
		Symbol:     "ETHUSDT",
		Side:       model.SideShort,
		Qty:        decimal.NewFromFloat(1.0),
		LimitPrice: decimal.NewFromFloat(100.0),
		SLPrice:    decimal.NewFromFloat(120.0),
		TPPrice:    decimal.NewFromFloat(80.0),
		ATRAtEntry: decimal.NewFromFloat(2.0),
		CreatedAt:  t0.Add(15 * time.Minute),
	})
	if !okPend || errPend != nil {
		t.Fatalf("expected ETHUSDT pending submit ok, got %v %v", okPend, errPend)
	}

	// Bar 2: price spikes to 112.0 without hitting SL=150 -> Unrealized PnL = -108, effEq = -8 <= maintMargin (~5.04)
	t1 := t0.Add(15 * time.Minute)
	b.ProcessCandle(data.HistoricalCandle{
		OpenTime:  t1,
		CloseTime: t1.Add(15 * time.Minute),
		Symbol:    "BTCUSDT",
		Open:      105.0,
		High:      112.5,
		Low:       104.5,
		Close:     112.0,
	}, 2)

	if !b.CheckCrossMarginLiquidation(0.005, t1.Add(15*time.Minute), 2) {
		t.Fatalf("expected cross-margin liquidation when equity <= maintenance margin")
	}
	if len(b.OpenPositions) != 0 || len(b.PendingOrders) != 0 {
		t.Fatalf("expected 0 open positions and 0 pending orders after liquidation, got open=%d pend=%d", len(b.OpenPositions), len(b.PendingOrders))
	}
	if b.Stats.LiquidatedCount != 1 {
		t.Fatalf("expected LiquidatedCount=1, got %d", b.Stats.LiquidatedCount)
	}
	if len(b.ClosedTrades) != 1 || b.ClosedTrades[0].ExitReason != "LIQUIDATION" {
		t.Fatalf("expected 1 LIQUIDATION closed trade, got %+v", b.ClosedTrades)
	}
	if !b.RealizedEquityUSDT.Equal(decimal.Zero) {
		t.Fatalf("expected realized equity clamped to 0 after wipeout, got %s", b.RealizedEquityUSDT.String())
	}
	if !b.GetAvailableBalanceUSDT().Equal(decimal.Zero) {
		t.Fatalf("expected 0 available balance after liquidation, got %s", b.GetAvailableBalanceUSDT().String())
	}
	if okNew, errNew := b.SubmitLimitEntry(model.OrderIntent{
		Symbol:     "ETHUSDT",
		Side:       model.SideShort,
		Qty:        decimal.NewFromFloat(1.0),
		LimitPrice: decimal.NewFromFloat(100.0),
		SLPrice:    decimal.NewFromFloat(120.0),
		TPPrice:    decimal.NewFromFloat(80.0),
		ATRAtEntry: decimal.NewFromFloat(2.0),
		CreatedAt:  t1.Add(15 * time.Minute),
	}); okNew || errNew == nil {
		t.Fatalf("expected new order rejected after liquidation/wipeout, got ok=%v err=%v", okNew, errNew)
	}
}

func TestSimBroker_Batch3TimeNormalizationZeroOverridesAndMarketBarTP(t *testing.T) {
	// 1. Explicit zero fee/slippage/penetration overrides must be preserved when *Set=true.
	bZero := NewSimBroker(SimBrokerConfig{
		InitialEquityUSDT:   decimal.NewFromFloat(1000.0),
		MakerFeeRate:        decimal.Zero,
		TakerFeeRate:        decimal.Zero,
		SlippageRate:        decimal.Zero,
		PenetrationTicks:    0,
		MakerFeeSet:         true,
		TakerFeeSet:         true,
		SlippageSet:         true,
		PenetrationTicksSet: true,
		LimitOrderTimeout:   5 * time.Minute,
	})
	if !bZero.Cfg.MakerFeeRate.IsZero() || !bZero.Cfg.TakerFeeRate.IsZero() || !bZero.Cfg.SlippageRate.IsZero() || bZero.Cfg.PenetrationTicks != 0 {
		t.Fatalf("expected zero overrides preserved, got %+v", bZero.Cfg)
	}

	// 2. ...999ms Binance CloseTime triggers exact 5m LimitOrderTimeout on the first bar (no 1-bar lag).
	bZero.SetExchangeFilter("SOLUSDT", model.ExchangeFilter{TickSize: decimal.NewFromFloat(0.01), StepSize: decimal.NewFromFloat(0.1)})
	t0 := time.Date(2026, 8, 1, 10, 0, 0, 0, time.UTC)
	_, _ = bZero.SubmitLimitEntry(model.OrderIntent{
		ClientOrderID: "EXACT_TIMEOUT",
		Symbol:        "SOLUSDT",
		Side:          model.SideLong,
		LimitPrice:    decimal.NewFromFloat(90.0),
		Qty:           decimal.NewFromFloat(1.0),
		SLPrice:       decimal.NewFromFloat(85.0),
		TPPrice:       decimal.NewFromFloat(110.0),
		CreatedAt:     t0,
	})
	bZero.ProcessCandle(data.HistoricalCandle{
		OpenTime:  t0,
		CloseTime: t0.Add(5*time.Minute - time.Millisecond), // 10:04:59.999 -> normalizes to 10:05:00.000
		Symbol:    "SOLUSDT",
		Open:      100.0,
		High:      101.0,
		Low:       99.0,
		Close:     100.5,
	}, 1)
	if bZero.Stats.TimedOut != 1 {
		t.Fatalf("expected 5m LimitOrderTimeout to expire cleanly at 10:04:59.999 (+1ms), got TimedOut=%d", bZero.Stats.TimedOut)
	}

	// 3. MARKET entry fills at Open and allows intrabar TP1/MFE on entry bar when SL is untouched.
	bMkt := NewSimBroker(SimBrokerConfig{
		InitialEquityUSDT: decimal.NewFromFloat(1000.0),
		EntryOrderType:    "MARKET",
		SlippageRate:      decimal.Zero,
		SlippageSet:       true,
		PartialTPEnabled:  true,
		PartialTP1Ratio:   0.5,
	})
	bMkt.SetExchangeFilter("ETHUSDT", model.ExchangeFilter{TickSize: decimal.NewFromFloat(0.01), StepSize: decimal.NewFromFloat(0.1), MinNotional: decimal.NewFromFloat(5.0)})
	_, _ = bMkt.SubmitLimitEntry(model.OrderIntent{
		ClientOrderID:  "MKT_SAME_BAR_TP1",
		Symbol:         "ETHUSDT",
		Side:           model.SideLong,
		EntryOrderType: "MARKET",
		LimitPrice:     decimal.NewFromFloat(100.0),
		Qty:            decimal.NewFromFloat(2.0),
		SLPrice:        decimal.NewFromFloat(95.0),
		TP1Price:       decimal.NewFromFloat(103.0),
		TPPrice:        decimal.NewFromFloat(110.0),
		ATRAtEntry:     decimal.NewFromFloat(2.0),
		CreatedAt:      t0,
	})
	bMkt.ProcessCandle(data.HistoricalCandle{
		OpenTime:  t0,
		CloseTime: t0.Add(5*time.Minute - time.Millisecond),
		Symbol:    "ETHUSDT",
		Open:      100.0,
		High:      104.0,
		Low:       99.0,
		Close:     103.5,
	}, 1)
	if len(bMkt.ClosedTrades) != 1 || bMkt.ClosedTrades[0].ExitReason != "PARTIAL_TAKE_PROFIT" {
		t.Fatalf("expected MARKET entry-bar TP1 trigger when SL untouched, got trades=%+v", bMkt.ClosedTrades)
	}

	// 4. Intrabar adverse wick triggers cross-margin liquidation even if Close recovers.
	bLiq := NewSimBroker(SimBrokerConfig{
		InitialEquityUSDT:       decimal.NewFromFloat(100.0),
		AccountLeverage:         10.0,
		EntryOrderType:          "MARKET",
		SlippageRate:            decimal.Zero,
		SlippageSet:             true,
		MakerFeeSet:             true,
		TakerFeeSet:             true,
		IntrabarConflictSLFirst: true,
		Unconstrained:           true,
	})
	bLiq.SetExchangeFilter("BTCUSDT", model.ExchangeFilter{TickSize: decimal.NewFromFloat(0.1), StepSize: decimal.NewFromFloat(0.1)})
	_, _ = bLiq.SubmitLimitEntry(model.OrderIntent{
		Symbol:     "BTCUSDT",
		Side:       model.SideShort,
		Qty:        decimal.NewFromFloat(9.0),
		LimitPrice: decimal.NewFromFloat(100.0),
		SLPrice:    decimal.NewFromFloat(150.0),
		TPPrice:    decimal.NewFromFloat(50.0),
		CreatedAt:  t0,
	})
	bLiq.ProcessCandle(data.HistoricalCandle{
		OpenTime:  t0,
		CloseTime: t0.Add(5*time.Minute - time.Millisecond),
		Symbol:    "BTCUSDT",
		Open:      100.0,
		High:      113.0, // unrealized -117 <= maintMargin even though Close recovers to 101!
		Low:       99.5,
		Close:     101.0,
	}, 1)
	if !bLiq.CheckCrossMarginLiquidation(0.005, t0.Add(5*time.Minute), 1) {
		t.Fatalf("expected intrabar wick High=113 to trigger cross-margin liquidation")
	}
}

func TestSimBroker_ExpiredLimitGapDoesNotFillAndIsolatedLiquidation(t *testing.T) {
	t0 := time.Date(2026, 6, 15, 10, 0, 0, 0, time.UTC)
	f := model.ExchangeFilter{TickSize: decimal.NewFromFloat(0.01), StepSize: decimal.NewFromFloat(0.1)}

	// 1. Expired LIMIT order must expire as TimedOut if a candle gap skips past TimeoutTime (c.OpenTime >= TimeoutTime).
	bGap := NewSimBroker(SimBrokerConfig{
		InitialEquityUSDT:   decimal.NewFromFloat(1000.0),
		EntryOrderType:      "LIMIT",
		CandleDuration:      15 * time.Minute,
		SignalDelayBars:     1,
		LimitOrderTimeout:   30 * time.Minute,
		PenetrationTicks:    1,
		PenetrationTicksSet: true,
	})
	bGap.SetExchangeFilter("ETHUSDT", f)
	if ok, err := bGap.SubmitLimitEntry(model.OrderIntent{
		ClientOrderID: "GAP_LIMIT",
		Symbol:        "ETHUSDT",
		Side:          model.SideShort,
		LimitPrice:    decimal.NewFromFloat(100.0),
		Qty:           decimal.NewFromFloat(1.0),
		SLPrice:       decimal.NewFromFloat(105.0),
		TPPrice:       decimal.NewFromFloat(90.0),
		CreatedAt:     t0, // TimeoutTime = 10:30 UTC (after 1 bar SignalDelayBars=1 at 10:15? CreatedAt+30m = 10:30)
	}); !ok || err != nil {
		t.Fatalf("submit failed: ok=%v err=%v", ok, err)
	}
	// Missing 10:15..10:45 bars; next candle opens at 10:45 UTC (>= 10:30 TimeoutTime) and shoots past LimitPrice 100.
	bGap.ProcessCandle(data.HistoricalCandle{
		OpenTime:  t0.Add(45 * time.Minute),
		CloseTime: t0.Add(60*time.Minute - time.Millisecond),
		Symbol:    "ETHUSDT",
		Open:      99.0,
		High:      101.0,
		Low:       98.0,
		Close:     99.5,
	}, 3)
	if bGap.Stats.Filled != 0 || bGap.Stats.TimedOut != 1 || bGap.HasActiveOrderOrPosition("ETHUSDT") {
		t.Fatalf("expected expired LIMIT order across candle gap to time out with 0 fills, got stats=%+v active=%v", bGap.Stats, bGap.HasActiveOrderOrPosition("ETHUSDT"))
	}

	// 2. CheckIsolatedMarginLiquidation liquidates ONLY the breached isolated position even with large total equity.
	bIso := NewSimBroker(SimBrokerConfig{
		InitialEquityUSDT:       decimal.NewFromFloat(10000.0),
		AccountLeverage:         10.0,
		EntryOrderType:          "MARKET",
		SlippageRate:            decimal.Zero,
		SlippageSet:             true,
		MakerFeeSet:             true,
		TakerFeeSet:             true,
		IntrabarConflictSLFirst: true,
		MaxHoldingDuration:      24 * time.Hour,
	})
	bIso.SetExchangeFilter("BADUSDT", f)
	bIso.SetExchangeFilter("GOODUSDT", f)
	// BADUSDT SHORT at 100, Qty=1 -> initial margin 10 USDT; SL intentionally far (130) to simulate gap past SL.
	_, _ = bIso.SubmitLimitEntry(model.OrderIntent{
		Symbol:     "BADUSDT",
		Side:       model.SideShort,
		Qty:        decimal.NewFromFloat(1.0),
		LimitPrice: decimal.NewFromFloat(100.0),
		SLPrice:    decimal.NewFromFloat(130.0),
		TPPrice:    decimal.NewFromFloat(70.0),
		CreatedAt:  t0,
	})
	_, _ = bIso.SubmitLimitEntry(model.OrderIntent{
		Symbol:     "GOODUSDT",
		Side:       model.SideShort,
		Qty:        decimal.NewFromFloat(1.0),
		LimitPrice: decimal.NewFromFloat(100.0),
		SLPrice:    decimal.NewFromFloat(110.0),
		TPPrice:    decimal.NewFromFloat(80.0),
		CreatedAt:  t0,
	})
	// BADUSDT wicks to High=111 (-11 USDT unrealized < +10 initMargin - 0.55 maintMargin), Close settles back to 101.
	bIso.ProcessCandle(data.HistoricalCandle{
		OpenTime:  t0,
		CloseTime: t0.Add(15*time.Minute - time.Millisecond),
		Symbol:    "BADUSDT",
		Open:      100.0,
		High:      111.0,
		Low:       99.5,
		Close:     101.0,
	}, 1)
	bIso.ProcessCandle(data.HistoricalCandle{
		OpenTime:  t0,
		CloseTime: t0.Add(15*time.Minute - time.Millisecond),
		Symbol:    "GOODUSDT",
		Open:      100.0,
		High:      101.0,
		Low:       99.0,
		Close:     99.5,
	}, 1)

	liqCnt := bIso.CheckIsolatedMarginLiquidation(0.005, t0.Add(15*time.Minute), 1)
	if liqCnt != 1 || bIso.Stats.LiquidatedCount != 1 {
		t.Fatalf("expected exactly 1 isolated liquidation, got liqCnt=%d stats=%+v", liqCnt, bIso.Stats)
	}
	if bIso.HasActiveOrderOrPosition("BADUSDT") {
		t.Fatalf("expected BADUSDT liquidated and removed from OpenPositions")
	}
	if !bIso.HasActiveOrderOrPosition("GOODUSDT") {
		t.Fatalf("expected healthy GOODUSDT position to remain open under ISOLATED margin")
	}
	if len(bIso.ClosedTrades) != 1 || bIso.ClosedTrades[0].ExitReason != "LIQUIDATION" || bIso.ClosedTrades[0].Symbol != "BADUSDT" {
		t.Fatalf("unexpected closed trade after isolated liquidation: %+v", bIso.ClosedTrades)
	}
}

func TestSimBroker_StrategyExitProfilesAndFilteredSlots(t *testing.T) {
	t0 := time.Date(2026, 10, 1, 0, 0, 0, 0, time.UTC)
	f := model.ExchangeFilter{
		TickSize:    decimal.NewFromFloat(0.01),
		StepSize:    decimal.NewFromFloat(0.1),
		MinQty:      decimal.NewFromFloat(0.1),
		MinNotional: decimal.NewFromFloat(5.0),
	}
	b := NewSimBroker(SimBrokerConfig{
		InitialEquityUSDT:     decimal.NewFromFloat(1000.0),
		MaxSlots:              9,
		AccountLeverage:       10.0,
		EntryOrderType:        "MARKET",
		SlippageRate:          decimal.Zero,
		SlippageSet:           true,
		MakerFeeSet:           true,
		TakerFeeSet:           true,
		TrailingEnabled:       true,
		TrailingActivateATR:   2.5,
		TrailingDistanceATR:   1.0,
		StaleLossExitDuration: 6 * time.Hour,
		MaxHoldingDuration:    18 * time.Hour,
		Unconstrained:         true,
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
	b.SetExchangeFilter("ALTUSDT", f)
	b.SetExchangeFilter("ETHUSDT", f)

	_, _ = b.SubmitLimitEntry(model.OrderIntent{
		Symbol: "ALTUSDT", Side: model.SideShort, StrategyID: "DEFAULT_BASE",
		Qty: decimal.NewFromFloat(1.0), LimitPrice: decimal.NewFromFloat(100.0),
		SLPrice: decimal.NewFromFloat(120.0), TPPrice: decimal.NewFromFloat(70.0),
		ATRAtEntry: decimal.NewFromFloat(2.0), CreatedAt: t0,
	})
	_, _ = b.SubmitLimitEntry(model.OrderIntent{
		Symbol: "ETHUSDT", Side: model.SideShort, StrategyID: "SLV2_CTA4H_L_100M",
		Qty: decimal.NewFromFloat(1.0), LimitPrice: decimal.NewFromFloat(100.0),
		SLPrice: decimal.NewFromFloat(120.0), TPPrice: decimal.NewFromFloat(70.0),
		ATRAtEntry: decimal.NewFromFloat(2.0), CreatedAt: t0,
	})

	for _, sym := range []string{"ALTUSDT", "ETHUSDT"} {
		b.ProcessCandle(data.HistoricalCandle{
			Symbol: sym, OpenTime: t0, CloseTime: t0.Add(15*time.Minute - time.Millisecond),
			Open: 100.0, High: 100.5, Low: 99.5, Close: 100.0,
		}, 1)
	}
	if nonMaj := b.GetActiveSlotCountByFilter(func(s string) bool { return s != "SLV2_CTA4H_L_100M" }); nonMaj != 1 {
		t.Fatalf("expected 1 non-major slot, got %d", nonMaj)
	}
	if maj := b.GetActiveSlotCountByFilter(func(s string) bool { return s == "SLV2_CTA4H_L_100M" }); maj != 1 {
		t.Fatalf("expected 1 major slot, got %d", maj)
	}

	t7 := t0.Add(7 * time.Hour)
	for _, sym := range []string{"ALTUSDT", "ETHUSDT"} {
		b.ProcessCandle(data.HistoricalCandle{
			Symbol: sym, OpenTime: t7, CloseTime: t7.Add(15*time.Minute - time.Millisecond),
			Open: 100.5, High: 101.5, Low: 100.0, Close: 101.0,
		}, 29)
	}
	if b.HasActiveOrderOrPosition("ALTUSDT") {
		t.Fatalf("expected DEFAULT_BASE ALTUSDT closed after 6h underwater stale-loss")
	}
	if !b.HasActiveOrderOrPosition("ETHUSDT") {
		t.Fatalf("expected SLV2_CTA4H_L_100M ETHUSDT to ignore 6h stale-loss via per-strategy profile")
	}

	t49 := t0.Add(49 * time.Hour)
	b.ProcessCandle(data.HistoricalCandle{
		Symbol: "ETHUSDT", OpenTime: t49, CloseTime: t49.Add(15*time.Minute - time.Millisecond),
		Open: 99.0, High: 99.5, Low: 98.5, Close: 99.0,
	}, 197)
	if b.HasActiveOrderOrPosition("ETHUSDT") {
		t.Fatalf("expected ETHUSDT closed after 48h max holding")
	}
}

func TestSimBroker_ChandelierLossSideStopOutUsesStopLossReason(t *testing.T) {
	b := NewSimBroker(SimBrokerConfig{
		InitialEquityUSDT:   decimal.NewFromFloat(1000.0),
		MaxSlots:            3,
		AccountLeverage:     5.0,
		EntryOrderType:      "MARKET",
		MakerFeeRate:        decimal.NewFromFloat(0.0002),
		TakerFeeRate:        decimal.NewFromFloat(0.0005),
		MaxDailyDrawdownPct: -0.50,
		Unconstrained:       true,
		StrategyExitProfiles: map[string]protection.StrategyExitProfile{
			"SLV3_TREND2H_S": {
				HasOverride:         true,
				TrailingEnabled:     true,
				ChandelierTrailing:  true,
				TrailingActivateATR: 0,
				TrailingDistanceATR: 3.0,
			},
		},
	})
	b.SetExchangeFilter("XRPUSDT", model.ExchangeFilter{
		TickSize: decimal.NewFromFloat(0.01), StepSize: decimal.NewFromFloat(0.1), MinNotional: decimal.NewFromFloat(5.0),
	})
	b.SetExchangeFilter("SOLUSDT", model.ExchangeFilter{
		TickSize: decimal.NewFromFloat(0.01), StepSize: decimal.NewFromFloat(0.1), MinNotional: decimal.NewFromFloat(5.0),
	})

	t0 := time.Date(2026, 11, 29, 0, 0, 0, 0, time.UTC)
	// 1. Loss-side Chandelier SL stop-out -> STOP_LOSS
	ok, err := b.SubmitLimitEntry(model.OrderIntent{
		ClientOrderID: "SIM_CTA_LOSS",
		Symbol:        "XRPUSDT",
		StrategyID:    "SLV3_TREND2H_S",
		Side:          model.SideShort,
		Qty:           decimal.NewFromFloat(5.0),
		LimitPrice:    decimal.NewFromFloat(100.0),
		SLPrice:       decimal.NewFromFloat(106.0),
		ATRAtEntry:    decimal.NewFromFloat(2.0),
		CreatedAt:     t0,
	})
	if !ok || err != nil {
		t.Fatalf("submit SIM_CTA_LOSS: %v", err)
	}
	b.ProcessCandle(data.HistoricalCandle{
		Symbol: "XRPUSDT", OpenTime: t0, CloseTime: t0.Add(15 * time.Minute),
		Open: 100.0, High: 100.2, Low: 99.8, Close: 100.0,
	}, 1)
	b.ProcessCandle(data.HistoricalCandle{
		Symbol: "XRPUSDT", OpenTime: t0.Add(15 * time.Minute), CloseTime: t0.Add(30 * time.Minute),
		Open: 100.0, High: 100.2, Low: 99.5, Close: 99.5,
	}, 2)
	posLoss := b.OpenPositions["XRPUSDT"]
	if posLoss == nil || posLoss.ProtectionTier != 3 || !posLoss.CurrentSLPrice.GreaterThan(posLoss.EntryPrice) {
		t.Fatalf("expected loss-side Chandelier SL > entry, got %+v", posLoss)
	}
	b.ProcessCandle(data.HistoricalCandle{
		Symbol: "XRPUSDT", OpenTime: t0.Add(30 * time.Minute), CloseTime: t0.Add(45 * time.Minute),
		Open: 99.5, High: 105.8, Low: 99.5, Close: 105.6,
	}, 3)
	if len(b.ClosedTrades) != 1 || b.ClosedTrades[0].ExitReason != "STOP_LOSS" {
		t.Fatalf("expected STOP_LOSS on losing Chandelier stop-out, got %+v", b.ClosedTrades)
	}

	// 2. Profit-side Chandelier SL stop-out -> TRAILING_STOP
	ok, err = b.SubmitLimitEntry(model.OrderIntent{
		ClientOrderID: "SIM_CTA_WIN",
		Symbol:        "SOLUSDT",
		StrategyID:    "SLV3_TREND2H_S",
		Side:          model.SideShort,
		Qty:           decimal.NewFromFloat(5.0),
		LimitPrice:    decimal.NewFromFloat(100.0),
		SLPrice:       decimal.NewFromFloat(106.0),
		ATRAtEntry:    decimal.NewFromFloat(2.0),
		CreatedAt:     t0.Add(time.Hour),
	})
	if !ok || err != nil {
		t.Fatalf("submit SIM_CTA_WIN: %v", err)
	}
	b.ProcessCandle(data.HistoricalCandle{
		Symbol: "SOLUSDT", OpenTime: t0.Add(time.Hour), CloseTime: t0.Add(75 * time.Minute),
		Open: 100.0, High: 100.2, Low: 99.8, Close: 100.0,
	}, 4)
	b.ProcessCandle(data.HistoricalCandle{
		Symbol: "SOLUSDT", OpenTime: t0.Add(75 * time.Minute), CloseTime: t0.Add(90 * time.Minute),
		Open: 99.8, High: 99.9, Low: 92.0, Close: 92.0,
	}, 5)
	posWin := b.OpenPositions["SOLUSDT"]
	if posWin == nil || posWin.ProtectionTier != 3 || posWin.CurrentSLPrice.GreaterThan(posWin.EntryPrice) {
		t.Fatalf("expected profit-side Chandelier SL <= entry, got %+v", posWin)
	}
	b.ProcessCandle(data.HistoricalCandle{
		Symbol: "SOLUSDT", OpenTime: t0.Add(90 * time.Minute), CloseTime: t0.Add(105 * time.Minute),
		Open: 92.0, High: 98.5, Low: 92.0, Close: 98.2,
	}, 6)
	if len(b.ClosedTrades) != 2 || b.ClosedTrades[1].ExitReason != "TRAILING_STOP" {
		t.Fatalf("expected TRAILING_STOP on profitable Chandelier stop-out, got %+v", b.ClosedTrades)
	}
}

func TestSimBroker_HonestLimitPenetrationAndVolumeThrough(t *testing.T) {
	b := NewSimBroker(SimBrokerConfig{
		InitialEquityUSDT:         decimal.NewFromFloat(1000.0),
		MaxSlots:                  3,
		AccountLeverage:           5.0,
		EntryOrderType:            "LIMIT",
		PenetrationTicks:          1,
		LimitMinPenetrationBps:    10.0, // 0.10% -> LONG 100.0 needs low <= 99.90
		LimitMinVolumeThroughMult: 10.0, // Order notional $1000 needs >= $10,000 est volume through limit
		MakerFeeRate:              decimal.NewFromFloat(0.0002),
		TakerFeeRate:              decimal.NewFromFloat(0.0005),
		SlippageRate:              decimal.NewFromFloat(0.0002),
		LimitOrderTimeout:         2 * time.Hour,
		Unconstrained:             true,
	})
	b.SetExchangeFilter("SOLUSDT", model.ExchangeFilter{
		TickSize: decimal.NewFromFloat(0.01), StepSize: decimal.NewFromFloat(0.1), MinNotional: decimal.NewFromFloat(5.0),
	})

	t0 := time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC)
	ok, err := b.SubmitLimitEntry(model.OrderIntent{
		Symbol: "SOLUSDT", Side: model.SideLong, StrategyID: "DEFAULT_BASE",
		Qty: decimal.NewFromFloat(10.0), LimitPrice: decimal.NewFromFloat(100.0),
		SLPrice: decimal.NewFromFloat(95.0), TPPrice: decimal.NewFromFloat(110.0),
		ATRAtEntry: decimal.NewFromFloat(1.0), CreatedAt: t0,
	})
	if !ok || err != nil {
		t.Fatalf("submit failed: %v", err)
	}

	// Bar 1: touches 99.95 (only 5 bps penetration < 10 bps required) -> must NOT fill
	b.ProcessCandle(data.HistoricalCandle{
		Symbol: "SOLUSDT", OpenTime: t0, CloseTime: t0.Add(15 * time.Minute),
		Open: 100.2, High: 100.5, Low: 99.95, Close: 100.1, QuoteVolume: 500000,
	}, 1)
	if len(b.OpenPositions) != 0 || b.Stats.LimitVolRejected != 0 {
		t.Fatalf("expected no fill on insufficient bps penetration, open=%d volReject=%d", len(b.OpenPositions), b.Stats.LimitVolRejected)
	}

	// Bar 2: penetrates down to 99.80 (20 bps >= 10 bps), range=1.0, penDepth=0.20, frac=0.20 -> estVol = 20000*0.20 = 4000 < 10*1000
	b.ProcessCandle(data.HistoricalCandle{
		Symbol: "SOLUSDT", OpenTime: t0.Add(15 * time.Minute), CloseTime: t0.Add(30 * time.Minute),
		Open: 100.1, High: 100.8, Low: 99.80, Close: 100.3, QuoteVolume: 20000,
	}, 2)
	if len(b.OpenPositions) != 0 || b.Stats.LimitVolRejected != 1 {
		t.Fatalf("expected LimitVolRejected=1 and no fill, got open=%d volReject=%d", len(b.OpenPositions), b.Stats.LimitVolRejected)
	}

	// Bar 3: penetrates to 99.50 (50 bps), range=1.0, penDepth=0.50, frac=0.50 -> estVol = 100000*0.50 = 50000 >= 10000 -> MUST fill
	b.ProcessCandle(data.HistoricalCandle{
		Symbol: "SOLUSDT", OpenTime: t0.Add(30 * time.Minute), CloseTime: t0.Add(45 * time.Minute),
		Open: 100.2, High: 100.5, Low: 99.50, Close: 100.1, QuoteVolume: 100000,
	}, 3)
	if len(b.OpenPositions) != 1 || b.Stats.Filled != 1 {
		t.Fatalf("expected limit fill on sufficient penetration and volume, got open=%d filled=%d", len(b.OpenPositions), b.Stats.Filled)
	}
}

func TestSimBroker_ForceMarketAndDynamicSlippageLatency(t *testing.T) {
	b := NewSimBroker(SimBrokerConfig{
		InitialEquityUSDT:        decimal.NewFromFloat(1000.0),
		MaxSlots:                 3,
		AccountLeverage:          5.0,
		EntryOrderType:           "LIMIT",
		ForceMarketEntry:         true,
		SlippageRate:             decimal.NewFromFloat(0.0002), // 2 bps
		DynamicSlippageRangeMult: 0.05,                         // 5% of bar range
		LatencyAdverseBps:        1.5,                          // +1.5 bps
		MakerFeeRate:             decimal.NewFromFloat(0.0002),
		TakerFeeRate:             decimal.NewFromFloat(0.0005),
	})
	b.SetExchangeFilter("BTCUSDT", model.ExchangeFilter{
		TickSize: decimal.NewFromFloat(0.01), StepSize: decimal.NewFromFloat(0.001), MinNotional: decimal.NewFromFloat(5.0),
	})

	t0 := time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC)
	_, _ = b.SubmitLimitEntry(model.OrderIntent{
		Symbol: "BTCUSDT", Side: model.SideLong, StrategyID: "DEFAULT_BASE",
		Qty: decimal.NewFromFloat(1.0), LimitPrice: decimal.NewFromFloat(90.0),
		SLPrice: decimal.NewFromFloat(95.0), TPPrice: decimal.NewFromFloat(120.0),
		ATRAtEntry: decimal.NewFromFloat(2.0), CreatedAt: t0,
	})
	// Open=100, High=102, Low=98 -> range/open = 4% -> dynamic = 0.04*0.05 = 0.0020 (20 bps)
	// Total slippage = 2 + 20 + 1.5 = 23.5 bps -> LONG fill = 100 * 1.00235 = 100.235 -> rounded up tick = 100.24
	b.ProcessCandle(data.HistoricalCandle{
		Symbol: "BTCUSDT", OpenTime: t0, CloseTime: t0.Add(15 * time.Minute),
		Open: 100.0, High: 102.0, Low: 98.0, Close: 101.0,
	}, 1)
	pos := b.OpenPositions["BTCUSDT"]
	if pos == nil {
		t.Fatalf("expected position filled via ForceMarketEntry")
	}
	if pos.EntryWasMaker || b.Stats.MarketFilled != 1 {
		t.Fatalf("expected taker MARKET fill, got wasMaker=%v marketFilled=%d", pos.EntryWasMaker, b.Stats.MarketFilled)
	}
	ep, _ := pos.EntryPrice.Float64()
	if ep < 100.23 || ep > 100.25 {
		t.Fatalf("expected entry price ~100.24 with dynamic+latency slippage, got %.4f", ep)
	}

	// Bar 2: SL hit at 95.0; Open=96, High=96, Low=92 -> range/open = 4/96 = 4.1667% -> dyn = 20.83 bps
	// Total exit slip ~ 24.33 bps -> exitPrice ~ 95 * (1 - 0.002433) = ~94.769
	b.ProcessCandle(data.HistoricalCandle{
		Symbol: "BTCUSDT", OpenTime: t0.Add(15 * time.Minute), CloseTime: t0.Add(30 * time.Minute),
		Open: 96.0, High: 96.0, Low: 92.0, Close: 93.0,
	}, 2)
	if len(b.ClosedTrades) != 1 {
		t.Fatalf("expected 1 closed trade on SL")
	}
	xp, _ := b.ClosedTrades[0].ExitPrice.Float64()
	if xp >= 94.95 || xp < 94.60 {
		t.Fatalf("expected SL exit price slipped by dynamic+latency (~94.77), got %.4f", xp)
	}
}

func TestSimBroker_IntentLimitTTL_ChandelierWiring_AndDelistSettledGuard(t *testing.T) {
	b := NewSimBroker(SimBrokerConfig{
		InitialEquityUSDT:   decimal.NewFromFloat(1000.0),
		MaxSlots:            2,
		AccountLeverage:     5.0,
		EntryOrderType:      "LIMIT",
		LimitOrderTimeout:   45 * time.Second,
		TrailingEnabled:     true,
		ChandelierTrailing:  true,
		TrailingDistanceATR: 3.0,
		SlippageRate:        decimal.NewFromFloat(0.0002),
		TakerFeeRate:        decimal.NewFromFloat(0.0005),
		MakerFeeRate:        decimal.NewFromFloat(0.0002),
	})
	if !b.toProtectionConfig().ChandelierTrailing {
		t.Fatalf("expected SimBroker toProtectionConfig().ChandelierTrailing == true")
	}
	b.SetExchangeFilter("SOLUSDT", model.ExchangeFilter{
		TickSize: decimal.NewFromFloat(0.01), StepSize: decimal.NewFromFloat(0.1), MinNotional: decimal.NewFromFloat(5.0),
	})

	t0 := time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC)
	ok, err := b.SubmitLimitEntry(model.OrderIntent{
		Symbol: "SOLUSDT", Side: model.SideLong, StrategyID: "SLV2_CTA4H_L_100M",
		Qty: decimal.NewFromFloat(1.0), LimitPrice: decimal.NewFromFloat(90.0),
		LimitTTL: 2 * time.Hour,
		SLPrice:  decimal.NewFromFloat(85.0), TPPrice: decimal.Zero,
		ATRAtEntry: decimal.NewFromFloat(1.0), CreatedAt: t0,
	})
	if !ok || err != nil {
		t.Fatalf("SubmitLimitEntry failed: ok=%v err=%v", ok, err)
	}
	// Bar at +30m (> 45s default LimitOrderTimeout, < 2h LimitTTL): must NOT expire
	b.ProcessCandle(data.HistoricalCandle{
		Symbol: "SOLUSDT", OpenTime: t0, CloseTime: t0.Add(30 * time.Minute),
		Open: 100.0, High: 101.0, Low: 99.0, Close: 100.5, QuoteVolume: 500000,
	}, 1)
	if len(b.PendingOrders) != 1 || b.Stats.TimedOut != 0 {
		t.Fatalf("expected pending order with LimitTTL=2h to remain pending at +30m, pending=%d timedOut=%d", len(b.PendingOrders), b.Stats.TimedOut)
	}
	// Bar ending after 2h: must fill/expire per LimitTTL (here miss price -> expire at >= 2h)
	b.ProcessCandle(data.HistoricalCandle{
		Symbol: "SOLUSDT", OpenTime: t0.Add(2 * time.Hour), CloseTime: t0.Add(2*time.Hour + 15*time.Minute),
		Open: 100.0, High: 101.0, Low: 99.0, Close: 100.5, QuoteVolume: 500000,
	}, 2)
	if len(b.PendingOrders) != 0 || b.Stats.TimedOut != 1 {
		t.Fatalf("expected LimitTTL=2h order to time out after 2h, pending=%d timedOut=%d", len(b.PendingOrders), b.Stats.TimedOut)
	}

	// Open position and ForceClosePosition with non-delist reason must NOT increment DelistSettled
	b.SubmitLimitEntry(model.OrderIntent{
		Symbol: "SOLUSDT", Side: model.SideLong, StrategyID: "SLV2_CTA4H_L_100M",
		Qty: decimal.NewFromFloat(1.0), LimitPrice: decimal.NewFromFloat(100.0),
		EntryOrderType: "MARKET", SLPrice: decimal.NewFromFloat(90.0), TPPrice: decimal.Zero,
		ATRAtEntry: decimal.NewFromFloat(1.0), CreatedAt: t0.Add(3 * time.Hour),
	})
	b.ProcessCandle(data.HistoricalCandle{
		Symbol: "SOLUSDT", OpenTime: t0.Add(3 * time.Hour), CloseTime: t0.Add(3*time.Hour + 15*time.Minute),
		Open: 100.0, High: 101.0, Low: 99.5, Close: 100.5, QuoteVolume: 500000,
	}, 3)
	if !b.ForceClosePosition("SOLUSDT", decimal.NewFromFloat(100.5), "TEST_CLEANUP", t0.Add(4*time.Hour), 4) {
		t.Fatalf("expected ForceClosePosition cleanup to succeed")
	}
	if b.Stats.DelistSettled != 0 {
		t.Fatalf("expected DelistSettled=0 for non-delist reason, got %d", b.Stats.DelistSettled)
	}

	// Weekly Loss Guard: trips at <= -6% and resets next Monday 00:00 UTC; side slot counts match
	wb := NewSimBroker(SimBrokerConfig{
		InitialEquityUSDT:    decimal.NewFromFloat(200.0),
		MaxSlots:             6,
		MaxDailyDrawdownPct:  -0.25,
		MaxWeeklyDrawdownPct: -0.06,
		AccountLeverage:      8.0,
		MakerFeeRate:         decimal.Zero,
		TakerFeeRate:         decimal.Zero,
		SlippageRate:         decimal.Zero,
		MakerFeeSet:          true,
		TakerFeeSet:          true,
		SlippageSet:          true,
		Unconstrained:        true,
	})
	mon := time.Date(2026, 11, 2, 0, 0, 0, 0, time.UTC)
	wb.SubmitLimitEntry(model.OrderIntent{
		Symbol: "ETHUSDT", Side: model.SideLong, StrategyID: "SLV4_CARRY4H_L",
		Qty: decimal.NewFromFloat(1.0), LimitPrice: decimal.NewFromFloat(100.0),
		EntryOrderType: "MARKET", SLPrice: decimal.NewFromFloat(80.0), TPPrice: decimal.Zero,
		ATRAtEntry: decimal.NewFromFloat(2.0), CreatedAt: mon,
	})
	if wb.GetActiveSideSlotCount(model.SideLong) != 1 || wb.GetActiveSideSlotCount(model.SideShort) != 0 {
		t.Fatalf("expected 1 LONG / 0 SHORT slot, got L=%d S=%d", wb.GetActiveSideSlotCount(model.SideLong), wb.GetActiveSideSlotCount(model.SideShort))
	}
	wb.ProcessCandle(data.HistoricalCandle{
		Symbol: "ETHUSDT", OpenTime: mon, CloseTime: mon.Add(15 * time.Minute),
		Open: 100.0, High: 101.0, Low: 99.0, Close: 100.0, QuoteVolume: 500000,
	}, 0)
	// Trigger SL at 80 (-$20 = -10% <= -6%)
	wb.ProcessCandle(data.HistoricalCandle{
		Symbol: "ETHUSDT", OpenTime: mon.Add(15 * time.Minute), CloseTime: mon.Add(30 * time.Minute),
		Open: 100.0, High: 100.0, Low: 79.0, Close: 80.0, QuoteVolume: 500000,
	}, 1)
	if !wb.IsCircuitBreakerTripped() {
		t.Fatalf("expected weekly loss guard tripped after -10%% loss")
	}
	// Tuesday stays tripped; next Monday 00:00 UTC resets cleanly
	tue := mon.Add(24 * time.Hour)
	wb.ProcessCandle(data.HistoricalCandle{
		Symbol: "BTCUSDT", OpenTime: tue, CloseTime: tue.Add(15 * time.Minute),
		Open: 100.0, High: 101.0, Low: 99.0, Close: 100.0, QuoteVolume: 500000,
	}, 2)
	if !wb.IsCircuitBreakerTripped() {
		t.Fatalf("expected weekly loss guard to remain tripped on Tuesday")
	}
	nextMon := mon.AddDate(0, 0, 7)
	wb.ProcessCandle(data.HistoricalCandle{
		Symbol: "BTCUSDT", OpenTime: nextMon, CloseTime: nextMon.Add(15 * time.Minute),
		Open: 100.0, High: 101.0, Low: 99.0, Close: 100.0, QuoteVolume: 500000,
	}, 3)
	if wb.IsCircuitBreakerTripped() {
		t.Fatalf("expected weekly loss guard to reset next Monday 00:00 UTC")
	}
}

func TestSimBroker_BaseFillTimeGatingAndFixedEquityDownsideCap(t *testing.T) {
	cfg := SimBrokerConfig{
		InitialEquityUSDT:     decimal.NewFromFloat(1000.0),
		EquityModeCompounding: false,
		MaxDailyDrawdownPct:   -0.50,
		AccountLeverage:       8.0,
		MaxSlots:              3,
		CandleDuration:        15 * time.Minute,
		LimitOrderTimeout:     1 * time.Hour,
		SignalDelayBars:       1,
		PenetrationTicks:      1,
	}
	sb := NewSimBroker(cfg)
	sb.SetExchangeFilter("SOLUSDT", model.ExchangeFilter{
		TickSize: decimal.NewFromFloat(0.01), StepSize: decimal.NewFromFloat(0.1), MinQty: decimal.NewFromFloat(0.1), MinNotional: decimal.NewFromFloat(5),
	})

	// Fixed-equity mode caps upside at InitialEquityUSDT (1000) AND shrinks sizing during drawdown
	sb.Mu.Lock()
	sb.RealizedEquityUSDT = decimal.NewFromFloat(1500.0)
	sb.OpenPositions = make(map[string]*SimPosition)
	sb.Mu.Unlock()
	if eq := sb.GetSizingEquityUSDT(); !eq.Equal(decimal.NewFromFloat(1000.0)) {
		t.Fatalf("expected fixed sizing equity capped at 1000 during profit, got %s", eq)
	}
	sb.Mu.Lock()
	sb.RealizedEquityUSDT = decimal.NewFromFloat(720.0)
	sb.Mu.Unlock()
	if eq := sb.GetSizingEquityUSDT(); !eq.Equal(decimal.NewFromFloat(720.0)) {
		t.Fatalf("expected fixed sizing equity shrunk to 720 during drawdown, got %s", eq)
	}
}

func TestSimBroker_SignalDelayBarsAndUniqueTradeIDs(t *testing.T) {
	// 1. SignalDelayBars=2 defers evaluation by 1 extra candle duration after PlacedTime.
	cfg := SimBrokerConfig{
		InitialEquityUSDT:   decimal.NewFromFloat(1000.0),
		MaxDailyDrawdownPct: -0.50,
		AccountLeverage:     5.0,
		MaxSlots:            3,
		CandleDuration:      15 * time.Minute,
		LimitOrderTimeout:   2 * time.Hour,
		SignalDelayBars:     2,
		PenetrationTicks:    1,
		PartialTP1Ratio:     0.5,
		PartialTPEnabled:    true,
		TrailingEnabled:     false,
	}
	sb := NewSimBroker(cfg)
	sb.SetExchangeFilter("ETHUSDT", model.ExchangeFilter{
		TickSize: decimal.NewFromFloat(0.01), StepSize: decimal.NewFromFloat(0.1), MinQty: decimal.NewFromFloat(0.1), MinNotional: decimal.NewFromFloat(5),
	})

	t0 := time.Date(2026, 3, 1, 0, 0, 0, 0, time.UTC)
	_, err := sb.SubmitLimitEntry(model.OrderIntent{
		ClientOrderID: "DELAY_TEST", Symbol: "ETHUSDT", Side: model.SideLong,
		StrategyID: "SLV2_CTA4H_L", EntryOrderType: "LIMIT",
		Qty: decimal.NewFromFloat(1.0), LimitPrice: decimal.NewFromFloat(100.0),
		SLPrice: decimal.NewFromFloat(90.0), TP1Price: decimal.NewFromFloat(110.0), TPPrice: decimal.NewFromFloat(115.0),
		CreatedAt: t0, LimitTTL: 2 * time.Hour,
	})
	if err != nil {
		t.Fatalf("SubmitLimitEntry error: %v", err)
	}

	// Bar 0 at OpenTime == t0 (delayDur = 15m -> t0+15m) must NOT fill yet even if Low penetrates LimitPrice.
	sb.ProcessCandle(data.HistoricalCandle{
		Symbol: "ETHUSDT", OpenTime: t0, CloseTime: t0.Add(15 * time.Minute),
		Open: 102, High: 103, Low: 98, Close: 101, QuoteVolume: 1e6,
	}, 0)
	if len(sb.OpenPositions) != 0 {
		t.Fatalf("expected SignalDelayBars=2 to hold pending order on bar 0, got %d open", len(sb.OpenPositions))
	}

	// Bar 1 at OpenTime == t0+15m satisfies delayDur and fills the LIMIT order.
	b1Open := t0.Add(15 * time.Minute)
	sb.ProcessCandle(data.HistoricalCandle{
		Symbol: "ETHUSDT", OpenTime: b1Open, CloseTime: b1Open.Add(15 * time.Minute),
		Open: 102, High: 103, Low: 98, Close: 102, QuoteVolume: 1e6,
	}, 1)
	if len(sb.OpenPositions) != 1 {
		t.Fatalf("expected SignalDelayBars=2 to allow fill at t0+15m, got %d open", len(sb.OpenPositions))
	}

	// 2. Bar 2 hits both TP1 (110) and full TP (115) on the exact same candle; closed IDs must be unique.
	b2Open := b1Open.Add(15 * time.Minute)
	sb.ProcessCandle(data.HistoricalCandle{
		Symbol: "ETHUSDT", OpenTime: b2Open, CloseTime: b2Open.Add(15 * time.Minute),
		Open: 102, High: 116, Low: 101, Close: 115, QuoteVolume: 1e6,
	}, 2)
	if len(sb.ClosedTrades) != 2 {
		t.Fatalf("expected 2 closed trades (TP1 + TP) on same bar, got %d (%+v)", len(sb.ClosedTrades), sb.ClosedTrades)
	}
	if sb.ClosedTrades[0].ID == sb.ClosedTrades[1].ID {
		t.Fatalf("expected unique trade IDs for same-bar exits, both got %q", sb.ClosedTrades[0].ID)
	}
}

func TestSimBroker_DynamicSlippageSubBarSqrtScaling(t *testing.T) {
	b := NewSimBroker(SimBrokerConfig{
		InitialEquityUSDT:        decimal.NewFromFloat(1000.0),
		CandleDuration:           15 * time.Minute,
		SlippageRate:             decimal.Zero,
		SlippageSet:              true,
		DynamicSlippageRangeMult: 0.05,
	})
	t0 := time.Date(2026, 5, 1, 0, 0, 0, 0, time.UTC)

	// 15m bar: 4% range -> 0.04 * 0.05 = 20 bps
	r15m := b.effectiveSlippageRate(data.HistoricalCandle{
		OpenTime:  t0,
		CloseTime: t0.Add(15*time.Minute - time.Millisecond),
		Open:      100.0,
		High:      102.0,
		Low:       98.0,
	}, false).InexactFloat64()
	if math.Abs(r15m-0.0020) > 1e-6 {
		t.Fatalf("expected 15m bar dyn slippage 0.0020, got %.6f", r15m)
	}

	// 1m sub-bar with 4%/sqrt(15) = 1.0328% range should scale up by sqrt(15) to match 20 bps instead of shrinking to 5.16 bps!
	r1m := b.effectiveSlippageRate(data.HistoricalCandle{
		OpenTime:  t0,
		CloseTime: t0.Add(1*time.Minute - time.Millisecond),
		Open:      100.0,
		High:      101.03279556,
		Low:       100.0,
	}, false).InexactFloat64()
	if math.Abs(r1m-0.0020) > 1e-4 {
		t.Fatalf("expected 1m sub-bar sqrt(15)-scaled dyn slippage ~0.0020 (20 bps), got %.6f", r1m)
	}
}

func TestSimBroker_Stage4HardCapsPeakDDConfigHashAndUnconstrained(t *testing.T) {
	now := time.Date(2026, 6, 1, 0, 0, 0, 0, time.UTC)
	const wantHash = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"
	sb := NewSimBroker(SimBrokerConfig{
		InitialEquityUSDT:   decimal.NewFromInt(200),
		MaxSlots:            6,
		MaxDailyDrawdownPct: -0.03,
		MaxPeakDrawdownPct:  0, // must clamp to -0.25
		AccountLeverage:     5.0,
		MakerFeeSet:         true,
		TakerFeeSet:         true,
		SlippageSet:         true,
		ConfigHash:          wantHash,
	})
	mkIntent := func(id, sym string, side model.Side, qty, price, sl float64, ts time.Time) model.OrderIntent {
		return model.OrderIntent{
			ClientOrderID:  id,
			Symbol:         sym,
			Side:           side,
			Qty:            decimal.NewFromFloat(qty),
			LimitPrice:     decimal.NewFromFloat(price),
			SLPrice:        decimal.NewFromFloat(sl),
			EntryOrderType: "LIMIT",
			CreatedAt:      ts,
		}
	}

	// 3 x 1% LONG pass, 4th rejected PORTFOLIO_HEAT_DIR_CAP.
	for i := 1; i <= 3; i++ {
		if ok, err := sb.SubmitLimitEntry(mkIntent(fmt.Sprintf("SL%d", i), fmt.Sprintf("SL%dUSDT", i), model.SideLong, 0.2, 100, 90, now)); !ok || err != nil {
			t.Fatalf("expected sim LONG #%d allowed, got ok=%v err=%v", i, ok, err)
		}
	}
	if ok, err := sb.SubmitLimitEntry(mkIntent("SL4", "SL4USDT", model.SideLong, 0.2, 100, 90, now)); ok || err == nil {
		t.Fatalf("expected sim 4th LONG rejected")
	} else {
		var capErr *protection.EntryHardCapError
		if !errors.As(err, &capErr) || capErr.Code != "PORTFOLIO_HEAT_DIR_CAP" {
			t.Fatalf("expected PORTFOLIO_HEAT_DIR_CAP, got %v", err)
		}
	}

	// Closing a trade propagates ConfigHash onto SimTradeRecord.
	sb.Mu.Lock()
	sb.OpenPositions["BTCUSDT"] = &SimPosition{
		Symbol:         "BTCUSDT",
		Side:           model.SideLong,
		StrategyID:     "SLV2_CTA4H_L_100M",
		Qty:            decimal.NewFromFloat(0.1),
		InitialQty:     decimal.NewFromFloat(0.1),
		EntryPrice:     decimal.NewFromInt(100),
		InitialSLPrice: decimal.NewFromInt(90),
		CurrentSLPrice: decimal.NewFromInt(90),
		OpenTime:       now,
		LastClosePrice: decimal.NewFromInt(105),
	}
	sb.recordClosedTradeLocked(sb.OpenPositions["BTCUSDT"], decimal.NewFromFloat(0.1), decimal.NewFromInt(105), "TIME_STOP_MAX_HOLDING", now.Add(time.Hour), 4)
	sb.Mu.Unlock()
	if len(sb.ClosedTrades) != 1 || sb.ClosedTrades[0].ConfigHash != wantHash {
		t.Fatalf("expected closed trade ConfigHash %q, got %+v", wantHash, sb.ClosedTrades)
	}

	// Daily breaker already tripped MUST NOT short-circuit -25% peak kill-switch latching!
	sb.Mu.Lock()
	sb.CircuitBreakerTripped = true
	sb.RealizedEquityUSDT = decimal.NewFromInt(149) // -25.5% from $200 peak
	sb.Mu.Unlock()
	_ = sb.IsCircuitBreakerTripped()
	sb.Mu.Lock()
	peakHit := sb.PeakBreakerTripped
	sb.Mu.Unlock()
	if !peakHit {
		t.Fatalf("expected SimBroker PeakBreakerTripped latched even with daily breaker already tripped")
	}

	// Unconstrained mode bypasses heat/notional/daily-order caps cleanly.
	sbU := NewSimBroker(SimBrokerConfig{
		InitialEquityUSDT: decimal.NewFromInt(200),
		MaxSlots:          1000,
		Unconstrained:     true,
		MakerFeeSet:       true,
		TakerFeeSet:       true,
		SlippageSet:       true,
	})
	for i := 1; i <= 18; i++ {
		if ok, err := sbU.SubmitLimitEntry(mkIntent(fmt.Sprintf("U%d", i), fmt.Sprintf("U%dUSDT", i), model.SideLong, 5.0, 100, 90, now)); !ok || err != nil {
			t.Fatalf("expected unconstrained order #%d allowed, got ok=%v err=%v", i, ok, err)
		}
	}
}

func TestSimBroker_ForceMarketEntryNormalizesEmptyEntryOrderTypeInHardCaps(t *testing.T) {
	now := time.Date(2026, 8, 10, 12, 0, 0, 0, time.UTC)
	sb := NewSimBroker(SimBrokerConfig{
		InitialEquityUSDT: decimal.NewFromInt(1000),
		MaxSlots:          6,
		AccountLeverage:   5.0,
		ForceMarketEntry:  true,
		MakerFeeRate:      decimal.RequireFromString("0.0002"),
		TakerFeeRate:      decimal.RequireFromString("0.0005"),
		SlippageRate:      decimal.RequireFromString("0.0005"),
		MakerFeeSet:       true,
		TakerFeeSet:       true,
		SlippageSet:       true,
		HardCaps: protection.HardRiskCaps{
			MaxDirectionalHeatPct:      0.03, // $30 max
			MaxTotalHeatPct:            0.10,
			MaxGrossNotionalMult:       5,
			MaxSingleOrderNotionalMult: 5,
			MaxOrdersPerDay:            20,
		},
	})
	// Qty=10, Entry=100, SL=97.18 => adverse=$28.20:
	// LIMIT friction = $1.20 -> $29.40 <= $30.00 (would falsely pass if empty EntryOrderType weren't normalized!)
	// MARKET friction = $2.00 -> $30.20 > $30.00 (must REJECT!)
	intent := model.OrderIntent{
		Symbol:         "SOLUSDT",
		Side:           model.SideLong,
		StrategyID:     "SLV6_H8TREND_L",
		EntryOrderType: "",
		Qty:            decimal.NewFromInt(10),
		LimitPrice:     decimal.NewFromInt(100),
		SLPrice:        decimal.RequireFromString("97.18"),
		CreatedAt:      now,
	}
	if ok, err := sb.SubmitLimitEntry(intent); ok || err == nil {
		t.Fatalf("SimBroker with ForceMarketEntry must reject empty EntryOrderType exceeding MARKET heat cap, got ok=%v err=%v", ok, err)
	}
}
