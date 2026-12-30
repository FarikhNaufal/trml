package simbroker

import (
	"testing"
	"time"

	"github.com/shopspring/decimal"
	"trml/internal/backtest/data"
	"trml/internal/model"
)

func testBaseTickBroker(allowPartial bool) *SimBroker {
	b := NewSimBroker(SimBrokerConfig{
		InitialEquityUSDT:     decimal.NewFromFloat(1000),
		MaxSlots:              4,
		CandleDuration:        15 * time.Minute,
		EntryOrderType:        "LIMIT",
		MakerFeeRate:          decimal.NewFromFloat(0.0002),
		TakerFeeRate:          decimal.NewFromFloat(0.0005),
		SlippageRate:          decimal.NewFromFloat(0.0002),
		MakerFeeSet:           true,
		TakerFeeSet:           true,
		SlippageSet:           true,
		LimitOrderTimeout:     30 * time.Minute,
		MaxEntryRepegAttempts: 0,
		TickExecutionEnabled:  true,
		OrderLatencyMs:        100,
		CancelLatencyMs:       100,
		QueuePositionInitMult: 1.0,
		AllowPartialFills:     allowPartial,
		TickSLSlippageBps:     2.0,
	})
	b.SetExchangeFilter("SOLUSDT", model.ExchangeFilter{
		TickSize:    decimal.NewFromFloat(0.01),
		StepSize:    decimal.NewFromFloat(0.1),
		MinNotional: decimal.NewFromFloat(5.0),
	})
	return b
}

func TestTickExecQueueDepletionAndPartialFill(t *testing.T) {
	openT := time.Date(2026, 1, 10, 12, 0, 0, 0, time.UTC)
	closeT := openT.Add(15*time.Minute - time.Millisecond)
	bar := data.HistoricalCandle{
		Symbol: "SOLUSDT", OpenTime: openT, CloseTime: closeT,
		Open: 100.0, High: 100.2, Low: 99.9, Close: 100.0, Volume: 100, QuoteVolume: 10000,
	}

	b := testBaseTickBroker(true)
	_, err := b.SubmitLimitEntry(model.OrderIntent{
		Symbol: "SOLUSDT", Side: model.SideLong, EntryOrderType: "LIMIT",
		LimitPrice: decimal.NewFromFloat(100.0), Qty: decimal.NewFromFloat(2.0),
		SLPrice: decimal.NewFromFloat(95.0), CreatedAt: openT, LimitTTL: 10 * time.Minute,
	})
	if err != nil {
		t.Fatalf("submit failed: %v", err)
	}

	baseMs := openT.UnixMilli()
	// 1. At +50ms (before 100ms latency), print at 99.9 must NOT fill!
	// 2. At +150ms, BBO sets queue ahead = 5.0 at bid 100.0.
	// 3. At +200ms, seller hits 4.0 @ 100.0 -> queue drops to 1.0, NO fill yet.
	// 4. At +300ms, seller hits 2.0 @ 100.0 -> overflow 1.0 -> PARTIAL FILL 1.0!
	// 5. At +11m (timeout), finalizes partial fill of 1.0 as open position.
	ticks := map[string]data.TickSlice{
		"SOLUSDT": {
			BookTickers: []data.HistoricalBookTicker{
				{Symbol: "SOLUSDT", UpdateID: 1, TimeMs: baseMs + 150, BidPrice: 100.0, BidQty: 5.0, AskPrice: 100.05, AskQty: 4.0},
			},
			AggTrades: []data.HistoricalAggTrade{
				{Symbol: "SOLUSDT", AggTradeID: 1, TimeMs: baseMs + 50, Price: 99.90, Qty: 10.0, IsBuyerMaker: true},
				{Symbol: "SOLUSDT", AggTradeID: 2, TimeMs: baseMs + 200, Price: 100.0, Qty: 4.0, IsBuyerMaker: true},
				{Symbol: "SOLUSDT", AggTradeID: 3, TimeMs: baseMs + 300, Price: 100.0, Qty: 2.0, IsBuyerMaker: true},
			},
		},
	}

	b.ProcessCandleBatchWithTicks([]data.HistoricalCandle{bar}, 1, ticks)
	pos, ok := b.OpenPositions["SOLUSDT"]
	if !ok {
		t.Fatalf("expected finalized partial-fill position at timeout, stats=%+v", b.Stats)
	}
	if !pos.Qty.Equal(decimal.NewFromFloat(1.0)) {
		t.Fatalf("expected partial qty=1.0, got %s", pos.Qty)
	}
	if b.Stats.TickPartialFills != 1 {
		t.Fatalf("expected TickPartialFills=1, got %d", b.Stats.TickPartialFills)
	}
}

func TestTickExecPriceThroughAndChronologicalTPBeforeSL(t *testing.T) {
	openT := time.Date(2026, 1, 10, 12, 0, 0, 0, time.UTC)
	closeT := openT.Add(15*time.Minute - time.Millisecond)
	bar := data.HistoricalCandle{
		Symbol: "SOLUSDT", OpenTime: openT, CloseTime: closeT,
		Open: 100.0, High: 106.0, Low: 94.0, Close: 95.0, Volume: 500, QuoteVolume: 50000,
	}

	b := testBaseTickBroker(true)
	b.Cfg.IntrabarConflictSLFirst = true
	_, err := b.SubmitLimitEntry(model.OrderIntent{
		Symbol: "SOLUSDT", Side: model.SideLong, EntryOrderType: "LIMIT",
		LimitPrice: decimal.NewFromFloat(100.0), Qty: decimal.NewFromFloat(1.0),
		SLPrice: decimal.NewFromFloat(95.0), TPPrice: decimal.NewFromFloat(105.0),
		CreatedAt: openT, LimitTTL: 10 * time.Minute,
	})
	if err != nil {
		t.Fatalf("submit failed: %v", err)
	}

	baseMs := openT.UnixMilli()
	ticks := map[string]data.TickSlice{
		"SOLUSDT": {
			BookTickers: []data.HistoricalBookTicker{
				{Symbol: "SOLUSDT", UpdateID: 1, TimeMs: baseMs + 150, BidPrice: 100.0, BidQty: 50.0, AskPrice: 100.05, AskQty: 50.0},
			},
			AggTrades: []data.HistoricalAggTrade{
				// Price strictly through 99.98 fills immediately despite huge queue
				{Symbol: "SOLUSDT", AggTradeID: 1, TimeMs: baseMs + 200, Price: 99.98, Qty: 0.5, IsBuyerMaker: true},
				// TP hits FIRST at +500ms, BEFORE SL at +800ms
				{Symbol: "SOLUSDT", AggTradeID: 2, TimeMs: baseMs + 500, Price: 105.10, Qty: 1.0, IsBuyerMaker: false},
				{Symbol: "SOLUSDT", AggTradeID: 3, TimeMs: baseMs + 800, Price: 94.50, Qty: 1.0, IsBuyerMaker: true},
			},
		},
	}

	b.ProcessCandleBatchWithTicks([]data.HistoricalCandle{bar}, 1, ticks)
	if b.Stats.TickPriceThroughFills != 1 {
		t.Fatalf("expected TickPriceThroughFills=1, got %d", b.Stats.TickPriceThroughFills)
	}
	if len(b.ClosedTrades) != 1 || b.ClosedTrades[0].ExitReason != "TAKE_PROFIT" {
		t.Fatalf("expected TAKE_PROFIT winning chronologically before SL, got %+v", b.ClosedTrades)
	}
}
