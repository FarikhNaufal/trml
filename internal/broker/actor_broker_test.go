package broker

import (
	"testing"
	"time"

	"github.com/shopspring/decimal"
	"trml/internal/broker/posactor"
	"trml/internal/broker/protection"
	"trml/internal/model"
)

func TestActorBrokerHandleAccountUpdateEvent_UsesExchangeEventTime(t *testing.T) {
	now := time.Date(2026, 7, 10, 12, 0, 0, 0, time.UTC)
	sim := posactor.NewSimExchangeAdapter(posactor.SimExchangeConfig{
		InitialBalance: decimal.NewFromInt(1000),
		Leverage:       5,
	})
	actor := posactor.NewActor(posactor.Config{
		Mode:            "LIVE",
		MaxSlots:        6,
		AccountLeverage: 5,
		InitialEquity:   decimal.NewFromInt(1000),
		NowFn:           func() time.Time { return now },
		SyncIO:          true,
	}, sim, nil)
	defer actor.Close()

	b := &ActorBroker{Actor: actor}
	actor.OnAccountSnapshot(posactor.AccountSnapshot{
		WalletBalance:    decimal.NewFromInt(1000),
		AvailableBalance: decimal.NewFromInt(1000),
		EventTime:        now,
		IsFullSnapshot:   true,
	})
	_, err := actor.SubmitEntry(model.OrderIntent{
		ClientOrderID:  "BOT_AB_EXCH_TS",
		Symbol:         "SOLUSDT",
		Side:           model.SideLong,
		StrategyID:     "SLV6_H8TREND_L",
		EntryOrderType: "MARKET",
		Qty:            decimal.NewFromInt(1),
		LimitPrice:     decimal.NewFromInt(100),
		SLPrice:        decimal.NewFromInt(95),
		CreatedAt:      now,
	})
	if err != nil {
		t.Fatalf("SubmitEntry failed: %v", err)
	}
	actor.WaitIdle()

	// Close position at exchange T=100s.
	actor.OnOrderUpdate(model.OrderTradeUpdateEvent{
		ClientOrderID:     "EXIT_TS_100",
		ExchangeOrderID:   77,
		Symbol:            "SOLUSDT",
		OrderSide:         model.SideShort,
		Status:            model.StatusFilled,
		CumFilledQty:      decimal.NewFromInt(1),
		AvgPrice:          decimal.NewFromInt(101),
		ExchangeEventTime: now.Add(100 * time.Second),
	})
	actor.WaitIdle()

	// Lagging WS ACCOUNT_UPDATE has ExchangeEventTime=95s but newer local EventTime=101s.
	b.HandleAccountUpdateEvent(model.AccountUpdateEvent{
		WalletBalance:     decimal.NewFromInt(1000),
		EventTime:         now.Add(101 * time.Second),
		ExchangeEventTime: now.Add(95 * time.Second),
		IsFullSnapshot:    false,
		Positions: map[string]model.LivePosition{
			"SOLUSDT": {Symbol: "SOLUSDT", Side: model.SideLong, Qty: decimal.NewFromInt(1), EntryPrice: decimal.NewFromInt(100)},
		},
	})
	actor.WaitIdle()
	if actor.InspectSymbol("SOLUSDT").HasPosition {
		t.Fatal("ActorBroker.HandleAccountUpdateEvent must forward ExchangeEventTime so lagging WS updates are dropped")
	}
}

func TestHardRiskCaps_EmptyEntryOrderTypeNormalizesToBrokerDefault(t *testing.T) {
	now := time.Date(2026, 8, 10, 12, 0, 0, 0, time.UTC)
	// Hand-calculated:
	// Equity=$1000, MaxDirectionalHeatPct=0.03 => maxDirHeat=$30.00
	// Qty=10, Entry=100, SL=97.09 => adverse=$29.10
	// LIMIT friction (maker 0.02% + taker 0.05% + slip 0.05% = 0.12% * $1000 = $1.20) vs
	// MARKET friction (2*taker 0.05% + 2*slip 0.05% = 0.20% * $1000 = $2.00)
	// Pick SL=97.18 => adverse=$28.20:
	//   LIMIT total risk = 28.20 + 1.20 = $29.40 <= $30.00 (ALLOWED)
	//   MARKET total risk = 28.20 + 2.00 = $30.20 > $30.00 (REJECTED)
	intent := model.OrderIntent{
		ClientOrderID:  "CAP_NORM_1",
		Symbol:         "SOLUSDT",
		Side:           model.SideLong,
		StrategyID:     "SLV6_H8TREND_L",
		EntryOrderType: "", // empty -> must inherit broker MARKET default
		Qty:            decimal.NewFromInt(10),
		LimitPrice:     decimal.NewFromInt(100),
		SLPrice:        decimal.RequireFromString("97.18"),
		CreatedAt:      now,
	}

	dry := NewDryRunBroker(decimal.NewFromInt(1000), DryRunConfig{
		MaxSlots:        6,
		AccountLeverage: 5,
		EntryOrderType:  "MARKET",
		MakerFeeRate:    0.0002,
		TakerFeeRate:    0.0005,
		SlippageRate:    0.0005,
		HardCaps:        protection.HardRiskCaps{MaxDirectionalHeatPct: 0.03, MaxTotalHeatPct: 0.10, MaxGrossNotionalMult: 5, MaxSingleOrderNotionalMult: 5, MaxOrdersPerDay: 20},
	})
	defer dry.Close()
	if ok, err := dry.SubmitLimitEntry(intent); ok || err == nil {
		t.Fatalf("DryRunBroker must normalize empty EntryOrderType to MARKET before HardRiskCaps, got ok=%v err=%v", ok, err)
	}

	live := NewBinanceLiveBroker(LiveBrokerConfig{
		MaxSlots:        6,
		AccountLeverage: 5,
		EntryOrderType:  "MARKET",
		MakerFeeRate:    0.0002,
		TakerFeeRate:    0.0005,
		SlippageRate:    0.0005,
		HardCaps:        protection.HardRiskCaps{MaxDirectionalHeatPct: 0.03, MaxTotalHeatPct: 0.10, MaxGrossNotionalMult: 5, MaxSingleOrderNotionalMult: 5, MaxOrdersPerDay: 20},
	})
	live.WalletBalanceUSDT = decimal.NewFromInt(1000)
	live.AvailableBalanceUSDT = decimal.NewFromInt(1000)
	live.LastAccountUpdateTime = time.Now().UTC()
	if ok, err := live.ReserveEntryIntent(intent); ok || err == nil {
		t.Fatalf("BinanceLiveBroker must normalize empty EntryOrderType to MARKET before HardRiskCaps, got ok=%v err=%v", ok, err)
	}
}
