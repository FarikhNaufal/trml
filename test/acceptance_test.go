package test

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"github.com/shopspring/decimal"
	"trml/internal/broker"
	"trml/internal/config"
	"trml/internal/indicator"
	"trml/internal/model"
	"trml/internal/strategy"
)

// Acceptance Test Suite: Memverifikasi integrasi penuh D1_DUO_PURE bebas regresi hingga eksekusi broker live.
func TestFullPipelineIntegration(t *testing.T) {
	now := time.Now().UTC().Truncate(4 * time.Hour)

	// 1. Verifikasi Model & Kuantisasi
	filter := model.ExchangeFilter{
		TickSize:    decimal.NewFromFloat(0.01),
		StepSize:    decimal.NewFromFloat(0.1),
		MinQty:      decimal.NewFromFloat(0.1),
		MinNotional: decimal.NewFromFloat(5.0),
		OnboardDate: now.AddDate(-1, 0, 0),
	}

	qPrice, err := model.QuantizePrice(decimal.NewFromFloat(150.126), filter.TickSize, false)
	if err != nil || !qPrice.Equal(decimal.NewFromFloat(150.12)) {
		t.Fatalf("quantize price failed: %v, got %s", err, qPrice)
	}

	// 2. Verifikasi Indikator Trend (Kaufman Efficiency Ratio) pada series tren bersih
	btc4h := make([]model.Candle, 220)
	for i := 0; i < 220; i++ {
		tOpen := now.Add(time.Duration(i-220) * 4 * time.Hour)
		px := 50000.0 + float64(i)*120.0
		btc4h[i] = model.Candle{
			OpenTime:        tOpen,
			CloseTime:       tOpen.Add(4*time.Hour - time.Millisecond),
			Open:            px - 30.0,
			High:            px + 50.0,
			Low:             px - 50.0,
			Close:           px,
			VolumeBase:      1000.0,
			QuoteVolumeUSDT: 300_000_000.0,
		}
	}
	er, erOk := indicator.CalculateEfficiencyRatio(btc4h, 20)
	if !erOk || er < 0.25 {
		t.Fatalf("expected valid Efficiency Ratio >= 0.25 on clean trend, got er=%.3f ok=%v", er, erOk)
	}
	btcRegime, btcValid := strategy.ClassifyBTC4hRegime(btc4h)
	if !btcValid || btcRegime != strategy.BTCRegimeBull {
		t.Fatalf("expected BULL BTC 4h regime, got %v valid=%v", btcRegime, btcValid)
	}

	// 3. Verifikasi Evaluasi & Sizing D1_DUO_PURE (SLV2 4h Long Breakout $100M+)
	sol4h := make([]model.Candle, 220)
	for i := 0; i < 220; i++ {
		tOpen := now.Add(time.Duration(i-220) * 4 * time.Hour)
		px := 100.0 + float64(i)*0.02
		if i >= 180 && i < 219 {
			px = 99.5
		}
		if i == 219 {
			px = 115.0
		}
		sol4h[i] = model.Candle{
			OpenTime:        tOpen,
			CloseTime:       tOpen.Add(4*time.Hour - time.Millisecond),
			Open:            px - 0.1,
			High:            px + 0.5,
			Low:             px - 0.5,
			Close:           px,
			VolumeBase:      200000.0,
			QuoteVolumeUSDT: 25_000_000.0,
		}
	}

	appCfg := config.Config{
		MaxSlots:           6,
		MaxDailyDrawdown:   -0.03,
		Leverage:           8.0,
		RiskPerTradePct:    decimal.NewFromFloat(0.015),
		MaxSlotMarginFrac:  decimal.NewFromFloat(0.30),
		MaxMarginAvailFrac: decimal.NewFromFloat(0.90),
		MakerFeeRate:       decimal.NewFromFloat(0.0002),
		TakerFeeRate:       decimal.NewFromFloat(0.0005),
		SlippageRate:       decimal.NewFromFloat(0.0002),
		EntryOrderType:     "LIMIT",
		MinSLDistancePct:   decimal.NewFromFloat(0.018),
		MaxSLDistancePct:   0.08,
		Duo: config.DuoStrategyConfig{
			MinListingAgeDays: 180,
			SLV2: config.DuoSleeveConfig{
				Enabled:             true,
				TopN:                60,
				MinVolume24hUSDT:    100_000_000,
				MinER20:             0.20,
				EMAFast:             12,
				EMASlow:             36,
				EMATrend:            200,
				BlockBTC4hBear:      true,
				SLATRMultiplier:     2.8,
				MinSLDistancePct:    decimal.NewFromFloat(0.020),
				MaxSLDistancePct:    0.08,
				TrailingEnabled:     true,
				ChandelierTrailing:  true,
				TrailingDistanceATR: 2.8,
				MaxHoldingDuration:  168 * time.Hour,
				CooldownMinutes:     480,
				EntryOrderType:      "MARKET",
				MaxLongFundingRate:  0.0005,
			},
		},
	}
	evalCfg := strategy.FromAppConfig(appCfg)
	wallNow := time.Now().UTC()
	snap := model.MarketSnapshot{
		Symbol:             "SOLUSDT",
		Filter:             filter,
		Now:                wallNow,
		BestBid:            114.98,
		BestAsk:            115.02,
		BookUpdatedAt:      wallNow,
		MarkPrice:          115.00,
		MarkPriceUpdatedAt: wallNow,
		FundingRate:        0.0001,
		FundingUpdatedAt:   wallNow,
	}

	cand := strategy.EvaluateSLV2LongCandidate(snap, sol4h, btcRegime, btcValid, filter.OnboardDate, false, false, evalCfg)
	if !cand.Approved {
		t.Fatalf("expected SLV2 candidate approved, got reason=%s sub=%s", cand.Reason, cand.SubReason)
	}
	intent, ok, reason := strategy.BuildDuoOrderIntent(cand, snap, decimal.NewFromFloat(10000.0), decimal.NewFromFloat(10000.0), evalCfg)
	if !ok || reason != "SIGNAL_APPROVED" || intent.StrategyID != strategy.StrategyIDSLV2CTA4hLong || !intent.TPPrice.IsZero() {
		t.Fatalf("unexpected Duo OrderIntent: ok=%v reason=%s intent=%+v", ok, reason, intent)
	}

	// 4. Verifikasi Live Broker Execution Pipeline
	liveBroker := broker.NewBinanceLiveBroker(broker.LiveBrokerConfig{
		MaxSlots:             6,
		MaxDailyDrawdownPct:  -0.03,
		MaxAccountStaleness:  60 * time.Second,
		LimitOrderTimeout:    4 * time.Hour,
		TrailingEnabled:      true,
		TrailingDistanceATR:  2.8,
		StrategyExitProfiles: strategy.BuildDuoExitProfiles(&appCfg),
	})
	defer liveBroker.Close()

	liveBroker.HandleAccountUpdate(decimal.NewFromFloat(10000.0), decimal.Zero, decimal.NewFromFloat(10000.0), nil, wallNow)

	var entryDispatched int32
	liveBroker.PlaceMarketEntryFn = func(ctx context.Context, intent model.OrderIntent) (int64, error) {
		atomic.AddInt32(&entryDispatched, 1)
		return 888777, nil
	}
	liveBroker.PlaceEntryFn = liveBroker.PlaceMarketEntryFn

	var slDispatched int32
	liveBroker.PlaceAlgoOrderFn = func(ctx context.Context, symbol string, side model.Side, orderType string, qty, triggerPrice decimal.Decimal, clientAlgoID string) (int64, error) {
		if orderType == "STOP_MARKET" {
			atomic.AddInt32(&slDispatched, 1)
			return 666111, nil
		}
		return 666222, nil
	}

	submitted, err := liveBroker.SubmitLimitEntry(intent)
	if err != nil || !submitted {
		t.Fatalf("SubmitLimitEntry failed: submitted=%v, err=%v", submitted, err)
	}
	if atomic.LoadInt32(&entryDispatched) != 1 {
		t.Fatalf("expected PlaceEntryFn called once, got %d", entryDispatched)
	}

	liveBroker.HandleUserDataOrderUpdateDetailed(model.OrderTradeUpdateEvent{
		Symbol:          "SOLUSDT",
		ClientOrderID:   intent.ClientOrderID,
		ExchangeOrderID: 888777,
		Status:          model.StatusFilled,
		CumFilledQty:    intent.Qty,
		LastFilledQty:   intent.Qty,
		AvgPrice:        intent.LimitPrice,
	})

	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if atomic.LoadInt32(&slDispatched) >= 1 {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if atomic.LoadInt32(&slDispatched) < 1 {
		t.Fatalf("expected STOP_MARKET algo order placed after fill, got sl=%d", slDispatched)
	}
}
