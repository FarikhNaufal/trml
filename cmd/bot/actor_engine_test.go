package main

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"testing"
	"time"

	"github.com/shopspring/decimal"
	"trml/internal/broker/protection"
	"trml/internal/config"
	"trml/internal/exchange"
	"trml/internal/model"
	"trml/internal/storage"
	"trml/internal/strategy"
)

func TestActorEngine_DryRunBootEntryHardCapAndShutdown(t *testing.T) {
	dbPath := filepath.Join(t.TempDir(), "actor_engine.db")
	db, err := storage.OpenDB(dbPath)
	if err != nil {
		t.Fatalf("open sqlite: %v", err)
	}
	defer db.Close()
	repo := storage.NewRepository(db)

	now := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)
	cfg := &config.Config{
		DryRun:                     true,
		PositionEngine:             "actor",
		InitialEquity:              decimal.NewFromInt(200),
		Leverage:                   5,
		MaxSlots:                   6,
		MaxDailyDrawdown:           -0.03,
		MaxWeeklyDrawdown:          -0.06,
		MaxPeakDrawdownPct:         -0.25,
		MaxDirectionalHeatPct:      0.03,
		MaxTotalHeatPct:            0.04,
		MaxGrossNotionalEquityMult: 4.0,
		MaxSingleOrderNotionalMult: 1.5,
		MaxOrdersPerDay:            15,
		MakerFeeRate:               decimal.NewFromFloat(0.0002),
		TakerFeeRate:               decimal.NewFromFloat(0.0005),
		SlippageRate:               decimal.NewFromFloat(0.0005),
		LimitOrderTimeout:          4 * time.Hour,
		OrphanPositionPolicy:       "PROTECT_ONLY",
	}

	eng := &BotEngine{
		cfg:             cfg,
		configHash:      "test-hash-actor",
		repo:            repo,
		activeStates:    make(map[string]*model.SymbolState),
		exchangeFilters: make(map[string]model.ExchangeFilter),
	}
	eng.initActorDryRunBroker(context.Background(), strategy.BuildDuoExitProfiles(cfg), now)
	defer eng.actorBroker.Close()

	// Oversized order rejected by Stage 4 single-order cap (1.5x $200 = $300).
	ok, err := eng.broker.SubmitLimitEntry(model.OrderIntent{
		ClientOrderID:  "BOT_ACT_BIG",
		Symbol:         "SOLUSDT",
		Side:           model.SideLong,
		StrategyID:     strategy.StrategyIDSLV2CTA4hLong,
		EntryOrderType: "LIMIT",
		Qty:            decimal.NewFromInt(4),
		LimitPrice:     decimal.NewFromInt(100),
		SLPrice:        decimal.NewFromInt(99),
		CreatedAt:      now,
	})
	if ok || err == nil {
		t.Fatalf("expected Stage 4 single-order hard cap rejection, got ok=%v err=%v", ok, err)
	}

	// Valid entry accepted and tracked.
	ok, err = eng.broker.SubmitLimitEntry(model.OrderIntent{
		ClientOrderID:  "BOT_ACT_OK",
		Symbol:         "SOLUSDT",
		Side:           model.SideLong,
		StrategyID:     strategy.StrategyIDSLV2CTA4hLong,
		EntryOrderType: "LIMIT",
		Qty:            decimal.NewFromInt(1),
		LimitPrice:     decimal.NewFromInt(100),
		SLPrice:        decimal.NewFromInt(97),
		CreatedAt:      now,
	})
	if !ok || err != nil {
		t.Fatalf("expected valid actor entry accepted, got ok=%v err=%v", ok, err)
	}
	if eng.broker.GetActiveSlotCount() != 1 {
		t.Fatalf("expected 1 active slot, got %d", eng.broker.GetActiveSlotCount())
	}

	// Daily order count persisted to SQLite.
	cnt, cErr := repo.GetDailyOrderCountForMode(context.Background(), "DRY_RUN", now.Unix()/86400)
	if cErr != nil || cnt != 1 {
		t.Fatalf("expected persisted daily order count=1, got cnt=%d err=%v", cnt, cErr)
	}

	// Verify graceful cancellation of pending entries.
	eng.actorBroker.MarkShuttingDown()
	eng.actorBroker.CancelAllPendingEntries(context.Background())
	if eng.broker.GetActiveSlotCount() != 0 {
		t.Fatalf("expected pending entry canceled on shutdown, active slots=%d", eng.broker.GetActiveSlotCount())
	}
}

func TestActorEngine_PeakDDKillSwitchPersistsAcrossRecovery(t *testing.T) {
	dbPath := filepath.Join(t.TempDir(), "actor_peak.db")
	db, err := storage.OpenDB(dbPath)
	if err != nil {
		t.Fatalf("open sqlite: %v", err)
	}
	defer db.Close()
	repo := storage.NewRepository(db)
	if err := repo.SavePeakStateForMode(context.Background(), "DRY_RUN", decimal.NewFromInt(200), true); err != nil {
		t.Fatalf("save peak state: %v", err)
	}
	cfg := &config.Config{
		DryRun:                     true,
		PositionEngine:             "actor",
		InitialEquity:              decimal.NewFromInt(140),
		Leverage:                   5,
		MaxSlots:                   6,
		MaxPeakDrawdownPct:         -0.25,
		MaxDirectionalHeatPct:      protection.HardCeilingDirectionalHeatPct,
		MaxTotalHeatPct:            protection.HardCeilingTotalHeatPct,
		MaxGrossNotionalEquityMult: protection.HardCeilingGrossNotionalEquityMult,
		MaxSingleOrderNotionalMult: protection.HardCeilingSingleOrderNotionalMult,
		MaxOrdersPerDay:            protection.HardCeilingMaxOrdersPerDay,
		OrphanPositionPolicy:       "PROTECT_ONLY",
	}
	eng := &BotEngine{
		cfg:             cfg,
		repo:            repo,
		activeStates:    make(map[string]*model.SymbolState),
		exchangeFilters: make(map[string]model.ExchangeFilter),
	}
	eng.initActorDryRunBroker(context.Background(), map[string]protection.StrategyExitProfile{}, time.Now().UTC())
	defer eng.actorBroker.Close()

	if !eng.broker.IsCircuitBreakerTripped() {
		t.Fatal("expected latched peak DD kill-switch restored from SQLite")
	}
	ok, err := eng.broker.SubmitLimitEntry(model.OrderIntent{
		ClientOrderID:  "BOT_ACT_BLK",
		Symbol:         "SOLUSDT",
		Side:           model.SideLong,
		StrategyID:     strategy.StrategyIDSLV2CTA4hLong,
		EntryOrderType: "LIMIT",
		Qty:            decimal.NewFromFloat(0.5),
		LimitPrice:     decimal.NewFromInt(100),
		SLPrice:        decimal.NewFromInt(97),
	})
	if ok || err == nil {
		t.Fatalf("expected entry blocked while peak DD kill-switch latched, got ok=%v err=%v", ok, err)
	}
}

func TestActorEngine_LiveBootOrderPeakHWMAndLiquidationGuard(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/fapi/v2/account":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"totalWalletBalance": "250.00", "availableBalance": "200.00", "totalUnrealizedProfit": "0",
				"positions": []map[string]any{
					{"symbol": "SOLUSDT", "positionAmt": "1", "entryPrice": "100", "unrealizedProfit": "0"},
				},
			})
		case "/fapi/v1/openOrders":
			_ = json.NewEncoder(w).Encode([]map[string]any{})
		case "/fapi/v1/openAlgoOrders":
			_ = json.NewEncoder(w).Encode([]map[string]any{
				{"algoId": 10, "clientAlgoId": "ALGO_SL_1", "symbol": "SOLUSDT", "side": "SELL", "orderType": "STOP_MARKET", "quantity": "1", "triggerPrice": "90", "reduceOnly": true},
			})
		case "/fapi/v1/algoOrder":
			_ = json.NewEncoder(w).Encode(map[string]any{"algoId": 11, "clientAlgoId": "ALGO_SL_2"})
		case "/fapi/v2/positionRisk":
			_ = json.NewEncoder(w).Encode([]map[string]any{
				{"symbol": "SOLUSDT", "positionAmt": "1", "entryPrice": "100", "liquidationPrice": "92"},
			})
		default:
			_ = json.NewEncoder(w).Encode(map[string]any{})
		}
	}))
	defer srv.Close()

	db, err := storage.OpenDB(filepath.Join(t.TempDir(), "actor_live.db"))
	if err != nil {
		t.Fatalf("open sqlite: %v", err)
	}
	defer db.Close()
	repo := storage.NewRepository(db)
	// Seed a higher peak equity (300) than current wallet (250) -> SetPeakState must NOT downgrade!
	_ = repo.SavePeakStateForMode(context.Background(), "LIVE", decimal.NewFromInt(300), false)
	// Seed matching SOLUSDT LONG @100 with SL=90 so BootReconcile keeps SL=90 for the liquidation guard test.
	_ = repo.SaveLivePosition(context.Background(), storage.StoredLivePosition{
		Symbol: "SOLUSDT", ClientOrderID: "LIVE_SOL_1", Side: "LONG", StrategyID: "SLV6_H8TREND_L",
		Qty: decimal.NewFromInt(1), InitialQty: decimal.NewFromInt(1), EntryPrice: decimal.NewFromInt(100),
		SLOrderID: 10, SLClientAlgoID: "ALGO_SL_1", SLPrice: decimal.NewFromInt(90), InitialSLPrice: decimal.NewFromInt(90),
		OpenedAt: time.Date(2026, 6, 1, 10, 0, 0, 0, time.UTC),
	})

	cfg := &config.Config{
		Env: config.EnvMainnet, DryRun: false, PositionEngine: "actor",
		Leverage: 5, MaxSlots: 6, MaxDailyDrawdown: -0.03, MaxWeeklyDrawdown: -0.06, MaxPeakDrawdownPct: -0.25,
		MaxDirectionalHeatPct: 0.03, MaxTotalHeatPct: 0.04, MaxGrossNotionalEquityMult: 4, MaxSingleOrderNotionalMult: 1.5, MaxOrdersPerDay: 15,
		OrphanPositionPolicy: "PROTECT_ONLY",
	}
	eng := &BotEngine{
		cfg: cfg, configHash: "live-hash", repo: repo,
		client:          exchange.NewClient(srv.URL, "k", "s"),
		activeStates:    make(map[string]*model.SymbolState),
		exchangeFilters: make(map[string]model.ExchangeFilter),
	}
	eng.initActorLiveBroker(strategy.BuildDuoExitProfiles(cfg))
	defer eng.actorBroker.Close()

	// Exact live boot order: BootReconcile BEFORE recoverSessionDrawdownStates!
	eng.reconcileActorLivePositionsAtBoot(context.Background())
	eng.recoverSessionDrawdownStates(context.Background())

	rs := eng.actorBroker.GetRiskStateSnapshot()
	if !rs.SessionStartEquity.Equal(decimal.NewFromInt(250)) || !rs.WeekStartEquity.Equal(decimal.NewFromInt(250)) {
		t.Fatalf("expected live daily/weekly start equity initialized from Binance (250), got %+v", rs)
	}
	if !rs.PeakEquity.Equal(decimal.NewFromInt(300)) {
		t.Fatalf("expected monotonic PeakEquity=300 preserved, got %s", rs.PeakEquity)
	}

	// auditLiveLiquidationMargins must detect SL=90 beyond liquidationPrice=92 and tighten SL inside safe margin.
	violations := auditLiveLiquidationMargins(context.Background(), eng.client, eng.actorBroker)
	eng.actorBroker.Actor.WaitIdle()
	if violations != 1 {
		t.Fatalf("expected 1 liquidation guard violation, got %d", violations)
	}
	if eng.actorBroker.Actor.InspectSymbol("SOLUSDT").StopPrice.LessThanOrEqual(decimal.NewFromInt(92)) {
		t.Fatalf("expected SL tightened above liquidationPrice 92, got %s", eng.actorBroker.Actor.InspectSymbol("SOLUSDT").StopPrice)
	}

	// RESET_PEAK_EQUITY_ON_BOOT=true clears peak HWM and tripped flag.
	eng.cfg.ResetPeakEquityOnBoot = true
	eng.restoreActorPeakState(context.Background(), "LIVE")
	rs2 := eng.actorBroker.GetRiskStateSnapshot()
	if !rs2.PeakEquity.IsZero() || rs2.PeakBreakerTripped {
		t.Fatalf("expected ResetPeakEquityOnBoot to clear peak state, got %+v", rs2)
	}
}
