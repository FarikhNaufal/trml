package main

import (
	"context"
	"path/filepath"
	"testing"
	"time"

	"github.com/shopspring/decimal"
	"trml/internal/broker/protection"
	"trml/internal/config"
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
