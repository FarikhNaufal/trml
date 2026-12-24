package posactor

import (
	"context"
	"path/filepath"
	"testing"
	"time"

	"github.com/shopspring/decimal"
	"trml/internal/broker/protection"
	"trml/internal/model"
	"trml/internal/storage"
)

func openTestSQLiteStore(t *testing.T) (*storage.DB, *SQLiteStateStore) {
	t.Helper()
	dbPath := filepath.Join(t.TempDir(), "trml_crash.db")
	db, err := storage.OpenDB(dbPath)
	if err != nil {
		t.Fatalf("open sqlite: %v", err)
	}
	t.Cleanup(func() { _ = db.Close() })
	repo := storage.NewRepository(db)
	return db, NewSQLiteStateStore(repo, "LIVE", false)
}

func newBootActor(cfg Config, adapter ExchangeAdapter, store StateStore) *Actor {
	cfg.RequireBootReconcile = true
	cfg.HardCaps = protection.DefaultHardRiskCaps()
	if cfg.MaxSlots == 0 {
		cfg.MaxSlots = 6
	}
	cfg.SyncIO = true
	return NewActor(cfg, adapter, store)
}

// Covers crash-recovery at ALL 6 FSM stages against a real temporary SQLite DB and surviving exchange state.
func TestCrashRecoveryAtEveryFSMStage(t *testing.T) {
	now := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)

	t.Run("Stage1_IntentSaved_NotOnExchange", func(t *testing.T) {
		_, store := openTestSQLiteStore(t)
		sim := NewSimExchangeAdapter(SimExchangeConfig{InitialBalance: decimal.NewFromInt(1000), Leverage: 5})
		_ = store.SaveEntryIntentSync(context.Background(), model.OrderIntent{
			ClientOrderID:  "BOT_CR1",
			Symbol:         "SOLUSDT",
			Side:           model.SideLong,
			StrategyID:     "SLV2_CTA_4H_L",
			EntryOrderType: "LIMIT",
			Qty:            decimal.NewFromInt(1),
			LimitPrice:     decimal.NewFromInt(100),
			SLPrice:        decimal.NewFromInt(95),
			CreatedAt:      now,
		})

		a2 := newBootActor(Config{Mode: "LIVE", InitialEquity: decimal.NewFromInt(1000), NowFn: func() time.Time { return now }}, sim, store)
		defer a2.Close()
		if err := a2.BootReconcile(context.Background()); err != nil {
			t.Fatalf("boot reconcile: %v", err)
		}
		if a2.InspectSymbol("SOLUSDT").State != PosStateIdle {
			t.Fatalf("expected IDLE after cleaning stale intent, got %+v", a2.InspectSymbol("SOLUSDT"))
		}
		intents, _ := store.LoadEntryIntents(context.Background())
		if len(intents) != 0 {
			t.Fatalf("expected stale intent deleted, got %d", len(intents))
		}
	})

	t.Run("Stage2_ActiveLimitFilledOffline_A1", func(t *testing.T) {
		_, store := openTestSQLiteStore(t)
		sim := NewSimExchangeAdapter(SimExchangeConfig{InitialBalance: decimal.NewFromInt(1000), Leverage: 5})
		// Saved intent before crash, LIMIT filled offline while bot was dead!
		_ = store.SaveEntryIntentSync(context.Background(), model.OrderIntent{
			ClientOrderID:  "BOT_CR2",
			Symbol:         "SOLUSDT",
			Side:           model.SideLong,
			StrategyID:     "SLV2_CTA_4H_L",
			EntryOrderType: "LIMIT",
			Qty:            decimal.NewFromInt(1),
			LimitPrice:     decimal.NewFromInt(100),
			SLPrice:        decimal.NewFromInt(94),
			CreatedAt:      now,
		})
		sim.SeedInitialPosition(ExchangePosition{Symbol: "SOLUSDT", Side: model.SideLong, Qty: decimal.NewFromInt(1), EntryPrice: decimal.NewFromInt(100)}, now)

		a2 := newBootActor(Config{Mode: "LIVE", InitialEquity: decimal.NewFromInt(1000), NowFn: func() time.Time { return now }}, sim, store)
		defer a2.Close()
		if err := a2.BootReconcile(context.Background()); err != nil {
			t.Fatalf("boot reconcile: %v", err)
		}
		snap := a2.InspectSymbol("SOLUSDT")
		if snap.State != PosStateProtected || snap.StrategyID != "SLV2_CTA_4H_L" || !snap.StopPrice.Equal(decimal.NewFromInt(94)) {
			t.Fatalf("A1 boot recovery must restore SL=94 and strategy from intent and arm stop: %+v", snap)
		}
	})

	t.Run("Stage3_UnknownOrderFilledOffline", func(t *testing.T) {
		_, store := openTestSQLiteStore(t)
		sim := NewSimExchangeAdapter(SimExchangeConfig{InitialBalance: decimal.NewFromInt(1000), Leverage: 5})
		_ = store.SaveEntryIntentSync(context.Background(), model.OrderIntent{
			ClientOrderID:  "BOT_CR3",
			Symbol:         "ETHUSDT",
			Side:           model.SideShort,
			StrategyID:     "SLV3_TREND_2H_S",
			EntryOrderType: "LIMIT",
			Qty:            decimal.NewFromFloat(0.1),
			LimitPrice:     decimal.NewFromInt(2000),
			SLPrice:        decimal.NewFromInt(2080),
			CreatedAt:      now,
		})
		sim.SeedInitialPosition(ExchangePosition{Symbol: "ETHUSDT", Side: model.SideShort, Qty: decimal.NewFromFloat(0.1), EntryPrice: decimal.NewFromInt(2000)}, now)

		a2 := newBootActor(Config{Mode: "LIVE", InitialEquity: decimal.NewFromInt(1000), NowFn: func() time.Time { return now }}, sim, store)
		defer a2.Close()
		if err := a2.BootReconcile(context.Background()); err != nil {
			t.Fatalf("boot reconcile: %v", err)
		}
		snap := a2.InspectSymbol("ETHUSDT")
		if snap.State != PosStateProtected || !snap.StopPrice.Equal(decimal.NewFromInt(2080)) {
			t.Fatalf("expected protected SHORT SL=2080, got %+v", snap)
		}
	})

	t.Run("Stage4_OpenUnprotected_RepairedBeforeUnlock", func(t *testing.T) {
		_, store := openTestSQLiteStore(t)
		sim := NewSimExchangeAdapter(SimExchangeConfig{InitialBalance: decimal.NewFromInt(1000), Leverage: 5})
		sim.SeedInitialPosition(ExchangePosition{Symbol: "SOLUSDT", Side: model.SideLong, Qty: decimal.NewFromInt(1), EntryPrice: decimal.NewFromInt(100)}, now)
		_ = store.SavePosition(context.Background(), PersistedPosition{
			Symbol:     "SOLUSDT",
			Side:       model.SideLong,
			StrategyID: "SLV6_H8TREND_L",
			Qty:        decimal.NewFromInt(1),
			InitialQty: decimal.NewFromInt(1),
			EntryPrice: decimal.NewFromInt(100),
			SLPrice:    decimal.NewFromInt(93),
			OpenTime:   now,
		})

		a2 := newBootActor(Config{Mode: "LIVE", InitialEquity: decimal.NewFromInt(1000), NowFn: func() time.Time { return now }}, sim, store)
		defer a2.Close()
		if err := a2.BootReconcile(context.Background()); err != nil {
			t.Fatalf("boot reconcile: %v", err)
		}
		snap := a2.InspectSymbol("SOLUSDT")
		if snap.State != PosStateProtected || !snap.StopConfirmed || len(sim.SnapshotState().OpenStops) != 1 {
			t.Fatalf("expected stop repaired synchronously before unlock: %+v stops=%+v", snap, sim.SnapshotState().OpenStops)
		}
	})

	t.Run("Stage5_Protected_ClosedOffline_SweepsOrphanStop", func(t *testing.T) {
		_, store := openTestSQLiteStore(t)
		sim := NewSimExchangeAdapter(SimExchangeConfig{InitialBalance: decimal.NewFromInt(1000), Leverage: 5})
		// Flat on exchange, leftover orphan bot stop remains!
		sim.SeedOpenStop(OpenStopInfo{Symbol: "SOLUSDT", Side: model.SideShort, Qty: decimal.NewFromInt(1), TriggerPrice: decimal.NewFromInt(95), ClientAlgoID: "ALGO_SL_SOL_ORPHAN"})
		_ = store.SavePosition(context.Background(), PersistedPosition{
			Symbol:     "SOLUSDT",
			Side:       model.SideLong,
			StrategyID: "SLV2_CTA_4H_L",
			Qty:        decimal.NewFromInt(1),
			InitialQty: decimal.NewFromInt(1),
			EntryPrice: decimal.NewFromInt(100),
			SLPrice:    decimal.NewFromInt(95),
			OpenTime:   now,
		})

		a2 := newBootActor(Config{Mode: "LIVE", InitialEquity: decimal.NewFromInt(1000), NowFn: func() time.Time { return now }}, sim, store)
		defer a2.Close()
		if err := a2.BootReconcile(context.Background()); err != nil {
			t.Fatalf("boot reconcile: %v", err)
		}
		if len(sim.SnapshotState().OpenStops) != 0 {
			t.Fatalf("expected flat orphan bot stop swept at boot, got %+v", sim.SnapshotState().OpenStops)
		}
		pos, _ := store.LoadPositions(context.Background())
		if len(pos) != 0 {
			t.Fatalf("expected offline-closed DB position cleaned, got %+v", pos)
		}
	})

	t.Run("Stage6A_Closing_SamePosition_ResumesPendingExit", func(t *testing.T) {
		_, store := openTestSQLiteStore(t)
		sim := NewSimExchangeAdapter(SimExchangeConfig{InitialBalance: decimal.NewFromInt(1000), Leverage: 5})
		sim.SeedInitialPosition(ExchangePosition{Symbol: "SOLUSDT", Side: model.SideLong, Qty: decimal.NewFromInt(1), EntryPrice: decimal.NewFromInt(100)}, now)
		_ = store.SavePosition(context.Background(), PersistedPosition{
			Symbol:                "SOLUSDT",
			Side:                  model.SideLong,
			StrategyID:            "SLV6_H8TREND_L",
			Qty:                   decimal.NewFromInt(1),
			InitialQty:            decimal.NewFromInt(1),
			EntryPrice:            decimal.NewFromInt(100),
			SLPrice:               decimal.NewFromInt(94),
			OpenTime:              now,
			PendingExitReason:     "H8_EMA50_EXIT",
			PendingExitStrategyID: "SLV6_H8TREND_L",
			PendingExitSide:       model.SideLong,
		})

		a2 := newBootActor(Config{Mode: "LIVE", InitialEquity: decimal.NewFromInt(1000), NowFn: func() time.Time { return now }}, sim, store)
		defer a2.Close()
		if err := a2.BootReconcile(context.Background()); err != nil {
			t.Fatalf("boot reconcile: %v", err)
		}
		a2.CheckTimeouts(now.Add(1 * time.Second))
		a2.WaitIdle()
		if a2.InspectSymbol("SOLUSDT").HasPosition {
			t.Fatalf("expected persisted PendingExit retried to flat, got %+v", a2.InspectSymbol("SOLUSDT"))
		}
	})

	t.Run("Stage6B_Closing_FlippedSide_DetachesStaleMetadataAndSL", func(t *testing.T) {
		_, store := openTestSQLiteStore(t)
		sim := NewSimExchangeAdapter(SimExchangeConfig{InitialBalance: decimal.NewFromInt(1000), Leverage: 5})
		// DB had LONG @100 SL=94 PendingExit=H8_EMA50_EXIT; exchange now has SHORT @130!
		sim.SeedInitialPosition(ExchangePosition{Symbol: "SOLUSDT", Side: model.SideShort, Qty: decimal.NewFromInt(2), EntryPrice: decimal.NewFromInt(130)}, now)
		staleSL := sim.SeedOpenStop(OpenStopInfo{Symbol: "SOLUSDT", Side: model.SideShort, Qty: decimal.NewFromInt(1), TriggerPrice: decimal.NewFromInt(94), ClientAlgoID: "ALGO_SL_OLD"})
		_ = store.SavePosition(context.Background(), PersistedPosition{
			Symbol:            "SOLUSDT",
			Side:              model.SideLong,
			StrategyID:        "SLV6_H8TREND_L",
			Qty:               decimal.NewFromInt(1),
			InitialQty:        decimal.NewFromInt(1),
			EntryPrice:        decimal.NewFromInt(100),
			SLOrderID:         staleSL,
			SLClientAlgoID:    "ALGO_SL_OLD",
			SLPrice:           decimal.NewFromInt(94),
			OpenTime:          now,
			PendingExitReason: "H8_EMA50_EXIT",
			PendingExitSide:   model.SideLong,
		})

		a2 := newBootActor(Config{Mode: "LIVE", InitialEquity: decimal.NewFromInt(1000), NowFn: func() time.Time { return now }}, sim, store)
		defer a2.Close()
		if err := a2.BootReconcile(context.Background()); err != nil {
			t.Fatalf("boot reconcile: %v", err)
		}
		snap := a2.InspectSymbol("SOLUSDT")
		if snap.Side != model.SideShort || snap.StrategyID != "UNKNOWN" || snap.HasPendExit {
			t.Fatalf("expected stale metadata/PendingExit detached on side flip, got %+v", snap)
		}
		if snap.StopPrice.Equal(decimal.NewFromInt(94)) || snap.State != PosStateProtected {
			t.Fatalf("expected fresh fallback SL (NOT inherited 94) on flipped SHORT, got %+v", snap)
		}
	})
}
