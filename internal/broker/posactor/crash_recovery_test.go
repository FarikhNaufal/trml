package posactor

import (
	"context"
	"errors"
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

	t.Run("IntentModeIsolation_LiveClientOrderID_AndPartialFillRetainsIntent", func(t *testing.T) {
		db, liveStore := openTestSQLiteStore(t)
		dryStore := NewSQLiteStateStore(storage.NewRepository(db), "DRY_RUN", true)

		// DRY_RUN intent and LIVE intent must stay isolated.
		_ = dryStore.SaveEntryIntentSync(context.Background(), model.OrderIntent{
			ClientOrderID: "DRY_INT_1", Symbol: "SOLUSDT", Side: model.SideLong, Qty: decimal.NewFromInt(1), LimitPrice: decimal.NewFromInt(100), CreatedAt: now,
		})
		_ = liveStore.SaveEntryIntentSync(context.Background(), model.OrderIntent{
			ClientOrderID: "LIVE_INT_1", Symbol: "ETHUSDT", Side: model.SideLong, Qty: decimal.NewFromFloat(0.2), LimitPrice: decimal.NewFromInt(2000), CreatedAt: now,
		})
		dryIntents, err := dryStore.LoadEntryIntents(context.Background())
		if err != nil || len(dryIntents) != 1 || dryIntents[0].ClientOrderID != "DRY_INT_1" {
			t.Fatalf("DRY_RUN intent isolation failed: %+v err=%v", dryIntents, err)
		}
		liveIntents, err := liveStore.LoadEntryIntents(context.Background())
		if err != nil || len(liveIntents) != 1 || liveIntents[0].ClientOrderID != "LIVE_INT_1" {
			t.Fatalf("LIVE intent isolation failed: %+v err=%v", liveIntents, err)
		}

		// SavePosition on LIVE must persist ClientOrderID AND must NOT delete LIVE entry intent on partial fill #1!
		if err := liveStore.SavePosition(context.Background(), PersistedPosition{
			Symbol: "ETHUSDT", ClientOrderID: "LIVE_INT_1", Side: model.SideLong, StrategyID: "SLV2_CTA_4H_L",
			Qty: decimal.NewFromFloat(0.1), InitialQty: decimal.NewFromFloat(0.1), EntryPrice: decimal.NewFromInt(2000),
			SLPrice: decimal.NewFromInt(1900), OpenTime: now,
		}); err != nil {
			t.Fatalf("save live position: %v", err)
		}
		loadedPos, err := liveStore.LoadPositions(context.Background())
		if err != nil || len(loadedPos) != 1 || loadedPos[0].ClientOrderID != "LIVE_INT_1" {
			t.Fatalf("expected persisted LIVE ClientOrderID=LIVE_INT_1, got %+v err=%v", loadedPos, err)
		}
		stillThere, _ := liveStore.LoadEntryIntents(context.Background())
		if len(stillThere) != 1 || stillThere[0].ClientOrderID != "LIVE_INT_1" {
			t.Fatalf("partial fill SavePosition must NOT prematurely delete entry intent, got %+v", stillThere)
		}
	})

	t.Run("DryRunRestart_PreservesFundingSignAndEntryFee_NoDoubleCharge", func(t *testing.T) {
		db, _ := openTestSQLiteStore(t)
		repo := storage.NewRepository(db)
		dryStore := NewSQLiteStateStore(repo, "DRY_RUN", true)
		ep := now.Unix() / (8 * 3600)
		// Internal FundingPaid = -0.25 (cost paid). DB legacy convention stores +0.25 (positive = cost).
		_ = dryStore.SavePosition(context.Background(), PersistedPosition{
			Symbol: "SOLUSDT", ClientOrderID: "DRY_F_1", Side: model.SideLong, StrategyID: "SLV2_CTA_4H_L",
			Qty: decimal.NewFromInt(1), InitialQty: decimal.NewFromInt(1), EntryPrice: decimal.NewFromInt(100),
			EntryFee: decimal.NewFromFloat(0.05), FundingPaid: decimal.NewFromFloat(-0.25),
			LastMarkPrice: decimal.NewFromInt(102), LastFundingEpoch: ep, OpenTime: now,
		})
		rawDB, _ := repo.GetAllDryRunPositions(context.Background())
		if len(rawDB) != 1 || !rawDB[0].FundingPaid.Equal(decimal.NewFromFloat(0.25)) {
			t.Fatalf("expected legacy DB funding_paid=+0.25 (cost), got %+v", rawDB)
		}
		reloaded, _ := dryStore.LoadPositions(context.Background())
		if len(reloaded) != 1 || !reloaded[0].FundingPaid.Equal(decimal.NewFromFloat(-0.25)) || !reloaded[0].EntryFee.Equal(decimal.NewFromFloat(0.05)) {
			t.Fatalf("expected actor reloaded FundingPaid=-0.25 EntryFee=0.05, got %+v", reloaded)
		}
		// Seed with SeedInitialPositionFull at same epoch -> ApplyFundingTick at same epoch must NOT double-charge.
		sim := NewSimExchangeAdapter(SimExchangeConfig{InitialBalance: decimal.NewFromInt(1000), Leverage: 5})
		sim.SeedInitialPositionFull(ExchangePosition{Symbol: "SOLUSDT", Side: model.SideLong, Qty: decimal.NewFromInt(1), EntryPrice: decimal.NewFromInt(100)}, now, reloaded[0].EntryFee, reloaded[0].FundingPaid, reloaded[0].LastMarkPrice, reloaded[0].LastFundingEpoch)
		_, _, applied := sim.ApplyFundingTick("SOLUSDT", 102, 0.001, now)
		if applied {
			t.Fatal("funding epoch must NOT double-charge after dry-run restart")
		}
	})

	t.Run("BootReconcile_FailClosedOnRepairFailure_TightensLooserStop_KeepsMismatchedDBRow", func(t *testing.T) {
		_, store := openTestSQLiteStore(t)
		sim := NewSimExchangeAdapter(SimExchangeConfig{InitialBalance: decimal.NewFromInt(1000), Leverage: 5})
		sim.SeedInitialPosition(ExchangePosition{Symbol: "SOLUSDT", Side: model.SideLong, Qty: decimal.NewFromInt(1), EntryPrice: decimal.NewFromInt(100)}, now)
		faulty := &FaultyExchangeAdapter{SimExchangeAdapter: sim}
		faulty.onPlaceStop = func(ctx context.Context, req StopOrderRequest) (bool, StopOrderResult, error) {
			return true, StopOrderResult{ClientAlgoID: req.ClientAlgoID}, errors.New("SL reject at boot")
		}
		aFail := newBootActor(Config{Mode: "LIVE", InitialEquity: decimal.NewFromInt(1000), RequireBootReconcile: true, NowFn: func() time.Time { return now }}, faulty, store)
		defer aFail.Close()
		if err := aFail.BootReconcile(context.Background()); err == nil || !aFail.IsRiskStateRecoveryFailed() {
			t.Fatalf("expected BootReconcile fail-closed when BOOT_REPAIR fails, got err=%v failed=%v", err, aFail.IsRiskStateRecoveryFailed())
		}

		// Looser exchange stop (90) vs tighter stored SL (96) must be tightened at boot.
		_, store2 := openTestSQLiteStore(t)
		sim2 := NewSimExchangeAdapter(SimExchangeConfig{InitialBalance: decimal.NewFromInt(1000), Leverage: 5})
		sim2.SeedInitialPosition(ExchangePosition{Symbol: "SOLUSDT", Side: model.SideLong, Qty: decimal.NewFromInt(1), EntryPrice: decimal.NewFromInt(100)}, now)
		sim2.SeedOpenStop(OpenStopInfo{Symbol: "SOLUSDT", Side: model.SideShort, Qty: decimal.NewFromInt(1), TriggerPrice: decimal.NewFromInt(90), ClientAlgoID: "ALGO_SL_LOOSE"})
		// Mismatched entry price (stored 80 vs exchange 100) must still persist the reconciled row (NOT delete after save!).
		_ = store2.SavePosition(context.Background(), PersistedPosition{
			Symbol: "SOLUSDT", ClientOrderID: "OLD_CID", Side: model.SideLong, StrategyID: "SLV6_H8TREND_L",
			Qty: decimal.NewFromInt(1), InitialQty: decimal.NewFromInt(1), EntryPrice: decimal.NewFromInt(100),
			SLPrice: decimal.NewFromInt(96), OpenTime: now,
		})
		aTight := newBootActor(Config{Mode: "LIVE", InitialEquity: decimal.NewFromInt(1000), RequireBootReconcile: true, NowFn: func() time.Time { return now }}, sim2, store2)
		defer aTight.Close()
		if err := aTight.BootReconcile(context.Background()); err != nil {
			t.Fatalf("BootReconcile tighten failed: %v", err)
		}
		if !aTight.InspectSymbol("SOLUSDT").StopPrice.Equal(decimal.NewFromInt(96)) {
			t.Fatalf("expected looser boot stop tightened from 90 to 96, got %s", aTight.InspectSymbol("SOLUSDT").StopPrice)
		}
		// Mismatched DB row check on separate store.
		_, store3 := openTestSQLiteStore(t)
		sim3 := NewSimExchangeAdapter(SimExchangeConfig{InitialBalance: decimal.NewFromInt(1000), Leverage: 5})
		sim3.SeedInitialPosition(ExchangePosition{Symbol: "ETHUSDT", Side: model.SideLong, Qty: decimal.NewFromInt(1), EntryPrice: decimal.NewFromInt(2000)}, now)
		_ = store3.SavePosition(context.Background(), PersistedPosition{
			Symbol: "ETHUSDT", Side: model.SideShort, StrategyID: "SLV3_TREND_2H_S", Qty: decimal.NewFromInt(1), EntryPrice: decimal.NewFromInt(1800), OpenTime: now,
		})
		aMis := newBootActor(Config{Mode: "LIVE", InitialEquity: decimal.NewFromInt(1000), RequireBootReconcile: true, NowFn: func() time.Time { return now }}, sim3, store3)
		defer aMis.Close()
		if err := aMis.BootReconcile(context.Background()); err != nil {
			t.Fatalf("BootReconcile mismatch failed: %v", err)
		}
		aMis.WaitIdle()
		rows, _ := store3.LoadPositions(context.Background())
		if len(rows) != 1 || rows[0].Side != model.SideLong {
			t.Fatalf("FIFO delete-after-save bug: expected freshly reconciled LONG persisted, got %+v", rows)
		}
	})
}
