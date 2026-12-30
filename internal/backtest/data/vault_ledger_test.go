package data

import (
	"context"
	"path/filepath"
	"testing"
)

func TestHoldoutVaultAndExternalTrialFloor(t *testing.T) {
	dbPath := filepath.Join(t.TempDir(), "backtest.db")
	store, err := OpenBacktestStore(dbPath)
	if err != nil {
		t.Fatalf("open store failed: %v", err)
	}
	defer func() { _ = store.Close() }()

	ctx := context.Background()
	err = store.LockHoldoutVault(ctx, HoldoutVaultRecord{
		VaultName: "oos_dec2026",
		FromUTC:   "2026-12-01",
		ToUTC:     "2026-12-31",
		MaxOpens:  1,
		Note:      "fresh December window",
	})
	if err != nil {
		t.Fatalf("lock vault failed: %v", err)
	}

	// Non-overlapping window
	ov, err := store.FindOverlappingVaults(ctx, "2026-01-01", "2026-06-30")
	if err != nil || len(ov) != 0 {
		t.Fatalf("expected 0 overlapping vaults, got %v err=%v", ov, err)
	}

	// Overlapping window
	ov, err = store.FindOverlappingVaults(ctx, "2026-11-15", "2026-12-10")
	if err != nil || len(ov) != 1 || ov[0].Status != "LOCKED" {
		t.Fatalf("expected 1 LOCKED vault, got %+v err=%v", ov, err)
	}

	// Consume vault once -> becomes CONSUMED
	if err := store.ConsumeHoldoutVault(ctx, "oos_dec2026", "run-123"); err != nil {
		t.Fatalf("consume vault failed: %v", err)
	}
	list, err := store.ListHoldoutVaults(ctx)
	if err != nil || len(list) != 1 {
		t.Fatalf("list vaults failed: %v len=%d", err, len(list))
	}
	if list[0].Status != "CONSUMED" || list[0].OpenCount != 1 || list[0].LastRunID != "run-123" {
		t.Fatalf("unexpected vault state after consume: %+v", list[0])
	}

	// External trial floor persistence
	floor, _, err := store.GetExternalTrialFloor(ctx)
	if err != nil || floor != 0 {
		t.Fatalf("expected initial floor 0, got %d err=%v", floor, err)
	}
	if err := store.SetExternalTrialFloor(ctx, 475, "historical R1-R8 + smartlab + idio8h"); err != nil {
		t.Fatalf("set floor failed: %v", err)
	}
	floor, note, err := store.GetExternalTrialFloor(ctx)
	if err != nil || floor != 475 || note == "" {
		t.Fatalf("unexpected floor=%d note=%q err=%v", floor, note, err)
	}
}
