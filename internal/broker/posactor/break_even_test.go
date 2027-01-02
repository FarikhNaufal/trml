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

func TestBreakEvenFlagAndPersistence_MatchesProtectionTierAndSL(t *testing.T) {
	now := time.Date(2027, 1, 2, 12, 0, 0, 0, time.UTC)
	dbPath := filepath.Join(t.TempDir(), "trml.db")
	db, err := storage.OpenDB(dbPath)
	if err != nil {
		t.Fatalf("OpenDB failed: %v", err)
	}
	defer func() { _ = db.Close() }()
	repo := storage.NewRepository(db)
	store := NewSQLiteStateStore(repo, "DRY_RUN", true)

	cases := []struct {
		symbol   string
		side     model.Side
		tier     protection.ProtectionTier
		entry    float64
		sl       float64
		wantIsBE bool
	}{
		// Reproduces farikh SHORT TIAUSDT: Tier 3 trailing active, SL still above entry (loss side) -> [TRAIL] amber, NOT [TRAIL+] green
		{"TIAUSDT", model.SideShort, protection.Tier3TrailingRatchet, 0.2334, 0.2481, false},
		// Reproduces farikh SHORT INJUSDT: Tier 3 trailing active, SL below entry (profit side) -> [TRAIL+] green
		{"INJUSDT", model.SideShort, protection.Tier3TrailingRatchet, 4.901, 4.787, true},
		// Symmetric LONG loss-side and profit-side trailing
		{"LONGLOSSUSDT", model.SideLong, protection.Tier3TrailingRatchet, 100.0, 96.0, false},
		{"LONGWINUSDT", model.SideLong, protection.Tier3TrailingRatchet, 100.0, 102.0, true},
		// Explicit BE & Profit Lock tiers stay BE even with cushion
		{"TIER1USDT", model.SideLong, protection.Tier1BreakEven, 100.0, 99.8, true},
		{"TIER2USDT", model.SideShort, protection.Tier2ProfitLock, 100.0, 100.1, true},
	}

	actor, _ := newTestFaultyActor(t, 1000, now, true)
	actor.callSync(func(st *actorState) {
		for _, tc := range cases {
			pos := &PositionRecord{
				Symbol:         tc.symbol,
				ClientOrderID:  "COID_" + tc.symbol,
				Side:           tc.side,
				StrategyID:     "SLV3_TREND2H_S",
				Qty:            decimal.NewFromInt(1),
				InitialQty:     decimal.NewFromInt(1),
				EntryPrice:     decimal.NewFromFloat(tc.entry),
				CurrentSLPrice: decimal.NewFromFloat(tc.sl),
				InitialSLPrice: decimal.NewFromFloat(tc.sl),
				LastMarkPrice:  decimal.NewFromFloat(tc.entry),
				OpenTime:       now,
				ProtectionTier: int(tc.tier),
			}
			st.symbols[tc.symbol] = &SymbolState{
				Symbol:   tc.symbol,
				State:    PosStateOpenUnprotected,
				Position: pos,
			}

			err := store.SavePosition(context.Background(), PersistedPosition{
				Symbol:         pos.Symbol,
				ClientOrderID:  pos.ClientOrderID,
				Side:           pos.Side,
				StrategyID:     pos.StrategyID,
				Qty:            pos.Qty,
				InitialQty:     pos.InitialQty,
				EntryPrice:     pos.EntryPrice,
				SLPrice:        pos.CurrentSLPrice,
				InitialSLPrice: pos.InitialSLPrice,
				LastMarkPrice:  pos.LastMarkPrice,
				OpenTime:       pos.OpenTime,
				ProtectionTier: pos.ProtectionTier,
			})
			if err != nil {
				t.Fatalf("SavePosition(%s) failed: %v", tc.symbol, err)
			}
		}
	})

	views := actor.GetActivePositions()
	viewBySym := make(map[string]ActivePositionView, len(views))
	for _, v := range views {
		viewBySym[v.Symbol] = v
	}

	stored, err := repo.GetAllDryRunPositions(context.Background())
	if err != nil {
		t.Fatalf("GetAllDryRunPositions failed: %v", err)
	}
	storedBySym := make(map[string]storage.StoredDryRunPosition, len(stored))
	for _, sp := range stored {
		storedBySym[sp.Symbol] = sp
	}

	for _, tc := range cases {
		v, ok := viewBySym[tc.symbol]
		if !ok {
			t.Fatalf("missing active view for %s", tc.symbol)
		}
		if v.ProtectionTier != int(tc.tier) {
			t.Fatalf("%s: view ProtectionTier=%d want=%d", tc.symbol, v.ProtectionTier, tc.tier)
		}
		if v.IsBreakEven != tc.wantIsBE {
			t.Fatalf("%s: view IsBreakEven=%v want=%v (entry=%v sl=%v tier=%d)",
				tc.symbol, v.IsBreakEven, tc.wantIsBE, tc.entry, tc.sl, tc.tier)
		}
		sp, ok := storedBySym[tc.symbol]
		if !ok {
			t.Fatalf("missing stored dryrun position for %s", tc.symbol)
		}
		if sp.IsBreakEvenMoved != tc.wantIsBE {
			t.Fatalf("%s: stored IsBreakEvenMoved=%v want=%v (entry=%v sl=%v tier=%d)",
				tc.symbol, sp.IsBreakEvenMoved, tc.wantIsBE, tc.entry, tc.sl, tc.tier)
		}
	}
}
