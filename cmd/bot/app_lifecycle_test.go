package main

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/shopspring/decimal"
	"trml/internal/broker"
	"trml/internal/broker/protection"
	"trml/internal/config"
	"trml/internal/exchange"
	"trml/internal/model"
	"trml/internal/storage"
	"trml/internal/strategy"
)

type faultyRiskRepo struct {
	storage.Repository
	dailyErr           error
	latestDailyErr     error
	weeklyErr          error
	earliestWeeklyErr  error
	peakStateErr       error
	peakEquityErr      error
	saveDailyCallCount atomic.Int32
	saveWeekCallCount  atomic.Int32
}

func (f *faultyRiskRepo) GetDailyStateForMode(ctx context.Context, mode string, epochDay int64) (decimal.Decimal, decimal.Decimal, bool, bool, error) {
	if f.dailyErr != nil {
		return decimal.Zero, decimal.Zero, false, false, f.dailyErr
	}
	return f.Repository.GetDailyStateForMode(ctx, mode, epochDay)
}

func (f *faultyRiskRepo) GetLatestDailyStateForMode(ctx context.Context, mode string) (decimal.Decimal, decimal.Decimal, bool, int64, bool, error) {
	if f.latestDailyErr != nil {
		return decimal.Zero, decimal.Zero, false, 0, false, f.latestDailyErr
	}
	return f.Repository.GetLatestDailyStateForMode(ctx, mode)
}

func (f *faultyRiskRepo) GetWeeklyStateForMode(ctx context.Context, mode string, weekStartEpochDay int64) (decimal.Decimal, decimal.Decimal, bool, bool, error) {
	if f.weeklyErr != nil {
		return decimal.Zero, decimal.Zero, false, false, f.weeklyErr
	}
	return f.Repository.GetWeeklyStateForMode(ctx, mode, weekStartEpochDay)
}

func (f *faultyRiskRepo) GetEarliestDailyStartEquitySinceForMode(ctx context.Context, mode string, minEpochDay int64) (decimal.Decimal, bool, error) {
	if f.earliestWeeklyErr != nil {
		return decimal.Zero, false, f.earliestWeeklyErr
	}
	return f.Repository.GetEarliestDailyStartEquitySinceForMode(ctx, mode, minEpochDay)
}

func (f *faultyRiskRepo) GetPeakStateForMode(ctx context.Context, mode string) (decimal.Decimal, bool, bool, error) {
	if f.peakStateErr != nil {
		return decimal.Zero, false, false, f.peakStateErr
	}
	return f.Repository.GetPeakStateForMode(ctx, mode)
}

func (f *faultyRiskRepo) GetPeakEquityForMode(ctx context.Context, mode string) (decimal.Decimal, bool, error) {
	if f.peakEquityErr != nil {
		return decimal.Zero, false, f.peakEquityErr
	}
	return f.Repository.GetPeakEquityForMode(ctx, mode)
}

func (f *faultyRiskRepo) SaveDailyStateForMode(ctx context.Context, mode string, epochDay int64, sessionStartEquity, realizedEquity decimal.Decimal, breakerTripped bool) error {
	f.saveDailyCallCount.Add(1)
	return f.Repository.SaveDailyStateForMode(ctx, mode, epochDay, sessionStartEquity, realizedEquity, breakerTripped)
}

func (f *faultyRiskRepo) SaveWeeklyStateForMode(ctx context.Context, mode string, weekStartEpochDay int64, weekStartEquity, realizedEquity decimal.Decimal, breakerTripped bool) error {
	f.saveWeekCallCount.Add(1)
	return f.Repository.SaveWeeklyStateForMode(ctx, mode, weekStartEpochDay, weekStartEquity, realizedEquity, breakerTripped)
}

func newTestExchangeServer(t *testing.T, walletBalance string, positions []map[string]any) *httptest.Server {
	t.Helper()
	return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/fapi/v2/account":
			posList := positions
			if posList == nil {
				posList = []map[string]any{}
			}
			_ = json.NewEncoder(w).Encode(map[string]any{
				"totalWalletBalance":    walletBalance,
				"availableBalance":      walletBalance,
				"totalUnrealizedProfit": "0",
				"positions":             posList,
			})
		case "/fapi/v2/positionRisk":
			posList := positions
			if posList == nil {
				posList = []map[string]any{}
			}
			_ = json.NewEncoder(w).Encode(posList)
		case "/fapi/v1/openOrders", "/fapi/v1/openAlgoOrders":
			_, _ = w.Write([]byte("[]"))
		default:
			http.NotFound(w, r)
		}
	}))
}

func newLiveTestBotEngine(t *testing.T, repo storage.Repository, serverURL string) *BotEngine {
	t.Helper()
	cfg, err := config.LoadConfigFile("")
	if err != nil {
		t.Fatalf("LoadConfigFile: %v", err)
	}
	cfg.DryRun = false
	cfg.Env = config.EnvTestnet
	cfg.MaxSlots = 3
	cfg.MaxDailyDrawdown = -0.03
	cfg.MaxWeeklyDrawdown = -0.10
	cfg.MaxPeakDrawdownPct = -0.15
	cfg.MaxAccountStale = time.Minute
	cfg.Leverage = 5.0
	cfg.OrphanPositionPolicy = "PROTECT_ONLY"

	eng := &BotEngine{
		cfg:          cfg,
		repo:         repo,
		client:       exchange.NewClient(serverURL, "test-key", "test-secret"),
		evaluatorCfg: strategy.FromAppConfig(*cfg),
	}
	eng.initLiveBroker(strategy.BuildDuoExitProfiles(cfg))
	return eng
}

func testOrderIntent(sym string, now time.Time) model.OrderIntent {
	return model.OrderIntent{
		ClientOrderID:  model.FormatClientID("test_entry", sym, now),
		Symbol:         sym,
		Side:           model.SideShort,
		StrategyID:     strategy.StrategyIDSLV3Trend2hShort,
		EntryOrderType: "LIMIT",
		Qty:            decimal.NewFromFloat(1.0),
		LimitPrice:     decimal.NewFromFloat(100.0),
		SLPrice:        decimal.NewFromFloat(105.0),
		CreatedAt:      now,
	}
}

func TestRecoverSessionDrawdownStates_AndBoot_FailClosedOnDBErrors(t *testing.T) {
	now := time.Now().UTC()
	todayEpoch := now.Unix() / 86400
	weekEpoch := strategy.UTCWeekStartEpochDay(now)

	t.Run("daily_normal_breaker_hit_rejects_new_entry", func(t *testing.T) {
		db, err := storage.OpenDB(":memory:")
		if err != nil {
			t.Fatalf("OpenDB: %v", err)
		}
		defer func() { _ = db.Close() }()
		repo := &faultyRiskRepo{Repository: storage.NewRepository(db)}
		if err := repo.SaveDailyStateForMode(context.Background(), "LIVE_TESTNET", todayEpoch, decimal.NewFromFloat(200), decimal.NewFromFloat(190), true); err != nil {
			t.Fatalf("SaveDailyStateForMode: %v", err)
		}

		srv := newTestExchangeServer(t, "190", nil)
		defer srv.Close()
		eng := newLiveTestBotEngine(t, repo, srv.URL)
		defer eng.liveBroker.Close()

		eng.recoverSessionDrawdownStates(context.Background())
		eng.reconcileLivePositionsAtBoot(context.Background(), repo)

		if eng.liveBroker.IsRiskStateRecoveryFailed() {
			t.Fatalf("did not expect recovery failure on valid DB read")
		}
		if !eng.liveBroker.IsCircuitBreakerTripped() {
			t.Fatalf("expected daily breaker to remain tripped")
		}
		ok, resErr := eng.liveBroker.ReserveEntryIntent(testOrderIntent("ETHUSDT", now))
		if ok || resErr == nil {
			t.Fatalf("expected entry rejected when daily breaker tripped, ok=%v err=%v", ok, resErr)
		}
	})

	t.Run("daily_db_read_error_halts_entries_even_after_refresh_account", func(t *testing.T) {
		db, err := storage.OpenDB(":memory:")
		if err != nil {
			t.Fatalf("OpenDB: %v", err)
		}
		defer func() { _ = db.Close() }()
		baseRepo := storage.NewRepository(db)
		if err := baseRepo.SaveDailyStateForMode(context.Background(), "LIVE_TESTNET", todayEpoch, decimal.NewFromFloat(200), decimal.NewFromFloat(200), true); err != nil {
			t.Fatalf("seed daily: %v", err)
		}
		repo := &faultyRiskRepo{
			Repository: baseRepo,
			dailyErr:   errors.New("sqlite busy"),
		}

		srv := newTestExchangeServer(t, "190", nil)
		defer srv.Close()
		eng := newLiveTestBotEngine(t, repo, srv.URL)
		defer eng.liveBroker.Close()

		eng.recoverSessionDrawdownStates(context.Background())
		eng.reconcileLivePositionsAtBoot(context.Background(), repo)

		if !eng.liveBroker.IsRiskStateRecoveryFailed() || !eng.liveBroker.IsCircuitBreakerTripped() {
			t.Fatalf("expected fail-closed latch on daily DB read error")
		}
		if !eng.liveBroker.GetEffectiveTotalEquityUSDT().Equal(decimal.NewFromFloat(190)) {
			t.Fatalf("expected RefreshAccount to still update live equity=$190, got %s", eng.liveBroker.GetEffectiveTotalEquityUSDT())
		}
		if repo.saveDailyCallCount.Load() != 0 {
			t.Fatalf("expected SaveDailyStateForMode NOT called while recovery failed, got %d", repo.saveDailyCallCount.Load())
		}
		ok, resErr := eng.liveBroker.ReserveEntryIntent(testOrderIntent("ETHUSDT", now))
		if ok || resErr == nil {
			t.Fatalf("expected ReserveEntryIntent rejected on daily DB read error, ok=%v err=%v", ok, resErr)
		}
		// Verify original DB row remains untouched at start=$200, breaker=true.
		sEq, _, hit, found, gErr := baseRepo.GetDailyStateForMode(context.Background(), "LIVE_TESTNET", todayEpoch)
		if gErr != nil || !found || !hit || !sEq.Equal(decimal.NewFromFloat(200)) {
			t.Fatalf("expected DB daily row untouched, got sEq=%s hit=%v found=%v err=%v", sEq, hit, found, gErr)
		}
	})

	t.Run("weekly_normal_breaker_hit_rejects_new_entry", func(t *testing.T) {
		db, err := storage.OpenDB(":memory:")
		if err != nil {
			t.Fatalf("OpenDB: %v", err)
		}
		defer func() { _ = db.Close() }()
		repo := &faultyRiskRepo{Repository: storage.NewRepository(db)}
		if err := repo.SaveDailyStateForMode(context.Background(), "LIVE_TESTNET", todayEpoch, decimal.NewFromFloat(190), decimal.NewFromFloat(190), false); err != nil {
			t.Fatalf("SaveDailyStateForMode: %v", err)
		}
		if err := repo.SaveWeeklyStateForMode(context.Background(), "LIVE_TESTNET", weekEpoch, decimal.NewFromFloat(220), decimal.NewFromFloat(190), true); err != nil {
			t.Fatalf("SaveWeeklyStateForMode: %v", err)
		}

		srv := newTestExchangeServer(t, "190", nil)
		defer srv.Close()
		eng := newLiveTestBotEngine(t, repo, srv.URL)
		defer eng.liveBroker.Close()

		eng.recoverSessionDrawdownStates(context.Background())
		eng.reconcileLivePositionsAtBoot(context.Background(), repo)

		if eng.liveBroker.IsRiskStateRecoveryFailed() {
			t.Fatalf("did not expect recovery failure on valid weekly DB read")
		}
		if !eng.liveBroker.IsCircuitBreakerTripped() {
			t.Fatalf("expected weekly breaker to trip IsCircuitBreakerTripped")
		}
		ok, resErr := eng.liveBroker.ReserveEntryIntent(testOrderIntent("ETHUSDT", now))
		if ok || resErr == nil {
			t.Fatalf("expected entry rejected when weekly breaker tripped, ok=%v err=%v", ok, resErr)
		}
	})

	t.Run("weekly_db_read_error_halts_entries", func(t *testing.T) {
		db, err := storage.OpenDB(":memory:")
		if err != nil {
			t.Fatalf("OpenDB: %v", err)
		}
		defer func() { _ = db.Close() }()
		repo := &faultyRiskRepo{
			Repository: storage.NewRepository(db),
			weeklyErr:  errors.New("weekly read failed"),
		}
		srv := newTestExchangeServer(t, "190", nil)
		defer srv.Close()
		eng := newLiveTestBotEngine(t, repo, srv.URL)
		defer eng.liveBroker.Close()

		eng.recoverSessionDrawdownStates(context.Background())
		eng.reconcileLivePositionsAtBoot(context.Background(), repo)

		if !eng.liveBroker.IsRiskStateRecoveryFailed() {
			t.Fatalf("expected RiskStateRecoveryFailed on weekly DB error")
		}
		ok, resErr := eng.liveBroker.ReserveEntryIntent(testOrderIntent("ETHUSDT", now))
		if ok || resErr == nil {
			t.Fatalf("expected entry rejected on weekly DB error, ok=%v err=%v", ok, resErr)
		}
	})

	t.Run("weekly_earliest_daily_db_error_halts_entries", func(t *testing.T) {
		db, err := storage.OpenDB(":memory:")
		if err != nil {
			t.Fatalf("OpenDB: %v", err)
		}
		defer func() { _ = db.Close() }()
		repo := &faultyRiskRepo{
			Repository:        storage.NewRepository(db),
			earliestWeeklyErr: errors.New("earliest daily query failed"),
		}
		srv := newTestExchangeServer(t, "190", nil)
		defer srv.Close()
		eng := newLiveTestBotEngine(t, repo, srv.URL)
		defer eng.liveBroker.Close()

		eng.recoverSessionDrawdownStates(context.Background())
		eng.reconcileLivePositionsAtBoot(context.Background(), repo)

		if !eng.liveBroker.IsRiskStateRecoveryFailed() {
			t.Fatalf("expected RiskStateRecoveryFailed when GetEarliestDailyStartEquitySinceForMode fails")
		}
		ok, resErr := eng.liveBroker.ReserveEntryIntent(testOrderIntent("ETHUSDT", now))
		if ok || resErr == nil {
			t.Fatalf("expected entry rejected when earliest daily query errors, ok=%v err=%v", ok, resErr)
		}
	})

	t.Run("peak_normal_breaker_hit_rejects_new_entry", func(t *testing.T) {
		db, err := storage.OpenDB(":memory:")
		if err != nil {
			t.Fatalf("OpenDB: %v", err)
		}
		defer func() { _ = db.Close() }()
		repo := &faultyRiskRepo{Repository: storage.NewRepository(db)}
		if err := repo.SavePeakStateForMode(context.Background(), "LIVE_TESTNET", decimal.NewFromFloat(250), true); err != nil {
			t.Fatalf("SavePeakStateForMode: %v", err)
		}

		srv := newTestExchangeServer(t, "200", nil)
		defer srv.Close()
		eng := newLiveTestBotEngine(t, repo, srv.URL)
		defer eng.liveBroker.Close()

		eng.recoverSessionDrawdownStates(context.Background())
		eng.reconcileLivePositionsAtBoot(context.Background(), repo)

		eng.liveBroker.Mu.Lock()
		peakTripped := eng.liveBroker.PeakBreakerTripped
		eng.liveBroker.Mu.Unlock()
		if !peakTripped {
			t.Fatalf("expected PeakBreakerTripped restored")
		}
		ok, resErr := eng.liveBroker.ReserveEntryIntent(testOrderIntent("ETHUSDT", now))
		if ok || resErr == nil {
			t.Fatalf("expected entry rejected when peak breaker hit, ok=%v err=%v", ok, resErr)
		}
	})

	t.Run("peak_state_db_error_halts_entries", func(t *testing.T) {
		db, err := storage.OpenDB(":memory:")
		if err != nil {
			t.Fatalf("OpenDB: %v", err)
		}
		defer func() { _ = db.Close() }()
		repo := &faultyRiskRepo{
			Repository:   storage.NewRepository(db),
			peakStateErr: errors.New("peak state corrupt"),
		}
		srv := newTestExchangeServer(t, "200", nil)
		defer srv.Close()
		eng := newLiveTestBotEngine(t, repo, srv.URL)
		defer eng.liveBroker.Close()

		eng.recoverSessionDrawdownStates(context.Background())
		eng.reconcileLivePositionsAtBoot(context.Background(), repo)

		if !eng.liveBroker.IsRiskStateRecoveryFailed() {
			t.Fatalf("expected RiskStateRecoveryFailed on peak state DB error")
		}
		ok, resErr := eng.liveBroker.ReserveEntryIntent(testOrderIntent("ETHUSDT", now))
		if ok || resErr == nil {
			t.Fatalf("expected entry rejected on peak state DB error, ok=%v err=%v", ok, resErr)
		}
	})

	t.Run("peak_equity_db_error_halts_entries", func(t *testing.T) {
		db, err := storage.OpenDB(":memory:")
		if err != nil {
			t.Fatalf("OpenDB: %v", err)
		}
		defer func() { _ = db.Close() }()
		repo := &faultyRiskRepo{
			Repository:    storage.NewRepository(db),
			peakEquityErr: errors.New("peak equity query failed"),
		}
		srv := newTestExchangeServer(t, "200", nil)
		defer srv.Close()
		eng := newLiveTestBotEngine(t, repo, srv.URL)
		defer eng.liveBroker.Close()

		eng.recoverSessionDrawdownStates(context.Background())
		eng.reconcileLivePositionsAtBoot(context.Background(), repo)

		if !eng.liveBroker.IsRiskStateRecoveryFailed() {
			t.Fatalf("expected RiskStateRecoveryFailed on peak equity DB error")
		}
		ok, resErr := eng.liveBroker.ReserveEntryIntent(testOrderIntent("ETHUSDT", now))
		if ok || resErr == nil {
			t.Fatalf("expected entry rejected on peak equity DB error, ok=%v err=%v", ok, resErr)
		}
	})

	t.Run("fresh_empty_db_allows_entry_no_false_lockout", func(t *testing.T) {
		db, err := storage.OpenDB(":memory:")
		if err != nil {
			t.Fatalf("OpenDB: %v", err)
		}
		defer func() { _ = db.Close() }()
		repo := &faultyRiskRepo{Repository: storage.NewRepository(db)}

		srv := newTestExchangeServer(t, "200", nil)
		defer srv.Close()
		eng := newLiveTestBotEngine(t, repo, srv.URL)
		defer eng.liveBroker.Close()

		eng.recoverSessionDrawdownStates(context.Background())
		eng.reconcileLivePositionsAtBoot(context.Background(), repo)

		if eng.liveBroker.IsRiskStateRecoveryFailed() || eng.liveBroker.IsCircuitBreakerTripped() {
			t.Fatalf("did not expect false lockout on clean empty DB: recFail=%v breaker=%v",
				eng.liveBroker.IsRiskStateRecoveryFailed(), eng.liveBroker.IsCircuitBreakerTripped())
		}
		ok, resErr := eng.liveBroker.ReserveEntryIntent(testOrderIntent("ETHUSDT", now))
		if !ok || resErr != nil {
			t.Fatalf("expected entry accepted on clean fresh DB, ok=%v err=%v", ok, resErr)
		}
	})

	t.Run("dryrun_db_errors_latch_fail_closed", func(t *testing.T) {
		cases := []struct {
			name      string
			configure func(*faultyRiskRepo)
		}{
			{"daily", func(r *faultyRiskRepo) { r.dailyErr = errors.New("dry daily err") }},
			{"weekly", func(r *faultyRiskRepo) { r.weeklyErr = errors.New("dry weekly err") }},
			{"peak", func(r *faultyRiskRepo) { r.peakEquityErr = errors.New("dry peak err") }},
		}
		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				db, err := storage.OpenDB(":memory:")
				if err != nil {
					t.Fatalf("OpenDB: %v", err)
				}
				defer func() { _ = db.Close() }()
				repo := &faultyRiskRepo{Repository: storage.NewRepository(db)}
				tc.configure(repo)

				cfg, err := config.LoadConfigFile("")
				if err != nil {
					t.Fatalf("LoadConfigFile: %v", err)
				}
				cfg.DryRun = true
				cfg.InitialEquity = decimal.NewFromFloat(200)
				eng := &BotEngine{
					cfg:          cfg,
					repo:         repo,
					evaluatorCfg: strategy.FromAppConfig(*cfg),
				}
				eng.initDryRunBroker(context.Background(), strategy.BuildDuoExitProfiles(cfg), now)
				defer eng.dryRunBroker.Close()
				eng.recoverSessionDrawdownStates(context.Background())

				if !eng.dryRunBroker.IsRiskStateRecoveryFailed() || !eng.dryRunBroker.IsCircuitBreakerTripped() {
					t.Fatalf("expected dryRunBroker latched fail-closed on %s DB error", tc.name)
				}
				intent := testOrderIntent("BTCUSDT", now)
				intent.EntryOrderType = "MARKET"
				ok, subErr := eng.dryRunBroker.SubmitLimitEntry(intent)
				if ok || subErr == nil {
					t.Fatalf("expected dryRun SubmitLimitEntry blocked on %s DB error, ok=%v err=%v", tc.name, ok, subErr)
				}
			})
		}
	})

	t.Run("open_position_reconciliation_still_works_while_recovery_failed", func(t *testing.T) {
		db, err := storage.OpenDB(":memory:")
		if err != nil {
			t.Fatalf("OpenDB: %v", err)
		}
		defer func() { _ = db.Close() }()
		baseRepo := storage.NewRepository(db)
		if err := baseRepo.SaveLivePosition(context.Background(), storage.StoredLivePosition{
			Mode:           "LIVE_TESTNET",
			Symbol:         "SOLUSDT",
			Side:           "SHORT",
			StrategyID:     strategy.StrategyIDSLV3Trend2hShort,
			Qty:            decimal.NewFromFloat(2.0),
			InitialQty:     decimal.NewFromFloat(2.0),
			EntryPrice:     decimal.NewFromFloat(100.0),
			SLPrice:        decimal.NewFromFloat(105.0),
			InitialSLPrice: decimal.NewFromFloat(105.0),
			OpenedAt:       now.Add(-30 * time.Minute),
		}); err != nil {
			t.Fatalf("SaveLivePosition: %v", err)
		}

		repo := &faultyRiskRepo{
			Repository:   baseRepo,
			peakStateErr: errors.New("peak state corrupted"),
		}
		srv := newTestExchangeServer(t, "195", []map[string]any{
			{
				"symbol":           "SOLUSDT",
				"positionAmt":      "-2.0",
				"entryPrice":       "100.0",
				"unRealizedProfit": "0",
			},
		})
		defer srv.Close()

		eng := newLiveTestBotEngine(t, repo, srv.URL)
		defer eng.liveBroker.Close()
		var slArmed atomic.Bool
		eng.liveBroker.PlaceAlgoOrderFn = func(ctx context.Context, symbol string, side model.Side, orderType string, qty, triggerPrice decimal.Decimal, clientAlgoID string) (int64, error) {
			if symbol == "SOLUSDT" && qty.Equal(decimal.NewFromFloat(2.0)) {
				slArmed.Store(true)
			}
			return 9911, nil
		}

		eng.recoverSessionDrawdownStates(context.Background())
		eng.reconcileLivePositionsAtBoot(context.Background(), repo)

		if !eng.liveBroker.IsRiskStateRecoveryFailed() {
			t.Fatalf("expected recovery failure latched")
		}
		if !eng.liveBroker.HasActiveOrderOrPosition("SOLUSDT") {
			t.Fatalf("expected existing SOLUSDT position reconciled into liveBroker despite recovery failure")
		}
		eng.liveBroker.RepairFailedProtections(now.Add(time.Second))
		if !slArmed.Load() {
			t.Fatalf("expected SL repair on reconciled open position while new entries are halted")
		}
		ok, resErr := eng.liveBroker.ReserveEntryIntent(testOrderIntent("ETHUSDT", now))
		if ok || resErr == nil {
			t.Fatalf("expected new entry still blocked fail-closed")
		}
	})
}

func TestAppLifecycle_HydrateInitAndShutdownGracefully(t *testing.T) {
	configureBotLogger("DEBUG")
	configureBotLogger("WARN")
	configureBotLogger("ERROR")
	configureBotLogger("INFO")

	db, err := storage.OpenDB(":memory:")
	if err != nil {
		t.Fatalf("OpenDB: %v", err)
	}
	defer func() { _ = db.Close() }()
	repo := storage.NewRepository(db)

	now := time.Now().UTC()
	ctx := context.Background()
	if err := repo.LogTradeForMode(
		ctx, "DRY_RUN", "CL_SLV3_EXIT_1", "BTCUSDT", "SHORT",
		decimal.NewFromFloat(0.01), decimal.NewFromFloat(50000), decimal.NewFromFloat(51000),
		decimal.NewFromFloat(51000), decimal.Zero, decimal.NewFromFloat(-10),
		"STOP_LOSS", now.Add(-2*time.Hour), now.Add(-15*time.Minute), 1.0, 0.2, 1, strategy.StrategyIDSLV3Trend2hShort,
	); err != nil {
		t.Fatalf("LogTradeForMode: %v", err)
	}
	if err := repo.SaveDryRunPosition(ctx, storage.StoredDryRunPosition{
		Symbol:         "ETHUSDT",
		ClientOrderID:  "DRY_RESTORED_1",
		Side:           "LONG",
		StrategyID:     strategy.StrategyIDSLV2CTA4hLong,
		Qty:            decimal.NewFromFloat(0.2),
		InitialQty:     decimal.NewFromFloat(0.2),
		EntryPrice:     decimal.NewFromFloat(2500),
		CurrentSLPrice: decimal.NewFromFloat(2400),
		InitialSLPrice: decimal.NewFromFloat(2400),
		OpenedAt:       now.Add(-time.Hour),
	}); err != nil {
		t.Fatalf("SaveDryRunPosition: %v", err)
	}

	cfg, err := config.LoadConfigFile("")
	if err != nil {
		t.Fatalf("LoadConfigFile: %v", err)
	}
	cfg.DryRun = true
	cfg.Duo.SLV2.Enabled = true
	cfg.Duo.SLV2.CooldownMinutes = 120
	cfg.Duo.SLV3.Enabled = true
	cfg.Duo.SLV3.CooldownMinutes = 120

	slGuardCfg := strategy.StoplossGuardConfig{TradeLimit: 1, Lookback: time.Hour, StopDuration: time.Hour}
	evalCfg := strategy.FromAppConfig(*cfg)
	evalCfg.StoplossGuard = slGuardCfg
	eng := &BotEngine{
		cfg:           cfg,
		repo:          repo,
		client:        exchange.NewClient("http://127.0.0.1:0", "", ""),
		cooldownExits: make(map[string]map[string]storage.RecentExitRecord),
		slGuard:       strategy.NewStoplossGuard(slGuardCfg),
		evaluatorCfg:  evalCfg,
	}

	eng.hydrateStartupCooldownsAndGuard(ctx, now)
	if _, ok := eng.cooldownExits[strategy.StrategyIDSLV3Trend2hShort]["BTCUSDT"]; !ok {
		t.Fatalf("expected SLV3 exit hydrated into cooldownExits")
	}
	if paused, _ := eng.slGuard.IsPaused(now); !paused {
		t.Fatalf("expected StoplossGuard hydrated as paused from recent STOP_LOSS")
	}

	allProfiles := map[string]protection.StrategyExitProfile{}
	eng.initDryRunBroker(ctx, allProfiles, now)
	if !eng.dryRunBroker.HasActiveOrderOrPosition("ETHUSDT") {
		t.Fatalf("expected restored ETHUSDT dry-run position active")
	}
	eng.dryRunBroker.Close()

	// Exercise graceful shutdown path with live broker pending order cancellation & stream cancel.
	eng.cfg.DryRun = false
	eng.dryRunBroker = nil
	eng.initLiveBroker(allProfiles)
	defer eng.liveBroker.Close()

	var canceled bool
	eng.liveBroker.CancelOrderWithResultFn = nil
	eng.liveBroker.QueryOrderFn = nil
	eng.liveBroker.CancelOrderFn = func(ctx context.Context, symbol string, exchangeOrderID int64, clientOrderID string) error {
		canceled = symbol == "BTCUSDT" && clientOrderID == "PEND_SHUTDOWN_1"
		return nil
	}
	eng.liveBroker.Mu.Lock()
	eng.liveBroker.OrdersByClient["PEND_SHUTDOWN_1"] = &model.LiveOrderRecord{
		ClientOrderID:   "PEND_SHUTDOWN_1",
		ExchangeOrderID: 4401,
		Symbol:          "BTCUSDT",
		Side:            model.SideLong,
		IsEntry:         true,
		Status:          model.StatusNew,
	}
	eng.liveBroker.Mu.Unlock()

	workerCtx, workerCancel := context.WithCancel(context.Background())
	streamCtx, streamCancel := context.WithCancel(context.Background())
	eng.streamCancel = streamCancel
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		<-workerCtx.Done()
	}()
	eng.streamWg.Add(1)
	go func() {
		defer eng.streamWg.Done()
		<-streamCtx.Done()
	}()

	eng.shutdownGracefully(workerCancel, nil, &wg)
	if !eng.shuttingDown.Load() || !canceled {
		t.Fatalf("expected shutdownGracefully to set shuttingDown and cancel pending entry, shuttingDown=%v canceled=%v",
			eng.shuttingDown.Load(), canceled)
	}
}

func TestReconcileLivePositionsAtBoot_GetOpenOrdersFailureHaltsEntriesFailClosed(t *testing.T) {
	now := time.Now().UTC()
	todayEpoch := now.Unix() / 86400
	weekEpoch := strategy.UTCWeekStartEpochDay(now)

	db, err := storage.OpenDB(":memory:")
	if err != nil {
		t.Fatalf("OpenDB: %v", err)
	}
	defer func() { _ = db.Close() }()
	repo := storage.NewRepository(db)
	if err := repo.SaveDailyStateForMode(context.Background(), "LIVE_TESTNET", todayEpoch, decimal.NewFromFloat(200), decimal.NewFromFloat(200), false); err != nil {
		t.Fatalf("SaveDailyStateForMode: %v", err)
	}
	if err := repo.SaveWeeklyStateForMode(context.Background(), "LIVE_TESTNET", weekEpoch, decimal.NewFromFloat(200), decimal.NewFromFloat(200), false); err != nil {
		t.Fatalf("SaveWeeklyStateForMode: %v", err)
	}
	if err := repo.SavePeakStateForMode(context.Background(), "LIVE_TESTNET", decimal.NewFromFloat(200), false); err != nil {
		t.Fatalf("SavePeakStateForMode: %v", err)
	}

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/fapi/v2/account":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"totalWalletBalance":    "200",
				"availableBalance":      "200",
				"totalUnrealizedProfit": "0",
				"positions":             []map[string]any{},
			})
		case "/fapi/v2/positionRisk":
			_, _ = w.Write([]byte("[]"))
		case "/fapi/v1/openAlgoOrders":
			_, _ = w.Write([]byte("[]"))
		case "/fapi/v1/openOrders":
			http.Error(w, `{"code":-1001,"msg":"internal error"}`, http.StatusInternalServerError)
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	eng := newLiveTestBotEngine(t, repo, srv.URL)
	defer eng.liveBroker.Close()

	eng.recoverSessionDrawdownStates(context.Background())
	eng.reconcileLivePositionsAtBoot(context.Background(), repo)

	if !eng.liveBroker.IsRiskStateRecoveryFailed() || !eng.liveBroker.IsCircuitBreakerTripped() {
		t.Fatalf("expected GetOpenOrders HTTP 500 at boot to latch fail-closed recovery halt")
	}
	ok, resErr := eng.liveBroker.ReserveEntryIntent(testOrderIntent("ETHUSDT", now))
	if ok || resErr == nil {
		t.Fatalf("expected ReserveEntryIntent rejected after GetOpenOrders boot failure, ok=%v err=%v", ok, resErr)
	}
}

func TestReconcileLivePositionsAtBoot_PreservesMetadataBeforeRefreshAndValidatesPendingExitIdentity(t *testing.T) {
	now := time.Now().UTC()

	t.Run("scenario_A_read_before_refresh_preserves_strategy_sl_and_pending_exit", func(t *testing.T) {
		db, err := storage.OpenDB(":memory:")
		if err != nil {
			t.Fatalf("OpenDB: %v", err)
		}
		defer func() { _ = db.Close() }()
		repo := storage.NewRepository(db)

		if err := repo.SaveLivePosition(context.Background(), storage.StoredLivePosition{
			Mode:                     "LIVE_TESTNET",
			Symbol:                   "SOLUSDT",
			Side:                     "LONG",
			StrategyID:               strategy.StrategyIDSLV6H8TrendLong,
			Qty:                      decimal.NewFromFloat(1.0),
			InitialQty:               decimal.NewFromFloat(1.0),
			EntryPrice:               decimal.NewFromFloat(100.0),
			SLOrderID:                9401,
			SLClientAlgoID:           "ALGO_SL_9401",
			SLPrice:                  decimal.NewFromFloat(94.0),
			InitialSLPrice:           decimal.NewFromFloat(94.0),
			OpenedAt:                 now.Add(-8 * time.Hour),
			UpdatedAt:                now.Add(-5 * time.Minute),
			PendingExitReason:        "H8_EMA50_EXIT",
			PendingExitStrategyID:    strategy.StrategyIDSLV6H8TrendLong,
			PendingExitSide:          "LONG",
			PendingExitClientOrderID: "SLV6_SOL_CID",
		}); err != nil {
			t.Fatalf("SaveLivePosition: %v", err)
		}

		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			switch r.URL.Path {
			case "/fapi/v2/account":
				_ = json.NewEncoder(w).Encode(map[string]any{
					"totalWalletBalance":    "200",
					"availableBalance":      "180",
					"totalUnrealizedProfit": "0",
					"positions": []map[string]any{{
						"symbol":           "SOLUSDT",
						"positionAmt":      "1.0",
						"entryPrice":       "100.0",
						"unrealizedProfit": "0",
					}},
				})
			case "/fapi/v2/positionRisk":
				_ = json.NewEncoder(w).Encode([]map[string]any{{
					"symbol":           "SOLUSDT",
					"positionAmt":      "1.0",
					"entryPrice":       "100.0",
					"unRealizedProfit": "0",
				}})
			case "/fapi/v1/openAlgoOrders":
				_ = json.NewEncoder(w).Encode([]map[string]any{{
					"algoId":       9401,
					"clientAlgoId": "ALGO_SL_9401",
					"orderType":    "STOP_MARKET",
					"symbol":       "SOLUSDT",
					"side":         "SELL",
					"quantity":     "1.0",
					"algoStatus":   "NEW",
					"triggerPrice": "94.0",
				}})
			case "/fapi/v1/openOrders":
				_, _ = w.Write([]byte("[]"))
			default:
				http.NotFound(w, r)
			}
		}))
		defer srv.Close()

		eng := newLiveTestBotEngine(t, repo, srv.URL)
		defer eng.liveBroker.Close()
		eng.liveBroker.OnPositionSavedFn = func(pos broker.LiveOpenPosition) {
			_ = repo.SaveLivePosition(context.Background(), storage.StoredLivePosition{
				Mode:                     "LIVE_TESTNET",
				Symbol:                   pos.Symbol,
				Side:                     string(pos.Side),
				StrategyID:               pos.StrategyID,
				Qty:                      pos.Qty,
				InitialQty:               pos.InitialQty,
				EntryPrice:               pos.EntryPrice,
				SLOrderID:                pos.SLOrderID,
				SLClientAlgoID:           pos.SLClientAlgoID,
				SLPrice:                  pos.SLPrice,
				InitialSLPrice:           pos.InitialSLPrice,
				OpenedAt:                 pos.OpenTime,
				UpdatedAt:                pos.UpdatedAt,
				PendingExitReason:        pos.PendingExitReason,
				PendingExitStrategyID:    pos.PendingExitStrategyID,
				PendingExitSide:          string(pos.PendingExitSide),
				PendingExitClientOrderID: pos.PendingExitClientOrderID,
			})
		}

		eng.reconcileLivePositionsAtBoot(context.Background(), repo)
		// Drain async broker event worker so final persisted SQLite state reflects end-of-boot persistence.
		time.Sleep(50 * time.Millisecond)

		eng.liveBroker.Mu.Lock()
		strat := eng.liveBroker.PositionStrategyIDs["SOLUSDT"]
		prot := eng.liveBroker.Protections["SOLUSDT"]
		eng.liveBroker.Mu.Unlock()
		if strat != strategy.StrategyIDSLV6H8TrendLong || prot == nil || !prot.SLPrice.Equal(decimal.NewFromFloat(94.0)) || prot.SLStatus != model.ProtectionAcked {
			t.Fatalf("expected restored SLV6 & SL=94 Acked, got strat=%s prot=%+v", strat, prot)
		}

		stored, err := repo.GetAllLivePositionsForMode(context.Background(), "LIVE_TESTNET")
		if err != nil || len(stored) != 1 {
			t.Fatalf("GetAllLivePositions failed: len=%d err=%v", len(stored), err)
		}
		if stored[0].StrategyID != strategy.StrategyIDSLV6H8TrendLong || !stored[0].SLPrice.Equal(decimal.NewFromFloat(94.0)) || stored[0].PendingExitReason != "H8_EMA50_EXIT" {
			t.Fatalf("SQLite row was clobbered by temporary boot snapshot: %+v", stored[0])
		}
	})

	t.Run("scenario_B_qty_and_entry_mismatch_discards_stale_pending_exit", func(t *testing.T) {
		db, err := storage.OpenDB(":memory:")
		if err != nil {
			t.Fatalf("OpenDB: %v", err)
		}
		defer func() { _ = db.Close() }()
		repo := storage.NewRepository(db)

		if err := repo.SaveLivePosition(context.Background(), storage.StoredLivePosition{
			Mode:                     "LIVE_TESTNET",
			Symbol:                   "SOLUSDT",
			Side:                     "LONG",
			StrategyID:               strategy.StrategyIDSLV6H8TrendLong,
			Qty:                      decimal.NewFromFloat(1.0),
			InitialQty:               decimal.NewFromFloat(1.0),
			EntryPrice:               decimal.NewFromFloat(100.0),
			SLOrderID:                9401,
			SLClientAlgoID:           "ALGO_SL_9401",
			SLPrice:                  decimal.NewFromFloat(94.0),
			InitialSLPrice:           decimal.NewFromFloat(94.0),
			OpenedAt:                 now.Add(-8 * time.Hour),
			UpdatedAt:                now.Add(-5 * time.Minute),
			PendingExitReason:        "H8_EMA50_EXIT",
			PendingExitStrategyID:    strategy.StrategyIDSLV6H8TrendLong,
			PendingExitSide:          "LONG",
			PendingExitClientOrderID: "SLV6_SOL_CID",
		}); err != nil {
			t.Fatalf("SaveLivePosition: %v", err)
		}

		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			switch r.URL.Path {
			case "/fapi/v2/account":
				_ = json.NewEncoder(w).Encode(map[string]any{
					"totalWalletBalance":    "200",
					"availableBalance":      "140",
					"totalUnrealizedProfit": "0",
					"positions": []map[string]any{{
						"symbol":           "SOLUSDT",
						"positionAmt":      "2.0",
						"entryPrice":       "130.0",
						"unrealizedProfit": "0",
					}},
				})
			case "/fapi/v2/positionRisk":
				_ = json.NewEncoder(w).Encode([]map[string]any{{
					"symbol":           "SOLUSDT",
					"positionAmt":      "2.0",
					"entryPrice":       "130.0",
					"unRealizedProfit": "0",
				}})
			case "/fapi/v1/openAlgoOrders", "/fapi/v1/openOrders":
				_, _ = w.Write([]byte("[]"))
			default:
				http.NotFound(w, r)
			}
		}))
		defer srv.Close()

		eng := newLiveTestBotEngine(t, repo, srv.URL)
		defer eng.liveBroker.Close()

		var closeCalled atomic.Int32
		eng.liveBroker.EmergencyMarketCloseFn = func(ctx context.Context, symbol string, side model.Side, qty decimal.Decimal, reason string) error {
			closeCalled.Add(1)
			return nil
		}

		eng.reconcileLivePositionsAtBoot(context.Background(), repo)
		eng.liveBroker.ProcessPendingStrategyExits(now)
		time.Sleep(50 * time.Millisecond)

		if closeCalled.Load() != 0 {
			t.Fatalf("expected stale PendingExit discarded when exchange qty/entry changed (LONG 1@100 -> LONG 2@130), got closeCalled=%d", closeCalled.Load())
		}
		eng.liveBroker.Mu.Lock()
		qty := eng.liveBroker.ActivePositions["SOLUSDT"]
		eng.liveBroker.Mu.Unlock()
		if !qty.Equal(decimal.NewFromFloat(2.0)) {
			t.Fatalf("expected active exchange position qty=2.0 preserved, got %s", qty)
		}
	})
}

func TestReconcileLivePositionsAtBoot_GetPositionRiskFailureHaltsEntriesFailClosed(t *testing.T) {
	now := time.Now().UTC()
	todayEpoch := now.Unix() / 86400
	weekEpoch := strategy.UTCWeekStartEpochDay(now)

	db, err := storage.OpenDB(":memory:")
	if err != nil {
		t.Fatalf("OpenDB: %v", err)
	}
	defer func() { _ = db.Close() }()
	repo := storage.NewRepository(db)
	if err := repo.SaveDailyStateForMode(context.Background(), "LIVE_TESTNET", todayEpoch, decimal.NewFromFloat(200), decimal.NewFromFloat(200), false); err != nil {
		t.Fatalf("SaveDailyStateForMode: %v", err)
	}
	if err := repo.SaveWeeklyStateForMode(context.Background(), "LIVE_TESTNET", weekEpoch, decimal.NewFromFloat(200), decimal.NewFromFloat(200), false); err != nil {
		t.Fatalf("SaveWeeklyStateForMode: %v", err)
	}
	if err := repo.SavePeakStateForMode(context.Background(), "LIVE_TESTNET", decimal.NewFromFloat(200), false); err != nil {
		t.Fatalf("SavePeakStateForMode: %v", err)
	}
	if err := repo.SaveLivePosition(context.Background(), storage.StoredLivePosition{
		Mode:                     "LIVE_TESTNET",
		Symbol:                   "SOLUSDT",
		Side:                     "LONG",
		StrategyID:               strategy.StrategyIDSLV6H8TrendLong,
		Qty:                      decimal.NewFromFloat(1.0),
		InitialQty:               decimal.NewFromFloat(1.0),
		EntryPrice:               decimal.NewFromFloat(100.0),
		SLOrderID:                9401,
		SLClientAlgoID:           "ALGO_SL_9401",
		SLPrice:                  decimal.NewFromFloat(94.0),
		InitialSLPrice:           decimal.NewFromFloat(94.0),
		OpenedAt:                 now.Add(-4 * time.Hour),
		UpdatedAt:                now.Add(-2 * time.Minute),
		PendingExitReason:        "H8_EMA50_EXIT",
		PendingExitStrategyID:    strategy.StrategyIDSLV6H8TrendLong,
		PendingExitSide:          "LONG",
		PendingExitClientOrderID: "SLV6_CID",
	}); err != nil {
		t.Fatalf("SaveLivePosition: %v", err)
	}

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/fapi/v2/account":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"totalWalletBalance":    "200",
				"availableBalance":      "180",
				"totalUnrealizedProfit": "0",
				"positions":             []map[string]any{},
			})
		case "/fapi/v2/positionRisk":
			http.Error(w, `{"code":-1001,"msg":"positionRisk down"}`, http.StatusInternalServerError)
		case "/fapi/v1/openAlgoOrders":
			_ = json.NewEncoder(w).Encode([]map[string]any{{
				"algoId":       9401,
				"clientAlgoId": "ALGO_SL_9401",
				"orderType":    "STOP_MARKET",
				"symbol":       "SOLUSDT",
				"side":         "SELL",
				"quantity":     "1.0",
				"algoStatus":   "NEW",
				"triggerPrice": "94.0",
			}})
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	eng := newLiveTestBotEngine(t, repo, srv.URL)
	defer eng.liveBroker.Close()

	eng.recoverSessionDrawdownStates(context.Background())
	eng.reconcileLivePositionsAtBoot(context.Background(), repo)

	if !eng.liveBroker.IsRiskStateRecoveryFailed() || !eng.liveBroker.IsCircuitBreakerTripped() {
		t.Fatalf("expected GetPositionRisk HTTP 500 at boot to latch fail-closed recovery halt")
	}
	ok, resErr := eng.liveBroker.ReserveEntryIntent(testOrderIntent("ETHUSDT", now))
	if ok || resErr == nil {
		t.Fatalf("expected ReserveEntryIntent rejected after GetPositionRisk boot failure, ok=%v err=%v", ok, resErr)
	}
	eng.liveBroker.Mu.Lock()
	prot := eng.liveBroker.Protections["SOLUSDT"]
	eng.liveBroker.Mu.Unlock()
	if prot == nil || !prot.SLPrice.Equal(decimal.NewFromFloat(94.0)) {
		t.Fatalf("expected existing SOLUSDT SL protection preserved even on GetPositionRisk failure, got %+v", prot)
	}
}

func TestReconcileLivePositionsAtBoot_IdentityMismatchInvalidatesStaleMetadataAndSL(t *testing.T) {
	cases := []string{"flip", "long_replacement", "all_risk_fail_uses_fresher_account", "retry_exposure_change", "retry_partial_reduction"}
	for _, tc := range cases {
		t.Run(tc, func(t *testing.T) {
			db, err := storage.OpenDB(":memory:")
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = db.Close() }()
			repo := storage.NewRepository(db)
			ctx := context.Background()
			now := time.Now().UTC()
			if err := repo.SaveLivePosition(ctx, storage.StoredLivePosition{
				Mode:                     "LIVE_TESTNET",
				Symbol:                   "SOLUSDT",
				Side:                     "LONG",
				StrategyID:               strategy.StrategyIDSLV6H8TrendLong,
				Qty:                      decimal.NewFromInt(1),
				InitialQty:               decimal.NewFromInt(1),
				EntryPrice:               decimal.NewFromInt(100),
				SLOrderID:                9401,
				SLClientAlgoID:           "ALGO_SL_9401",
				SLPrice:                  decimal.NewFromInt(94),
				InitialSLPrice:           decimal.NewFromInt(94),
				OpenedAt:                 now.Add(-time.Hour),
				UpdatedAt:                now.Add(-time.Minute),
				PendingExitReason:        "H8_EMA50_EXIT",
				PendingExitSide:          "LONG",
				PendingExitStrategyID:    strategy.StrategyIDSLV6H8TrendLong,
				PendingExitClientOrderID: "OLD_ENTRY",
			}); err != nil {
				t.Fatal(err)
			}

			amt, px := "-2", "130"
			if tc == "long_replacement" {
				amt = "2"
			} else if tc == "retry_exposure_change" || tc == "retry_partial_reduction" {
				amt, px = "1", "100"
			}
			rows := []map[string]any{{
				"symbol":           "SOLUSDT",
				"positionAmt":      amt,
				"entryPrice":       px,
				"unRealizedProfit": "0",
				"unrealizedProfit": "0",
			}}

			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Type", "application/json")
				switch r.URL.Path {
				case "/fapi/v2/account":
					_ = json.NewEncoder(w).Encode(map[string]any{
						"totalWalletBalance":    "200",
						"availableBalance":      "180",
						"totalUnrealizedProfit": "0",
						"positions":             rows,
					})
				case "/fapi/v2/positionRisk":
					if tc == "all_risk_fail_uses_fresher_account" {
						http.Error(w, "server error", http.StatusInternalServerError)
						return
					}
					_ = json.NewEncoder(w).Encode(rows)
				case "/fapi/v1/openOrders", "/fapi/v1/openAlgoOrders":
					_, _ = w.Write([]byte("[]"))
				case "/fapi/v1/algoOrder", "/fapi/v1/order":
					_, _ = w.Write([]byte(`{"code":200,"msg":"success"}`))
				default:
					http.NotFound(w, r)
				}
			}))
			defer srv.Close()

			eng := newLiveTestBotEngine(t, repo, srv.URL)
			b := eng.liveBroker
			defer b.Close()

			type observed struct {
				side   model.Side
				qty    decimal.Decimal
				sl     decimal.Decimal
				reason string
			}
			stops := make(chan observed, 4)
			closes := make(chan observed, 4)
			b.PlaceAlgoOrderFn = func(ctx context.Context, sym string, side model.Side, ot string, qty, sl decimal.Decimal, cid string) (int64, error) {
				stops <- observed{side: side, qty: qty, sl: sl, reason: ot}
				if (tc == "flip" || tc == "all_risk_fail_uses_fresher_account") && side == model.SideLong && sl.LessThan(decimal.NewFromInt(130)) {
					return 0, errors.New("-2021 Order would immediately trigger")
				}
				return 444, nil
			}
			b.EmergencyMarketCloseFn = func(ctx context.Context, sym string, side model.Side, qty decimal.Decimal, reason string) error {
				closes <- observed{side: side, qty: qty, reason: reason}
				return nil
			}

			eng.reconcileLivePositionsAtBoot(ctx, repo)

			if tc == "retry_exposure_change" {
				b.FetchAccountFn = func(ctx context.Context) (decimal.Decimal, decimal.Decimal, decimal.Decimal, map[string]model.LivePosition, error) {
					return decimal.NewFromInt(200), decimal.Zero, decimal.NewFromInt(100), map[string]model.LivePosition{
						"SOLUSDT": {Symbol: "SOLUSDT", Side: model.SideLong, Qty: decimal.NewFromInt(2), EntryPrice: decimal.NewFromInt(130)},
					}, nil
				}
				b.ProcessPendingStrategyExits(now.Add(time.Minute))
				select {
				case c := <-closes:
					t.Fatalf("stale pending exit dispatched after exposure change: %+v", c)
				case <-time.After(150 * time.Millisecond):
				}
				return
			}
			if tc == "retry_partial_reduction" {
				b.FetchAccountFn = func(ctx context.Context) (decimal.Decimal, decimal.Decimal, decimal.Decimal, map[string]model.LivePosition, error) {
					return decimal.NewFromInt(200), decimal.Zero, decimal.NewFromInt(150), map[string]model.LivePosition{
						"SOLUSDT": {Symbol: "SOLUSDT", Side: model.SideLong, Qty: decimal.NewFromFloat(0.5), EntryPrice: decimal.NewFromInt(100)},
					}, nil
				}
				b.ProcessPendingStrategyExits(now.Add(time.Minute))
				select {
				case c := <-closes:
					if c.side != model.SideLong || !c.qty.Equal(decimal.NewFromFloat(0.5)) || c.reason != "H8_EMA50_EXIT" {
						t.Fatalf("expected valid partial pending exit retry for qty=0.5 H8_EMA50_EXIT, got %+v", c)
					}
				case <-time.After(300 * time.Millisecond):
					t.Fatalf("expected valid partial pending exit retry to dispatch close")
				}
				return
			}

			b.Mu.Lock()
			restoredStrat := b.PositionStrategyIDs["SOLUSDT"]
			restoredSide := b.PositionSides["SOLUSDT"]
			restoredProt := b.Protections["SOLUSDT"]
			b.Mu.Unlock()
			if restoredStrat != "UNKNOWN" {
				t.Fatalf("%s: expected strategy reset to UNKNOWN on mismatched exposure, got %s", tc, restoredStrat)
			}
			if tc == "flip" || tc == "all_risk_fail_uses_fresher_account" {
				if restoredSide != model.SideShort {
					t.Fatalf("%s: expected SHORT side preserved, got %s", tc, restoredSide)
				}
			}
			if restoredProt != nil && restoredProt.SLPrice.Equal(decimal.NewFromInt(94)) {
				t.Fatalf("%s: old SL 94 leaked onto replacement exposure", tc)
			}

			b.RepairFailedProtections(now.Add(time.Minute))
			select {
			case s := <-stops:
				if s.sl.Equal(decimal.NewFromInt(94)) {
					t.Fatalf("%s: SL repair reused stale SL 94", tc)
				}
				if (tc == "flip" || tc == "all_risk_fail_uses_fresher_account") && !s.sl.GreaterThan(decimal.NewFromInt(130)) {
					t.Fatalf("%s: expected BUY STOP > 130 for SHORT@130, got %s", tc, s.sl)
				}
				if tc == "long_replacement" && (!s.sl.GreaterThan(decimal.NewFromInt(125)) || !s.sl.LessThan(decimal.NewFromInt(130))) {
					t.Fatalf("%s: expected SELL STOP near 128.05 for LONG@130, got %s", tc, s.sl)
				}
			case <-time.After(300 * time.Millisecond):
				t.Fatalf("%s: timed out waiting for SL repair order", tc)
			}
			select {
			case c := <-closes:
				t.Fatalf("%s: unexpected emergency close %+v", tc, c)
			case <-time.After(100 * time.Millisecond):
			}
		})
	}
}

func TestReconcileLivePositionsAtBoot_SecondGetPositionRiskFailureHaltsEntriesFailClosed(t *testing.T) {
	db, err := storage.OpenDB(":memory:")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	repo := storage.NewRepository(db)
	ctx := context.Background()
	now := time.Now().UTC()

	var posRiskCalls atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/fapi/v2/account":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"totalWalletBalance":    "200",
				"availableBalance":      "200",
				"totalUnrealizedProfit": "0",
				"positions":             []any{},
			})
		case "/fapi/v2/positionRisk":
			n := posRiskCalls.Add(1)
			if n > 1 {
				http.Error(w, "post-open-order refresh error", http.StatusInternalServerError)
				return
			}
			_, _ = w.Write([]byte("[]"))
		case "/fapi/v1/openOrders", "/fapi/v1/openAlgoOrders":
			_, _ = w.Write([]byte("[]"))
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	eng := newLiveTestBotEngine(t, repo, srv.URL)
	defer eng.liveBroker.Close()

	eng.reconcileLivePositionsAtBoot(ctx, repo)

	if posRiskCalls.Load() < 3 {
		t.Fatalf("expected initial GetPositionRisk + 2 retry calls on second refresh, got %d", posRiskCalls.Load())
	}
	if !eng.liveBroker.IsRiskStateRecoveryFailed() || !eng.liveBroker.IsCircuitBreakerTripped() {
		t.Fatalf("expected second GetPositionRisk failure to latch fail-closed recovery halt")
	}
	ok, resErr := eng.liveBroker.ReserveEntryIntent(testOrderIntent("ETHUSDT", now))
	if ok || resErr == nil {
		t.Fatalf("expected ReserveEntryIntent rejected after second GetPositionRisk failure, ok=%v err=%v", ok, resErr)
	}
}

func TestRunLiveExchangeSafetyPreflight(t *testing.T) {
	ctx := context.Background()
	validPerms := exchange.APIKeyPermissions{
		IPRestrict:    true,
		EnableFutures: true,
	}

	// 1. Dry-run skips both checks
	dryCfg := &config.Config{DryRun: true, Env: config.EnvMainnet}
	if err := runLiveExchangeSafetyPreflight(ctx, dryCfg, nil, nil); err != nil {
		t.Fatalf("expected dry-run skip, got %v", err)
	}

	// 2. Testnet fails on Hedge mode and passes on One-Way mode (without calling apiRestrictions)
	testCfg := &config.Config{DryRun: false, Env: config.EnvTestnet}
	if err := runLiveExchangeSafetyPreflight(ctx, testCfg,
		func(context.Context) (bool, error) { return true, nil },
		func(context.Context) (exchange.APIKeyPermissions, error) {
			t.Fatal("apiRestrictions must not be called on testnet")
			return validPerms, nil
		},
	); err == nil {
		t.Fatalf("expected testnet Hedge mode failure")
	}
	if err := runLiveExchangeSafetyPreflight(ctx, testCfg,
		func(context.Context) (bool, error) { return false, nil },
		nil,
	); err != nil {
		t.Fatalf("expected testnet One-Way mode pass, got %v", err)
	}

	// 3. Mainnet fails on over-privileged key and passes on valid key + One-Way mode
	mainCfg := &config.Config{DryRun: false, Env: config.EnvMainnet}
	if err := runLiveExchangeSafetyPreflight(ctx, mainCfg,
		func(context.Context) (bool, error) { return false, nil },
		func(context.Context) (exchange.APIKeyPermissions, error) {
			return exchange.APIKeyPermissions{IPRestrict: true, EnableFutures: true, EnableWithdrawals: true}, nil
		},
	); err == nil {
		t.Fatalf("expected mainnet over-privileged key failure")
	}
	if err := runLiveExchangeSafetyPreflight(ctx, mainCfg,
		func(context.Context) (bool, error) { return false, nil },
		func(context.Context) (exchange.APIKeyPermissions, error) { return validPerms, nil },
	); err != nil {
		t.Fatalf("expected mainnet valid key + One-Way pass, got %v", err)
	}
}

func TestStage4_RestartPersistence_DailyOrderCapPeakKillSwitchAndConfigHash(t *testing.T) {
	strategyPath := filepath.Join("..", "..", config.DefaultStrategyConfigPath)
	cfg, err := config.LoadConfigFile(strategyPath)
	if err != nil {
		t.Fatalf("LoadConfigFile(%s): %v", strategyPath, err)
	}
	cfg.DryRun = true
	cfg.InitialEquity = decimal.NewFromInt(200)
	cfgHash, _ := cfg.StrategyConfigFingerprint()
	if len(cfgHash) != 64 {
		t.Fatalf("expected 64-char SHA-256 configHash, got %q", cfgHash)
	}

	dbPath := filepath.Join(t.TempDir(), "stage4_restart.db")
	db, err := storage.OpenDB(dbPath)
	if err != nil {
		t.Fatalf("OpenDB: %v", err)
	}
	repo := storage.NewRepository(db)
	ctx := context.Background()
	now := time.Now().UTC().Truncate(time.Second)
	todayEpoch := now.Unix() / 86400

	// 1. Dry-run daily order cap persists across restart (15 -> 16th rejected; next UTC day allowed).
	eng1 := &BotEngine{cfg: cfg, configHash: cfgHash, repo: repo, evaluatorCfg: strategy.FromAppConfig(*cfg)}
	eng1.initDryRunBroker(ctx, strategy.BuildDuoExitProfiles(cfg), now)
	eng1.recoverSessionDrawdownStates(ctx)
	eng1.dryRunBroker.SetDailyOrderCount(todayEpoch, 15)
	if err := repo.SaveDailyOrderCountForMode(ctx, "DRY_RUN", todayEpoch, 15); err != nil {
		t.Fatalf("SaveDailyOrderCountForMode: %v", err)
	}
	// Persist a latched peak drawdown kill-switch too.
	if err := repo.SavePeakStateForMode(ctx, "DRY_RUN", decimal.NewFromInt(200), true); err != nil {
		t.Fatalf("SavePeakStateForMode: %v", err)
	}
	// Close a trade to verify config_hash is persisted into trade_ledger.
	eng1.dryRunBroker.Mu.Lock()
	eng1.dryRunBroker.OpenPositions["BTCUSDT"] = &broker.VirtualOpenPosition{
		ClientOrderID:  "DRY_CFG_HASH_1",
		Symbol:         "BTCUSDT",
		Side:           model.SideLong,
		StrategyID:     strategy.StrategyIDSLV2CTA4hLong,
		Qty:            decimal.NewFromFloat(0.1),
		InitialQty:     decimal.NewFromFloat(0.1),
		EntryPrice:     decimal.NewFromInt(100),
		CurrentSLPrice: decimal.NewFromInt(95),
		InitialSLPrice: decimal.NewFromInt(95),
		LastMarkPrice:  decimal.NewFromInt(105),
		OpenTime:       now.Add(-time.Hour),
	}
	eng1.dryRunBroker.Mu.Unlock()
	if !eng1.dryRunBroker.ClosePositionByStrategy("BTCUSDT", strategy.StrategyIDSLV2CTA4hLong, "TRAILING_STOP", decimal.NewFromInt(105), now) {
		t.Fatalf("expected ClosePositionByStrategy to succeed")
	}
	eng1.dryRunBroker.Close()
	_ = db.Close()

	// Reboot second BotEngine on the SAME SQLite DB.
	db2, err := storage.OpenDB(dbPath)
	if err != nil {
		t.Fatalf("reopen OpenDB: %v", err)
	}
	defer func() { _ = db2.Close() }()
	repo2 := storage.NewRepository(db2)

	var gotTradeHash string
	if err := db2.RawConn().QueryRowContext(ctx, `SELECT config_hash FROM trade_ledger WHERE client_order_id = 'DRY_CFG_HASH_1'`).Scan(&gotTradeHash); err != nil {
		t.Fatalf("query trade_ledger config_hash: %v", err)
	}
	if gotTradeHash != cfgHash {
		t.Fatalf("expected persisted DRY_RUN config_hash %q, got %q", cfgHash, gotTradeHash)
	}

	eng2 := &BotEngine{cfg: cfg, configHash: cfgHash, repo: repo2, evaluatorCfg: strategy.FromAppConfig(*cfg)}
	eng2.initDryRunBroker(ctx, strategy.BuildDuoExitProfiles(cfg), now)
	eng2.recoverSessionDrawdownStates(ctx)
	defer eng2.dryRunBroker.Close()

	if !eng2.dryRunBroker.PeakBreakerTripped {
		t.Fatalf("expected DRY_RUN PeakBreakerTripped restored across restart")
	}
	if ok, err := eng2.dryRunBroker.SubmitLimitEntry(model.OrderIntent{
		ClientOrderID:  "BLOCKED_BY_PEAK",
		Symbol:         "ETHUSDT",
		Side:           model.SideLong,
		Qty:            decimal.NewFromFloat(0.1),
		LimitPrice:     decimal.NewFromInt(100),
		SLPrice:        decimal.NewFromInt(95),
		EntryOrderType: "LIMIT",
		CreatedAt:      now,
	}); ok || err == nil {
		t.Fatalf("expected entry blocked by restored DRY_RUN peak kill-switch")
	}

	// Explicit RESET_PEAK_EQUITY_ON_BOOT=true clears peak kill-switch, but daily order cap (15) MUST STILL block today's 16th order!
	cfgReset := *cfg
	cfgReset.ResetPeakEquityOnBoot = true
	eng3 := &BotEngine{cfg: &cfgReset, configHash: cfgHash, repo: repo2, evaluatorCfg: strategy.FromAppConfig(cfgReset)}
	eng3.initDryRunBroker(ctx, strategy.BuildDuoExitProfiles(&cfgReset), now)
	eng3.recoverSessionDrawdownStates(ctx)
	defer eng3.dryRunBroker.Close()

	if eng3.dryRunBroker.PeakBreakerTripped {
		t.Fatalf("expected RESET_PEAK_EQUITY_ON_BOOT=true to clear DRY_RUN PeakBreakerTripped")
	}
	ok, err := eng3.dryRunBroker.SubmitLimitEntry(model.OrderIntent{
		ClientOrderID:  "BLOCKED_BY_DAILY_CAP",
		Symbol:         "SOLUSDT",
		Side:           model.SideLong,
		Qty:            decimal.NewFromFloat(0.1),
		LimitPrice:     decimal.NewFromInt(100),
		SLPrice:        decimal.NewFromInt(95),
		EntryOrderType: "LIMIT",
		CreatedAt:      now,
	})
	var capErr *protection.EntryHardCapError
	if ok || !errors.As(err, &capErr) || capErr.Code != "MAX_DAILY_ORDERS_CAP" {
		t.Fatalf("expected 16th order rejected by restored MAX_DAILY_ORDERS_CAP, got ok=%v err=%v", ok, err)
	}
	// Next UTC day resets daily order counter cleanly and allows entry.
	if ok, err := eng3.dryRunBroker.SubmitLimitEntry(model.OrderIntent{
		ClientOrderID:  "NEXT_DAY_OK",
		Symbol:         "SOLUSDT",
		Side:           model.SideLong,
		Qty:            decimal.NewFromFloat(0.1),
		LimitPrice:     decimal.NewFromInt(100),
		SLPrice:        decimal.NewFromInt(95),
		EntryOrderType: "LIMIT",
		CreatedAt:      now.Add(24 * time.Hour),
	}); !ok || err != nil {
		t.Fatalf("expected next UTC day entry allowed, got ok=%v err=%v", ok, err)
	}
}
