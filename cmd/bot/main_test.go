package main

import (
	"context"
	"encoding/json"
	"errors"
	"math"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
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
	"trml/internal/notify"
	"trml/internal/scanner"
	"trml/internal/storage"
	"trml/internal/strategy"
)

func TestNextDuoEvalDelay_AlignsTo2HourBoundariesWithBuffer(t *testing.T) {
	now := time.Date(2026, 11, 20, 1, 59, 50, 0, time.UTC)
	d := nextDuoEvalDelay(now)
	target := now.Add(d)
	if target.Hour() != 2 || target.Minute() != 0 || target.Second() != 6 {
		t.Fatalf("expected 02:00:06 UTC, got %v", target)
	}

	atBoundary := time.Date(2026, 11, 20, 4, 0, 6, 0, time.UTC)
	d2 := nextDuoEvalDelay(atBoundary)
	target2 := atBoundary.Add(d2)
	if target2.Hour() != 6 || target2.Minute() != 0 || target2.Second() != 6 {
		t.Fatalf("expected strictly next 2h boundary 06:00:06 UTC, got %v", target2)
	}
}

func TestOrphanPolicyAndRepegHelpers(t *testing.T) {
	if !shouldEmergencyCloseOrphanPosition(nil, false, nil, nil, "CLOSE") {
		t.Fatalf("expected legacy CLOSE without active SL and no query errors to trigger emergency close")
	}
	if !shouldEmergencyCloseOrphanPosition(nil, false, nil, nil, "CLOSE_IMMEDIATELY") {
		t.Fatalf("expected CLOSE_IMMEDIATELY without active SL and no query errors to trigger emergency close")
	}
	if shouldEmergencyCloseOrphanPosition(errors.New("db err"), false, nil, nil, "CLOSE_IMMEDIATELY") {
		t.Fatalf("must never emergency close when stored DB load failed")
	}
	if shouldEmergencyCloseOrphanPosition(nil, true, nil, nil, "CLOSE_IMMEDIATELY") {
		t.Fatalf("must not emergency close when active SL exists")
	}
	if shouldEmergencyCloseOrphanPosition(nil, false, nil, nil, "PROTECT_ONLY") || shouldEmergencyCloseOrphanPosition(nil, false, nil, nil, "IGNORE") {
		t.Fatalf("PROTECT_ONLY/IGNORE policies must never emergency close orphan positions")
	}

	if got := resolveBrokerRepegAttempts(0); got != -1 {
		t.Fatalf("expected 0 repeg attempts -> -1 (disabled), got %d", got)
	}
	if got := resolveBrokerRepegAttempts(2); got != 2 {
		t.Fatalf("expected 2 repeg attempts, got %d", got)
	}
}

func TestBuildMarketStreamSubscriptions_NoKlineAndRespectsDryRunAggTrade(t *testing.T) {
	pubDry, mktDry := buildMarketStreamSubscriptions([]string{"ETHUSDT", "SOLUSDT"}, true)
	if len(pubDry) != 3 { // BTCUSDT + ETHUSDT + SOLUSDT
		t.Fatalf("expected 3 bookTicker streams, got %v", pubDry)
	}
	if len(mktDry) != 6 { // markPrice@1s + aggTrade for 3 symbols, NO kline
		t.Fatalf("expected 6 dryrun market streams, got %v", mktDry)
	}
	for _, s := range append(pubDry, mktDry...) {
		if strings.Contains(s, "@kline_") {
			t.Fatalf("unexpected kline stream subscription %q", s)
		}
	}

	_, mktLive := buildMarketStreamSubscriptions([]string{"ETHUSDT"}, false)
	for _, s := range mktLive {
		if strings.Contains(s, "@aggTrade") {
			t.Fatalf("live mode must not subscribe to @aggTrade: %v", mktLive)
		}
	}
}

func TestBuildTieredMarketStreamSubscriptions_ActiveVsIdleDisplay(t *testing.T) {
	pub, mkt := buildTieredMarketStreamSubscriptions([]string{"ETHUSDT"}, []string{"BTCUSDT", "ETHUSDT", "SOLUSDT"}, true)
	if !slices.Equal(pub, []string{"ethusdt@bookTicker"}) {
		t.Fatalf("expected only active symbol @bookTicker, got %v", pub)
	}
	wantMkt := []string{
		"ethusdt@markPrice@1s",
		"ethusdt@aggTrade",
		"btcusdt@markPrice@1s",
		"solusdt@markPrice@1s",
	}
	if !slices.Equal(mkt, wantMkt) {
		t.Fatalf("unexpected tiered market streams:\ngot:  %v\nwant: %v", mkt, wantMkt)
	}

	pubLive, mktLive := buildTieredMarketStreamSubscriptions([]string{"SOLUSDT"}, []string{"BTCUSDT", "SOLUSDT", "ADAUSDT"}, false)
	if !slices.Equal(pubLive, []string{"solusdt@bookTicker"}) {
		t.Fatalf("expected active live @bookTicker only, got %v", pubLive)
	}
	for _, s := range mktLive {
		if strings.Contains(s, "@aggTrade") {
			t.Fatalf("live tiered mode must not subscribe to @aggTrade: %v", mktLive)
		}
	}

	pubEmpty, mktEmpty := buildTieredMarketStreamSubscriptions(nil, []string{"SOLUSDT"}, true)
	if len(pubEmpty) != 0 {
		t.Fatalf("expected zero @bookTicker streams with no active symbols, got %v", pubEmpty)
	}
	if !slices.Equal(mktEmpty, []string{"btcusdt@markPrice@1s", "solusdt@markPrice@1s"}) {
		t.Fatalf("expected only @markPrice@1s for idle display symbols, got %v", mktEmpty)
	}
}

func TestReconcileMarketStreams_UpgradesIdleSymbolToActiveAndDowngradesBack(t *testing.T) {
	rootCtx, rootCancel := context.WithCancel(context.Background())
	defer rootCancel()

	dry := broker.NewDryRunBroker(decimal.NewFromFloat(200), broker.DryRunConfig{MaxSlots: 6, AccountLeverage: 5})
	defer dry.Close()

	eng := &BotEngine{
		cfg: &config.Config{
			DryRun:      true,
			WSPublicURL: "ws://127.0.0.1:1/public",
			WSMarketURL: "ws://127.0.0.1:1/market",
		},
		rootCtx:         rootCtx,
		broker:          dry,
		dryRunBroker:    dry,
		activeStates:    make(map[string]*model.SymbolState),
		slv2Symbols:     []string{"ETHUSDT", "SOLUSDT"},
		exchangeFilters: make(map[string]model.ExchangeFilter),
	}

	// Step 1: Idle only (no open positions/orders) -> active list empty, publicDynStream nil, marketDynStream alive
	eng.reconcileMarketStreams(rootCtx)
	eng.statesMu.RLock()
	active1 := slices.Clone(eng.lastActiveStreamSymbols)
	disp1 := slices.Clone(eng.lastStreamSymbols)
	eng.statesMu.RUnlock()
	eng.streamMu.Lock()
	pub1 := eng.publicDynStream
	mkt1 := eng.marketDynStream
	eng.streamMu.Unlock()
	if len(active1) != 0 || !slices.Contains(disp1, "ETHUSDT") || pub1 != nil || mkt1 == nil {
		t.Fatalf("step 1 mismatch: active=%v disp=%v pub=%v mkt=%v", active1, disp1, pub1, mkt1)
	}

	// Step 2: Open/pending symbol via SubmitLimitEntry -> upgraded to active, publicDynStream created
	if ok, err := dry.SubmitLimitEntry(model.OrderIntent{
		ClientOrderID:  "TEST_UPGRADE_1",
		Symbol:         "XRPUSDT",
		Side:           model.SideShort,
		StrategyID:     strategy.StrategyIDSLV3Trend2hShort,
		EntryOrderType: "LIMIT",
		LimitPrice:     decimal.NewFromFloat(1.0),
		SLPrice:        decimal.NewFromFloat(1.05),
		Qty:            decimal.NewFromFloat(10),
		CreatedAt:      time.Now().UTC(),
	}); !ok || err != nil {
		t.Fatalf("SubmitLimitEntry failed: ok=%v err=%v", ok, err)
	}

	eng.reconcileMarketStreams(rootCtx)
	eng.statesMu.RLock()
	active2 := slices.Clone(eng.lastActiveStreamSymbols)
	eng.statesMu.RUnlock()
	eng.streamMu.Lock()
	pub2 := eng.publicDynStream
	eng.streamMu.Unlock()
	if !slices.Equal(active2, []string{"XRPUSDT"}) || pub2 == nil {
		t.Fatalf("step 2 mismatch: active=%v pub=%v", active2, pub2)
	}

	// Step 3: Pending order expires/closes -> downgraded back, publicDynStream cleared
	dry.Mu.Lock()
	delete(dry.PendingOrders, "XRPUSDT")
	dry.Mu.Unlock()

	eng.reconcileMarketStreams(rootCtx)
	eng.statesMu.RLock()
	active3 := slices.Clone(eng.lastActiveStreamSymbols)
	eng.statesMu.RUnlock()
	eng.streamMu.Lock()
	pub3 := eng.publicDynStream
	mkt3 := eng.marketDynStream
	eng.streamMu.Unlock()
	if len(active3) != 0 || pub3 != nil || mkt3 == nil {
		t.Fatalf("step 3 mismatch: active=%v pub=%v mkt=%v", active3, pub3, mkt3)
	}

	rootCancel()
	eng.streamWg.Wait()
}

func TestRecordSymbolExitForStrategy_IsolatedCooldownsAndStoplossGuard(t *testing.T) {
	t0 := time.Date(2026, 11, 20, 12, 0, 0, 0, time.UTC)
	eng := &BotEngine{
		slv2CooldownExits: make(map[string]storage.RecentExitRecord),
		slv3CooldownExits: make(map[string]storage.RecentExitRecord),
		slGuard: strategy.NewStoplossGuard(strategy.StoplossGuardConfig{
			TradeLimit:   2,
			Lookback:     24 * time.Hour,
			StopDuration: 12 * time.Hour,
		}),
	}

	eng.recordSymbolExitForStrategy("ETHUSDT", strategy.StrategyIDSLV2CTA4hLong, t0, "TRAILING_STOP")
	eng.recordSymbolExitForStrategy("SOLUSDT", strategy.StrategyIDSLV3Trend2hShort, t0.Add(time.Minute), "STOP_LOSS")
	eng.recordSymbolExitForStrategy("XRPUSDT", strategy.StrategyIDSLV3Trend2hShort, t0.Add(2*time.Minute), "STOP_LOSS")
	eng.recordSymbolExitForStrategy("AVAXUSDT", "", t0.Add(3*time.Minute), "ORPHAN_EMERGENCY_CLOSE")

	if _, ok := eng.slv2CooldownExits["ETHUSDT"]; !ok {
		t.Fatalf("expected ETHUSDT in slv2CooldownExits")
	}
	if _, leaked := eng.slv3CooldownExits["ETHUSDT"]; leaked {
		t.Fatalf("ETHUSDT should not leak into slv3CooldownExits")
	}
	if _, ok2 := eng.slv2CooldownExits["AVAXUSDT"]; !ok2 {
		t.Fatalf("expected empty strategyID fallback to record AVAXUSDT in slv2CooldownExits")
	}
	if _, ok3 := eng.slv3CooldownExits["AVAXUSDT"]; !ok3 {
		t.Fatalf("expected empty strategyID fallback to record AVAXUSDT in slv3CooldownExits")
	}
	paused, until := eng.slGuard.IsPaused(t0.Add(4 * time.Minute))
	if !paused || !until.Equal(t0.Add(2*time.Minute+12*time.Hour)) {
		t.Fatalf("expected StoplossGuard active for 12h after 2 stop losses, got paused=%v until=%v", paused, until)
	}
}

func TestEvaluateDuoBarWithData_SubmitsBothSleevesAndUpdatesTelemetry(t *testing.T) {
	db, err := storage.OpenDB(":memory:")
	if err != nil {
		t.Fatalf("OpenDB: %v", err)
	}
	defer func() { _ = db.Close() }()
	repo := storage.NewRepository(db)

	now := time.Now().UTC()
	barEndUTC := now.Truncate(4 * time.Hour)
	bar4hOpen := barEndUTC.Add(-4 * time.Hour)
	bar2hOpen := barEndUTC.Add(-2 * time.Hour)

	cfg := config.Config{
		Env:                 config.EnvTestnet,
		DryRun:              true,
		Timeframe:           "15m",
		ScannerInterval:     15 * time.Minute,
		MaxSlots:            6,
		MaxDailyDrawdown:    -0.03,
		MaxSpreadPct:        0.15,
		Leverage:            8.0,
		InitialEquity:       decimal.NewFromFloat(1000.0),
		RiskPerTradePct:     decimal.NewFromFloat(0.015),
		MaxSlotMarginFrac:   decimal.NewFromFloat(0.30),
		MaxMarginAvailFrac:  decimal.NewFromFloat(0.90),
		MakerFeeRate:        decimal.NewFromFloat(0.0002),
		TakerFeeRate:        decimal.NewFromFloat(0.0005),
		SlippageRate:        decimal.NewFromFloat(0.0002),
		EntryOrderType:      "LIMIT",
		LimitOrderTimeout:   4 * time.Hour,
		MaxHoldingDuration:  168 * time.Hour,
		SLATRMultiplier:     2.8,
		MinSLDistancePct:    decimal.NewFromFloat(0.018),
		MaxSLDistancePct:    0.08,
		TrailingEnabled:     true,
		ChandelierTrailing:  true,
		TrailingDistanceATR: 2.8,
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
			SLV3: config.DuoSleeveConfig{
				Enabled:             true,
				TopN:                250,
				MinVolume24hUSDT:    25_000_000,
				MinER20:             0.25,
				EMAFast:             12,
				EMASlow:             36,
				EMATrend:            200,
				SLATRMultiplier:     2.8,
				MinSLDistancePct:    decimal.NewFromFloat(0.018),
				MaxSLDistancePct:    0.08,
				TrailingEnabled:     true,
				ChandelierTrailing:  true,
				TrailingDistanceATR: 2.8,
				MaxHoldingDuration:  144 * time.Hour,
				LimitTTL:            4 * time.Hour,
				CooldownMinutes:     360,
				EntryOrderType:      "LIMIT",
				MinShortFundingRate: -0.0005,
			},
		},
	}

	evalCfg := strategy.FromAppConfig(cfg)
	dry := broker.NewDryRunBroker(decimal.NewFromFloat(1000.0), broker.DryRunConfig{
		MaxSlots:             cfg.MaxSlots,
		MaxDailyDrawdownPct:  cfg.MaxDailyDrawdown,
		AccountLeverage:      cfg.Leverage,
		TrailingEnabled:      true,
		TrailingDistanceATR:  2.8,
		LimitOrderTimeout:    4 * time.Hour,
		MaxHoldingDuration:   168 * time.Hour,
		StrategyExitProfiles: strategy.BuildDuoExitProfiles(&cfg),
	})
	defer dry.Close()

	eng := &BotEngine{
		cfg:               &cfg,
		repo:              repo,
		broker:            dry,
		dryRunBroker:      dry,
		activeStates:      make(map[string]*model.SymbolState),
		slv2Set:           make(map[string]bool),
		slv3Set:           make(map[string]bool),
		duoQuoteCache:     make(map[string]duoCachedQuote),
		exchangeFilters:   make(map[string]model.ExchangeFilter),
		slv2CooldownExits: make(map[string]storage.RecentExitRecord),
		slv3CooldownExits: make(map[string]storage.RecentExitRecord),
		slGuard:           strategy.NewStoplossGuard(evalCfg.StoplossGuard),
		candles2h:         make(map[string][]model.Candle),
		candles4h:         make(map[string][]model.Candle),
		evaluatorCfg:      evalCfg,
		universeCfg:       scanner.FromAppConfig(&cfg),
	}

	matureDate := barEndUTC.AddDate(-1, 0, 0)
	baseFilter := model.ExchangeFilter{
		TickSize:    decimal.NewFromFloat(0.01),
		StepSize:    decimal.NewFromFloat(0.1),
		MinQty:      decimal.NewFromFloat(0.1),
		MinNotional: decimal.NewFromFloat(5.0),
		OnboardDate: matureDate,
	}
	filters := map[string]model.ExchangeFilter{
		"BTCUSDT": baseFilter,
		"ETHUSDT": baseFilter,
		"SOLUSDT": baseFilter,
	}
	volMap := map[string]float64{
		"BTCUSDT": 2_000_000_000,
		"ETHUSDT": 500_000_000,
		"SOLUSDT": 60_000_000,
	}
	bookMap := map[string]model.BookQuote{
		"BTCUSDT": {BestBid: 80000, BestAsk: 80010},
		"ETHUSDT": {BestBid: 2299.8, BestAsk: 2300.2},
		"SOLUSDT": {BestBid: 109.98, BestAsk: 110.02},
	}
	premMap := map[string]exchange.PremiumIndexQuote{
		"BTCUSDT": {MarkPrice: 80005, LastFundingRate: 0.0001},
		"ETHUSDT": {MarkPrice: 2300.0, LastFundingRate: 0.0001},
		"SOLUSDT": {MarkPrice: 110.0, LastFundingRate: 0.0001},
	}

	buildSeries := func(n int, dur time.Duration, lastOpen time.Time, startPx, stepPx, spikeLastDelta, quoteVol float64) []model.Candle {
		out := make([]model.Candle, n)
		for i := 0; i < n; i++ {
			openT := lastOpen.Add(time.Duration(i-(n-1)) * dur)
			px := startPx + float64(i)*stepPx
			if i == n-1 {
				px += spikeLastDelta
			}
			op := px - stepPx*0.2
			hi := max(op, px) + 1.0
			lo := min(op, px) - 1.0
			out[i] = model.Candle{
				OpenTime:        openT,
				CloseTime:       openT.Add(dur).Add(-time.Millisecond),
				Open:            op,
				High:            hi,
				Low:             lo,
				Close:           px,
				VolumeBase:      10000,
				QuoteVolumeUSDT: quoteVol,
			}
		}
		return out
	}

	// BTC 4h steady bull series; ETH 4h crosses EMA12 > EMA36 above EMA200; SOL 2h crosses EMA12 < EMA36 below EMA200
	btc4h := buildSeries(220, 4*time.Hour, bar4hOpen, 50000, 120, 400, 350_000_000)
	eth4h := func() []model.Candle {
		s := buildSeries(220, 4*time.Hour, bar4hOpen, 2000, 0.2, 0, 40_000_000)
		for i := 180; i < 218; i++ {
			s[i].Close = 1990
			s[i].Open = 1991
			s[i].High = 1995
			s[i].Low = 1985
		}
		s[218].Open = 1991
		s[218].High = 1996
		s[218].Low = 1989
		s[218].Close = 1995
		s[219].Open = 2000
		s[219].Low = 1998
		s[219].High = 2310
		s[219].Close = 2300
		return s
	}()
	sol2h := func() []model.Candle {
		s := buildSeries(220, 2*time.Hour, bar2hOpen, 125, -0.05, 0, 5_000_000)
		for i := 180; i < 205; i++ {
			s[i].Open = 114.1
			s[i].High = 114.3
			s[i].Low = 113.8
			s[i].Close = 114.0
		}
		for i := 205; i < 219; i++ {
			px := 114.0 + float64(i-204)*0.12
			s[i].Open = px - 0.1
			s[i].High = px + 0.3
			s[i].Low = px - 0.3
			s[i].Close = px
		}
		// Bar 219 breaks down below EMA36 while staying below EMA200 (~118) and SL < 8%
		s[219].Open = 115.5
		s[219].High = 115.6
		s[219].Low = 109.8
		s[219].Close = 110.0
		return s
	}()

	fetchFn := func(sym, interval string, limit int) []model.Candle {
		switch {
		case sym == "BTCUSDT" && interval == "4h":
			return btc4h
		case sym == "ETHUSDT" && interval == "4h":
			return eth4h
		case sym == "SOLUSDT" && interval == "2h":
			return sol2h
		case sym == "ETHUSDT" && interval == "2h":
			return buildSeries(220, 2*time.Hour, bar2hOpen, 2000, 1.0, 0, 20_000_000)
		default:
			return nil
		}
	}

	eng.evaluateDuoBarWithData(context.Background(), barEndUTC, filters, volMap, bookMap, premMap, fetchFn)

	if !eng.lastBTCRegimeValid || eng.lastBTCRegime != strategy.BTCRegimeBull {
		t.Fatalf("expected BULL BTC 4h regime, got %v valid=%v", eng.lastBTCRegime, eng.lastBTCRegimeValid)
	}
	if !eng.broker.HasActiveOrderOrPosition("ETHUSDT") {
		rows, _ := db.RawConn().Query(`SELECT symbol, side, strategy_id, decision, reject_reason_code, reject_sub_reason FROM signal_audit_log`)
		var logs []string
		if rows != nil {
			for rows.Next() {
				var sym, side, sid, dec, r, sr string
				_ = rows.Scan(&sym, &side, &sid, &dec, &r, &sr)
				logs = append(logs, sym+"/"+sid+":"+dec+"("+r+":"+sr+")")
			}
			_ = rows.Close()
		}
		t.Fatalf("expected ETHUSDT SLV2 4h Long position opened in DryRun; audits=%v", logs)
	}
	if !eng.broker.HasActiveOrderOrPosition("SOLUSDT") {
		rows, _ := db.RawConn().Query(`SELECT symbol, side, strategy_id, decision, reject_reason_code, reject_sub_reason FROM signal_audit_log`)
		var logs []string
		if rows != nil {
			for rows.Next() {
				var sym, side, sid, dec, r, sr string
				_ = rows.Scan(&sym, &side, &sid, &dec, &r, &sr)
				logs = append(logs, sym+"/"+sid+":"+dec+"("+r+":"+sr+")")
			}
			_ = rows.Close()
		}
		t.Fatalf("expected SOLUSDT SLV3 2h Short pending/position opened in DryRun; audits=%v", logs)
	}

	telem := eng.getTelemetry()
	if telem.MacroRegime != "BULL" || !telem.SLV2Enabled || !telem.SLV3Enabled || len(telem.ActivePods) != 2 {
		t.Fatalf("unexpected telemetry: %+v", telem)
	}
	diag := eng.getScanDiagnostics()
	if diag == nil || diag.SLV2Eligible != 1 || diag.SLV3Eligible != 2 {
		t.Fatalf("expected 1 SLV2 and 2 SLV3 eligible symbols, got %+v", diag)
	}
	coins := eng.getScannerCoins()
	if len(coins) != 2 {
		t.Fatalf("expected 2 coins in watchlist, got %d", len(coins))
	}
	if !slices.Contains(coins[0].Strategies, strategy.StrategyIDSLV2CTA4hLong) {
		t.Fatalf("expected top volume ETHUSDT to carry SLV2 strategy, got %+v", coins[0])
	}
	if telem.ScannerInterval != "15m" {
		t.Fatalf("expected compact ScannerInterval '15m', got %q", telem.ScannerInterval)
	}
	if diag.SelectedCount != 2 {
		t.Fatalf("expected SelectedCount=2, got %+v", diag)
	}

	// Subsequent 4h bar with transient BTCUSDT kline failure must preserve prior valid lastBTCRegime ("BULL")
	eng.evaluateDuoBarWithData(context.Background(), barEndUTC.Add(4*time.Hour), filters, volMap, bookMap, premMap, func(sym, interval string, limit int) []model.Candle {
		return nil
	})
	if telem2 := eng.getTelemetry(); telem2.MacroRegime != "BULL" {
		t.Fatalf("expected prior valid MacroRegime BULL preserved on transient fetch failure, got %q", telem2.MacroRegime)
	}

	// Serialized reconcileMarketStreams populates activeStates & lastStreamSymbols without races
	var wg sync.WaitGroup
	for i := 0; i < 4; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			eng.reconcileMarketStreams(context.Background(), "SOLUSDT", "ETHUSDT")
		}(i)
	}
	wg.Wait()
	eng.statesMu.RLock()
	streamSyms := slices.Clone(eng.lastStreamSymbols)
	eng.statesMu.RUnlock()
	if !slices.Contains(streamSyms, "BTCUSDT") || !slices.Contains(streamSyms, "ETHUSDT") || !slices.Contains(streamSyms, "SOLUSDT") {
		t.Fatalf("expected reconcileMarketStreams to track BTCUSDT, ETHUSDT, SOLUSDT, got %v", streamSyms)
	}

	// MaxEntriesPerCycle=1 must accept only 1 entry on the same multi-signal bar and log MAX_CYCLE_CAP_REACHED for the 2nd
	{
		dbCap, errCap := storage.OpenDB(":memory:")
		if errCap != nil {
			t.Fatal(errCap)
		}
		defer func() { _ = dbCap.Close() }()
		repoCap := storage.NewRepository(dbCap)
		dryCap := broker.NewDryRunBroker(decimal.NewFromFloat(1000.0), broker.DryRunConfig{
			MaxSlots:             cfg.MaxSlots,
			MaxDailyDrawdownPct:  cfg.MaxDailyDrawdown,
			AccountLeverage:      cfg.Leverage,
			TrailingEnabled:      true,
			TrailingDistanceATR:  2.8,
			LimitOrderTimeout:    4 * time.Hour,
			MaxHoldingDuration:   168 * time.Hour,
			StrategyExitProfiles: strategy.BuildDuoExitProfiles(&cfg),
		})
		defer dryCap.Close()
		evalCap := evalCfg
		evalCap.MaxEntriesPerCycle = 1
		engCap := &BotEngine{
			cfg:               &cfg,
			repo:              repoCap,
			broker:            dryCap,
			dryRunBroker:      dryCap,
			activeStates:      make(map[string]*model.SymbolState),
			slv2Set:           make(map[string]bool),
			slv3Set:           make(map[string]bool),
			duoQuoteCache:     make(map[string]duoCachedQuote),
			exchangeFilters:   make(map[string]model.ExchangeFilter),
			slv2CooldownExits: make(map[string]storage.RecentExitRecord),
			slv3CooldownExits: make(map[string]storage.RecentExitRecord),
			slGuard:           strategy.NewStoplossGuard(evalCap.StoplossGuard),
			candles2h:         make(map[string][]model.Candle),
			candles4h:         make(map[string][]model.Candle),
			evaluatorCfg:      evalCap,
			universeCfg:       scanner.FromAppConfig(&cfg),
		}
		engCap.evaluateDuoBarWithData(context.Background(), barEndUTC, filters, volMap, bookMap, premMap, fetchFn)
		if gotSlots := engCap.broker.GetActiveSlotCount(); gotSlots != 1 {
			t.Fatalf("expected exactly 1 active slot under MaxEntriesPerCycle=1, got %d", gotSlots)
		}
		var capRejects int
		_ = dbCap.RawConn().QueryRow(`SELECT COUNT(*) FROM signal_audit_log WHERE reject_reason_code = 'MAX_CYCLE_CAP_REACHED'`).Scan(&capRejects)
		if capRejects != 1 {
			t.Fatalf("expected 1 MAX_CYCLE_CAP_REACHED audit row, got %d", capRejects)
		}
	}
}

func TestBotEngine_IgnoreOrphanAndFailClosedLiveVerification(t *testing.T) {
	// 1. Live mode verification failure must fail closed (LIVE_SYMBOL_SETUP_FAILED) even if One-Way check fails
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusInternalServerError)
		_, _ = w.Write([]byte(`{"code":-1001,"msg":"internal error"}`))
	}))
	defer ts.Close()

	db, err := storage.OpenDB(":memory:")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	repo := storage.NewRepository(db)

	now := time.Now().UTC()
	barEndUTC := now.Truncate(4 * time.Hour)
	bar4hOpen := barEndUTC.Add(-4 * time.Hour)
	cfg := config.Config{
		Env: config.EnvMainnet, DryRun: false, Timeframe: "15m", ScannerInterval: 15 * time.Minute,
		MaxSlots: 6, MaxDailyDrawdown: -0.03, MaxSpreadPct: 0.15, Leverage: 8.0,
		RiskPerTradePct: decimal.NewFromFloat(0.015), MaxSlotMarginFrac: decimal.NewFromFloat(0.30),
		MaxMarginAvailFrac: decimal.NewFromFloat(0.90), SLATRMultiplier: 2.8,
		MinSLDistancePct: decimal.NewFromFloat(0.018), MaxSLDistancePct: 0.08,
		TrailingEnabled: true, ChandelierTrailing: true, TrailingDistanceATR: 2.8,
		OrphanPositionPolicy: "IGNORE",
		Duo: config.DuoStrategyConfig{
			MinListingAgeDays: 180,
			SLV2: config.DuoSleeveConfig{
				Enabled: true, TopN: 60, MinVolume24hUSDT: 100_000_000, MinER20: 0.20,
				EMAFast: 12, EMASlow: 36, EMATrend: 200, BlockBTC4hBear: true,
				SLATRMultiplier: 2.8, MinSLDistancePct: decimal.NewFromFloat(0.020), MaxSLDistancePct: 0.08,
				TrailingEnabled: true, ChandelierTrailing: true, TrailingDistanceATR: 2.8,
				MaxHoldingDuration: 168 * time.Hour, CooldownMinutes: 480, EntryOrderType: "MARKET", MaxLongFundingRate: 0.99,
			},
		},
	}
	live := broker.NewBinanceLiveBroker(broker.LiveBrokerConfig{
		MaxSlots: 6, MaxDailyDrawdownPct: -0.03, AccountLeverage: 8.0, MaxAccountStaleness: time.Minute,
	})
	defer live.Close()
	live.HandleAccountUpdate(decimal.NewFromFloat(1000), decimal.Zero, decimal.NewFromFloat(1000), nil, now)

	eng := &BotEngine{
		cfg: &cfg, client: exchange.NewClient(ts.URL, "k", "s"), broker: live, liveBroker: live, repo: repo,
		evaluatorCfg: strategy.FromAppConfig(cfg), universeCfg: scanner.FromAppConfig(&cfg),
		activeStates: make(map[string]*model.SymbolState), candles2h: make(map[string][]model.Candle), candles4h: make(map[string][]model.Candle),
		slv2CooldownExits: make(map[string]storage.RecentExitRecord), slv3CooldownExits: make(map[string]storage.RecentExitRecord),
	}
	matureDate := barEndUTC.AddDate(-1, 0, 0)
	f := model.ExchangeFilter{TickSize: decimal.NewFromFloat(0.01), StepSize: decimal.NewFromFloat(0.01), MinNotional: decimal.NewFromFloat(5), OnboardDate: matureDate}
	filters := map[string]model.ExchangeFilter{"BTCUSDT": f, "ETHUSDT": f}
	volMap := map[string]float64{"BTCUSDT": 5_000_000_000, "ETHUSDT": 300_000_000}
	bookMap := map[string]model.BookQuote{"BTCUSDT": {BestBid: 80000, BestAsk: 80001}, "ETHUSDT": {BestBid: 2300, BestAsk: 2300.2}}
	premMap := map[string]exchange.PremiumIndexQuote{"BTCUSDT": {MarkPrice: 80000}, "ETHUSDT": {MarkPrice: 2300}}

	mkSeries := func(n int, dur time.Duration, lastOpen time.Time, startPx, stepPx, quoteVol float64) []model.Candle {
		s := make([]model.Candle, n)
		for i := 0; i < n; i++ {
			opT := lastOpen.Add(time.Duration(i-(n-1)) * dur)
			px := startPx + float64(i)*stepPx
			op := px - stepPx*0.2
			hi := max(op, px) + 1.0
			lo := min(op, px) - 1.0
			s[i] = model.Candle{OpenTime: opT, CloseTime: opT.Add(dur).Add(-time.Millisecond), Open: op, High: hi, Low: lo, Close: px, VolumeBase: 10000, QuoteVolumeUSDT: quoteVol}
		}
		return s
	}
	btc4h := mkSeries(220, 4*time.Hour, bar4hOpen, 50000, 120, 350_000_000)
	eth4h := mkSeries(220, 4*time.Hour, bar4hOpen, 2000, 0.2, 60_000_000)
	for i := 180; i < 218; i++ {
		eth4h[i].Close = 1990
		eth4h[i].Open = 1991
		eth4h[i].High = 1995
		eth4h[i].Low = 1985
	}
	eth4h[218].Open = 1991
	eth4h[218].High = 1996
	eth4h[218].Low = 1989
	eth4h[218].Close = 1995
	eth4h[219].Open = 2000
	eth4h[219].Low = 1998
	eth4h[219].High = 2310
	eth4h[219].Close = 2300

	eng.evaluateDuoBarWithData(context.Background(), barEndUTC, filters, volMap, bookMap, premMap, func(sym, interval string, limit int) []model.Candle {
		if sym == "BTCUSDT" {
			return btc4h
		}
		if sym == "ETHUSDT" {
			return eth4h
		}
		return nil
	})
	var reason string
	_ = db.RawConn().QueryRow(`SELECT reject_reason_code FROM signal_audit_log WHERE symbol='ETHUSDT' LIMIT 1`).Scan(&reason)
	if reason != "LIVE_SYMBOL_SETUP_FAILED" {
		t.Fatalf("expected fail-closed LIVE_SYMBOL_SETUP_FAILED on verification failure, got %q", reason)
	}

	// 2. ORPHAN_POSITION_POLICY=IGNORE leaves unmanaged exchange position untouched (not restored, not closed)
	posTS := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/fapi/v2/account":
			_ = json.NewEncoder(w).Encode(map[string]any{"totalWalletBalance": "1000", "availableBalance": "1000", "totalUnrealizedProfit": "0", "positions": []any{}})
		case "/fapi/v2/positionRisk":
			_ = json.NewEncoder(w).Encode([]map[string]string{{"symbol": "DOGEUSDT", "positionAmt": "100", "entryPrice": "0.15"}})
		case "/fapi/v1/openOrders":
			_, _ = w.Write([]byte(`[]`))
		default:
			_, _ = w.Write([]byte(`[]`))
		}
	}))
	defer posTS.Close()

	live2 := broker.NewBinanceLiveBroker(broker.LiveBrokerConfig{MaxSlots: 6, MaxDailyDrawdownPct: -0.03, AccountLeverage: 8.0})
	defer live2.Close()
	eng2 := &BotEngine{
		cfg: &cfg, client: exchange.NewClient(posTS.URL, "k", "s"), broker: live2, liveBroker: live2, repo: repo,
		activeStates: make(map[string]*model.SymbolState),
	}
	eng2.reconcileLivePositionsAtBoot(context.Background(), repo)
	if live2.HasActiveOrderOrPosition("DOGEUSDT") {
		t.Fatalf("expected ORPHAN_POSITION_POLICY=IGNORE not to adopt DOGEUSDT into liveBroker")
	}
}

type mockCommissionClient struct {
	resp exchange.CommissionRateResponse
	err  error
}

func (m mockCommissionClient) GetCommissionRate(_ context.Context, _ string) (exchange.CommissionRateResponse, error) {
	return m.resp, m.err
}

func TestCheckExchangeCommissionPreflight(t *testing.T) {
	cfg := &config.Config{
		MakerFeeRate: decimal.RequireFromString("0.0002"),
		TakerFeeRate: decimal.RequireFromString("0.0005"),
	}
	matched, _, err := checkExchangeCommissionPreflight(context.Background(), mockCommissionClient{
		resp: exchange.CommissionRateResponse{
			Symbol:              "BTCUSDT",
			MakerCommissionRate: decimal.RequireFromString("0.0002"),
			TakerCommissionRate: decimal.RequireFromString("0.0005"),
		},
	}, cfg, "BTCUSDT")
	if err != nil || !matched {
		t.Fatalf("expected exact VIP0 commission match, got matched=%v err=%v", matched, err)
	}

	matchedDiff, _, errDiff := checkExchangeCommissionPreflight(context.Background(), mockCommissionClient{
		resp: exchange.CommissionRateResponse{
			Symbol:              "BTCUSDT",
			MakerCommissionRate: decimal.RequireFromString("0.00018"),
			TakerCommissionRate: decimal.RequireFromString("0.00045"),
		},
	}, cfg, "BTCUSDT")
	if errDiff != nil || matchedDiff {
		t.Fatalf("expected commission mismatch flagged without error, got matched=%v err=%v", matchedDiff, errDiff)
	}
}

type mockPosRiskClient struct {
	risks []exchange.PositionRiskResponse
}

func (m mockPosRiskClient) GetPositionRisk(_ context.Context, _ string) ([]exchange.PositionRiskResponse, error) {
	return m.risks, nil
}

func TestAuditLiveLiquidationMargins(t *testing.T) {
	live := broker.NewBinanceLiveBroker(broker.LiveBrokerConfig{
		MaxSlots:            6,
		MaxDailyDrawdownPct: -0.03,
		AccountLeverage:     8.0,
	})
	defer live.Close()
	live.RestoreOpenPosition(&broker.LiveOpenPosition{
		Symbol: "BTCUSDT", Side: model.SideLong, StrategyID: "SLV2_CTA4H_L_100M",
		Qty: decimal.NewFromFloat(0.01), ProtectedQty: decimal.NewFromFloat(0.01),
		EntryPrice: decimal.NewFromFloat(100000), SLPrice: decimal.NewFromFloat(95000), InitialSLPrice: decimal.NewFromFloat(95000),
		ATRAtEntry: decimal.NewFromFloat(1500),
	})
	// Safe: SL 95000 > Liq 88000
	if viol := auditLiveLiquidationMargins(context.Background(), mockPosRiskClient{
		risks: []exchange.PositionRiskResponse{{Symbol: "BTCUSDT", LiquidationPrice: decimal.NewFromFloat(88000)}},
	}, live); viol != 0 {
		t.Fatalf("expected 0 liquidation violations, got %d", viol)
	}
	// Unsafe: SL 95000 < Liq 96000
	if viol := auditLiveLiquidationMargins(context.Background(), mockPosRiskClient{
		risks: []exchange.PositionRiskResponse{{Symbol: "BTCUSDT", LiquidationPrice: decimal.NewFromFloat(96000)}},
	}, live); viol != 1 {
		t.Fatalf("expected 1 liquidation violation, got %d", viol)
	}
}

func TestBotEngine_FundingIntervalHoursLookup(t *testing.T) {
	eng := &BotEngine{
		fundingIntervals: map[string]float64{
			"SOLUSDT":  4.0,
			"DOGEUSDT": 1.0,
		},
	}
	if got := eng.getFundingIntervalHours("SOLUSDT"); got != 4.0 {
		t.Fatalf("expected 4h interval for SOLUSDT, got %v", got)
	}
	if got := eng.getFundingIntervalHours("DOGEUSDT"); got != 1.0 {
		t.Fatalf("expected 1h interval for DOGEUSDT, got %v", got)
	}
	if got := eng.getFundingIntervalHours("BTCUSDT"); got != 8.0 {
		t.Fatalf("expected default 8h interval for BTCUSDT, got %v", got)
	}
}

func TestSLV5_ColdBootOddHourHydrationAndStandbyGate(t *testing.T) {
	cfg, err := config.LoadConfigFile("")
	if err != nil {
		t.Fatal(err)
	}
	cfg.DryRun = true
	cfg.Duo.SLV2.Enabled = false
	cfg.Duo.SLV3.Enabled = false
	cfg.Duo.SLV4.Enabled = false
	cfg.Duo.SLV5.Enabled = true
	cfg.Duo.SLV5.TopN = 0
	cfg.Duo.SLV5.MinVolume24hUSDT = 0
	cfg.Duo.SLV5.StandbyMaxBaseSlots = 1
	cfg.Duo.SLV5.StandbyMinIdle = 18 * time.Hour
	cfg.Duo.SLV5.StandbyMaxOwnSlots = 1
	cfg.MaxSlots = 6

	now := time.Now().UTC()
	barEndUTC := now.Truncate(time.Hour)
	if barEndUTC.Hour()%4 == 0 {
		barEndUTC = barEndUTC.Add(-time.Hour) // Force an odd/non-4h UTC hour!
	}
	latest4hEnd := barEndUTC.Truncate(4 * time.Hour)

	db, err := storage.OpenDB(":memory:")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	repo := storage.NewRepository(db)

	dry := broker.NewDryRunBroker(decimal.NewFromInt(1000), broker.DryRunConfig{
		MaxSlots: cfg.MaxSlots, MaxDailyDrawdownPct: cfg.MaxDailyDrawdown, AccountLeverage: cfg.Leverage,
		TrailingEnabled: true, ChandelierTrailing: true, TrailingDistanceATR: 2.8,
		MaxHoldingDuration: 48 * time.Hour, StrategyExitProfiles: strategy.BuildDuoExitProfiles(cfg),
	})
	defer dry.Close()

	// Build BTC 4h (220 bars, CHOP), SOL/ADA 4h downtrend (80 bars), and SOL/ADA 1h pullback breakdown (220 bars).
	btc4h := make([]model.Candle, 220)
	for i := range btc4h {
		openT := latest4hEnd.Add(time.Duration(i-220) * 4 * time.Hour)
		btc4h[i] = model.Candle{
			OpenTime: openT, CloseTime: openT.Add(4*time.Hour - time.Millisecond),
			Open: 60000, High: 60100, Low: 59900, Close: 60000, QuoteVolumeUSDT: 5e8,
		}
	}
	down4h := make([]model.Candle, 80)
	for i := range down4h {
		px := 200.0 - float64(i)*1.2
		openT := latest4hEnd.Add(time.Duration(i-80) * 4 * time.Hour)
		down4h[i] = model.Candle{
			OpenTime: openT, CloseTime: openT.Add(4*time.Hour - time.Millisecond),
			Open: px + 0.5, High: px + 1.0, Low: px - 1.0, Close: px, QuoteVolumeUSDT: 4e7,
		}
	}
	makeDown1h := func() []model.Candle {
		c1 := make([]model.Candle, 220)
		for i := 0; i < 216; i++ {
			px := 150.0 - float64(i)*0.25
			openT := barEndUTC.Add(time.Duration(i-220) * time.Hour)
			c1[i] = model.Candle{
				OpenTime: openT, CloseTime: openT.Add(time.Hour - time.Millisecond),
				Open: px + 0.3, High: px + 0.6, Low: px - 0.6, Close: px, QuoteVolumeUSDT: 2e6,
			}
		}
		lastClosed := c1[215].Close
		// 3 pullback bars bouncing above mild high/close near EMA20, staying below EMA50.
		for j := 0; j < 3; j++ {
			idx := 216 + j
			px := lastClosed + 0.5*float64(j+1)
			openT := barEndUTC.Add(time.Duration(idx-220) * time.Hour)
			c1[idx] = model.Candle{
				OpenTime: openT, CloseTime: openT.Add(time.Hour - time.Millisecond),
				Open: px - 0.1, High: px + 3.0, Low: px - 0.2, Close: px, QuoteVolumeUSDT: 2.2e6,
			}
		}
		// Trigger red bar breaking prior low with RVOL >= 1.1.
		openT := barEndUTC.Add(-time.Hour)
		trigC := c1[218].Low - 0.8
		c1[219] = model.Candle{
			OpenTime: openT, CloseTime: openT.Add(time.Hour - time.Millisecond),
			Open: c1[218].Close, High: c1[218].Close + 0.2, Low: trigC - 0.2, Close: trigC, QuoteVolumeUSDT: 5e6,
		}
		return c1
	}
	oneHMap := map[string][]model.Candle{"SOLUSDT": makeDown1h(), "ADAUSDT": makeDown1h()}

	fetchFn := func(sym, interval string, limit int) []model.Candle {
		switch interval {
		case "4h":
			if sym == BenchmarkSymbol {
				return btc4h
			}
			return down4h
		case "1h":
			return oneHMap[sym]
		}
		return nil
	}

	mature := now.AddDate(-1, 0, 0)
	ef := model.ExchangeFilter{TickSize: decimal.NewFromFloat(0.01), StepSize: decimal.NewFromFloat(0.01), MinQty: decimal.NewFromFloat(0.01), MinNotional: decimal.NewFromFloat(5), OnboardDate: mature}
	filters := map[string]model.ExchangeFilter{"BTCUSDT": ef, "SOLUSDT": ef, "ADAUSDT": ef}
	volMap := map[string]float64{"BTCUSDT": 5e9, "SOLUSDT": 8e7, "ADAUSDT": 6e7}
	bookMap := map[string]model.BookQuote{
		"BTCUSDT": {BestBid: 59995, BestAsk: 60005},
		"SOLUSDT": {BestBid: 95.0, BestAsk: 95.05},
		"ADAUSDT": {BestBid: 95.0, BestAsk: 95.05},
	}
	premMap := map[string]exchange.PremiumIndexQuote{
		"BTCUSDT": {MarkPrice: 60000, LastFundingRate: 0.0001},
		"SOLUSDT": {MarkPrice: 95.02, LastFundingRate: 0.0001},
		"ADAUSDT": {MarkPrice: 95.02, LastFundingRate: 0.0001},
	}

	evalCfg := strategy.FromAppConfig(*cfg)
	eng := &BotEngine{
		cfg: cfg, repo: repo, broker: dry, dryRunBroker: dry,
		activeStates: make(map[string]*model.SymbolState), slv2Set: make(map[string]bool),
		slv3Set: make(map[string]bool), slv4Set: make(map[string]bool), slv5Set: make(map[string]bool),
		duoQuoteCache: make(map[string]duoCachedQuote), exchangeFilters: filters,
		slv2CooldownExits: make(map[string]storage.RecentExitRecord), slv3CooldownExits: make(map[string]storage.RecentExitRecord),
		slv4CooldownExits: make(map[string]storage.RecentExitRecord), slv5CooldownExits: make(map[string]storage.RecentExitRecord),
		slGuard:   strategy.NewStoplossGuard(evalCfg.StoplossGuard),
		candles1h: make(map[string][]model.Candle), candles2h: make(map[string][]model.Candle), candles4h: make(map[string][]model.Candle),
		evaluatorCfg: evalCfg, universeCfg: scanner.FromAppConfig(cfg),
		lastBaseEntryTime: now.Add(-6 * time.Hour), // Recent base entry (< 18h) must gate SLV5!
	}

	eng.evaluateDuoBarWithData(context.Background(), barEndUTC, filters, volMap, bookMap, premMap, fetchFn)
	if slots := eng.broker.GetActiveSlotCount(); slots != 0 {
		t.Fatalf("expected SLV5 gated when lastBaseEntryTime is 6h ago (<18h), got slots=%d", slots)
	}

	// Now advance idle beyond 18h -> cold-boot odd hour must auto-hydrate BTC+symbols 4h klines and open exactly 1 SLV5 position!
	eng.lastBaseEntryMu.Lock()
	eng.lastBaseEntryTime = now.Add(-20 * time.Hour)
	eng.lastBaseEntryMu.Unlock()
	eng.evaluateDuoBarWithData(context.Background(), barEndUTC, filters, volMap, bookMap, premMap, fetchFn)
	if !eng.lastBTCRegimeValid {
		t.Fatalf("expected cold-boot odd hour to auto-hydrate BTC 4h regime")
	}
	pos := eng.broker.GetActivePositions()
	if len(pos) != 1 || pos[0].StrategyID != strategy.StrategyIDSLV5Pullback1hShort {
		t.Fatalf("expected exactly 1 SLV5 position (OwnCap=1), got %+v", pos)
	}
	if telem := eng.getTelemetry(); !telem.SLV5Enabled || telem.SLV5Count != 2 {
		t.Fatalf("expected SLV5 telemetry enabled with count=2, got %+v", telem)
	}
	if diag := eng.getScanDiagnostics(); diag == nil || diag.SLV5Eligible != 2 {
		t.Fatalf("expected SLV5Eligible=2 in diagnostics, got %+v", diag)
	}

	// Adversarial Check A: Cached stale 4h bars on SLV5 symbol when odd-hour 4h fetch fails must reject with STALE_4H_CANDLE!
	nextHour := barEndUTC.Add(time.Hour)
	if nextHour.Hour()%4 == 0 {
		nextHour = nextHour.Add(time.Hour)
	}
	stale4hBars := down4h[:65] // Ends days earlier than latest4hEnd of nextHour
	eng.barMu.Lock()
	eng.candles4h["ADAUSDT"] = slices.Clone(stale4hBars)
	eng.candles4h[BenchmarkSymbol] = slices.Clone(btc4h)
	eng.barMu.Unlock()
	eng.evaluateDuoBarWithData(context.Background(), nextHour, filters, volMap, bookMap, premMap, func(sym, interval string, limit int) []model.Candle {
		if interval == "1h" && sym == "ADAUSDT" {
			c1 := makeDown1h()
			for i := range c1 {
				openT := nextHour.Add(time.Duration(i-len(c1)) * time.Hour)
				c1[i].OpenTime = openT
				c1[i].CloseTime = openT.Add(time.Hour - time.Millisecond)
			}
			return c1
		}
		return nil // fail 4h refresh for ADAUSDT & BTC
	})
	var adaRejReason string
	_ = db.RawConn().QueryRow(`SELECT reject_reason_code FROM signal_audit_log WHERE symbol = 'ADAUSDT' ORDER BY id DESC LIMIT 1`).Scan(&adaRejReason)
	if adaRejReason != "STALE_4H_CANDLE" {
		t.Fatalf("expected ADAUSDT with stale cached 4h bars and failed refresh to reject STALE_4H_CANDLE, got %q", adaRejReason)
	}

	// Adversarial Check B: hydrateLastBaseEntryTime must ignore UNKNOWN active positions (orphan DB-less boot restore).
	unknownMock := &mockLastBaseBroker{
		positions: []broker.ActivePositionDTO{{
			Symbol:      "ORPHANUSDT",
			StrategyID:  "UNKNOWN",
			OpenTimeUTC: nextHour.Format(time.RFC3339Nano),
		}},
	}
	eng2 := &BotEngine{
		cfg: cfg, broker: unknownMock, lastBaseEntryTime: nextHour.Add(-30 * time.Hour),
	}
	eng2.hydrateLastBaseEntryTime(context.Background(), repo, "DRY_RUN")
	if eng2.lastBaseEntryTime.After(nextHour.Add(-25 * time.Hour)) {
		t.Fatalf("expected UNKNOWN orphan position NOT to overwrite lastBaseEntryTime, got %v", eng2.lastBaseEntryTime)
	}

	// Adversarial Check C: Concurrent BTC 4h telemetry update vs evaluation & stale bar open rejection.
	staleBTCEnd := latest4hEnd.Add(4 * time.Hour)
	oddAfterStale4h := staleBTCEnd.Add(time.Hour)
	eng3 := &BotEngine{
		cfg: cfg, repo: repo, broker: broker.NewDryRunBroker(decimal.NewFromInt(200), broker.DryRunConfig{MaxSlots: 6, AccountLeverage: 8}),
		activeStates: make(map[string]*model.SymbolState), duoQuoteCache: make(map[string]duoCachedQuote),
		exchangeFilters: filters, slv5CooldownExits: make(map[string]storage.RecentExitRecord),
		evaluatorCfg: evalCfg, universeCfg: scanner.FromAppConfig(cfg),
		candles1h: make(map[string][]model.Candle), candles2h: make(map[string][]model.Candle),
		candles4h: map[string][]model.Candle{
			BenchmarkSymbol: slices.Clone(btc4h),
			"ADAUSDT":       slices.Clone(down4h),
		},
		lastBTCRegime: strategy.BTCRegimeChop, lastBTCRegimeValid: true, lastBTCRegimeBarOpen: btc4h[len(btc4h)-1].OpenTime,
		lastBaseEntryTime: oddAfterStale4h.Add(-24 * time.Hour),
	}
	defer eng3.broker.(*broker.DryRunBroker).Close()
	// Simulate BTC regime bar being older than oddAfterStale4h's expectedBTC4hOpen while fetch fails -> SLV5 must see BTC_4H_REGIME_UNAVAILABLE (not poisoned stale regime)
	eng3.evaluateDuoBarWithData(context.Background(), oddAfterStale4h, filters, volMap, bookMap, premMap, func(sym, interval string, limit int) []model.Candle {
		if interval == "1h" && sym == "ADAUSDT" {
			c1 := makeDown1h()
			for i := range c1 {
				openT := oddAfterStale4h.Add(time.Duration(i-len(c1)) * time.Hour)
				c1[i].OpenTime = openT
				c1[i].CloseTime = openT.Add(time.Hour - time.Millisecond)
			}
			return c1
		}
		if interval == "4h" && sym == "ADAUSDT" {
			d4 := make([]model.Candle, len(down4h))
			copy(d4, down4h)
			for i := range d4 {
				openT := staleBTCEnd.Add(time.Duration(i-len(d4)) * 4 * time.Hour)
				d4[i].OpenTime = openT
				d4[i].CloseTime = openT.Add(4*time.Hour - time.Millisecond)
			}
			return d4
		}
		return nil // fail BTC 4h fetch
	})
	var btcRej string
	_ = db.RawConn().QueryRow(`SELECT reject_reason_code FROM signal_audit_log WHERE symbol = 'ADAUSDT' ORDER BY id DESC LIMIT 1`).Scan(&btcRej)
	if btcRej != "BTC_4H_REGIME_UNAVAILABLE" {
		t.Fatalf("expected stale BTC 4h bar open to block with BTC_4H_REGIME_UNAVAILABLE instead of sticky poisoning, got %q", btcRej)
	}
	if telem := eng3.getTelemetry(); telem.MacroRegime != "CHOP" {
		t.Fatalf("expected telemetry MacroRegime CHOP preserved during transient BTC failure, got %q", telem.MacroRegime)
	}
}

type mockLastBaseBroker struct {
	broker.ExecutionBroker
	positions []broker.ActivePositionDTO
}

func (m *mockLastBaseBroker) GetActivePositions() []broker.ActivePositionDTO { return m.positions }

func TestBotEngine_StreamRestartUsesRootCtxInsteadOfCycleTimeout(t *testing.T) {
	rootCtx, rootCancel := context.WithCancel(context.Background())
	defer rootCancel()

	eng := &BotEngine{
		cfg: &config.Config{
			DryRun:      true,
			WSPublicURL: "ws://127.0.0.1:1/public",
			WSMarketURL: "ws://127.0.0.1:1/market",
		},
		rootCtx:         rootCtx,
		activeStates:    make(map[string]*model.SymbolState),
		exchangeFilters: make(map[string]model.ExchangeFilter),
	}

	// Simulate 90s cycleCtx being canceled immediately once evaluateDuoCycle returns.
	cycleCtx, cycleCancel := context.WithTimeout(rootCtx, 40*time.Millisecond)
	eng.reconcileMarketStreams(cycleCtx, "SOLUSDT")
	cycleCancel()
	time.Sleep(60 * time.Millisecond)

	eng.streamMu.Lock()
	sCtx := eng.streamCtx
	eng.streamMu.Unlock()
	if sCtx == nil || sCtx.Err() != nil {
		t.Fatalf("expected restarted streamCtx to stay alive via rootCtx after cycleCtx canceled, got sCtx=%v err=%v", sCtx, func() error {
			if sCtx == nil {
				return nil
			}
			return sCtx.Err()
		}())
	}

	// Simulate unexpected streamCtx death and verify next reconcile bypasses unchanged=true and recreates a live stream.
	eng.streamMu.Lock()
	prevCancel := eng.streamCancel
	eng.streamMu.Unlock()
	prevCancel()
	eng.streamWg.Wait()

	eng.reconcileMarketStreams(rootCtx, "SOLUSDT")
	eng.streamMu.Lock()
	sCtx2 := eng.streamCtx
	eng.streamMu.Unlock()
	if sCtx2 == nil || sCtx2 == sCtx || sCtx2.Err() != nil {
		t.Fatalf("expected reconcileMarketStreams to recreate dead stream even with unchanged symbols")
	}

	rootCancel()
	eng.streamWg.Wait()

	// Without explicit rootCtx, a deadline-bounded opCtx still must NOT tie stream lifetime to the short deadline.
	eng2 := &BotEngine{
		cfg: &config.Config{
			DryRun:      true,
			WSPublicURL: "ws://127.0.0.1:1/public",
			WSMarketURL: "ws://127.0.0.1:1/market",
		},
		activeStates:    make(map[string]*model.SymbolState),
		exchangeFilters: make(map[string]model.ExchangeFilter),
	}
	shortOpCtx, shortCancel := context.WithTimeout(context.Background(), 30*time.Millisecond)
	eng2.reconcileMarketStreams(shortOpCtx, "BTCUSDT")
	shortCancel()
	eng2.streamMu.Lock()
	sCtx3 := eng2.streamCtx
	cancel3 := eng2.streamCancel
	eng2.streamMu.Unlock()
	if sCtx3 == nil || sCtx3.Err() != nil {
		t.Fatalf("expected fallback context without rootCtx to decouple from timed cycleCtx, err=%v", sCtx3)
	}
	if cancel3 != nil {
		cancel3()
	}
	eng2.streamWg.Wait()
}

func TestBotEngine_UnfilledSLV3LimitDoesNotLockSLV5(t *testing.T) {
	dry := broker.NewDryRunBroker(decimal.NewFromFloat(1000), broker.DryRunConfig{
		MaxSlots:        6,
		AccountLeverage: 8,
		EntryOrderType:  "LIMIT",
	})
	defer dry.Close()

	// Submit SLV3 LIMIT (pending, unfilled): GetLastBaseEntryFillTime must stay zero!
	now := time.Now().UTC().Truncate(time.Hour)
	ok, err := dry.SubmitLimitEntry(model.OrderIntent{
		ClientOrderID:  "SLV3_PEND_1",
		Symbol:         "SOLUSDT",
		Side:           model.SideShort,
		StrategyID:     strategy.StrategyIDSLV3Trend2hShort,
		EntryOrderType: "LIMIT",
		Qty:            decimal.NewFromFloat(1),
		LimitPrice:     decimal.NewFromFloat(105),
		SLPrice:        decimal.NewFromFloat(115),
		CreatedAt:      now,
		LimitTTL:       4 * time.Hour,
	})
	if !ok || err != nil {
		t.Fatalf("expected pending SLV3 limit submit ok, got ok=%v err=%v", ok, err)
	}
	if fillT := dry.GetLastBaseEntryFillTime(); !fillT.IsZero() {
		t.Fatalf("expected unfilled pending SLV3 limit NOT to set LastBaseEntryFillTime, got %v", fillT)
	}

	// Simulate fill on SLV3 LIMIT chunk -> stamps LastBaseEntryFillTime cleanly
	fillAt := now.Add(15 * time.Minute)
	dry.OnRealtimeTick("SOLUSDT", 104.9, 105.0, 105.0, 105.0, 5.0, false, fillAt)
	if fillT := dry.GetLastBaseEntryFillTime(); !fillT.Equal(fillAt) {
		t.Fatalf("expected filled SLV3 limit to set LastBaseEntryFillTime=%v, got %v", fillAt, fillT)
	}
}

func TestStorageModeFromConfig_IsolatesTestnetVsMainnet(t *testing.T) {
	if got := storageModeFromConfig(&config.Config{DryRun: true, Env: config.EnvMainnet}); got != "DRY_RUN" {
		t.Fatalf("expected DRY_RUN, got %s", got)
	}
	if got := storageModeFromConfig(&config.Config{DryRun: false, Env: config.EnvTestnet}); got != "LIVE_TESTNET" {
		t.Fatalf("expected LIVE_TESTNET, got %s", got)
	}
	if got := storageModeFromConfig(&config.Config{DryRun: false, Env: config.EnvMainnet}); got != "LIVE" {
		t.Fatalf("expected LIVE for mainnet, got %s", got)
	}
}

func makeSLV4TestEngine(t *testing.T, equity float64) (*BotEngine, *storage.DB, time.Time, map[string]model.ExchangeFilter, map[string]float64, map[string]model.BookQuote, map[string]exchange.PremiumIndexQuote, func(sym, interval string, limit int) []model.Candle, float64) {
	t.Helper()
	db, err := storage.OpenDB(":memory:")
	if err != nil {
		t.Fatalf("OpenDB failed: %v", err)
	}
	repo := storage.NewRepository(db)

	barEndUTC := time.Date(2026, 12, 11, 8, 0, 0, 0, time.UTC)
	bar4hOpen := barEndUTC.Add(-4 * time.Hour)

	cfg := config.Config{
		Env:                 config.EnvTestnet,
		DryRun:              true,
		Timeframe:           "15m",
		ScannerInterval:     15 * time.Minute,
		MaxSlots:            6,
		MaxDailyDrawdown:    -0.10,
		MaxSpreadPct:        0.25,
		Leverage:            8.0,
		InitialEquity:       decimal.NewFromFloat(equity),
		RiskPerTradePct:     decimal.NewFromFloat(0.01),
		MaxSlotMarginFrac:   decimal.NewFromFloat(0.50),
		MaxMarginAvailFrac:  decimal.NewFromFloat(0.90),
		MakerFeeRate:        decimal.NewFromFloat(0.0002),
		TakerFeeRate:        decimal.NewFromFloat(0.0005),
		SlippageRate:        decimal.NewFromFloat(0.0002),
		EntryOrderType:      "MARKET",
		LimitOrderTimeout:   4 * time.Hour,
		MaxHoldingDuration:  168 * time.Hour,
		SLATRMultiplier:     2.8,
		MinSLDistancePct:    decimal.NewFromFloat(0.02),
		MaxSLDistancePct:    0.08,
		TrailingEnabled:     true,
		ChandelierTrailing:  true,
		TrailingDistanceATR: 2.8,
		DeductPendingMargin: true,
		Duo: config.DuoStrategyConfig{
			MinListingAgeDays: 30,
			SLV2:              config.DuoSleeveConfig{Enabled: false},
			SLV3:              config.DuoSleeveConfig{Enabled: false},
			SLV4: config.DuoSleeveConfig{
				Enabled:            true,
				TopN:               60,
				MinVolume24hUSDT:   25_000_000,
				MinRVOL20:          1.2,
				EMATrend:           50,
				HighLookback:       20,
				MaxLongFundingRate: -0.0001,
				SLATRMultiplier:    2.8,
				MinSLDistancePct:   decimal.NewFromFloat(0.02),
				MaxSLDistancePct:   0.08,
				RiskScale:          0.5,
				EntryOrderType:     "MARKET",
			},
			SLV5: config.DuoSleeveConfig{Enabled: false},
		},
	}
	evalCfg := strategy.FromAppConfig(cfg)
	dry := broker.NewDryRunBroker(decimal.NewFromFloat(equity), broker.DryRunConfig{
		MaxSlots:             cfg.MaxSlots,
		MaxDailyDrawdownPct:  cfg.MaxDailyDrawdown,
		AccountLeverage:      cfg.Leverage,
		TrailingEnabled:      true,
		TrailingDistanceATR:  2.8,
		MaxHoldingDuration:   168 * time.Hour,
		StrategyExitProfiles: strategy.BuildDuoExitProfiles(&cfg),
	})

	eng := &BotEngine{
		cfg:                 &cfg,
		repo:                repo,
		broker:              dry,
		dryRunBroker:        dry,
		activeStates:        make(map[string]*model.SymbolState),
		duoQuoteCache:       make(map[string]duoCachedQuote),
		exchangeFilters:     make(map[string]model.ExchangeFilter),
		slv4CooldownExits:   make(map[string]storage.RecentExitRecord),
		slGuard:             strategy.NewStoplossGuard(evalCfg.StoplossGuard),
		candles1h:           make(map[string][]model.Candle),
		candles2h:           make(map[string][]model.Candle),
		candles4h:           make(map[string][]model.Candle),
		settledFundingCache: make(map[string]exchange.SettledFundingRate),
		evaluatorCfg:        evalCfg,
		universeCfg:         scanner.FromAppConfig(&cfg),
	}

	matureDate := barEndUTC.AddDate(-1, 0, 0)
	baseFilter := model.ExchangeFilter{
		TickSize:    decimal.NewFromFloat(0.0001),
		StepSize:    decimal.NewFromFloat(0.1),
		MinQty:      decimal.NewFromFloat(0.1),
		MinNotional: decimal.NewFromFloat(5.0),
		OnboardDate: matureDate,
	}
	filters := map[string]model.ExchangeFilter{
		"BTCUSDT":  baseFilter,
		"ALLOUSDT": baseFilter,
	}
	volMap := map[string]float64{
		"BTCUSDT":  2_000_000_000,
		"ALLOUSDT": 80_000_000,
	}
	bookMap := map[string]model.BookQuote{
		"BTCUSDT":  {BestBid: 80000, BestAsk: 80010},
		"ALLOUSDT": {BestBid: 109.98, BestAsk: 110.02},
	}
	premMap := map[string]exchange.PremiumIndexQuote{
		"BTCUSDT":  {MarkPrice: 80005, LastFundingRate: 0.0001},
		"ALLOUSDT": {MarkPrice: 110.0, LastFundingRate: -0.000471},
	}

	buildBreakout4h := func(wickHalf float64, volLast float64) []model.Candle {
		out := make([]model.Candle, 220)
		for i := 0; i < 220; i++ {
			openT := bar4hOpen.Add(time.Duration(i-219) * 4 * time.Hour)
			px := 100.0 + float64(i)*0.02
			qv := 5_000_000.0
			if i >= 198 && i < 219 {
				px = 104.0
			}
			op := px
			if i == 219 {
				px = 110.0
				op = 104.2
				qv = volLast
			}
			hi := max(op, px) + wickHalf
			lo := min(op, px) - wickHalf
			out[i] = model.Candle{
				OpenTime:        openT,
				CloseTime:       openT.Add(4*time.Hour - time.Millisecond),
				Open:            op,
				High:            hi,
				Low:             lo,
				Close:           px,
				VolumeBase:      10000,
				QuoteVolumeUSDT: qv,
			}
		}
		return out
	}

	btc4h := buildBreakout4h(10.0, 500_000_000)
	alloLowATR := buildBreakout4h(0.4, 25_000_000) // ~1.0% SL -> passes 8% guard
	fetchFn := func(sym, interval string, limit int) []model.Candle {
		if interval != "4h" {
			return nil
		}
		if sym == "BTCUSDT" {
			return btc4h
		}
		if sym == "ALLOUSDT" {
			return alloLowATR
		}
		return nil
	}
	return eng, db, barEndUTC, filters, volMap, bookMap, premMap, fetchFn, 2.8
}

func TestEvaluateDuoBar_SLV4SettledFundingParity(t *testing.T) {
	// 1. ALLOUSDT scenario: predictive LastFundingRate=-0.000471 vs settled +0.000050 -> REJECT!
	eng, db, barEndUTC, filters, volMap, bookMap, premMap, fetchFn, _ := makeSLV4TestEngine(t, 1000.0)
	defer func() {
		eng.dryRunBroker.Close()
		_ = db.Close()
	}()
	eng.fetchSettledFundingFn = func(ctx context.Context, symbol string, bEnd time.Time) (exchange.SettledFundingRate, bool, error) {
		return exchange.SettledFundingRate{
			Symbol:        symbol,
			FundingTime:   bEnd.Add(-4 * time.Hour),
			FundingRate:   0.000050,
			IntervalHours: 8.0,
		}, true, nil
	}
	eng.evaluateDuoBarWithData(context.Background(), barEndUTC, filters, volMap, bookMap, premMap, fetchFn)
	if eng.broker.HasActiveOrderOrPosition("ALLOUSDT") {
		t.Fatalf("expected ALLOUSDT rejected when settled funding is +0.000050 despite predictive -0.000471")
	}
	var rejReason string
	var loggedFR float64
	_ = db.RawConn().QueryRow(`SELECT reject_reason_code, funding_rate FROM signal_audit_log WHERE symbol='ALLOUSDT' ORDER BY id DESC LIMIT 1`).Scan(&rejReason, &loggedFR)
	if rejReason != "SLV4_FUNDING_NOT_NEGATIVE_ENOUGH" || loggedFR != 0.000050 {
		t.Fatalf("expected SLV4_FUNDING_NOT_NEGATIVE_ENOUGH with settled fr=0.000050, got %s fr=%v", rejReason, loggedFR)
	}

	// 1b. Post-close boundary timestamp (+2ms after barEndUTC) must be excluded (fail-closed STALE_FUNDING_FEED).
	engBound, dbBound, barEndB, filtersB, volB, bookB, premB, fetchB, _ := makeSLV4TestEngine(t, 1000.0)
	defer func() {
		engBound.dryRunBroker.Close()
		_ = dbBound.Close()
	}()
	engBound.fetchSettledFundingFn = func(ctx context.Context, symbol string, bEnd time.Time) (exchange.SettledFundingRate, bool, error) {
		return exchange.SettledFundingRate{
			Symbol:        symbol,
			FundingTime:   bEnd.Add(2 * time.Millisecond),
			FundingRate:   -0.00023553,
			IntervalHours: 4.0,
		}, true, nil
	}
	engBound.evaluateDuoBarWithData(context.Background(), barEndB, filtersB, volB, bookB, premB, fetchB)
	var rejBound string
	_ = dbBound.RawConn().QueryRow(`SELECT reject_reason_code FROM signal_audit_log WHERE symbol='ALLOUSDT' ORDER BY id DESC LIMIT 1`).Scan(&rejBound)
	if rejBound != "STALE_FUNDING_FEED" {
		t.Fatalf("expected boundary +2ms settlement excluded -> STALE_FUNDING_FEED, got %q", rejBound)
	}

	// 2. Settled funding negative (-0.0003 on 8h interval) even when predictive is +0.0001 -> APPROVE!
	eng2, db2, barEnd2, filters2, vol2, book2, prem2, fetch2, _ := makeSLV4TestEngine(t, 1000.0)
	defer func() {
		eng2.dryRunBroker.Close()
		_ = db2.Close()
	}()
	prem2["ALLOUSDT"] = exchange.PremiumIndexQuote{MarkPrice: 110.0, LastFundingRate: 0.0001}
	var fetchCalls int
	eng2.fetchSettledFundingFn = func(ctx context.Context, symbol string, bEnd time.Time) (exchange.SettledFundingRate, bool, error) {
		fetchCalls++
		return exchange.SettledFundingRate{
			Symbol:        symbol,
			FundingTime:   bEnd.Add(-4 * time.Hour), // 04:00 UTC on 8h interval -> next settlement at 12:00 UTC
			FundingRate:   -0.0003,
			IntervalHours: 8.0,
		}, true, nil
	}
	eng2.evaluateDuoBarWithData(context.Background(), barEnd2, filters2, vol2, book2, prem2, fetch2)
	if !eng2.broker.HasActiveOrderOrPosition("ALLOUSDT") {
		t.Fatalf("expected ALLOUSDT approved when settled funding is -0.0003 despite positive predictive rate")
	}
	if fetchCalls != 1 {
		t.Fatalf("expected 1 settled funding fetch call, got %d", fetchCalls)
	}

	// 3. Cache hit check: re-eval at 12:00:00 UTC (cutoff=11:59:59.999Z < 04:00+8h) must still hit cache (0 extra fetch calls)!
	eng2.dryRunBroker.Mu.Lock()
	delete(eng2.dryRunBroker.OpenPositions, "ALLOUSDT")
	eng2.dryRunBroker.Mu.Unlock()
	eng2.evaluateDuoBarWithData(context.Background(), barEnd2, filters2, vol2, book2, prem2, fetch2)
	if fetchCalls != 1 {
		t.Fatalf("expected cache hit with 0 extra fetch calls, got fetchCalls=%d", fetchCalls)
	}

	// 4. Fail-closed check: fetch error must reject STALE_FUNDING_FEED and NEVER fall back to predictive -0.000471!
	eng3, db3, barEnd3, filters3, vol3, book3, prem3, fetch3, _ := makeSLV4TestEngine(t, 1000.0)
	defer func() {
		eng3.dryRunBroker.Close()
		_ = db3.Close()
	}()
	eng3.fetchSettledFundingFn = func(ctx context.Context, symbol string, bEnd time.Time) (exchange.SettledFundingRate, bool, error) {
		return exchange.SettledFundingRate{}, false, errors.New("api timeout")
	}
	eng3.evaluateDuoBarWithData(context.Background(), barEnd3, filters3, vol3, book3, prem3, fetch3)
	if eng3.broker.HasActiveOrderOrPosition("ALLOUSDT") {
		t.Fatalf("expected ALLOUSDT NOT approved when settled funding fetch fails")
	}
	var rej3 string
	_ = db3.RawConn().QueryRow(`SELECT reject_reason_code FROM signal_audit_log WHERE symbol='ALLOUSDT' ORDER BY id DESC LIMIT 1`).Scan(&rej3)
	if rej3 != "STALE_FUNDING_FEED" {
		t.Fatalf("expected STALE_FUNDING_FEED fail-closed when settled funding unavailable, got %q", rej3)
	}
}

func TestEvaluateDuoBar_PreSizingSLSubReasonDiagnostics(t *testing.T) {
	eng, db, barEndUTC, filters, volMap, bookMap, premMap, _, _ := makeSLV4TestEngine(t, 1000.0)
	defer func() {
		eng.dryRunBroker.Close()
		_ = db.Close()
	}()
	eng.fetchSettledFundingFn = func(ctx context.Context, symbol string, bEnd time.Time) (exchange.SettledFundingRate, bool, error) {
		return exchange.SettledFundingRate{
			Symbol:        symbol,
			FundingTime:   bEnd.Add(-4 * time.Hour),
			FundingRate:   -0.0005,
			IntervalHours: 8.0,
		}, true, nil
	}

	bar4hOpen := barEndUTC.Add(-4 * time.Hour)
	makeHighATR4h := func(wickHalf, lastVol float64) []model.Candle {
		out := make([]model.Candle, 220)
		for i := 0; i < 220; i++ {
			openT := bar4hOpen.Add(time.Duration(i-219) * 4 * time.Hour)
			px := 100.0 + float64(i)*0.02
			qv := 5_000_000.0
			if i >= 198 && i < 219 {
				px = 104.0
			}
			op := px
			if i == 219 {
				px = 110.0
				op = 104.2
				qv = lastVol
			}
			hi := max(op, px) + wickHalf
			lo := min(op, px) - wickHalf
			out[i] = model.Candle{
				OpenTime:        openT,
				CloseTime:       openT.Add(4*time.Hour - time.Millisecond),
				Open:            op,
				High:            hi,
				Low:             lo,
				Close:           px,
				VolumeBase:      10000,
				QuoteVolumeUSDT: qv,
			}
		}
		return out
	}
	btc4h := makeHighATR4h(10.0, 500_000_000)
	alloHighATR := makeHighATR4h(2.2, 25_000_000) // ATR ~4.4 => 2.8*4.4 = ~11.2% > 8% cap

	eng.evaluateDuoBarWithData(context.Background(), barEndUTC, filters, volMap, bookMap, premMap, func(sym, interval string, limit int) []model.Candle {
		if sym == "BTCUSDT" && interval == "4h" {
			return btc4h
		}
		if sym == "ALLOUSDT" && interval == "4h" {
			return alloHighATR
		}
		return nil
	})

	var dec, reason, subReason string
	_ = db.RawConn().QueryRow(`SELECT decision, reject_reason_code, reject_sub_reason FROM signal_audit_log WHERE symbol='ALLOUSDT' ORDER BY id DESC LIMIT 1`).Scan(&dec, &reason, &subReason)
	if dec != "REJECT" || reason != "SIZING_OR_SL_GUARD_FAILED" {
		t.Fatalf("expected REJECT SIZING_OR_SL_GUARD_FAILED, got %s %s (%s)", dec, reason, subReason)
	}
	if !strings.HasPrefix(subReason, "SL_DISTANCE_CAP_EXCEEDED|SL_DIST_") || !strings.Contains(subReason, "|MAX_8.00%|SCORE_") || !strings.Contains(subReason, "|QTY10_OK=false(OVER_10P)") {
		t.Fatalf("expected enriched SL_DIST + QTY10_OK=false(OVER_10P) diagnostic in reject_sub_reason, got %q", subReason)
	}

	// Case B1: ~9.0% SL (inside 8%..10% shadow band) on $1000 equity & $5 minNotional -> QTY10_OK=true, still REJECT!
	alloShadowBand := makeHighATR4h(1.75, 25_000_000) // ATR ~3.52 -> ~8.96% SL
	eng.evaluateDuoBarWithData(context.Background(), barEndUTC, filters, volMap, bookMap, premMap, func(sym, interval string, limit int) []model.Candle {
		if sym == "BTCUSDT" && interval == "4h" {
			return btc4h
		}
		if sym == "ALLOUSDT" && interval == "4h" {
			return alloShadowBand
		}
		return nil
	})
	if eng.broker.HasActiveOrderOrPosition("ALLOUSDT") {
		t.Fatalf("expected baseline 8%% cap to keep rejecting ALLOUSDT during shadow check")
	}
	_ = db.RawConn().QueryRow(`SELECT decision, reject_reason_code, reject_sub_reason FROM signal_audit_log WHERE symbol='ALLOUSDT' ORDER BY id DESC LIMIT 1`).Scan(&dec, &reason, &subReason)
	if dec != "REJECT" || reason != "SIZING_OR_SL_GUARD_FAILED" || !strings.Contains(subReason, "|QTY10_OK=true|QTY10=") {
		t.Fatalf("expected REJECT with |QTY10_OK=true|QTY10=..., got %s %s (%q)", dec, reason, subReason)
	}

	// Case B2: ~9.0% SL on $200 equity & $20 minNotional (RiskScale=0.5 -> $1 risk -> ~$11 notional < $20) -> QTY10_OK=false(MIN_NOTIONAL)!
	engSmall, dbSmall, barEndSmall, filtersSmall, volSmall, bookSmall, premSmall, _, _ := makeSLV4TestEngine(t, 200.0)
	defer func() {
		engSmall.dryRunBroker.Close()
		_ = dbSmall.Close()
	}()
	engSmall.fetchSettledFundingFn = eng.fetchSettledFundingFn
	fAllo := filtersSmall["ALLOUSDT"]
	fAllo.StepSize = decimal.NewFromFloat(0.01)
	fAllo.MinQty = decimal.NewFromFloat(0.01)
	fAllo.MinNotional = decimal.NewFromFloat(20.0)
	filtersSmall["ALLOUSDT"] = fAllo
	engSmall.evaluateDuoBarWithData(context.Background(), barEndSmall, filtersSmall, volSmall, bookSmall, premSmall, func(sym, interval string, limit int) []model.Candle {
		if sym == "BTCUSDT" && interval == "4h" {
			return btc4h
		}
		if sym == "ALLOUSDT" && interval == "4h" {
			return alloShadowBand
		}
		return nil
	})
	_ = dbSmall.RawConn().QueryRow(`SELECT decision, reject_reason_code, reject_sub_reason FROM signal_audit_log WHERE symbol='ALLOUSDT' ORDER BY id DESC LIMIT 1`).Scan(&dec, &reason, &subReason)
	if dec != "REJECT" || reason != "SIZING_OR_SL_GUARD_FAILED" || !strings.Contains(subReason, "|QTY10_OK=false(MIN_NOTIONAL)") {
		t.Fatalf("expected REJECT with |QTY10_OK=false(MIN_NOTIONAL), got %s %s (%q)", dec, reason, subReason)
	}
}

func TestEvaluateDuoBar_StaleCandleMiniRetryRecoversWithoutDuplicateOrders(t *testing.T) {
	eng, db, barEndUTC, filters, volMap, bookMap, premMap, fetchFull, _ := makeSLV4TestEngine(t, 1000.0)
	defer func() {
		eng.dryRunBroker.Close()
		_ = db.Close()
	}()
	eng.staleCandleRetryDelay = 15 * time.Millisecond
	eng.fetchSettledFundingFn = func(ctx context.Context, symbol string, bEnd time.Time) (exchange.SettledFundingRate, bool, error) {
		return exchange.SettledFundingRate{
			Symbol:        symbol,
			FundingTime:   bEnd.Add(-4 * time.Hour),
			FundingRate:   -0.0005,
			IntervalHours: 8.0,
		}, true, nil
	}

	btcFull := fetchFull("BTCUSDT", "4h", 250)
	alloFull := fetchFull("ALLOUSDT", "4h", 250)
	alloMissingClosing := slices.Clone(alloFull[:len(alloFull)-1])

	var mu sync.Mutex
	calls := make(map[string]int)
	fetchWithRetry := func(sym, interval string, limit int) []model.Candle {
		if interval != "4h" {
			return nil
		}
		mu.Lock()
		calls[sym]++
		n := calls[sym]
		mu.Unlock()
		if sym == "BTCUSDT" {
			return btcFull
		}
		if sym == "ALLOUSDT" {
			if n == 1 {
				return alloMissingClosing // closing candle not yet published on pass 1
			}
			return alloFull // published by pass 2 mini-retry
		}
		return nil
	}

	eng.evaluateDuoBarWithData(context.Background(), barEndUTC, filters, volMap, bookMap, premMap, fetchWithRetry)

	mu.Lock()
	btcCalls := calls["BTCUSDT"]
	alloCalls := calls["ALLOUSDT"]
	mu.Unlock()
	if btcCalls != 1 || alloCalls != 2 {
		t.Fatalf("expected BTCUSDT fetched 1x and ALLOUSDT retried once (2x), got btc=%d allo=%d", btcCalls, alloCalls)
	}
	if !eng.broker.HasActiveOrderOrPosition("ALLOUSDT") {
		t.Fatalf("expected ALLOUSDT recovered by mini-retry and opened")
	}
	if slots := eng.broker.GetActiveSlotCount(); slots != 1 {
		t.Fatalf("expected exactly 1 active position (no duplicate orders), got %d", slots)
	}
	var approveCount int
	_ = db.RawConn().QueryRow(`SELECT COUNT(*) FROM signal_audit_log WHERE symbol='ALLOUSDT' AND decision='APPROVE'`).Scan(&approveCount)
	if approveCount != 1 {
		t.Fatalf("expected exactly 1 APPROVE audit record for ALLOUSDT, got %d", approveCount)
	}
}

func makeMultiSleeveSlowSLV4Fixture(t *testing.T) (
	*BotEngine,
	*storage.DB,
	time.Time,
	map[string]model.ExchangeFilter,
	map[string]float64,
	map[string]model.BookQuote,
	map[string]exchange.PremiumIndexQuote,
	func(sym, interval string, limit int) []model.Candle,
) {
	t.Helper()
	eng, db, barEndUTC, filters, volMap, bookMap, premMap, fetchAlloFn, _ := makeSLV4TestEngine(t, 1000.0)
	t.Cleanup(func() {
		eng.dryRunBroker.Close()
		_ = db.Close()
	})

	// Enable SLV2 (4h Long) + SLV3 (2h Short) alongside SLV4 (4h Carry Long)
	eng.cfg.Duo.SLV2 = config.DuoSleeveConfig{
		Enabled: true, TopN: 60, MinVolume24hUSDT: 100_000_000, MinER20: 0.20,
		EMAFast: 12, EMASlow: 36, EMATrend: 200, BlockBTC4hBear: true,
		SLATRMultiplier: 2.8, MinSLDistancePct: decimal.NewFromFloat(0.02), MaxSLDistancePct: 0.08,
		TrailingEnabled: true, ChandelierTrailing: true, TrailingDistanceATR: 2.8,
		MaxHoldingDuration: 168 * time.Hour, EntryOrderType: "MARKET", MaxLongFundingRate: 0.99,
	}
	eng.cfg.Duo.SLV3 = config.DuoSleeveConfig{
		Enabled: true, TopN: 250, MinVolume24hUSDT: 25_000_000, MinER20: 0.25,
		EMAFast: 12, EMASlow: 36, EMATrend: 200,
		SLATRMultiplier: 2.8, MinSLDistancePct: decimal.NewFromFloat(0.018), MaxSLDistancePct: 0.08,
		TrailingEnabled: true, ChandelierTrailing: true, TrailingDistanceATR: 2.8,
		MaxHoldingDuration: 144 * time.Hour, LimitTTL: 4 * time.Hour, EntryOrderType: "LIMIT", MinShortFundingRate: -0.99,
	}
	eng.evaluatorCfg = strategy.FromAppConfig(*eng.cfg)
	eng.universeCfg = scanner.FromAppConfig(eng.cfg)
	eng.slv2CooldownExits = make(map[string]storage.RecentExitRecord)
	eng.slv3CooldownExits = make(map[string]storage.RecentExitRecord)

	bar4hOpen := barEndUTC.Add(-4 * time.Hour)
	bar2hOpen := barEndUTC.Add(-2 * time.Hour)
	matureDate := barEndUTC.AddDate(-1, 0, 0)
	f := model.ExchangeFilter{
		TickSize: decimal.NewFromFloat(0.01), StepSize: decimal.NewFromFloat(0.1),
		MinQty: decimal.NewFromFloat(0.1), MinNotional: decimal.NewFromFloat(5.0), OnboardDate: matureDate,
	}
	filters["ETHUSDT"] = f
	filters["SOLUSDT"] = f
	volMap["ETHUSDT"] = 500_000_000
	volMap["SOLUSDT"] = 60_000_000
	bookMap["ETHUSDT"] = model.BookQuote{BestBid: 2299.8, BestAsk: 2300.2}
	bookMap["SOLUSDT"] = model.BookQuote{BestBid: 109.98, BestAsk: 110.02}
	premMap["ETHUSDT"] = exchange.PremiumIndexQuote{MarkPrice: 2300.0, LastFundingRate: 0.0001}
	premMap["SOLUSDT"] = exchange.PremiumIndexQuote{MarkPrice: 110.0, LastFundingRate: 0.0001}

	buildSeries := func(n int, dur time.Duration, lastOpen time.Time, startPx, stepPx, spikeLastDelta, quoteVol float64) []model.Candle {
		out := make([]model.Candle, n)
		for i := 0; i < n; i++ {
			openT := lastOpen.Add(time.Duration(i-(n-1)) * dur)
			px := startPx + float64(i)*stepPx
			if i == n-1 {
				px += spikeLastDelta
			}
			op := px - stepPx*0.2
			out[i] = model.Candle{
				OpenTime: openT, CloseTime: openT.Add(dur - time.Millisecond),
				Open: op, High: max(op, px) + 1.0, Low: min(op, px) - 1.0, Close: px,
				VolumeBase: 10000, QuoteVolumeUSDT: quoteVol,
			}
		}
		return out
	}
	btcBull := buildSeries(220, 4*time.Hour, bar4hOpen, 50000, 120, 400, 350_000_000)
	eth4h := func() []model.Candle {
		s := buildSeries(220, 4*time.Hour, bar4hOpen, 2000, 0.2, 0, 40_000_000)
		for i := 180; i < 218; i++ {
			s[i].Close, s[i].Open, s[i].High, s[i].Low = 1990, 1991, 1995, 1985
		}
		s[218].Open, s[218].High, s[218].Low, s[218].Close = 1991, 1996, 1989, 1995
		s[219].Open, s[219].Low, s[219].High, s[219].Close = 2000, 1998, 2310, 2300
		return s
	}()
	sol2h := func() []model.Candle {
		s := buildSeries(220, 2*time.Hour, bar2hOpen, 125, -0.05, 0, 5_000_000)
		for i := 180; i < 205; i++ {
			s[i].Open, s[i].High, s[i].Low, s[i].Close = 114.1, 114.3, 113.8, 114.0
		}
		for i := 205; i < 219; i++ {
			px := 114.0 + float64(i-204)*0.12
			s[i].Open, s[i].High, s[i].Low, s[i].Close = px-0.1, px+0.3, px-0.3, px
		}
		s[219].Open, s[219].High, s[219].Low, s[219].Close = 115.5, 115.6, 109.8, 110.0
		return s
	}()

	fetchKlinesFn := func(sym, interval string, limit int) []model.Candle {
		switch {
		case sym == "BTCUSDT" && interval == "4h":
			return btcBull
		case sym == "ETHUSDT" && interval == "4h":
			return eth4h
		case sym == "SOLUSDT" && interval == "2h":
			return sol2h
		case sym == "ALLOUSDT" && interval == "4h":
			return fetchAlloFn(sym, interval, limit)
		default:
			return nil
		}
	}
	return eng, db, barEndUTC, filters, volMap, bookMap, premMap, fetchKlinesFn
}

func TestEvaluateDuoBar_SlowSLV4FundingDoesNotBlockSLV2SLV3(t *testing.T) {
	eng, db, barEndUTC, filters, volMap, bookMap, premMap, fetchKlinesFn := makeMultiSleeveSlowSLV4Fixture(t)
	eng.slv4FundingTimeout = 80 * time.Millisecond

	// Simulate hung Binance /fapi/v1/fundingRate blocking until its sub-context cancels.
	eng.fetchSettledFundingFn = func(fCtx context.Context, symbol string, bEnd time.Time) (exchange.SettledFundingRate, bool, error) {
		<-fCtx.Done()
		return exchange.SettledFundingRate{}, false, fCtx.Err()
	}

	var refreshedAfterTimeout bool
	refreshQuotesFn := func(qCtx context.Context) (map[string]model.BookQuote, map[string]exchange.PremiumIndexQuote, time.Time, time.Time) {
		refreshedAfterTimeout = true
		nowTS := eng.exchangeNow()
		return bookMap, premMap, nowTS, nowTS
	}

	start := time.Now()
	eng.evaluateDuoBarWithData(context.Background(), barEndUTC, filters, volMap, bookMap, premMap, fetchKlinesFn, refreshQuotesFn)
	elapsed := time.Since(start)

	if elapsed > 2*time.Second {
		t.Fatalf("expected SLV4 timeout isolation to complete quickly, took %v", elapsed)
	}
	if !refreshedAfterTimeout {
		t.Fatalf("expected refreshQuotesFn to run after SLV4 sub-timeout")
	}
	if !eng.broker.HasActiveOrderOrPosition("ETHUSDT") {
		t.Fatalf("expected ETHUSDT (SLV2) to evaluate with fresh quotes and open despite SLV4 timeout")
	}
	if !eng.broker.HasActiveOrderOrPosition("SOLUSDT") {
		t.Fatalf("expected SOLUSDT (SLV3) to evaluate with fresh quotes and open despite SLV4 timeout")
	}
	if eng.broker.HasActiveOrderOrPosition("ALLOUSDT") {
		t.Fatalf("expected ALLOUSDT (SLV4) to fail closed when settled funding timed out")
	}
	var alloRej string
	_ = db.RawConn().QueryRow(`SELECT reject_reason_code FROM signal_audit_log WHERE symbol='ALLOUSDT' ORDER BY id DESC LIMIT 1`).Scan(&alloRej)
	if alloRej != "STALE_FUNDING_FEED" {
		t.Fatalf("expected SLV4 reject STALE_FUNDING_FEED on timeout, got %q", alloRej)
	}
}

func TestEvaluateDuoBar_TightCycleDeadlineReservesTimeForSLV2SLV3(t *testing.T) {
	cases := []struct {
		name           string
		cycleDeadline  time.Duration
		cycleReserve   time.Duration
		fundingTimeout time.Duration
		expectRESTCall bool
	}{
		{
			name:           "clamped_budget_preserves_reserve",
			cycleDeadline:  450 * time.Millisecond,
			cycleReserve:   250 * time.Millisecond,
			fundingTimeout: 1 * time.Second,
			expectRESTCall: true,
		},
		{
			name:           "insufficient_remaining_skips_slv4_rest",
			cycleDeadline:  250 * time.Millisecond,
			cycleReserve:   400 * time.Millisecond,
			fundingTimeout: 1 * time.Second,
			expectRESTCall: false,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			eng, db, barEndUTC, filters, volMap, bookMap, premMap, fetchKlinesFn := makeMultiSleeveSlowSLV4Fixture(t)
			eng.slv4FundingTimeout = tc.fundingTimeout
			eng.slv4CycleReserve = tc.cycleReserve

			var fetchCalls atomic.Int32
			eng.fetchSettledFundingFn = func(fCtx context.Context, symbol string, bEnd time.Time) (exchange.SettledFundingRate, bool, error) {
				fetchCalls.Add(1)
				<-fCtx.Done()
				return exchange.SettledFundingRate{}, false, fCtx.Err()
			}

			var refreshed bool
			var qCtxErr error
			var remainingAtRefresh time.Duration
			refreshQuotesFn := func(qCtx context.Context) (map[string]model.BookQuote, map[string]exchange.PremiumIndexQuote, time.Time, time.Time) {
				refreshed = true
				qCtxErr = qCtx.Err()
				if dl, ok := qCtx.Deadline(); ok {
					remainingAtRefresh = time.Until(dl)
				}
				if qCtxErr != nil {
					return bookMap, nil, time.Time{}, time.Time{}
				}
				nowTS := eng.exchangeNow()
				return bookMap, premMap, nowTS, nowTS
			}

			cycleCtx, cancel := context.WithTimeout(context.Background(), tc.cycleDeadline)
			defer cancel()

			// Match evaluateDuoCycle production flow where premMap starts nil until refreshQuotes runs.
			eng.evaluateDuoBarWithData(cycleCtx, barEndUTC, filters, volMap, bookMap, nil, fetchKlinesFn, refreshQuotesFn)

			if tc.expectRESTCall && fetchCalls.Load() < 1 {
				t.Fatalf("expected SLV4 REST attempt within clamped budget, got %d calls", fetchCalls.Load())
			}
			if !tc.expectRESTCall && fetchCalls.Load() != 0 {
				t.Fatalf("expected SLV4 REST skipped when remaining <= reserve, got %d calls", fetchCalls.Load())
			}
			if !refreshed {
				t.Fatalf("expected refreshQuotesFn to run")
			}
			if qCtxErr != nil {
				t.Fatalf("expected live parent context at refreshQuotesFn, got err=%v", qCtxErr)
			}
			if remainingAtRefresh < 100*time.Millisecond {
				t.Fatalf("expected reserved remaining time >= 100ms at refreshQuotesFn, got %v", remainingAtRefresh)
			}
			if !eng.broker.HasActiveOrderOrPosition("ETHUSDT") {
				t.Fatalf("expected ETHUSDT (SLV2) to evaluate with fresh quotes and open")
			}
			if !eng.broker.HasActiveOrderOrPosition("SOLUSDT") {
				t.Fatalf("expected SOLUSDT (SLV3) to evaluate with fresh quotes and open")
			}
			if eng.broker.HasActiveOrderOrPosition("ALLOUSDT") {
				t.Fatalf("expected ALLOUSDT (SLV4) to fail closed when settled funding timed out/skipped")
			}
			var alloRej string
			_ = db.RawConn().QueryRow(`SELECT reject_reason_code FROM signal_audit_log WHERE symbol='ALLOUSDT' ORDER BY id DESC LIMIT 1`).Scan(&alloRej)
			if alloRej != "STALE_FUNDING_FEED" {
				t.Fatalf("expected SLV4 reject STALE_FUNDING_FEED, got %q", alloRej)
			}
		})
	}
}

func TestReconcileLivePositionsAtBoot_PreservesManualOpenOrders(t *testing.T) {
	db, err := storage.OpenDB(":memory:")
	if err != nil {
		t.Fatalf("OpenDB failed: %v", err)
	}
	defer func() { _ = db.Close() }()
	repo := storage.NewRepository(db)

	var canceledMu sync.Mutex
	var canceled []string

	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/fapi/v2/account":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"totalWalletBalance":    "1000",
				"availableBalance":      "1000",
				"totalUnrealizedProfit": "0",
				"positions":             []any{},
			})
		case "/fapi/v2/positionRisk":
			_, _ = w.Write([]byte(`[]`))
		case "/fapi/v1/openOrders":
			_ = json.NewEncoder(w).Encode([]map[string]any{
				{
					"symbol":        "DOGEUSDT",
					"orderId":       111,
					"clientOrderId": "manual_user_order_1",
					"side":          "BUY",
					"type":          "LIMIT",
					"origQty":       "500",
					"executedQty":   "0",
					"price":         "0.12",
					"status":        "NEW",
					"reduceOnly":    false,
					"time":          time.Now().UTC().UnixMilli(),
				},
				{
					"symbol":        "ETHUSDT",
					"orderId":       222,
					"clientOrderId": "BOT_ETHUSDT_LONG_1760000000_001",
					"side":          "BUY",
					"type":          "LIMIT",
					"origQty":       "0.1",
					"executedQty":   "0",
					"price":         "2000",
					"status":        "NEW",
					"reduceOnly":    false,
					"time":          time.Now().UTC().UnixMilli(),
				},
			})
		case "/fapi/v1/order":
			if r.Method == http.MethodDelete {
				q := r.URL.Query()
				canceledMu.Lock()
				canceled = append(canceled, q.Get("symbol")+":"+q.Get("orderId"))
				canceledMu.Unlock()
				_ = json.NewEncoder(w).Encode(map[string]any{"status": "CANCELED"})
				return
			}
			_, _ = w.Write([]byte(`{}`))
		default:
			_, _ = w.Write([]byte(`[]`))
		}
	}))
	defer ts.Close()

	cfg := config.Config{
		Env:                  config.EnvMainnet,
		DryRun:               false,
		Leverage:             5.0,
		OrphanPositionPolicy: "IGNORE",
	}
	live := broker.NewBinanceLiveBroker(broker.LiveBrokerConfig{
		MaxSlots: 6, AccountLeverage: 5.0, MaxDailyDrawdownPct: -0.03,
	})
	defer live.Close()

	eng := &BotEngine{
		cfg:          &cfg,
		client:       exchange.NewClient(ts.URL, "k", "s"),
		broker:       live,
		liveBroker:   live,
		repo:         repo,
		activeStates: make(map[string]*model.SymbolState),
	}
	eng.reconcileLivePositionsAtBoot(context.Background(), repo)

	canceledMu.Lock()
	defer canceledMu.Unlock()
	if len(canceled) != 1 || canceled[0] != "ETHUSDT:222" {
		t.Fatalf("expected ONLY TRML-owned ETHUSDT order canceled, got %v", canceled)
	}
	if live.HasActiveOrderOrPosition("DOGEUSDT") {
		t.Fatalf("expected manual order DOGEUSDT NOT to be adopted or canceled")
	}
}

func TestEvaluateDuoBar_AuditTimestampCloseAndStandbySync(t *testing.T) {
	eng, db, barEndUTC, filters, volMap, bookMap, premMap, _ := makeMultiSleeveSlowSLV4Fixture(t)
	eng.evaluatorCfg.SLV2.Enabled = false
	eng.evaluatorCfg.SLV4.Enabled = false
	eng.evaluatorCfg.SLV3.Enabled = true
	eng.evaluatorCfg.SLV3.MinER20 = 0.99 // force early SLV3_LOW_ER20

	choppy2h := make([]model.Candle, 220)
	for i := range choppy2h {
		px := 110.0 + float64(i%3)*0.4
		openT := barEndUTC.Add(time.Duration(i-220) * 2 * time.Hour)
		choppy2h[i] = model.Candle{
			OpenTime: openT, CloseTime: openT.Add(2*time.Hour - time.Millisecond),
			Open: px, High: px + 0.3, Low: px - 0.3, Close: px, QuoteVolumeUSDT: 5_000_000,
		}
	}
	stale2h := choppy2h[:218] // ends 4h too early -> triggers STALE_2H_CANDLE

	filters["ADAUSDT"] = filters["SOLUSDT"]
	volMap["ADAUSDT"] = 5e7
	bookMap["ADAUSDT"] = bookMap["SOLUSDT"]
	premMap["ADAUSDT"] = premMap["SOLUSDT"]
	eng.slv3Set = map[string]bool{"SOLUSDT": true, "ADAUSDT": true}

	fetchFn := func(sym, interval string, limit int) []model.Candle {
		if interval == "2h" {
			if sym == "SOLUSDT" {
				return choppy2h
			}
			if sym == "ADAUSDT" {
				return stale2h
			}
		}
		return nil
	}
	eng.evaluateDuoBarWithData(context.Background(), barEndUTC, filters, volMap, bookMap, premMap, fetchFn)

	expected2hOpen := barEndUTC.Add(-2 * time.Hour).UTC()

	var solOpenRaw, solReason string
	var solClose float64
	if err := db.RawConn().QueryRow(`SELECT candle_open_time_utc, close_price, reject_reason_code FROM signal_audit_log WHERE symbol='SOLUSDT' ORDER BY id DESC LIMIT 1`).Scan(&solOpenRaw, &solClose, &solReason); err != nil {
		t.Fatalf("query SOLUSDT audit row: %v", err)
	}
	solOpenT, err := time.Parse(time.RFC3339Nano, solOpenRaw)
	if err != nil || solReason != "SLV3_LOW_ER20" || !solOpenT.Equal(expected2hOpen) || solClose <= 0 {
		t.Fatalf("expected SOLUSDT SLV3_LOW_ER20 at open=%s close>0, got open=%s (err=%v) close=%.4f reason=%s", expected2hOpen.Format(time.RFC3339), solOpenRaw, err, solClose, solReason)
	}

	var adaOpenRaw, adaReason string
	if err := db.RawConn().QueryRow(`SELECT candle_open_time_utc, reject_reason_code FROM signal_audit_log WHERE symbol='ADAUSDT' ORDER BY id DESC LIMIT 1`).Scan(&adaOpenRaw, &adaReason); err != nil {
		t.Fatalf("query ADAUSDT audit row: %v", err)
	}
	adaOpenT, err := time.Parse(time.RFC3339Nano, adaOpenRaw)
	if err != nil || adaReason != "STALE_2H_CANDLE" || !adaOpenT.Equal(expected2hOpen) {
		t.Fatalf("expected ADAUSDT STALE_2H_CANDLE at open=%s (not barEndUTC), got open=%s (err=%v) reason=%s", expected2hOpen.Format(time.RFC3339), adaOpenRaw, err, adaReason)
	}

	// Verify standby idle sync pulls fresh broker fill time before SLV5 evaluation.
	oddHour := barEndUTC.Add(time.Hour) // 17:00 UTC (odd hour)
	eng2 := &BotEngine{
		cfg:          eng.cfg,
		repo:         eng.repo,
		broker:       eng.broker,
		dryRunBroker: eng.dryRunBroker,
		slGuard:      eng.slGuard,
		activeStates: make(map[string]*model.SymbolState),
		slv5Set:      map[string]bool{"SOLUSDT": true},
		candles1h:    make(map[string][]model.Candle),
		candles2h:    make(map[string][]model.Candle),
		candles4h:    make(map[string][]model.Candle),
		evaluatorCfg: func() strategy.EvaluatorConfig {
			c := eng.evaluatorCfg
			c.SLV3.Enabled = false
			c.SLV5.Enabled = true
			c.SLV5.StandbyMaxBaseSlots = 1
			c.SLV5.StandbyMinIdle = 18 * time.Hour
			return c
		}(),
		universeCfg:       eng.universeCfg,
		lastBaseEntryTime: oddHour.Add(-30 * time.Hour),
	}
	fillTime := oddHour.Add(-2 * time.Hour)
	okSub, subErr := eng.dryRunBroker.SubmitLimitEntry(model.OrderIntent{
		ClientOrderID:  "BOT_ETHUSDT_SHORT_BASE_SYNC",
		Symbol:         "ETHUSDT",
		Side:           model.SideShort,
		StrategyID:     strategy.StrategyIDSLV3Trend2hShort,
		EntryOrderType: "MARKET",
		LimitPrice:     decimal.NewFromFloat(1600),
		Qty:            decimal.NewFromFloat(0.1),
		SLPrice:        decimal.NewFromFloat(1700),
		TPPrice:        decimal.NewFromFloat(1400),
		ATRAtEntry:     decimal.NewFromFloat(40),
		CreatedAt:      fillTime,
	})
	if !okSub || subErr != nil {
		t.Fatalf("submit base entry: ok=%v err=%v", okSub, subErr)
	}

	var slv5Fetched int
	eng2.evaluateDuoBarWithData(context.Background(), oddHour, filters, volMap, bookMap, premMap, func(sym, interval string, limit int) []model.Candle {
		if interval == "1h" {
			slv5Fetched++
		}
		return nil
	})
	if slv5Fetched != 0 {
		t.Fatalf("expected SLV5 skipped before 1h kline fetch after syncing broker base entry time, got slv5Fetched=%d", slv5Fetched)
	}
	if synced := eng2.syncAndGetLastBaseEntryTime(); !synced.After(oddHour.Add(-10 * time.Hour)) {
		t.Fatalf("expected lastBaseEntryTime synced from broker, got %v", synced)
	}
}

func TestEvaluateDuoBar_SleeveMaxOwnSlotsAndTieBreak(t *testing.T) {
	db, err := storage.OpenDB(":memory:")
	if err != nil {
		t.Fatalf("OpenDB: %v", err)
	}
	defer func() { _ = db.Close() }()
	repo := storage.NewRepository(db)

	barEndUTC := time.Date(2026, 5, 10, 12, 0, 0, 0, time.UTC)
	bar2hOpen := barEndUTC.Add(-2 * time.Hour)
	cfg, _ := config.LoadConfigFile("")
	cfg.DryRun = true
	cfg.MaxSlots = 6
	cfg.MaxDirectionalSlots = 6
	cfg.MaxEntriesPerCycle = 4
	cfg.RiskPerTradePct = decimal.NewFromFloat(0.015)
	cfg.Duo.SLV2.Enabled = false
	cfg.Duo.SLV4.Enabled = false
	cfg.Duo.SLV5.Enabled = false
	cfg.Duo.SLV3.Enabled = true
	cfg.Duo.SLV3.MaxOwnSlots = 1
	cfg.Duo.SLV3.EntryOrderType = "MARKET"

	evalCfg := strategy.FromAppConfig(*cfg)
	dry := broker.NewDryRunBroker(decimal.NewFromFloat(1000.0), broker.DryRunConfig{
		MaxSlots:             cfg.MaxSlots,
		MaxDailyDrawdownPct:  cfg.MaxDailyDrawdown,
		AccountLeverage:      cfg.Leverage,
		EntryOrderType:       "MARKET",
		StrategyExitProfiles: strategy.BuildDuoExitProfiles(cfg),
	})
	defer dry.Close()

	eng := &BotEngine{
		cfg:             cfg,
		repo:            repo,
		broker:          dry,
		dryRunBroker:    dry,
		activeStates:    make(map[string]*model.SymbolState),
		slv3Set:         make(map[string]bool),
		duoQuoteCache:   make(map[string]duoCachedQuote),
		exchangeFilters: make(map[string]model.ExchangeFilter),
		slGuard:         strategy.NewStoplossGuard(evalCfg.StoplossGuard),
		candles2h:       make(map[string][]model.Candle),
		evaluatorCfg:    evalCfg,
		universeCfg:     scanner.FromAppConfig(cfg),
	}

	makeBear2h := func(startPx float64) []model.Candle {
		s := make([]model.Candle, 220)
		for i := range s {
			openT := bar2hOpen.Add(time.Duration(i-219) * 2 * time.Hour)
			px := startPx - float64(i)*0.05
			op := px + 0.01
			if i >= 180 && i < 205 {
				op, px = 114.1, 114.0
			} else if i >= 205 && i < 219 {
				px = 114.0 + float64(i-204)*0.12
				op = px - 0.1
			} else if i == 219 {
				op, px = 115.5, 110.0
			}
			hi, lo := max(op, px)+0.4, min(op, px)-0.4
			if i == 219 {
				hi, lo = 115.6, 109.8
			}
			s[i] = model.Candle{
				OpenTime: openT, CloseTime: openT.Add(2*time.Hour - time.Millisecond),
				Open: op, High: hi, Low: lo, Close: px,
				VolumeBase: 10000, QuoteVolumeUSDT: 5_000_000,
			}
		}
		return s
	}

	f := model.ExchangeFilter{
		TickSize: decimal.NewFromFloat(0.01), StepSize: decimal.NewFromFloat(0.1),
		MinQty: decimal.NewFromFloat(0.1), MinNotional: decimal.NewFromFloat(5),
		OnboardDate: barEndUTC.AddDate(-1, 0, 0),
	}
	filters := map[string]model.ExchangeFilter{"AAAUSDT": f, "BBBUSDT": f}
	volMap := map[string]float64{"AAAUSDT": 60_000_000, "BBBUSDT": 60_000_000}
	bookMap := map[string]model.BookQuote{
		"AAAUSDT": {BestBid: 109.98, BestAsk: 110.02},
		"BBBUSDT": {BestBid: 109.98, BestAsk: 110.02},
	}
	premMap := map[string]exchange.PremiumIndexQuote{
		"AAAUSDT": {MarkPrice: 110.0, LastFundingRate: 0.0001},
		"BBBUSDT": {MarkPrice: 110.0, LastFundingRate: 0.0001},
	}
	bars := makeBear2h(125)
	eng.evaluateDuoBarWithData(context.Background(), barEndUTC, filters, volMap, bookMap, premMap, func(sym, interval string, limit int) []model.Candle {
		if interval == "2h" {
			return slices.Clone(bars)
		}
		return nil
	})

	if !dry.HasActiveOrderOrPosition("AAAUSDT") || dry.HasActiveOrderOrPosition("BBBUSDT") {
		t.Fatalf("expected alphabetical tie-break AAAUSDT approved and BBBUSDT rejected; active(AAA)=%v active(BBB)=%v",
			dry.HasActiveOrderOrPosition("AAAUSDT"), dry.HasActiveOrderOrPosition("BBBUSDT"))
	}
	var bReason string
	if err := db.RawConn().QueryRow(`SELECT reject_reason_code FROM signal_audit_log WHERE symbol='BBBUSDT' ORDER BY id DESC LIMIT 1`).Scan(&bReason); err != nil {
		t.Fatalf("query BBBUSDT audit: %v", err)
	}
	if bReason != "SLEEVE_MAX_OWN_SLOTS_REACHED" {
		t.Fatalf("expected BBBUSDT rejected with SLEEVE_MAX_OWN_SLOTS_REACHED, got %s", bReason)
	}
}

func TestEvaluateDuoBar_SLV6EntryTrailingAndDisabledPositionManagement(t *testing.T) {
	db, err := storage.OpenDB(":memory:")
	if err != nil {
		t.Fatalf("OpenDB: %v", err)
	}
	defer func() { _ = db.Close() }()
	repo := storage.NewRepository(db)

	cfg, err := config.LoadConfigFile("")
	if err != nil {
		t.Fatalf("LoadConfigFile: %v", err)
	}
	cfg.DryRun = true
	cfg.InitialEquity = decimal.NewFromFloat(500.0)
	cfg.RiskPerTradePct = decimal.NewFromFloat(0.01)
	cfg.MaxSlots = 6
	cfg.MaxDirectionalSlots = 5
	cfg.MaxEntriesPerCycle = 3
	cfg.Duo.SLV2.Enabled = false
	cfg.Duo.SLV3.Enabled = false
	cfg.Duo.SLV4.Enabled = false
	cfg.Duo.SLV5.Enabled = false
	cfg.Duo.SLV6.Enabled = true
	cfg.Duo.SLV6.MinVolume24hUSDT = 25_000_000

	evalCfg := strategy.FromAppConfig(*cfg)
	dry := broker.NewDryRunBroker(decimal.NewFromFloat(500.0), broker.DryRunConfig{
		MaxSlots:             cfg.MaxSlots,
		MaxDailyDrawdownPct:  cfg.MaxDailyDrawdown,
		AccountLeverage:      cfg.Leverage,
		EntryOrderType:       "MARKET",
		SlippageRate:         0.0002,
		TakerFeeRate:         0.0005,
		StrategyExitProfiles: strategy.BuildDuoExitProfiles(cfg),
	})
	defer dry.Close()
	dry.GetExchangeFilterFn = func(sym string) (model.ExchangeFilter, bool) {
		return model.ExchangeFilter{TickSize: decimal.NewFromFloat(0.01), StepSize: decimal.NewFromFloat(0.1)}, true
	}

	eng := &BotEngine{
		cfg:             cfg,
		repo:            repo,
		broker:          dry,
		dryRunBroker:    dry,
		activeStates:    make(map[string]*model.SymbolState),
		slv6Set:         make(map[string]bool),
		duoQuoteCache:   make(map[string]duoCachedQuote),
		exchangeFilters: make(map[string]model.ExchangeFilter),
		slGuard:         strategy.NewStoplossGuard(evalCfg.StoplossGuard),
		candles8h:       make(map[string][]model.Candle),
		candles1d:       make(map[string][]model.Candle),
		evaluatorCfg:    evalCfg,
		universeCfg:     scanner.FromAppConfig(cfg),
	}
	closedCh := make(chan broker.TradeClosedRecord, 4)
	dry.OnTradeClosedFn = func(rec broker.TradeClosedRecord) {
		closedCh <- rec
	}
	dry.OnStrategyCooldownRecordedFn = func(sym, stratID string, closedAt time.Time, exitReason string) {
		eng.recordSymbolExitForStrategy(sym, stratID, closedAt, exitReason)
	}

	make8hBars := func(endUTC time.Time, n int, base, step float64) []model.Candle {
		s := make([]model.Candle, n)
		for i := range s {
			opT := endUTC.Add(-time.Duration(n-i) * 8 * time.Hour)
			c := base + float64(i)*step
			s[i] = model.Candle{
				OpenTime: opT, CloseTime: opT.Add(8*time.Hour - time.Millisecond),
				Open: c - 0.1, High: c + 0.5, Low: c - 0.5, Close: c,
				VolumeBase: 1000, QuoteVolumeUSDT: 12_000_000,
			}
		}
		return s
	}
	makeBTC1dBars := func(endUTC time.Time, n int) []model.Candle {
		lastDayOpen := endUTC.UTC().Truncate(24 * time.Hour).Add(-24 * time.Hour)
		s := make([]model.Candle, n)
		for i := range s {
			opT := lastDayOpen.Add(-time.Duration(n-1-i) * 24 * time.Hour)
			c := 60000.0 + float64(i)*100.0
			s[i] = model.Candle{
				OpenTime: opT, CloseTime: opT.Add(24*time.Hour - time.Millisecond),
				Open: c - 50, High: c + 100, Low: c - 100, Close: c,
				VolumeBase: 500, QuoteVolumeUSDT: 1_000_000_000,
			}
		}
		return s
	}

	t1 := time.Date(2026, 6, 10, 16, 0, 0, 0, time.UTC)
	barsXRP := make8hBars(t1, 60, 50.0, 0.8)
	barsXRP[59].Close += 2.0
	barsXRP[59].High = barsXRP[59].Close + 0.5
	barsBTC := makeBTC1dBars(t1, 60)

	fXRP := model.ExchangeFilter{
		TickSize: decimal.NewFromFloat(0.01), StepSize: decimal.NewFromFloat(0.1),
		MinQty: decimal.NewFromFloat(0.1), MinNotional: decimal.NewFromFloat(5.0),
		OnboardDate: t1.AddDate(-1, 0, 0),
	}
	fETH := fXRP
	fETH.MinNotional = decimal.NewFromFloat(20.0)
	filters := map[string]model.ExchangeFilter{"BTCUSDT": fXRP, "XRPUSDT": fXRP, "ETHUSDT": fETH}
	volMap := map[string]float64{"BTCUSDT": 1_000_000_000, "XRPUSDT": 40_000_000, "ETHUSDT": 300_000_000}
	px1 := barsXRP[59].Close
	bookMap := map[string]model.BookQuote{
		"XRPUSDT": {BestBid: px1 - 0.01, BestAsk: px1 + 0.01},
		"ETHUSDT": {BestBid: px1 - 0.01, BestAsk: px1 + 0.01},
	}
	premMap := map[string]exchange.PremiumIndexQuote{
		"XRPUSDT": {MarkPrice: px1, LastFundingRate: 0.0001},
		"ETHUSDT": {MarkPrice: px1, LastFundingRate: 0.0001},
	}

	eng.evaluateDuoBarWithData(context.Background(), t1, filters, volMap, bookMap, premMap, func(sym, interval string, limit int) []model.Candle {
		if sym == "BTCUSDT" && interval == "1d" {
			return slices.Clone(barsBTC)
		}
		if interval == "8h" {
			return slices.Clone(barsXRP)
		}
		return nil
	})

	if !dry.HasActiveOrderOrPosition("XRPUSDT") || dry.HasActiveOrderOrPosition("ETHUSDT") {
		t.Fatalf("expected XRPUSDT SLV6 entry and ETHUSDT ($20 minNotional) exclusion; active XRP=%v ETH=%v",
			dry.HasActiveOrderOrPosition("XRPUSDT"), dry.HasActiveOrderOrPosition("ETHUSDT"))
	}
	telem := eng.getTelemetry()
	if !telem.SLV6Enabled || telem.SLV6Count != 1 {
		t.Fatalf("expected telemetry SLV6Enabled=true count=1, got %+v", telem)
	}
	dry.Mu.Lock()
	openPos := dry.OpenPositions["XRPUSDT"]
	if openPos == nil || openPos.StrategyID != strategy.StrategyIDSLV6H8TrendLong {
		dry.Mu.Unlock()
		t.Fatalf("expected XRPUSDT StrategyIDSLV6H8TrendLong, got %+v", openPos)
	}
	// Backdate OpenTime to simulate position opened on previous bar so t2 (+8h) manages it causally
	openPos.OpenTime = t1.Add(-8 * time.Hour)
	initialSL := openPos.CurrentSLPrice
	dry.Mu.Unlock()

	// Advance +8h with strongly higher close -> 3xATR trailing must tighten SL upward
	t2 := t1.Add(8 * time.Hour)
	nextBar := model.Candle{
		OpenTime: t2.Add(-8 * time.Hour), CloseTime: t2.Add(-time.Millisecond),
		Open: px1, High: px1 + 12.0, Low: px1 - 0.2, Close: px1 + 10.0,
		VolumeBase: 1000, QuoteVolumeUSDT: 15_000_000,
	}
	barsXRP2 := append(append([]model.Candle(nil), barsXRP...), nextBar)
	bookMap["XRPUSDT"] = model.BookQuote{BestBid: nextBar.Close - 0.01, BestAsk: nextBar.Close + 0.01}
	premMap["XRPUSDT"] = exchange.PremiumIndexQuote{MarkPrice: nextBar.Close, LastFundingRate: 0.0001}
	dry.OnRealtimeTick("XRPUSDT", nextBar.Close-0.01, nextBar.Close+0.01, nextBar.Close, nextBar.Close, 1, false, t2)

	eng.evaluateDuoBarWithData(context.Background(), t2, filters, volMap, bookMap, premMap, func(sym, interval string, limit int) []model.Candle {
		if sym == "BTCUSDT" && interval == "1d" {
			return slices.Clone(barsBTC)
		}
		if interval == "8h" {
			return slices.Clone(barsXRP2)
		}
		return nil
	})

	dry.Mu.Lock()
	posAfterTrail := dry.OpenPositions["XRPUSDT"]
	if posAfterTrail == nil || !posAfterTrail.CurrentSLPrice.GreaterThan(initialSL) {
		dry.Mu.Unlock()
		t.Fatalf("expected SLV6 trailing SL > initial %s, got %+v", initialSL, posAfterTrail)
	}
	dry.Mu.Unlock()

	// Disable SLV6 entries, drop close below Donch10Low at t3 -> open position must STILL exit H8_DONCH10_EXIT
	eng.cfg.Duo.SLV6.Enabled = false
	eng.evaluatorCfg.SLV6.Enabled = false
	eng.universeCfg = scanner.FromAppConfig(eng.cfg)

	t3 := t2.Add(8 * time.Hour)
	donchLow10 := barsXRP2[len(barsXRP2)-10].Low
	for k := len(barsXRP2) - 9; k < len(barsXRP2); k++ {
		if barsXRP2[k].Low < donchLow10 {
			donchLow10 = barsXRP2[k].Low
		}
	}
	exitPx := donchLow10 - 1.5
	// Set CurrentSL below exitPx so StopLoss tick doesn't preempt Donch10 exit test
	dry.Mu.Lock()
	dry.OpenPositions["XRPUSDT"].CurrentSLPrice = decimal.NewFromFloat(exitPx - 5.0)
	dry.Mu.Unlock()
	breakBar := model.Candle{
		OpenTime: t3.Add(-8 * time.Hour), CloseTime: t3.Add(-time.Millisecond),
		Open: donchLow10 + 1.0, High: donchLow10 + 1.5, Low: exitPx - 0.5, Close: exitPx,
		VolumeBase: 1000, QuoteVolumeUSDT: 15_000_000,
	}
	barsXRP3 := append(append([]model.Candle(nil), barsXRP2...), breakBar)
	bookMap["XRPUSDT"] = model.BookQuote{BestBid: exitPx - 0.01, BestAsk: exitPx + 0.01}
	premMap["XRPUSDT"] = exchange.PremiumIndexQuote{MarkPrice: exitPx, LastFundingRate: 0.0001}
	dry.OnRealtimeTick("XRPUSDT", exitPx-0.01, exitPx+0.01, exitPx, exitPx, 1, false, t3)

	eng.evaluateDuoBarWithData(context.Background(), t3, filters, volMap, bookMap, premMap, func(sym, interval string, limit int) []model.Candle {
		if interval == "8h" {
			return slices.Clone(barsXRP3)
		}
		return nil
	})

	if dry.HasActiveOrderOrPosition("XRPUSDT") {
		t.Fatalf("expected XRPUSDT SLV6 position to exit with H8_DONCH10_EXIT even when SLV6_ENABLED=false")
	}
	select {
	case rec := <-closedCh:
		if rec.ExitReason != "H8_DONCH10_EXIT" {
			t.Fatalf("expected OnTradeClosedFn ExitReason=H8_DONCH10_EXIT, got %+v", rec)
		}
	case <-time.After(2 * time.Second):
		t.Fatalf("timed out waiting for OnTradeClosedFn H8_DONCH10_EXIT callback")
	}
}

func TestBotEngine_BTC1dFetchExact120ClosedBarsParity(t *testing.T) {
	t.Setenv("DRY_RUN_MODE", "true")
	t.Setenv("SLV6_ENABLED", "true")
	cfg, err := config.LoadConfigFile("")
	if err != nil {
		t.Fatalf("LoadConfigFile failed: %v", err)
	}
	dry := broker.NewDryRunBroker(decimal.NewFromFloat(200), broker.DryRunConfig{MaxSlots: cfg.MaxSlots, AccountLeverage: cfg.Leverage})
	defer dry.Close()
	eng := &BotEngine{
		cfg:                  cfg,
		broker:               dry,
		dryRunBroker:         dry,
		evaluatorCfg:         strategy.FromAppConfig(*cfg),
		universeCfg:          scanner.FromAppConfig(cfg),
		candles8h:            make(map[string][]model.Candle),
		candles1d:            make(map[string][]model.Candle),
		slv6LastManaged8hBar: make(map[string]time.Time),
	}

	barEndUTC := time.Date(2026, 8, 19, 8, 0, 0, 0, time.UTC)
	expectedDayEnd := barEndUTC.UTC().Truncate(24 * time.Hour)
	lastClosedOpen := expectedDayEnd.Add(-24 * time.Hour)

	var requestedLimits []int
	fetchFn := func(sym, interval string, limit int) []model.Candle {
		if sym == "BTCUSDT" && interval == "1d" {
			requestedLimits = append(requestedLimits, limit)
			// Simulate Binance returning `limit` candles where the final bar is the still-forming daily bar.
			out := make([]model.Candle, limit)
			closedCount := limit - 1
			for i := 0; i < limit; i++ {
				op := lastClosedOpen.Add(-time.Duration(closedCount-1-i) * 24 * time.Hour)
				px := 60000.0 + float64(i)*100.0
				out[i] = model.Candle{
					OpenTime:  op,
					CloseTime: op.Add(24*time.Hour - time.Millisecond),
					Open:      px - 50,
					High:      px + 100,
					Low:       px - 100,
					Close:     px,
				}
			}
			return out
		}
		return nil
	}

	scanRes := scanner.UniverseScanResult{}
	inputs := eng.collectDuoCycleInputs(context.Background(), barEndUTC, barEndUTC.Add(6*time.Second), scanRes, true, true, true, fetchFn)
	if len(requestedLimits) == 0 || requestedLimits[0] != strategy.SLV6BTC1dHistoryCap+1 {
		t.Fatalf("expected 1d kline request limit=%d (cap+1 for forming bar), got %v", strategy.SLV6BTC1dHistoryCap+1, requestedLimits)
	}
	eng.barMu.Lock()
	cachedLen := len(eng.candles1d["BTCUSDT"])
	cachedLast := eng.candles1d["BTCUSDT"][cachedLen-1].OpenTime
	eng.barMu.Unlock()
	if cachedLen != strategy.SLV6BTC1dHistoryCap || !cachedLast.Equal(lastClosedOpen) || !inputs.btc1dValid {
		t.Fatalf("expected exact %d closed BTC 1d bars ending at %v and valid=true, got len=%d last=%v valid=%v",
			strategy.SLV6BTC1dHistoryCap, lastClosedOpen, cachedLen, cachedLast, inputs.btc1dValid)
	}
}

func TestBotEngine_OpenSLV6PositionPrioritizedAndCatchesUpAfterFetchFailure(t *testing.T) {
	t.Setenv("DRY_RUN_MODE", "true")
	t.Setenv("SLV3_ENABLED", "true")
	t.Setenv("SLV6_ENABLED", "true")
	cfg, err := config.LoadConfigFile("")
	if err != nil {
		t.Fatalf("LoadConfigFile failed: %v", err)
	}
	db, err := storage.OpenDB(":memory:")
	if err != nil {
		t.Fatalf("OpenDB failed: %v", err)
	}
	defer func() { _ = db.Close() }()
	repo := storage.NewRepository(db)

	dry := broker.NewDryRunBroker(decimal.NewFromFloat(200), broker.DryRunConfig{
		MaxSlots:        cfg.MaxSlots,
		AccountLeverage: cfg.Leverage,
	})
	defer dry.Close()

	t0800 := time.Date(2026, 6, 12, 8, 0, 0, 0, time.UTC)
	t1000 := t0800.Add(2 * time.Hour)

	// Open SLV6 position from an earlier bar; Donch10 exit bar closes at 08:00 UTC.
	dry.RestoreOpenPosition(&broker.VirtualOpenPosition{
		ClientOrderID:  "SLV6_CATCHUP_1",
		Symbol:         "XRPUSDT",
		Side:           model.SideLong,
		StrategyID:     strategy.StrategyIDSLV6H8TrendLong,
		Qty:            decimal.NewFromInt(10),
		InitialQty:     decimal.NewFromInt(10),
		EntryPrice:     decimal.NewFromFloat(100.0),
		CurrentSLPrice: decimal.NewFromFloat(80.0),
		InitialSLPrice: decimal.NewFromFloat(80.0),
		LastMarkPrice:  decimal.NewFromFloat(99.0),
		OpenTime:       t0800.Add(-16 * time.Hour),
	})

	closedCh := make(chan broker.TradeClosedRecord, 4)
	dry.OnTradeClosedFn = func(rec broker.TradeClosedRecord) {
		closedCh <- rec
	}

	eng := &BotEngine{
		cfg:                  cfg,
		repo:                 repo,
		broker:               dry,
		dryRunBroker:         dry,
		activeStates:         make(map[string]*model.SymbolState),
		slv2Set:              make(map[string]bool),
		slv3Set:              make(map[string]bool),
		slv4Set:              make(map[string]bool),
		slv5Set:              make(map[string]bool),
		slv6Set:              make(map[string]bool),
		duoQuoteCache:        make(map[string]duoCachedQuote),
		exchangeFilters:      make(map[string]model.ExchangeFilter),
		slGuard:              strategy.NewStoplossGuard(strategy.FromAppConfig(*cfg).StoplossGuard),
		candles1h:            make(map[string][]model.Candle),
		candles2h:            make(map[string][]model.Candle),
		candles4h:            make(map[string][]model.Candle),
		candles8h:            make(map[string][]model.Candle),
		candles1d:            make(map[string][]model.Candle),
		slv6LastManaged8hBar: make(map[string]time.Time),
		evaluatorCfg:         strategy.FromAppConfig(*cfg),
		universeCfg:          scanner.FromAppConfig(cfg),
	}

	barsXRP := make([]model.Candle, 60)
	for i := range barsXRP {
		op := t0800.Add(-time.Duration(60-i) * 8 * time.Hour)
		c := 100.0 + float64(i)*0.5
		if i < 59 {
			barsXRP[i] = model.Candle{
				OpenTime: op, CloseTime: op.Add(8*time.Hour - time.Millisecond),
				Open: c - 0.1, High: c + 0.5, Low: c - 0.5, Close: c,
				VolumeBase: 1000, QuoteVolumeUSDT: 15_000_000,
			}
			continue
		}
		exitClose := barsXRP[49].Low - 2.0
		barsXRP[i] = model.Candle{
			OpenTime: op, CloseTime: op.Add(8*time.Hour - time.Millisecond),
			Open: exitClose + 1.0, High: exitClose + 1.5, Low: exitClose - 0.5, Close: exitClose,
			VolumeBase: 1000, QuoteVolumeUSDT: 15_000_000,
		}
	}
	fSym := model.ExchangeFilter{
		TickSize: decimal.NewFromFloat(0.01), StepSize: decimal.NewFromFloat(0.1),
		MinQty: decimal.NewFromFloat(0.1), MinNotional: decimal.NewFromFloat(5.0),
		OnboardDate: t0800.AddDate(-1, 0, 0),
	}
	filters := map[string]model.ExchangeFilter{"BTCUSDT": fSym, "SOLUSDT": fSym, "XRPUSDT": fSym}
	volMap := map[string]float64{"BTCUSDT": 1_000_000_000, "SOLUSDT": 200_000_000, "XRPUSDT": 40_000_000}
	exitRef := barsXRP[59].Close
	bookMap := map[string]model.BookQuote{
		"SOLUSDT": {BestBid: 99.95, BestAsk: 100.05},
		"XRPUSDT": {BestBid: exitRef - 0.01, BestAsk: exitRef + 0.01},
	}
	premMap := map[string]exchange.PremiumIndexQuote{
		"SOLUSDT": {MarkPrice: 100.0, LastFundingRate: 0.0001},
		"XRPUSDT": {MarkPrice: exitRef, LastFundingRate: 0.0001},
	}

	// Cycle 1 at 08:00 UTC: open SLV6 XRPUSDT 8h fetch must run BEFORE scanner SLV3 SOLUSDT 2h fetch, and fail transiently.
	var callOrder []string
	var orderMu sync.Mutex
	eng.evaluateDuoBarWithData(context.Background(), t0800, filters, volMap, bookMap, premMap, func(sym, interval string, limit int) []model.Candle {
		orderMu.Lock()
		callOrder = append(callOrder, sym+":"+interval)
		orderMu.Unlock()
		return nil // simulate transient 08:00 fetch outage
	})

	orderMu.Lock()
	firstCall := ""
	if len(callOrder) > 0 {
		firstCall = callOrder[0]
	}
	orderMu.Unlock()
	if firstCall != "XRPUSDT:8h" {
		t.Fatalf("expected open SLV6 symbol XRPUSDT:8h prioritized before scanner fetches, got order=%v", callOrder)
	}
	if !dry.HasActiveOrderOrPosition("XRPUSDT") {
		t.Fatalf("expected XRPUSDT still open after 08:00 kline outage")
	}

	// Cycle 2 at 10:00 UTC (non-8h boundary): must catch up missed 08:00 management and execute H8_DONCH10_EXIT.
	eng.evaluateDuoBarWithData(context.Background(), t1000, filters, volMap, bookMap, premMap, func(sym, interval string, limit int) []model.Candle {
		if sym == "XRPUSDT" && interval == "8h" {
			return slices.Clone(barsXRP)
		}
		return nil
	})

	if dry.HasActiveOrderOrPosition("XRPUSDT") {
		t.Fatalf("expected XRPUSDT SLV6 position closed via 10:00 UTC catch-up after 08:00 fetch failure")
	}
	select {
	case rec := <-closedCh:
		if rec.ExitReason != "H8_DONCH10_EXIT" {
			t.Fatalf("expected H8_DONCH10_EXIT on catch-up close, got %+v", rec)
		}
	case <-time.After(2 * time.Second):
		t.Fatalf("timed out waiting for OnTradeClosedFn H8_DONCH10_EXIT catch-up callback")
	}
}

func TestBotEngine_GetTelemetry_S5AActivePodsMeta(t *testing.T) {
	cfg := &config.Config{
		DryRun:                      true,
		Timeframe:                   "15m",
		ScannerInterval:             15 * time.Minute,
		EntryOrderType:              "LIMIT",
		LimitOrderTimeout:           4 * time.Hour,
		RiskPerTradePct:             decimal.NewFromFloat(0.010),
		MaxEffectiveRiskPerTradePct: 0.010,
		MaxSlots:                    6,
		Duo: config.DuoStrategyConfig{
			SLV2: config.DuoSleeveConfig{
				Enabled:        true,
				EntryOrderType: "LIMIT",
				LimitTTL:       4 * time.Hour,
			},
			SLV3: config.DuoSleeveConfig{
				Enabled:        true,
				EntryOrderType: "LIMIT",
				LimitTTL:       4 * time.Hour,
			},
			SLV4: config.DuoSleeveConfig{Enabled: false, RiskScale: 0.50},
			SLV5: config.DuoSleeveConfig{Enabled: false, RiskScale: 0.50},
			SLV6: config.DuoSleeveConfig{
				Enabled:        true,
				EntryOrderType: "MARKET",
				RiskScale:      0.50,
				MaxOwnSlots:    2,
			},
		},
	}
	eng := &BotEngine{cfg: cfg}
	telem := eng.getTelemetry()
	if telem.AllowedSide != "BOTH" {
		t.Fatalf("expected AllowedSide=BOTH, got %s", telem.AllowedSide)
	}
	if len(telem.ActivePods) != 3 {
		t.Fatalf("expected 3 active S5A pods (SLV2, SLV3, SLV6), got %+v", telem.ActivePods)
	}

	p2, p3, p6 := telem.ActivePods[0], telem.ActivePods[1], telem.ActivePods[2]
	if p2.ID != "SLV2" || p2.EntryOrderType != "LIMIT" || p2.LimitTTL != "4h" || p2.RiskPct != 1.0 || p2.MaxSlots != 6 {
		t.Fatalf("unexpected SLV2 pod meta: %+v", p2)
	}
	if p3.ID != "SLV3" || p3.EntryOrderType != "LIMIT" || p3.LimitTTL != "4h" || p3.RiskPct != 1.0 || p3.MaxSlots != 6 {
		t.Fatalf("unexpected SLV3 pod meta: %+v", p3)
	}
	if p6.ID != "SLV6" || p6.EntryOrderType != "MARKET" || p6.LimitTTL != "" || p6.RiskPct != 0.5 || p6.MaxSlots != 2 {
		t.Fatalf("unexpected SLV6 pod meta: %+v", p6)
	}
}

func TestBotEngine_GetTelemetry_RiskParityWithSizing(t *testing.T) {
	makeCfg := func(baseRisk, maxEff, t1Pct, t1Mult, t2Pct, t2Mult float64) *config.Config {
		return &config.Config{
			DryRun:                      true,
			Timeframe:                   "15m",
			ScannerInterval:             15 * time.Minute,
			EntryOrderType:              "MARKET",
			RiskPerTradePct:             decimal.NewFromFloat(baseRisk),
			MaxEffectiveRiskPerTradePct: maxEff,
			Leverage:                    5.0,
			MaxSlots:                    6,
			DDThrottleThresholdPct:      t1Pct,
			DDThrottleRiskMult:          t1Mult,
			DDThrottleTier2ThresholdPct: t2Pct,
			DDThrottleTier2RiskMult:     t2Mult,
			Duo: config.DuoStrategyConfig{
				SLV2: config.DuoSleeveConfig{
					Enabled:          true,
					EntryOrderType:   "MARKET",
					RiskScale:        1.0,
					SLATRMultiplier:  2.0,
					MinSLDistancePct: decimal.NewFromFloat(0.01),
					MaxSLDistancePct: 0.10,
				},
				SLV6: config.DuoSleeveConfig{
					Enabled:          true,
					EntryOrderType:   "MARKET",
					RiskScale:        0.50,
					SLATRMultiplier:  2.0,
					MinSLDistancePct: decimal.NewFromFloat(0.01),
					MaxSLDistancePct: 0.10,
					MaxOwnSlots:      2,
				},
			},
		}
	}

	assertPodMatchesSizing := func(t *testing.T, cfg *config.Config, ddPct float64, stratID, podID string, wantEffPct, wantNomPct float64) {
		t.Helper()
		var dry *broker.DryRunBroker
		if ddPct > 0 {
			peakEq := decimal.NewFromFloat(200.0)
			curEq := peakEq.Mul(decimal.NewFromFloat(1.0 - ddPct))
			dry = broker.NewDryRunBroker(curEq, broker.DryRunConfig{MaxSlots: 6, AccountLeverage: 5.0})
			defer dry.Close()
			dry.Mu.Lock()
			dry.PeakEffectiveEquityUSDT = peakEq
			dry.Mu.Unlock()
		}
		eng := &BotEngine{cfg: cfg, evaluatorCfg: strategy.FromAppConfig(*cfg)}
		if dry != nil {
			eng.broker = dry
			eng.dryRunBroker = dry
		}
		telem := eng.getTelemetry()

		var found bool
		for _, pod := range telem.ActivePods {
			if pod.ID != podID {
				continue
			}
			found = true
			if math.Abs(pod.RiskPct-wantEffPct) > 1e-6 || math.Abs(pod.NominalRiskPct-wantNomPct) > 1e-6 {
				t.Fatalf("%s dd=%.2f: got RiskPct=%.4f NominalRiskPct=%.4f, want eff=%.4f nom=%.4f",
					podID, ddPct, pod.RiskPct, pod.NominalRiskPct, wantEffPct, wantNomPct)
			}

			// Cross-check directly against BuildDuoOrderIntentDetailed (zero fees/slippage so sizing reflects pure equity risk).
			evalCfg := strategy.FromAppConfig(*cfg)
			evalCfg.Sizing.MaxSlotMarginFraction = decimal.NewFromFloat(1.0)
			evalCfg.Sizing.AvailableBalanceBufferFraction = decimal.Zero
			evalCfg.Sizing.MakerFeeRate = decimal.Zero
			evalCfg.Sizing.TakerFeeRate = decimal.Zero
			evalCfg.Sizing.SlippageRate = decimal.Zero
			eq := decimal.NewFromFloat(1000.0)
			snap := model.MarketSnapshot{
				Symbol:               "SOLUSDT",
				BestBid:              100.0,
				BestAsk:              100.0,
				MarkPrice:            100.0,
				PortfolioDrawdownPct: ddPct,
				Filter: model.ExchangeFilter{
					TickSize: decimal.NewFromFloat(0.01),
					StepSize: decimal.NewFromFloat(0.0001),
					MinQty:   decimal.NewFromFloat(0.0001),
				},
			}
			cand := strategy.DuoCandidate{
				Approved:   true,
				StrategyID: stratID,
				Side:       model.SideLong,
				Close:      100.0,
				ATR14:      2.5, // SL = 100 - 2*2.5 = 95 (dist = 5)
			}
			intent, ok, reason, sub := strategy.BuildDuoOrderIntentDetailed(cand, snap, eq, eq, evalCfg)
			if !ok {
				t.Fatalf("BuildDuoOrderIntentDetailed failed: %s/%s", reason, sub)
			}
			actualRiskUSDT := intent.Qty.Mul(decimal.NewFromFloat(5.0))
			actualRiskPct := math.Round(actualRiskUSDT.Div(eq).InexactFloat64()*10000) / 100
			if math.Abs(actualRiskPct-pod.RiskPct) > 1e-6 {
				t.Fatalf("%s telemetry RiskPct=%.4f diverges from sizing engine RiskPct=%.4f", podID, pod.RiskPct, actualRiskPct)
			}
		}
		if !found {
			t.Fatalf("pod %s not found in ActivePods", podID)
		}
	}

	// Case 1 & 2: Base 1.5%, MaxEffective 1.0% -> SLV2 capped at 1.0%; SLV6 RiskScale=0.5 -> 0.5%.
	cfgCap := makeCfg(0.015, 0.010, 0, 0, 0, 0)
	assertPodMatchesSizing(t, cfgCap, 0.0, strategy.StrategyIDSLV2CTA4hLong, "SLV2", 1.0, 0.0)
	assertPodMatchesSizing(t, cfgCap, 0.0, strategy.StrategyIDSLV6H8TrendLong, "SLV6", 0.5, 0.0)

	// Case 3: Base 1.0%, 20% DD with Tier-2 mult 0.55 -> SLV2 effective 0.55%, nominal 1.00%.
	cfgDD := makeCfg(0.010, 0.010, 0.10, 0.75, 0.18, 0.55)
	assertPodMatchesSizing(t, cfgDD, 0.20, strategy.StrategyIDSLV2CTA4hLong, "SLV2", 0.55, 1.00)
}

func TestApplyUniverseScan_DoesNotRefreshCycleHeartbeat(t *testing.T) {
	e := &BotEngine{
		cfg: &config.Config{
			Timeframe: "15m",
			Duo: config.DuoStrategyConfig{
				MinListingAgeDays: 180,
				SLV2:              config.DuoSleeveConfig{Enabled: true, TopN: 60, MinVolume24hUSDT: 100_000_000},
				SLV3:              config.DuoSleeveConfig{Enabled: true, TopN: 250, MinVolume24hUSDT: 25_000_000},
			},
		},
		universeCfg:   scanner.UniverseConfig{SLV2Enabled: true, SLV2TopN: 60, SLV2MinVol24h: 100_000_000},
		activeStates:  make(map[string]*model.SymbolState),
		duoQuoteCache: make(map[string]duoCachedQuote),
	}
	stale := time.Now().UTC().Add(-3 * time.Hour).Unix()
	e.lastCycleCompletedAtUnix.Store(stale)
	e.applyUniverseScan(map[string]model.ExchangeFilter{}, map[string]float64{}, map[string]model.BookQuote{}, nil, time.Now().UTC())
	if got := e.lastCycleCompletedAtUnix.Load(); got != stale {
		t.Fatalf("expected applyUniverseScan NOT to update lastCycleCompletedAtUnix; want %d, got %d", stale, got)
	}
}

func TestInitDryRunBroker_PositionLoadErrorLatchesFailClosed(t *testing.T) {
	db, err := storage.OpenDB(":memory:")
	if err != nil {
		t.Fatalf("OpenDB failed: %v", err)
	}
	baseRepo := storage.NewRepository(db)
	// Insert a corrupt decimal row into dryrun_open_positions so GetAllDryRunPositions returns an error.
	if _, err := db.RawConn().Exec(`INSERT INTO dryrun_open_positions (
		client_order_id, symbol, side, strategy_id, qty, initial_qty, entry_price, entry_fee,
		current_sl_price, initial_sl_price, tp_price, tp1_price, is_tp1_hit, atr_at_entry,
		last_mark_price, mark_updated_at_utc, opened_at_utc, is_breakeven_moved, protection_tier,
		signal_audit_id, max_mae, max_mfe, peak_price, funding_paid, last_funding_epoch
	) VALUES ('BAD1','ETHUSDT','LONG','SLV2','not-a-decimal','0.1','3000','0','2900','2900','0','0',0,'10','3000',
		'2026-12-24T00:00:00Z','2026-12-24T00:00:00Z',0,0,0,0,0,'3000','0',0)`); err != nil {
		t.Fatalf("insert corrupt dryrun row failed: %v", err)
	}
	defer func() { _ = db.Close() }()

	cfg := &config.Config{
		Env:              config.EnvTestnet,
		DryRun:           true,
		InitialEquity:    decimal.NewFromFloat(200),
		MaxSlots:         6,
		MaxDailyDrawdown: -0.03,
		Leverage:         5,
	}
	e := &BotEngine{
		cfg:                cfg,
		repo:               baseRepo,
		slv2CooldownExits:  make(map[string]storage.RecentExitRecord),
		slv3CooldownExits:  make(map[string]storage.RecentExitRecord),
		slv4CooldownExits:  make(map[string]storage.RecentExitRecord),
		slv5CooldownExits:  make(map[string]storage.RecentExitRecord),
		slv6CooldownExits:  make(map[string]storage.RecentExitRecord),
		activeStates:       make(map[string]*model.SymbolState),
		exchangeFilters:    make(map[string]model.ExchangeFilter),
	}
	e.initDryRunBroker(context.Background(), map[string]protection.StrategyExitProfile{}, time.Now().UTC())
	defer e.dryRunBroker.Close()

	e.dryRunBroker.Mu.Lock()
	recFailed := e.dryRunBroker.RiskStateRecoveryFailed
	reason := e.dryRunBroker.RiskStateRecoveryReason
	e.dryRunBroker.Mu.Unlock()
	if !recFailed || !strings.Contains(reason, "dryrun_boot_load_positions") {
		t.Fatalf("expected dry-run boot load failure to latch RiskStateRecoveryFailed, got recFailed=%v reason=%q", recFailed, reason)
	}
}

func TestEvaluateDuoCycleWithRetry_RetriesAndAlertsOnExhaustion(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusInternalServerError)
	}))
	defer srv.Close()

	var alertHits atomic.Int32
	alertSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		alertHits.Add(1)
		w.WriteHeader(http.StatusOK)
	}))
	defer alertSrv.Close()

	client := exchange.NewClient(srv.URL, "", "")
	e := &BotEngine{
		cfg: &config.Config{
			Duo: config.DuoStrategyConfig{SLV2: config.DuoSleeveConfig{Enabled: true}},
		},
		client:   client,
		broker:   broker.NewDryRunBroker(decimal.NewFromFloat(200), broker.DryRunConfig{MaxSlots: 3}),
		notifier: notify.New(alertSrv.URL, ""),
	}
	defer e.broker.(*broker.DryRunBroker).Close()

	ok := e.evaluateDuoCycleWithRetry(context.Background(), 1, 10*time.Millisecond)
	if ok {
		t.Fatalf("expected evaluateDuoCycleWithRetry to return false on persistent HTTP 500")
	}
	deadline := time.Now().Add(2 * time.Second)
	for alertHits.Load() == 0 && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	if alertHits.Load() == 0 {
		t.Fatalf("expected critical alert webhook after retry exhaustion")
	}
}

func TestReconcileLivePositionsAtBoot_RecoversIntentAndSweepsFlatOrphanAlgoOrders(t *testing.T) {
	var canceledAlgoIDs []int64
	var placedSLPrice string
	var mu sync.Mutex

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch {
		case r.URL.Path == "/fapi/v1/exchangeInfo":
			_, _ = w.Write([]byte(`{"symbols":[{"symbol":"SOLUSDT","contractType":"PERPETUAL","status":"TRADING","filters":[{"filterType":"PRICE_FILTER","tickSize":"0.1"},{"filterType":"LOT_SIZE","stepSize":"0.1","minQty":"0.1"},{"filterType":"MIN_NOTIONAL","notional":"5"}]}]}`))
		case r.URL.Path == "/fapi/v2/account":
			_, _ = w.Write([]byte(`{"totalWalletBalance":"200","availableBalance":"180","totalUnrealizedProfit":"0","positions":[{"symbol":"SOLUSDT","positionAmt":"1.0","entryPrice":"100.0","unrealizedProfit":"0"}]}`))
		case r.URL.Path == "/fapi/v2/positionRisk":
			_, _ = w.Write([]byte(`[{"symbol":"SOLUSDT","positionAmt":"1.0","entryPrice":"100.0","unRealizedProfit":"0","liquidationPrice":"50.0"}]`))
		case r.URL.Path == "/fapi/v1/openOrders":
			_, _ = w.Write([]byte(`[]`))
		case r.URL.Path == "/fapi/v1/openAlgoOrders" && r.Method == http.MethodGet:
			if r.URL.Query().Get("symbol") == "SOLUSDT" {
				_, _ = w.Write([]byte(`[]`))
				return
			}
			_, _ = w.Write([]byte(`[
				{"algoId":701,"clientAlgoId":"ALGOSL_R_FLAT_1","symbol":"FLATUSDT","side":"SELL","orderType":"STOP_MARKET","triggerPrice":"10"},
				{"algoId":702,"clientAlgoId":"MANUAL_FLAT_1","symbol":"FLATUSDT","side":"SELL","orderType":"STOP_MARKET","triggerPrice":"10"}
			]`))
		case r.URL.Path == "/fapi/v1/algoOrder" && r.Method == http.MethodDelete:
			_ = r.ParseForm()
			mu.Lock()
			if r.URL.Query().Get("algoId") == "701" || r.Form.Get("algoId") == "701" {
				canceledAlgoIDs = append(canceledAlgoIDs, 701)
			} else {
				canceledAlgoIDs = append(canceledAlgoIDs, 702)
			}
			mu.Unlock()
			_, _ = w.Write([]byte(`{"algoId":701,"code":200}`))
		case r.URL.Path == "/fapi/v1/algoOrder" && r.Method == http.MethodPost:
			_ = r.ParseForm()
			mu.Lock()
			placedSLPrice = r.Form.Get("triggerPrice")
			mu.Unlock()
			_, _ = w.Write([]byte(`{"algoId":901,"clientAlgoId":"ALGOSL_R_SOLUSDT_1","algoStatus":"NEW"}`))
		default:
			_, _ = w.Write([]byte(`{}`))
		}
	}))
	defer srv.Close()

	db, err := storage.OpenDB(":memory:")
	if err != nil {
		t.Fatalf("OpenDB failed: %v", err)
	}
	defer func() { _ = db.Close() }()
	repo := storage.NewRepository(db)
	ctx := context.Background()

	if err := repo.SaveLiveEntryIntent(ctx, storage.StoredLiveEntryIntent{
		ClientOrderID:  "BOOT_INT_1",
		Symbol:         "SOLUSDT",
		Side:           "LONG",
		StrategyID:     "SLV2_CTA4H_L_100M",
		EntryOrderType: "LIMIT",
		Qty:            decimal.NewFromFloat(1.0),
		LimitPrice:     decimal.NewFromFloat(100.0),
		SLPrice:        decimal.NewFromFloat(94.23), // quantized down to 0.1 tick -> 94.2
		ATRAtEntry:     decimal.NewFromFloat(2.0),
		CreatedAt:      time.Now().UTC().Add(-2 * time.Minute),
	}); err != nil {
		t.Fatalf("SaveLiveEntryIntent failed: %v", err)
	}

	cfg := &config.Config{
		Env:                  config.EnvTestnet,
		DryRun:               false,
		APIKey:               "k",
		SecretKey:            "s",
		RestBaseURL:          srv.URL,
		InitialEquity:        decimal.NewFromFloat(200),
		MaxSlots:             6,
		MaxDailyDrawdown:     -0.03,
		Leverage:             5,
		OrphanPositionPolicy: "CLOSE_IMMEDIATELY",
	}
	client := exchange.NewClient(srv.URL, "k", "s")
	e := &BotEngine{
		cfg:                cfg,
		repo:               repo,
		client:             client,
		slv2CooldownExits:  make(map[string]storage.RecentExitRecord),
		slv3CooldownExits:  make(map[string]storage.RecentExitRecord),
		slv4CooldownExits:  make(map[string]storage.RecentExitRecord),
		slv5CooldownExits:  make(map[string]storage.RecentExitRecord),
		slv6CooldownExits:  make(map[string]storage.RecentExitRecord),
		activeStates:       make(map[string]*model.SymbolState),
		exchangeFilters:    make(map[string]model.ExchangeFilter),
	}
	e.initLiveBroker(map[string]protection.StrategyExitProfile{})
	defer e.liveBroker.Close()

	e.preloadExchangeFiltersAtBoot(ctx)
	e.reconcileLivePositionsAtBoot(ctx, repo)

	e.liveBroker.Mu.Lock()
	strat := e.liveBroker.PositionStrategyIDs["SOLUSDT"]
	atr := e.liveBroker.ATRAtEntry["SOLUSDT"]
	prot := e.liveBroker.Protections["SOLUSDT"]
	e.liveBroker.Mu.Unlock()

	if strat != "SLV2_CTA4H_L_100M" || !atr.Equal(decimal.NewFromFloat(2.0)) {
		t.Fatalf("expected intent metadata recovered, got strat=%q atr=%s", strat, atr)
	}
	if prot == nil || prot.SLStatus != model.ProtectionAcked || prot.SLOrderID != 901 {
		t.Fatalf("expected immediate quantized SL repair ACKED (901), got %+v", prot)
	}
	mu.Lock()
	defer mu.Unlock()
	if placedSLPrice != "94.2" {
		t.Fatalf("expected quantized planned SL triggerPrice=94.2 (NOT 1.5%% fallback), got %q", placedSLPrice)
	}
	if !slices.Equal(canceledAlgoIDs, []int64{701}) {
		t.Fatalf("expected only bot-owned flat algo order 701 canceled (manual 702 untouched), got %v", canceledAlgoIDs)
	}
	remIntents, err := repo.GetAllLiveEntryIntents(ctx)
	if err != nil || len(remIntents) != 0 {
		t.Fatalf("expected consumed intent deleted after boot recovery, got len=%d err=%v", len(remIntents), err)
	}
}
