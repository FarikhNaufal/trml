package main

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/shopspring/decimal"
	"trml/internal/broker"
	"trml/internal/config"
	"trml/internal/exchange"
	"trml/internal/model"
	"trml/internal/scanner"
	"trml/internal/storage"
	"trml/internal/strategy"
)

func makeTest8hSeries(endUTC time.Time, count int, startPx, step, vol float64) []model.Candle {
	out := make([]model.Candle, count)
	for i := range out {
		op := endUTC.Add(-time.Duration(count-i) * 8 * time.Hour)
		c := startPx + float64(i)*step
		out[i] = model.Candle{
			OpenTime:        op,
			CloseTime:       op.Add(8*time.Hour - time.Millisecond),
			Open:            c + 0.1,
			High:            c + 0.5,
			Low:             c - 0.5,
			Close:           c,
			VolumeBase:      1000,
			QuoteVolumeUSDT: vol,
		}
	}
	return out
}

func TestBotEngine_SLV7EntryStaleBTCGuardAndOpenPositionBTCFetch(t *testing.T) {
	t.Setenv("DRY_RUN_MODE", "true")
	t.Setenv("SLV2_ENABLED", "false")
	t.Setenv("SLV3_ENABLED", "false")
	t.Setenv("SLV6_ENABLED", "false")
	t.Setenv("SLV7_ENABLED", "true")
	t.Setenv("SLV7_ENTRY_ORDER_TYPE", "MARKET")
	t.Setenv("MAX_SLOTS", "8")
	t.Setenv("MAX_DIRECTIONAL_SLOTS", "6")
	t.Setenv("SLV7_RESERVE_CORE_SLOTS", "2")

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

	eng := &BotEngine{
		cfg:                  cfg,
		repo:                 repo,
		broker:               dry,
		dryRunBroker:         dry,
		activeStates:         make(map[string]*model.SymbolState),
		slv2Set:              make(map[string]bool),
		slv3Set:              make(map[string]bool),
		slv6Set:              make(map[string]bool),
		slv7Set:              make(map[string]bool),
		duoQuoteCache:        make(map[string]duoCachedQuote),
		exchangeFilters:      make(map[string]model.ExchangeFilter),
		slGuard:              strategy.NewStoplossGuard(strategy.FromAppConfig(*cfg).StoplossGuard),
		candles2h:            make(map[string][]model.Candle),
		candles4h:            make(map[string][]model.Candle),
		candles8h:            make(map[string][]model.Candle),
		candles1d:            make(map[string][]model.Candle),
		slv6LastManaged8hBar: make(map[string]time.Time),
		evaluatorCfg:         strategy.FromAppConfig(*cfg),
		universeCfg:          scanner.FromAppConfig(cfg),
	}

	t0800 := time.Date(2026, 6, 12, 8, 0, 0, 0, time.UTC)
	altBars := makeTest8hSeries(t0800, 60, 120.0, -0.8, 12_000_000)
	altBars[len(altBars)-1].Close -= 4.0
	altBars[len(altBars)-1].Low = altBars[len(altBars)-1].Close - 0.5
	btcBars := makeTest8hSeries(t0800, 60, 50000.0, 200.0, 500_000_000)

	fSym := model.ExchangeFilter{
		TickSize: decimal.NewFromFloat(0.01), StepSize: decimal.NewFromFloat(0.1),
		MinQty: decimal.NewFromFloat(0.1), MinNotional: decimal.NewFromFloat(5.0),
		OnboardDate: t0800.AddDate(-1, 0, 0),
	}
	filters := map[string]model.ExchangeFilter{"BTCUSDT": fSym, "DOGEUSDT": fSym}
	volMap := map[string]float64{"BTCUSDT": 1_000_000_000, "DOGEUSDT": 40_000_000}
	lastAlt := altBars[len(altBars)-1].Close
	bookMap := map[string]model.BookQuote{
		"DOGEUSDT": {BestBid: lastAlt - 0.01, BestAsk: lastAlt + 0.01},
	}
	premMap := map[string]exchange.PremiumIndexQuote{
		"DOGEUSDT": {MarkPrice: lastAlt, LastFundingRate: 0.0001},
	}

	// 1. Missing BTC 8h bars must fail closed with STALE_BTC_8H_CANDLE and open zero positions.
	eng.evaluateDuoBarWithData(context.Background(), t0800, filters, volMap, bookMap, premMap, func(sym, interval string, limit int) []model.Candle {
		if sym == "DOGEUSDT" && interval == "8h" {
			return altBars
		}
		return nil
	})
	if len(dry.GetActivePositions()) != 0 {
		t.Fatalf("expected 0 positions when BTC 8h bars missing, got %+v", dry.GetActivePositions())
	}

	// 2. With fresh BTC 8h bars, SLV7 enters SHORT cleanly.
	var mu sync.Mutex
	var fetchedSyms []string
	eng.evaluateDuoBarWithData(context.Background(), t0800, filters, volMap, bookMap, premMap, func(sym, interval string, limit int) []model.Candle {
		mu.Lock()
		fetchedSyms = append(fetchedSyms, sym+":"+interval)
		mu.Unlock()
		if interval != "8h" {
			return nil
		}
		if sym == "BTCUSDT" {
			return btcBars
		}
		if sym == "DOGEUSDT" {
			return altBars
		}
		return nil
	})
	positions := dry.GetActivePositions()
	if len(positions) != 1 || positions[0].StrategyID != strategy.StrategyIDSLV7Idio8hShort || positions[0].Side != "SHORT" {
		t.Fatalf("expected 1 open SLV7 SHORT position, got %+v (fetched=%v)", positions, fetchedSyms)
	}

	// 3. Backdate position OpenTime to t0800 (dryrun stamps wall-clock time on market fill) and verify
	// open SLV7 pending check requests BTCUSDT 8h candles even after SLV7 entries are disabled.
	dry.Mu.Lock()
	if p := dry.OpenPositions["DOGEUSDT"]; p != nil {
		p.OpenTime = t0800
	}
	dry.Mu.Unlock()
	eng.evaluatorCfg.SLV7.Enabled = false
	t1600 := t0800.Add(8 * time.Hour)
	pending, needBTC := eng.pendingOpen8hSymbols(t1600)
	if len(pending) != 1 || pending[0] != "DOGEUSDT" || !needBTC {
		t.Fatalf("expected pending=[DOGEUSDT] needBTC=true, got pending=%v needBTC=%v", pending, needBTC)
	}
	// Verify prune keeps BTCUSDT 8h history while SLV7 position is open.
	eng.pruneBarHistoryMaps(nil, nil, nil, nil)
	eng.barMu.Lock()
	_, hasBTC := eng.candles8h["BTCUSDT"]
	eng.barMu.Unlock()
	if !hasBTC {
		t.Fatalf("expected pruneBarHistoryMaps to preserve BTCUSDT 8h cache while SLV7 position is open")
	}

	// 4. Verify SLV7 bar management exits open SHORT when ratio pops above Donch10 high.
	altExit := makeTest8hSeries(t1600, 60, 120.0, -0.8, 12_000_000)
	altExit[len(altExit)-1].Close += 12.0
	btcExit := makeTest8hSeries(t1600, 60, 50000.0, 200.0, 500_000_000)
	eng.manageOpenSLV6Positions(t1600, map[string][]model.Candle{
		"BTCUSDT":  btcExit,
		"DOGEUSDT": altExit,
	}, duoQuoteWindow{
		premMap: map[string]exchange.PremiumIndexQuote{
			"DOGEUSDT": {MarkPrice: altExit[len(altExit)-1].Close},
		},
	})
	if len(dry.GetActivePositions()) != 0 {
		t.Fatalf("expected SLV7 SHORT position closed on ratio Donch10 exit, got %+v", dry.GetActivePositions())
	}
}
