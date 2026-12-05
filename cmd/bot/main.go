package main

import (
	"context"
	"fmt"
	"log/slog"
	"math"
	"os"
	"os/signal"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/shopspring/decimal"
	"trml/internal/broker"
	"trml/internal/broker/protection"
	"trml/internal/config"
	"trml/internal/exchange"
	"trml/internal/indicator"
	"trml/internal/model"
	"trml/internal/scanner"
	"trml/internal/storage"
	"trml/internal/strategy"
	"trml/internal/web"
	"trml/internal/ws"
)

const (
	BenchmarkSymbol             = scanner.BenchmarkSymbol
	maxBookTickerStreamsPerConn = 24
	maxMarketStreamsPerConn     = 90
	maxIdleStreamAltCoins       = 16
)

type duoCachedQuote struct {
	MarkPrice     float64
	FundingRate   float64
	SpreadPct     float64
	Volume24hUSDT float64
	UpdatedAt     time.Time
}

type duoAuditRecord struct {
	sym           string
	snap          model.MarketSnapshot
	cand          strategy.DuoCandidate
	intent        model.OrderIntent
	approved      bool
	decision      string
	reason        string
	subReason     string
	needLiveNet   bool
	liveOrigLimit decimal.Decimal
	liveStartAtt  int
}

type sleeveSlotCounter interface {
	GetActiveSlotCountByFilter(match func(strategyID string) bool) int
}

type sideSlotCounter interface {
	GetActiveSideSlotCount(side model.Side) int
}

type BotEngine struct {
	cfg          *config.Config
	repo         storage.Repository
	client       *exchange.Client
	broker       broker.ExecutionBroker
	dryRunBroker *broker.DryRunBroker
	liveBroker   *broker.BinanceLiveBroker

	statesMu          sync.RWMutex
	activeStates      map[string]*model.SymbolState
	slv2Symbols       []string
	slv2Set           map[string]bool
	slv3Symbols       []string
	slv3Set           map[string]bool
	slv4Symbols       []string
	slv4Set           map[string]bool
	slv5Symbols       []string
	slv5Set           map[string]bool
	duoQuoteCache     map[string]duoCachedQuote
	lastStreamSymbols []string
	lastScanDiag      scanner.UniverseDiagnostics
	lastScanAt        time.Time
	hasScanDiag       bool

	lastBTCRegime        strategy.BTC4hRegime
	lastBTCRegimeValid   bool
	lastBTCRegimeBarOpen time.Time
	lastBTCER20          float64
	lastBTCRet24hPct     float64

	filtersMu        sync.RWMutex
	exchangeFilters  map[string]model.ExchangeFilter
	fundingIntervals map[string]float64

	cooldownMu        sync.RWMutex
	slv2CooldownExits map[string]storage.RecentExitRecord
	slv3CooldownExits map[string]storage.RecentExitRecord
	slv4CooldownExits map[string]storage.RecentExitRecord
	slv5CooldownExits map[string]storage.RecentExitRecord
	slGuard           *strategy.StoplossGuard
	lastBaseEntryMu   sync.Mutex
	lastBaseEntryTime time.Time

	evaluatorCfg strategy.EvaluatorConfig
	universeCfg  scanner.UniverseConfig

	verifiedMu       sync.RWMutex
	verifiedSymbols  map[string]time.Time
	oneWayVerifiedAt time.Time
	rootCtx          context.Context
	streamCtx        context.Context
	streamCancel     context.CancelFunc
	publicDynStream  *ws.ShardedDynamicStream
	marketDynStream  *ws.ShardedDynamicStream
	streamMu         sync.Mutex
	streamWg         sync.WaitGroup

	barMu           sync.Mutex
	candles1h       map[string][]model.Candle
	candles2h       map[string][]model.Candle
	candles4h       map[string][]model.Candle
	lastEvalBarUnix atomic.Int64

	shuttingDown atomic.Bool
	evalSubmitMu sync.Mutex
	evalWg       sync.WaitGroup
}

func main() {
	fmt.Println("==================================================================")
	fmt.Println("TRML Binance USDⓈ-M Futures Bot (D1_DUO_PURE)")
	fmt.Println("==================================================================")

	cfg, err := config.LoadConfig()
	if err != nil {
		slog.Error("failed to load configuration", "err", err)
		os.Exit(1)
	}

	var logLevel slog.Level
	switch cfg.LogLevel {
	case "DEBUG":
		logLevel = slog.LevelDebug
	case "WARN":
		logLevel = slog.LevelWarn
	case "ERROR":
		logLevel = slog.LevelError
	default:
		logLevel = slog.LevelInfo
	}
	slog.SetDefault(slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: logLevel})))

	slog.Info("configuration loaded",
		"env", cfg.Env,
		"dryRun", cfg.DryRun,
		"slv2Enabled", cfg.Duo.SLV2.Enabled,
		"slv3Enabled", cfg.Duo.SLV3.Enabled,
		"slv4Enabled", cfg.Duo.SLV4.Enabled,
		"slv5Enabled", cfg.Duo.SLV5.Enabled,
		"maxSlots", cfg.MaxSlots,
		"minListingAgeDays", cfg.Duo.MinListingAgeDays,
	)

	db, err := storage.OpenDB(cfg.DatabasePath)
	if err != nil {
		slog.Error("failed to initialize sqlite database", "path", cfg.DatabasePath, "err", err)
		os.Exit(1)
	}
	defer func() {
		_ = db.Close()
		slog.Info("database connection closed")
	}()
	repo := storage.NewRepository(db)

	stateMode := "LIVE"
	if cfg.DryRun {
		stateMode = "DRY_RUN"
	}

	webReader, err := web.OpenReadOnlyReader(cfg.DatabasePath, cfg.Leverage, stateMode)
	if err != nil {
		slog.Error("failed to initialize read-only web reader", "path", cfg.DatabasePath, "err", err)
		os.Exit(1)
	}
	defer func() {
		_ = webReader.Close()
		slog.Info("web reader closed")
	}()

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	client := exchange.NewClient(cfg.RestBaseURL, cfg.APIKey, cfg.SecretKey)
	if cfg.RecvWindowMS > 0 {
		client.RecvWindow = cfg.RecvWindowMS
	}

	evalCfg := strategy.FromAppConfig(*cfg)
	allExitProfiles := strategy.BuildDuoExitProfiles(cfg)
	engine := &BotEngine{
		cfg:               cfg,
		repo:              repo,
		client:            client,
		rootCtx:           ctx,
		activeStates:      make(map[string]*model.SymbolState),
		slv2Set:           make(map[string]bool),
		slv3Set:           make(map[string]bool),
		slv4Set:           make(map[string]bool),
		slv5Set:           make(map[string]bool),
		duoQuoteCache:     make(map[string]duoCachedQuote),
		exchangeFilters:   make(map[string]model.ExchangeFilter),
		slv2CooldownExits: make(map[string]storage.RecentExitRecord),
		slv3CooldownExits: make(map[string]storage.RecentExitRecord),
		slv4CooldownExits: make(map[string]storage.RecentExitRecord),
		slv5CooldownExits: make(map[string]storage.RecentExitRecord),
		slGuard:           strategy.NewStoplossGuard(evalCfg.StoplossGuard),
		verifiedSymbols:   make(map[string]time.Time),
		candles1h:         make(map[string][]model.Candle),
		candles2h:         make(map[string][]model.Candle),
		candles4h:         make(map[string][]model.Candle),
		evaluatorCfg:      evalCfg,
		universeCfg:       scanner.FromAppConfig(cfg),
	}

	nowUTC := time.Now().UTC()
	if cfg.Duo.SLV2.Enabled && cfg.Duo.SLV2.CooldownMinutes > 0 {
		cutoff := nowUTC.Add(-time.Duration(cfg.Duo.SLV2.CooldownMinutes) * time.Minute)
		if exits, err := repo.GetRecentExitsByStrategyForMode(ctx, stateMode, strategy.StrategyIDSLV2CTA4hLong, cutoff); err == nil && len(exits) > 0 {
			engine.cooldownMu.Lock()
			for sym, rec := range exits {
				engine.slv2CooldownExits[sym] = rec
			}
			engine.cooldownMu.Unlock()
			slog.Info("hydrated SLV2 cooldowns from trade ledger", "mode", stateMode, "count", len(exits), "since", cutoff)
		}
	}
	if cfg.Duo.SLV3.Enabled && cfg.Duo.SLV3.CooldownMinutes > 0 {
		cutoff := nowUTC.Add(-time.Duration(cfg.Duo.SLV3.CooldownMinutes) * time.Minute)
		if exits, err := repo.GetRecentExitsByStrategyForMode(ctx, stateMode, strategy.StrategyIDSLV3Trend2hShort, cutoff); err == nil && len(exits) > 0 {
			engine.cooldownMu.Lock()
			for sym, rec := range exits {
				engine.slv3CooldownExits[sym] = rec
			}
			engine.cooldownMu.Unlock()
			slog.Info("hydrated SLV3 cooldowns from trade ledger", "mode", stateMode, "count", len(exits), "since", cutoff)
		}
	}
	if cfg.Duo.SLV4.Enabled && cfg.Duo.SLV4.CooldownMinutes > 0 {
		cutoff := nowUTC.Add(-time.Duration(cfg.Duo.SLV4.CooldownMinutes) * time.Minute)
		if exits, err := repo.GetRecentExitsByStrategyForMode(ctx, stateMode, strategy.StrategyIDSLV4Carry4hLong, cutoff); err == nil && len(exits) > 0 {
			engine.cooldownMu.Lock()
			for sym, rec := range exits {
				engine.slv4CooldownExits[sym] = rec
			}
			engine.cooldownMu.Unlock()
			slog.Info("hydrated SLV4 cooldowns from trade ledger", "mode", stateMode, "count", len(exits), "since", cutoff)
		}
	}
	if cfg.Duo.SLV5.Enabled && cfg.Duo.SLV5.CooldownMinutes > 0 {
		cutoff := nowUTC.Add(-time.Duration(cfg.Duo.SLV5.CooldownMinutes) * time.Minute)
		if exits, err := repo.GetRecentExitsByStrategyForMode(ctx, stateMode, strategy.StrategyIDSLV5Pullback1hShort, cutoff); err == nil && len(exits) > 0 {
			engine.cooldownMu.Lock()
			for sym, rec := range exits {
				engine.slv5CooldownExits[sym] = rec
			}
			engine.cooldownMu.Unlock()
			slog.Info("hydrated SLV5 cooldowns from trade ledger", "mode", stateMode, "count", len(exits), "since", cutoff)
		}
	}
	if evalCfg.StoplossGuard.TradeLimit > 0 && evalCfg.StoplossGuard.Lookback > 0 {
		slCutoff := nowUTC.Add(-(evalCfg.StoplossGuard.Lookback + evalCfg.StoplossGuard.StopDuration))
		if slTimes, err := repo.GetRecentStopLossTimesForMode(ctx, stateMode, slCutoff); err == nil && len(slTimes) > 0 {
			slices.SortFunc(slTimes, func(a, b time.Time) int { return a.Compare(b) })
			for _, ts := range slTimes {
				engine.slGuard.RecordStopLoss(ts)
			}
			if paused, until := engine.slGuard.IsPaused(nowUTC); paused {
				slog.Warn("hydrated active StoplossGuard pause from trade ledger", "mode", stateMode, "slCount", len(slTimes), "pausedUntil", until)
			}
		}
	}

	if cfg.DryRun {
		slog.Info("initializing Heuristic Dry-Run Volume-Through-Limit Simulator")
		initialEquity := cfg.InitialEquity
		if initialEquity.LessThanOrEqual(decimal.Zero) {
			initialEquity = decimal.NewFromFloat(1000.0)
		}

		epochDay := nowUTC.Unix() / 86400
		startEq, realEq, breakerHit, found, _ := repo.GetDailyStateForMode(ctx, "DRY_RUN", epochDay)
		if found && startEq.GreaterThan(decimal.Zero) {
			slog.Info("recovered daily state from database", "mode", "DRY_RUN", "startEquity", startEq, "realizedEquity", realEq, "breakerTripped", breakerHit)
			if realEq.GreaterThan(decimal.Zero) {
				initialEquity = realEq
			}
		} else {
			_, lastRealEq, _, _, latestFound, _ := repo.GetLatestDailyStateForMode(ctx, "DRY_RUN")
			if latestFound && lastRealEq.GreaterThan(decimal.Zero) {
				slog.Info("recovered daily state from previous session", "mode", "DRY_RUN", "realizedEquity", lastRealEq)
				initialEquity = lastRealEq
			}
		}

		makerFeeFloat, _ := cfg.MakerFeeRate.Float64()
		takerFeeFloat, _ := cfg.TakerFeeRate.Float64()
		slippageFloat, _ := cfg.SlippageRate.Float64()

		dryRunCfg := broker.DryRunConfig{
			MaxSlots:               cfg.MaxSlots,
			MaxDailyDrawdownPct:    cfg.MaxDailyDrawdown,
			MaxWeeklyDrawdownPct:   cfg.MaxWeeklyDrawdown,
			AccountLeverage:        cfg.Leverage,
			PartialTPEnabled:       false,
			Tier1BEEnabled:         false,
			Tier2ProfitLockEnabled: false,
			TrailingEnabled:        cfg.TrailingEnabled,
			ChandelierTrailing:     cfg.ChandelierTrailing,
			TrailingActivateATR:    cfg.TrailingActivateATR,
			TrailingDistanceATR:    cfg.TrailingDistanceATR,
			MinBreakEvenOffsetPct:  0.0010,
			LimitOrderTimeout:      cfg.LimitOrderTimeout,
			MaxHoldingDuration:     cfg.MaxHoldingDuration,
			StaleLossExitDuration:  cfg.StaleLossExitDuration,
			MaxMarkStaleness:       cfg.MaxMarkStaleness,
			MakerFeeRate:           makerFeeFloat,
			TakerFeeRate:           takerFeeFloat,
			SlippageRate:           slippageFloat,
			SLGapFillEnabled:       cfg.SLGapFillEnabled,
			EntryOrderType:         cfg.EntryOrderType,
			MaxEntryRepegAttempts:  resolveBrokerRepegAttempts(cfg.EntryRepegMaxAttempts),
			MaxEntryRepegDriftPct:  cfg.EntryRepegMaxDriftPct,
			StrategyExitProfiles:   allExitProfiles,
		}
		engine.dryRunBroker = broker.NewDryRunBroker(initialEquity, dryRunCfg)
		defer engine.dryRunBroker.Close()
		if !cfg.ResetPeakEquityOnBoot {
			if peakEq, okPeak, errPeak := repo.GetPeakEquityForMode(ctx, "DRY_RUN"); errPeak == nil && okPeak {
				engine.dryRunBroker.SetPeakEffectiveEquityUSDT(peakEq)
				if dd := engine.dryRunBroker.GetDrawdownFromPeakPct(); cfg.DDThrottleThresholdPct > 0 && dd >= cfg.DDThrottleThresholdPct {
					slog.Warn("hydrated dry-run peak equity puts current equity inside drawdown throttle (set RESET_PEAK_EQUITY_ON_BOOT=true if starting a fresh capital baseline)",
						"peakEquity", peakEq, "currentEquity", engine.dryRunBroker.GetEffectiveTotalEquityUSDT(), "drawdownPct", dd*100.0)
				}
			}
		}
		engine.dryRunBroker.OnStrategyCooldownRecordedFn = func(symbol, strategyID string, closedAt time.Time, exitReason string) {
			engine.recordSymbolExitForStrategy(symbol, strategyID, closedAt, exitReason)
		}
		engine.dryRunBroker.OnTradeClosedFn = func(rec broker.TradeClosedRecord) {
			slog.Info("TRADE CLOSED (DRY-RUN)", "symbol", rec.Symbol, "side", rec.Side, "strategyID", rec.StrategyID, "pnl", rec.NetPnL, "reason", rec.ExitReason, "maePct", rec.MAE, "mfePct", rec.MFE, "signalAuditID", rec.SignalAuditID)
			if err := repo.LogTradeForMode(context.Background(), "DRY_RUN", rec.ClientOrderID, rec.Symbol, rec.Side, rec.Qty, rec.EntryPrice, rec.ExitPrice, rec.SLPrice, rec.TPPrice, rec.NetPnL, rec.ExitReason, rec.OpenedAt, rec.ClosedAt, rec.MAE, rec.MFE, rec.SignalAuditID, rec.StrategyID); err != nil {
				slog.Error("failed to log DRY_RUN closed trade", "symbol", rec.Symbol, "clientOrderID", rec.ClientOrderID, "err", err)
			}
			pureRealEq := engine.dryRunBroker.GetPureRealizedEquityClosedTradesUSDT()
			engine.dryRunBroker.Mu.Lock()
			epochDay := engine.dryRunBroker.SessionDayEpochUTC
			startEq := engine.dryRunBroker.SessionStartEquity
			breakerHit := engine.dryRunBroker.CircuitBreakerTripped
			engine.dryRunBroker.Mu.Unlock()
			if epochDay <= 0 {
				epochDay = time.Now().UTC().Unix() / 86400
			}
			if startEq.GreaterThan(decimal.Zero) {
				if err := repo.SaveDailyStateForMode(context.Background(), "DRY_RUN", epochDay, startEq, pureRealEq, breakerHit); err != nil {
					slog.Warn("failed to save DRY_RUN daily state", "err", err)
				}
			}
			engine.dryRunBroker.Mu.Lock()
			wDay := engine.dryRunBroker.WeekStartEpochDayUTC
			wEq := engine.dryRunBroker.WeekStartEquityUSDT
			wBreaker := engine.dryRunBroker.WeeklyBreakerTripped
			engine.dryRunBroker.Mu.Unlock()
			if wDay <= 0 {
				wDay = strategy.UTCWeekStartEpochDay(time.Now().UTC())
			}
			if wEq.GreaterThan(decimal.Zero) {
				if err := repo.SaveWeeklyStateForMode(context.Background(), "DRY_RUN", wDay, wEq, pureRealEq, wBreaker); err != nil {
					slog.Warn("failed to save DRY_RUN weekly state", "err", err)
				}
			}
		}
		engine.dryRunBroker.OnPositionSavedFn = func(pos broker.VirtualOpenPosition) {
			if err := repo.SaveDryRunPosition(context.Background(), storage.StoredDryRunPosition{
				ClientOrderID:    pos.ClientOrderID,
				Symbol:           pos.Symbol,
				Side:             string(pos.Side),
				StrategyID:       pos.StrategyID,
				Qty:              pos.Qty,
				InitialQty:       pos.InitialQty,
				EntryPrice:       pos.EntryPrice,
				EntryFee:         pos.EntryFee,
				FundingPaid:      pos.FundingPaid,
				LastFundingEpoch: pos.LastFundingEpoch,
				CurrentSLPrice:   pos.CurrentSLPrice,
				InitialSLPrice:   pos.InitialSLPrice,
				TPPrice:          pos.TPPrice,
				TP1Price:         pos.TP1Price,
				IsTP1Hit:         pos.IsTP1Hit,
				ATRAtEntry:       pos.ATRAtEntry,
				LastMarkPrice:    pos.LastMarkPrice,
				MarkUpdatedAt:    pos.MarkUpdatedAt,
				OpenedAt:         pos.OpenTime,
				IsBreakEvenMoved: pos.IsBreakEvenMoved,
				ProtectionTier:   pos.ProtectionTier,
				SignalAuditID:    pos.SignalAuditID,
				MaxMAE:           pos.MaxMAE,
				MaxMFE:           pos.MaxMFE,
				PeakPrice:        pos.PeakPrice,
			}); err != nil {
				slog.Warn("failed to save DRY_RUN open position", "symbol", pos.Symbol, "err", err)
			}
		}
		engine.dryRunBroker.OnPositionDeletedFn = func(clientOrderIDOrSymbol string) {
			if err := repo.DeleteDryRunPosition(context.Background(), clientOrderIDOrSymbol); err != nil {
				slog.Warn("failed to delete DRY_RUN open position", "target", clientOrderIDOrSymbol, "err", err)
			}
		}
		engine.dryRunBroker.GetExchangeFilterFn = func(symbol string) (model.ExchangeFilter, bool) {
			engine.filtersMu.RLock()
			defer engine.filtersMu.RUnlock()
			f, ok := engine.exchangeFilters[symbol]
			return f, ok
		}
		engine.dryRunBroker.GetBestQuoteFn = engine.getBestQuote
		engine.dryRunBroker.GetFundingIntervalHoursFn = engine.getFundingIntervalHours

		if storedPositions, err := repo.GetAllDryRunPositions(ctx); err == nil && len(storedPositions) > 0 {
			for _, sp := range storedPositions {
				engine.dryRunBroker.RestoreOpenPosition(&broker.VirtualOpenPosition{
					ClientOrderID:    sp.ClientOrderID,
					Symbol:           sp.Symbol,
					Side:             model.Side(sp.Side),
					StrategyID:       sp.StrategyID,
					Qty:              sp.Qty,
					InitialQty:       sp.InitialQty,
					EntryPrice:       sp.EntryPrice,
					EntryFee:         sp.EntryFee,
					CurrentSLPrice:   sp.CurrentSLPrice,
					InitialSLPrice:   sp.InitialSLPrice,
					TPPrice:          sp.TPPrice,
					TP1Price:         sp.TP1Price,
					IsTP1Hit:         sp.IsTP1Hit,
					ATRAtEntry:       sp.ATRAtEntry,
					LastMarkPrice:    sp.LastMarkPrice,
					MarkUpdatedAt:    sp.MarkUpdatedAt,
					OpenTime:         sp.OpenedAt,
					FundingPaid:      sp.FundingPaid,
					LastFundingEpoch: sp.LastFundingEpoch,
					IsBreakEvenMoved: sp.IsBreakEvenMoved,
					ProtectionTier:   sp.ProtectionTier,
					SignalAuditID:    sp.SignalAuditID,
					MaxMAE:           sp.MaxMAE,
					MaxMFE:           sp.MaxMFE,
					PeakPrice:        sp.PeakPrice,
				})
				slog.Info("restored dry-run active position from database",
					"symbol", sp.Symbol, "clientOrderID", sp.ClientOrderID, "side", sp.Side,
					"qty", sp.Qty, "entryPrice", sp.EntryPrice, "slPrice", sp.CurrentSLPrice)
			}
		}

		engine.broker = engine.dryRunBroker
	} else {
		slog.Info("initializing Binance Live Execution Broker")
		liveCfg := broker.LiveBrokerConfig{
			MaxSlots:               cfg.MaxSlots,
			AccountLeverage:        cfg.Leverage,
			MaxDailyDrawdownPct:    cfg.MaxDailyDrawdown,
			MaxWeeklyDrawdownPct:   cfg.MaxWeeklyDrawdown,
			MaxAccountStaleness:    cfg.MaxAccountStale,
			LimitOrderTimeout:      cfg.LimitOrderTimeout,
			MaxHoldingDuration:     cfg.MaxHoldingDuration,
			StaleLossExitDuration:  cfg.StaleLossExitDuration,
			MaxMarkStaleness:       cfg.MaxMarkStaleness,
			PartialTPEnabled:       false,
			Tier1BEEnabled:         false,
			Tier2ProfitLockEnabled: false,
			TrailingEnabled:        cfg.TrailingEnabled,
			ChandelierTrailing:     cfg.ChandelierTrailing,
			TrailingActivateATR:    cfg.TrailingActivateATR,
			TrailingDistanceATR:    cfg.TrailingDistanceATR,
			MinBreakEvenOffsetPct:  0.0010,
			SlippageRate:           cfg.SlippageRate.InexactFloat64(),
			TakerFeeRate:           cfg.TakerFeeRate.InexactFloat64(),
			MakerFeeRate:           cfg.MakerFeeRate.InexactFloat64(),
			EntryOrderType:         cfg.EntryOrderType,
			MaxEntryRepegAttempts:  resolveBrokerRepegAttempts(cfg.EntryRepegMaxAttempts),
			MaxEntryRepegDriftPct:  cfg.EntryRepegMaxDriftPct,
			StrategyExitProfiles:   allExitProfiles,
		}
		engine.liveBroker = broker.NewBinanceLiveBroker(liveCfg)
		defer engine.liveBroker.Close()
		engine.liveBroker.PlaceEntryFn = client.PlaceLimitEntry
		engine.liveBroker.PlaceMarketEntryFn = client.PlaceMarketEntry
		engine.liveBroker.PlaceMarketEntryWithResultFn = client.PlaceMarketEntryWithResult
		engine.liveBroker.PlaceAlgoOrderFn = client.PlaceAlgoOrder
		engine.liveBroker.MarketCloseFn = client.PlaceMarketClose
		engine.liveBroker.PlaceLimitCloseFn = client.PlaceLimitClose
		engine.liveBroker.CancelOrderFn = client.CancelOrder
		engine.liveBroker.CancelOrderWithResultFn = client.CancelOrderWithResult
		engine.liveBroker.CancelAlgoOrderFn = client.CancelAlgoOrder
		engine.liveBroker.VerifyAlgoOrderDetailsFn = func(ctx context.Context, symbol string, slAlgoID, tpAlgoID int64, clientSLID, clientTPID string) (broker.AlgoOrderVerifyResult, error) {
			var res broker.AlgoOrderVerifyResult
			algoOrds, err := client.GetOpenAlgoOrders(ctx, symbol)
			if err != nil {
				return res, err
			}
			for _, ao := range algoOrds {
				if slAlgoID != 0 && (ao.AlgoID == slAlgoID || (clientSLID != "" && ao.ClientAlgoID == clientSLID)) {
					res.SLAlive = true
					res.SLClosePosition = ao.ClosePosition
					if q, qErr := decimal.NewFromString(strings.TrimSpace(ao.Quantity)); qErr == nil && q.GreaterThan(decimal.Zero) {
						res.SLQty = q
					}
				}
				if tpAlgoID != 0 && (ao.AlgoID == tpAlgoID || (clientTPID != "" && ao.ClientAlgoID == clientTPID)) {
					res.TPAlive = true
					res.TPClosePosition = ao.ClosePosition
					if q, qErr := decimal.NewFromString(strings.TrimSpace(ao.Quantity)); qErr == nil && q.GreaterThan(decimal.Zero) {
						res.TPQty = q
					}
				}
			}
			if slAlgoID != 0 && !res.SLAlive {
				if openOrds, ordErr := client.GetOpenOrders(ctx, symbol); ordErr == nil {
					for _, oo := range openOrds {
						if oo.OrderID == slAlgoID || (clientSLID != "" && oo.ClientOrderID == clientSLID) {
							res.SLAlive = true
							res.SLClosePosition = oo.ClosePosition
							origQ, errOrig := decimal.NewFromString(strings.TrimSpace(oo.OrigQty))
							execQ, errExec := decimal.NewFromString(strings.TrimSpace(oo.ExecutedQty))
							if errOrig == nil {
								remQ := origQ
								if errExec == nil && execQ.GreaterThan(decimal.Zero) {
									remQ = origQ.Sub(execQ)
								}
								if remQ.GreaterThan(decimal.Zero) {
									res.SLQty = remQ
								}
							}
							break
						}
					}
				}
			}
			return res, nil
		}
		engine.liveBroker.VerifyAlgoOrderFn = func(ctx context.Context, symbol string, slAlgoID, tpAlgoID int64, clientSLID, clientTPID string) (bool, bool, error) {
			details, err := engine.liveBroker.VerifyAlgoOrderDetailsFn(ctx, symbol, slAlgoID, tpAlgoID, clientSLID, clientTPID)
			if err != nil {
				return false, false, err
			}
			return details.SLAlive, details.TPAlive, nil
		}
		engine.liveBroker.QueryOrderFn = client.QueryOrder
		engine.liveBroker.FetchAccountFn = client.FetchAccountBalance
		engine.liveBroker.ConfirmPositionZeroFn = func(ctx context.Context, symbol string) (bool, error) {
			posRisks, err := client.GetPositionRisk(ctx, symbol)
			if err != nil {
				return false, err
			}
			matched := false
			for _, pr := range posRisks {
				if pr.Symbol != symbol {
					continue
				}
				matched = true
				if pr.PositionAmt.Abs().GreaterThan(decimal.Zero) {
					return false, nil
				}
			}
			if !matched {
				return false, fmt.Errorf("symbol %s missing from positionRisk response", symbol)
			}
			return true, nil
		}
		engine.liveBroker.GetExchangeFilterFn = func(symbol string) (model.ExchangeFilter, bool) {
			engine.filtersMu.RLock()
			defer engine.filtersMu.RUnlock()
			f, ok := engine.exchangeFilters[symbol]
			return f, ok
		}
		engine.liveBroker.GetBestQuoteFn = engine.getBestQuote
		engine.liveBroker.EmergencyMarketCloseFn = func(ctx context.Context, symbol string, positionSide model.Side, qty decimal.Decimal, reason string) error {
			slog.Warn("TRIGGERING EMERGENCY MARKET CLOSE", "symbol", symbol, "positionSide", positionSide, "qty", qty, "reason", reason)
			return client.EmergencyMarketClose(ctx, symbol, positionSide, qty)
		}
		engine.liveBroker.OnPositionSavedFn = func(pos broker.LiveOpenPosition) {
			_ = repo.SaveLivePosition(context.Background(), storage.StoredLivePosition{
				Symbol:           pos.Symbol,
				Side:             string(pos.Side),
				StrategyID:       pos.StrategyID,
				Qty:              pos.Qty,
				InitialQty:       pos.InitialQty,
				EntryPrice:       pos.EntryPrice,
				SLOrderID:        pos.SLOrderID,
				SLClientAlgoID:   pos.SLClientAlgoID,
				SLPrice:          pos.SLPrice,
				InitialSLPrice:   pos.InitialSLPrice,
				TPOrderID:        pos.TPOrderID,
				TPClientAlgoID:   pos.TPClientAlgoID,
				TPPrice:          pos.TPPrice,
				TP1Price:         pos.TP1Price,
				TP1OrderID:       pos.TP1OrderID,
				TP1ClientOrderID: pos.TP1ClientOrderID,
				IsTP1Hit:         pos.IsTP1Hit,
				ATRAtEntry:       pos.ATRAtEntry,
				ProtectionTier:   pos.ProtectionTier,
				SignalAuditID:    pos.SignalAuditID,
				OpenedAt:         pos.OpenTime,
				MaxMAE:           pos.MaxMAE,
				MaxMFE:           pos.MaxMFE,
				UpdatedAt:        pos.UpdatedAt,
				PeakPrice:        pos.PeakPrice,
			})
		}
		engine.liveBroker.OnPositionDeletedFn = func(symbol string) {
			_ = repo.DeleteLivePosition(context.Background(), symbol)
		}
		engine.liveBroker.OnStrategyCooldownRecordedFn = func(symbol, strategyID string, closedAt time.Time, exitReason string) {
			engine.recordSymbolExitForStrategy(symbol, strategyID, closedAt, exitReason)
		}
		engine.liveBroker.OnTradeClosedFn = func(rec broker.TradeClosedRecord) {
			slog.Info("TRADE CLOSED (LIVE)", "symbol", rec.Symbol, "side", rec.Side, "strategyID", rec.StrategyID, "pnl", rec.NetPnL, "reason", rec.ExitReason, "maePct", rec.MAE, "mfePct", rec.MFE, "signalAuditID", rec.SignalAuditID)
			_ = repo.LogTradeForMode(context.Background(), "LIVE", rec.ClientOrderID, rec.Symbol, rec.Side, rec.Qty, rec.EntryPrice, rec.ExitPrice, rec.SLPrice, rec.TPPrice, rec.NetPnL, rec.ExitReason, rec.OpenedAt, rec.ClosedAt, rec.MAE, rec.MFE, rec.SignalAuditID, rec.StrategyID)
		}
		engine.broker = engine.liveBroker
	}

	if err := client.SyncServerTime(ctx); err != nil {
		slog.Warn("failed to sync server time with exchange, falling back to local time", "err", err)
	} else {
		slog.Info("server time synced successfully", "timeOffsetMs", client.GetTimeOffset())
	}

	if !cfg.DryRun || (cfg.APIKey != "" && cfg.SecretKey != "" && !strings.Contains(cfg.APIKey, "your_binance_api_key")) {
		preflightCtx, preflightCancel := context.WithTimeout(ctx, 8*time.Second)
		checkExchangeCommissionPreflight(preflightCtx, client, cfg, "BTCUSDT")
		preflightCancel()
	}

	nowExch := engine.exchangeNow()
	todayEpochDay := nowExch.Unix() / 86400
	weekStartEpochDay := strategy.UTCWeekStartEpochDay(nowExch)
	startEq, _, breakerHit, found, err := repo.GetDailyStateForMode(ctx, stateMode, todayEpochDay)
	if err == nil && found {
		if engine.liveBroker != nil {
			engine.liveBroker.Mu.Lock()
			engine.liveBroker.SessionStartEpochDay = todayEpochDay
			engine.liveBroker.SessionStartEquityUSDT = startEq
			engine.liveBroker.CircuitBreakerTripped = breakerHit
			engine.liveBroker.Mu.Unlock()
		} else if engine.dryRunBroker != nil {
			engine.dryRunBroker.Mu.Lock()
			engine.dryRunBroker.SessionDayEpochUTC = todayEpochDay
			engine.dryRunBroker.SessionStartEquity = startEq
			engine.dryRunBroker.CircuitBreakerTripped = breakerHit
			engine.dryRunBroker.Mu.Unlock()
		}
	} else if err == nil && !found && engine.dryRunBroker != nil {
		// Gunakan EffectiveTotalEquity (memperhitungkan posisi terbuka hasil restore) saat boot di hari UTC baru,
		// bukan hanya lastRealEq, agar drawdown kemarin tidak memicu false-trip hari baru.
		effEq := engine.dryRunBroker.GetEffectiveTotalEquityUSDT()
		pureReal := engine.dryRunBroker.GetPureRealizedEquityClosedTradesUSDT()
		if effEq.LessThanOrEqual(decimal.Zero) {
			_, lastRealEq, _, _, latestFound, errLatest := repo.GetLatestDailyStateForMode(ctx, "DRY_RUN")
			if errLatest == nil && latestFound && lastRealEq.GreaterThan(decimal.Zero) {
				effEq = lastRealEq
				pureReal = lastRealEq
			} else {
				engine.dryRunBroker.Mu.Lock()
				effEq = engine.dryRunBroker.SessionStartEquity
				pureReal = engine.dryRunBroker.RealizedEquityUSDT
				engine.dryRunBroker.Mu.Unlock()
			}
		}
		engine.dryRunBroker.Mu.Lock()
		engine.dryRunBroker.SessionDayEpochUTC = todayEpochDay
		engine.dryRunBroker.SessionStartEquity = effEq
		engine.dryRunBroker.CircuitBreakerTripped = false
		engine.dryRunBroker.Mu.Unlock()
		if saveErr := repo.SaveDailyStateForMode(ctx, "DRY_RUN", todayEpochDay, effEq, pureReal, false); saveErr != nil {
			slog.Warn("failed to persist initial DRY_RUN daily state", "err", saveErr)
		}
	}

	wStartEq, _, wBreakerHit, wFound, wErr := repo.GetWeeklyStateForMode(ctx, stateMode, weekStartEpochDay)
	if wErr == nil && wFound && wStartEq.GreaterThan(decimal.Zero) {
		if engine.liveBroker != nil {
			engine.liveBroker.Mu.Lock()
			engine.liveBroker.WeekStartEpochDayUTC = weekStartEpochDay
			engine.liveBroker.WeekStartEquityUSDT = wStartEq
			engine.liveBroker.WeeklyBreakerTripped = wBreakerHit
			engine.liveBroker.Mu.Unlock()
		} else if engine.dryRunBroker != nil {
			engine.dryRunBroker.Mu.Lock()
			engine.dryRunBroker.WeekStartEpochDayUTC = weekStartEpochDay
			engine.dryRunBroker.WeekStartEquityUSDT = wStartEq
			engine.dryRunBroker.WeeklyBreakerTripped = wBreakerHit
			engine.dryRunBroker.Mu.Unlock()
		}
		slog.Info("recovered weekly state from database", "mode", stateMode, "weekStartEpochDay", weekStartEpochDay, "weekStartEquity", wStartEq, "weeklyBreakerHit", wBreakerHit)
	} else if wErr == nil && !wFound {
		earliestEq, foundEarliest, eErr := repo.GetEarliestDailyStartEquitySinceForMode(ctx, stateMode, weekStartEpochDay)
		if engine.dryRunBroker != nil {
			engine.dryRunBroker.Mu.Lock()
			if eErr == nil && foundEarliest && earliestEq.GreaterThan(decimal.Zero) {
				engine.dryRunBroker.WeekStartEquityUSDT = earliestEq
			}
			engine.dryRunBroker.WeekStartEpochDayUTC = weekStartEpochDay
			initWeekEq := engine.dryRunBroker.WeekStartEquityUSDT
			pureReal := engine.dryRunBroker.RealizedEquityUSDT
			engine.dryRunBroker.Mu.Unlock()
			if initWeekEq.GreaterThan(decimal.Zero) {
				_ = repo.SaveWeeklyStateForMode(ctx, "DRY_RUN", weekStartEpochDay, initWeekEq, pureReal, false)
			}
		} else if engine.liveBroker != nil && eErr == nil && foundEarliest && earliestEq.GreaterThan(decimal.Zero) {
			engine.liveBroker.Mu.Lock()
			engine.liveBroker.WeekStartEpochDayUTC = weekStartEpochDay
			engine.liveBroker.WeekStartEquityUSDT = earliestEq
			engine.liveBroker.WeeklyBreakerTripped = false
			engine.liveBroker.Mu.Unlock()
			_ = repo.SaveWeeklyStateForMode(ctx, "LIVE", weekStartEpochDay, earliestEq, earliestEq, false)
		}
	}

	if engine.liveBroker != nil {
		engine.reconcileLivePositionsAtBoot(ctx, repo)
	}
	engine.hydrateLastBaseEntryTime(ctx, repo, stateMode)

	slog.Info("running initial D1_DUO_PURE universe scan & WS stream setup...")
	engine.refreshMarketUniverse(ctx)
	engine.reconcileMarketStreams(ctx)

	var wg sync.WaitGroup

	// Worker 1: Periodic Universe Refresh (market scanner / WS watchlist)
	scannerInterval := cfg.ScannerInterval
	if scannerInterval <= 0 {
		scannerInterval = 15 * time.Minute
	}
	wg.Add(1)
	go func() {
		defer wg.Done()
		ticker := time.NewTicker(scannerInterval)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				engine.refreshMarketUniverse(ctx)
			}
		}
	}()

	// Worker 2: D1_DUO_PURE Bar Evaluation Scheduler (every 2h UTC boundary + 6s buffer: SLV3 2h Short + SLV2 4h Long)
	wg.Add(1)
	go func() {
		defer wg.Done()
		slog.Info("D1_DUO_PURE scheduler active (1h SLV5 + 2h SLV3 + 4h SLV2/SLV4)",
			"slv2", cfg.Duo.SLV2.Enabled,
			"slv3", cfg.Duo.SLV3.Enabled,
			"slv4", cfg.Duo.SLV4.Enabled,
			"slv5", cfg.Duo.SLV5.Enabled,
		)
		for {
			step := 2 * time.Hour
			if cfg.Duo.SLV5.Enabled {
				step = time.Hour
			}
			delay := nextDuoEvalDelayStep(engine.exchangeNow(), step)
			timer := time.NewTimer(delay)
			select {
			case <-ctx.Done():
				timer.Stop()
				return
			case <-timer.C:
				engine.evaluateDuoCycle(ctx)
			}
		}
	}()

	// Worker 3: Live User Data Stream & REST Balance Poller
	if !cfg.DryRun && cfg.APIKey != "" {
		wg.Add(1)
		go func() {
			defer wg.Done()
			engine.runUserDataStreamSupervisor(ctx)
		}()

		wg.Add(1)
		go func() {
			defer wg.Done()
			ticker := time.NewTicker(25 * time.Second)
			defer ticker.Stop()
			for {
				select {
				case <-ctx.Done():
					return
				case <-ticker.C:
					if engine.liveBroker != nil {
						pollCtx, cancel := context.WithTimeout(ctx, 8*time.Second)
						if err := engine.liveBroker.RefreshAccount(pollCtx); err != nil {
							slog.Warn("periodic live account balance sync failed", "err", err)
						} else {
							engine.liveBroker.Mu.Lock()
							sDay := engine.liveBroker.SessionStartEpochDay
							sEq := engine.liveBroker.SessionStartEquityUSDT
							breaker := engine.liveBroker.CircuitBreakerTripped
							wDay := engine.liveBroker.WeekStartEpochDayUTC
							wEq := engine.liveBroker.WeekStartEquityUSDT
							wBreaker := engine.liveBroker.WeeklyBreakerTripped
							engine.liveBroker.Mu.Unlock()
							effEq := engine.liveBroker.GetEffectiveTotalEquityUSDT()
							if sDay > 0 && sEq.GreaterThan(decimal.Zero) {
								_ = repo.SaveDailyStateForMode(ctx, "LIVE", sDay, sEq, effEq, breaker)
							}
							if wDay > 0 && wEq.GreaterThan(decimal.Zero) {
								_ = repo.SaveWeeklyStateForMode(ctx, "LIVE", wDay, wEq, effEq, wBreaker)
							}
							if engine.liveBroker.GetActiveSlotCount() > 0 {
								auditLiveLiquidationMargins(pollCtx, engine.client, engine.liveBroker)
								engine.liveBroker.VerifyLiveProtections(pollCtx)
							}
						}
						cancel()
					}
				}
			}
		}()
	}

	// Worker 4: Broker Time-Stop & Order Timeout Watchdog
	wg.Add(1)
	go func() {
		defer wg.Done()
		ticker := time.NewTicker(2 * time.Second)
		defer ticker.Stop()
		var lastSavedDryDay int64
		var lastSavedDryBreaker bool
		var lastSavedDryWeek int64
		var lastSavedDryWeekBreaker bool
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				engine.broker.CheckTimeouts(engine.exchangeNow())
				if engine.dryRunBroker != nil {
					_ = engine.dryRunBroker.IsCircuitBreakerTripped()
					engine.dryRunBroker.Mu.Lock()
					sDay := engine.dryRunBroker.SessionDayEpochUTC
					sEq := engine.dryRunBroker.SessionStartEquity
					breaker := engine.dryRunBroker.CircuitBreakerTripped
					wDay := engine.dryRunBroker.WeekStartEpochDayUTC
					wEq := engine.dryRunBroker.WeekStartEquityUSDT
					wBreaker := engine.dryRunBroker.WeeklyBreakerTripped
					engine.dryRunBroker.Mu.Unlock()
					if (sDay > 0 && (sDay != lastSavedDryDay || breaker != lastSavedDryBreaker)) ||
						(wDay > 0 && wEq.GreaterThan(decimal.Zero) && (wDay != lastSavedDryWeek || wBreaker != lastSavedDryWeekBreaker)) {
						pureEq := engine.dryRunBroker.GetPureRealizedEquityClosedTradesUSDT()
						if sDay > 0 && (sDay != lastSavedDryDay || breaker != lastSavedDryBreaker) {
							_ = repo.SaveDailyStateForMode(ctx, "DRY_RUN", sDay, sEq, pureEq, breaker)
							lastSavedDryDay = sDay
							lastSavedDryBreaker = breaker
						}
						if wDay > 0 && wEq.GreaterThan(decimal.Zero) && (wDay != lastSavedDryWeek || wBreaker != lastSavedDryWeekBreaker) {
							_ = repo.SaveWeeklyStateForMode(ctx, "DRY_RUN", wDay, wEq, pureEq, wBreaker)
							lastSavedDryWeek = wDay
							lastSavedDryWeekBreaker = wBreaker
						}
					}
				}
			}
		}
	}()

	// Worker 5: Daily Signal Audit Pruning (00:05 UTC)
	wg.Add(1)
	go func() {
		defer wg.Done()
		now := time.Now().UTC()
		nextRun := time.Date(now.Year(), now.Month(), now.Day(), 0, 5, 0, 0, time.UTC)
		if !now.Before(nextRun) {
			nextRun = nextRun.Add(24 * time.Hour)
		}
		timer := time.NewTimer(time.Until(nextRun))
		defer timer.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-timer.C:
				if pruned, err := engine.repo.PruneOldSignalAuditLogs(ctx, 7); err == nil && pruned > 0 {
					slog.Info("daily signal audit log maintenance completed", "prunedRejectedSignals", pruned)
				}
				timer.Reset(24 * time.Hour)
			}
		}
	}()

	// Worker 6: Web Dashboard Server
	webEnv := "LIVE"
	if cfg.DryRun {
		webEnv = "DRY-RUN"
	}
	var webServer *web.Server
	if cfg.HTTPPort != "" {
		webServer, err = web.NewServer(web.ServerConfig{
			Port:                 cfg.HTTPPort,
			Env:                  webEnv,
			MaxSlots:             cfg.MaxSlots,
			MaxDailyDrawdown:     cfg.MaxDailyDrawdown,
			MaxWeeklyDrawdown:    cfg.MaxWeeklyDrawdown,
			Reader:               webReader,
			Broker:               engine.broker,
			GetScannerCoinsFn:    engine.getScannerCoins,
			GetTelemetryFn:       engine.getTelemetry,
			GetScanDiagnosticsFn: engine.getScanDiagnostics,
			IsCircuitBreaker: func() bool {
				if engine.dryRunBroker != nil {
					return engine.dryRunBroker.IsCircuitBreakerTripped()
				}
				if engine.liveBroker != nil {
					return engine.liveBroker.IsCircuitBreakerTripped()
				}
				return false
			},
			Repo:             engine.repo,
			DashboardPIN:     cfg.DashboardPIN,
			GeminiAPIKey:     cfg.GeminiAPIKey,
			GeminiModel:      cfg.GeminiModel,
			GeminiTimeoutSec: cfg.GeminiTimeoutSec,
			AIRateLimitRPM:   cfg.AIRateLimitRPM,
		})
		if err != nil {
			slog.Error("failed to create web server", "err", err)
			os.Exit(1)
		}
		wg.Add(1)
		go func() {
			defer wg.Done()
			if err := webServer.Start(); err != nil {
				slog.Error("web dashboard server encountered error", "err", err)
			}
		}()
	}

	slog.Info("bot initialized and running", "activeSlots", engine.broker.GetActiveSlotCount(), "httpPort", cfg.HTTPPort)

	<-ctx.Done()
	slog.Info("shutdown signal received, initiating graceful termination...")
	engine.shuttingDown.Store(true)
	if engine.liveBroker != nil {
		engine.liveBroker.MarkShuttingDown()
	}

	// Tunggu siklus evaluasi yang sedang berjalan selesai sebelum membatalkan pending entry dan mematikan User Data Stream.
	engine.evalWg.Wait()

	if engine.liveBroker != nil {
		cancelCtx, cancelPending := context.WithTimeout(context.Background(), 5*time.Second)
		engine.liveBroker.CancelAllPendingEntries(cancelCtx)
		cancelPending()
	}

	if webServer != nil {
		shutdownCtx, cancelShutdown := context.WithTimeout(context.Background(), 3*time.Second)
		_ = webServer.Shutdown(shutdownCtx)
		cancelShutdown()
	}

	engine.streamMu.Lock()
	if engine.streamCancel != nil {
		engine.streamCancel()
	}
	engine.streamMu.Unlock()

	wg.Wait()
	engine.streamWg.Wait()
	slog.Info("bot terminated gracefully")
}

// --- Boot Reconciliation (Live Only) ---

func (e *BotEngine) reconcileLivePositionsAtBoot(ctx context.Context, repo storage.Repository) {
	if !e.cfg.ResetPeakEquityOnBoot {
		if peakEq, okPeak, errPeak := repo.GetPeakEquityForMode(ctx, "LIVE"); errPeak == nil && okPeak {
			e.liveBroker.SetPeakEffectiveEquityUSDT(peakEq)
		}
	}
	initCtx, initCancel := context.WithTimeout(ctx, 10*time.Second)
	if err := e.liveBroker.RefreshAccount(initCtx); err != nil {
		slog.Error("failed to seed initial live account balance via REST", "err", err)
	} else {
		e.liveBroker.Mu.Lock()
		sDay := e.liveBroker.SessionStartEpochDay
		sEq := e.liveBroker.SessionStartEquityUSDT
		effEq := e.liveBroker.WalletBalanceUSDT.Add(e.liveBroker.UnrealizedPnLUSDT)
		breaker := e.liveBroker.CircuitBreakerTripped
		e.liveBroker.Mu.Unlock()
		if sDay > 0 && sEq.GreaterThan(decimal.Zero) {
			_ = repo.SaveDailyStateForMode(ctx, "LIVE", sDay, sEq, effEq, breaker)
		}
	}
	initCancel()

	slog.Info("reconciling live open positions with Binance exchange...")
	storedLivePositions, storedPositionsLoadErr := repo.GetAllLivePositions(ctx)
	if storedPositionsLoadErr != nil {
		slog.Error("failed to load stored live positions from database; orphan emergency auto-close disabled", "err", storedPositionsLoadErr)
	}

	var exchangePositions []exchange.PositionRiskResponse
	var err error
	for attempt := 1; attempt <= 2; attempt++ {
		posCtx, posCancel := context.WithTimeout(ctx, 10*time.Second)
		exchangePositions, err = e.client.GetPositionRisk(posCtx, "")
		posCancel()
		if err == nil {
			break
		}
		if attempt < 2 {
			time.Sleep(500 * time.Millisecond)
		}
	}
	if err != nil {
		slog.Error("failed to fetch position risk from Binance at boot reconciliation after retries", "err", err)
		storedSymSet := make(map[string]bool, len(storedLivePositions))
		for _, sp := range storedLivePositions {
			storedSymSet[sp.Symbol] = true
			e.liveBroker.RestoreOpenPosition(&broker.LiveOpenPosition{
				Symbol:           sp.Symbol,
				Side:             model.Side(sp.Side),
				StrategyID:       sp.StrategyID,
				Qty:              sp.Qty,
				InitialQty:       sp.InitialQty,
				ProtectedQty:     sp.Qty,
				EntryPrice:       sp.EntryPrice,
				SLOrderID:        sp.SLOrderID,
				SLClientAlgoID:   sp.SLClientAlgoID,
				SLPrice:          sp.SLPrice,
				InitialSLPrice:   sp.InitialSLPrice,
				TPOrderID:        sp.TPOrderID,
				TPClientAlgoID:   sp.TPClientAlgoID,
				TPPrice:          sp.TPPrice,
				TP1Price:         sp.TP1Price,
				TP1OrderID:       sp.TP1OrderID,
				TP1ClientOrderID: sp.TP1ClientOrderID,
				IsTP1Hit:         sp.IsTP1Hit,
				ATRAtEntry:       sp.ATRAtEntry,
				ProtectionTier:   sp.ProtectionTier,
				SignalAuditID:    sp.SignalAuditID,
				OpenTime:         sp.OpenedAt,
				MaxMAE:           sp.MaxMAE,
				MaxMFE:           sp.MaxMFE,
				PeakPrice:        sp.PeakPrice,
				UpdatedAt:        sp.UpdatedAt,
			})
		}
		e.liveBroker.Mu.Lock()
		for sym, qty := range e.liveBroker.ActivePositions {
			if qty.GreaterThan(decimal.Zero) && !storedSymSet[sym] {
				if _, hasProt := e.liveBroker.Protections[sym]; !hasProt {
					side := e.liveBroker.PositionSides[sym]
					e.liveBroker.Protections[sym] = &model.LivePositionProtection{
						Symbol:     sym,
						Side:       side,
						SLStatus:   model.ProtectionFailed,
						InitialQty: qty,
					}
				}
			}
		}
		e.liveBroker.Mu.Unlock()
		return
	}

	storedMap := make(map[string]storage.StoredLivePosition, len(storedLivePositions))
	for _, sp := range storedLivePositions {
		storedMap[sp.Symbol] = sp
	}

	ctxOpen, cancelOpen := context.WithTimeout(ctx, 15*time.Second)
	allOpenOrders, errOpen := e.client.GetOpenOrders(ctxOpen, "")
	cancelOpen()
	if errOpen == nil && len(allOpenOrders) > 0 {
		for _, ord := range allOpenOrders {
			if !ord.ReduceOnly && ord.Type != "STOP_MARKET" && ord.Type != "STOP" && ord.Type != "TAKE_PROFIT_MARKET" {
				ctxCancel, cancelC := context.WithTimeout(ctx, 5*time.Second)
				cancelErr := e.client.CancelOrder(ctxCancel, ord.Symbol, ord.OrderID, ord.ClientOrderID)
				cancelC()
				if cancelErr != nil {
					shouldAdopt := true
					ordSide := model.SideLong
					if ord.Side == "SELL" {
						ordSide = model.SideShort
					}
					tQty, _ := decimal.NewFromString(ord.OrigQty)
					cQty, _ := decimal.NewFromString(ord.ExecutedQty)
					lPrice, _ := decimal.NewFromString(ord.Price)
					ordStatus := model.StatusNew
					switch ord.Status {
					case "PARTIALLY_FILLED":
						ordStatus = model.StatusPartiallyFilled
					case "FILLED":
						ordStatus = model.StatusFilled
					}
					if ord.ClientOrderID != "" {
						ctxQ, cancelQ := context.WithTimeout(ctx, 5*time.Second)
						qRec, qErr := e.client.QueryOrder(ctxQ, ord.Symbol, ord.ClientOrderID)
						cancelQ()
						if qErr == nil && qRec != nil {
							if qRec.Status == model.StatusFilled || qRec.Status == model.StatusCanceled || qRec.Status == model.StatusExpired || qRec.Status == model.StatusRejected {
								shouldAdopt = false
							} else {
								ordStatus = qRec.Status
								cQty = qRec.CumulativeFilledQty
							}
						}
					}
					if shouldAdopt {
						adopted := &model.LiveOrderRecord{
							ClientOrderID:       ord.ClientOrderID,
							ExchangeOrderID:     ord.OrderID,
							Symbol:              ord.Symbol,
							Side:                ordSide,
							TargetQty:           tQty,
							CumulativeFilledQty: cQty,
							LimitPrice:          lPrice,
							Status:              ordStatus,
							IsEntry:             true,
							CreatedAt:           time.UnixMilli(ord.Time).UTC(),
						}
						if sp, hasStored := storedMap[ord.Symbol]; hasStored {
							adopted.StrategyID = sp.StrategyID
							adopted.SLPrice = sp.SLPrice
							adopted.InitialSLPrice = sp.InitialSLPrice
							adopted.TPPrice = sp.TPPrice
							adopted.TP1Price = sp.TP1Price
							adopted.ATRAtEntry = sp.ATRAtEntry
						}
						e.liveBroker.AdoptPendingEntryRecord(adopted)
					}
				}
			}
		}
	}

	ctxPos, cancelPos := context.WithTimeout(ctx, 10*time.Second)
	if freshPositions, errFresh := e.client.GetPositionRisk(ctxPos, ""); errFresh == nil {
		exchangePositions = freshPositions
	}
	cancelPos()

	activeOnExchange := make(map[string]exchange.PositionRiskResponse)
	for _, ep := range exchangePositions {
		if ep.PositionAmt.Abs().GreaterThan(decimal.Zero) {
			activeOnExchange[ep.Symbol] = ep
		}
	}

	for sym, sp := range storedMap {
		if ep, exists := activeOnExchange[sym]; exists {
			actualSide := model.SideLong
			if ep.PositionAmt.IsNegative() {
				actualSide = model.SideShort
			}
			if sp.Side != "" && model.Side(sp.Side) != actualSide {
				slog.Warn("reconcile: stored position side disagrees with Binance PositionAmt; resetting stale protections",
					"symbol", sym, "storedSide", sp.Side, "exchangeSide", actualSide)
				sp.SLOrderID = 0
				sp.SLClientAlgoID = ""
				sp.TPOrderID = 0
				sp.TPClientAlgoID = ""
			}
			e.liveBroker.RestoreOpenPosition(&broker.LiveOpenPosition{
				Symbol:           sp.Symbol,
				Side:             actualSide,
				StrategyID:       sp.StrategyID,
				Qty:              ep.PositionAmt.Abs(),
				InitialQty:       sp.InitialQty,
				ProtectedQty:     sp.Qty,
				EntryPrice:       ep.EntryPrice,
				SLOrderID:        sp.SLOrderID,
				SLClientAlgoID:   sp.SLClientAlgoID,
				SLPrice:          sp.SLPrice,
				InitialSLPrice:   sp.InitialSLPrice,
				TPOrderID:        sp.TPOrderID,
				TPClientAlgoID:   sp.TPClientAlgoID,
				TPPrice:          sp.TPPrice,
				TP1Price:         sp.TP1Price,
				TP1OrderID:       sp.TP1OrderID,
				TP1ClientOrderID: sp.TP1ClientOrderID,
				IsTP1Hit:         sp.IsTP1Hit,
				ATRAtEntry:       sp.ATRAtEntry,
				ProtectionTier:   sp.ProtectionTier,
				SignalAuditID:    sp.SignalAuditID,
				OpenTime:         sp.OpenedAt,
				MaxMAE:           sp.MaxMAE,
				MaxMFE:           sp.MaxMFE,
				PeakPrice:        sp.PeakPrice,
				UpdatedAt:        sp.UpdatedAt,
			})
		} else {
			for _, algoID := range []int64{sp.SLOrderID, sp.TPOrderID} {
				if algoID != 0 {
					ctxC, cancelC := context.WithTimeout(ctx, 5*time.Second)
					_ = e.client.CancelAlgoOrder(ctxC, sym, algoID)
					cancelC()
				}
			}
			if sp.TP1OrderID != 0 {
				ctxC, cancelC := context.WithTimeout(ctx, 5*time.Second)
				_ = e.client.CancelOrder(ctxC, sym, sp.TP1OrderID, sp.TP1ClientOrderID)
				cancelC()
			}
			e.recordSymbolExitForStrategy(sym, sp.StrategyID, time.Now().UTC(), "OFFLINE_CLOSED")
			_ = repo.DeleteLivePosition(ctx, sym)
		}
	}

	for sym, ep := range activeOnExchange {
		if _, exists := storedMap[sym]; exists {
			continue
		}
		if strings.EqualFold(strings.TrimSpace(e.cfg.OrphanPositionPolicy), "IGNORE") {
			slog.Warn("reconcile: ignoring unmanaged exchange position per ORPHAN_POSITION_POLICY=IGNORE", "symbol", sym, "positionAmt", ep.PositionAmt)
			e.liveBroker.IgnoreOrphanSymbol(sym)
			continue
		}
		side := model.SideLong
		if ep.PositionAmt.IsNegative() {
			side = model.SideShort
		}
		ctxOrphan, cancelOrphan := context.WithTimeout(ctx, 10*time.Second)
		algoOrds, algoErr := e.client.GetOpenAlgoOrders(ctxOrphan, sym)
		openOrds, ordErr := e.client.GetOpenOrders(ctxOrphan, sym)
		cancelOrphan()

		expectedExitSide := "SELL"
		if side == model.SideShort {
			expectedExitSide = "BUY"
		}
		var hasActiveSL bool
		var slAlgoID int64
		var slClientID string
		var activeSLPrice decimal.Decimal

		if algoErr == nil {
			for i := range algoOrds {
				ord := &algoOrds[i]
				if ord.Side == expectedExitSide && (ord.OrderType == "STOP_MARKET" || ord.OrderType == "STOP") {
					if tpDec, pErr := decimal.NewFromString(ord.TriggerPrice); pErr == nil && tpDec.GreaterThan(decimal.Zero) {
						hasActiveSL = true
						slAlgoID = ord.AlgoID
						slClientID = ord.ClientAlgoID
						activeSLPrice = tpDec
						break
					}
				}
			}
		}
		if !hasActiveSL && ordErr == nil {
			for i := range openOrds {
				ord := &openOrds[i]
				if ord.Side == expectedExitSide && (ord.Type == "STOP_MARKET" || ord.Type == "STOP") {
					if spDec, pErr := decimal.NewFromString(ord.StopPrice); pErr == nil && spDec.GreaterThan(decimal.Zero) {
						hasActiveSL = true
						slAlgoID = ord.OrderID
						slClientID = ord.ClientOrderID
						activeSLPrice = spDec
						break
					}
				}
			}
		}

		if shouldEmergencyCloseOrphanPosition(storedPositionsLoadErr, hasActiveSL, algoErr, ordErr, e.cfg.OrphanPositionPolicy) {
			slog.Error("CRITICAL: UNMANAGED LIVE POSITION HAS NO ACTIVE SL - EMERGENCY MARKET CLOSE", "symbol", sym, "side", side, "qty", ep.PositionAmt.Abs())
			// Batalkan reduceOnly open orders terlebih dahulu agar tidak memicu -2022 saat EmergencyMarketClose.
			for _, oo := range openOrds {
				if oo.ReduceOnly && oo.OrderID != 0 {
					ctxC, cancelC := context.WithTimeout(ctx, 5*time.Second)
					_ = e.client.CancelOrder(ctxC, sym, oo.OrderID, oo.ClientOrderID)
					cancelC()
				}
			}
			ctxEmg, cancelEmg := context.WithTimeout(ctx, 10*time.Second)
			closeErr := e.client.EmergencyMarketClose(ctxEmg, sym, side, ep.PositionAmt.Abs())
			cancelEmg()
			if closeErr == nil {
				for _, ao := range algoOrds {
					if ao.AlgoID != 0 {
						ctxC, cancelC := context.WithTimeout(ctx, 5*time.Second)
						_ = e.client.CancelAlgoOrder(ctxC, sym, ao.AlgoID)
						cancelC()
					}
				}
				e.liveBroker.ClearSymbolState(sym)
				e.recordSymbolExitForStrategy(sym, "", time.Now().UTC(), "ORPHAN_EMERGENCY_CLOSE")
			} else {
				slog.Error("reconcile: orphan EmergencyMarketClose failed; restoring as ProtectionFailed for RepairFailedProtections retry",
					"symbol", sym, "err", closeErr)
				e.liveBroker.RestoreOpenPosition(&broker.LiveOpenPosition{
					Symbol:     sym,
					Side:       side,
					Qty:        ep.PositionAmt.Abs(),
					InitialQty: ep.PositionAmt.Abs(),
					EntryPrice: ep.EntryPrice,
					SLOrderID:  0,
					OpenTime:   time.Now().UTC(),
					UpdatedAt:  time.Now().UTC(),
				})
				e.liveBroker.Mu.Lock()
				if p := e.liveBroker.Protections[sym]; p != nil {
					p.SLStatus = model.ProtectionFailed
					p.SLRetryCount = 3
				}
				e.liveBroker.Mu.Unlock()
			}
		} else {
			e.liveBroker.RestoreOpenPosition(&broker.LiveOpenPosition{
				Symbol:         sym,
				Side:           side,
				Qty:            ep.PositionAmt.Abs(),
				InitialQty:     ep.PositionAmt.Abs(),
				EntryPrice:     ep.EntryPrice,
				SLOrderID:      slAlgoID,
				SLClientAlgoID: slClientID,
				SLPrice:        activeSLPrice,
				InitialSLPrice: activeSLPrice,
				OpenTime:       time.Now().UTC(),
				UpdatedAt:      time.Now().UTC(),
			})
		}
	}
}

// --- Universe Refresh & D1_DUO_PURE Scheduler ---

func (e *BotEngine) exchangeNow() time.Time {
	if e != nil && e.client != nil {
		return time.Now().UTC().Add(time.Duration(e.client.GetTimeOffset()) * time.Millisecond)
	}
	return time.Now().UTC()
}

// nextDuoEvalDelay waits until 6 seconds after the next UTC 2h boundary (covering 2h SLV3 & 4h SLV2 closes).
func (e *BotEngine) hydrateLastBaseEntryTime(ctx context.Context, repo *storage.SQLiteRepository, stateMode string) {
	if e == nil {
		return
	}
	var latest time.Time
	if repo != nil {
		if t, err := repo.GetLatestBaseEntryTimeForMode(ctx, stateMode); err == nil && t.After(latest) {
			latest = t
		}
	}
	if e.broker != nil {
		for _, pos := range e.broker.GetActivePositions() {
			upStrat := strings.ToUpper(strings.TrimSpace(pos.StrategyID))
			if upStrat == "" || upStrat == "UNKNOWN" || strategy.IsSLV5Strategy(upStrat) || pos.OpenTimeUTC == "" {
				continue
			}
			if t, err := time.Parse(time.RFC3339Nano, pos.OpenTimeUTC); err == nil && t.After(latest) {
				latest = t
			} else if t, err := time.Parse(time.RFC3339, pos.OpenTimeUTC); err == nil && t.After(latest) {
				latest = t
			}
		}
	}
	if !latest.IsZero() {
		e.lastBaseEntryMu.Lock()
		if latest.After(e.lastBaseEntryTime) {
			e.lastBaseEntryTime = latest.UTC()
		}
		e.lastBaseEntryMu.Unlock()
		slog.Info("hydrated standby gate lastBaseEntryTime", "mode", stateMode, "lastBaseEntryUTC", latest.UTC())
	}
}

func nextDuoEvalDelay(now time.Time) time.Duration {
	return nextDuoEvalDelayStep(now, 2*time.Hour)
}

func nextDuoEvalDelayStep(now time.Time, step time.Duration) time.Duration {
	if step <= 0 {
		step = 2 * time.Hour
	}
	utcNow := now.UTC()
	target := utcNow.Truncate(step).Add(6 * time.Second)
	for !target.After(utcNow) {
		target = target.Add(step)
	}
	return target.Sub(utcNow)
}

func (e *BotEngine) refreshMarketUniverse(ctx context.Context) {
	if e == nil || e.client == nil || e.shuttingDown.Load() {
		return
	}
	scanCtx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()

	filters, err := e.client.FetchExchangeInfo(scanCtx)
	if err != nil {
		slog.Warn("universe refresh: FetchExchangeInfo failed", "err", err)
		return
	}
	volMap, err := e.client.Fetch24hTickers(scanCtx)
	if err != nil {
		slog.Warn("universe refresh: Fetch24hTickers failed", "err", err)
		return
	}
	bookMap, err := e.client.FetchBookTickers(scanCtx)
	if err != nil {
		slog.Warn("universe refresh: FetchBookTickers failed", "err", err)
		return
	}
	premMap, premErr := e.client.FetchPremiumIndexMap(scanCtx)
	if premErr != nil {
		slog.Warn("universe refresh: FetchPremiumIndexMap failed", "err", premErr)
		premMap = nil
	}
	fundingIntervals, fiErr := e.client.FetchFundingIntervals(scanCtx)
	if fiErr != nil {
		slog.Warn("universe refresh: FetchFundingIntervals failed", "err", fiErr)
	}

	e.filtersMu.Lock()
	e.exchangeFilters = filters
	if fiErr == nil && fundingIntervals != nil {
		e.fundingIntervals = fundingIntervals
	}
	e.filtersMu.Unlock()

	now := e.exchangeNow()
	scanRes := e.applyUniverseScan(filters, volMap, bookMap, premMap, now)
	e.refreshBTC4hRegime(scanCtx)
	e.reconcileMarketStreams(ctx)
	slog.Info("universe refreshed",
		"totalPerp", scanRes.Diagnostics.TotalPerpUSDT,
		"slv2", len(scanRes.SLV2Symbols),
		"slv3", len(scanRes.SLV3Symbols),
		"slv4", len(scanRes.SLV4Symbols),
		"slv5", len(scanRes.SLV5Symbols),
		"ageRejected", scanRes.Diagnostics.AgeRejected,
		"volRejected", scanRes.Diagnostics.VolRejected,
	)
}

func (e *BotEngine) refreshBTC4hRegime(ctx context.Context) {
	if e == nil || e.client == nil || (!e.evaluatorCfg.SLV2.Enabled && !e.evaluatorCfg.SLV4.Enabled && !e.evaluatorCfg.SLV5.Enabled) {
		return
	}
	btc4h, err := e.client.FetchKlines(ctx, BenchmarkSymbol, "4h", strategy.SLV2HistoryCap)
	if err != nil || len(btc4h) == 0 {
		if err != nil {
			slog.Warn("universe refresh: BTC 4h kline fetch failed; preserving prior regime", "err", err)
		}
		return
	}
	barEndUTC := e.exchangeNow().UTC().Truncate(4 * time.Hour)
	btc4h = mergeSortedCandles(nil, filterClosedCandlesBefore(btc4h, barEndUTC), strategy.SLV2HistoryCap)
	e.updateBTC4hRegimeState(btc4h)
}

func (e *BotEngine) updateBTC4hRegimeState(btc4h []model.Candle) (strategy.BTC4hRegime, bool) {
	btcRegime, btcRegimeValid := strategy.ClassifyBTC4hRegime(btc4h)
	if !btcRegimeValid {
		return btcRegime, false
	}
	btcER, _ := indicator.CalculateEfficiencyRatio(btc4h, 20)
	var btcRet24 float64
	if len(btc4h) >= 7 && btc4h[len(btc4h)-7].Close > 0 {
		btcRet24 = ((btc4h[len(btc4h)-1].Close - btc4h[len(btc4h)-7].Close) / btc4h[len(btc4h)-7].Close) * 100.0
	}
	e.statesMu.Lock()
	e.lastBTCRegime = btcRegime
	e.lastBTCRegimeValid = true
	if n := len(btc4h); n > 0 {
		e.lastBTCRegimeBarOpen = btc4h[n-1].OpenTime
	}
	e.lastBTCER20 = btcER
	e.lastBTCRet24hPct = btcRet24
	e.statesMu.Unlock()
	return btcRegime, true
}

func filterClosedCandlesBefore(candles []model.Candle, barEndUTC time.Time) []model.Candle {
	out := make([]model.Candle, 0, len(candles))
	for _, c := range candles {
		if c.OpenTime.Before(barEndUTC) && !c.CloseTime.After(barEndUTC) {
			out = append(out, c)
		}
	}
	return out
}

func (e *BotEngine) getFundingIntervalHours(sym string) float64 {
	if e == nil {
		return 8.0
	}
	e.filtersMu.RLock()
	iv := e.fundingIntervals[sym]
	e.filtersMu.RUnlock()
	if iv <= 0 {
		return 8.0
	}
	return iv
}

func (e *BotEngine) applyUniverseScan(
	filters map[string]model.ExchangeFilter,
	volMap map[string]float64,
	bookMap map[string]model.BookQuote,
	premMap map[string]exchange.PremiumIndexQuote,
	now time.Time,
) scanner.UniverseScanResult {
	res := scanner.SelectLiquidUniverse(filters, volMap, bookMap, now, e.universeCfg)
	slv2Set := make(map[string]bool, len(res.SLV2Symbols))
	for _, s := range res.SLV2Symbols {
		slv2Set[s] = true
	}
	slv3Set := make(map[string]bool, len(res.SLV3Symbols))
	for _, s := range res.SLV3Symbols {
		slv3Set[s] = true
	}
	slv4Set := make(map[string]bool, len(res.SLV4Symbols))
	for _, s := range res.SLV4Symbols {
		slv4Set[s] = true
	}
	slv5Set := make(map[string]bool, len(res.SLV5Symbols))
	for _, s := range res.SLV5Symbols {
		slv5Set[s] = true
	}

	quotes := make(map[string]duoCachedQuote, len(res.Symbols)+1)
	fillQuote := func(sym string, vol float64) {
		var q duoCachedQuote
		q.Volume24hUSDT = vol
		q.UpdatedAt = now
		if bq, okB := bookMap[sym]; okB && bq.BestBid > 0 && bq.BestAsk > bq.BestBid {
			q.SpreadPct = ((bq.BestAsk - bq.BestBid) / bq.BestBid) * 100.0
			q.MarkPrice = (bq.BestBid + bq.BestAsk) / 2.0
		}
		if premMap != nil {
			if pq, okP := premMap[sym]; okP {
				if pq.MarkPrice > 0 {
					q.MarkPrice = pq.MarkPrice
				}
				q.FundingRate = pq.LastFundingRate
			}
		}
		quotes[sym] = q
	}
	for _, item := range res.Symbols {
		fillQuote(item.Symbol, item.Volume24hUSDT)
	}
	if _, hasBTC := quotes[BenchmarkSymbol]; !hasBTC {
		fillQuote(BenchmarkSymbol, volMap[BenchmarkSymbol])
	}

	e.statesMu.Lock()
	e.slv2Symbols = res.SLV2Symbols
	e.slv2Set = slv2Set
	e.slv3Symbols = res.SLV3Symbols
	e.slv3Set = slv3Set
	e.slv4Symbols = res.SLV4Symbols
	e.slv4Set = slv4Set
	e.slv5Symbols = res.SLV5Symbols
	e.slv5Set = slv5Set
	e.duoQuoteCache = quotes
	e.lastScanDiag = res.Diagnostics
	e.lastScanAt = res.ScannedAtUTC
	e.hasScanDiag = true
	e.statesMu.Unlock()
	return res
}

func (e *BotEngine) reconcileMarketStreams(ctx context.Context, extraSymbols ...string) {
	if e == nil {
		return
	}
	e.streamMu.Lock()
	defer e.streamMu.Unlock()

	monitoredSet := make(map[string]bool)
	if e.broker != nil {
		for _, sym := range e.broker.GetMonitoredSymbols() {
			if sym != "" {
				monitoredSet[sym] = true
			}
		}
	}

	e.statesMu.RLock()
	slv2Copy := slices.Clone(e.slv2Symbols)
	prevStream := slices.Clone(e.lastStreamSymbols)
	e.statesMu.RUnlock()

	desiredSet := make(map[string]bool, len(monitoredSet)+len(extraSymbols)+maxIdleStreamAltCoins+1)
	desired := make([]string, 0, len(monitoredSet)+len(extraSymbols)+maxIdleStreamAltCoins+1)
	addSym := func(sym string) {
		up := strings.ToUpper(strings.TrimSpace(sym))
		if up == "" || desiredSet[up] {
			return
		}
		desiredSet[up] = true
		desired = append(desired, up)
	}
	addSym(BenchmarkSymbol)
	for sym := range monitoredSet {
		addSym(sym)
	}
	for _, sym := range extraSymbols {
		addSym(sym)
	}
	addedIdle := 0
	for _, sym := range slv2Copy {
		if addedIdle >= maxIdleStreamAltCoins {
			break
		}
		if !desiredSet[sym] {
			addSym(sym)
			addedIdle++
		}
	}
	slices.Sort(desired)

	e.statesMu.Lock()
	streamAlive := e.publicDynStream != nil && e.marketDynStream != nil && (e.streamCtx == nil || e.streamCtx.Err() == nil)
	unchanged := slices.Equal(prevStream, desired) && streamAlive
	for sym := range e.activeStates {
		if !desiredSet[sym] {
			delete(e.activeStates, sym)
		}
	}
	for _, sym := range desired {
		if _, exists := e.activeStates[sym]; !exists {
			e.filtersMu.RLock()
			ef := e.exchangeFilters[sym]
			e.filtersMu.RUnlock()
			e.activeStates[sym] = model.NewSymbolState(sym, ef, 16, 16)
		}
	}
	e.lastStreamSymbols = desired
	e.statesMu.Unlock()

	if unchanged || ctx == nil || ctx.Err() != nil || e.cfg == nil || e.cfg.WSPublicURL == "" {
		return
	}
	e.applyMarketStreamUpdateLocked(ctx, desired)
}

func retryOnceWithBackoff[T any](ctx context.Context, delay time.Duration, fn func() (T, error)) (T, error) {
	val, err := fn()
	if err == nil || ctx == nil || ctx.Err() != nil {
		return val, err
	}
	t := time.NewTimer(delay)
	select {
	case <-ctx.Done():
		t.Stop()
		return val, ctx.Err()
	case <-t.C:
	}
	return fn()
}

func (e *BotEngine) evaluateDuoCycle(ctx context.Context) {
	if e == nil || !e.cfg.Duo.IsEnabled() || e.shuttingDown.Load() || e.broker == nil || e.client == nil {
		return
	}
	now := e.exchangeNow()
	step := 2 * time.Hour
	if e.cfg.Duo.SLV5.Enabled {
		step = time.Hour
	}
	barEndUTC := now.UTC().Truncate(step)
	barKey := barEndUTC.Unix()
	lastKey := e.lastEvalBarUnix.Load()
	if barKey <= lastKey {
		return
	}
	if !e.lastEvalBarUnix.CompareAndSwap(lastKey, barKey) {
		return
	}

	e.evalWg.Add(1)
	defer e.evalWg.Done()

	cycleCtx, cancel := context.WithTimeout(ctx, 90*time.Second)
	defer cancel()

	filters, err := retryOnceWithBackoff(cycleCtx, 2*time.Second, func() (map[string]model.ExchangeFilter, error) {
		return e.client.FetchExchangeInfo(cycleCtx)
	})
	if err != nil {
		slog.Warn("duo cycle: FetchExchangeInfo failed", "err", err)
		e.lastEvalBarUnix.CompareAndSwap(barKey, lastKey)
		return
	}
	e.filtersMu.Lock()
	e.exchangeFilters = filters
	e.filtersMu.Unlock()

	volMap, err := retryOnceWithBackoff(cycleCtx, 2*time.Second, func() (map[string]float64, error) {
		return e.client.Fetch24hTickers(cycleCtx)
	})
	if err != nil {
		slog.Warn("duo cycle: Fetch24hTickers failed", "err", err)
		e.lastEvalBarUnix.CompareAndSwap(barKey, lastKey)
		return
	}
	initialBookMap, err := retryOnceWithBackoff(cycleCtx, 2*time.Second, func() (map[string]model.BookQuote, error) {
		return e.client.FetchBookTickers(cycleCtx)
	})
	if err != nil {
		slog.Warn("duo cycle: initial FetchBookTickers failed", "err", err)
		e.lastEvalBarUnix.CompareAndSwap(barKey, lastKey)
		return
	}
	initialBookAt := e.exchangeNow()

	if e.cfg != nil && !e.cfg.DryRun && e.liveBroker != nil && e.liveBroker.IsAccountStale(time.Now().UTC()) {
		rCtx, rCancel := context.WithTimeout(cycleCtx, 3*time.Second)
		_ = e.liveBroker.RefreshAccount(rCtx)
		rCancel()
	}

	fetchKlinesFn := func(sym, interval string, limit int) []model.Candle {
		k, kErr := retryOnceWithBackoff(cycleCtx, 2*time.Second, func() ([]model.Candle, error) {
			return e.client.FetchKlines(cycleCtx, sym, interval, limit)
		})
		if kErr != nil {
			slog.Warn("duo cycle: kline fetch failed", "symbol", sym, "interval", interval, "err", kErr)
			return nil
		}
		return k
	}
	refreshQuotesFn := func(qCtx context.Context) (map[string]model.BookQuote, map[string]exchange.PremiumIndexQuote, time.Time, time.Time) {
		freshBooks, bErr := retryOnceWithBackoff(qCtx, time.Second, func() (map[string]model.BookQuote, error) {
			return e.client.FetchBookTickers(qCtx)
		})
		bookAt := e.exchangeNow()
		if bErr != nil {
			slog.Warn("duo cycle: post-kline FetchBookTickers failed; using scan-time BBO", "err", bErr)
			freshBooks = initialBookMap
			bookAt = initialBookAt
		}
		freshPrems, pErr := retryOnceWithBackoff(qCtx, time.Second, func() (map[string]exchange.PremiumIndexQuote, error) {
			return e.client.FetchPremiumIndexMap(qCtx)
		})
		premAt := e.exchangeNow()
		if pErr != nil {
			slog.Warn("duo cycle: post-kline FetchPremiumIndexMap failed", "err", pErr)
			freshPrems = nil
			premAt = time.Time{}
		}
		return freshBooks, freshPrems, bookAt, premAt
	}
	e.evaluateDuoBarWithData(cycleCtx, barEndUTC, filters, volMap, initialBookMap, nil, fetchKlinesFn, refreshQuotesFn)
}

func (e *BotEngine) fetchAndMergeBarHistory(
	ctx context.Context,
	symbols []string,
	interval string,
	barDur time.Duration,
	barEndUTC time.Time,
	capBars int,
	storeMap map[string][]model.Candle,
	fetchKlinesFn func(symbol, interval string, limit int) []model.Candle,
) map[string][]model.Candle {
	out := make(map[string][]model.Candle, len(symbols))
	if len(symbols) == 0 || fetchKlinesFn == nil {
		return out
	}
	barOpenUTC := barEndUTC.Add(-barDur)
	var mu sync.Mutex
	workers := 6
	if len(symbols) < workers {
		workers = len(symbols)
	}
	symCh := make(chan string, len(symbols))
	for _, s := range symbols {
		symCh <- s
	}
	close(symCh)

	var wg sync.WaitGroup
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for sym := range symCh {
				if ctx != nil && ctx.Err() != nil {
					return
				}
				e.barMu.Lock()
				existing := slices.Clone(storeMap[sym])
				e.barMu.Unlock()

				needFull := len(existing) < capBars-20
				if !needFull && len(existing) > 0 {
					lastOpen := existing[len(existing)-1].OpenTime
					if barOpenUTC.Sub(lastOpen) > 12*barDur {
						needFull = true
					}
				}
				limit := 24
				if needFull {
					limit = capBars
				}

				var merged []model.Candle
				if len(existing) > 0 && existing[len(existing)-1].OpenTime.Equal(barOpenUTC) && len(existing) >= capBars-20 {
					merged = existing
				} else {
					raw := fetchKlinesFn(sym, interval, limit)
					if valid, vErr := model.ValidateAndFilterCandles(raw, barEndUTC, barDur); vErr == nil && len(valid) > 0 {
						merged = mergeSortedCandles(existing, valid, capBars)
						e.barMu.Lock()
						storeMap[sym] = merged
						e.barMu.Unlock()
					} else {
						merged = existing
					}
				}
				if len(merged) > 0 {
					mu.Lock()
					out[sym] = merged
					mu.Unlock()
				}
			}
		}()
	}
	wg.Wait()
	return out
}

type quoteRefreshFunc func(context.Context) (map[string]model.BookQuote, map[string]exchange.PremiumIndexQuote, time.Time, time.Time)

func (e *BotEngine) evaluateDuoBarWithData(
	ctx context.Context,
	barEndUTC time.Time,
	filters map[string]model.ExchangeFilter,
	volMap map[string]float64,
	bookMap map[string]model.BookQuote,
	premMap map[string]exchange.PremiumIndexQuote,
	fetchKlinesFn func(symbol, interval string, limit int) []model.Candle,
	refreshQuotesOpt ...quoteRefreshFunc,
) {
	if e == nil || (!e.evaluatorCfg.SLV2.Enabled && !e.evaluatorCfg.SLV3.Enabled && !e.evaluatorCfg.SLV4.Enabled && !e.evaluatorCfg.SLV5.Enabled) || e.shuttingDown.Load() || e.broker == nil {
		return
	}
	now := e.exchangeNow()
	scanRes := e.applyUniverseScan(filters, volMap, bookMap, premMap, now)
	is1hClose := true
	is2hClose := barEndUTC.UTC().Hour()%2 == 0
	is4hClose := barEndUTC.UTC().Hour()%4 == 0

	e.barMu.Lock()
	if e.candles1h == nil {
		e.candles1h = make(map[string][]model.Candle)
	}
	if e.candles2h == nil {
		e.candles2h = make(map[string][]model.Candle)
	}
	if e.candles4h == nil {
		e.candles4h = make(map[string][]model.Candle)
	}
	e.barMu.Unlock()

	var data1h, data2h, data4h map[string][]model.Candle
	if is2hClose && e.evaluatorCfg.SLV3.Enabled && len(scanRes.SLV3Symbols) > 0 {
		data2h = e.fetchAndMergeBarHistory(ctx, scanRes.SLV3Symbols, "2h", 2*time.Hour, barEndUTC, strategy.SLV3HistoryCap, e.candles2h, fetchKlinesFn)
	}
	if is4hClose && (e.evaluatorCfg.SLV2.Enabled || e.evaluatorCfg.SLV4.Enabled || e.evaluatorCfg.SLV5.Enabled) {
		seen4h := make(map[string]bool, 1+len(scanRes.SLV2Symbols)+len(scanRes.SLV4Symbols)+len(scanRes.SLV5Symbols))
		targets4h := make([]string, 0, 1+len(scanRes.SLV2Symbols)+len(scanRes.SLV4Symbols)+len(scanRes.SLV5Symbols))
		add4h := func(s string) {
			if s == "" || seen4h[s] {
				return
			}
			seen4h[s] = true
			targets4h = append(targets4h, s)
		}
		add4h(BenchmarkSymbol)
		if e.evaluatorCfg.SLV2.Enabled {
			for _, s := range scanRes.SLV2Symbols {
				add4h(s)
			}
		}
		if e.evaluatorCfg.SLV4.Enabled {
			for _, s := range scanRes.SLV4Symbols {
				add4h(s)
			}
		}
		if e.evaluatorCfg.SLV5.Enabled {
			for _, s := range scanRes.SLV5Symbols {
				add4h(s)
			}
		}
		data4h = e.fetchAndMergeBarHistory(ctx, targets4h, "4h", 4*time.Hour, barEndUTC, strategy.SLV2HistoryCap, e.candles4h, fetchKlinesFn)
	}
	e.lastBaseEntryMu.Lock()
	lastBaseAt := e.lastBaseEntryTime
	e.lastBaseEntryMu.Unlock()
	activeBaseSlotsAtStart := e.broker.GetActiveSlotCount()
	if counter, okC := e.broker.(sleeveSlotCounter); okC {
		activeBaseSlotsAtStart = counter.GetActiveSlotCountByFilter(func(id string) bool { return !strategy.IsSLV5Strategy(id) })
	}
	okStandbyEval, _ := strategy.CanEvaluateStandbySleeve(e.evaluatorCfg.SLV5, activeBaseSlotsAtStart, lastBaseAt, now)
	if is1hClose && okStandbyEval && len(scanRes.SLV5Symbols) > 0 {
		data1h = e.fetchAndMergeBarHistory(ctx, scanRes.SLV5Symbols, "1h", time.Hour, barEndUTC, strategy.SLV5HistoryCap, e.candles1h, fetchKlinesFn)
		if !is4hClose {
			// Reuse cached 4h candles for SLV5 on odd UTC hours; hydrate cold/newly-promoted symbols + BTC on boot cleanly.
			latest4hEnd := barEndUTC.UTC().Truncate(4 * time.Hour)
			expected4hOpen := latest4hEnd.Add(-4 * time.Hour)
			var missing4h []string
			seenMiss4h := make(map[string]bool, len(scanRes.SLV5Symbols)+1)
			addMissing4h := func(sym string) {
				if sym == "" || seenMiss4h[sym] {
					return
				}
				seenMiss4h[sym] = true
				missing4h = append(missing4h, sym)
			}
			e.statesMu.RLock()
			curBTCRegimeValid := e.lastBTCRegimeValid
			curBTCRegimeBarOpen := e.lastBTCRegimeBarOpen
			e.statesMu.RUnlock()
			e.barMu.Lock()
			btcCached := e.candles4h[BenchmarkSymbol]
			if !curBTCRegimeValid || !curBTCRegimeBarOpen.Equal(expected4hOpen) || len(btcCached) == 0 || !btcCached[len(btcCached)-1].OpenTime.Equal(expected4hOpen) {
				addMissing4h(BenchmarkSymbol)
			}
			for _, s := range scanRes.SLV5Symbols {
				bars := e.candles4h[s]
				if len(bars) < 60 || bars[len(bars)-1].OpenTime.Before(expected4hOpen) {
					addMissing4h(s)
				}
			}
			e.barMu.Unlock()
			if len(missing4h) > 0 {
				_ = e.fetchAndMergeBarHistory(ctx, missing4h, "4h", 4*time.Hour, latest4hEnd, strategy.SLV2HistoryCap, e.candles4h, fetchKlinesFn)
			}
			e.barMu.Lock()
			data4h = make(map[string][]model.Candle, len(scanRes.SLV5Symbols)+1)
			if btcBars := e.candles4h[BenchmarkSymbol]; len(btcBars) > 0 {
				data4h[BenchmarkSymbol] = slices.Clone(btcBars)
			}
			for _, s := range scanRes.SLV5Symbols {
				if bars := e.candles4h[s]; len(bars) > 0 {
					data4h[s] = slices.Clone(bars)
				}
			}
			e.barMu.Unlock()
		}
	}
	e.pruneBarHistoryMaps(scanRes.SLV3Symbols, scanRes.SLV2Symbols, scanRes.SLV4Symbols, scanRes.SLV5Symbols)

	e.statesMu.RLock()
	btcRegime, btcRegimeValid := e.lastBTCRegime, e.lastBTCRegimeValid
	btcRegimeBarOpen := e.lastBTCRegimeBarOpen
	e.statesMu.RUnlock()
	expectedBTC4hOpen := barEndUTC.UTC().Truncate(4 * time.Hour).Add(-4 * time.Hour)
	if btcRegimeValid && !btcRegimeBarOpen.IsZero() && !btcRegimeBarOpen.Equal(expectedBTC4hOpen) {
		btcRegimeValid = false
	}
	if (is4hClose || (!btcRegimeValid && okStandbyEval && e.evaluatorCfg.SLV5.Enabled)) && (e.evaluatorCfg.SLV2.Enabled || e.evaluatorCfg.SLV4.Enabled || e.evaluatorCfg.SLV5.Enabled) {
		btcBars := data4h[BenchmarkSymbol]
		if len(btcBars) > 0 && btcBars[len(btcBars)-1].OpenTime.Equal(expectedBTC4hOpen) {
			btcRegime, btcRegimeValid = e.updateBTC4hRegimeState(btcBars)
		} else {
			btcRegimeValid = false
		}
		if !btcRegimeValid {
			slog.Warn("duo cycle: BTC 4h regime classification invalid/stale; blocking regime-dependent entries and preserving telemetry")
		}
	}

	bookFetchedAt := now
	fundingFetchedAt := now
	refreshQuotes := func() {
		if len(refreshQuotesOpt) == 0 || refreshQuotesOpt[0] == nil {
			return
		}
		freshBooks, freshPrems, bfAt, ffAt := refreshQuotesOpt[0](ctx)
		if len(freshBooks) > 0 {
			bookMap = freshBooks
			if !bfAt.IsZero() {
				bookFetchedAt = bfAt
			}
		}
		if len(freshPrems) > 0 {
			premMap = freshPrems
			if !ffAt.IsZero() {
				fundingFetchedAt = ffAt
			}
		}
		e.applyUniverseScan(filters, volMap, bookMap, premMap, bookFetchedAt)
	}
	refreshQuotes()

	buildSnap := func(sym string, evalNow time.Time, portDD float64, cooldownMap map[string]storage.RecentExitRecord) model.MarketSnapshot {
		bq, hasBook := bookMap[sym]
		pq, hasPrem := premMap[sym]
		snap := model.MarketSnapshot{
			Symbol:               sym,
			Filter:               filters[sym],
			Now:                  evalNow,
			BestBid:              bq.BestBid,
			BestAsk:              bq.BestAsk,
			MarkPrice:            pq.MarkPrice,
			FundingRate:          pq.LastFundingRate,
			FundingIntervalHours: e.getFundingIntervalHours(sym),
			PortfolioDrawdownPct: portDD,
		}
		if hasBook && bq.BestBid > 0 && bq.BestAsk > bq.BestBid {
			snap.BookUpdatedAt = bookFetchedAt
		}
		if hasPrem && pq.MarkPrice > 0 {
			snap.MarkPriceUpdatedAt = fundingFetchedAt
			snap.FundingUpdatedAt = fundingFetchedAt
		} else if snap.BestBid > 0 && snap.BestAsk > snap.BestBid {
			snap.MarkPrice = (snap.BestBid + snap.BestAsk) / 2.0
			snap.MarkPriceUpdatedAt = bookFetchedAt
		}
		e.cooldownMu.RLock()
		if exitRec, okC := cooldownMap[sym]; okC {
			snap.LastExitTime = exitRec.ClosedAt
			snap.LastExitReason = exitRec.ExitReason
		}
		e.cooldownMu.RUnlock()
		return snap
	}

	buildRecs := func() ([]duoAuditRecord, []duoAuditRecord, decimal.Decimal, decimal.Decimal) {
		evalNow := e.exchangeNow()
		accountStale := e.cfg != nil && !e.cfg.DryRun && e.liveBroker != nil && e.liveBroker.IsAccountStale(time.Now().UTC())
		totEq := e.broker.GetEffectiveTotalEquityUSDT()
		availBal := e.broker.GetAvailableBalanceUSDT()
		portDD := e.broker.GetDrawdownFromPeakPct()
		sizingEquity := totEq
		if e.cfg != nil && !e.cfg.EquityModeCompounding && e.cfg.InitialEquity.GreaterThan(decimal.Zero) {
			sizingEquity = e.cfg.InitialEquity
		}
		maxDailyDD := e.evaluatorCfg.MaxDailyDrawdownPct
		if e.cfg != nil && e.cfg.MaxDailyDrawdown < 0 {
			maxDailyDD = e.cfg.MaxDailyDrawdown
		}
		isDailyBreached := e.broker.IsCircuitBreakerTripped() || (e.broker.GetDailyTotalDrawdownPct() <= maxDailyDD)
		if !isDailyBreached && e.slGuard != nil {
			if paused, _ := e.slGuard.IsPaused(evalNow); paused {
				isDailyBreached = true
			}
		}

		var approved []duoAuditRecord
		var rejected []duoAuditRecord
		bar1hOpen := barEndUTC.Add(-1 * time.Hour)
		bar2hOpen := barEndUTC.Add(-2 * time.Hour)
		bar4hOpen := barEndUTC.Add(-4 * time.Hour)

		if is2hClose && e.evaluatorCfg.SLV3.Enabled {
			for _, sym := range scanRes.SLV3Symbols {
				snap := buildSnap(sym, evalNow, portDD, e.slv3CooldownExits)
				c2h := data2h[sym]
				var cand strategy.DuoCandidate
				switch {
				case accountStale:
					cand = strategy.DuoCandidate{Symbol: sym, Side: model.SideShort, StrategyID: strategy.StrategyIDSLV3Trend2hShort, Reason: "STALE_ACCOUNT_FEED"}
				case len(c2h) == 0 || !c2h[len(c2h)-1].OpenTime.Equal(bar2hOpen):
					cand = strategy.DuoCandidate{Symbol: sym, Side: model.SideShort, StrategyID: strategy.StrategyIDSLV3Trend2hShort, Reason: "STALE_2H_CANDLE"}
				default:
					cand = strategy.EvaluateSLV3ShortCandidate(snap, c2h, filters[sym].OnboardDate, e.broker.HasActiveOrderOrPosition(sym), isDailyBreached, e.evaluatorCfg)
				}
				rec := duoAuditRecord{sym: sym, snap: snap, cand: cand, decision: "REJECT", reason: cand.Reason, subReason: cand.SubReason}
				if cand.Approved {
					approved = append(approved, rec)
				} else {
					rejected = append(rejected, rec)
				}
			}
		}

		if is4hClose && e.evaluatorCfg.SLV2.Enabled {
			for _, sym := range scanRes.SLV2Symbols {
				snap := buildSnap(sym, evalNow, portDD, e.slv2CooldownExits)
				c4h := data4h[sym]
				var cand strategy.DuoCandidate
				switch {
				case accountStale:
					cand = strategy.DuoCandidate{Symbol: sym, Side: model.SideLong, StrategyID: strategy.StrategyIDSLV2CTA4hLong, Reason: "STALE_ACCOUNT_FEED"}
				case len(c4h) == 0 || !c4h[len(c4h)-1].OpenTime.Equal(bar4hOpen):
					cand = strategy.DuoCandidate{Symbol: sym, Side: model.SideLong, StrategyID: strategy.StrategyIDSLV2CTA4hLong, Reason: "STALE_4H_CANDLE"}
				default:
					cand = strategy.EvaluateSLV2LongCandidate(snap, c4h, btcRegime, btcRegimeValid, filters[sym].OnboardDate, e.broker.HasActiveOrderOrPosition(sym), isDailyBreached, e.evaluatorCfg)
				}
				rec := duoAuditRecord{sym: sym, snap: snap, cand: cand, decision: "REJECT", reason: cand.Reason, subReason: cand.SubReason}
				if cand.Approved {
					approved = append(approved, rec)
				} else {
					rejected = append(rejected, rec)
				}
			}
		}

		if is4hClose && e.evaluatorCfg.SLV4.Enabled {
			for _, sym := range scanRes.SLV4Symbols {
				snap := buildSnap(sym, evalNow, portDD, e.slv4CooldownExits)
				c4h := data4h[sym]
				var cand strategy.DuoCandidate
				switch {
				case accountStale:
					cand = strategy.DuoCandidate{Symbol: sym, Side: model.SideLong, StrategyID: strategy.StrategyIDSLV4Carry4hLong, Reason: "STALE_ACCOUNT_FEED"}
				case len(c4h) == 0 || !c4h[len(c4h)-1].OpenTime.Equal(bar4hOpen):
					cand = strategy.DuoCandidate{Symbol: sym, Side: model.SideLong, StrategyID: strategy.StrategyIDSLV4Carry4hLong, Reason: "STALE_4H_CANDLE"}
				default:
					cand = strategy.EvaluateSLV4Carry4hLongCandidate(snap, c4h, btcRegime, btcRegimeValid, filters[sym].OnboardDate, e.broker.HasActiveOrderOrPosition(sym), isDailyBreached, e.evaluatorCfg)
				}
				rec := duoAuditRecord{sym: sym, snap: snap, cand: cand, decision: "REJECT", reason: cand.Reason, subReason: cand.SubReason}
				if cand.Approved {
					approved = append(approved, rec)
				} else {
					rejected = append(rejected, rec)
				}
			}
		}

		if is1hClose && okStandbyEval && e.evaluatorCfg.SLV5.Enabled {
			for _, sym := range scanRes.SLV5Symbols {
				snap := buildSnap(sym, evalNow, portDD, e.slv5CooldownExits)
				c1h := data1h[sym]
				c4h := data4h[sym]
				var cand strategy.DuoCandidate
				switch {
				case accountStale:
					cand = strategy.DuoCandidate{Symbol: sym, Side: model.SideShort, StrategyID: strategy.StrategyIDSLV5Pullback1hShort, Reason: "STALE_ACCOUNT_FEED"}
				case len(c1h) == 0 || !c1h[len(c1h)-1].OpenTime.Equal(bar1hOpen):
					cand = strategy.DuoCandidate{Symbol: sym, Side: model.SideShort, StrategyID: strategy.StrategyIDSLV5Pullback1hShort, Reason: "STALE_1H_CANDLE"}
				case len(c4h) == 0 || !c4h[len(c4h)-1].OpenTime.Equal(expectedBTC4hOpen):
					cand = strategy.DuoCandidate{Symbol: sym, Side: model.SideShort, StrategyID: strategy.StrategyIDSLV5Pullback1hShort, Reason: "STALE_4H_CANDLE"}
				default:
					cand = strategy.EvaluateSLV5Pullback1hShortCandidate(snap, c1h, c4h, btcRegime, btcRegimeValid, filters[sym].OnboardDate, e.broker.HasActiveOrderOrPosition(sym), isDailyBreached, e.evaluatorCfg)
				}
				rec := duoAuditRecord{sym: sym, snap: snap, cand: cand, decision: "REJECT", reason: cand.Reason, subReason: cand.SubReason}
				if cand.Approved {
					approved = append(approved, rec)
				} else {
					rejected = append(rejected, rec)
				}
			}
		}

		slices.SortFunc(approved, func(a, b duoAuditRecord) int {
			return strategy.CompareDuoCandidates(a.cand, b.cand)
		})
		return approved, rejected, sizingEquity, availBal
	}

	var verifiedApprovedSet map[string]bool
	if e.cfg != nil && !e.cfg.DryRun {
		verifiedApprovedSet = make(map[string]bool)
		preApproved, _, _, _ := buildRecs()
		e.seedApprovedQuotes(preApproved)
		if len(preApproved) > 0 {
			approvedSyms := make([]string, 0, len(preApproved))
			for _, rec := range preApproved {
				approvedSyms = append(approvedSyms, rec.sym)
			}
			verified := e.verifyLiveSymbolList(ctx, approvedSyms)
			for _, s := range verified {
				verifiedApprovedSet[s] = true
			}
			// Refresh BBO/Mark/Funding & akun bila perlu pasca verifikasi REST sekuensial agar timestamp tidak melewati staleness window.
			refreshQuotes()
			if freshApproved, _, _, _ := buildRecs(); len(freshApproved) > 0 {
				e.seedApprovedQuotes(freshApproved)
			}
			if e.liveBroker != nil && e.client != nil && e.liveBroker.IsAccountStale(time.Now().UTC()) {
				rCtx, rCancel := context.WithTimeout(ctx, 3*time.Second)
				_ = e.liveBroker.RefreshAccount(rCtx)
				rCancel()
			}
		}
	} else {
		preApproved, _, _, _ := buildRecs()
		e.seedApprovedQuotes(preApproved)
	}

	e.evalSubmitMu.Lock()
	approved, rejected, sizingEquity, availBal := buildRecs()
	finalResults := make([]duoAuditRecord, 0, len(approved)+len(rejected))
	finalResults = append(finalResults, rejected...)

	maxSlots := e.evaluatorCfg.MaxSlots
	if maxSlots <= 0 {
		maxSlots = 6
	}
	maxEntriesPerCycle := e.evaluatorCfg.MaxEntriesPerCycle
	acceptedInCycle := 0
	activeSlots := e.broker.GetActiveSlotCount()
	var activeLongSlots, activeShortSlots int
	if sideCounter, okSide := e.broker.(sideSlotCounter); okSide {
		activeLongSlots = sideCounter.GetActiveSideSlotCount(model.SideLong)
		activeShortSlots = sideCounter.GetActiveSideSlotCount(model.SideShort)
	}
	activeStandbySlots := 0
	activeBaseSlots := activeSlots
	if counter, okC := e.broker.(sleeveSlotCounter); okC {
		activeStandbySlots = counter.GetActiveSlotCountByFilter(strategy.IsSLV5Strategy)
		activeBaseSlots = counter.GetActiveSlotCountByFilter(func(id string) bool { return !strategy.IsSLV5Strategy(id) })
	}

	baseAcceptedInCycle := false
	baseStampAt := barEndUTC.UTC()
	if baseStampAt.IsZero() {
		baseStampAt = now
	}
	for i := range approved {
		rec := approved[i]
		if verifiedApprovedSet != nil && !verifiedApprovedSet[rec.sym] {
			rec.decision = "REJECT"
			rec.reason = "LIVE_SYMBOL_SETUP_FAILED"
			finalResults = append(finalResults, rec)
			continue
		}
		if strategy.IsSLV5Strategy(rec.cand.StrategyID) {
			if baseAcceptedInCycle {
				rec.decision = "REJECT"
				rec.reason = "STANDBY_IDLE_WINDOW_NOT_MET"
				finalResults = append(finalResults, rec)
				continue
			}
			e.lastBaseEntryMu.Lock()
			curLastBase := e.lastBaseEntryTime
			e.lastBaseEntryMu.Unlock()
			if okSB, sbReason := strategy.CanEvaluateStandbySleeve(e.evaluatorCfg.SLV5, activeBaseSlots, curLastBase, rec.snap.Now); !okSB {
				rec.decision = "REJECT"
				rec.reason = sbReason
				finalResults = append(finalResults, rec)
				continue
			}
			if okOwn, ownReason, ownSub := strategy.CheckStandbyOwnSlotLimit(rec.cand, activeStandbySlots, e.evaluatorCfg); !okOwn {
				rec.decision = "REJECT"
				rec.reason = ownReason
				rec.subReason = ownSub
				finalResults = append(finalResults, rec)
				continue
			}
		}
		if allowed, reason, subReason := strategy.CheckCycleSlotLimits(
			rec.cand,
			acceptedInCycle, maxEntriesPerCycle,
			activeSlots, maxSlots,
			activeLongSlots, activeShortSlots, e.evaluatorCfg.MaxDirectionalSlots,
			e.broker.HasActiveOrderOrPosition(rec.sym),
		); !allowed {
			rec.decision = "REJECT"
			rec.reason = reason
			rec.subReason = subReason
			finalResults = append(finalResults, rec)
			continue
		}

		intent, okBuild, buildReason := strategy.BuildDuoOrderIntent(rec.cand, rec.snap, sizingEquity, availBal, e.evaluatorCfg)
		if !okBuild {
			rec.decision = "REJECT"
			rec.reason = buildReason
			finalResults = append(finalResults, rec)
			continue
		}

		if e.liveBroker != nil {
			prepared, prepErr := e.liveBroker.PreparePreSubmitIntent(intent)
			if prepErr != nil {
				rec.decision = "REJECT"
				rec.reason = "BROKER_REJECTED"
				rec.subReason = prepErr.Error()
				finalResults = append(finalResults, rec)
				continue
			}
			startAttempt := 0
			if !prepared.LimitPrice.Equal(intent.LimitPrice) {
				startAttempt = 1
			}
			reserved, reserveErr := e.liveBroker.ReserveEntryIntent(prepared)
			if !reserved || reserveErr != nil {
				rec.decision = "REJECT"
				rec.reason = "BROKER_REJECTED"
				if reserveErr != nil {
					rec.subReason = reserveErr.Error()
				}
				finalResults = append(finalResults, rec)
				continue
			}
			rec.intent = prepared
			rec.approved = true
			acceptedInCycle++
			rec.decision = "APPROVE"
			rec.reason = "SIGNAL_APPROVED"
			rec.needLiveNet = true
			rec.liveOrigLimit = intent.LimitPrice
			rec.liveStartAtt = startAttempt
			if !strategy.IsSLV5Strategy(intent.StrategyID) {
				baseAcceptedInCycle = true
			}
			activeSlots = e.broker.GetActiveSlotCount()
			if sideCounter, okSide := e.broker.(sideSlotCounter); okSide {
				activeLongSlots = sideCounter.GetActiveSideSlotCount(model.SideLong)
				activeShortSlots = sideCounter.GetActiveSideSlotCount(model.SideShort)
			}
			if counter, okC := e.broker.(sleeveSlotCounter); okC {
				activeStandbySlots = counter.GetActiveSlotCountByFilter(strategy.IsSLV5Strategy)
				activeBaseSlots = counter.GetActiveSlotCountByFilter(func(id string) bool { return !strategy.IsSLV5Strategy(id) })
			}
			if e.cfg == nil || e.cfg.DeductPendingMargin {
				availBal = e.broker.GetAvailableBalanceUSDT()
			}
		} else {
			reserved, submitErr := e.broker.SubmitLimitEntry(intent)
			if reserved && submitErr == nil {
				rec.intent = intent
				rec.approved = true
				acceptedInCycle++
				rec.decision = "APPROVE"
				rec.reason = "SIGNAL_APPROVED"
				if !strategy.IsSLV5Strategy(intent.StrategyID) {
					baseAcceptedInCycle = true
					e.lastBaseEntryMu.Lock()
					e.lastBaseEntryTime = baseStampAt
					e.lastBaseEntryMu.Unlock()
				}
				activeSlots = e.broker.GetActiveSlotCount()
				if sideCounter, okSide := e.broker.(sideSlotCounter); okSide {
					activeLongSlots = sideCounter.GetActiveSideSlotCount(model.SideLong)
					activeShortSlots = sideCounter.GetActiveSideSlotCount(model.SideShort)
				}
				if counter, okC := e.broker.(sleeveSlotCounter); okC {
					activeStandbySlots = counter.GetActiveSlotCountByFilter(strategy.IsSLV5Strategy)
					activeBaseSlots = counter.GetActiveSlotCountByFilter(func(id string) bool { return !strategy.IsSLV5Strategy(id) })
				}
				if e.cfg == nil || e.cfg.DeductPendingMargin {
					availBal = e.broker.GetAvailableBalanceUSDT()
				}
				slog.Info("DUO ENTRY ACCEPTED", "symbol", intent.Symbol, "side", intent.Side, "strategyID", intent.StrategyID, "score", rec.cand.Score, "qty", intent.Qty, "price", intent.LimitPrice)
			} else {
				rec.decision = "REJECT"
				rec.reason = "BROKER_REJECTED"
				if submitErr != nil {
					rec.subReason = submitErr.Error()
				}
			}
		}
		finalResults = append(finalResults, rec)
	}
	e.evalSubmitMu.Unlock()

	// Phase A: Dispatch all live network orders and update market WS streams before slow SQLite writes.
	var acceptedRecs []duoAuditRecord
	var streamSyms []string
	confirmedBaseEntry := false
	for i := range finalResults {
		rec := &finalResults[i]
		if rec.needLiveNet && e.liveBroker != nil {
			submitted, submitErr := e.liveBroker.SubmitReservedEntryWithParams(rec.intent, rec.liveOrigLimit, rec.liveStartAtt)
			if !submitted || submitErr != nil {
				rec.approved = false
				rec.decision = "REJECT"
				rec.reason = "BROKER_REJECTED"
				if submitErr != nil {
					rec.subReason = submitErr.Error()
				}
				if e.broker.HasActiveOrderOrPosition(rec.sym) {
					streamSyms = append(streamSyms, rec.sym)
				}
			}
		}
		if rec.approved {
			if !strategy.IsSLV5Strategy(rec.intent.StrategyID) && e.liveBroker != nil {
				confirmedBaseEntry = true
			}
			acceptedRecs = append(acceptedRecs, *rec)
			streamSyms = append(streamSyms, rec.sym)
		}
	}
	if confirmedBaseEntry {
		e.lastBaseEntryMu.Lock()
		e.lastBaseEntryTime = baseStampAt
		e.lastBaseEntryMu.Unlock()
	}

	if len(streamSyms) > 0 {
		e.reconcileMarketStreams(ctx, streamSyms...)
		e.seedApprovedQuotes(acceptedRecs)
	}

	// Phase B: Persist SQLite signal audit records and attach IDs asynchronously relative to order entry.
	for i := range finalResults {
		rec := &finalResults[i]
		evalSide := string(rec.cand.Side)
		if evalSide == "" {
			evalSide = "NONE"
		}
		spreadPct := 0.0
		if rec.snap.BestBid > 0 && rec.snap.BestAsk > rec.snap.BestBid {
			spreadPct = ((rec.snap.BestAsk - rec.snap.BestBid) / rec.snap.BestBid) * 100.0
		}
		var limF, slF, tpF float64
		if rec.approved {
			limF, _ = rec.intent.LimitPrice.Float64()
			slF, _ = rec.intent.SLPrice.Float64()
			tpF, _ = rec.intent.TPPrice.Float64()
		}
		auditTime := rec.cand.BarOpenUTC
		if auditTime.IsZero() {
			auditTime = barEndUTC
		}
		stateMode := "DRY_RUN"
		if e.cfg != nil && !e.cfg.DryRun {
			stateMode = "LIVE"
		}
		if e.repo != nil {
			sigID, logErr := e.repo.LogSignalAuditForMode(
				context.Background(),
				stateMode,
				auditTime,
				rec.sym,
				evalSide,
				rec.cand.Close,
				rec.cand.EMATrend,
				rec.cand.EMASlow,
				rec.cand.ATR14,
				rec.cand.ER20,
				0.0,
				rec.cand.FundingRate,
				spreadPct,
				rec.cand.Vol24hUSDT/1_000_000.0,
				rec.cand.Score,
				limF,
				slF,
				tpF,
				rec.decision,
				rec.reason,
				rec.subReason,
				strategy.NormalizeStrategyID(rec.cand.StrategyID),
			)
			if logErr != nil {
				slog.Error("failed to log D1_DUO_PURE signal audit", "symbol", rec.sym, "err", logErr)
			} else if rec.approved && sigID > 0 {
				e.attachSignalAuditID(rec.intent.Symbol, rec.intent.ClientOrderID, sigID)
			}
		}
	}

	slog.Info("D1_DUO cycle completed",
		"barEndUTC", barEndUTC.UTC().Format(time.RFC3339),
		"is4h", is4hClose,
		"slv3Eval", len(scanRes.SLV3Symbols),
		"slv2Eval", len(scanRes.SLV2Symbols),
		"slv4Eval", len(scanRes.SLV4Symbols),
		"slv5Eval", len(scanRes.SLV5Symbols),
		"approved", len(acceptedRecs),
	)
}

func (e *BotEngine) seedApprovedQuotes(recs []duoAuditRecord) {
	if e == nil || len(recs) == 0 {
		return
	}
	e.statesMu.Lock()
	if e.activeStates == nil {
		e.activeStates = make(map[string]*model.SymbolState)
	}
	for _, rec := range recs {
		st, exists := e.activeStates[rec.sym]
		if !exists || st == nil {
			st = model.NewSymbolState(rec.sym, rec.snap.Filter, 16, 16)
			e.activeStates[rec.sym] = st
		}
		if rec.snap.BestBid > 0 && rec.snap.BestAsk > rec.snap.BestBid {
			st.Mu.Lock()
			st.BestBid = rec.snap.BestBid
			st.BestAsk = rec.snap.BestAsk
			st.BookUpdatedAt = rec.snap.BookUpdatedAt
			if rec.snap.MarkPrice > 0 {
				st.MarkPrice = rec.snap.MarkPrice
				st.MarkPriceUpdatedAt = rec.snap.MarkPriceUpdatedAt
			}
			st.FundingRate = rec.snap.FundingRate
			st.FundingUpdatedAt = rec.snap.FundingUpdatedAt
			st.Mu.Unlock()
		}
	}
	e.statesMu.Unlock()

	if e.broker != nil {
		for _, rec := range recs {
			if rec.snap.BestBid > 0 && rec.snap.BestAsk > rec.snap.BestBid {
				ts := rec.snap.BookUpdatedAt
				if ts.IsZero() {
					ts = rec.snap.Now
				}
				e.broker.OnRealtimeTick(rec.sym, rec.snap.BestBid, rec.snap.BestAsk, rec.snap.MarkPrice, 0, 0, false, ts)
			}
		}
	}
}

func (e *BotEngine) pruneBarHistoryMaps(slv3Syms, slv2Syms, slv4Syms, slv5Syms []string) {
	keep1h := make(map[string]bool, len(slv5Syms)+8)
	for _, s := range slv5Syms {
		keep1h[s] = true
	}
	keep2h := make(map[string]bool, len(slv3Syms)+8)
	for _, s := range slv3Syms {
		keep2h[s] = true
	}
	keep4h := make(map[string]bool, len(slv2Syms)+len(slv4Syms)+len(slv5Syms)+9)
	keep4h[BenchmarkSymbol] = true
	for _, s := range slv2Syms {
		keep4h[s] = true
	}
	for _, s := range slv4Syms {
		keep4h[s] = true
	}
	for _, s := range slv5Syms {
		keep4h[s] = true
	}
	if e.broker != nil {
		for _, s := range e.broker.GetMonitoredSymbols() {
			keep1h[s] = true
			keep2h[s] = true
			keep4h[s] = true
		}
	}
	e.barMu.Lock()
	for sym := range e.candles1h {
		if !keep1h[sym] {
			delete(e.candles1h, sym)
		}
	}
	for sym := range e.candles2h {
		if !keep2h[sym] {
			delete(e.candles2h, sym)
		}
	}
	for sym := range e.candles4h {
		if !keep4h[sym] {
			delete(e.candles4h, sym)
		}
	}
	e.barMu.Unlock()
}

func mergeSortedCandles(existing, incoming []model.Candle, capBars int) []model.Candle {
	byOpen := make(map[int64]model.Candle, len(existing)+len(incoming))
	for _, c := range existing {
		byOpen[c.OpenTime.UnixMilli()] = c
	}
	for _, c := range incoming {
		byOpen[c.OpenTime.UnixMilli()] = c
	}
	out := make([]model.Candle, 0, len(byOpen))
	for _, c := range byOpen {
		out = append(out, c)
	}
	slices.SortFunc(out, func(a, b model.Candle) int {
		return a.OpenTime.Compare(b.OpenTime)
	})
	if capBars > 0 && len(out) > capBars {
		out = append([]model.Candle(nil), out[len(out)-capBars:]...)
	}
	return out
}

// --- Web UI Telemetry & Diagnostics ---

func (e *BotEngine) getScannerCoins() []web.ScannerCoinDTO {
	e.statesMu.RLock()
	slv2List := slices.Clone(e.slv2Symbols)
	slv3List := slices.Clone(e.slv3Symbols)
	slv4List := slices.Clone(e.slv4Symbols)
	slv5List := slices.Clone(e.slv5Symbols)
	slv2Set := make(map[string]bool, len(e.slv2Set))
	for k, v := range e.slv2Set {
		slv2Set[k] = v
	}
	slv3Set := make(map[string]bool, len(e.slv3Set))
	for k, v := range e.slv3Set {
		slv3Set[k] = v
	}
	slv4Set := make(map[string]bool, len(e.slv4Set))
	for k, v := range e.slv4Set {
		slv4Set[k] = v
	}
	slv5Set := make(map[string]bool, len(e.slv5Set))
	for k, v := range e.slv5Set {
		slv5Set[k] = v
	}
	quotes := make(map[string]duoCachedQuote, len(e.duoQuoteCache))
	for k, v := range e.duoQuoteCache {
		quotes[k] = v
	}
	stateSnap := make(map[string]*model.SymbolState, len(e.activeStates))
	for k, v := range e.activeStates {
		stateSnap[k] = v
	}
	e.statesMu.RUnlock()

	seen := make(map[string]bool, len(slv2List)+len(slv3List)+len(slv4List)+len(slv5List))
	ordered := make([]string, 0, len(slv2List)+len(slv3List)+len(slv4List)+len(slv5List))
	for _, list := range [][]string{slv2List, slv3List, slv4List, slv5List} {
		for _, s := range list {
			if !seen[s] {
				seen[s] = true
				ordered = append(ordered, s)
			}
		}
	}

	coins := make([]web.ScannerCoinDTO, 0, len(ordered))
	for _, sym := range ordered {
		inSLV2 := slv2Set[sym]
		inSLV3 := slv3Set[sym]
		inSLV4 := slv4Set[sym]
		inSLV5 := slv5Set[sym]
		var pods, strats []string
		primaryPod := "SLV2"
		has4h := false
		has2h := false
		has1h := false
		if inSLV2 {
			pods = append(pods, "SLV2")
			strats = append(strats, strategy.StrategyIDSLV2CTA4hLong)
			has4h = true
		}
		if inSLV3 {
			pods = append(pods, "SLV3")
			strats = append(strats, strategy.StrategyIDSLV3Trend2hShort)
			has2h = true
			if !inSLV2 {
				primaryPod = "SLV3"
			}
		}
		if inSLV4 {
			pods = append(pods, "SLV4")
			strats = append(strats, strategy.StrategyIDSLV4Carry4hLong)
			has4h = true
			if !inSLV2 && !inSLV3 {
				primaryPod = "SLV4"
			}
		}
		if inSLV5 {
			pods = append(pods, "SLV5")
			strats = append(strats, strategy.StrategyIDSLV5Pullback1hShort)
			has1h = true
			if !inSLV2 && !inSLV3 && !inSLV4 {
				primaryPod = "SLV5"
			}
		}
		var tfParts []string
		if has4h {
			tfParts = append(tfParts, "4h")
		}
		if has2h {
			tfParts = append(tfParts, "2h")
		}
		if has1h {
			tfParts = append(tfParts, "1h")
		}
		tf := "4h"
		if len(tfParts) > 0 {
			tf = strings.Join(tfParts, "/")
		}

		q := quotes[sym]
		mark := q.MarkPrice
		spreadPct := q.SpreadPct
		funding := q.FundingRate
		updated := q.UpdatedAt
		if st := stateSnap[sym]; st != nil {
			st.Mu.Lock()
			if st.MarkPrice > 0 {
				mark = st.MarkPrice
			} else if st.BestBid > 0 && st.BestAsk > st.BestBid {
				mark = (st.BestBid + st.BestAsk) / 2.0
			}
			if st.BestBid > 0 && st.BestAsk > st.BestBid {
				spreadPct = ((st.BestAsk - st.BestBid) / st.BestBid) * 100.0
			}
			if st.FundingUpdatedAt.After(updated) {
				funding = st.FundingRate
			}
			if st.MarkPriceUpdatedAt.After(updated) {
				updated = st.MarkPriceUpdatedAt
			}
			st.Mu.Unlock()
		}

		volLabel := "--"
		if q.Volume24hUSDT >= 1e9 {
			volLabel = fmt.Sprintf("$%.2fB", q.Volume24hUSDT/1e9)
		} else if q.Volume24hUSDT >= 1e6 {
			volLabel = fmt.Sprintf("$%.0fM", q.Volume24hUSDT/1e6)
		}
		metricLabel := "UNIV"
		metricVal := strings.Join(pods, "+")
		if metricVal == "" {
			metricVal = primaryPod
		}
		metricTone := "pos"

		coins = append(coins, web.ScannerCoinDTO{
			Symbol:        sym,
			Pod:           primaryPod,
			Pods:          pods,
			Strategies:    strats,
			Timeframe:     tf,
			MetricLabel:   metricLabel,
			MetricValue:   metricVal,
			MetricTone:    metricTone,
			VolLabel:      volLabel,
			MarkPrice:     mark,
			SpreadPct:     spreadPct,
			FundingRate:   funding,
			LastUpdateUTC: updated.UTC().Format(time.RFC3339),
		})
	}
	return coins
}

func (e *BotEngine) getTelemetry() *web.TelemetryDTO {
	if e == nil || e.cfg == nil {
		return &web.TelemetryDTO{}
	}
	now := e.exchangeNow()
	e.statesMu.RLock()
	btcRegime := "UNKNOWN"
	if e.lastBTCRegimeValid {
		btcRegime = e.lastBTCRegime.String()
	}
	er := e.lastBTCER20
	ret24 := e.lastBTCRet24hPct
	slv2Count := len(e.slv2Symbols)
	slv3Count := len(e.slv3Symbols)
	slv4Count := len(e.slv4Symbols)
	slv5Count := len(e.slv5Symbols)
	e.statesMu.RUnlock()

	var slGuardPaused bool
	var slGuardUntil string
	if e.slGuard != nil {
		if paused, until := e.slGuard.IsPaused(now); paused {
			slGuardPaused = true
			if !until.IsZero() {
				slGuardUntil = until.UTC().Format(time.RFC3339)
			}
		}
	}

	slv2Used := 0
	slv3Used := 0
	slv4Used := 0
	slv5Used := 0
	if counter, ok := e.broker.(sleeveSlotCounter); ok {
		slv2Used = counter.GetActiveSlotCountByFilter(strategy.IsSLV2Strategy)
		slv3Used = counter.GetActiveSlotCountByFilter(strategy.IsSLV3Strategy)
		slv4Used = counter.GetActiveSlotCountByFilter(strategy.IsSLV4Strategy)
		slv5Used = counter.GetActiveSlotCountByFilter(strategy.IsSLV5Strategy)
	}

	var activePods []web.ActivePodDTO
	if e.cfg.Duo.SLV2.Enabled {
		activePods = append(activePods, web.ActivePodDTO{
			ID:         "SLV2",
			Label:      "SLV2 CTA 4H LONG",
			Timeframe:  "4h",
			Side:       "LONG",
			Strategies: []string{strategy.StrategyIDSLV2CTA4hLong},
			MaxSlots:   e.cfg.MaxSlots,
			UsedSlots:  slv2Used,
			Universe:   slv2Count,
		})
	}
	if e.cfg.Duo.SLV3.Enabled {
		activePods = append(activePods, web.ActivePodDTO{
			ID:         "SLV3",
			Label:      "SLV3 TREND 2H SHORT",
			Timeframe:  "2h",
			Side:       "SHORT",
			Strategies: []string{strategy.StrategyIDSLV3Trend2hShort},
			MaxSlots:   e.cfg.MaxSlots,
			UsedSlots:  slv3Used,
			Universe:   slv3Count,
		})
	}
	if e.cfg.Duo.SLV4.Enabled {
		activePods = append(activePods, web.ActivePodDTO{
			ID:         "SLV4",
			Label:      "SLV4 CARRY 4H LONG",
			Timeframe:  "4h",
			Side:       "LONG",
			Strategies: []string{strategy.StrategyIDSLV4Carry4hLong},
			MaxSlots:   e.cfg.MaxSlots,
			UsedSlots:  slv4Used,
			Universe:   slv4Count,
		})
	}
	if e.cfg.Duo.SLV5.Enabled {
		maxOwn := e.cfg.Duo.SLV5.StandbyMaxOwnSlots
		if maxOwn <= 0 {
			maxOwn = e.cfg.MaxSlots
		}
		activePods = append(activePods, web.ActivePodDTO{
			ID:         "SLV5",
			Label:      "SLV5 PULLBACK 1H SHORT",
			Timeframe:  "1h",
			Side:       "SHORT",
			Strategies: []string{strategy.StrategyIDSLV5Pullback1hShort},
			MaxSlots:   maxOwn,
			UsedSlots:  slv5Used,
			Universe:   slv5Count,
		})
	}

	side := "NONE"
	hasLong := e.cfg.Duo.SLV2.Enabled || e.cfg.Duo.SLV4.Enabled
	hasShort := e.cfg.Duo.SLV3.Enabled || e.cfg.Duo.SLV5.Enabled
	if hasLong && hasShort {
		side = "BOTH"
	} else if hasLong {
		side = "LONG_ONLY"
	} else if hasShort {
		side = "SHORT_ONLY"
	}

	return &web.TelemetryDTO{
		MacroRegime:           btcRegime,
		MacroER:               er,
		MacroReturn24hPct:     ret24,
		StoplossGuardPaused:   slGuardPaused,
		StoplossGuardUntilUTC: slGuardUntil,
		Timeframe:             e.cfg.Timeframe,
		ScannerInterval:       formatCompactDuration(e.cfg.ScannerInterval),
		AllowedSide:           side,
		SLV2Enabled:           e.cfg.Duo.SLV2.Enabled,
		SLV2Count:             slv2Count,
		SLV3Enabled:           e.cfg.Duo.SLV3.Enabled,
		SLV3Count:             slv3Count,
		SLV4Enabled:           e.cfg.Duo.SLV4.Enabled,
		SLV4Count:             slv4Count,
		SLV5Enabled:           e.cfg.Duo.SLV5.Enabled,
		SLV5Count:             slv5Count,
		ActivePods:            activePods,
	}
}

func formatCompactDuration(d time.Duration) string {
	if d <= 0 {
		return ""
	}
	s := d.String()
	s = strings.TrimSuffix(s, "0s")
	if strings.HasSuffix(s, "h0m") {
		s = strings.TrimSuffix(s, "0m")
	}
	return s
}

func (e *BotEngine) getScanDiagnostics() *web.ScanDiagnosticsDTO {
	if e == nil {
		return nil
	}
	e.statesMu.RLock()
	has := e.hasScanDiag
	d := e.lastScanDiag
	scannedAt := e.lastScanAt
	e.statesMu.RUnlock()
	if !has {
		return nil
	}
	return &web.ScanDiagnosticsDTO{
		TotalPerpUSDT:  d.TotalPerpUSDT,
		VolRejected:    d.VolRejected,
		BookMissing:    d.BookMissing,
		SpreadRejected: d.SpreadRejected,
		AgeRejected:    d.AgeRejected,
		SLV2Eligible:   d.SLV2Eligible,
		SLV3Eligible:   d.SLV3Eligible,
		SLV4Eligible:   d.SLV4Eligible,
		SLV5Eligible:   d.SLV5Eligible,
		SelectedCount:  d.SelectedCount,
		ScannedAtUTC:   scannedAt.UTC().Format(time.RFC3339),
	}
}

// --- WebSocket Stream (BBO + MarkPrice + AggTrade Only, No Klines) ---

func buildMarketStreamSubscriptions(symbols []string, includeAggTrade bool) (publicStreams, marketStreams []string) {
	seen := make(map[string]bool, len(symbols)+1)
	all := make([]string, 0, len(symbols)+1)
	addSym := func(sym string) {
		up := strings.ToUpper(strings.TrimSpace(sym))
		if up == "" || seen[up] {
			return
		}
		seen[up] = true
		all = append(all, up)
	}
	addSym(BenchmarkSymbol)
	for _, s := range symbols {
		addSym(s)
	}
	for _, sym := range all {
		lower := strings.ToLower(sym)
		publicStreams = append(publicStreams, fmt.Sprintf("%s@bookTicker", lower))
		marketStreams = append(marketStreams, fmt.Sprintf("%s@markPrice@1s", lower))
		if includeAggTrade {
			marketStreams = append(marketStreams, fmt.Sprintf("%s@aggTrade", lower))
		}
	}
	return publicStreams, marketStreams
}

// applyMarketStreamUpdateLocked must be called with e.streamMu held.
// applyMarketStreamUpdateLocked must be called with e.streamMu held.
func (e *BotEngine) applyMarketStreamUpdateLocked(parentCtx context.Context, symbols []string) {
	opCtx := parentCtx
	if opCtx == nil {
		if e.rootCtx != nil {
			opCtx = e.rootCtx
		} else {
			opCtx = context.Background()
		}
	}
	if opCtx.Err() != nil {
		return
	}
	lifeCtx := e.rootCtx
	if lifeCtx == nil {
		if _, hasDeadline := opCtx.Deadline(); hasDeadline {
			lifeCtx = context.Background()
		} else {
			lifeCtx = opCtx
		}
	}
	if lifeCtx.Err() != nil {
		return
	}
	includeAggTrade := e.cfg == nil || e.cfg.DryRun
	publicStreams, marketStreams := buildMarketStreamSubscriptions(symbols, includeAggTrade)

	streamAlive := e.publicDynStream != nil && e.marketDynStream != nil && e.streamCancel != nil && (e.streamCtx == nil || e.streamCtx.Err() == nil)
	if streamAlive {
		pubErr := e.publicDynStream.UpdateStreams(opCtx, publicStreams)
		mktErr := e.marketDynStream.UpdateStreams(opCtx, marketStreams)
		if pubErr == nil && mktErr == nil {
			return
		}
		slog.Warn("differential WS update failed, falling back to clean stream restart", "pubErr", pubErr, "mktErr", mktErr)
	}

	if e.streamCancel != nil {
		e.streamCancel()
	}

	streamCtx, cancel := context.WithCancel(lifeCtx)
	e.streamCtx = streamCtx
	publicCtx, publicCancel := context.WithCancel(streamCtx)
	marketCtx, marketCancel := context.WithCancel(streamCtx)
	e.streamCancel = func() {
		publicCancel()
		marketCancel()
		cancel()
	}

	handlers := ws.EventHandlers{
		OnBookTicker: func(symbol string, bestBid, bestAsk float64, now time.Time) {
			e.statesMu.RLock()
			st := e.activeStates[symbol]
			e.statesMu.RUnlock()
			if st != nil {
				st.Mu.Lock()
				st.BestBid = bestBid
				st.BestAsk = bestAsk
				st.BookUpdatedAt = now
				st.Mu.Unlock()
			}
			// Jangan kirim cached markPrice dari OnBookTicker agar MarkUpdatedAt hanya diperbarui oleh stream @markPrice@1s.
			e.broker.OnRealtimeTick(symbol, bestBid, bestAsk, 0, 0, 0, false, now)
		},
		OnAggTrade: func(symbol string, tradePrice, tradeQty float64, isBuyerMaker bool, now time.Time) {
			e.statesMu.RLock()
			st := e.activeStates[symbol]
			e.statesMu.RUnlock()
			var bestBid, bestAsk float64
			if st != nil {
				st.Mu.Lock()
				bestBid = st.BestBid
				bestAsk = st.BestAsk
				st.Mu.Unlock()
			}
			e.broker.OnRealtimeTick(symbol, bestBid, bestAsk, 0, tradePrice, tradeQty, isBuyerMaker, now)
		},
		OnMarkPrice: func(symbol string, markPrice, fundingRate float64, now time.Time) {
			e.statesMu.RLock()
			st := e.activeStates[symbol]
			e.statesMu.RUnlock()
			var bestBid, bestAsk float64
			if st != nil {
				st.Mu.Lock()
				st.MarkPrice = markPrice
				st.MarkPriceUpdatedAt = now
				st.FundingRate = fundingRate
				st.FundingUpdatedAt = now
				bestBid = st.BestBid
				bestAsk = st.BestAsk
				st.Mu.Unlock()
			}
			e.broker.OnRealtimeTick(symbol, bestBid, bestAsk, markPrice, 0, 0, false, now)
			if e.dryRunBroker != nil {
				e.dryRunBroker.ApplyFundingTick(symbol, markPrice, fundingRate, now)
			}
		},
	}

	publicMgr := ws.NewStreamManager(handlers)
	publicMgr.NowFn = e.exchangeNow
	publicMgr.IdleTimeout = 20 * time.Second
	publicMgr.PingInterval = 8 * time.Second
	publicMgr.PingTimeout = 4 * time.Second
	publicDyn := ws.NewShardedDynamicStream(publicMgr, e.cfg.WSPublicURL, publicStreams, maxBookTickerStreamsPerConn)
	e.publicDynStream = publicDyn
	e.streamWg.Add(1)
	go func() {
		defer e.streamWg.Done()
		publicDyn.Start(publicCtx)
	}()

	marketMgr := ws.NewStreamManager(handlers)
	marketMgr.NowFn = e.exchangeNow
	marketDyn := ws.NewShardedDynamicStream(marketMgr, e.cfg.WSMarketURL, marketStreams, maxMarketStreamsPerConn)
	e.marketDynStream = marketDyn
	e.streamWg.Add(1)
	go func() {
		defer e.streamWg.Done()
		marketDyn.Start(marketCtx)
	}()
}

// --- Live Verification, Quotes, Cooldowns, User Data Stream ---

const liveVerifyTTL = 15 * time.Minute

func (e *BotEngine) verifyLiveSymbolList(ctx context.Context, candidates []string) []string {
	now := time.Now().UTC()
	e.verifiedMu.RLock()
	oneWayOK := !e.oneWayVerifiedAt.IsZero() && now.Sub(e.oneWayVerifiedAt) < liveVerifyTTL
	e.verifiedMu.RUnlock()
	if !oneWayOK {
		owCtx, owCancel := context.WithTimeout(ctx, 10*time.Second)
		owErr := e.client.EnsureOneWayMode(owCtx)
		owCancel()
		if owErr != nil {
			slog.Error("account One-Way mode check failed; blocking new live entries", "err", owErr)
			return nil
		}
		e.verifiedMu.Lock()
		e.oneWayVerifiedAt = now
		e.verifiedMu.Unlock()
	}

	targetLev := int(math.Round(e.cfg.Leverage))
	verifiedOut := make([]string, 0, len(candidates))
	verifiedSet := make(map[string]bool, len(candidates))
	seenCand := make(map[string]bool, len(candidates))
	var pendingVerify []string

	for _, sym := range candidates {
		if sym == "" || seenCand[sym] {
			continue
		}
		seenCand[sym] = true
		e.verifiedMu.RLock()
		verifiedAt, okVer := e.verifiedSymbols[sym]
		e.verifiedMu.RUnlock()
		if okVer && now.Sub(verifiedAt) < liveVerifyTTL {
			verifiedSet[sym] = true
			continue
		}
		setCtx, setCancel := context.WithTimeout(ctx, 10*time.Second)
		err := e.client.SetSymbolMarginAndLeverage(setCtx, sym, targetLev)
		setCancel()
		if err != nil {
			slog.Warn("symbol margin/leverage setup failed; skipping verification", "symbol", sym, "err", err)
			continue
		}
		pendingVerify = append(pendingVerify, sym)
	}

	if len(pendingVerify) > 0 {
		bulkCtx, bulkCancel := context.WithTimeout(ctx, 15*time.Second)
		risks, rErr := e.client.GetPositionRisk(bulkCtx, "")
		bulkCancel()
		if rErr != nil {
			slog.Warn("bulk positionRisk verification failed", "count", len(pendingVerify), "err", rErr)
		} else {
			riskMap := make(map[string]exchange.PositionRiskResponse, len(risks))
			for _, pr := range risks {
				if pr.Symbol != "" {
					riskMap[pr.Symbol] = pr
				}
			}
			for _, sym := range pendingVerify {
				pr, found := riskMap[sym]
				if !found {
					continue
				}
				if pr.MarginType != "" && !strings.EqualFold(pr.MarginType, "isolated") {
					slog.Warn("symbol marginType verification mismatch", "symbol", sym, "got", pr.MarginType)
					continue
				}
				if pr.Leverage != "" {
					if actualLev, convErr := strconv.Atoi(strings.TrimSpace(pr.Leverage)); convErr != nil || actualLev != targetLev {
						slog.Warn("symbol leverage verification mismatch", "symbol", sym, "expected", targetLev, "got", pr.Leverage)
						continue
					}
				}
				verifiedSet[sym] = true
				e.verifiedMu.Lock()
				e.verifiedSymbols[sym] = now
				e.verifiedMu.Unlock()
			}
		}
	}

	for sym := range seenCand {
		if verifiedSet[sym] {
			verifiedOut = append(verifiedOut, sym)
		}
	}
	return verifiedOut
}

type commissionRateGetter interface {
	GetCommissionRate(ctx context.Context, symbol string) (exchange.CommissionRateResponse, error)
}

func checkExchangeCommissionPreflight(
	ctx context.Context,
	client commissionRateGetter,
	cfg *config.Config,
	symbol string,
) (matched bool, resp exchange.CommissionRateResponse, err error) {
	if client == nil || cfg == nil {
		return false, exchange.CommissionRateResponse{}, fmt.Errorf("commission preflight: nil client or config")
	}
	resp, err = client.GetCommissionRate(ctx, symbol)
	if err != nil {
		slog.Warn("live commissionRate preflight check failed; keeping configured fee rates",
			"symbol", symbol, "err", err)
		return false, resp, err
	}
	tol := decimal.NewFromFloat(1e-7)
	makerDiff := resp.MakerCommissionRate.Sub(cfg.MakerFeeRate).Abs()
	takerDiff := resp.TakerCommissionRate.Sub(cfg.TakerFeeRate).Abs()
	if makerDiff.GreaterThan(tol) || takerDiff.GreaterThan(tol) {
		slog.Warn("LIVE ACCOUNT FEE MISMATCH: Binance /fapi/v1/commissionRate differs from .env (check VIP tier / BNB fee discount)",
			"symbol", resp.Symbol,
			"accountMaker", resp.MakerCommissionRate.String(),
			"cfgMaker", cfg.MakerFeeRate.String(),
			"accountTaker", resp.TakerCommissionRate.String(),
			"cfgTaker", cfg.TakerFeeRate.String(),
		)
		return false, resp, nil
	}
	slog.Info("live commissionRate preflight verified (matches .env fee schedule)",
		"symbol", resp.Symbol,
		"makerRate", resp.MakerCommissionRate.String(),
		"takerRate", resp.TakerCommissionRate.String(),
	)
	return true, resp, nil
}

type positionRiskGetter interface {
	GetPositionRisk(ctx context.Context, symbol string) ([]exchange.PositionRiskResponse, error)
}

func auditLiveLiquidationMargins(ctx context.Context, client positionRiskGetter, live *broker.BinanceLiveBroker) int {
	if client == nil || live == nil {
		return 0
	}
	positions := live.GetActivePositions()
	if len(positions) == 0 {
		return 0
	}
	risks, err := client.GetPositionRisk(ctx, "")
	if err != nil {
		slog.Warn("live liquidation margin audit failed", "err", err)
		return 0
	}
	liqMap := make(map[string]decimal.Decimal, len(risks))
	for _, r := range risks {
		if r.Symbol != "" && r.LiquidationPrice.GreaterThan(decimal.Zero) {
			liqMap[strings.ToUpper(strings.TrimSpace(r.Symbol))] = r.LiquidationPrice
		}
	}
	violations := 0
	for _, pos := range positions {
		liqPrice, ok := liqMap[strings.ToUpper(strings.TrimSpace(pos.Symbol))]
		if !ok || pos.SLPrice <= 0 {
			continue
		}
		slDec := decimal.NewFromFloat(pos.SLPrice)
		safe, bufPct := protection.IsStopLossInsideLiquidation(model.Side(pos.Side), slDec, liqPrice)
		if !safe {
			violations++
			slog.Error("CRITICAL LIQUIDATION GUARD VIOLATION: protective SL lies beyond exchange liquidationPrice; tightening SL inside safe margin",
				"symbol", pos.Symbol, "side", pos.Side, "slPrice", pos.SLPrice,
				"liquidationPrice", liqPrice.String(), "bufferPct", bufPct*100.0)
			var safeSL decimal.Decimal
			if model.Side(pos.Side) == model.SideLong {
				safeSL = liqPrice.Mul(decimal.NewFromFloat(1.006))
			} else if model.Side(pos.Side) == model.SideShort {
				safeSL = liqPrice.Mul(decimal.NewFromFloat(0.994))
			}
			live.UpdateLiquidationSafetySL(pos.Symbol, safeSL)
		}
	}
	return violations
}

func shouldEmergencyCloseOrphanPosition(storedDBLoadErr error, hasActiveSL bool, algoErr, ordErr error, orphanPolicy string) bool {
	if storedDBLoadErr != nil {
		return false
	}
	norm := strings.ToUpper(strings.TrimSpace(orphanPolicy))
	return !hasActiveSL && algoErr == nil && ordErr == nil && (norm == "CLOSE_IMMEDIATELY" || norm == "CLOSE")
}

func resolveBrokerRepegAttempts(attempts int) int {
	if attempts <= 0 {
		return -1
	}
	return attempts
}

func (e *BotEngine) maxBookStalenessDuration() time.Duration {
	if e != nil && e.cfg != nil && e.cfg.MaxBookStaleness > 0 {
		return e.cfg.MaxBookStaleness
	}
	return 15 * time.Second
}

func (e *BotEngine) getBestQuote(symbol string) (float64, float64, bool) {
	e.statesMu.RLock()
	st := e.activeStates[symbol]
	e.statesMu.RUnlock()
	if st == nil {
		return 0, 0, false
	}
	maxStale := e.maxBookStalenessDuration()

	st.Mu.Lock()
	bid := st.BestBid
	ask := st.BestAsk
	updatedAt := st.BookUpdatedAt
	st.Mu.Unlock()

	if bid <= 0 || ask <= 0 || updatedAt.IsZero() {
		return 0, 0, false
	}
	if maxStale > 0 && e.exchangeNow().Sub(updatedAt) > maxStale {
		return 0, 0, false
	}
	return bid, ask, true
}

func (e *BotEngine) attachSignalAuditID(symbol, clientOrderID string, signalAuditID int64) {
	if signalAuditID <= 0 || e.broker == nil {
		return
	}
	if attacher, ok := e.broker.(interface {
		AttachSignalAuditID(symbol, clientOrderID string, signalAuditID int64)
	}); ok {
		attacher.AttachSignalAuditID(symbol, clientOrderID, signalAuditID)
	}
}

func upsertCooldownExitLocked(m *map[string]storage.RecentExitRecord, symbol, strategyID string, closedAt time.Time, exitReason string) {
	if *m == nil {
		*m = make(map[string]storage.RecentExitRecord)
	}
	prev, exists := (*m)[symbol]
	if !exists || !closedAt.Before(prev.ClosedAt) {
		(*m)[symbol] = storage.RecentExitRecord{
			Symbol:     symbol,
			StrategyID: strategyID,
			ClosedAt:   closedAt,
			ExitReason: exitReason,
		}
	}
}

func (e *BotEngine) recordSymbolExitForStrategy(symbol, strategyID string, closedAt time.Time, exitReason string) {
	if symbol == "" || exitReason == "" || exitReason == "PARTIAL_TAKE_PROFIT" {
		return
	}
	e.cooldownMu.Lock()
	switch {
	case strategy.IsSLV2Strategy(strategyID):
		upsertCooldownExitLocked(&e.slv2CooldownExits, symbol, strategyID, closedAt, exitReason)
	case strategy.IsSLV3Strategy(strategyID):
		upsertCooldownExitLocked(&e.slv3CooldownExits, symbol, strategyID, closedAt, exitReason)
	case strategy.IsSLV4Strategy(strategyID):
		upsertCooldownExitLocked(&e.slv4CooldownExits, symbol, strategyID, closedAt, exitReason)
	case strategy.IsSLV5Strategy(strategyID):
		upsertCooldownExitLocked(&e.slv5CooldownExits, symbol, strategyID, closedAt, exitReason)
	default:
		upsertCooldownExitLocked(&e.slv2CooldownExits, symbol, strategyID, closedAt, exitReason)
		upsertCooldownExitLocked(&e.slv3CooldownExits, symbol, strategyID, closedAt, exitReason)
		upsertCooldownExitLocked(&e.slv4CooldownExits, symbol, strategyID, closedAt, exitReason)
		upsertCooldownExitLocked(&e.slv5CooldownExits, symbol, strategyID, closedAt, exitReason)
	}
	e.cooldownMu.Unlock()

	if exitReason == "STOP_LOSS" && e.slGuard != nil {
		e.slGuard.RecordStopLoss(closedAt)
	}
}

func (e *BotEngine) runUserDataStreamSupervisor(ctx context.Context) {
	for {
		select {
		case <-ctx.Done():
			return
		default:
		}

		listenKey, err := e.client.CreateListenKey(ctx)
		if err != nil {
			slog.Error("failed to create user data stream listenKey; retrying in 5s", "err", err)
			select {
			case <-ctx.Done():
				return
			case <-time.After(5 * time.Second):
				continue
			}
		}

		maskedKey := listenKey
		if len(listenKey) > 12 {
			maskedKey = listenKey[:6] + "..." + listenKey[len(listenKey)-4:]
		}
		slog.Info("user data stream listenKey created", "listenKey", maskedKey)

		sessionCtx, sessionCancel := context.WithCancel(ctx)
		var sessionWg sync.WaitGroup

		sessionWg.Add(1)
		go func() {
			defer sessionWg.Done()
			ticker := time.NewTicker(30 * time.Minute)
			defer ticker.Stop()
			for {
				select {
				case <-sessionCtx.Done():
					return
				case <-ticker.C:
					if err := e.client.KeepAliveListenKey(sessionCtx); err != nil {
						slog.Warn("failed to keepalive listenKey; cycling user stream session...", "err", err)
						sessionCancel()
						return
					}
				}
			}
		}()

		userStreamURL := ws.BuildUserDataStreamURL(e.cfg.WSPrivateBaseURL, listenKey, e.cfg.Env == config.EnvMainnet)
		handlers := ws.EventHandlers{
			OnOrderTradeUpdateDetailed: func(evt model.OrderTradeUpdateEvent) {
				if e.liveBroker != nil {
					e.liveBroker.HandleUserDataOrderUpdateDetailed(evt)
				}
			},
			OnAccountUpdateEvent: func(evt model.AccountUpdateEvent) {
				var breakerTripped bool
				effEq := evt.WalletBalance.Add(evt.UnrealizedPnL)
				startEquity := effEq
				if e.liveBroker != nil {
					e.liveBroker.HandleAccountUpdateEvent(evt)
					e.liveBroker.Mu.Lock()
					breakerTripped = e.liveBroker.CircuitBreakerTripped
					effEq = e.liveBroker.WalletBalanceUSDT.Add(e.liveBroker.UnrealizedPnLUSDT)
					startEquity = effEq
					if e.liveBroker.SessionStartEquityUSDT.GreaterThan(decimal.Zero) {
						startEquity = e.liveBroker.SessionStartEquityUSDT
					}
					e.liveBroker.Mu.Unlock()
				}
				epochDay := evt.EventTime.UTC().Unix() / 86400
				if epochDay > 0 && startEquity.GreaterThan(decimal.Zero) {
					_ = e.repo.SaveDailyStateForMode(ctx, "LIVE", epochDay, startEquity, effEq, breakerTripped)
				}
			},
			OnAlgoOrderUpdate: func(evt model.AlgoOrderUpdateEvent) {
				if e.liveBroker != nil {
					e.liveBroker.HandleAlgoOrderUpdate(evt)
				}
			},
			OnConnected: func() {
				if e.liveBroker == nil {
					return
				}
				sessionWg.Add(1)
				go func() {
					defer sessionWg.Done()
					rCtx, rCancel := context.WithTimeout(sessionCtx, 8*time.Second)
					defer rCancel()
					if err := e.liveBroker.RefreshAccount(rCtx); err != nil {
						slog.Warn("user stream reconnect account reconciliation failed", "err", err)
					}
				}()
			},
			OnListenKeyExpired: func() {
				slog.Warn("user data stream received listenKeyExpired, restarting session")
				sessionCancel()
			},
		}

		streamMgr := ws.NewStreamManager(handlers)
		streamMgr.MaxConsecutiveDialFailures = 5
		streamMgr.StartSupervisedStream(sessionCtx, userStreamURL)

		sessionCancel()
		sessionWg.Wait()
		delCtx, delCancel := context.WithTimeout(context.Background(), 5*time.Second)
		_ = e.client.DeleteListenKey(delCtx, listenKey)
		delCancel()
	}
}
