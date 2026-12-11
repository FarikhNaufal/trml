package main

import (
	"context"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/shopspring/decimal"
	"trml/internal/broker"
	"trml/internal/config"
	"trml/internal/exchange"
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

	settledFundingMu      sync.RWMutex
	settledFundingCache   map[string]exchange.SettledFundingRate
	fetchSettledFundingFn func(ctx context.Context, symbol string, barEndUTC time.Time) (exchange.SettledFundingRate, bool, error)
	slv4FundingTimeout    time.Duration
	slv4CycleReserve      time.Duration
	staleCandleRetryDelay time.Duration

	lastEvalBarUnix          atomic.Int64
	lastCycleCompletedAtUnix atomic.Int64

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

	stateMode := storageModeFromConfig(cfg)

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
		engine.dryRunBroker.FetchFundingHistoryFn = func(symbol string, startUTC, endUTC time.Time) ([]broker.FundingSettlementRecord, error) {
			fCtx, fCancel := context.WithTimeout(ctx, 5*time.Second)
			defer fCancel()
			hist, fErr := client.FetchSettledFundingHistory(fCtx, symbol, startUTC, endUTC)
			if fErr != nil {
				return nil, fErr
			}
			out := make([]broker.FundingSettlementRecord, 0, len(hist))
			for _, h := range hist {
				out = append(out, broker.FundingSettlementRecord{
					FundingTime: h.FundingTime,
					FundingRate: h.FundingRate,
				})
			}
			return out, nil
		}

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
			MaxPeakDrawdownPct:     cfg.MaxPeakDrawdownPct,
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
					res.SLAlgoID = ao.AlgoID
					res.SLClosePosition = ao.ClosePosition
					if q, qErr := decimal.NewFromString(strings.TrimSpace(ao.Quantity)); qErr == nil && q.GreaterThan(decimal.Zero) {
						res.SLQty = q
					}
				} else if slAlgoID == 0 && clientSLID != "" && ao.ClientAlgoID == clientSLID {
					res.SLAlive = true
					res.SLAlgoID = ao.AlgoID
					res.SLClosePosition = ao.ClosePosition
					if q, qErr := decimal.NewFromString(strings.TrimSpace(ao.Quantity)); qErr == nil && q.GreaterThan(decimal.Zero) {
						res.SLQty = q
					}
				}
				if tpAlgoID != 0 && (ao.AlgoID == tpAlgoID || (clientTPID != "" && ao.ClientAlgoID == clientTPID)) {
					res.TPAlive = true
					res.TPAlgoID = ao.AlgoID
					res.TPClosePosition = ao.ClosePosition
					if q, qErr := decimal.NewFromString(strings.TrimSpace(ao.Quantity)); qErr == nil && q.GreaterThan(decimal.Zero) {
						res.TPQty = q
					}
				}
			}
			if !res.SLAlive && (slAlgoID != 0 || clientSLID != "") {
				if openOrds, ordErr := client.GetOpenOrders(ctx, symbol); ordErr == nil {
					for _, oo := range openOrds {
						if (slAlgoID != 0 && oo.OrderID == slAlgoID) || (clientSLID != "" && oo.ClientOrderID == clientSLID) {
							res.SLAlive = true
							res.SLAlgoID = oo.OrderID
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
		engine.liveBroker.FetchUserTradesFn = client.FetchSymbolUserTrades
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
			if err := repo.LogTradeForMode(context.Background(), stateMode, rec.ClientOrderID, rec.Symbol, rec.Side, rec.Qty, rec.EntryPrice, rec.ExitPrice, rec.SLPrice, rec.TPPrice, rec.NetPnL, rec.ExitReason, rec.OpenedAt, rec.ClosedAt, rec.MAE, rec.MFE, rec.SignalAuditID, rec.StrategyID); err != nil {
				slog.Error("failed to log LIVE closed trade", "symbol", rec.Symbol, "clientOrderID", rec.ClientOrderID, "err", err)
			}
		}
		engine.liveBroker.OnSlippageRecordedFn = func(rec model.ExecutionSlippageRecord) {
			rec.Mode = stateMode
			if err := repo.LogExecutionSlippage(context.Background(), rec); err != nil {
				slog.Warn("failed to persist LIVE execution slippage log", "symbol", rec.Symbol, "kind", rec.Kind, "err", err)
			}
		}
		engine.liveBroker.OnPeakStateChangedFn = func(peakEquity decimal.Decimal, breakerTripped bool) {
			if err := repo.SavePeakStateForMode(context.Background(), stateMode, peakEquity, breakerTripped); err != nil {
				slog.Warn("failed to persist LIVE peak drawdown kill-switch state", "err", err)
			}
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
			effEq := engine.dryRunBroker.GetEffectiveTotalEquityUSDT()
			pureReal := engine.dryRunBroker.GetPureRealizedEquityClosedTradesUSDT()
			engine.dryRunBroker.Mu.Lock()
			if eErr == nil && foundEarliest && earliestEq.GreaterThan(decimal.Zero) {
				engine.dryRunBroker.WeekStartEquityUSDT = earliestEq
			} else if effEq.GreaterThan(decimal.Zero) {
				engine.dryRunBroker.WeekStartEquityUSDT = effEq
			}
			engine.dryRunBroker.WeekStartEpochDayUTC = weekStartEpochDay
			initWeekEq := engine.dryRunBroker.WeekStartEquityUSDT
			if pureReal.LessThanOrEqual(decimal.Zero) {
				pureReal = engine.dryRunBroker.RealizedEquityUSDT
			}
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
			_ = repo.SaveWeeklyStateForMode(ctx, stateMode, weekStartEpochDay, earliestEq, earliestEq, false)
		}
	}

	if engine.liveBroker != nil {
		engine.reconcileLivePositionsAtBoot(ctx, repo)
	}
	engine.hydrateLastBaseEntryTime(ctx, repo, stateMode)

	slog.Info("running initial D1_DUO_PURE universe scan & WS stream setup...")
	engine.refreshMarketUniverse(ctx)
	engine.lastCycleCompletedAtUnix.Store(time.Now().UTC().Unix())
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

	// Worker 3 & 4 memakai workerCtx terpisah agar tetap aktif selama evalWg.Wait() + CancelAllPendingEntries() saat shutdown.
	workerCtx, workerCancel := context.WithCancel(context.Background())

	// Worker 3: Live User Data Stream & REST Balance Poller (+ periodic time offset sync)
	if !cfg.DryRun && cfg.APIKey != "" {
		wg.Add(1)
		go func() {
			defer wg.Done()
			engine.runUserDataStreamSupervisor(workerCtx)
		}()

		wg.Add(1)
		go func() {
			defer wg.Done()
			ticker := time.NewTicker(25 * time.Second)
			defer ticker.Stop()
			lastTimeSync := time.Now()
			for {
				select {
				case <-workerCtx.Done():
					return
				case <-ticker.C:
					if time.Since(lastTimeSync) >= 30*time.Minute {
						syncCtx, syncCancel := context.WithTimeout(workerCtx, 5*time.Second)
						if err := engine.client.SyncServerTime(syncCtx); err != nil {
							slog.Debug("periodic server time sync failed", "err", err)
						}
						syncCancel()
						lastTimeSync = time.Now()
					}
					if engine.liveBroker != nil {
						pollCtx, cancel := context.WithTimeout(workerCtx, 8*time.Second)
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
								_ = repo.SaveDailyStateForMode(workerCtx, stateMode, sDay, sEq, effEq, breaker)
							}
							if wDay > 0 && wEq.GreaterThan(decimal.Zero) {
								_ = repo.SaveWeeklyStateForMode(workerCtx, stateMode, wDay, wEq, effEq, wBreaker)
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
			case <-workerCtx.Done():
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
							_ = repo.SaveDailyStateForMode(workerCtx, "DRY_RUN", sDay, sEq, pureEq, breaker)
							lastSavedDryDay = sDay
							lastSavedDryBreaker = breaker
						}
						if wDay > 0 && wEq.GreaterThan(decimal.Zero) && (wDay != lastSavedDryWeek || wBreaker != lastSavedDryWeekBreaker) {
							_ = repo.SaveWeeklyStateForMode(workerCtx, "DRY_RUN", wDay, wEq, pureEq, wBreaker)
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
	} else if cfg.Env == config.EnvTestnet {
		webEnv = "LIVE-TESTNET"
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
			Repo: engine.repo,
			HealthCheckFn: func() (bool, string) {
				if engine.client != nil {
					if banned, _ := engine.client.IsIPBanned(); banned {
						return false, "exchange_ip_banned"
					}
				}
				lastUnix := engine.lastCycleCompletedAtUnix.Load()
				if lastUnix > 0 {
					stallLimit := 3 * cfg.ScannerInterval
					if stallLimit < 10*time.Minute {
						stallLimit = 10 * time.Minute
					}
					if time.Since(time.Unix(lastUnix, 0).UTC()) > stallLimit {
						return false, "cycle_stalled"
					}
				}
				return true, ""
			},
			DashboardPIN: cfg.DashboardPIN,
			TrustProxyHeaders: cfg.TrustProxyHeaders,
			GeminiAPIKey:      cfg.GeminiAPIKey,
			GeminiModel:       cfg.GeminiModel,
			GeminiTimeoutSec:  cfg.GeminiTimeoutSec,
			AIRateLimitRPM:    cfg.AIRateLimitRPM,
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

	workerCancel()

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

func storageModeFromConfig(cfg *config.Config) string {
	if cfg == nil || cfg.DryRun {
		return "DRY_RUN"
	}
	if cfg.Env == config.EnvTestnet {
		return "LIVE_TESTNET"
	}
	return "LIVE"
}

func (e *BotEngine) storageMode() string {
	if e == nil {
		return "DRY_RUN"
	}
	return storageModeFromConfig(e.cfg)
}

const liveVerifyTTL = 15 * time.Minute
