package main

import (
	"context"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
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
	"trml/internal/notify"
	"trml/internal/scanner"
	"trml/internal/storage"
	"trml/internal/strategy"
	"trml/internal/web"
	"trml/internal/ws"
)

const (
	BenchmarkSymbol             = scanner.BenchmarkSymbol
	maxBookTickerStreamsPerConn = 8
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
	notifier     *notify.Notifier

	statesMu                sync.RWMutex
	activeStates            map[string]*model.SymbolState
	slv2Symbols             []string
	slv2Set                 map[string]bool
	slv3Symbols             []string
	slv3Set                 map[string]bool
	slv4Symbols             []string
	slv4Set                 map[string]bool
	slv5Symbols             []string
	slv5Set                 map[string]bool
	slv6Symbols             []string
	slv6Set                 map[string]bool
	duoQuoteCache           map[string]duoCachedQuote
	lastStreamSymbols       []string
	lastActiveStreamSymbols []string
	lastScanDiag            scanner.UniverseDiagnostics
	lastScanAt              time.Time
	hasScanDiag             bool

	lastBTCRegime        strategy.BTC4hRegime
	lastBTCRegimeValid   bool
	lastBTCRegimeBarOpen time.Time
	lastBTCER20          float64
	lastBTCRet24hPct     float64
	lastBTC1dBull        bool
	lastBTC1dValid       bool
	lastBTC1dBarOpen     time.Time
	lastBTC1dEMA50       float64

	filtersMu        sync.RWMutex
	exchangeFilters  map[string]model.ExchangeFilter
	fundingIntervals map[string]float64

	cooldownMu        sync.RWMutex
	slv2CooldownExits map[string]storage.RecentExitRecord
	slv3CooldownExits map[string]storage.RecentExitRecord
	slv4CooldownExits map[string]storage.RecentExitRecord
	slv5CooldownExits map[string]storage.RecentExitRecord
	slv6CooldownExits map[string]storage.RecentExitRecord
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

	barMu                sync.Mutex
	candles1h            map[string][]model.Candle
	candles2h            map[string][]model.Candle
	candles4h            map[string][]model.Candle
	candles8h            map[string][]model.Candle
	candles1d            map[string][]model.Candle
	slv6ManageMu         sync.Mutex
	slv6LastManaged8hBar map[string]time.Time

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

	configureBotLogger(cfg.LogLevel)

	slog.Info("configuration loaded",
		"env", cfg.Env,
		"dryRun", cfg.DryRun,
		"slv2Enabled", cfg.Duo.SLV2.Enabled,
		"slv3Enabled", cfg.Duo.SLV3.Enabled,
		"slv4Enabled", cfg.Duo.SLV4.Enabled,
		"slv5Enabled", cfg.Duo.SLV5.Enabled,
		"slv6Enabled", cfg.Duo.SLV6.Enabled,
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
		cfg:                  cfg,
		repo:                 repo,
		client:               client,
		rootCtx:              ctx,
		activeStates:         make(map[string]*model.SymbolState),
		slv2Set:              make(map[string]bool),
		slv3Set:              make(map[string]bool),
		slv4Set:              make(map[string]bool),
		slv5Set:              make(map[string]bool),
		slv6Set:              make(map[string]bool),
		duoQuoteCache:        make(map[string]duoCachedQuote),
		exchangeFilters:      make(map[string]model.ExchangeFilter),
		slv2CooldownExits:    make(map[string]storage.RecentExitRecord),
		slv3CooldownExits:    make(map[string]storage.RecentExitRecord),
		slv4CooldownExits:    make(map[string]storage.RecentExitRecord),
		slv5CooldownExits:    make(map[string]storage.RecentExitRecord),
		slv6CooldownExits:    make(map[string]storage.RecentExitRecord),
		slGuard:              strategy.NewStoplossGuard(evalCfg.StoplossGuard),
		verifiedSymbols:      make(map[string]time.Time),
		candles1h:            make(map[string][]model.Candle),
		candles2h:            make(map[string][]model.Candle),
		candles4h:            make(map[string][]model.Candle),
		candles8h:            make(map[string][]model.Candle),
		candles1d:            make(map[string][]model.Candle),
		slv6LastManaged8hBar: make(map[string]time.Time),
		evaluatorCfg:         evalCfg,
		universeCfg:          scanner.FromAppConfig(cfg),
		notifier:             notify.New(cfg.AlertWebhookURL, cfg.HeartbeatPingURL),
	}

	nowUTC := time.Now().UTC()
	engine.hydrateStartupCooldownsAndGuard(ctx, nowUTC)

	if cfg.DryRun {
		engine.initDryRunBroker(ctx, allExitProfiles, nowUTC)
		defer engine.dryRunBroker.Close()
	} else {
		engine.initLiveBroker(allExitProfiles)
		defer engine.liveBroker.Close()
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

	if !cfg.DryRun {
		safetyCtx, safetyCancel := context.WithTimeout(ctx, 10*time.Second)
		safetyErr := runLiveExchangeSafetyPreflight(safetyCtx, cfg, client.GetDualSidePosition, client.GetAPIKeyPermissions)
		safetyCancel()
		if safetyErr != nil {
			slog.Error("live exchange safety preflight failed; refusing to start", "env", cfg.Env, "err", safetyErr)
			os.Exit(1)
		}
		slog.Info("live exchange safety preflight passed", "env", cfg.Env)
	}

	engine.recoverSessionDrawdownStates(ctx)

	if engine.liveBroker != nil {
		engine.preloadExchangeFiltersAtBoot(ctx)
		engine.reconcileLivePositionsAtBoot(ctx, repo)
	}
	engine.hydrateLastBaseEntryTime(ctx, repo, stateMode)

	slog.Info("running initial D1_DUO_PURE universe scan & WS stream setup...")
	engine.refreshMarketUniverse(ctx)
	engine.lastCycleCompletedAtUnix.Store(time.Now().UTC().Unix())
	engine.reconcileMarketStreams(ctx)

	var wg sync.WaitGroup
	// Worker 3 & 4 memakai workerCtx terpisah agar tetap aktif selama evalWg.Wait() + CancelAllPendingEntries() saat shutdown.
	workerCtx, workerCancel := context.WithCancel(context.Background())
	webServer := engine.startBackgroundWorkers(ctx, workerCtx, &wg, webReader)

	slog.Info("bot initialized and running", "activeSlots", engine.broker.GetActiveSlotCount(), "httpPort", cfg.HTTPPort)

	<-ctx.Done()
	engine.shutdownGracefully(workerCancel, webServer, &wg)
}

func runLiveExchangeSafetyPreflight(
	ctx context.Context,
	cfg *config.Config,
	checkDualSide func(context.Context) (bool, error),
	checkPerms func(context.Context) (exchange.APIKeyPermissions, error),
) error {
	if cfg == nil || cfg.DryRun {
		return nil
	}
	if checkDualSide == nil {
		return fmt.Errorf("one-way position mode checker is not configured")
	}
	dualSide, err := checkDualSide(ctx)
	if err != nil {
		return fmt.Errorf("failed to verify one-way position mode: %w", err)
	}
	if dualSide {
		return fmt.Errorf("account is in Hedge Mode (dualSidePosition=true); switch manually to One-Way Mode before running TRML live")
	}
	if cfg.Env == config.EnvMainnet {
		if checkPerms == nil {
			return fmt.Errorf("mainnet API key permission checker is not configured")
		}
		perms, err := checkPerms(ctx)
		if err != nil {
			return fmt.Errorf("failed to verify mainnet API key permissions: %w", err)
		}
		if err := exchange.ValidateLiveAPIKeyPermissions(perms); err != nil {
			return err
		}
	}
	return nil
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
