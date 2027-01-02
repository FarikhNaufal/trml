package main

import (
	"context"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/shopspring/decimal"
	"trml/internal/broker"
	"trml/internal/broker/protection"
	"trml/internal/config"
	"trml/internal/model"
	"trml/internal/storage"
	"trml/internal/strategy"
	"trml/internal/web"
)

func configureBotLogger(level string) {
	var logLevel slog.Level
	switch level {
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
}

func (e *BotEngine) hydrateStartupCooldownsAndGuard(ctx context.Context, nowUTC time.Time) {
	stateMode := e.storageMode()
	repo := e.repo
	cfg := e.cfg
	evalCfg := e.evaluatorCfg

	for _, spec := range strategy.AllSleeveSpecs() {
		sc := spec.AppConfig(cfg)
		if !sc.Enabled || sc.CooldownMinutes <= 0 {
			continue
		}
		cutoff := nowUTC.Add(-time.Duration(sc.CooldownMinutes) * time.Minute)
		if exits, err := repo.GetRecentExitsByStrategyForMode(ctx, stateMode, spec.ID, cutoff); err != nil {
			slog.Warn("failed to hydrate sleeve cooldowns from trade ledger", "sleeve", spec.ShortTag, "mode", stateMode, "err", err)
		} else if len(exits) > 0 {
			e.cooldownMu.Lock()
			if e.cooldownExits == nil {
				e.cooldownExits = make(map[string]map[string]storage.RecentExitRecord)
			}
			m := e.cooldownExits[spec.ID]
			if m == nil {
				m = make(map[string]storage.RecentExitRecord, len(exits))
				e.cooldownExits[spec.ID] = m
			}
			for sym, rec := range exits {
				m[sym] = rec
			}
			e.cooldownMu.Unlock()
			slog.Info("hydrated sleeve cooldowns from trade ledger", "sleeve", spec.ShortTag, "mode", stateMode, "count", len(exits), "since", cutoff)
		}
	}
	if evalCfg.StoplossGuard.TradeLimit > 0 && evalCfg.StoplossGuard.Lookback > 0 {
		slCutoff := nowUTC.Add(-(evalCfg.StoplossGuard.Lookback + evalCfg.StoplossGuard.StopDuration))
		if slTimes, err := repo.GetRecentStopLossTimesForMode(ctx, stateMode, slCutoff); err != nil {
			slog.Warn("failed to hydrate StoplossGuard history from trade ledger", "mode", stateMode, "err", err)
		} else if len(slTimes) > 0 {
			slices.SortFunc(slTimes, func(a, b time.Time) int { return a.Compare(b) })
			for _, ts := range slTimes {
				e.slGuard.RecordStopLoss(ts)
			}
			if paused, until := e.slGuard.IsPaused(nowUTC); paused {
				slog.Warn("hydrated active StoplossGuard pause from trade ledger", "mode", stateMode, "slCount", len(slTimes), "pausedUntil", until)
			}
		}
	}
}

func (e *BotEngine) initDryRunBroker(ctx context.Context, allExitProfiles map[string]protection.StrategyExitProfile, nowUTC time.Time) {
	cfg := e.cfg
	repo := e.repo
	client := e.client

	slog.Info("initializing Heuristic Dry-Run Volume-Through-Limit Simulator")
	initialEquity := cfg.InitialEquity
	if initialEquity.LessThanOrEqual(decimal.Zero) {
		initialEquity = decimal.NewFromFloat(1000.0)
	}

	epochDay := nowUTC.Unix() / 86400
	startEq, realEq, breakerHit, found, errDaily := repo.GetDailyStateForMode(ctx, "DRY_RUN", epochDay)
	var errLatest error
	if errDaily == nil && found && startEq.GreaterThan(decimal.Zero) {
		slog.Info("recovered daily state from database", "mode", "DRY_RUN", "startEquity", startEq, "realizedEquity", realEq, "breakerTripped", breakerHit)
		if realEq.GreaterThan(decimal.Zero) {
			initialEquity = realEq
		}
	} else if errDaily == nil {
		var lastRealEq decimal.Decimal
		var latestFound bool
		_, lastRealEq, _, _, latestFound, errLatest = repo.GetLatestDailyStateForMode(ctx, "DRY_RUN")
		if errLatest == nil && latestFound && lastRealEq.GreaterThan(decimal.Zero) {
			slog.Info("recovered daily state from previous session", "mode", "DRY_RUN", "realizedEquity", lastRealEq)
			initialEquity = lastRealEq
		}
	}

	makerFeeFloat, _ := cfg.MakerFeeRate.Float64()
	takerFeeFloat, _ := cfg.TakerFeeRate.Float64()
	slippageFloat, _ := cfg.SlippageRate.Float64()

	hardCaps := protection.HardRiskCaps{
		MaxDirectionalHeatPct:      cfg.MaxDirectionalHeatPct,
		MaxTotalHeatPct:            cfg.MaxTotalHeatPct,
		MaxGrossNotionalMult:       cfg.MaxGrossNotionalEquityMult,
		MaxSingleOrderNotionalMult: cfg.MaxSingleOrderNotionalMult,
		MaxOrdersPerDay:            cfg.MaxOrdersPerDay,
	}
	dryRunCfg := broker.DryRunConfig{
		MaxSlots:               cfg.MaxSlots,
		MaxDailyDrawdownPct:    cfg.MaxDailyDrawdown,
		MaxWeeklyDrawdownPct:   cfg.MaxWeeklyDrawdown,
		MaxPeakDrawdownPct:     cfg.MaxPeakDrawdownPct,
		HardCaps:               hardCaps,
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
	e.dryRunBroker = broker.NewDryRunBroker(initialEquity, dryRunCfg)
	if errDaily != nil {
		e.latchRiskStateRecoveryFailure("dryrun_init_daily_state", errDaily)
	}
	if errLatest != nil {
		e.latchRiskStateRecoveryFailure("dryrun_init_latest_daily_state", errLatest)
	}
	if !cfg.ResetPeakEquityOnBoot {
		if peakEq, peakHit, okState, errState := repo.GetPeakStateForMode(ctx, "DRY_RUN"); errState != nil {
			e.latchRiskStateRecoveryFailure("dryrun_peak_state", errState)
		} else if okState {
			e.dryRunBroker.SetPeakState(peakEq, peakHit)
			if peakHit {
				slog.Warn("restored latched DRY_RUN peak drawdown kill-switch from database (manual RESET_PEAK_EQUITY_ON_BOOT=true required to clear)",
					"mode", "DRY_RUN", "peakEquity", peakEq)
			}
		}
		if peakEq, okPeak, errPeak := repo.GetPeakEquityForMode(ctx, "DRY_RUN"); errPeak != nil {
			e.latchRiskStateRecoveryFailure("dryrun_peak_equity", errPeak)
		} else if okPeak {
			e.dryRunBroker.SetPeakEffectiveEquityUSDT(peakEq)
			if dd := e.dryRunBroker.GetDrawdownFromPeakPct(); cfg.DDThrottleThresholdPct > 0 && dd >= cfg.DDThrottleThresholdPct {
				slog.Warn("hydrated dry-run peak equity puts current equity inside drawdown throttle (set RESET_PEAK_EQUITY_ON_BOOT=true if starting a fresh capital baseline)",
					"peakEquity", peakEq, "currentEquity", e.dryRunBroker.GetEffectiveTotalEquityUSDT(), "drawdownPct", dd*100.0)
			}
		}
	} else {
		e.dryRunBroker.SetPeakState(decimal.Zero, false)
		if errReset := repo.ResetPeakStateForMode(ctx, "DRY_RUN"); errReset != nil {
			slog.Warn("failed to reset DRY_RUN peak drawdown kill-switch state in database", "err", errReset)
		}
	}
	e.dryRunBroker.OnPeakStateChangedFn = func(peakEquity decimal.Decimal, breakerTripped bool) {
		if err := repo.SavePeakStateForMode(context.Background(), "DRY_RUN", peakEquity, breakerTripped); err != nil {
			slog.Warn("failed to persist DRY_RUN peak drawdown kill-switch state", "err", err)
		}
		if breakerTripped {
			e.notifyAlertAsync("peak_breaker_hit_dryrun", "critical", "TRML peak drawdown kill-switch latched (DRY_RUN)",
				fmt.Sprintf("peakEquity=%s", peakEquity.StringFixed(2)))
		}
	}
	e.dryRunBroker.OnDailyOrderCountChangedFn = func(epochDay int64, count int) {
		if err := repo.SaveDailyOrderCountForMode(context.Background(), "DRY_RUN", epochDay, count); err != nil {
			slog.Warn("failed to persist DRY_RUN daily order count", "epochDay", epochDay, "count", count, "err", err)
		}
	}
	e.dryRunBroker.OnStrategyCooldownRecordedFn = func(symbol, strategyID string, closedAt time.Time, exitReason string) {
		e.recordSymbolExitForStrategy(symbol, strategyID, closedAt, exitReason)
	}
	e.dryRunBroker.OnTradeCloseAtomicFn = func(rec broker.TradeClosedRecord) error {
		slog.Info("TRADE CLOSED (DRY-RUN)", "symbol", rec.Symbol, "side", rec.Side, "strategyID", rec.StrategyID, "pnl", rec.NetPnL, "reason", rec.ExitReason, "maePct", rec.MAE, "mfePct", rec.MFE, "signalAuditID", rec.SignalAuditID)
		pureRealEq := e.dryRunBroker.GetPureRealizedEquityClosedTradesUSDT()
		e.dryRunBroker.Mu.Lock()
		epochDay := e.dryRunBroker.SessionDayEpochUTC
		startEq := e.dryRunBroker.SessionStartEquity
		breakerHit := e.dryRunBroker.CircuitBreakerTripped
		wDay := e.dryRunBroker.WeekStartEpochDayUTC
		wEq := e.dryRunBroker.WeekStartEquityUSDT
		wBreaker := e.dryRunBroker.WeeklyBreakerTripped
		recoveryFailed := e.dryRunBroker.RiskStateRecoveryFailed
		e.dryRunBroker.Mu.Unlock()
		if epochDay <= 0 {
			epochDay = time.Now().UTC().Unix() / 86400
		}
		if wDay <= 0 {
			wDay = strategy.UTCWeekStartEpochDay(time.Now().UTC())
		}
		err := repo.RecordDryRunTradeCloseTx(context.Background(), storage.DryRunTradeCloseParams{
			ClientOrderID:      rec.ClientOrderID,
			Symbol:             rec.Symbol,
			Side:               rec.Side,
			StrategyID:         rec.StrategyID,
			Qty:                rec.Qty,
			EntryPrice:         rec.EntryPrice,
			ExitPrice:          rec.ExitPrice,
			SLPrice:            rec.SLPrice,
			TPPrice:            rec.TPPrice,
			NetPnL:             rec.NetPnL,
			ExitReason:         rec.ExitReason,
			OpenedAt:           rec.OpenedAt,
			ClosedAt:           rec.ClosedAt,
			MAE:                rec.MAE,
			MFE:                rec.MFE,
			SignalAuditID:      rec.SignalAuditID,
			ConfigHash:         e.configHash,
			UpdateRiskStates:   !recoveryFailed,
			EpochDay:           epochDay,
			SessionStartEquity: startEq,
			PureRealizedEquity: pureRealEq,
			DailyBreakerHit:    breakerHit,
			WeekStartEpochDay:  wDay,
			WeekStartEquity:    wEq,
			WeeklyBreakerHit:   wBreaker,
		})
		if err != nil {
			slog.Error("failed atomic DRY_RUN trade close transaction", "symbol", rec.Symbol, "clientOrderID", rec.ClientOrderID, "err", err)
			e.notifyAlertAsync("dryrun_atomic_close_failed", "critical", "TRML DB write failed",
				fmt.Sprintf("RecordDryRunTradeCloseTx failed for %s: %v", rec.Symbol, err))
			return err
		}
		if breakerHit || wBreaker {
			e.notifyAlertAsync("breaker_hit_dryrun", "warning", "TRML breaker tripped (DRY_RUN)",
				fmt.Sprintf("daily=%v weekly=%v equity=%s", breakerHit, wBreaker, pureRealEq.StringFixed(2)))
		}
		return nil
	}
	e.dryRunBroker.OnPositionSavedFn = func(pos broker.VirtualOpenPosition) {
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
	e.dryRunBroker.OnPositionDeletedFn = func(clientOrderIDOrSymbol string) {
		if err := repo.DeleteDryRunPosition(context.Background(), clientOrderIDOrSymbol); err != nil {
			slog.Warn("failed to delete DRY_RUN open position", "target", clientOrderIDOrSymbol, "err", err)
		}
	}
	e.dryRunBroker.OnSlippageRecordedFn = func(rec model.ExecutionSlippageRecord) {
		rec.Mode = "DRY_RUN"
		if err := repo.LogExecutionSlippage(context.Background(), rec); err != nil {
			slog.Warn("failed to persist DRY_RUN execution slippage log", "symbol", rec.Symbol, "kind", rec.Kind, "err", err)
		}
	}
	e.dryRunBroker.OnOrderLifecycleFn = func(rec model.ExecutionOrderLifecycle) {
		rec.Mode = "DRY_RUN"
		if err := repo.UpsertExecutionOrderLifecycle(context.Background(), rec); err != nil {
			slog.Warn("failed to persist DRY_RUN order lifecycle", "symbol", rec.Symbol, "clientOrderID", rec.ClientOrderID, "err", err)
		}
	}
	e.dryRunBroker.GetExchangeFilterFn = func(symbol string) (model.ExchangeFilter, bool) {
		e.filtersMu.RLock()
		defer e.filtersMu.RUnlock()
		f, ok := e.exchangeFilters[symbol]
		return f, ok
	}
	e.dryRunBroker.GetBestQuoteFn = e.getBestQuote
	e.dryRunBroker.GetFundingIntervalHoursFn = e.getFundingIntervalHours
	e.dryRunBroker.FetchFundingHistoryFn = func(symbol string, startUTC, endUTC time.Time) ([]broker.FundingSettlementRecord, error) {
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

	storedPositions, err := repo.GetAllDryRunPositions(ctx)
	if err != nil {
		slog.Error("CRITICAL: failed to load dry-run open positions from database; holding new entries fail-closed", "err", err)
		e.latchRiskStateRecoveryFailure("dryrun_boot_load_positions", err)
	} else if len(storedPositions) > 0 {
		for _, sp := range storedPositions {
			e.dryRunBroker.RestoreOpenPosition(&broker.VirtualOpenPosition{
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

	e.broker = e.dryRunBroker
}

func (e *BotEngine) initLiveBroker(allExitProfiles map[string]protection.StrategyExitProfile) {
	cfg := e.cfg
	repo := e.repo
	client := e.client
	stateMode := e.storageMode()

	slog.Info("initializing Binance Live Execution Broker")
	hardCaps := protection.HardRiskCaps{
		MaxDirectionalHeatPct:      cfg.MaxDirectionalHeatPct,
		MaxTotalHeatPct:            cfg.MaxTotalHeatPct,
		MaxGrossNotionalMult:       cfg.MaxGrossNotionalEquityMult,
		MaxSingleOrderNotionalMult: cfg.MaxSingleOrderNotionalMult,
		MaxOrdersPerDay:            cfg.MaxOrdersPerDay,
	}
	liveCfg := broker.LiveBrokerConfig{
		MaxSlots:               cfg.MaxSlots,
		AccountLeverage:        cfg.Leverage,
		MaxDailyDrawdownPct:    cfg.MaxDailyDrawdown,
		MaxWeeklyDrawdownPct:   cfg.MaxWeeklyDrawdown,
		MaxPeakDrawdownPct:     cfg.MaxPeakDrawdownPct,
		HardCaps:               hardCaps,
		MaxAccountStaleness:    cfg.MaxAccountStale,
		LimitOrderTimeout:      cfg.LimitOrderTimeout,
		MaxHoldingDuration:     cfg.MaxHoldingDuration,
		StaleLossExitDuration:  cfg.StaleLossExitDuration,
		MaxMarkStaleness:       cfg.MaxMarkStaleness,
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
	e.liveBroker = broker.NewBinanceLiveBroker(liveCfg)
	e.liveBroker.PlaceEntryFn = client.PlaceLimitEntry
	e.liveBroker.PlaceMarketEntryFn = client.PlaceMarketEntry
	e.liveBroker.PlaceMarketEntryWithResultFn = client.PlaceMarketEntryWithResult
	e.liveBroker.PlaceAlgoOrderFn = client.PlaceAlgoOrder
	e.liveBroker.MarketCloseFn = client.PlaceMarketClose
	e.liveBroker.PlaceLimitCloseFn = client.PlaceLimitClose
	e.liveBroker.CancelOrderFn = client.CancelOrder
	e.liveBroker.CancelOrderWithResultFn = client.CancelOrderWithResult
	e.liveBroker.CancelAlgoOrderFn = client.CancelAlgoOrder
	e.liveBroker.VerifyAlgoOrderDetailsFn = func(ctx context.Context, symbol string, slAlgoID, tpAlgoID int64, clientSLID, clientTPID string) (broker.AlgoOrderVerifyResult, error) {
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
	e.liveBroker.VerifyAlgoOrderFn = func(ctx context.Context, symbol string, slAlgoID, tpAlgoID int64, clientSLID, clientTPID string) (bool, bool, error) {
		details, err := e.liveBroker.VerifyAlgoOrderDetailsFn(ctx, symbol, slAlgoID, tpAlgoID, clientSLID, clientTPID)
		if err != nil {
			return false, false, err
		}
		return details.SLAlive, details.TPAlive, nil
	}
	e.liveBroker.QueryOrderFn = client.QueryOrder
	e.liveBroker.FetchAccountFn = client.FetchAccountBalance
	e.liveBroker.ConfirmPositionZeroFn = func(ctx context.Context, symbol string) (bool, error) {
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
	e.liveBroker.GetExchangeFilterFn = func(symbol string) (model.ExchangeFilter, bool) {
		e.filtersMu.RLock()
		defer e.filtersMu.RUnlock()
		f, ok := e.exchangeFilters[symbol]
		return f, ok
	}
	e.liveBroker.GetBestQuoteFn = e.getBestQuote
	e.liveBroker.FetchUserTradesFn = client.FetchSymbolUserTrades
	e.liveBroker.FetchFundingIncomeFn = client.FetchFundingIncome
	e.liveBroker.EmergencyMarketCloseFn = func(ctx context.Context, symbol string, positionSide model.Side, qty decimal.Decimal, reason string) error {
		slog.Warn("TRIGGERING EMERGENCY MARKET CLOSE", "symbol", symbol, "positionSide", positionSide, "qty", qty, "reason", reason)
		return client.EmergencyMarketClose(ctx, symbol, positionSide, qty)
	}
	e.liveBroker.OnPositionSavedFn = func(pos broker.LiveOpenPosition) {
		if err := repo.SaveLivePosition(context.Background(), storage.StoredLivePosition{
			Mode:                     stateMode,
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
			TPOrderID:                pos.TPOrderID,
			TPClientAlgoID:           pos.TPClientAlgoID,
			TPPrice:                  pos.TPPrice,
			TP1Price:                 pos.TP1Price,
			TP1OrderID:               pos.TP1OrderID,
			TP1ClientOrderID:         pos.TP1ClientOrderID,
			IsTP1Hit:                 pos.IsTP1Hit,
			ATRAtEntry:               pos.ATRAtEntry,
			ProtectionTier:           pos.ProtectionTier,
			SignalAuditID:            pos.SignalAuditID,
			OpenedAt:                 pos.OpenTime,
			MaxMAE:                   pos.MaxMAE,
			MaxMFE:                   pos.MaxMFE,
			UpdatedAt:                pos.UpdatedAt,
			PeakPrice:                pos.PeakPrice,
			PendingExitReason:        pos.PendingExitReason,
			PendingExitStrategyID:    pos.PendingExitStrategyID,
			PendingExitSide:          string(pos.PendingExitSide),
			PendingExitClientOrderID: pos.PendingExitClientOrderID,
		}); err != nil {
			slog.Error("failed to persist live position state to database", "symbol", pos.Symbol, "err", err)
		} else if pos.ClientOrderID != "" {
			_ = repo.DeleteLiveEntryIntent(context.Background(), pos.ClientOrderID)
		}
	}
	e.liveBroker.OnEntryIntentPersistSyncFn = func(intent model.OrderIntent) error {
		return repo.SaveLiveEntryIntent(context.Background(), storage.StoredLiveEntryIntent{
			ClientOrderID:  intent.ClientOrderID,
			Symbol:         intent.Symbol,
			Side:           string(intent.Side),
			StrategyID:     intent.StrategyID,
			EntryOrderType: intent.EntryOrderType,
			Qty:            intent.Qty,
			LimitPrice:     intent.LimitPrice,
			SLPrice:        intent.SLPrice,
			TPPrice:        intent.TPPrice,
			ATRAtEntry:     intent.ATRAtEntry,
			SignalAuditID:  intent.SignalAuditID,
			CreatedAt:      intent.CreatedAt,
		})
	}
	e.liveBroker.OnEntryIntentDeleteFn = func(clientOrderID string) {
		if err := repo.DeleteLiveEntryIntent(context.Background(), clientOrderID); err != nil {
			slog.Warn("failed to delete live entry intent", "clientOrderID", clientOrderID, "err", err)
		}
	}
	e.liveBroker.OnPositionDeletedFn = func(symbol string) {
		if err := repo.DeleteLivePositionForMode(context.Background(), stateMode, symbol); err != nil {
			slog.Error("failed to delete closed live position from database", "symbol", symbol, "err", err)
		}
	}
	e.liveBroker.OnStrategyCooldownRecordedFn = func(symbol, strategyID string, closedAt time.Time, exitReason string) {
		e.recordSymbolExitForStrategy(symbol, strategyID, closedAt, exitReason)
	}
	e.liveBroker.OnTradeClosedFn = func(rec broker.TradeClosedRecord) {
		slog.Info("TRADE CLOSED (LIVE)", "symbol", rec.Symbol, "side", rec.Side, "strategyID", rec.StrategyID, "pnl", rec.NetPnL, "reason", rec.ExitReason, "maePct", rec.MAE, "mfePct", rec.MFE, "signalAuditID", rec.SignalAuditID)
		if err := repo.LogTradeRecord(context.Background(), storage.TradeLedgerRecord{
			Mode:          stateMode,
			ClientOrderID: rec.ClientOrderID,
			Symbol:        rec.Symbol,
			Side:          rec.Side,
			StrategyID:    rec.StrategyID,
			ConfigHash:    e.configHash,
			Qty:           rec.Qty,
			EntryPrice:    rec.EntryPrice,
			ExitPrice:     rec.ExitPrice,
			SLPrice:       rec.SLPrice,
			TPPrice:       rec.TPPrice,
			NetPnL:        rec.NetPnL,
			ExitReason:    rec.ExitReason,
			OpenedAt:      rec.OpenedAt,
			ClosedAt:      rec.ClosedAt,
			MAE:           rec.MAE,
			MFE:           rec.MFE,
			SignalAuditID: rec.SignalAuditID,
		}); err != nil {
			slog.Error("failed to log LIVE closed trade", "symbol", rec.Symbol, "clientOrderID", rec.ClientOrderID, "err", err)
		}
	}
	e.liveBroker.OnSlippageRecordedFn = func(rec model.ExecutionSlippageRecord) {
		rec.Mode = stateMode
		if err := repo.LogExecutionSlippage(context.Background(), rec); err != nil {
			slog.Warn("failed to persist LIVE execution slippage log", "symbol", rec.Symbol, "kind", rec.Kind, "err", err)
		}
	}
	e.liveBroker.OnOrderLifecycleFn = func(rec model.ExecutionOrderLifecycle) {
		rec.Mode = stateMode
		if err := repo.UpsertExecutionOrderLifecycle(context.Background(), rec); err != nil {
			slog.Warn("failed to persist LIVE order lifecycle", "symbol", rec.Symbol, "clientOrderID", rec.ClientOrderID, "err", err)
		}
	}
	e.liveBroker.OnPeakStateChangedFn = func(peakEquity decimal.Decimal, breakerTripped bool) {
		if err := repo.SavePeakStateForMode(context.Background(), stateMode, peakEquity, breakerTripped); err != nil {
			slog.Warn("failed to persist LIVE peak drawdown kill-switch state", "err", err)
		}
		if breakerTripped {
			e.notifyAlertAsync("peak_breaker_hit_live", "critical", "TRML peak drawdown kill-switch latched (LIVE)",
				fmt.Sprintf("mode=%s peakEquity=%s", stateMode, peakEquity.StringFixed(2)))
		}
	}
	e.liveBroker.OnDailyOrderCountChangedFn = func(epochDay int64, count int) {
		if err := repo.SaveDailyOrderCountForMode(context.Background(), stateMode, epochDay, count); err != nil {
			slog.Warn("failed to persist LIVE daily order count", "mode", stateMode, "epochDay", epochDay, "count", count, "err", err)
		}
	}
	e.broker = e.liveBroker
}

func (e *BotEngine) runDailySQLiteBackup(ctx context.Context) {
	if e == nil || e.cfg == nil || e.repo == nil || strings.TrimSpace(e.cfg.DatabasePath) == "" || e.cfg.DatabasePath == ":memory:" {
		return
	}
	vRepo, ok := e.repo.(interface {
		VacuumInto(ctx context.Context, destPath string) error
	})
	if !ok {
		return
	}
	backupDir := filepath.Join(filepath.Dir(e.cfg.DatabasePath), "backups")
	if err := os.MkdirAll(backupDir, 0700); err != nil {
		slog.Warn("daily sqlite backup: failed to create backup dir", "dir", backupDir, "err", err)
		return
	}
	now := time.Now().UTC()
	dest := filepath.Join(backupDir, fmt.Sprintf("trml-%s.db", now.Format("20060102")))
	bCtx, cancel := context.WithTimeout(ctx, 30*time.Second)
	err := vRepo.VacuumInto(bCtx, dest)
	cancel()
	if err != nil {
		slog.Warn("daily sqlite backup: VACUUM INTO failed", "dest", dest, "err", err)
		return
	}
	slog.Info("daily sqlite backup completed", "dest", dest)
	// Prune backups older than 7 days.
	entries, rErr := os.ReadDir(backupDir)
	if rErr != nil {
		return
	}
	cutoff := now.Add(-7 * 24 * time.Hour)
	for _, ent := range entries {
		if ent.IsDir() || !strings.HasPrefix(ent.Name(), "trml-") || !strings.HasSuffix(ent.Name(), ".db") {
			continue
		}
		if info, iErr := ent.Info(); iErr == nil && info.ModTime().Before(cutoff) {
			_ = os.Remove(filepath.Join(backupDir, ent.Name()))
		}
	}
}

func (e *BotEngine) notifyAlertAsync(key, severity, title, body string) {
	if e == nil || e.notifier == nil {
		return
	}
	go func() {
		_ = e.notifier.Alert(context.Background(), key, severity, title, body)
	}()
}

func (e *BotEngine) latchRiskStateRecoveryFailure(stage string, err error) {
	if e == nil || err == nil {
		return
	}
	reason := fmt.Sprintf("%s: %v", stage, err)
	slog.Error("CRITICAL: risk state recovery failed; halting all new entries fail-closed while keeping position protection active",
		"mode", e.storageMode(), "stage", stage, "err", err)
	if e.actorBroker != nil {
		e.actorBroker.LatchRiskStateRecoveryFailure(reason)
	}
	if e.liveBroker != nil {
		e.liveBroker.LatchRiskStateRecoveryFailure(reason)
	}
	if e.dryRunBroker != nil {
		e.dryRunBroker.LatchRiskStateRecoveryFailure(reason)
	}
	e.notifyAlertAsync("risk_recovery_"+stage, "critical", "TRML risk state recovery failed", reason)
}

func (e *BotEngine) recoverSessionDrawdownStates(ctx context.Context) {
	repo := e.repo
	stateMode := e.storageMode()

	nowExch := e.exchangeNow()
	todayEpochDay := nowExch.Unix() / 86400
	weekStartEpochDay := strategy.UTCWeekStartEpochDay(nowExch)
	startEq, _, breakerHit, found, err := repo.GetDailyStateForMode(ctx, stateMode, todayEpochDay)
	if err != nil {
		e.latchRiskStateRecoveryFailure("daily_state", err)
	} else if found {
		if e.actorBroker != nil {
			rs := e.actorBroker.GetRiskStateSnapshot()
			e.actorBroker.RestoreDailyWeeklyState(todayEpochDay, startEq, breakerHit, rs.WeekStartEpochDay, rs.WeekStartEquity, rs.WeeklyBreakerTripped)
		} else if e.liveBroker != nil {
			e.liveBroker.Mu.Lock()
			e.liveBroker.SessionStartEpochDay = todayEpochDay
			e.liveBroker.SessionStartEquityUSDT = startEq
			e.liveBroker.CircuitBreakerTripped = breakerHit
			e.liveBroker.Mu.Unlock()
		} else if e.dryRunBroker != nil {
			e.dryRunBroker.Mu.Lock()
			e.dryRunBroker.SessionDayEpochUTC = todayEpochDay
			e.dryRunBroker.SessionStartEquity = startEq
			e.dryRunBroker.CircuitBreakerTripped = breakerHit
			e.dryRunBroker.Mu.Unlock()
		}
	} else if e.actorBroker != nil && !e.actorBroker.IsRiskStateRecoveryFailed() {
		rs := e.actorBroker.GetRiskStateSnapshot()
		effEq := rs.EffectiveEquity
		pureReal := rs.WalletBalance
		if effEq.LessThanOrEqual(decimal.Zero) {
			_, lastRealEq, _, _, latestFound, errLatest := repo.GetLatestDailyStateForMode(ctx, stateMode)
			if errLatest != nil {
				e.latchRiskStateRecoveryFailure("actor_latest_daily_state", errLatest)
			} else if latestFound && lastRealEq.GreaterThan(decimal.Zero) {
				effEq = lastRealEq
				pureReal = lastRealEq
			}
		}
		if !e.actorBroker.IsRiskStateRecoveryFailed() && effEq.GreaterThan(decimal.Zero) {
			e.actorBroker.RestoreDailyWeeklyState(todayEpochDay, effEq, false, rs.WeekStartEpochDay, rs.WeekStartEquity, rs.WeeklyBreakerTripped)
			if saveErr := repo.SaveDailyStateForMode(ctx, stateMode, todayEpochDay, effEq, pureReal, false); saveErr != nil {
				slog.Warn("failed to persist initial actor daily state", "mode", stateMode, "err", saveErr)
			}
		}
	} else if e.dryRunBroker != nil {
		// Gunakan EffectiveTotalEquity (memperhitungkan posisi terbuka hasil restore) saat boot di hari UTC baru,
		// bukan hanya lastRealEq, agar drawdown kemarin tidak memicu false-trip hari baru.
		effEq := e.dryRunBroker.GetEffectiveTotalEquityUSDT()
		pureReal := e.dryRunBroker.GetPureRealizedEquityClosedTradesUSDT()
		if effEq.LessThanOrEqual(decimal.Zero) {
			_, lastRealEq, _, _, latestFound, errLatest := repo.GetLatestDailyStateForMode(ctx, "DRY_RUN")
			if errLatest != nil {
				e.latchRiskStateRecoveryFailure("dryrun_latest_daily_state", errLatest)
			} else if latestFound && lastRealEq.GreaterThan(decimal.Zero) {
				effEq = lastRealEq
				pureReal = lastRealEq
			} else {
				e.dryRunBroker.Mu.Lock()
				effEq = e.dryRunBroker.SessionStartEquity
				pureReal = e.dryRunBroker.RealizedEquityUSDT
				e.dryRunBroker.Mu.Unlock()
			}
		}
		if !e.dryRunBroker.IsRiskStateRecoveryFailed() {
			e.dryRunBroker.Mu.Lock()
			e.dryRunBroker.SessionDayEpochUTC = todayEpochDay
			e.dryRunBroker.SessionStartEquity = effEq
			e.dryRunBroker.CircuitBreakerTripped = false
			e.dryRunBroker.Mu.Unlock()
			if saveErr := repo.SaveDailyStateForMode(ctx, "DRY_RUN", todayEpochDay, effEq, pureReal, false); saveErr != nil {
				slog.Warn("failed to persist initial DRY_RUN daily state", "err", saveErr)
			}
		}
	}

	wStartEq, _, wBreakerHit, wFound, wErr := repo.GetWeeklyStateForMode(ctx, stateMode, weekStartEpochDay)
	if wErr != nil {
		e.latchRiskStateRecoveryFailure("weekly_state", wErr)
	} else if wFound && (wStartEq.GreaterThan(decimal.Zero) || wBreakerHit) {
		if e.actorBroker != nil {
			rs := e.actorBroker.GetRiskStateSnapshot()
			e.actorBroker.RestoreDailyWeeklyState(rs.EpochDay, rs.SessionStartEquity, rs.DailyBreakerTripped, weekStartEpochDay, wStartEq, wBreakerHit)
		} else if e.liveBroker != nil {
			e.liveBroker.Mu.Lock()
			e.liveBroker.WeekStartEpochDayUTC = weekStartEpochDay
			if wStartEq.GreaterThan(decimal.Zero) {
				e.liveBroker.WeekStartEquityUSDT = wStartEq
			}
			e.liveBroker.WeeklyBreakerTripped = wBreakerHit
			e.liveBroker.Mu.Unlock()
		} else if e.dryRunBroker != nil {
			e.dryRunBroker.Mu.Lock()
			e.dryRunBroker.WeekStartEpochDayUTC = weekStartEpochDay
			if wStartEq.GreaterThan(decimal.Zero) {
				e.dryRunBroker.WeekStartEquityUSDT = wStartEq
			}
			e.dryRunBroker.WeeklyBreakerTripped = wBreakerHit
			e.dryRunBroker.Mu.Unlock()
		}
		slog.Info("recovered weekly state from database", "mode", stateMode, "weekStartEpochDay", weekStartEpochDay, "weekStartEquity", wStartEq, "weeklyBreakerHit", wBreakerHit)
	} else if !wFound {
		earliestEq, foundEarliest, eErr := repo.GetEarliestDailyStartEquitySinceForMode(ctx, stateMode, weekStartEpochDay)
		if eErr != nil {
			e.latchRiskStateRecoveryFailure("weekly_earliest_daily_state", eErr)
		} else if e.actorBroker != nil && !e.actorBroker.IsRiskStateRecoveryFailed() {
			rs := e.actorBroker.GetRiskStateSnapshot()
			initWeekEq := rs.EffectiveEquity
			if foundEarliest && earliestEq.GreaterThan(decimal.Zero) {
				initWeekEq = earliestEq
			}
			pureReal := rs.WalletBalance
			if pureReal.LessThanOrEqual(decimal.Zero) {
				pureReal = initWeekEq
			}
			if initWeekEq.GreaterThan(decimal.Zero) {
				e.actorBroker.RestoreDailyWeeklyState(rs.EpochDay, rs.SessionStartEquity, rs.DailyBreakerTripped, weekStartEpochDay, initWeekEq, false)
				_ = repo.SaveWeeklyStateForMode(ctx, stateMode, weekStartEpochDay, initWeekEq, pureReal, false)
			}
		} else if e.dryRunBroker != nil && !e.dryRunBroker.IsRiskStateRecoveryFailed() {
			effEq := e.dryRunBroker.GetEffectiveTotalEquityUSDT()
			pureReal := e.dryRunBroker.GetPureRealizedEquityClosedTradesUSDT()
			e.dryRunBroker.Mu.Lock()
			if foundEarliest && earliestEq.GreaterThan(decimal.Zero) {
				e.dryRunBroker.WeekStartEquityUSDT = earliestEq
			} else if effEq.GreaterThan(decimal.Zero) {
				e.dryRunBroker.WeekStartEquityUSDT = effEq
			}
			e.dryRunBroker.WeekStartEpochDayUTC = weekStartEpochDay
			initWeekEq := e.dryRunBroker.WeekStartEquityUSDT
			if pureReal.LessThanOrEqual(decimal.Zero) {
				pureReal = e.dryRunBroker.RealizedEquityUSDT
			}
			e.dryRunBroker.Mu.Unlock()
			if initWeekEq.GreaterThan(decimal.Zero) {
				_ = repo.SaveWeeklyStateForMode(ctx, "DRY_RUN", weekStartEpochDay, initWeekEq, pureReal, false)
			}
		} else if e.liveBroker != nil && !e.liveBroker.IsRiskStateRecoveryFailed() && foundEarliest && earliestEq.GreaterThan(decimal.Zero) {
			e.liveBroker.Mu.Lock()
			e.liveBroker.WeekStartEpochDayUTC = weekStartEpochDay
			e.liveBroker.WeekStartEquityUSDT = earliestEq
			e.liveBroker.WeeklyBreakerTripped = false
			e.liveBroker.Mu.Unlock()
			_ = repo.SaveWeeklyStateForMode(ctx, stateMode, weekStartEpochDay, earliestEq, earliestEq, false)
		}
	}

	if ordersToday, oErr := repo.GetDailyOrderCountForMode(ctx, stateMode, todayEpochDay); oErr != nil {
		e.latchRiskStateRecoveryFailure("daily_order_count", oErr)
	} else {
		if e.actorBroker != nil {
			e.actorBroker.SetDailyOrderCount(todayEpochDay, ordersToday)
		} else if e.liveBroker != nil {
			e.liveBroker.SetDailyOrderCount(todayEpochDay, ordersToday)
		} else if e.dryRunBroker != nil {
			e.dryRunBroker.SetDailyOrderCount(todayEpochDay, ordersToday)
		}
		if ordersToday > 0 {
			slog.Info("recovered daily entry order counter from database", "mode", stateMode, "epochDay", todayEpochDay, "ordersSubmitted", ordersToday)
		}
	}
}

func (e *BotEngine) startBackgroundWorkers(
	ctx, workerCtx context.Context,
	wg *sync.WaitGroup,
	webReader *web.WebReader,
) *web.Server {
	cfg := e.cfg
	repo := e.repo
	stateMode := e.storageMode()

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
				e.refreshMarketUniverse(ctx)
			}
		}
	}()

	// Worker 2: D1_DUO_PURE Bar Evaluation Scheduler (every 2h UTC boundary + 6s buffer: SLV3 2h Short + SLV2 4h Long)
	wg.Add(1)
	go func() {
		defer wg.Done()
		slog.Info("D1_DUO_PURE scheduler active (2h SLV3 + 4h SLV2 + 8h SLV6/SLV7)",
			"slv2", cfg.Duo.SLV2.Enabled,
			"slv3", cfg.Duo.SLV3.Enabled,
			"slv6", cfg.Duo.SLV6.Enabled,
			"slv7", cfg.Duo.SLV7.Enabled,
		)
		for {
			delay := nextDuoEvalDelayStep(e.exchangeNow(), 2*time.Hour)
			timer := time.NewTimer(delay)
			select {
			case <-ctx.Done():
				timer.Stop()
				return
			case <-timer.C:
				e.evaluateDuoCycleWithRetry(ctx, 3, 20*time.Second)
			}
		}
	}()

	// Worker 3: Live User Data Stream & REST Balance Poller (+ periodic time offset sync)
	if !cfg.DryRun && cfg.APIKey != "" {
		wg.Add(1)
		go func() {
			defer wg.Done()
			e.runUserDataStreamSupervisor(workerCtx)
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
						if err := e.client.SyncServerTime(syncCtx); err != nil {
							slog.Debug("periodic server time sync failed", "err", err)
						}
						syncCancel()
						lastTimeSync = time.Now()
					}
					if e.actorBroker != nil {
						pollCtx, cancel := context.WithTimeout(workerCtx, 8*time.Second)
						if err := e.actorBroker.RefreshAccount(pollCtx); err != nil {
							slog.Warn("periodic actor live account balance sync failed", "err", err)
						} else {
							rs := e.actorBroker.GetRiskStateSnapshot()
							if !rs.RecoveryFailed {
								if rs.EpochDay > 0 && rs.SessionStartEquity.GreaterThan(decimal.Zero) {
									_ = repo.SaveDailyStateForMode(workerCtx, stateMode, rs.EpochDay, rs.SessionStartEquity, rs.EffectiveEquity, rs.DailyBreakerTripped)
								}
								if rs.WeekStartEpochDay > 0 && rs.WeekStartEquity.GreaterThan(decimal.Zero) {
									_ = repo.SaveWeeklyStateForMode(workerCtx, stateMode, rs.WeekStartEpochDay, rs.WeekStartEquity, rs.EffectiveEquity, rs.WeeklyBreakerTripped)
								}
							}
							if e.actorBroker.GetActiveSlotCount() > 0 {
								auditLiveLiquidationMargins(pollCtx, e.client, e.actorBroker)
								e.actorBroker.VerifyProtections(pollCtx)
							}
						}
						cancel()
					} else if e.liveBroker != nil {
						pollCtx, cancel := context.WithTimeout(workerCtx, 8*time.Second)
						if err := e.liveBroker.RefreshAccount(pollCtx); err != nil {
							slog.Warn("periodic live account balance sync failed", "err", err)
						} else {
							e.liveBroker.Mu.Lock()
							sDay := e.liveBroker.SessionStartEpochDay
							sEq := e.liveBroker.SessionStartEquityUSDT
							breaker := e.liveBroker.CircuitBreakerTripped
							wDay := e.liveBroker.WeekStartEpochDayUTC
							wEq := e.liveBroker.WeekStartEquityUSDT
							wBreaker := e.liveBroker.WeeklyBreakerTripped
							recoveryFailed := e.liveBroker.RiskStateRecoveryFailed
							e.liveBroker.Mu.Unlock()
							if !recoveryFailed {
								effEq := e.liveBroker.GetEffectiveTotalEquityUSDT()
								if sDay > 0 && sEq.GreaterThan(decimal.Zero) {
									_ = repo.SaveDailyStateForMode(workerCtx, stateMode, sDay, sEq, effEq, breaker)
								}
								if wDay > 0 && wEq.GreaterThan(decimal.Zero) {
									_ = repo.SaveWeeklyStateForMode(workerCtx, stateMode, wDay, wEq, effEq, wBreaker)
								}
							}
							if e.liveBroker.GetActiveSlotCount() > 0 {
								auditLiveLiquidationMargins(pollCtx, e.client, e.liveBroker)
								e.liveBroker.VerifyLiveProtections(pollCtx)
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
				e.broker.CheckTimeouts(e.exchangeNow())
				if e.actorBroker != nil && e.cfg != nil && e.cfg.DryRun {
					_ = e.actorBroker.IsCircuitBreakerTripped()
					rs := e.actorBroker.GetRiskStateSnapshot()
					if !rs.RecoveryFailed {
						if rs.EpochDay > 0 && rs.SessionStartEquity.GreaterThan(decimal.Zero) && (rs.EpochDay != lastSavedDryDay || rs.DailyBreakerTripped != lastSavedDryBreaker) {
							_ = repo.SaveDailyStateForMode(workerCtx, "DRY_RUN", rs.EpochDay, rs.SessionStartEquity, rs.PureRealizedEquity, rs.DailyBreakerTripped)
							lastSavedDryDay = rs.EpochDay
							lastSavedDryBreaker = rs.DailyBreakerTripped
						}
						if rs.WeekStartEpochDay > 0 && rs.WeekStartEquity.GreaterThan(decimal.Zero) && (rs.WeekStartEpochDay != lastSavedDryWeek || rs.WeeklyBreakerTripped != lastSavedDryWeekBreaker) {
							_ = repo.SaveWeeklyStateForMode(workerCtx, "DRY_RUN", rs.WeekStartEpochDay, rs.WeekStartEquity, rs.PureRealizedEquity, rs.WeeklyBreakerTripped)
							lastSavedDryWeek = rs.WeekStartEpochDay
							lastSavedDryWeekBreaker = rs.WeeklyBreakerTripped
						}
					}
				} else if e.dryRunBroker != nil {
					_ = e.dryRunBroker.IsCircuitBreakerTripped()
					e.dryRunBroker.Mu.Lock()
					sDay := e.dryRunBroker.SessionDayEpochUTC
					sEq := e.dryRunBroker.SessionStartEquity
					breaker := e.dryRunBroker.CircuitBreakerTripped
					wDay := e.dryRunBroker.WeekStartEpochDayUTC
					wEq := e.dryRunBroker.WeekStartEquityUSDT
					wBreaker := e.dryRunBroker.WeeklyBreakerTripped
					recoveryFailed := e.dryRunBroker.RiskStateRecoveryFailed
					e.dryRunBroker.Mu.Unlock()
					if !recoveryFailed && ((sDay > 0 && (sDay != lastSavedDryDay || breaker != lastSavedDryBreaker)) ||
						(wDay > 0 && wEq.GreaterThan(decimal.Zero) && (wDay != lastSavedDryWeek || wBreaker != lastSavedDryWeekBreaker))) {
						pureEq := e.dryRunBroker.GetPureRealizedEquityClosedTradesUSDT()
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
				if pruned, err := e.repo.PruneOldSignalAuditLogs(ctx, 7); err == nil && pruned > 0 {
					slog.Info("daily signal audit log maintenance completed", "prunedRejectedSignals", pruned)
				}
				e.runDailySQLiteBackup(ctx)
				timer.Reset(24 * time.Hour)
			}
		}
	}()

	// Worker 5B: Passive Entry Order Markout Resolver (1h / 4h / 24h)
	wg.Add(1)
	go func() {
		defer wg.Done()
		initTimer := time.NewTimer(30 * time.Second)
		defer initTimer.Stop()
		select {
		case <-ctx.Done():
			return
		case <-initTimer.C:
			if e.client != nil {
				rCtx, rCancel := context.WithTimeout(ctx, 10*time.Second)
				resolvePendingOrderMarkouts(rCtx, e.repo, e.client.FetchKlines, e.storageMode(), e.exchangeNow(), 100)
				rCancel()
			}
		}

		ticker := time.NewTicker(15 * time.Minute)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				if e.client != nil {
					rCtx, rCancel := context.WithTimeout(ctx, 10*time.Second)
					resolvePendingOrderMarkouts(rCtx, e.repo, e.client.FetchKlines, e.storageMode(), e.exchangeNow(), 100)
					rCancel()
				}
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
		var err error
		bindHost := cfg.WebBindHost
		webServer, err = web.NewServer(web.ServerConfig{
			Port:                 cfg.HTTPPort,
			BindHost:             bindHost,
			BuildVersion:         buildCommit,
			Env:                  webEnv,
			MaxSlots:             cfg.MaxSlots,
			MaxDailyDrawdown:     cfg.MaxDailyDrawdown,
			MaxWeeklyDrawdown:    cfg.MaxWeeklyDrawdown,
			Reader:               webReader,
			Broker:               e.broker,
			GetScannerCoinsFn:    e.getScannerCoins,
			GetTelemetryFn:       e.getTelemetry,
			GetScanDiagnosticsFn: e.getScanDiagnostics,
			IsCircuitBreaker: func() bool {
				if e.actorBroker != nil {
					return e.actorBroker.IsCircuitBreakerTripped()
				}
				if e.dryRunBroker != nil {
					return e.dryRunBroker.IsCircuitBreakerTripped()
				}
				if e.liveBroker != nil {
					return e.liveBroker.IsCircuitBreakerTripped()
				}
				return false
			},
			Repo: e.repo,
			HealthCheckFn: func() (bool, string) {
				if e.client != nil {
					if banned, _ := e.client.IsIPBanned(); banned {
						return false, "exchange_ip_banned"
					}
				}
				if e.actorBroker != nil && e.actorBroker.IsRiskStateRecoveryFailed() {
					return false, "risk_state_recovery_failed"
				}
				if e.dryRunBroker != nil {
					e.dryRunBroker.Mu.Lock()
					recFailed := e.dryRunBroker.RiskStateRecoveryFailed
					e.dryRunBroker.Mu.Unlock()
					if recFailed {
						return false, "risk_state_recovery_failed"
					}
				}
				if e.liveBroker != nil {
					e.liveBroker.Mu.Lock()
					recFailed := e.liveBroker.RiskStateRecoveryFailed
					e.liveBroker.Mu.Unlock()
					if recFailed {
						return false, "risk_state_recovery_failed"
					}
				}
				lastUnix := e.lastCycleCompletedAtUnix.Load()
				if lastUnix > 0 {
					stallLimit := 2*time.Hour + 20*time.Minute
					if time.Since(time.Unix(lastUnix, 0).UTC()) > stallLimit {
						return false, "cycle_stalled"
					}
				}
				return true, ""
			},
			DashboardPIN:      cfg.DashboardPIN,
			TrustProxyHeaders: cfg.TrustProxyHeaders,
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

	return webServer
}

func (e *BotEngine) shutdownGracefully(workerCancel context.CancelFunc, webServer *web.Server, wg *sync.WaitGroup) {
	slog.Info("shutdown signal received, initiating graceful termination...")
	e.shuttingDown.Store(true)
	if e.actorBroker != nil {
		e.actorBroker.MarkShuttingDown()
	}
	if e.liveBroker != nil {
		e.liveBroker.MarkShuttingDown()
	}

	// Tunggu siklus evaluasi yang sedang berjalan selesai sebelum membatalkan pending entry dan mematikan User Data Stream.
	e.evalWg.Wait()

	if e.actorBroker != nil {
		cancelCtx, cancelPending := context.WithTimeout(context.Background(), 5*time.Second)
		e.actorBroker.CancelAllPendingEntries(cancelCtx)
		cancelPending()
	}
	if e.liveBroker != nil {
		cancelCtx, cancelPending := context.WithTimeout(context.Background(), 5*time.Second)
		e.liveBroker.CancelAllPendingEntries(cancelCtx)
		cancelPending()
	}

	workerCancel()

	if webServer != nil {
		shutdownCtx, cancelShutdown := context.WithTimeout(context.Background(), 3*time.Second)
		_ = webServer.Shutdown(shutdownCtx)
		cancelShutdown()
	}

	e.streamMu.Lock()
	if e.streamCancel != nil {
		e.streamCancel()
	}
	e.streamMu.Unlock()

	wg.Wait()
	e.streamWg.Wait()
	slog.Info("bot terminated gracefully")
}
