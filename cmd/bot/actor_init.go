package main

import (
	"context"
	"fmt"
	"log/slog"
	"time"

	"github.com/shopspring/decimal"
	"trml/internal/broker"
	"trml/internal/broker/posactor"
	"trml/internal/broker/protection"
	"trml/internal/model"
)

func (e *BotEngine) initActorDryRunBroker(ctx context.Context, allExitProfiles map[string]protection.StrategyExitProfile, nowUTC time.Time) {
	cfg := e.cfg
	repo := e.repo

	slog.Info("initializing Stage 5 Position Owner Actor (DRY-RUN via SimExchangeAdapter)")
	initialEquity := cfg.InitialEquity
	if initialEquity.LessThanOrEqual(decimal.Zero) {
		initialEquity = decimal.NewFromFloat(1000.0)
	}

	epochDay := nowUTC.Unix() / 86400
	startEq, realEq, breakerHit, found, errDaily := repo.GetDailyStateForMode(ctx, "DRY_RUN", epochDay)
	var errLatest error
	if errDaily == nil && found && startEq.GreaterThan(decimal.Zero) {
		if realEq.GreaterThan(decimal.Zero) {
			initialEquity = realEq
		}
		slog.Info("recovered daily state from database", "mode", "DRY_RUN", "startEquity", startEq, "realizedEquity", realEq, "breakerTripped", breakerHit)
	} else if errDaily == nil {
		var lastRealEq decimal.Decimal
		var latestFound bool
		_, lastRealEq, _, _, latestFound, errLatest = repo.GetLatestDailyStateForMode(ctx, "DRY_RUN")
		if errLatest == nil && latestFound && lastRealEq.GreaterThan(decimal.Zero) {
			initialEquity = lastRealEq
			slog.Info("recovered daily state from previous session", "mode", "DRY_RUN", "realizedEquity", lastRealEq)
		}
	}

	makerFee := cfg.MakerFeeRate.InexactFloat64()
	takerFee := cfg.TakerFeeRate.InexactFloat64()
	slip := cfg.SlippageRate.InexactFloat64()

	sim := posactor.NewSimExchangeAdapter(posactor.SimExchangeConfig{
		InitialBalance:   initialEquity,
		Leverage:         cfg.Leverage,
		MakerFeeRate:     makerFee,
		TakerFeeRate:     takerFee,
		SlippageRate:     slip,
		SLGapFillEnabled: cfg.SLGapFillEnabled,
		GetFilterFn: func(symbol string) (model.ExchangeFilter, bool) {
			e.filtersMu.RLock()
			defer e.filtersMu.RUnlock()
			f, ok := e.exchangeFilters[symbol]
			return f, ok
		},
		GetBestQuoteFn:    e.getBestQuote,
		GetFundingHoursFn: e.getFundingIntervalHours,
	})
	sim.SetNowFn(e.exchangeNow)

	store := posactor.NewSQLiteStateStore(repo, "DRY_RUN", true)

	// Hydrate persisted dry-run positions into SimExchangeAdapter before BootReconcile so
	// dry-run runs the EXACT SAME boot reconciliation path as live.
	storedPositions, loadErr := repo.GetAllDryRunPositions(ctx)
	if loadErr != nil {
		slog.Error("CRITICAL: failed to load dry-run open positions for actor boot; holding fail-closed", "err", loadErr)
	} else {
		for _, sp := range storedPositions {
			sim.SeedInitialPositionFull(posactor.ExchangePosition{
				Symbol:     sp.Symbol,
				Side:       model.Side(sp.Side),
				Qty:        sp.Qty,
				EntryPrice: sp.EntryPrice,
			}, sp.OpenedAt, sp.EntryFee, sp.FundingPaid.Neg(), sp.LastMarkPrice, sp.LastFundingEpoch)
			if sp.CurrentSLPrice.GreaterThan(decimal.Zero) {
				sim.SeedOpenStop(posactor.OpenStopInfo{
					Symbol:       sp.Symbol,
					Side:         model.OppositeSide(model.Side(sp.Side)),
					Qty:          sp.Qty,
					TriggerPrice: sp.CurrentSLPrice,
					ClientAlgoID: model.FormatClientID("ALGO_SL", sp.Symbol, sp.OpenedAt),
				})
			}
		}
	}

	act := posactor.NewActor(posactor.Config{
		Mode:                  "DRY_RUN",
		ConfigHash:            e.configHash,
		MaxSlots:              cfg.MaxSlots,
		AccountLeverage:       cfg.Leverage,
		MaxDailyDrawdownPct:   cfg.MaxDailyDrawdown,
		MaxWeeklyDrawdownPct:  cfg.MaxWeeklyDrawdown,
		MaxPeakDrawdownPct:    cfg.MaxPeakDrawdownPct,
		HardCaps:              e.buildHardRiskCaps(),
		LimitOrderTimeout:     cfg.LimitOrderTimeout,
		MaxHoldingDuration:    cfg.MaxHoldingDuration,
		StaleLossExitDuration: cfg.StaleLossExitDuration,
		MaxMarkStaleness:      cfg.MaxMarkStaleness,
		MakerFeeRate:          makerFee,
		TakerFeeRate:          takerFee,
		SlippageRate:          slip,
		EntryOrderType:        cfg.EntryOrderType,
		MaxEntryRepegAttempts: resolveBrokerRepegAttempts(cfg.EntryRepegMaxAttempts),
		MaxEntryRepegDriftPct: cfg.EntryRepegMaxDriftPct,
		TrailingEnabled:       cfg.TrailingEnabled,
		ChandelierTrailing:    cfg.ChandelierTrailing,
		TrailingActivateATR:   cfg.TrailingActivateATR,
		TrailingDistanceATR:   cfg.TrailingDistanceATR,
		MinBreakEvenOffsetPct: 0.0010,
		StrategyExitProfiles:  allExitProfiles,
		OrphanPolicy:          cfg.OrphanPositionPolicy,
		RequireBootReconcile:  true,
		InitialEquity:         initialEquity,
		NowFn:                 e.exchangeNow,
		GetExchangeFilterFn: func(symbol string) (model.ExchangeFilter, bool) {
			e.filtersMu.RLock()
			defer e.filtersMu.RUnlock()
			f, ok := e.exchangeFilters[symbol]
			return f, ok
		},
		GetBestQuoteFn:    e.getBestQuote,
		GetFundingHoursFn: e.getFundingIntervalHours,
		OnCooldownRecordedFn: func(symbol, strategyID string, closedAt time.Time, exitReason string) {
			e.recordSymbolExitForStrategy(symbol, strategyID, closedAt, exitReason)
		},
		OnTradeClosedFn: func(rec posactor.ClosedTradeEvent) {
			slog.Info("TRADE CLOSED (ACTOR DRY-RUN)", "symbol", rec.Symbol, "side", rec.Side, "strategyID", rec.StrategyID, "pnl", rec.NetPnL, "reason", rec.ExitReason)
		},
		OnPeakStateChangedFn: func(peakEquity decimal.Decimal, tripped bool) {
			if tripped {
				e.notifyAlertAsync("peak_breaker_hit_dryrun", "critical", "TRML peak drawdown kill-switch latched (DRY_RUN)",
					fmt.Sprintf("peakEquity=%s", peakEquity.StringFixed(2)))
			}
		},
		OnProtectionIncidentFn: func(symbol, reason string) {
			e.notifyAlertAsync("posactor_incident_dryrun_"+symbol, "critical", "TRML protection incident (DRY_RUN)",
				fmt.Sprintf("symbol=%s %s", symbol, reason))
		},
	}, sim, store)

	e.actorBroker = broker.NewActorBroker(act, sim, store)
	e.broker = e.actorBroker

	if errDaily != nil {
		e.latchRiskStateRecoveryFailure("dryrun_init_daily_state", errDaily)
	}
	if errLatest != nil {
		e.latchRiskStateRecoveryFailure("dryrun_init_latest_daily_state", errLatest)
	}
	if loadErr != nil {
		e.latchRiskStateRecoveryFailure("dryrun_boot_load_positions", loadErr)
	}
	e.restoreActorPeakState(ctx, "DRY_RUN")
	if err := e.actorBroker.BootReconcile(ctx); err != nil {
		slog.Error("actor dry-run boot reconcile failed", "err", err)
	}
}

func (e *BotEngine) initActorLiveBroker(allExitProfiles map[string]protection.StrategyExitProfile) {
	cfg := e.cfg
	repo := e.repo
	stateMode := e.storageMode()

	slog.Info("initializing Stage 5 Position Owner Actor (LIVE via BinanceExchangeAdapter)")
	adapter := posactor.NewBinanceExchangeAdapter(e.client)
	adapter.NowFn = e.exchangeNow
	store := posactor.NewSQLiteStateStore(repo, stateMode, false)

	act := posactor.NewActor(posactor.Config{
		Mode:                  stateMode,
		ConfigHash:            e.configHash,
		MaxSlots:              cfg.MaxSlots,
		AccountLeverage:       cfg.Leverage,
		MaxDailyDrawdownPct:   cfg.MaxDailyDrawdown,
		MaxWeeklyDrawdownPct:  cfg.MaxWeeklyDrawdown,
		MaxPeakDrawdownPct:    cfg.MaxPeakDrawdownPct,
		HardCaps:              e.buildHardRiskCaps(),
		MaxAccountStaleness:   cfg.MaxAccountStale,
		LimitOrderTimeout:     cfg.LimitOrderTimeout,
		MaxHoldingDuration:    cfg.MaxHoldingDuration,
		StaleLossExitDuration: cfg.StaleLossExitDuration,
		MaxMarkStaleness:      cfg.MaxMarkStaleness,
		MakerFeeRate:          cfg.MakerFeeRate.InexactFloat64(),
		TakerFeeRate:          cfg.TakerFeeRate.InexactFloat64(),
		SlippageRate:          cfg.SlippageRate.InexactFloat64(),
		EntryOrderType:        cfg.EntryOrderType,
		MaxEntryRepegAttempts: resolveBrokerRepegAttempts(cfg.EntryRepegMaxAttempts),
		MaxEntryRepegDriftPct: cfg.EntryRepegMaxDriftPct,
		TrailingEnabled:       cfg.TrailingEnabled,
		ChandelierTrailing:    cfg.ChandelierTrailing,
		TrailingActivateATR:   cfg.TrailingActivateATR,
		TrailingDistanceATR:   cfg.TrailingDistanceATR,
		MinBreakEvenOffsetPct: 0.0010,
		StrategyExitProfiles:  allExitProfiles,
		OrphanPolicy:          cfg.OrphanPositionPolicy,
		RequireBootReconcile:  true,
		NowFn:                 e.exchangeNow,
		GetExchangeFilterFn: func(symbol string) (model.ExchangeFilter, bool) {
			e.filtersMu.RLock()
			defer e.filtersMu.RUnlock()
			f, ok := e.exchangeFilters[symbol]
			return f, ok
		},
		GetBestQuoteFn:    e.getBestQuote,
		GetFundingHoursFn: e.getFundingIntervalHours,
		OnCooldownRecordedFn: func(symbol, strategyID string, closedAt time.Time, exitReason string) {
			e.recordSymbolExitForStrategy(symbol, strategyID, closedAt, exitReason)
		},
		OnTradeClosedFn: func(rec posactor.ClosedTradeEvent) {
			slog.Info("TRADE CLOSED (ACTOR LIVE)", "symbol", rec.Symbol, "side", rec.Side, "strategyID", rec.StrategyID, "pnl", rec.NetPnL, "reason", rec.ExitReason)
		},
		OnPeakStateChangedFn: func(peakEquity decimal.Decimal, tripped bool) {
			if tripped {
				e.notifyAlertAsync("peak_breaker_hit_live", "critical", "TRML peak drawdown kill-switch latched (LIVE)",
					fmt.Sprintf("mode=%s peakEquity=%s", stateMode, peakEquity.StringFixed(2)))
			}
		},
		OnProtectionIncidentFn: func(symbol, reason string) {
			e.notifyAlertAsync("posactor_incident_live_"+symbol, "critical", "TRML protection incident (LIVE)",
				fmt.Sprintf("mode=%s symbol=%s %s", stateMode, symbol, reason))
		},
	}, adapter, store)

	e.actorBroker = broker.NewActorBroker(act, nil, store)
	e.broker = e.actorBroker
}

func (e *BotEngine) buildHardRiskCaps() protection.HardRiskCaps {
	return protection.HardRiskCaps{
		MaxDirectionalHeatPct:      e.cfg.MaxDirectionalHeatPct,
		MaxTotalHeatPct:            e.cfg.MaxTotalHeatPct,
		MaxGrossNotionalMult:       e.cfg.MaxGrossNotionalEquityMult,
		MaxSingleOrderNotionalMult: e.cfg.MaxSingleOrderNotionalMult,
		MaxOrdersPerDay:            e.cfg.MaxOrdersPerDay,
	}
}

func (e *BotEngine) restoreActorPeakState(ctx context.Context, mode string) {
	if e.actorBroker == nil || e.repo == nil {
		return
	}
	if e.cfg.ResetPeakEquityOnBoot {
		e.actorBroker.ResetPeakState()
		if errReset := e.repo.ResetPeakStateForMode(ctx, mode); errReset != nil {
			slog.Warn("failed to reset peak drawdown kill-switch state", "mode", mode, "err", errReset)
		}
		return
	}
	if peakEq, peakHit, okState, errState := e.repo.GetPeakStateForMode(ctx, mode); errState != nil {
		e.latchRiskStateRecoveryFailure(mode+"_peak_state", errState)
	} else if okState {
		e.actorBroker.SetPeakState(peakEq, peakHit)
		if peakHit {
			slog.Warn("restored latched peak drawdown kill-switch from database", "mode", mode, "peakEquity", peakEq)
		}
	}
	if peakEq, okPeak, errPeak := e.repo.GetPeakEquityForMode(ctx, mode); errPeak != nil {
		e.latchRiskStateRecoveryFailure(mode+"_peak_equity", errPeak)
	} else if okPeak {
		e.actorBroker.SetPeakState(peakEq, e.actorBroker.GetRiskStateSnapshot().PeakBreakerTripped)
	}
}

func (e *BotEngine) reconcileActorLivePositionsAtBoot(ctx context.Context) {
	if e.actorBroker == nil {
		return
	}
	e.restoreActorPeakState(ctx, e.storageMode())
	if err := e.actorBroker.BootReconcile(ctx); err != nil {
		slog.Error("actor live boot reconciliation failed; holding entries fail-closed", "err", err)
	}
}
