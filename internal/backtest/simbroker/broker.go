package simbroker

import (
	"fmt"
	"math"
	"strings"
	"sync"
	"time"

	"github.com/shopspring/decimal"
	"trml/internal/backtest/data"
	"trml/internal/broker/protection"
	"trml/internal/model"
)

func isFinitePos(v float64) bool {
	return !math.IsNaN(v) && !math.IsInf(v, 0) && v > 0
}

func normalizeCloseTime(t time.Time) time.Time {
	if !t.IsZero() && t.UnixMilli()%1000 == 999 {
		return t.Add(time.Millisecond)
	}
	return t
}

func isMoreProtectiveSL(side model.Side, currentSL, candidateSL decimal.Decimal) bool {
	if candidateSL.LessThanOrEqual(decimal.Zero) {
		return false
	}
	if currentSL.LessThanOrEqual(decimal.Zero) {
		return true
	}
	if side == model.SideLong {
		return candidateSL.GreaterThan(currentSL)
	}
	return candidateSL.LessThan(currentSL)
}

func isSimSLAtOrBeyondBreakEven(side model.Side, entryPrice, slPrice decimal.Decimal) bool {
	if entryPrice.LessThanOrEqual(decimal.Zero) || slPrice.LessThanOrEqual(decimal.Zero) {
		return false
	}
	if side == model.SideLong {
		return slPrice.GreaterThanOrEqual(entryPrice)
	}
	return slPrice.LessThanOrEqual(entryPrice)
}

func (s *SimBroker) effectiveSlippageRate(c data.HistoricalCandle, includeLatency bool) decimal.Decimal {
	rate := s.Cfg.SlippageRate
	if rate.IsNegative() {
		rate = decimal.Zero
	}
	if s.Cfg.DynamicSlippageRangeMult > 0 && c.Open > 0 && c.High > c.Low {
		dyn := ((c.High - c.Low) / c.Open) * s.Cfg.DynamicSlippageRangeMult
		if s.Cfg.CandleDuration > 0 && !c.OpenTime.IsZero() && c.CloseTime.After(c.OpenTime) {
			barDur := normalizeCloseTime(c.CloseTime).Sub(c.OpenTime)
			if barDur > 0 && barDur*2 <= s.Cfg.CandleDuration {
				dyn *= math.Sqrt(float64(s.Cfg.CandleDuration) / float64(barDur))
			}
		}
		if dyn > 0.02 {
			dyn = 0.02
		}
		if dyn > 0 {
			rate = rate.Add(decimal.NewFromFloat(dyn))
		}
	}
	if includeLatency && s.Cfg.LatencyAdverseBps > 0 {
		rate = rate.Add(decimal.NewFromFloat(s.Cfg.LatencyAdverseBps / 10000.0))
	}
	return rate
}

type SimBroker struct {
	Mu                      sync.Mutex
	Cfg                     SimBrokerConfig
	SessionDayEpochUTC      int64
	SessionStartEquity      decimal.Decimal
	WeekStartEpochDayUTC    int64
	WeekStartEquityUSDT     decimal.Decimal
	RealizedEquityUSDT      decimal.Decimal
	PeakEffectiveEquityUSDT decimal.Decimal
	CircuitBreakerTripped   bool
	WeeklyBreakerTripped    bool
	PeakBreakerTripped      bool
	DailyOrdersEpochDay     int64
	DailyOrdersCount        int
	CurrentSimTime          time.Time

	PendingOrders   map[string]*SimPendingOrder // symbol -> pending
	OpenPositions   map[string]*SimPosition     // symbol -> open
	ClosedTrades    []SimTradeRecord
	EquityCurve     []EquityPoint
	Stats           SimExecutionStats
	ExchangeFilters map[string]model.ExchangeFilter
	tradeSeq        uint64
	activeBatchBuf  []data.HistoricalCandle
}

func NewSimBroker(cfg SimBrokerConfig) *SimBroker {
	if cfg.InitialEquityUSDT.LessThanOrEqual(decimal.Zero) {
		cfg.InitialEquityUSDT = decimal.NewFromFloat(1000.0)
	}
	if cfg.MaxSlots <= 0 {
		cfg.MaxSlots = 3
	}
	if cfg.MaxDailyDrawdownPct >= 0 {
		cfg.MaxDailyDrawdownPct = -0.03 // default -3% daily breaker
	}
	if !cfg.Unconstrained {
		cfg.MaxPeakDrawdownPct = protection.NormalizePeakDrawdownLimit(cfg.MaxPeakDrawdownPct)
		cfg.HardCaps = protection.NormalizeHardRiskCaps(cfg.HardCaps)
	}
	if !cfg.MakerFeeSet && cfg.MakerFeeRate.IsZero() {
		cfg.MakerFeeRate = decimal.NewFromFloat(0.0002) // 2.0 bps
	}
	if !cfg.TakerFeeSet && cfg.TakerFeeRate.IsZero() {
		cfg.TakerFeeRate = decimal.NewFromFloat(0.0005) // 5.0 bps
	}
	if !cfg.SlippageSet && cfg.SlippageRate.IsZero() {
		cfg.SlippageRate = decimal.NewFromFloat(0.0005) // 5.0 bps
	}
	if cfg.SignalDelayBars <= 0 {
		cfg.SignalDelayBars = 1
	}
	if cfg.LimitTimeoutBars <= 0 {
		cfg.LimitTimeoutBars = 1
	}
	if !cfg.PenetrationTicksSet && cfg.PenetrationTicks <= 0 {
		cfg.PenetrationTicks = 1
	}
	if cfg.PenetrationTicks < 0 {
		cfg.PenetrationTicks = 0
	}
	if cfg.CandleDuration <= 0 {
		cfg.CandleDuration = 5 * time.Minute
	}
	if cfg.MaxHoldingDuration <= 0 {
		cfg.MaxHoldingDuration = 4 * time.Hour
	}
	if cfg.PartialTP1Ratio <= 0 {
		cfg.PartialTP1Ratio = 0.50
	}

	return &SimBroker{
		Cfg:                     cfg,
		SessionStartEquity:      cfg.InitialEquityUSDT,
		RealizedEquityUSDT:      cfg.InitialEquityUSDT,
		PeakEffectiveEquityUSDT: cfg.InitialEquityUSDT,
		PendingOrders:           make(map[string]*SimPendingOrder),
		OpenPositions:           make(map[string]*SimPosition),
		ClosedTrades:            make([]SimTradeRecord, 0),
		EquityCurve:             make([]EquityPoint, 0, 256),
		ExchangeFilters:         make(map[string]model.ExchangeFilter),
	}
}

// SetExchangeFilter menyetel spesifikasi filter simbol bursa (tick size, min notional, dsb).
func (s *SimBroker) SetExchangeFilter(symbol string, filter model.ExchangeFilter) {
	s.Mu.Lock()
	defer s.Mu.Unlock()
	s.ExchangeFilters[symbol] = filter
}

func (s *SimBroker) GetExchangeFilter(symbol string) (model.ExchangeFilter, bool) {
	s.Mu.Lock()
	defer s.Mu.Unlock()
	f, ok := s.ExchangeFilters[symbol]
	if !ok {
		// Default fail-safe filter jika belum terdaftar
		return model.ExchangeFilter{
			TickSize:    decimal.NewFromFloat(0.01),
			StepSize:    decimal.NewFromFloat(0.1),
			MinNotional: decimal.NewFromFloat(5.0),
		}, true
	}
	return f, true
}

// ApplyFundingSettlement memproses pemotongan/penerimaan biaya pendanaan (funding rate)
// pada seluruh posisi terbuka untuk simbol tertentu sesuai formula resmi Binance Futures.
func (s *SimBroker) ApplyFundingSettlement(symbol string, markPrice decimal.Decimal, fundingRate decimal.Decimal) {
	s.Mu.Lock()
	defer s.Mu.Unlock()

	pos, hasPos := s.OpenPositions[symbol]
	if !hasPos || pos.Qty.LessThanOrEqual(decimal.Zero) {
		return
	}

	// Nilai nosional posisi = Qty * MarkPrice
	notional := pos.Qty.Mul(markPrice)
	fundingFee := notional.Mul(fundingRate)

	if pos.Side == model.SideLong {
		// Posisi LONG: bayar fee jika funding positif, terima fee jika funding negatif
		pos.FundingPaid = pos.FundingPaid.Add(fundingFee)
		s.RealizedEquityUSDT = s.RealizedEquityUSDT.Sub(fundingFee)
	} else {
		// Posisi SHORT: terima fee jika funding positif, bayar fee jika funding negatif
		pos.FundingPaid = pos.FundingPaid.Sub(fundingFee)
		s.RealizedEquityUSDT = s.RealizedEquityUSDT.Add(fundingFee)
	}
	s.Stats.FundingSettlements++
}

// SubmitLimitEntry menerima order intent dari Evaluator (Fase 1 Commit).
func (s *SimBroker) SubmitLimitEntry(intent model.OrderIntent) (bool, error) {
	s.Mu.Lock()
	defer s.Mu.Unlock()

	if s.CircuitBreakerTripped || s.isDailyDrawdownBreachedLocked() {
		return false, fmt.Errorf("daily circuit breaker active")
	}
	if s.WeeklyBreakerTripped || s.isWeeklyDrawdownBreachedLocked() {
		return false, fmt.Errorf("weekly circuit breaker active")
	}
	if !s.Cfg.Unconstrained && (s.PeakBreakerTripped || s.isPeakDrawdownBreachedLocked()) {
		return false, fmt.Errorf("peak drawdown kill-switch latched")
	}
	if s.calculateRealEffectiveEquityLocked().LessThanOrEqual(decimal.Zero) {
		return false, fmt.Errorf("account equity depleted")
	}
	if _, exists := s.OpenPositions[intent.Symbol]; exists {
		return false, fmt.Errorf("position already exists for symbol %s", intent.Symbol)
	}
	if _, exists := s.PendingOrders[intent.Symbol]; exists {
		return false, fmt.Errorf("pending order already exists for symbol %s", intent.Symbol)
	}

	activeCount := len(s.OpenPositions)
	for sym := range s.PendingOrders {
		if _, exists := s.OpenPositions[sym]; !exists {
			activeCount++
		}
	}
	if activeCount >= s.Cfg.MaxSlots {
		return false, fmt.Errorf("max slots (%d) occupied", s.Cfg.MaxSlots)
	}

	if !s.Cfg.Unconstrained {
		refTime := intent.CreatedAt
		if refTime.IsZero() {
			refTime = s.CurrentSimTime
		}
		capDec := protection.EvaluateEntryHardCaps(intent, s.buildExposureSnapshotLocked(refTime), s.Cfg.HardCaps)
		if !capDec.Allowed {
			return false, &protection.EntryHardCapError{Code: capDec.ReasonCode, Detail: capDec.Detail}
		}
	}

	timeoutDur := intent.LimitTTL
	if timeoutDur <= 0 {
		timeoutDur = s.Cfg.LimitOrderTimeout
	}
	if timeoutDur <= 0 {
		barDur := s.Cfg.CandleDuration
		if barDur <= 0 {
			barDur = 5 * time.Minute
		}
		timeoutDur = time.Duration(s.Cfg.LimitTimeoutBars) * barDur
	}
	timeout := intent.CreatedAt.Add(timeoutDur)
	s.PendingOrders[intent.Symbol] = &SimPendingOrder{
		Intent:         intent,
		OrigLimitPrice: intent.LimitPrice,
		PlacedTime:     intent.CreatedAt,
		TimeoutTime:    timeout,
	}
	s.Stats.Submitted++
	if !s.Cfg.Unconstrained {
		s.DailyOrdersCount++
	}

	return true, nil
}

func (s *SimBroker) exchangeFilterLocked(symbol string) model.ExchangeFilter {
	if filter, ok := s.ExchangeFilters[symbol]; ok {
		return filter
	}
	return model.ExchangeFilter{
		TickSize:    decimal.NewFromFloat(0.01),
		StepSize:    decimal.NewFromFloat(0.1),
		MinNotional: decimal.NewFromFloat(5.0),
	}
}

func (s *SimBroker) pendingSignalReady(pending *SimPendingOrder, openTime time.Time) bool {
	if pending == nil {
		return false
	}
	barDur := s.Cfg.CandleDuration
	if barDur <= 0 {
		barDur = 5 * time.Minute
	}
	var delayDur time.Duration
	if s.Cfg.SignalDelayBars > 1 {
		delayDur = time.Duration(s.Cfg.SignalDelayBars-1) * barDur
	}
	return !openTime.Before(pending.PlacedTime.Add(delayDur))
}

func (s *SimBroker) effectivePendingOrderType(pending *SimPendingOrder) string {
	if s.Cfg.ForceMarketEntry {
		return "MARKET"
	}
	if pending != nil && pending.Intent.EntryOrderType != "" {
		return pending.Intent.EntryOrderType
	}
	return s.Cfg.EntryOrderType
}

// ProcessCandle memproses 1 candlestick historis untuk evaluasi fill order dan exit ladder.
func (s *SimBroker) ProcessCandle(c data.HistoricalCandle, barIndex int64) {
	s.ProcessCandleBatch([]data.HistoricalCandle{c}, barIndex)
}

// HasAnyActiveOrderOrPosition reports whether at least one position or pending order exists.
func (s *SimBroker) HasAnyActiveOrderOrPosition() bool {
	s.Mu.Lock()
	active := len(s.OpenPositions) > 0 || len(s.PendingOrders) > 0
	s.Mu.Unlock()
	return active
}

// EnsureEquityCapacity pre-allocates EquityCurve backing capacity once to avoid repeated slice growths.
func (s *SimBroker) EnsureEquityCapacity(n int) {
	if n <= 0 {
		return
	}
	s.Mu.Lock()
	if n > cap(s.EquityCurve) {
		buf := make([]EquityPoint, len(s.EquityCurve), n)
		copy(buf, s.EquityCurve)
		s.EquityCurve = buf
	}
	s.Mu.Unlock()
}

// ProcessCandleBatch memproses seluruh candle pada timestamp yang sama secara kausal dalam 4 fase
// (Open snapshot -> Open actions -> Intrabar fills/exits -> Close mark & breaker)
// sehingga penutupan simbol lain yang belum terjadi tidak memengaruhi ekuitas/breaker simbol pada bar yang sama.
func (s *SimBroker) ProcessCandleBatch(candles []data.HistoricalCandle, barIndex int64) {
	hasValid := false
	var openTime, batchCloseTime time.Time
	for i := range candles {
		c := &candles[i]
		if !isFinitePos(c.Open) || !isFinitePos(c.High) || !isFinitePos(c.Low) || !isFinitePos(c.Close) {
			continue
		}
		if !hasValid {
			hasValid = true
			openTime = c.OpenTime
			batchCloseTime = normalizeCloseTime(c.CloseTime)
		} else if ct := normalizeCloseTime(c.CloseTime); ct.After(batchCloseTime) {
			batchCloseTime = ct
		}
	}
	if !hasValid {
		return
	}

	s.Mu.Lock()
	defer s.Mu.Unlock()

	s.CurrentSimTime = batchCloseTime

	// Fast path when flat: still run UTC day/week rollover and breaker checks, skipping all per-symbol work.
	if len(s.OpenPositions) == 0 && len(s.PendingOrders) == 0 {
		_ = s.processBatchOpenPhaseLocked(nil, openTime)
		s.processBatchClosePhaseLocked(nil, barIndex)
		return
	}

	// Filter strictly to valid candles belonging to active positions or pending orders using reusable scratch buffer.
	active := s.activeBatchBuf[:0]
	for i := range candles {
		c := candles[i]
		if !isFinitePos(c.Open) || !isFinitePos(c.High) || !isFinitePos(c.Low) || !isFinitePos(c.Close) {
			continue
		}
		_, hasPos := s.OpenPositions[c.Symbol]
		_, hasPend := s.PendingOrders[c.Symbol]
		if !hasPos && !hasPend {
			continue
		}
		active = append(active, c)
	}

	// Fase 1: Snapshot harga pembukaan (Open) semua simbol aktif, rollover UTC, dan pemeriksaan breaker di Open.
	openSizingEq := s.processBatchOpenPhaseLocked(active, openTime)

	// Fase 2: Aksi di pembukaan bar (MARKET entry, validasi/timeout pembukaan LIMIT, scheduled Open exit).
	for _, c := range active {
		s.processCandleOpenSymbolLocked(c, barIndex, openSizingEq)
	}

	// Fase 3: Eksekusi intrabar (LIMIT fills, pergerakan ekstrem Low/High, serta SL / Partial TP1 / Full TP).
	intrabarSizingEq := s.calculateEffectiveEquityLocked()
	for _, c := range active {
		_ = s.processCandleIntrabarSymbolLocked(c, barIndex, intrabarSizingEq)
	}

	// Fase 4: Penutupan bar serentak (Close MTM seluruh simbol aktif + Unified Protection + Time-Stops + Breaker Close).
	s.processBatchClosePhaseLocked(active, barIndex)

	clear(active)
	s.activeBatchBuf = active[:0]
}

func (s *SimBroker) processBatchOpenPhaseLocked(valid []data.HistoricalCandle, openTime time.Time) decimal.Decimal {
	for _, c := range valid {
		if pos, ok := s.OpenPositions[c.Symbol]; ok && pos.Qty.GreaterThan(decimal.Zero) {
			pos.LastClosePrice = decimal.NewFromFloat(c.Open)
		}
	}
	epochDay := openTime.UTC().Unix() / 86400
	if s.SessionDayEpochUTC != epochDay || s.SessionStartEquity.LessThanOrEqual(decimal.Zero) {
		s.SessionDayEpochUTC = epochDay
		s.SessionStartEquity = s.calculateRealEffectiveEquityLocked()
		s.CircuitBreakerTripped = false
	}
	weekStartDay := protection.UTCWeekStartEpochDay(openTime)
	if s.WeekStartEpochDayUTC != weekStartDay || s.WeekStartEquityUSDT.LessThanOrEqual(decimal.Zero) {
		s.WeekStartEpochDayUTC = weekStartDay
		s.WeekStartEquityUSDT = s.calculateRealEffectiveEquityLocked()
		s.WeeklyBreakerTripped = false
	}
	daily := s.isDailyDrawdownBreachedLocked()
	weekly := s.isWeeklyDrawdownBreachedLocked()
	peak := !s.Cfg.Unconstrained && s.isPeakDrawdownBreachedLocked()
	if daily || weekly || peak {
		s.PendingOrders = make(map[string]*SimPendingOrder)
	}
	return s.calculateEffectiveEquityLocked()
}

func (s *SimBroker) processCandleOpenSymbolLocked(c data.HistoricalCandle, barIndex int64, openSizingEq decimal.Decimal) {
	filter := s.exchangeFilterLocked(c.Symbol)
	openDec := decimal.NewFromFloat(c.Open)

	if pending, exists := s.PendingOrders[c.Symbol]; exists && s.pendingSignalReady(pending, c.OpenTime) {
		orderType := s.effectivePendingOrderType(pending)
		if strings.EqualFold(orderType, "MARKET") {
			fillPrice := openDec
			slipRate := s.effectiveSlippageRate(c, true)
			if slipRate.GreaterThan(decimal.Zero) {
				if pending.Intent.Side == model.SideLong {
					fillPrice = openDec.Mul(decimal.NewFromFloat(1.0).Add(slipRate))
				} else {
					fillPrice = openDec.Mul(decimal.NewFromFloat(1.0).Sub(slipRate))
				}
			}
			if filter.TickSize.GreaterThan(decimal.Zero) {
				if q, qErr := model.QuantizePrice(fillPrice, filter.TickSize, pending.Intent.Side == model.SideLong); qErr == nil && q.GreaterThan(decimal.Zero) {
					fillPrice = q
				}
			}
			takerFee := fillPrice.Mul(pending.Intent.Qty).Mul(s.Cfg.TakerFeeRate)
			s.RealizedEquityUSDT = s.RealizedEquityUSDT.Sub(takerFee)

			pos := s.newSimPositionLocked(c, pending, fillPrice, takerFee, false, barIndex, openSizingEq)
			pos.LastClosePrice = openDec
			s.OpenPositions[c.Symbol] = pos
			delete(s.PendingOrders, c.Symbol)
			s.Stats.Filled++
			s.Stats.MarketFilled++
		} else {
			shouldEvalFill := true
			if !pending.TimeoutTime.IsZero() && !c.OpenTime.Before(pending.TimeoutTime) {
				delete(s.PendingOrders, c.Symbol)
				s.Stats.TimedOut++
				shouldEvalFill = false
			}
			if shouldEvalFill && !pending.GTXValidated && openDec.GreaterThan(decimal.Zero) {
				gappedThrough := (pending.Intent.Side == model.SideLong && openDec.LessThan(pending.Intent.LimitPrice)) ||
					(pending.Intent.Side == model.SideShort && openDec.GreaterThan(pending.Intent.LimitPrice))
				if gappedThrough {
					openBidF, openAskF := syntheticBarOpenBBO(pending.Intent.Side, openDec, filter.TickSize)
					if protection.WouldCrossMakerBook(pending.Intent.Side, pending.Intent.LimitPrice, openBidF, openAskF) {
						maxRepegs, maxDrift := resolveSimRepegSettings(s.Cfg.MaxEntryRepegAttempts, s.Cfg.MaxEntryRepegDriftPct)
						if pending.RepegAttempts < maxRepegs {
							if repegged, okRepeg, _ := protection.RepegLimitEntryIntent(
								pending.Intent, pending.OrigLimitPrice, openBidF, openAskF, filter, maxDrift,
							); okRepeg {
								pending.Intent = repegged
								pending.RepegAttempts++
								pending.GTXValidated = true
								s.Stats.Repegged++
							} else {
								delete(s.PendingOrders, c.Symbol)
								s.Stats.RepegAborted++
							}
						} else {
							delete(s.PendingOrders, c.Symbol)
							s.Stats.RepegAborted++
						}
					} else {
						pending.GTXValidated = true
					}
				} else {
					pending.GTXValidated = true
				}
			}
		}
	}

	if pos, hasPos := s.OpenPositions[c.Symbol]; hasPos && pos.Qty.GreaterThan(decimal.Zero) &&
		pos.ScheduledExitReason != "" && barIndex > pos.OpenBarIndex {
		slBreachedAtOpen := !pos.CurrentSLPrice.IsZero() &&
			((pos.Side == model.SideLong && openDec.LessThanOrEqual(pos.CurrentSLPrice)) ||
				(pos.Side == model.SideShort && openDec.GreaterThanOrEqual(pos.CurrentSLPrice)))
		if !slBreachedAtOpen {
			exitPrice := openDec
			exitSlip := s.effectiveSlippageRate(c, true)
			if exitSlip.GreaterThan(decimal.Zero) {
				if pos.Side == model.SideLong {
					exitPrice = exitPrice.Mul(decimal.NewFromFloat(1.0).Sub(exitSlip))
				} else {
					exitPrice = exitPrice.Mul(decimal.NewFromFloat(1.0).Add(exitSlip))
				}
			}
			if filter.TickSize.GreaterThan(decimal.Zero) {
				if q, qErr := model.QuantizePrice(exitPrice, filter.TickSize, pos.Side == model.SideShort); qErr == nil && q.GreaterThan(decimal.Zero) {
					exitPrice = q
				}
			}
			s.recordClosedTradeLocked(pos, pos.Qty, exitPrice, pos.ScheduledExitReason, c.OpenTime, int(barIndex-pos.OpenBarIndex))
			delete(s.OpenPositions, c.Symbol)
		}
	}
}

func (s *SimBroker) processCandleIntrabarSymbolLocked(c data.HistoricalCandle, barIndex int64, intrabarSizingEq decimal.Decimal) bool {
	limitFilled := false
	evalCloseTime := normalizeCloseTime(c.CloseTime)
	filter := s.exchangeFilterLocked(c.Symbol)
	lowDec := decimal.NewFromFloat(c.Low)
	highDec := decimal.NewFromFloat(c.High)

	if pending, exists := s.PendingOrders[c.Symbol]; exists && s.pendingSignalReady(pending, c.OpenTime) &&
		!strings.EqualFold(s.effectivePendingOrderType(pending), "MARKET") {
		penTick := filter.TickSize.Mul(decimal.NewFromInt(int64(s.Cfg.PenetrationTicks)))
		if penTick.IsZero() && s.Cfg.PenetrationTicks > 0 {
			penTick = decimal.NewFromFloat(0.01)
		}

		filled := false
		limitP := pending.Intent.LimitPrice
		reqPen := penTick
		if s.Cfg.LimitMinPenetrationBps > 0 && limitP.GreaterThan(decimal.Zero) {
			bpsPen := limitP.Mul(decimal.NewFromFloat(s.Cfg.LimitMinPenetrationBps / 10000.0))
			if bpsPen.GreaterThan(reqPen) {
				reqPen = bpsPen
			}
		}
		if pending.Intent.Side == model.SideLong {
			if lowDec.LessThanOrEqual(limitP.Sub(reqPen)) {
				filled = true
			}
		} else {
			if highDec.GreaterThanOrEqual(limitP.Add(reqPen)) {
				filled = true
			}
		}

		if filled && s.Cfg.LimitMinVolumeThroughMult > 0 {
			limitPF, _ := limitP.Float64()
			orderNotional := pending.Intent.Qty.Mul(limitP).InexactFloat64()
			barRange := c.High - c.Low
			penDepth := 0.0
			if pending.Intent.Side == model.SideLong {
				penDepth = limitPF - c.Low
			} else {
				penDepth = c.High - limitPF
			}
			barQuoteVol := c.QuoteVolume
			if barQuoteVol <= 0 && c.Volume > 0 {
				barQuoteVol = c.Volume * c.Close
			}
			estVolThrough := 0.0
			if barRange > 0 && penDepth > 0 && barQuoteVol > 0 {
				frac := math.Min(1.0, penDepth/barRange)
				estVolThrough = barQuoteVol * frac
			}
			if estVolThrough < orderNotional*s.Cfg.LimitMinVolumeThroughMult {
				filled = false
				s.Stats.LimitVolRejected++
			}
		}

		if filled {
			fillPrice := limitP
			makerFee := fillPrice.Mul(pending.Intent.Qty).Mul(s.Cfg.MakerFeeRate)
			s.RealizedEquityUSDT = s.RealizedEquityUSDT.Sub(makerFee)

			pos := s.newSimPositionLocked(c, pending, fillPrice, makerFee, true, barIndex, intrabarSizingEq)
			pos.LastClosePrice = decimal.NewFromFloat(c.Open)
			s.OpenPositions[c.Symbol] = pos
			delete(s.PendingOrders, c.Symbol)
			s.Stats.Filled++
			limitFilled = true
		} else if !evalCloseTime.Before(pending.TimeoutTime) {
			delete(s.PendingOrders, c.Symbol)
			s.Stats.TimedOut++
		}
	}

	pos, hasPos := s.OpenPositions[c.Symbol]
	if !hasPos || pos.Qty.LessThanOrEqual(decimal.Zero) {
		return limitFilled
	}

	worstPrice := lowDec
	if pos.Side == model.SideShort {
		worstPrice = highDec
	}
	if pos.LastWorstBarIdx != barIndex || pos.LastWorstPrice.LessThanOrEqual(decimal.Zero) {
		pos.LastWorstBarIdx = barIndex
		pos.LastWorstPrice = worstPrice
	} else if (pos.Side == model.SideLong && worstPrice.LessThan(pos.LastWorstPrice)) ||
		(pos.Side == model.SideShort && worstPrice.GreaterThan(pos.LastWorstPrice)) {
		pos.LastWorstPrice = worstPrice
	}

	// Update Peak Price dan MAE/MFE (jangan pakai wick menguntungkan penuh pada bar LIMIT entry terisi)
	ePriceF, _ := pos.EntryPrice.Float64()
	if pos.Side == model.SideLong {
		favRef := c.High
		if limitFilled {
			favRef = c.Close
		}
		if favRef > ePriceF {
			favPct := ((favRef - ePriceF) / ePriceF) * 100.0
			if favPct > pos.MaxMFE {
				pos.MaxMFE = favPct
			}
		}
		if c.Low < ePriceF {
			advPct := ((ePriceF - c.Low) / ePriceF) * 100.0
			if advPct > pos.MaxMAE {
				pos.MaxMAE = advPct
			}
		}
		favDec := decimal.NewFromFloat(favRef)
		if favDec.GreaterThan(pos.PeakPrice) {
			pos.PeakPrice = favDec
		}
	} else {
		favRef := c.Low
		if limitFilled {
			favRef = c.Close
		}
		if favRef < ePriceF {
			favPct := ((ePriceF - favRef) / ePriceF) * 100.0
			if favPct > pos.MaxMFE {
				pos.MaxMFE = favPct
			}
		}
		if c.High > ePriceF {
			advPct := ((c.High - ePriceF) / ePriceF) * 100.0
			if advPct > pos.MaxMAE {
				pos.MaxMAE = advPct
			}
		}
		favDec := decimal.NewFromFloat(favRef)
		if pos.PeakPrice.IsZero() || favDec.LessThan(pos.PeakPrice) {
			pos.PeakPrice = favDec
		}
	}

	slTouched := false
	tp1Touched := false
	tpFullTouched := false
	if pos.Side == model.SideLong {
		if !pos.CurrentSLPrice.IsZero() && lowDec.LessThanOrEqual(pos.CurrentSLPrice) {
			slTouched = true
		}
		if !limitFilled && !pos.IsTP1Hit && !pos.TP1Price.IsZero() && highDec.GreaterThanOrEqual(pos.TP1Price) {
			tp1Touched = true
		}
		if !limitFilled && !pos.TPPrice.IsZero() && highDec.GreaterThanOrEqual(pos.TPPrice) {
			tpFullTouched = true
		}
	} else {
		if !pos.CurrentSLPrice.IsZero() && highDec.GreaterThanOrEqual(pos.CurrentSLPrice) {
			slTouched = true
		}
		if !limitFilled && !pos.IsTP1Hit && !pos.TP1Price.IsZero() && lowDec.LessThanOrEqual(pos.TP1Price) {
			tp1Touched = true
		}
		if !limitFilled && !pos.TPPrice.IsZero() && lowDec.LessThanOrEqual(pos.TPPrice) {
			tpFullTouched = true
		}
	}

	// [PESSIMISTIC INTRABAR CONFLICT]
	if slTouched && (tp1Touched || tpFullTouched) && s.Cfg.IntrabarConflictSLFirst {
		s.Stats.SLFirstConflicts++
		tp1Touched = false
		tpFullTouched = false
	}

	// A. Eksekusi Stop Loss
	if slTouched {
		exitPrice := pos.CurrentSLPrice
		exitSlip := s.effectiveSlippageRate(c, true)
		if s.Cfg.SLGapFillEnabled {
			openDec := decimal.NewFromFloat(c.Open)
			if pos.Side == model.SideLong {
				if openDec.LessThan(exitPrice) {
					exitPrice = openDec
				}
				if exitSlip.GreaterThan(decimal.Zero) {
					exitPrice = exitPrice.Mul(decimal.NewFromFloat(1.0).Sub(exitSlip))
				}
			} else {
				if openDec.GreaterThan(exitPrice) {
					exitPrice = openDec
				}
				if exitSlip.GreaterThan(decimal.Zero) {
					exitPrice = exitPrice.Mul(decimal.NewFromFloat(1.0).Add(exitSlip))
				}
			}
		} else if exitSlip.GreaterThan(decimal.Zero) {
			if pos.Side == model.SideLong {
				exitPrice = exitPrice.Mul(decimal.NewFromFloat(1.0).Sub(exitSlip))
			} else {
				exitPrice = exitPrice.Mul(decimal.NewFromFloat(1.0).Add(exitSlip))
			}
		}

		exitReason := "STOP_LOSS"
		switch pos.ProtectionTier {
		case 3:
			if isSimSLAtOrBeyondBreakEven(pos.Side, pos.EntryPrice, pos.CurrentSLPrice) {
				exitReason = "TRAILING_STOP"
			}
		case 2:
			exitReason = "PROFIT_LOCK"
		case 1:
			exitReason = "BREAK_EVEN"
		}

		s.recordClosedTradeLocked(pos, pos.Qty, exitPrice, exitReason, c.CloseTime, int(barIndex-pos.OpenBarIndex))
		delete(s.OpenPositions, c.Symbol)
		return limitFilled
	}

	// B. Eksekusi Partial TP1 (Scale-Out + Pindahkan SL ke BE)
	protCfg := s.toProtectionConfigFor(pos.StrategyID)
	if tp1Touched && protCfg.PartialTPEnabled && !pos.IsTP1Hit {
		splitPlan := protection.PlanPartialTP1Split(pos.InitialQty, pos.Qty, decimal.Zero, pos.TP1Price, s.Cfg.PartialTP1Ratio, filter)
		if splitPlan.SplitPossible {
			s.recordClosedTradeLocked(pos, splitPlan.CloseQty, pos.TP1Price, "PARTIAL_TAKE_PROFIT", c.CloseTime, int(barIndex-pos.OpenBarIndex))
			pos.Qty = splitPlan.RemainingQty
			pos.IsTP1Hit = true

			beSL := protection.CalculateBreakEvenSL(pos.toSnapshot(filter.TickSize), protCfg)
			if isMoreProtectiveSL(pos.Side, pos.CurrentSLPrice, beSL) {
				pos.CurrentSLPrice = beSL
			}
			if pos.ProtectionTier < 1 {
				pos.ProtectionTier = 1
			}
		} else {
			s.Stats.UnsplittableTP1++
			pos.IsTP1Hit = true
			beSL := protection.CalculateBreakEvenSL(pos.toSnapshot(filter.TickSize), protCfg)
			if isMoreProtectiveSL(pos.Side, pos.CurrentSLPrice, beSL) {
				pos.CurrentSLPrice = beSL
			}
			if pos.ProtectionTier < 1 {
				pos.ProtectionTier = 1
			}
		}
	}

	// C. Eksekusi Full Take Profit
	if tpFullTouched && (!protCfg.TrailingEnabled || !pos.IsTP1Hit) {
		s.recordClosedTradeLocked(pos, pos.Qty, pos.TPPrice, "TAKE_PROFIT", c.CloseTime, int(barIndex-pos.OpenBarIndex))
		delete(s.OpenPositions, c.Symbol)
		return limitFilled
	}
	return limitFilled
}

func (s *SimBroker) processBatchClosePhaseLocked(valid []data.HistoricalCandle, barIndex int64) {
	for _, c := range valid {
		pos, hasPos := s.OpenPositions[c.Symbol]
		if !hasPos || pos.Qty.LessThanOrEqual(decimal.Zero) {
			continue
		}
		evalCloseTime := normalizeCloseTime(c.CloseTime)
		pos.LastClosePrice = decimal.NewFromFloat(c.Close)
		filter := s.exchangeFilterLocked(c.Symbol)
		protCfg := s.toProtectionConfigFor(pos.StrategyID)

		// D. Unified Position Protection Engine
		protDec := protection.EvaluatePositionProtection(pos.toSnapshot(filter.TickSize), decimal.NewFromFloat(c.Close), protCfg)
		if protDec.ShouldUpdate {
			pos.CurrentSLPrice = protDec.NewSLPrice
			if int(protDec.NewTier) > pos.ProtectionTier {
				pos.ProtectionTier = int(protDec.NewTier)
			}
		}

		// D2. Underwater Stale-Loss Time-Cut
		closeDec := decimal.NewFromFloat(c.Close)
		staleDur := protection.ResolveStaleLossExitDuration(s.Cfg.StaleLossExitDuration, s.Cfg.StrategyExitProfiles, pos.StrategyID)
		if protection.ShouldTriggerStaleLossExit(pos.Side, pos.EntryPrice, closeDec, pos.OpenTime, evalCloseTime, staleDur) {
			exitPrice := closeDec
			exitSlip := s.effectiveSlippageRate(c, true)
			if exitSlip.GreaterThan(decimal.Zero) {
				if pos.Side == model.SideLong {
					exitPrice = exitPrice.Mul(decimal.NewFromFloat(1.0).Sub(exitSlip))
				} else {
					exitPrice = exitPrice.Mul(decimal.NewFromFloat(1.0).Add(exitSlip))
				}
			}
			s.recordClosedTradeLocked(pos, pos.Qty, exitPrice, "TIME_STOP_STALE_LOSS", c.CloseTime, int(barIndex-pos.OpenBarIndex))
			delete(s.OpenPositions, c.Symbol)
			continue
		}

		// E. Time-Stop Holding Timeout
		maxHoldDur := protection.ResolveMaxHoldingDuration(s.Cfg.MaxHoldingDuration, s.Cfg.StrategyExitProfiles, pos.StrategyID)
		if protection.ShouldTriggerMaxHoldingExit(pos.OpenTime, evalCloseTime, maxHoldDur) {
			exitPrice := closeDec
			exitSlip := s.effectiveSlippageRate(c, true)
			if exitSlip.GreaterThan(decimal.Zero) {
				if pos.Side == model.SideLong {
					exitPrice = exitPrice.Mul(decimal.NewFromFloat(1.0).Sub(exitSlip))
				} else {
					exitPrice = exitPrice.Mul(decimal.NewFromFloat(1.0).Add(exitSlip))
				}
			}
			s.recordClosedTradeLocked(pos, pos.Qty, exitPrice, "TIME_STOP_MAX_HOLDING", c.CloseTime, int(barIndex-pos.OpenBarIndex))
			delete(s.OpenPositions, c.Symbol)
		}
	}

	daily := s.isDailyDrawdownBreachedLocked()
	weekly := s.isWeeklyDrawdownBreachedLocked()
	peak := !s.Cfg.Unconstrained && s.isPeakDrawdownBreachedLocked()
	if daily || weekly || peak {
		s.PendingOrders = make(map[string]*SimPendingOrder)
	}
}

// SimOpenPositionSnapshot exposes immutable open-position metadata for strategy bar management.
type SimOpenPositionSnapshot struct {
	Symbol              string
	Side                model.Side
	OpenBarIndex        int64
	ScheduledExitReason string
	CurrentSLPrice      decimal.Decimal
	LastClosePrice      decimal.Decimal
}

// GetOpenPositionsByStrategy returns open positions belonging to matchFn in deterministic symbol-agnostic slice form.
func (s *SimBroker) GetOpenPositionsByStrategy(matchFn func(string) bool) []SimOpenPositionSnapshot {
	s.Mu.Lock()
	defer s.Mu.Unlock()
	var out []SimOpenPositionSnapshot
	for _, pos := range s.OpenPositions {
		if pos != nil && (matchFn == nil || matchFn(pos.StrategyID)) {
			out = append(out, SimOpenPositionSnapshot{
				Symbol:              pos.Symbol,
				Side:                pos.Side,
				OpenBarIndex:        pos.OpenBarIndex,
				ScheduledExitReason: pos.ScheduledExitReason,
				CurrentSLPrice:      pos.CurrentSLPrice,
				LastClosePrice:      pos.LastClosePrice,
			})
		}
	}
	return out
}

// ScheduleStrategyExit schedules a causal next-bar-open market exit if pos matches matchFn and opened prior to barIndex.
func (s *SimBroker) ScheduleStrategyExit(sym string, matchFn func(string) bool, reason string, barIndex int64) bool {
	s.Mu.Lock()
	defer s.Mu.Unlock()
	pos, ok := s.OpenPositions[sym]
	if !ok || pos == nil || (matchFn != nil && !matchFn(pos.StrategyID)) || pos.OpenBarIndex >= barIndex || pos.ScheduledExitReason != "" {
		return false
	}
	pos.ScheduledExitReason = reason
	return true
}

// UpdateMonotonicTrailingSL monotonically tightens an open position's SL, quantized and guarded against immediate fill/crossing.
func (s *SimBroker) UpdateMonotonicTrailingSL(sym string, matchFn func(string) bool, candSL decimal.Decimal, barIndex int64) bool {
	s.Mu.Lock()
	defer s.Mu.Unlock()
	pos, ok := s.OpenPositions[sym]
	if !ok || pos == nil || (matchFn != nil && !matchFn(pos.StrategyID)) || pos.OpenBarIndex >= barIndex || candSL.LessThanOrEqual(decimal.Zero) {
		return false
	}
	filter, hasFilter := s.ExchangeFilters[sym]
	if !hasFilter {
		filter = model.ExchangeFilter{TickSize: decimal.NewFromFloat(0.01)}
	}
	qSL := candSL
	if filter.TickSize.GreaterThan(decimal.Zero) {
		q, err := model.QuantizePrice(candSL, filter.TickSize, pos.Side == model.SideShort)
		if err != nil || !q.GreaterThan(decimal.Zero) {
			return false
		}
		qSL = q
	}
	if pos.Side == model.SideLong {
		if !qSL.GreaterThan(pos.CurrentSLPrice) {
			return false
		}
		if pos.LastClosePrice.GreaterThan(decimal.Zero) && !qSL.LessThan(pos.LastClosePrice) {
			return false
		}
	} else {
		if !pos.CurrentSLPrice.IsZero() && !qSL.LessThan(pos.CurrentSLPrice) {
			return false
		}
		if pos.LastClosePrice.GreaterThan(decimal.Zero) && !qSL.GreaterThan(pos.LastClosePrice) {
			return false
		}
	}
	pos.CurrentSLPrice = qSL
	if isSimSLAtOrBeyondBreakEven(pos.Side, pos.EntryPrice, qSL) {
		pos.ProtectionTier = 3
	}
	return true
}

func (s *SimBroker) recordClosedTradeLocked(
	pos *SimPosition,
	qty, exitPrice decimal.Decimal,
	reason string,
	closedAt time.Time,
	holdingBars int,
) {
	var grossPnL decimal.Decimal
	if pos.Side == model.SideLong {
		grossPnL = exitPrice.Sub(pos.EntryPrice).Mul(qty)
	} else {
		grossPnL = pos.EntryPrice.Sub(exitPrice).Mul(qty)
	}

	var exitFee decimal.Decimal
	if reason == "PARTIAL_TAKE_PROFIT" {
		exitFee = exitPrice.Mul(qty).Mul(s.Cfg.MakerFeeRate)
	} else {
		exitFee = exitPrice.Mul(qty).Mul(s.Cfg.TakerFeeRate)
	}
	entryFeeRate := s.Cfg.MakerFeeRate
	if !pos.EntryWasMaker {
		entryFeeRate = s.Cfg.TakerFeeRate
	}
	entryFeeLeg := pos.EntryPrice.Mul(qty).Mul(entryFeeRate)
	totalFee := entryFeeLeg.Add(exitFee)

	// Proporsi funding yang diatribusikan ke trade leg ini menggunakan sisa lot sebelum penutupan (pos.Qty)
	// agar pos.InitialQty tetap utuh sebagai referensi ukuran entry awal.
	var fundingLeg decimal.Decimal
	if pos.Qty.GreaterThan(decimal.Zero) {
		ratio := qty.Div(pos.Qty)
		fundingLeg = pos.FundingPaid.Mul(ratio)
	}
	pos.FundingPaid = pos.FundingPaid.Sub(fundingLeg)

	// Net PnL = Gross PnL - Trading Fees - Funding Paid (+ Funding Received jika negatif)
	netPnL := grossPnL.Sub(totalFee).Sub(fundingLeg)

	// RealizedEquityUSDT sudah dipotong entryFee dan funding secara real-time saat kejadian.
	// Saat exit, kita membukukan grossPnL dikurangi exitFee ke RealizedEquityUSDT.
	s.RealizedEquityUSDT = s.RealizedEquityUSDT.Add(grossPnL.Sub(exitFee))

	entryMode := "CLEAN_LIMIT"
	if !pos.EntryWasMaker {
		entryMode = "MARKET"
	} else if pos.RepegCount > 0 {
		entryMode = "GTX_REPEG"
	}

	stratID := strings.TrimSpace(pos.StrategyID)
	if stratID == "" {
		stratID = "UNKNOWN"
	}

	s.tradeSeq++
	tradeID := fmt.Sprintf("SIM_%s_%d_%d", pos.Symbol, closedAt.UnixNano(), s.tradeSeq)
	sigT := pos.SignalTime
	if sigT.IsZero() {
		sigT = pos.OpenTime
	}
	tradeKey := fmt.Sprintf("%s|%s|%s|%s", pos.Symbol, pos.Side, stratID, sigT.UTC().Format(time.RFC3339))
	rec := SimTradeRecord{
		ID:                    tradeID,
		TradeKey:              tradeKey,
		Symbol:                pos.Symbol,
		Side:                  pos.Side,
		StrategyID:            stratID,
		SignalTime:            pos.SignalTime,
		EntryTime:             pos.OpenTime,
		ExitTime:              closedAt,
		EntryPrice:            pos.EntryPrice,
		ExitPrice:             exitPrice,
		Qty:                   qty,
		InitialQty:            pos.InitialQty,
		SLPrice:               pos.InitialSLPrice,
		TPPrice:               pos.TPPrice,
		TP1Price:              pos.TP1Price,
		GrossPnL:              grossPnL,
		NetPnL:                netPnL,
		FeeTotal:              totalFee,
		FundingTotal:          fundingLeg,
		ExitReason:            reason,
		MAE:                   pos.MaxMAE,
		MFE:                   pos.MaxMFE,
		HoldingBars:           holdingBars,
		SignalAuditID:         pos.SignalAuditID,
		ATRAtEntry:            pos.ATRAtEntry,
		RepegCount:            pos.RepegCount,
		EntrySizingEquityUSDT: pos.EntrySizingEquityUSDT,
		EntryWasMaker:         pos.EntryWasMaker,
		EntryMode:             entryMode,
		SubReason:             pos.SubReason,
		EntryFundingRate:      pos.EntryFundingRate,
		ConfigHash:            s.Cfg.ConfigHash,
	}

	s.ClosedTrades = append(s.ClosedTrades, rec)
}

func (s *SimBroker) calculateRealEffectiveEquityLocked() decimal.Decimal {
	unrealized := decimal.Zero
	for _, pos := range s.OpenPositions {
		mark := pos.LastClosePrice
		if mark.IsZero() {
			mark = pos.EntryPrice
		}
		if mark.GreaterThan(decimal.Zero) {
			if pos.Side == model.SideLong {
				unrealized = unrealized.Add(mark.Sub(pos.EntryPrice).Mul(pos.Qty))
			} else {
				unrealized = unrealized.Add(pos.EntryPrice.Sub(mark).Mul(pos.Qty))
			}
		}
	}
	return s.RealizedEquityUSDT.Add(unrealized)
}

func (s *SimBroker) calculateEffectiveEquityLocked() decimal.Decimal {
	realEff := s.calculateRealEffectiveEquityLocked()
	// Mode fixed: cap sizing di InitialEquityUSDT saat profit, namun tetap perkecil sizing bila equity sedang drawdown.
	if !s.Cfg.EquityModeCompounding && s.Cfg.InitialEquityUSDT.GreaterThan(decimal.Zero) {
		return decimal.Min(s.Cfg.InitialEquityUSDT, realEff)
	}
	return realEff
}

func (s *SimBroker) isDailyDrawdownBreachedLocked() bool {
	if s.CircuitBreakerTripped {
		return true
	}
	if s.SessionStartEquity.LessThanOrEqual(decimal.Zero) {
		return false
	}
	effEquity := s.calculateRealEffectiveEquityLocked()
	ddDec := effEquity.Sub(s.SessionStartEquity).Div(s.SessionStartEquity)
	ddFloat, _ := ddDec.Float64()
	if ddFloat <= s.Cfg.MaxDailyDrawdownPct {
		s.CircuitBreakerTripped = true
		return true
	}
	return false
}

func (s *SimBroker) isWeeklyDrawdownBreachedLocked() bool {
	breached, _ := protection.EvaluateWeeklyDrawdownBreach(
		s.WeeklyBreakerTripped,
		s.WeekStartEquityUSDT,
		s.calculateRealEffectiveEquityLocked(),
		s.Cfg.MaxWeeklyDrawdownPct,
	)
	if breached {
		s.WeeklyBreakerTripped = true
	}
	return breached
}

func (s *SimBroker) isPeakDrawdownBreachedLocked() bool {
	eff := s.calculateRealEffectiveEquityLocked()
	newPeak, ddNonNeg := protection.UpdatePeakAndDrawdownPct(s.PeakEffectiveEquityUSDT, eff)
	s.PeakEffectiveEquityUSDT = newPeak
	if s.PeakBreakerTripped {
		return true
	}
	if s.Cfg.Unconstrained || s.Cfg.MaxPeakDrawdownPct >= 0 || newPeak.LessThanOrEqual(decimal.Zero) {
		return false
	}
	if -ddNonNeg <= s.Cfg.MaxPeakDrawdownPct {
		s.PeakBreakerTripped = true
		return true
	}
	return false
}

func (s *SimBroker) buildExposureSnapshotLocked(now time.Time) protection.ExposureSnapshot {
	epochDay := now.UTC().Unix() / 86400
	if epochDay != s.DailyOrdersEpochDay {
		s.DailyOrdersEpochDay = epochDay
		s.DailyOrdersCount = 0
	}
	existing := make([]protection.PositionExposure, 0, len(s.OpenPositions)+len(s.PendingOrders))
	for _, pos := range s.OpenPositions {
		if pos == nil || pos.Qty.LessThanOrEqual(decimal.Zero) {
			continue
		}
		existing = append(existing, protection.PositionExposure{
			Side:       pos.Side,
			Qty:        pos.Qty,
			EntryPrice: pos.EntryPrice,
			SLPrice:    pos.CurrentSLPrice,
			IsOpen:     true,
		})
	}
	for _, ord := range s.PendingOrders {
		if ord == nil {
			continue
		}
		existing = append(existing, protection.PositionExposure{
			Side:           ord.Intent.Side,
			Qty:            ord.Intent.Qty,
			EntryPrice:     ord.Intent.LimitPrice,
			SLPrice:        ord.Intent.SLPrice,
			IsOpen:         false,
			EntryOrderType: s.effectivePendingOrderType(ord),
		})
	}
	return protection.ExposureSnapshot{
		HeatEquityUSDT:       s.RealizedEquityUSDT,
		NotionalEquityUSDT:   s.calculateRealEffectiveEquityLocked(),
		MakerFeeRate:         s.Cfg.MakerFeeRate,
		TakerFeeRate:         s.Cfg.TakerFeeRate,
		SlippageRate:         s.Cfg.SlippageRate,
		Existing:             existing,
		DailyOrdersSubmitted: s.DailyOrdersCount,
	}
}

// ExecutionBroker Interface Implementation:
func (s *SimBroker) GetEffectiveTotalEquityUSDT() decimal.Decimal {
	s.Mu.Lock()
	defer s.Mu.Unlock()
	return s.calculateEffectiveEquityLocked()
}

// GetSizingEquityUSDT returns the equity basis used for position sizing (downside-capped initial equity in fixed mode).
func (s *SimBroker) GetSizingEquityUSDT() decimal.Decimal {
	return s.GetEffectiveTotalEquityUSDT()
}

func (s *SimBroker) GetAvailableBalanceUSDT() decimal.Decimal {
	s.Mu.Lock()
	defer s.Mu.Unlock()
	usedMargin := decimal.Zero
	lev := decimal.NewFromFloat(s.Cfg.AccountLeverage)
	if lev.LessThanOrEqual(decimal.Zero) {
		lev = decimal.NewFromFloat(8.0)
	}

	for _, pos := range s.OpenPositions {
		notional := pos.EntryPrice.Mul(pos.Qty)
		usedMargin = usedMargin.Add(notional.Div(lev))
	}
	for _, ord := range s.PendingOrders {
		notional := ord.Intent.LimitPrice.Mul(ord.Intent.Qty)
		usedMargin = usedMargin.Add(notional.Div(lev))
	}

	realEff := s.calculateRealEffectiveEquityLocked()
	if realEff.LessThanOrEqual(decimal.Zero) {
		return decimal.Zero
	}
	eff := decimal.Min(s.calculateEffectiveEquityLocked(), realEff)
	avail := eff.Sub(usedMargin)
	if avail.LessThan(decimal.Zero) {
		return decimal.Zero
	}
	return avail
}

func (s *SimBroker) GetDailyTotalDrawdownPct() float64 {
	s.Mu.Lock()
	defer s.Mu.Unlock()
	if s.SessionStartEquity.LessThanOrEqual(decimal.Zero) {
		return 0.0
	}
	eff := s.calculateRealEffectiveEquityLocked()
	ddDec := eff.Sub(s.SessionStartEquity).Div(s.SessionStartEquity)
	ddFloat, _ := ddDec.Float64()
	return ddFloat
}

func (s *SimBroker) IsCircuitBreakerTripped() bool {
	s.Mu.Lock()
	defer s.Mu.Unlock()
	daily := s.isDailyDrawdownBreachedLocked()
	weekly := s.isWeeklyDrawdownBreachedLocked()
	peak := !s.Cfg.Unconstrained && s.isPeakDrawdownBreachedLocked()
	return daily || weekly || peak
}

// GetWeeklyTotalDrawdownPct returns current equity return fraction vs Monday 00:00 UTC baseline.
func (s *SimBroker) GetWeeklyTotalDrawdownPct() float64 {
	s.Mu.Lock()
	defer s.Mu.Unlock()
	if s.WeekStartEquityUSDT.LessThanOrEqual(decimal.Zero) {
		return 0.0
	}
	_, ddFrac := protection.EvaluateWeeklyDrawdownBreach(false, s.WeekStartEquityUSDT, s.calculateRealEffectiveEquityLocked(), -1.0)
	return ddFrac
}

// GetActiveSideSlotCount counts unique active symbols (open positions + non-overlapping pending orders) on `side`.
func (s *SimBroker) GetActiveSideSlotCount(side model.Side) int {
	s.Mu.Lock()
	defer s.Mu.Unlock()
	symbols := make(map[string]struct{})
	for sym, pos := range s.OpenPositions {
		if pos != nil && pos.Side == side {
			symbols[sym] = struct{}{}
		}
	}
	for sym, ord := range s.PendingOrders {
		if _, hasOpen := s.OpenPositions[sym]; hasOpen {
			continue
		}
		if ord != nil && ord.Intent.Side == side {
			symbols[sym] = struct{}{}
		}
	}
	return len(symbols)
}

func (s *SimBroker) GetActiveSlotCount() int {
	s.Mu.Lock()
	defer s.Mu.Unlock()
	symbols := make(map[string]struct{})
	for sym := range s.OpenPositions {
		symbols[sym] = struct{}{}
	}
	for sym := range s.PendingOrders {
		symbols[sym] = struct{}{}
	}
	return len(symbols)
}

// GetActiveSlotCountByFilter counts unique active symbols whose StrategyID satisfies match.
func (s *SimBroker) GetActiveSlotCountByFilter(match func(strategyID string) bool) int {
	if match == nil {
		return s.GetActiveSlotCount()
	}
	s.Mu.Lock()
	defer s.Mu.Unlock()
	symbols := make(map[string]struct{})
	for sym, pos := range s.OpenPositions {
		sid := strings.TrimSpace(pos.StrategyID)
		if sid == "" {
			sid = "UNKNOWN"
		}
		if match(sid) {
			symbols[sym] = struct{}{}
		}
	}
	for sym, ord := range s.PendingOrders {
		if _, hasOpen := s.OpenPositions[sym]; hasOpen {
			continue
		}
		sid := strings.TrimSpace(ord.Intent.StrategyID)
		if sid == "" {
			sid = "UNKNOWN"
		}
		if match(sid) {
			symbols[sym] = struct{}{}
		}
	}
	return len(symbols)
}

func (s *SimBroker) HasActiveOrderOrPosition(symbol string) bool {
	s.Mu.Lock()
	defer s.Mu.Unlock()
	if _, exists := s.OpenPositions[symbol]; exists {
		return true
	}
	if _, exists := s.PendingOrders[symbol]; exists {
		return true
	}
	return false
}

func (s *SimBroker) CheckTimeouts(now time.Time) {}

func (s *SimBroker) OnRealtimeTick(symbol string, bestBid, bestAsk, markPrice, tradePrice, tradeQty float64, isBuyerMaker bool, now time.Time) {
}

func (s *SimBroker) Close() {}

func (s *SimBroker) toProtectionConfigFor(strategyID string) protection.ProtectionConfig {
	return protection.ResolveProtectionConfig(s.toProtectionConfig(), s.Cfg.StrategyExitProfiles, strings.TrimSpace(strategyID))
}

func (s *SimBroker) toProtectionConfig() protection.ProtectionConfig {
	t1Long := s.Cfg.Tier1BETriggerLongATR
	if t1Long <= 0 {
		t1Long = 0.70
	}
	t1Short := s.Cfg.Tier1BETriggerShortATR
	if t1Short <= 0 {
		t1Short = 0.90
	}
	return protection.ProtectionConfig{
		Tier1BEEnabled:           s.Cfg.Tier1BEEnabled,
		Tier1BETriggerLongATR:    t1Long,
		Tier1BETriggerShortATR:   t1Short,
		Tier2ProfitLockEnabled:   s.Cfg.Tier2ProfitLockEnabled,
		Tier2ProfitLockATR:       s.Cfg.Tier2ProfitLockATR,
		Tier2ProfitLockOffsetATR: s.Cfg.Tier2ProfitLockOffsetATR,
		TrailingEnabled:          s.Cfg.TrailingEnabled,
		ChandelierTrailing:       s.Cfg.ChandelierTrailing,
		TrailingActivateATR:      s.Cfg.TrailingActivateATR,
		TrailingDistanceATR:      s.Cfg.TrailingDistanceATR,
		PartialTPEnabled:         s.Cfg.PartialTPEnabled,
		MinBreakEvenOffsetPct:    s.Cfg.MinBreakEvenOffsetPct,
		RunnerBECushionATR:       s.Cfg.RunnerBECushionATR,
		TakerFeeRate:             s.Cfg.TakerFeeRate,
		SlippageRate:             s.Cfg.SlippageRate,
	}
}

func (s *SimBroker) newSimPositionLocked(
	c data.HistoricalCandle,
	pending *SimPendingOrder,
	fillPrice, entryFee decimal.Decimal,
	wasMaker bool,
	barIndex int64,
	sizingEquityUSDT decimal.Decimal,
) *SimPosition {
	stratID := strings.TrimSpace(pending.Intent.StrategyID)
	if stratID == "" {
		stratID = "UNKNOWN"
	}
	return &SimPosition{
		Symbol:                c.Symbol,
		Side:                  pending.Intent.Side,
		StrategyID:            stratID,
		SignalTime:            pending.PlacedTime,
		Qty:                   pending.Intent.Qty,
		InitialQty:            pending.Intent.Qty,
		EntryPrice:            fillPrice,
		EntryFee:              entryFee,
		EntryWasMaker:         wasMaker,
		CurrentSLPrice:        pending.Intent.SLPrice,
		InitialSLPrice:        pending.Intent.SLPrice,
		TPPrice:               pending.Intent.TPPrice,
		TP1Price:              pending.Intent.TP1Price,
		IsTP1Hit:              false,
		ATRAtEntry:            pending.Intent.ATRAtEntry,
		PeakPrice:             fillPrice,
		OpenTime:              c.OpenTime,
		OpenBarIndex:          barIndex,
		SignalAuditID:         pending.Intent.SignalAuditID,
		LastClosePrice:        decimal.NewFromFloat(c.Close),
		RepegCount:            pending.RepegAttempts,
		SubReason:             pending.Intent.SubReason,
		EntryFundingRate:      pending.Intent.EntryFundingRate,
		EntrySizingEquityUSDT: sizingEquityUSDT,
	}
}

func resolveSimRepegSettings(maxAttempts int, maxDriftPct float64) (int, float64) {
	if maxAttempts <= 0 {
		if maxDriftPct <= 0 {
			maxDriftPct = protection.DefaultMaxEntryRepegDriftPct
		}
		return 0, maxDriftPct
	}
	return protection.ResolveEntryRepegSettings(maxAttempts, maxDriftPct)
}

func syntheticBarOpenBBO(side model.Side, openDec, tick decimal.Decimal) (float64, float64) {
	spreadStep := tick
	if spreadStep.LessThanOrEqual(decimal.Zero) {
		spreadStep = openDec.Mul(decimal.NewFromFloat(0.0001))
	}
	var bidDec, askDec decimal.Decimal
	if side == model.SideLong {
		askDec = openDec
		bidDec = openDec.Sub(spreadStep)
		if bidDec.LessThanOrEqual(decimal.Zero) {
			bidDec = openDec
		}
	} else {
		bidDec = openDec
		askDec = openDec.Add(spreadStep)
	}
	bidF, _ := bidDec.Float64()
	askF, _ := askDec.Float64()
	return bidF, askF
}

func (pos *SimPosition) toSnapshot(tickSize decimal.Decimal) protection.PositionSnapshot {
	return protection.PositionSnapshot{
		Symbol:         pos.Symbol,
		Side:           pos.Side,
		EntryPrice:     pos.EntryPrice,
		CurrentSLPrice: pos.CurrentSLPrice,
		InitialSLPrice: pos.InitialSLPrice,
		PeakPrice:      pos.PeakPrice,
		ATRAtEntry:     pos.ATRAtEntry,
		ProtectionTier: protection.ProtectionTier(pos.ProtectionTier),
		IsTP1Hit:       pos.IsTP1Hit,
		TickSize:       tickSize,
	}
}
