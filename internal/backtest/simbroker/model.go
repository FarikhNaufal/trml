package simbroker

import (
	"time"

	"github.com/shopspring/decimal"
	"trml/internal/broker/protection"
	"trml/internal/model"
)

type SimBrokerConfig struct {
	InitialEquityUSDT         decimal.Decimal
	MaxSlots                  int
	MaxDailyDrawdownPct       float64
	MaxWeeklyDrawdownPct      float64
	MaxPeakDrawdownPct        float64
	HardCaps                  protection.HardRiskCaps
	Unconstrained             bool
	ConfigHash                string
	AccountLeverage           float64
	EntryOrderType            string          // "LIMIT" or "MARKET"
	MakerFeeRate              decimal.Decimal // default 0.0002 (2.0 bps)
	TakerFeeRate              decimal.Decimal // default 0.0005 (5.0 bps)
	SlippageRate              decimal.Decimal // default 0.0005 (5.0 bps pada market SL/exit)
	MakerFeeSet               bool            // true allows explicit 0 MakerFeeRate
	TakerFeeSet               bool            // true allows explicit 0 TakerFeeRate
	SlippageSet               bool            // true allows explicit 0 SlippageRate
	PenetrationTicksSet       bool            // true allows explicit 0 PenetrationTicks
	CandleDuration            time.Duration   // bar duration fallback for LimitTimeoutBars (default 15m)
	SLGapFillEnabled          bool            // false: nominal SL, true: candle open gap fill
	SignalDelayBars           int             // delay bar sebelum limit entry aktif (default 1)
	LimitTimeoutBars          int             // fallback batas bar bila LimitOrderTimeout <= 0 (default 1)
	LimitOrderTimeout         time.Duration   // presisi detik timeout limit entry (misal 150s, selaras Live/DryRun)
	MaxEntryRepegAttempts     int             // batas GTX Repeg pada pembukaan bar (default 0 untuk backtest murni atau 3 dari env)
	MaxEntryRepegDriftPct     float64         // batas drift max repeg (default 0.0005)
	PenetrationTicks          int             // syarat tembus tick agar limit order terisi (default 1)
	ForceMarketEntry          bool            // paksa semua entry menjadi MARKET order (zero-limit-illusion stress)
	LimitMinPenetrationBps    float64         // penetrasi minimum berbasis bps di atas/bawah limit price (0 = nonaktif)
	LimitMinVolumeThroughMult float64         // proxy likuiditas antrean limit: est. quote volume tembus >= N * orderNotional
	DynamicSlippageRangeMult  float64         // komponen slippage dinamis proporsional range candle: (H-L)/O * mult
	LatencyAdverseBps         float64         // drift latensi pengajuan/eksekusi order (bps) pada market entry & exit
	IntrabarConflictSLFirst   bool            // pesimistis default: jika SL dan TP tersentuh di bar yg sama, SL kena duluan
	PartialTPEnabled          bool            // default true
	PartialTP1Ratio           float64         // default 0.50
	PartialTP1ATRMult         float64         // default 1.00
	Tier1BEEnabled            bool            // default true
	Tier1BETriggerLongATR     float64         // default 0.70
	Tier1BETriggerShortATR    float64         // default 0.90
	MinBreakEvenOffsetPct     float64         // default 0.0010
	RunnerBECushionATR        float64         // default 0.0
	Tier2ProfitLockEnabled    bool            // default false
	Tier2ProfitLockATR        float64         // default 1.55 (atau 1.80)
	Tier2ProfitLockOffsetATR  float64         // default 0.75 (atau 0.90)
	TrailingEnabled           bool            // default true
	ChandelierTrailing        bool
	TrailingActivateATR       float64                                   // default 1.10
	TrailingDistanceATR       float64                                   // default 0.55
	MaxHoldingDuration        time.Duration                             // default 4 hours
	StaleLossExitDuration     time.Duration                             // optional early exit for trades still underwater after duration
	EquityModeCompounding     bool                                      // true: compounding, false: fixed start equity
	StrategyExitProfiles      map[string]protection.StrategyExitProfile // optional per-StrategyID exit overrides

	// Microstructure tick-level replay settings (inactive when TickExecutionEnabled == false).
	TickExecutionEnabled  bool
	OrderLatencyMs        int64   // default 100ms when TickExecutionEnabled && <= 0
	CancelLatencyMs       int64   // default 100ms when TickExecutionEnabled && <= 0
	QueuePositionInitMult float64 // default 1.0 when TickExecutionEnabled && <= 0
	AllowPartialFills     bool
	TickSLSlippageBps     float64 // default 2.0 bps extra impact on STOP_MARKET tick fills
}

// SimExecutionStats records execution microstructure telemetry across a backtest run.
type SimExecutionStats struct {
	Submitted             int `json:"submitted"`
	Filled                int `json:"filled"`
	MarketFilled          int `json:"market_filled"`
	TimedOut              int `json:"timed_out"`
	LimitVolRejected      int `json:"limit_vol_rejected"`
	Repegged              int `json:"repegged"`
	RepegAborted          int `json:"repeg_aborted"`
	UnsplittableTP1       int `json:"unsplittable_tp1"`
	SLFirstConflicts      int `json:"sl_first_conflicts"`
	DelistSettled         int `json:"delist_settled"`
	FundingSettlements    int `json:"funding_settlements"`
	LiquidatedCount       int `json:"liquidated_count"`
	TickExecBars          int `json:"tick_exec_bars,omitempty"`
	TickFallbackBars      int `json:"tick_fallback_bars,omitempty"`
	TickPartialFills      int `json:"tick_partial_fills,omitempty"`
	TickQueueDepleted     int `json:"tick_queue_depleted,omitempty"`
	TickPriceThroughFills int `json:"tick_price_through_fills,omitempty"`
	TickGTXRejected       int `json:"tick_gtx_rejected,omitempty"`
}

type SimTradeRecord struct {
	ID                    string          `json:"id"`
	TradeKey              string          `json:"trade_key,omitempty"`
	Symbol                string          `json:"symbol"`
	Side                  model.Side      `json:"side"`
	StrategyID            string          `json:"strategy_id,omitempty"`
	SignalTime            time.Time       `json:"signal_time,omitempty"`
	EntryTime             time.Time       `json:"entry_time"`
	ExitTime              time.Time       `json:"exit_time"`
	EntryPrice            decimal.Decimal `json:"entry_price"`
	ExitPrice             decimal.Decimal `json:"exit_price"`
	Qty                   decimal.Decimal `json:"qty"`
	InitialQty            decimal.Decimal `json:"initial_qty"`
	SLPrice               decimal.Decimal `json:"sl_price"`
	TPPrice               decimal.Decimal `json:"tp_price"`
	TP1Price              decimal.Decimal `json:"tp1_price"`
	GrossPnL              decimal.Decimal `json:"gross_pnl"`
	NetPnL                decimal.Decimal `json:"net_pnl"`
	FeeTotal              decimal.Decimal `json:"fee_total"`
	FundingTotal          decimal.Decimal `json:"funding_total"`
	SlippageTotal         decimal.Decimal `json:"slippage_total"`
	ExitReason            string          `json:"exit_reason"`
	MAE                   float64         `json:"mae"`
	MFE                   float64         `json:"mfe"`
	HoldingBars           int             `json:"holding_bars"`
	SignalAuditID         int64           `json:"signal_audit_id"`
	ATRAtEntry            decimal.Decimal `json:"atr_at_entry"`
	RepegCount            int             `json:"repeg_count"`
	EntryWasMaker         bool            `json:"entry_was_maker"`
	EntryMode             string          `json:"entry_mode,omitempty"`
	SubReason             string          `json:"sub_reason,omitempty"`
	EntryFundingRate      float64         `json:"entry_funding_rate,omitempty"`
	EntrySizingEquityUSDT decimal.Decimal `json:"entry_sizing_equity_usdt,omitempty"`
	ConfigHash            string          `json:"config_hash,omitempty"`
}

type SimPendingOrder struct {
	Intent           model.OrderIntent
	OrigLimitPrice   decimal.Decimal
	PlacedBar        int64
	PlacedTime       time.Time
	TimeoutTime      time.Time
	RepegAttempts    int
	GTXValidated     bool
	ActiveAtMs       int64
	QueueAheadQty    decimal.Decimal
	QueueInitialized bool
	FilledQty        decimal.Decimal
	FilledNotional   decimal.Decimal
}

type SimPosition struct {
	Symbol                string
	Side                  model.Side
	StrategyID            string
	Qty                   decimal.Decimal
	InitialQty            decimal.Decimal
	EntryPrice            decimal.Decimal
	EntryFee              decimal.Decimal
	EntryWasMaker         bool
	FundingPaid           decimal.Decimal
	CurrentSLPrice        decimal.Decimal
	InitialSLPrice        decimal.Decimal
	TPPrice               decimal.Decimal
	TP1Price              decimal.Decimal
	ScheduledExitReason   string
	IsTP1Hit              bool
	ATRAtEntry            decimal.Decimal
	PeakPrice             decimal.Decimal
	SignalTime            time.Time
	OpenTime              time.Time
	OpenBarIndex          int64
	MaxMAE                float64
	MaxMFE                float64
	SignalAuditID         int64
	ProtectionTier        int
	LastClosePrice        decimal.Decimal
	LastWorstPrice        decimal.Decimal
	LastWorstBarIdx       int64
	RepegCount            int
	SubReason             string
	EntryFundingRate      float64
	EntrySizingEquityUSDT decimal.Decimal
}
