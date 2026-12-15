package analytics

import (
	"time"

	"trml/internal/model"
)

// DecisionEvent captures every candidate decision (approved or rejected) along with shadow-sizing state.
type DecisionEvent struct {
	DecisionID         int64
	BarCloseUTC        time.Time
	Symbol             string
	Side               model.Side
	StrategyID         string
	Stage              string // "STRATEGY", "PORTFOLIO", "SIZING", "BROKER", "SUBMITTED"
	Reason             string
	SubReason          string
	SignalClose        float64
	EstSLDistPct       float64
	ShadowSizingOK     bool
	ShadowSizingReason string
	ActiveSlots        int
}

// TradeMarkout captures signal slippage and directional post-entry markouts (in bps, positive = favorable) for one executed trade.
type TradeMarkout struct {
	Symbol              string
	StrategyID          string
	Side                model.Side
	EntryWasMaker       bool
	EntryTime           time.Time
	EntryPrice          float64
	SignalClose         float64
	SlippageVsSignalBps float64 // positive = worse fill than SignalClose; negative = better fill
	HasMarkout15m       bool
	Markout15mBps       float64
	HasMarkout1h        bool
	Markout1hBps        float64
	HasMarkout4h        bool
	Markout4hBps        float64
	HasMarkout24h       bool
	Markout24hBps       float64
	NetPnL              float64
	RMultiple           float64
}

// TradeMarkoutSummary aggregates execution markout and slippage telemetry per sleeve.
type TradeMarkoutSummary struct {
	StrategyID             string
	Count                  int
	MakerCount             int
	TakerCount             int
	SlippageCount          int
	AvgSlippageVsSignalBps float64
	Markout15mCount        int
	AvgMarkout15mBps       float64
	Markout1hCount         int
	AvgMarkout1hBps        float64
	Markout4hCount         int
	AvgMarkout4hBps        float64
	Markout24hCount        int
	AvgMarkout24hBps       float64
	TotalNetPnL            float64
	RCount                 int
	AvgR                   float64
}

// RejectionSummary aggregates rejected candidates and their causal post-decision markouts (+bps = moved in signal's favor).
type RejectionSummary struct {
	StrategyID       string
	Stage            string
	Reason           string
	ShadowSizingOK   bool
	Count            int
	AvgEstSLDistPct  float64
	Markout1hCount   int
	AvgMarkout1hBps  float64
	Markout4hCount   int
	AvgMarkout4hBps  float64
	Markout24hCount  int
	AvgMarkout24hBps float64
	PctPos4h         float64
}

// SLCapBandSummary isolates SL_DISTANCE_CAP_EXCEEDED candidates by sleeve and SL distance band (8-10%, 10-12%, >12%).
type SLCapBandSummary struct {
	StrategyID       string
	Band             string
	Count            int
	AvgEstSLDistPct  float64
	Markout4hCount   int
	AvgMarkout4hBps  float64
	Markout24hCount  int
	AvgMarkout24hBps float64
	PctPos24h        float64
}

// CapitalEfficiency summarizes slot utilization, margin efficiency, and competition frequency.
type CapitalEfficiency struct {
	TotalBars            int64
	SlotHoursUsed        float64
	MarginHoursUsed      float64
	AvgSlotsUsed         float64
	AvgMarginUtilPct     float64
	PctTimeEmpty         float64
	PctTimeSlotsFull     float64
	CompetitionCycles    int64
	TotalEvalCycles      int64
	CompetitionCyclesPct float64
	TotalNetPnL          float64
	NetPer1kSlotHours    float64
	NetPerMarginHour     float64
}

// Report bundles the finalized Stage-1/diagnostic analytics for a simulation window.
type Report struct {
	Decisions      []DecisionEvent
	TradeMarkouts  []TradeMarkout
	MarkoutSummary []TradeMarkoutSummary
	Rejections     []RejectionSummary
	SLCapBands     []SLCapBandSummary
	Efficiency     CapitalEfficiency
}
