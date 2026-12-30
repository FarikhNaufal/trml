package metrics

import "trml/internal/backtest/simbroker"

// ExecutionAudit summarizes order-level execution fidelity, 1m sub-bar, and tick replay coverage.
type ExecutionAudit struct {
	simbroker.SimExecutionStats
	SubBarExecCount   int64 `json:"sub_bar_exec_count"`
	DelistForceClosed int64 `json:"delist_force_closed"`
	DataGapHoldBars   int64 `json:"data_gap_hold_bars"`
	TickExecBars      int64 `json:"tick_exec_bars,omitempty"`
	TickFallbackBars  int64 `json:"tick_fallback_bars,omitempty"`
}
