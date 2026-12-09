package metrics

import "trml/internal/backtest/simbroker"

// ExecutionAudit summarizes order-level execution fidelity and 1m sub-bar coverage.
type ExecutionAudit struct {
	simbroker.SimExecutionStats
	SubBarExecCount   int64 `json:"sub_bar_exec_count"`
	DelistForceClosed int64 `json:"delist_force_closed"`
	DataGapHoldBars   int64 `json:"data_gap_hold_bars"`
}
