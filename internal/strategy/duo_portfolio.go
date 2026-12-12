package strategy

import (
	"fmt"
	"strings"

	"trml/internal/model"
)

// CompareDuoCandidates defines deterministic cycle-ranking order across Replay Backtest, DryRun, and Live:
// base sleeves (SLV2/SLV3/SLV4) before standby (SLV5), then higher Score first, then Symbol ascending, then StrategyID ascending.
func CompareDuoCandidates(a, b DuoCandidate) int {
	aStandby := IsSLV5Strategy(a.StrategyID)
	bStandby := IsSLV5Strategy(b.StrategyID)
	if aStandby != bStandby {
		if !aStandby {
			return -1
		}
		return 1
	}
	if a.Score != b.Score {
		if a.Score > b.Score {
			return -1
		}
		return 1
	}
	if a.Symbol != b.Symbol {
		return strings.Compare(a.Symbol, b.Symbol)
	}
	return strings.Compare(a.StrategyID, b.StrategyID)
}

// CheckCycleSlotLimits enforces per-cycle entry caps, global slot limits, directional slot caps,
// and per-symbol exclusivity identically across Replay Backtest, DryRun, and Live.
func CheckCycleSlotLimits(
	cand DuoCandidate,
	acceptedInCycle, maxEntriesPerCycle int,
	activeSlots, maxSlots int,
	activeLongSlots, activeShortSlots, maxDirectionalSlots int,
	symbolAlreadyActive bool,
) (allowed bool, reason, subReason string) {
	if maxSlots <= 0 {
		maxSlots = 6
	}
	if maxEntriesPerCycle > 0 && acceptedInCycle >= maxEntriesPerCycle {
		return false, "MAX_CYCLE_CAP_REACHED", fmt.Sprintf("CYCLE_%d_MAX_%d", acceptedInCycle, maxEntriesPerCycle)
	}
	if activeSlots >= maxSlots {
		return false, "MAX_SLOTS_REACHED", fmt.Sprintf("SLOTS_%d_MAX_%d", activeSlots, maxSlots)
	}
	if IsDirectionalSlotCapReached(cand.Side, activeLongSlots, activeShortSlots, maxDirectionalSlots) {
		sideUsed := activeShortSlots
		if cand.Side == model.SideLong {
			sideUsed = activeLongSlots
		}
		return false, "MAX_DIRECTIONAL_SLOTS_REACHED", fmt.Sprintf("%s_%d_MAX_%d", cand.Side, sideUsed, maxDirectionalSlots)
	}
	if symbolAlreadyActive {
		return false, "SYMBOL_ALREADY_ACTIVE", ""
	}
	return true, "", ""
}

// CheckStandbyOwnSlotLimit enforces StandbyMaxOwnSlots for SLV5 across Replay Backtest, DryRun, and Live.
func CheckStandbyOwnSlotLimit(cand DuoCandidate, activeStandbySlots int, cfg EvaluatorConfig) (allowed bool, reason, subReason string) {
	if IsSLV5Strategy(cand.StrategyID) && cfg.SLV5.StandbyMaxOwnSlots > 0 && activeStandbySlots >= cfg.SLV5.StandbyMaxOwnSlots {
		return false, "STANDBY_MAX_OWN_SLOTS_REACHED", fmt.Sprintf("SLV5_%d_MAX_%d", activeStandbySlots, cfg.SLV5.StandbyMaxOwnSlots)
	}
	return true, "", ""
}

// SleeveSlotFilter returns a predicate matching active positions/orders belonging to the same sleeve as strategyID.
func SleeveSlotFilter(strategyID string) func(string) bool {
	switch {
	case IsSLV2Strategy(strategyID):
		return IsSLV2Strategy
	case IsSLV3Strategy(strategyID):
		return IsSLV3Strategy
	case IsSLV4Strategy(strategyID):
		return IsSLV4Strategy
	case IsSLV5Strategy(strategyID):
		return IsSLV5Strategy
	default:
		norm := NormalizeStrategyID(strategyID)
		return func(id string) bool { return NormalizeStrategyID(id) == norm }
	}
}

// CheckSleeveOwnSlotLimit enforces optional per-sleeve MaxOwnSlots caps across Replay Backtest, DryRun, and Live.
func CheckSleeveOwnSlotLimit(cand DuoCandidate, activeOwnSlots int, cfg EvaluatorConfig) (allowed bool, reason, subReason string) {
	var maxOwn int
	switch {
	case IsSLV2Strategy(cand.StrategyID):
		maxOwn = cfg.SLV2.MaxOwnSlots
	case IsSLV3Strategy(cand.StrategyID):
		maxOwn = cfg.SLV3.MaxOwnSlots
	case IsSLV4Strategy(cand.StrategyID):
		maxOwn = cfg.SLV4.MaxOwnSlots
	case IsSLV5Strategy(cand.StrategyID):
		maxOwn = cfg.SLV5.MaxOwnSlots
	}
	if maxOwn > 0 && activeOwnSlots >= maxOwn {
		return false, "SLEEVE_MAX_OWN_SLOTS_REACHED", fmt.Sprintf("%s_%d_MAX_%d", NormalizeStrategyID(cand.StrategyID), activeOwnSlots, maxOwn)
	}
	return true, "", ""
}
