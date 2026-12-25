package strategy

import (
	"fmt"
	"strings"
	"time"

	"trml/internal/model"
)

// PortfolioGateInput captures the point-in-time cycle and portfolio state checked by EvaluatePortfolioCandidateGate.
type PortfolioGateInput struct {
	Now                 time.Time
	AcceptedInCycle     int
	ActiveSlots         int
	ActiveLongSlots     int
	ActiveShortSlots    int
	HasActiveOwnSlots   bool
	ActiveOwnSlots      int
	SymbolAlreadyActive bool
}

// EvaluatePortfolioCandidateGate enforces companion CORE reserves, per-sleeve MaxOwnSlots caps,
// and cycle/portfolio slot limits in canonical deterministic order identically across Live, DryRun, and Replay.
func EvaluatePortfolioCandidateGate(cand DuoCandidate, in PortfolioGateInput, cfg EvaluatorConfig) (allowed bool, reason, subReason string) {
	if in.HasActiveOwnSlots {
		if okSleeveOwn, ownReason, ownSub := CheckSleeveOwnSlotLimit(cand, in.ActiveOwnSlots, cfg); !okSleeveOwn {
			return false, ownReason, ownSub
		}
	}
	maxSlots := cfg.MaxSlots
	if maxSlots <= 0 {
		maxSlots = 6
	}
	if spec, ok := LookupSleeveSpec(cand.StrategyID); ok && spec.IsCompanion {
		reserve := spec.Config(cfg).ReserveCoreSlots
		if reserve > 0 {
			if maxSlots > 0 && in.ActiveSlots >= maxSlots-reserve {
				return false, "COMPANION_CORE_GLOBAL_RESERVE", fmt.Sprintf("SLOTS_%d_MAX_%d_RES_%d", in.ActiveSlots, maxSlots, reserve)
			}
			if cfg.MaxDirectionalSlots > 0 {
				sideSlots := in.ActiveShortSlots
				if cand.Side == model.SideLong {
					sideSlots = in.ActiveLongSlots
				}
				if sideSlots >= cfg.MaxDirectionalSlots-reserve {
					return false, "COMPANION_CORE_DIR_RESERVE", fmt.Sprintf("%s_%d_MAX_%d_RES_%d", cand.Side, sideSlots, cfg.MaxDirectionalSlots, reserve)
				}
			}
		}
	}
	return CheckCycleSlotLimits(
		cand,
		in.AcceptedInCycle, cfg.MaxEntriesPerCycle,
		in.ActiveSlots, maxSlots,
		in.ActiveLongSlots, in.ActiveShortSlots, cfg.MaxDirectionalSlots,
		in.SymbolAlreadyActive,
	)
}

func candidatePriorityTier(strategyID string) int {
	if spec, ok := LookupSleeveSpec(strategyID); ok {
		return spec.PriorityTier
	}
	return 0
}

// CompareDuoCandidates defines deterministic cycle-ranking order across Replay Backtest, DryRun, and Live:
// base sleeves (SLV2/SLV3, tier 0) before SLV6 (tier 1) before SLV7 (tier 2),
// then higher Score first, then higher Vol24hUSDT for companion tie-break, then Symbol ascending, then StrategyID ascending.
func CompareDuoCandidates(a, b DuoCandidate) int {
	aTier := candidatePriorityTier(a.StrategyID)
	bTier := candidatePriorityTier(b.StrategyID)
	if aTier != bTier {
		if aTier < bTier {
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
	if aTier >= 1 && a.Vol24hUSDT != b.Vol24hUSDT {
		if a.Vol24hUSDT > b.Vol24hUSDT {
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

// SleeveSlotFilter returns a predicate matching active positions/orders belonging to the same sleeve as strategyID.
func SleeveSlotFilter(strategyID string) func(string) bool {
	if spec, ok := LookupSleeveSpec(strategyID); ok {
		canonicalID := spec.ID
		return func(id string) bool { return strings.ToUpper(strings.TrimSpace(id)) == canonicalID }
	}
	norm := NormalizeStrategyID(strategyID)
	return func(id string) bool { return NormalizeStrategyID(id) == norm }
}

// CheckSleeveOwnSlotLimit enforces optional per-sleeve MaxOwnSlots caps across Replay Backtest, DryRun, and Live.
func CheckSleeveOwnSlotLimit(cand DuoCandidate, activeOwnSlots int, cfg EvaluatorConfig) (allowed bool, reason, subReason string) {
	var maxOwn int
	if spec, ok := LookupSleeveSpec(cand.StrategyID); ok {
		maxOwn = spec.Config(cfg).MaxOwnSlots
	}
	if maxOwn > 0 && activeOwnSlots >= maxOwn {
		return false, "SLEEVE_MAX_OWN_SLOTS_REACHED", fmt.Sprintf("%s_%d_MAX_%d", NormalizeStrategyID(cand.StrategyID), activeOwnSlots, maxOwn)
	}
	return true, "", ""
}
