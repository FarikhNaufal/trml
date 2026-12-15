package main

import (
	"fmt"
	"math"
	"slices"
	"strings"
	"time"

	"trml/internal/config"
	"trml/internal/model"
	"trml/internal/strategy"
	"trml/internal/web"
)

func (e *BotEngine) getScannerCoins() []web.ScannerCoinDTO {
	e.statesMu.RLock()
	slv2List := slices.Clone(e.slv2Symbols)
	slv3List := slices.Clone(e.slv3Symbols)
	slv4List := slices.Clone(e.slv4Symbols)
	slv5List := slices.Clone(e.slv5Symbols)
	slv6List := slices.Clone(e.slv6Symbols)
	slv2Set := make(map[string]bool, len(e.slv2Set))
	for k, v := range e.slv2Set {
		slv2Set[k] = v
	}
	slv3Set := make(map[string]bool, len(e.slv3Set))
	for k, v := range e.slv3Set {
		slv3Set[k] = v
	}
	slv4Set := make(map[string]bool, len(e.slv4Set))
	for k, v := range e.slv4Set {
		slv4Set[k] = v
	}
	slv5Set := make(map[string]bool, len(e.slv5Set))
	for k, v := range e.slv5Set {
		slv5Set[k] = v
	}
	slv6Set := make(map[string]bool, len(e.slv6Set))
	for k, v := range e.slv6Set {
		slv6Set[k] = v
	}
	quotes := make(map[string]duoCachedQuote, len(e.duoQuoteCache))
	for k, v := range e.duoQuoteCache {
		quotes[k] = v
	}
	stateSnap := make(map[string]*model.SymbolState, len(e.activeStates))
	for k, v := range e.activeStates {
		stateSnap[k] = v
	}
	e.statesMu.RUnlock()

	seen := make(map[string]bool, len(slv2List)+len(slv3List)+len(slv4List)+len(slv5List)+len(slv6List))
	ordered := make([]string, 0, len(slv2List)+len(slv3List)+len(slv4List)+len(slv5List)+len(slv6List))
	for _, list := range [][]string{slv2List, slv3List, slv4List, slv5List, slv6List} {
		for _, s := range list {
			if !seen[s] {
				seen[s] = true
				ordered = append(ordered, s)
			}
		}
	}

	coins := make([]web.ScannerCoinDTO, 0, len(ordered))
	for _, sym := range ordered {
		inSLV2 := slv2Set[sym]
		inSLV3 := slv3Set[sym]
		inSLV4 := slv4Set[sym]
		inSLV5 := slv5Set[sym]
		inSLV6 := slv6Set[sym]
		var pods, strats []string
		primaryPod := "SLV2"
		has8h := false
		has4h := false
		has2h := false
		has1h := false
		if inSLV2 {
			pods = append(pods, "SLV2")
			strats = append(strats, strategy.StrategyIDSLV2CTA4hLong)
			has4h = true
		}
		if inSLV3 {
			pods = append(pods, "SLV3")
			strats = append(strats, strategy.StrategyIDSLV3Trend2hShort)
			has2h = true
			if !inSLV2 {
				primaryPod = "SLV3"
			}
		}
		if inSLV4 {
			pods = append(pods, "SLV4")
			strats = append(strats, strategy.StrategyIDSLV4Carry4hLong)
			has4h = true
			if !inSLV2 && !inSLV3 {
				primaryPod = "SLV4"
			}
		}
		if inSLV5 {
			pods = append(pods, "SLV5")
			strats = append(strats, strategy.StrategyIDSLV5Pullback1hShort)
			has1h = true
			if !inSLV2 && !inSLV3 && !inSLV4 {
				primaryPod = "SLV5"
			}
		}
		if inSLV6 {
			pods = append(pods, "SLV6")
			strats = append(strats, strategy.StrategyIDSLV6H8TrendLong)
			has8h = true
			if !inSLV2 && !inSLV3 && !inSLV4 && !inSLV5 {
				primaryPod = "SLV6"
			}
		}
		var tfParts []string
		if has8h {
			tfParts = append(tfParts, "8h")
		}
		if has4h {
			tfParts = append(tfParts, "4h")
		}
		if has2h {
			tfParts = append(tfParts, "2h")
		}
		if has1h {
			tfParts = append(tfParts, "1h")
		}
		tf := "4h"
		if len(tfParts) > 0 {
			tf = strings.Join(tfParts, "/")
		}

		q := quotes[sym]
		mark := q.MarkPrice
		spreadPct := q.SpreadPct
		funding := q.FundingRate
		updated := q.UpdatedAt
		if st := stateSnap[sym]; st != nil {
			st.Mu.Lock()
			if st.MarkPrice > 0 {
				mark = st.MarkPrice
			} else if st.BestBid > 0 && st.BestAsk > st.BestBid {
				mark = (st.BestBid + st.BestAsk) / 2.0
			}
			if st.BestBid > 0 && st.BestAsk > st.BestBid {
				spreadPct = ((st.BestAsk - st.BestBid) / st.BestBid) * 100.0
			}
			if st.FundingUpdatedAt.After(updated) {
				funding = st.FundingRate
			}
			if st.MarkPriceUpdatedAt.After(updated) {
				updated = st.MarkPriceUpdatedAt
			}
			st.Mu.Unlock()
		}

		volLabel := "--"
		if q.Volume24hUSDT >= 1e9 {
			volLabel = fmt.Sprintf("$%.2fB", q.Volume24hUSDT/1e9)
		} else if q.Volume24hUSDT >= 1e6 {
			volLabel = fmt.Sprintf("$%.0fM", q.Volume24hUSDT/1e6)
		}
		metricLabel := "UNIV"
		metricVal := strings.Join(pods, "+")
		if metricVal == "" {
			metricVal = primaryPod
		}
		metricTone := "pos"

		coins = append(coins, web.ScannerCoinDTO{
			Symbol:        sym,
			Pod:           primaryPod,
			Pods:          pods,
			Strategies:    strats,
			Timeframe:     tf,
			MetricLabel:   metricLabel,
			MetricValue:   metricVal,
			MetricTone:    metricTone,
			VolLabel:      volLabel,
			MarkPrice:     mark,
			SpreadPct:     spreadPct,
			FundingRate:   funding,
			LastUpdateUTC: updated.UTC().Format(time.RFC3339),
		})
	}
	return coins
}

func (e *BotEngine) getTelemetry() *web.TelemetryDTO {
	if e == nil || e.cfg == nil {
		return &web.TelemetryDTO{}
	}
	now := e.exchangeNow()
	e.statesMu.RLock()
	btcRegime := "UNKNOWN"
	if e.lastBTCRegimeValid {
		btcRegime = e.lastBTCRegime.String()
	}
	er := e.lastBTCER20
	ret24 := e.lastBTCRet24hPct
	slv2Count := len(e.slv2Symbols)
	slv3Count := len(e.slv3Symbols)
	slv4Count := len(e.slv4Symbols)
	slv5Count := len(e.slv5Symbols)
	slv6Count := len(e.slv6Symbols)
	e.statesMu.RUnlock()

	var slGuardPaused bool
	var slGuardUntil string
	if e.slGuard != nil {
		if paused, until := e.slGuard.IsPaused(now); paused {
			slGuardPaused = true
			if !until.IsZero() {
				slGuardUntil = until.UTC().Format(time.RFC3339)
			}
		}
	}

	slv2Used := 0
	slv3Used := 0
	slv4Used := 0
	slv5Used := 0
	slv6Used := 0
	if counter, ok := e.broker.(sleeveSlotCounter); ok {
		slv2Used = counter.GetActiveSlotCountByFilter(strategy.IsSLV2Strategy)
		slv3Used = counter.GetActiveSlotCountByFilter(strategy.IsSLV3Strategy)
		slv4Used = counter.GetActiveSlotCountByFilter(strategy.IsSLV4Strategy)
		slv5Used = counter.GetActiveSlotCountByFilter(strategy.IsSLV5Strategy)
		slv6Used = counter.GetActiveSlotCountByFilter(strategy.IsSLV6Strategy)
	}

	portfolioDD := 0.0
	if e.broker != nil {
		portfolioDD = e.broker.GetDrawdownFromPeakPct()
	}
	evalCfg := e.evaluatorCfg
	if evalCfg.Sizing.RiskPerTradePct.IsZero() {
		evalCfg = strategy.FromAppConfig(*e.cfg)
	}

	var activePods []web.ActivePodDTO
	appendPod := func(id, label, tf, side, stratID string, slv config.DuoSleeveConfig, used, maxOwn, universe int) {
		if maxOwn <= 0 {
			maxOwn = e.cfg.MaxSlots
		}
		orderType, limitTTL := podExecMeta(e.cfg, slv)
		effRisk := math.Round(strategy.EffectiveSleeveRiskPct(e.cfg.RiskPerTradePct, portfolioDD, slv, evalCfg).InexactFloat64()*10000) / 100
		nomRisk := math.Round(strategy.EffectiveSleeveRiskPct(e.cfg.RiskPerTradePct, 0, slv, evalCfg).InexactFloat64()*10000) / 100
		pod := web.ActivePodDTO{
			ID:             id,
			Label:          label,
			Timeframe:      tf,
			Side:           side,
			Strategies:     []string{stratID},
			MaxSlots:       maxOwn,
			UsedSlots:      used,
			Universe:       universe,
			EntryOrderType: orderType,
			LimitTTL:       limitTTL,
			RiskPct:        effRisk,
		}
		if math.Abs(nomRisk-effRisk) > 1e-6 {
			pod.NominalRiskPct = nomRisk
		}
		activePods = append(activePods, pod)
	}
	if e.cfg.Duo.SLV2.Enabled {
		appendPod("SLV2", "SLV2 CTA 4H LONG", "4h", "LONG", strategy.StrategyIDSLV2CTA4hLong, e.cfg.Duo.SLV2, slv2Used, e.cfg.MaxSlots, slv2Count)
	}
	if e.cfg.Duo.SLV3.Enabled {
		appendPod("SLV3", "SLV3 TREND 2H SHORT", "2h", "SHORT", strategy.StrategyIDSLV3Trend2hShort, e.cfg.Duo.SLV3, slv3Used, e.cfg.MaxSlots, slv3Count)
	}
	if e.cfg.Duo.SLV4.Enabled {
		appendPod("SLV4", "SLV4 CARRY 4H LONG", "4h", "LONG", strategy.StrategyIDSLV4Carry4hLong, e.cfg.Duo.SLV4, slv4Used, e.cfg.MaxSlots, slv4Count)
	}
	if e.cfg.Duo.SLV5.Enabled {
		appendPod("SLV5", "SLV5 PULLBACK 1H SHORT", "1h", "SHORT", strategy.StrategyIDSLV5Pullback1hShort, e.cfg.Duo.SLV5, slv5Used, e.cfg.Duo.SLV5.StandbyMaxOwnSlots, slv5Count)
	}
	if e.cfg.Duo.SLV6.Enabled {
		appendPod("SLV6", "SLV6 TREND 8H LONG", "8h", "LONG", strategy.StrategyIDSLV6H8TrendLong, e.cfg.Duo.SLV6, slv6Used, e.cfg.Duo.SLV6.MaxOwnSlots, slv6Count)
	}

	side := "NONE"
	hasLong := e.cfg.Duo.SLV2.Enabled || e.cfg.Duo.SLV4.Enabled || e.cfg.Duo.SLV6.Enabled
	hasShort := e.cfg.Duo.SLV3.Enabled || e.cfg.Duo.SLV5.Enabled
	if hasLong && hasShort {
		side = "BOTH"
	} else if hasLong {
		side = "LONG_ONLY"
	} else if hasShort {
		side = "SHORT_ONLY"
	}

	return &web.TelemetryDTO{
		MacroRegime:           btcRegime,
		MacroER:               er,
		MacroReturn24hPct:     ret24,
		StoplossGuardPaused:   slGuardPaused,
		StoplossGuardUntilUTC: slGuardUntil,
		Timeframe:             e.cfg.Timeframe,
		ScannerInterval:       formatCompactDuration(e.cfg.ScannerInterval),
		AllowedSide:           side,
		SLV2Enabled:           e.cfg.Duo.SLV2.Enabled,
		SLV2Count:             slv2Count,
		SLV3Enabled:           e.cfg.Duo.SLV3.Enabled,
		SLV3Count:             slv3Count,
		SLV4Enabled:           e.cfg.Duo.SLV4.Enabled,
		SLV4Count:             slv4Count,
		SLV5Enabled:           e.cfg.Duo.SLV5.Enabled,
		SLV5Count:             slv5Count,
		SLV6Enabled:           e.cfg.Duo.SLV6.Enabled,
		SLV6Count:             slv6Count,
		ActivePods:            activePods,
	}
}

func podExecMeta(cfg *config.Config, slv config.DuoSleeveConfig) (string, string) {
	orderType := strings.ToUpper(strings.TrimSpace(slv.EntryOrderType))
	if orderType == "" && cfg != nil {
		orderType = strings.ToUpper(strings.TrimSpace(cfg.EntryOrderType))
	}
	if orderType != "LIMIT" {
		return orderType, ""
	}
	ttl := slv.LimitTTL
	if ttl <= 0 && cfg != nil {
		ttl = cfg.LimitOrderTimeout
	}
	return orderType, formatCompactDuration(ttl)
}

func formatCompactDuration(d time.Duration) string {
	if d <= 0 {
		return ""
	}
	s := d.String()
	s = strings.TrimSuffix(s, "0s")
	if strings.HasSuffix(s, "h0m") {
		s = strings.TrimSuffix(s, "0m")
	}
	return s
}

func (e *BotEngine) getScanDiagnostics() *web.ScanDiagnosticsDTO {
	if e == nil {
		return nil
	}
	e.statesMu.RLock()
	has := e.hasScanDiag
	d := e.lastScanDiag
	scannedAt := e.lastScanAt
	e.statesMu.RUnlock()
	if !has {
		return nil
	}
	return &web.ScanDiagnosticsDTO{
		TotalPerpUSDT:  d.TotalPerpUSDT,
		VolRejected:    d.VolRejected,
		BookMissing:    d.BookMissing,
		SpreadRejected: d.SpreadRejected,
		AgeRejected:    d.AgeRejected,
		SLV2Eligible:   d.SLV2Eligible,
		SLV3Eligible:   d.SLV3Eligible,
		SLV4Eligible:   d.SLV4Eligible,
		SLV5Eligible:   d.SLV5Eligible,
		SLV6Eligible:   d.SLV6Eligible,
		SelectedCount:  d.SelectedCount,
		ScannedAtUTC:   scannedAt.UTC().Format(time.RFC3339),
	}
}
