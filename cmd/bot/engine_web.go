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
	slv6List := slices.Clone(e.slv6Symbols)
	slv7List := slices.Clone(e.slv7Symbols)
	slv2Set := make(map[string]bool, len(e.slv2Set))
	for k, v := range e.slv2Set {
		slv2Set[k] = v
	}
	slv3Set := make(map[string]bool, len(e.slv3Set))
	for k, v := range e.slv3Set {
		slv3Set[k] = v
	}
	slv6Set := make(map[string]bool, len(e.slv6Set))
	for k, v := range e.slv6Set {
		slv6Set[k] = v
	}
	slv7Set := make(map[string]bool, len(e.slv7Set))
	for k, v := range e.slv7Set {
		slv7Set[k] = v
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

	seen := make(map[string]bool, len(slv2List)+len(slv3List)+len(slv6List)+len(slv7List))
	ordered := make([]string, 0, len(slv2List)+len(slv3List)+len(slv6List)+len(slv7List))
	for _, list := range [][]string{slv2List, slv3List, slv6List, slv7List} {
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
		inSLV6 := slv6Set[sym]
		inSLV7 := slv7Set[sym]
		var pods, strats []string
		primaryPod := "SLV2"
		has8h := false
		has4h := false
		has2h := false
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
		if inSLV6 {
			pods = append(pods, "SLV6")
			strats = append(strats, strategy.StrategyIDSLV6H8TrendLong)
			has8h = true
			if !inSLV2 && !inSLV3 {
				primaryPod = "SLV6"
			}
		}
		if inSLV7 {
			pods = append(pods, "SLV7")
			strats = append(strats, strategy.StrategyIDSLV7Idio8hShort)
			has8h = true
			if !inSLV2 && !inSLV3 && !inSLV6 {
				primaryPod = "SLV7"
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
		tf := "4h"
		if len(tfParts) > 0 {
			tf = strings.Join(tfParts, "/")
		}

		q := quotes[sym]
		mark := q.MarkPrice
		spreadPct := q.SpreadPct
		funding := q.FundingRate
		if math.IsNaN(funding) || math.IsInf(funding, 0) {
			funding = 0
		}
		updated := q.UpdatedAt
		if st := stateSnap[sym]; st != nil {
			st.Mu.Lock()
			if st.MarkPrice > 0 {
				mark = st.MarkPrice
			} else if st.BestBid > 0 && st.BestAsk > st.BestBid {
				mark = (st.BestBid + st.BestAsk) / 2.0
			}
			if sp := model.SpreadPct(st.BestBid, st.BestAsk); !math.IsNaN(sp) {
				spreadPct = sp
			}
			if st.FundingUpdatedAt.After(updated) && !math.IsNaN(st.FundingRate) && !math.IsInf(st.FundingRate, 0) {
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
	slv6Count := len(e.slv6Symbols)
	slv7Count := len(e.slv7Symbols)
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

	usedByID := make(map[string]int, 4)
	if counter, ok := e.broker.(sleeveSlotCounter); ok {
		for _, spec := range strategy.AllSleeveSpecs() {
			usedByID[spec.ID] = counter.GetActiveSlotCountByFilter(strategy.SleeveSlotFilter(spec.ID))
		}
	}
	countByID := map[string]int{
		strategy.StrategyIDSLV2CTA4hLong:    slv2Count,
		strategy.StrategyIDSLV3Trend2hShort: slv3Count,
		strategy.StrategyIDSLV6H8TrendLong:  slv6Count,
		strategy.StrategyIDSLV7Idio8hShort:  slv7Count,
	}
	labelByID := map[string]string{
		strategy.StrategyIDSLV2CTA4hLong:    "SLV2 CTA 4H LONG",
		strategy.StrategyIDSLV3Trend2hShort: "SLV3 TREND 2H SHORT",
		strategy.StrategyIDSLV6H8TrendLong:  "SLV6 TREND 8H LONG",
		strategy.StrategyIDSLV7Idio8hShort:  "SLV7 IDIO 8H SHORT",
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
	hasLong := false
	hasShort := false
	for _, spec := range strategy.AllSleeveSpecs() {
		slv := spec.AppConfig(e.cfg)
		if !slv.Enabled {
			continue
		}
		maxOwn := e.cfg.MaxSlots
		if slv.MaxOwnSlots > 0 {
			maxOwn = slv.MaxOwnSlots
		}
		appendPod(spec.ShortTag, labelByID[spec.ID], formatCompactDuration(spec.TriggerDuration), string(spec.Side), spec.ID, slv, usedByID[spec.ID], maxOwn, countByID[spec.ID])
		if spec.Side == model.SideLong {
			hasLong = true
		} else if spec.Side == model.SideShort {
			hasShort = true
		}
	}

	side := "NONE"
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
		SLV6Enabled:           e.cfg.Duo.SLV6.Enabled,
		SLV6Count:             slv6Count,
		SLV7Enabled:           e.cfg.Duo.SLV7.Enabled,
		SLV7Count:             slv7Count,
		ConfigHash:            e.configHash,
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
	h := int(d / time.Hour)
	m := int((d % time.Hour) / time.Minute)
	sec := int((d % time.Minute) / time.Second)
	var b strings.Builder
	if h > 0 {
		fmt.Fprintf(&b, "%dh", h)
	}
	if m > 0 {
		fmt.Fprintf(&b, "%dm", m)
	}
	if sec > 0 {
		fmt.Fprintf(&b, "%ds", sec)
	}
	if b.Len() == 0 {
		return d.String()
	}
	return b.String()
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
		SLV6Eligible:   d.SLV6Eligible,
		SLV7Eligible:   d.SLV7Eligible,
		SelectedCount:  d.SelectedCount,
		ScannedAtUTC:   scannedAt.UTC().Format(time.RFC3339),
	}
}
