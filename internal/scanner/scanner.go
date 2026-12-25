package scanner

import (
	"sort"
	"strings"
	"time"

	"trml/internal/config"
	"trml/internal/model"
)

const (
	// BenchmarkSymbol is the BTCUSDT macro benchmark excluded from directional sleeve entries.
	BenchmarkSymbol = "BTCUSDT"
)

// UniverseConfig controls liquid perpetual universe selection for D1_DUO / SLV4 sleeves.
type UniverseConfig struct {
	MaxSpreadPct       float64
	MinListingAgeDays  int
	SLV2Enabled        bool
	SLV2MinVol24h      float64
	SLV2TopN           int
	SLV3Enabled        bool
	SLV3MinVol24h      float64
	SLV3TopN           int
	SLV6Enabled        bool
	SLV6MinVol24h      float64
	SLV6TopN           int
	SLV6MaxMinNotional float64
	SLV7Enabled        bool
	SLV7MinVol24h      float64
	SLV7TopN           int
	SLV7MaxMinNotional float64
}

// FromAppConfig builds a lean D1_DUO / SLV4 UniverseConfig from App Config.
func FromAppConfig(cfg *config.Config) UniverseConfig {
	if cfg == nil {
		return UniverseConfig{
			MaxSpreadPct:       0.15,
			MinListingAgeDays:  180,
			SLV2Enabled:        true,
			SLV2MinVol24h:      100_000_000,
			SLV2TopN:           60,
			SLV3Enabled:        true,
			SLV3MinVol24h:      25_000_000,
			SLV3TopN:           250,
			SLV6Enabled:        false,
			SLV6MinVol24h:      25_000_000,
			SLV6TopN:           40,
			SLV6MaxMinNotional: 10.0,
			SLV7Enabled:        false,
			SLV7MinVol24h:      25_000_000,
			SLV7TopN:           80,
			SLV7MaxMinNotional: 10.0,
		}
	}
	return UniverseConfig{
		MaxSpreadPct:       cfg.MaxSpreadPct,
		MinListingAgeDays:  cfg.Duo.MinListingAgeDays,
		SLV2Enabled:        cfg.Duo.SLV2.Enabled,
		SLV2MinVol24h:      cfg.Duo.SLV2.MinVolume24hUSDT,
		SLV2TopN:           cfg.Duo.SLV2.TopN,
		SLV3Enabled:        cfg.Duo.SLV3.Enabled,
		SLV3MinVol24h:      cfg.Duo.SLV3.MinVolume24hUSDT,
		SLV3TopN:           cfg.Duo.SLV3.TopN,
		SLV6Enabled:        cfg.Duo.SLV6.Enabled,
		SLV6MinVol24h:      cfg.Duo.SLV6.MinVolume24hUSDT,
		SLV6TopN:           cfg.Duo.SLV6.TopN,
		SLV6MaxMinNotional: cfg.Duo.SLV6.MaxMinNotionalUSDT,
		SLV7Enabled:        cfg.Duo.SLV7.Enabled,
		SLV7MinVol24h:      cfg.Duo.SLV7.MinVolume24hUSDT,
		SLV7TopN:           cfg.Duo.SLV7.TopN,
		SLV7MaxMinNotional: cfg.Duo.SLV7.MaxMinNotionalUSDT,
	}
}

// LiquidSymbol describes one active USDT-M perpetual symbol eligible for D1_DUO / SLV4 sleeves.
type LiquidSymbol struct {
	Symbol        string
	Volume24hUSDT float64
	SpreadPct     float64
	BestBid       float64
	BestAsk       float64
	OnboardDate   time.Time
	EligibleSLV2  bool // 4h Long ($100M+ liquid)
	EligibleSLV3  bool // 2h Short ($25M+ liquid)
	EligibleSLV6  bool // 8h Slow Trend Long Companion ($25M+ liquid, MinNotional <= $10)
	EligibleSLV7  bool // 8h Idiosyncratic ALT/BTC Short Companion ($25M+ liquid, MinNotional <= $10)
}

// UniverseDiagnostics records transparent rejection counts from a universe scan.
type UniverseDiagnostics struct {
	TotalPerpUSDT  int `json:"total_perp_usdt"`
	VolRejected    int `json:"vol_rejected"`
	SpreadRejected int `json:"spread_rejected"`
	AgeRejected    int `json:"age_rejected"`
	SLV2Eligible   int `json:"slv2_eligible"`
	SLV3Eligible   int `json:"slv3_eligible"`
	SLV6Eligible   int `json:"slv6_eligible"`
	SLV7Eligible   int `json:"slv7_eligible"`
	BookMissing    int `json:"book_missing"`
	SelectedCount  int `json:"selected_count"`
}

// UniverseScanResult holds ranked universe slices for SLV2, SLV3, SLV6, and SLV7.
type UniverseScanResult struct {
	Symbols      []LiquidSymbol
	SLV2Symbols  []string
	SLV3Symbols  []string
	SLV6Symbols  []string
	SLV7Symbols  []string
	AllMonitored []string
	Diagnostics  UniverseDiagnostics
	ScannedAtUTC time.Time
}

// SelectLiquidUniverse filters active USDT perpetuals by volume, spread, and listing age (>= 180d)
// and sorts candidates by 24h USDT quote volume descending.
func SelectLiquidUniverse(
	filters map[string]model.ExchangeFilter,
	vol24 map[string]float64,
	books map[string]model.BookQuote,
	now time.Time,
	cfg UniverseConfig,
) UniverseScanResult {
	res := UniverseScanResult{ScannedAtUTC: now.UTC()}
	minFloorVol := -1.0
	for _, pair := range []struct {
		enabled bool
		minVol  float64
	}{
		{cfg.SLV2Enabled, cfg.SLV2MinVol24h},
		{cfg.SLV3Enabled, cfg.SLV3MinVol24h},
		{cfg.SLV6Enabled, cfg.SLV6MinVol24h},
		{cfg.SLV7Enabled, cfg.SLV7MinVol24h},
	} {
		if pair.enabled && (minFloorVol < 0 || pair.minVol < minFloorVol) {
			minFloorVol = pair.minVol
		}
	}
	if minFloorVol < 0 {
		minFloorVol = cfg.SLV3MinVol24h
	}

	var candidates []LiquidSymbol
	for sym, ef := range filters {
		norm := strings.ToUpper(strings.TrimSpace(sym))
		if norm == "" || norm == BenchmarkSymbol || !strings.HasSuffix(norm, "USDT") {
			continue
		}
		res.Diagnostics.TotalPerpUSDT++

		if cfg.MinListingAgeDays > 0 && !ef.OnboardDate.IsZero() {
			if now.Before(ef.OnboardDate) || int(now.Sub(ef.OnboardDate).Hours()/24.0) < cfg.MinListingAgeDays {
				res.Diagnostics.AgeRejected++
				continue
			}
		}

		v := vol24[norm]
		if v < minFloorVol {
			res.Diagnostics.VolRejected++
			continue
		}

		bk, hasBook := books[norm]
		if !hasBook || bk.BestBid <= 0 || bk.BestAsk <= bk.BestBid {
			res.Diagnostics.BookMissing++
			continue
		}
		spreadPct := ((bk.BestAsk - bk.BestBid) / bk.BestBid) * 100.0
		if cfg.MaxSpreadPct > 0 && spreadPct > cfg.MaxSpreadPct {
			res.Diagnostics.SpreadRejected++
			continue
		}

		eligSLV2 := cfg.SLV2Enabled && v >= cfg.SLV2MinVol24h
		eligSLV3 := cfg.SLV3Enabled && v >= cfg.SLV3MinVol24h
		eligSLV6 := cfg.SLV6Enabled && v >= cfg.SLV6MinVol24h
		if eligSLV6 && cfg.SLV6MaxMinNotional > 0 {
			mn, _ := ef.MinNotional.Float64()
			if mn > cfg.SLV6MaxMinNotional {
				eligSLV6 = false
			}
		}
		eligSLV7 := cfg.SLV7Enabled && v >= cfg.SLV7MinVol24h
		if eligSLV7 && cfg.SLV7MaxMinNotional > 0 {
			mn, _ := ef.MinNotional.Float64()
			if mn > cfg.SLV7MaxMinNotional {
				eligSLV7 = false
			}
		}
		if !eligSLV2 && !eligSLV3 && !eligSLV6 && !eligSLV7 {
			res.Diagnostics.VolRejected++
			continue
		}

		candidates = append(candidates, LiquidSymbol{
			Symbol:        norm,
			Volume24hUSDT: v,
			SpreadPct:     spreadPct,
			BestBid:       bk.BestBid,
			BestAsk:       bk.BestAsk,
			OnboardDate:   ef.OnboardDate,
			EligibleSLV2:  eligSLV2,
			EligibleSLV3:  eligSLV3,
			EligibleSLV6:  eligSLV6,
			EligibleSLV7:  eligSLV7,
		})
	}

	sort.Slice(candidates, func(i, j int) bool {
		if candidates[i].Volume24hUSDT != candidates[j].Volume24hUSDT {
			return candidates[i].Volume24hUSDT > candidates[j].Volume24hUSDT
		}
		return candidates[i].Symbol < candidates[j].Symbol
	})

	seenMonitored := make(map[string]bool, len(candidates))
	for i := range candidates {
		c := &candidates[i]
		if c.EligibleSLV2 && (cfg.SLV2TopN <= 0 || len(res.SLV2Symbols) < cfg.SLV2TopN) {
			res.SLV2Symbols = append(res.SLV2Symbols, c.Symbol)
			seenMonitored[c.Symbol] = true
		} else {
			c.EligibleSLV2 = false
		}
		if c.EligibleSLV3 && (cfg.SLV3TopN <= 0 || len(res.SLV3Symbols) < cfg.SLV3TopN) {
			res.SLV3Symbols = append(res.SLV3Symbols, c.Symbol)
			seenMonitored[c.Symbol] = true
		} else {
			c.EligibleSLV3 = false
		}
		if c.EligibleSLV6 && (cfg.SLV6TopN <= 0 || len(res.SLV6Symbols) < cfg.SLV6TopN) {
			res.SLV6Symbols = append(res.SLV6Symbols, c.Symbol)
			seenMonitored[c.Symbol] = true
		} else {
			c.EligibleSLV6 = false
		}
		if c.EligibleSLV7 && (cfg.SLV7TopN <= 0 || len(res.SLV7Symbols) < cfg.SLV7TopN) {
			res.SLV7Symbols = append(res.SLV7Symbols, c.Symbol)
			seenMonitored[c.Symbol] = true
		} else {
			c.EligibleSLV7 = false
		}
		if c.EligibleSLV2 || c.EligibleSLV3 || c.EligibleSLV6 || c.EligibleSLV7 {
			res.Symbols = append(res.Symbols, *c)
		}
	}

	res.Diagnostics.SLV2Eligible = len(res.SLV2Symbols)
	res.Diagnostics.SLV3Eligible = len(res.SLV3Symbols)
	res.Diagnostics.SLV6Eligible = len(res.SLV6Symbols)
	res.Diagnostics.SLV7Eligible = len(res.SLV7Symbols)
	res.AllMonitored = make([]string, 0, len(seenMonitored))
	for _, c := range res.Symbols {
		res.AllMonitored = append(res.AllMonitored, c.Symbol)
	}
	res.Diagnostics.SelectedCount = len(res.AllMonitored)
	return res
}
