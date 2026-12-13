package scanner

import (
	"testing"
	"time"

	"github.com/shopspring/decimal"
	"trml/internal/config"
	"trml/internal/model"
)

func TestSelectLiquidUniverse_FiltersAndRanking(t *testing.T) {
	now := time.Date(2026, 10, 15, 8, 0, 0, 0, time.UTC)
	mature := now.AddDate(0, 0, -250)
	young := now.AddDate(0, 0, -60)

	filters := map[string]model.ExchangeFilter{
		"BTCUSDT":     {OnboardDate: mature},
		"SOLUSDT":     {OnboardDate: mature},
		"ETHUSDT":     {OnboardDate: mature},
		"DOGEUSDT":    {OnboardDate: mature},
		"NEWCOINUSDT": {OnboardDate: young},
		"ILLIQUSDT":   {OnboardDate: mature},
		"WIDESPUSDT":  {OnboardDate: mature},
	}
	vol24 := map[string]float64{
		"BTCUSDT":     5_000_000_000,
		"SOLUSDT":     220_000_000,
		"ETHUSDT":     400_000_000,
		"DOGEUSDT":    45_000_000,
		"NEWCOINUSDT": 180_000_000,
		"ILLIQUSDT":   5_000_000,
		"WIDESPUSDT":  150_000_000,
	}
	books := map[string]model.BookQuote{
		"BTCUSDT":     {BestBid: 100000, BestAsk: 100010},
		"SOLUSDT":     {BestBid: 150.0, BestAsk: 150.05},
		"ETHUSDT":     {BestBid: 3000.0, BestAsk: 3000.5},
		"DOGEUSDT":    {BestBid: 0.1500, BestAsk: 0.1501},
		"NEWCOINUSDT": {BestBid: 1.0, BestAsk: 1.0005},
		"ILLIQUSDT":   {BestBid: 2.0, BestAsk: 2.001},
		"WIDESPUSDT":  {BestBid: 10.0, BestAsk: 10.05}, // 0.50% > 0.15%
	}

	appCfg, err := config.LoadConfigFile("")
	if err != nil {
		t.Fatalf("LoadConfigFile: %v", err)
	}
	ucfg := FromAppConfig(appCfg)
	res := SelectLiquidUniverse(filters, vol24, books, now, ucfg)

	if res.Diagnostics.AgeRejected != 1 || res.Diagnostics.VolRejected != 1 || res.Diagnostics.SpreadRejected != 1 {
		t.Fatalf("unexpected diagnostics: %+v", res.Diagnostics)
	}
	// SLV2 ($100M+): ETHUSDT ($400M), SOLUSDT ($220M)
	if len(res.SLV2Symbols) != 2 || res.SLV2Symbols[0] != "ETHUSDT" || res.SLV2Symbols[1] != "SOLUSDT" {
		t.Fatalf("expected SLV2Symbols [ETHUSDT SOLUSDT], got %v", res.SLV2Symbols)
	}
	// SLV3 ($25M+): ETHUSDT, SOLUSDT, DOGEUSDT
	if len(res.SLV3Symbols) != 3 || res.SLV3Symbols[2] != "DOGEUSDT" {
		t.Fatalf("expected 3 SLV3Symbols ending with DOGEUSDT, got %v", res.SLV3Symbols)
	}
	if res.Diagnostics.SelectedCount != 3 {
		t.Fatalf("expected SelectedCount=3, got %d", res.Diagnostics.SelectedCount)
	}

	// SLV4-only configuration must still populate SLV4Symbols & AllMonitored cleanly
	slv4OnlyCfg := UniverseConfig{
		MaxSpreadPct:      0.15,
		MinListingAgeDays: 180,
		SLV4Enabled:       true,
		SLV4MinVol24h:     25_000_000,
		SLV4TopN:          250,
	}
	res4 := SelectLiquidUniverse(filters, vol24, books, now, slv4OnlyCfg)
	if len(res4.SLV4Symbols) != 3 || res4.Diagnostics.SLV4Eligible != 3 || len(res4.AllMonitored) != 3 {
		t.Fatalf("expected SLV4-only universe to include 3 liquid symbols, got slv4=%v diag=%+v", res4.SLV4Symbols, res4.Diagnostics)
	}

	// SLV6 must exclude symbols with MinNotional > $10 (e.g. ETHUSDT $20) BEFORE TopN slicing, while keeping them for SLV2/3
	filters["ETHUSDT"] = model.ExchangeFilter{OnboardDate: mature, MinNotional: decimal.NewFromFloat(20)}
	filters["SOLUSDT"] = model.ExchangeFilter{OnboardDate: mature, MinNotional: decimal.NewFromFloat(5)}
	filters["DOGEUSDT"] = model.ExchangeFilter{OnboardDate: mature, MinNotional: decimal.NewFromFloat(5)}
	ucfg.SLV6Enabled = true
	ucfg.SLV6MinVol24h = 25_000_000
	ucfg.SLV6TopN = 2
	ucfg.SLV6MaxMinNotional = 10.0
	res6 := SelectLiquidUniverse(filters, vol24, books, now, ucfg)
	if len(res6.SLV6Symbols) != 2 || res6.SLV6Symbols[0] != "SOLUSDT" || res6.SLV6Symbols[1] != "DOGEUSDT" {
		t.Fatalf("expected SLV6 to exclude ETHUSDT ($20 MinNotional) before Top2 and pick [SOLUSDT DOGEUSDT], got %v", res6.SLV6Symbols)
	}
}
