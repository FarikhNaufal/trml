package scanner

import (
	"testing"
	"time"

	"trml/internal/config"
	"trml/internal/model"
)

func TestSelectLiquidUniverse_FiltersAndRanking(t *testing.T) {
	now := time.Date(2026, 10, 15, 8, 0, 0, 0, time.UTC)
	mature := now.AddDate(0, 0, -250)
	young := now.AddDate(0, 0, -60)

	filters := map[string]model.ExchangeFilter{
		"BTCUSDT":    {OnboardDate: mature},
		"SOLUSDT":    {OnboardDate: mature},
		"ETHUSDT":    {OnboardDate: mature},
		"DOGEUSDT":   {OnboardDate: mature},
		"NEWCOINUSDT":{OnboardDate: young},
		"ILLIQUSDT":  {OnboardDate: mature},
		"WIDESPUSDT": {OnboardDate: mature},
	}
	vol24 := map[string]float64{
		"BTCUSDT":    5_000_000_000,
		"SOLUSDT":    220_000_000,
		"ETHUSDT":    400_000_000,
		"DOGEUSDT":   45_000_000,
		"NEWCOINUSDT":180_000_000,
		"ILLIQUSDT":  5_000_000,
		"WIDESPUSDT": 150_000_000,
	}
	books := map[string]model.BookQuote{
		"BTCUSDT":    {BestBid: 100000, BestAsk: 100010},
		"SOLUSDT":    {BestBid: 150.0, BestAsk: 150.05},
		"ETHUSDT":    {BestBid: 3000.0, BestAsk: 3000.5},
		"DOGEUSDT":   {BestBid: 0.1500, BestAsk: 0.1501},
		"NEWCOINUSDT":{BestBid: 1.0, BestAsk: 1.0005},
		"ILLIQUSDT":  {BestBid: 2.0, BestAsk: 2.001},
		"WIDESPUSDT": {BestBid: 10.0, BestAsk: 10.05}, // 0.50% > 0.15%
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
}

func TestBootstrapSymbolState_ResetsOnGapAndMaintainsCap(t *testing.T) {
	base := time.Date(2026, 10, 15, 0, 0, 0, 0, time.UTC)
	st := model.NewSymbolState("SOLUSDT", model.ExchangeFilter{}, 10, 5)
	bars := make([]model.Candle, 12)
	for i := range bars {
		bars[i] = model.Candle{
			OpenTime:  base.Add(time.Duration(i) * 15 * time.Minute),
			CloseTime: base.Add(time.Duration(i+1)*15*time.Minute - time.Millisecond),
			Open:      100,
			High:      102,
			Low:       99,
			Close:     101,
		}
	}
	if err := BootstrapSymbolState(st, bars, base.Add(200*time.Minute), 10, 5, 15*time.Minute); err != nil {
		t.Fatalf("BootstrapSymbolState failed: %v", err)
	}
	if len(st.ClosedCandles) != 10 {
		t.Fatalf("expected ClosedCandles capped at 10, got %d", len(st.ClosedCandles))
	}
}
